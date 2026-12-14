"""Interactive handoff from the launcher to the initial CROSS LIVE epoch."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import queue
import sys
import threading
import time


ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


_TITLE = "CROSS LIVE einrichten"
_STATUS = Path("logs/cross_live_setup_status.json")
_VETO_MESSAGES = {
    "configured_mode_mismatch": "CROSS ist nicht mehr für LIVE konfiguriert.",
    "cross_live_first_run_scope_changed": "Das konfigurierte Börsenkonto hat sich geändert.",
    "cross_live_first_run_unavailable": "Es gibt bereits einen Risikostand oder Handelsdaten für CROSS.",
    "cross_live_first_run_update_pending": "Ein Update wird vorbereitet. Versuche es nach dem Update erneut.",
    "local_evidence_changed": "Die lokalen Handelsdaten haben sich während der Prüfung geändert.",
    "local_positions_or_recovery_present": "Es gibt noch lokale Positionen oder offene Wiederherstellungsvorgänge.",
    "native_positions_or_orders_present": "An der Börse gibt es noch offene Positionen oder Orders.",
    "project_processes_running": "Es laufen noch andere Prozesse dieser Installation.",
    "cross_installation_unverified": "Die installierten Programmdateien konnten nicht bestätigt werden. Prüfe die Installation.",
    "cross_installation_busy": "Die Installation ist noch belegt oder nicht erreichbar. Schließe alle Obsidian-Fenster und versuche es erneut.",
}
_OUTCOMES = {
    **_VETO_MESSAGES,
    "launcher_exit_pending": "Der Launcher wurde nicht vollständig beendet. Schließe ihn und versuche es erneut.",
    "launcher_scan_incomplete": "Windows konnte die Prozessprüfung nicht vollständig bestätigen. Der Risikostand wurde nicht angelegt.",
    "launcher_exit_unverified": "Das Ende aller Launcher-Prozesse konnte nicht bestätigt werden. Der Risikostand wurde nicht angelegt.",
    "setup_veto": "Die Prüfung konnte Konto und Handelsdaten nicht sicher bestätigen.",
    "setup_error": "Die Einrichtung konnte nicht bestätigt werden. Prüfe die Börsenverbindung und den Launcher-Status.",
    "committed": "CROSS LIVE ist eingerichtet. Wähle im Launcher CROSS und klicke auf Start.",
}


def _remember_outcome(outcome):
    from bot_utils.atomic_publish import atomic_write_bytes

    payload = {"outcome": outcome, "finished_at": int(time.time())}
    try:
        atomic_write_bytes(ROOT / _STATUS, json.dumps(payload).encode("ascii"))
    except (OSError, ValueError):
        # The progress window can still report the result if logging fails.
        pass


def read_recent_setup_outcome():
    """Read only the bounded, allowlisted result left by the setup helper."""
    try:
        with (ROOT / _STATUS).open("rb") as stream:
            raw = stream.read(513)
        if len(raw) > 512:
            return None
        payload = json.loads(raw)
        if type(payload) is not dict or set(payload) != {"outcome", "finished_at"}:
            return None
        outcome, finished_at = payload["outcome"], payload["finished_at"]
        if (type(outcome) is not str or outcome not in _OUTCOMES or type(finished_at) is not int
                or not 0 <= int(time.time()) - finished_at <= 900):
            return None
        return outcome == "committed", _OUTCOMES[outcome]
    except (OSError, ValueError):
        return None


def _perform_setup(parent_pid, expected_scope, report):
    from tools.reset_cross_risk_epoch import ResetVeto, run_first_live_epoch
    from tools.update_from_git import IncompleteRuntimeProcessScan
    from tools.update_launcher import _IncompleteLauncherScan, _pid_alive, _restart_launcher, _wait_for_launcher_exit

    report("Der Launcher wird geschlossen …")
    require_install_lease = False
    try:
        _wait_for_launcher_exit(parent_pid, cross_setup=True)
    except Exception as exc:
        if _pid_alive(parent_pid):
            outcome = "launcher_exit_pending"
        elif not isinstance(exc, _IncompleteLauncherScan):
            outcome = "launcher_exit_unverified"
        elif exc.confirmed:
            outcome = "project_processes_running"
        elif not exc.unreadable_python_only:
            outcome = "launcher_scan_incomplete"
        else:
            require_install_lease = True
        if not require_install_lease:
            _remember_outcome(outcome)
            return 1, _OUTCOMES[outcome]

    report("Börsenkonto und lokale Handelsdaten werden geprüft. Das kann mehrere Minuten dauern …")
    try:
        result = run_first_live_epoch(expected_scope, require_install_lease=require_install_lease)
        if result["status"] != "new_epoch_committed":
            raise RuntimeError("unexpected CROSS setup result")
    except IncompleteRuntimeProcessScan:
        outcome = "launcher_scan_incomplete"
    except ResetVeto as exc:
        reason = str(exc)
        outcome = reason if reason in _VETO_MESSAGES else "setup_veto"
    except Exception:
        outcome = "setup_error"
    else:
        outcome = "committed"

    _remember_outcome(outcome)
    message = _OUTCOMES[outcome]
    report("Der Launcher wird wieder geöffnet …")
    try:
        ready = _restart_launcher(cross_setup_parent=parent_pid).get("state") == "ready"
    except Exception:
        ready = False
    if not ready:
        message += "\n\nFalls sich der Launcher nicht öffnet, öffne Obsidian erneut."
    return int(outcome != "committed"), message


def _show_setup(parent_pid, expected_scope):
    import tkinter as tk
    from tkinter import ttk

    window = tk.Tk()
    window.title(_TITLE)
    window.resizable(False, False)
    items = queue.SimpleQueue()
    result = 1
    message = tk.StringVar(value="Die Einrichtung wird vorbereitet …")
    content = ttk.Frame(window, padding=20)
    content.pack(fill="both", expand=True)
    ttk.Label(content, textvariable=message, wraplength=390, justify="left").pack(fill="x")
    progress = ttk.Progressbar(content, mode="indeterminate", length=390)
    progress.pack(fill="x", pady=(12, 0))
    dismiss = ttk.Button(content, text="Schließen", state="disabled", command=window.destroy)
    dismiss.pack(anchor="e", pady=(12, 0))
    window.protocol("WM_DELETE_WINDOW", window.bell)

    def work():
        try:
            outcome = _perform_setup(parent_pid, expected_scope, items.put)
        except Exception:
            outcome = 1, "CROSS LIVE konnte nicht eingerichtet werden. Öffne Obsidian erneut."
        items.put(outcome)

    def start_worker():
        try:
            threading.Thread(target=work, name="cross-live-setup").start()
        except Exception:
            items.put((1, "Die Einrichtung konnte nicht gestartet werden. Öffne Obsidian erneut."))

    def refresh():
        nonlocal result
        while not items.empty():
            item = items.get_nowait()
            if isinstance(item, str):
                message.set(item)
                continue
            result, summary = item
            message.set(summary)
            progress.stop()
            progress.pack_forget()
            dismiss.state(["!disabled"])
            dismiss.focus_set()
            window.protocol("WM_DELETE_WINDOW", window.destroy)
            # The reopened launcher does not own this maintenance process.
            # Keep the result readable without indefinitely blocking updates.
            window.after(15000, window.destroy)
            return
        window.after(100, refresh)

    progress.start(20)
    window.after(0, start_worker)
    window.after(100, refresh)
    window.mainloop()
    return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--parent-pid", type=int, required=True)
    parser.add_argument("--expected-scope", required=True)
    args = parser.parse_args(argv)
    if args.parent_pid <= 1:
        parser.error("a launcher parent process is required")
    return _show_setup(args.parent_pid, args.expected_scope)


if __name__ == "__main__":
    raise SystemExit(main())

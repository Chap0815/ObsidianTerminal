"""Interactive handoff from the launcher to the initial CROSS LIVE epoch."""

from __future__ import annotations

import argparse
from pathlib import Path
import queue
import sys
import threading


ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


_TITLE = "CROSS LIVE einrichten"
_VETO_MESSAGES = {
    "configured_mode_mismatch": "CROSS ist nicht mehr für LIVE konfiguriert.",
    "cross_live_first_run_scope_changed": "Das konfigurierte Börsenkonto hat sich geändert.",
    "cross_live_first_run_unavailable": "Es gibt bereits einen Risikostand oder Handelsdaten für CROSS.",
    "cross_live_first_run_update_pending": "Ein Update wird vorbereitet. Versuche es nach dem Update erneut.",
    "local_evidence_changed": "Die lokalen Handelsdaten haben sich während der Prüfung geändert.",
    "local_positions_or_recovery_present": "Es gibt noch lokale Positionen oder offene Wiederherstellungsvorgänge.",
    "native_positions_or_orders_present": "An der Börse gibt es noch offene Positionen oder Orders.",
    "project_processes_running": "Es laufen noch andere Prozesse dieser Installation.",
}


def _perform_setup(parent_pid, expected_scope, report):
    from tools.reset_cross_risk_epoch import ResetVeto, run_first_live_epoch
    from tools.update_launcher import _restart_launcher, _wait_for_launcher_exit

    report("Der Launcher wird geschlossen …")
    try:
        _wait_for_launcher_exit(parent_pid)
    except Exception:
        return 1, "Der Launcher wurde nicht vollständig beendet. Schließe ihn und versuche es erneut."

    report("Börsenkonto und lokale Handelsdaten werden geprüft. Das kann mehrere Minuten dauern …")
    try:
        result = run_first_live_epoch(expected_scope)
        if result["status"] != "new_epoch_committed":
            raise RuntimeError("unexpected CROSS setup result")
    except ResetVeto as exc:
        code = 1
        message = _VETO_MESSAGES.get(str(exc), "Die Prüfung konnte Konto und Handelsdaten nicht sicher bestätigen.")
    except Exception:
        code = 1
        message = "Die Einrichtung konnte nicht bestätigt werden. Prüfe die Börsenverbindung und den Launcher-Status."
    else:
        code = 0
        message = "CROSS LIVE ist eingerichtet. Wähle im Launcher CROSS und klicke auf Start."

    report("Der Launcher wird wieder geöffnet …")
    try:
        ready = _restart_launcher().get("state") == "ready"
    except Exception:
        ready = False
    if not ready:
        message += "\n\nFalls sich der Launcher nicht öffnet, öffne Obsidian erneut."
    return code, message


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

"""
All the dialogs that ask the user "are you sure you want to stop / quit /
close positions?" and the modal busy-dialog that runs the actual work
asynchronously.

Every function takes the running :class:`ObsidianApp` as its first arg
(referred to internally as ``app``).
"""

from __future__ import annotations

import threading
import time
import tkinter as tk
from contextlib import ExitStack
from types import MethodType

import customtkinter as ctk

from bot_utils.runtime_threads import thread_definitely_never_started
from launcher.config.settings import BOT_META, BOT_ORDER, COLORS, FONT_BODY
from launcher.core.positions import (
    normalize_futures_position_view_row,
    normalize_spot_position_view_row,
    refresh_positions_with_live_prices,
    refresh_spot_positions_with_live_prices,
)
from launcher.ui.components.widgets import (
    safe_geometry, keyboard_button, AdaptiveActionRow,
)
from launcher.ui.concurrency import CriticalWorkerRegistry
from launcher.ui.logging_panel import log_to_card
from launcher.ui.theme import force_dark_titlebar


class _ShutdownToplevel(ctk.CTkToplevel):
    def after(self, ms, func=None, *args):
        # CustomTkinter schedules focus restoration to the previously focused
        # widget during Windows titlebar setup. A concurrent Preserve or Quit
        # can destroy that widget before the scheduled restoration runs.
        if type(func) is MethodType and func.__func__ is tk.Misc.focus_set and not args:
            target = func.__self__

            def restore_focus():
                if target.winfo_exists():
                    func()

            return super().after(ms, restore_focus)
        return super().after(ms, func, *args)


def wait_for_data_poller_shutdown(app) -> bool:
    """Keep Quit responsive while the exact data reader finishes its request."""
    if app.poller.stop(timeout=0.0) is True:
        return True

    # Exchange and SQLite reads can run for longer than the usual two-second
    # stop probe. Keep the stop request set throughout this single attempt.
    deadline = time.monotonic() + 45.0
    app._poller_shutdown_waiting = True
    dialog = None
    try:
        dialog = _ShutdownToplevel(app)
        dialog.title("Quitting")
        dialog.transient(app)
        dialog.protocol("WM_DELETE_WINDOW", lambda: None)
        safe_geometry(dialog, 420, 120, parent=app)
        ctk.CTkLabel(dialog, text="Waiting for the data poller to stop…").pack(
            padx=20, pady=30
        )
        dialog.grab_set()
        done = tk.BooleanVar(master=dialog, value=False)
        stopped = False

        def check():
            nonlocal stopped
            try:
                stopped = app.poller.stop(timeout=0.0) is True
            except Exception:
                done.set(True)
                return
            if stopped or time.monotonic() >= deadline:
                done.set(True)
            else:
                dialog.after(100, check)

        dialog.after(100, check)
        dialog.wait_variable(done)
        return stopped
    finally:
        app._poller_shutdown_waiting = False
        if dialog is not None:
            dialog.destroy()


class _DialogRefreshGate:
    """Allow one refresh worker and reject completions from stale generations."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._active = False
        self._generation = 0

    def claim(self) -> int | None:
        with self._lock:
            if self._active:
                return None
            self._generation += 1
            self._active = True
            return self._generation

    def finish(self, generation: int) -> bool:
        with self._lock:
            if not self._active or generation != self._generation:
                return False
            self._active = False
            return True


def _post_ui(app, callback, *, delay_ms: int = 0) -> bool:
    post = getattr(app, "post_ui", None)
    if callable(post):
        return post(callback, delay_ms=delay_ms) is True
    app.after(delay_ms, callback)
    return True


def _post_ui_lifecycle(app, callback, *, delay_ms: int = 0) -> bool:
    post = getattr(app, "post_ui_lifecycle", None)
    if callable(post):
        return post(callback, delay_ms=delay_ms) is True
    return _post_ui(app, callback, delay_ms=delay_ms)


def _price_refresh_note(rows) -> str:
    if not rows:
        return " No positions to refresh"
    live = sum(1 for row in rows if row.get("price_source") == "live"
               and row.get("price_stale") is False)
    if live == len(rows):
        return " Prices refreshed live"
    if live:
        return f" {live}/{len(rows)} prices refreshed live; others stored or unavailable"
    return " No fresh prices; using stored or unavailable values"


def _start_critical_worker(
    app, target, *, name: str, on_definite_prelaunch_failure=None,
):
    def notify_prelaunch_failure():
        if callable(on_definite_prelaunch_failure):
            try:
                on_definite_prelaunch_failure()
            except BaseException:
                pass

    registry = getattr(app, "critical_workers", None)
    start = getattr(registry, "start", None)
    if callable(start):
        try:
            return start(target, name=name, daemon=True)
        except BaseException:
            # Custom registries cannot prove that a launch never happened.
            if type(registry) is CriticalWorkerRegistry:
                worker_name = str(name or "critical-worker")[:120]
                if worker_name not in registry.active_names():
                    notify_prelaunch_failure()
            raise
    try:
        thread = threading.Thread(target=target, name=name, daemon=True)
    except BaseException:
        notify_prelaunch_failure()
        raise
    try:
        thread.start()
    except BaseException as exc:
        if isinstance(exc, Exception) and thread_definitely_never_started(thread):
            notify_prelaunch_failure()
        raise
    return thread


def _launch_owned_dialog_worker(target, *, name: str):
    """Publish one mutation worker generation before invoking start()."""
    state = {
        "done": threading.Event(),
        "thread": None,
        "never_started": False,
        "fatal": None,
    }

    def owned_target() -> None:
        try:
            target()
        except BaseException as exc:
            state["fatal"] = exc
        finally:
            state["done"].set()

    try:
        worker = threading.Thread(
            target=owned_target,
            daemon=True,
            name=name,
        )
    except BaseException as exc:
        return None, exc
    state["thread"] = worker
    try:
        worker.start()
    except BaseException as exc:
        if (
            isinstance(exc, Exception)
            and thread_definitely_never_started(worker)
        ):
            state["never_started"] = True
            state["done"].set()
        return state, exc
    return state, None


def _drain_owned_dialog_workers(states) -> BaseException | None:
    """Wait for every possibly launched generation before barriers release."""
    primary: BaseException | None = None
    for state in states:
        done = state["done"]
        while not done.is_set():
            try:
                done.wait()
            except BaseException as exc:
                if primary is None:
                    primary = exc
        worker_error = state.get("fatal")
        if primary is None and isinstance(worker_error, BaseException):
            primary = worker_error
        if state.get("never_started"):
            continue
        worker = state["thread"]
        while True:
            try:
                worker.join()
                break
            except BaseException as exc:
                if primary is None:
                    primary = exc
                try:
                    if not worker.is_alive():
                        break
                except BaseException:
                    continue
    return primary


def _start_dialog_refresh_worker(
    target,
    *,
    name: str,
    on_target_abort,
) -> bool:
    """Launch one refresh generation without releasing an uncertain owner."""

    def guarded_target() -> None:
        try:
            target()
        except BaseException as primary_error:
            try:
                on_target_abort()
            except BaseException as abort_error:
                try:
                    primary_error.add_note(
                        "release aborted dialog refresh generation failed: "
                        f"{type(abort_error).__name__}: {abort_error}"
                    )
                except BaseException:
                    pass
            raise

    state, start_error = _launch_owned_dialog_worker(
        guarded_target,
        name=name,
    )
    if start_error is None:
        return True
    if state is None:
        if not isinstance(start_error, Exception):
            try:
                on_target_abort()
            except BaseException as abort_error:
                try:
                    start_error.add_note(
                        "release unconstructed dialog refresh failed: "
                        f"{type(abort_error).__name__}: {abort_error}"
                    )
                except BaseException:
                    pass
            raise start_error
        return False
    if not isinstance(start_error, Exception):
        raise start_error
    # Only a constructor failure or an exact stdlib definite-prelaunch failure
    # proves that no generation can still perform API work or post a callback.
    return not (
        bool(state.get("never_started"))
    )


def _dialog_exception_text(exc: BaseException) -> str:
    kind = type(exc).__name__
    try:
        detail = str(exc).replace("\r", " ").replace("\n", " ")
    except BaseException:
        detail = ""
    try:
        from core.logger import redact

        redacted = redact(detail)
        detail = redacted if isinstance(redacted, str) else ""
    except BaseException:
        detail = ""
    detail = detail[:240].strip()
    return f"{kind}: {detail}" if detail else kind


def show_state_read_error_dialog(app, title: str, detail: str) -> None:
    """Fail-closed dialog when position state cannot be read."""
    dlg = _ShutdownToplevel(app)
    dlg.title(title)
    dlg.configure(fg_color=COLORS["panel"])
    dlg.grab_set()
    dlg.transient(app)
    force_dark_titlebar(dlg)
    safe_geometry(dlg, 500, 220, parent=app)

    ctk.CTkLabel(
        dlg, text=" Position State Check Failed",
        font=ctk.CTkFont(FONT_BODY, 16, "bold"),
        text_color=COLORS["danger"],
    ).pack(pady=(22, 8), padx=24, anchor="w")
    ctk.CTkLabel(
        dlg,
        text=(
            "The launcher could not prove that positions are flat.\n"
            "Stop/quit was aborted to avoid orphaning a live position."
        ),
        font=ctk.CTkFont(FONT_BODY, 11, "bold"),
        text_color=COLORS["text"],
        justify="left",
    ).pack(padx=24, pady=(0, 10), anchor="w")
    ctk.CTkLabel(
        dlg, text=str(detail)[:300],
        font=ctk.CTkFont(app.mono_font, 10),
        text_color=COLORS["text_muted"],
        justify="left",
        wraplength=440,
    ).pack(padx=24, pady=(0, 16), anchor="w")
    keyboard_button(
        dlg, text="OK", height=34, width=100,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color=COLORS["danger"],
        hover_color="#b91c1c",
        text_color="#ffffff",
        command=dlg.destroy,
    ).pack(side="bottom", pady=18)


#  Generic busy dialog 

def _prepare_busy_dialog(app, dlg, title, intro, *, quitting):
    dlg.title(title)
    dlg.configure(fg_color=COLORS["panel"])
    dlg.transient(app)
    force_dark_titlebar(dlg)
    dlg.resizable(False, False)
    safe_geometry(dlg, 480 if quitting else 440, 224 if quitting else 180, parent=app)
    # Stop the user closing it with X while the worker is running
    dlg.protocol("WM_DELETE_WINDOW", lambda: None)

    heading = ctk.CTkLabel(dlg, text=title, font=ctk.CTkFont(FONT_BODY, 14, "bold"),
                           text_color=COLORS["text"])
    heading.pack(pady=(20, 4))
    ctk.CTkLabel(dlg, text=intro,
                  font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                  text_color=COLORS["text_dim"]
                  ).pack(pady=(0, 12))

    status_var = ctk.StringVar(value="Starting")
    ctk.CTkLabel(dlg, textvariable=status_var, wraplength=390, justify="center",
                  font=ctk.CTkFont(app.mono_font, 11, "bold"),
                  text_color=COLORS["balanced"]
                  ).pack(pady=(0, 12))

    prog = ctk.CTkProgressBar(dlg, mode="indeterminate",
                                 height=4, corner_radius=2,
                                 progress_color=COLORS["balanced"],
                                 fg_color=COLORS["bar_bg"])
    prog.pack(fill="x", padx=30)
    prog.start()
    if quitting:
        started = time.monotonic()

        def tick():
            try:
                elapsed = int(time.monotonic() - started)
                heading.configure(text=f"Quitting · {elapsed} s")
                dlg.after(1000, tick)
            except tk.TclError:
                # The elapsed time is cosmetic. Stop and finalization run
                # independently of this timer.
                return

        # Keep a single visible progress window throughout the parallel stop.
        dlg.lift()
        dlg.grab_set()
        tick()
    return prog, status_var


def show_busy_dialog(
    app, title: str, intro: str, worker, *,
    on_definite_prelaunch_failure=None, quit_after_stop=False, on_quit_failure=None,
    **worker_kwargs,
) -> None:
    """Individual stops leave other cards operable. Quit retains the grab
    and all stop barriers until the exact worker has left its registry.
    """
    def warn_quit(reason):
        from tkinter import messagebox
        try:
            app.status_text.set(reason)
        except (AttributeError, tk.TclError):
            pass
        messagebox.showwarning("Launcher bleibt geöffnet", reason, parent=app)

    quitting = title == "Quitting"
    dlg = None
    try:
        dlg = _ShutdownToplevel(app)
        prog, status_var = _prepare_busy_dialog(app, dlg, title, intro, quitting=quitting)
    except Exception:
        # The confirmation window is already gone. A partially constructed
        # progress window can hold the grab even though no worker started.
        if dlg is not None:
            try:
                dlg.destroy()
            except tk.TclError:
                try:
                    dlg.grab_release()
                except tk.TclError:
                    pass
        if not quit_after_stop:
            raise
        warn_quit("Das Fortschrittsfenster konnte nicht geöffnet werden. "
                  "Der Stopp wurde nicht gestartet. Bitte erneut schließen.")
        return

    def update_fn(msg: str) -> None:
        # The worker only enqueues; Tcl is entered by the UI owner thread.
        try:
            post = _post_ui_lifecycle if quitting else _post_ui
            post(app, lambda: status_var.set(msg))
        except Exception:
            pass

    def dismiss():
        try:
            prog.stop()
        finally:
            dlg.destroy()

    def leave_open(*, worker_thread=None):
        if (worker_thread is not None and worker_thread is not threading.current_thread()
                and worker_thread.is_alive()):
            try:
                app.after(25, lambda: leave_open(worker_thread=worker_thread))
                return
            except (AttributeError, tk.TclError):
                detail = status_var.get()
                dismiss()
                warn_quit(detail)
                return
        detail = status_var.get()
        dismiss()
        if on_quit_failure is None or not on_quit_failure(detail):
            warn_quit(detail)

    def handoff(finalize):
        # The registry retires its entry after _run returns. A fixed delay
        # cannot prove that the worker has released ownership.
        owner = threading.current_thread()

        def finish():
            if owner.is_alive():
                try:
                    app.after(25, finish)
                except Exception:
                    finalize(cancelled=True)
                    status_var.set("Das Schließen wurde unterbrochen. Bitte den Botstatus prüfen und erneut schließen.")
                    leave_open()
                return
            try:
                dismiss()
            finally:
                finalize()

        return _post_ui_lifecycle(app, finish)

    # start() may raise before, during or after the target runs. Only one
    # side can own this confirmation and the progress window's cleanup.
    launch_lock = threading.Lock()
    claimed = False

    def _run() -> None:
        nonlocal claimed
        if quit_after_stop:
            with launch_lock:
                if claimed:
                    return
                claimed = True
        failed = quit_after_stop
        try:
            if quit_after_stop:
                failed = worker(update_fn, handoff=handoff) is not True
            else:
                failed = worker(update_fn) is False
        except Exception as e:
            failed = True
            detail = _dialog_exception_text(e)
            print(f"[BusyDialog] worker failed: {detail}")
            update_fn(f"Failed: {detail}")
        except BaseException:
            if quit_after_stop:
                update_fn("Der Stopp wurde unterbrochen. Bitte den Botstatus prüfen.")
            raise
        finally:
            if quitting and failed:
                if on_quit_failure is None:
                    _post_ui_lifecycle(app, leave_open)
                else:
                    worker_thread = threading.current_thread()
                    _post_ui_lifecycle(app, lambda: leave_open(worker_thread=worker_thread))
            elif not quit_after_stop:
                _post_ui_lifecycle(
                    app,
                    lambda: (prog.stop(), dlg.destroy()),
                    delay_ms=400,
                )

    try:
        _start_critical_worker(
            app,
            _run,
            name=f"busy-{title}",
            on_definite_prelaunch_failure=on_definite_prelaunch_failure,
        )
    except BaseException as exc:
        if quit_after_stop:
            with launch_lock:
                if claimed:
                    if not isinstance(exc, Exception):
                        raise
                    return
                claimed = True
            if not isinstance(exc, Exception):
                dismiss()
                raise
            try:
                dismiss()
            finally:
                warn_quit("Der Stopp wurde nicht gestartet. Bitte erneut schließen. "
                          + _dialog_exception_text(exc))
            return
        if not isinstance(exc, Exception):
            raise
        try:
            prog.stop()
        except Exception:
            pass
        detail = _dialog_exception_text(exc)
        try:
            status_var.set(f"Failed to start: {detail}")
        except Exception:
            pass
        try:
            dlg.protocol("WM_DELETE_WINDOW", dlg.destroy)
        except Exception:
            pass


#  Spot stop dialog 

class _StopPositionView:
    """Render one consistent inventory, including refreshes that change mode."""

    def __init__(self, body, label, mono_font, *, futures):
        self.label = label
        self.futures = futures
        self.summary = ctk.CTkLabel(body, text="", font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                                     justify="left", wraplength=440)
        self.summary.pack(padx=24, pady=(0, 8), anchor="w")
        self.warning = ctk.CTkLabel(body, text="", font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                                     justify="left", wraplength=440)
        self.warning.pack(padx=24, pady=(0, 8), anchor="w")
        self.table = ctk.CTkScrollableFrame(body, fg_color=COLORS["bg"], corner_radius=8,
                                           border_width=1, border_color=COLORS["border"],
                                           scrollbar_button_color=COLORS["border"])
        self.table.pack(fill="both", expand=True, padx=16, pady=(0, 8))
        self.font = ctk.CTkFont(mono_font, 10)
        self.bold = ctk.CTkFont(mono_font, 11, "bold")
        headings = [("Mode", 48), ("Symbol", 74)]
        if futures:
            headings.append(("Dir", 52))
        headings.extend([("Entry" if futures else "Buy", 85), ("Now", 85),
                         ("PnL %", 69), ("PnL $", 79)])
        self.widths = [width for _, width in headings]
        self._row([title for title, _ in headings], [COLORS["text_subtle"]] * len(headings))
        self.rows = []
        self.totals = ctk.CTkFrame(body, fg_color="transparent")
        self.totals.pack(fill="x", padx=24, pady=(0, 6))
        self.total_labels = {}

    def _row(self, texts, colors):
        frame = ctk.CTkFrame(self.table, fg_color="transparent")
        frame.pack(fill="x", padx=6, pady=2)
        labels = []
        for text, color, width in zip(texts, colors, self.widths, strict=True):
            cell = ctk.CTkLabel(frame, text=text, text_color=color, width=width,
                                anchor="w", font=self.font)
            cell.pack(side="left")
            labels.append(cell)
        return frame, labels

    def _cells(self, row, mode, invalid):
        text = COLORS["text"]
        texts = [mode, row["symbol"]]
        colors = [COLORS["warning"] if mode == "SIM" else COLORS["danger"], text]
        if self.futures:
            side = row["position_type"]
            texts.append(side)
            colors.append(COLORS["success"] if side == "LONG" else COLORS["danger"])
        entry = row["entry_price" if self.futures else "buy_price"]
        digits = 4 if self.futures else 6
        entry_text = f"{entry:.{digits}f}" if entry > 0 else "Invalid"
        if invalid:
            current = "Unknown" if row["current_price"] <= 0 else "Invalid"
            percentage = amount = "Unknown" if row.get("remaining_exposure_unknown") else "stale"
            pnl_color = COLORS["warning"]
        else:
            current = f"{row['current_price']:.{digits}f}"
            percentage = f"{row['unrealized_pct']:+.2f}%"
            amount = f"{row['unrealized_pnl']:+.2f}"
            pnl_color = COLORS["success"] if row["unrealized_pnl"] >= 0 else COLORS["danger"]
        texts.extend([entry_text, current, percentage, amount])
        colors.extend([COLORS["text_dim"], text, pnl_color, pnl_color])
        return texts, colors

    def render(self, positions, close_button, *, read_failed=False):
        normalize = normalize_futures_position_view_row if self.futures else normalize_spot_position_view_row
        totals = {}
        for index, source in enumerate(positions):
            row = normalize(source)
            mode = str(row.get("mode") or "").upper()
            if mode not in ("SIM", "LIVE"):
                mode = "?"
            invalid = bool(row.get("invalid_state") or row.get("remaining_exposure_unknown"))
            total = totals.get(mode, 0.0)
            totals[mode] = None if invalid or total is None else total + row["unrealized_pnl"]
            texts, colors = self._cells(row, mode, invalid)
            if index == len(self.rows):
                self.rows.append(self._row(texts, colors))
            else:
                for cell, value, color in zip(self.rows[index][1], texts, colors, strict=True):
                    cell.configure(text=value, text_color=color)
        while len(self.rows) > len(positions):
            frame, _ = self.rows.pop()
            frame.destroy()

        modes = sorted(totals)
        simulation_only = modes == ["SIM"]
        color = COLORS["warning"] if simulation_only else COLORS["danger"]
        if read_failed:
            summary = f"{self.label} inventory unavailable"
            warning = "Refresh to verify LIVE and SIM positions before closing."
        elif not modes:
            summary = f"{self.label} has no open positions."
            warning = "Stop only will stop the bot."
        else:
            summary = f"{self.label} · {len(positions)} open position(s) · {' / '.join(modes)}"
            if "?" in modes:
                warning = "Position mode unverified. Closing LIVE positions sends real orders."
            elif simulation_only:
                warning = "SIM positions are virtual. Closing records simulated PnL."
            elif self.futures:
                warning = "Closing LIVE positions sends reduce-only market orders. Slippage may apply."
            else:
                warning = "Closing LIVE positions sells holdings on the exchange. Slippage may apply."
        self.summary.configure(text=summary, text_color=color)
        self.warning.configure(text=warning, text_color=color)
        for mode in list(self.total_labels):
            if mode not in totals:
                for cell in self.total_labels.pop(mode):
                    cell.destroy()
        for mode in modes:
            if mode not in self.total_labels:
                line = ctk.CTkFrame(self.totals, fg_color="transparent")
                line.pack(fill="x")
                ctk.CTkLabel(line, text=f"{mode} unrealized PnL", font=self.bold).pack(side="left")
                value = ctk.CTkLabel(line, text="", font=self.bold)
                value.pack(side="right")
                self.total_labels[mode] = (line, value)
            total = totals[mode]
            value = self.total_labels[mode][1]
            value.configure(text="stale" if total is None else f"{total:+.2f} USDT")
        if len(modes) > 1:
            suffix = " / ".join(modes)
        elif modes:
            total = totals[modes[0]]
            suffix = "PnL stale" if total is None else f"{total:+.2f} USDT"
        else:
            suffix = "unavailable" if read_failed else "empty"
        close_button.configure(text=f" Close All & Stop ({suffix})", fg_color=color,
                               state="normal" if modes and "?" not in modes and not read_failed else "disabled")


def show_spot_stop_dialog(app, name: str, positions: list, *, target=None) -> None:
    """Show stored quotes immediately and refresh off the UI thread on request."""
    from launcher.core.bot_controller import (
        StopTarget, async_close_and_stop_spot, async_simple_stop,
    )
    target = target or StopTarget.capture(app, name)

    calc_height = 340 + (len(positions) * 32)
    dlg_height = max(500, calc_height)

    dlg = _ShutdownToplevel(app)
    dlg.title(f"Stop {name} Bot")
    dlg.configure(fg_color=COLORS["panel"])
    dlg.grab_set()
    dlg.transient(app)
    force_dark_titlebar(dlg)
    safe_geometry(dlg, 720, dlg_height, parent=app)

    btns = AdaptiveActionRow(dlg, fg_color="transparent")
    btns.pack(side="bottom", fill="x", padx=12, pady=8)
    body = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                  scrollbar_button_color=COLORS["border"])
    body.pack(fill="both", expand=True, padx=8, pady=4)

    ctk.CTkLabel(body, text="Positions",
                  font=ctk.CTkFont(FONT_BODY, 16, "bold"),
                  text_color=COLORS["warning"]
                  ).pack(pady=(20, 4), padx=24, anchor="w")

    view = _StopPositionView(body, name, app.mono_font, futures=False)
    price_note = ctk.CTkLabel(
        body, text="Stored quotes where available. Refresh for current prices.",
        font=ctk.CTkFont(FONT_BODY, 10), text_color=COLORS["text_subtle"], wraplength=440,
    )
    price_note.pack(padx=24, pady=(0, 8), anchor="w")

    def _close_all_and_stop():
        if not target.current(app, name):
            dlg.destroy()
            log_to_card(app.cards[name], "warn", "Close cancelled. Bot run changed.")
            return
        preview = _confirmed_close_stop_preview(app, name)
        if preview is None:
            return
        dlg.destroy()
        show_busy_dialog(
            app,
            f"Stopping {name}",
            "Closing all positions and shutting down",
            lambda update: async_close_and_stop_spot(app, name, update, preview=preview),
        )

    def _stop_only():
        dlg.destroy()
        show_busy_dialog(
            app,
            f"Stopping {name}",
            "Shutting down (positions kept open)",
            lambda update: async_simple_stop(app, name, app.cards[name], update, target=target),
        )

    refresh_gate = _DialogRefreshGate()

    def _refresh_prices():
        """Live refresh on demand, in a background thread."""
        generation = refresh_gate.claim()
        if generation is None:
            price_note.configure(text=" Refresh already in progress")
            return
        price_note.configure(text=" Refreshing prices")

        def _bg():
            try:
                from launcher.core.bot_controller import open_positions_for_stop
                current = open_positions_for_stop(name)
                refreshed = refresh_spot_positions_with_live_prices(current)
            except Exception:
                refreshed = None

            def _apply():
                if not refresh_gate.finish(generation) or not dlg.winfo_exists():
                    return
                if refreshed is None:
                    view.render([], close_button, read_failed=True)
                    price_note.configure(text="Refresh failed. Retry to reload positions.")
                    return
                view.render(refreshed, close_button)
                price_note.configure(text=_price_refresh_note(refreshed))

            try:
                if not _post_ui(app, _apply):
                    refresh_gate.finish(generation)
            except Exception:
                refresh_gate.finish(generation)

        started_or_owned = _start_dialog_refresh_worker(
            _bg,
            name=f"refresh-spot-{name}",
            on_target_abort=lambda: refresh_gate.finish(generation),
        )
        if not started_or_owned:
            refresh_gate.finish(generation)
            price_note.configure(text=" Refresh could not start")

    close_button = keyboard_button(btns, text=" Close All & Stop",
        height=36, corner_radius=8, width=260,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color=COLORS["danger"], hover_color=COLORS["panel_hover"],
        text_color="#ffffff", command=_close_all_and_stop,
    )
    view.render(positions, close_button)
    close_button.pack(side="right")

    keyboard_button(btns, text=" Stop only",
        height=36, corner_radius=8, width=110,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color="transparent", hover_color=COLORS["panel_hover"],
        text_color=COLORS["text_dim"],
        border_width=1, border_color=COLORS["border"],
        command=_stop_only,
    ).pack(side="right", padx=(0, 8))

    keyboard_button(btns, text="Refresh",
        height=36, corner_radius=8, width=84,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color="transparent", hover_color=COLORS["panel_hover"],
        text_color=COLORS["text_dim"],
        border_width=1, border_color=COLORS["border"],
        command=_refresh_prices,
    ).pack(side="right", padx=(0, 4))

    keyboard_button(btns, text="Cancel",
        height=36, corner_radius=8, width=90,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color="transparent", hover_color=COLORS["panel_hover"],
        text_color=COLORS["text_dim"],
        border_width=1, border_color=COLORS["border"],
        command=dlg.destroy,
    ).pack(side="right", padx=(0, 8))


#  Futures stop dialog 

def show_futures_stop_dialog(app, name: str, positions: list, *, target=None) -> None:
    """Show stored quotes immediately and refresh off the UI thread on request."""
    from launcher.core.bot_controller import StopTarget, async_simple_stop

    target = target or StopTarget.capture(app, name)

    calc_height = 340 + (len(positions) * 32)
    dlg_height = max(540, calc_height)

    label = BOT_META.get(name, {}).get("label", name)
    dlg = _ShutdownToplevel(app)
    dlg.title(f"Stop {label} Bot")
    dlg.configure(fg_color=COLORS["panel"])
    dlg.grab_set()
    dlg.transient(app)
    force_dark_titlebar(dlg)
    safe_geometry(dlg, 720, dlg_height, parent=app)

    btns = AdaptiveActionRow(dlg, fg_color="transparent")
    btns.pack(side="bottom", fill="x", padx=12, pady=8)
    body = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                  scrollbar_button_color=COLORS["border"])
    body.pack(fill="both", expand=True, padx=8, pady=4)

    ctk.CTkLabel(body, text="Positions",
                  font=ctk.CTkFont(FONT_BODY, 16, "bold"),
                  text_color=COLORS["warning"]
                  ).pack(pady=(20, 4), padx=24, anchor="w")

    view = _StopPositionView(body, label, app.mono_font, futures=True)
    price_note_fut = ctk.CTkLabel(
        body, text="Stored quotes where available. Refresh for current prices.",
        font=ctk.CTkFont(FONT_BODY, 10), text_color=COLORS["text_subtle"], wraplength=440,
    )
    price_note_fut.pack(padx=24, pady=(0, 8), anchor="w")

    def _close_all_and_stop():
        dlg.destroy()
        if not target.current(app, name):
            log_to_card(app.cards[name], "warn", "Close cancelled. Bot run changed.")
            return
        emergency_close_futures_and_stop(app, name)

    def _stop_only():
        dlg.destroy()
        show_busy_dialog(
            app,
            f"Stopping {label}",
            "Stopping bot  positions stay open",
            lambda update: async_simple_stop(app, name, app.cards[name], update, target=target),
        )

    def _cancel():
        dlg.destroy()

    refresh_gate = _DialogRefreshGate()

    def _refresh_prices_fut():
        """Futures live-refresh in background."""
        generation = refresh_gate.claim()
        if generation is None:
            price_note_fut.configure(text=" Refresh already in progress")
            return
        price_note_fut.configure(text=" Refreshing prices")

        def _bg():
            try:
                from launcher.core.bot_controller import open_positions_for_stop
                current = open_positions_for_stop(name)
                refreshed = refresh_positions_with_live_prices(current)
            except Exception:
                refreshed = None

            def _apply():
                if not refresh_gate.finish(generation) or not dlg.winfo_exists():
                    return
                if refreshed is None:
                    view.render([], close_button, read_failed=True)
                    price_note_fut.configure(text="Refresh failed. Retry to reload positions.")
                    return
                view.render(refreshed, close_button)
                price_note_fut.configure(text=_price_refresh_note(refreshed))

            try:
                if not _post_ui(app, _apply):
                    refresh_gate.finish(generation)
            except Exception:
                refresh_gate.finish(generation)

        started_or_owned = _start_dialog_refresh_worker(
            _bg,
            name="refresh-futures-stop",
            on_target_abort=lambda: refresh_gate.finish(generation),
        )
        if not started_or_owned:
            refresh_gate.finish(generation)
            price_note_fut.configure(text=" Refresh could not start")

    close_button = keyboard_button(btns, text=" Close All & Stop",
        height=36, corner_radius=8, width=260,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color=COLORS["danger"], hover_color=COLORS["panel_hover"],
        text_color="#ffffff", command=_close_all_and_stop,
    )
    view.render(positions, close_button)
    close_button.pack(side="right")

    keyboard_button(btns, text=" Stop only",
        height=36, corner_radius=8, width=110,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color="transparent", hover_color=COLORS["panel_hover"],
        text_color=COLORS["text_dim"],
        border_width=1, border_color=COLORS["border"],
        command=_stop_only,
    ).pack(side="right", padx=(0, 8))

    keyboard_button(btns, text="Refresh",
        height=36, corner_radius=8, width=84,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color="transparent", hover_color=COLORS["panel_hover"],
        text_color=COLORS["text_dim"],
        border_width=1, border_color=COLORS["border"],
        command=_refresh_prices_fut,
    ).pack(side="right", padx=(0, 4))

    keyboard_button(btns, text="Cancel",
        height=36, corner_radius=8, width=90,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color="transparent", hover_color=COLORS["panel_hover"],
        text_color=COLORS["text_dim"],
        border_width=1, border_color=COLORS["border"],
        command=_cancel,
    ).pack(side="right", padx=(0, 8))


def _quick_close_bool_or_none(value) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        s = value.strip().lower()
        if s in {"true", "1", "yes", "on", "y", "t"}:
            return True
        if s in {"false", "0", "no", "off", "n", "f"}:
            return False
    return None


def _quick_close_is_live(app, name: str, *, allow_config: bool = True) -> bool:
    """Fail closed to LIVE when the launcher cannot prove SIM mode."""
    try:
        runtime_sim = app._runtime_sim_for_running_bot(name)
        parsed = _quick_close_bool_or_none(runtime_sim)
        if parsed is not None:
            return not parsed
    except Exception:
        pass
    try:
        bot = app.bots.get(name)
        start_cfg = getattr(bot, "start_config", None) if bot is not None else None
        if isinstance(start_cfg, dict) and "SIMULATION" in start_cfg:
            parsed = _quick_close_bool_or_none(start_cfg.get("SIMULATION"))
            return True if parsed is None else not parsed
    except Exception:
        pass
    if not allow_config:
        return True
    try:
        parsed = _quick_close_bool_or_none(app.config[name].get("SIMULATION"))
        return True if parsed is None else not parsed
    except Exception:
        return True


def _confirm_quick_close_if_live(app, name: str, preview=None) -> bool:
    live = (_quick_close_is_live(app, name) if preview is None
            else preview.live_runtime or bool(preview.live_positions))
    if not live:
        return True
    try:
        from tkinter import messagebox
        live_symbols = ", ".join(sorted({symbol for symbol, _ in preview.live_positions})) if preview else ""
        scope = f"LIVE positions in the current inventory: {live_symbols}.\n\n" if live_symbols else ""
        return bool(messagebox.askyesno(
            "Confirm LIVE close",
            f"{scope}Close the open positions for {name}, including LIVE positions, and stop the bot?",
            parent=app,
        ))
    except Exception:
        return False


def _confirmed_close_stop_preview(app, name: str):
    from launcher.core.bot_controller import read_close_stop_preview

    try:
        preview = read_close_stop_preview(app, name)
    except Exception:
        log_to_card(app.cards[name], "error", f"{name}: Close aborted; position inventory unavailable")
        return None
    if not _confirm_quick_close_if_live(app, name, preview):
        log_to_card(app.cards[name], "system", f"{name}: close cancelled")
        return None
    return preview


def emergency_close_futures_and_stop(app, name: str) -> None:
    """Close futures positions via graceful bot shutdown after LIVE confirm."""
    from launcher.core.bot_controller import async_close_and_stop_futures

    card = app.cards[name]
    in_flight = getattr(app, "_quick_close_in_progress", set())
    if not isinstance(in_flight, set):
        try:
            in_flight = set(in_flight or ())
        except TypeError:
            in_flight = set()
    if name in in_flight:
        log_to_card(card, "warn", f"{name}: close already in progress")
        return
    preview = _confirmed_close_stop_preview(app, name)
    if preview is None:
        return
    in_flight.add(name)
    app._quick_close_in_progress = in_flight

    def _worker(update):
        try:
            async_close_and_stop_futures(
                app, name, card, update, reason="Manual Close & Stop", preview=preview)
        finally:
            try:
                in_flight.discard(name)
            except Exception:
                pass

    try:
        show_busy_dialog(
            app,
            f"Stopping {name}",
            "Closing positions and shutting down",
            _worker,
            on_definite_prelaunch_failure=lambda: in_flight.discard(name),
        )
    except Exception:
        in_flight.discard(name)
        raise


#  Emergency-close (no confirmation) 

def emergency_close_futures(app) -> None:
    """Red 'Quick Close' button in the FUTURES card header.

    No confirmation dialog  in an emergency an extra click costs precious
    seconds, so the button fires straight into the close workflow. The
    only dialog shown is the lightweight, non-blocking busy-dialog with
    live progress (which positions closed, what PnL was locked in); other
    bot cards stay operable.
    """
    from launcher.core.bot_controller import async_emergency_close

    card = app.cards["FUTURES"]
    bot_was_running = app.bots["FUTURES"].is_running()

    show_busy_dialog(
        app,
        "Quick Close",
        "Terminating bot and closing all positions",
        lambda update: async_emergency_close(
            app, card, bot_was_running, update),
    )


#  Quit dialogs 

def _show_quit_progress(app, intro, *, close_positions, previews):
    close_blocked = threading.Event()

    def stop(update, *, handoff=None):
        return async_stop_all_and_quit(
            app, update, close_positions=close_positions, previews=previews, handoff=handoff,
            on_close_preflight_blocked=close_blocked.set if close_positions else None,
        )

    def offer_preserve(detail):
        if not close_blocked.is_set():
            return False
        from tkinter import messagebox

        if messagebox.askyesno(
            "Position close blocked",
            f"{detail}\n\nStop the confirmed bots and quit with positions left open? "
            "These bots will stop monitoring their positions.",
            default=messagebox.NO, parent=app,
        ):
            _show_quit_progress(
                app, "Stopping managed bots and keeping positions open",
                close_positions=False, previews=previews,
            )
        return True

    show_busy_dialog(
        app, "Quitting", intro, stop, quit_after_stop=True,
        on_quit_failure=offer_preserve if close_positions else None,
    )


def show_quit_no_positions_dialog(app, *, previews=None) -> None:
    """Quit dialog when bots are running but no open positions exist."""
    close_live = []
    unverified_live = False
    for name, preview in (previews or {}).items():
        if name not in {"FUTURES", "CROSS"} or not preview.live_runtime or preview.process is None:
            continue
        try:
            if preview.process.poll() is None:
                close_live.append(name)
        except Exception:
            unverified_live = True
    dlg = _ShutdownToplevel(app)
    dlg.title("Quit")
    dlg.configure(fg_color=COLORS["panel"])
    dlg.grab_set()
    dlg.transient(app)
    force_dark_titlebar(dlg)
    size = (590, 310) if close_live or unverified_live else (440, 220)
    safe_geometry(dlg, *size, parent=app)

    row = AdaptiveActionRow(dlg, fg_color="transparent")
    row.pack(side="bottom", fill="x", padx=12, pady=8)
    body = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                  scrollbar_button_color=COLORS["border"])
    body.pack(fill="both", expand=True, padx=8, pady=4)

    ctk.CTkLabel(body, text="!",
                  font=ctk.CTkFont(app.mono_font, 28, "bold"),
                  text_color=COLORS["warning"]
                  ).pack(pady=(20, 4))
    ctk.CTkLabel(body, text="Bots are still running.",
                  font=ctk.CTkFont(FONT_BODY, 14, "bold"),
                  text_color=COLORS["text"]
                  ).pack()
    ctk.CTkLabel(body, text="No open positions recorded locally.",
                  font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                  text_color=COLORS["text_dim"]
                  ).pack(pady=(4, 12 if close_live or unverified_live else 16))

    def stop_quit(*, close_positions=False):
        dlg.destroy()
        _show_quit_progress(
            app, "Stopping all bots and closing application",
            close_positions=close_positions, previews=previews,
        )

    def just_close():
        from launcher.core.bot_controller import _require_owned_close_target
        try:
            _require_owned_close_target(app)
        except Exception:
            from tkinter import messagebox
            messagebox.showerror(
                "Quit Application",
                "Could not verify process ownership. Choose Stop & Quit to stop only managed bots.",
                parent=dlg,
            )
            return
        dlg.destroy()
        app._shutdown_clean()

    if close_live:
        def confirm_close_quit():
            from tkinter import messagebox

            bots = ", ".join(close_live)
            if messagebox.askyesno(
                "Confirm LIVE close",
                f"Close positions for all managed bots and quit? Check {bots} for pending LIVE recovery. "
                "Recovery may send real orders even if no positions are recorded locally.",
                parent=dlg,
            ):
                stop_quit(close_positions=True)

        ctk.CTkLabel(
            body,
            text="LIVE recovery may still be pending. Closing positions can send real orders.",
            wraplength=470,
            font=ctk.CTkFont(FONT_BODY, 12, "bold"),
            text_color=COLORS["warning"],
        ).pack(padx=12, pady=(0, 12))
        keyboard_button(row, text="Close Positions & Quit",
                        fg_color=COLORS["danger"], hover_color="#dc2626",
                        text_color="#ffffff", width=175, height=36, corner_radius=8,
                        font=ctk.CTkFont(FONT_BODY, 13, "bold"),
                        command=confirm_close_quit
                        ).pack(side="left", padx=6)
    if unverified_live:
        ctk.CTkLabel(
            body, text="A LIVE bot process could not be verified.",
            font=ctk.CTkFont(FONT_BODY, 12, "bold"), text_color=COLORS["warning"],
        ).pack(padx=12, pady=(0, 12))

    keyboard_button(row, text="Stop Without Closing" if close_live else "Stop & Quit",
                   fg_color=COLORS["danger"], hover_color="#dc2626",
                   text_color="#ffffff", width=180, height=36, corner_radius=8,
                   font=ctk.CTkFont(FONT_BODY, 13, "bold"),
                   command=stop_quit
                   ).pack(side="left", padx=6)
    keyboard_button(row, text="Keep Running in Background",
                   fg_color="transparent", hover_color=COLORS["panel_hover"],
                   text_color=COLORS["text_dim"], width=220, height=36, corner_radius=8,
                   font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                   border_width=1, border_color=COLORS["border"],
                   command=just_close
                   ).pack(side="left", padx=6)


def show_quit_with_positions_dialog(app, open_summary: dict, *, previews: dict) -> None:
    """Quit dialog when bots have OPEN POSITIONS  three options:

    * Close All & Quit (graceful close every position, then exit)
    * Stop Without Closing (positions stay open on the exchange)
    * Cancel
    """
    calc_height = 300 + (len(open_summary) * 24)
    dlg_height = max(340, calc_height)

    dlg = _ShutdownToplevel(app)
    dlg.title("Quit Application")
    dlg.configure(fg_color=COLORS["panel"])
    dlg.grab_set()
    dlg.transient(app)
    force_dark_titlebar(dlg)
    safe_geometry(dlg, 520, dlg_height, parent=app)

    btns = AdaptiveActionRow(dlg, fg_color="transparent")
    btns.pack(side="bottom", fill="x", padx=12, pady=8)
    body = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                  scrollbar_button_color=COLORS["border"])
    body.pack(fill="both", expand=True, padx=8, pady=4)

    ctk.CTkLabel(body, text=" Open Positions Detected",
                  font=ctk.CTkFont(FONT_BODY, 16, "bold"),
                  text_color=COLORS["warning"]
                  ).pack(pady=(20, 6), padx=24, anchor="w")

    def _summary_count(value) -> int:
        if isinstance(value, dict):
            try:
                return int(value.get("count", 0) or 0)
            except (TypeError, ValueError):
                return 0
        try:
            return int(value or 0)
        except (TypeError, ValueError):
            return 0

    summary_text = "\n".join(
        f"  {bot}: {_summary_count(data)} open position(s)"
        for bot, data in open_summary.items()
    )
    ctk.CTkLabel(body, text=summary_text,
                  font=ctk.CTkFont(app.mono_font, 11, "bold"),
                  text_color=COLORS["text"], justify="left"
                  ).pack(padx=24, pady=(0, 12), anchor="w")

    any_live = any(preview.live_positions or preview.live_runtime and preview.process is not None
                   for preview in previews.values())
    warn_text = (
        " LIVE orders possible. 'Close positions & quit' can place real market orders\n"
        "    on the exchange. Slippage applies."
        if any_live else
        "The current snapshot shows SIMULATION. Positions are checked\n"
        "again after stopping. Closing any LIVE position sends a real order."
    )
    ctk.CTkLabel(body, text=warn_text,
                  font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                  text_color=(COLORS["danger"] if any_live else COLORS["text_subtle"]),
                  justify="left"
                  ).pack(padx=24, pady=(0, 16), anchor="w")

    ctk.CTkLabel(body, text="Close the open positions before quitting?",
                  font=ctk.CTkFont(FONT_BODY, 12, "bold"),
                  text_color=COLORS["text_dim"]
                  ).pack(padx=24, pady=(0, 4), anchor="w")


    ctk.CTkLabel(
        body,
        text="Either choice stops the bots managed here. Positions left open "
             "will no longer be monitored by those bots.",
        font=ctk.CTkFont(FONT_BODY, 11),
        text_color=COLORS["text_subtle"], justify="left", wraplength=400,
    ).pack(padx=24, pady=(0, 8), anchor="w")

    def close_all_and_quit():
        if any_live:
            from tkinter import messagebox
            if not messagebox.askyesno(
                "Confirm LIVE close",
                "Close the displayed positions, including LIVE positions, and quit?",
                parent=dlg,
            ):
                return
        dlg.destroy()
        _show_quit_progress(
            app, "Closing all positions and shutting down",
            close_positions=True, previews=previews,
        )

    def stop_no_close():
        dlg.destroy()
        _show_quit_progress(
            app, "Stopping bots (positions kept open)",
            close_positions=False, previews=previews,
        )

    action_color = COLORS["danger"] if any_live else COLORS["warning"]
    keyboard_button(btns,
        text="Close positions & quit",
        height=36, corner_radius=8, width=178,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color=action_color, hover_color=COLORS["panel_hover"],
        text_color="#ffffff",
        command=close_all_and_quit
    ).pack(side="right")

    keyboard_button(btns, text="Keep positions open & quit",
        height=36, corner_radius=8, width=202,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color="transparent", hover_color=COLORS["panel_hover"],
        text_color=COLORS["text_dim"],
        border_width=1, border_color=COLORS["border"],
        command=stop_no_close
    ).pack(side="right", padx=(0, 8))

    keyboard_button(btns, text="Cancel",
        height=36, corner_radius=8, width=90,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color="transparent", hover_color=COLORS["panel_hover"],
        text_color=COLORS["text_dim"],
        border_width=1, border_color=COLORS["border"],
        command=dlg.destroy
    ).pack(side="right", padx=(0, 8))


def async_stop_all_and_quit(
    app, update, close_positions: bool, *, previews=None, handoff=None,
    on_close_preflight_blocked=None,
) -> bool:
    """Keep every running bot restart-blocked through quit cleanup."""
    barriers = ExitStack()
    transferred_to_shutdown = False
    try:
        for bot_name in BOT_ORDER:
            barriers.enter_context(
                app.bots[bot_name].exclusive_stop_operation()
            )
        running_bots = [b for b in BOT_ORDER if app.bots[b].is_running()]

        if not close_positions and previews is not None:
            for name in running_bots:
                preview = previews.get(name)
                bot = app.bots[name]
                if (preview is None or preview.bot_name != name
                        or bot.proc is not preview.process or bot.run_id != preview.run_id):
                    update("A bot changed after confirmation. Open the quit dialog again.")
                    return False

        if not running_bots and not close_positions:
            update("No managed bots running. Closing")
            shutdown_delay_ms = 300
        else:
            shutdown_ready = _async_stop_all_and_quit_owned(
                app,
                update,
                close_positions,
                running_bots,
                previews=previews,
                on_close_preflight_blocked=on_close_preflight_blocked,
            )
            if not shutdown_ready:
                return False
            shutdown_delay_ms = 500

        def _shutdown_with_barrier_release(*, cancelled=False) -> None:
            try:
                if not cancelled:
                    app._shutdown_clean()
            finally:
                barriers.close()

        if handoff is None:
            transferred_to_shutdown = _post_ui_lifecycle(
                app, _shutdown_with_barrier_release, delay_ms=shutdown_delay_ms,
            )
        else:
            transferred_to_shutdown = handoff(_shutdown_with_barrier_release) is True
        return transferred_to_shutdown
    finally:
        if not transferred_to_shutdown:
            barriers.close()


def _async_stop_all_and_quit_owned(
    app,
    update,
    close_positions: bool,
    running_bots: list[str],
    *,
    previews=None,
    on_close_preflight_blocked=None,
) -> bool:
    """Worker: stop all running bots, optionally close their positions,
    then exit the application.

    The signal sent to each bot matches the user's intent:
      close_positions=True   run-bound clean request; the bot runs its
                             emergency close and records realized PnL.
      close_positions=False  run-bound clean preserve request; workers,
                             DB and logs finalize while positions stay open.
    """
    from launcher.core.positions import (
        direct_close_remaining_futures,
        direct_close_remaining_spot,
    )
    from launcher.core.bot_controller import (
        _approved_fallback_modes,
        _release_dead_process_close_locks,
        _stop_bot_process_verified,
        _validate_close_stop_previews,
    )

    native_scopes = {}
    unresolved = frozenset()
    if close_positions and previews is not None:
        try:
            previews = {name: previews[name] for name in BOT_ORDER}
            unresolved = _validate_close_stop_previews(app, previews, running_bots)
            native_scopes = {name: previews[name].native_scope() for name in running_bots}
        except Exception as exc:
            from launcher.ui.app import _IncompleteBotProcessScan

            reason = (
                "Windows could not verify every relevant process."
                if isinstance(exc, _IncompleteBotProcessScan)
                else _dialog_exception_text(exc)
            )
            update(f"Position close blocked. {reason}")
            if on_close_preflight_blocked is not None:
                on_close_preflight_blocked()
            return False

    # Pick signal type based on user intent.
    if close_positions:
        update("Sending graceful shutdown  bots will close positions")
    else:
        update("Stopping managed bots while keeping positions open")

    stop_workers: list[dict] = []
    stop_errors: list[str] = []
    stop_errors_lock = threading.Lock()
    stop_fatal: BaseException | None = None
    pending = dict.fromkeys(running_bots)
    if pending:
        update("Waiting for " + ", ".join(pending))

    def _stop_worker(bot_name: str, graceful: bool):
        try:
            scope = ({"close_scope": native_scopes[bot_name]}
                     if graceful and previews is not None else {})
            stopped_pid = _stop_bot_process_verified(
                app.bots[bot_name], graceful_close=graceful, **scope,
            )
            if unresolved and (stopped_pid is None or stopped_pid[1] != previews[bot_name].run_id):
                raise RuntimeError("Managed SIM exit could not be verified")
            _release_dead_process_close_locks(stopped_pid)
            with stop_errors_lock:
                pending.pop(bot_name, None)
                if pending:
                    update(f"{len(running_bots) - len(pending)}/{len(running_bots)} stopped. "
                           f"Waiting for {', '.join(pending)}")
        except Exception as e:
            detail = _dialog_exception_text(e)
            with stop_errors_lock:
                stop_errors.append(f"{bot_name}: {detail}")
            import sys as _sys
            stderr = _sys.stderr
            if stderr is not None:
                try:
                    stderr.write(
                        f"[Quit] stop {bot_name} "
                        f"(graceful={graceful}) failed: {detail}\n"
                    )
                except Exception:
                    pass

    for bot in running_bots:
        state, start_error = _launch_owned_dialog_worker(
            lambda bot_name=bot: _stop_worker(bot_name, close_positions),
            name=f"quit-stop-{bot.lower()}",
        )
        if state is not None:
            stop_workers.append(state)
        if start_error is not None:
            with stop_errors_lock:
                stop_errors.append(
                    f"{bot}: stop worker start failed: "
                    f"{_dialog_exception_text(start_error)}"
                )
            if not isinstance(start_error, Exception):
                stop_fatal = start_error
                break

    drain_error = _drain_owned_dialog_workers(stop_workers)
    if stop_fatal is not None:
        raise stop_fatal
    if drain_error is not None:
        raise drain_error

    if stop_errors:
        update("Stop failed - still running or unverified: " + ", ".join(pending or running_bots)
               + ". Application left open.")
        return False

    # Fallback close path: ONLY when user WANTS positions closed.
    # The bot's handler may have failed (network glitch during close)
    #  direct_close_remaining_* is the second-chance net.
    if close_positions:
        update("Verifying and closing remaining positions")
        approved_modes = {}
        if previews is not None:
            try:
                approved_modes = _approved_fallback_modes(app, previews, unresolved)
            except Exception:
                update("Close verification failed - application left open")
                return False
        close_workers: list[dict] = []
        close_errors: list[str] = []
        close_errors_lock = threading.Lock()
        close_fatal: BaseException | None = None

        def _close_worker(bot_name: str):
            try:
                card = app.cards[bot_name]
                if previews is not None:
                    close_modes = approved_modes[bot_name]
                else:
                    from launcher.core.bot_controller import _validated_close_modes_for_action
                    close_modes = _validated_close_modes_for_action(bot_name)

                def _log(severity, msg, _c=card):
                    _post_ui(app, lambda: log_to_card(_c, severity, msg))

                # CROSS is futures-type (is_futures=True)  use the futures
                # close path so realized PnL is booked and futures_state cleared.
                from launcher.config.settings import BOT_META as _BM
                for sim_only in close_modes:
                    scope = ({"authorized_inventory": previews[bot_name].positions(sim_only)}
                             if previews is not None else {})
                    if _BM[bot_name].get("is_futures"):
                        result = direct_close_remaining_futures(
                            _log, sim_only, reason="Application Quit", bot_name=bot_name, **scope)
                    else:
                        result = direct_close_remaining_spot(
                            bot_name, _log, sim_only, reason="Application Quit", **scope)
                    if (
                        not isinstance(result, dict)
                        or not isinstance(result.get("failed"), list)
                    ):
                        raise RuntimeError(
                            "fallback close returned an invalid result"
                        )
                    failed = list(result["failed"])
                    if failed:
                        raise RuntimeError(
                            f"fallback close failed for {', '.join(map(str, failed))}")
            except Exception as e:
                detail = _dialog_exception_text(e)
                with close_errors_lock:
                    close_errors.append(f"{bot_name}: {detail}")
                import sys as _sys
                stderr = _sys.stderr
                if stderr is not None:
                    try:
                        stderr.write(
                            f"[Quit] direct close {bot_name} failed: {detail}\n"
                        )
                    except Exception:
                        pass

        for bot in BOT_ORDER:
            if previews is not None and not approved_modes[bot]:
                continue
            state, start_error = _launch_owned_dialog_worker(
                lambda bot_name=bot: _close_worker(bot_name),
                name=f"quit-close-{bot.lower()}",
            )
            if state is not None:
                close_workers.append(state)
            if start_error is not None:
                with close_errors_lock:
                    close_errors.append(
                        f"{bot}: close worker start failed: "
                        f"{_dialog_exception_text(start_error)}"
                    )
                if not isinstance(start_error, Exception):
                    close_fatal = start_error
                    break

        drain_error = _drain_owned_dialog_workers(close_workers)
        if close_fatal is not None:
            raise close_fatal
        if drain_error is not None:
            raise drain_error
        if close_errors:
            update("Close verification failed  application left open")
            try:
                from tkinter import messagebox
                _post_ui(app, lambda: messagebox.showerror(
                    "Close verification failed",
                    "Some positions could not be verified/closed:\n"
                    + "\n".join(close_errors[:8])
                    + "\n\nApplication was not closed."
                ))
            except Exception:
                pass
            return False

    process_errors: list[str] = []
    for bot_name in BOT_ORDER:
        try:
            if app.bots[bot_name].is_running():
                process_errors.append(bot_name)
        except Exception:
            process_errors.append(f"{bot_name} (unverifiable)")
    if process_errors:
        update("Shutdown aborted - a bot process is still running")
        return False

    msg = ("Managed bots stopped. Positions kept open." if not close_positions
            else "All bots stopped and positions closed.")
    update(f"{msg} Closing application")
    return True

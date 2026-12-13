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

def show_busy_dialog(
    app, title: str, intro: str, worker, *,
    on_definite_prelaunch_failure=None, **worker_kwargs,
) -> None:
    """Modal busy-dialog with progress text.

    Runs ``worker(update_fn)`` in a background thread so the UI doesn't
    freeze. ``update_fn(msg)`` posts a new status line, thread-safe via
    ``.after()``.

    The dialog is informational only  it sits on top of the relevant
    card but does NOT ``grab_set()``, so the other bot cards and sidebar
    controls stay fully operable while the worker runs. The X button is
    disabled until the worker is done so the user can't accidentally
    dismiss a running operation.
    """
    dlg = _ShutdownToplevel(app)
    dlg.title(title)
    dlg.configure(fg_color=COLORS["panel"])
    # NOTE: NO grab_set()  that blocked the entire UI. The dialog is
    # informational, not blocking. Other bot cards remain fully usable.
    dlg.transient(app)
    force_dark_titlebar(dlg)
    dlg.resizable(False, False)
    safe_geometry(dlg, 440, 180, parent=app)
    # Stop the user closing it with X while the worker is running
    dlg.protocol("WM_DELETE_WINDOW", lambda: None)

    ctk.CTkLabel(dlg, text=title,
                  font=ctk.CTkFont(FONT_BODY, 14, "bold"),
                  text_color=COLORS["text"]
                  ).pack(pady=(20, 4))
    ctk.CTkLabel(dlg, text=intro,
                  font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                  text_color=COLORS["text_dim"]
                  ).pack(pady=(0, 12))

    status_var = ctk.StringVar(value="Starting")
    ctk.CTkLabel(dlg, textvariable=status_var,
                  font=ctk.CTkFont(app.mono_font, 11, "bold"),
                  text_color=COLORS["balanced"]
                  ).pack(pady=(0, 12))

    prog = ctk.CTkProgressBar(dlg, mode="indeterminate",
                                 height=4, corner_radius=2,
                                 progress_color=COLORS["balanced"],
                                 fg_color=COLORS["bar_bg"])
    prog.pack(fill="x", padx=30)
    prog.start()

    def update_fn(msg: str) -> None:
        # The worker only enqueues; Tcl is entered by the UI owner thread.
        try:
            _post_ui(app, lambda: status_var.set(msg))
        except Exception:
            pass

    def _run() -> None:
        try:
            worker(update_fn)
        except Exception as e:
            detail = _dialog_exception_text(e)
            print(f"[BusyDialog] worker failed: {detail}")
            update_fn(f"Failed: {detail}")
        finally:
            # Clean up on the main thread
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
    except Exception as exc:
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

def show_spot_stop_dialog(app, name: str, positions: list, *, target=None) -> None:
    """Confirm dialog for stopping a SPOT bot that has open positions.

    Renders immediately with the cached prices from the poller (typically
    30s old) rather than fetching live tickers on the Tk thread (which
    would freeze the UI for ~400ms per position). A lightweight
    " Refresh" button pulls live prices on demand without blocking.

    Options: 'Close all & stop', 'Stop without closing', 'Cancel'.
    """
    import tkinter as tk

    from launcher.core.bot_controller import (
        StopTarget, async_close_and_stop_spot, async_simple_stop,
    )
    target = target or StopTarget.capture(app, name)

    # No sync price refresh here  positions come from the poller cache
    # (30s old), accurate enough for a stop/close decision and without
    # blocking the Tk thread.

    # Dynamic height: ~340px base + 32px per row (clamped to usable screen;
    # the position list scrolls when it would otherwise exceed it).
    calc_height = 340 + (len(positions) * 32)
    dlg_height = max(500, calc_height)

    dlg = _ShutdownToplevel(app)
    dlg.title(f"Stop {name} Bot")
    dlg.configure(fg_color=COLORS["panel"])
    dlg.grab_set()
    dlg.transient(app)
    force_dark_titlebar(dlg)
    safe_geometry(dlg, 620, dlg_height, parent=app)

    btns = AdaptiveActionRow(dlg, fg_color="transparent")
    btns.pack(side="bottom", fill="x", padx=12, pady=8)
    body = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                  scrollbar_button_color=COLORS["border"])
    body.pack(fill="both", expand=True, padx=8, pady=4)

    ctk.CTkLabel(body, text=" Open Positions Detected",
                  font=ctk.CTkFont(FONT_BODY, 16, "bold"),
                  text_color=COLORS["warning"]
                  ).pack(pady=(20, 4), padx=24, anchor="w")

    modes = sorted({str(p.get("mode") or "").upper() for p in positions
                    if isinstance(p, dict) and p.get("mode")})
    if modes == ["LIVE"]:
        mode_lbl = "LIVE"
        mode_color = COLORS["danger"]
    elif modes == ["SIM"]:
        mode_lbl = "SIMULATION"
        mode_color = COLORS["warning"]
    elif modes:
        mode_lbl = "/".join(modes)
        mode_color = COLORS["danger"]
    else:
        sim_mode = app.config[name].get("SIMULATION", True)
        mode_lbl = "SIMULATION" if sim_mode else "LIVE"
        mode_color = COLORS["warning"] if sim_mode else COLORS["danger"]
    sim_mode = (modes == ["SIM"]) if modes else bool(app.config[name].get("SIMULATION", True))

    ctk.CTkLabel(
        body,
        text=f"The {name} bot has {len(positions)} open position(s) in {mode_lbl} mode.",
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        text_color=mode_color, justify="left"
    ).pack(pady=(0, 12), padx=24, anchor="w")

    pos_frame = ctk.CTkScrollableFrame(body, fg_color=COLORS["bg"], corner_radius=8,
                                border_width=1, border_color=COLORS["border"],
                                scrollbar_button_color=COLORS["border"])
    pos_frame.pack(fill="both", expand=True, padx=24, pady=(0, 12))

    hdr = ctk.CTkFrame(pos_frame, fg_color="transparent")
    hdr.pack(fill="x", padx=10, pady=(8, 4))
    for col_name, w in [("Symbol", 80), ("Buy", 90),
                          ("Now", 90), ("PnL %", 80), ("PnL $", 90)]:
        ctk.CTkLabel(hdr, text=col_name,
                      font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                      text_color=COLORS["text_subtle"], width=w, anchor="w"
                      ).pack(side="left")

    ctk.CTkFrame(pos_frame, fg_color=COLORS["border_soft"], height=1
                  ).pack(fill="x", padx=10)

    total_pnl = 0.0
    invalid_total = False
    for p in positions:
        p = normalize_spot_position_view_row(p)
        row = ctk.CTkFrame(pos_frame, fg_color="transparent")
        row.pack(fill="x", padx=10, pady=2)

        sym = p["symbol"]
        buy = p["buy_price"]
        curr = p["current_price"]
        pnl_usdt = p["unrealized_pnl"]
        pnl_pct = p["unrealized_pct"]
        invalid = bool(p.get("invalid_state"))
        if invalid:
            invalid_total = True
        else:
            total_pnl += pnl_usdt

        pnl_color = COLORS["warning"] if invalid else (
            COLORS["success"] if pnl_usdt >= 0 else COLORS["danger"]
        )
        buy_text = "Invalid" if invalid else f"{buy:.6f}"
        current_text = "Invalid" if invalid else f"{curr:.6f}"
        pnl_pct_text = "stale" if invalid else f"{pnl_pct:+.2f}%"
        pnl_usdt_text = "stale" if invalid else f"{pnl_usdt:+.2f}"

        ctk.CTkLabel(row, text=sym, font=ctk.CTkFont(app.mono_font, 11, "bold"),
                      text_color=COLORS["text"], width=80, anchor="w").pack(side="left")
        ctk.CTkLabel(row, text=buy_text,
                      font=ctk.CTkFont(app.mono_font, 10),
                      text_color=COLORS["text_dim"], width=90, anchor="w").pack(side="left")
        ctk.CTkLabel(row, text=current_text,
                      font=ctk.CTkFont(app.mono_font, 10),
                      text_color=COLORS["text"], width=90, anchor="w").pack(side="left")
        ctk.CTkLabel(row, text=pnl_pct_text,
                      font=ctk.CTkFont(app.mono_font, 10, "bold"),
                      text_color=pnl_color, width=80, anchor="w").pack(side="left")
        ctk.CTkLabel(row, text=pnl_usdt_text,
                      font=ctk.CTkFont(app.mono_font, 10, "bold"),
                      text_color=pnl_color, width=90, anchor="w").pack(side="left")

    explanation = (
        "In SIMULATION mode: closes virtual positions and writes "
        "realized PnL to the database."
        if sim_mode else
        " LIVE MODE: market-sells your holdings on the exchange. "
        "This is irreversible and may have slippage!"
    )

    ctk.CTkLabel(body, text=explanation,
                  font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                  text_color=COLORS["text_subtle"],
                  justify="left").pack(padx=24, pady=(0, 4), anchor="w")

    # "Prices as of last poll" note + on-demand refresh button.
    # The poller updates every 30s  these prices are never more than 30s old.
    price_note = ctk.CTkLabel(
        body,
        text=" Prices from last poll  click Refresh to refresh live",
        font=ctk.CTkFont(FONT_BODY, 9),
        text_color=COLORS["text_subtle"],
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
                refreshed = refresh_spot_positions_with_live_prices(
                    list(positions)
                )
            except Exception:
                def _fail():
                    if not refresh_gate.finish(generation):
                        return
                    try:
                        if dlg.winfo_exists():
                            price_note.configure(
                                text=" Refresh failed  using last poll values"
                            )
                    except Exception:
                        pass
                try:
                    if not _post_ui(app, _fail):
                        refresh_gate.finish(generation)
                except Exception:
                    refresh_gate.finish(generation)
                return

            def _apply():
                if not refresh_gate.finish(generation):
                    return
                try:
                    if not dlg.winfo_exists():
                        return
                    price_note.configure(
                        text=_price_refresh_note(refreshed)
                    )
                    # Re-render pos_frame with new data
                    for widget in pos_frame.winfo_children():
                        widget.destroy()
                    hdr2 = ctk.CTkFrame(pos_frame, fg_color="transparent")
                    hdr2.pack(fill="x", padx=10, pady=(8, 4))
                    for col_name, w in [("Symbol", 80), ("Buy", 90),
                                         ("Now", 90), ("PnL %", 80),
                                         ("PnL $", 90)]:
                        ctk.CTkLabel(
                            hdr2, text=col_name,
                            font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                            text_color=COLORS["text_subtle"],
                            width=w, anchor="w"
                        ).pack(side="left")
                    ctk.CTkFrame(
                        pos_frame, fg_color=COLORS["border_soft"], height=1
                    ).pack(fill="x", padx=10)
                    new_total = 0.0
                    new_invalid_total = False
                    for p in refreshed:
                        p = normalize_spot_position_view_row(p)
                        r = ctk.CTkFrame(pos_frame, fg_color="transparent")
                        r.pack(fill="x", padx=10, pady=2)
                        buy2 = p["buy_price"]
                        curr2 = p.get("current_price", buy2)
                        pnl_u = p.get("unrealized_pnl", 0.0)
                        pnl_p = p.get("unrealized_pct", 0.0)
                        invalid = bool(p.get("invalid_state"))
                        if invalid:
                            new_invalid_total = True
                        else:
                            new_total += pnl_u
                        pc = COLORS["warning"] if invalid else (
                            COLORS["success"] if pnl_u >= 0 else COLORS["danger"])
                        buy_text = "Invalid" if invalid else f"{buy2:.6f}"
                        curr_text = "Invalid" if invalid else f"{curr2:.6f}"
                        pnl_pct_text = "stale" if invalid else f"{pnl_p:+.2f}%"
                        pnl_usdt_text = "stale" if invalid else f"{pnl_u:+.2f}"
                        ctk.CTkLabel(r, text=p["symbol"],
                                      font=ctk.CTkFont(app.mono_font, 11, "bold"),
                                      text_color=COLORS["text"],
                                      width=80, anchor="w").pack(side="left")
                        ctk.CTkLabel(r, text=buy_text,
                                      font=ctk.CTkFont(app.mono_font, 10),
                                      text_color=COLORS["text_dim"],
                                      width=90, anchor="w").pack(side="left")
                        ctk.CTkLabel(r, text=curr_text,
                                      font=ctk.CTkFont(app.mono_font, 10),
                                      text_color=COLORS["text"],
                                      width=90, anchor="w").pack(side="left")
                        ctk.CTkLabel(r, text=pnl_pct_text,
                                      font=ctk.CTkFont(app.mono_font, 10, "bold"),
                                      text_color=pc,
                                      width=80, anchor="w").pack(side="left")
                        ctk.CTkLabel(r, text=pnl_usdt_text,
                                      font=ctk.CTkFont(app.mono_font, 10, "bold"),
                                      text_color=pc,
                                      width=90, anchor="w").pack(side="left")
                    refreshed_button_pnl = (
                        "PnL stale" if new_invalid_total
                        else f"{new_total:+.2f} USDT"
                    )
                    close_button.configure(
                        text=f" Close All & Stop ({refreshed_button_pnl})"
                    )
                except (tk.TclError, Exception):
                    pass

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

    action_color = COLORS["danger"] if not sim_mode else COLORS["warning"]
    close_button_pnl = (
        "PnL stale" if invalid_total else f"{total_pnl:+.2f} USDT"
    )
    close_button = keyboard_button(btns,
        text=f" Close All & Stop ({close_button_pnl})",
        height=36, corner_radius=8, width=260,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color=action_color, hover_color=COLORS["panel_hover"],
        text_color="#ffffff",
        command=_close_all_and_stop,
    )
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
    """Confirm dialog for stopping FUTURES when positions are open.

    Renders immediately with cached poller prices rather than fetching
    live tickers on the Tk thread (which would freeze the UI); a  button
    provides on-demand live refresh.

    Options: 'Close all & stop', 'Stop without closing', 'Cancel'.
    """
    import tkinter as tk
    from launcher.core.bot_controller import StopTarget, async_simple_stop

    target = target or StopTarget.capture(app, name)

    # No sync price refresh here  cached poller values (30s old) are
    # accurate enough for a stop decision and don't block the Tk thread.

    calc_height = 340 + (len(positions) * 32)
    dlg_height = max(540, calc_height)

    label = BOT_META.get(name, {}).get("label", name)
    dlg = _ShutdownToplevel(app)
    dlg.title(f"Stop {label} Bot")
    dlg.configure(fg_color=COLORS["panel"])
    dlg.grab_set()
    dlg.transient(app)
    force_dark_titlebar(dlg)
    safe_geometry(dlg, 620, dlg_height, parent=app)

    btns = AdaptiveActionRow(dlg, fg_color="transparent")
    btns.pack(side="bottom", fill="x", padx=12, pady=8)
    body = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                  scrollbar_button_color=COLORS["border"])
    body.pack(fill="both", expand=True, padx=8, pady=4)

    ctk.CTkLabel(body, text=" Open Positions Detected",
                  font=ctk.CTkFont(FONT_BODY, 16, "bold"),
                  text_color=COLORS["warning"]
                  ).pack(pady=(20, 4), padx=24, anchor="w")

    modes = sorted({str(p.get("mode") or "").upper() for p in positions
                    if isinstance(p, dict) and p.get("mode")})
    if modes == ["LIVE"]:
        sim_mode = False
        mode_lbl = "LIVE"
        mode_color = COLORS["danger"]
    elif modes == ["SIM"]:
        sim_mode = True
        mode_lbl = "SIMULATION"
        mode_color = COLORS["warning"]
    elif modes:
        sim_mode = False
        mode_lbl = "/".join(modes)
        mode_color = COLORS["danger"]
    else:
        sim_mode = bool(app.config.get(name, {}).get("SIMULATION", True))
        mode_lbl = "SIMULATION" if sim_mode else "LIVE"
        mode_color = COLORS["warning"] if sim_mode else COLORS["danger"]

    ctk.CTkLabel(
        body,
        text=f"The {label} bot has {len(positions)} open position(s) in {mode_lbl} mode.",
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        text_color=mode_color, justify="left"
    ).pack(pady=(0, 12), padx=24, anchor="w")

    pos_frame = ctk.CTkScrollableFrame(body, fg_color=COLORS["bg"], corner_radius=8,
                                border_width=1, border_color=COLORS["border"],
                                scrollbar_button_color=COLORS["border"])
    pos_frame.pack(fill="both", expand=True, padx=24, pady=(0, 12))

    hdr = ctk.CTkFrame(pos_frame, fg_color="transparent")
    hdr.pack(fill="x", padx=10, pady=(8, 4))
    for col_name, w in [("Symbol", 70), ("Dir", 50), ("Entry", 80),
                          ("Now", 80), ("PnL %", 70), ("PnL $", 80)]:
        ctk.CTkLabel(hdr, text=col_name,
                      font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                      text_color=COLORS["text_subtle"], width=w, anchor="w"
                      ).pack(side="left")

    ctk.CTkFrame(pos_frame, fg_color=COLORS["border_soft"], height=1).pack(fill="x", padx=10)

    total_pnl = 0.0
    invalid_total = False
    for raw_position in positions:
        p = normalize_futures_position_view_row(raw_position)
        row = ctk.CTkFrame(pos_frame, fg_color="transparent")
        row.pack(fill="x", padx=10, pady=2)

        sym = p["symbol"]
        ptype = p["position_type"]
        entry = p["entry_price"]
        curr = p["current_price"]
        pnl_usdt = p["unrealized_pnl"]
        pnl_pct = p["unrealized_pct"]
        invalid = bool(p.get("invalid_state"))
        if invalid:
            invalid_total = True
        else:
            total_pnl += pnl_usdt

        ptype_color = COLORS["warning"] if invalid else (
            COLORS["success"] if ptype == "LONG" else COLORS["danger"]
        )
        pnl_color = COLORS["warning"] if invalid else (
            COLORS["success"] if pnl_usdt >= 0 else COLORS["danger"]
        )
        entry_text = "Invalid" if invalid else f"{entry:.4f}"
        current_text = "Invalid" if invalid else f"{curr:.4f}"
        pnl_pct_text = "stale" if invalid else f"{pnl_pct:+.2f}%"
        pnl_usdt_text = "stale" if invalid else f"{pnl_usdt:+.2f}"
        if p.get("remaining_exposure_unknown") is True:
            pnl_pct_text = pnl_usdt_text = "Unknown"

        ctk.CTkLabel(row, text=sym, font=ctk.CTkFont(app.mono_font, 11, "bold"),
                      text_color=COLORS["text"], width=70, anchor="w").pack(side="left")
        ctk.CTkLabel(row, text=ptype, font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                      text_color=ptype_color, width=50, anchor="w").pack(side="left")
        ctk.CTkLabel(row, text=entry_text,
                      font=ctk.CTkFont(app.mono_font, 10),
                      text_color=COLORS["text_dim"], width=80, anchor="w").pack(side="left")
        ctk.CTkLabel(row, text=current_text,
                      font=ctk.CTkFont(app.mono_font, 10),
                      text_color=COLORS["text_dim"], width=80, anchor="w").pack(side="left")
        ctk.CTkLabel(row, text=pnl_pct_text,
                      font=ctk.CTkFont(app.mono_font, 10, "bold"),
                      text_color=pnl_color, width=70, anchor="w").pack(side="left")
        ctk.CTkLabel(row, text=pnl_usdt_text,
                      font=ctk.CTkFont(app.mono_font, 10, "bold"),
                      text_color=pnl_color, width=80, anchor="w").pack(side="left")

    # Total row
    ctk.CTkFrame(pos_frame, fg_color=COLORS["border_soft"], height=1).pack(
        fill="x", padx=10, pady=(4, 0))
    total_row = ctk.CTkFrame(pos_frame, fg_color="transparent")
    total_row.pack(fill="x", padx=10, pady=(4, 8))
    total_color = COLORS["warning"] if invalid_total else (
        COLORS["success"] if total_pnl >= 0 else COLORS["danger"]
    )
    total_text = "stale" if invalid_total else f"{total_pnl:+.2f} USDT"
    ctk.CTkLabel(total_row, text="TOTAL unrealized PnL:",
                  font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                  text_color=COLORS["text_muted"], anchor="w"
                  ).pack(side="left")
    ctk.CTkLabel(total_row, text=total_text,
                  font=ctk.CTkFont(app.mono_font, 13, "bold"),
                  text_color=total_color, anchor="e"
                  ).pack(side="right")

    if sim_mode:
        explanation = (
            "In SIMULATION mode: closing means the PnL is logged to your trade\n"
            "history at the current market price. No real money is involved.")
    else:
        explanation = (
            " LIVE MODE: closing will fire reduceOnly market orders on the\n"
            "exchange and lock in the current PnL. Slippage may apply!")

    ctk.CTkLabel(body, text=explanation,
                  font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                  text_color=COLORS["text_subtle"],
                  justify="left").pack(padx=24, pady=(0, 4), anchor="w")

    # Price-age note + on-demand live-refresh button.
    price_note_fut = ctk.CTkLabel(
        body,
        text=" Prices from last poll  click Refresh to refresh live",
        font=ctk.CTkFont(FONT_BODY, 9),
        text_color=COLORS["text_subtle"],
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
                current = list(positions)
                if name == "CROSS":
                    from launcher.core.bot_controller import open_positions_for_stop
                    from launcher.core.positions import _cross_live_position_view
                    try:
                        current = open_positions_for_stop(name)
                    except RuntimeError:
                        current = [_cross_live_position_view(row, None)
                                   if row.get("mode") == "LIVE" else row for row in current]
                refreshed = refresh_positions_with_live_prices(current)
            except Exception:
                def _fail():
                    if not refresh_gate.finish(generation):
                        return
                    try:
                        if dlg.winfo_exists():
                            price_note_fut.configure(
                                text=" Refresh failed  using last poll values"
                            )
                    except Exception:
                        pass
                try:
                    if not _post_ui(app, _fail):
                        refresh_gate.finish(generation)
                except Exception:
                    refresh_gate.finish(generation)
                return

            def _apply():
                if not refresh_gate.finish(generation):
                    return
                try:
                    if not dlg.winfo_exists():
                        return
                    price_note_fut.configure(text=_price_refresh_note(refreshed))
                    for widget in pos_frame.winfo_children():
                        widget.destroy()
                    h2 = ctk.CTkFrame(pos_frame, fg_color="transparent")
                    h2.pack(fill="x", padx=10, pady=(8, 4))
                    for col_name, w in [("Symbol", 70), ("Dir", 50),
                                         ("Entry", 80), ("Now", 80),
                                         ("PnL %", 70), ("PnL $", 80)]:
                        ctk.CTkLabel(
                            h2, text=col_name,
                            font=ctk.CTkFont(FONT_BODY, 10, "bold"),
                            text_color=COLORS["text_subtle"],
                            width=w, anchor="w"
                        ).pack(side="left")
                    ctk.CTkFrame(
                        pos_frame, fg_color=COLORS["border_soft"], height=1
                    ).pack(fill="x", padx=10)
                    new_total = 0.0
                    new_invalid_total = False
                    for p in refreshed:
                        p = normalize_futures_position_view_row(p)
                        r = ctk.CTkFrame(pos_frame, fg_color="transparent")
                        r.pack(fill="x", padx=10, pady=2)
                        pt = p.get("position_type", "?")
                        en = p["entry_price"]
                        cu = p["current_price"]
                        pu = p["unrealized_pnl"]
                        pp = p["unrealized_pct"]
                        invalid = bool(p.get("invalid_state"))
                        if invalid:
                            new_invalid_total = True
                        else:
                            new_total += pu
                        ptc = COLORS["warning"] if invalid else (
                            COLORS["success"] if pt == "LONG" else COLORS["danger"]
                        )
                        pc = COLORS["warning"] if invalid else (
                            COLORS["success"] if pu >= 0 else COLORS["danger"]
                        )
                        entry_text = "Invalid" if invalid else f"{en:.4f}"
                        current_text = "Invalid" if invalid else f"{cu:.4f}"
                        pnl_pct_text = "stale" if invalid else f"{pp:+.2f}%"
                        pnl_usdt_text = "stale" if invalid else f"{pu:+.2f}"
                        if p.get("remaining_exposure_unknown") is True:
                            pnl_pct_text = pnl_usdt_text = "Unknown"
                        ctk.CTkLabel(r, text=p.get("symbol", "?"),
                                      font=ctk.CTkFont(app.mono_font, 11, "bold"),
                                      text_color=COLORS["text"], width=70,
                                      anchor="w").pack(side="left")
                        ctk.CTkLabel(r, text=pt,
                                      font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                                      text_color=ptc, width=50,
                                      anchor="w").pack(side="left")
                        ctk.CTkLabel(r, text=entry_text,
                                      font=ctk.CTkFont(app.mono_font, 10),
                                      text_color=COLORS["text_dim"], width=80,
                                      anchor="w").pack(side="left")
                        ctk.CTkLabel(r, text=current_text,
                                      font=ctk.CTkFont(app.mono_font, 10),
                                      text_color=COLORS["text_dim"], width=80,
                                      anchor="w").pack(side="left")
                        ctk.CTkLabel(r, text=pnl_pct_text,
                                      font=ctk.CTkFont(app.mono_font, 10, "bold"),
                                      text_color=pc, width=70,
                                      anchor="w").pack(side="left")
                        ctk.CTkLabel(r, text=pnl_usdt_text,
                                      font=ctk.CTkFont(app.mono_font, 10, "bold"),
                                      text_color=pc, width=80,
                                      anchor="w").pack(side="left")
                    ctk.CTkFrame(
                        pos_frame, fg_color=COLORS["border_soft"], height=1
                    ).pack(fill="x", padx=10, pady=(4, 0))
                    refreshed_total_row = ctk.CTkFrame(
                        pos_frame, fg_color="transparent"
                    )
                    refreshed_total_row.pack(
                        fill="x", padx=10, pady=(4, 8)
                    )
                    refreshed_total_color = (
                        COLORS["warning"] if new_invalid_total else (
                            COLORS["success"] if new_total >= 0
                            else COLORS["danger"]
                        )
                    )
                    refreshed_total_text = (
                        "stale" if new_invalid_total
                        else f"{new_total:+.2f} USDT"
                    )
                    ctk.CTkLabel(
                        refreshed_total_row,
                        text="TOTAL unrealized PnL:",
                        font=ctk.CTkFont(FONT_BODY, 11, "bold"),
                        text_color=COLORS["text_muted"],
                        anchor="w",
                    ).pack(side="left")
                    ctk.CTkLabel(
                        refreshed_total_row,
                        text=refreshed_total_text,
                        font=ctk.CTkFont(app.mono_font, 13, "bold"),
                        text_color=refreshed_total_color,
                        anchor="e",
                    ).pack(side="right")
                    refreshed_button_pnl = (
                        "PnL stale" if new_invalid_total
                        else f"{new_total:+.2f} USDT"
                    )
                    close_button.configure(
                        text=f" Close All & Stop ({refreshed_button_pnl})"
                    )
                except (tk.TclError, Exception):
                    pass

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

    action_color = COLORS["danger"] if not sim_mode else COLORS["warning"]
    close_button_pnl = (
        "PnL stale" if invalid_total else f"{total_pnl:+.2f} USDT"
    )
    close_button = keyboard_button(btns,
        text=f" Close All & Stop ({close_button_pnl})",
        height=36, corner_radius=8, width=260,
        font=ctk.CTkFont(FONT_BODY, 12, "bold"),
        fg_color=action_color, hover_color=COLORS["panel_hover"],
        text_color="#ffffff",
        command=_close_all_and_stop,
    )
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

def show_quit_no_positions_dialog(app, *, previews=None) -> None:
    """Quit dialog when bots are running but no open positions exist."""
    dlg = _ShutdownToplevel(app)
    dlg.title("Quit")
    dlg.configure(fg_color=COLORS["panel"])
    dlg.grab_set()
    dlg.transient(app)
    force_dark_titlebar(dlg)
    safe_geometry(dlg, 440, 220, parent=app)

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
                  ).pack(pady=(4, 16))


    def stop_quit():
        dlg.destroy()
        show_busy_dialog(
            app,
            "Quitting",
            "Stopping all bots and closing application",
            lambda update: async_stop_all_and_quit(
                app, update, close_positions=False, previews=previews,
            ),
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

    keyboard_button(row, text="Stop & Quit",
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
        show_busy_dialog(
            app,
            "Quitting",
            "Closing all positions and shutting down",
            lambda update: async_stop_all_and_quit(
                app, update, close_positions=True, previews=previews,
            ),
        )

    def stop_no_close():
        dlg.destroy()
        show_busy_dialog(
            app,
            "Quitting",
            "Stopping bots (positions kept open)",
            lambda update: async_stop_all_and_quit(
                app, update, close_positions=False, previews=previews,
            ),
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


def async_stop_all_and_quit(app, update, close_positions: bool, *, previews=None) -> None:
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
                    return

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
            )
            if not shutdown_ready:
                return
            shutdown_delay_ms = 500

        def _shutdown_with_barrier_release() -> None:
            try:
                app._shutdown_clean()
            finally:
                barriers.close()

        transferred_to_shutdown = _post_ui_lifecycle(
            app,
            _shutdown_with_barrier_release,
            delay_ms=shutdown_delay_ms,
        )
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
        except Exception:
            update("Close scope or process ownership changed - application left open")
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
        update("Stop failed - bot is still running; application left open")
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

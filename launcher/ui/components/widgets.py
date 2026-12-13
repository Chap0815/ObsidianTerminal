"""
Re-usable widgets shared by the main layout and the bot cards.

* :class:`Tooltip` / :func:`attach_tooltip`  lightweight hover popups
* :class:`MiniBar`  sidebar progress-bar metric (CPU, RAM, GPU, VRAM)
* :class:`ParamRow`  /click-to-edit row used by each bot's parameter editor
* :class:`BadHoursRow`  comma-separated UTC-hour entry field for the
  risk-manager's ``bad_hours`` setting
"""

from __future__ import annotations

import customtkinter as ctk
import tkinter as tk
import tkinter.font as tkfont
import threading
from contextlib import suppress

from launcher.config.settings import COLORS, FONT_BODY, _safe_mono_font
from launcher.core.metrics_service import query_db


#  Resolution-safe geometry helper
#
# CTk scales geometry width/height, while +x+y offsets remain physical pixels.
# winfo_screen*, root coordinates and actual widget dimensions are physical.

_SCREEN_MARGIN = 80  # physical px kept free (taskbar + window chrome)


def enable_keyboard_activation(button) -> None:
    """Give a CTkButton a Tab stop, visible focus and native-style activation.

    CTkButton delegates mouse bindings to its canvas but supplies no keyboard
    activation. Keep that implementation detail here; invoke() respects disabled.
    """
    if getattr(button, "_keyboard_activation_enabled", False):
        return
    target = button._canvas
    button._keyboard_activation_enabled = True
    target.configure(takefocus=1)
    unfocused = {}

    def focus_in(_event):
        unfocused.update(color=button.cget("border_color"),
                         width=button.cget("border_width"))
        button.configure(border_color=COLORS["accent_text"], border_width=2)

    def focus_out(_event):
        if unfocused:
            button.configure(border_color=unfocused["color"],
                             border_width=unfocused["width"])

    def activate(_event):
        button.invoke()
        return "break"

    target.bind("<FocusIn>", focus_in, add="+")
    target.bind("<FocusOut>", focus_out, add="+")
    target.bind("<Return>", activate, add="+")
    target.bind("<space>", activate, add="+")
    button.bind("<Button-1>", lambda _event: target.focus_set(), add="+")


def keyboard_button(*args, **kwargs):
    """Construct the usual CTkButton with keyboard activation enabled once."""
    button = ctk.CTkButton(*args, **kwargs)
    enable_keyboard_activation(button)
    if isinstance(button.master, AdaptiveActionRow):
        # Only this button-only container owns geometry. A later optimizer
        # action must not pack into a parent that already has grid children.
        def pack_action(**options):
            button.master.add_action(button, side=options.get("side", "left"))
        button.pack = pack_action
    return button


def _action_columns(available_width: float, widths: list[float], gap: float = 8) -> int:
    """Use logical widget units; actual frame widths must be unscaled first."""
    if not widths:
        return 1
    return max(1, min(len(widths), int(available_width / (max(widths) + gap))))


class AdaptiveActionRow(ctk.CTkScrollableFrame):
    """Keep modal actions visible when widget scaling exceeds window scaling.

    This frame contains buttons only. keyboard_button's local pack adapter
    registers their order; buttons use grid. The action viewport is capped to
    half the actual window height so even very large DPI/UI factors remain
    scrollable, with keyboard focus bringing each action into view.
    """

    def __init__(self, *args, **kwargs):
        kwargs.setdefault("height", 36)
        kwargs.setdefault("scrollbar_button_color", COLORS["border"])
        super().__init__(*args, **kwargs)
        self._action_specs = []
        self._action_layout = None
        self._action_after = None
        self._action_grid_columns = 0
        self.bind("<Configure>", self._schedule_actions, add="+")
        self.winfo_toplevel().bind("<Configure>", self._window_resized, add="+")
        self._schedule_actions()

    def _window_resized(self, event):
        if event.widget is self.winfo_toplevel():
            self._action_layout = None
            self._schedule_actions()

    def add_action(self, button, *, side="left"):
        self._action_specs = [spec for spec in self._action_specs
                              if spec[0].winfo_exists() and spec[0] is not button]
        spec = (button, float(button.cget("width")),
                float(button.cget("height")), side)
        self._action_specs.append(spec)
        if getattr(button, "_action_focus_owner", None) is not self:
            button._canvas.bind("<FocusIn>", lambda event: self._reveal_action(button), add="+")
            button._action_focus_owner = self
        self._action_layout = None
        self._schedule_actions()

    def _reveal_action(self, button):
        region = self._parent_canvas.bbox("all")
        if not region or region[3] <= region[1]:
            return
        total = region[3] - region[1]
        first, _last = self._parent_canvas.yview()
        visible_top = first * total
        visible_height = self._parent_canvas.winfo_height()
        y = button.winfo_y()
        bottom = y + button.winfo_height()
        if y < visible_top:
            self._parent_canvas.yview_moveto(max(0, y / total))
        elif bottom > visible_top + visible_height:
            self._parent_canvas.yview_moveto(max(0, (bottom - visible_height) / total))

    def _schedule_actions(self, _event=None):
        if self._action_after is None:
            self._action_after = self.after_idle(self._layout_actions)

    def _layout_actions(self):
        self._action_after = None
        self._action_specs = [spec for spec in self._action_specs
                              if spec[0].winfo_exists()]
        if not self._action_specs or self.winfo_width() <= 1:
            return
        ordered = ([spec for spec in self._action_specs if spec[3] != "right"]
                   + list(reversed([spec for spec in self._action_specs
                                    if spec[3] == "right"])))
        scale = float(self._get_widget_scaling())
        available = self.winfo_width() / scale
        columns = _action_columns(available, [spec[1] for spec in ordered])
        cell_width = max(1, available / columns - 8)
        height_cap = max(1, self.winfo_toplevel().winfo_height() / (2 * scale))
        signature = (columns, round(cell_width, 2), scale, round(height_cap, 2),
                     tuple(spec[0] for spec in ordered))
        if signature == self._action_layout:
            return
        self._action_layout = signature
        for column in range(max(self._action_grid_columns, len(ordered))):
            self.grid_columnconfigure(column, weight=1 if column < columns else 0,
                                      minsize=0)
        self._action_grid_columns = len(ordered)
        row_heights = {}
        for index, (button, desired_width, desired_height, _side) in enumerate(ordered):
            width = min(desired_width, cell_width)
            label = getattr(button, "_text_label", None)
            height = desired_height
            if label is not None:
                label.configure(wraplength=max(1, int((width - 20) * scale))
                                if width < desired_width else 0)
                height = max(height, label.winfo_reqheight() / scale + 12)
            button.configure(width=width, height=height)
            button.grid(row=index // columns, column=index % columns,
                        sticky="ew", padx=4, pady=4)
            row_heights[index // columns] = max(row_heights.get(index // columns, 0), height + 8)
        self.configure(height=min(sum(row_heights.values()), height_cap))


def _window_scaling(win) -> float:
    """Effective ctk window-scaling factor for this toplevel (1.0 fallback)."""
    try:
        return float(ctk.ScalingTracker.get_window_scaling(win))
    except Exception:
        return 1.0


def safe_geometry(
    win,
    desired_w: int,
    desired_h: int,
    parent=None,
    center: bool = True,
    margin: int = _SCREEN_MARGIN,
) -> tuple[int, int]:
    """Clamp (desired_w, desired_h) to the usable screen and place ``win`` so it
    is fully on-screen. Sizes are given in scaled units (the same units passed to
    ``geometry("WxH")``). Returns the clamped (w, h) in scaled units.

    * Width/height are capped to (physical screen  margin), converted to scaled
      units so the cap is correct regardless of global widget scaling.
    * When ``center`` is True the window is centered over ``parent`` (or the
      screen if no parent), then the offset is clamped so no edge goes off-screen
      or negative.
    """
    try:
        win.update_idletasks()
    except Exception:
        pass

    scaling = _window_scaling(win) or 1.0
    try:
        phys_sw = win.winfo_screenwidth()
        phys_sh = win.winfo_screenheight()
    except Exception:
        phys_sw, phys_sh = 1920, 1080

    # Usable area in scaled units (geometry strings are scaled units).
    max_w = max(200, int((phys_sw - margin) / scaling))
    max_h = max(200, int((phys_sh - margin) / scaling))

    w = min(int(desired_w), max_w)
    h = min(int(desired_h), max_h)

    phys_w, phys_h = w * scaling, h * scaling
    x = int((phys_sw - phys_w) / 2)
    y = int((phys_sh - phys_h) / 2)

    if center and parent is not None:
        try:
            parent.update_idletasks()
            px = parent.winfo_rootx()
            py = parent.winfo_rooty()
            pw = parent.winfo_width()
            ph = parent.winfo_height()
            if pw > 1 and ph > 1:
                x = int(px + (pw - phys_w) / 2)
                y = int(py + (ph - phys_h) / 2)
        except Exception:
            pass

    x = max(0, min(x, int(phys_sw - phys_w)))
    y = max(0, min(y, int(phys_sh - phys_h)))

    try:
        win.geometry(f"{w}x{h}+{x}+{y}")
    except Exception:
        try:
            win.geometry(f"{w}x{h}")
        except Exception:
            pass
    return w, h


#  Sparkline (mini PnL trend line in each bot card)


class TrainingStatusPanel(ctk.CTkFrame):
    """Compact evidence overview with a bounded detail area in bot cards."""

    DETAIL_HEIGHT = 220

    def __init__(self, parent, *, compact=False, on_research_start=None,
                 on_research_evaluate=None, on_research_finish=None,
                 on_research_cancel=None, on_spot_research_start=None):
        super().__init__(parent, fg_color=COLORS["panel" if compact else "panel_alt"],
                         corner_radius=14 if compact else 12,
                         border_width=1, border_color=COLORS["border"])
        self._compact = compact
        self._cards = ()
        self._on_research_start = on_research_start
        self._on_spot_research_start = on_spot_research_start
        self._on_research_evaluate = on_research_evaluate
        self._on_research_finish = on_research_finish
        self._on_research_cancel = on_research_cancel
        self._research_state = {"state": "idle", "active": False,
                                "resources_closed": False, "run_id": None}
        self._research_finish_notified = None
        self.grid_columnconfigure(0, weight=1)
        ctk.CTkLabel(self, text="Training & model readiness",
                    font=ctk.CTkFont(FONT_BODY, 13, "bold"),
                    text_color=COLORS["text"], anchor="w", justify="left",
                    wraplength=220 if compact else 0).grid(
                        row=0, column=0, sticky="ew", padx=14, pady=(8, 0))
        self.details_visible = False
        action_style = dict(
            height=26, corner_radius=6, font=ctk.CTkFont(FONT_BODY, 11, "bold"),
            fg_color="transparent", hover_color=COLORS["panel_hover"],
            text_color=COLORS["accent_text"], text_color_disabled=COLORS["text_muted"],
            border_width=1, border_color=COLORS["border"],
        )
        self.details_button = keyboard_button(
            self, text="Details", width=90, command=self._toggle_details, **action_style)
        self.details_button.grid(row=0, column=1, sticky="e", padx=12, pady=(8, 0))
        if compact:
            self.body = ctk.CTkScrollableFrame(
                self, width=1, height=1, corner_radius=0, fg_color="transparent",
                scrollbar_button_color=COLORS["border"],
                scrollbar_button_hover_color=COLORS["text_muted"],
            )
            self.body._scrollbar.grid_remove()
            canvas = self.body._parent_canvas
            canvas.configure(takefocus=False)
            for key, direction, unit in (("Up", -20, "units"), ("Down", 20, "units"),
                                         ("Prior", -1, "pages"), ("Next", 1, "pages")):
                canvas.bind(f"<{key}>", lambda _, step=direction, kind=unit:
                            canvas.yview_scroll(step, kind), add="+")
            canvas.bind("<Home>", lambda _: canvas.yview_moveto(0), add="+")
            canvas.bind("<End>", lambda _: canvas.yview_moveto(1), add="+")
        else:
            self.body = ctk.CTkFrame(self, fg_color="transparent", height=1)
        self.body.grid(row=1, column=0, columnspan=2, sticky="ew", padx=8, pady=(4, 6))
        self.cells = []
        self.section_labels = {}
        self._sections = ()
        self._wide_cards = ()
        self._layout_signature = None
        self.body.bind("<Configure>", self._resize, add="+")
        self.research_actions = None
        if any(callback is not None for callback in (
                on_research_start, on_spot_research_start, on_research_evaluate, on_research_cancel)):
            self.research_actions = ctk.CTkFrame(self, fg_color="transparent")
            self.research_actions.grid(row=2, column=0, columnspan=2,
                                       sticky="ew", padx=12, pady=(0, 8))
            action_layout = ({"fill": "x", "pady": (0, 4)} if compact
                             else {"side": "left", "padx": (0, 6)})
            if on_research_start is not None:
                self.research_start_button = keyboard_button(
                    self.research_actions,
                    text="Start TREND SIM Research" if on_spot_research_start is not None else "Start SIM Research",
                    command=on_research_start, **action_style)
                self.research_start_button.pack(**action_layout)
            if on_spot_research_start is not None:
                self.spot_research_start_button = keyboard_button(
                    self.research_actions, text="Start SPOT SIM Research",
                    command=on_spot_research_start, **action_style)
                self.spot_research_start_button.pack(**action_layout)
            if on_research_evaluate is not None:
                self.research_evaluate_button = keyboard_button(
                    self.research_actions, text="Finish Capture & Evaluate",
                    command=on_research_evaluate, **action_style)
                self.research_evaluate_button.pack(**action_layout)
            if on_research_cancel is not None:
                self.research_cancel_button = keyboard_button(
                    self.research_actions, text="Cancel",
                    command=on_research_cancel, **action_style)
                self.research_cancel_button.pack(**action_layout)
            self.set_research_state({})

    def set_research_state(self, snapshot):
        """Accept only bounded display facts; never retain process/path details."""
        value = snapshot if type(snapshot) is dict else {}
        state = value.get("state")
        states = {"idle", "starting", "ready", "requested", "running",
                  "cleanup_pending", "cancelling", "awaiting_exit", "completed",
                  "failed", "cancelled", "expired", "unconfirmed"}
        if type(state) is not str or state not in states:
            state = "unconfirmed"
        run_id = value.get("run_id") if type(value.get("run_id")) is str else None
        self._research_state = {
            "state": state, "run_id": run_id,
            "active": value.get("active") is True,
            "resources_closed": value.get("resources_closed") is True,
            "error_type": (value.get("error_type")[:80]
                           if type(value.get("error_type")) is str else None),
        }
        active = self._research_state["active"]
        if self._on_research_start is not None:
            self.research_start_button.configure(state="disabled" if active else "normal")
        if self._on_spot_research_start is not None:
            self.spot_research_start_button.configure(state="disabled" if active else "normal")
        if self._on_research_evaluate is not None:
            self.research_evaluate_button.configure(
                text=("Finish Capture & Export Corpus" if active and value.get("bot") == "SPOT"
                      else "Finish Capture & Evaluate"),
                state="normal" if active and state == "ready" else "disabled")
        if self._on_research_cancel is not None:
            self.research_cancel_button.configure(state="normal" if active else "disabled")
        if (state == "completed" and not active
                and self._research_state["resources_closed"] and run_id
                and run_id != self._research_finish_notified):
            self._research_finish_notified = run_id
            if self._on_research_finish is not None:
                self._on_research_finish(dict(self._research_state))

    def set_cards(self, cards):
        self._cards = tuple(cards)
        cards = self._cards
        if self._compact and not self.details_visible:
            cards = tuple(card for card in cards
                          if not card.get("section") or card["section"] == "SIM research process")
        changed = len(cards) != len(self.cells)
        wide_cards = tuple(i for i, card in enumerate(cards) if card.get("layout") == "wide")
        if wide_cards != self._wide_cards:
            self._wide_cards = wide_cards
            changed = True
        while len(self.cells) > len(cards):
            frame, _labels = self.cells.pop()
            frame.destroy()
        while len(self.cells) < len(cards):
            frame = ctk.CTkFrame(self.body,
                                 fg_color=COLORS["panel_alt" if self._compact else "panel"],
                                 corner_radius=8)
            labels = []
            for size, weight, color in ((10, "bold", "text_muted"),
                                        (12, "bold", "text"), (10, "normal", "text_dim")):
                label = ctk.CTkLabel(frame, text="", anchor="w", justify="left",
                                    font=ctk.CTkFont(FONT_BODY, size, weight),
                                    text_color=COLORS[color], wraplength=220)
                label.pack(fill="x", padx=10, pady=(4, 0))
                labels.append(label)
            labels[-1].pack_configure(pady=(2, 8))
            if not self.details_visible:
                labels[-1].pack_forget()
            labels[1].pack_configure(pady=(2, 6))
            self.cells.append((frame, labels))
        for (_frame, labels), card in zip(self.cells, cards):
            for label, key in zip(labels, ("title", "value", "detail")):
                if label.cget("text") != card[key]:
                    label.configure(text=card[key])
        sections = tuple((i, card["section"]) for i, card in enumerate(cards)
                         if card.get("section") and (i == 0 or
                            card["section"] != cards[i - 1].get("section")))
        if sections != self._sections:
            for label in self.section_labels.values():
                label.destroy()
            self.section_labels = {
                i: ctk.CTkLabel(self.body, text=title, anchor="w", justify="left",
                    font=ctk.CTkFont(FONT_BODY, 12, "bold"), text_color=COLORS["text"])
                for i, title in sections}
            self._sections = sections
            changed = True
        if changed:
            self._layout_signature = None
            self._layout_cards(self.body.winfo_width() / self._get_widget_scaling())

    def _toggle_details(self):
        """Keep the full evidence within the card when opening details."""
        self.details_visible = not self.details_visible
        if self._compact:
            scrollbar = self.body._scrollbar
            if self.details_visible:
                scrollbar.grid()
            else:
                scrollbar.grid_remove()
            canvas = self.body._parent_canvas
            canvas.configure(takefocus=self.details_visible)
            canvas.yview_moveto(0)
            self.set_cards(self._cards)
        for _frame, labels in self.cells:
            if self.details_visible:
                labels[-1].pack(fill="x", padx=10, pady=(2, 8))
            else:
                labels[-1].pack_forget()
        if self._compact:
            self.after_idle(self._fit_body_height)
        self.details_button.configure(text="Hide details" if self.details_visible else "Details")

    def _resize(self, event):
        self._layout_cards(event.width / self._get_widget_scaling())
        if self._compact:
            self._fit_body_height()

    def _fit_body_height(self):
        content_height = 1 + int(self.body.winfo_reqheight() / self._get_widget_scaling())
        height = min(content_height, self.DETAIL_HEIGHT) if self.details_visible else content_height
        if self.body.cget("height") != height:
            self.body.configure(height=height)

    def _layout_cards(self, width):
        columns = 4 if width >= 800 else 2 if width >= 400 else 1
        wrap = max(60, int(width / columns) - 36)
        signature = (columns, wrap)
        if signature == self._layout_signature:
            return
        self._layout_signature = signature
        for i in range(4):
            self.body.grid_columnconfigure(i, weight=1 if i < columns else 0,
                                           uniform="training" if i < columns else "")
        row, column = 0, 0
        for i, (frame, labels) in enumerate(self.cells):
            if i in self.section_labels:
                row += bool(column)
                self.section_labels[i].grid(row=row, column=0, columnspan=columns,
                                            sticky="ew", padx=6, pady=(10, 2))
                self.section_labels[i].configure(wraplength=max(60, int(width) - 24))
                row, column = row + 1, 0
            span = min(2, columns) if i in self._wide_cards else 1
            if column + span > columns:
                row, column = row + 1, 0
            frame.grid(row=row, column=column, columnspan=span, sticky="nsew", padx=4, pady=4)
            for label in labels:
                label.configure(wraplength=max(60, int(width * span / columns) - 36))
            column += span
            if column == columns:
                row, column = row + 1, 0


class Sparkline(tk.Frame):
    """Small trend line for cumulative PnL over the last trades.

    Display-only widget: draws a list of floats on a tk.Canvas. The color is
    based on the final value (green = positive, red = negative). The refresh
    loop calls ``set_values()`` with data from
    ``metrics_service.get_pnl_sparkline``.

    This intentionally inherits from ``tk.Frame`` instead of ``ctk.CTkFrame``:
    a raw ``tk.Canvas`` below CTkFrame can hit ``TypeError: unsupported operand
    'int'+'str'`` during Tk master setup.
    """

    def __init__(self, parent, width=180, height=34):
        super().__init__(
            parent, bg=COLORS["panel_alt"], highlightthickness=0, bd=0, height=height
        )
        self.pack_propagate(False)
        # Never use self._w / self._h here. Tkinter uses self._w internally as
        # the widget path string; overwriting it breaks child widget creation.
        self._spark_w = width
        self._spark_h = height
        self.canvas = tk.Canvas(
            self, height=height, bg=COLORS["panel_alt"], highlightthickness=0, bd=0
        )
        self.canvas.pack(fill="both", expand=True)
        self._values: list = []
        self.canvas.bind("<Configure>", lambda e: self._redraw())

    def set_values(self, values: list) -> None:
        """Set a new cumulative PnL series (oldest first) and redraw."""
        updated = list(values) if values else []
        if updated == self._values:
            return
        self._values = updated
        self._redraw()

    def _redraw(self) -> None:
        c = self.canvas
        c.delete("all")
        vals = self._values
        try:
            w = c.winfo_width() or self._spark_w
            h = c.winfo_height() or self._spark_h
        except Exception:
            w, h = self._spark_w, self._spark_h
        if not vals or len(vals) < 2 or w < 4 or h < 4:
            # Placeholder: subtle center line when there is no data.
            c.create_line(2, h / 2, w - 2, h / 2, fill=COLORS["border"], width=1)
            return

        pad = 3
        vmin = min(vals)
        vmax = max(vals)
        span = (vmax - vmin) or 1.0
        n = len(vals)
        step_x = (w - 2 * pad) / (n - 1)

        def _x(i):
            return pad + i * step_x

        def _y(v):
            return h - pad - ((v - vmin) / span) * (h - 2 * pad)

        # Color by final curve value.
        last = vals[-1]
        line_color = (
            COLORS["success"]
            if last > 0
            else COLORS["danger"]
            if last < 0
            else COLORS["text_dim"]
        )

        # Draw a subtle zero line if 0 is inside the displayed range.
        if vmin < 0 < vmax:
            zy = _y(0.0)
            c.create_line(
                pad, zy, w - pad, zy, fill=COLORS["border"], width=1, dash=(2, 3)
            )

        # Curve points.
        pts = []
        for i, v in enumerate(vals):
            pts.extend([_x(i), _y(v)])

        # Clear line, no area fill; the fill looked muddy in dense bot cards.
        c.create_line(
            *pts,
            fill=line_color,
            width=2,
            capstyle="round",
            joinstyle="round",
            smooth=False,
        )

        # Small endpoint marker.
        c.create_oval(
            _x(n - 1) - 2,
            _y(last) - 2,
            _x(n - 1) + 2,
            _y(last) + 2,
            fill=line_color,
            outline="",
        )

#  Tooltip


class Tooltip:
    """Lightweight hover tooltip  appears after a short delay when the
    mouse rests on a widget. Uses a borderless ``Toplevel`` so it works
    for any widget type.
    """

    _active_tip: "Tooltip | None" = None  # only one tooltip visible at a time

    def __init__(self, widget, text: str, delay_ms: int = 450):
        self.widget = widget
        self.text = text
        self.delay = delay_ms
        self.tipwin: tk.Toplevel | None = None
        self._after_id = None

        widget.bind("<Enter>", self._schedule, add="+")
        widget.bind("<Leave>", self._hide, add="+")
        widget.bind("<Button>", self._hide, add="+")
        widget.bind("<Destroy>", self._on_destroy, add="+")

    def _schedule(self, _evt=None):
        self._cancel()
        try:
            self._after_id = self.widget.after(self.delay, self._show)
        except Exception:
            pass

    def _cancel(self):
        if self._after_id is not None:
            try:
                self.widget.after_cancel(self._after_id)
            except Exception:
                pass
            self._after_id = None

    def _show(self):
        # Close any previous tooltip
        if Tooltip._active_tip is not None and Tooltip._active_tip is not self:
            with suppress(Exception):
                Tooltip._active_tip._hide()

        if self.tipwin or not self.text:
            return
        try:
            x = self.widget.winfo_rootx() + 14
            y = self.widget.winfo_rooty() + self.widget.winfo_height() + 6
        except Exception:
            return

        tw = tk.Toplevel(self.widget)
        tw.wm_overrideredirect(True)
        try:
            tw.attributes("-topmost", True)
        except Exception:
            pass
        try:
            tw.attributes("-alpha", 0.95)
        except Exception:
            pass
        tw.configure(bg=COLORS["border"])

        # Inner padding via frame for a rounded look
        inner = tk.Frame(tw, bg=COLORS["panel"], padx=10, pady=6)
        inner.pack(padx=1, pady=1)

        tk.Label(
            inner,
            text=self.text,
            font=(FONT_BODY, 10, "bold"),
            fg=COLORS["text"],
            bg=COLORS["panel"],
            justify="left",
            wraplength=320,
        ).pack()

        # Clamp tooltip on-screen (tk.Toplevel here, no ctk scaling  unit=1).
        try:
            sw = tw.winfo_screenwidth()
            sh = tw.winfo_screenheight()
            tw.update_idletasks()
            tw_w = tw.winfo_reqwidth() or 200
            tw_h = tw.winfo_reqheight() or 60
            x = max(0, min(x, sw - tw_w))
            y = max(0, min(y, sh - tw_h))
        except Exception:
            pass
        tw.wm_geometry(f"+{x}+{y}")
        self.tipwin = tw
        Tooltip._active_tip = self

    def _hide(self, _evt=None):
        self._cancel()
        if self.tipwin is not None:
            with suppress(Exception):
                self.tipwin.destroy()
            self.tipwin = None
        if Tooltip._active_tip is self:
            Tooltip._active_tip = None

    def _on_destroy(self, _evt=None):
        self._hide()

    def update_text(self, new_text: str):
        self.text = new_text


def attach_tooltip(widget, text: str, delay_ms: int = 450) -> Tooltip:
    """Convenience helper that constructs a :class:`Tooltip`."""
    return Tooltip(widget, text, delay_ms)


#  MiniBar (sidebar system monitor)


class MiniBar(ctk.CTkFrame):
    """Compact "label + value + progress bar" sidebar row."""

    def __init__(self, parent, label, color, width=160, height=28):
        # A label and a 6px bar cannot fit inside the legacy 20px caller height.
        super().__init__(parent, fg_color="transparent", height=max(32, height))
        self.pack_propagate(False)
        top_row = ctk.CTkFrame(self, fg_color="transparent")
        top_row.pack(fill="x", pady=(0, 2))
        ctk.CTkLabel(
            top_row,
            text=label,
            font=ctk.CTkFont(FONT_BODY, 12, "bold"),
            text_color=COLORS["text_muted"],
            anchor="w",
            height=18,
        ).pack(side="left")
        self.value_var = ctk.StringVar(value="")
        ctk.CTkLabel(
            top_row,
            textvariable=self.value_var,
            font=ctk.CTkFont(_safe_mono_font(), 12, "bold"),
            text_color=COLORS["text"],
            anchor="e",
            height=18,
        ).pack(side="right")
        self.bar = ctk.CTkProgressBar(
            self,
            height=6,
            corner_radius=3,
            progress_color=color,
            fg_color=COLORS["bar_bg"],
        )
        self.bar.pack(fill="x", pady=(2, 0))
        self.bar.set(0)
        self.color = color

    def update_value(self, percent, suffix="%", subtitle=None):
        if percent is None:
            self.value_var.set("")
            self.bar.set(0)
            return
        if subtitle:
            self.value_var.set(f"{subtitle}")
        else:
            self.value_var.set(f"{percent:.0f}{suffix}")
        self.bar.set(min(1.0, percent / 100.0))
        if percent > 85:
            self.bar.configure(progress_color=COLORS["danger"])
        elif percent > 65:
            self.bar.configure(progress_color=COLORS["warning"])
        else:
            self.bar.configure(progress_color=self.color)


#  ParamRow (one row of the bot's parameter editor)

_PARAM_LABEL_OVERRIDES = {
    "Pos. Size (USDT/coin)": "Pos Size",
    "Pos. Size (USD)": "Pos Size",
    "Margin (USDT)": "Margin",
    "Margin / Trade": "Margin",
    "Kelly Cap (USDT)": "Kelly Cap",
    "Max Open Trades": "Max Open",
    "Max Positions": "Max Pos",
    "Activation TP": "Activation",
    "Trailing Distance": "Trail Dist",
    "Post-Partial Trail": "Post Trail",
    "Breakeven At": "BE At",
    "Partial Close": "Partial",
    "Daily Loss Limit": "Daily Loss",
    "Hard Loss Mult": "Hard Mult",
    "Liq Safety Buffer": "Liq Safety",
    "Scan Interval": "Scan",
    "Monitor Interval": "Monitor",
    "SL Cooldown": "SL Cooldown",
    "Momentum Window": "Mom Window",
    "Momentum Loss": "Mom Loss",
    "Coins per side": "Coins/Side",
    "Max Gross Exposure": "Gross Cap",
    "Rebalance every": "Rebalance",
    "Universe size": "Universe",
    "Min Volume": "Min Vol",
    "Base Capital": "Capital",
    "Per-Leg Stop": "Leg Stop",
    "Blocked Hours": "Blocked",
    "Trend Sensitivity": "Sensitivity",
    "Exit Threshold": "Exit Vote",
    "Check Interval": "Check",
    "Disaster Stop": "Disaster",
    "Vol-Targeting (0/1)": "Vol Target",
    "Vol Lookback": "Vol Look",
    "Failed Entry Stop": "Fail Stop",
    "Failed Entry Age": "Fail Age",
    "Failed Entry MFE": "Fail MFE",
    "Failed Entry Loss": "Fail Loss",
    "Pre-Act Stop": "Pre Stop",
    "Giveback %": "Giveback",
    "Pre-Act MFE": "Pre MFE",
    "Signal Check": "Signal",
    "Vote to Enter": "Vote In",
    "Stale Exit Limit": "Stale Exit",
}


def _compact_param_label(label: str) -> str:
    return _PARAM_LABEL_OVERRIDES.get(label, label)


def _measure_text_px(family: str, size: int, weight: str, text: str) -> int:
    try:
        return int(tkfont.Font(family=family, size=size, weight=weight).measure(text))
    except Exception:
        return max(1, len(str(text)) * max(6, size // 2))


def _ellipsize_text(text: str, max_px: int, family: str, size: int, weight: str) -> str:
    if max_px <= 0:
        return text
    try:
        measure = tkfont.Font(family=family, size=size, weight=weight).measure
    except tk.TclError:
        measure = lambda value: max(1, len(value) * max(6, size // 2))
    if measure(text) <= max_px:
        return text
    ellipsis = "..."
    available = max_px - measure(ellipsis)
    if available <= 0:
        return ellipsis
    out = ""
    for ch in text:
        nxt = out + ch
        if measure(nxt) > available:
            break
        out = nxt
    return (out.rstrip() + ellipsis) if out else ellipsis


class ParamRow(ctk.CTkFrame):
    """One editable numeric parameter:

    * ```` / ``+`` buttons step by ``step`` clamped to ``[vmin, vmax]``
    * The numeric value is also click-to-edit (opens a tiny modal)
    * Calls ``on_change(key, value)`` on any change
    """

    def __init__(
        self,
        parent,
        mono_font,
        key,
        label,
        value,
        step,
        vmin,
        vmax,
        fmt,
        unit,
        accent,
        on_change,
        tooltip: str = "",
    ):
        super().__init__(parent, fg_color="transparent", height=32)
        self.pack_propagate(False)
        self.grid_propagate(False)
        # Label takes the main space; controls fixed on the right
        self.grid_columnconfigure(0, weight=1)
        self.key = key
        self.value = value
        self.step = step
        self.vmin = vmin
        self.vmax = vmax
        self.fmt = fmt
        self.unit = unit
        self.on_change = on_change
        self.mono_font = mono_font
        self.accent = accent
        self._label_display = _compact_param_label(label)
        self._label_font_family = FONT_BODY
        self._label_font_size = 12
        self._label_font_weight = "bold"
        display_label = self._label_display
        tooltip_text = tooltip
        if display_label != label:
            tooltip_text = f"{label}\n{tooltip}" if tooltip else label

        self.label_widget = ctk.CTkLabel(
            self,
            text=display_label,
            font=ctk.CTkFont(FONT_BODY, 12, "bold"),
            text_color=COLORS["text_dim"],
            anchor="w",
            justify="left",
            width=20,
            cursor="question_arrow" if tooltip_text else "",
        )
        self.label_widget.grid(row=0, column=0, sticky="ew", padx=(0, 3))
        self.label_widget.bind("<Configure>", self._update_label_ellipsis)

        if tooltip_text:
            attach_tooltip(self.label_widget, tooltip_text, delay_ms=600)

        # Compact controls  buttons directly next to the value, NO
        # container box.
        # fmt: off - compact source form is guarded by the UI regression suite.
        keyboard_button(self, text="-", width=18, height=24,
                      font=ctk.CTkFont(FONT_BODY, 13, "bold"),
                      fg_color=COLORS["bg"], hover_color=COLORS["panel_hover"],
                      text_color=COLORS["text_dim"], corner_radius=4,
                      command=self._decrement
                      ).grid(row=0, column=1, padx=(0, 1))
        # fmt: on

        self.value_var = ctk.StringVar(value=self._format_value(value))
        self.value_lbl = ctk.CTkLabel(
            self,
            textvariable=self.value_var,
            font=ctk.CTkFont(mono_font, 13, "bold"),
            text_color=COLORS["text"],
            width=self._value_width(),
            height=24,
            fg_color=COLORS["bg"],
            corner_radius=4,
            cursor="hand2",
        )
        self.value_lbl.grid(row=0, column=2, padx=0)
        self.value_lbl.bind("<Button-1>", lambda e: self._open_edit())
        attach_tooltip(self.value_lbl, "Click to enter exact value", delay_ms=800)

        keyboard_button(
            self,
            text="+",
            width=18,
            height=24,
            font=ctk.CTkFont(FONT_BODY, 13, "bold"),
            fg_color=COLORS["bg"],
            hover_color=COLORS["panel_hover"],
            text_color=COLORS["text_dim"],
            corner_radius=4,
            command=self._increment,
        ).grid(row=0, column=3, padx=(1, 0))

    def _format_value(self, v):
        try:
            num = float(v)
            if self.unit == "$" and abs(num) >= 1_000_000:
                return f"{num / 1_000_000:g}M $"
        except (TypeError, ValueError):
            pass
        return f"{v:{self.fmt}}{self.unit}"

    def _value_width(self) -> int:
        values = [self.value, self.vmin, self.vmax]
        samples = []
        for val in values:
            try:
                samples.append(self._format_value(val))
            except Exception:
                pass
        samples.extend(["-500$", "100M $", "1000d"])
        measured = max(_measure_text_px(self.mono_font, 13, "bold", s) for s in samples)
        return max(56, min(86, measured + 16))

    def _update_label_ellipsis(self, event=None):
        width = getattr(event, "width", 0) or self.label_widget.winfo_width()
        text = _ellipsize_text(
            self._label_display,
            max(36, width - 2),
            self._label_font_family,
            self._label_font_size,
            self._label_font_weight,
        )
        if self.label_widget.cget("text") != text:
            self.label_widget.configure(text=text)

    def _increment(self):
        new_val = round(self.value + self.step, 4)
        if new_val <= self.vmax:
            self.value = new_val
            self.value_var.set(self._format_value(new_val))
            self.on_change(self.key, new_val)
            self._flash()

    def _decrement(self):
        new_val = round(self.value - self.step, 4)
        if new_val >= self.vmin:
            self.value = new_val
            self.value_var.set(self._format_value(new_val))
            self.on_change(self.key, new_val)
            self._flash()

    def _flash(self):
        self.value_lbl.configure(text_color=COLORS["warning"])
        self.after(
            400,
            lambda: (
                self.value_lbl.configure(text_color=COLORS["text"])
                if self.value_lbl.winfo_exists()
                else None
            ),
        )

    def set_value(self, v):
        self.value = v
        self.value_var.set(self._format_value(v))

    def _open_edit(self):
        root = self.winfo_toplevel()
        dlg = ctk.CTkToplevel(root)
        dlg.title("Edit value")
        dlg.configure(fg_color=COLORS["panel"])
        dlg.resizable(False, False)
        dlg.grab_set()
        dlg.transient(root)
        safe_geometry(dlg, 280, 180, parent=root)

        btns = AdaptiveActionRow(dlg, fg_color="transparent")
        btns.pack(side="bottom", fill="x", padx=12, pady=8)
        body = ctk.CTkScrollableFrame(dlg, fg_color="transparent",
                                      scrollbar_button_color=COLORS["border"])
        body.pack(fill="both", expand=True, padx=8, pady=4)

        ctk.CTkLabel(
            body,
            text="Enter value",
            font=ctk.CTkFont(FONT_BODY, 13, "bold"),
            text_color=COLORS["text"],
        ).pack(pady=(20, 4))

        ctk.CTkLabel(
            body,
            text=f"Range: {self.vmin:{self.fmt}} - {self.vmax:{self.fmt}}{self.unit}",
            font=ctk.CTkFont(FONT_BODY, 11, "bold"),
            text_color=COLORS["text_muted"],
        ).pack(pady=(0, 12))

        entry = ctk.CTkEntry(
            body,
            width=180,
            height=36,
            corner_radius=6,
            font=ctk.CTkFont(self.mono_font, 14, "bold"),
            fg_color=COLORS["bg"],
            border_color=self.accent,
            text_color=COLORS["text"],
            justify="center",
        )
        entry.pack(fill="x", padx=12)
        entry.insert(0, f"{self.value:{self.fmt}}")
        entry.select_range(0, "end")
        entry.focus()

        err_lbl = ctk.CTkLabel(
            body,
            text="",
            font=ctk.CTkFont(FONT_BODY, 10, "bold"),
            text_color=COLORS["danger"],
        )
        err_lbl.pack(pady=(4, 0))

        def _apply(*args):
            from math import isfinite

            txt = entry.get().strip().replace(",", ".")
            try:
                val = float(txt)
            except ValueError:
                err_lbl.configure(text="Not a valid number")
                return
            if not isfinite(val):
                err_lbl.configure(text="Not a valid number")
                return
            if val < self.vmin or val > self.vmax:
                err_lbl.configure(text="Out of range")
                return
            val = round(val, 4)
            self.value = val
            self.value_var.set(self._format_value(val))
            self.on_change(self.key, val)
            self._flash()
            dlg.destroy()

        def _cancel(*args):
            dlg.destroy()


        keyboard_button(
            btns,
            text="Apply",
            width=80,
            height=30,
            corner_radius=6,
            font=ctk.CTkFont(FONT_BODY, 11, "bold"),
            fg_color=self.accent,
            hover_color=COLORS["panel_hover"],
            text_color="#ffffff",
            command=_apply,
        ).pack(side="left", padx=4)

        keyboard_button(
            btns,
            text="Cancel",
            width=80,
            height=30,
            corner_radius=6,
            font=ctk.CTkFont(FONT_BODY, 11, "bold"),
            fg_color="transparent",
            hover_color=COLORS["panel_hover"],
            text_color=COLORS["text_dim"],
            border_width=1,
            border_color=COLORS["border"],
            command=_cancel,
        ).pack(side="left", padx=4)

        entry.bind("<Return>", _apply)
        entry.bind("<Escape>", _cancel)


#  BadHoursRow (risk-manager UTC hour blocklist)


class BadHoursRow(ctk.CTkFrame):
    """Text-entry row for the risk-manager's ``bad_hours`` parameter.

    Stored as a comma-separated hour list in the ``bot_params`` DB
    table (e.g. ``"2,3,14"``). Hours are interpreted in the user's
    local timezone (BOT_TIMEZONE env var), so a Chinese user entering
    "19" blocks 19:00 CST locally, not 19:00 UTC.

    The widget makes this explicit in three places:
    1. The label says "Blocked Hours" + a "Local" badge with the TZ
    2. Hover tooltip explains the local-time semantics
    3. Learning system writes local-tz hours back to this same field
    """

    _io_slots = threading.BoundedSemaphore(2)

    @staticmethod
    def _get_tz_label() -> str:
        """Return short timezone label for the badge  e.g. 'CST', 'CEST', 'UTC'."""
        import os as _os

        tz_name = _os.getenv("BOT_TIMEZONE", "UTC").strip()
        if tz_name == "UTC":
            return "UTC"
        # Map common IANA names to short labels
        short = {
            "Asia/Shanghai": "CST+8",
            "Asia/Hong_Kong": "HKT",
            "Asia/Singapore": "SGT",
            "Asia/Tokyo": "JST",
            "Asia/Seoul": "KST",
            "Asia/Kolkata": "IST",
            "Asia/Dubai": "GST",
            "Europe/Berlin": "CET",
            "Europe/Paris": "CET",
            "Europe/London": "GMT/BST",
            "Europe/Moscow": "MSK",
            "America/New_York": "EST/EDT",
            "America/Chicago": "CST/CDT",
            "America/Denver": "MST/MDT",
            "America/Los_Angeles": "PST/PDT",
            "America/Sao_Paulo": "BRT",
            "Australia/Sydney": "AEST",
        }
        return short.get(tz_name, "Local")

    _TZ_TOOLTIP = (
        "Hours when the bot will NOT open new trades.\n"
        "Comma-separated, 023 format  e.g.  2,3,14,22\n"
        "\n"
        "Hours are in your LOCAL timezone (set in .env: BOT_TIMEZONE).\n"
        "Default for new installs: Asia/Shanghai (UTC+8).\n"
        "\n"
        "Examples (your local clock):\n"
        "  Block evening 22:0023:00  enter  22,23\n"
        "  Block midday  12:0013:00  enter  12,13\n"
        "\n"
        "Auto-learning: after 30+ trades, the bot detects which\n"
        "hours produced losses and adds them automatically  in\n"
        "your local timezone, so the numbers always make sense."
    )

    def __init__(self, parent, bot_name: str, accent: str, mono_font: str, *,
                 post_ui=None, critical_workers=None, write_blocker=None):
        super().__init__(parent, fg_color="transparent", height=56 if post_ui else 30)
        self.pack_propagate(False)
        self.grid_propagate(False)
        self.grid_columnconfigure(0, weight=1)

        self.bot_name = bot_name
        self.accent = accent
        self.mono_font = mono_font
        self._post_ui = post_ui
        self._critical_workers = critical_workers
        self._write_blocker = write_blocker
        self._read_pending = False
        self._read_retry = None
        self._loaded_value = None
        self._edit_revision = 0
        self._write_pending = False
        self._close_prompt_open = False
        self._feedback_timer = None

        #  Label (left)
        lbl_frame = ctk.CTkFrame(self, fg_color="transparent")
        lbl_frame.grid(row=0, column=0, sticky="w")

        self.label_widget = ctk.CTkLabel(
            lbl_frame,
            text="Blocked",
            font=ctk.CTkFont(FONT_BODY, 12, "bold"),
            text_color=COLORS["text_dim"],
            anchor="w",
            cursor="question_arrow",
        )
        self.label_widget.pack(side="left")

        # Local timezone badge (shows e.g. "CST+8", "CET", "UTC")
        tz_label = self._get_tz_label()
        utc_badge = ctk.CTkLabel(
            lbl_frame,
            text=f" {tz_label} ",
            font=ctk.CTkFont(FONT_BODY, 9, "bold"),
            text_color="#ffffff",
            fg_color=COLORS["warning"],
            corner_radius=4,
            width=0,
            height=16,
            cursor="question_arrow",
        )
        utc_badge.pack(side="left", padx=(4, 0))

        attach_tooltip(self.label_widget, self._TZ_TOOLTIP, delay_ms=400)
        attach_tooltip(utc_badge, self._TZ_TOOLTIP, delay_ms=400)

        #  Entry (right)
        self._var = ctk.StringVar(value=self._read_from_db() if post_ui is None else "")
        self._entry = ctk.CTkEntry(
            self,
            textvariable=self._var,
            width=104,
            height=24,
            corner_radius=4,
            font=ctk.CTkFont(mono_font, 12, "bold"),
            fg_color=COLORS["bg"],
            border_color=COLORS["border"],
            text_color=COLORS["text"],
            placeholder_text="e.g. 2,3,14",
            justify="center",
        )
        self._entry.grid(row=0, column=1, padx=(4, 0))
        self._entry.bind("<Return>", self._commit)
        if post_ui is None:
            self._entry.bind("<FocusOut>", self._commit)
            save_hint = "Press Enter or click away to save (values in local time)"
        else:
            self._var.trace_add("write", self._record_edit)
            self._save_button = keyboard_button(
                self, text="Save hours", width=90, height=24,
                state="disabled", command=self._commit,
            )
            self._save_button.grid(row=0, column=2, padx=(6, 0))
            save_hint = "Press Enter or choose Save hours (values in local time)"
        attach_tooltip(
            self._entry, save_hint, delay_ms=600,
        )

        self._err_lbl = ctk.CTkLabel(
            self,
            text="",
            font=ctk.CTkFont(FONT_BODY, 9, "bold"),
            text_color=COLORS["danger"],
        )
        self._err_lbl.grid(row=1, column=0, columnspan=3, sticky="w", pady=(1, 0))
        if post_ui is not None:
            self._entry.configure(state="disabled")
            self._err_lbl.configure(text="Loading blocked hours…")
            self.refresh()

    #  DB helpers

    def _read_from_db(self) -> str:
        rows = query_db(
            "SELECT param_value FROM bot_params WHERE bot_name=? AND param_name=?",
            (self.bot_name, "bad_hours"),
        )
        return rows[0][0] if rows else ""

    def refresh(self) -> None:
        """Pull the latest value from the DB (called by the UI poll cycle)."""
        focused = self.focus_get()
        while focused is not None:
            if focused is self._entry:
                return
            focused = getattr(focused, "master", None)
        if getattr(self, "_post_ui", None) is not None:
            self._refresh_async()
            return
        self._var.set(self._read_from_db())
        self._err_lbl.configure(text="")

    def _refresh_async(self) -> None:
        if (self._read_pending or self._read_retry is not None
                or self._write_pending or self._has_edit()):
            return
        if not self._io_slots.acquire(blocking=False):
            self._retry_read(125)
            return
        self._read_pending = True
        revision = self._edit_revision

        def finish(value):
            if not self.winfo_exists():
                return
            self._read_pending = False
            if self._write_pending or self._edit_revision != revision or self._has_edit():
                return
            focused = self.focus_get()
            while focused is not None:
                if focused is self._entry:
                    return
                focused = getattr(focused, "master", None)
            if value is None:
                self._err_lbl.configure(text="Blocked hours unavailable. Retrying…")
                self._retry_read(1_000)
                return
            self._loaded_value = value
            self._var.set(value)
            self._entry.configure(state="normal")
            self._save_button.configure(state="normal")
            self._err_lbl.configure(text="")

        def read():
            try:
                value = self._read_from_db()
            except Exception:
                value = None
            finally:
                self._io_slots.release()
            self._post_ui(lambda: finish(value))

        from bot_utils.runtime_threads import thread_definitely_never_started

        thread = None
        try:
            thread = threading.Thread(target=read, name=f"ui-hours-{self.bot_name}", daemon=True)
            thread.start()
        except Exception:
            if thread is None or thread_definitely_never_started(thread):
                self._io_slots.release()
                finish(None)

    def _retry_read(self, delay_ms: int) -> None:
        def retry():
            self._read_retry = None
            self._refresh_async()

        self._read_retry = self.after(delay_ms, retry)

    def destroy(self) -> None:
        if self._read_retry is not None:
            self.after_cancel(self._read_retry)
            self._read_retry = None
        if self._feedback_timer is not None:
            self.after_cancel(self._feedback_timer)
            self._feedback_timer = None
        super().destroy()

    @property
    def write_pending(self) -> bool:
        return self._write_pending

    def _record_edit(self, *_args) -> None:
        self._edit_revision += 1

    def _has_edit(self) -> bool:
        return self._loaded_value is not None and self._var.get().strip() != self._loaded_value

    def request_close(self, after_save) -> bool:
        """Return True for an immediate close, or defer until a chosen save succeeds."""
        if self._write_pending:
            self._err_lbl.configure(text="Blocked hours are still saving. Please wait.")
            return False
        if self._close_prompt_open:
            return False
        if not self._has_edit():
            return True
        from tkinter import messagebox

        self._close_prompt_open = True
        try:
            answer = messagebox.askyesnocancel(
                "Unsaved blocked hours",
                "Save the blocked hours before closing?\n\n"
                "Yes saves the edit. No discards it. Cancel keeps the editor open.",
                parent=self.winfo_toplevel(),
            )
        finally:
            self._close_prompt_open = False
        if answer is True:
            self._commit(after_save=after_save)
        return answer is False

    #  Validation & save

    def _commit(self, _evt=None, *, after_save=None):
        raw = self._var.get().strip()
        asynchronous = getattr(self, "_post_ui", None) is not None
        if asynchronous and (
            not self._has_edit() or self._write_pending or self._close_prompt_open
        ):
            return
        clean = ""
        if raw:
            try:
                hours = [int(h.strip()) for h in raw.split(",") if h.strip()]
                if not hours:
                    raise ValueError("empty after parse")
                out_of_range = [h for h in hours if not 0 <= h <= 23]
                if out_of_range:
                    raise ValueError(f"out of range: {out_of_range}")
            except ValueError as exc:
                BadHoursRow._show_error(self, f"{exc} (use 0–23, comma-separated)")
                return
            clean = ",".join(str(h) for h in sorted(set(hours)))
        if asynchronous:
            self._write_async(clean, after_save)
            return
        if raw:
            self._var.set(clean)
        if self._write_to_db(clean) is True:
            self._loaded_value = clean
            self._flash_ok()

    def _show_error(self, message: str) -> None:
        self._err_lbl.configure(text=message)
        self._entry.configure(border_color=COLORS["danger"])

    def _write_async(self, value: str, after_save) -> None:
        if self._critical_workers is None:
            self._show_error("Blocked hours cannot be saved in this window.")
            return
        blocked = self._write_blocker() if self._write_blocker is not None else None
        if blocked:
            self._show_error(str(blocked))
            return
        revision = self._edit_revision
        self._write_pending = True
        self._save_button.configure(state="disabled")
        self._err_lbl.configure(text="Saving blocked hours…")
        name = f"save-blocked-hours-{self.bot_name}"
        entered = threading.Event()

        def finish(error=None):
            if not self.winfo_exists():
                return
            self._write_pending = False
            self._save_button.configure(state="normal")
            if error is not None:
                self._show_error(f"Blocked hours save failed: {error}")
                return
            self._loaded_value = value
            if revision != self._edit_revision:
                self._err_lbl.configure(text="Blocked hours saved. Review the new edit.")
                return
            self._var.set(value)
            if after_save is not None:
                after_save()
            else:
                self._flash_ok()

        def write():
            entered.set()
            error = None
            try:
                from core.database import close_thread_local_conn

                try:
                    self._persist_value(self.bot_name, value)
                finally:
                    close_thread_local_conn()
            except Exception as exc:
                error = exc
            self._post_ui(lambda: finish(error))

        try:
            self._critical_workers.start(write, name=name)
        except Exception as exc:
            if not entered.is_set() and name not in self._critical_workers.active_names():
                finish(exc)

    @staticmethod
    def _persist_value(bot_name: str, value: str) -> None:
        from core.database import set_param

        result = set_param(
            bot_name, "bad_hours", value, f"Gesperrte Stunden (lokal): {value or 'keine'}",
        )
        if result is not None:
            raise RuntimeError("parameter save returned an unexpected acknowledgement")

    def _write_to_db(self, value: str) -> bool:
        try:
            BadHoursRow._persist_value(self.bot_name, value)
            return True
        except Exception as exc:
            self._err_lbl.configure(text=f"DB error: {exc}")
            self._entry.configure(border_color=COLORS["danger"])
            return False

    def _flash_ok(self) -> None:
        self._err_lbl.configure(text="")
        self._entry.configure(border_color=COLORS["success"])

        def reset_color():
            self._feedback_timer = None
            if self._entry.winfo_exists() and not self._err_lbl.cget("text"):
                self._entry.configure(border_color=COLORS["border"])

        if getattr(self, "_feedback_timer", None) is not None:
            self.after_cancel(self._feedback_timer)
        self._feedback_timer = self.after(800, reset_color)

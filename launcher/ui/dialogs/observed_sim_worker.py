"""Explicit setup for the FUTURES SIM training worker."""

import re
from tkinter import filedialog

import customtkinter as ctk

from launcher.config.settings import COLORS, FONT_BODY, _safe_mono_font
from launcher.ui.components.widgets import keyboard_button, safe_geometry


def ask_observed_sim_worker(app, *, initial=None) -> dict | None:
    """Collect worker inputs without opening a snapshot or starting a process."""
    dialog = ctk.CTkToplevel(app)
    dialog.title("FUTURES SIM training")
    dialog.transient(app)
    dialog.configure(fg_color=COLORS["panel"])
    form = ctk.CTkFrame(dialog, fg_color="transparent")
    form.pack(fill="both", expand=True, padx=18, pady=14)
    form.grid_columnconfigure(1, weight=1)
    ctk.CTkLabel(
        form, text="FUTURES SIM training worker", anchor="w",
        font=ctk.CTkFont(FONT_BODY, 16, "bold"), text_color=COLORS["text"],
    ).grid(row=0, column=0, columnspan=3, sticky="ew")
    ctk.CTkLabel(
        form, text="The worker checks for new SIM data until you stop it.",
        anchor="w", text_color=COLORS["text_muted"],
    ).grid(row=1, column=0, columnspan=3, sticky="ew", pady=(0, 8))
    initial = initial or {}
    paths = {
        "snapshot_root": "Snapshot folder",
        "workspace": "Workspace",
        "output_root": "Report folder",
        "registry_root": "Fit registry",
    }
    fields = {}

    def browse(key):
        selected = filedialog.askdirectory(parent=dialog, title=paths[key], mustexist=True)
        if selected and dialog.winfo_exists():
            fields[key].set(selected)

    for row, (key, label) in enumerate(paths.items(), start=2):
        fields[key] = ctk.StringVar(master=dialog, value=initial.get(key, ""))
        ctk.CTkLabel(form, text=label, anchor="w").grid(
            row=row, column=0, sticky="w", padx=(0, 10))
        ctk.CTkEntry(form, textvariable=fields[key]).grid(
            row=row, column=1, sticky="ew", pady=4)
        keyboard_button(form, text="Browse…", width=84, command=lambda k=key: browse(k)).grid(
            row=row, column=2, padx=(8, 0))

    ctk.CTkLabel(form, text="Deployment manifest SHA-256", anchor="w").grid(
        row=6, column=0, columnspan=3, sticky="ew", pady=(6, 0))
    digest = ctk.CTkEntry(form, font=ctk.CTkFont(_safe_mono_font(), 13))
    digest.grid(row=7, column=0, columnspan=3, sticky="ew")
    digest.insert(0, initial.get("manifest_sha256", ""))
    error = ctk.CTkLabel(form, text="", anchor="w", text_color=COLORS["danger"])
    error.grid(row=8, column=0, columnspan=3, sticky="ew", pady=(2, 4))
    result = None

    def start():
        nonlocal result
        values = {key: field.get().strip() for key, field in fields.items()}
        for key, value in values.items():
            if not value:
                error.configure(text=f"Choose a folder for {paths[key]}.")
                return
        sha = digest.get().strip().lower()
        if not re.fullmatch(r"[0-9a-f]{64}", sha):
            error.configure(text="Enter all 64 hexadecimal digits of the manifest SHA-256.")
            digest.focus_set()
            return
        result = {**values, "manifest_sha256": sha}
        dialog.destroy()

    actions = ctk.CTkFrame(form, fg_color="transparent")
    actions.grid(row=9, column=0, columnspan=3, sticky="e")
    keyboard_button(actions, text="Cancel", width=92, command=dialog.destroy,
                    fg_color="transparent", border_width=1, border_color=COLORS["border"]).pack(side="left")
    keyboard_button(actions, text="Start worker", width=122, command=start,
                    fg_color=COLORS["purple"]).pack(side="left", padx=(8, 0))
    dialog.bind("<Escape>", lambda _event: dialog.destroy())
    dialog.update_idletasks()
    scale = ctk.ScalingTracker.get_window_scaling(dialog)
    width, height = safe_geometry(
        dialog, int(660 * form._get_widget_scaling() / scale),
        int(dialog.winfo_reqheight() / scale) + 2, parent=app)
    dialog.minsize(width, height)
    dialog.grab_set()
    dialog.wait_window()
    return result

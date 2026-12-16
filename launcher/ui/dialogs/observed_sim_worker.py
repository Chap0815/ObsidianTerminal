"""Explicit setup for a SIM training worker."""

import re
from tkinter import filedialog

import customtkinter as ctk

from launcher.config.settings import COLORS, FONT_BODY, PROJECT_ROOT, _safe_mono_font
from launcher.ui.components.widgets import keyboard_button, safe_geometry


def ask_observed_sim_worker(app, *, bot="FUTURES", initial=None) -> dict | None:
    """Collect worker inputs without opening a snapshot or starting a process."""
    dialog = ctk.CTkToplevel(app)
    dialog.title(f"{bot} SIM training")
    dialog.transient(app)
    dialog.configure(fg_color=COLORS["panel"])
    form = ctk.CTkFrame(dialog, fg_color="transparent")
    form.pack(fill="both", expand=True, padx=18, pady=14)
    form.grid_columnconfigure(1, weight=1)
    ctk.CTkLabel(
        form, text=f"{bot} SIM training worker", anchor="w",
        font=ctk.CTkFont(FONT_BODY, 16, "bold"), text_color=COLORS["text"],
    ).grid(row=0, column=0, columnspan=3, sticky="ew")
    ctk.CTkLabel(
        form, text="A local journal uses a temporary copy in a private local workspace.",
        anchor="w", text_color=COLORS["text_muted"],
    ).grid(row=1, column=0, columnspan=2, sticky="ew", pady=(0, 8))
    initial = initial or {}
    local_root = str(PROJECT_ROOT) if initial.get("local_journal") is True else None
    paths = {
        "snapshot_root": "Snapshot folder",
        "workspace": "Workspace",
        "output_root": "Report folder",
        "registry_root": "Fit registry",
    }
    if bot == "CROSS":
        paths["workspace"] = "Workspace (local journal)"
    fields = {}

    def browse(key):
        selected = filedialog.askdirectory(parent=dialog, title=paths[key], mustexist=True)
        if selected and dialog.winfo_exists():
            fields[key].set(selected)

    for row, (key, label) in enumerate(paths.items(), start=2):
        value = local_root if key == "snapshot_root" and local_root is not None else initial.get(key, "")
        fields[key] = ctk.StringVar(master=dialog, value=value)
        ctk.CTkLabel(form, text=label, anchor="w").grid(
            row=row, column=0, sticky="w", padx=(0, 10))
        ctk.CTkEntry(form, textvariable=fields[key]).grid(
            row=row, column=1, sticky="ew", pady=4)
        keyboard_button(form, text="Browse…", width=84, command=lambda k=key: browse(k)).grid(
            row=row, column=2, padx=(8, 0))

    row = len(paths) + 2
    if bot == "CROSS":
        venue = ctk.StringVar(master=dialog, value=initial.get("venue", "bitget"))
        strategy = ctk.StringVar(master=dialog, value=initial.get("strategy", "baseline"))
        cadence = ctk.StringVar(master=dialog, value=str(initial.get("slot_hours", 6)))
        for label, entry in (
            ("Venue", ctk.CTkEntry(form, textvariable=venue)),
            ("Strategy", ctk.CTkOptionMenu(form, variable=strategy, values=["baseline", "retention_buffer3"])),
            ("Slot hours", ctk.CTkEntry(form, textvariable=cadence)),
        ):
            ctk.CTkLabel(form, text=label, anchor="w").grid(row=row, column=0, sticky="w", padx=(0, 10))
            entry.grid(row=row, column=1, sticky="ew", pady=4)
            row += 1

    ctk.CTkLabel(form, text="Deployment manifest SHA-256", anchor="w").grid(
        row=row, column=0, columnspan=3, sticky="ew", pady=(6, 0))
    digest = ctk.CTkEntry(form, font=ctk.CTkFont(_safe_mono_font(), 13))
    digest.grid(row=row + 1, column=0, columnspan=3, sticky="ew")
    digest.insert(0, initial.get("manifest_sha256", ""))
    error = ctk.CTkLabel(form, text="", anchor="w", text_color=COLORS["danger"])
    error.grid(row=row + 2, column=0, columnspan=3, sticky="ew", pady=(2, 4))
    result = None

    def start():
        nonlocal result
        values = {key: field.get().strip() for key, field in fields.items()}
        local = local_root is not None and values["snapshot_root"] == local_root
        if bot == "CROSS" and not local:
            values.pop("workspace")
        for key, value in values.items():
            if not value:
                error.configure(text=f"Choose a folder for {paths[key]}.")
                return
        sha = digest.get().strip().lower()
        if not re.fullmatch(r"[0-9a-f]{64}", sha):
            error.configure(text="Enter all 64 hexadecimal digits of the manifest SHA-256.")
            digest.focus_set()
            return
        if bot == "CROSS":
            venue_name = venue.get().strip().lower()
            hours = cadence.get().strip()
            if not re.fullmatch(r"[a-z0-9_-]{1,32}", venue_name):
                error.configure(text="Enter the exchange ID recorded in the snapshot.")
                return
            if not re.fullmatch(r"[0-9]{1,3}", hours) or not 6 <= int(hours) <= 336:
                error.configure(text="Enter a slot duration from 6 to 336 hours.")
                return
            values.update(venue=venue_name, strategy=strategy.get(), slot_hours=int(hours))
        result = {**values, "bot": bot, "manifest_sha256": sha}
        if local:
            result.pop("snapshot_root")
            result["local_journal"] = True
        dialog.destroy()

    def select_installation():
        from launcher.core.observed_sim_worker import installation_journal_source

        nonlocal local_root
        try:
            root, manifest = installation_journal_source(PROJECT_ROOT)
        except (OSError, ValueError) as exc:
            error.configure(text=str(exc))
            return
        local_root = str(root)
        fields["snapshot_root"].set(local_root)
        digest.delete(0, "end")
        digest.insert(0, manifest)
        error.configure(text="")

    keyboard_button(form, text="Use this installation", width=144, command=select_installation).grid(
        row=1, column=2, sticky="e", pady=(0, 8))

    actions = ctk.CTkFrame(form, fg_color="transparent")
    actions.grid(row=row + 3, column=0, columnspan=3, sticky="e")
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

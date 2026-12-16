"""
dashboard.py  Obsidian Trading Terminal
Comprehensive analytics for Spot + Futures bots

Tabs:
  Overview  KPIs, realized PnL, drawdown, live positions
  Trades  Filterable trade journal with analytics
  Positions  Live spot & futures positions (with liquidation info)
  Performance  Sharpe, Sortino, Profit Factor, heatmaps, hour/weekday grids
  Bots  Side-by-side comparison, parameter timeline, learning log
"""
# ruff: noqa: E402  # project root must be inserted before local imports

import os
import json
import sqlite3
import math
import html
import threading
import time
import sys as _sys
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

_DASHBOARD_DIR = os.path.dirname(os.path.abspath(__file__))
_PROJECT_ROOT = os.path.dirname(_DASHBOARD_DIR)  # tools/  project root
try:
    _sys.path.remove(_PROJECT_ROOT)
except ValueError:
    pass
_sys.path.insert(0, _PROJECT_ROOT)

from update_barrier import UpdateInProgressError, assert_process_start_allowed

try:
    assert_process_start_allowed(_PROJECT_ROOT)
except UpdateInProgressError as exc:
    raise SystemExit(str(exc)) from exc

import streamlit as st

from sqlite_safety import harden_sqlite_connection
from bot_utils.atomic_publish import atomic_write_bytes
from bot_utils.config import parse_explicit_bool
from bot_utils.order_utils import explicit_trade_symbol_matches
from core.version import APP_NAME, APP_VERSION
from bot_utils.pnl_view import (
    futures_state_age_sec,
    futures_unrealized_from_row,
    is_futures_state_fresh,
    is_state_file_fresh,
    spot_unrealized_pnl,
    state_file_age_sec,
)
import pandas as pd
import numpy as np
import plotly.graph_objects as go

#  Page Setup
st.set_page_config(
    page_title=f"{APP_NAME} v{APP_VERSION}",
    layout="wide",
    page_icon="",
    initial_sidebar_state="expanded",
)

if os.getenv("OBSIDIAN_DASHBOARD_BIND_ADDRESS") == "0.0.0.0":
    st.warning(
        "Remote dashboard access is enabled. Restrict port 8501 to your "
        "trusted LAN or VPN with the host firewall; never forward it directly "
        "from the internet."
    )

# Resolve DB and log paths via core.paths (single source of truth), NOT the
# cwd. Streamlit may run the dashboard from arbitrary working directories
# (system service, launcher process group, etc); a relative "trading_bot.db"
# would silently create an empty DB next to wherever streamlit was launched
# from, and every "no trades yet" reading would look like a working DB.
try:
    from core.paths import (
        DB_PATH_STR as DB_PATH,
        LOGS_DIR,
        LOG_DIR_SPOT,
        LOG_DIR_TREND,
        LOG_DIR_FUTURES,
        LOG_DIR_CROSS,
        LOG_DIR_FUTREND,
    )

    LOG_DIRS = {
        "TREND": str(LOG_DIR_TREND),
        "SPOT": str(LOG_DIR_SPOT),
        "FUTURES": str(LOG_DIR_FUTURES),
        "CROSS": str(LOG_DIR_CROSS),
        "FUTREND": str(LOG_DIR_FUTREND),
    }
except Exception:
    # Fallback (should never fire in production)
    DB_PATH = os.path.join(_PROJECT_ROOT, "data", "trading_bot.db")
    LOGS_DIR = os.path.join(_PROJECT_ROOT, "logs")
    LOG_DIRS = {
        "TREND": os.path.join(_PROJECT_ROOT, "logs", "Trend"),
        "SPOT": os.path.join(_PROJECT_ROOT, "logs", "Spot"),
        "FUTURES": os.path.join(_PROJECT_ROOT, "logs", "Futures"),
        "CROSS": os.path.join(_PROJECT_ROOT, "logs", "Cross"),
        "FUTREND": os.path.join(_PROJECT_ROOT, "logs", "FuTrend"),
    }


_DASHBOARD_METADATA_JSON_MAX_BYTES = 2 * 1024 * 1024
_DASHBOARD_STATE_JSON_MAX_BYTES = 4 * 1024 * 1024
_DASHBOARD_HISTORY_MAX_ROWS = 100_000


def _read_dashboard_json(path: str, max_bytes: int, label: str) -> dict:
    with open(path, "rb") as stream:
        raw = stream.read(max_bytes + 1)
    if len(raw) > max_bytes:
        raise ValueError(f"{label} exceeds size limit")
    data = json.loads(raw.decode("utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError(f"{label} root must be an object")
    return data


def _read_dashboard_state_json(path: str) -> dict:
    return _read_dashboard_json(
        path,
        _DASHBOARD_STATE_JSON_MAX_BYTES,
        "dashboard state JSON",
    )


def _validated_dashboard_build_id(value) -> str:
    if not isinstance(value, str) or len(value) != 16:
        return ""
    if any(char not in "0123456789abcdefABCDEF" for char in value):
        return ""
    return value


def _dashboard_build_id() -> str:
    env_build = os.environ.get("OBSIDIAN_DASHBOARD_BUILD_ID")
    if env_build:
        return _validated_dashboard_build_id(env_build)
    try:
        manifest = _read_dashboard_json(
            os.path.join(_PROJECT_ROOT, "DEPLOY_MANIFEST.json"),
            _DASHBOARD_METADATA_JSON_MAX_BYTES,
            "dashboard deploy manifest",
        )
        return _validated_dashboard_build_id(manifest.get("build_id"))
    except Exception:
        return ""


def _write_dashboard_status() -> None:
    try:
        port_raw = os.environ.get("OBSIDIAN_DASHBOARD_PORT") or "0"
        status = {
            "pid": os.getpid(),
            "port": int(port_raw) if str(port_raw).isdigit() else 0,
            "build_id": _dashboard_build_id(),
            "project_root": _PROJECT_ROOT,
            "script": os.path.abspath(__file__),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        os.makedirs(str(LOGS_DIR), exist_ok=True)
        path = os.path.join(str(LOGS_DIR), "dashboard_status.json")
        encoded = json.dumps(
            status, ensure_ascii=True, sort_keys=True
        ).encode("utf-8")
        atomic_write_bytes(path, encoded)
    except Exception:
        pass


_write_dashboard_status()


_SIGNATURE = "#6a5cc0"  # Obsidian signature cyan (from the logo arrow)
BOT_ACCENTS = {
    # Monochrome: one signature accent for all bots (no per-bot rainbow);
    # identity is carried by the name, not a colour. Matches the launcher.
    "TREND": _SIGNATURE,
    "SPOT": _SIGNATURE,
    "FUTURES": _SIGNATURE,
    "CROSS": _SIGNATURE,
    "FUTREND": _SIGNATURE,
}

#  SIM / LIVE mode detection
# Closed trades are trusted only when the row itself carries is_sim or an
# explicit "(SIM)" suffix. Old raw rows stay LEGACY so current bot_config mode
# changes cannot re-label historical paper money as live profit.
_BOT_CONFIG_PATH = os.path.join(_PROJECT_ROOT, "bot_config.json")

# Canonical bot list  single source so every view (modes, filters, side-by-side
# comparison, parameter timeline, learning log) covers all bots.
ALL_BOTS = ["TREND", "SPOT", "FUTURES", "CROSS", "FUTREND"]
MODE_NAMESPACE_CUTOVER_UTC = pd.Timestamp("2026-06-18 00:00:00", tz="UTC")


def _state_value_prefer_key(row: dict, preferred: str, legacy: str):
    return row.get(preferred) if preferred in row else row.get(legacy)


def _load_bot_modes() -> dict:
    """Return {bot_name: 'LIVE'|'SIM'} from bot_config.json. Defaults to SIM
    (safer: never claim paper gains are real money without confirmation)."""
    modes = {b: "SIM" for b in ALL_BOTS}
    # Env override wins (comma-separated list of LIVE bots)
    env_live = os.getenv("BOT_LIVE_MODES", "").strip()
    if env_live:
        live = {b.strip().upper() for b in env_live.split(",") if b.strip()}
        for b in modes:
            modes[b] = "LIVE" if b in live else "SIM"
        return modes
    try:
        cfg = _read_dashboard_json(
            _BOT_CONFIG_PATH,
            _DASHBOARD_METADATA_JSON_MAX_BYTES,
            "dashboard bot config",
        )
        for bot in modes:
            # config may be nested per-bot or flat; handle both
            bot_cfg = cfg.get(bot, cfg) if isinstance(cfg, dict) else {}
            sim = bot_cfg.get(
                "SIMULATION_MODE",
                bot_cfg.get("SIMULATION", bot_cfg.get("simulation_mode")),
            )
            is_sim = parse_explicit_bool(sim)
            if is_sim is None:
                continue
            modes[bot] = "SIM" if is_sim else "LIVE"
    except Exception:
        pass
    return modes


BOT_MODES = _load_bot_modes()


def _base_bot_name(bot_name: str) -> str:
    return str(bot_name or "").replace(" (SIM)", "").upper()


def _is_post_namespace_cutover(value) -> bool:
    ts = pd.to_datetime(value, errors="coerce", utc=True)
    if pd.isna(ts):
        return False
    return bool(ts >= MODE_NAMESPACE_CUTOVER_UTC)


def _mode_for_historical_row(row_or_name, sell_time=None) -> str:
    if isinstance(row_or_name, pd.Series):
        bot_name = row_or_name.get("bot_name")
        sell_time = row_or_name.get("sell_time", row_or_name.get("buy_time"))
    else:
        bot_name = row_or_name
    name = str(bot_name or "").upper()
    if name.endswith(" (SIM)"):
        return "SIM"
    base = _base_bot_name(name)
    if base in ALL_BOTS:
        if _is_post_namespace_cutover(sell_time):
            return "LIVE"
        return "LEGACY"
    return BOT_MODES.get(base, "SIM")


def _mode_for_current_row(bot_name: str) -> str:
    name = str(bot_name or "").upper()
    if name.endswith(" (SIM)"):
        return "SIM"
    base = _base_bot_name(name)
    if base in ALL_BOTS and name == base:
        return "LIVE"
    return BOT_MODES.get(base, "SIM")


def _mode_badge(mode: str) -> str:
    mode = str(mode or "SIM").upper()
    if mode == "LIVE":
        color, label = "#22c55e", "LIVE"
    elif mode == "LEGACY":
        color, label = "#94a3b8", "LEGACY"
    elif mode == "UNKNOWN":
        color, label = "#94a3b8", "UNKNOWN"
    else:
        color, label = "#f59e0b", "SIM"
    return (
        f'<span style="background:{color}22; color:{color}; '
        "font-size:0.6rem; padding:2px 7px; border-radius:4px; "
        "margin-left:8px; font-weight:800; text-transform:uppercase; "
        f'letter-spacing:0.06em;">{label}</span>'
    )


BOT_SUBTITLES = {
    "TREND": "Spot  Risk-Aware",
    "SPOT": "Spot  Momentum",
    "FUTURES": "Perpetuals  Long/Short",
    "CROSS": "Perpetuals  Market-Neutral",
    "FUTREND": "Perpetuals  Trend-Following",
}


#  CSS
st.markdown(
    """
<style>
:root {
    --terminal-bg: #0a0810;
    --terminal-panel: #16131f;
    --terminal-raised: #201c2b;
    --terminal-border: #2b2740;
    --terminal-text: #e9e7f2;
    --terminal-muted: #a39db8;
    --terminal-accent: #b9a9f5;
}
.stApp {
    background:
        radial-gradient(ellipse 80% 60% at 15% 0%, rgba(106,92,192,0.06) 0%, transparent 60%),
        radial-gradient(ellipse 80% 60% at 85% 0%, rgba(79,180,192,0.04) 0%, transparent 60%),
        radial-gradient(ellipse 60% 50% at 50% 100%, rgba(106,92,192,0.03) 0%, transparent 60%),
        #0a0810 !important;
    color: #e9e7f2;
    font-family: 'Segoe UI', Inter, system-ui, sans-serif;
}
/* Keep Streamlit's sidebar toggle reachable on narrow screens. */
header[data-testid="stHeader"] { background: transparent; }
[data-testid="stToolbar"] { right: 0.75rem; }
.block-container { padding-top: 3.5rem; max-width: 1800px; }
[data-testid="stStatusWidget"]   { display: none !important; }
section[data-testid="stSidebar"] {
    background: #121019 !important;
    border-right: 1px solid var(--terminal-border);
}
.workspace-heading { margin: 18px 0 6px; font-size: 1.5rem; font-weight: 700; letter-spacing: -0.03em; }
.workspace-description { color: var(--terminal-muted); font-size: 0.9rem; margin-bottom: 18px; }
.st-key-workspace_navigation {
    background: var(--terminal-panel); border: 1px solid var(--terminal-border);
    border-radius: 12px; padding: 8px;
}
.surface-card, .metric-card, .bot-summary {
    background: var(--terminal-panel); border: 1px solid var(--terminal-border);
    border-radius: 14px; padding: 20px; margin-bottom: 12px;
}
.metric-card { position: relative; overflow: hidden; min-height: 142px; }
.metric-card::before {
    content: ''; position: absolute; left: 20px; right: 20px; top: 0;
    height: 3px; background: var(--metric-accent, #6a5cc0); border-radius: 0 0 4px 4px;
}
.bot-summary-heading { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
.bot-summary-name { font-size: 1.05rem; font-weight: 700; color: var(--terminal-text); }
.bot-summary-subtitle { color: var(--terminal-muted); font-size: 0.8rem; margin-top: 4px; }
.bot-summary-net { font-size: 1.8rem; font-weight: 700; margin: 14px 0; font-variant-numeric: tabular-nums; }
.bot-summary-grid { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 12px 8px; }
.bot-summary-grid span { display: block; color: var(--terminal-muted); font-size: 0.73rem; }
.bot-summary-grid b { display: block; color: var(--terminal-text); font-size: 0.9rem; margin-top: 3px; font-variant-numeric: tabular-nums; }
.bot-summary-net, .bot-summary-grid b { overflow-wrap: anywhere; }

.kpi-label {
    font-family: 'Segoe UI', system-ui, sans-serif;
    font-size: 0.75rem;
    color: #a39db8;
    text-transform: uppercase;
    letter-spacing: 0.06em;
    margin-bottom: 6px;
    font-weight: 600;
}
.kpi-value {
    font-size: 2rem;
    font-weight: 700;
    line-height: 1.2;
    letter-spacing: -0.02em;
    font-variant-numeric: tabular-nums;
}
.kpi-sub {
    font-size: 0.8rem;
    color: #a39db8;
    margin-top: 6px;
    font-weight: 500;
}
.pos { color: #22c55e; }
.neg { color: #ef4444; }
.neu { color: #94a3b8; }

.stTabs [data-baseweb="tab-list"] {
    background: rgba(15,20,29,0.6);
    backdrop-filter: blur(12px);
    gap: 4px;
    border-radius: 12px;
    padding: 6px;
    border: 1px solid rgba(255,255,255,0.05);
    margin-bottom: 24px;
}
.stTabs [data-baseweb="tab"] {
    background: transparent;
    border-radius: 8px;
    color: #a39db8;
    padding: 10px 22px;
    font-weight: 600;
    font-size: 0.85rem;
    transition: all 0.2s ease;
}
.stTabs [data-baseweb="tab"]:hover {
    background: rgba(255,255,255,0.04);
    color: #cbd5e1;
}
.stTabs [aria-selected="true"] {
    background: linear-gradient(135deg, rgba(106,92,192,0.18), rgba(79,180,192,0.12)) !important;
    color: #b3a8e8 !important;
    box-shadow: 0 0 0 1px rgba(106,92,192,0.25), 0 4px 16px rgba(106,92,192,0.15);
}

div[data-testid="metric-container"] {
    background: rgba(15,20,29,0.6);
    backdrop-filter: blur(12px);
    border-radius: 14px;
    border: 1px solid rgba(255,255,255,0.06);
    padding: 16px 20px;
}

.stButton > button {
    background: linear-gradient(135deg, rgba(106,92,192,0.18), rgba(106,92,192,0.12));
    border: 1px solid rgba(106,92,192,0.3);
    color: #b3a8e8;
    border-radius: 10px;
    font-weight: 600;
    transition: all 0.15s ease;
}
.stButton > button:hover {
    background: linear-gradient(135deg, rgba(106,92,192,0.25), rgba(106,92,192,0.18));
    border-color: rgba(106,92,192,0.5);
    color: #ffffff;
}
.stButton > button[kind="primary"] {
    background: linear-gradient(135deg, rgba(106,92,192,0.32), rgba(106,92,192,0.24));
    border-color: rgba(106,92,192,0.5);
}
.stButton > button[kind="primary"]:hover {
    background: linear-gradient(135deg, rgba(106,92,192,0.40), rgba(106,92,192,0.30));
    border-color: rgba(106,92,192,0.6);
}

.streamlit-expanderHeader {
    background: rgba(15,20,29,0.5);
    border-radius: 10px;
    border: 1px solid rgba(255,255,255,0.05);
    font-weight: 600;
}

.stDataFrame { border-radius: 12px; overflow: hidden; }
h1, h2, h3 { letter-spacing: -0.02em; }

::-webkit-scrollbar { width: 8px; height: 8px; }
::-webkit-scrollbar-track { background: rgba(0,0,0,0.2); }
::-webkit-scrollbar-thumb { background: rgba(106,92,192,0.3); border-radius: 4px; }
::-webkit-scrollbar-thumb:hover { background: rgba(106,92,192,0.5); }

.section-title {
    font-size: 0.8rem;
    color: #b9a9f5;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    font-weight: 700;
    margin: 24px 0 12px 0;
    padding-bottom: 8px;
    border-bottom: 1px solid rgba(255,255,255,0.06);
}
.stButton > button { min-height: 2.5rem; }
.stButton > button:focus-visible {
    outline: 2px solid #b9a9f5;
    outline-offset: 3px;
}
.research-grid {
    display: grid; grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 10px; margin: 8px 0 16px;
}
.research-cell {
    background: #16131f; border: 1px solid #2b2740; border-radius: 12px;
    padding: 12px 14px; min-width: 0;
}
.research-cell-wide { grid-column: span 2; }
.research-section { margin: 18px 0 4px; font-size: 0.95rem; font-weight: 650; color: #e9e7f2; }
.research-value { font-size: 1.05rem; font-weight: 650; color: #e9e7f2; margin: 6px 0; }
.research-detail { font-size: 0.8rem; color: #a39db8; line-height: 1.5; }
.research-evidence { margin-top: 8px; }
.research-evidence summary { color: var(--terminal-accent); cursor: pointer; font-size: 0.75rem; }
.research-evidence summary:focus-visible { outline: 2px solid var(--terminal-accent); outline-offset: 3px; }
.research-evidence[open] summary { margin-bottom: 8px; }
.research-value, .research-detail { overflow-wrap: anywhere; }
@media (max-width: 1100px) { .research-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
@media (max-width: 480px) { .research-grid { grid-template-columns: 1fr; } }
@media (max-width: 480px) { .research-cell-wide { grid-column: span 1; } }

/*  DataFrame / Tabellen Dark-Theme  */
[data-testid="stDataFrame"],
[data-testid="stDataFrame"] > div,
[data-testid="stTable"],
[data-testid="stTable"] > div {
    background: rgba(12,17,26,0.9) !important;
    border-radius: 12px !important;
    border: 1px solid rgba(255,255,255,0.07) !important;
}
[data-testid="stDataFrame"] table,
[data-testid="stTable"] table {
    background: transparent !important;
    color: #cbd5e1 !important;
    font-family: 'JetBrains Mono', monospace !important;
    font-size: 0.78rem !important;
}
[data-testid="stDataFrame"] thead tr,
[data-testid="stTable"] thead tr {
    background: rgba(15,20,29,0.9) !important;
}
[data-testid="stDataFrame"] thead th,
[data-testid="stTable"] thead th {
    background: rgba(15,20,29,0.9) !important;
    color: #94a3b8 !important;
    font-weight: 700 !important;
    text-transform: uppercase !important;
    letter-spacing: 0.08em !important;
    font-size: 0.66rem !important;
    border-bottom: 1px solid rgba(255,255,255,0.08) !important;
}
[data-testid="stDataFrame"] tbody tr:nth-child(even),
[data-testid="stTable"] tbody tr:nth-child(even) {
    background: rgba(255,255,255,0.015) !important;
}
[data-testid="stDataFrame"] tbody tr:hover,
[data-testid="stTable"] tbody tr:hover {
    background: rgba(106,92,192,0.06) !important;
}
[data-testid="stDataFrame"] tbody td,
[data-testid="stTable"] tbody td {
    border-bottom: 1px solid rgba(255,255,255,0.03) !important;
    color: #cbd5e1 !important;
}
/* Pandas-Styler Cell-Hintergrnde (z.B. row coloring) abdunkeln */
[data-testid="stDataFrame"] tbody td[style*="background-color"] {
    color: #e2e8f0 !important;
}
/* Scrollbar in Dataframes  dezenter */
[data-testid="stDataFrame"] ::-webkit-scrollbar {
    width: 8px;
    height: 8px;
}
[data-testid="stDataFrame"] ::-webkit-scrollbar-thumb {
    background: rgba(106,92,192,0.3);
    border-radius: 4px;
}

/* Multiselect-Dropdowns dunkel */
[data-baseweb="select"] {
    background: rgba(15,20,29,0.6) !important;
}
[data-baseweb="select"] > div {
    background: rgba(15,20,29,0.6) !important;
    border-color: rgba(255,255,255,0.08) !important;
    color: #cbd5e1 !important;
}
/* Tags in Multiselect (z.B. "TREND x")  eigene Farben statt Streamlit-Rot */
[data-baseweb="tag"] {
    background: rgba(106,92,192,0.18) !important;
    border: 1px solid rgba(106,92,192,0.4) !important;
    color: #b3a8e8 !important;
}

/* Streamlit info/success/warning Boxen */
@media (max-width: 768px) {
    [data-testid="stHorizontalBlock"] { flex-wrap: wrap !important; gap: 0.75rem !important; }
    [data-testid="stColumn"] { min-width: min(100%, 260px) !important; flex: 1 1 260px !important; }
    .block-container { padding-left: 0.75rem !important; padding-right: 0.75rem !important; }
    .kpi-value { overflow-wrap: anywhere; }
    [role="radiogroup"] { flex-wrap: wrap !important; }
    .st-key-workspace_navigation [data-testid="stColumn"] {
        min-width: 0 !important; flex: 1 1 28% !important;
    }
    .st-key-workspace_navigation .stButton > button { padding: 0.4rem; font-size: 0.8rem; }
}
[data-testid="stAlert"] {
    background: rgba(12,17,26,0.9) !important;
    border-radius: 10px !important;
    border: 1px solid rgba(255,255,255,0.06) !important;
    color: #cbd5e1 !important;
}

/* Tab-Container border-line dezenter */
[data-baseweb="tab-list"] {
    border-bottom: 1px solid rgba(255,255,255,0.06) !important;
}
[data-baseweb="tab"] {
    color: #a39db8 !important;
}
[data-baseweb="tab"][aria-selected="true"] {
    color: #b3a8e8 !important;
}
</style>
""",
    unsafe_allow_html=True,
)


#  HTML-Helfer


def _render_dark_table(
    df,
    max_rows: int = 200,
    height_px: int = None,
    align_right_cols: list = None,
    color_cols: dict = None,
) -> None:
    """
    Rendert ein DataFrame als reine HTML-Tabelle (umgeht das Streamlit-Glide-
    Data-Grid Canvas-Rendering, damit unser Dark-Theme greift).

    Parameters:
        df  pandas DataFrame oder Series
        max_rows  clipping limit
        height_px  optional scrollable container height
        align_right_cols  column names to align right
        color_cols  dict {col_name: 'pnl'} for color-coded cells
    """
    import html as _html

    if df is None or len(df) == 0:
        st.markdown(
            '<div style="background:rgba(12,17,26,0.9); border-radius:10px; '
            "border:1px dashed rgba(255,255,255,0.08); padding:30px; "
            'text-align:center; color:#a39db8; font-size:0.85rem;">'
            "No data to display."
            "</div>",
            unsafe_allow_html=True,
        )
        return

    if len(df) > max_rows:
        st.caption(f"Showing {max_rows} of {len(df)} rows; this table is a bounded view.")
    df = df.head(max_rows).reset_index(drop=True)
    align_right_cols = set(align_right_cols or [])
    color_cols = color_cols or {}

    # Container styling
    container_style = (
        "background:rgba(12,17,26,0.9); border-radius:12px; "
        "border:1px solid rgba(255,255,255,0.07); "
        "overflow-x:auto;"
    )
    if height_px:
        container_style += f" max-height:{height_px}px; overflow-y:auto;"

    table_html = (
        f'<div style="{container_style}">'
        '<table style="width:100%; border-collapse:collapse; '
        "font-family:JetBrains Mono, monospace; font-size:0.76rem; "
        'color:#cbd5e1;">'
        "<thead>"
        '<tr style="background:rgba(15,20,29,0.95);">'
        + "".join(
            f'<th style="padding:10px 14px; text-align:left; '
            f"color:#94a3b8; font-weight:700; font-size:0.66rem; "
            f"text-transform:uppercase; letter-spacing:0.08em; "
            f'border-bottom:1px solid rgba(255,255,255,0.08);">'
            f"{_html.escape(str(c))}</th>"
            for c in df.columns
        )
        + "</tr></thead>"
        "<tbody>"
    )

    # Striped Body
    for i, idx in enumerate(df.index):
        zebra = "background:rgba(255,255,255,0.015);" if i % 2 == 1 else ""
        row_html = f'<tr style="{zebra}">'
        for c in df.columns:
            v = df.loc[idx, c]
            try:
                display = "" if pd.isna(v) else str(v)
            except (TypeError, ValueError):
                display = "" if v is None else str(v)
            extra_style = ""
            if c in color_cols and color_cols[c] == "pnl":
                try:
                    s = (
                        display.replace("+", "")
                        .replace("%", "")
                        .replace(",", "")
                        .replace(" USDT", "")
                    )
                    num = float(s)
                    if num > 0:
                        extra_style = "color:#10b981; font-weight:700;"
                    elif num < 0:
                        extra_style = "color:#ef4444; font-weight:700;"
                except (ValueError, TypeError):
                    pass
            align = "right" if c in align_right_cols else "left"
            row_html += (
                f'<td style="padding:8px 14px; text-align:{align}; '
                f"border-bottom:1px solid rgba(255,255,255,0.03); "
                f'{extra_style}">{_html.escape(display)}</td>'
            )
        row_html += "</tr>"
        table_html += row_html

    table_html += "</tbody></table></div>"
    st.markdown(table_html, unsafe_allow_html=True)


def _kpi_card(
    label: str,
    value,
    sub: str,
    accent_color: str = "#475569",
    value_fmt: str = ".2f",
    suffix: str = "USDT",
    sign: bool = True,
) -> str:
    if value is None or (isinstance(value, (int, float)) and not math.isfinite(value)):
        css = "neu"
        value_str = "Unknown"
    elif isinstance(value, (int, float)):
        if sign:
            css = "pos" if value >= 0 else "neg"
            sign_char = "+" if value >= 0 else ""
        else:
            css = "neu"
            sign_char = ""
        value_str = f"{sign_char}{value:{value_fmt}}"
    else:
        css = "neu"
        value_str = str(value)
    label_html = html.escape(str(label))
    value_html = html.escape(str(value_str))
    suffix_html = html.escape(str(suffix))
    sub_html = html.escape(str(sub))
    return (
        f'<div class="metric-card" style="--metric-accent:{accent_color};">'
        f'  <div class="kpi-label">{label_html}</div>'
        f'  <div class="kpi-value {css}">{value_html} <span style="font-size:0.85rem; color:#a39db8; font-weight:600;">{suffix_html}</span></div>'
        f'  <div class="kpi-sub">{sub_html}</div>'
        f"</div>"
    )


@st.cache_data(ttl=30, show_spinner=False)
def load_training_status() -> dict:
    """Read the published research report, independently of trading sources."""
    try:
        from trading.training_status import read_training_ui_status
        return read_training_ui_status(_PROJECT_ROOT)
    except Exception:
        return {}


@st.cache_data(ttl=5, show_spinner=False)
def load_capture_runtime_status() -> dict:
    """Use the bounded heartbeat reader, never scan capture partitions."""
    try:
        from core.runtime_status import read_runtime_status
        return read_runtime_status(LOG_DIRS["FUTURES"])
    except Exception:
        return {}


def _render_capture_quality(runtime_status) -> None:
    from trading.capture_quality_status import capture_runtime_quality
    quality = capture_runtime_quality(runtime_status,
        now_monotonic=time.monotonic(), now_wall=time.time())
    color = {"error": "#ef4444", "warning": "#f59e0b", "success": "#10b981"}.get(
        quality["severity"], "#94a3b8")
    details = ''.join('<div><b>' + html.escape(card['title'], quote=True) + ': '
        + html.escape(card['value'], quote=True) + '</b> · '
        + html.escape(card['detail'], quote=True) + '</div>' for card in quality['cards'])
    st.markdown('<details style="margin:8px 0 14px"><summary style="color:' + color + '">'
        + html.escape(quality['summary'], quote=True) + '</summary>' + details + '</details>',
        unsafe_allow_html=True)


def _render_training_status(status: dict) -> None:
    from launcher.ui.training_browser import render_training_status
    render_training_status(status, streamlit_api=st, section_renderer=_section)


def _section(text: str):
    st.markdown(
        f'<div class="section-title">{html.escape(str(text))}</div>',
        unsafe_allow_html=True,
    )


def _futures_row_unrealized(row) -> float | None:
    """Use stored futures unrealized PnL, with raw-field fallback.

    Fresh state rows can have current_price updated before unrealized_pnl is
    populated. The launcher already uses this fallback; dashboard/reporting
    must match it to avoid showing a false zero MTM.
    """
    if _remaining_exposure_unknown(row):
        return None
    return futures_unrealized_from_row(row)[0]


def _futures_row_unrealized_pct(row) -> float | None:
    if _remaining_exposure_unknown(row):
        return None
    return futures_unrealized_from_row(row)[1]


def _remaining_exposure_unknown(row) -> bool:
    value = row.get("remaining_exposure_unknown", False)
    return isinstance(value, (bool, np.bool_)) and bool(value)


def _finite_float_or_none(value) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) else None


def _money_text(value) -> str:
    number = _finite_float_or_none(value)
    return "Unknown" if number is None else f"{number:+.2f}"


def _unverified_entry_basis(row) -> bool:
    marker = row.get("entry_price_unverified", False)
    return _invalid_recovery_provenance(row) or (bool(marker) if isinstance(marker, (bool, np.bool_)) else True)


def _invalid_recovery_provenance(row) -> bool:
    for key in ("provenance_error", "claim_recovery_invalid", "partial_claim_recovery_invalid", "claim_release_pending"):
        value = row.get(key, False)
        if isinstance(value, (bool, np.bool_)):
            if bool(value):
                return True
        else:
            return True
    return False


def _confirmed_pending_flat(row) -> bool:
    value = row.get("verified_flat_pending_accounting", False)
    return (isinstance(value, (bool, np.bool_)) and bool(value)
            and not _invalid_recovery_provenance(row))


def _select_dashboard_view(view: str) -> None:
    if view in ("Overview", "Trades", "Positions", "Performance", "Bots"):
        st.session_state.dashboard_active_view = view


def _ticker_price_or_none(ticker: dict | None) -> float | None:
    if not isinstance(ticker, dict):
        return None
    for key in ("last", "close"):
        price = _finite_float_or_none(ticker.get(key))
        if price is not None and price > 0:
            return price
    return None


#  Daten-Loader


def _ro_connect():
    """Open the authoritative dashboard database strictly read-only.

    With multiple bots writing to the WAL DB, a heavy write burst can raise
    ``database is locked``. A 20s busy_timeout (matching metrics_service and
    core.database) makes the read wait out the write. URI ``mode=ro`` prevents
    this observer from creating or mutating the database; ``query_only`` is a
    second connection-local guard against accidental future write statements.
    """
    uri = Path(DB_PATH).resolve().as_uri() + "?mode=ro"
    conn = harden_sqlite_connection(sqlite3.connect(uri, uri=True, timeout=20.0))
    try:
        conn.execute("PRAGMA busy_timeout=20000")
        conn.execute("PRAGMA query_only=ON")
    except Exception:
        conn.close()
        raise
    return conn


def _trade_snapshot_frame(
    status: str,
    *,
    frame: pd.DataFrame | None = None,
    error: Exception | None = None,
) -> pd.DataFrame:
    """Attach bounded provenance so load failures cannot resemble zero trades."""
    result = frame if frame is not None else pd.DataFrame()
    result.attrs.update({
        "snapshot_status": status,
        "snapshot_rows": int(len(result)),
        "snapshot_as_of": (
            str(result["sell_time"].max())
            if "sell_time" in result and result["sell_time"].notna().any() else "unknown"
        ),
        "snapshot_error_type": type(error).__name__ if error is not None else "",
    })
    return result


def _closed_booking_times(values: pd.Series) -> pd.Series:
    if not pd.api.types.is_datetime64_any_dtype(values):
        text = values.astype("string").str.strip()
        has_time = text.str.fullmatch(
            r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:\s?(?:Z|[+-]\d{2}:?\d{2}))?",
            na=False,
        )
        values = text.where(has_time)
    return pd.to_datetime(values, errors="coerce", utc=True, format="mixed")


@st.cache_data(ttl=5, show_spinner=False)
def load_all_trades() -> pd.DataFrame:
    if not os.path.exists(DB_PATH):
        return _trade_snapshot_frame("missing")
    try:
        with closing(_ro_connect()) as conn:
            available = {row[1] for row in conn.execute("PRAGMA table_info(trades)")}
            wanted_columns = (
                "id", "bot_name", "symbol", "buy_time", "sell_time", "buy_price", "sell_price",
                "profit_pct", "profit_usdt", "invested_usdt", "is_partial", "is_futures",
                "is_sim", "position_type", "leverage", "reason", "fees_usdt", "funding_paid",
                "entry_id", "is_win", "hour_of_day", "day_of_week", "rsi_1h", "rsi_4h",
                "rsi_15m", "adx", "atr_pct",
            )
            # Classify the persisted SQLite value before pandas can coerce
            # mixed NULL/integer or malformed numeric values to one dtype.
            explicit_mode_sql = (
                "CASE WHEN is_sim IS NULL THEN NULL "
                "WHEN typeof(is_sim) = 'integer' AND is_sim = 0 THEN 'LIVE' "
                "WHEN typeof(is_sim) = 'integer' AND is_sim = 1 THEN 'SIM' "
                "ELSE 'UNKNOWN' END AS stored_mode"
            )
            projection = ", ".join(explicit_mode_sql if name == "is_sim" else f'"{name}"'
                                   for name in wanted_columns if name in available)
            if not projection or "sell_time" not in available:
                raise ValueError("trades schema unavailable")
            df = pd.read_sql_query(
                # is_partial=1 trades are partial-close events (Futures TP at 50%).
                # They represent REAL realized P&L and are included in the total.
                # Win-rate uses is_partial=0 separately (see _compute_stats) to
                # avoid double-counting wins on the same position.
                f"SELECT {projection} FROM trades ORDER BY sell_time DESC LIMIT ?",
                conn,
                params=(_DASHBOARD_HISTORY_MAX_ROWS + 1,),
            )
        if len(df) > _DASHBOARD_HISTORY_MAX_ROWS:
            # Never use a clipped history as complete position evidence: older
            # partials could be missing. Keep this visibly unavailable instead.
            return _trade_snapshot_frame("bounded")
        required = {
            "bot_name", "buy_time", "sell_time", "profit_usdt", "is_partial",
        }
        missing = sorted(required - set(df.columns))
        if missing:
            raise ValueError("trades schema is missing required columns")
        if df.empty:
            return _trade_snapshot_frame("ok", frame=df)
        values = pd.to_numeric(df["profit_usdt"], errors="coerce")
        if not np.isfinite(values.to_numpy(dtype=float)).all():
            raise ValueError("invalid realized cash evidence")
        df["profit_usdt"] = values
        df["buy_time"] = pd.to_datetime(df["buy_time"], errors="coerce", utc=True, format="mixed")
        df["sell_time"] = _closed_booking_times(df["sell_time"])
        # Older schemas omit these presentation-only fields. Derive them from
        # actual recorded evidence; invalid timestamps remain unknown.
        if "is_win" not in df.columns:
            df["is_win"] = pd.to_numeric(df["profit_usdt"], errors="coerce").gt(0)
        if "hour_of_day" not in df.columns:
            df["hour_of_day"] = df["buy_time"].dt.hour
        if "day_of_week" not in df.columns:
            df["day_of_week"] = df["buy_time"].dt.dayofweek
        if "is_futures" not in df.columns:
            df["is_futures"] = 0
        df["is_futures"] = df["is_futures"].fillna(0).astype(int)
        df["base_bot"] = df["bot_name"].map(_base_bot_name)
        # Tag closed trades by row evidence, not current bot_config. Historical
        # raw bot names cannot be safely relabelled after SIM/LIVE mode changes.
        fallback_modes = df.apply(_mode_for_historical_row, axis=1)
        df["mode"] = fallback_modes
        if "stored_mode" in df:
            row_modes = df.pop("stored_mode")
            named_bot = df["base_bot"].isin(ALL_BOTS)
            conflicting = (named_bot & fallback_modes.isin(("LIVE", "SIM"))
                           & row_modes.notna() & row_modes.ne(fallback_modes))
            row_modes = row_modes.mask(conflicting, "UNKNOWN")
            df["mode"] = row_modes.where(row_modes.notna(), fallback_modes)
        return _trade_snapshot_frame("ok", frame=df)
    except Exception as exc:
        return _trade_snapshot_frame("error", error=exc)


@st.cache_data(ttl=5, show_spinner=False)
def load_futures_live() -> pd.DataFrame:
    from bot_utils.close_fragments import cross_remaining_exposure_fraction
    from core import database as position_database

    state_errors = []
    def _json_futures_rows(existing: set[tuple[str, str, str]]) -> list[dict]:
        from bot_utils.sim_flag import sim_state_path

        rows: list[dict] = []
        for bot in ("FUTURES", "CROSS", "FUTREND"):
            base_path = os.path.join(LOG_DIRS[bot], "trades.json")
            for mode, path in (
                ("LIVE", sim_state_path(base_path, False)),
                ("SIM", sim_state_path(base_path, True)),
            ):
                try:
                    if not os.path.exists(path):
                        state_errors.append((bot, mode, "missing"))
                        continue
                    state = _read_dashboard_state_json(path)
                except Exception as exc:
                    state_errors.append((bot, mode, type(exc).__name__))
                    continue
                for sym, d in state.items():
                    if not isinstance(d, dict):
                        failure = (bot, mode, "invalid position row")
                        if failure not in state_errors:
                            state_errors.append(failure)
                        continue
                    if str(d.get("state", "OPEN")).upper() == "CLOSED":
                        continue
                    entry = _finite_float_or_none(d.get("buy_price"))
                    if entry is None or entry <= 0:
                        entry = _finite_float_or_none(d.get("buy"))

                    current = _finite_float_or_none(d.get("last_price"))

                    margin = _finite_float_or_none(d.get("margin_usdt"))
                    if margin is None or margin <= 0:
                        margin = _finite_float_or_none(d.get("invested_usdt"))

                    leverage = _finite_float_or_none(d.get("leverage"))

                    liq = _finite_float_or_none(d.get("liquidation_price"))
                    if liq is None or liq < 0:
                        liq = 0.0

                    bot_name = bot if mode == "LIVE" else f"{bot} (SIM)"
                    is_cross_live = bot == "CROSS" and mode == "LIVE"
                    remaining = cross_remaining_exposure_fraction(d) if is_cross_live else 1.0
                    known_margin = (
                        margin * remaining
                        if remaining is not None and margin is not None and margin > 0.0
                        else None
                    )
                    rows.append(
                        {
                            "bot_name": bot_name,
                            "base_bot": bot,
                            "mode": mode,
                            "symbol": (position_database._base_symbol(sym)
                                       if is_cross_live else str(sym).upper()),
                            "entry_id": d.get("entry_id"),
                            "remaining_exposure_unknown": is_cross_live and known_margin is None,
                            "_cross_remaining_margin": known_margin if is_cross_live else None,
                            "provenance_error": False,
                            "entry_price_unverified": d.get("entry_price_unverified", False),
                            "verified_flat_pending_accounting": d.get("verified_flat_pending_accounting", False),
                            "claim_recovery_invalid": d.get("claim_recovery_invalid", False),
                            "partial_claim_recovery_invalid": d.get("partial_claim_recovery_invalid", False),
                            "claim_release_pending": d.get("claim_release_pending", False),
                            "position_type": d.get("position_type", "LONG"),
                            "entry_price": entry,
                            "current_price": current,
                            "margin_usdt": known_margin if is_cross_live else margin,
                            "leverage": leverage,
                            "unrealized_pnl": None,
                            "unrealized_pct": None,
                            "liquidation_price": liq,
                            "last_update": d.get("last_update", ""),
                            "opened_at": d.get("buy_time") or d.get("opened_at"),
                            "state_is_stale": True,
                            "state_age_sec": None,
                            "_state_source": "json_state",
                        }
                    )
        return rows

    existing: set[tuple[str, str, str]] = set()
    frames: list[pd.DataFrame] = []
    claim_rows = []
    if not os.path.exists(DB_PATH):
        db_error = FileNotFoundError("history source unavailable")
    else:
        try:
            with closing(_ro_connect()) as conn:
                conn.execute("BEGIN")
                df = pd.read_sql_query("SELECT * FROM futures_state", conn)
                try:
                    claim_rows = pd.read_sql_query(
                        "SELECT bot_name, symbol, buy_time, amount, extra_json FROM bot_open_positions "
                        "WHERE bot_name IN ('FUTURES', 'CROSS', 'FUTREND') "
                        "AND (bot_name <> 'CROSS' OR UPPER(TRIM(COALESCE(state, ''))) "
                        "NOT IN ('CLOSED', 'FLAT'))", conn,
                    ).to_dict("records")
                    claim_error = False
                except Exception:
                    claim_error = True
                    df["provenance_error"] = True
            if not df.empty and "bot_name" in df.columns:
                df["base_bot"] = df["bot_name"].map(_base_bot_name)
                df["mode"] = df["bot_name"].map(_mode_for_current_row)
                cross_live = df["base_bot"].eq("CROSS") & df["mode"].eq("LIVE")
                df.loc[cross_live, "symbol"] = df.loc[cross_live, "symbol"].map(
                    position_database._base_symbol,
                )
                df["unrealized_pnl"] = df.apply(_futures_row_unrealized, axis=1)
                df["unrealized_pct"] = df.apply(_futures_row_unrealized_pct, axis=1)
                df["state_is_stale"] = df.apply(
                    lambda row: not is_futures_state_fresh(row), axis=1
                )
                df["state_age_sec"] = df.apply(futures_state_age_sec, axis=1)
                for _, row in df.iterrows():
                    existing.add(
                        (
                            str(
                                row.get("base_bot")
                                or _base_bot_name(row.get("bot_name", ""))
                            ).upper(),
                            str(
                                row.get("mode")
                                or _mode_for_current_row(row.get("bot_name", ""))
                            ).upper(),
                            str(row.get("symbol") or "").upper(),
                        )
                    )
            frames.append(df)
            db_error = ValueError("claim source unavailable") if claim_error else None
        except Exception as exc:
            st.warning(
                f"Futures-Status konnte nicht geladen werden: {type(exc).__name__}"
            )
            db_error = exc
    json_rows = _json_futures_rows(existing)
    # DB economics remain primary, but BUY finality comes only from the
    # same explicit generation in durable state/claim metadata.
    evidence = list(json_rows)
    cross_claims = []
    for claim in claim_rows:
        is_cross = claim.get("bot_name") == "CROSS"
        symbol = (position_database._base_symbol(claim.get("symbol")) if is_cross
                  else str(claim.get("symbol") or "").upper())
        try:
            extra = (position_database._strict_claim_extra_object(claim.get("extra_json"))
                     if is_cross else json.loads(claim.get("extra_json") or "{}"))
            if type(extra) is not dict:
                raise ValueError("invalid claim provenance")
        except (TypeError, ValueError):
            db_error = ValueError("invalid claim provenance")
            extra = {}
        else:
            evidence.append({
                "base_bot": _base_bot_name(claim.get("bot_name", "")), "mode": "LIVE",
                "symbol": symbol,
                "entry_id": extra.get("entry_id"),
                "opened_at": claim.get("buy_time"),
                "remaining_exposure_unknown": (
                    is_cross
                    and cross_remaining_exposure_fraction(dict(extra, amount=claim.get("amount"))) is None
                ),
                "entry_price_unverified": extra.get("entry_price_unverified", False),
                "verified_flat_pending_accounting": extra.get("verified_flat_pending_accounting", False),
                "claim_recovery_invalid": extra.get("claim_recovery_invalid", False),
                "partial_claim_recovery_invalid": extra.get("partial_claim_recovery_invalid", False),
                "claim_release_pending": extra.get("claim_release_pending", False),
            })
        if is_cross:
            cross_claims.append({
                "bot_name": "CROSS", "base_bot": "CROSS", "mode": "LIVE",
                "symbol": symbol,
                "entry_id": extra.get("entry_id"), "opened_at": claim.get("buy_time"),
                "remaining_exposure_unknown": True, "state_is_stale": True,
                "margin_usdt": None, "position_size_usdt": None,
                "unrealized_pnl": None, "unrealized_pct": None,
                "_state_source": "claim_registry",
            })
    recorded_openings = {
        (row.get("symbol"), row.get("entry_id"), row.get("opened_at"))
        for row in json_rows + [row for frame in frames for row in frame.to_dict("records")]
        if row.get("base_bot") == "CROSS" and row.get("mode") == "LIVE"
        and isinstance(row.get("entry_id"), str) and row["entry_id"]
        and isinstance(row.get("opened_at"), str) and row["opened_at"]
    }
    claim_only = {
        row["symbol"]: row for row in cross_claims
        if not isinstance(row["entry_id"], str)
        or (row["symbol"], row["entry_id"], row["opened_at"]) not in recorded_openings
    }
    if claim_only:
        frames = [frame.loc[~(
            frame["base_bot"].eq("CROSS") & frame["mode"].eq("LIVE")
            & frame["symbol"].isin(claim_only)
        )].copy() if not frame.empty else frame for frame in frames]
        json_rows = [
            row for row in json_rows
            if (row["base_bot"], row["mode"]) != ("CROSS", "LIVE") or row["symbol"] not in claim_only
        ]
    for frame in frames:
        if "provenance_error" not in frame:
            frame["provenance_error"] = False
        frame["remaining_exposure_unknown"] = False
        for flag in ("claim_recovery_invalid", "partial_claim_recovery_invalid", "claim_release_pending"):
            frame[flag] = False
        for index, row in frame.iterrows():
            generation = row.get("entry_id")
            if not isinstance(generation, str) or not generation.strip():
                frame.at[index, "provenance_error"] = True
                if row.get("base_bot") == "CROSS" and row.get("mode") == "LIVE":
                    frame.at[index, "remaining_exposure_unknown"] = True
                continue
            identity = (row.get("base_bot"), row.get("mode"), str(row.get("symbol", "")).upper())
            same_identity = [item for item in evidence
                             if (item.get("base_bot"), item.get("mode"), item.get("symbol")) == identity]
            matches = [item for item in same_identity if item.get("entry_id") == generation]
            if identity[:2] == ("CROSS", "LIVE"):
                opening = row.get("opened_at")
                matches = [item for item in matches if isinstance(opening, str) and opening
                           and item.get("opened_at") == opening]
                local = next((item for item in matches
                              if item.get("_state_source") == "json_state"), None)
                unknown = local is None or any(
                    _remaining_exposure_unknown(item) for item in matches
                )
                if local is not None and local["_cross_remaining_margin"] is not None:
                    shown = _finite_float_or_none(row.get("margin_usdt"))
                    unknown = unknown or shown is None or not math.isclose(
                        shown, local["_cross_remaining_margin"], rel_tol=1e-9,
                    )
                frame.at[index, "remaining_exposure_unknown"] = unknown
            if not matches:
                frame.at[index, "provenance_error"] = True
            if len(matches) != len(same_identity):
                frame.at[index, "provenance_error"] = True
            if any(_invalid_recovery_provenance(item) for item in matches):
                frame.at[index, "provenance_error"] = True
            for flag in ("entry_price_unverified", "verified_flat_pending_accounting"):
                frame.at[index, flag] = any(item.get(flag) is True for item in matches)
                if any(type(item.get(flag)) is not bool for item in matches):
                    frame.at[index, "provenance_error"] = True
    json_rows = [row for row in json_rows
                 if (row["base_bot"], row["mode"], row["symbol"]) not in existing]
    if json_rows:
        frames.append(pd.DataFrame(json_rows))
    if claim_only:
        frames.append(pd.DataFrame(claim_only.values()))
    if frames:
        result = pd.concat([frame for frame in frames if not frame.empty] or frames,
                           ignore_index=True, sort=False)
        unknown = result["remaining_exposure_unknown"].fillna(False)
        for field in ("margin_usdt", "position_size_usdt", "unrealized_pnl", "unrealized_pct"):
            if field in result.columns:
                result.loc[unknown, field] = None
        result.drop(columns="_cross_remaining_margin", errors="ignore", inplace=True)
        result.attrs["snapshot_status"] = "error" if db_error is not None else "ok"
        result.attrs["state_errors"] = state_errors
        return result
    result = pd.DataFrame()
    result.attrs["snapshot_status"] = "error" if db_error is not None else "ok"
    result.attrs["state_errors"] = state_errors
    return result


@st.cache_data(ttl=5, show_spinner=False)
def load_open_spot_trades() -> list:
    from bot_utils.sim_flag import sim_state_path

    rows = []
    for bot in ("TREND", "SPOT"):
        live_path = f"{LOG_DIRS[bot]}/trades.json"
        for mode, path in (
            ("LIVE", sim_state_path(live_path, False)),
            ("SIM", sim_state_path(live_path, True)),
        ):
            if not os.path.exists(path):
                rows.append({"bot": bot, "mode": mode, "symbol": "",
                             "state_error": "missing", "state_is_stale": True})
                continue
            state_age_sec = state_file_age_sec(path)
            state_age_warning = not is_state_file_fresh(path)
            try:
                trades = _read_dashboard_state_json(path)
                invalid_row = False
                for sym, d in trades.items():
                    if not isinstance(d, dict):
                        invalid_row = True
                        continue
                    if str(d.get("state", "OPEN")).upper() == "CLOSED":
                        continue
                    rows.append(
                        {
                            **d,
                            "bot": bot,
                            "mode": mode,
                            "symbol": sym,
                            "state_is_stale": state_age_warning,
                            "state_age_warning": state_age_warning,
                            "state_age_sec": state_age_sec,
                            "_state_source": "json_state",
                        }
                    )
                if invalid_row:
                    rows.append({"bot": bot, "mode": mode, "symbol": "",
                                 "state_error": "invalid position row", "state_is_stale": True})
            except Exception as exc:
                rows.append(
                    {
                        "bot": bot,
                        "mode": mode,
                        "symbol": "",
                        "state_is_stale": True,
                        "state_age_warning": True,
                        "state_age_sec": state_age_sec,
                        "state_error": type(exc).__name__,
                        "_state_source": "json_state",
                        "_state_path": path,
                    }
                )
    return rows


@st.cache_resource(show_spinner=False)
def _dash_quote_lock():
    # cache_resource exchanges are shared across Streamlit sessions.
    return threading.Lock()


@st.cache_resource(show_spinner=False)
def _dash_spot_exchange():
    """Persistent (cross-rerun) spot connection to the CONFIGURED exchange
    (EXCHANGE in .env). Built once via cache_resource so markets aren't reloaded
    every refresh. Inherits the recvWindow + clock-skew self-heal from
    exchange_config, so it works on every supported venue behind a proxy/GFW."""
    from config.exchange_config import get_spot_exchange_connection

    ex = get_spot_exchange_connection()
    return ex


@st.cache_data(ttl=3, show_spinner=False)
def get_live_prices(symbols: tuple[str, ...] = ()) -> dict:
    """Public quotes with one shared request/fallback budget after initialization.

    This is not a hard wall-clock bound: SDK initialization, rate limits and
    internal retries may take longer. Never race another session's timeout.
    """
    import time
    wanted = tuple(sorted({str(s).upper().replace("/USDT", "").replace("USDT", "")
                           for s in symbols if str(s).strip()}))
    out = {}
    if not wanted:
        return out
    try:
        ex = _dash_spot_exchange()
    except Exception:
        return out
    lock = _dash_quote_lock()
    if not lock.acquire(blocking=False):
        return out
    original_timeout = getattr(ex, "timeout", None)
    deadline = time.monotonic() + 6.0

    def accept(symbol, ticker):
        if not explicit_trade_symbol_matches(ticker, symbol):
            return
        # Public last-trade quotes can be old on illiquid markets. This is an
        # explicit dashboard MTM freshness policy, not an execution guarantee.
        if isinstance(ticker, dict) and ticker.get("timestamp") is not None:
            timestamp = _finite_float_or_none(ticker["timestamp"])
            age = datetime.now(timezone.utc).timestamp() - timestamp / 1000 if timestamp is not None else None
            if age is None or age < -5 or age > 30:
                return
            out.setdefault("_venue_as_of", {})[symbol.replace("/", "")] = datetime.fromtimestamp(timestamp / 1000, timezone.utc).isoformat()
        price = _ticker_price_or_none(ticker)
        if price is not None:
            out[symbol.replace("/", "")] = price

    def remaining_timeout():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        ex.timeout = max(1, min(6000, int(remaining * 1000)))
        return True

    try:
        try:
            if remaining_timeout():
                tickers = ex.fetch_tickers([base + "/USDT" for base in wanted]) or {}
                for symbol, ticker in tickers.items():
                    if isinstance(symbol, str) and symbol in {base + "/USDT" for base in wanted}:
                        accept(symbol, ticker)
        except Exception:
            pass
        for base in wanted:
            if base + "USDT" in out:
                continue
            if not remaining_timeout():
                break
            try:
                accept(base + "/USDT", ex.fetch_ticker(base + "/USDT") or {})
            except Exception:
                pass
        if out:
            out["_received_at"] = datetime.now(timezone.utc).isoformat()
    finally:
        try:
            if original_timeout is not None:
                ex.timeout = original_timeout
        finally:
            lock.release()
    return out


@st.cache_data(ttl=30, show_spinner=False)
def load_bot_params() -> pd.DataFrame:
    if not os.path.exists(DB_PATH):
        return _trade_snapshot_frame("missing")
    try:
        with closing(_ro_connect()) as conn:
            df = pd.read_sql_query(
                "SELECT bot_name, param_name, param_value, updated_at, reason "
                "FROM bot_params ORDER BY updated_at DESC",
                conn,
            )
        return _trade_snapshot_frame("ok", frame=df)
    except Exception as exc:
        return _trade_snapshot_frame("error", error=exc)


@st.cache_data(ttl=30, show_spinner=False)
def load_learning_log(bots: tuple[str, ...] | None = None) -> pd.DataFrame:
    if not os.path.exists(DB_PATH):
        return _trade_snapshot_frame("missing")
    # Limit after filtering so a busy, hidden bot cannot displace the selected history.
    names = [name for bot in (ALL_BOTS if bots is None else bots)
             for name in (bot, f"{bot} (SIM)")]
    placeholders = ", ".join("?" for _ in names)
    try:
        with closing(_ro_connect()) as conn:
            df = pd.read_sql_query(
                "SELECT timestamp, bot_name, action, param_name, old_value, new_value, reason "
                f"FROM learning_log WHERE bot_name COLLATE NOCASE IN ({placeholders}) "
                "ORDER BY timestamp DESC LIMIT 200", conn, params=names,
            )
        return _trade_snapshot_frame("ok", frame=df)
    except Exception as exc:
        return _trade_snapshot_frame("error", error=exc)


#  Risk-Metrics Berechnung


def _position_keys(df: pd.DataFrame) -> pd.Series:
    def col(name):
        return df[name].fillna("").astype(str) if name in df else pd.Series("", index=df.index)
    entry = col("entry_id").str.strip()
    return pd.Series(np.where(entry != "", "entry_id|" + col("bot_name") + "|" + col("mode") + "|" + entry,
                              "legacy|" + col("bot_name") + "|" + col("mode") + "|" + col("symbol") + "|" + col("buy_time")), index=df.index)


def _positions_for_view(view: pd.DataFrame, history: pd.DataFrame | None = None) -> pd.DataFrame:
    # Period/filter selection chooses terminal ideas, but prior partials remain
    # part of each idea's economics. Cash realized still uses only selected fills.
    if history is None or view.empty:
        return aggregate_positions(view)
    terminals = view[pd.to_numeric(view["is_partial"], errors="coerce") == 0]
    keys = set(_position_keys(terminals))
    return aggregate_positions(history[_position_keys(history).isin(keys)])


def aggregate_positions(trades_df: pd.DataFrame) -> pd.DataFrame:
    """Group partial and final close rows into one trading idea.

    Cash PnL is still summed from every row, but winrate/payoff should not count
    a partial TP as an additional independent winning trade.
    """
    if trades_df is None or trades_df.empty:
        return pd.DataFrame(columns=[
            "entry_id", "profit_usdt", "sell_time", "terminal_events"
        ])
    df = trades_df.copy()
    defaults = {
        "bot_name": "",
        "symbol": "",
        "buy_time": "",
        "sell_time": "",
        "profit_usdt": 0.0,
        "invested_usdt": float("nan"),
        "is_partial": 0,
        "entry_id": "",
        "mode": "",
        "is_futures": 0,
        "position_type": "",
    }
    for col, default in defaults.items():
        if col not in df.columns:
            df[col] = default
    df["_position_key"] = _position_keys(df)
    scope_columns = (
        "bot_name", "mode", "symbol", "buy_time", "is_futures", "position_type"
    )
    df["_scope_token"] = df[list(scope_columns)].fillna("").astype(str).agg(
        "|".join, axis=1
    )
    partial_values = pd.to_numeric(df["is_partial"], errors="coerce")
    df["_partial_valid"] = partial_values.isin([0, 1])
    df["_is_terminal"] = partial_values == 0
    df["_sell_sort"] = pd.to_datetime(df["sell_time"], errors="coerce", utc=True)
    df["_terminal_sell_sort"] = df["_sell_sort"].where(df["_is_terminal"])
    df["_terminal_sell_text"] = df["sell_time"].where(df["_is_terminal"])
    grouped = (
        df.groupby("_position_key", dropna=False, sort=False)
        .agg(
            entry_id=("entry_id", "first"),
            bot_name=("bot_name", "first"),
            symbol=("symbol", "first"),
            buy_time=("buy_time", "first"),
            sell_time=("_terminal_sell_text", "first"),
            profit_usdt=("profit_usdt", "sum"),
            invested_usdt=("invested_usdt", lambda values: pd.to_numeric(values, errors="coerce").sum(min_count=len(values))),
            fills=("profit_usdt", "size"),
            partial_events=(
                "is_partial",
                lambda s: int(pd.to_numeric(s, errors="coerce").fillna(0).sum()),
            ),
            terminal_events=("_is_terminal", "sum"),
            invalid_partial_flags=("_partial_valid", lambda s: int((~s).sum())),
            invalid_sell_times=("_sell_sort", lambda s: int(s.isna().sum())),
            scope_variants=("_scope_token", "nunique"),
            latest_sell=("_sell_sort", "max"),
            terminal_sell=("_terminal_sell_sort", "max"),
        )
        .reset_index(drop=True)
    )
    return grouped[
        (grouped["terminal_events"] == 1)
        & (grouped["invalid_partial_flags"] == 0)
        & (grouped["invalid_sell_times"] == 0)
        & (grouped["scope_variants"] == 1)
        & grouped["latest_sell"].notna()
        & (grouped["latest_sell"] == grouped["terminal_sell"])
    ].reset_index(drop=True)


def build_pnl_snapshot(
    trades_df: pd.DataFrame,
    open_spot_rows: list,
    open_fut_df: pd.DataFrame,
    live_prices: dict,
    bot_filter: set | None = None,
) -> dict:
    """Money completeness is independent for each bot and LIVE/SIM/LEGACY.

    A missing source, stale quote, or unresolved BUY basis is unknown, not zero.
    Verified-flat accounting records remain visible but are not open exposure.
    """
    def bucket():
        return dict(realized=0.0, unrealized=0.0, net=0.0, open_count=0,
                    open_spot=0, open_futures=0, fills=0, positions=0,
                    price_unavailable=0, pending_accounting=0,
                    realized_complete=True, unrealized_complete=True, reasons=[])

    modes = {mode: bucket() for mode in ("LIVE", "SIM", "LEGACY")}
    bots = {bot: {"mode": BOT_MODES.get(bot, "SIM"), **bucket()} for bot in ALL_BOTS}
    bot_modes = {bot: {mode: bucket() for mode in modes} for bot in ALL_BOTS}
    allowed = set(ALL_BOTS) if bot_filter is None else set(bot_filter)

    def targets(bot, mode):
        if bot not in allowed:
            return ()
        return (modes.setdefault(mode, bucket()), bots.setdefault(bot, bucket()),
                bot_modes.setdefault(bot, {}).setdefault(mode, bucket()))

    def unknown(groups, reason, *, realized=False):
        for group in groups:
            group["realized_complete" if realized else "unrealized_complete"] = False
            if reason not in group["reasons"]:
                group["reasons"].append(reason)

    history_status = getattr(trades_df, "attrs", {}).get("snapshot_status", "ok")
    if history_status != "ok":
        for bot in allowed:
            for mode in modes:
                unknown(targets(bot, mode), "history source unavailable", realized=True)
    if trades_df is not None:
        for _, row in trades_df.iterrows():
            bot = _base_bot_name(row.get("base_bot") or row.get("bot_name", ""))
            mode = str(row.get("mode") or _mode_for_historical_row(row)).upper()
            if mode == "UNKNOWN":
                for candidate in ("LIVE", "SIM"):
                    unknown(targets(bot, candidate), "historical trade mode unverified", realized=True)
                continue
            mode = mode if mode in modes else "LEGACY"
            groups = targets(bot, mode)
            value = _finite_float_or_none(row.get("profit_usdt"))
            if value is None:
                unknown(groups, "invalid realized fill", realized=True)
            for group in groups:
                group["fills"] += 1
                group["realized"] += value if value is not None else 0.0
        if not trades_df.empty:
            frame = trades_df.copy()
            if "base_bot" not in frame:
                frame["base_bot"] = frame["bot_name"].map(_base_bot_name)
            if "mode" not in frame:
                frame["mode"] = frame.apply(_mode_for_historical_row, axis=1)
            for (bot, mode), rows in frame.groupby(["base_bot", "mode"]):
                if mode == "UNKNOWN":
                    continue
                groups = targets(_base_bot_name(bot), str(mode).upper())
                if groups:
                    position_count = len(aggregate_positions(rows))
                    for group in groups:
                        group["positions"] += position_count

    future_status = getattr(open_fut_df, "attrs", {}).get("snapshot_status", "ok")
    if future_status != "ok":
        for bot in allowed & {"FUTURES", "CROSS", "FUTREND"}:
            for mode in modes:
                unknown(targets(bot, mode), "futures source unavailable")
    for bot, mode, _error in getattr(open_fut_df, "attrs", {}).get("state_errors", []):
        unknown(targets(bot, mode), "state source unavailable")

    rows = [(row, "spot") for row in (open_spot_rows or [])]
    if open_fut_df is not None:
        rows.extend((row, "futures") for _, row in open_fut_df.iterrows())
    for row, kind in rows:
        bot = _base_bot_name(row.get("base_bot") or row.get("bot_name") or row.get("bot", ""))
        mode = str(row.get("mode", "SIM")).upper()
        mode = mode if mode in modes else "LEGACY"
        groups = targets(bot, mode)
        if not groups:
            continue
        if row.get("state_error") or not str(row.get("symbol", "")).strip():
            unknown(groups, "state source unavailable")
            continue
        if _confirmed_pending_flat(row):
            for group in groups:
                group["pending_accounting"] += 1
            unknown(groups, "verified flat: accounting pending")
            continue
        for group in groups:
            group["open_count"] += 1
            group["open_" + kind] += 1
        if _remaining_exposure_unknown(row):
            unknown(groups, "remaining exposure unconfirmed")
            continue
        stale = _invalid_recovery_provenance(row)
        for key in ("state_is_stale", "state_age_warning", "provenance_error", "entry_price_unverified", "verified_flat_pending_accounting"):
            value = row.get(key, False)
            if isinstance(value, (bool, np.bool_)):
                stale = stale or bool(value)
            elif not (value is None or (isinstance(value, (float, np.floating)) and math.isnan(value))):
                stale = True
        if stale:
            unknown(groups, "stale state or unverified entry basis")
            continue
        if kind == "spot":
            buy = _finite_float_or_none(_state_value_prefer_key(row, "buy_price", "buy"))
            amount = _finite_float_or_none(row.get("amount"))
            symbol = str(row.get("symbol", "")).upper().replace("/USDT", "").replace("USDT", "")
            quote = _finite_float_or_none(live_prices.get(symbol + "USDT"))
            value = (spot_unrealized_pnl(buy, quote, amount)
                     if all(item is not None and item > 0 for item in (buy, amount, quote)) else None)
        else:
            entry = _finite_float_or_none(row.get("entry_price"))
            quote = _finite_float_or_none(row.get("current_price"))
            margin = _finite_float_or_none(row.get("margin_usdt"))
            leverage = _finite_float_or_none(row.get("leverage"))
            value = (_finite_float_or_none(_futures_row_unrealized(row))
                     if all(item is not None and item > 0 for item in (entry, quote, margin, leverage)) else None)
        if value is None:
            unknown(groups, "price or basis unavailable")
            for group in groups:
                group["price_unavailable"] += 1
        else:
            for group in groups:
                group["unrealized"] += value

    all_groups = list(modes.values()) + list(bots.values())
    all_groups += [group for mapping in bot_modes.values() for group in mapping.values()]
    for group in all_groups:
        if not group["realized_complete"] or not math.isfinite(group["realized"]):
            group["realized"] = None
        if not group["unrealized_complete"] or not math.isfinite(group["unrealized"]):
            group["unrealized"] = None
        subtotal = (group["realized"] + group["unrealized"]
                    if group["realized"] is not None and group["unrealized"] is not None else None)
        if subtotal is not None and not math.isfinite(subtotal):
            subtotal = None
        group["booked_plus_price_mtm"] = subtotal
        # The existing open-position helper returns price PnL. It proves no
        # allocation of already-paid funding/entry fees against booked costs.
        # Keep that useful subtotal separate until the full cost join exists.
        group["net_complete"] = (subtotal is not None and group["open_count"] == 0
                                 and group["pending_accounting"] == 0)
        group["net"] = subtotal if group["net_complete"] else None
        if (group["open_count"] or group["pending_accounting"]):
            group["reasons"].append("open cash costs are not fully reconciled")
    return {"modes": modes, "bots": bots, "bot_modes": bot_modes}


def _booked_pnl_curve(trades_df: pd.DataFrame) -> pd.DataFrame | None:
    """Build one realized cashflow point per UTC booking time."""
    sell_time = _closed_booking_times(trades_df["sell_time"])
    if sell_time.isna().any():
        return None
    by_time = trades_df["profit_usdt"].astype(float).groupby(sell_time, sort=True)
    curve = by_time.sum(min_count=1).rename_axis("sell_time").reset_index()
    curve["cum_pnl"] = curve["profit_usdt"].cumsum()
    curve["peak"] = curve["cum_pnl"].cummax().clip(lower=0.0)
    curve["drawdown"] = curve["peak"] - curve["cum_pnl"]
    if not np.isfinite(curve["drawdown"]).all():
        return None
    return curve


def compute_metrics(trades_df: pd.DataFrame, history_df: pd.DataFrame | None = None) -> dict:
    """
    Liefert das volle Set Performance-Metriken.
    Returns 'N/A' when there is not enough data.

    P&L-Summe: alle Trades inkl. is_partial=1 (Partial-Close Ereignisse
    are real realized gains and must be counted).
    Win-Rate: nur is_partial=0 (Final-Closes), damit ein Trade der einen
    Partial-Win + final Win is not counted twice as a "Win".
    """
    n = len(trades_df)
    if n == 0:
        return {"trades": 0}

    pnl = trades_df["profit_usdt"].astype(float)
    pos_df = _positions_for_view(trades_df, history_df)
    pos_pnl = (
        pos_df["profit_usdt"].astype(float)
        if not pos_df.empty else pd.Series(dtype=float)
    )

    wins = pos_pnl[pos_pnl > 0]
    losses = pos_pnl[pos_pnl < 0]
    n_positions = len(pos_pnl)

    total_pnl = pnl.sum()  # alle Fills inkl. Partials
    win_rate = (len(wins) / n_positions * 100) if n_positions > 0 else 0.0
    avg_win = wins.mean() if len(wins) > 0 else 0.0
    avg_loss = losses.mean() if len(losses) > 0 else 0.0
    avg_trade = pos_pnl.mean() if n_positions > 0 else 0.0

    # Profit Factor  sum gains / |sum losses|
    sum_wins = wins.sum() if len(wins) > 0 else 0
    sum_losses = abs(losses.sum()) if len(losses) > 0 else 0
    pf = (
        (sum_wins / sum_losses)
        if sum_losses > 0
        else float("inf")
        if sum_wins > 0
        else 0.0
    )

    # Win/Loss Ratio
    wl_ratio = (
        (avg_win / abs(avg_loss))
        if avg_loss != 0
        else float("inf")
        if avg_win > 0
        else 0.0
    )

    # Expectancy
    expectancy = avg_trade

    # Net campaign return on its complete capital basis, independent of sizing.
    capital = pd.to_numeric(pos_df.get("invested_usdt", pd.Series(dtype=float)), errors="coerce")
    if n_positions >= 3 and len(capital) == n_positions and np.isfinite(capital).all() and (capital > 0).all():
        returns = pos_pnl.values / capital.values
        std = np.std(returns, ddof=1)
        sharpe = (np.mean(returns) / std * math.sqrt(n_positions)) if std > 0 else None
        d_std = math.hypot(*(min(float(value), 0.0) for value in returns)) / math.sqrt(n_positions)
        sortino = (
            (np.mean(returns) / d_std * math.sqrt(n_positions)) if d_std > 0 else None
        )
    else:
        sharpe = sortino = None

    curve = _booked_pnl_curve(trades_df)
    max_dd = curve["drawdown"].max() if curve is not None else None

    # Best & Worst
    best = pos_pnl.max() if n_positions else 0.0
    worst = pos_pnl.min() if n_positions else 0.0

    # Streaks
    is_win_arr = (pos_pnl > 0).astype(int).values
    cur, best_streak, worst_streak, cur_loss = 0, 0, 0, 0
    for v in is_win_arr:
        if v == 1:
            cur += 1
            cur_loss = 0
            best_streak = max(best_streak, cur)
        else:
            cur_loss += 1
            cur = 0
            worst_streak = max(worst_streak, cur_loss)

    return {
        "trades": n_positions,
        "fills": n,
        "total": total_pnl,
        "win_rate": win_rate,
        "wins": len(wins),
        "losses": len(losses),
        "avg_win": avg_win,
        "avg_loss": avg_loss,
        "avg_trade": avg_trade,
        "profit_factor": pf,
        "wl_ratio": wl_ratio,
        "expectancy": expectancy,
        "sharpe": sharpe,
        "sortino": sortino,
        "max_dd": max_dd,
        "best": best,
        "worst": worst,
        "best_streak": best_streak,
        "worst_streak": worst_streak,
    }


#  Header

st.markdown(
    f"""
    <div style="display:flex; flex-wrap:wrap; align-items:center; gap:12px; margin-bottom:8px;">
        <span style="font-size:1.6rem; font-weight:750; letter-spacing:-0.03em;">Obsidian <span style="color:#a39db8;">Terminal</span></span>
        <span style="font-size:0.75rem; color:#b9a9f5; background:#322a5e; padding:4px 10px; border-radius:6px; font-weight:600;">v{html.escape(APP_VERSION)}</span>
    </div>
    <div style="color:#a39db8; font-size:0.9rem; margin-bottom:20px;">Spot &amp; Futures · Operations, performance &amp; research</div>
    """,
    unsafe_allow_html=True,
)

# Auto-Refresh + Status in Sidebar
with st.sidebar:
    st.markdown(
        '<div class="section-title" style="margin-top:0;">REFRESH</div>',
        unsafe_allow_html=True,
    )
    auto_refresh = st.checkbox("Auto-refresh (10s)", value=True)
    if st.button("  Refresh now", use_container_width=True):
        for loader in (load_all_trades, load_futures_live, load_open_spot_trades,
                       get_live_prices, load_bot_params, load_learning_log,
                       load_training_status, load_capture_runtime_status):
            loader.clear()
        st.rerun()

    st.markdown('<div class="section-title">FILTERS</div>', unsafe_allow_html=True)
    period_choice = st.selectbox(
        "Time period",
        ["All time", "Last 24h", "Last 7 days", "Last 30 days", "Last 90 days"],
        index=0,
    )
    bot_filter = st.multiselect("Bots", ALL_BOTS, default=ALL_BOTS)
    selected_bots = set(bot_filter)
    visible_bots = [bot for bot in ALL_BOTS if bot in selected_bots]

    st.markdown(
        '<div style="margin-top:24px; padding:14px; background:rgba(15,20,29,0.6); '
        'border-radius:10px; border:1px solid rgba(255,255,255,0.05); font-size:0.75rem;">'
        f'<div style="color:#a39db8;">UI refresh</div>'
        f'<div style="color:#cbd5e1; font-family:JetBrains Mono; font-weight:600; margin-top:4px;">'
        f"{datetime.now().strftime('%H:%M:%S')}</div></div>",
        unsafe_allow_html=True,
    )


#  Filter anwenden

trade_history_cutoff = datetime.now(timezone.utc)
trades_raw = load_all_trades()
trade_snapshot_status = str(trades_raw.attrs.get("snapshot_status") or "error")
if trade_snapshot_status != "ok":
    error_type = str(trades_raw.attrs.get("snapshot_error_type") or "unavailable")
    st.error(
        "Trade database snapshot unavailable "
        f"({trade_snapshot_status}: {error_type}). "
        "Realized PnL and performance KPIs are withheld until a valid read succeeds."
    )
future_booking_count = 0
latest_included_close = "unknown"
undated_live_bots = set()
if not trades_raw.empty:
    future_bookings = trades_raw["sell_time"] > trade_history_cutoff
    if future_bookings.any():
        future_booking_count = int((future_bookings & trades_raw["base_bot"].isin(selected_bots)).sum())
        trades_raw = trades_raw.loc[~future_bookings]
    latest_close = trades_raw["sell_time"].max()
    if pd.notna(latest_close):
        latest_included_close = str(latest_close)
    # Without a close time, an untagged LEGACY row has no proved pre-cutover mode.
    undated = trades_raw["sell_time"].isna() & trades_raw["mode"].ne("SIM")
    undated_live_bots = selected_bots.intersection(trades_raw.loc[undated, "base_bot"])

with st.sidebar:
    st.caption(f"Latest included close (UTC): {latest_included_close}")
    if future_booking_count:
        timestamps = "booking timestamp is" if future_booking_count == 1 else "booking timestamps are"
        st.warning(f"{future_booking_count} {timestamps} later than the dashboard as-of time. Excluded from history.")

trades = trades_raw.copy()
if not trades.empty:
    period_days = {"Last 24h": 1, "Last 7 days": 7, "Last 30 days": 30, "Last 90 days": 90}.get(period_choice)
    if period_days is not None:
        cutoff = trade_history_cutoff - timedelta(days=period_days)
        trades = trades[trades["sell_time"] >= cutoff]
    bot_col = "base_bot" if "base_bot" in trades.columns else "bot_name"
    trades = trades[trades[bot_col].map(_base_bot_name).isin(selected_bots)]


#  TABS

dashboard_views = ("Overview", "Trades", "Positions", "Performance", "Bots")
selected_view = st.session_state.get("dashboard_active_view", "Overview")
if selected_view not in dashboard_views:
    selected_view = "Overview"
    st.session_state.dashboard_active_view = selected_view
with st.container(key="workspace_navigation"):
    navigation_columns = st.columns(len(dashboard_views))
    for navigation_column, view in zip(navigation_columns, dashboard_views):
        with navigation_column:
            st.button(view,
                      key="dashboard_view_" + view.lower(),
                      type="primary" if view == selected_view else "secondary",
                      on_click=_select_dashboard_view, args=(view,), use_container_width=True)
needs_position_sources = bool(visible_bots) and selected_view in {"Overview", "Positions"}
view_titles = {
    "Overview": ("Portfolio overview", "Recorded performance and current position evidence, grouped by trading mode."),
    "Trades": ("Trade journal", "Inspect recorded executions, partial exits and position history."),
    "Positions": ("Position monitor", "Tracked positions with valuation quality and source freshness."),
    "Performance": ("Performance analysis", "Review historical returns, drawdowns and trade distributions."),
    "Bots": ("Bot research & parameters", "Compare recorded bot performance, research status and parameter adjustments."),
}
view_title, view_description = view_titles[selected_view]
st.markdown(
    f'<div class="workspace-heading">{html.escape(view_title)}</div>'
    f'<div class="workspace-description">{html.escape(view_description)}</div>',
    unsafe_allow_html=True,
)
if not visible_bots:
    st.info("Select at least one bot in the sidebar.")
elif selected_view in {"Overview", "Bots"}:
    _render_training_status(load_training_status())
    if "FUTURES" in selected_bots:
        _render_capture_quality(load_capture_runtime_status())

#  Separate LIVE (real money) from SIM (paper)
# The headline number is LIVE-only (real money, matches the exchange); SIM
# paper gains are reported separately so they're never mistaken for profit.
if not trades.empty and "mode" in trades.columns:
    live_trades = trades[trades["mode"] == "LIVE"]
else:
    live_trades = trades

# Open positions count (spot + futures)
open_spot_all = load_open_spot_trades() if needs_position_sources else []
open_spot_all = [
    row
    for row in open_spot_all
    if _base_bot_name(row.get("bot") or row.get("bot_name") or "") in selected_bots
]
open_spot_stale_all = [
    t for t in open_spot_all if t.get("state_is_stale") or t.get("state_error")
]
open_spot_active_all = [
    t
    for t in open_spot_all
    if not (t.get("state_is_stale") or t.get("state_error"))
]
open_spot_live = [t for t in open_spot_active_all if t.get("mode", "SIM") == "LIVE"]
open_fut_all = load_futures_live() if needs_position_sources else pd.DataFrame()
if needs_position_sources and selected_bots.intersection({"FUTURES", "CROSS", "FUTREND"}):
    if open_fut_all.attrs.get("snapshot_status") != "ok":
        st.warning("Futures database snapshot unavailable. Local position records may be incomplete.")
    for bot, mode, _error in open_fut_all.attrs.get("state_errors", []):
        if bot in selected_bots:
            st.warning(f"{bot} {mode} position source unavailable. Exposure is unconfirmed.")
if not open_fut_all.empty:
    _overview_fut_col = (
        "base_bot" if "base_bot" in open_fut_all.columns else "bot_name"
    )
    if _overview_fut_col in open_fut_all.columns:
        open_fut_all = open_fut_all[
            open_fut_all[_overview_fut_col].map(_base_bot_name).isin(selected_bots)
        ].copy()
if not open_fut_all.empty and "state_is_stale" in open_fut_all.columns:
    open_fut_active_all = open_fut_all[
        ~open_fut_all["state_is_stale"].fillna(False)
    ].copy()
    open_fut_stale_all = open_fut_all[
        open_fut_all["state_is_stale"].fillna(False)
    ].copy()
else:
    open_fut_active_all = open_fut_all
    open_fut_stale_all = (
        open_fut_all.iloc[0:0] if not open_fut_all.empty else open_fut_all
    )
if not open_fut_all.empty and "mode" in open_fut_all.columns:
    open_fut_live = open_fut_active_all[
        open_fut_active_all["mode"] == "LIVE"
    ].copy()
else:
    open_fut_live = open_fut_active_all
spot_symbols = tuple(
    sorted(
        {
            str(t.get("symbol", ""))
            .upper()
            .replace("/USDT", "")
            .replace("USDT", "")
            for t in open_spot_all
            if isinstance(t, dict) and str(t.get("symbol", "")).strip()
        }
    )
)
live_prices_kpi = get_live_prices(spot_symbols) if needs_position_sources else {}
if needs_position_sources:
  with st.sidebar:
    st.caption(f"Public quote receipt (UTC): {live_prices_kpi.get('_received_at', 'unknown')}")
    st.caption("Venue quote timestamp: " + (str(live_prices_kpi["_venue_as_of"]) if live_prices_kpi.get("_venue_as_of") else "unavailable (receipt-only)"))
    if not open_fut_all.empty and "last_update" in open_fut_all:
        _state_times = pd.to_datetime(open_fut_all["last_update"], errors="coerce", utc=True).dropna()
        st.caption(f"Futures source updates (UTC): {_state_times.min() if not _state_times.empty else 'unknown'} — {_state_times.max() if not _state_times.empty else 'unknown'}")
    _spot_ages = [_finite_float_or_none(row.get("state_age_sec")) for row in open_spot_all]
    _spot_ages = [age for age in _spot_ages if age is not None]
    st.caption(f"Spot state source age: {max(_spot_ages):.0f}s (oldest)" if _spot_ages else "Spot state source age: unknown")
pnl_snapshot = build_pnl_snapshot(
    trades,
    open_spot_all,
    open_fut_all,
    live_prices_kpi,
    selected_bots,
)
live_money = pnl_snapshot["modes"]["LIVE"]
sim_money = pnl_snapshot["modes"]["SIM"]
legacy_money = pnl_snapshot["modes"]["LEGACY"]
live_total = live_money["realized"]
sim_total = sim_money["realized"]
total_unreal = live_money["unrealized"]
net_pnl = live_money["net"]
total_open = int(live_money["open_count"])
live_price_missing = int(live_money.get("price_unavailable", 0) or 0)
open_spot = open_spot_live
open_fut = open_fut_live

live_history_complete = trade_snapshot_status == "ok" and live_money["realized"] is not None
if trade_snapshot_status == "ok" and not live_history_complete:
    st.warning("LIVE performance is unavailable because some trade modes are unverified.")
period_has_undated_live = period_choice != "All time" and bool(undated_live_bots)
if period_has_undated_live and selected_view in {"Overview", "Performance", "Bots"}:
    st.warning("Some LIVE booking times are unavailable. Period statistics cover dated fills only.")

if selected_view == "Overview" and visible_bots:

    complete_net = live_money["net_complete"] and not period_has_undated_live
    st.caption("LIVE | Money completeness: " + ("complete" if complete_net else "incomplete | values marked Unknown are not zero"))
    if live_money["booked_plus_price_mtm"] is not None and not live_money["net_complete"] and not period_has_undated_live:
        st.caption("Booked result + open price PnL: " + _money_text(live_money["booked_plus_price_mtm"])
                   + " USDT. Open funding and fees are not fully reconciled; net result is unavailable.")
    c1, c2, c3 = st.columns(3)
    for column, label, value in ((c1, "REALIZED (LIVE)", None if period_has_undated_live else live_total),
                                 (c2, "OPEN PRICE PNL (LIVE)", total_unreal),
                                 (c3, "NET MTM (LIVE)", None if period_has_undated_live else net_pnl)):
        with column:
            detail = "USDT · LIVE · booked history only" if label == "REALIZED (LIVE)" else "USDT · LIVE"
            st.markdown(_kpi_card(label, value, detail, "#6a5cc0"), unsafe_allow_html=True)
    st.caption(f"Tracked open-position records: {total_open} (not exchange-flatness proof) · Accounting pending: {live_money['pending_accounting']} · "
               f"SIM realized: {_money_text(sim_total)} · LEGACY realized: {_money_text(legacy_money['realized'])}")
    if live_money["reasons"]:
        st.warning("; ".join(live_money["reasons"]))
    if not open_fut_stale_all.empty:
        stale_bots = ", ".join(
            sorted(
                {
                    str(v)
                    for v in open_fut_stale_all.get("bot_name", [])
                    if str(v).strip()
                }
            )
        )
        st.warning(
            f"{len(open_fut_stale_all)} stale futures source row(s) remain tracked; MTM is unconfirmed"
            + (f": {stale_bots}" if stale_bots else "")
        )
    if open_spot_stale_all:
        stale_labels = sorted(
            {
                str(row.get("bot") or row.get("bot_name") or "").strip()
                for row in open_spot_stale_all
                if str(row.get("bot") or row.get("bot_name") or "").strip()
            }
        )
        st.warning(
            f"{len(open_spot_stale_all)} stale/unreadable spot state row(s) "
            "remain tracked; MTM and exposure are unconfirmed"
            + (f": {', '.join(stale_labels)}" if stale_labels else "")
        )
    if live_price_missing:
        st.warning(
            f"{live_price_missing} tracked LIVE position(s) lack verified valuation evidence; "
            "Unrealized and Net MTM remain Unknown, not a partial subtotal."
        )

    #  Per-Bot Summary
    _section("Performance by bot & mode")
    bot_cols = st.columns(min(3, len(visible_bots)))
    bot_trade_col = (
        "base_bot" if not trades.empty and "base_bot" in trades.columns else "bot_name"
    )
    for idx, bot in enumerate(visible_bots):
        configured_mode = BOT_MODES.get(bot, "SIM")
        mode_buckets = pnl_snapshot.get("bot_modes", {}).get(bot, {}) or {}

        def _bucket_has_money(mode: str) -> bool:  # noqa: B023 - called in-loop only
            bucket = mode_buckets.get(mode, {}) or {}
            try:
                return (
                    abs(float(bucket.get("realized", 0.0) or 0.0)) > 1e-9
                    or abs(float(bucket.get("unrealized", 0.0) or 0.0)) > 1e-9
                    or int(bucket.get("open_count", 0) or 0) > 0
                    or int(bucket.get("fills", 0) or 0) > 0
                )
            except Exception:
                return False

        bot_mode = configured_mode
        if not _bucket_has_money(bot_mode):
            for candidate in ("LIVE", "SIM", "LEGACY"):
                if candidate != bot_mode and _bucket_has_money(candidate):
                    bot_mode = candidate
                    break
        mode_trades = (
            trades[trades["mode"] == bot_mode]
            if not trades.empty and "mode" in trades.columns
            else trades
        )
        bot_trades = (
            mode_trades[mode_trades[bot_trade_col] == bot]
            if not mode_trades.empty
            else pd.DataFrame()
        )
        bot_metrics = compute_metrics(bot_trades, trades_raw)
        accent = BOT_ACCENTS[bot]
        with bot_cols[idx % len(bot_cols)]:
            bot_money = mode_buckets.get(bot_mode, {}) or {}
            pnl = bot_money.get("realized")
            unr = bot_money.get("unrealized")
            net = bot_money.get("net")
            open_n = int(bot_money.get("open_count", 0))
            n = bot_metrics.get("trades", 0) if pnl is not None else "Unknown"
            wr_b = f'{bot_metrics.get("win_rate", 0):.0f}%' if pnl is not None else "Unknown"
            avg_b = _money_text(bot_metrics.get("avg_trade", 0) if pnl is not None else None)

            pnl_color = "#94a3b8" if net is None else "#22c55e" if net > 0 else "#ef4444" if net < 0 else "#94a3b8"

            badge = _mode_badge(bot_mode)

            bot_card_html = (
                f'<div class="bot-summary" style="border-top:3px solid {accent};">'
                '<div class="bot-summary-heading">'
                f'<span class="bot-summary-name">{html.escape(bot)}</span>{badge}</div>'
                f'<div class="bot-summary-subtitle">{html.escape(BOT_SUBTITLES[bot])}</div>'
                f'<div class="bot-summary-net" style="color:{pnl_color};">{_money_text(net)} '
                '<span class="kpi-sub">USDT net</span></div>'
                '<div class="bot-summary-grid">'
                f'<div><span>Realized</span><b>{_money_text(pnl)}</b></div>'
                f'<div><span>Unrealized</span><b>{_money_text(unr)}</b></div>'
                f'<div><span>Open positions</span><b>{open_n}</b></div>'
                f'<div><span>Closed positions</span><b>{n}</b></div>'
                f'<div><span>Win rate</span><b>{wr_b}</b></div>'
                f'<div><span>Avg trade</span><b>{avg_b}</b></div>'
                '</div></div>'
            )
            st.markdown(bot_card_html, unsafe_allow_html=True)

    #  Equity Curve + Drawdown
    _section("LIVE Realized PnL & Drawdown")
    if not live_history_complete:
        st.caption("The equity curve requires complete LIVE history.")
    elif undated_live_bots:
        st.caption("The LIVE curve is unavailable because booking times are unavailable for "
                   + ", ".join(sorted(undated_live_bots)) + ".")
    elif live_trades.empty:
        st.info("No LIVE fills in the selected period.")
    elif (eq_df := _booked_pnl_curve(live_trades)) is not None:
        fig = go.Figure()

        # Cumulative realized PnL
        fig.add_trace(
            go.Scatter(
                x=eq_df["sell_time"],
                y=eq_df["cum_pnl"],
                mode="lines",
                line=dict(color="#b07ae0", width=2.5),
                fill="tozeroy",
                fillcolor="rgba(79,180,192,0.08)",
                name="Cumulative realized PnL",
            )
        )

        # Peak line
        fig.add_trace(
            go.Scatter(
                x=eq_df["sell_time"],
                y=eq_df["peak"],
                mode="lines",
                line=dict(color="rgba(106,92,192,0.4)", width=1, dash="dot"),
                name="Realized PnL peak",
            )
        )

        # Per-Bot Punkte
        for bot in visible_bots:
            bot_times = live_trades.loc[live_trades[bot_trade_col] == bot, "sell_time"]
            bot_eq = eq_df[eq_df["sell_time"].isin(bot_times)]
            if not bot_eq.empty:
                fig.add_trace(
                    go.Scatter(
                        x=bot_eq["sell_time"],
                        y=bot_eq["cum_pnl"],
                        mode="markers",
                        marker=dict(
                            color=BOT_ACCENTS[bot],
                            size=5,
                            line=dict(color="#04060a", width=1),
                        ),
                        name=bot,
                        hovertemplate=(
                            "<b>" + bot + "</b><br>"
                            "%{x|%Y-%m-%d %H:%M}<br>"
                            "Portfolio realized PnL: %{y:.2f} USDT<extra></extra>"
                        ),
                    )
                )

        fig.update_layout(
            height=380,
            margin=dict(l=20, r=20, t=10, b=20),
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font=dict(family="Inter", color="#94a3b8", size=11),
            xaxis=dict(gridcolor="rgba(255,255,255,0.04)", showline=False),
            yaxis=dict(
                gridcolor="rgba(255,255,255,0.04)", title="USDT", showline=False
            ),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
        )
        st.plotly_chart(fig, use_container_width=True)

        # Drawdown unten
        col_left, col_right = st.columns([3, 1])
        with col_left:
            fig_dd = go.Figure()
            fig_dd.add_trace(
                go.Scatter(
                    x=eq_df["sell_time"],
                    y=-eq_df["drawdown"],
                    mode="lines",
                    fill="tozeroy",
                    line=dict(color="#ef4444", width=1.5),
                    fillcolor="rgba(239,68,68,0.15)",
                    name="Realized PnL drawdown",
                )
            )
            fig_dd.update_layout(
                title=dict(
                    text="Realized PnL drawdown",
                    font=dict(size=12, color="#a39db8"),
                    x=0.01,
                ),
                height=200,
                margin=dict(l=20, r=20, t=40, b=20),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font=dict(family="Inter", color="#94a3b8", size=10),
                xaxis=dict(gridcolor="rgba(255,255,255,0.04)", showline=False),
                yaxis=dict(
                    gridcolor="rgba(255,255,255,0.04)", title="USDT", showline=False
                ),
                showlegend=False,
            )
            st.plotly_chart(fig_dd, use_container_width=True)
        with col_right:
            max_dd = eq_df["drawdown"].max()
            current_dd = eq_df["drawdown"].iloc[-1]
            st.markdown(
                _kpi_card("MAX DRAWDOWN", -max_dd, "worst peak-to-trough", "#ef4444"),
                unsafe_allow_html=True,
            )
            st.markdown(
                _kpi_card("CURRENT DD", -current_dd, "from latest peak", "#f59e0b"),
                unsafe_allow_html=True,
            )
    else:
        st.caption("The LIVE curve is unavailable because its cashflows could not be aggregated.")


#
# TAB: TRADES
#
if selected_view == "Trades" and visible_bots and trade_snapshot_status == "ok":
    _section("Trade Journal")

    if trades.empty:
        st.info("No trades match the current filters.")
    else:
        #  Filter-Zeile
        fcols = st.columns([1, 1, 1, 1, 1])
        with fcols[0]:
            mode_options = ["LIVE only", "SIM only", "LEGACY only", "All"]
            mode_f = st.selectbox(
                "Mode",
                mode_options,
                index=0,
            )
        with fcols[1]:
            outcome_f = st.selectbox(
                "Outcome", ["All", "Wins only", "Losses only"], index=0
            )
        with fcols[2]:
            unique_coins = sorted(trades["symbol"].unique().tolist())
            coin_f = st.multiselect("Coins", unique_coins, default=[])
        with fcols[3]:
            reasons = sorted(trades["reason"].fillna("").unique().tolist())
            reason_f = st.multiselect("Reasons", reasons, default=[])
        with fcols[4]:
            type_f = st.selectbox("Type", ["All", "Spot only", "Futures only"], index=0)

        view = trades.copy()
        if "mode" in view.columns and mode_f != "All":
            wanted = mode_f.split()[0]
            view = view[view["mode"] == wanted]
        if outcome_f == "Wins only":
            view = view[view["profit_usdt"] > 0]
        elif outcome_f == "Losses only":
            view = view[view["profit_usdt"] < 0]
        if coin_f:
            view = view[view["symbol"].isin(coin_f)]
        if reason_f:
            view = view[view["reason"].fillna("").isin(reason_f)]
        if type_f == "Spot only":
            view = view[view["is_futures"] == 0]
        elif type_f == "Futures only":
            view = view[view["is_futures"] == 1]

        # Summary over filtered data.
        sub_metrics = compute_metrics(view, trades_raw)
        m1, m2, m3, m4 = st.columns(4)
        with m1:
            st.markdown(
                _kpi_card(
                    "FILTERED P&L",
                    sub_metrics.get("total", 0),
                    f"{sub_metrics.get('trades', 0)} trades",
                    "#6a5cc0",
                ),
                unsafe_allow_html=True,
            )
        with m2:
            st.markdown(
                _kpi_card(
                    "AVG TRADE", sub_metrics.get("avg_trade", 0), "per trade", "#b07ae0"
                ),
                unsafe_allow_html=True,
            )
        with m3:
            st.markdown(
                _kpi_card(
                    "BEST", sub_metrics.get("best", 0), "single trade", "#22c55e"
                ),
                unsafe_allow_html=True,
            )
        with m4:
            st.markdown(
                _kpi_card(
                    "WORST", sub_metrics.get("worst", 0), "single trade", "#ef4444"
                ),
                unsafe_allow_html=True,
            )

        #  Table
        st.markdown('<div style="margin-top:18px;"></div>', unsafe_allow_html=True)

        display = view.copy()
        display["sell_time"] = display["sell_time"].dt.strftime("%Y-%m-%d %H:%M")
        display["buy_time"] = display["buy_time"].dt.strftime("%Y-%m-%d %H:%M")

        def _type_label(row):
            if row.get("is_futures", 0) == 1:
                lev = row.get("leverage", 0)
                pt = row.get("position_type", "")
                return f"{pt} {int(lev) if lev else ''}x"
            return "Spot"

        display["type"] = display.apply(_type_label, axis=1)

        # fmt: off - source-level regression tests protect this column contract.
        show_cols = ["sell_time", "mode", "bot_name", "symbol", "type",
                     "buy_price", "sell_price", "profit_pct", "profit_usdt",
                     "invested_usdt", "reason"]
        # fmt: on
        # Add RSI if present
        if "rsi_1h" in display.columns:
            show_cols.insert(9, "rsi_1h")

        display = display[show_cols].rename(
            columns={
                "sell_time": "Closed",
                "mode": "Mode",
                "bot_name": "Bot",
                "symbol": "Coin",
                "type": "Type",
                "buy_price": "Entry",
                "sell_price": "Exit",
                "profit_pct": "P&L %",
                "profit_usdt": "P&L USDT",
                "invested_usdt": "Size",
                "rsi_1h": "RSI 1h",
                "reason": "Reason",
            }
        )

        # Numerische Werte formatieren BEVOR sie an die HTML-Tabelle gehen
        display_fmt = display.copy()
        display_fmt["Entry"] = display_fmt["Entry"].apply(
            lambda v: f"{v:.6f}" if pd.notna(v) else ""
        )
        display_fmt["Exit"] = display_fmt["Exit"].apply(
            lambda v: f"{v:.6f}" if pd.notna(v) else ""
        )
        display_fmt["P&L %"] = display_fmt["P&L %"].apply(
            lambda v: f"{v:+.2f}%" if pd.notna(v) else ""
        )
        display_fmt["P&L USDT"] = display_fmt["P&L USDT"].apply(
            lambda v: f"{v:+.2f}" if pd.notna(v) else ""
        )
        display_fmt["Size"] = display_fmt["Size"].apply(
            lambda v: f"{v:.2f}" if pd.notna(v) else ""
        )
        if "RSI 1h" in display_fmt.columns:
            display_fmt["RSI 1h"] = display_fmt["RSI 1h"].apply(
                lambda v: f"{v:.1f}" if pd.notna(v) else ""
            )

        _render_dark_table(
            display_fmt,
            max_rows=300,
            height_px=460,
            align_right_cols=["Entry", "Exit", "P&L %", "P&L USDT", "Size", "RSI 1h"],
            color_cols={"P&L %": "pnl", "P&L USDT": "pnl"},
        )

        #  Profit per Coin
        _section("Profit by Coin")
        coin_pnl = (
            view.groupby("symbol")
            .agg(
                trades=("profit_usdt", "size"),
                total=("profit_usdt", "sum"),
                wins=("is_win", "sum"),
            )
            .reset_index()
            .sort_values("total", ascending=False)
            .head(20)
        )

        if not coin_pnl.empty:
            coin_pnl["wr"] = (coin_pnl["wins"] / coin_pnl["trades"] * 100).round(0)
            fig_coin = go.Figure()
            colors = ["#22c55e" if v >= 0 else "#ef4444" for v in coin_pnl["total"]]
            fig_coin.add_trace(
                go.Bar(
                    x=coin_pnl["symbol"],
                    y=coin_pnl["total"],
                    marker=dict(color=colors),
                    text=[f"{v:+.2f}" for v in coin_pnl["total"]],
                    textposition="outside",
                    textfont=dict(color="#cbd5e1", size=11),
                    hovertemplate="<b>%{x}</b><br>P&L: %{y:.2f} USDT<extra></extra>",
                )
            )
            fig_coin.update_layout(
                height=340,
                margin=dict(l=20, r=20, t=20, b=20),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font=dict(family="Inter", color="#94a3b8", size=11),
                xaxis=dict(showline=False),
                yaxis=dict(gridcolor="rgba(255,255,255,0.04)", title="USDT"),
            )
            st.plotly_chart(fig_coin, use_container_width=True)


#
# TAB: POSITIONS
#
if selected_view == "Positions":
    open_spot = open_spot_all
    open_spot = [
        row
        for row in open_spot
        if _base_bot_name(row.get("bot") or row.get("bot_name") or "") in selected_bots
    ]
    open_spot_stale = [
        row for row in open_spot if row.get("state_is_stale") or row.get("state_error")
    ]
    open_spot_active = [
        row
        for row in open_spot
        if not (row.get("state_is_stale") or row.get("state_error"))
    ]
    live_prices = live_prices_kpi
    open_fut = open_fut_all.copy()
    pending_spot = [row for row in open_spot if _confirmed_pending_flat(row)]
    open_spot = [row for row in open_spot if row not in pending_spot]
    open_spot_active = [row for row in open_spot_active if row not in pending_spot]
    open_spot_stale = [row for row in open_spot_stale if row not in pending_spot]
    pending_fut = (open_fut[open_fut.apply(_confirmed_pending_flat, axis=1)].copy()
                   if not open_fut.empty and "verified_flat_pending_accounting" in open_fut else pd.DataFrame())
    if not pending_fut.empty:
        open_fut = open_fut.drop(pending_fut.index)
    if pending_spot or not pending_fut.empty:
        _section("Abrechnung ausstehend · verified flat, no open exposure")
        pending_view = pd.concat([pd.DataFrame(pending_spot), pending_fut], ignore_index=True)
        _render_dark_table(pending_view[[key for key in
            ("symbol", "bot", "bot_name", "mode", "entry_id", "opened_at", "buy_time", "last_update")
            if key in pending_view]], max_rows=200)
    if not open_fut.empty:
        _filter_col = "base_bot" if "base_bot" in open_fut.columns else "bot_name"
        if _filter_col in open_fut.columns:
            open_fut = open_fut[
                open_fut[_filter_col].map(_base_bot_name).isin(selected_bots)
            ].copy()
    if not open_fut.empty and "state_is_stale" in open_fut.columns:
        open_fut_active = open_fut[~open_fut["state_is_stale"].fillna(False)].copy()
        open_fut_stale = open_fut[open_fut["state_is_stale"].fillna(False)].copy()
    else:
        open_fut_active = open_fut
        open_fut_stale = open_fut.iloc[0:0] if not open_fut.empty else open_fut

    #  Per-bot position card renderers (rendered in 4 sections below)
    def _render_spot_cards(_rows):
        cols = st.columns(min(3, max(1, len(_rows))))
        for idx, t in enumerate(_rows):
            with cols[idx % len(cols)]:
                sym = t["symbol"]
                sym_html = html.escape(str(sym))
                bot_html = html.escape(str(t.get("bot", "")))
                buy = _finite_float_or_none(
                    _state_value_prefer_key(t, "buy_price", "buy")
                )
                amount = _finite_float_or_none(t.get("amount"))
                if buy is None or amount is None or buy <= 0 or amount <= 0:
                    st.markdown(_kpi_card(sym, None, f"{t.get('bot', '')} · {t.get('mode', '')} · invalid entry basis"), unsafe_allow_html=True)
                    continue
                entry_notional = amount * buy
                live_raw = live_prices.get(f"{sym}USDT")
                live = _finite_float_or_none(live_raw)
                price_missing = live is None or live <= 0 or _unverified_entry_basis(t)
                live_text = "Unknown" if price_missing else f"{live:.6f}"
                basis_unknown = _unverified_entry_basis(t)
                entry_text = "Unknown (unverified)" if basis_unknown else f"{buy:.6f}"
                size_text = "Unknown (unverified basis)" if basis_unknown else f"{entry_notional:.2f}"
                pct = (
                    ((live - buy) / buy * 100) if (buy > 0 and not price_missing) else 0
                )
                pnl = (
                    spot_unrealized_pnl(buy, live, amount) if not price_missing else 0.0
                )
                accent = BOT_ACCENTS.get(t["bot"], "#b07ae0")
                partial = t.get("partial_sold", False)
                try:
                    rsi_1h = float(t.get("rsi_1h") or 0.0)
                except (TypeError, ValueError):
                    rsi_1h = 0.0
                mode_badge = _mode_badge(t.get("mode", "SIM"))

                pct_class = "neu" if price_missing else "pos" if pct >= 0 else "neg"
                sign = "+" if pct >= 0 else ""
                pct_text = "PRICE N/A" if price_missing else f"{sign}{pct:.2f}%"
                pnl_text = (
                    "price unavailable" if price_missing else f"{sign}{pnl:.2f} USDT"
                )
                partial_badge = (
                    '<span style="background:rgba(245,158,11,0.15); color:#f59e0b; '
                    "font-size:0.65rem; padding:2px 7px; border-radius:4px; "
                    'margin-left:6px;">PARTIAL SOLD</span>'
                    if partial
                    else ""
                )

                card_html = (
                    f'<div style="background:rgba(12,17,26,0.9); border-radius:14px; '
                    f"border:1px solid rgba(255,255,255,0.07); "
                    f'border-left:4px solid {accent}; padding:18px;">'
                    f'<div style="display:flex; justify-content:space-between;">'
                    f"<div>"
                    f'<span style="font-size:1.1rem; font-weight:700; color:#e2e8f0;">{sym_html}</span>'
                    f'<span style="font-size:0.7rem; color:#a39db8; margin-left:8px;">{bot_html}</span>'
                    f"{mode_badge}"
                    f"{partial_badge}"
                    f"</div>"
                    f'<div style="text-align:right;">'
                    f'<div class="kpi-value {pct_class}" style="font-size:1.6rem;">{pct_text}</div>'
                    f'<div class="kpi-sub">{pnl_text}</div>'
                    f"</div>"
                    f"</div>"
                    f'<div style="display:flex; gap:14px; margin-top:14px; font-size:0.72rem; '
                    f'font-family:JetBrains Mono; color:#a39db8; flex-wrap:wrap;">'
                    f'<span>Entry <b style="color:#94a3b8;">{entry_text}</b></span>'
                    f'<span>Now <b style="color:#e2e8f0;">{live_text}</b></span>'
                    f'<span>Size <b style="color:#94a3b8;">{size_text}</b></span>'
                    f'<span>RSI <b style="color:#94a3b8;">{rsi_1h:.1f}</b></span>'
                    f"</div>"
                    f"</div>"
                )
                st.markdown(card_html, unsafe_allow_html=True)

    def _render_perp_cards(_df):
        cols = st.columns(min(3, max(1, len(_df))))
        for idx, row in enumerate(_df.itertuples()):
            with cols[idx % len(cols)]:
                _bn = getattr(row, "bot_name", "FUTURES")
                if _remaining_exposure_unknown(row._asdict()):
                    st.markdown(_kpi_card(str(getattr(row, "symbol", "")), None,
                        f"{_bn} · {getattr(row, 'mode', '')} · remaining exposure unconfirmed"),
                        unsafe_allow_html=True)
                    continue
                invalid = (_unverified_entry_basis(row._asdict())
                           or getattr(row, "provenance_error", False) is True
                           or any(_finite_float_or_none(getattr(row, key, None)) is None
                                  or _finite_float_or_none(getattr(row, key, None)) <= 0
                                  for key in ("entry_price", "current_price", "margin_usdt", "leverage")))
                if invalid:
                    st.markdown(_kpi_card(str(getattr(row, "symbol", "")), None,
                        f"{_bn} · {getattr(row, 'mode', '')} · unverified basis/price"), unsafe_allow_html=True)
                    continue
                _base_bn = getattr(row, "base_bot", _base_bot_name(_bn))
                mode_badge = _mode_badge(getattr(row, "mode", "SIM"))
                accent = BOT_ACCENTS.get(_base_bn, BOT_ACCENTS["FUTURES"])
                pos_type = row.position_type
                pos_color = "#22c55e" if pos_type == "LONG" else "#ef4444"
                pct_class = "pos" if row.unrealized_pnl >= 0 else "neg"
                sign = "+" if row.unrealized_pnl >= 0 else ""

                # Liquidation-Distanz Farbe.
                # liq_distance_pct = how far price must move AGAINST the
                # position to hit liquidation, relative to current price.
                # For LONGs this is bounded 0100% (liq price >= 0). For
                # SHORTs  and especially CROSS-margin legs, where the liq
                # price sits far ABOVE current because the whole account
                # backs the leg  the raw value is unbounded and balloons to
                # 1000%+, which reads as nonsense. As a safety gauge it only
                # makes sense in 0100% (100% = maximally far from liq), so
                # clamp the DISPLAY here. The stored raw value is left intact:
                # the bots' panic-close buffer math relies on true distance.
                liq_pct = min(float(row.liq_distance_pct), 100.0)
                liq_capped = float(row.liq_distance_pct) > 100.0
                if liq_pct < 15:
                    liq_color = "#ef4444"
                    liq_warn = " DANGER"
                elif liq_pct < 30:
                    liq_color = "#f59e0b"
                    liq_warn = " Watch"
                else:
                    liq_color = "#22c55e"
                    liq_warn = "Safe"

                lev = float(row.leverage)
                sym_html = html.escape(str(row.symbol))
                bot_html = html.escape(str(_bn))
                pos_type_html = html.escape(str(pos_type))

                card_html = (
                    f'<div style="background:rgba(12,17,26,0.9); border-radius:14px; '
                    f"border:1px solid rgba(255,255,255,0.07); "
                    f'border-left:4px solid {accent}; padding:18px;">'
                    f'<div style="display:flex; justify-content:space-between;">'
                    f"<div>"
                    f'<span style="font-size:1.1rem; font-weight:700; color:#e2e8f0;">{sym_html}</span>'
                    f'<span style="background:{accent}22; color:{accent}; '
                    f"font-size:0.6rem; padding:2px 7px; border-radius:4px; "
                    f"margin-left:8px; font-weight:800; text-transform:uppercase; "
                    f'letter-spacing:0.06em;">{bot_html}</span>'
                    f"{mode_badge}"
                    f'<span style="background:rgba(249,115,22,0.15); color:{pos_color}; '
                    f"font-size:0.7rem; padding:2px 8px; border-radius:4px; "
                    f'margin-left:8px; font-weight:700;">{pos_type_html} {lev}x</span>'
                    f"</div>"
                    f'<div style="text-align:right;">'
                    f'<div class="kpi-value {pct_class}" style="font-size:1.5rem;">'
                    f"{sign}{row.unrealized_pct:.2f}%"
                    f"</div>"
                    f'<div class="kpi-sub">{sign}{row.unrealized_pnl:.2f} USDT on margin</div>'
                    f"</div>"
                    f"</div>"
                    f'<div style="display:flex; gap:14px; margin-top:14px; font-size:0.72rem; '
                    f'font-family:JetBrains Mono; color:#a39db8; flex-wrap:wrap;">'
                    f'<span>Entry <b style="color:#94a3b8;">{row.entry_price:.6f}</b></span>'
                    f'<span>Mark <b style="color:#e2e8f0;">{row.current_price:.6f}</b></span>'
                    f'<span>Margin <b style="color:#94a3b8;">{row.margin_usdt:.2f}</b></span>'
                    f'<span>Notional <b style="color:#94a3b8;">{row.position_size_usdt:.2f}</b></span>'
                    f"</div>"
                    f'<div style="margin-top:12px; padding:10px 12px; background:rgba(0,0,0,0.3); '
                    f"border-radius:8px; border-left:3px solid {liq_color}; "
                    f'display:flex; justify-content:space-between; align-items:center;">'
                    f"<div>"
                    f'<div style="font-size:0.62rem; color:#a39db8; text-transform:uppercase; '
                    f'letter-spacing:0.14em; font-weight:600;">Liquidation</div>'
                    f'<div style="color:#cbd5e1; font-family:JetBrains Mono; font-size:0.78rem; font-weight:700;">'
                    f"{row.liquidation_price:.6f}"
                    f"</div>"
                    f"</div>"
                    f'<div style="text-align:right;">'
                    f'<div style="font-size:0.62rem; color:{liq_color}; text-transform:uppercase; '
                    f'letter-spacing:0.14em; font-weight:700;">{liq_warn}</div>'
                    f'<div style="color:{liq_color}; font-family:JetBrains Mono; font-size:0.95rem; font-weight:800;">'
                    f"{'>' if liq_capped else ''}{liq_pct:.1f}%"
                    f"</div>"
                    f"</div>"
                    f"</div>"
                    f"</div>"
                )
                st.markdown(card_html, unsafe_allow_html=True)

    # Separate tracked source records by bot/mode, not authenticated flatness.
    # SIM positions are shown only as paper positions.
    for _label, _bot in (("Trend", "TREND"), ("Spot", "SPOT")):
        if _bot not in selected_bots:
            continue
        _rows = [r for r in open_spot_active if r.get("bot") == _bot]
        _live_rows = [r for r in _rows if r.get("mode", "SIM") == "LIVE"]
        _sim_rows = [r for r in _rows if r.get("mode", "SIM") == "SIM"]
        _section(f"Open {_label} LIVE Positions")
        if _live_rows:
            _render_spot_cards(_live_rows)
        else:
            st.info(f"No fresh tracked {_label.lower()} LIVE records; exchange exposure unconfirmed.")
        if _sim_rows:
            _section(f"Open {_label} SIM Positions")
            _render_spot_cards(_sim_rows)

    if open_spot_stale:
        _section("Stale Spot State")
        st.warning(
            f"{len(open_spot_stale)} stale/unreadable spot source row(s) remain tracked, "
            "but current exposure and MTM are unconfirmed. Use repair/reconciliation."
        )
        stale_view = pd.DataFrame(open_spot_stale)
        show_cols = [
            c
            for c in (
                "bot",
                "symbol",
                "mode",
                "state_age_sec",
                "state_error",
                "_state_path",
            )
            if c in stale_view.columns
        ]
        if show_cols:
            st.dataframe(stale_view[show_cols], use_container_width=True, hide_index=True)

    for _label, _bot in (
        ("Futures", "FUTURES"),
        ("Cross", "CROSS"),
        ("Future Trend", "FUTREND"),
    ):
        if _bot not in selected_bots:
            continue
        _fut_bot_col = (
            "base_bot" if "base_bot" in open_fut_active.columns else "bot_name"
        )
        # fmt: off - keep bot scoping explicit for the source regression gate.
        _sub = (open_fut_active[open_fut_active[_fut_bot_col] == _bot]
                if (not open_fut_active.empty and _fut_bot_col in open_fut_active.columns)
                else open_fut_active.iloc[0:0])
        # fmt: on
        _live_sub = _sub[_sub["mode"] == "LIVE"] if "mode" in _sub.columns else _sub
        _sim_sub = (
            _sub[_sub["mode"] == "SIM"] if "mode" in _sub.columns else _sub.iloc[0:0]
        )
        _section(f"Open {_label} LIVE Positions")
        if not _live_sub.empty:
            _render_perp_cards(_live_sub)
        else:
            st.info(f"No fresh tracked {_label.lower()} LIVE records; exchange exposure unconfirmed.")
        if not _sim_sub.empty:
            _section(f"Open {_label} SIM Positions")
            _render_perp_cards(_sim_sub)

    if not open_fut_stale.empty:
        _section("Stale Futures State")
        st.warning(
            f"{len(open_fut_stale)} stale futures source row(s) remain tracked; "
            "current exposure and MTM are unconfirmed. Use reconciliation/repair."
        )
        stale_view = open_fut_stale.copy()
        show_cols = [
            c
            for c in (
                "bot_name",
                "symbol",
                "mode",
                "position_type",
                "unrealized_pnl",
                "unrealized_pct",
                "last_update",
                "state_age_sec",
            )
            if c in stale_view.columns
        ]
        if show_cols:
            st.dataframe(stale_view[show_cols], use_container_width=True, hide_index=True)


# 
# TAB: PERFORMANCE
# 
if selected_view == "Performance" and visible_bots and live_history_complete:
    if trades.empty:
        st.info("No trades  performance metrics will appear once trades are recorded.")
    elif live_trades.empty:
        st.info(
            "No LIVE trades in the selected period. SIM/LEGACY trades are excluded from money performance."
        )
    else:
        perf_trades = live_trades
        #  Risk-Metrics Row
        _section("Risk Metrics")
        m = compute_metrics(perf_trades, trades_raw)

        rc1, rc2, rc3, rc4 = st.columns(4)
        with rc1:
            sharpe = m.get("sharpe")
            color = (
                "#94a3b8" if sharpe is None else "#22c55e" if sharpe >= 1.0 else "#f59e0b" if sharpe >= 0 else "#ef4444"
            )
            st.markdown(
                _kpi_card(
                    "SHARPE RATIO",
                    "N/A" if sharpe is None else f"{sharpe:.2f}",
                    "net campaign returns · Sharpe-t",
                    color,
                    value_fmt="",
                    suffix="",
                    sign=False,
                ),
                unsafe_allow_html=True,
            )
        with rc2:
            sortino = m.get("sortino")
            color = (
                "#94a3b8" if sortino is None else "#22c55e"
                if sortino >= 1.5
                else "#f59e0b"
                if sortino >= 0
                else "#ef4444"
            )
            st.markdown(
                _kpi_card(
                    "SORTINO RATIO",
                    "N/A" if sortino is None else f"{sortino:.2f}",
                    "downside-adjusted",
                    color,
                    value_fmt="",
                    suffix="",
                    sign=False,
                ),
                unsafe_allow_html=True,
            )
        with rc3:
            wlr = m.get("wl_ratio", 0)
            wlr_str = f"{wlr:.2f}" if wlr != float("inf") else "inf"
            color = "#22c55e" if wlr >= 1.5 else "#f59e0b" if wlr >= 1.0 else "#ef4444"
            st.markdown(
                _kpi_card(
                    "WIN/LOSS RATIO",
                    wlr_str,
                    "avg win / avg loss",
                    color,
                    value_fmt="",
                    suffix="",
                    sign=False,
                ),
                unsafe_allow_html=True,
            )
        with rc4:
            exp = m.get("expectancy", 0)
            st.markdown(
                _kpi_card("EXPECTANCY", exp, "expected $ per trade", "#6a5cc0"),
                unsafe_allow_html=True,
            )

        rc5, rc6, rc7, rc8 = st.columns(4)
        with rc5:
            st.markdown(
                _kpi_card("BEST TRADE", m.get("best", 0), "single profit", "#22c55e"),
                unsafe_allow_html=True,
            )
        with rc6:
            st.markdown(
                _kpi_card("WORST TRADE", m.get("worst", 0), "single loss", "#ef4444"),
                unsafe_allow_html=True,
            )
        with rc7:
            st.markdown(
                _kpi_card(
                    "BEST STREAK",
                    m.get("best_streak", 0),
                    "consecutive wins",
                    "#22c55e",
                    value_fmt="",
                    suffix="W",
                    sign=False,
                ),
                unsafe_allow_html=True,
            )
        with rc8:
            st.markdown(
                _kpi_card(
                    "WORST STREAK",
                    m.get("worst_streak", 0),
                    "consecutive losses",
                    "#ef4444",
                    value_fmt="",
                    suffix="L",
                    sign=False,
                ),
                unsafe_allow_html=True,
            )

        #  Hour & Weekday Heatmap
        _section("When trades happen  hour & weekday performance")

        hm_left, hm_right = st.columns(2)
        with hm_left:
            hour_df = perf_trades.dropna(subset=["hour_of_day"]).copy()
            hour_stats = (
                hour_df.groupby("hour_of_day")
                .agg(
                    pnl=("profit_usdt", "sum"),
                    trades=("profit_usdt", "size"),
                    wins=("is_win", "sum"),
                )
                .reset_index()
            )
            all_hours = pd.DataFrame({"hour_of_day": range(24)})
            hour_stats = all_hours.merge(
                hour_stats, on="hour_of_day", how="left"
            ).fillna(0)

            fig_h = go.Figure()
            colors = [
                "#22c55e" if v > 0 else "#ef4444" if v < 0 else "#475569"
                for v in hour_stats["pnl"]
            ]
            fig_h.add_trace(
                go.Bar(
                    x=hour_stats["hour_of_day"],
                    y=hour_stats["pnl"],
                    marker=dict(color=colors),
                    customdata=hour_stats[["trades", "wins"]],
                    hovertemplate=(
                        "Hour <b>%{x}:00</b><br>"
                        "P&L: %{y:.2f} USDT<br>"
                        "Trades: %{customdata[0]}<br>"
                        "Wins: %{customdata[1]}<extra></extra>"
                    ),
                )
            )
            fig_h.update_layout(
                title=dict(
                    text="By hour of day (UTC)",
                    font=dict(size=12, color="#a39db8"),
                    x=0.01,
                ),
                height=300,
                margin=dict(l=20, r=20, t=40, b=20),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font=dict(family="Inter", color="#94a3b8", size=10),
                xaxis=dict(
                    title="Hour",
                    tickmode="array",
                    tickvals=[0, 6, 12, 18, 23],
                    showline=False,
                ),
                yaxis=dict(gridcolor="rgba(255,255,255,0.04)", title="USDT"),
            )
            st.plotly_chart(fig_h, use_container_width=True)

        with hm_right:
            day_df = perf_trades.dropna(subset=["day_of_week"]).copy()
            day_stats = (
                day_df.groupby("day_of_week")
                .agg(
                    pnl=("profit_usdt", "sum"),
                    trades=("profit_usdt", "size"),
                )
                .reset_index()
            )
            all_days = pd.DataFrame({"day_of_week": range(7)})
            day_stats = all_days.merge(day_stats, on="day_of_week", how="left").fillna(
                0
            )
            day_names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

            fig_d = go.Figure()
            colors = [
                "#22c55e" if v > 0 else "#ef4444" if v < 0 else "#475569"
                for v in day_stats["pnl"]
            ]
            fig_d.add_trace(
                go.Bar(
                    x=[day_names[int(i)] for i in day_stats["day_of_week"]],
                    y=day_stats["pnl"],
                    marker=dict(color=colors),
                    customdata=day_stats["trades"],
                    hovertemplate=(
                        "<b>%{x}</b><br>P&L: %{y:.2f} USDT<br>"
                        "Trades: %{customdata}<extra></extra>"
                    ),
                )
            )
            fig_d.update_layout(
                title=dict(
                    text="By weekday", font=dict(size=12, color="#a39db8"), x=0.01
                ),
                height=300,
                margin=dict(l=20, r=20, t=40, b=20),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font=dict(family="Inter", color="#94a3b8", size=10),
                xaxis=dict(showline=False),
                yaxis=dict(gridcolor="rgba(255,255,255,0.04)", title="USDT"),
            )
            st.plotly_chart(fig_d, use_container_width=True)

        #  Hour x Weekday Heatmap
        _section("Time-of-Week Heatmap")
        hw_df = perf_trades.dropna(subset=["hour_of_day", "day_of_week"]).copy()
        if not hw_df.empty:
            grid = (
                hw_df.groupby(["day_of_week", "hour_of_day"])
                .agg(pnl=("profit_usdt", "sum"))
                .reset_index()
            )
            # Volle 7x24 Matrix
            mat = np.zeros((7, 24))
            for _, r in grid.iterrows():
                mat[int(r["day_of_week"]), int(r["hour_of_day"])] = r["pnl"]

            day_names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
            fig_hm = go.Figure(
                go.Heatmap(
                    z=mat,
                    x=list(range(24)),
                    y=day_names,
                    colorscale=[
                        [0.0, "#ef4444"],
                        [0.45, "#1a1a1a"],
                        [0.55, "#1a1a1a"],
                        [1.0, "#22c55e"],
                    ],
                    zmid=0,
                    hovertemplate="<b>%{y} %{x}:00</b><br>P&L: %{z:.2f} USDT<extra></extra>",
                    colorbar=dict(title="USDT", tickfont=dict(color="#94a3b8")),
                )
            )
            fig_hm.update_layout(
                height=280,
                margin=dict(l=20, r=20, t=20, b=20),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font=dict(family="Inter", color="#94a3b8", size=11),
                xaxis=dict(title="Hour (UTC)", side="bottom"),
                yaxis=dict(autorange="reversed"),
            )
            st.plotly_chart(fig_hm, use_container_width=True)

        #  Reason Breakdown
        _section("Exit Reason Breakdown")
        reason_stats = (
            perf_trades.groupby("reason")
            .agg(
                count=("profit_usdt", "size"),
                total_pnl=("profit_usdt", "sum"),
                avg=("profit_usdt", "mean"),
            )
            .reset_index()
            .sort_values("count", ascending=False)
        )

        rcol_l, rcol_r = st.columns([1, 1])
        with rcol_l:
            fig_r = go.Figure(
                go.Bar(
                    x=reason_stats["count"],
                    y=reason_stats["reason"],
                    orientation="h",
                    marker=dict(color="#6a5cc0"),
                    text=reason_stats["count"],
                    textposition="outside",
                    textfont=dict(color="#cbd5e1"),
                    hovertemplate="<b>%{y}</b><br>Count: %{x}<extra></extra>",
                )
            )
            fig_r.update_layout(
                title=dict(
                    text="Frequency", font=dict(size=12, color="#a39db8"), x=0.01
                ),
                height=320,
                margin=dict(l=20, r=20, t=40, b=20),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font=dict(family="Inter", color="#94a3b8", size=11),
                xaxis=dict(gridcolor="rgba(255,255,255,0.04)"),
                yaxis=dict(autorange="reversed"),
            )
            st.plotly_chart(fig_r, use_container_width=True)
        with rcol_r:
            colors = [
                "#22c55e" if v >= 0 else "#ef4444" for v in reason_stats["total_pnl"]
            ]
            fig_rp = go.Figure(
                go.Bar(
                    x=reason_stats["total_pnl"],
                    y=reason_stats["reason"],
                    orientation="h",
                    marker=dict(color=colors),
                    text=[f"{v:+.2f}" for v in reason_stats["total_pnl"]],
                    textposition="outside",
                    textfont=dict(color="#cbd5e1"),
                    hovertemplate="<b>%{y}</b><br>P&L: %{x:.2f} USDT<extra></extra>",
                )
            )
            fig_rp.update_layout(
                title=dict(
                    text="P&L per reason", font=dict(size=12, color="#a39db8"), x=0.01
                ),
                height=320,
                margin=dict(l=20, r=20, t=40, b=20),
                paper_bgcolor="rgba(0,0,0,0)",
                plot_bgcolor="rgba(0,0,0,0)",
                font=dict(family="Inter", color="#94a3b8", size=11),
                xaxis=dict(gridcolor="rgba(255,255,255,0.04)"),
                yaxis=dict(autorange="reversed", showticklabels=False),
            )
            st.plotly_chart(fig_rp, use_container_width=True)


#
# TAB: BOTS
#
if selected_view == "Bots" and visible_bots and live_history_complete:
    _section("LIVE Bot Side-by-Side Comparison")

    comp_rows = []
    bot_scope = live_trades
    comp_bot_col = (
        "base_bot"
        if not bot_scope.empty and "base_bot" in bot_scope.columns
        else "bot_name"
    )
    for bot in visible_bots:
        bdf = (
            bot_scope[bot_scope[comp_bot_col] == bot]
            if not bot_scope.empty
            else pd.DataFrame()
        )
        bm = compute_metrics(bdf, trades_raw)
        max_dd = None if bot in undated_live_bots else bm.get("max_dd", 0)
        comp_rows.append(
            {
                "Bot": bot,
                "Trades": bm.get("trades", 0),
                "Total P&L": bm.get("total", 0),
                "Win Rate": bm.get("win_rate", 0),
                "Avg Trade": bm.get("avg_trade", 0),
                "Profit Factor": bm.get("profit_factor", 0)
                if bm.get("profit_factor") != float("inf")
                else 999,
                "Sharpe": bm.get("sharpe", 0),
                "Max DD": -max_dd if max_dd is not None else None,
                "Best": bm.get("best", 0),
                "Worst": bm.get("worst", 0),
            }
        )
    comp_df = pd.DataFrame(comp_rows)
    # Pre-format for HTML table rendering.
    comp_df_fmt = comp_df.copy()
    comp_df_fmt["Total P&L"] = comp_df_fmt["Total P&L"].apply(
        lambda v: f"{v:+.2f} USDT"
    )
    comp_df_fmt["Win Rate"] = comp_df_fmt["Win Rate"].apply(lambda v: f"{v:.1f}%")
    comp_df_fmt["Avg Trade"] = comp_df_fmt["Avg Trade"].apply(lambda v: f"{v:+.2f}")
    comp_df_fmt["Profit Factor"] = comp_df_fmt["Profit Factor"].apply(
        lambda v: "inf" if v >= 999 else f"{v:.2f}"
    )
    comp_df_fmt["Sharpe"] = comp_df_fmt["Sharpe"].apply(
        lambda v: f"{v:.2f}" if v is not None and pd.notna(v) and math.isfinite(float(v)) else "unknown"
    )
    comp_df_fmt["Max DD"] = comp_df_fmt["Max DD"].apply(
        lambda v: f"{v:.2f} USDT" if pd.notna(v) else "unknown")
    comp_df_fmt["Best"] = comp_df_fmt["Best"].apply(lambda v: f"{v:+.2f}")
    comp_df_fmt["Worst"] = comp_df_fmt["Worst"].apply(lambda v: f"{v:+.2f}")

    _render_dark_table(
        comp_df_fmt,
        align_right_cols=[
            "Trades",
            "Total P&L",
            "Win Rate",
            "Avg Trade",
            "Profit Factor",
            "Sharpe",
            "Max DD",
            "Best",
            "Worst",
        ],
        color_cols={
            "Total P&L": "pnl",
            "Avg Trade": "pnl",
            "Best": "pnl",
            "Worst": "pnl",
        },
    )

    #  Per-Bot Realized PnL
    _section("LIVE Realized PnL by Bot")
    if undated_live_bots:
        st.caption("Booking times are unavailable for " + ", ".join(sorted(undated_live_bots)) + ".")
    if not bot_scope.empty:
        fig_be = go.Figure()
        for bot in visible_bots:
            bdf = bot_scope[bot_scope[comp_bot_col] == bot]
            if bdf.empty or bot in undated_live_bots:
                continue
            bot_curve = _booked_pnl_curve(bdf)
            if bot_curve is None:
                continue
            fig_be.add_trace(
                go.Scatter(
                    x=bot_curve["sell_time"],
                    y=bot_curve["cum_pnl"],
                    mode="lines",
                    line=dict(color=BOT_ACCENTS[bot], width=2.2),
                    name=bot,
                    hovertemplate=f"<b>{bot}</b><br>%{{x|%Y-%m-%d %H:%M}}<br>"
                    "Realized PnL: %{y:.2f} USDT<extra></extra>",
                )
            )
        fig_be.update_layout(
            height=380,
            margin=dict(l=20, r=20, t=10, b=20),
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            font=dict(family="Inter", color="#94a3b8", size=11),
            xaxis=dict(gridcolor="rgba(255,255,255,0.04)"),
            yaxis=dict(gridcolor="rgba(255,255,255,0.04)", title="Cumulative USDT"),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0),
        )
        if fig_be.data:
            st.plotly_chart(fig_be, use_container_width=True)
    else:
        st.info("No LIVE trades in the selected period.")

if selected_view == "Bots" and visible_bots:
    #  Active Parameters per Bot
    _section("Active Parameters")
    params_df = load_bot_params()
    if params_df.attrs.get("snapshot_status") != "ok":
        st.warning("Bot parameters unavailable.")
    elif params_df.empty:
        st.info("No dynamic parameters yet.")
    else:
        param_cols = st.columns(min(3, len(visible_bots)))
        for idx, bot in enumerate(visible_bots):
            with param_cols[idx % len(param_cols)]:
                accent = BOT_ACCENTS[bot]
                bot_params = params_df[params_df["bot_name"] == bot].head(20)
                rows_html = ""
                if bot_params.empty:
                    rows_html = (
                        '<div style="color:#a39db8; padding:8px; font-size:0.8rem;">'
                        "No dynamic parameters yet</div>"
                    )
                else:
                    for _, r in bot_params.iterrows():
                        param_name = html.escape(str(r["param_name"]))
                        param_value = html.escape(str(r["param_value"]))
                        updated_at = html.escape(str(r["updated_at"]))
                        reason = html.escape(str(r["reason"] or "")[:50])
                        rows_html += (
                            '<div style="padding:8px 0; border-bottom:1px solid rgba(255,255,255,0.04);">'
                            '<div style="display:flex; justify-content:space-between;">'
                            f'<span style="color:#94a3b8; font-size:0.78rem;">{param_name}</span>'
                            '<span style="color:#e2e8f0; font-family:JetBrains Mono; '
                            f'font-weight:700; font-size:0.78rem;">{param_value}</span>'
                            "</div>"
                            '<div style="color:#475569; font-size:0.65rem; margin-top:2px;">'
                            f"{updated_at}  {reason}"
                            "</div>"
                            "</div>"
                        )
                bot_html = html.escape(str(bot))
                bot_card_html = (
                    f'<div style="background:rgba(12,17,26,0.9); border-radius:12px; '
                    f"border:1px solid rgba(255,255,255,0.06); "
                    f'border-left:3px solid {accent}; padding:14px 18px;">'
                    f'<div style="font-weight:700; color:{accent}; font-size:0.95rem; margin-bottom:8px;">'
                    f"{bot_html}"
                    f"</div>"
                    f"{rows_html}"
                    f"</div>"
                )
                st.markdown(bot_card_html, unsafe_allow_html=True)

    #  Learning Log
    _section("Risk parameter adjustment history")
    st.caption("RiskManager adjustments recorded in learning_log. Offline model training is shown above.")
    learning_df = load_learning_log(tuple(visible_bots))
    if learning_df.attrs.get("snapshot_status") != "ok":
        st.warning("Risk parameter adjustment history unavailable.")
    elif learning_df.empty:
        st.info("No adjustments recorded for the selected bots.")
    else:
        display_l = learning_df[
            [
                "timestamp",
                "bot_name",
                "action",
                "param_name",
                "old_value",
                "new_value",
                "reason",
            ]
        ].rename(
            columns={
                "timestamp": "Time",
                "bot_name": "Bot",
                "action": "Action",
                "param_name": "Param",
                "old_value": "Old",
                "new_value": "New",
                "reason": "Reason",
            }
        )
        _render_dark_table(
            display_l, max_rows=200, height_px=380, align_right_cols=["Old", "New"]
        )


#  Auto-Refresh

if auto_refresh:
    # st_autorefresh schedules the rerun client-side (a browser timer) so the
    # Python thread is never blocked and the UI stays responsive between
    # refreshes. Without the optional client timer, refresh remains manual.
    try:
        from streamlit_autorefresh import st_autorefresh

        st_autorefresh(interval=10_000, key="obsidian_autorefresh")
    except Exception:
        st.sidebar.caption("Client timer unavailable; use Refresh now.")

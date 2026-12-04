"""Public offline smoke tests for the source publication workflow."""

from pathlib import Path
import socket
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture(scope="session", autouse=True)
def runtime_root(tmp_path_factory):
    source = Path(__file__).resolve().parents[1]
    if Path.cwd().resolve() != source or (source / ".env").exists():
        pytest.fail("Use a clean publication checkout for the smoke gate", pytrace=False)
    from research_runtime import configure_isolated_research_runtime

    root = tmp_path_factory.mktemp("runtime").resolve(strict=True)
    with pytest.MonkeyPatch.context() as environment:
        environment.setenv("TRADINGBOT_DISABLE_SILENT_LOG_PERSIST", "1")
        environment.chdir(root)
        binding = configure_isolated_research_runtime(root)
        if binding.runtime_root != root or Path.cwd() != root:
            pytest.fail("Publication smoke runtime isolation failed", pytrace=False)
        yield root


@pytest.fixture(autouse=True)
def block_network(monkeypatch):
    def deny(*args, **kwargs):
        pytest.fail("Publication smoke tests must stay offline")

    monkeypatch.setattr(socket, "getaddrinfo", deny)
    monkeypatch.setattr(socket.socket, "connect", deny)
    monkeypatch.setattr(socket.socket, "connect_ex", deny)


def test_launcher_start_requires_successful_precheck(monkeypatch):
    from launcher.core import bot_controller as controller

    snapshot = {"simulation": True}
    launch = Mock()
    readiness = Mock()
    card = {}
    bot = SimpleNamespace(is_running=lambda: False, start=launch)
    app = SimpleNamespace(
        cards={"SPOT": card}, bots={"SPOT": bot}, config={"SPOT": snapshot},
        _mark_dirty=Mock(),
    )
    precheck = Mock(side_effect=OSError("isolated precheck failure"))
    monkeypatch.setattr(controller, "run_pre_start_checks", precheck)
    monkeypatch.setattr(controller, "_save_current_config", lambda *_args: None)
    monkeypatch.setattr(controller, "log_to_card", Mock())
    monkeypatch.setattr(controller, "_start_readiness_monitor", readiness)

    controller.start_bot(app, "SPOT")
    precheck.assert_called_once_with("SPOT", cleanup=True)
    launch.assert_not_called()
    readiness.assert_not_called()

    precheck.side_effect = None
    precheck.return_value = []
    controller.start_bot(app, "SPOT")
    launch.assert_called_once_with(current_config_snapshot=snapshot)
    readiness.assert_called_once_with(app, "SPOT", bot, card)


def test_sim_close_books_one_row_on_retry(runtime_root):
    from core import database

    if Path(database.DB_PATH) != runtime_root / "data" / "trading_bot.db":
        pytest.fail("Publication smoke SQLite isolation failed", pytrace=False)
    database.init_db(start_background_workers=False)
    conn = database.get_connection()
    trade = dict(
        bot_name="SPOT", symbol="BTC", buy_price=100.0, sell_price=110.0,
        buy_time="2025-01-02 00:00:00", sell_time="2025-01-02 01:00:00",
        profit_pct=10.0, profit_usdt=10.0, invested_usdt=100.0, reason="smoke fixture",
        exchange_order_id="smoke-sim-order", mode_is_sim=True, entry_id="smoke-entry",
    )
    try:
        assert database.save_trade_db(**trade) is True
        assert database.save_trade_db(**trade) is True
        rows = conn.execute("SELECT entry_id, profit_usdt FROM trades").fetchall()
        assert [tuple(row) for row in rows] == [("smoke-entry", 10.0)]
    finally:
        conn.close()


def test_launcher_error_log_renders_checkout_independent_content(runtime_root, monkeypatch):
    from launcher.config import settings
    from launcher.ui import app

    current_log = "Synthetic smoke log entry"
    log_path = runtime_root / "error_log.txt"
    if Path(settings._RUNTIME_ROOT) != runtime_root or Path(app._error_log_path()) != log_path:
        pytest.fail("Publication smoke GUI log isolation failed", pytrace=False)
    log_path.write_text(current_log, encoding="utf-8")
    for name in ("CTkToplevel", "CTkFrame", "CTkLabel", "CTkFont"):
        monkeypatch.setattr(app.ctk, name, Mock())
    for name in ("force_dark_titlebar", "safe_geometry", "keyboard_button"):
        monkeypatch.setattr(app, name, Mock())
    text_widget = Mock()
    monkeypatch.setattr(app.tk, "Text", Mock(return_value=text_widget))
    monkeypatch.setattr(app.tk, "Scrollbar", Mock())

    app.ObsidianApp._show_error_log(SimpleNamespace(mono_font="monospace"))

    if text_widget.insert.call_count != 1 or text_widget.insert.call_args.args != ("end", current_log):
        pytest.fail("Launcher did not render the isolated error log", pytrace=False)
    text_widget.config.assert_called_with(state="disabled")

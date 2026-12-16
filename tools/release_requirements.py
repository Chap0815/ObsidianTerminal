"""Shared required release files for smoke checks and updater validation."""
from __future__ import annotations

import argparse
import json
import os
import re
import tempfile
from pathlib import Path, PurePosixPath

RELEASE_ROOT_FILES = frozenset({
    "CHANGELOG.md", "CODE_OF_CONDUCT.md", "CONTRIBUTING.md", "ISSUES.md",
    "LICENSE", "OBSIDIAN.vbs", "README.md", "RELEASE.md", "SECURITY.md",
    "SUPPORT.md", "UPDATE_SETUP.md", "bot_config.default.json", "env_parameter.txt",
    "env_setup_files.py", "install.bat", "install.py", "launcher.pyw",
    "requirements.lock.txt", "requirements.txt", "setup_wizard.pyw", "shared_limits.py",
    "sqlite_safety.py", "sqlite_snapshot.py", "sqlite_offline_migration.py", "sqlite_storage_operation.py",
    "start_launcher.bat", "update.bat", "update_barrier.py",
    # Explicit product closure: research_serving is newly mandatory from the
    # default GUI/PreStart imports. The other nine were pre-existing Research
    # imports whose root packaging omission is closed separately here.
    "research_serving.py", "research_runtime.py", "research_actor.py", "research_child.py",
    "research_control_protocol.py", "research_control_state.py", "research_control_transport.py",
    "research_process_manager.py", "research_training.py", "research_worker.py",
})
RELEASE_ROOT_METADATA_FILES = frozenset({"DEPLOY_MANIFEST.json"})
NATIVE_FINANCE_ACCOUNT_READER = "trading/native_finance_account_read.py"


def is_release_root_file(name: str) -> bool:
    """Root payloads require explicit public approval; metadata is separate."""
    return name in RELEASE_ROOT_FILES or name in RELEASE_ROOT_METADATA_FILES


_CROSS_REPLAY_TOOLS = (
    "tools/__init__.py", "tools/xsec_momentum.py", "tools/cross_event_cli.py",
    "tools/cross_event_replay.py", "tools/cross_receipt_adapter.py",
)
_CROSS_REPLAY_PAYLOAD = (
    *_CROSS_REPLAY_TOOLS,
    "core/original_cross_lifecycle_reader.py", "core/original_cross_market_reader.py",
    "core/original_cross_receipt_reader.py", "trading/__init__.py", "trading/original_cross_market_contract.py",
    "trading/cross_execution_policy.py", "trading/historical_futures_evidence.py",
)


REQUIRED_RELEASE_ITEMS = [
    *_CROSS_REPLAY_PAYLOAD,
    "shared_limits.py",
    "research_serving.py", "research_runtime.py", "research_actor.py", "research_child.py",
    "research_control_protocol.py", "research_control_state.py", "research_control_transport.py",
    "research_process_manager.py", "research_training.py", "research_worker.py",
    "launcher.pyw",
    "sqlite_safety.py", "sqlite_snapshot.py", "sqlite_offline_migration.py", "sqlite_storage_operation.py",
    "news/rss_parser.py",
    "update_barrier.py",
    "env_setup_files.py",
    "setup_wizard.pyw",
    "OBSIDIAN.vbs",
    "start_launcher.bat",
    "requirements.lock.txt",
    "bot_config.default.json",
    "DEPLOY_MANIFEST.json",
    "bots",
    "core",
    "core/version.py",
    "launcher",
    "bot_utils",
    "config",
    "config/native_tls_policy.py", "config/native_async_tls_policy.py", "config/exchange_config.py",
    "bot_utils/thread_exchange.py", "trading/l2_stream.py",
    "config/native_http_policy.py", "news/news_sources.py", "news/news_brain_core.py", "trading/market_filters.py", "core/logger.py", "news/llm_utils.py", "launcher/core/metrics_service.py", "trading/ws_feed.py",
    "config/dependency_advisory_policy.json",
    "config/github_known_hosts",
    "config/update_config.example.json",
    "news",
    "trading",
    "trading/entry_quality.py",
    "trading/entry_score_shadow.py",
    "trading/entry_lifecycle.py",
    "trading/runtime_observability.py",
    "trading/spot_exit_shadow.py",
    "trading/carry_sim.py",
    "trading/causality.py",
    "trading/capture_trade_identity.py",
    "trading/capture_integrity.py",
    "trading/capture_window_eligibility.py",
    "trading/capture_quality_status.py",
    "trading/capture_replay_validation.py",
    "trading/futures_capture_replay.py",
    "trading/entry_admission.py",
    "trading/entry_executor.py",
    "trading/execution_quality.py",
    "trading/execution_cost_model.py",
    "trading/funding_evidence.py",
    "trading/sim_evidence_availability.py",
    "trading/sim_trade_fragment_availability.py",
    "trading/candidate_feature_evidence.py",
    "trading/futures_sim_entry_build.py",
    "trading/futures_sim_close_build.py",
    "trading/futures_sim_exit_quote.py",
    "trading/funding_forward_corpus.py",
    "trading/funding_forward_generation.py",
    "trading/observed_futures_sim_campaign.py",
    "trading/observed_futures_sim_training.py",
    "trading/observed_sim_snapshot.py",
    "trading/cross_rebalance_evidence.py",
    "trading/mechanical_entry_signal.py",
    "trading/mechanical_entry_features.py",
    "trading/settled_funding_model.py",
    "trading/exit_evidence.py",
    "trading/expectancy_runtime.py",
    "trading/expectancy_telemetry.py",
    "trading/expectancy_training.py",
    "trading/capture_research_training.py",
    "trading/capture_training_jobs.py",
    "trading/training_status.py",
    "trading/orderflow_experiment.py",
    "trading/portfolio_guard.py",
    "trading/portfolio_risk.py",
    "trading/profit_experiments.py",
    "trading/profit_research_runner.py",
    "trading/experiment_registry.py",
    "trading/strategy_event_contract.py",
    "trading/futrend_execution_policy.py",
    "trading/futrend_flow_helpers.py",
    "trading/futrend_entry_policy.py",
    "trading/futrend_close_policy.py",
    "trading/close_protection.py",
    "trading/futures_partial_exit_policy.py",
    "trading/futures_math.py",
    "trading/fee_math.py",
    "trading/safe_numeric.py",
    "trading/cooldown_policy.py",
    "trading/research_experiment_suite.py",
    "trading/promotion_gate.py",
    "trading/venue_recorder.py",
    "tools",
    "core/runtime_status.py",
    "core/original_receipt_store.py",
    "core/original_receipt_segments.py",
    "core/original_capture_service.py",
    "trading/original_persistence_receipts.py",
    "trading/original_runtime_capture.py",
    "trading/original_service_port_capture.py",
    "trading/original_service_port_contract.py",
    "trading/original_entry_port_contract.py",
    "trading/original_service_dto.py",
    "trading/original_retry_callback_identity.py",
    "trading/original_retry_port_contract.py",
    "trading/original_retry_capture.py",
    "trading/original_fetch_port_contract.py",
    "trading/original_fetch_capture.py",
    "trading/original_context_capture.py",
    "trading/original_document_graph.py",
    "trading/original_close_capture.py",
    "trading/original_close_graph_contract.py",
    "core/original_close_graph_reader.py",
    "tools/original_close_graph_replay.py",
    "trading/original_recovery_capture.py",
    "trading/original_recovery_graph_contract.py",
    "core/original_recovery_graph_reader.py",
    "tools/original_recovery_graph_replay.py",
    "trading/original_partial_effect_contract.py",
    "core/original_partial_effect_reader.py",
    "trading/original_futrend_training.py",
    "trading/expectancy_contract_codec.py",
    "trading/original_futrend_artifact.py",
    "trading/expectancy_artifact_store.py", "trading/original_native_profiles.py",
    "trading/entry_model_pin.py", "trading/entry_model_pin_store.py",
    "trading/native_model_consumer.py", "trading/native_training_qualification.py", "trading/native_original_model_read.py",
    "trading/native_entry_feature_source.py", "trading/native_entry_namespace.py",
    "trading/original_futrend_partitioned_training.py",
    "trading/original_reader_profiles.py",
    "trading/model_review_status.py", "trading/spot_cash_evidence.py",
    "trading/spot_cash_native_profiles.py", "trading/spot_cash_native_collect.py",
    "trading/native_finance_journal.py", "trading/native_finance_owner_checkpoint.py",
    "trading/native_finance_capture.py",
    "trading/native_finance_receipt_contract.py", "trading/native_finance_receipt_producer.py",
    "core/native_finance_receipt_reader.py", NATIVE_FINANCE_ACCOUNT_READER,
    "trading/native_owner_write_journal.py", "trading/native_owner_write_capture.py",
    "trading/native_owner_write_receipt_contract.py", "core/native_owner_write_receipt_reader.py",
    "trading/original_spot_runtime_capture.py", "trading/original_spot_state_capture.py",
    "trading/original_spot_receipt_contract.py", "core/original_spot_capture_service.py",
    "trading/original_spot_entry_capture.py", "trading/native_spot_owner_checkpoint.py",
    "core/original_spot_receipt_reader.py",
    "trading/original_futures_runtime_capture.py", "trading/original_futures_state_capture.py",
    "trading/original_futures_receipt_contract.py", "trading/native_futures_owner_checkpoint.py",
    "core/original_futures_capture_service.py", "core/original_futures_receipt_reader.py",
    "bot_utils/funding_schedule.py",
    "launcher/ui/training_browser.py",
    "trading/original_raw_training.py", "trading/original_raw_artifact_contract.py",
    "trading/original_feature_observation.py", "trading/original_feature_record_contract.py",
    "core/original_feature_observation_reader.py",
    "trading/original_position_identity.py",
    "trading/position_funding.py",
    "trading/position_activity.py",
    "trading/position_cash_evidence.py",
    "trading/position_cash_runtime.py",
    "tools/original_futrend_train.py",
    "trading/capture_replay_cohorts.py",
    "tools/cohort_workspace.py",
    "core/original_fetch_reader.py",
    "trading/file_paths.py",
    "core/original_retry_reader.py",
    "core/original_service_port_reader.py",
    "trading/loaded_code_identity.py",
    "trading/futrend_io_contract.py",
    "launcher/config/settings.py",
    "launcher/ui/training_presenter.py",
    "launcher/ui/app.py",
    "launcher/tool_processes.py",
    "tools/dashboard.py",
    "tools/release_requirements.py",
    "tools/ensure_git.py",
    "tools/install_locked_dependencies.py",
    "tools/dependency_projection.py",
    "tools/update_check.py",
    "tools/update_from_git.py",
    "tools/update_launcher.py",
    "tools/release_check.py",
    "tools/profit_research.py",
    "tools/funding_forward_corpus.py",
    "tools/futures_capture_train.py",
    "tools/cross_observed_sim_training.py",
    "tools/cross_retention_holdout.py",
    "tools/futures_capture_phase2.py",
    "tools/backtester.py",
    "tools/futrend_event_replay.py",
    "tools/futrend_caller_replay.py",
    "tools/futrend_flow_replay_ports.py",
    "tools/futrend_close_replay_ports.py",
    "tools/futures_partial_replay_ports.py",
    "tools/trend_futures_check.py",
    "tools/native_funding_snapshot.py",
    "tools/native_ohlcv_snapshot.py",
    "tools/reset_cross_risk_epoch.py",
    "tools/cross_live_setup_launcher.py",
    "tools/strategy_microstructure_research.py",
    "tools/simulation_workspace.py",
    "tools/selftest.py",
    "bots/main_bot_aggressive.py",
    "bots/main_bot_balanced.py",
    "bots/main_bot_cross.py",
    "bots/main_bot_futures.py",
    "bots/main_bot_trendfut.py",
    "bot_utils/api_budget.py",
    "bot_utils/futures_funding.py",
    "bot_utils/futures_order.py",
    "bot_utils/spot_exits.py",
    "bot_utils/trade_state.py",
    "core/clock.py",
    "core/database.py",
    "core/futures_bot_exits.py",
    "core/futures_bot_reconcile.py",
    "core/original_receipt_handoff.py",
    "core/original_spot_cash_reader.py",
    "core/original_spot_preentry_reader.py",
    "core/spot_bot.py",
    "core/spot_bot_reconcile.py",
    "core/spot_bot_scan.py",
    "core/trend_bot.py",
    "trading/experiment_registry_contract.py",
    "trading/original_spot_cash_contract.py",
    "trading/original_spot_recovery_read_capture.py",
    "trading/original_spot_sim_training.py",
    "trading/original_futures_market_capture.py",
    "trading/original_futures_phase_snapshot.py",
    "trading/futures_reduce_fill_ledger.py", "trading/futrend_original_order_coverage.py",
    "trading/original_trend_worker_capture.py",
    "trading/spot_acquisition_basis.py",
    "trading/spot_upstream_capture.py",
    "trading/trend_signal.py",
    "trading/vol_target.py",
    "bot_utils/state_persist.py",
    "core/original_futrend_admin_reader.py",
    "core/original_futrend_entry_fetch_reader.py",
    "trading/original_cross_receipt_contract.py",
    "trading/original_cross_runtime_capture.py",
    "trading/original_futrend_admin_capture.py",
    "trading/original_futrend_admin_receipt_contract.py",
    "trading/original_futrend_entry_fetch_capture.py",
    "trading/original_futrend_entry_fetch_receipt_contract.py",
    "trading/original_futrend_mexc_admin_descriptor.py",
    "trading/original_futrend_mexc_fetch_descriptor.py",
    "trading/original_futrend_owner_capture.py",
    "trading/original_futures_public_capture.py",
]

REQUIRED_RELEASE_DIRS = {
    "bot_utils",
    "bots",
    "config",
    "core",
    "launcher",
    "news",
    "tools",
    "trading",
}


UPDATE_SMOKE_SOURCE_MAX_BYTES = 1024 * 1024
# Retain compatibility with the installed updater's bounded compile check.
UPDATE_SMOKE_SOURCE_MAX_BYTES_BY_PATH = {
    "trading/original_reader_profiles.py": 1280 * 1024,
}
UPDATE_SMOKE_FILES = [
    *_CROSS_REPLAY_PAYLOAD,
    "shared_limits.py",
    "config/native_tls_policy.py", "config/native_async_tls_policy.py", "config/exchange_config.py",
    "bot_utils/thread_exchange.py", "trading/l2_stream.py",
    "config/native_http_policy.py", "news/news_sources.py", "news/news_brain_core.py", "trading/market_filters.py", "core/logger.py", "news/llm_utils.py", "launcher/core/metrics_service.py", "trading/ws_feed.py",
    "trading/capture_training_jobs.py",
    "trading/capture_research_training.py",
    "trading/expectancy_training.py",
    "tools/futures_capture_train.py",
    "tools/cross_observed_sim_training.py",
    "tools/cross_retention_holdout.py",
    "tools/futures_capture_phase2.py",
    "tools/backtester.py",
    "core/original_receipt_segments.py",
    "core/original_capture_service.py",
    "trading/capture_integrity.py",
    "trading/capture_window_eligibility.py",
    "trading/capture_quality_status.py",
    "trading/capture_replay_validation.py",
    "trading/futures_capture_replay.py",
    "trading/original_runtime_capture.py",
    "trading/original_service_port_capture.py",
    "trading/original_service_port_contract.py",
    "trading/original_entry_port_contract.py",
    "trading/original_service_dto.py",
    "trading/original_retry_callback_identity.py",
    "trading/original_retry_port_contract.py",
    "trading/original_retry_capture.py",
    "trading/original_fetch_port_contract.py",
    "trading/original_fetch_capture.py",
    "trading/original_context_capture.py",
    "trading/original_document_graph.py",
    "trading/original_close_capture.py",
    "trading/original_close_graph_contract.py",
    "core/original_close_graph_reader.py",
    "tools/original_close_graph_replay.py",
    "trading/original_recovery_capture.py",
    "trading/original_recovery_graph_contract.py",
    "core/original_recovery_graph_reader.py",
    "tools/original_recovery_graph_replay.py",
    "trading/original_partial_effect_contract.py",
    "core/original_partial_effect_reader.py",
    "trading/original_futrend_training.py",
    "trading/expectancy_contract_codec.py",
    "trading/original_futrend_artifact.py",
    "trading/expectancy_artifact_store.py", "trading/original_native_profiles.py",
    "trading/entry_model_pin.py", "trading/entry_model_pin_store.py",
    "trading/native_model_consumer.py", "trading/native_training_qualification.py", "trading/native_original_model_read.py",
    "trading/native_entry_feature_source.py", "trading/native_entry_namespace.py",
    "trading/original_futrend_partitioned_training.py",
    "trading/original_reader_profiles.py",
    "trading/model_review_status.py", "trading/spot_cash_evidence.py",
    "trading/spot_cash_native_profiles.py", "trading/spot_cash_native_collect.py",
    "trading/native_finance_journal.py", "trading/native_finance_owner_checkpoint.py",
    "trading/native_finance_capture.py",
    "trading/native_finance_receipt_contract.py", "trading/native_finance_receipt_producer.py",
    "core/native_finance_receipt_reader.py", NATIVE_FINANCE_ACCOUNT_READER,
    "trading/native_owner_write_journal.py", "trading/native_owner_write_capture.py",
    "trading/native_owner_write_receipt_contract.py", "core/native_owner_write_receipt_reader.py",
    "trading/original_spot_runtime_capture.py", "trading/original_spot_state_capture.py",
    "trading/original_spot_receipt_contract.py", "core/original_spot_capture_service.py",
    "trading/original_spot_entry_capture.py", "trading/native_spot_owner_checkpoint.py",
    "core/original_spot_receipt_reader.py",
    "trading/original_futures_runtime_capture.py", "trading/original_futures_state_capture.py",
    "trading/original_futures_receipt_contract.py", "trading/native_futures_owner_checkpoint.py",
    "core/original_futures_capture_service.py", "core/original_futures_receipt_reader.py",
    "bot_utils/funding_schedule.py",
    "launcher/ui/training_browser.py",
    "trading/original_raw_training.py", "trading/original_raw_artifact_contract.py",
    "trading/original_feature_observation.py", "trading/original_feature_record_contract.py",
    "core/original_feature_observation_reader.py",
    "trading/original_position_identity.py",
    "trading/position_funding.py",
    "trading/position_activity.py",
    "trading/position_cash_evidence.py",
    "trading/position_cash_runtime.py",
    "tools/original_futrend_train.py",
    "trading/capture_replay_cohorts.py",
    "tools/cohort_workspace.py",
    "core/original_fetch_reader.py",
    "trading/file_paths.py",
    "core/original_retry_reader.py",
    "core/original_service_port_reader.py",
    "trading/loaded_code_identity.py",
    "trading/futrend_io_contract.py",
    "core/original_receipt_store.py",
    "trading/original_persistence_receipts.py",
    "trading/futrend_flow_helpers.py",
    "tools/futrend_flow_replay_ports.py",
    "trading/futrend_entry_policy.py",
    "trading/futrend_close_policy.py",
    "trading/close_protection.py",
    "trading/futures_partial_exit_policy.py",
    "tools/futrend_caller_replay.py",
    "tools/futrend_close_replay_ports.py",
    "tools/futures_partial_replay_ports.py",
    "trading/experiment_registry.py",
    "trading/strategy_event_contract.py",
    "trading/futrend_execution_policy.py",
    "trading/futures_math.py",
    "trading/fee_math.py",
    "trading/safe_numeric.py",
    "trading/cooldown_policy.py",
    "tools/futrend_event_replay.py",
    "tools/trend_futures_check.py",
    "core/version.py",
    "trading/training_status.py",
    "launcher/ui/training_presenter.py",
    "trading/funding_evidence.py",
    "trading/sim_evidence_availability.py",
    "trading/sim_trade_fragment_availability.py",
    "trading/candidate_feature_evidence.py",
    "trading/futures_sim_entry_build.py",
    "trading/futures_sim_close_build.py",
    "trading/futures_sim_exit_quote.py",
    "trading/funding_forward_corpus.py",
    "trading/funding_forward_generation.py",
    "trading/observed_futures_sim_campaign.py",
    "trading/observed_futures_sim_training.py",
    "trading/observed_sim_snapshot.py",
    "tools/funding_forward_corpus.py",
    "trading/cross_rebalance_evidence.py",
    "trading/mechanical_entry_signal.py",
    "trading/mechanical_entry_features.py",
    "trading/settled_funding_model.py",
    "tools/native_funding_snapshot.py",
    "tools/native_ohlcv_snapshot.py",
    "tools/reset_cross_risk_epoch.py",
    "tools/cross_live_setup_launcher.py",
    "launcher.pyw",
    "sqlite_safety.py", "sqlite_snapshot.py", "sqlite_offline_migration.py", "sqlite_storage_operation.py",
    "news/rss_parser.py",
    "update_barrier.py",
    "env_setup_files.py",
    "setup_wizard.pyw",
    "OBSIDIAN.vbs",
    "start_launcher.bat",
    "requirements.lock.txt",
    "bot_config.default.json",
    "config/dependency_advisory_policy.json",
    "config/github_known_hosts",
    "config/update_config.example.json",
    "bots/main_bot_aggressive.py",
    "bots/main_bot_balanced.py",
    "bots/main_bot_cross.py",
    "bots/main_bot_futures.py",
    "bots/main_bot_trendfut.py",
    "launcher/config/settings.py",
    "launcher/ui/app.py",
    "launcher/tool_processes.py",
    "tools/dashboard.py",
    "tools/ensure_git.py",
    "tools/install_locked_dependencies.py",
    "tools/dependency_projection.py",
    "tools/update_check.py",
    "tools/update_from_git.py",
    "tools/update_launcher.py",
    "tools/release_check.py",
    "tools/simulation_workspace.py",
    "tools/selftest.py",
    "bot_utils/api_budget.py",
    "bot_utils/futures_funding.py",
    "bot_utils/futures_order.py",
    "bot_utils/spot_exits.py",
    "bot_utils/trade_state.py",
    "core/clock.py",
    "core/database.py",
    "core/futures_bot_exits.py",
    "core/futures_bot_reconcile.py",
    "core/original_receipt_handoff.py",
    "core/original_spot_cash_reader.py",
    "core/original_spot_preentry_reader.py",
    "core/spot_bot.py",
    "core/spot_bot_reconcile.py",
    "core/spot_bot_scan.py",
    "core/trend_bot.py",
    "trading/entry_admission.py",
    "trading/entry_quality.py",
    "trading/expectancy_runtime.py",
    "trading/expectancy_telemetry.py",
    "trading/experiment_registry_contract.py",
    "trading/original_spot_cash_contract.py",
    "trading/original_spot_recovery_read_capture.py",
    "trading/original_spot_sim_training.py",
    "trading/original_futures_market_capture.py",
    "trading/original_futures_phase_snapshot.py",
    "trading/futures_reduce_fill_ledger.py", "trading/futrend_original_order_coverage.py",
    "trading/original_trend_worker_capture.py",
    "trading/profit_experiments.py",
    "trading/spot_acquisition_basis.py",
    "trading/spot_upstream_capture.py",
    "trading/trend_signal.py",
    "trading/vol_target.py",
    "bot_utils/state_persist.py",
    "core/original_futrend_admin_reader.py",
    "core/original_futrend_entry_fetch_reader.py",
    "trading/original_cross_receipt_contract.py",
    "trading/original_cross_runtime_capture.py",
    "trading/original_futrend_admin_capture.py",
    "trading/original_futrend_admin_receipt_contract.py",
    "trading/original_futrend_entry_fetch_capture.py",
    "trading/original_futrend_entry_fetch_receipt_contract.py",
    "trading/original_futrend_mexc_admin_descriptor.py",
    "trading/original_futrend_mexc_fetch_descriptor.py",
    "trading/original_futrend_owner_capture.py",
    "trading/original_futures_public_capture.py",
    "trading/runtime_observability.py",
]


# Older installed updaters require these manifest paths before they can switch
# to the newer smoke list. Keep the published files inert.
LEGACY_UPDATE_COMPATIBILITY_FILES = (
    "tools/original_fetch_replay.py",
    "tools/original_service_port_replay.py",
)
LEGACY_UPDATE_COMPATIBILITY_SOURCE = b'"""Retains the filename required by older Obsidian updaters."""\n'


RELEASE_TOOL_FILES = {
    *_CROSS_REPLAY_TOOLS,
    *LEGACY_UPDATE_COMPATIBILITY_FILES,
    "tools/original_futrend_train.py",
    "tools/futures_capture_train.py",
    "tools/cross_observed_sim_training.py",
    "tools/cross_retention_holdout.py",
    "tools/original_close_graph_replay.py",
    "tools/original_recovery_graph_replay.py",
    "tools/cohort_workspace.py",
    "tools/futrend_flow_replay_ports.py",
    "tools/futrend_caller_replay.py",
    "tools/futrend_close_replay_ports.py",
    "tools/futures_partial_replay_ports.py",
    "tools/backtester.py",
    "tools/futrend_event_replay.py",
    "tools/trend_futures_check.py",
    "tools/check_connection.py",
    "tools/dashboard.py",
    "tools/ensure_git.py",
    "tools/install_locked_dependencies.py",
    "tools/dependency_projection.py",
    "tools/futures_capture_replay.py",
    "tools/funding_forward_corpus.py",
    "tools/futures_capture_phase2.py",
    "tools/ohlcv_cache.py",
    "tools/native_funding_snapshot.py",
    "tools/native_ohlcv_snapshot.py",
    "tools/reset_cross_risk_epoch.py",
    "tools/cross_live_setup_launcher.py",
    "tools/optimizer.py",
    "tools/promotion_bundle.py",
    "tools/profit_research.py",
    "tools/release_check.py",
    "tools/release_requirements.py",
    "tools/simulation_workspace.py",
    "tools/selftest.py",
    "tools/strategy_microstructure_research.py",
    "tools/trend_check.py",
    "tools/trend_leverage_check.py",
    "tools/update_check.py",
    "tools/update_deploy_manifest.py",
    "tools/update_from_git.py",
    "tools/update_launcher.py",
}


def inno_tool_exclude_patterns(tool_files: list[str] | None = None) -> list[str]:
    """Return Inno exclude patterns for every non-release file under tools/."""
    root = Path(__file__).resolve().parents[1]
    tools_dir = root / "tools"
    if tool_files is None:
        if tools_dir.exists():
            tool_files = [
                path.relative_to(root).as_posix()
                for path in tools_dir.iterdir()
                if path.is_file()
            ]
        else:
            tool_files = []
    patterns: list[str] = []
    for rel in sorted(set(tool_files)):
        rel_norm = str(rel).replace("\\", "/")
        if not rel_norm.startswith("tools/") or rel_norm in RELEASE_TOOL_FILES:
            continue
        patterns.append("\\" + rel_norm.replace("/", "\\"))
    return patterns


REQUIRED_MANIFEST_FILES = [
    rel for rel in REQUIRED_RELEASE_ITEMS
    if rel != "DEPLOY_MANIFEST.json" and rel not in REQUIRED_RELEASE_DIRS
]


def _inno_payload_path(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("installer manifest path must be a nonempty string")
    parts = value.split("/")
    if any(character in value for character in '\\:{}"*?') or any(
        ord(character) < 32 or ord(character) == 127 for character in value
    ) or any(part in {"", ".", ".."} or part.rstrip(" .") != part for part in parts):
        raise ValueError("installer manifest path is not a safe canonical relative path")
    if PurePosixPath(value).is_absolute():
        raise ValueError("installer manifest path must be relative")
    if len(parts) == 1 and value not in RELEASE_ROOT_FILES:
        raise ValueError("installer manifest contains an unapproved root payload")
    return value


def _unique_manifest_object(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("installer manifest has duplicate JSON keys")
        result[key] = value
    return result


def render_inno_payload_include(root: Path) -> str:
    """Project a freshly hash-verified public manifest into explicit Inno files."""
    # Import lazily: the manifest producer imports the policy constants above.
    from tools.update_deploy_manifest import (
        _manifest_build_id,
        _manifest_root,
        _verify_manifest_snapshot,
    )

    root = _manifest_root(root)
    target = root / "DEPLOY_MANIFEST.json"

    def read_manifest() -> bytes:
        with target.open("rb") as stream:
            data = stream.read(4 * 1024 * 1024 + 1)
        if len(data) > 4 * 1024 * 1024:
            raise ValueError("installer manifest exceeds the bounded read limit")
        return data

    original = read_manifest()
    manifest = json.loads(original.decode("utf-8-sig"), object_pairs_hook=_unique_manifest_object)
    if not isinstance(manifest, dict) or not isinstance(manifest.get("files"), list):
        raise TypeError("installer manifest must contain a file list")
    files = manifest["files"]
    if type(manifest.get("file_count")) is not int or manifest["file_count"] != len(files):
        raise ValueError("installer manifest has an invalid file count")
    seen = set()
    for item in files:
        if not isinstance(item, dict) or set(item) != {"path", "sha256", "bytes"}:
            raise ValueError("installer manifest has an invalid file record")
        relative = _inno_payload_path(item["path"])
        if relative.casefold() in seen:
            raise ValueError("installer manifest contains duplicate or case-alias paths")
        seen.add(relative.casefold())
        if type(item["bytes"]) is not int or item["bytes"] < 0 or not isinstance(
            item["sha256"], str
        ) or re.fullmatch(r"[0-9a-f]{64}", item["sha256"]) is None:
            raise ValueError("installer manifest has invalid file hashes or sizes")
    build_id = manifest.get("build_id")
    if not isinstance(build_id, str) or re.fullmatch(r"[0-9a-f]{16}", build_id) is None:
        raise ValueError("installer manifest has an invalid build identity")
    if build_id != _manifest_build_id(files):
        raise ValueError("installer manifest build identity does not match its records")
    _verify_manifest_snapshot(root, manifest)
    # Recheck both the link boundary and metadata after the potentially long scan.
    _manifest_root(root)
    if read_manifest() != original:
        raise RuntimeError("installer manifest changed during payload verification")
    lines = [
        "; Generated from the freshly verified public release manifest.",
        f'#if AppBuild != "{build_id}"',
        '  #error Installer AppBuild differs from the verified payload manifest',
        "#endif",
    ]
    for relative in [item["path"] for item in files] + ["DEPLOY_MANIFEST.json"]:
        path = PurePosixPath(relative)
        source = relative.replace("/", "\\")
        parent = path.parent.as_posix()
        destination = "{app}" if parent == "." else "{app}\\" + parent.replace("/", "\\")
        lines.append(f'Source: "{{#ProjectRoot}}\\{source}"; DestDir: "{destination}"; Flags: ignoreversion')
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate a verified explicit Inno payload include")
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args(argv)
    text = render_inno_payload_include(args.root)
    from tools.update_deploy_manifest import _absolute_without_links

    staging = Path(__file__).absolute().parents[1] / "installer" / "staging"
    _absolute_without_links(staging, label="installer include staging")
    staging.mkdir(parents=True, exist_ok=True)
    _absolute_without_links(staging, label="installer include staging")
    descriptor, filename = tempfile.mkstemp(prefix="payload_", suffix=".iss", dir=staging)
    with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
        stream.write(text)
        stream.flush()
        os.fsync(stream.fileno())
    print(filename)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

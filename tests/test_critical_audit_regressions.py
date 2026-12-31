import sys
from types import SimpleNamespace

import pytest

from conftest import valid_signal
from runtime_config import DEFAULT_CONFIG, normalize_config


def test_openai_fail_open_is_opt_in_and_never_survives_real_mode():
    assert DEFAULT_CONFIG["openai_fail_open_demo"] is False
    demo = normalize_config({"trading_mode": "DEMO", "openai_fail_open_demo": True})
    real = normalize_config({"trading_mode": "REAL", "openai_fail_open_demo": True})
    assert demo["openai_fail_open_demo"] is True
    assert real["openai_fail_open_demo"] is False


def test_remote_failure_fail_opens_only_for_explicit_demo_opt_in(monkeypatch):
    import strategy.llm_client as llm

    monkeypatch.setattr(llm, "_get_openai", lambda: None)
    args = dict(
        symbol="BTCUSDT", direction="BUY", combined_score=90, neural_bias="BUY",
        neural_conf=90, conditions=[], require_remote=True, fail_open=True,
    )
    assert llm.confirm_scanner_signal(**args, trading_mode="DEMO")[0] is True
    assert llm.confirm_scanner_signal(**args, trading_mode="REAL")[0] is False
    assert llm.confirm_scanner_signal(**{**args, "fail_open": False}, trading_mode="DEMO")[0] is False


def test_explicit_openai_veto_is_never_overridden_by_demo_fail_open(monkeypatch):
    import strategy.llm_client as llm

    response = SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(
        content='{"aprobado": false, "razon": "veto explícito"}'
    ))])
    client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(
        create=lambda **kwargs: response
    )))
    monkeypatch.setattr(llm, "_get_openai", lambda: client)
    approved, reason = llm.confirm_scanner_signal(
        symbol="BTCUSDT", direction="BUY", combined_score=90, neural_bias="BUY",
        neural_conf=90, conditions=[], require_remote=True, fail_open=True,
        trading_mode="DEMO",
    )
    assert approved is False
    assert "veto explícito" in reason


@pytest.mark.parametrize("license_manager", [
    None,
    SimpleNamespace(can_real_trading=lambda: (_ for _ in ()).throw(OSError("license offline"))),
])
def test_real_entry_fails_closed_when_license_is_missing_or_unavailable(native_factory, license_manager):
    trader, _, exchange, _ = native_factory("REAL")
    if license_manager is not None:
        trader._license_mgr = license_manager
    assert trader.execute_signal(valid_signal()) is None
    assert not exchange.calls
    assert trader.get_execution_status()["status"] == "BLOCKED"


def test_signal_mode_must_match_active_account(native_factory):
    trader, _, exchange, _ = native_factory("DEMO")
    signal = valid_signal()
    signal["trading_mode"] = "REAL"
    assert trader.execute_signal(signal) is None
    assert not exchange.calls


def test_demo_entry_passes_opt_in_but_preserves_remote_veto(native_factory, monkeypatch):
    import strategy.llm_client as llm

    trader, _, exchange, _ = native_factory("DEMO")
    cfg = normalize_config({
        "trading_mode": "DEMO",
        "require_openai_entry_approval": True,
        "openai_fail_open_demo": True,
    })
    trader.apply_quality_config(cfg)
    observed = {}

    def veto(**kwargs):
        observed.update(kwargs)
        return False, "veto remoto"

    monkeypatch.setattr(llm, "confirm_scanner_signal", veto)
    assert trader.execute_signal(valid_signal()) is None
    assert observed["fail_open"] is True
    assert observed["trading_mode"] == "DEMO"
    assert not any(call["method"] == "POST" for call in exchange.calls)
    assert "veto remoto" in trader.get_execution_status()["reason"]


def test_openai_probe_is_authenticated_bounded_and_observational(api, monkeypatch):
    client, main, headers, _ = api
    import strategy.llm_client as llm

    calls = []

    class FakeModels:
        def list(self, *, timeout):
            calls.append(("list", timeout))
            return SimpleNamespace(data=[object(), object()])

    class FakeOpenAI:
        def __init__(self, *, api_key, timeout, max_retries):
            calls.append(("init", api_key, timeout, max_retries))
            self.models = FakeModels()

    monkeypatch.setitem(sys.modules, "openai", SimpleNamespace(OpenAI=FakeOpenAI))
    monkeypatch.setenv("OPENAI_API_KEY", "offline-test-key")
    monkeypatch.setattr(llm, "sync_agent", lambda: (_ for _ in ()).throw(AssertionError("must not sync")))
    main.auto_trader.enabled = False

    response = client.get("/api/settings/test-openai", headers=headers)
    assert response.status_code == 200
    assert response.json()["ok"] is True
    assert "no activa" in response.json()["message"]
    assert calls == [
        ("init", "offline-test-key", 5.0, 0),
        ("list", 5.0),
    ]
    assert main.auto_trader.enabled is False


def test_saving_configuration_does_not_enable_autotrader(api):
    client, main, headers, _ = api
    main.auto_trader.enabled = False
    main.bot_config["auto_trading"] = True

    response = client.post("/api/config", json={"scan_interval": 75}, headers=headers)
    assert response.status_code == 200
    assert main.auto_trader.enabled is False
    assert main.bot_config["auto_trading"] is False

    rejected = client.post("/api/config", json={"auto_trading": True}, headers=headers)
    assert rejected.status_code == 400
    assert main.auto_trader.enabled is False


def test_compound_policy_is_disabled_and_checkpoint_restores(native_factory):
    import auto_trader

    trader, _, _, _ = native_factory("DEMO")
    assert auto_trader.NO_MARTINGALE is True
    assert normalize_config({"compound_auto": True})["compound_auto"] is False

    trader.initial_deposit = 100.0
    trader.account_balance = 250.0
    trader.compound_milestone = 100.0
    trader._save_account()
    trader.compound_milestone = 0.0
    trader._load_account()
    assert trader.compound_milestone == 100.0
    assert trader.account_balance == 250.0

    trader.usdt_per_trade = 12.0
    trader._check_compound_interest()
    assert trader.usdt_per_trade == 12.0


def test_financial_account_reset_remains_disabled(api):
    client, _, headers, _ = api

    response = client.post("/api/account/reset", json={}, headers=headers)

    assert response.status_code == 409
    assert "deshabilitado" in response.json()["detail"]


def test_scanner_skip_does_not_claim_scan_ran_or_advance_last_scan():
    from unittest.mock import MagicMock
    from scanner import MarketScanner

    scanner = MarketScanner(MagicMock(), MagicMock(), MagicMock())
    scanner.stats["last_scan"] = "previous-success"
    scanner._scan_active_lock.acquire()
    try:
        assert scanner._run_full_scan() is False
    finally:
        scanner._scan_active_lock.release()
    stats = scanner.get_stats()
    assert stats["last_scan_ran"] is False
    assert stats["skipped_scans"] == 1
    assert stats["last_scan"] == "previous-success"

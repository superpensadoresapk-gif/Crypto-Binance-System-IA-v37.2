"""API y persistencia segura, sin Binance/OpenAI ni servidor TCP."""
import json
import os
from pathlib import Path
import pytest


@pytest.mark.parametrize("path",["/","/api/config","/api/diagnostics/signals","/api/model/card",
                                  "/api/neural/status","/api/risk/status","/api/account/investment"])
def test_read_only_endpoints_start_without_network(api,path):
    client,main,headers,data=api
    response=client.get(path)
    assert response.status_code==200,response.text


@pytest.mark.parametrize("path",["/api/config","/api/config/toggle-autotrader","/api/mode",
                                  "/api/trades/manual","/api/trades/close","/api/scanner/start",
                                  "/api/neural/train","/api/account/reset"])
def test_all_financial_mutations_require_authentication(api,path):
    client,main,headers,data=api
    assert client.post(path,json={}).status_code==401


def test_bad_configuration_is_transactional(api):
    client,main,headers,data=api
    old=dict(main.bot_config)
    response=client.post("/api/config",json={"leverage":125,"auto_trading":True},headers=headers)
    assert response.status_code==422
    assert main.bot_config==old and main.auto_trader.leverage==old["leverage"]


def test_configuration_single_source_of_truth(api):
    client,main,headers,data=api
    response=client.post("/api/config",json={"usdt_per_trade":7,"leverage":3,"min_tp1_cost_multiple":2},headers=headers)
    assert response.status_code==200,response.text
    assert main.auto_trader.usdt_per_trade==7 and main.auto_trader.leverage==3
    assert main.auto_trader.min_tp1_cost_multiple==main.engine.MIN_TP1_COST_MULTIPLE==2
    from config_security import load_config_secure
    assert load_config_secure(str(data/"bot_config.json"),{})["leverage"]==3


def test_manual_endpoint_does_not_fabricate_confidence_or_mutate_budget(api):
    client,main,headers,data=api
    old=main.auto_trader.usdt_per_trade
    response=client.post("/api/trades/manual",json={"symbol":"BTCUSDT","side":"BUY","usdt_amount":100},headers=headers)
    assert response.status_code==409
    assert main.auto_trader.usdt_per_trade==old and not main.auto_trader.open_trades


def test_no_snapshot_never_labeled_exchange_verified(api):
    client,main,headers,data=api
    payload=client.get('/api/account/balance').json()
    assert payload['source']=='UNVERIFIED' and payload['exchange_verified'] is False
    assert payload['total_usdt'] is None and payload['available_usdt'] is None


def test_diagnostics_explain_technical_and_model_ineligibility(api):
    client,main,headers,data=api
    payload=client.get('/api/diagnostics/signals').json()
    assert payload['backend']=='EXCHANGE' and payload['technical_strategy_enabled'] is True
    assert payload['trading_mode']=='DEMO'
    assert payload['model']['ready'] is True and payload['model']['entry_eligible'] is False
    assert payload['model']['confidence_is_win_probability'] is False


def test_credentials_encrypted_and_passed_to_native_demo(api):
    client,main,headers,data=api
    response=client.post('/api/settings/api-keys',json={'binance_demo_api_key':'fixture-demo-key','binance_demo_api_secret':'fixture-demo-secret'},headers=headers)
    assert response.status_code==200,response.text
    from server.database import db
    with db() as connection:
        row=connection.execute('SELECT binance_demo_api_key,binance_demo_api_secret FROM operator_config WHERE id=1').fetchone()
        assert all(value.startswith('enc:v2:') for value in row)
    assert main.auto_trader.futures_client.api_key=='fixture-demo-key'
    assert main.auto_trader.execution_backend=='EXCHANGE'
    assert main.scanner.futures_client is main.auto_trader.futures_client
    payload=client.get('/api/settings/status').json()
    assert 'fixture-demo-secret' not in json.dumps(payload)
    assert 'testnet' not in payload
    assert not main.auto_trader.enabled


def test_config_aes_tampering_never_falls_back_to_plaintext(tmp_path,monkeypatch):
    from config_security import save_config_secure,load_config_secure,ConfigIntegrityError
    monkeypatch.setenv("SESSION_SECRET","qa-session-secret-long-enough")
    path=str(tmp_path/"cfg.json")
    save_config_secure(path,{"auto_trading":False})
    encrypted=Path(path+".enc")
    raw=bytearray(encrypted.read_bytes());raw[-1]^=1;encrypted.write_bytes(raw)
    Path(path).write_text('{"auto_trading": true}')
    with pytest.raises(ConfigIntegrityError):load_config_secure(path,{"auto_trading":False})


def test_encrypted_config_without_secret_fails_closed(tmp_path,monkeypatch):
    from config_security import save_config_secure,load_config_secure,ConfigIntegrityError
    monkeypatch.setenv("SESSION_SECRET","qa-session-secret-long-enough")
    path=str(tmp_path/"cfg.json")
    save_config_secure(path,{"auto_trading":False})
    monkeypatch.delenv("SESSION_SECRET")
    with pytest.raises(ConfigIntegrityError):load_config_secure(path,{"auto_trading":False})


def test_model_promotion_never_uses_internal_validation_only(tmp_path,monkeypatch):
    import train_neural
    monkeypatch.setattr(train_neural,"REGISTRY_PATH",str(tmp_path/"registry.json"))
    allowed,reasons=train_neural.promotion_gate({"validation_samples":200000,"val_balanced_acc":.90,
                                               "val_macro_f1":.90,"ece_calibrated":0})
    assert not allowed and any("OOS" in reason for reason in reasons)


@pytest.mark.parametrize('mode',['PAPER','TESTNET','LIVE',''])
def test_api_rejects_removed_or_invalid_modes(api,mode):
    client,main,headers,data=api
    before=main.auto_trader.trading_mode
    reply=client.post('/api/mode',json={'mode':mode},headers=headers)
    assert reply.status_code==400
    assert main.auto_trader.trading_mode==before


def test_api_rejects_local_backend(api):
    client,main,headers,data=api
    assert client.post('/api/mode',json={'mode':'DEMO','backend':'PAPER'},headers=headers).status_code==400


@pytest.mark.parametrize('mode',['DEMO','REAL'])
def test_native_mode_switch_wiring_and_auto_off(api,mode):
    client,main,headers,data=api
    reply=client.post('/api/mode',json={'mode':mode,'backend':'EXCHANGE'},headers=headers)
    assert reply.status_code==200,reply.text
    trader=main.auto_trader
    assert trader.trading_mode==main.bot_config['trading_mode']==mode
    assert trader.spot_client.trading_mode==trader.futures_client.trading_mode==mode
    assert main.scanner.futures_client is trader.futures_client
    assert not trader.enabled and main.engine.ALLOW_TECHNICAL


def test_analysis_mode_single_contract(api):
    client,main,headers,data=api
    response=client.post('/api/config',json={'signal_analysis_mode':'NEURAL'},headers=headers)
    assert response.status_code==200,response.text
    assert not main.engine.ALLOW_TECHNICAL and not main.auto_trader.allow_technical_signals
    response=client.post('/api/config',json={'signal_analysis_mode':'TECHNICAL'},headers=headers)
    assert response.status_code==200
    assert main.engine.ALLOW_TECHNICAL and main.auto_trader.allow_technical_signals


def test_ui_has_two_native_modes_and_analysis_selector(api):
    client,main,headers,data=api
    text=client.get('/').text
    assert 'cfg-analysis-mode' in text and 'TECHNICAL_V1' in text
    assert 'TECHNICAL_PAPER' not in text and 'Paper Trading' not in text
    assert 'active-paper' not in text and 'active-testnet' not in text
    assert all('id="hs-'+name+'"' in text for name in ['intro','arquitectura','modos','inicio','scanner','autotrader','ia','agente','coordinacion','cuenta','config','compuesto','seguridad','saoc','faq','acerca'])


def test_status_no_fabricated_account_balance_or_readiness(api):
    client,main,headers,data=api
    status=client.get('/api/status').json()
    assert status['system']['execution_backend']=='EXCHANGE'
    assert status['system']['signal_analysis_mode']=='TECHNICAL'
    assert status['system']['api_connected'] is False and status['system']['execution_ready'] is False
    assert status['trader']['account_balance'] is None and status['trader']['account_available'] is None
    assert status['trader']['roi_pct'] is None
    assert 'paper_mode' not in status['system']


def test_ping_is_signed_read_only_selected_market(api):
    client,main,headers,data=api
    from native_transport import NativeTransport
    exchange=NativeTransport('DEMO','FUTURES')
    native=main.auto_trader.futures_client
    native.api_key='fixture-key';native.api_secret='fixture-secret';native.session.request=exchange.request
    reply=client.get('/api/ping-api').json()
    assert reply['ok'] and reply['credentials_verified'] and reply['market']=='FUTURES'
    assert main.auto_trader.get_account_info()['exchange_verified']
    assert all(c['method']=='GET' for c in exchange.calls)


def test_credentials_are_not_connection_evidence(api,monkeypatch):
    client,main,headers,data=api
    monkeypatch.setattr(main.auto_trader.futures_client,'api_key','fake-not-contacted')
    monkeypatch.setattr(main.auto_trader.futures_client,'last_signed_success',0)
    status=client.get('/api/status').json()['system']
    assert not status['api_connected'] and not status['execution_ready']
    assert status['license_tier']==main.license_mgr.tier


def test_login_attempts_are_bounded(api):
    client,main,headers,data=api
    from fastapi.testclient import TestClient
    with TestClient(main.app,client=('rate-limit-offline-only',55001)) as probe:
        replies=[probe.post('/api/settings/login',json={'username':'wrong-user','password':'wrong-password-1234'}) for _ in range(9)]
    assert [r.status_code for r in replies[:8]]==[401]*8
    assert replies[8].status_code==429 and replies[8].headers['Retry-After']=='60'


def test_login_and_status_survive_unreadable_secret_storage(api,monkeypatch):
    client,main,headers,data=api
    from secret_storage import seal
    import server.database as database
    with database.db() as connection:
        connection.execute('UPDATE operator_config SET binance_demo_api_key=? WHERE id=1',(seal('fixture-secret-key'),))
    monkeypatch.delenv('SESSION_SECRET',raising=False)
    reply=client.get('/api/status')
    assert reply.status_code==200 and not reply.json()['system']['secret_storage_ready']
    assert client.post('/api/settings/login',json={'username':'admin','password':'Only_for_offline_tests_2026'}).status_code==200

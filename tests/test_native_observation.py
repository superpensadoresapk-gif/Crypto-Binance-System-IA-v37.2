"""UI/diagnóstico y rollback; solo REST falso, nunca cuentas reales."""
from copy import deepcopy
from types import SimpleNamespace
import importlib.util
import json
import os
from pathlib import Path
import pytest
from conftest import valid_signal
from config_security import load_config_secure
from runtime_config import DEFAULT_CONFIG


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_inspection_does_not_import_or_mutate_external_positions(native_factory,market):
    trader,client,exchange,_=native_factory('DEMO',market)
    if market=='FUTURES':exchange.positions['BTCUSDT','BOTH']=(1.,100.)
    else:exchange.base=1.
    before=len(exchange.calls)
    result=trader.import_binance_positions()
    assert result['policy']=='READ_ONLY_EXTERNAL_POSITIONS' and result['imported']==0
    assert result['observed'] and not trader.open_trades and not trader.trade_history
    assert all(c['method']=='GET' for c in exchange.calls[before:])


def test_spot_sync_preserves_base_fee_net_cost_and_no_double_cashflow(native_factory):
    trader,client,exchange,_=native_factory('DEMO','SPOT',amount=30.)
    exchange.fee_asset='BTC'
    trade=trader.execute_signal(valid_signal(market='SPOT'));assert trade
    cost=trade.entry_price;price=trade.entry_execution_price
    assert cost>price
    before=trader._cash_ledger.balance;count=len(exchange.calls)
    for _ in range(2):assert not trader.sync_from_binance()['errors']
    assert trade.entry_price==cost and trade.entry_execution_price==price
    assert trader._cash_ledger.balance==before
    assert all(c['method']=='GET' for c in exchange.calls[count:])


def test_futures_sync_never_matches_income_trade_id_to_order_id(native_factory,monkeypatch):
    trader,client,exchange,_=native_factory()
    trade=trader.execute_signal(valid_signal());assert trade
    exchange.price=108.;assert trader._close_trade(trade,108.,'CLOSED_TP3',client)
    before=trade.pnl_usdt;balance=trader._cash_ledger.balance;count=len(exchange.calls)
    def forbidden(*args,**kwargs):raise AssertionError('income/tradeId no es orderId ni PnL total')
    monkeypatch.setattr(client,'get_income_history',forbidden)
    for _ in range(2):assert not trader.sync_from_binance()['errors']
    assert trade.pnl_usdt==before and trader._cash_ledger.balance==balance
    assert trade.pnl_accounting_status=='ESTIMATED'
    assert all(c['method']=='GET' for c in exchange.calls[count:])


def test_mode_change_invalidates_previous_market_balance(native_factory):
    trader,client,exchange,_=native_factory()
    assert trader.sync_account_balance() is not None
    assert trader.get_account_info()['exchange_verified']
    other,real_client,real_exchange,_=native_factory('REAL')
    trader.set_mode('REAL',None,real_client)
    info=trader.get_account_info()
    assert not info['exchange_verified'] and info['available'] is None
    assert trader._exchange_market_balances=={} and trader._exchange_balance_ts==0


def test_cli_signed_checks_are_get_only(native_factory,monkeypatch,capsys):
    trader,client,exchange,_=native_factory()
    monkeypatch.setenv('BINANCE_DEMO_API_KEY','fixture-key')
    monkeypatch.setenv('BINANCE_DEMO_API_SECRET','fixture-secret')
    import binance_client
    monkeypatch.setattr(binance_client,'BinanceClient',lambda **kwargs:client)
    path=Path(__file__).resolve().parents[1]/'tools/check_binance.py'
    spec=importlib.util.spec_from_file_location('native_diagnostic',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    assert module.main(['--mode','DEMO','--market','FUTURES'])==0
    report=json.loads(capsys.readouterr().out)
    assert report['ok'] and report['read_only'] and report['orders_sent']==0
    assert report['markets']['FUTURES']['credentials_verified']
    assert exchange.calls and all(c['method']=='GET' for c in exchange.calls)
    assert 'fixture-key' not in json.dumps(report) and 'fixture-secret' not in json.dumps(report)


def test_api_credentials_not_written_if_pause_persistence_fails(api,monkeypatch):
    http,main,headers,data=api
    from server.database import db
    with db() as connection:before=dict(connection.execute('SELECT * FROM operator_config WHERE id=1').fetchone())
    def fail(cfg):raise OSError('INJECTED_PAUSE_WRITE_FAILURE')
    monkeypatch.setitem(main._dashboard_state,'save_config',fail)
    with pytest.raises(OSError,match='INJECTED_PAUSE_WRITE_FAILURE'):
        http.post('/api/settings/api-keys',headers=headers,json={'binance_demo_api_key':'replacement-fixture-key','binance_demo_api_secret':'replacement-fixture-secret'})
    with db() as connection:after=dict(connection.execute('SELECT * FROM operator_config WHERE id=1').fetchone())
    assert after==before and main.auto_trader.trading_mode=='DEMO'
    assert main.auto_trader.futures_client.api_key==''


def test_api_mode_rollback_preserves_trader_clients_config_and_environment(api,monkeypatch):
    http,main,headers,data=api
    prior=dict(main.bot_config);client=main.auto_trader.futures_client;account=main.auto_trader._account_file
    def fail(cfg):raise OSError('INJECTED_MODE_WRITE_FAILURE')
    monkeypatch.setitem(main._dashboard_state,'save_config',fail)
    with pytest.raises(OSError,match='INJECTED_MODE_WRITE_FAILURE'):
        http.post('/api/mode',headers=headers,json={'mode':'REAL'})
    assert main.bot_config==prior and main.auto_trader.trading_mode=='DEMO'
    assert main.auto_trader.futures_client is client and main.auto_trader._account_file==account
    assert main._dashboard_state['futures_client'] is client
    assert os.environ['CRYPTO_BOT_TRADING_MODE']=='DEMO'


def test_api_runtime_failure_rolls_back_persisted_config_and_owners(api,monkeypatch):
    http,main,headers,data=api
    prior=dict(main.bot_config);old_usdt=main.auto_trader.usdt_per_trade;old_scan=main.scanner.scan_interval
    def fail(*args,**kwargs):raise RuntimeError('INJECTED_SCANNER_APPLY_FAILURE')
    monkeypatch.setattr(main.scanner,'set_markets',fail)
    with pytest.raises(RuntimeError,match='INJECTED_SCANNER_APPLY_FAILURE'):
        http.post('/api/config',headers=headers,json={'usdt_per_trade':25.,'scan_interval':75})
    assert main.bot_config==prior and main.auto_trader.usdt_per_trade==old_usdt
    assert main.scanner.scan_interval==old_scan
    restored=load_config_secure(str(data/'bot_config.json'),DEFAULT_CONFIG)
    assert restored['usdt_per_trade']==prior['usdt_per_trade'] and restored['scan_interval']==prior['scan_interval']


def test_connection_accepts_json_body_and_selected_market_signed_read_only(api,native_factory,monkeypatch):
    http,main,headers,data=api
    trader,client,exchange,_=native_factory()
    monkeypatch.setenv('BINANCE_DEMO_API_KEY','fixture-key');monkeypatch.setenv('BINANCE_DEMO_API_SECRET','fixture-secret')
    main._dashboard_state['futures_client']=client;main.auto_trader.futures_client=client
    response=http.post('/api/settings/test-connection',headers=headers,json={'mode':'DEMO','market':'FUTURES'})
    assert response.status_code==200,response.text
    result=response.json();assert result['ok'] and set(result['markets'])=={'FUTURES'}
    assert exchange.calls and all(c['method']=='GET' for c in exchange.calls)


def test_db_write_failure_keeps_old_keys_and_persists_auto_off(api,monkeypatch):
    from contextlib import contextmanager
    import sqlite3
    import dashboard_api
    http,main,headers,data=api
    original=dashboard_api.db
    with original() as connection:before=dict(connection.execute('SELECT * FROM operator_config WHERE id=1').fetchone())
    main.bot_config['auto_trading']=True;main.auto_trader.enabled=True;main.save_config(main.bot_config)
    @contextmanager
    def broken_database():
        with original() as connection:
            class Proxy:
                def execute(self,sql,*args):
                    if sql.startswith('UPDATE operator_config SET'):raise sqlite3.OperationalError('INJECTED_DATABASE_WRITE_FAILURE')
                    return connection.execute(sql,*args)
                def __getattr__(self,name):return getattr(connection,name)
            yield Proxy()
    monkeypatch.setattr(dashboard_api,'db',broken_database)
    with pytest.raises(sqlite3.OperationalError,match='INJECTED_DATABASE_WRITE_FAILURE'):
        http.post('/api/settings/api-keys',headers=headers,json={'binance_demo_api_key':'replacement-fixture-key','binance_demo_api_secret':'replacement-fixture-secret'})
    with original() as connection:after=dict(connection.execute('SELECT * FROM operator_config WHERE id=1').fetchone())
    assert after==before and main.auto_trader.futures_client.api_key==''
    assert not main.auto_trader.enabled and not main.bot_config['auto_trading']
    assert not load_config_secure(str(data/'bot_config.json'),DEFAULT_CONFIG)['auto_trading']

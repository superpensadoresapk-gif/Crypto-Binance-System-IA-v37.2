"""Regresión de ejecución nativa con transporte falso, nunca con PAPER."""
import json
from decimal import Decimal
import os
import pytest
from conftest import valid_signal
from binance_client import BinanceClient
from runtime_config import normalize_config,ConfigError


@pytest.mark.parametrize('mode',['DEMO','REAL'])
@pytest.mark.parametrize('hedge',[False,True])
@pytest.mark.parametrize('side',['BUY','SELL'])
def test_native_futures_full_lifecycle(native_factory,mode,hedge,side):
    trader,client,exchange,path=native_factory(mode,'FUTURES',hedge)
    trade=trader.execute_signal(valid_signal(side=side))
    assert trade is not None,trader.get_execution_status()
    assert trade.trading_mode==mode and trade.execution_backend=='EXCHANGE'
    assert trade.protection_state=='NATIVE_VERIFIED'
    assert trade.entry_neural_confidence==0 and trade.analysis_mode=='TECHNICAL'
    assert trade.entry_commission_verified and not trade.commission_estimated
    assert trade.usdt_amount<=10+1e-8
    exchange.price=108. if side=='BUY' else 92.
    assert trader._close_trade(trade,exchange.price,'CLOSED_TP3',client),trader.get_execution_status()
    assert not trader.open_trades and client.verify_position_flat(trade.symbol,side,attempts=1) is True
    assert trade.pnl_usdt==pytest.approx(exchange.wallet-1000,abs=1e-8)
    assert trade.pnl_usdt==pytest.approx(trader._cash_ledger.balance,abs=1e-8)
    assert trade.result_class=='WIN' and trade.close_state=='CONFIRMED'
    assert all(a['algoStatus']=='CANCELED' for a in exchange.algos.values())
    calls=exchange.calls
    assert any(c['method']=='POST' and c['path']=='/fapi/v1/algoOrder' for c in calls)
    assert all(c['params'].get('type') not in {'STOP_MARKET','TAKE_PROFIT_MARKET'} for c in calls if c['path']=='/fapi/v1/order')
    persisted=json.loads((path/('trades_binance_'+mode.lower()+'.json')).read_text())
    assert persisted['backend']=='EXCHANGE' and persisted['history'][0]['trading_mode']==mode


@pytest.mark.parametrize('mode',['DEMO','REAL'])
@pytest.mark.parametrize('base_fee',[False,True])
def test_native_spot_inventory_and_close(native_factory,mode,base_fee):
    trader,client,exchange,path=native_factory(mode,'SPOT')
    if base_fee:exchange.fee_asset='BTC'
    trade=trader.execute_signal(valid_signal(market='SPOT'))
    assert trade is not None,trader.get_execution_status()
    assert trade.quantity<=exchange.base+1e-10 and trade.protection_state=='NATIVE_VERIFIED'
    assert trade.entry_execution_price==100 and trade.inventory_source=='BINANCE_FILLS_NET_BASE'
    if base_fee:
        assert trade.entry_base_commission>0 and trade.entry_price>trade.entry_execution_price
        assert trade.entry_commission_usdt==0 and trade.entry_commission_verified
        assert trade.entry_gross_quantity>trade.quantity
        exchange.fee_asset='USDT'
    else:assert trade.entry_commission_usdt>0
    exchange.price=108.
    assert trader._close_trade(trade,108.,'CLOSED_TP3',client),trader.get_execution_status()
    assert not trader.open_trades
    assert exchange.base==pytest.approx(trade.inventory_dust_quantity,abs=1e-10)
    allocated_entry=trade.quantity*trade.entry_price
    exit_quote=trade.quantity*108.
    assert trade.pnl_usdt==pytest.approx(exit_quote-allocated_entry-trade.commission_usdt,abs=1e-8)
    assert trade.pnl_accounting_status=='VERIFIED'
    sells=[c for c in exchange.calls if c['method']=='POST' and c['path']=='/api/v3/order' and c['params']['side']=='SELL' and c['params']['type']=='MARKET']
    assert len(sells)==1


@pytest.mark.parametrize('mode',['DEMO','REAL'])
def test_no_keys_no_funds_no_orders(monkeypatch,mode):
    client=BinanceClient(market_type='FUTURES',trading_mode=mode)
    assert client.get_balance('USDT') is None
    assert client.place_market_order('BTCUSDT','BUY',quantity=.1) is None


@pytest.mark.parametrize('config',[{'trading_mode':'PAPER'},{'trading_mode':'TESTNET'},{'demo_execution_backend':'PAPER'},{'allow_technical_signals':True}])
def test_removed_modes_rejected(config):
    with pytest.raises(ConfigError):normalize_config(config)


@pytest.mark.parametrize('mode',['DEMO','REAL'])
def test_permissions_failure_no_entry(native_factory,mode):
    trader,client,exchange,_=native_factory(mode)
    exchange.can_trade=False
    assert trader.execute_signal(valid_signal()) is None
    assert not any(c['method']=='POST' and c['path']=='/fapi/v1/order' for c in exchange.calls)


def test_real_guard_blocks_order_and_pipeline(native_factory,monkeypatch):
    trader,client,exchange,_=native_factory('REAL')
    monkeypatch.setenv('BINANCE_REAL_TRADING_ENABLED','0')
    assert trader.execute_signal(valid_signal()) is None
    assert client.place_market_order('BTCUSDT','BUY',quantity=.1) is None
    assert not any(c['method']=='POST' for c in exchange.calls)


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_ambiguous_entry_queried_never_resent(native_factory,market):
    trader,client,exchange,_=native_factory('DEMO',market)
    exchange.fail_once('POST','order','timeout_after')
    assert trader.execute_signal(valid_signal(market=market)) is None
    assert len(trader._pending_snipers)==1 and not trader.open_trades
    trader._monitor_pending_snipers()
    assert len(trader.open_trades)==1 and not trader._pending_snipers
    entries=[c for c in exchange.calls if c['method']=='POST' and c['path'].endswith('/order') and c['params']['type']=='MARKET' and c['params']['side']=='BUY']
    assert len(entries)==1


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_native_stop_trigger_resolves_actual_order(native_factory,market):
    trader,client,exchange,_=native_factory('DEMO',market)
    trade=trader.execute_signal(valid_signal(market=market))
    assert trade is not None,trader.get_execution_status()
    exchange.price=98.
    # La consulta nativa dispara el stop en el fixture; la producción consulta Binance.
    native=client.get_algo_order(trade.symbol,trade.sl_order_id) if market=='FUTURES' else client.get_order(trade.symbol,trade.sl_order_id)
    assert native.get('algoStatus',native.get('status')) in {'FINISHED','FILLED'}
    assert trader._close_trade(trade,98.,'CLOSED_SL',client),trader.get_execution_status()
    assert trade.result_class=='LOSS' and trade.pnl_usdt<0
    assert not trader.open_trades
    manual=[c for c in exchange.calls if c['method']=='POST' and c['path'].endswith('/order') and c['params']['side']=='SELL' and c['params']['type']=='MARKET']
    assert len(manual)==0


def test_algo_finished_without_fill_not_financial_fill(native_factory):
    trader,client,exchange,_=native_factory()
    trade=trader.execute_signal(valid_signal());assert trade is not None
    exchange.algo_finish_without_fill=True;exchange.price=98.
    native=client.get_algo_order(trade.symbol,trade.sl_order_id)
    assert native['algoStatus']=='FINISHED' and native['actualOrderId']==0
    resolved=trader._resolve_algo_fill(client,trade,trade.sl_order_id)
    assert resolved['algoId']==trade.sl_order_id and 'executedQty' not in resolved
    assert trade.qty_final_executed==0


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_partial_and_stop_replacement(native_factory,market):
    trader,client,exchange,_=native_factory('DEMO',market,amount=30.)
    trade=trader.execute_signal(valid_signal(market=market));assert trade is not None,trader.get_execution_status()
    old=trade.sl_order_id;exchange.price=104.
    assert trader._partial_close(trade,104.,'TP1',client),trader.get_execution_status()
    assert trade.tp1_hit and trade.qty_tp1_executed>0
    assert trade.protection_state=='NATIVE_VERIFIED'
    before=trader._cash_ledger.balance;qty=trade.qty_tp1_executed
    assert trader._partial_close(trade,104.,'TP1',client)
    assert before==trader._cash_ledger.balance and trade.qty_tp1_executed==qty
    exchange.price=108.
    assert trader._close_trade(trade,108.,'CLOSED_TP3',client)
    assert not trader.open_trades


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_monitor_tracks_tp1_tp2_tp3_to_final_close(native_factory,market):
    trader,client,exchange,_=native_factory('DEMO',market,amount=30.)
    trade=trader.execute_signal(valid_signal(market=market));assert trade is not None,trader.get_execution_status()

    exchange.price=trade.tp1*1.002
    trader.monitor_trades()
    assert trade.id in trader.open_trades and trade.tp1_hit and trade.qty_tp1_executed>0

    exchange.price=trade.tp2*1.002
    trader.monitor_trades()
    assert trade.id in trader.open_trades and trade.tp2_hit and trade.qty_tp2_executed>0

    exchange.price=trade.take_profit*1.002
    trader.monitor_trades()
    assert trade.id not in trader.open_trades
    assert trade.close_state=='CONFIRMED' and trade.qty_final_executed>0


def test_spot_cancelreplace_releases_locked_base(native_factory):
    trader,client,exchange,_=native_factory('DEMO','SPOT')
    trade=trader.execute_signal(valid_signal(market='SPOT'));assert trade is not None
    old=trade.sl_order_id;exchange.price=104.
    ok,reason=trader._stop_controller.replace(client,trade,101.,trade.quantity)
    assert ok,reason
    assert old!=trade.sl_order_id and exchange.orders[old]['status']=='CANCELED'
    assert exchange.orders[trade.sl_order_id]['status']=='NEW'
    assert any(c['path']=='/api/v3/order/cancelReplace' for c in exchange.calls)


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_unknown_close_no_duplicate_market(native_factory,market):
    trader,client,exchange,_=native_factory('DEMO',market)
    trade=trader.execute_signal(valid_signal(market=market));assert trade is not None
    exchange.price=108.;exchange.fail_once('POST','order','timeout_after')
    first=trader._close_trade(trade,108.,'CLOSED_TP3',client)
    if not first:assert trader._close_trade(trade,108.,'CLOSED_TP3',client)
    closes=[c for c in exchange.calls if c['method']=='POST' and c['path'].endswith('/order') and c['params']['type']=='MARKET' and c['params']['side']=='SELL']
    assert len(closes)==1
    # Si se retiró por flat sin fills, UNKNOWN no acredita beneficios ficticios.
    assert trade.pnl_accounting_status=='UNKNOWN' or trade.pnl_usdt>0

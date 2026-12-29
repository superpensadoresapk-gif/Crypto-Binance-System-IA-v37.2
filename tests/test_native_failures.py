"""Estados ambiguos/rechazos: no fabricar fills ni reenviar exposición completa."""
from copy import deepcopy
from datetime import datetime,timedelta,timezone
from pathlib import Path
from types import SimpleNamespace
import json
import pytest
import requests
from conftest import valid_signal
from runtime_config import resolve_credentials,DEFAULT_CONFIG
from auto_trader import _extract_fill,_extract_fill_qty
from binance_client import BinanceClient


def test_spot_cancelreplace_partial_failure_restores_native_stop(native_factory):
    trader,client,exchange,_=native_factory('DEMO','SPOT')
    trade=trader.execute_signal(valid_signal(market='SPOT'));assert trade
    old=trade.sl_order_id;exchange.price=104.;exchange.cancel_replace_fail=True
    ok,reason=trader._stop_controller.replace(client,trade,101.,trade.quantity)
    assert not ok and 'restaurado' in reason
    assert exchange.orders[old]['status']=='CANCELED' and trade.sl_order_id!=old
    active=client.get_order(trade.symbol,trade.sl_order_id)
    assert trader._stop_controller.active_for(client,trade,active,99.2,trade.quantity)
    assert not trader._stop_controller.has_any_uncertain()


def test_spot_cancelreplace_timeout_reconciles_both_legs_once(native_factory):
    trader,client,exchange,_=native_factory('DEMO','SPOT')
    trade=trader.execute_signal(valid_signal(market='SPOT'));assert trade
    old=trade.sl_order_id;exchange.price=104.;exchange.fail_once('POST','cancelReplace','timeout_after')
    ok,reason=trader._stop_controller.replace(client,trade,101.,trade.quantity)
    assert ok,reason
    assert exchange.orders[old]['status']=='CANCELED'
    calls=[c for c in exchange.calls if c['path']=='/api/v3/order/cancelReplace']
    assert len(calls)==1 and not trader._stop_controller.has_any_uncertain()


def test_futures_stop_timeout_queries_cid_before_emergency(native_factory):
    trader,client,exchange,_=native_factory()
    exchange.fail_once('POST','algoOrder','timeout_after')
    trade=trader.execute_signal(valid_signal())
    assert trade and trade.protection_state=='NATIVE_VERIFIED',trader.get_execution_status()
    assert len(exchange.algos)==1
    assert not any(c['method']=='POST' and c['path'].endswith('/order') and c['params'].get('reduceOnly')=='true' for c in exchange.calls)


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_rejected_stop_closes_only_filled_exposure(native_factory,market):
    trader,client,exchange,_=native_factory('DEMO',market)
    exchange.fail_once('POST','algoOrder' if market=='FUTURES' else 'order','reject')
    if market=='SPOT':
        # Rechazar exclusivamente la petición STOP, no la compra.
        original=exchange._dispatch;marker=[False]
        def dispatch(method,endpoint,params):
            if method=='POST' and endpoint=='order' and params.get('type')=='STOP_LOSS' and not marker[0]:
                marker[0]=True
                from native_transport import Response
                return Response({'code':-2010,'msg':'Fixture stop rejected'},400)
            return original(method,endpoint,params)
        exchange.failures.clear();exchange._dispatch=dispatch
    assert trader.execute_signal(valid_signal(market=market)) is None
    assert not trader.enabled and not trader.open_trades
    assert trader.trade_history[-1].status=='CLOSED_PROTECTION_FAILURE'
    assert not trader._stop_controller.has_any_uncertain()


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_partial_timeout_no_duplicate_and_full_close_reconciles_first(native_factory,market):
    trader,client,exchange,_=native_factory('DEMO',market,amount=30.)
    trade=trader.execute_signal(valid_signal(market=market));assert trade
    exchange.price=104.;exchange.fail_once('POST','order','timeout_after')
    assert not trader._partial_close(trade,104.,'TP1',client)
    assert trade.tp1_close_state=='UNCERTAIN'
    if market=='SPOT':assert trade.protection_state=='NATIVE_PARTIAL_COVERAGE_UNCERTAIN_CLOSE'
    exchange.price=108.
    assert trader._close_trade(trade,108.,'CLOSED_TP3',client),trader.get_execution_status()
    sells=[c for c in exchange.calls if c['method']=='POST' and c['path'].endswith('/order') and c['params']['type']=='MARKET' and c['params']['side']=='SELL']
    assert len(sells)==2 # un parcial + un residual, nunca repetir el parcial
    assert trade.tp1_close_state=='CONFIRMED' and trade.qty_tp1_executed>0


def test_spot_partial_unknown_before_acceptance_keeps_minimum_native_protection(native_factory):
    trader,client,exchange,_=native_factory('DEMO','SPOT',amount=30.)
    trade=trader.execute_signal(valid_signal(market='SPOT'));assert trade
    exchange.price=104.;exchange.fail_once('POST','order','timeout_before')
    assert not trader._partial_close(trade,104.,'TP1',client)
    assert trade.tp1_close_state=='UNCERTAIN' and not trader.enabled
    protected=client.get_order(trade.symbol,trade.sl_order_id)
    assert float(protected['origQty'])==pytest.approx(trade.quantity-trade.qty_tp1)
    assert not trader._close_trade(trade,108.,'CLOSED_TP3',client)
    sells=[c for c in exchange.calls if c['method']=='POST' and c['path'].endswith('/order') and c['params']['type']=='MARKET' and c['params']['side']=='SELL']
    assert len(sells)==1 and trade.qty_tp1_executed==0


def test_small_spot_partial_omitted_without_cancelling_protection(native_factory):
    trader,client,exchange,_=native_factory('DEMO','SPOT')
    trade=trader.execute_signal(valid_signal(market='SPOT'));assert trade
    old=trade.sl_order_id;exchange.price=104.
    assert not trader._partial_close(trade,104.,'TP1',client)
    assert trade.tp1_close_state=='BLOCKED_MINIMUM'
    assert exchange.orders[old]['status']=='NEW' and not any(c['method']=='DELETE' for c in exchange.calls)


def test_spot_stop_fills_during_partial_cancel_no_second_sell(native_factory):
    trader,client,exchange,_=native_factory('DEMO','SPOT',amount=30.)
    trade=trader.execute_signal(valid_signal(market='SPOT'));assert trade
    exchange.price=98.
    assert trader._partial_close(trade,104.,'TP1',client)
    assert not trader.open_trades and trade.qty_final_executed>0
    assert not any(c['method']=='POST' and c['path'].endswith('/order') and c['params']['type']=='MARKET' and c['params']['side']=='SELL' for c in exchange.calls)


def test_cumulative_fills_and_late_fee_correction_idempotent(native_factory):
    trader,client,exchange,_=native_factory()
    trade=trader.execute_signal(valid_signal());assert trade
    target=trade.qty_tp1
    def response(quantity,fee):
        return {'orderId':999,'executedQty':str(quantity),'avgPrice':'104','status':'PARTIALLY_FILLED',
                'fills':[{'qty':str(quantity),'price':'104','commission':str(fee),'commissionAsset':'USDT'}]}
    first=response(.049,.002);second=response(target,.004)
    assert trader._record_position_fill(trade,first,'TP1',target)
    assert trader._record_position_fill(trade,second,'TP1',target)
    ledger=trader._cash_ledger.balance;pnl=trade.pnl_usdt
    assert trader._record_position_fill(trade,second,'TP1',target)
    assert trader._cash_ledger.balance==ledger and trade.pnl_usdt==pnl and trade.qty_tp1_executed==pytest.approx(target)
    final=response(target,.005)
    assert trader._record_position_fill(trade,final,'TP1',target)
    assert trade.pnl_usdt==pytest.approx(pnl-.001)
    after=trader._cash_ledger.balance
    assert trader._record_position_fill(trade,final,'TP1',target) and trader._cash_ledger.balance==after


@pytest.mark.parametrize('asset',['USDC','BUSD','BNB'])
def test_foreign_fee_asset_not_assumed_usdt(asset):
    price,fee=_extract_fill({'executedQty':'1','fills':[{'qty':'1','price':'100','commission':'.1','commissionAsset':asset}]},0)
    assert price==100 and fee is None


@pytest.mark.parametrize('value',['nan','inf','-1','0'])
def test_invalid_executed_quantity_does_not_fabricate_fill(value):
    assert _extract_fill_qty({'executedQty':value,'origQty':'100'})==0


def test_partial_trade_rows_do_not_claim_complete_fees(native_factory):
    trader,client,exchange,_=native_factory()
    order={'symbol':'BTCUSDT','orderId':777,'executedQty':'1','avgPrice':'100'}
    exchange.fills[777]=[{'symbol':'BTCUSDT','orderId':777,'qty':'.5','price':'100','commission':'.01','commissionAsset':'USDT'}]
    enriched=client.enrich_order_fills('BTCUSDT',order)
    assert 'fills' not in enriched


def test_wrong_technical_origin_cannot_submit(native_factory):
    trader,client,exchange,_=native_factory()
    data=valid_signal();data['model_id']='wrong-strategy-id'
    assert trader.execute_signal(data) is None
    assert not any(c['method']=='POST' for c in exchange.calls)


def test_technical_cannot_invent_neural_confirmation(native_factory):
    trader,client,exchange,_=native_factory()
    data=valid_signal();data['neural_confidence']=90.;data['neural_bias']='BULLISH'
    assert trader.execute_signal(data) is None
    assert not any(c['method']=='POST' for c in exchange.calls)


def test_storage_failure_blocks_before_submission(native_factory):
    trader,client,exchange,_=native_factory();trader._storage_error='Fixture disk failure'
    assert trader.execute_signal(valid_signal()) is None and not exchange.calls


def test_real_license_guard_blocks_before_submission(native_factory):
    trader,client,exchange,_=native_factory('REAL');trader._license_mgr=SimpleNamespace(can_real_trading=lambda:False)
    assert trader.execute_signal(valid_signal()) is None and not exchange.calls


def test_unknown_entry_absent_from_exchange_not_resent(native_factory):
    trader,client,exchange,_=native_factory();exchange.fail_once('POST','order','timeout_before')
    assert trader.execute_signal(valid_signal()) is None
    trader._monitor_pending_snipers();trader._monitor_pending_snipers()
    assert len(trader._pending_snipers)==1 and not trader.open_trades
    assert len([c for c in exchange.calls if c['method']=='POST' and c['path'].endswith('/order')])==1


def test_foreign_error_does_not_turn_an_unanswered_order_into_a_rejection(native_factory,monkeypatch):
    """El escáner comparte cliente: su error 400 no demuestra que Binance rechazara la orden."""
    import threading
    trader,client,exchange,_=native_factory();exchange.fail_once('POST','order','timeout_before')
    original=client.place_market_order
    def scanner_error():client._set_last_error('binance_http','Invalid symbol.',status=400,code=-1121,path='/ticker/price')
    def place(*args,**kwargs):
        response=original(*args,**kwargs)
        scanner=threading.Thread(target=scanner_error);scanner.start();scanner.join()
        return response
    monkeypatch.setattr(client,'place_market_order',place)
    assert trader.execute_signal(valid_signal()) is None
    assert [row['state'] for row in trader._pending_snipers.values()]==['UNCERTAIN']


def test_mode_change_blocked_by_uncertain_stop_journal(native_factory):
    trader,client,exchange,_=native_factory();trade=trader.execute_signal(valid_signal());assert trade
    trader.open_trades.clear();trader._stop_controller.mark_flat_cleanup(trade,{trade.sl_order_id})
    with pytest.raises(RuntimeError):trader.set_mode('REAL')
    assert trader.trading_mode=='DEMO'


@pytest.mark.parametrize('field',['close_state','tp1_close_state','tp2_close_state'])
def test_restart_restores_in_progress_as_uncertain(native_factory,field):
    trader,client,exchange,_=native_factory();trade=trader.execute_signal(valid_signal());assert trade
    setattr(trade,field,'IN_PROGRESS');trader._save_trades();trader.open_trades.clear();trader._load_trades()
    assert getattr(next(iter(trader.open_trades.values())),field)=='UNCERTAIN'


def test_environment_key_never_mixed_with_db_secret(monkeypatch):
    monkeypatch.setenv('BINANCE_DEMO_API_KEY','environment-key-only')
    pair=resolve_credentials(DEFAULT_CONFIG,{'binance_demo_api_key':'db-key','binance_demo_api_secret':'db-secret'})
    assert pair==('environment-key-only','')


def test_demo_never_falls_back_to_real_credentials(monkeypatch):
    monkeypatch.setenv('BINANCE_API_KEY','real-env-key');monkeypatch.setenv('BINANCE_API_SECRET','real-env-secret')
    assert resolve_credentials(DEFAULT_CONFIG,{})==('','')


# --- Órdenes que nunca llegaron a Binance: se resuelven solas, sin reenviar a ciegas ---

def _advance(monkeypatch,seconds):
    import time
    now=time.time;monkeypatch.setattr(time,'time',lambda:now()+seconds)


def _market_orders(exchange,side):
    return [c for c in exchange.calls if c['method']=='POST' and c['path'].endswith('/order') and c['params']['type']=='MARKET' and c['params']['side']==side]


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_entry_that_never_arrived_is_released_after_the_wait(native_factory,monkeypatch,market):
    trader,client,exchange,_=native_factory('DEMO',market);exchange.fail_once('POST','order','timeout_before')
    assert trader.execute_signal(valid_signal(market=market)) is None
    with monkeypatch.context() as early:
        _advance(early,110);trader._monitor_pending_snipers()
        assert [r['state'] for r in trader._pending_snipers.values()]==['UNCERTAIN']
    with monkeypatch.context() as late:
        _advance(late,125);trader._monitor_pending_snipers()
        assert not trader._pending_snipers and json.loads(Path(trader._pending_file).read_text(encoding='utf-8'))['entries']=={}
    assert len(_market_orders(exchange,'BUY'))==1 and not trader.open_trades # liberada, no reenviada
    assert trader.execute_signal(valid_signal(market=market)),trader.get_execution_status()


@pytest.mark.parametrize('answer',['sin red','otro error','posición abierta'])
def test_entry_is_kept_while_its_absence_is_not_proven(native_factory,monkeypatch,answer):
    from native_transport import Response
    trader,client,exchange,_=native_factory();exchange.fail_once('POST','order','timeout_before')
    assert trader.execute_signal(valid_signal()) is None
    original=exchange._dispatch
    def dispatch(method,endpoint,params):
        if endpoint=='order' and method=='GET':
            if answer=='sin red':raise requests.exceptions.ConnectionError('fixture')
            if answer=='otro error':return Response({'code':-2015,'msg':'Invalid API-key, IP, or permissions'},401)
        return original(method,endpoint,params)
    exchange._dispatch=dispatch
    if answer=='posición abierta':exchange.positions['BTCUSDT','BOTH']=(.1,100.)
    _advance(monkeypatch,3600);trader._monitor_pending_snipers()
    assert [r['state'] for r in trader._pending_snipers.values()]==['UNCERTAIN']


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_close_that_never_arrived_is_decided_again(native_factory,monkeypatch,market):
    trader,client,exchange,_=native_factory('DEMO',market,amount=30.)
    trade=trader.execute_signal(valid_signal(market=market));assert trade
    exchange.price=104.;exchange.fail_once('POST','order','timeout_before')
    assert not trader._close_trade(trade,104.,'CLOSED_TP3',client) and trade.close_state=='UNCERTAIN'
    _advance(monkeypatch,125)
    assert not trader._close_trade(trade,104.,'CLOSED_TP3',client)
    assert trade.close_state=='READY' and len(_market_orders(exchange,'SELL'))==1
    stop=client.get_algo_order(trade.symbol,trade.sl_order_id) if market=='FUTURES' else client.get_order(trade.symbol,trade.sl_order_id)
    assert (stop.get('algoStatus') or stop['status'])=='NEW' # la posición vuelve a estar protegida
    if market=='SPOT':assert float(stop['origQty'])==pytest.approx(trade.quantity)
    assert trader._close_trade(trade,104.,'CLOSED_TP3',client),trader.get_execution_status()
    assert len(_market_orders(exchange,'SELL'))==2 and not trader.open_trades and not trader.accounting_uncertain


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_partial_that_never_arrived_is_decided_again(native_factory,monkeypatch,market):
    trader,client,exchange,_=native_factory('DEMO',market,amount=30.)
    trade=trader.execute_signal(valid_signal(market=market));assert trade
    exchange.price=104.;exchange.fail_once('POST','order','timeout_before')
    assert not trader._partial_close(trade,104.,'TP1',client) and trade.tp1_close_state=='UNCERTAIN'
    _advance(monkeypatch,125)
    assert not trader._partial_close(trade,104.,'TP1',client) and trade.tp1_close_state=='READY'
    if market=='SPOT':assert float(client.get_order(trade.symbol,trade.sl_order_id)['origQty'])==pytest.approx(trade.quantity)
    assert trader._partial_close(trade,104.,'TP1',client),trader.get_execution_status()
    assert trade.tp1_hit and trade.qty_tp1_executed==pytest.approx(trade.qty_tp1)


def test_second_partial_attempt_is_tracked_by_its_own_order(native_factory):
    """El ID del intento anterior no puede ocultar un segundo envío ejecutado sin respuesta."""
    trader,client,exchange,_=native_factory(amount=60.)
    trade=trader.execute_signal(valid_signal());assert trade
    fill=exchange._fill
    def half_then_expired(order,quantity=None):
        exchange._fill=fill;fill(order,round(float(order['origQty'])/2,3));order['status']='EXPIRED'
    exchange.price=104.;exchange._fill=half_then_expired
    assert not trader._partial_close(trade,104.,'TP1',client) and trade.tp1_close_state=='READY' and trade.qty_tp1_executed>0
    exchange.fail_once('POST','order','timeout_after')
    assert not trader._partial_close(trade,104.,'TP1',client) and trade.tp1_close_state=='UNCERTAIN'
    assert trader._partial_close(trade,104.,'TP1',client),trader.get_execution_status()
    assert len(_market_orders(exchange,'SELL'))==2 and trade.qty_tp1_executed==pytest.approx(trade.qty_tp1)


@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_stop_that_never_arrived_can_be_requested_again(native_factory,monkeypatch,market):
    trader,client,exchange,_=native_factory('DEMO',market,amount=30.)
    trade=trader.execute_signal(valid_signal(market=market));assert trade
    old,qty,controller=trade.sl_order_id,trade.quantity,trader._stop_controller
    exchange.price=104.;exchange.fail_once('POST','algoOrder' if market=='FUTURES' else 'cancelReplace','timeout_before')
    assert not controller.replace(client,trade,101.,qty)[0]
    assert not controller.replace(client,trade,101.,qty)[0] and trade.sl_order_id==old
    _advance(monkeypatch,125)
    assert not controller.replace(client,trade,101.,qty)[0] # solo reconoce que no llegó
    ok,why=controller.replace(client,trade,101.,qty)
    assert ok,why
    active=[o for o in (exchange.algos if market=='FUTURES' else exchange.orders).values() if o.get('algoStatus',o.get('status'))=='NEW']
    assert len(active)==1 and trade.sl_order_id!=old and trade.exchange_stop_price==101.


def test_stop_that_never_arrived_does_not_block_keys_after_closing(native_factory,monkeypatch):
    """Sin posición ni orden, el registro del stop dejaba bloqueado para siempre el cambio de claves."""
    trader,client,exchange,_=native_factory()
    exchange.fail_once('POST','algoOrder','timeout_before')
    assert trader.execute_signal(valid_signal()) is None and not trader.open_trades
    controller,clients=trader._stop_controller,{'FUTURES':client}
    controller.cleanup_flat(clients,set());assert controller.has_any_uncertain()
    _advance(monkeypatch,125)
    controller.cleanup_flat(clients,set());assert not controller.has_any_uncertain()


def test_flat_cleanup_accepts_a_stop_binance_no_longer_returns(native_factory,monkeypatch):
    """Las canceladas sin fills desaparecen a los 3 días. El registro no tiene hora, como los antiguos."""
    trader,client,exchange,_=native_factory();trade=trader.execute_signal(valid_signal());assert trade
    controller,clients=trader._stop_controller,{'FUTURES':client}
    exchange.positions.clear();exchange.algos.clear();controller._records.clear()
    controller.mark_flat_cleanup(trade,{trade.sl_order_id});assert 'updated' not in controller._records[trade.id]
    controller.cleanup_flat(clients,set());assert controller.has_any_uncertain()
    _advance(monkeypatch,125)
    controller.cleanup_flat(clients,set());assert not controller.has_any_uncertain()


def test_uncertain_close_from_a_previous_version_starts_its_wait_on_load(native_factory):
    import time
    trader,client,exchange,_=native_factory();trade=trader.execute_signal(valid_signal());assert trade
    trade.close_state='UNCERTAIN';trader._save_trades()
    path=Path(trader._trades_file);data=json.loads(path.read_text(encoding='utf-8'))
    for field in ('close_state_at','tp1_close_state_at','tp2_close_state_at'):del data['open'][0][field]
    path.write_text(json.dumps(data),encoding='utf-8');trader.open_trades.clear();trader._load_trades()
    restored=next(iter(trader.open_trades.values()))
    assert restored.close_state=='UNCERTAIN' and abs(restored.close_state_at-time.time())<30 and restored.tp1_close_state_at==0

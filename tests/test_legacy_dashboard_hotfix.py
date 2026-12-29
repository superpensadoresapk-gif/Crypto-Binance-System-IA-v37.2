"""Regression of user's /events traceback and four 404s. No real accounts/network."""
import asyncio
from copy import deepcopy
import json
import time
from types import SimpleNamespace
import pytest


class DisconnectAfter:
    def __init__(self,count):self.count=count;self.calls=0
    async def is_disconnected(self):
        self.calls+=1
        return self.calls>self.count


def endpoint(main,path):
    return next(route.endpoint for route in main.app.routes if getattr(route,'path',None)==path)


def test_legacy_status_initializes_without_account_attribute(api):
    http,main,headers,data=api
    response=http.get('/api/estado')
    assert response.status_code==200,response.text
    payload=response.json()
    assert not payload['conectado'] and payload['balance'] is None
    assert payload['win_rate'] is None and payload['status_available']


@pytest.mark.parametrize('mode',['DEMO','REAL'])
@pytest.mark.parametrize('market',['FUTURES','SPOT'])
def test_native_snapshot_property_is_initialized_and_read_only(mode,market):
    from binance_client import BinanceClient
    client=BinanceClient(api_key='fixture-key',api_secret='fixture-secret',trading_mode=mode,market_type=market)
    assert client.account_verified_at==0 and client.account_can_trade is None
    assert client.account_snapshot_verified is False


def test_signed_order_query_does_not_prove_account(native_factory):
    trader,client,exchange,path=native_factory()
    assert client.get_open_orders()==[] and client.last_signed_success>0
    assert not client.account_snapshot_verified
    assert client.get_account() and client.account_snapshot_verified
    assert all(c['method']=='GET' for c in exchange.calls)


@pytest.mark.parametrize('age',[91.,-5.,float('nan'),float('inf')])
def test_account_snapshot_not_fresh_for_bad_or_old_clock(native_factory,age):
    trader,client,exchange,path=native_factory()
    assert client.get_account() and client.account_snapshot_verified
    client._account_snapshot_record=(time.time()-age,client._account_credential_fingerprint())
    assert client.account_snapshot_verified is False


@pytest.mark.parametrize('field,value',[('api_key','other-fixture-key'),('api_secret','other-fixture-secret'),
                                        ('trading_mode','REAL'),('market_type','SPOT')])
def test_snapshot_does_not_follow_changed_credentials_or_destination(native_factory,field,value):
    trader,client,exchange,path=native_factory()
    assert client.get_account() and client.account_snapshot_verified
    setattr(client,field,value)
    assert client.account_snapshot_verified is False


@pytest.mark.parametrize('account',[None,{}, {'canTrade':True}, {'canTrade':'true','assets':[]}])
def test_account_failure_or_malformed_payload_invalidates_snapshot(native_factory,monkeypatch,account):
    trader,client,exchange,path=native_factory()
    assert client.get_account() and client.account_snapshot_verified
    monkeypatch.setattr(client,'_request',lambda *args,**kwargs:account)
    client.get_account()
    assert not client.account_snapshot_verified and client.account_verified_at==0


def test_authentication_is_not_trade_permission(native_factory):
    trader,client,exchange,path=native_factory()
    exchange.can_trade=False
    assert client.get_account() and client.account_snapshot_verified
    assert client.account_can_trade is False


def test_old_adapter_absent_attribute_is_safe_and_any_signed_get_insufficient():
    from dashboard_api import _cached_account_verified
    client=SimpleNamespace(api_key='fixture-key',api_secret='fixture-secret',trading_mode='DEMO',last_signed_success=time.time())
    assert not _cached_account_verified(client,'DEMO')
    client.account_verified_at=time.time();client.account_can_trade=True
    assert _cached_account_verified(client,'DEMO')
    assert not _cached_account_verified(client,'REAL')
    client.account_verified_at=time.time()-100
    assert not _cached_account_verified(client,'DEMO')
    assert not _cached_account_verified(None,'DEMO')


def test_actual_sse_route_yields_first_json_with_old_adapter_and_closes(api):
    http,main,headers,data=api
    main._dashboard_state['futures_client']=SimpleNamespace(api_key='fixture-key',api_secret='fixture-secret',trading_mode='DEMO')
    async def read_frame():
        response=await endpoint(main,'/events')(DisconnectAfter(1))
        assert response.headers['content-type'].startswith('text/event-stream')
        assert 'no-cache' in response.headers['cache-control'] and response.headers['x-accel-buffering']=='no'
        try:return await asyncio.wait_for(anext(response.body_iterator),2.)
        finally:await response.body_iterator.aclose()
    frame=asyncio.run(read_frame())
    assert frame.startswith('data: ') and frame.endswith('\n\n')
    payload=json.loads(frame[6:])
    assert payload['status_available'] and not payload['conectado'] and payload['balance'] is None


def test_sse_multiple_frames_recover_failure_without_echoing_exception(caplog):
    from dashboard_api import _legacy_event_stream
    counter=[0]
    def sample():
        counter[0]+=1
        if counter[0]==1:raise RuntimeError('DO_NOT_ECHO_FAKE_PRIVATE_CONTENT')
        return {'conectado':False,'status_available':True,'sample':counter[0],'balance':None}
    async def read_frames():
        return [json.loads(frame[6:]) async for frame in _legacy_event_stream(DisconnectAfter(3),sample,interval=0.)]
    frames=asyncio.run(read_frames())
    assert len(frames)==3 and frames[0]['status_error']=='STATUS_UNAVAILABLE'
    assert frames[1]['sample']==2 and frames[2]['sample']==3
    assert 'DO_NOT_ECHO_FAKE_PRIVATE_CONTENT' not in json.dumps(frames)+caplog.text


def test_sse_nonfinite_sample_returns_diagnostic_then_recovers():
    from dashboard_api import _legacy_event_stream
    values=iter([{'balance':float('nan')},{'balance':None,'status_available':True}])
    async def read_frames():
        return [json.loads(frame[6:]) async for frame in _legacy_event_stream(DisconnectAfter(2),lambda:next(values),interval=0.)]
    frames=asyncio.run(read_frames())
    assert frames[0]['status_error']=='STATUS_UNAVAILABLE' and frames[1]['status_available']


def test_sse_propagates_cancellation():
    from dashboard_api import _legacy_event_stream
    def cancelled():raise asyncio.CancelledError()
    async def read():
        stream=_legacy_event_stream(DisconnectAfter(1),cancelled,interval=0.)
        try:
            with pytest.raises(asyncio.CancelledError):await anext(stream)
        finally:await stream.aclose()
    asyncio.run(read())


def test_full_asgi_sse_commits_real_body_and_disconnects(api):
    http,main,headers,data=api
    async def run_request():
        disconnected=asyncio.Event();messages=[];first=[True]
        async def receive():
            if first[0]:first[0]=False;return {'type':'http.request','body':b'','more_body':False}
            await disconnected.wait()
            return {'type':'http.disconnect'}
        async def send(message):
            messages.append(message)
            if message['type']=='http.response.body' and b'data: ' in message.get('body',b''):disconnected.set()
        scope={'type':'http','asgi':{'version':'3.0','spec_version':'2.3'},'http_version':'1.1','method':'GET',
               'scheme':'http','path':'/events','raw_path':b'/events','query_string':b'','headers':[],
               'client':('127.0.0.1',55005),'server':('testserver',80),'root_path':''}
        await asyncio.wait_for(main.app(scope,receive,send),5.)
        return messages
    messages=asyncio.run(run_request())
    assert next(m for m in messages if m['type']=='http.response.start')['status']==200
    body=b''.join(m.get('body',b'') for m in messages if m['type']=='http.response.body').decode()
    assert 'data: ' in body
    payload=json.loads(body.split('data: ',1)[1].split('\n\n',1)[0])
    assert payload['status_available'] and not payload['conectado']


@pytest.mark.parametrize('path,field',[('/api/pares-broker','pares'),('/api/rendimiento-par','rendimiento'),
                                     ('/api/estadisticas-ia','estadisticas'),('/api/filtros-stats','filtros')])
def test_four_legacy_read_only_routes_exist_without_network(api,path,field):
    http,main,headers,data=api
    cfg=deepcopy(main.bot_config);enabled=main.auto_trader.enabled
    response=http.get(path)
    assert response.status_code==200,response.text
    payload=response.json();assert payload['ok'] and payload['read_only'] and field in payload
    assert main.bot_config==cfg and main.auto_trader.enabled==enabled and not main.auto_trader.open_trades
    assert main.auto_trader.futures_client.last_signed_success==0


def test_pair_performance_excludes_unknown_pnl_and_keeps_market(api,native_factory):
    http,main,headers,data=api
    from conftest import valid_signal
    trader,client,exchange,path=native_factory('DEMO','SPOT',amount=30.)
    trade=trader.execute_signal(valid_signal(market='SPOT'));assert trade
    exchange.price=108.;assert trader._close_trade(trade,108.,'CLOSED_TP3',client)
    assert trade.pnl_accounting_status=='VERIFIED'
    unknown=deepcopy(trade);unknown.id='BTCUSDT_unknown_fixture';unknown.pnl_accounting_status='UNKNOWN';unknown.pnl_usdt=99999.
    trader.trade_history.append(unknown);main._dashboard_state['auto_trader']=trader
    count=len(exchange.calls)
    result=http.get('/api/rendimiento-par?par=BTCUSDT').json()
    row=result['rendimiento'][0]
    assert row['market_type']=='SPOT' and row['verificados']==1 and row['desconocidos']==1
    assert row['pnl_usdt']==round(trade.pnl_usdt,4) and row['win_rate']==100
    assert len(exchange.calls)==count


def test_filters_route_uses_actual_diagnostics(api):
    http,main,headers,data=api
    main.engine.diagnostics.record('BTCUSDT','FUTURES','TEST_VOLUME_REJECTION','Fixture only')
    payload=http.get('/api/filtros-stats').json()
    assert payload['filtros']['TEST_VOLUME_REJECTION']==1
    assert payload['source']=='ENGINE_DIAGNOSTICS'


def test_legacy_neural_metrics_do_not_claim_win_probability(api):
    http,main,headers,data=api
    payload=http.get('/api/estadisticas-ia').json()
    assert payload['ready'] and not payload['entry_eligible'] and payload['input_size']==47
    assert not payload['confidence_is_win_probability']


def test_readonly_local_checker_uses_get_and_does_not_print_account_data(monkeypatch,capsys):
    import importlib.util
    from pathlib import Path
    path=Path(__file__).resolve().parents[1]/'tools/check_dashboard.py'
    spec=importlib.util.spec_from_file_location('local_dashboard_check',path)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    calls=[]
    class Response:
        status_code=200
        headers={'Content-Type':'text/event-stream'}
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def json(self):return {'ok':True,'balance':12345.,'version':'38.2.1-binance-native'}
        def iter_lines(self,**kwargs):
            yield 'data: '+json.dumps({'status_available':True,'conectado':False,'balance':12345.,'secret':'FAKE_NOT_TO_PRINT'})
            yield ''
    class Session:
        trust_env=True
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def get(self,url,**kwargs):
            assert self.trust_env is False and kwargs['allow_redirects'] is False
            calls.append(url);return Response()
    monkeypatch.setattr(module.requests,'Session',Session)
    assert module.main([])==0
    output=capsys.readouterr().out;report=json.loads(output)
    assert report['ok'] and report['sse']['json_frame_valid']
    assert report['orders_sent']==0 and not report['binance_called']
    assert len(calls)==8 and all(url.startswith('http://127.0.0.1:5000/') for url in calls)
    assert '12345' not in output and 'FAKE_NOT_TO_PRINT' not in output
    with pytest.raises(SystemExit):module.main(['--url','https://api.binance.com'])

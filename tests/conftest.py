"""Tests aislados: sin claves del entorno, red ni background externo."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
import atexit
import os
import shutil
import socket
import sys
import tempfile
import pytest
import requests

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
# Los módulos fijan su carpeta al importarse: una copia evita que las pruebas escriban en Datos.
_SANDBOX=tempfile.mkdtemp(prefix='bot_tests_')
atexit.register(shutil.rmtree,_SANDBOX,True)
shutil.copytree(ROOT/'Datos',_SANDBOX,dirs_exist_ok=True)
os.environ.update({'CRYPTO_BOT_DATA_DIR':_SANDBOX,'CRYPTO_BOT_BACKGROUND_ENABLED':'0','OMP_NUM_THREADS':'1','OPENBLAS_NUM_THREADS':'1'})


def denied(*args,**kwargs):raise RuntimeError('NETWORK_BLOCKED_NATIVE_VERIFICATION')


@pytest.fixture(autouse=True)
def isolated_transport(monkeypatch):
    for name in list(os.environ):
        if name.startswith(('BINANCE_','OPENAI_','DEMO_BINANCE_','TESTNET_BINANCE_')):monkeypatch.delenv(name,raising=False)
    monkeypatch.setenv('CRYPTO_BOT_BACKGROUND_ENABLED','0')
    monkeypatch.setattr(requests.sessions.Session,'request',denied)
    monkeypatch.setattr(socket,'create_connection',denied)
    original=socket.socket.connect
    def connect(sock,address):
        if sock.family in (socket.AF_INET,socket.AF_INET6):return denied()
        return original(sock,address)
    monkeypatch.setattr(socket.socket,'connect',connect)


def valid_signal(market='FUTURES',side='BUY',price=100.,symbol='BTCUSDT'):
    now=datetime.now(timezone.utc).replace(microsecond=0);sign=1 if side=='BUY' else -1
    bias='BULLISH' if side=='BUY' else 'BEARISH'
    return {'symbol':symbol,'direction':side,'strength':'CONFIRMADA','market_type':market,'entry_price':price,
      'stop_loss':price*(1-sign*.008),'tp1':price*(1+sign*.03),'tp2':price*(1+sign*.05),'take_profit':price*(1+sign*.07),
      'risk_reward':3.75,'combined_score':95.,'technical_confidence':90.,'alignment_score':90.,'neural_confidence':0.,
      'neural_bias':'NEUTRAL','volume_ratio':1.4,'analysis_mode':'TECHNICAL','model_id':'TECHNICAL_V1',
      'signal_id':market+':'+symbol+':'+side+':fixture','source_interval':'5m','mtf_validated':True,
      'bar_close_time':now.isoformat(),'bar_open_time':(now-timedelta(minutes=5)).isoformat(),
      'tf_15m_closed_at':(now-timedelta(minutes=5)).isoformat(),'tf_1h_closed_at':(now-timedelta(minutes=15)).isoformat(),
      'tf_5m_bias':bias,'tf_15m_bias':bias,'tf_1h_bias':bias,'tf_5m_score':90,'tf_15m_score':90,'tf_1h_score':90,
      'execution_mode':'SCALPER','sniper_limit_price':0.,'timestamp':now.isoformat(),'conditions':['TEST_ONLY']}


@pytest.fixture
def fixed_clock(monkeypatch):
    """Reloj que empieza siempre a las 12:16: el agrupado 15m/1h de las velas depende del minuto."""
    import time
    real_time,real_datetime=time.time,datetime
    offset=datetime(2026,12,29,12,16,tzinfo=timezone.utc).timestamp()-real_time()
    class AnyDatetime(type):
        def __instancecheck__(cls,value):return isinstance(value,real_datetime)
    class Clock(real_datetime,metaclass=AnyDatetime):
        @classmethod
        def now(cls,tz=None):return cls.fromtimestamp(real_time()+offset,tz)
    monkeypatch.setattr(time,'time',lambda:real_time()+offset)
    for module in list(sys.modules.values()):
        if getattr(module,'datetime',None) is real_datetime and str(getattr(module,'__file__','') or '').startswith(str(ROOT)):
            monkeypatch.setattr(module,'datetime',Clock)


@pytest.fixture
def native_factory(tmp_path,monkeypatch):
    import auto_trader as at
    from binance_client import BinanceClient
    from runtime_config import normalize_config
    from native_transport import NativeTransport
    counter=[0]
    def create(mode='DEMO',market='FUTURES',hedge=False,enabled=True,amount=10.):
        path=tmp_path/('case_'+str(counter[0]));counter[0]+=1;path.mkdir()
        monkeypatch.setenv('CRYPTO_BOT_DATA_DIR',str(path));monkeypatch.setenv('CRYPTO_BOT_TRADING_MODE',mode)
        monkeypatch.setenv('CRYPTO_BOT_EXECUTION_BACKEND','EXCHANGE');monkeypatch.setenv('PRICE_CACHE_TTL_SEC','0');monkeypatch.setenv('KLINE_CACHE_TTL_SEC','0')
        # REAL solo dentro de transporte falso. Socket y requests global permanecen bloqueados.
        monkeypatch.setenv('BINANCE_REAL_TRADING_ENABLED','1')
        monkeypatch.setattr(at,'_DATA_DIR',str(path))
        transport=NativeTransport(mode,market,hedge)
        client=BinanceClient(api_key='fixture-key',api_secret='fixture-secret',market_type=market,trading_mode=mode)
        client.session.request=transport.request
        args={'futures_client' if market=='FUTURES' else 'spot_client':client}
        trader=at.AutoTrader(**args,enabled=enabled,trading_mode=mode,usdt_per_trade=amount,leverage=3,max_concurrent=3,use_trailing=True)
        config=normalize_config({'trading_mode':mode,'signal_analysis_mode':'TECHNICAL','auto_trading':enabled,'leverage':3})
        trader.apply_quality_config(config)
        trader._engine_ref=SimpleNamespace(ALLOW_TECHNICAL=True,strategy_id='TECHNICAL_V1',
               neural=SimpleNamespace(ready=False,entry_eligible=False,model_id='degraded'))
        return trader,client,transport,path
    return create


@pytest.fixture
def api(tmp_path,monkeypatch):
    import shutil
    data=tmp_path/'api_data';shutil.copytree(ROOT/'Datos',data)
    monkeypatch.setenv('CRYPTO_BOT_DATA_DIR',str(data));monkeypatch.setenv('CRYPTO_BOT_BACKGROUND_ENABLED','0')
    monkeypatch.setenv('CRYPTO_BOT_EXPORT_DESKTOP','0');monkeypatch.setenv('BOT_ADMIN_PASSWORD','Only_for_offline_tests_2026')
    monkeypatch.setenv('SESSION_SECRET','qa-only-session-secret-never-for-production')
    monkeypatch.setenv('ADMIN_JWT_SECRET','qa-only-admin-jwt-never-for-production')
    import server.database as database,auto_trader,trading_engine
    monkeypatch.setattr(database,'DB_PATH',str(data/'licencias.db'))
    monkeypatch.setattr(auto_trader,'_DATA_DIR',str(data))
    monkeypatch.setattr(trading_engine,'_engine_instance',None)
    sys.modules.pop('main',None)
    import main
    from fastapi.testclient import TestClient
    from server.auth import create_admin_token
    with TestClient(main.app) as client:
        yield client,main,{'Authorization':'Bearer '+create_admin_token('admin')},data

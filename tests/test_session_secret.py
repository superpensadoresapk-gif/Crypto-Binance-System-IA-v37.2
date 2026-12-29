"""Claves API: guardar, cargar tras reiniciar y recuperarse de una clave de cifrado perdida."""
import json
import os
import shutil
import sqlite3
import sys
import threading
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
import pytest

ROOT=Path(__file__).resolve().parents[1]
PASSWORD='Only_for_offline_tests_2026'
KEYS={'binance_demo_api_key':'fixture-demo-key','binance_demo_api_secret':'fixture-demo-secret'}


@pytest.fixture
def install(tmp_path,monkeypatch):
    """Instalación nueva sin SESSION_SECRET. boot() equivale a abrir el programa."""
    import server.database as database,auto_trader,trading_engine
    data=tmp_path/'Datos';shutil.copytree(ROOT/'Datos',data)
    monkeypatch.setenv('CRYPTO_BOT_DATA_DIR',str(data));monkeypatch.setenv('BOT_ADMIN_PASSWORD',PASSWORD)
    monkeypatch.setenv('ADMIN_JWT_SECRET','qa-only-admin-jwt-never-for-production')
    monkeypatch.setattr(database,'DB_PATH',str(data/'licencias.db'));monkeypatch.setattr(auto_trader,'_DATA_DIR',str(data))
    for name in ('TELEGRAM_BOT_TOKEN','TELEGRAM_CHAT_ID','SESSION_SECRET','OPENAI_API_KEY'):
        monkeypatch.setenv(name,'');monkeypatch.delenv(name)

    @contextmanager
    def boot(secret=None):
        from fastapi.testclient import TestClient
        from server.auth import create_admin_token
        os.environ.pop('SESSION_SECRET',None)
        if secret is not None:os.environ['SESSION_SECRET']=secret
        monkeypatch.setattr(trading_engine,'_engine_instance',None);sys.modules.pop('main',None)
        import main
        with TestClient(main.app) as client:
            client.headers['Authorization']='Bearer '+create_admin_token('admin')
            yield client,main
    return SimpleNamespace(boot=boot,data=data,key_file=data/'.session_secret.key')


def save(client,**values):
    return client.post('/api/settings/api-keys',json=values)


@pytest.mark.parametrize('secret',[None,'','   '],ids=['ausente','vacio_como_env_example','espacios'])
def test_save_without_session_secret_and_reload_after_restart(install,secret):
    with install.boot(secret) as (client,main):
        assert client.post('/api/settings/login',json={'username':'admin','password':PASSWORD}).status_code==200
        reply=save(client,**KEYS)
        assert reply.status_code==200,reply.text
        assert main.futures_client is not main.auto_trader.futures_client
        assert main.auto_trader.futures_client.api_key=='fixture-demo-key'
    stored=b''.join(p.read_bytes() for p in install.data.glob('licencias.db*'))
    assert b'fixture-demo-key' not in stored and b'fixture-demo-secret' not in stored
    assert len(install.key_file.read_text().strip())==64
    if os.name!='nt':assert install.key_file.stat().st_mode&0o777==0o600
    with install.boot(secret) as (client,main):
        for native in (main.spot_client,main.futures_client,main.auto_trader.futures_client):
            assert (native.api_key,native.api_secret)==('fixture-demo-key','fixture-demo-secret')
        demo=client.get('/api/settings/status').json()['demo']
        assert demo['api_key_set'] and demo['api_secret_set'] and not demo['unreadable']


def test_real_and_demo_keys_are_stored_and_activated_separately(install):
    with install.boot() as (client,main):
        assert save(client,**KEYS).status_code==200
        assert save(client,binance_api_key='fixture-real-key',binance_api_secret='fixture-real-secret').status_code==200
        assert main.auto_trader.futures_client.api_key=='fixture-demo-key'
        reply=client.post('/api/mode',json={'mode':'REAL'}).json()
        assert reply['ok'] and 'REAL' in reply['message'] and not main.auto_trader.enabled
        assert main.auto_trader.futures_client.api_key=='fixture-real-key'
        assert client.get('/api/settings/status').json()['trading_mode']=='REAL'
    with install.boot() as (client,main):
        assert main.futures_client.trading_mode=='REAL' and main.futures_client.api_key=='fixture-real-key'


def test_existing_env_secret_keeps_working_without_creating_a_file(install):
    with install.boot('clave-propia-del-usuario') as (client,main):
        assert save(client,**KEYS).status_code==200
    assert not install.key_file.exists()
    with install.boot('clave-propia-del-usuario') as (client,main):
        assert main.futures_client.api_key=='fixture-demo-key'


def test_adding_env_secret_later_does_not_lock_out_existing_data(install):
    with install.boot() as (client,main):assert save(client,**KEYS).status_code==200
    with install.boot('otra-clave-puesta-despues') as (client,main):
        assert main.futures_client.api_key=='fixture-demo-key'


def test_lost_key_stops_startup_without_overwriting_and_can_be_reset(install):
    from session_secret import UnreadableConfigError,reset_unreadable
    with install.boot() as (client,main):assert save(client,**KEYS).status_code==200
    install.key_file.unlink();encrypted=(install.data/'bot_config.json.enc').read_bytes()
    with pytest.raises(UnreadableConfigError,match='reset_secrets'):
        with install.boot():pass
    assert not install.key_file.exists() and (install.data/'bot_config.json.enc').read_bytes()==encrypted
    os.environ.pop('SESSION_SECRET',None)
    result=reset_unreadable(install.data)
    assert set(result['cleared_fields'])==set(KEYS)
    assert Path(result['config_backup']).read_bytes()==encrypted and Path(result['database_backup']).is_file()
    with install.boot() as (client,main):
        assert client.post('/api/settings/login',json={'username':'admin','password':PASSWORD}).status_code==200
        assert not main.auto_trader.enabled and main.auto_trader.trading_mode=='DEMO'
        assert save(client,**KEYS).status_code==200


def test_reset_is_a_no_op_when_everything_is_readable(install):
    from session_secret import reset_unreadable
    with install.boot() as (client,main):assert save(client,**KEYS).status_code==200
    names=lambda:sorted(p.name for p in install.data.iterdir() if not p.name.endswith(('-wal','-shm')))  # auxiliares de SQLite
    before=names()
    os.environ.pop('SESSION_SECRET',None)
    assert reset_unreadable(install.data)=={'config_backup':'','database_backup':'','cleared_fields':[]}
    assert names()==before
    with install.boot() as (client,main):assert main.futures_client.api_key=='fixture-demo-key'


def test_unreadable_keys_do_not_block_startup_and_can_be_entered_again(install):
    with install.boot('clave-antigua') as (client,main):
        assert save(client,**KEYS,telegram_token='123:ABC',telegram_chat='42').status_code==200
    (install.data/'bot_config.json.enc').unlink()
    with install.boot() as (client,main):
        assert main.futures_client.api_key==''
        status=client.get('/api/settings/status')
        assert status.status_code==200
        payload=status.json()
        assert payload['demo']['unreadable'] and 'Vuelve a introducirlas' in payload['demo']['warning']
        assert payload['telegram']['unreadable'] and not payload['real']['unreadable']
        system=client.get('/api/status').json()['system']
        assert not system['secret_storage_ready'] and not system['execution_ready']
        assert save(client,**KEYS).status_code==200
        assert not client.get('/api/settings/status').json()['demo']['unreadable']
    with install.boot() as (client,main):assert main.futures_client.api_key=='fixture-demo-key'


@pytest.mark.parametrize('values',[{'binance_demo_api_key':'solo-key'},{'binance_api_secret':'solo-secret'},
                                   {'binance_demo_api_key':'key','binance_demo_api_secret':'  '}])
def test_incomplete_pair_is_rejected_and_keeps_previous_keys(install,values):
    with install.boot() as (client,main):
        assert save(client,**KEYS).status_code==200
        reply=save(client,**values)
        assert reply.status_code==400 and 'juntas' in reply.json()['detail']
        assert main.auto_trader.futures_client.api_key=='fixture-demo-key'
        assert save(client,binance_demo_api_key='',binance_demo_api_secret='').status_code==200
        assert not client.get('/api/settings/status').json()['demo']['api_key_set']


def test_env_override_is_reported_instead_of_silently_ignored(install,monkeypatch):
    monkeypatch.setenv('BINANCE_DEMO_API_KEY','env-only-key')
    with install.boot() as (client,main):
        assert 'BINANCE_DEMO_API_KEY' in client.get('/api/settings/status').json()['demo']['warning']
        assert 'BINANCE_DEMO_API_KEY' in save(client,**KEYS).json()['warning']
        monkeypatch.setenv('BINANCE_DEMO_API_SECRET','env-only-secret')
        demo=client.get('/api/settings/status').json()['demo']
        assert demo['source']=='ENV' and '.env' in demo['warning']


def test_failure_activating_clients_restores_stored_keys(install,monkeypatch):
    import dashboard_api
    with install.boot() as (client,main):
        assert save(client,**KEYS).status_code==200
        original=dashboard_api.BinanceClient
        def broken(*args,**kwargs):raise RuntimeError('fallo simulado al crear el cliente')
        monkeypatch.setattr(dashboard_api,'BinanceClient',broken)
        with pytest.raises(RuntimeError,match='simulado'):save(client,binance_demo_api_key='nueva',binance_demo_api_secret='nuevo')
        monkeypatch.setattr(dashboard_api,'BinanceClient',original)
        assert main.auto_trader.futures_client.api_key=='fixture-demo-key'
    with install.boot() as (client,main):assert main.futures_client.api_key=='fixture-demo-key'


def test_telegram_works_after_saving_and_after_restart(install,monkeypatch):
    sent=[]
    def post(url,**kwargs):
        sent.append((url,kwargs));return SimpleNamespace(status_code=200,ok=True,json=lambda:{'ok':True},text='')
    import telegram_notifier
    monkeypatch.setattr(telegram_notifier.requests,'post',post)
    with install.boot() as (client,main):
        assert not main.notifier.enabled
        assert save(client,telegram_token='123:ABC',telegram_chat='42').status_code==200
        assert main.notifier.enabled and client.post('/api/telegram/test').json()['ok'] and len(sent)==1
        assert save(client,telegram_chat='77').status_code==200
        assert (main.notifier.bot_token,main.notifier.chat_id)==('123:ABC','77')
    with install.boot() as (client,main):
        assert (main.notifier.bot_token,main.notifier.chat_id)==('123:ABC','77')
        assert client.get('/api/settings/status').json()['telegram']=={'token_set':True,'chat_set':True,'unreadable':False}


@pytest.mark.parametrize('code,http_status,expected',[(-2015,401,'IP autorizada'),(-1022,400,'API Secret'),
                                                      (-1021,400,'hora del equipo'),(0,451,'ubicación')])
def test_connection_check_explains_the_rejection(install,code,http_status,expected):
    with install.boot() as (client,main):
        assert save(client,**KEYS).status_code==200
        body={'code':code,'msg':'privado-no-mostrar'}
        def request(method,url,**kwargs):
            if url.endswith('/time'):return SimpleNamespace(status_code=200,headers={},json=lambda:{'serverTime':0},text='{}')
            return SimpleNamespace(status_code=http_status,headers={},json=lambda:body,text=json.dumps(body))
        main._dashboard_state['futures_client'].session.request=request
        reply=client.post('/api/settings/test-connection',json={'mode':'DEMO'}).json()
        assert not reply['ok'] and expected in reply['error'] and 'privado' not in json.dumps(reply)


def test_connection_check_is_not_confused_by_the_scanner(install):
    """El escáner usa el mismo cliente desde otro hilo mientras se comprueba la conexión."""
    with install.boot() as (client,main):
        assert save(client,**KEYS).status_code==200
        native=main._dashboard_state['futures_client'];original=native.get_account
        def request(method,url,**kwargs):
            rejected=url.endswith('/account');body={'code':-2015,'msg':'rechazo'} if rejected else {'serverTime':0,'price':'1'}
            return SimpleNamespace(status_code=401 if rejected else 200,headers={},json=lambda:body,text=json.dumps(body))
        def get_account():
            account=original()
            scanner=threading.Thread(target=native._request,args=('GET','/ticker/price',{'symbol':'BTCUSDT'}));scanner.start();scanner.join()
            return account
        native.session.request,native.get_account=request,get_account
        reply=client.post('/api/settings/test-connection',json={'mode':'DEMO'}).json()
        assert 'IP autorizada' in reply['error'] and reply['markets']['FUTURES']['code']==-2015


def test_stop_loss_watchdog_starts_working_when_keys_arrive_later(install,monkeypatch):
    with install.boot() as (client,main):
        stop,calls=threading.Event(),[]
        class Pause:
            """Sustituye la espera entre rondas: guarda claves tras la primera y termina tras la segunda."""
            rounds=0
            def is_set(self):return stop.is_set()
            def wait(self,seconds):
                self.rounds+=1
                if self.rounds==1:
                    assert not calls
                    main.auto_trader.futures_client=SimpleNamespace(api_key='k',api_secret='s',get_position_risk=lambda:calls.append(1) or [])
                else:stop.set()
        main._positions_sl_watchdog(Pause())
        assert calls==[1]


def test_event_monitor_follows_the_new_keys(install):
    from strategy.event_monitor import EventMonitor
    with install.boot() as (client,main):
        monitor=EventMonitor(main.spot_client,main.futures_client,on_signal=lambda *args:None)
        main._dashboard_state['event_monitor']=monitor
        assert save(client,**KEYS).status_code==200
        assert monitor._futures is main.auto_trader.futures_client and monitor._spot is main.auto_trader.spot_client
        assert monitor._futures.api_key=='fixture-demo-key'


def test_two_starts_at_once_share_one_secret(tmp_path,monkeypatch):
    import session_secret
    monkeypatch.setenv('SESSION_SECRET','');monkeypatch.delenv('SESSION_SECRET')
    barrier=threading.Barrier(6);values=[]
    def create():
        barrier.wait();values.append(session_secret._create_secret_file(tmp_path/'.session_secret.key'))
    threads=[threading.Thread(target=create) for _ in range(6)]
    for thread in threads:thread.start()
    for thread in threads:thread.join()
    assert len(values)==6 and set(values)=={(tmp_path/'.session_secret.key').read_text()}


def test_unwritable_data_folder_gives_a_clear_error(tmp_path,monkeypatch):
    import session_secret
    monkeypatch.setenv('SESSION_SECRET','');monkeypatch.delenv('SESSION_SECRET')
    def denied(*args,**kwargs):raise PermissionError('denegado')
    monkeypatch.setattr(session_secret.os,'open',denied)
    with pytest.raises(session_secret.SessionSecretError,match='permisos'):session_secret.ensure_session_secret(tmp_path)
    assert 'SESSION_SECRET' not in os.environ


def test_license_machine_id_is_stable_between_processes():
    import subprocess
    code='import license_manager;print(license_manager._machine_id())'
    ids={subprocess.run([sys.executable,'-c',code],cwd=ROOT,capture_output=True,text=True,check=True).stdout for _ in range(2)}
    assert len(ids)==1


def test_no_mail_password_is_embedded_in_the_source():
    import subprocess
    env={k:v for k,v in os.environ.items() if not k.startswith('SMTP_')}
    code='import email_service,server.email_service as s;print(repr(email_service.SMTP_PASS+s.SMTP_PASS))'
    assert subprocess.run([sys.executable,'-c',code],cwd=ROOT,env=env,capture_output=True,text=True,check=True).stdout.strip()=="''"


def test_check_binance_tool_reads_keys_saved_in_the_panel(install,capsys,monkeypatch):
    from tools import check_binance
    import binance_client
    with install.boot() as (client,main):assert save(client,**KEYS).status_code==200
    os.environ.pop('SESSION_SECRET',None)
    seen=[]
    monkeypatch.setattr(binance_client.BinanceClient,'get_account',lambda self:seen.append(self.api_key))
    assert check_binance.main(['--mode','DEMO'])==2
    report=json.loads(capsys.readouterr().out)
    assert report['api_key_present'] and not report['secret_storage_error'] and seen==['fixture-demo-key']
    with sqlite3.connect(install.data/'licencias.db') as connection:
        connection.execute("UPDATE operator_config SET binance_demo_api_key='enc:v2:AAAA'")
    assert check_binance.main(['--mode','DEMO'])==2
    report=json.loads(capsys.readouterr().out)
    assert report['secret_storage_error'] and 'API Config' in report['error']

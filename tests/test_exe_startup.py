"""Arranque del .exe: rutas, .env, datos iniciales, contraseña y puerto. No abre ventanas."""
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
import pytest
import app_bootstrap as boot

ROOT=Path(__file__).resolve().parents[1]


@pytest.fixture
def frozen(tmp_path,monkeypatch):
    """Simula el .exe: recursos en _internal, .exe en su carpeta y datos en APPDATA."""
    exe=tmp_path/'dist'/'Crypto Binance System IA.exe';bundle=exe.parent/'_internal';bundle.mkdir(parents=True)
    shutil.copytree(ROOT/'Datos',bundle/'Datos')
    monkeypatch.setattr(sys,'frozen',True,raising=False);monkeypatch.setattr(sys,'_MEIPASS',str(bundle),raising=False)
    monkeypatch.setattr(sys,'executable',str(exe));monkeypatch.setenv('APPDATA',str(tmp_path/'Roaming'))
    for name in ('CRYPTO_BOT_DATA_DIR','SESSION_SECRET','PRUEBA_A','PRUEBA_B'):monkeypatch.setenv(name,'');monkeypatch.delenv(name)
    return exe


def test_exe_keeps_data_outside_the_program_folder(frozen):
    folder=boot.prepare_data_dir()
    assert folder==Path(os.environ['APPDATA'])/boot.APP_NAME/'Datos'==Path(os.environ['CRYPTO_BOT_DATA_DIR'])
    assert (folder/'.session_secret.key').is_file() and len(os.environ['SESSION_SECRET'])==64
    from safe_model_io import resolve_active_pair
    model,scaler,manifest=resolve_active_pair(folder)
    assert model.is_file() and scaler.is_file() and manifest['candidate_id']


def test_first_start_copy_never_overwrites_user_data(frozen):
    folder=boot.data_dir();folder.mkdir(parents=True)
    (folder/'bot_config.json.enc').write_bytes(b'config del usuario');(folder/boot.MODEL_MANIFEST).write_text('{"propio":true}')
    assert boot.seed_data_dir(boot.resource_dir()/'Datos',folder)==[]
    assert sorted(p.name for p in folder.iterdir())==['active_model.json','bot_config.json.enc']


def test_interrupted_first_copy_is_completed_next_time(frozen,monkeypatch):
    folder=boot.data_dir();source=boot.resource_dir()/'Datos';original=shutil.copyfile
    def broken(src,dst):
        if Path(src).name==boot.MODEL_FILE:raise OSError('disco lleno')
        return original(src,dst)
    monkeypatch.setattr(boot.shutil,'copyfile',broken)
    with pytest.raises(OSError):boot.seed_data_dir(source,folder)
    monkeypatch.setattr(boot.shutil,'copyfile',original)
    assert boot.MODEL_MANIFEST in boot.seed_data_dir(source,folder)
    assert {p.relative_to(folder).as_posix() for p in folder.rglob('*') if p.is_file()}==set(boot.seed_files(source))


def test_env_next_to_exe_wins_and_notepad_bom_is_accepted(frozen):
    persistent=Path(os.environ['APPDATA'])/boot.APP_NAME;persistent.mkdir(parents=True)
    (frozen.parent/'.env').write_text('PRUEBA_A=junto al exe\n',encoding='utf-8-sig')
    (persistent/'.env').write_text('PRUEBA_A=persistente\nPRUEBA_B=persistente\n',encoding='utf-8')
    assert boot.load_env_files()==[]
    assert os.environ['PRUEBA_A']=='junto al exe' and os.environ['PRUEBA_B']=='persistente'
    (frozen.parent/'.env').write_bytes('PRUEBA_C=ñ'.encode('utf-16'))
    assert 'UTF-8' in boot.load_env_files()[0]


def test_builder_private_files_never_travel_inside_the_exe(tmp_path):
    for name in ('licencias.db','licencias.db-wal','.session_secret.key','.admin_jwt_secret.key','.env','bot.log','license.json',
                 'bot_config.json.enc','trades_binance_real.json','account_balance_demo.json','bot_config.json','model_candidates/nota.txt'):
        (tmp_path/name).parent.mkdir(exist_ok=True);(tmp_path/name).write_text('x')
    assert boot.seed_files(tmp_path)==['bot_config.json']
    spec=(ROOT/'crypto_binance.spec').read_text(encoding='utf-8')
    assert "seed_files(ROOT / 'Datos')" in spec and "ROOT / 'Datos')," not in spec


def test_first_password_is_requested_once_and_validated(tmp_path):
    code='''
import json
from server.operator_account import password_is_set,set_operator_password,operator_username
from server.database import db
from server.auth import verify_password
report=[password_is_set()]
for bad in ("corta","x"*257):
    try:set_operator_password("admin",bad);report.append("aceptada")
    except ValueError:report.append("rechazada")
set_operator_password("ana","Una_clave_larga_1")
with db() as c:row=c.execute("SELECT * FROM operator_config").fetchone()
report+=[password_is_set(),operator_username(),verify_password("Una_clave_larga_1",row["password_hash"])]
print(json.dumps(report))
'''
    env={k:v for k,v in os.environ.items() if not k.startswith('BOT_ADMIN')}|{'CRYPTO_BOT_DATA_DIR':str(tmp_path)}
    done=subprocess.run([sys.executable,'-c',code],cwd=ROOT,env=env,capture_output=True,text=True)
    assert done.returncode==0,done.stderr
    assert json.loads(done.stdout)==[False,'rechazada','rechazada',True,'ana',True]


def test_second_copy_cannot_take_the_port(monkeypatch):
    launcher=pytest.importorskip('launcher')
    first=launcher.reserve_port(0);port=first.getsockname()[1];first.listen()
    try:assert launcher.reserve_port(port) is None
    finally:first.close()
    for raw,expected in (('6001',6001),('',5000),('abc',5000),('99999',5000)):
        monkeypatch.setenv('BOT_PORT',raw);assert launcher.configured_port()==expected

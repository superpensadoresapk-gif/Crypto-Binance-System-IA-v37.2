# PyInstaller. Se usa desde CREAR_EXE.bat, o a mano: python -m PyInstaller --noconfirm --clean crypto_binance.spec
# Resultado: dist/Crypto Binance System IA/ (el .exe y su carpeta _internal van siempre juntos).
import os
import sys
from pathlib import Path
from PyInstaller.utils.hooks import collect_submodules

ROOT = Path(SPECPATH)
sys.path.insert(0, str(ROOT))
from app_bootstrap import APP_NAME, seed_files

datas = [(str(ROOT / 'templates'), 'templates'), (str(ROOT / 'static'), 'static')]
# Solo configuración y modelo iniciales: nunca la base, las claves ni el historial de quien compila.
datas += [(str(ROOT / 'Datos' / name), str(Path('Datos', name).parent)) for name in seed_files(ROOT / 'Datos')]

# PyTorch necesita esta parte del runtime de Visual C++ y PyInstaller no la recoge sola:
# sin ella, el .exe perdería el modelo neuronal en un PC que no la tenga instalada.
threads_dll = Path(os.environ.get('SystemRoot', 'C:/Windows'), 'System32', 'vcruntime140_threads.dll')
binaries = [(str(threads_dll), '.')] if threads_dll.is_file() else []

a = Analysis(
    [str(ROOT / 'launcher.py')],
    pathex=[str(ROOT)],
    binaries=binaries,
    datas=datas,
    hiddenimports=['main', *collect_submodules('uvicorn')],
    excludes=['pytest', 'IPython', 'matplotlib', 'tensorboard'],
)
pyz = PYZ(a.pure)
exe = EXE(
    pyz, a.scripts,
    exclude_binaries=True,
    name=APP_NAME,
    console=False,
    icon=str(ROOT / 'static' / 'favicon.ico'),
    upx=False,
)
coll = COLLECT(exe, a.binaries, a.datas, name=APP_NAME, upx=False)

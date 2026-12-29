"""Arranque común al código fuente, las herramientas y el .exe.

Fija rutas, .env, Datos inicial y clave de cifrado ANTES de importar los módulos
que leen CRYPTO_BOT_DATA_DIR al cargarse (server.database, auto_trader...).
"""
from __future__ import annotations
import os
import shutil
import sys
from pathlib import Path

APP_NAME = 'Crypto Binance System IA'
APP_VERSION = '38.2.2-binance-native'
MODEL_MANIFEST = 'active_model.json'
MODEL_FILE = 'neural_net_model_v20_optimized.pth'
# Lo único de Datos que puede viajar dentro del .exe. Lista cerrada: quien compile puede
# tener ahí su base, sus claves y su historial.
SEED_PATTERNS = ('bot_config.json', MODEL_MANIFEST, 'model_registry.json', MODEL_FILE,
                 'scaler_v20_optimized.json', 'scaler_v20_optimized.pkl',
                 'model_candidates/*.json', 'model_candidates/*.pth', 'model_candidates/*.pkl')


def is_frozen() -> bool:
    return bool(getattr(sys, 'frozen', False) and hasattr(sys, '_MEIPASS'))


def resource_dir() -> Path:
    """Archivos de solo lectura incluidos: templates, static y Datos inicial."""
    return Path(sys._MEIPASS) if is_frozen() else Path(__file__).resolve().parent


def persistent_dir() -> Path:
    """Carpeta que sobrevive al cierre. En el .exe nunca es la temporal de PyInstaller."""
    if is_frozen():
        return Path(os.environ.get('APPDATA') or Path.home()) / APP_NAME
    return resource_dir()


def env_files() -> list[Path]:
    """En el .exe: el .env que está a su lado y, después, el de la carpeta persistente."""
    if is_frozen():
        return [Path(sys.executable).resolve().parent / '.env', persistent_dir() / '.env']
    return [resource_dir() / '.env']


def load_env_files() -> list[str]:
    """Carga cada .env sin pisar variables ya definidas. Devuelve los que no se pudieron leer."""
    try:
        from dotenv import load_dotenv
    except ImportError:
        return []
    problems = []
    for path in env_files():
        if not path.is_file():
            continue
        try:
            # utf-8-sig: el Bloc de notas puede anteponer un BOM que inutiliza la primera variable.
            load_dotenv(path, encoding='utf-8-sig')
        except (OSError, UnicodeError) as exc:
            problems.append(f'{path}: {type(exc).__name__}; guárdalo como texto UTF-8')
    return problems


def data_dir() -> Path:
    return Path(os.path.abspath(os.environ.get('CRYPTO_BOT_DATA_DIR') or persistent_dir() / 'Datos'))


def seed_files(source: Path) -> list[str]:
    """Rutas relativas de la configuración y el modelo iniciales presentes en source."""
    return sorted(p.relative_to(source).as_posix() for pattern in SEED_PATTERNS for p in source.glob(pattern) if p.is_file())


def seed_data_dir(source: Path, target: Path) -> list[str]:
    """Primer arranque del .exe: copia configuración y modelo incluidos, sin sobrescribir nada."""
    if not source.is_dir() or source.resolve() == target.resolve():
        return []
    names = seed_files(source)
    wanted = []
    if 'bot_config.json' in names and not any((target / n).exists() for n in ('bot_config.json', 'bot_config.json.enc')):
        wanted.append('bot_config.json')
    if not any((target / n).exists() for n in (MODEL_FILE, MODEL_MANIFEST)):
        # Modelo y manifiesto al final: si la copia se corta, el próximo arranque la repite.
        order = {MODEL_FILE: 1, MODEL_MANIFEST: 2}
        wanted += sorted((n for n in names if n != 'bot_config.json'), key=lambda n: order.get(n, 0))
    copied = []
    for name in wanted:
        destination = target / name
        if destination.exists():
            continue
        destination.parent.mkdir(parents=True, exist_ok=True)
        partial = destination.with_name(destination.name + '.copiando')
        shutil.copyfile(source / name, partial)
        os.replace(partial, destination)
        copied.append(name)
    return copied


def prepare_data_dir() -> Path:
    """Crea Datos, lo publica en el entorno y garantiza la clave que cifra las claves API."""
    folder = data_dir()
    folder.mkdir(parents=True, exist_ok=True)
    os.environ['CRYPTO_BOT_DATA_DIR'] = str(folder)
    if is_frozen():
        seed_data_dir(resource_dir() / 'Datos', folder)
    from session_secret import ensure_session_secret
    ensure_session_secret(folder)
    return folder

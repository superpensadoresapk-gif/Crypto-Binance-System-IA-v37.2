"""Clave local que cifra las claves API: se crea sola una vez y se reutiliza siempre.

Orden: SESSION_SECRET del entorno/.env -> Datos/.session_secret.key -> generar una.
Si ya hay datos cifrados se usa la que los abre; nunca se reemplaza en silencio la
clave de una configuración cifrada, porque dejaría de poder leerse.
"""
from __future__ import annotations
import logging
import os
import secrets
import sqlite3
import time
from datetime import datetime
from pathlib import Path
from config_security import ConfigIntegrityError, _derive_key, _get_machine_id, _read_encrypted
from secret_storage import SECRET_FIELDS, SecretUnreadableError, decrypt_field, is_encrypted

logger = logging.getLogger('SessionSecret')
SECRET_FILE = '.session_secret.key'


class SessionSecretError(ConfigIntegrityError):
    """La clave local no se puede leer o guardar."""


class UnreadableConfigError(SessionSecretError):
    """Ninguna clave disponible abre la configuración cifrada."""

    def __init__(self, cause: str, folder: Path):
        self.summary = f'{cause}. Carpeta: {folder}'
        super().__init__(f'{self.summary}. Restaura la clave anterior o ejecuta '
                         '"python tools/reset_secrets.py" para apartar lo ilegible y volver a introducir tus claves.')


def _read_secret_file(path: Path) -> str:
    # Otro proceso puede haber creado el archivo y no haberlo escrito todavía.
    for _ in range(20):
        try:
            value = path.read_text(encoding='utf-8').strip()
        except FileNotFoundError:
            return ''
        except (OSError, UnicodeError) as exc:
            raise SessionSecretError(f'No se puede leer {path}: {type(exc).__name__}. Revisa los permisos de esa carpeta.') from exc
        if value:
            return value
        time.sleep(0.05)
    return ''


def _create_secret_file(path: Path) -> str:
    """Crea la clave en exclusiva; si otro proceso se adelantó, devuelve la suya."""
    value = secrets.token_hex(32)
    try:
        for first_try in (True, False):
            try:
                descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            except FileExistsError:
                existing = _read_secret_file(path)
                if existing:
                    return existing
                if first_try:
                    path.unlink(missing_ok=True)  # resto vacío de un arranque interrumpido
                continue
            with os.fdopen(descriptor, 'w', encoding='utf-8') as stream:
                stream.write(value)
                stream.flush()
                os.fsync(stream.fileno())
            return value
    except OSError as exc:
        raise SessionSecretError(f'No se pudo crear {path}: {type(exc).__name__}. Revisa los permisos de esa carpeta.') from exc
    raise SessionSecretError(f'{path} está vacío y no se puede reemplazar. Cierra otras copias del programa y vuelve a abrirlo.')


def _stored_fields(folder: Path) -> dict[str, str]:
    """Campos cifrados de operator_config, leídos sin crear ni modificar la base."""
    database = folder / 'licencias.db'
    if not database.is_file():
        return {}
    try:
        connection = sqlite3.connect(database.resolve().as_uri() + '?mode=ro', uri=True)
        try:
            connection.row_factory = sqlite3.Row
            row = connection.execute('SELECT * FROM operator_config WHERE id=1').fetchone()
        finally:
            connection.close()
    except sqlite3.Error:
        return {}  # base nueva o antigua sin la tabla; init_db informará si está dañada
    if row is None:
        return {}
    return {name: row[name] for name in SECRET_FIELDS if name in row.keys() and is_encrypted(row[name])}


def _key_for(secret: str) -> bytes:
    return _derive_key(_get_machine_id(), secret)


def _opens_config(secret: str, raw: bytes) -> bool:
    try:
        _read_encrypted(raw, _key_for(secret))
        return True
    except Exception:
        return False


def _unreadable_fields(secret: str, fields: dict[str, str]) -> list[str]:
    key = _key_for(secret)
    failed = []
    for name, value in fields.items():
        try:
            decrypt_field(value, key)
        except SecretUnreadableError:
            failed.append(name)
    return failed


def ensure_session_secret(folder) -> str:
    """Deja SESSION_SECRET listo en el entorno. Devuelve ENV, LOCAL_FILE o GENERATED."""
    folder = Path(folder)
    path = folder / SECRET_FILE
    from_env = os.environ.get('SESSION_SECRET', '')
    candidates = [value for value in dict.fromkeys((from_env, _read_secret_file(path))) if value.strip()]
    config = folder / 'bot_config.json.enc'
    if config.is_file():
        raw = config.read_bytes()
        opening = [value for value in candidates if _opens_config(value, raw)]
        if not opening:
            cause = ('La clave actual no abre la configuración cifrada: cambió SESSION_SECRET, cambió el nombre del equipo o el archivo está dañado'
                     if candidates else f'Hay configuración cifrada, pero falta su clave ({SECRET_FILE} o SESSION_SECRET)')
            raise UnreadableConfigError(cause, folder)
        candidates = opening
    if candidates:
        fields = _stored_fields(folder)
        chosen = min(candidates, key=lambda value: len(_unreadable_fields(value, fields))) if fields else candidates[0]
        if from_env.strip() and chosen != from_env:
            logger.warning('SESSION_SECRET del entorno no abre los datos guardados; se usa %s', path)
        origin = 'ENV' if chosen == from_env else 'LOCAL_FILE'
    else:
        chosen, origin = _create_secret_file(path), 'GENERATED'
        logger.info('Clave de cifrado creada en %s; consérvala junto con la carpeta Datos', path)
    os.environ['SESSION_SECRET'] = chosen
    return origin


def reset_unreadable(folder) -> dict:
    """Aparta lo que ninguna clave disponible abre. Conserva copia; no borra nada legible."""
    folder = Path(folder)
    stamp = datetime.now().strftime('%Y%m%d-%H%M%S')
    result = {'config_backup': '', 'database_backup': '', 'cleared_fields': []}
    config = folder / 'bot_config.json.enc'
    try:
        ensure_session_secret(folder)
    except UnreadableConfigError:
        backup = config.with_name(f'{config.name}.ilegible-{stamp}')
        os.replace(config, backup)
        result['config_backup'] = str(backup)
        ensure_session_secret(folder)
    failed = _unreadable_fields(os.environ['SESSION_SECRET'], _stored_fields(folder))
    if failed:
        database = folder / 'licencias.db'
        backup = folder / f'licencias.db.ilegible-{stamp}'
        source = sqlite3.connect(database)
        try:
            copy = sqlite3.connect(backup)
            try:
                source.backup(copy)
            finally:
                copy.close()
            with source:
                source.execute('UPDATE operator_config SET ' + ', '.join(f"{name}=''" for name in failed) + ' WHERE id=1')
        finally:
            source.close()
        result.update(database_backup=str(backup), cleared_fields=failed)
    return result

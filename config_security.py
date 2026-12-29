"""Config atómica; AES-256-GCM con SESSION_SECRET. CBENC1 solo se lee/migra.

Si existe un archivo cifrado pero la clave/integridad falla, NO se usa su copia
plana ni se arrancan operaciones con parámetros predeterminados silenciosos.
"""
import functools
import os
import json
import hashlib
import logging
import socket
import struct
import tempfile
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from persistence import atomic_json_write
logger = logging.getLogger('ConfigSecurity')
MAGIC = b'CBENC2'

class ConfigIntegrityError(ValueError):
    pass

def _get_machine_id():
    for path in ('/etc/machine-id', '/var/lib/dbus/machine-id'):
        try:
            with open(path, encoding='utf-8') as stream:
                value = stream.read().strip()
            if len(value) >= 8:
                return value
        except OSError:
            pass
    return f"{socket.gethostname() or 'unknown'}:{os.getenv('REPL_ID', '')}"

@functools.lru_cache(maxsize=8)
def _derive_key(machine_id, session_secret, length=64):
    salt = hashlib.sha256(f'crypto-bot-salt:{machine_id}'.encode()).digest()
    return hashlib.pbkdf2_hmac('sha256', (session_secret + ':' + machine_id).encode(), salt, 100000, dklen=length)

def _get_sec_ctx():
    secret = os.getenv('SESSION_SECRET', '')
    if not secret.strip():
        return None
    mid = _get_machine_id()
    return {'key': _derive_key(mid, secret), 'machine_id': mid}

def _atomic_bytes(path, content):
    folder = os.path.dirname(os.path.abspath(path))
    os.makedirs(folder, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix='.config-', dir=folder)
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, path)
        if os.name != 'nt':
            os.chmod(path, 384)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)

def _xor_decrypt(data, key):
    import itertools
    block = key

    def keystream():
        nonlocal block
        while True:
            block = hashlib.sha256(block).digest()
            yield from block
    return bytes((a ^ b for a, b in zip(data, itertools.islice(keystream(), len(data)))))

def _read_encrypted(raw, key):
    if raw.startswith(MAGIC) and len(raw) > 34:
        return AESGCM(key[:32]).decrypt(raw[6:18], raw[18:], MAGIC)
    if raw.startswith(b'CBENC1') and len(raw) >= 42:
        import hmac
        n = struct.unpack('>I', raw[6:10])[0]
        mac, ct = (raw[10:42], raw[42:])
        if len(ct) != n or not hmac.compare_digest(mac, hmac.new(key[:32], ct, hashlib.sha256).digest()):
            raise ConfigIntegrityError('Integridad CBENC1 inválida')
        return _xor_decrypt(ct, key)
    raise ConfigIntegrityError('Formato cifrado inválido')

def _write_encrypted(path, key, data):
    nonce = os.urandom(12)
    plain = json.dumps(data, ensure_ascii=False, allow_nan=False).encode()
    _atomic_bytes(path, MAGIC + nonce + AESGCM(key[:32]).encrypt(nonce, plain, MAGIC))

def load_config_secure(path, defaults):
    ctx = _get_sec_ctx()
    enc_path = path + '.enc'
    if os.path.exists(enc_path):
        if ctx is None:
            raise ConfigIntegrityError('Hay configuración cifrada: SESSION_SECRET es obligatorio')
        try:
            with open(enc_path, 'rb') as stream:
                raw = stream.read()
            data = json.loads(_read_encrypted(raw, ctx['key']))
            if not isinstance(data, dict):
                raise ValueError('Config no es objeto')
            if raw.startswith(b'CBENC1'):
                _write_encrypted(enc_path, ctx['key'], data)
            return {**defaults, **data}
        except Exception as exc:
            raise ConfigIntegrityError('Config cifrada no verificable; no usar fallback plano') from exc
    if not os.path.exists(path):
        return dict(defaults)
    try:
        with open(path, encoding='utf-8') as stream:
            data = json.load(stream)
        if not isinstance(data, dict):
            raise ValueError('Config no es objeto')
    except Exception as exc:
        raise ConfigIntegrityError('Config JSON inválida; detener arranque') from exc
    if ctx:
        save_config_secure(path, data)
    return {**defaults, **data}

def save_config_secure(path, data):
    if not isinstance(data, dict):
        raise ValueError('Config no es objeto')
    ctx = _get_sec_ctx()
    if ctx:
        _write_encrypted(path + '.enc', ctx['key'], data)
        if os.path.exists(path):
            os.unlink(path)
    else:
        if os.path.exists(path + '.enc'):
            raise ConfigIntegrityError('No degradar cifrado a texto plano sin clave')
        atomic_json_write(path, data)

def get_machine_id_display():
    return _get_machine_id()[:16] + '...'

def security_status():
    active = _get_sec_ctx() is not None
    return {'encryption_active': active, 'session_secret_set': active, 'machine_id_prefix': get_machine_id_display(), 'algorithm': 'AES-256-GCM + PBKDF2-HMAC-SHA256' if active else 'JSON atómico sin secretos', 'note': 'Config cifrada autenticada; SQLite cifra secretos' if active else 'Sin clave de cifrado: reiniciar el programa para crearla'}

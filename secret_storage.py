"""Cifrado autenticado de campos sensibles de operator_config, no de toda SQLite."""
import base64
import os
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from config_security import _get_sec_ctx
SECRET_FIELDS = ('binance_api_key', 'binance_api_secret', 'binance_demo_api_key', 'binance_demo_api_secret', 'binance_testnet_api_key', 'binance_testnet_api_secret', 'openai_api_key', 'telegram_token')
_PREFIX = 'enc:v2:'
_CONTEXT = b'operator_config_v2'

class SecretUnreadableError(ValueError):
    """El valor existe, pero la clave actual no lo descifra."""

def is_encrypted(value):
    return isinstance(value, str) and value.startswith(_PREFIX)

def seal(value):
    if not value:
        return ''
    context = _get_sec_ctx()
    if context is None:
        raise ValueError('No hay clave de cifrado local (SESSION_SECRET). Reinicia el programa para crearla; si continúa, revisa los permisos de la carpeta Datos.')
    nonce = os.urandom(12)
    raw = nonce + AESGCM(context['key'][:32]).encrypt(nonce, str(value).encode(), _CONTEXT)
    return _PREFIX + base64.b64encode(raw).decode()

def decrypt_field(value, key):
    try:
        raw = base64.b64decode(value[len(_PREFIX):], validate=True)
        return AESGCM(key[:32]).decrypt(raw[:12], raw[12:], _CONTEXT).decode()
    except (InvalidTag, ValueError) as exc:
        raise SecretUnreadableError('Secreto cifrado con otra clave o dañado') from exc

def unseal(value):
    if not value:
        return ''
    if not is_encrypted(value):
        return value
    context = _get_sec_ctx()
    if context is None:
        raise SecretUnreadableError('Secreto cifrado: falta SESSION_SECRET')
    return decrypt_field(value, context['key'])

def decode_row(row):
    result = dict(row or {})
    for field in SECRET_FIELDS:
        if field in result:
            result[field] = unseal(result[field] or '')
    return result

def read_row(row):
    """Descifra campo a campo: uno ilegible queda vacío y no impide usar los demás.

    Devuelve (fila, campos_ilegibles). Nunca entrega el texto cifrado como si fuera una clave.
    """
    result, unreadable = dict(row or {}), []
    for field in SECRET_FIELDS:
        if field in result:
            try:
                result[field] = unseal(result[field] or '')
            except SecretUnreadableError:
                result[field] = ''
                unreadable.append(field)
    return result, unreadable

import os
import hmac
import hashlib
import secrets
import jwt
from datetime import datetime, timedelta, timezone

import logging as _authlog

_DATA_DIR = os.environ.get("CRYPTO_BOT_DATA_DIR", os.path.join(os.path.expanduser("~"), "Crypto Binance System IA", "Datos"))

_KEYFILE_NAMES = {
    "LICENSE_SECRET":   ".license_secret.key",
    "ADMIN_JWT_SECRET": ".admin_jwt_secret.key",
}


def _load_or_create_local_secret(env_var: str) -> str:
    """
    Resuelve un secreto de firma en este orden:
      1. Variable de entorno / Replit Secret (prioridad — permite rotarlo
         centralmente en este repl).
      2. Un archivo local único por instalación en Datos/ — generado una sola
         vez con secrets.token_hex(32) y reutilizado en cada arranque.
      3. Como último recurso (p.ej. Datos/ no escribible) un secreto aleatorio
         en memoria válido solo para este proceso.

    Nunca usa un valor por defecto fijo compartido: en versiones anteriores
    LICENSE_SECRET/ADMIN_JWT_SECRET caían a una cadena hardcodeada en el
    código fuente si no había variable de entorno. Cualquiera con acceso al
    código o al .exe (con `strings` o similar) podía leer ese valor y forjar
    tokens de administrador válidos. Cada instalación ahora genera su propio
    secreto único e impredecible en el primer arranque.
    """
    log = _authlog.getLogger("Auth")

    env_val = os.environ.get(env_var)
    if env_val:
        return env_val

    keyfile = os.path.join(_DATA_DIR, _KEYFILE_NAMES[env_var])
    try:
        if os.path.exists(keyfile):
            with open(keyfile, "r", encoding="utf-8") as f:
                val = f.read().strip()
            if val:
                return val
        os.makedirs(_DATA_DIR, exist_ok=True)
        val = secrets.token_hex(32)
        with open(keyfile, "w", encoding="utf-8") as f:
            f.write(val)
        try:
            os.chmod(keyfile, 0o600)
        except Exception:
            pass
        log.info(f"🔑 {env_var} generado automáticamente y guardado en {keyfile}")
        return val
    except Exception as e:
        log.warning(
            f"⚠️  No se pudo persistir {env_var} en disco ({e}). "
            "Se usará un secreto aleatorio en memoria — las sesiones/tokens "
            "existentes se invalidarán si el proceso se reinicia."
        )
        return secrets.token_hex(32)


SECRET_KEY       = _load_or_create_local_secret("LICENSE_SECRET")
ADMIN_JWT_SECRET = _load_or_create_local_secret("ADMIN_JWT_SECRET")
ALGORITHM = "HS256"
ADMIN_TOKEN_EXPIRE_HOURS = 8

_PBKDF2_ITERS = 260_000


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode(), salt.encode(), _PBKDF2_ITERS)
    return f"pbkdf2:sha256:{_PBKDF2_ITERS}${salt}${dk.hex()}"


def verify_password(plain: str, hashed: str) -> bool:
    try:
        # Format: "pbkdf2:sha256:{iters}${salt}${dk_hex}"
        header, salt, stored_dk = hashed.split("$")
        _, algo, iters_str = header.split(":")
        iters = int(iters_str)
        dk = hashlib.pbkdf2_hmac(algo, plain.encode(), salt.encode(), iters)
        return hmac.compare_digest(dk.hex(), stored_dk)
    except Exception:
        return False


def create_admin_token(username: str) -> str:
    expire = datetime.now(timezone.utc) + timedelta(hours=ADMIN_TOKEN_EXPIRE_HOURS)
    return jwt.encode({"sub": username, "exp": expire}, ADMIN_JWT_SECRET, algorithm=ALGORITHM)


def decode_admin_token(token: str) -> str | None:
    if not isinstance(token,str) or len(token)>4096:return None
    try:
        payload = jwt.decode(token, ADMIN_JWT_SECRET, algorithms=[ALGORITHM])
        return payload.get("sub")
    except jwt.PyJWTError:
        return None


def firma_reporte(license_key: str, datos: str) -> str:
    return hmac.new(license_key.encode(), datos.encode(), hashlib.sha256).hexdigest()


def verificar_firma(license_key: str, datos: str, firma: str) -> bool:
    esperada = firma_reporte(license_key, datos)
    return hmac.compare_digest(esperada, firma)

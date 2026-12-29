"""Cuenta local del operador. La comparten el lanzador y tools/setup_admin.py."""
import os

from .auth import hash_password
from .database import db, init_db

MIN_PASSWORD = 12
MAX_PASSWORD = 256


def password_is_set() -> bool:
    """False si nadie conoce la contraseña: instalación nueva o alta automática sin clave."""
    init_db()
    with db() as connection:
        row = connection.execute("SELECT pwd_source FROM operator_config WHERE id=1").fetchone()
    if row is None:
        return len(os.environ.get("BOT_ADMIN_PASSWORD", "")) >= MIN_PASSWORD
    return row["pwd_source"] != "disabled_bootstrap"


def operator_username() -> str:
    init_db()
    with db() as connection:
        row = connection.execute("SELECT username FROM operator_config WHERE id=1").fetchone()
    return row["username"] if row else os.environ.get("BOT_ADMIN_USER", "admin")


def set_operator_password(username: str, password: str) -> None:
    """Crea o actualiza operador y administrador. No toca claves API. ValueError si no es válida."""
    if not username.strip() or len(username) > 64:
        raise ValueError("Usuario inválido")
    if not MIN_PASSWORD <= len(password) <= MAX_PASSWORD:
        raise ValueError(f"La contraseña debe tener entre {MIN_PASSWORD} y {MAX_PASSWORD} caracteres")
    init_db()
    hashed = hash_password(password)
    with db() as connection:
        connection.execute(
            "INSERT INTO operator_config(id,username,password_hash,pwd_source) VALUES(1,?,?,?) "
            "ON CONFLICT(id) DO UPDATE SET username=excluded.username,password_hash=excluded.password_hash,pwd_source=excluded.pwd_source",
            (username, hashed, "user_set"))
        connection.execute(
            "INSERT INTO admins(username,password_hash) VALUES(?,?) "
            "ON CONFLICT(username) DO UPDATE SET password_hash=excluded.password_hash", (username, hashed))

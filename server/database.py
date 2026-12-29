import sqlite3
import os
from contextlib import contextmanager

# Estado persistente común para fuente y PyInstaller one-file. No depender del
# CWD evita duplicar la base si el usuario inicia el .exe desde otro directorio.
_DATA_DIR = os.environ.get("CRYPTO_BOT_DATA_DIR", os.path.join(os.path.expanduser("~"), "Crypto Binance System IA", "Datos"))
DB_PATH = os.path.join(_DATA_DIR, "licencias.db")

os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)


def get_connection():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


@contextmanager
def db():
    conn = get_connection()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _migrate(conn):
    """Agrega columnas nuevas a tablas existentes sin romper datos."""
    existing = {row[1] for row in conn.execute("PRAGMA table_info(usuarios)")}
    migrations = [
        ("verificado_binance", "ALTER TABLE usuarios ADD COLUMN verificado_binance INTEGER DEFAULT 0"),
        ("bot_estado",     "ALTER TABLE usuarios ADD COLUMN bot_estado TEXT DEFAULT 'detenido'"),
        ("binance_email",  "ALTER TABLE usuarios ADD COLUMN binance_email TEXT DEFAULT ''"),
        ("binance_api_key",         "ALTER TABLE usuarios ADD COLUMN binance_api_key TEXT DEFAULT ''"),
        ("binance_api_secret",      "ALTER TABLE usuarios ADD COLUMN binance_api_secret TEXT DEFAULT ''"),
        ("binance_testnet_api_key",    "ALTER TABLE usuarios ADD COLUMN binance_testnet_api_key TEXT DEFAULT ''"),
        ("binance_testnet_api_secret", "ALTER TABLE usuarios ADD COLUMN binance_testnet_api_secret TEXT DEFAULT ''"),
    ]
    for col, sql in migrations:
        if col not in existing:
            conn.execute(sql)
    _migrate_operator(conn)


def _migrate_operator(conn):
    """Crea tabla de configuración del operador del bot."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS operator_config (
            id           INTEGER PRIMARY KEY CHECK (id = 1),
            username     TEXT    NOT NULL DEFAULT 'admin',
            password_hash TEXT   NOT NULL DEFAULT '',
            binance_api_key          TEXT DEFAULT '',
            binance_api_secret       TEXT DEFAULT '',
            binance_testnet_api_key  TEXT DEFAULT '',
            binance_testnet_api_secret TEXT DEFAULT '',
            binance_demo_api_key     TEXT DEFAULT '',
            binance_demo_api_secret  TEXT DEFAULT '',
            telegram_token  TEXT DEFAULT '',
            telegram_chat   TEXT DEFAULT '',
            updated_at      TEXT DEFAULT (datetime('now'))
        )
    """)
    # Migración: agregar columnas demo si no existen
    # (SQLite lanza excepción "duplicate column name" si ya existe — silenciar es correcto aquí)
    import logging as _dblog
    _log = _dblog.getLogger("database")
    for _col, _sql in [
        ("binance_demo_api_key",    "ALTER TABLE operator_config ADD COLUMN binance_demo_api_key TEXT DEFAULT ''"),
        ("binance_demo_api_secret", "ALTER TABLE operator_config ADD COLUMN binance_demo_api_secret TEXT DEFAULT ''"),
        # pwd_source tracks how the password was set so migration can target only
        # legacy rows (seeded with a random password by older versions).
        # Existing rows that predate this column will get the DEFAULT 'unknown',
        # which is the reliable signal that they were created by the old random-
        # password bootstrap logic.
        ("pwd_source", "ALTER TABLE operator_config ADD COLUMN pwd_source TEXT NOT NULL DEFAULT 'unknown'"),
        ("openai_api_key", "ALTER TABLE operator_config ADD COLUMN openai_api_key TEXT DEFAULT ''"),
    ]:
        try:
            conn.execute(_sql)
        except Exception as _e:
            _log.debug(f"Migración operator_config.{_col} ya existe (esperado): {_e}")


def init_db():
    with db() as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS admins (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                username      TEXT    NOT NULL UNIQUE,
                password_hash TEXT    NOT NULL,
                creado_en     TEXT    DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS usuarios (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                nombre          TEXT    NOT NULL,
                email           TEXT    NOT NULL UNIQUE,
                license_key     TEXT    NOT NULL UNIQUE,
                hwid            TEXT,
                estado          TEXT    NOT NULL DEFAULT 'activa',
                expiracion      TEXT    NOT NULL,
                creado_en       TEXT    DEFAULT (datetime('now')),
                notas             TEXT    DEFAULT '',
                binance_email     TEXT    DEFAULT '',
                verificado_binance INTEGER DEFAULT 0,
                bot_estado        TEXT    DEFAULT 'detenido'
            );

            CREATE TABLE IF NOT EXISTS codigos_mensuales (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                usuario_id      INTEGER NOT NULL REFERENCES usuarios(id),
                license_key     TEXT    NOT NULL,
                numero_mes      INTEGER NOT NULL,
                codigo          TEXT    NOT NULL UNIQUE,
                usado           INTEGER DEFAULT 0,
                usado_en        TEXT,
                creado_en       TEXT    DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS reportes_balance (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                usuario_id      INTEGER NOT NULL REFERENCES usuarios(id),
                mes             INTEGER NOT NULL,
                anio            INTEGER NOT NULL,
                saldo_inicial   REAL,
                saldo_final     REAL,
                ganancia_neta   REAL,
                monto_cobro     REAL,
                estado_pago     TEXT    NOT NULL DEFAULT 'pendiente',
                codigo_mes      TEXT,
                firma           TEXT,
                creado_en       TEXT    DEFAULT (datetime('now')),
                cerrado_en      TEXT,
                UNIQUE(usuario_id, mes, anio)
            );

            CREATE TABLE IF NOT EXISTS heartbeat_log (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                usuario_id  INTEGER REFERENCES usuarios(id),
                license_key TEXT,
                hwid        TEXT,
                ip          TEXT,
                resultado   TEXT,
                ts          TEXT DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS bot_commands (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                usuario_id  INTEGER REFERENCES usuarios(id),
                license_key TEXT    NOT NULL,
                command     TEXT    NOT NULL,
                ejecutado   INTEGER DEFAULT 0,
                ts          TEXT    DEFAULT (datetime('now'))
            );
        """)
        _migrate(conn)
        _migrate_reportes(conn)


def _migrate_reportes(conn):
    """Agrega columnas nuevas a reportes_balance si no existen."""
    existing = {row[1] for row in conn.execute("PRAGMA table_info(reportes_balance)")}
    migrations = [
        ("codigo_mes",      "ALTER TABLE reportes_balance ADD COLUMN codigo_mes TEXT"),
        ("total_trades",    "ALTER TABLE reportes_balance ADD COLUMN total_trades INTEGER DEFAULT 0"),
        ("trades_ganados",  "ALTER TABLE reportes_balance ADD COLUMN trades_ganados INTEGER DEFAULT 0"),
        ("trades_perdidos", "ALTER TABLE reportes_balance ADD COLUMN trades_perdidos INTEGER DEFAULT 0"),
    ]
    for col, sql in migrations:
        if col not in existing:
            conn.execute(sql)

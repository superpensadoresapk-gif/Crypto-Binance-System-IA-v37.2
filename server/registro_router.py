"""
Registro de cliente con vinculación de cuenta Binance.
Genera 12 códigos de activación mensual al registrar.
"""
import uuid
import secrets
import logging
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from fastapi import APIRouter
from fastapi.responses import FileResponse
from pydantic import BaseModel
from typing import Optional

from .database import db
from .email_service import email_nuevo_cliente_admin, email_bienvenida_cliente

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["registro"])
pages_router = APIRouter(tags=["registro-pages"])
REGISTRO_TEMPLATE = Path(__file__).resolve().parent.parent / "templates" / "registro.html"

DIAS_PRUEBA = 30


class RegistroRequest(BaseModel):
    nombre: str
    email: str
    binance_email: str
    notas: Optional[str] = ""


class ReenviarRegistroRequest(BaseModel):
    license_key: str


def _generar_codigo_mensual() -> str:
    partes = [secrets.token_hex(2).upper() for _ in range(4)]
    return "-".join(partes)


def _generar_12_codigos(usuario_id: int, license_key: str, conn) -> list[dict]:
    codigos = []
    for mes_num in range(1, 13):
        codigo = _generar_codigo_mensual()
        conn.execute(
            "INSERT INTO codigos_mensuales (usuario_id, license_key, numero_mes, codigo) VALUES (?,?,?,?)",
            (usuario_id, license_key, mes_num, codigo)
        )
        codigos.append({"numero_mes": mes_num, "codigo": codigo})
    return codigos


def _enviar_emails_registro(nombre, email, binance_email, license_key,
                             expiracion, codigos) -> tuple[bool, bool]:
    """Envía los emails de registro. Retorna (ok_admin, ok_cliente)."""
    ok_admin = False
    ok_cliente = False
    try:
        ok_admin = email_nuevo_cliente_admin(
            nombre=nombre, email=email,
            binance_email=binance_email,
            license_key=license_key,
            expiracion=expiracion,
            codigos_mensuales=codigos
        )
        logger.info(f"📧 Email admin {'✅' if ok_admin else '❌'} para {nombre}")
    except Exception as e:
        logger.error(f"📧 Error email admin: {e}")

    try:
        ok_cliente = email_bienvenida_cliente(
            nombre=nombre, email=email, license_key=license_key,
            expiracion=expiracion, codigos_mensuales=codigos
        )
        logger.info(f"📧 Email cliente {'✅' if ok_cliente else '❌'} para {email}")
    except Exception as e:
        logger.error(f"📧 Error email cliente: {e}")

    return ok_admin, ok_cliente


@router.get("/registro", include_in_schema=False)
async def pagina_registro():
    return FileResponse(str(REGISTRO_TEMPLATE))


@pages_router.get("/registro", include_in_schema=False)
async def pagina_registro_alias():
    return FileResponse(str(REGISTRO_TEMPLATE))


@router.get("/panel", include_in_schema=False)
async def pagina_panel_cliente():
    """Panel del cliente: misma página de registro, que detecta ?key= y muestra el portal."""
    return FileResponse(str(REGISTRO_TEMPLATE))


@pages_router.get("/panel", include_in_schema=False)
async def pagina_panel_alias():
    return FileResponse(str(REGISTRO_TEMPLATE))


@router.get("/test-email")
async def test_email_publico():
    """Diagnóstico SMTP accesible sin autenticación — para verificar conectividad Gmail."""
    from .email_service import diagnosticar_smtp, SMTP_HOST, SMTP_PORT, SMTP_USER, EMAIL_PROVIDER, RESEND_API_KEY
    diag = diagnosticar_smtp()
    return {
        "proveedor": EMAIL_PROVIDER,
        "smtp_host": SMTP_HOST,
        "smtp_port": SMTP_PORT,
        "smtp_user": SMTP_USER,
        "resend_activo": bool(RESEND_API_KEY),
        "diagnostico": diag,
    }


@router.post("/test-email")
async def enviar_test_email(req: dict = None):
    """Envía un email de prueba al admin — sin autenticación — para verificar que Gmail funcione."""
    from .email_service import enviar_email, ADMIN_EMAIL, EMAIL_PROVIDER
    destino = (req or {}).get("email", ADMIN_EMAIL) if req else ADMIN_EMAIL
    asunto  = "✅ Test de Email — Crypto Binance System IA"
    cuerpo  = f"""
    <div style="font-family:Arial,sans-serif;max-width:500px;margin:auto;background:#0d1117;color:#c9d1d9;border-radius:10px;overflow:hidden">
      <div style="background:#161b22;padding:20px 28px;border-bottom:2px solid #3fb950">
        <h2 style="color:#3fb950;margin:0">✅ Email de Prueba</h2>
        <p style="color:#8b949e;margin:4px 0 0">Crypto Binance System IA — Diagnóstico</p>
      </div>
      <div style="padding:22px 28px">
        <p>Este email confirma que el servidor puede enviar emails correctamente.</p>
        <p style="color:#8b949e;margin-top:12px;font-size:13px">Proveedor: <b style="color:#58a6ff">{EMAIL_PROVIDER.upper()}</b><br>Destinatario: <b style="color:#58a6ff">{destino}</b></p>
      </div>
    </div>"""
    ok = enviar_email(destino, asunto, cuerpo)
    return {"enviado": ok, "destinatario": destino, "proveedor": EMAIL_PROVIDER}


@router.post("/registro")
async def registrar_cliente(req: RegistroRequest):
    if not req.nombre.strip() or not req.email.strip():
        return {"ok": False, "error": "Nombre y email son requeridos."}
    if not req.binance_email.strip():
        return {"ok": False, "error": "Email de cuenta Binance es requerido."}

    license_key = str(uuid.uuid4())
    expiracion = (datetime.now(timezone.utc) + timedelta(days=DIAS_PRUEBA)).strftime("%Y-%m-%d %H:%M:%S")

    with db() as conn:
        existente = conn.execute("SELECT id FROM usuarios WHERE email=?", (req.email,)).fetchone()
        if existente:
            return {"ok": False, "error": "Este email ya está registrado."}
        existente_binance = conn.execute("SELECT id FROM usuarios WHERE binance_email=?", (req.binance_email,)).fetchone()
        if existente_binance:
            return {"ok": False, "error": "Esta cuenta de Binance ya está registrada."}

        # FIX #13: capturar IntegrityError explícitamente para la ventana de
        # race condition entre la verificación manual y el INSERT.
        # La constraint UNIQUE de SQLite sigue siendo el guard definitivo.
        import sqlite3 as _sqlite3
        try:
            conn.execute("""
                INSERT INTO usuarios
                  (nombre, email, license_key, estado, expiracion, notas,
                   binance_email, bot_estado)
                VALUES (?,?,?,?,?,?,?,?)
            """, (
                req.nombre.strip(), req.email.strip(), license_key,
                "activa", expiracion, req.notas or "",
                req.binance_email.strip(), "detenido"
            ))
        except _sqlite3.IntegrityError:
            return {"ok": False, "error": "Este email o cuenta Binance ya está registrado."}
        usuario_id = conn.execute("SELECT id FROM usuarios WHERE license_key=?", (license_key,)).fetchone()["id"]
        codigos = _generar_12_codigos(usuario_id, license_key, conn)

    logger.info(f"✅ Cliente registrado: {req.nombre} ({req.email}) | binance={req.binance_email}")

    t = threading.Thread(
        target=_enviar_emails_registro,
        args=(req.nombre, req.email, req.binance_email,
              license_key, expiracion, codigos),
        daemon=True
    )
    t.start()

    return {
        "ok": True,
        "license_key": license_key,
        "expiracion": expiracion,
        "email_pending": True,
        "mensaje": "Registro exitoso. Te enviaremos un email con tu license key y los 12 códigos mensuales."
    }


@router.post("/reenviar-registro")
async def reenviar_email_registro(req: ReenviarRegistroRequest):
    """Reintenta el envío de emails de registro para una licencia existente."""
    with db() as conn:
        usuario = conn.execute("SELECT * FROM usuarios WHERE license_key=?", (req.license_key,)).fetchone()
        if not usuario:
            return {"ok": False, "error": "Licencia no encontrada."}
        codigos = conn.execute(
            "SELECT numero_mes, codigo FROM codigos_mensuales WHERE license_key=? ORDER BY numero_mes",
            (req.license_key,)
        ).fetchall()
        codigos_list = [{"numero_mes": c["numero_mes"], "codigo": c["codigo"]} for c in codigos]

    ok_admin, ok_cliente = _enviar_emails_registro(
        usuario["nombre"], usuario["email"],
        usuario["binance_email"] or "",
        req.license_key, usuario["expiracion"], codigos_list
    )

    return {
        "ok": ok_admin or ok_cliente,
        "email_admin_ok": ok_admin,
        "email_cliente_ok": ok_cliente,
        "mensaje": "Emails reenviados correctamente." if (ok_admin and ok_cliente)
                   else "Algunos emails fallaron. Verificá la conexión SMTP."
    }

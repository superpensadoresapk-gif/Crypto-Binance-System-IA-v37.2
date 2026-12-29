import uuid
import logging
from datetime import datetime, timedelta, timezone
from typing import Optional
from fastapi import APIRouter, HTTPException, Depends
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import BaseModel
from .database import db
from .models import AdminLoginRequest, CrearUsuarioRequest, ActivarLicenciaRequest, MarcarPagadoRequest
from .auth import hash_password, verify_password, create_admin_token, decode_admin_token
from .email_service import (email_licencia_activada, email_inicio_bot_admin,
                             diagnosticar_smtp, enviar_email, MESES)

logger = logging.getLogger(__name__)
router = APIRouter(tags=["admin"])
bearer = HTTPBearer(auto_error=False)


def require_admin(credentials: HTTPAuthorizationCredentials = Depends(bearer)):
    if not credentials:
        raise HTTPException(status_code=401, detail="Token requerido.")
    username = decode_admin_token(credentials.credentials)
    if not username:
        raise HTTPException(status_code=401, detail="Token inválido o expirado.")
    return username


@router.post("/admin/login")
async def admin_login(req: AdminLoginRequest):
    with db() as conn:
        admin = conn.execute("SELECT * FROM admins WHERE username=?", (req.username,)).fetchone()
        if not admin or not verify_password(req.password, admin["password_hash"]):
            raise HTTPException(status_code=401, detail="Credenciales inválidas.")
    token = create_admin_token(req.username)
    return {"token": token, "username": req.username}


@router.get("/admin/api/usuarios")
async def listar_usuarios(admin=Depends(require_admin)):
    with db() as conn:
        usuarios = conn.execute("""
            SELECT u.*,
                   COUNT(DISTINCT r.id) as total_reportes,
                   SUM(CASE WHEN r.estado_pago='pagado' THEN r.monto_cobro ELSE 0 END) as total_cobrado
            FROM usuarios u
            LEFT JOIN reportes_balance r ON r.usuario_id = u.id
            GROUP BY u.id
            ORDER BY u.creado_en DESC
        """).fetchall()
    return [dict(u) for u in usuarios]


@router.post("/admin/api/usuarios")
async def crear_usuario(req: CrearUsuarioRequest, admin=Depends(require_admin)):
    license_key = str(uuid.uuid4())
    expiracion = (datetime.now(timezone.utc) + timedelta(days=req.dias_licencia)).strftime("%Y-%m-%d %H:%M:%S")
    with db() as conn:
        try:
            conn.execute(
                "INSERT INTO usuarios (nombre, email, license_key, estado, expiracion, notas) VALUES (?,?,?,?,?,?)",
                (req.nombre, req.email, license_key, "activa", expiracion, req.notas or "")
            )
            usuario_id = conn.execute("SELECT id FROM usuarios WHERE license_key=?", (license_key,)).fetchone()["id"]
            import secrets as _secrets
            codigos = []
            for mes_num in range(1, 13):
                partes = [_secrets.token_hex(2).upper() for _ in range(4)]
                codigo = "-".join(partes)
                conn.execute(
                    "INSERT INTO codigos_mensuales (usuario_id, license_key, numero_mes, codigo) VALUES (?,?,?,?)",
                    (usuario_id, license_key, mes_num, codigo)
                )
                codigos.append({"numero_mes": mes_num, "codigo": codigo})
        except Exception as e:
            if "UNIQUE" in str(e):
                raise HTTPException(status_code=400, detail="Email ya registrado.")
            logger.error(f"Error creando usuario: {e}")
            raise HTTPException(status_code=500, detail=f"Error interno al crear usuario: {e}")
    logger.info(f"Usuario creado por admin: {req.nombre} ({req.email}) | Key: {license_key} | 12 códigos generados")
    return {"ok": True, "license_key": license_key, "expiracion": expiracion, "codigos_mensuales": codigos}


@router.post("/admin/api/usuarios/{uid}/activar")
async def activar_licencia(uid: int, req: ActivarLicenciaRequest, admin=Depends(require_admin)):
    with db() as conn:
        usuario = conn.execute("SELECT * FROM usuarios WHERE id=?", (uid,)).fetchone()
        if not usuario:
            raise HTTPException(status_code=404, detail="Usuario no encontrado.")
        base = datetime.now(timezone.utc)
        expiracion_actual = datetime.fromisoformat(usuario["expiracion"])
        if expiracion_actual.tzinfo is None:
            expiracion_actual = expiracion_actual.replace(tzinfo=timezone.utc)
        if expiracion_actual > base:
            base = expiracion_actual
        nueva_expiracion = (base + timedelta(days=req.dias)).strftime("%Y-%m-%d %H:%M:%S")
        conn.execute("UPDATE usuarios SET estado='activa', expiracion=? WHERE id=?", (nueva_expiracion, uid))
    email_licencia_activada(usuario["nombre"], usuario["email"], nueva_expiracion)
    logger.info(f"Licencia activada para {usuario['nombre']} hasta {nueva_expiracion}")
    return {"ok": True, "nueva_expiracion": nueva_expiracion}


@router.delete("/admin/api/usuarios/{uid}/hwid")
async def reset_hwid(uid: int, admin=Depends(require_admin)):
    with db() as conn:
        usuario = conn.execute("SELECT nombre FROM usuarios WHERE id=?", (uid,)).fetchone()
        if not usuario:
            raise HTTPException(status_code=404, detail="Usuario no encontrado.")
        conn.execute("UPDATE usuarios SET hwid=NULL WHERE id=?", (uid,))
    return {"ok": True}


# ── Códigos mensuales ──────────────────────────────────────────────────────

@router.get("/admin/api/usuarios/{uid}/codigos")
async def listar_codigos_mensuales(uid: int, admin=Depends(require_admin)):
    """Ver los 12 códigos de activación mensual de un cliente."""
    with db() as conn:
        usuario = conn.execute("SELECT nombre, email, license_key FROM usuarios WHERE id=?", (uid,)).fetchone()
        if not usuario:
            raise HTTPException(status_code=404, detail="Usuario no encontrado.")
        codigos = conn.execute(
            "SELECT * FROM codigos_mensuales WHERE usuario_id=? ORDER BY numero_mes",
            (uid,)
        ).fetchall()
    return {
        "usuario": dict(usuario),
        "codigos": [dict(c) for c in codigos]
    }


@router.post("/admin/api/usuarios/{uid}/codigos/regenerar")
async def regenerar_codigos_mensuales(uid: int, admin=Depends(require_admin)):
    """Regenera los 12 códigos mensuales de un cliente (solo los no usados)."""
    import secrets as _secrets
    with db() as conn:
        usuario = conn.execute("SELECT * FROM usuarios WHERE id=?", (uid,)).fetchone()
        if not usuario:
            raise HTTPException(status_code=404, detail="Usuario no encontrado.")
        codigos_no_usados = conn.execute(
            "SELECT id, numero_mes FROM codigos_mensuales WHERE usuario_id=? AND usado=0",
            (uid,)
        ).fetchall()
        regenerados = []
        for c in codigos_no_usados:
            partes = [_secrets.token_hex(2).upper() for _ in range(4)]
            nuevo_codigo = "-".join(partes)
            conn.execute(
                "UPDATE codigos_mensuales SET codigo=? WHERE id=?",
                (nuevo_codigo, c["id"])
            )
            regenerados.append({"numero_mes": c["numero_mes"], "codigo": nuevo_codigo})
    logger.info(f"Códigos regenerados para usuario {uid} ({usuario['nombre']}): {len(regenerados)} códigos")
    return {"ok": True, "regenerados": len(regenerados), "codigos": regenerados}


# ── Control remoto del bot ─────────────────────────────────────────────────

@router.post("/admin/api/usuarios/{uid}/start-bot")
async def start_bot(uid: int, admin=Depends(require_admin)):
    with db() as conn:
        usuario = conn.execute("SELECT * FROM usuarios WHERE id=?", (uid,)).fetchone()
        if not usuario:
            raise HTTPException(status_code=404, detail="Usuario no encontrado.")
        if usuario["estado"] != "activa":
            raise HTTPException(status_code=400, detail=f"Licencia {usuario['estado']}. Activala primero.")

        conn.execute(
            "INSERT INTO bot_commands (usuario_id, license_key, command) VALUES (?,?,?)",
            (uid, usuario["license_key"], "start")
        )
        conn.execute("UPDATE usuarios SET bot_estado='pendiente' WHERE id=?", (uid,))

    balance = 0.0
    email_inicio_bot_admin(
        nombre=usuario["nombre"],
        email=usuario["email"],
        binance_email=usuario["binance_email"] or "N/A",
        balance=balance,
        license_key=usuario["license_key"]
    )
    logger.info(f"▶️ Comando START enviado a {usuario['nombre']}")
    return {"ok": True, "mensaje": f"Comando de inicio enviado a {usuario['nombre']}."}


@router.post("/admin/api/usuarios/{uid}/stop-bot")
async def stop_bot(uid: int, admin=Depends(require_admin)):
    with db() as conn:
        usuario = conn.execute("SELECT * FROM usuarios WHERE id=?", (uid,)).fetchone()
        if not usuario:
            raise HTTPException(status_code=404, detail="Usuario no encontrado.")
        conn.execute(
            "INSERT INTO bot_commands (usuario_id, license_key, command) VALUES (?,?,?)",
            (uid, usuario["license_key"], "stop")
        )
        conn.execute("UPDATE usuarios SET bot_estado='detenido' WHERE id=?", (uid,))
    logger.info(f"⏸️ Comando STOP enviado a {usuario['nombre']}")
    return {"ok": True, "mensaje": f"Comando de detención enviado a {usuario['nombre']}."}


@router.post("/admin/api/usuarios/{uid}/marcar-verificado")
async def marcar_verificado_binance(uid: int, admin=Depends(require_admin)):
    """Marca manualmente la cuenta Binance del usuario como verificada."""
    with db() as conn:
        usuario = conn.execute("SELECT nombre FROM usuarios WHERE id=?", (uid,)).fetchone()
        if not usuario:
            raise HTTPException(status_code=404, detail="Usuario no encontrado.")
        conn.execute("UPDATE usuarios SET verificado_binance=1 WHERE id=?", (uid,))
    logger.info(f"Admin marcó como verificada la cuenta Binance del usuario {uid} ({usuario['nombre']})")
    return {"ok": True, "mensaje": f"Cuenta Binance de {usuario['nombre']} marcada como verificada."}


@router.get("/admin/api/usuarios/{uid}/bot-status")
async def bot_status(uid: int, admin=Depends(require_admin)):
    with db() as conn:
        usuario = conn.execute("SELECT bot_estado, nombre FROM usuarios WHERE id=?", (uid,)).fetchone()
        if not usuario:
            raise HTTPException(status_code=404, detail="Usuario no encontrado.")
        ultimo_hb = conn.execute(
            "SELECT ts, resultado FROM heartbeat_log WHERE usuario_id=? ORDER BY ts DESC LIMIT 1",
            (uid,)
        ).fetchone()
    return {
        "bot_estado": usuario["bot_estado"],
        "ultimo_heartbeat": dict(ultimo_hb) if ultimo_hb else None
    }


# ── Reportes ──────────────────────────────────────────────────────────────

@router.get("/admin/api/reportes")
async def listar_reportes(admin=Depends(require_admin)):
    with db() as conn:
        reportes = conn.execute("""
            SELECT r.*, u.nombre, u.email
            FROM reportes_balance r
            JOIN usuarios u ON u.id = r.usuario_id
            ORDER BY r.creado_en DESC
        """).fetchall()
    return [dict(r) for r in reportes]


@router.post("/admin/api/reportes/{rid}/pagado")
async def marcar_pagado(rid: int, req: MarcarPagadoRequest, admin=Depends(require_admin)):
    with db() as conn:
        reporte = conn.execute(
            "SELECT r.*, u.nombre, u.email, u.license_key FROM reportes_balance r JOIN usuarios u ON u.id=r.usuario_id WHERE r.id=?",
            (rid,)
        ).fetchone()
        if not reporte:
            raise HTTPException(status_code=404, detail="Reporte no encontrado.")

        conn.execute("UPDATE reportes_balance SET estado_pago='pagado' WHERE id=?", (rid,))
        usuario = conn.execute("SELECT * FROM usuarios WHERE email=?", (reporte["email"],)).fetchone()
        nueva_expiracion = (datetime.now(timezone.utc) + timedelta(days=30)).strftime("%Y-%m-%d %H:%M:%S")
        conn.execute("UPDATE usuarios SET estado='activa', expiracion=? WHERE id=?", (nueva_expiracion, usuario["id"]))

        mes_num = reporte["mes"]
        codigo_a_entregar = None
        nombre_mes_str = None

        codigo_row = conn.execute(
            "SELECT codigo FROM codigos_mensuales WHERE license_key=? AND numero_mes=? AND usado=0",
            (reporte["license_key"], mes_num)
        ).fetchone()
        if codigo_row:
            codigo_a_entregar = codigo_row["codigo"]
            nombre_mes_str = MESES[mes_num - 1]

    email_licencia_activada(
        reporte["nombre"], reporte["email"], nueva_expiracion,
        codigo_mes=codigo_a_entregar,
        nombre_mes=nombre_mes_str
    )
    logger.info(f"✅ Pago confirmado para {reporte['nombre']}. Licencia renovada. Código mes {mes_num} enviado.")
    return {
        "ok": True,
        "nueva_expiracion": nueva_expiracion,
        "codigo_enviado": codigo_a_entregar is not None
    }


@router.get("/admin/api/heartbeats/{uid}")
async def heartbeats_usuario(uid: int, admin=Depends(require_admin)):
    with db() as conn:
        logs = conn.execute(
            "SELECT * FROM heartbeat_log WHERE usuario_id=? ORDER BY ts DESC LIMIT 50", (uid,)
        ).fetchall()
    return [dict(l) for l in logs]


class TestEmailRequest(BaseModel):
    destinatario: Optional[str] = None


@router.get("/admin/api/test-smtp")
async def test_smtp_conexion(admin=Depends(require_admin)):
    from .email_service import SMTP_HOST, SMTP_PORT, SMTP_USER
    resultado = diagnosticar_smtp()
    return {
        "resultado": resultado,
        "host": SMTP_HOST,
        "port": SMTP_PORT,
        "usuario": SMTP_USER,
    }


@router.post("/admin/api/test-smtp")
async def enviar_email_test(req: TestEmailRequest, admin=Depends(require_admin)):
    from .email_service import ADMIN_EMAIL
    destino = req.destinatario or ADMIN_EMAIL
    asunto = "✅ Test de Email — Crypto Binance System IA"
    cuerpo = f"""
    <div style="font-family:Arial,sans-serif;max-width:500px;margin:auto;background:#0d1117;color:#c9d1d9;border-radius:10px;overflow:hidden">
      <div style="background:#161b22;padding:20px 28px;border-bottom:2px solid #3fb950">
        <h2 style="color:#3fb950;margin:0">✅ Email de Prueba</h2>
        <p style="color:#8b949e;margin:4px 0 0">Crypto Binance System IA — Sistema de Licencias</p>
      </div>
      <div style="padding:22px 28px">
        <p>Este es un email de prueba enviado desde el panel de administración.</p>
        <p style="color:#8b949e;margin-top:12px;font-size:13px">
          Si recibiste este mensaje, el sistema de emails está funcionando correctamente.<br>
          Destinatario: <b style="color:#58a6ff">{destino}</b>
        </p>
      </div>
    </div>"""
    enviado = enviar_email(destino, asunto, cuerpo)
    if enviado:
        return {"enviado": True, "destinatario": destino}
    else:
        return {"enviado": False, "error": "No se pudo enviar. Revisá los logs del servidor."}


@router.get("/admin/api/stats")
async def estadisticas(admin=Depends(require_admin)):
    with db() as conn:
        total_usuarios  = conn.execute("SELECT COUNT(*) FROM usuarios").fetchone()[0]
        activos         = conn.execute("SELECT COUNT(*) FROM usuarios WHERE estado='activa'").fetchone()[0]
        bloqueados      = conn.execute("SELECT COUNT(*) FROM usuarios WHERE estado='bloqueada'").fetchone()[0]
        expirados       = conn.execute("SELECT COUNT(*) FROM usuarios WHERE estado='expirada'").fetchone()[0]
        bots_corriendo  = conn.execute("SELECT COUNT(*) FROM usuarios WHERE bot_estado='corriendo'").fetchone()[0]
        pendientes      = conn.execute(
            "SELECT COUNT(*), SUM(monto_cobro) FROM reportes_balance WHERE estado_pago='pendiente' AND monto_cobro > 0"
        ).fetchone()
        total_cobrado   = conn.execute(
            "SELECT SUM(monto_cobro) FROM reportes_balance WHERE estado_pago='pagado'"
        ).fetchone()[0]
    return {
        "total_usuarios": total_usuarios,
        "activos": activos,
        "bloqueados": bloqueados,
        "expirados": expirados,
        "bots_corriendo": bots_corriendo,
        "cobros_pendientes": pendientes[0],
        "monto_pendiente": round(pendientes[1] or 0, 2),
        "total_cobrado_historico": round(total_cobrado or 0, 2)
    }

import logging
from datetime import datetime, timezone
from fastapi import APIRouter, Request, HTTPException
from pydantic import BaseModel
from typing import Optional
from .database import db
from .models import HeartbeatRequest, BalanceInicioRequest, BalanceFinRequest
from .auth import verificar_firma
from .email_service import email_reporte_mensual, MESES

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api", tags=["licencia"])


class ActivarCodigoRequest(BaseModel):
    license_key: str
    hwid: str
    codigo: str
    firma: str


def _get_usuario(conn, license_key: str):
    return conn.execute(
        "SELECT * FROM usuarios WHERE license_key = ?", (license_key,)
    ).fetchone()


def _registrar_heartbeat(conn, usuario_id, license_key, hwid, ip, resultado):
    conn.execute(
        "INSERT INTO heartbeat_log (usuario_id, license_key, hwid, ip, resultado) VALUES (?,?,?,?,?)",
        (usuario_id, license_key, hwid, ip, resultado)
    )


def _get_pending_command(conn, license_key: str):
    cmd = conn.execute(
        "SELECT id, command FROM bot_commands WHERE license_key=? AND ejecutado=0 ORDER BY ts DESC LIMIT 1",
        (license_key,)
    ).fetchone()
    if cmd:
        conn.execute("UPDATE bot_commands SET ejecutado=1 WHERE id=?", (cmd["id"],))
        return cmd["command"]
    return None


@router.post("/heartbeat")
async def heartbeat(req: HeartbeatRequest, request: Request):
    ip = request.client.host if request.client else "unknown"

    with db() as conn:
        usuario = _get_usuario(conn, req.license_key)

        if not usuario:
            _registrar_heartbeat(conn, None, req.license_key, req.hwid, ip, "KEY_INVALIDA")
            return {"autorizado": False, "mensaje": "Licencia no válida.", "comando": None}

        if not verificar_firma(req.license_key, f"{req.license_key}:{req.hwid}", req.firma):
            _registrar_heartbeat(conn, usuario["id"], req.license_key, req.hwid, ip, "FIRMA_INVALIDA")
            return {"autorizado": False, "mensaje": "Firma inválida.", "comando": None}

        if usuario["hwid"] and usuario["hwid"] != req.hwid:
            _registrar_heartbeat(conn, usuario["id"], req.license_key, req.hwid, ip, "HWID_MISMATCH")
            return {"autorizado": False, "mensaje": "Licencia vinculada a otro dispositivo.", "comando": None}

        if not usuario["hwid"]:
            conn.execute("UPDATE usuarios SET hwid = ? WHERE id = ?", (req.hwid, usuario["id"]))

        if usuario["estado"] != "activa":
            _registrar_heartbeat(conn, usuario["id"], req.license_key, req.hwid, ip, f"ESTADO_{usuario['estado'].upper()}")
            return {
                "autorizado": False,
                "mensaje": f"Licencia {usuario['estado']}. Verificá tu estado de pago.",
                "estado": usuario["estado"],
                "comando": None
            }

        expiracion = datetime.fromisoformat(usuario["expiracion"])
        ahora = datetime.now(timezone.utc).replace(tzinfo=None)

        if ahora > expiracion:
            conn.execute("UPDATE usuarios SET estado = 'expirada' WHERE id = ?", (usuario["id"],))
            _registrar_heartbeat(conn, usuario["id"], req.license_key, req.hwid, ip, "EXPIRADA")
            return {
                "autorizado": False,
                "mensaje": "Licencia vencida. Pendiente de renovación.",
                "estado": "expirada",
                "expiracion": usuario["expiracion"],
                "comando": None
            }

        comando = _get_pending_command(conn, req.license_key)

        if comando == "start":
            conn.execute("UPDATE usuarios SET bot_estado='corriendo' WHERE id=?", (usuario["id"],))
        elif comando == "stop":
            conn.execute("UPDATE usuarios SET bot_estado='detenido' WHERE id=?", (usuario["id"],))

        _registrar_heartbeat(conn, usuario["id"], req.license_key, req.hwid, ip, "OK")
        dias_restantes = (expiracion - ahora).days

        return {
            "autorizado": True,
            "mensaje": "Licencia activa.",
            "nombre": usuario["nombre"],
            "expiracion": usuario["expiracion"],
            "dias_restantes": dias_restantes,
            "comando": comando
        }


@router.post("/activar-mes")
async def activar_codigo_mensual(req: ActivarCodigoRequest, request: Request):
    """
    El cliente ingresa el código de activación mensual.
    Esto confirma automáticamente el pago y reactiva la licencia.
    """
    ip = request.client.host if request.client else "unknown"

    with db() as conn:
        usuario = _get_usuario(conn, req.license_key)
        if not usuario:
            return {"ok": False, "mensaje": "Licencia no válida."}

        if not verificar_firma(req.license_key, f"{req.license_key}:{req.hwid}", req.firma):
            return {"ok": False, "mensaje": "Firma inválida."}

        codigo_row = conn.execute(
            "SELECT * FROM codigos_mensuales WHERE license_key=? AND codigo=?",
            (req.license_key, req.codigo.strip().upper())
        ).fetchone()

        if not codigo_row:
            logger.warning(f"Código mensual inválido para {req.license_key} — código: {req.codigo} | IP: {ip}")
            return {"ok": False, "mensaje": "Código de activación inválido."}

        if codigo_row["usado"]:
            return {"ok": False, "mensaje": f"Este código ya fue utilizado el {codigo_row['usado_en']}."}

        mes_num = codigo_row["numero_mes"]

        # Marcar código como usado
        conn.execute(
            "UPDATE codigos_mensuales SET usado=1, usado_en=datetime('now') WHERE id=?",
            (codigo_row["id"],)
        )

        # Reactivar licencia y extender 30 días
        from datetime import datetime, timedelta, timezone
        nueva_expiracion = (datetime.now(timezone.utc) + timedelta(days=30)).strftime("%Y-%m-%d %H:%M:%S")
        conn.execute(
            "UPDATE usuarios SET estado='activa', expiracion=? WHERE id=?",
            (nueva_expiracion, usuario["id"])
        )

        # Marcar el reporte de balance del mes como pagado (confirmación automática)
        # FIX #12: la tabla reportes_balance usa columna "mes", no "numero_mes".
        # La primera consulta siempre retornaba None (columna inexistente),
        # causando un intento innecesario y la lógica entraba siempre al fallback.
        reporte = conn.execute(
            """SELECT id FROM reportes_balance
               WHERE usuario_id=? AND mes=? AND estado_pago='pendiente'
               ORDER BY creado_en DESC LIMIT 1""",
            (usuario["id"], mes_num)
        ).fetchone()
        if reporte:
            conn.execute(
                "UPDATE reportes_balance SET estado_pago='pagado', codigo_mes=? WHERE id=?",
                (req.codigo.strip().upper(), reporte["id"])
            )
            logger.info(f"💰 Reporte mes {mes_num} marcado como PAGADO automáticamente para {usuario['nombre']}")

        logger.info(f"✅ Código mes {mes_num} activado por {usuario['nombre']} ({req.license_key}) | Licencia hasta {nueva_expiracion}")

        return {
            "ok": True,
            "mensaje": f"Código del mes {mes_num} verificado. Pago confirmado. Bot reactivado.",
            "numero_mes": mes_num,
            "nueva_expiracion": nueva_expiracion
        }


@router.get("/cliente/info")
async def info_cliente(key: str):
    """Devuelve todos los datos del cliente para el panel web."""
    if not key or len(key) < 8:
        return {"ok": False, "error": "License key inválida."}
    with db() as conn:
        usuario = conn.execute(
            "SELECT id, nombre, email, license_key, estado, expiracion, creado_en, "
            "binance_email, verificado_binance, bot_estado FROM usuarios WHERE license_key=?",
            (key,)
        ).fetchone()
        if not usuario:
            return {"ok": False, "error": "Licencia no encontrada. Verificá que la key sea correcta."}

        codigos = conn.execute(
            "SELECT numero_mes, codigo, usado, usado_en FROM codigos_mensuales "
            "WHERE license_key=? ORDER BY numero_mes",
            (key,)
        ).fetchall()

        reportes = conn.execute(
            "SELECT mes, anio, saldo_inicial, saldo_final, ganancia_neta, monto_cobro, "
            "estado_pago, cerrado_en, total_trades, trades_ganados, trades_perdidos "
            "FROM reportes_balance WHERE usuario_id=? ORDER BY anio DESC, mes DESC",
            (usuario["id"],)
        ).fetchall()

        ahora = datetime.now(timezone.utc)
        try:
            exp = datetime.fromisoformat(usuario["expiracion"])
            dias_restantes = (exp.replace(tzinfo=None) - ahora.replace(tzinfo=None)).days
        except Exception:
            dias_restantes = 0

    return {
        "ok": True,
        "usuario": {
            "nombre":        usuario["nombre"],
            "email":         usuario["email"],
            "estado":        usuario["estado"],
            "expiracion":    usuario["expiracion"],
            "dias_restantes": dias_restantes,
            "creado_en":     usuario["creado_en"],
            "binance_email":     usuario["binance_email"] or "",
            "verificado_binance": bool(usuario["verificado_binance"]),
            "bot_estado":    usuario["bot_estado"] or "detenido",
        },
        "codigos":  [dict(c) for c in codigos],
        "reportes": [dict(r) for r in reportes],
    }


@router.post("/balance/inicio")
async def balance_inicio(req: BalanceInicioRequest):
    with db() as conn:
        usuario = _get_usuario(conn, req.license_key)
        if not usuario:
            raise HTTPException(status_code=403, detail="Licencia no válida.")
        datos_firma = f"{req.license_key}:{req.hwid}:{req.saldo}"
        if not verificar_firma(req.license_key, datos_firma, req.firma):
            raise HTTPException(status_code=403, detail="Firma inválida.")
        if usuario["hwid"] and usuario["hwid"] != req.hwid:
            raise HTTPException(status_code=403, detail="HWID no coincide.")

        ahora = datetime.now(timezone.utc)
        mes, anio = ahora.month, ahora.year
        existente = conn.execute(
            "SELECT id FROM reportes_balance WHERE usuario_id=? AND mes=? AND anio=?",
            (usuario["id"], mes, anio)
        ).fetchone()
        if existente:
            conn.execute("UPDATE reportes_balance SET saldo_inicial=?, firma=? WHERE id=?",
                         (req.saldo, req.firma, existente["id"]))
        else:
            conn.execute(
                "INSERT INTO reportes_balance (usuario_id, mes, anio, saldo_inicial, firma) VALUES (?,?,?,?,?)",
                (usuario["id"], mes, anio, req.saldo, req.firma)
            )

    return {"ok": True, "mensaje": f"Saldo inicial ${req.saldo:.2f} registrado."}


@router.post("/balance/fin")
async def balance_fin(req: BalanceFinRequest):
    with db() as conn:
        usuario = _get_usuario(conn, req.license_key)
        if not usuario:
            raise HTTPException(status_code=403, detail="Licencia no válida.")
        datos_firma = f"{req.license_key}:{req.hwid}:{req.saldo}"
        if not verificar_firma(req.license_key, datos_firma, req.firma):
            raise HTTPException(status_code=403, detail="Firma inválida.")

        ahora = datetime.now(timezone.utc)
        mes, anio = ahora.month, ahora.year
        reporte = conn.execute(
            "SELECT * FROM reportes_balance WHERE usuario_id=? AND mes=? AND anio=?",
            (usuario["id"], mes, anio)
        ).fetchone()
        if not reporte or reporte["saldo_inicial"] is None:
            raise HTTPException(status_code=400, detail="No hay saldo inicial registrado para este mes.")

        ganancia_neta = req.saldo - reporte["saldo_inicial"]
        monto_cobro = max(0.0, ganancia_neta * 0.30)

        codigo_mes_str = None
        if ganancia_neta > 0:
            siguiente_mes_num = (mes % 12) + 1
            codigo_row = conn.execute(
                "SELECT codigo FROM codigos_mensuales WHERE license_key=? AND numero_mes=? AND usado=0",
                (req.license_key, siguiente_mes_num)
            ).fetchone()
            if codigo_row:
                codigo_mes_str = codigo_row["codigo"]
                conn.execute(
                    "UPDATE reportes_balance SET codigo_mes=? WHERE id=?",
                    (codigo_mes_str, reporte["id"])
                )

        conn.execute("""UPDATE reportes_balance
            SET saldo_final=?, ganancia_neta=?, monto_cobro=?, estado_pago='pendiente',
                cerrado_en=datetime('now'),
                total_trades=COALESCE(?,total_trades),
                trades_ganados=COALESCE(?,trades_ganados),
                trades_perdidos=COALESCE(?,trades_perdidos)
            WHERE id=?""", (req.saldo, ganancia_neta, monto_cobro,
                            req.total_trades, req.trades_ganados, req.trades_perdidos,
                            reporte["id"]))

        if ganancia_neta > 0:
            conn.execute("UPDATE usuarios SET estado='bloqueada' WHERE id=?", (usuario["id"],))

        email_reporte_mensual(
            usuario["nombre"], usuario["email"],
            mes, anio, reporte["saldo_inicial"], req.saldo, ganancia_neta, monto_cobro,
            codigo_mes=codigo_mes_str
        )

    return {
        "ok": True,
        "ganancia_neta": ganancia_neta,
        "monto_cobro": monto_cobro,
        "bloqueada": ganancia_neta > 0,
        "mensaje": f"Mes cerrado. Comisión: ${monto_cobro:.2f}." if ganancia_neta > 0 else "Mes cerrado sin ganancia."
    }

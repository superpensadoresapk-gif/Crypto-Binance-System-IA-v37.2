import os
import json
import smtplib
import ssl
import logging
import socket
try:
    import requests as _requests
    _REQUESTS_OK = True
except ImportError:
    _REQUESTS_OK = False

from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

logger = logging.getLogger(__name__)

# ── Configuración ─────────────────────────────────────────────────────────────
# IMPORTANTE: SMTP_PASS ya NO tiene un valor por defecto hardcodeado.
# Antes tenía una contraseña de aplicación de Gmail real escrita en el código
# fuente — cualquiera con acceso al repo o al .exe compilado (con `strings` o
# un descompilador) podía leerla y enviar correos en nombre de esa cuenta.
# Ahora, si no hay SMTP_PASS configurado, el envío por SMTP queda deshabilitado
# (EMAIL_ENABLED=False) en vez de usar una credencial real embebida.
RESEND_API_KEY = os.environ.get("RESEND_API_KEY", "")
SMTP_HOST  = os.environ.get("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT  = int(os.environ.get("SMTP_PORT", "587"))
SMTP_USER  = os.environ.get("SMTP_USER", "")
SMTP_PASS  = os.environ.get("SMTP_PASS") or os.environ.get("SMTP_PASSWORD", "")
EMAIL_FROM = os.environ.get("EMAIL_FROM", SMTP_USER)
ADMIN_EMAIL = os.environ.get("ADMIN_EMAIL", "marketeradolfo@gmail.com")

# Proveedor: "resend" si hay API key, de lo contrario "smtp" directo a Gmail
if RESEND_API_KEY and _REQUESTS_OK:
    EMAIL_PROVIDER = "resend"
    EMAIL_ENABLED  = True
elif SMTP_USER and SMTP_PASS:
    EMAIL_PROVIDER = "smtp"
    EMAIL_ENABLED  = True
else:
    EMAIL_PROVIDER = "none"
    EMAIL_ENABLED  = False

MESES = ["Enero","Febrero","Marzo","Abril","Mayo","Junio",
         "Julio","Agosto","Septiembre","Octubre","Noviembre","Diciembre"]


# ── Diagnóstico SMTP ──────────────────────────────────────────────────────────

def diagnosticar_smtp() -> str:
    if EMAIL_PROVIDER == "resend":
        return "Proveedor activo: Resend (HTTP API) — SMTP no en uso."

    resultado = []
    resultado.append(f"Host: {SMTP_HOST} | Puerto preferido: {SMTP_PORT}")

    # Test DNS
    try:
        ip = socket.gethostbyname(SMTP_HOST)
        resultado.append(f"✅ DNS OK → {ip}")
    except Exception as e:
        resultado.append(f"❌ DNS FALLO: {e}")
        return "\n".join(resultado)

    # Test TCP puerto 587
    try:
        s = socket.create_connection((SMTP_HOST, 587), timeout=8)
        s.close()
        resultado.append("✅ Puerto 587 ABIERTO")
    except Exception as e:
        resultado.append(f"⚠️ Puerto 587 cerrado/bloqueado: {e}")

    # Test TCP puerto 465
    try:
        s = socket.create_connection((SMTP_HOST, 465), timeout=8)
        s.close()
        resultado.append("✅ Puerto 465 ABIERTO")
    except Exception as e:
        resultado.append(f"⚠️ Puerto 465 cerrado/bloqueado: {e}")

    # Test login SMTP
    try:
        with smtplib.SMTP(SMTP_HOST, 587, timeout=10) as s:
            s.ehlo()
            s.starttls()
            s.login(SMTP_USER, SMTP_PASS)
            resultado.append("✅ LOGIN SMTP OK — credenciales correctas")
        return "\n".join(resultado)
    except smtplib.SMTPAuthenticationError as e:
        resultado.append(f"❌ AUTH FALLO: {e}")
        resultado.append("👉 Verificá que tenés 2FA activado en Gmail y usás una Contraseña de Aplicación.")
    except Exception as e:
        resultado.append(f"❌ SMTP error: {type(e).__name__}: {e}")

    return "\n".join(resultado)


# ── Envío SMTP directo (Gmail) ────────────────────────────────────────────────

def _enviar_smtp(destinatario: str, asunto: str, cuerpo_html: str) -> bool:
    """
    Intenta enviar vía SMTP:
      1. smtp.gmail.com:587 con STARTTLS
      2. smtp.gmail.com:465 con SSL (fallback)
    """
    msg = MIMEMultipart("alternative")
    msg["Subject"] = asunto
    msg["From"]    = EMAIL_FROM
    msg["To"]      = destinatario
    msg.attach(MIMEText(cuerpo_html, "html", "utf-8"))
    raw = msg.as_string()

    # — Intento 1: puerto 587 STARTTLS —
    try:
        logger.info(f"📧 SMTP {SMTP_HOST}:587 STARTTLS → {destinatario}")
        with smtplib.SMTP(SMTP_HOST, 587, timeout=10) as s:
            s.ehlo()
            s.starttls()
            s.ehlo()
            s.login(SMTP_USER, SMTP_PASS)
            s.sendmail(EMAIL_FROM, [destinatario], raw)
        logger.info(f"✅ Email enviado (587) → {destinatario}: {asunto}")
        return True
    except smtplib.SMTPAuthenticationError as e:
        logger.error(f"❌ SMTP auth error (587): {e}")
        logger.error("👉 Verificá que tenés 2FA en Gmail y usás una Contraseña de Aplicación.")
        return False
    except (smtplib.SMTPRecipientsRefused, smtplib.SMTPSenderRefused) as e:
        logger.error(f"❌ SMTP destinatario/remitente rechazado: {e}")
        return False
    except OSError as e:
        logger.warning(f"⚠️ Puerto 587 no disponible: {e} — intentando puerto 465...")
    except Exception as e:
        logger.warning(f"⚠️ SMTP 587 falló ({type(e).__name__}: {e}) — intentando puerto 465...")

    # — Intento 2: puerto 465 SSL —
    try:
        logger.info(f"📧 SMTP {SMTP_HOST}:465 SSL → {destinatario}")
        ctx = ssl.create_default_context()
        with smtplib.SMTP_SSL(SMTP_HOST, 465, context=ctx, timeout=10) as s:
            s.login(SMTP_USER, SMTP_PASS)
            s.sendmail(EMAIL_FROM, [destinatario], raw)
        logger.info(f"✅ Email enviado (465) → {destinatario}: {asunto}")
        return True
    except smtplib.SMTPAuthenticationError as e:
        logger.error(f"❌ SMTP auth error (465): {e}")
        logger.error("👉 Verificá que tenés 2FA en Gmail y usás una Contraseña de Aplicación.")
        return False
    except Exception as e:
        logger.error(f"❌ SMTP 465 también falló: {type(e).__name__}: {e}")
        return False


# ── Envío via Resend HTTP API (fallback para Replit cloud) ────────────────────

def _enviar_resend(destinatario: str, asunto: str, cuerpo_html: str) -> bool:
    if not RESEND_API_KEY or not _REQUESTS_OK:
        return False
    try:
        from_addr = EMAIL_FROM if "@" in EMAIL_FROM else f"Crypto Binance System IA <{EMAIL_FROM}>"
        resp = _requests.post(
            "https://api.resend.com/emails",
            headers={"Authorization": f"Bearer {RESEND_API_KEY}", "Content-Type": "application/json"},
            data=json.dumps({"from": from_addr, "to": [destinatario], "subject": asunto, "html": cuerpo_html}),
            timeout=20,
        )
        if resp.status_code in (200, 201):
            logger.info(f"✅ Resend OK → {destinatario} | id={resp.json().get('id','?')}")
            return True
        logger.error(f"❌ Resend HTTP {resp.status_code}: {resp.text[:200]}")
        return False
    except Exception as e:
        logger.error(f"❌ Resend error: {type(e).__name__}: {e}")
        return False


# ── Función pública principal ─────────────────────────────────────────────────

def enviar_email(destinatario: str, asunto: str, cuerpo_html: str) -> bool:
    if not EMAIL_ENABLED:
        logger.warning(f"📧 Email desactivado. No se envía: {asunto} → {destinatario}")
        return False

    logger.info(f"📧 [{EMAIL_PROVIDER.upper()}] Enviando a '{destinatario}' | '{asunto}'")

    if EMAIL_PROVIDER == "resend":
        ok = _enviar_resend(destinatario, asunto, cuerpo_html)
        if not ok:
            logger.warning("⚠️ Resend falló, intentando SMTP directo...")
            ok = _enviar_smtp(destinatario, asunto, cuerpo_html)
        return ok
    else:
        return _enviar_smtp(destinatario, asunto, cuerpo_html)


# ── Tabla de códigos HTML ─────────────────────────────────────────────────────

def _tabla_codigos_html(codigos: list[dict]) -> str:
    filas = ""
    for c in codigos:
        mes_nombre = MESES[c["numero_mes"] - 1]
        bg = "background:#161b22;" if c["numero_mes"] % 2 == 0 else ""
        filas += f"""
          <tr style="{bg}">
            <td style="padding:8px 12px;color:#8b949e;width:30%">Mes {c['numero_mes']} — {mes_nombre}</td>
            <td style="padding:8px 12px;font-family:monospace;font-size:13px;color:#3fb950;letter-spacing:1px">{c['codigo']}</td>
          </tr>"""
    return f"""
    <table style="width:100%;border-collapse:collapse;border:1px solid #30363d;border-radius:8px;overflow:hidden;margin-top:8px">
      <thead>
        <tr style="background:#21262d">
          <th style="padding:10px 12px;text-align:left;color:#8b949e;font-size:12px;text-transform:uppercase;letter-spacing:.5px">Mes</th>
          <th style="padding:10px 12px;text-align:left;color:#8b949e;font-size:12px;text-transform:uppercase;letter-spacing:.5px">Código de Activación</th>
        </tr>
      </thead>
      <tbody>{filas}</tbody>
    </table>"""


# ── Emails al ADMIN ───────────────────────────────────────────────────────────

def email_nuevo_cliente_admin(nombre, email, binance_email,
                               license_key, expiracion,
                               codigos_mensuales: list[dict] = None):
    asunto = f"🆕 Nuevo Cliente Crypto Binance System IA: {nombre}"
    seccion_codigos = ""
    if codigos_mensuales:
        tabla = _tabla_codigos_html(codigos_mensuales)
        seccion_codigos = f"""
        <div style="margin-top:24px">
          <h3 style="color:#f0b90b;margin:0 0 10px;font-size:15px">🔑 12 Códigos de Activación Mensual</h3>
          <p style="color:#8b949e;font-size:12px;margin-bottom:8px">
            Entregar al cliente el código correspondiente a cada mes DESPUÉS de confirmar el pago del 30% de ganancia neta.
          </p>
          {tabla}
        </div>"""
    cuerpo = f"""
    <div style="font-family:Arial,sans-serif;max-width:680px;margin:auto;background:#0d1117;color:#c9d1d9;border-radius:10px;overflow:hidden">
      <div style="background:#161b22;padding:20px 30px;border-bottom:2px solid #f0b90b">
        <h2 style="color:#f0b90b;margin:0">🆕 Nuevo Cliente Registrado</h2>
        <p style="color:#8b949e;margin:4px 0 0">Crypto Binance System IA — Sistema de Licencias Binance</p>
      </div>
      <div style="padding:24px 30px">
        <h3 style="color:#58a6ff;margin:0 0 16px">Datos del Cliente</h3>
        <table style="width:100%;border-collapse:collapse">
          <tr><td style="padding:8px;color:#8b949e;width:40%">Nombre</td><td style="padding:8px"><b>{nombre}</b></td></tr>
          <tr style="background:#161b22"><td style="padding:8px;color:#8b949e">Email personal</td><td style="padding:8px">{email}</td></tr>
          <tr><td style="padding:8px;color:#8b949e">Email cuenta Binance</td><td style="padding:8px"><b style="color:#f0b90b">{binance_email}</b></td></tr>
          <tr style="background:#161b22"><td style="padding:8px;color:#8b949e">License Key</td><td style="padding:8px;font-family:monospace;font-size:12px;color:#58a6ff">{license_key}</td></tr>
          <tr><td style="padding:8px;color:#8b949e">Período de prueba</td><td style="padding:8px">{expiracion}</td></tr>
        </table>
        {seccion_codigos}
        <div style="margin-top:20px;background:#161b22;border:1px solid #f0b90b44;border-radius:8px;padding:14px">
          <p style="margin:0;color:#8b949e;font-size:13px">
            ⚠️ <b style="color:#f0b90b">Importante:</b> Guardá los 12 códigos mensuales. 
            Al cierre de cada mes, el bot enviará el reporte de P&L. 
            Después de confirmar el pago del <b>30% de ganancia neta</b>, 
            entregá el código del mes siguiente al cliente para reactivar el bot.
          </p>
        </div>
      </div>
    </div>"""
    return enviar_email(ADMIN_EMAIL, asunto, cuerpo)


def email_inicio_bot_admin(nombre, email, binance_email, balance, license_key):
    asunto = f"▶️ Bot INICIADO: {nombre}"
    cuerpo = f"""
    <div style="font-family:Arial,sans-serif;max-width:640px;margin:auto;background:#0d1117;color:#c9d1d9;border-radius:10px;overflow:hidden">
      <div style="background:#161b22;padding:20px 30px;border-bottom:2px solid #58a6ff">
        <h2 style="color:#58a6ff;margin:0">▶️ Bot Iniciado Remotamente</h2>
        <p style="color:#8b949e;margin:4px 0 0">Crypto Binance System IA — Control Remoto</p>
      </div>
      <div style="padding:24px 30px">
        <table style="width:100%;border-collapse:collapse">
          <tr><td style="padding:8px;color:#8b949e;width:40%">Cliente</td><td style="padding:8px"><b>{nombre}</b></td></tr>
          <tr style="background:#161b22"><td style="padding:8px;color:#8b949e">Email</td><td style="padding:8px">{email}</td></tr>
          <tr><td style="padding:8px;color:#8b949e">Cuenta Binance</td><td style="padding:8px"><b>{binance_email}</b></td></tr>
          <tr style="background:#161b22"><td style="padding:8px;color:#8b949e">Balance actual</td><td style="padding:8px;color:#3fb950"><b>${balance:.2f}</b></td></tr>
          <tr><td style="padding:8px;color:#8b949e">License Key</td><td style="padding:8px;font-family:monospace;font-size:12px">{license_key}</td></tr>
        </table>
      </div>
    </div>"""
    return enviar_email(ADMIN_EMAIL, asunto, cuerpo)


# ── Emails al CLIENTE ─────────────────────────────────────────────────────────

def email_bienvenida_cliente(nombre, email, license_key, expiracion,
                              codigos_mensuales: list[dict] = None):
    """
    Email de bienvenida al cliente.
    - Incluye: bienvenida, licencia global, cómo funciona el sistema (30% comisión), cómo solicitar la activación.
    - NO incluye los 12 códigos mensuales (esos solo van al admin).
    - Los códigos mensuales se entregan UNO POR UNO después de confirmar el pago mensual.
    """
    asunto = "🎉 Bienvenido a Crypto Binance System IA — Tu Licencia Global"
    cuerpo = f"""
    <div style="font-family:Arial,sans-serif;max-width:660px;margin:auto;background:#0d1117;color:#c9d1d9;border-radius:10px;overflow:hidden">

      <!-- HEADER -->
      <div style="background:linear-gradient(135deg,#161b22,#1c2128);padding:28px 30px 24px;border-bottom:3px solid #f0b90b;text-align:center">
        <div style="font-size:2.5rem;margin-bottom:8px">₿</div>
        <h2 style="color:#f0b90b;margin:0;font-size:20px;font-weight:900;letter-spacing:.3px">Crypto Binance System IA</h2>
        <p style="color:#8b949e;margin:6px 0 0;font-size:13px">Sistema de Trading Automatizado con Inteligencia Artificial</p>
      </div>

      <!-- BIENVENIDA -->
      <div style="padding:28px 30px 0">
        <div style="text-align:center;margin-bottom:24px">
          <div style="font-size:2rem;margin-bottom:10px">🎉</div>
          <h3 style="color:#c9d1d9;font-size:17px;margin:0 0 8px">¡Bienvenido al sistema, <span style="color:#f0b90b">{nombre}</span>!</h3>
          <p style="color:#8b949e;font-size:13px;line-height:1.6;max-width:480px;margin:0 auto">
            Tu registro fue procesado exitosamente. A continuación encontrarás tu <b style="color:#c9d1d9">Licencia Global</b> 
            y todo lo que necesitas para comenzar.
          </p>
        </div>

        <!-- LICENCIA GLOBAL -->
        <div style="background:#161b22;border:2px solid #f0b90b;border-radius:10px;padding:20px;margin-bottom:20px;text-align:center">
          <p style="font-size:11px;color:#8b949e;margin:0 0 10px;text-transform:uppercase;letter-spacing:.8px;font-weight:700">
            🔐 Tu Licencia Global
          </p>
          <div style="background:#0d1117;border-radius:8px;padding:14px 20px;margin-bottom:8px">
            <p style="font-family:monospace;font-size:14px;color:#f0b90b;word-break:break-all;margin:0;letter-spacing:1.5px;font-weight:700">
              {license_key}
            </p>
          </div>
          <p style="color:#8b949e;font-size:12px;margin:0">
            Esta licencia identifica tu cuenta de forma permanente. <b style="color:#c9d1d9">Guárdala en un lugar seguro.</b>
          </p>
        </div>

        <!-- CÓMO FUNCIONA -->
        <div style="background:#161b22;border:1px solid #30363d;border-radius:10px;padding:20px;margin-bottom:20px">
          <p style="margin:0 0 14px;font-size:14px;color:#f0b90b;font-weight:800">
            💡 ¿Cómo funciona el sistema?
          </p>
          <div style="display:flex;flex-direction:column;gap:0">

            <div style="display:flex;gap:14px;align-items:flex-start;padding:12px 0;border-bottom:1px solid #21262d">
              <div style="background:#f0b90b22;color:#f0b90b;border-radius:50%;width:26px;height:26px;display:flex;align-items:center;justify-content:center;font-weight:900;font-size:13px;flex-shrink:0;text-align:center;line-height:26px">1</div>
              <div>
                <p style="margin:0 0 3px;color:#c9d1d9;font-size:13px;font-weight:700">Configura tus API Keys de Binance</p>
                <p style="margin:0;color:#8b949e;font-size:12px;line-height:1.5">
                  Ingresa tus claves de Binance (SPOT + Futuros) en el panel de configuración del bot. 
                  El sistema opera con tu cuenta de forma automática.
                </p>
              </div>
            </div>

            <div style="display:flex;gap:14px;align-items:flex-start;padding:12px 0;border-bottom:1px solid #21262d">
              <div style="background:#58a6ff22;color:#58a6ff;border-radius:50%;width:26px;height:26px;display:flex;align-items:center;justify-content:center;font-weight:900;font-size:13px;flex-shrink:0;text-align:center;line-height:26px">2</div>
              <div>
                <p style="margin:0 0 3px;color:#c9d1d9;font-size:13px;font-weight:700">El bot opera automáticamente</p>
                <p style="margin:0;color:#8b949e;font-size:12px;line-height:1.5">
                  La IA analiza el mercado y ejecuta operaciones en Binance (Spot y Futuros) 
                  de forma autónoma las 24 horas del día, los 7 días de la semana.
                </p>
              </div>
            </div>

            <div style="display:flex;gap:14px;align-items:flex-start;padding:12px 0;border-bottom:1px solid #21262d">
              <div style="background:#3fb95022;color:#3fb950;border-radius:50%;width:26px;height:26px;display:flex;align-items:center;justify-content:center;font-weight:900;font-size:13px;flex-shrink:0;text-align:center;line-height:26px">3</div>
              <div>
                <p style="margin:0 0 3px;color:#c9d1d9;font-size:13px;font-weight:700">Reporte mensual y comisión del 30%</p>
                <p style="margin:0;color:#8b949e;font-size:12px;line-height:1.5">
                  Al cierre de cada mes recibirás un reporte con las ganancias netas. 
                  La comisión es el <b style="color:#f0b90b">30% de la ganancia neta mensual</b>. 
                  Si el mes no genera ganancias, <b style="color:#3fb950">no se cobra nada</b>.
                </p>
              </div>
            </div>

            <div style="display:flex;gap:14px;align-items:flex-start;padding:12px 0;border-bottom:1px solid #21262d">
              <div style="background:#d2992222;color:#d29922;border-radius:50%;width:26px;height:26px;display:flex;align-items:center;justify-content:center;font-weight:900;font-size:13px;flex-shrink:0;text-align:center;line-height:26px">4</div>
              <div>
                <p style="margin:0 0 3px;color:#c9d1d9;font-size:13px;font-weight:700">Solicita la activación mensual</p>
                <p style="margin:0;color:#8b949e;font-size:12px;line-height:1.5">
                  Cada mes, luego de confirmar tu pago por WhatsApp con <b style="color:#c9d1d9">Marketeradolfo</b>, 
                  recibirás el <b style="color:#f0b90b">código de activación del mes siguiente</b> para reactivar el bot.
                </p>
              </div>
            </div>

            <div style="display:flex;gap:14px;align-items:flex-start;padding:12px 0">
              <div style="background:#bc8cff22;color:#bc8cff;border-radius:50%;width:26px;height:26px;display:flex;align-items:center;justify-content:center;font-weight:900;font-size:13px;flex-shrink:0;text-align:center;line-height:26px">5</div>
              <div>
                <p style="margin:0 0 3px;color:#c9d1d9;font-size:13px;font-weight:700">Continúa creciendo mes a mes</p>
                <p style="margin:0;color:#8b949e;font-size:12px;line-height:1.5">
                  El sistema usa interés compuesto — reinvierte las ganancias automáticamente para 
                  maximizar el rendimiento acumulado a lo largo del tiempo.
                </p>
              </div>
            </div>

          </div>
        </div>

        <!-- CÓMO SOLICITAR ACTIVACIÓN -->
        <div style="background:rgba(240,185,11,.05);border:1px solid rgba(240,185,11,.3);border-radius:10px;padding:20px;margin-bottom:20px">
          <p style="margin:0 0 12px;font-size:14px;color:#f0b90b;font-weight:800">
            ⚡ ¿Cómo solicitar tu activación mensual?
          </p>
          <p style="margin:0 0 14px;color:#8b949e;font-size:13px;line-height:1.6">
            Al inicio de cada mes, una vez confirmado el pago del <b style="color:#f0b90b">30% de la ganancia neta</b>, 
            contacta a través de WhatsApp para solicitar tu código de activación:
          </p>
          <ol style="margin:0 0 16px;padding-left:18px;color:#8b949e;font-size:13px;line-height:2">
            <li>Envía el <b style="color:#c9d1d9">comprobante de pago</b> por WhatsApp</li>
            <li>El equipo confirma el pago y te envía el <b style="color:#f0b90b">código del mes</b></li>
            <li>Ingresa el código en el panel del bot para reactivarlo</li>
            <li>El bot retoma operaciones automáticamente en minutos</li>
          </ol>
          <div style="text-align:center">
            <a href="https://wa.me/5492966605374?text=Hola%2C+quiero+solicitar+mi+activaci%C3%B3n+mensual.+Mi+licencia+es%3A+{license_key}"
               style="display:inline-block;background:#25D366;color:#fff;text-decoration:none;
                      padding:12px 28px;border-radius:8px;font-weight:700;font-size:14px;letter-spacing:.3px">
              💬 Solicitar Activación por WhatsApp
            </a>
          </div>
        </div>

        <!-- CONFIGURACIÓN API -->
        <div style="background:#161b22;border:1px solid #30363d;border-radius:10px;padding:18px;margin-bottom:24px">
          <p style="margin:0 0 10px;font-size:13px;color:#58a6ff;font-weight:700">⚙️ Primeros pasos — Configura tus API Keys</p>
          <ol style="margin:0;padding-left:18px;color:#8b949e;font-size:12px;line-height:2.1">
            <li>Abre el dashboard del bot y ve a la pestaña <b style="color:#58a6ff">🔑 API Config</b></li>
            <li>Inicia sesión con tus credenciales de administrador</li>
            <li>Ingresa tus API Keys de Binance Real</li>
            <li>Haz clic en <b style="color:#f0b90b">Probar Conexión</b> para verificar que todo funciona</li>
            <li>¡Listo! El bot comenzará a operar automáticamente</li>
          </ol>
        </div>

        <!-- FOOTER -->
        <div style="border-top:1px solid #21262d;padding-top:18px;margin-bottom:28px;text-align:center">
          <p style="color:#8b949e;font-size:12px;margin:0 0 8px">
            ¿Tienes dudas? Estamos disponibles para ayudarte.
          </p>
          <a href="https://wa.me/5492966605374"
             style="color:#25D366;font-size:13px;font-weight:700;text-decoration:none">
            💬 wa.me/5492966605374
          </a>
          <p style="color:#8b949e;font-size:11px;margin:14px 0 0">
            © {__import__('datetime').datetime.now().year} Crypto Binance System IA — Todos los derechos reservados
          </p>
        </div>

      </div>
    </div>"""
    return enviar_email(email, asunto, cuerpo)


def email_reporte_mensual(nombre, email, mes, anio,
                          saldo_inicial, saldo_final,
                          ganancia_neta, monto_cobro,
                          codigo_mes: str = None):
    nombre_mes = MESES[mes - 1]
    if ganancia_neta <= 0:
        asunto = f"Reporte Mensual {nombre_mes} {anio} — Sin ganancia registrada"
        cuerpo = f"""
        <div style="font-family:Arial,sans-serif;max-width:600px;margin:auto;background:#0d1117;color:#c9d1d9;border-radius:10px;overflow:hidden">
          <div style="background:#161b22;padding:20px 30px;border-bottom:1px solid #30363d">
            <h2 style="color:#58a6ff;margin:0">📊 Reporte Mensual — Crypto Binance System IA</h2>
            <p style="color:#8b949e;margin:4px 0 0">{nombre_mes} {anio}</p>
          </div>
          <div style="padding:24px 30px">
            <p>Hola <b>{nombre}</b>, el mes de {nombre_mes} {anio} no registró ganancia neta positiva. <b>No se genera cobro.</b></p>
            <table style="width:100%;border-collapse:collapse;margin:16px 0">
              <tr><td style="padding:10px;border-bottom:1px solid #30363d;color:#8b949e">Saldo inicial</td><td style="padding:10px;text-align:right"><b>${saldo_inicial:.2f}</b></td></tr>
              <tr><td style="padding:10px;color:#8b949e">Saldo final</td><td style="padding:10px;text-align:right"><b>${saldo_final:.2f}</b></td></tr>
            </table>
            <p style="color:#3fb950;margin-top:12px">✅ Tu bot continuará operando el próximo mes sin necesidad de reactivación.</p>
          </div>
        </div>"""
    else:
        seccion_codigo = ""
        if codigo_mes:
            seccion_codigo = f"""
            <div style="background:rgba(63,185,80,.08);border:1px solid #3fb950;border-radius:8px;padding:16px;margin-top:16px">
              <p style="margin:0 0 8px;color:#3fb950;font-weight:bold">🔑 Tu código de activación para el próximo mes:</p>
              <p style="font-family:monospace;font-size:18px;color:#3fb950;text-align:center;letter-spacing:2px;margin:0">{codigo_mes}</p>
              <p style="margin:8px 0 0;color:#8b949e;font-size:12px;text-align:center">Ingresá este código en el bot después de confirmar el pago</p>
            </div>"""
        asunto = f"Reporte Mensual {nombre_mes} {anio} — Comisión: ${monto_cobro:.2f} USD"
        cuerpo = f"""
        <div style="font-family:Arial,sans-serif;max-width:600px;margin:auto;background:#0d1117;color:#c9d1d9;border-radius:10px;overflow:hidden">
          <div style="background:#161b22;padding:20px 30px;border-bottom:1px solid #30363d">
            <h2 style="color:#58a6ff;margin:0">📊 Reporte Mensual — Crypto Binance System IA</h2>
            <p style="color:#8b949e;margin:4px 0 0">{nombre_mes} {anio}</p>
          </div>
          <div style="padding:24px 30px">
            <p>Hola <b>{nombre}</b>, el mes de {nombre_mes} {anio} ha concluido.</p>
            <table style="width:100%;border-collapse:collapse;margin:16px 0">
              <tr><td style="padding:10px;border-bottom:1px solid #30363d;color:#8b949e">Saldo inicial</td><td style="padding:10px;text-align:right"><b>${saldo_inicial:.2f}</b></td></tr>
              <tr><td style="padding:10px;border-bottom:1px solid #30363d;color:#8b949e">Saldo final</td><td style="padding:10px;text-align:right"><b>${saldo_final:.2f}</b></td></tr>
              <tr><td style="padding:10px;border-bottom:1px solid #30363d;color:#8b949e">Ganancia neta</td><td style="padding:10px;text-align:right;color:#3fb950"><b>+${ganancia_neta:.2f}</b></td></tr>
              <tr style="background:#161b22"><td style="padding:12px;color:#d29922;font-weight:bold">Comisión del 30%</td><td style="padding:12px;text-align:right;font-size:20px;font-weight:900;color:#d29922"><b>${monto_cobro:.2f} USD</b></td></tr>
            </table>
            <div style="background:rgba(248,81,73,.1);border:1px solid #f85149;border-radius:8px;padding:16px">
              <p style="margin:0;color:#f85149;font-weight:bold">⚠️ Bot pausado hasta confirmar el pago de ${monto_cobro:.2f} USD.</p>
              <p style="margin:8px 0 0;color:#8b949e;font-size:13px">Una vez confirmado el pago, recibirás el código de activación para el próximo mes.</p>
            </div>
            {seccion_codigo}
          </div>
        </div>"""
    return enviar_email(email, asunto, cuerpo)


def email_licencia_activada(nombre, email, expiracion, codigo_mes: str = None, nombre_mes: str = None):
    asunto = "✅ Pago Confirmado — Código de Activación Mensual"
    seccion_codigo = ""
    if codigo_mes and nombre_mes:
        seccion_codigo = f"""
        <div style="background:rgba(63,185,80,.1);border:2px solid #3fb950;border-radius:10px;padding:20px;margin:20px 0;text-align:center">
          <p style="margin:0 0 6px;color:#8b949e;font-size:13px">Código de activación — {nombre_mes}</p>
          <p style="font-family:monospace;font-size:24px;color:#3fb950;font-weight:900;letter-spacing:3px;margin:0">{codigo_mes}</p>
          <p style="margin:10px 0 0;color:#8b949e;font-size:12px">Ingresá este código en el bot para reactivarlo</p>
        </div>"""
    cuerpo = f"""
    <div style="font-family:Arial,sans-serif;max-width:600px;margin:auto;background:#0d1117;color:#c9d1d9;border-radius:10px;overflow:hidden">
      <div style="background:#161b22;padding:20px 30px;border-bottom:1px solid #3fb950">
        <h2 style="color:#3fb950;margin:0">✅ Pago Confirmado</h2>
        <p style="color:#8b949e;margin:4px 0 0">Crypto Binance System IA — Activación Mensual</p>
      </div>
      <div style="padding:24px 30px">
        <p>Hola <b>{nombre}</b>, tu pago fue confirmado. ¡Gracias!</p>
        {seccion_codigo}
        <div style="background:#161b22;border:1px solid #30363d;border-radius:8px;padding:14px;margin-top:16px">
          <p style="margin:0;font-size:13px;color:#8b949e">Nueva fecha de vencimiento: <b style="color:#c9d1d9">{expiracion}</b></p>
        </div>
        <p style="margin-top:14px;font-size:13px;color:#8b949e">Tu bot reanudará operaciones después de ingresar el código (máx. 15 minutos).</p>
      </div>
    </div>"""
    return enviar_email(email, asunto, cuerpo)

"""
Email Service — Notificaciones de registro y reporte mensual
Destino: marketeradolfo@gmail.com
SMTP: configura SMTP_USER + SMTP_PASSWORD en .env o variables de entorno
"""
import os
import json
import logging
import smtplib
import threading
from datetime import datetime, timezone
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional, List, Dict
logger = logging.getLogger('EmailService')
SMTP_HOST = os.environ.get('SMTP_HOST', 'smtp.gmail.com')
SMTP_PORT = int(os.environ.get('SMTP_PORT', '587'))
SMTP_USER = os.environ.get('SMTP_USER', 'marketeradolfo@gmail.com')
SMTP_PASS = os.environ.get('SMTP_PASSWORD') or os.environ.get('SMTP_PASS', '')  # nunca en el código
ADMIN_EMAIL = os.environ.get('ADMIN_EMAIL', 'marketeradolfo@gmail.com')
BRAND_COLOR = '#f0b90b'
BRAND_GREEN = '#0ecb81'
BRAND_RED = '#f6465d'
BRAND_BG = '#0a0e1a'
BRAND_CARD = '#111827'
BRAND_BORDER = '#1e2d4a'
TIER_PRICES = {'Demo': 0, 'Real': 29}
TIER_COLORS = {'Demo': '#94a3b8', 'Real': '#f0b90b'}

class EmailService:

    def __init__(self):
        self.enabled = bool(SMTP_USER and SMTP_PASS)
        if self.enabled:
            logger.info(f'EmailService listo | SMTP={SMTP_HOST}:{SMTP_PORT} | admin={ADMIN_EMAIL}')
        else:
            logger.warning('EmailService: SMTP no configurado. Agrega SMTP_USER y SMTP_PASSWORD en .env.')

    def _send(self, to: str, subject: str, html: str) -> bool:
        if not self.enabled:
            logger.info(f'[EMAIL MOCK] Para: {to} | Asunto: {subject}')
            return False
        try:
            msg = MIMEMultipart('alternative')
            msg['Subject'] = subject
            msg['From'] = f'Crypto Binance System IA <{SMTP_USER}>'
            msg['To'] = to
            msg.attach(MIMEText(html, 'html', 'utf-8'))
            with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15) as server:
                server.ehlo()
                server.starttls()
                server.login(SMTP_USER, SMTP_PASS)
                server.sendmail(SMTP_USER, [to], msg.as_string())
            logger.info(f'Email enviado a {to}: {subject}')
            return True
        except Exception as e:
            logger.error(f'Error enviando email a {to}: {e}')
            return False

    def _send_async(self, to, subject, html):
        t = threading.Thread(target=self._send, args=(to, subject, html), daemon=True)
        t.start()

    def _base_html(self, body: str, title: str='Crypto Binance System IA') -> str:
        return f"""<!DOCTYPE html>\n<html lang="es">\n<head>\n<meta charset="UTF-8">\n<meta name="viewport" content="width=device-width,initial-scale=1">\n<title>{title}</title>\n</head>\n<body style="margin:0;padding:0;background:#0a0e1a;font-family:'Segoe UI',Arial,sans-serif;">\n<div style="max-width:640px;margin:0 auto;padding:20px;">\n\n  <!-- Header -->\n  <div style="background:#111827;border:1px solid #1e2d4a;border-radius:12px;padding:28px 32px;text-align:center;margin-bottom:20px;">\n    <div style="font-size:2rem;margin-bottom:8px;">₿</div>\n    <div style="font-size:1.4rem;font-weight:800;color:#f0b90b;">Crypto Binance System IA</div>\n    <div style="color:#94a3b8;font-size:0.9rem;margin-top:4px;">Sistema de Trading Binance Automatizado</div>\n  </div>\n\n  <!-- Body -->\n  {body}\n\n  <!-- Footer -->\n  <div style="text-align:center;padding:20px;color:#94a3b8;font-size:0.78rem;">\n    © {datetime.now(timezone.utc).year} Crypto Binance System IA — Todos los derechos reservados<br>\n    Este es un email automático del sistema de gestión de licencias.\n  </div>\n</div>\n</body>\n</html>"""

    def _card(self, content: str, border_color: str='#1e2d4a') -> str:
        return f'<div style="background:#111827;border:1px solid {border_color};border-radius:10px;padding:24px;margin-bottom:16px;">{content}</div>'

    def _badge(self, text: str, color: str) -> str:
        return f'<span style="background:{color}22;color:{color};padding:3px 10px;border-radius:20px;font-size:0.78rem;font-weight:700;border:1px solid {color}44;">{text}</span>'

    def _row(self, label: str, value: str) -> str:
        return f'<tr>\n          <td style="padding:8px 0;color:#94a3b8;font-size:0.85rem;width:40%;">{label}</td>\n          <td style="padding:8px 0;color:#e2e8f0;font-size:0.85rem;font-weight:600;">{value}</td>\n        </tr>'

    def notify_new_registration(self, reg: Dict) -> bool:
        """Email al admin cuando alguien se registra."""
        plan = reg.get('plan', '—')
        color = TIER_COLORS.get(plan, '#94a3b8')
        price = TIER_PRICES.get(plan, 0)
        now_str = datetime.now(timezone.utc).strftime('%d/%m/%Y %H:%M UTC')
        body = self._card(f"""\n          <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:20px;">\n            <div>\n              <div style="font-size:1.2rem;font-weight:800;color:#e2e8f0;">🆕 Nuevo Registro</div>\n              <div style="color:#94a3b8;font-size:0.85rem;margin-top:2px;">{now_str}</div>\n            </div>\n            {self._badge(plan, color)}\n          </div>\n          <table style="width:100%;border-collapse:collapse;">\n            {self._row('Nombre', reg.get('name', '—'))}\n            {self._row('Email', reg.get('email', '—'))}\n            {self._row('País', reg.get('country', '—'))}\n            {self._row('WhatsApp', reg.get('whatsapp', '—') or '—')}\n            {self._row('Plan solicitado', plan + (f' (${price}/mes)' if price else ' (Gratis)'))}\n            {self._row('Mensaje', reg.get('message', '—') or '—')}\n            {self._row('Fuente', reg.get('source', '—') or '—')}\n            {self._row('Machine ID', f"<code style='background:#1a2236;padding:2px 6px;border-radius:4px;font-size:0.78rem;'>{reg.get('machine_id', '—')}</code>")}\n            {self._row('ID Registro', f"<code style='background:#1a2236;padding:2px 6px;border-radius:4px;font-size:0.78rem;'>{reg.get('id', '—')}</code>")}\n          </table>\n        """, border_color=color)
        quick_action = self._card(f"""\n          <div style="font-size:0.9rem;font-weight:700;color:#f0b90b;margin-bottom:12px;">⚡ Acción Rápida</div>\n          <div style="color:#94a3b8;font-size:0.84rem;margin-bottom:10px;">\n            Para activar la licencia de <b style="color:#e2e8f0;">{reg.get('name', '')}</b>, \n            genera una clave y envíala a <b style="color:#f0b90b;">{reg.get('email', '')}</b>.\n          </div>\n          <div style="background:#1a2236;border-radius:8px;padding:12px;font-family:monospace;font-size:0.82rem;color:#0ecb81;">\n            Formato clave sugerido: {plan}-{datetime.now(timezone.utc).strftime('%Y%m')}-XXXX-XXXX\n          </div>\n        """)
        html = self._base_html(body + quick_action, f'Nuevo Registro — {plan}')
        subject = f"🆕 Crypto Binance System IA — Nuevo registro {plan}: {reg.get('name', 'Anónimo')}"
        self._send_async(ADMIN_EMAIL, subject, html)
        return True

    def notify_activation(self, reg: Dict, tier: str, key_masked: str='') -> bool:
        """Email al admin cuando una licencia es activada."""
        color = TIER_COLORS.get(tier, '#94a3b8')
        price = TIER_PRICES.get(tier, 0)
        now_str = datetime.now(timezone.utc).strftime('%d/%m/%Y %H:%M UTC')
        body = self._card(f"""\n          <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:20px;">\n            <div>\n              <div style="font-size:1.2rem;font-weight:800;color:#0ecb81;">✅ Licencia Activada</div>\n              <div style="color:#94a3b8;font-size:0.85rem;">{now_str}</div>\n            </div>\n            {self._badge(tier, color)}\n          </div>\n          <table style="width:100%;border-collapse:collapse;">\n            {self._row('Nombre', reg.get('name', '—'))}\n            {self._row('Email', reg.get('email', '—'))}\n            {self._row('País', reg.get('country', '—'))}\n            {self._row('Plan', tier + (f' — ${price}/mes' if price else ''))}\n            {self._row('Clave', key_masked or '—')}\n            {self._row('Activado', now_str)}\n          </table>\n        """, border_color=color)
        html = self._base_html(body, f'Licencia Activada — {tier}')
        subject = f"✅ Crypto Binance System IA — Licencia {tier} activada: {reg.get('email', '')}"
        self._send_async(ADMIN_EMAIL, subject, html)
        return True

    def send_monthly_report(self, registrations: List[Dict]) -> bool:
        """Genera y envía reporte mensual de activaciones al admin."""
        now = datetime.now(timezone.utc)
        year_m = now.strftime('%Y-%m')
        month_n = now.strftime('%B %Y').title()
        this_month = [r for r in registrations if r.get('created_at', '')[:7] == year_m]
        prev_month_key = (now.replace(day=1) - __import__('datetime').timedelta(days=1)).strftime('%Y-%m')
        prev_month = [r for r in registrations if r.get('created_at', '')[:7] == prev_month_key]

        def tier_count(regs, tier):
            return sum((1 for r in regs if r.get('plan') == tier))
        tiers_order = ['ELITE', 'PRO', 'Real', 'Demo']
        revenue_this = sum((TIER_PRICES.get(r.get('plan', ''), 0) for r in this_month))
        revenue_prev = sum((TIER_PRICES.get(r.get('plan', ''), 0) for r in prev_month))
        rev_diff = revenue_this - revenue_prev
        rev_arrow = '▲' if rev_diff >= 0 else '▼'
        rev_color = BRAND_GREEN if rev_diff >= 0 else BRAND_RED
        total_delta = len(this_month) - len(prev_month)
        delta_arrow = '▲' if total_delta >= 0 else '▼'
        delta_color = BRAND_GREEN if total_delta >= 0 else BRAND_RED
        summary_cards = f"""\n        <div style="display:grid;grid-template-columns:1fr 1fr 1fr;gap:12px;margin-bottom:20px;">\n          <div style="background:#1a2236;border:1px solid #1e2d4a;border-radius:8px;padding:16px;text-align:center;">\n            <div style="font-size:1.8rem;font-weight:800;color:#e2e8f0;">{len(this_month)}</div>\n            <div style="color:#94a3b8;font-size:0.78rem;margin-top:4px;">Registros este mes</div>\n            <div style="color:{delta_color};font-size:0.8rem;margin-top:4px;">{delta_arrow} {abs(total_delta)} vs mes ant.</div>\n          </div>\n          <div style="background:#1a2236;border:1px solid #1e2d4a;border-radius:8px;padding:16px;text-align:center;">\n            <div style="font-size:1.8rem;font-weight:800;color:#e2e8f0;">{tier_count(this_month, 'PRO') + tier_count(this_month, 'ELITE')}</div>\n            <div style="color:#94a3b8;font-size:0.78rem;margin-top:4px;">PRO + ELITE</div>\n            <div style="color:#0ecb81;font-size:0.8rem;margin-top:4px;">Alto valor</div>\n          </div>\n          <div style="background:#1a2236;border:1px solid #1e2d4a;border-radius:8px;padding:16px;text-align:center;">\n            <div style="font-size:1.8rem;font-weight:800;color:#f0b90b;">${revenue_this}</div>\n            <div style="color:#94a3b8;font-size:0.78rem;margin-top:4px;">Facturación potencial</div>\n            <div style="color:{rev_color};font-size:0.8rem;margin-top:4px;">{rev_arrow} ${abs(rev_diff)} vs mes ant.</div>\n          </div>\n        </div>"""
        tier_rows = ''.join([f"""<tr style="border-bottom:1px solid #1e2d4a;">\n              <td style="padding:10px;color:{TIER_COLORS.get(t, '#94a3b8')};font-weight:700;">{t}</td>\n              <td style="padding:10px;color:#e2e8f0;text-align:center;">{tier_count(this_month, t)}</td>\n              <td style="padding:10px;color:#94a3b8;text-align:center;">{tier_count(prev_month, t)}</td>\n              <td style="padding:10px;color:#f0b90b;text-align:right;">${TIER_PRICES.get(t, 0) * tier_count(this_month, t)}</td>\n            </tr>""" for t in tiers_order])
        tier_table = self._card(f'\n          <div style="font-size:1rem;font-weight:700;color:#f0b90b;margin-bottom:14px;">📊 Breakdown por Plan</div>\n          <table style="width:100%;border-collapse:collapse;">\n            <thead>\n              <tr style="border-bottom:1px solid #1e2d4a;">\n                <th style="padding:8px 10px;color:#94a3b8;text-align:left;font-size:0.78rem;">PLAN</th>\n                <th style="padding:8px 10px;color:#94a3b8;text-align:center;font-size:0.78rem;">ESTE MES</th>\n                <th style="padding:8px 10px;color:#94a3b8;text-align:center;font-size:0.78rem;">MES ANT.</th>\n                <th style="padding:8px 10px;color:#94a3b8;text-align:right;font-size:0.78rem;">FACTURACIÓN</th>\n              </tr>\n            </thead>\n            <tbody>{tier_rows}</tbody>\n          </table>\n        ')
        if this_month:
            reg_rows = ''.join([f"""<tr style="border-bottom:1px solid #1e2d4a20;">\n                  <td style="padding:8px 10px;color:#e2e8f0;font-size:0.82rem;">{r.get('name', '—')}</td>\n                  <td style="padding:8px 10px;color:#94a3b8;font-size:0.82rem;">{r.get('email', '—')}</td>\n                  <td style="padding:8px 10px;font-size:0.82rem;">\n                    <span style="color:{TIER_COLORS.get(r.get('plan', ''), '#94a3b8')};font-weight:700;">{r.get('plan', '—')}</span>\n                  </td>\n                  <td style="padding:8px 10px;color:#94a3b8;font-size:0.78rem;">{r.get('country', '—')}</td>\n                  <td style="padding:8px 10px;color:#94a3b8;font-size:0.78rem;">\n                    <span style="background:{('#0ecb8120' if r.get('status') == 'ACTIVATED' else '#f0b90b20')};\n                                 color:{('#0ecb81' if r.get('status') == 'ACTIVATED' else '#f0b90b')};\n                                 padding:2px 7px;border-radius:10px;">{r.get('status', 'PENDIENTE')}</span>\n                  </td>\n                  <td style="padding:8px 10px;color:#94a3b8;font-size:0.76rem;">{r.get('created_at', '')[:10]}</td>\n                </tr>""" for r in sorted(this_month, key=lambda x: x.get('created_at', ''), reverse=True)])
            reg_table = self._card(f'\n              <div style="font-size:1rem;font-weight:700;color:#f0b90b;margin-bottom:14px;">📋 Registros de {month_n}</div>\n              <div style="overflow-x:auto;">\n              <table style="width:100%;border-collapse:collapse;min-width:500px;">\n                <thead>\n                  <tr style="border-bottom:1px solid #1e2d4a;">\n                    <th style="padding:8px 10px;color:#94a3b8;text-align:left;font-size:0.75rem;">NOMBRE</th>\n                    <th style="padding:8px 10px;color:#94a3b8;text-align:left;font-size:0.75rem;">EMAIL</th>\n                    <th style="padding:8px 10px;color:#94a3b8;text-align:left;font-size:0.75rem;">PLAN</th>\n                    <th style="padding:8px 10px;color:#94a3b8;text-align:left;font-size:0.75rem;">PAÍS</th>\n                    <th style="padding:8px 10px;color:#94a3b8;text-align:left;font-size:0.75rem;">ESTADO</th>\n                    <th style="padding:8px 10px;color:#94a3b8;text-align:left;font-size:0.75rem;">FECHA</th>\n                  </tr>\n                </thead>\n                <tbody>{reg_rows}</tbody>\n              </table>\n              </div>\n            ')
        else:
            reg_table = self._card('<div style="text-align:center;color:#94a3b8;padding:20px;">Sin registros este mes</div>')
        header = self._card(f"""\n          <div style="text-align:center;">\n            <div style="font-size:1.3rem;font-weight:800;color:#f0b90b;margin-bottom:6px;">📅 Reporte Mensual</div>\n            <div style="font-size:1rem;color:#e2e8f0;font-weight:600;">{month_n}</div>\n            <div style="color:#94a3b8;font-size:0.82rem;margin-top:4px;">Generado el {now.strftime('%d/%m/%Y %H:%M UTC')}</div>\n          </div>\n          <div style="margin-top:20px;">{summary_cards}</div>\n        """, border_color='#f0b90b')
        html = self._base_html(header + tier_table + reg_table, f'Reporte Mensual {month_n}')
        subject = f'📅 Crypto Binance System IA — Reporte Mensual {month_n} | {len(this_month)} registros | ${revenue_this}'
        ok = self._send(ADMIN_EMAIL, subject, html)
        logger.info(f"Reporte mensual {('enviado' if ok else 'no enviado (sin SMTP)')}: {len(this_month)} registros")
        return ok

    def send_custom(self, to: str, subject: str, html_body: str) -> bool:
        """Envía un email con HTML personalizado. Retorna True si se envió."""
        full_html = self._base_html(html_body, subject)
        return self._send(to, subject, full_html)

    def send_custom_async(self, to: str, subject: str, html_body: str):
        self._send_async(to, subject, self._base_html(html_body, subject))

    def send_welcome_to_user(self, reg: Dict) -> bool:
        """Email de confirmación al usuario que se registró."""
        email = reg.get('email', '')
        if not email:
            return False
        plan = reg.get('plan', 'Real')
        color = TIER_COLORS.get(plan, '#94a3b8')
        name = reg.get('name', '').split()[0] if reg.get('name') else 'Trader'
        body = self._card(f'''\n          <div style="text-align:center;margin-bottom:24px;">\n            <div style="font-size:2rem;margin-bottom:8px;">🎉</div>\n            <div style="font-size:1.2rem;font-weight:800;color:#e2e8f0;">¡Solicitud recibida, {name}!</div>\n          </div>\n          <div style="color:#94a3b8;font-size:0.9rem;line-height:1.6;margin-bottom:20px;">\n            Hemos recibido tu solicitud de licencia <b style="color:{color};">{plan}</b> para\n            <b>Crypto Binance System IA</b>. Nuestro equipo revisará tu registro y te enviará tu clave de \n            activación en las próximas horas.\n          </div>\n          <div style="background:#1a2236;border-radius:8px;padding:16px;margin-bottom:16px;">\n            <div style="font-size:0.85rem;color:#94a3b8;margin-bottom:8px;">Resumen de tu solicitud:</div>\n            <table style="width:100%;border-collapse:collapse;">\n              {self._row('Plan solicitado', f'<span style="color:{color};font-weight:700;">{plan}</span>')}\n              {self._row('Nombre', reg.get('name', '—'))}\n              {self._row('Email', email)}\n              {self._row('País', reg.get('country', '—'))}\n              {self._row('ID de Registro', f"""<code style="background:#0a0e1a;padding:2px 6px;border-radius:4px;">{reg.get('id', '')}</code>""")}\n            </table>\n          </div>\n          <div style="color:#94a3b8;font-size:0.84rem;">\n            Si tienes preguntas, responde a este email o contáctanos directamente.<br>\n            ¡Gracias por elegir Crypto Binance System IA! 🚀\n          </div>\n        ''', border_color=color)
        html = self._base_html(body, 'Solicitud de Licencia — Crypto Binance System IA')
        subject = f'✅ Solicitud recibida — Crypto Binance System IA {plan}'
        self._send_async(email, subject, html)
        return True
_email_svc: Optional[EmailService] = None
_email_svc_lock = threading.Lock()

def get_email_service() -> EmailService:
    global _email_svc
    if _email_svc is None:
        with _email_svc_lock:
            if _email_svc is None:
                _email_svc = EmailService()
    return _email_svc

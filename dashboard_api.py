"""API operativa del dashboard de Crypto Binance System IA.

Este módulo reconstruye la capa HTTP que conecta la interfaz con los módulos
existentes. Mantiene las operaciones reales deshabilitadas por defecto y nunca
expone secretos en respuestas.
"""
from __future__ import annotations
import asyncio
import calendar as month_calendar
import hmac
import json
import logging
import os
import threading
import time
import secrets
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional
from fastapi import Header, HTTPException, Request
from fastapi.responses import FileResponse, Response, StreamingResponse
from app_bootstrap import APP_VERSION, resource_dir
from binance_client import BinanceClient
from config_security import _get_sec_ctx
from runtime_config import DEFAULT_CONFIG, normalize_config, configure_environment, resolve_credentials, resolve_telegram, ConfigError
from secret_storage import read_row, seal, SECRET_FIELDS
from sistema_monitor import get_monitor
from utils import latency, prom_metrics
from license_manager import TIERS
from trading_engine import TradeSignal, SignalDirection, SignalStrength, TORCH_AVAILABLE
from server.auth import create_admin_token, decode_admin_token, firma_reporte, hash_password, verify_password
from server.database import db
from server.email_service import ADMIN_EMAIL, EMAIL_ENABLED, MESES, enviar_email
from server.license_router import ActivarCodigoRequest, activar_codigo_mensual, balance_fin, balance_inicio, info_cliente
from server.models import BalanceFinRequest, BalanceInicioRequest
from server.registro_router import RegistroRequest, registrar_cliente
log = logging.getLogger('DashboardAPI')
_LOG_CACHE_LOCK = threading.Lock()
_LOG_CACHE: Dict[str, Any] = {'key': None, 'ts': 0.0, 'lines': [], 'total': 0}
_LOG_CACHE_TTL = 3.0

def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()

def _read_log_tail(path: Path, max_bytes: int=1500000) -> list:
    """Lee solo la cola del log (FIX-NO-CARGA-LOG).

    Antes el endpoint leía el archivo completo (hasta 5 MB+) en cada sondeo del
    dashboard, dentro del event loop async: bloqueaba la API y con logs largos
    la interfaz parecía congelada. Aquí se leen los últimos ~1.5 MB por archivo.
    """
    try:
        if not path.exists():
            return []
        size = path.stat().st_size
        with open(path, 'rb') as f:
            if size > max_bytes:
                f.seek(size - max_bytes)
                f.readline()
            raw = f.read()
        return raw.decode('utf-8', errors='replace').splitlines()
    except OSError:
        return []

def _collect_log_lines(primary: Path, cap: int=2000) -> tuple:
    """Combina el log actual y los rotados (bot.log.1 … .5) de más viejo a más nuevo.

    El dashboard solo veía bot.log; al rotar (5 MB) la historia desaparecía y el
    log parecía "no cargar". Con los backups presentes, el total se mantiene y
    el recorte final conserva lo más reciente.
    """
    files: list = []
    for n in range(5, 0, -1):
        p = primary.with_name(primary.name + f'.{n}')
        if p.exists():
            files.append(p)
    if primary.exists():
        files.append(primary)
    merged: list = []
    for p in files:
        merged.extend(_read_log_tail(p))
    total = len(merged)
    return (merged[-max(1, cap):], total)

def _clear_bot_log_safe(path: Path) -> None:
    """Borra el log sin romper el RotatingFileHandler (FIX-NO-CARGA-LOG).

    Un truncado externo con el handler abierto deja el offset viejo: las nuevas
    escrituras quedan en posiciones dispersas con bytes NUL y el visor falla.
    Se cierra el handler, se vacía el archivo y el handler reabre al siguiente emit.
    """
    import logging
    cleared = False
    resolved = path.resolve() if path.exists() else None
    for handler in logging.root.handlers:
        base = getattr(handler, 'baseFilename', None)
        if not base:
            continue
        try:
            if Path(base).resolve() == resolved:
                handler.flush()
                handler.close()
                if path.exists():
                    with open(path, 'wb'):
                        pass
                cleared = True
        except Exception:
            pass
    if not cleared and path.exists():
        try:
            path.write_text('', encoding='utf-8')
        except OSError:
            pass

def _mask(value: str) -> str:
    if not value:
        return 'No configurada'
    if len(value) <= 8:
        return '••••••••'
    return f'{value[:4]}••••{value[-4:]}'

def _operator_row(decode=True) -> Dict[str, Any]:
    _log = __import__('logging').getLogger('DashboardAPI')
    with db() as conn:
        _raw = conn.execute('SELECT * FROM operator_config WHERE id=1').fetchone()
        row = dict(_raw) if _raw is not None else None
        default_user = os.environ.get('BOT_ADMIN_USER', 'admin')
        env_pwd = os.environ.get('BOT_ADMIN_PASSWORD', '')
        default_password = env_pwd if len(env_pwd) >= 12 else secrets.token_urlsafe(32)
        pwd_source = 'env' if len(env_pwd) >= 12 else 'disabled_bootstrap'
        if row is None:
            conn.execute('INSERT INTO operator_config (id, username, password_hash, pwd_source) VALUES (1, ?, ?, ?)', (default_user, hash_password(default_password), pwd_source))
            _log.info('Usuario operador inicializado sin contraseña compartida; crearla en el lanzador o con tools/setup_admin.py')
            row = dict(conn.execute('SELECT * FROM operator_config WHERE id=1').fetchone())
    # Un campo ilegible se entrega vacío: así el panel abre y permite volver a introducirlo.
    return read_row(row)[0] if decode else row

def _require_token(authorization: Optional[str]) -> str:
    if not authorization or not authorization.lower().startswith('bearer '):
        raise HTTPException(status_code=401, detail='Token de configuración requerido')
    username = decode_admin_token(authorization.split(' ', 1)[1].strip())
    if not username:
        raise HTTPException(status_code=401, detail='Token inválido o expirado')
    return username

def _mode_fields(mode: str) -> tuple[str, str]:
    mode = mode.upper()
    if mode == 'DEMO':
        return ('binance_demo_api_key', 'binance_demo_api_secret')
    return ('binance_api_key', 'binance_api_secret')

def _env_credentials(mode: str) -> list:
    """Variables de .env/entorno con valor para ese modo; tienen prioridad sobre el panel."""
    return [name.upper() for name in _mode_fields(mode) if os.environ.get(name.upper(), '').strip()]

_BINANCE_HINTS = {
    -2015: 'API Key, IP autorizada o permisos no válidos para este entorno',
    -2014: 'formato de API Key no válido; cópiala completa',
    -2008: 'API Key desconocida en este entorno; DEMO y REAL usan claves distintas',
    -1022: 'firma rechazada; el API Secret no corresponde a la API Key',
    -1021: 'la hora del equipo no coincide con la de Binance; sincroniza el reloj',
}

def _read_account(client):
    """(cuenta, error). last_error es propio de cada hilo: se lee en el que hizo la consulta."""
    return client.get_account(), client.last_error or {}

def _connection_problem(error: Optional[Dict[str, Any]]) -> str:
    """Causa accionable del último fallo, sin claves ni respuesta completa de Binance."""
    error = error or {}
    code, http_status = error.get('code'), error.get('status')
    if code in _BINANCE_HINTS:
        return f'{_BINANCE_HINTS[code]} (código {code})'
    if http_status == 451:
        return 'Binance no presta servicio desde esta ubicación (HTTP 451)'
    if code is not None or http_status is not None:
        return f'Binance rechazó la consulta (código {code}, HTTP {http_status})'
    if error.get('kind') in {'rate_limit_pause', 'circuit_breaker'}:
        return 'pausa temporal tras varios fallos; espera unos minutos y repite'
    return 'sin respuesta de Binance; revisa internet, firewall o proxy'

def _cached_account_verified(client, mode: str) -> bool:
    """Último GET de cuenta reciente de este modo. No consulta Binance; otro GET firmado no basta."""
    if client is None or getattr(client, 'trading_mode', None) != mode:
        return False
    if not (getattr(client, 'api_key', '') and getattr(client, 'api_secret', '')):
        return False
    verified = getattr(client, 'account_snapshot_verified', None)
    if verified is not None:
        return verified is True
    age = time.time() - float(getattr(client, 'account_verified_at', 0) or 0)
    return isinstance(getattr(client, 'account_can_trade', None), bool) and 0 <= age <= 90

async def _legacy_event_stream(request, sample, interval: float=2.0):
    """Frames SSE de la interfaz heredada. Una muestra fallida se informa y el flujo continúa."""
    while not await request.is_disconnected():
        try:
            frame = json.dumps(sample(), ensure_ascii=False, allow_nan=False)
        except Exception as exc:
            log.warning('events: muestra no disponible (%s)', type(exc).__name__)
            frame = json.dumps({'status_available': False, 'status_error': 'STATUS_UNAVAILABLE', 'conectado': False, 'balance': None})
        yield f'data: {frame}\n\n'
        await asyncio.sleep(interval)

def _runtime_metrics(state: Dict[str, Any]) -> Dict[str, Any]:
    """Métricas unificadas. Un bloque que falle no tumba al resto."""

    def safe(fn):
        try:
            return fn()
        except Exception as exc:
            log.warning('metrics: bloque no disponible (%s)', type(exc).__name__)
            return {}

    def trading():
        stats = state['auto_trader'].get_stats()
        keys = ('total_pnl_usdt', 'win_rate', 'win_rate_basis', 'open_trades', 'total_trades', 'wins', 'losses', 'account_balance', 'profit_factor', 'expectancy_usdt', 'max_drawdown_usdt', 'max_drawdown_pct')
        return {k: stats[k] for k in keys if k in stats}

    def neural():
        net = state['engine'].neural
        return {'ready': bool(getattr(net, 'ready', False)), 'output_type': getattr(net, 'output_type', None), 'checkpoint_interval': getattr(net, 'checkpoint_interval', None)}
    return {'ok': True, 'ts': _utcnow(), 'latency': latency.snapshot(), 'latency_summary': latency.summary_line(), 'monitor': safe(lambda: get_monitor().get_stats()), 'scanner': safe(lambda: state['scanner'].get_stats()), 'trading': safe(trading), 'neural': safe(neural)}

def _prom_gauges(state: Dict[str, Any]) -> Dict[str, Any]:
    data = _runtime_metrics(state)
    trading = data['trading']
    return {'bot_scanner_running': bool(data['scanner'].get('is_running')), 'bot_auto_trading_enabled': bool(getattr(state['auto_trader'], 'enabled', False)), 'bot_neural_ready': bool(data['neural'].get('ready')), 'bot_open_trades': trading.get('open_trades'), 'bot_account_balance_usdt': trading.get('account_balance'), 'bot_scan_interval_seconds': getattr(state['scanner'], 'scan_interval', None), 'bot_operational_pnl_usdt': trading.get('total_pnl_usdt'), 'bot_operational_win_rate': trading.get('win_rate'), 'bot_backend_exchange':True}

def _require_metrics_access(request: Request) -> None:
    """Acceso local directo, o Bearer METRICS_TOKEN desde fuera / tras un proxy."""
    token = os.environ.get('METRICS_TOKEN', '').strip()
    auth = request.headers.get('authorization', '')
    if token and hmac.compare_digest(auth.encode(), f'Bearer {token}'.encode()):
        return
    proxied = any((h in request.headers for h in ('x-forwarded-for', 'forwarded', 'x-real-ip')))
    host = request.client.host if request.client else ''
    if host in ('127.0.0.1', '::1') and (not proxied):
        return
    raise HTTPException(403, 'Métricas solo accesibles en local o con METRICS_TOKEN')

def install_dashboard_api(app, templates, state: Dict[str, Any]) -> None:
    """Registra todas las rutas que consume templates/dashboard.html."""
    config_lock = state.setdefault('config_lock', threading.RLock())
    login_attempts = {}
    login_lock = threading.Lock()

    @app.middleware('http')
    async def protect_mutations(request, call_next):
        if request.method == 'POST' and request.url.path in {'/api/settings/login', '/api/admin/login', '/admin/api/login'}:
            peer = request.client.host if request.client else 'unknown'
            now = time.monotonic()
            with login_lock:
                attempts = [ts for ts in login_attempts.get(peer, []) if now - ts < 60]
                if len(attempts) >= 8:
                    from fastapi.responses import JSONResponse
                    return JSONResponse({'detail': 'Demasiados intentos; esperar 60 segundos'}, status_code=429, headers={'Retry-After': '60'})
                if peer not in login_attempts and len(login_attempts) >= 1000:
                    login_attempts.pop(next(iter(login_attempts)))
                login_attempts[peer] = [*attempts, now]
        if request.method in {'POST', 'PUT', 'PATCH', 'DELETE'} and request.url.path.startswith('/api/'):
            try:
                size = int(request.headers.get('content-length', '0'))
            except ValueError:
                size = 65537
            if size > 65536:
                from fastapi.responses import JSONResponse
                return JSONResponse({'detail': 'Solicitud demasiado grande'}, status_code=413)
            public = {'/api/settings/login', '/api/admin/login', '/api/registro', '/api/heartbeat', '/api/license/validate'}
            if request.url.path not in public:
                try:
                    _require_token(request.headers.get('authorization'))
                except HTTPException as exc:
                    from fastapi.responses import JSONResponse
                    return JSONResponse({'detail': exc.detail}, status_code=exc.status_code)
        return await call_next(request)

    def refresh_clients(mode=None, *, persist=True, backend=None):
        cfg = normalize_config({**state['bot_config'], 'trading_mode': mode or state['bot_config']['trading_mode'], 'demo_execution_backend': backend or state['bot_config'].get('demo_execution_backend', 'EXCHANGE')})
        selected = cfg['trading_mode']
        trader = state['auto_trader']
        if trader.open_trades or trader._pending_snipers:
            raise HTTPException(409, 'No cambiar modo/backend con exposición o entradas pendientes')
        old_cfg=dict(state['bot_config'])
        old_trader=dict(trader.__dict__)
        for _k in ('open_trades','_pending_snipers','_recently_closed','_symbol_blocks'):
            if _k in old_trader:old_trader[_k]=dict(old_trader[_k])
        old_trader['trade_history']=list(trader.trade_history)
        try:
            key,secret=resolve_credentials(cfg,_operator_row())
            spot=BinanceClient(api_key=key,api_secret=secret,market_type='SPOT',trading_mode=selected)
            futures=BinanceClient(api_key=key,api_secret=secret,market_type='FUTURES',trading_mode=selected)
            configure_environment(cfg)
            trader.set_mode(selected,spot,futures)
            cfg['auto_trading'] = False
            if persist:
                state['save_config'](cfg)
        except Exception:
            trader.__dict__.clear();trader.__dict__.update(old_trader)
            configure_environment(old_cfg)
            raise
        state['spot_client'], state['futures_client'] = (spot, futures)
        state['scanner'].spot_client, state['scanner'].futures_client = (spot, futures)
        if state.get('event_monitor') is not None:
            state['event_monitor'].set_clients(spot, futures)
        state['scanner'].set_markets(scan_futures=cfg['scan_futures'], scan_spot=cfg['scan_spot'])
        state['bot_config'].clear()
        state['bot_config'].update(cfg)
        state['engine'].configure_from_config(cfg)
        trader.apply_quality_config(cfg)
    state['refresh_clients'] = refresh_clients
    _operator_row(decode=False)
    if not os.environ.get('OPENAI_API_KEY'):
        try:
            _oai_key = _operator_row().get('openai_api_key', '') or ''
            if _oai_key:
                os.environ['OPENAI_API_KEY'] = _oai_key
                __import__('logging').getLogger('DashboardAPI').info('✅ OPENAI_API_KEY cargada desde DB')
        except Exception:
            pass
    manual_scan_lock = state.setdefault('manual_scan_lock', threading.Lock())
    if state.get('central_signal_execution'):
        state['signal_callback_registered'] = 'main'
        log.info('[SIGNAL-CALLBACK] ejecución central ya registrada por main.py; dashboard en modo observador')
    elif not state.get('signal_callback_registered'):

        def _on_signal(signal: TradeSignal):
            try:
                trader = state['auto_trader']
                if trader.enabled:
                    trader.execute_signal(signal)
                    execution = trader.get_execution_status()
                    state['scanner'].update_signal_execution(signal, execution)
                else:
                    execution = {'status': 'BLOCKED', 'reason': 'AutoTrader deshabilitado', 'ts': time.time()}
                    state['scanner'].update_signal_execution(signal, execution)
                    log.info(f'[AUTO-TRADER DESHABILITADO] Señal {signal.symbol} [{signal.market_type}] {signal.direction.value} score={signal.combined_score:.1f}% [{signal.strength.value}] — descartada porque el AutoTrader está apagado. Actívalo con el toggle en la pestaña Trades.')
            except Exception:
                log.exception('Error procesando señal automática')
        state['scanner'].add_signal_callback(_on_signal)
        state['signal_callback_registered'] = True

    @app.get('/favicon.ico', include_in_schema=False)
    async def favicon():
        ico = resource_dir() / 'static' / 'favicon.ico'
        if ico.exists():
            return FileResponse(str(ico), media_type='image/x-icon')
        raise HTTPException(404, 'favicon not found')

    @app.get('/dashboard')
    async def dashboard(request: Request):
        return templates.TemplateResponse(request, 'dashboard.html')

    @app.get('/health')
    async def health():
        return {'ok': True, 'service': 'crypto-binance-system-ia', 'version': APP_VERSION, 'time': _utcnow()}

    def _legacy_status() -> Dict[str, Any]:
        trader = state['auto_trader']
        stats = trader.get_stats()
        active = state['engine'].get_active_signal()
        signal = None
        if active:
            signal = {'par': active.symbol, 'ts': active.timestamp.isoformat(), 'direccion': 'CALL' if active.direction.value == 'BUY' else 'PUT', 'confianza': active.combined_score}
        return {'status_available': True, 'conectado': any(_cached_account_verified(native, trader.trading_mode) for native in (state['spot_client'], state['futures_client'])), 'bot_running': bool(state['scanner'].get_stats().get('is_running')), 'tipo_cuenta': trader.trading_mode, 'uptime': 'Activo', 'circuit_breaker': False, 'senal_activa': signal, 'balance': stats.get('account_balance', 0), 'pnl': stats.get('total_pnl_usdt', 0), 'trades_total': stats.get('total_trades', 0), 'trades_ganados': stats.get('wins', 0), 'trades_perdidos': stats.get('losses', 0), 'win_rate': stats.get('win_rate', 0), 'pnl_estimado': stats.get('estimated_pnl_usdt', 0), 'trades_estimados': stats.get('estimated_trades', 0), 'trades_resultado_desconocido': stats.get('unknown_result_trades', 0), 'trades_legacy_no_verificados': stats.get('legacy_unverified_trades', 0), 'base_win_rate': stats.get('win_rate_basis', 'no_verifiable_results'), 'nombre_cuenta': 'Binance', 'moneda': 'USDT', 'modo': trader.trading_mode}

    @app.get('/api/estado')
    async def legacy_status():
        return _legacy_status()

    @app.post('/api/start')
    async def legacy_start():
        state['scanner'].start()
        state['auto_trader'].enabled = True
        state['bot_config']['auto_trading'] = True
        state['save_config'](state['bot_config'])
        return {'ok': True, 'mensaje': 'Bot y scanner iniciados'}

    @app.post('/api/stop')
    async def legacy_stop():
        state['auto_trader'].enabled = False
        state['scanner'].stop()
        state['bot_config']['auto_trading'] = False
        state['save_config'](state['bot_config'])
        return {'ok': True, 'mensaje': 'Bot detenido'}

    @app.post('/api/iniciar-analisis-ia')
    async def legacy_analysis():
        if not manual_scan_lock.acquire(blocking=False):
            return {'ok': False, 'mensaje': 'Ya hay un análisis en ejecución'}
        state['manual_scan_running'] = True

        def _legacy_scan():
            try:
                state['scanner']._run_full_scan()
            except Exception:
                log.exception('Error en análisis manual')
            finally:
                state['manual_scan_running'] = False
                manual_scan_lock.release()
        threading.Thread(target=_legacy_scan, daemon=True, name='ManualScanLegacy').start()
        return {'ok': True, 'mensaje': 'Análisis técnico/IA iniciado'}

    def _license_identity() -> tuple[str, str]:
        manager = state['license_mgr']
        raw_key = str(getattr(manager, '_key', '') or '').strip().upper()
        hwid = str(manager.get_status().get('machine_id', 'local-device'))
        return (raw_key, hwid)

    async def _ensure_balance_start(license_key: str, hwid: str) -> None:
        """Registra una única referencia mensual sin sobrescribir meses iniciados."""
        if not license_key:
            return
        now = datetime.now(timezone.utc)
        with db() as conn:
            user = conn.execute('SELECT id FROM usuarios WHERE license_key=?', (license_key,)).fetchone()
            if not user:
                return
            existing = conn.execute('SELECT saldo_inicial FROM reportes_balance WHERE usuario_id=? AND mes=? AND anio=?', (user['id'], now.month, now.year)).fetchone()
        if existing and existing['saldo_inicial'] is not None:
            return
        balance = float(state['auto_trader'].get_stats().get('account_balance', 0.0))
        signature = firma_reporte(license_key, f'{license_key}:{hwid}:{balance}')
        await balance_inicio(BalanceInicioRequest(license_key=license_key, hwid=hwid, saldo=balance, firma=signature))

    @app.post('/api/activar-key')
    async def legacy_activate_key(payload: Dict[str, Any]):
        key = str(payload.get('license_key', '') or '').strip().upper()
        if not key:
            return {'ok': False, 'error': 'Ingresá una license key válida.'}
        manager = state['license_mgr']
        result = manager.activate(key)
        if not result.get('ok'):
            with db() as conn:
                user = conn.execute('SELECT nombre, estado, expiracion FROM usuarios WHERE license_key=?', (key,)).fetchone()
            if user and user['estado'] == 'activa':
                try:
                    expiration = datetime.fromisoformat(user['expiracion'])
                    valid = expiration.replace(tzinfo=None) >= datetime.now(timezone.utc).replace(tzinfo=None)
                except Exception:
                    valid = False
                if valid:
                    manager._set_valid(key, 'Real', user['nombre'], user['expiracion'])
                    result = {'ok': True, 'tier': 'Real', 'user': user['nombre'], 'expires': user['expiracion'], 'mode': 'local'}
        if result.get('ok'):
            _, hwid = _license_identity()
            await _ensure_balance_start(key, hwid)
            return {**result, 'mensaje': 'Licencia activada correctamente.'}
        return {'ok': False, 'error': result.get('error', 'No se pudo activar la licencia.')}

    @app.get('/api/panel-cliente')
    async def legacy_client_panel():
        key, hwid = _license_identity()
        if not key:
            return {'ok': False, 'no_key': True, 'error': 'No hay una licencia activada.'}
        await _ensure_balance_start(key, hwid)
        result = await info_cliente(key)
        if not result.get('ok'):
            status = state['license_mgr'].get_status()
            result = {'ok': True, 'usuario': {'nombre': status.get('user') or 'Usuario local', 'email': '', 'estado': 'activa' if state['license_mgr'].is_valid else 'inactiva', 'expiracion': status.get('expires', ''), 'dias_restantes': 0, 'creado_en': '', 'binance_email': '', 'verificado_binance': False, 'bot_estado': 'corriendo' if state['auto_trader'].enabled else 'detenido'}, 'codigos': [], 'reportes': []}
        stats = state['auto_trader'].get_stats()
        result.update({'license_key': key, 'bot_stats': {'balance_inicial': float(getattr(state['auto_trader'], 'initial_deposit', 0.0)), 'balance': stats.get('account_balance', 0.0), 'ganancia_neta': stats.get('total_pnl_usdt', 0.0), 'total_trades': stats.get('total_trades', 0), 'trades_ganados': stats.get('wins', 0), 'trades_perdidos': stats.get('losses', 0), 'win_rate': stats.get('win_rate', 0.0), 'pnl_estimado': stats.get('estimated_pnl_usdt', 0.0), 'trades_estimados': stats.get('estimated_trades', 0), 'trades_resultado_desconocido': stats.get('unknown_result_trades', 0), 'trades_legacy_no_verificados': stats.get('legacy_unverified_trades', 0), 'base_win_rate': stats.get('win_rate_basis', 'no_verifiable_results')}})
        return result

    @app.post('/api/activar-mes-bot')
    async def legacy_activate_month(payload: Dict[str, Any], request: Request):
        key, hwid = _license_identity()
        code = str(payload.get('codigo', '') or '').strip().upper()
        if not key:
            return {'ok': False, 'no_key': True, 'error': 'No hay una licencia activada.'}
        if not code:
            return {'ok': False, 'error': 'Ingresá el código de activación.'}
        signature = firma_reporte(key, f'{key}:{hwid}')
        result = await activar_codigo_mensual(ActivarCodigoRequest(license_key=key, hwid=hwid, codigo=code, firma=signature), request)
        if result.get('ok'):
            status = state['license_mgr'].get_status()
            state['license_mgr']._set_valid(key, 'Real', status.get('user', 'Usuario'), result.get('nueva_expiracion', ''))
        return result

    @app.post('/api/cerrar-mes')
    async def legacy_close_month():
        key, hwid = _license_identity()
        if not key:
            return {'ok': False, 'no_key': True, 'error': 'No hay una licencia activada.'}
        await _ensure_balance_start(key, hwid)
        stats = state['auto_trader'].get_stats()
        balance = float(stats.get('account_balance', 0.0))
        signature = firma_reporte(key, f'{key}:{hwid}:{balance}')
        try:
            return await balance_fin(BalanceFinRequest(license_key=key, hwid=hwid, saldo=balance, firma=signature, total_trades=int(stats.get('total_trades', 0)), trades_ganados=int(stats.get('wins', 0)), trades_perdidos=int(stats.get('losses', 0))))
        except HTTPException as exc:
            return {'ok': False, 'error': str(exc.detail)}

    @app.get('/api/license')
    async def license_status():
        return state['license_mgr'].get_status()

    @app.get('/api/license/tiers')
    async def license_tiers():
        return {'tiers': TIERS}

    @app.post('/api/license/activate')
    async def license_activate(payload: Dict[str, Any]):
        return await legacy_activate_key({'license_key': payload.get('key', '')})

    @app.post('/api/license/deactivate')
    async def license_deactivate():
        state['auto_trader'].enabled = False
        state['bot_config']['auto_trading'] = False
        state['save_config'](state['bot_config'])
        state['license_mgr'].deactivate()
        if state['auto_trader'].trading_mode == 'REAL':
            refresh_clients('DEMO')
        return {'ok': True, 'tier': 'Demo', 'status': 'Demo'}

    @app.post('/api/register')
    async def register_from_dashboard(payload: Dict[str, Any]):
        name = str(payload.get('name', '') or '').strip()
        email = str(payload.get('email', '') or '').strip()
        binance_email = str(payload.get('binance_email', '') or '').strip()
        notes = ' | '.join(filter(None, [f"País: {str(payload.get('country', '')).strip()}" if payload.get('country') else '', f"WhatsApp: {str(payload.get('whatsapp', '')).strip()}" if payload.get('whatsapp') else '', f"Origen: {str(payload.get('source', '')).strip()}" if payload.get('source') else '', str(payload.get('message', '') or '').strip()]))
        result = await registrar_cliente(RegistroRequest(nombre=name, email=email, binance_email=binance_email, notas=notes))
        if not result.get('ok'):
            raise HTTPException(status_code=400, detail=result.get('error', 'No se pudo completar el registro.'))
        with db() as conn:
            row = conn.execute('SELECT id FROM usuarios WHERE email=?', (email,)).fetchone()
        return {'ok': True, 'id': row['id'] if row else None, 'message': result.get('mensaje', 'Registro completado.'), 'license_key': result.get('license_key'), 'email_enabled': EMAIL_ENABLED}

    @app.post('/api/license/activate-month')
    async def license_activate_month(payload: Dict[str, Any], request: Request):
        key = str(payload.get('license_key', '') or '').strip().upper()
        code = str(payload.get('codigo', '') or '').strip().upper()
        if not key or not code:
            return {'ok': False, 'mensaje': 'Licencia y código mensual son requeridos.'}
        hwid = str(state['license_mgr'].get_status().get('machine_id', 'local-device'))
        signature = firma_reporte(key, f'{key}:{hwid}')
        try:
            result = await activar_codigo_mensual(ActivarCodigoRequest(license_key=key, hwid=hwid, codigo=code, firma=signature), request)
        except HTTPException as exc:
            return {'ok': False, 'mensaje': str(exc.detail)}
        if result.get('ok'):
            with db() as conn:
                user = conn.execute('SELECT nombre FROM usuarios WHERE license_key=?', (key,)).fetchone()
            state['license_mgr']._set_valid(key, 'Real', user['nombre'] if user else 'Usuario', result.get('nueva_expiracion', ''))
        return {**result, 'mensaje': result.get('mensaje') or result.get('error', 'Código procesado.')}

    @app.get('/api/license/commission')
    async def license_commission():
        now = datetime.now(timezone.utc)
        key, hwid = _license_identity()
        if key:
            await _ensure_balance_start(key, hwid)
        stats = state['auto_trader'].get_stats()
        current_balance = float(stats.get('account_balance', 0.0))
        row = None
        if key:
            with db() as conn:
                row = conn.execute('SELECT r.* FROM reportes_balance r\n                       JOIN usuarios u ON u.id=r.usuario_id\n                       WHERE u.license_key=? AND r.mes=? AND r.anio=?', (key, now.month, now.year)).fetchone()
        initial = float(row['saldo_inicial']) if row and row['saldo_inicial'] is not None else float(getattr(state['auto_trader'], 'initial_deposit', current_balance))
        profit = current_balance - initial
        applies = state['license_mgr'].tier == 'Real'
        return {'ok': True, 'balance_inicio': initial, 'balance_actual': current_balance, 'ganancia_live': profit, 'comision_live': max(0.0, profit * 0.3) if applies else 0.0, 'aplica_comision': applies, 'cerrado': bool(row and row['cerrado_en']), 'es_ultimo_dia': now.day == month_calendar.monthrange(now.year, now.month)[1], 'nombre_mes': MESES[now.month - 1], 'mes': now.month, 'anio': now.year, 'dia_actual': now.day, 'ultimo_dia': month_calendar.monthrange(now.year, now.month)[1], 'tier': state['license_mgr'].tier}

    @app.get('/api/license/calendar')
    async def license_calendar(key: str=''):
        now = datetime.now(timezone.utc)
        selected = key.strip().upper() or _license_identity()[0]
        user = None
        codes: Dict[int, Dict[str, Any]] = {}
        reports: Dict[int, Dict[str, Any]] = {}
        if selected:
            with db() as conn:
                user_row = conn.execute('SELECT * FROM usuarios WHERE license_key=?', (selected,)).fetchone()
                if user_row:
                    user = dict(user_row)
                    codes = {int(r['numero_mes']): dict(r) for r in conn.execute('SELECT * FROM codigos_mensuales WHERE license_key=?', (selected,)).fetchall()}
                    reports = {int(r['mes']): dict(r) for r in conn.execute('SELECT * FROM reportes_balance WHERE usuario_id=? AND anio=?', (user['id'], now.year)).fetchall()}
        calendar_rows = []
        for month in range(1, 13):
            code = codes.get(month)
            report = reports.get(month)
            if report and report.get('estado_pago') == 'pagado':
                status_name = 'pagado'
            elif month == now.month:
                status_name = 'activo' if code and code.get('usado') else 'requiere_codigo'
            elif month < now.month:
                status_name = 'pendiente_pago' if report and report.get('cerrado_en') else 'pasado'
            else:
                status_name = 'futuro'
            reveal_code = bool(code and (code.get('usado') or month <= now.month))
            calendar_rows.append({'mes': month, 'nombre': MESES[month - 1], 'estado': status_name, 'code_exists': bool(code), 'code': code.get('codigo') if reveal_code else None, 'ganancia': report.get('ganancia_neta') if report else None, 'comision': report.get('monto_cobro') if report else None})
        return {'ok': True, 'nombre': user.get('nombre', '') if user else '', 'binance_email': user.get('binance_email', '') if user else '', 'state': user.get('estado', 'Demo') if user else 'Demo', 'mes_actual': now.month, 'calendar': calendar_rows}

    @app.post('/api/license/admin/release-next-code')
    async def license_release_code(payload: Dict[str, Any], authorization: Optional[str]=Header(None)):
        _require_token(authorization)
        month = int(payload.get('mes', 0) or 0)
        selected = str(payload.get('license_key', '') or '').strip().upper() or _license_identity()[0]
        replacement = str(payload.get('code', '') or '').strip().upper()
        if month < 1 or month > 12:
            return {'ok': False, 'error': 'Mes inválido.'}
        if not selected:
            return {'ok': False, 'error': 'No hay una licencia seleccionada.'}
        with db() as conn:
            row = conn.execute('SELECT id, codigo FROM codigos_mensuales WHERE license_key=? AND numero_mes=?', (selected, month)).fetchone()
            if not row:
                return {'ok': False, 'error': 'No existe un código para esa licencia y mes.'}
            if replacement:
                if len(replacement) > 64:
                    return {'ok': False, 'error': 'Código demasiado largo.'}
                try:
                    conn.execute('UPDATE codigos_mensuales SET codigo=? WHERE id=?', (replacement, row['id']))
                except Exception:
                    return {'ok': False, 'error': 'El código indicado ya existe o no es válido.'}
                code = replacement
            else:
                code = row['codigo']
        return {'ok': True, 'mes': month, 'nombre_mes': MESES[month - 1], 'code': code}

    @app.post('/api/license/close-month')
    async def license_close_month(payload: Dict[str, Any]):
        result = await legacy_close_month()
        now = datetime.now(timezone.utc)
        result['nombre_mes'] = MESES[now.month - 1]
        result['es_real'] = state['license_mgr'].tier == 'Real'
        result['comision_30pct'] = float(result.get('monto_cobro', 0.0) or 0.0)
        result.setdefault('mensaje', result.get('error', 'No se pudo cerrar el mes.'))
        return result

    @app.get('/api/admin/stats')
    async def registration_stats():
        now = datetime.now(timezone.utc)
        month_prefix = f'{now.year:04d}-{now.month:02d}'
        with db() as conn:
            total = int(conn.execute('SELECT COUNT(*) FROM usuarios').fetchone()[0])
            current = int(conn.execute('SELECT COUNT(*) FROM usuarios WHERE creado_en LIKE ?', (month_prefix + '%',)).fetchone()[0])
            pending = int(conn.execute("SELECT COUNT(*) FROM usuarios WHERE estado NOT IN ('activa','bloqueada')").fetchone()[0])
            activated = int(conn.execute("SELECT COUNT(*) FROM usuarios WHERE estado IN ('activa','bloqueada')").fetchone()[0])
        return {'total': total, 'this_month': current, 'pending': pending, 'activated': activated, 'by_plan': {'Real': activated, 'Demo': max(0, total - activated)}, 'email_enabled': EMAIL_ENABLED, 'admin_email': ADMIN_EMAIL}

    @app.post('/api/admin/monthly-report')
    async def send_monthly_report(authorization: Optional[str]=Header(None)):
        _require_token(authorization)
        now = datetime.now(timezone.utc)
        month_prefix = f'{now.year:04d}-{now.month:02d}'
        with db() as conn:
            count = int(conn.execute('SELECT COUNT(*) FROM usuarios WHERE creado_en LIKE ?', (month_prefix + '%',)).fetchone()[0])
        subject = f'Reporte mensual Crypto Binance — {MESES[now.month - 1]} {now.year}'
        body = f'<h2>Reporte mensual del sistema</h2><p>Mes: <strong>{MESES[now.month - 1]} {now.year}</strong></p><p>Registros nuevos: <strong>{count}</strong></p>'
        sent = enviar_email(ADMIN_EMAIL, subject, body)
        return {'ok': sent, 'message': 'Reporte enviado correctamente.' if sent else 'Email no configurado o envío fallido.', 'month': f'{MESES[now.month - 1]} {now.year}', 'count': count, 'sent_to': ADMIN_EMAIL}

    @app.get('/events')
    async def events(request: Request):
        return StreamingResponse(_legacy_event_stream(request, _legacy_status), media_type='text/event-stream', headers={'Cache-Control': 'no-cache', 'X-Accel-Buffering': 'no'})

    @app.get('/api/pares-broker')
    async def legacy_pairs():
        scan, cfg = state['scanner'], state['bot_config']
        pairs = [{'par': symbol, 'market_type': market} for market, active, symbols in (('FUTURES', cfg['scan_futures'], scan.futures_pairs), ('SPOT', cfg['scan_spot'], scan.spot_pairs)) if active for symbol in symbols]
        return {'ok': True, 'read_only': True, 'pares': pairs, 'total': len(pairs), 'source': 'SCANNER_UNIVERSE'}

    @app.get('/api/rendimiento-par')
    async def legacy_pair_performance(par: str=''):
        """Cierres propios por símbolo y mercado. Solo los verificados suman PnL y win rate."""
        trader, wanted = state['auto_trader'], par.strip().upper()
        with trader._lock:
            closed = [t for t in trader.trade_history if t.status != 'OPEN' and (not wanted or t.symbol == wanted)]
        groups: Dict[tuple, Dict[str, list]] = {}
        for trade in closed:
            kind = str(trade.pnl_accounting_status or 'LEGACY_UNVERIFIED').upper()
            groups.setdefault((trade.symbol, trade.market_type), {}).setdefault(kind, []).append(float(trade.pnl_usdt or 0.0))
        rows = []
        for (symbol, market), kinds in sorted(groups.items()):
            verified, estimated = kinds.get('VERIFIED', []), kinds.get('ESTIMATED', [])
            wins, losses = sum(x > 0 for x in verified), sum(x < 0 for x in verified)
            rows.append({'par': symbol, 'market_type': market, 'cerrados': sum(map(len, kinds.values())), 'verificados': len(verified), 'estimados': len(estimated), 'desconocidos': len(kinds.get('UNKNOWN', [])), 'legacy_no_verificados': len(kinds.get('LEGACY_UNVERIFIED', [])), 'ganados': wins, 'perdidos': losses, 'win_rate': round(wins / (wins + losses) * 100, 2) if wins + losses else None, 'pnl_usdt': round(sum(verified), 4) if verified else None, 'pnl_estimado_usdt': round(sum(estimated), 4) if estimated else None})
        return {'ok': True, 'read_only': True, 'rendimiento': rows, 'pnl_excluye_funding': True, 'source': 'LOCAL_TRADE_HISTORY'}

    @app.get('/api/estadisticas-ia')
    async def legacy_model_stats():
        card = state['engine'].neural.get_model_card()
        return {**card, 'ok': True, 'read_only': True, 'estadisticas': card}

    @app.get('/api/filtros-stats')
    async def legacy_filter_stats():
        data = state['engine'].diagnostics.snapshot()
        return {'ok': True, 'read_only': True, 'filtros': data['counts'], 'ultimo_ciclo': data['cycle_counts'], 'principales_rechazos': data['top_rejections'], 'source': 'ENGINE_DIAGNOSTICS'}

    @app.get('/analytics')
    async def analytics(request: Request):
        return templates.TemplateResponse(request, 'analytics.html')

    @app.get('/api/analytics/trades')
    async def analytics_trades():
        return {'trades': state['auto_trader'].get_trade_history(500)}

    @app.get('/api/ping-api')
    async def ping_api():
        client=state['futures_client'] if state['bot_config']['scan_futures'] else state['spot_client']
        if not client or not (client.api_key and client.api_secret):return {'ok':False,'error':'Faltan claves Binance de '+state['auto_trader'].trading_mode}
        account,err=await asyncio.to_thread(_read_account,client)
        if not isinstance(account,dict):
            return {'ok':False,'credentials_verified':False,'code':err.get('code'),'error':'Consulta firmada rechazada/no disponible; revisar claves, permisos, IP y conectividad'}
        available=await asyncio.to_thread(state['auto_trader'].sync_account_balance)
        return {'ok':account.get('canTrade') is True and available is not None,'credentials_verified':True,
                'can_trade':account.get('canTrade') is True,'mode':client.trading_mode,'market':client.market_type,
                'available_usdt':available,'message':'Conexión autenticada; no se enviaron órdenes'}

    @app.get('/api/metrics')
    def api_metrics(request: Request):
        _require_metrics_access(request)
        return _runtime_metrics(state)

    @app.get('/metrics')
    def prometheus_metrics(request: Request):
        if not prom_metrics.enabled():
            raise HTTPException(404, 'Prometheus desactivado (PROMETHEUS_ENABLED=1)')
        _require_metrics_access(request)
        body, content_type = prom_metrics.render(_prom_gauges(state))
        return Response(body, headers={'Content-Type': content_type})

    @app.get('/api/status')
    async def status():
        trader = state['auto_trader'].get_stats()
        scanner_stats = state['scanner'].get_stats()
        active = state['engine'].get_active_signal()
        client = state['futures_client'] if state['bot_config']['scan_futures'] else state['spot_client']
        ia_sync_pct: float = 0.0
        ia_sync_label: str = 'Sin datos'
        try:
            recent_sigs = state['scanner'].get_recent_signals(30)
            if recent_sigs:
                confluent = sum((1 for s in recent_sigs if s.get('ia_score', 0) > 0 and s.get('tech_score', 0) > 0 and (abs(s.get('ia_score', 0) - s.get('tech_score', 0)) <= 20)))
                ia_sync_pct = round(confluent / len(recent_sigs) * 100, 1)
                ia_sync_label = 'Alta' if ia_sync_pct >= 70 else 'Media' if ia_sync_pct >= 40 else 'Baja'
        except Exception:
            pass
        agent_info: Dict[str, Any] = {'active': False, 'model': None, 'api_key_set': False}
        try:
            from strategy.llm_client import get_agent_status as _gas
            agent_info = _gas()
        except Exception:
            pass
        _db_row, _unreadable = read_row(_operator_row(decode=False))
        secret_storage_ready = _get_sec_ctx() is not None and (not _unreadable)
        _db_oai_key = (_db_row.get('openai_api_key', '') or '').strip()
        _env_oai_key = os.environ.get('OPENAI_API_KEY', '').strip()
        open_trades = state['auto_trader'].get_open_trades_list()
        is_key_set = agent_info.get('api_key_set', False) or bool(_db_oai_key) or bool(_env_oai_key)
        is_active = bool(agent_info.get('connection_verified', False))
        system = {'version': APP_VERSION, 'secret_storage_ready': secret_storage_ready, 'signal_analysis_mode':state['bot_config']['signal_analysis_mode'],'trading_mode':trader.get('trading_mode','DEMO'), 'real_orders_authorized': os.environ.get('BINANCE_REAL_TRADING_ENABLED', '').strip().lower() in {'1', 'true', 'yes', 'on'} and (not bool(os.environ.get('REPLIT_DEV_DOMAIN'))), 'api_connected': bool(client and getattr(client, 'last_signed_success', 0) > time.time() - 90), 'credentials_available': bool(client and client.api_key and client.api_secret), 'order_destination': 'BINANCE_'+state['auto_trader'].trading_mode, 'execution_ready': bool(state['auto_trader'].enabled and client and (bool(False) or bool(client.api_key and client.api_secret))), 'neural_ready': bool(getattr(state['engine'].neural, 'ready', False)), 'auto_trading': bool(state['auto_trader'].enabled), 'license_tier': state['license_mgr'].tier, 'execution_backend': state['auto_trader'].execution_backend, 'neural_entry_eligible': state['engine'].neural.entry_eligible, 'neural_health_reason': state['engine'].neural.health_reason, 'server_time': _utcnow(), 'ia_sync_pct': ia_sync_pct, 'ia_sync_label': ia_sync_label, 'agent_active': is_active, 'agent_model': agent_info.get('model'), 'agent_api_key_set': is_key_set, 'execution_status': state['auto_trader'].get_execution_status(), 'execution_events': state['auto_trader'].get_execution_events(15), 'execution_reason_counts': state['auto_trader'].get_execution_reason_counts(20), 'blocked_reason_counts': state['auto_trader'].get_blocked_reason_counts(10), 'demo_auto_capacity': bool(getattr(state['auto_trader'], 'auto_capacity_demo', False)), 'capacity_limit': int(state['auto_trader']._capacity_limit())}
        if not system['auto_trading']:
            system['execution_readiness_reason'] = 'AutoTrader deshabilitado (auto_trading=false)'
        elif not system['credentials_available']:
            system['execution_readiness_reason'] = 'Faltan claves Binance del modo seleccionado; no hay ejecución local'
        else:
            system['execution_readiness_reason'] = 'Credenciales configuradas; verificar conexión y permisos Binance'
        neural = state['engine'].neural
        technical_ok=state['engine'].ALLOW_TECHNICAL
        model_ok = neural.entry_eligible or technical_ok
        system['execution_ready'] = system['execution_ready'] and model_ok and (not state['auto_trader']._storage_error) and (not state['auto_trader'].accounting_uncertain)
        if any((field in _unreadable for field in _mode_fields(system['trading_mode']))) and (not system['credentials_available']):
            system['execution_ready'] = False
            system['execution_readiness_reason'] = 'Claves guardadas ilegibles con la clave local; vuelve a introducirlas en API Config'
        if not model_ok:
            system['execution_readiness_reason'] = 'Modelo no elegible: ' + neural.health_reason
        if system['trading_mode'] == 'REAL' and (not system['real_orders_authorized']):
            system['execution_ready'] = False
            system['execution_readiness_reason'] = 'REAL sin autorización local explícita'
        risk = state['auto_trader']._get_risk_manager().status()
        system['risk_breaker_active'] = risk['breaker_active']
        if risk['breaker_active'] or risk['storage_error']:
            system['execution_ready'] = False
            system['execution_readiness_reason'] = 'Breaker de riesgo / estado de riesgo no verificable'
        if not system['api_connected'] or not state['auto_trader'].get_account_info()['exchange_verified']:
            system['execution_ready'] = False
            system['execution_readiness_reason'] = 'Exchange sin conexión/snapshot autenticado reciente'
        if getattr(client,'account_can_trade',None) is not True or not _cached_account_verified(client,system['trading_mode']):
            system['execution_ready']=False
            system['execution_readiness_reason']='Cuenta Binance no confirma permisos canTrade recientes'
        if system['trading_mode'] == 'REAL' and (not state['license_mgr'].can_real_trading()):
            system['execution_ready'] = False
            system['execution_readiness_reason'] = 'Licencia no habilita REAL'
        system['execution_readiness_scope'] = 'GLOBAL; cada señal aún debe superar datos, riesgo, costos y capacidad'
        priority_signal: Any = None
        try:
            recent = state['scanner'].get_recent_signals(50)
            for s in recent:
                if s.get('priority') and s.get('strength') in ('CONFIRMADA', 'DESTACADA'):
                    priority_signal = s
                    break
            if priority_signal is None:
                for s in recent:
                    if s.get('strength') in ('CONFIRMADA', 'DESTACADA'):
                        priority_signal = s
                        break
        except Exception:
            pass
        monitor_session = get_monitor().get_stats()
        system['latency_summary'] = latency.summary_line()
        system['monitor_session'] = monitor_session
        return {'ok': True, 'metrics': {'latency': latency.snapshot(), 'monitor': monitor_session}, 'system': system, 'trader': trader, 'scanner': scanner_stats, 'active_signal': active.to_dict() if active else None, 'open_trades': open_trades, 'priority_signal': priority_signal}

    @app.get('/api/diagnostics/signals')
    async def signal_diagnostics():
        engine, trader = (state['engine'], state['auto_trader'])
        return {'ok': True, 'model': engine.neural.get_model_card(), 'signals': engine.diagnostics.snapshot(), 'scanner': state['scanner'].get_stats(), 'execution': trader.get_execution_status(), 'backend': trader.execution_backend, 'trading_mode': trader.trading_mode, 'technical_strategy_enabled': engine.ALLOW_TECHNICAL, 'auto_trading': trader.enabled, 'storage_error': trader._storage_error, 'accounting_uncertain': trader.accounting_uncertain}

    @app.get('/api/config')
    async def get_config():
        cfg = dict(state['bot_config'])
        trader = state['auto_trader']
        cfg.update({'usdt_per_trade': trader.usdt_per_trade, 'leverage': trader.leverage, 'max_concurrent': trader.max_concurrent, 'trailing_stop_pct': trader.trailing_stop_pct * 100.0, 'trailing_activation_pct': trader.trailing_activation_pct * 100.0, 'use_trailing': bool(trader.use_trailing), 'auto_trading': bool(trader.enabled), 'openai_fail_open_demo': bool(getattr(trader, 'openai_fail_open_demo', False) and trader.trading_mode == 'DEMO'), 'compound_auto': bool(trader.compound_auto), 'min_projected_net_pnl_pct_spot': trader.min_projected_net_pnl_pct_spot, 'min_projected_net_pnl_pct_futures': trader.min_projected_net_pnl_pct_futures, 'engine_min_rr': float(getattr(state.get('engine'), 'MIN_RR', 3.0)), 'engine_min_target_pct': float(getattr(state.get('engine'), 'MIN_TARGET_PCT', 10.0)), 'sell_filter_enabled': bool(getattr(trader, 'sell_filter_enabled', True)), 'sell_min_score': float(getattr(trader, 'sell_min_score', 88.0)), 'loss_cooldown_minutes': int(getattr(trader, 'loss_cooldown_minutes', 30)), 'max_symbol_losses': int(getattr(trader, 'max_symbol_losses', 2)), 'symbol_loss_window_minutes': int(getattr(trader, 'symbol_loss_window_minutes', 120)), 'max_consecutive_losses': int(getattr(trader, 'max_consecutive_losses', 3)), 'drawdown_pause_minutes': int(getattr(trader, 'drawdown_pause_minutes', 30)), 'max_altcoin_leverage': int(getattr(trader, 'max_altcoin_leverage', 5)), 'max_microcap_leverage': int(getattr(trader, 'max_microcap_leverage', 3))})
        cfg['auto_capacity_demo'] = bool(getattr(trader, 'auto_capacity_demo', False))
        cfg['capacity_limit'] = int(trader._capacity_limit())
        try:
            with trader._lock:
                external = [t for t in trader.open_trades.values() if trader._is_external_trade(t)]
                cfg['managed_open_trades'] = len(trader.open_trades) - len(external)
                cfg['imported_open_trades'] = len(external)
        except Exception:
            cfg['managed_open_trades'] = 0
            cfg['imported_open_trades'] = 0
        return cfg

    async def _update_config(payload: Dict[str, Any], allow_autotrader_toggle: bool=False):
        if 'auto_trading' in payload and not allow_autotrader_toggle:
            raise HTTPException(400, 'AutoTrader se activa por separado; usar /api/config/toggle-autotrader')
        unknown = set(payload) - set(DEFAULT_CONFIG)
        if unknown:
            raise HTTPException(400, 'Claves de config no admitidas: ' + ', '.join(sorted(unknown)))
        trader = state['auto_trader']
        try:
            cfg = normalize_config({**state['bot_config'], **payload})
        except ConfigError as exc:
            raise HTTPException(422, str(exc))
        if not allow_autotrader_toggle:
            cfg['auto_trading'] = bool(trader.enabled)
        old = state['bot_config']
        if 'initial_deposit' in payload and cfg['initial_deposit'] != old['initial_deposit']:
            raise HTTPException(409, 'Capital inicial solo al crear instalación; depósitos Binance conservan auditoría')
        if any((cfg[k] != old.get(k) for k in ('trading_mode', 'demo_execution_backend'))):
            raise HTTPException(409, 'Usar /api/mode para cambiar entorno/backend sin exposición')
        if cfg['max_concurrent'] < len(trader.open_trades) + len(trader._pending_snipers):
            raise HTTPException(409, 'Capacidad no puede reducirse por debajo de exposición/reservas')
        if cfg['auto_trading'] and (trader._storage_error or trader.accounting_uncertain):
            raise HTTPException(409, 'Resolver estado incierto/persistencia antes de activar')

        def apply():
            with config_lock, trader._entry_execution_lock, trader._position_action_lock:
                owners=(trader,state['engine'],state['scanner'])
                snapshots=[dict(obj.__dict__) for obj in owners]
                prior=dict(old)
                try:
                    state['save_config'](cfg)
                    trader.usdt_per_trade = cfg['usdt_per_trade']
                    trader.leverage = cfg['leverage']
                    trader.max_concurrent = cfg['max_concurrent']
                    trader.use_trailing = cfg['use_trailing']
                    trader.trailing_stop_pct = cfg['trailing_stop_pct'] / 100
                    trader.trailing_activation_pct = cfg['trailing_activation_pct'] / 100
                    trader.trailing_before_tp1_demo = cfg['trailing_before_tp1_demo']
                    trader.compound_auto = False
                    for key in ('timestop_min', 'timestop_enabled', 'timestop_profit_buffer_pct', 'require_openai_entry_approval', 'openai_entry_timeout_sec', 'sell_filter_enabled', 'sell_min_score', 'loss_cooldown_minutes', 'max_symbol_losses', 'symbol_loss_window_minutes', 'max_consecutive_losses', 'drawdown_pause_minutes', 'max_altcoin_leverage', 'max_microcap_leverage', 'default_slippage_pct', 'min_projected_net_pnl_pct', 'min_projected_net_pnl_pct_spot', 'min_projected_net_pnl_pct_futures'):
                        setattr(trader, key, cfg[key])
                    trader.openai_fail_open_demo = bool(cfg['openai_fail_open_demo'] and trader.trading_mode == 'DEMO')
                    trader.enabled = cfg['auto_trading']
                    trader.apply_quality_config(cfg)
                    state['engine'].configure_from_config(cfg)
                    scan = state['scanner']
                    scan.scan_interval = cfg['scan_interval']
                    scan.batch_size = cfg['scan_batch_size']
                    scan.max_workers = cfg['scan_max_workers']
                    scan.min_volume_24h_usdt = cfg['min_volume_24h_usdt']
                    scan.scan_all_pairs = cfg['scan_all_pairs']
                    scan.whitelist_pairs = cfg['whitelist_pairs']
                    scan.MACRO_SOFT_GATE = cfg['macro_soft_gate']
                    scan.MACRO_PENALTY_OPPOSITE = cfg['macro_penalty_opposite']
                    scan.MACRO_PENALTY_NEUTRAL = cfg['macro_penalty_neutral']
                    scan.set_markets(scan_futures=cfg['scan_futures'], scan_spot=cfg['scan_spot'])
                    configure_environment(cfg)
                    old.clear()
                    old.update(cfg)
                except Exception:
                    for obj,snapshot in zip(owners,snapshots):
                        obj.__dict__.clear();obj.__dict__.update(snapshot)
                    old.clear();old.update(prior);configure_environment(prior)
                    try:state['save_config'](prior)
                    except Exception:
                        trader.enabled=False
                        trader._storage_error='Rollback de configuración no persistido; resolver almacenamiento antes de operar'
                    raise
            return {'ok': True, 'config': dict(cfg)}
        return await asyncio.to_thread(apply)

    @app.post('/api/config')
    async def update_config(payload: Dict[str, Any]):
        return await _update_config(payload)

    @app.post('/api/config/toggle-autotrader')
    async def toggle_autotrader():
        trader = state['auto_trader']
        result = await _update_config({'auto_trading': not trader.enabled}, allow_autotrader_toggle=True)
        return {'ok': True, 'enabled': trader.enabled, 'state': 'activado' if trader.enabled else 'desactivado'}

    @app.post('/api/mode')
    async def change_mode(payload: Dict[str, Any]):
        mode = str(payload.get('mode', '')).upper()
        backend = str(payload.get('backend', state['bot_config'].get('demo_execution_backend', 'EXCHANGE'))).upper()
        if mode not in {'REAL','DEMO'} or backend!='EXCHANGE':
            raise HTTPException(400, 'Modo/backend inválido')
        with config_lock:
            refresh_clients(mode, backend=backend)
        account = 'Binance Demo Trading' if mode == 'DEMO' else 'cuenta REAL de Binance'
        return {'ok': True, 'mode': mode, 'backend': state['auto_trader'].execution_backend, 'auto_trading': False, 'message': f'Modo {mode} activo ({account}). AutoTrader queda apagado hasta que lo actives.'}

    @app.get('/api/signals')
    async def signals(limit: int=20):
        return {'signals': state['scanner'].get_recent_signals(max(1, min(limit, 200)))}

    @app.get('/api/model/card')
    async def model_card():
        """Ficha del modelo neuronal en servicio (arquitectura, calibración,
        umbrales operativos, métricas OOS del entrenamiento)."""
        try:
            return state['engine'].neural.get_model_card()
        except Exception as exc:
            return {'ready': False, 'error': str(exc)}

    @app.post('/api/model/reload')
    async def model_reload():
        """Recarga el checkpoint campeón tras una promoción sin reiniciar."""
        try:
            neural = state['engine'].neural
            neural._load()
            return {'ok': True, 'card': neural.get_model_card()}
        except Exception as exc:
            raise HTTPException(500, f'reload falló: {exc}')

    @app.get('/api/model/registry')
    async def model_registry():
        """Historial campeón/aspirante del autoaprendizaje."""
        try:
            from train_neural import load_registry
            return load_registry()
        except Exception as exc:
            return {'champion': None, 'history': [], 'error': str(exc)}

    @app.get('/api/signals/tracking')
    async def signals_tracking(limit: int=50):
        """Seguimiento del ciclo de vida: activas, sombras y agregados MFE/MAE."""
        try:
            from signal_tracker import get_tracker
            tracker = get_tracker()
            return {'stats': tracker.get_stats(), 'active': tracker.get_active(), 'shadow': tracker.get_shadow()[:max(1, min(limit, 200))], 'history': tracker.get_history(limit)}
        except Exception as exc:
            return {'error': str(exc)}

    @app.get('/api/risk/status')
    async def risk_status():
        """Estado del RiskManager: breakers, PnL diario/semanal y límites."""
        try:
            from risk_manager import get_risk_manager
            return state['auto_trader']._get_risk_manager().status()
        except Exception as exc:
            return {'enabled': False, 'error': str(exc)}

    @app.post('/api/backtest/run')
    async def backtest_run(payload: Dict[str, Any]=None):
        """Lanza un backtest walk-forward en segundo plano."""
        try:
            from backtest import run_backtest_background, get_backtest_state
            payload = payload or {}
            symbols = payload.get('symbols')
            if isinstance(symbols, str):
                symbols = [s.strip().upper() for s in symbols.split(',') if s.strip()]
            started = run_backtest_background(symbols=symbols or None, days=int(payload.get('days', 30) or 30), step_bars=int(payload.get('step_bars', 3) or 3), initial_balance=float(payload.get('initial_balance', 1000.0) or 1000.0))
            if not started:
                return {'ok': False, 'message': 'ya hay un backtest en curso', 'state': get_backtest_state()}
            return {'ok': True, 'state': get_backtest_state()}
        except Exception as exc:
            raise HTTPException(500, f'backtest no iniciado: {exc}')

    @app.get('/api/backtest/status')
    async def backtest_status():
        try:
            from backtest import get_backtest_state
            return get_backtest_state()
        except Exception as exc:
            return {'running': False, 'error': str(exc)}

    @app.get('/api/backtest/report')
    async def backtest_report():
        """Último informe de backtest persistido (JSON)."""
        try:
            import backtest as _bt
            if os.path.exists(_bt.RESULTS_PATH):
                with open(_bt.RESULTS_PATH, encoding='utf-8') as f:
                    return json.load(f)
            return {'ok': False, 'message': 'sin resultados: ejecuta /api/backtest/run'}
        except Exception as exc:
            return {'ok': False, 'error': str(exc)}

    @app.post('/api/signals/clear')
    async def clear_signals():
        with state['scanner']._lock:
            state['scanner'].signals_found.clear()
        with state['engine']._lock:
            state['engine'].active_signal = None
        return {'ok': True}

    @app.get('/api/scanner/stats')
    async def scanner_stats():
        stats = state['scanner'].get_stats()
        stats.setdefault('scan_paused', False)
        stats.setdefault('pause_reason', '')
        stats.update(state['scanner'].get_universe_info())
        return stats

    @app.post('/api/scanner/start')
    async def scanner_start():
        state['scanner'].start()
        return {'ok': True, 'message': 'Scanner iniciado'}

    @app.post('/api/scanner/stop')
    async def scanner_stop():
        state['scanner'].stop()
        return {'ok': True, 'message': 'Scanner detenido'}

    @app.post('/api/scanner/scan-now')
    async def scanner_now():
        if not manual_scan_lock.acquire(blocking=False):
            return {'ok': False, 'message': 'Ya hay un escaneo en ejecución'}
        state['manual_scan_running'] = True

        def _run():
            try:
                state['scanner']._run_full_scan()
            except Exception:
                log.exception('Error en escaneo manual')
            finally:
                state['manual_scan_running'] = False
                manual_scan_lock.release()
        threading.Thread(target=_run, daemon=True, name='ManualScan').start()
        return {'ok': True, 'message': 'Escaneo iniciado'}

    @app.get('/api/trades/open')
    async def open_trades():
        trader = state['auto_trader']
        managed = trader.get_open_trades_list()
        external = trader.get_external_positions_list()
        return {'trades': managed, 'external_positions': external, 'managed_count': len(managed), 'external_count': len(external), 'max_concurrent': int(trader.max_concurrent)}

    @app.get('/api/trades/history')
    async def trade_history(limit: int=100):
        trader = state['auto_trader']
        return {'trades': trader.get_trade_history(max(1, min(limit, 500))), 'stats': trader.get_stats()}

    @app.post('/api/trades/close')
    async def close_trade(payload: Dict[str, Any]):
        trade_id = str(payload.get('trade_id', ''))
        if not trade_id:
            raise HTTPException(404, 'Trade no encontrado')
        closed = await asyncio.to_thread(state['auto_trader'].close_trade_manual, trade_id)
        if not closed:
            raise HTTPException(404, 'Trade no encontrado')
        return {'ok': True, 'message': 'Trade cerrado'}

    @app.post('/api/trades/import')
    async def import_trades():
        result = await asyncio.to_thread(state['auto_trader'].import_binance_positions)
        return result

    @app.post('/api/trades/reconcile')
    async def reconcile_trades():
        """Reconciliar órdenes/posiciones propias; informar externas sin importarlas.
        Flat sin fills verificables no inventa PnL ni oculta incertidumbre.
        """
        result = await asyncio.to_thread(state['auto_trader'].reconcile_with_binance)
        return result

    @app.post('/api/trades/sync')
    async def sync_trades():
        reconcile = await asyncio.to_thread(state['auto_trader'].reconcile_with_binance)
        result = await asyncio.to_thread(state['auto_trader'].sync_from_binance)
        result['reconcile'] = reconcile
        result['mode'] = state['auto_trader'].trading_mode
        result['ok'] = not bool(result.get('errors') or reconcile.get('errors'))
        return result

    @app.post('/api/trades/force-close-local')
    async def force_close_local(payload: Dict[str, Any]):
        raise HTTPException(409, 'No ocultar exposición con cierre local: usar cierre normal/reconciliación flat verificada')

    @app.post('/api/trades/purge-imports')
    async def purge_imports():
        raise HTTPException(409, 'No se purgan imports desconocidos. Reconciliar usando el cliente del entorno correcto.')

    @app.post('/api/trades/manual')
    async def manual_trade(payload: Dict[str, Any]):
        raise HTTPException(409, 'Entrada artificial deshabilitada: no se fabrican scores 100 ni se modifica presupuesto global. Usar señales completas del Scanner/Engine.')

    @app.get('/api/account/investment')
    async def investment():
        return state['auto_trader'].get_account_info()

    @app.post('/api/account/investment')
    async def investment_change(payload: Dict[str, Any]):
        action = str(payload.get('action', '')).lower()
        amount = float(payload.get('amount', 0) or 0)
        result = state['auto_trader'].deposit(amount) if action == 'deposit' else state['auto_trader'].withdraw(amount)
        if not result.get('ok'):
            raise HTTPException(400, result.get('error', 'Operación inválida'))
        return result

    def _account_payload() -> Dict[str, Any]:
        spot, futures = (state['spot_client'], state['futures_client'])
        has_api = bool(spot and spot.api_key)
        result: Dict[str, Any] = {'has_api': has_api, 'mode': state['auto_trader'].trading_mode, 'spot': {'positions': [], 'open_orders': []}, 'futures': {'positions': [], 'open_orders': []}}
        if not has_api:
            return result
        spot_acc = spot.get_account() or {}
        prices = state['scanner'].get_prices('SPOT') or {}
        positions = []
        for b in spot_acc.get('balances', []):
            free, locked = (float(b.get('free', 0) or 0), float(b.get('locked', 0) or 0))
            total = free + locked
            if total <= 0:
                continue
            asset = b.get('asset', '')
            price = 1.0 if asset == 'USDT' else float(prices.get(asset + 'USDT', 0) or 0)
            value = total * price
            if value >= 0.5:
                positions.append({'asset': asset, 'free': free, 'locked': locked, 'total': total, 'price_usdt': price, 'value_usdt': value})
        result['spot'] = {'positions': positions, 'open_orders': spot.get_open_orders()}
        result['futures'] = {'positions': futures.get_open_positions(), 'open_orders': futures.get_open_orders()}
        return result

    @app.get('/api/account')
    async def account():
        try:
            return await asyncio.to_thread(_account_payload)
        except Exception as exc:
            log.warning('Cuenta Binance no disponible: %s', exc)
            return {'has_api': bool(state['spot_client'].api_key), 'mode': state['auto_trader'].trading_mode, 'spot': {'positions': [], 'open_orders': []}, 'futures': {'positions': [], 'open_orders': []}, 'warning': str(exc)}

    @app.get('/api/account/balance')
    async def account_balance_binance():
        trader=state['auto_trader'];mode=trader.trading_mode
        available=await asyncio.to_thread(trader.sync_account_balance)
        info=trader.get_account_info()
        return {'mode':mode,'backend':'EXCHANGE','source':'BINANCE_'+mode if available is not None else 'UNVERIFIED',
                'total_usdt':info['account_balance'] if available is not None else None,'available_usdt':available,
                'spot_usdt':info['market_balances'].get('SPOT',{}).get('wallet_usdt'),
                'futures_usdt':info['market_balances'].get('FUTURES',{}).get('wallet_usdt'),
                'market_balances':info['market_balances'],
                'exchange_verified':available is not None,'snapshot_at':info.get('exchange_snapshot_at'),
                'error':None if available is not None else 'Sin snapshot autenticado; revisar claves, permisos o conexión'}

    @app.get('/api/account/open-orders')
    async def account_open_orders():
        if not state['spot_client'].api_key:
            return {'spot': [], 'futures': []}
        return {'spot': await asyncio.to_thread(state['spot_client'].get_open_orders), 'futures': await asyncio.to_thread(state['futures_client'].get_open_orders)}

    @app.get('/api/account/order-history')
    async def order_history(symbol: str='', symbols: str='', limit: int=20):
        if not state['spot_client'].api_key:
            return {'spot': [], 'futures': []}
        raw = symbols or symbol
        if raw:
            sym_list = [s.strip().upper() for s in raw.split(',') if s.strip()]
        else:
            trader = state['auto_trader']
            with trader._lock:
                bot_syms = list({t.symbol for t in list(trader.open_trades.values()) + trader.trade_history})
            sym_list = list(dict.fromkeys(bot_syms + ['BTCUSDT', 'ETHUSDT']))[:8]
        limit = max(1, min(int(limit), 50))
        spot_all, fut_all = ([], [])
        for sym in sym_list:
            try:
                r = await asyncio.to_thread(state['spot_client'].get_all_orders, sym, limit)
                spot_all.extend(r or [])
            except Exception:
                pass
            try:
                r = await asyncio.to_thread(state['futures_client'].get_all_orders, sym, limit)
                fut_all.extend(r or [])
            except Exception:
                pass
        return {'spot': spot_all, 'futures': fut_all}

    @app.get('/api/account/my-trades')
    async def my_trades(symbol: str='', symbols: str='', market: str='ALL', limit: int=50):
        if not state['spot_client'].api_key:
            return {'spot_trades': [], 'futures_trades': [], 'futures_income': [], 'error': 'Sin API key'}
        raw = symbols or symbol
        if raw:
            sym_list = [s.strip().upper() for s in raw.split(',') if s.strip()]
        else:
            trader = state['auto_trader']
            with trader._lock:
                bot_syms = list({t.symbol for t in list(trader.open_trades.values()) + trader.trade_history})
            sym_list = list(dict.fromkeys(bot_syms + ['BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'XRPUSDT']))[:12]
        limit = max(1, min(int(limit), 100))
        mkt = market.upper()
        spot_trades, futures_trades, futures_income = ([], [], [])
        if mkt in ('SPOT', 'ALL'):
            try:
                spot_trades = await asyncio.to_thread(state['spot_client'].get_my_trades_multi, sym_list, min(limit, 50))
            except Exception as e:
                log.warning('my_trades spot: %s', e)
        if mkt in ('FUTURES', 'ALL'):
            try:
                futures_trades = await asyncio.to_thread(state['futures_client'].get_user_trades_futures_multi, sym_list, min(limit, 50))
            except Exception as e:
                log.warning('my_trades futures: %s', e)
            try:
                futures_income = await asyncio.to_thread(state['futures_client'].get_income_history, 'REALIZED_PNL', min(limit, 100))
            except Exception as e:
                log.warning('my_trades income: %s', e)
        return {'spot_trades': spot_trades, 'futures_trades': futures_trades, 'futures_income': futures_income}

    @app.post('/api/account/reset')
    async def reset_account(payload: Dict[str, Any]):
        raise HTTPException(409, 'Reset que borra pérdidas/historial deshabilitado. Depósitos Binance conservan auditoría; iniciar instalación separada para otro experimento.')

    @app.get('/api/market/movers')
    async def movers(market: str='FUTURES', limit: int=15):
        return {'movers': await asyncio.to_thread(state['scanner'].get_top_movers, market.upper(), min(max(limit, 1), 50))}

    @app.get('/api/market/prices')
    async def prices(market: str='FUTURES'):
        return {'prices': await asyncio.to_thread(state['scanner'].get_prices, market.upper())}

    @app.post('/api/settings/login')
    async def settings_login(payload: Dict[str, Any]):
        row = _operator_row(decode=False)
        username = str(payload.get('username', ''))
        password = str(payload.get('password', ''))
        if len(username) > 128 or len(password) > 256:
            raise HTTPException(400, 'Credenciales fuera de longitud admitida')
        if username != row['username'] or not verify_password(password, row['password_hash']):
            raise HTTPException(401, 'Usuario o contraseña incorrectos')
        first = row.get('pwd_source', 'default') in ('default', 'env')
        return {'ok': True, 'token': create_admin_token(username), 'first_login': first}

    def _apply_telegram(row):
        state['notifier'].bot_token, state['notifier'].chat_id = resolve_telegram(row)

    @app.get('/api/settings/status')
    async def settings_status():
        row, unreadable = read_row(_operator_row(decode=False))

        def info(mode: str) -> Dict[str, Any]:
            fields, from_env = _mode_fields(mode), _env_credentials(mode)
            key, secret = resolve_credentials({**state['bot_config'], 'trading_mode': mode}, row)
            result = {'api_key_set': bool(key), 'api_secret_set': bool(secret), 'api_key_masked': _mask(key), 'source': 'ENV' if from_env else 'ENCRYPTED_DATABASE', 'unreadable': any((field in unreadable for field in fields))}
            if len(from_env) == 1:
                result['warning'] = f'.env solo tiene {from_env[0]}: completa la pareja o bórrala para usar las claves guardadas aquí.'
            elif from_env and any((row.get(field) for field in fields)):
                result['warning'] = 'Se usan las claves de .env; las guardadas aquí quedan en espera hasta que borres aquellas y reinicies.'
            elif result['unreadable'] and not from_env:
                result['warning'] = 'Hay claves guardadas que ya no se pueden descifrar (cambió la clave local o el nombre del equipo). Vuelve a introducirlas.'
            return result
        real = info('REAL')
        demo = info('DEMO')
        if not demo['api_key_set'] and 'warning' not in demo:
            demo['warning'] = 'Configura claves de Binance Demo Trading (demo-api.binance.com).'
        telegram_token, telegram_chat = resolve_telegram(row)
        openai_key = row.get('openai_api_key', '') or os.environ.get('OPENAI_API_KEY', '')
        return {'real': real, 'demo': demo, 'trading_mode': state['auto_trader'].trading_mode, 'real_orders_authorized': os.environ.get('BINANCE_REAL_TRADING_ENABLED', '').strip().lower() in {'1', 'true', 'yes', 'on'} and (not bool(os.environ.get('REPLIT_DEV_DOMAIN'))), 'telegram': {'token_set': bool(telegram_token), 'chat_set': bool(telegram_chat), 'unreadable': 'telegram_token' in unreadable}, 'security': state['security_status'](), 'openai': {'api_key_set': bool(openai_key), 'api_key_masked': _mask(openai_key), 'unreadable': 'openai_api_key' in unreadable}}

    @app.post('/api/settings/api-keys')
    async def save_api_keys(payload: Dict[str, Any], authorization: Optional[str]=Header(None)):
        _require_token(authorization)
        allowed = {'username', 'binance_api_key', 'binance_api_secret', 'binance_demo_api_key', 'binance_demo_api_secret', 'telegram_token', 'telegram_chat', 'openai_api_key'}
        updates = {k: str(v).strip() for k, v in payload.items() if k in allowed and v is not None}
        if 'new_password' in payload:
            password = str(payload['new_password'])
            if len(password) < 12:
                raise HTTPException(400, 'La contraseña debe tener al menos 12 caracteres')
            updates['password_hash'] = hash_password(password)
            updates['pwd_source'] = 'user_set'
        if not updates:
            raise HTTPException(400, 'No hay datos válidos para guardar')
        saved_modes = [mode for mode in ('DEMO', 'REAL') if any((field in updates for field in _mode_fields(mode)))]
        for mode in saved_modes:
            # Una key nueva con el secret anterior falla siempre: se guarda o se borra la pareja.
            if len({bool(updates.get(field)) for field in _mode_fields(mode)}) != 1:
                raise HTTPException(400, f'Introduce juntas la API Key y el API Secret de {mode}')
        trader=state['auto_trader']
        with config_lock,trader._entry_execution_lock,trader._position_action_lock:
            if state['auto_trader'].open_trades or state['auto_trader']._pending_snipers or state['auto_trader']._stop_controller.has_any_uncertain():
                raise HTTPException(409,'No cambiar credenciales con exposición, pendientes o stops inciertos')
            try:
                updates = {key: seal(value) if key in SECRET_FIELDS else value for key, value in updates.items()}
            except ValueError as exc:
                raise HTTPException(400, str(exc))
            was_enabled=bool(trader.enabled)
            paused={**state['bot_config'],'auto_trading':False}
            state['save_config'](paused)
            state['auto_trader'].enabled=False
            state['bot_config'].clear();state['bot_config'].update(paused)

            def store(conn, values):
                assignments = ', '.join((f'{k}=?' for k in values))
                conn.execute(f"UPDATE operator_config SET {assignments}, updated_at=datetime('now') WHERE id=1", tuple(values.values()))
            with db() as conn:
                current = dict(conn.execute('SELECT * FROM operator_config WHERE id=1').fetchone())
                store(conn, updates)
            try:
                refresh_clients()
            except Exception:
                # Sin clientes nuevos no hay cambio: la base vuelve a coincidir con lo que está en uso.
                with db() as conn:
                    store(conn, {key: current[key] for key in updates})
                raise
            row = _operator_row()
            _apply_telegram(row)
            oai_key = row.get('openai_api_key', '') or ''
            if oai_key:
                os.environ['OPENAI_API_KEY'] = oai_key
                try:
                    from strategy.llm_client import _get_openai
                    _get_openai()
                except Exception:
                    pass
            elif 'openai_api_key' in (payload or {}):
                os.environ.pop('OPENAI_API_KEY', None)
        message = 'Configuración guardada correctamente.'
        if was_enabled:
            message += ' AutoTrader quedó apagado; actívalo de nuevo cuando lo hayas revisado.'
        result = {'ok': True, 'message': message}
        overridden = [name for mode in saved_modes for name in _env_credentials(mode)]
        if overridden:
            result['warning'] = 'El programa seguirá usando ' + ', '.join(overridden) + ' de .env. Borra esas líneas y reinicia para usar las claves que acabas de guardar.'
        return result

    @app.post('/api/settings/test-connection')
    async def test_connection(payload: Dict[str,Any],authorization: Optional[str]=Header(None)):
        _require_token(authorization)
        mode=str(payload.get('mode',state['auto_trader'].trading_mode)).upper()
        market=str(payload.get('market','BOTH' if state['bot_config']['scan_spot'] and state['bot_config']['scan_futures'] else 'FUTURES' if state['bot_config']['scan_futures'] else 'SPOT')).upper()
        if mode not in {'REAL','DEMO'} or market not in {'SPOT','FUTURES','BOTH'}:raise HTTPException(400,'Modo/mercado inválido')
        row=_operator_row();key,secret=resolve_credentials({**state['bot_config'],'trading_mode':mode},row)
        if not key or not secret:return {'ok':False,'error':'Faltan credenciales completas '+mode}
        checks={};problems=[]
        for kind in ('SPOT','FUTURES') if market=='BOTH' else (market,):
            native=state['spot_client'] if kind=='SPOT' else state['futures_client']
            if native.trading_mode!=mode:native=BinanceClient(api_key=key,api_secret=secret,market_type=kind,trading_mode=mode)
            account,error=await asyncio.to_thread(_read_account,native)
            checks[kind]={'credentials_verified':isinstance(account,dict),'can_trade':isinstance(account,dict) and account.get('canTrade') is True,
                          'code':error.get('code')}
            if not checks[kind]['credentials_verified']:problems.append(f'{kind}: {_connection_problem(error)}')
            elif not checks[kind]['can_trade']:problems.append(f'{kind}: la clave conecta, pero no tiene permiso para operar en este mercado')
        if mode==state['auto_trader'].trading_mode:await asyncio.to_thread(state['auto_trader'].sync_account_balance)
        result={'ok':not problems,'mode':mode,'markets':checks,
                'message':'Verificación firmada de mercados seleccionados; no se enviaron órdenes'}
        if problems:result['error']='. '.join(problems)
        return result

    @app.get('/api/settings/test-openai')
    async def test_openai():
        """Prueba autenticación OpenAI con timeout, sin activar ni sincronizar el agente."""
        api_key = os.environ.get('OPENAI_API_KEY', '').strip()
        if not api_key:
            row = _operator_row()
            api_key = (row.get('openai_api_key', '') or '').strip()
        if not api_key:
            return {'ok': False, 'error': 'No hay API Key de OpenAI configurada. Ingresa una en 🤖 API Key OpenAI.'}
        try:
            import openai as _oai
            def probe():
                client = _oai.OpenAI(api_key=api_key, timeout=5.0, max_retries=0)
                models = client.models.list(timeout=5.0)
                return len(models.data)
            model_count = await asyncio.to_thread(probe)
            return {'ok': True, 'message': f'OpenAI autenticado; {model_count} modelos visibles. La prueba no activa el agente ni AutoTrader.'}
        except Exception as exc:
            err = str(exc)
            if 'Incorrect API key' in err or 'invalid_api_key' in err:
                return {'ok': False, 'error': 'API Key inválida. Verifica que la copiaste correctamente desde platform.openai.com.'}
            return {'ok': False, 'error': f'Error OpenAI: {err[:200]}'}

    @app.post('/api/telegram/test')
    async def telegram_test(authorization: Optional[str]=Header(None)):
        _require_token(authorization)
        _apply_telegram(_operator_row())
        if not state['notifier'].enabled:
            return {'ok': False, 'error': 'Telegram no está configurado'}
        ok = await asyncio.to_thread(state['notifier'].send_message, 'Crypto Binance System IA: conexión de Telegram correcta')
        return {'ok': bool(ok), 'error': None if ok else 'Telegram rechazó el mensaje'}

    @app.get('/api/agent/status')
    async def agent_status():
        """Estado en tiempo real del Agente Validador IA (OpenAI)."""
        try:
            from strategy.llm_client import get_agent_status as _gas
            st = _gas()
        except Exception:
            st = {'active': False, 'model': None, 'api_key_set': False, 'calls_total': 0, 'calls_ok': 0, 'calls_rejected': 0, 'last_call_ts': None, 'last_action': None, 'last_error': None}
        row = _operator_row()
        api_key_set = bool(st.get('api_key_set') or row.get('openai_api_key', '') or os.environ.get('OPENAI_API_KEY', ''))
        st['api_key_set'] = api_key_set
        return st

    @app.get('/api/neural/status')
    async def neural_status():
        import train_neural
        neural = state['engine'].neural
        model_path = neural.MODEL_PATH
        scaler_path = neural.SCALER_PATH
        model_exists = os.path.exists(model_path)
        model_meta: dict = {}
        if model_exists and TORCH_AVAILABLE:
            try:
                import torch
                ckpt = torch.load(model_path, map_location='cpu', weights_only=True)
                model_meta = {'exists': True, 'last_trained': ckpt.get('trained_at'), 'val_acc': ckpt.get('val_acc'), 'samples': ckpt.get('samples'), 'pairs': ckpt.get('pairs', []), 'size_kb': round(os.path.getsize(model_path) / 1024, 1)}
            except Exception:
                model_meta = {'exists': True, 'last_trained': None, 'val_acc': None, 'samples': None, 'pairs': [], 'size_kb': 0}
        else:
            model_meta = {'exists': False}
        training_state = train_neural.get_training_state()
        candidate_meta = None
        candidate_dir = Path(model_path).parent / 'model_candidates'
        try:
            manifests = sorted(candidate_dir.glob('candidate_*.json'), key=lambda p: p.stat().st_mtime, reverse=True)
            if manifests:
                candidate_meta = json.loads(manifests[0].read_text(encoding='utf-8'))
        except Exception as exc:
            log.warning('No se pudo leer manifiesto de candidato neural: %s', exc)
        ready = bool(neural.ready)
        return {'torch_available': TORCH_AVAILABLE, 'ready': ready, 'device': str(neural.device) if neural.device else 'cpu', 'model_path': model_path, 'model_exists': model_exists, 'scaler_exists': os.path.exists(scaler_path), 'feature_count': neural.input_size, 'feature_version': neural.feature_version, 'entry_eligible': neural.entry_eligible, 'health_reason': neural.health_reason, 'confidence_is_win_probability': False, 'neural_ready': ready, 'model': model_meta, 'training': training_state, 'latest_candidate': candidate_meta, 'promotion_policy': 'manual_independent_oos_gate'}

    @app.post('/api/neural/reload')
    async def neural_reload():
        if state['auto_trader'].open_trades or state['auto_trader']._pending_snipers:
            raise HTTPException(409, 'No recargar modelo con exposición/pendientes')
        state['engine'].neural._load()
        ready = bool(state['engine'].neural.ready)
        return {'ok': ready, 'ready': ready, 'entry_eligible': state['engine'].neural.entry_eligible, 'message': state['engine'].neural.health_reason}

    @app.post('/api/neural/train')
    async def neural_train(payload: Dict[str, Any]=None):
        if not TORCH_AVAILABLE:
            return {'ok': False, 'message': 'PyTorch no está instalado en este entorno'}
        import train_neural
        state_now = train_neural.get_training_state()
        if state_now.get('running'):
            return {'ok': False, 'message': 'Ya hay un entrenamiento en curso'}
        payload = payload or {}
        epochs = int(payload.get('epochs', 90))
        pairs_raw = payload.get('pairs')
        pairs = pairs_raw if isinstance(pairs_raw, list) and pairs_raw else None
        epochs = max(5, min(150, epochs))
        await asyncio.to_thread(train_neural.train_background, pairs, epochs)
        return {'ok': True, 'message': f'Entrenamiento de candidato iniciado — {epochs} épocas. El modelo activo no se reemplaza; requiere validación OOS independiente.'}

    @app.get('/api/monitor/stats')
    async def monitor_stats():
        mon = state['monitor']
        try:
            return mon.get_stats()
        except Exception:
            return {'pares_analizados': 0, 'pares_rechazados': 0, 'senales_generadas': 0, 'trades_ejecutados': 0, 'trades_ganados': 0, 'trades_perdidos': 0, 'errores': 0, 'uptime_s': 0, 'win_rate': 0.0}

    @app.get('/api/monitor/events')
    async def monitor_events(limit: int=100, tipo: str='', nivel: str=''):
        mon = state['monitor']
        try:
            events = mon.get_eventos(limit=max(1, min(limit, 500)), tipo=tipo if tipo else None, nivel=nivel if nivel else None)
            return {'events': events}
        except Exception:
            return {'events': []}

    @app.get('/api/monitor/analysis-log')
    async def monitor_analysis(lines: int=150, nivel: str=''):
        mon = state['monitor']
        try:
            data = mon.get_analisis_log_lines(lines=max(1, min(lines, 2000)), nivel=nivel if nivel else None)
            return {'analysis': data, 'lines': data}
        except Exception:
            return {'analysis': [], 'lines': []}

    @app.get('/api/logs')
    async def logs(lines: int=200, level: str=''):
        path = Path(state['log_file'])
        try:
            if not path.exists():
                return {'ok': True, 'lines': [], 'logs': [], 'text': '', 'returned': 0, 'total': 0, 'log_file': path.name}
            cache_key = (str(path.resolve()), path.stat().st_mtime_ns, path.stat().st_size)
            now = __import__('time').monotonic()
            with _LOG_CACHE_LOCK:
                cached = dict(_LOG_CACHE)
            if cached.get('key') == cache_key and now - float(cached.get('ts', 0.0)) < _LOG_CACHE_TTL:
                all_content, total = (cached['lines'], cached['total'])
            else:
                all_content, total = await asyncio.to_thread(_collect_log_lines, path, 2000)
                with _LOG_CACHE_LOCK:
                    _LOG_CACHE.update({'key': cache_key, 'ts': now, 'lines': all_content, 'total': total})
            filtered = all_content
            if level:
                needle = level.upper()
                filtered = [l for l in all_content if needle in l.upper()]
            content = filtered[-max(1, min(lines, 2000)):]
            return {'ok': True, 'lines': content, 'logs': content, 'text': '\n'.join(content), 'returned': len(content), 'total': total, 'log_file': path.name}
        except Exception as exc:
            log.exception('No se pudo leer el archivo de logs')
            return {'ok': False, 'lines': [], 'logs': [], 'text': '', 'returned': 0, 'total': 0, 'log_file': path.name, 'error': f'No se pudo leer el log: {str(exc)[:180]}'}

    @app.get('/api/saoc/file')
    async def saoc_file_download():
        """Descarga directa del último reporte SAOC (.md). Sin autenticación requerida."""
        from saoc_auditor import REPORT_FILE
        rp = Path(REPORT_FILE)
        if not rp.exists():
            raise HTTPException(status_code=404, detail='Reporte SAOC aún no generado. Espera el primer ciclo (~90 s).')
        return FileResponse(path=str(rp), media_type='text/markdown; charset=utf-8', filename='saoc_report.md', headers={'Content-Disposition': 'attachment; filename=saoc_report.md'})

    @app.delete('/api/logs')
    async def clear_logs():
        path = Path(state['log_file'])
        try:
            await asyncio.to_thread(_clear_bot_log_safe, path)
            with _LOG_CACHE_LOCK:
                _LOG_CACHE.update({'key': None, 'ts': 0.0, 'lines': [], 'total': 0})
            return {'ok': True}
        except Exception as e:
            return {'ok': False, 'error': str(e)}

    @app.get('/api/saoc/status')
    async def saoc_status():
        """Estado del daemon SAOC (ciclos completados, último timestamp, etc.)."""
        try:
            from saoc_auditor import get_saoc
            saoc = get_saoc()
            if saoc is None:
                return {'running': False, 'cycle': 0, 'has_report': False, 'error': 'SAOC no inicializado'}
            return saoc.get_status()
        except Exception as e:
            return {'running': False, 'error': str(e)}

    @app.get('/api/saoc/report')
    async def saoc_report():
        """Devuelve el último reporte de diagnóstico en Markdown."""
        try:
            from saoc_auditor import get_saoc, REPORT_FILE
            saoc = get_saoc()
            if saoc is None:
                return {'ok': False, 'report': None, 'message': 'SAOC no inicializado — reinicia el bot'}
            report = saoc.get_report()
            if report is None:
                rp = Path(REPORT_FILE)
                if rp.exists():
                    report = rp.read_text(encoding='utf-8')
            if report is None:
                return {'ok': True, 'report': None, 'message': 'Primer ciclo de auditoría en progreso (90 s de calentamiento)…'}
            return {'ok': True, 'report': report, 'status': saoc.get_status()}
        except Exception as e:
            return {'ok': False, 'error': str(e)}

    @app.post('/api/saoc/force')
    async def saoc_force(authorization: Optional[str]=Header(None)):
        """Fuerza un ciclo de auditoría inmediato (requiere token de admin)."""
        _require_token(authorization)
        try:
            from saoc_auditor import get_saoc
            saoc = get_saoc()
            if saoc is None:
                return {'ok': False, 'error': 'SAOC no inicializado'}
            result = await asyncio.get_running_loop().run_in_executor(None, saoc.force_cycle)
            return result
        except Exception as e:
            return {'ok': False, 'error': str(e)}

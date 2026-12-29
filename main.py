"""Sistema de señales y ejecución Binance DEMO/REAL, sin simulación local ni garantía de rentabilidad.
"""
import os
import sys
import json
import logging
import logging.handlers
import queue
import threading
import time
import webbrowser
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Optional, Dict, List, Any
from app_bootstrap import APP_VERSION, data_dir, load_env_files, persistent_dir, prepare_data_dir, resource_dir
_env_problems = load_env_files()
try:
    _CPU_THREADS = max(1, min(8, int(os.environ.get('BOT_CPU_THREADS', '1'))))
except (TypeError, ValueError):
    _CPU_THREADS = 1
for _thread_env in ('OMP_NUM_THREADS', 'MKL_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'NUMEXPR_NUM_THREADS'):
    os.environ[_thread_env] = str(_CPU_THREADS)
try:
    import torch as _cpu_torch
    _cpu_torch.set_num_threads(_CPU_THREADS)
    try:
        _cpu_torch.set_num_interop_threads(1)
    except RuntimeError:
        pass
except Exception:
    pass
from fastapi import FastAPI, Request, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, JSONResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
BASE_DIR = str(resource_dir())
PERSISTENT_DIR = str(persistent_dir())
DATA_DIR = str(data_dir())
os.makedirs(DATA_DIR, exist_ok=True)
os.environ['CRYPTO_BOT_DATA_DIR'] = DATA_DIR
from logging_utils import SafeRotatingFileHandler
LOG_FILE = os.path.join(DATA_DIR, 'bot.log')
_fmt = logging.Formatter('%(asctime)s [%(levelname)s] %(name)s — %(message)s')
_console = logging.StreamHandler()
_console.setFormatter(_fmt)
_file_handler = SafeRotatingFileHandler(LOG_FILE, maxBytes=5 * 1024 * 1024, backupCount=5, encoding='utf-8')
_file_handler.setFormatter(_fmt)
logging.basicConfig(level=logging.INFO, handlers=[_console, _file_handler], force=True)
logger = logging.getLogger('Main')
for _problem in _env_problems:
    logger.error('.env ignorado: %s', _problem)
from session_secret import SessionSecretError
try:
    prepare_data_dir()
except SessionSecretError as _exc:
    logger.critical('Arranque detenido: %s', _exc)
    if __name__ == '__main__':
        raise SystemExit(1)
    raise
logger.info('[CPU-OPT] Hilos numéricos limitados a %d (override: BOT_CPU_THREADS)', _CPU_THREADS)
from report_export import publish_reports
if os.getenv('CRYPTO_BOT_EXPORT_DESKTOP', '0') == '1':
    publish_reports(DATA_DIR)
from binance_client import BinanceClient
from trading_engine import get_engine, TradingEngine
from scanner import MarketScanner
from auto_trader import AutoTrader
from sistema_monitor import get_monitor
from telegram_notifier import TelegramNotifier
from utils import latency
from license_manager import get_license, TIERS
from email_service import get_email_service
from server.database import init_db
from config_security import load_config_secure, save_config_secure, security_status as _sec_status
from server.admin_router import router as server_admin_router
from server.registro_router import router as server_registro_router, pages_router as server_registro_pages_router
from server.license_router import router as server_license_router
from dashboard_api import install_dashboard_api
from strategy.event_monitor import EventMonitor
from execution.order_manager import OrderManager
from saoc_auditor import init_saoc, get_saoc
init_db()
CONFIG_FILE = os.path.join(DATA_DIR, 'bot_config.json')
from runtime_config import DEFAULT_CONFIG, normalize_config, configure_environment, resolve_credentials, resolve_telegram
from persistence import atomic_json_write
from secret_storage import read_row
from server.database import db
_CONFIG_DEFAULTS = dict(DEFAULT_CONFIG)

def load_config():
    return normalize_config(load_config_secure(CONFIG_FILE, _CONFIG_DEFAULTS))

def save_config(cfg):
    save_config_secure(CONFIG_FILE, normalize_config(cfg))
bot_config = load_config()
configure_environment(bot_config)
license_mgr = get_license()
engine = get_engine()
engine.configure_from_config(bot_config)
with db() as _conn:
    _row = _conn.execute('SELECT * FROM operator_config WHERE id=1').fetchone()
_db_credentials, _unreadable = read_row(_row)
if _unreadable:
    logger.error('Claves guardadas que la clave local no descifra: %s; vuelve a introducirlas en API Config', ', '.join(_unreadable))
_telegram_token, _telegram_chat = resolve_telegram(_db_credentials)
notifier = TelegramNotifier(bot_token=_telegram_token, chat_id=_telegram_chat)
_latency_alert_queue = queue.Queue(maxsize=100)
_latency_alert_lock = threading.Lock()
_latency_last_alert_at = {}
try:
    _LATENCY_ALERT_COOLDOWN_SEC = max(0.0, float(os.environ.get('TELEGRAM_LATENCY_COOLDOWN_SEC', '300')))
except (TypeError, ValueError):
    _LATENCY_ALERT_COOLDOWN_SEC = 300.0
    logger.warning('TELEGRAM_LATENCY_COOLDOWN_SEC inválido; se usa 300 s')

def _enqueue_latency_alert(metric_name: str, duration_ms: float, threshold_ms: float) -> None:
    """Filtra analyze.total, limita repeticiones y encola sin bloquear."""
    if metric_name != 'analyze.total' or not notifier.enabled:
        return
    now = time.monotonic()
    with _latency_alert_lock:
        last_sent = _latency_last_alert_at.get(metric_name)
        if last_sent is not None and now - last_sent < _LATENCY_ALERT_COOLDOWN_SEC:
            return
        message = f'⚠️ Latencia alta en el análisis\nMétrica: `{metric_name}`\nDuración: `{duration_ms:.0f} ms`\nUmbral: `{threshold_ms:.0f} ms`'
        try:
            _latency_alert_queue.put_nowait((metric_name, message))
        except queue.Full:
            logger.warning('Cola de alertas de latencia llena; alerta descartada')
            return
        _latency_last_alert_at[metric_name] = now

def _telegram_latency_worker() -> None:
    """Envía las alertas fuera del hilo que mide la latencia."""
    while True:
        metric_name, message = _latency_alert_queue.get()
        try:
            sent = notifier.send_message(message)
            if not sent:
                logger.warning('No se pudo enviar a Telegram la alerta de %s', metric_name)
        except Exception:
            logger.exception('Error enviando alerta de latencia %s a Telegram', metric_name)
        finally:
            _latency_alert_queue.task_done()
threading.Thread(target=_telegram_latency_worker, name='telegram-latency-alerts', daemon=True).start()
latency.set_alert_callback(_enqueue_latency_alert)
if notifier.enabled:
    logger.info('Alertas Telegram para analyze.total habilitadas; umbral=%s ms, cooldown=%.0f s', os.environ.get('LAT_WARN_ANALYZE_MS', '800'), _LATENCY_ALERT_COOLDOWN_SEC)
else:
    logger.info('Telegram sin configurar; sus alertas empezarán al guardarlo en API Config')
_mode = bot_config.get('trading_mode', 'DEMO')
_binance_api_key, _binance_api_secret = resolve_credentials(bot_config, _db_credentials)
logger.info('Backend %s/%s; credenciales configuradas=%s (nunca impresas)', _mode, bot_config['demo_execution_backend'] if _mode == 'DEMO' else 'EXCHANGE', bool(_binance_api_key and _binance_api_secret))
spot_client = BinanceClient(api_key=_binance_api_key, api_secret=_binance_api_secret, market_type='SPOT', trading_mode=_mode)
futures_client = BinanceClient(api_key=_binance_api_key, api_secret=_binance_api_secret, market_type='FUTURES', trading_mode=_mode)

def _on_trade_closed(symbol: str, reason: str):
    """
    Callback invocado cuando se cierra un trade.
    Permite que el scanner detecte cupo disponible en su próximo ciclo
    y reanude la búsqueda de oportunidades automáticamente.
    """
    try:
        with auto_trader._lock:
            n = len(auto_trader.open_trades)
        cleared = scanner.clear_signals_for_trade(symbol)
        if n < auto_trader.max_concurrent:
            logger.info(f'✅ SLOT LIBERADO: Cierre de {symbol} [{reason}] → Portafolio={n}/{auto_trader.max_concurrent}. Señales retiradas={cleared}; buscando nuevas oportunidades...')
    except Exception as e:
        logger.debug(f'Error en _on_trade_closed: {e}')
auto_trader = AutoTrader(spot_client=spot_client, futures_client=futures_client, usdt_per_trade=bot_config['usdt_per_trade'], leverage=bot_config['leverage'], max_concurrent=bot_config['max_concurrent'], enabled=bot_config['auto_trading'], trailing_stop_pct=bot_config.get('trailing_stop_pct', 1.4), trailing_activation_pct=bot_config.get('trailing_activation_pct', 1.6), trailing_before_tp1_demo=bot_config.get('trailing_before_tp1_demo', False), use_trailing=bot_config.get('use_trailing', True), trading_mode=_mode, on_trade_closed=_on_trade_closed, initial_deposit=bot_config['initial_deposit'], min_projected_net_pnl_pct=bot_config.get('min_projected_net_pnl_pct', 1.5), min_projected_net_pnl_pct_spot=bot_config.get('min_projected_net_pnl_pct_spot', 1.8), min_projected_net_pnl_pct_futures=bot_config.get('min_projected_net_pnl_pct_futures', 1.5), default_slippage_pct=bot_config.get('default_slippage_pct', 0.1), require_openai_entry_approval=bot_config.get('require_openai_entry_approval', True), openai_entry_timeout_sec=bot_config.get('openai_entry_timeout_sec', 12.0), openai_fail_open_demo=bot_config.get('openai_fail_open_demo', False), auto_capacity_demo=bot_config.get('auto_capacity_demo', True), sell_filter_enabled=bot_config.get('sell_filter_enabled', True), sell_min_score=bot_config.get('sell_min_score', 88.0), loss_cooldown_minutes=bot_config.get('loss_cooldown_minutes', 30), max_symbol_losses=bot_config.get('max_symbol_losses', 2), symbol_loss_window_minutes=bot_config.get('symbol_loss_window_minutes', 120), max_consecutive_losses=bot_config.get('max_consecutive_losses', 3), drawdown_pause_minutes=bot_config.get('drawdown_pause_minutes', 30), max_altcoin_leverage=bot_config.get('max_altcoin_leverage', 5), max_microcap_leverage=bot_config.get('max_microcap_leverage', 3), timestop_min=bot_config.get('timestop_min', 40), timestop_enabled=bot_config.get('timestop_enabled', False), timestop_profit_buffer_pct=bot_config.get('timestop_profit_buffer_pct', 0.15), use_limit_orders_on_close=bot_config.get('use_limit_orders_on_close', True), limit_order_timeout_sec=bot_config.get('limit_order_timeout_sec', 5.0))
auto_trader._engine_ref = engine
auto_trader._license_mgr = license_mgr
if hasattr(auto_trader, 'apply_quality_config'):
    auto_trader.apply_quality_config(bot_config)

def _capacity_check():
    """
    Retorna (hay_cupo, motivo) usando get_capacity_status() del AutoTrader.
    Cuando el portafolio parece lleno y hay API key, verifica posiciones reales
    en Binance (throttled 60s) para detectar cierres externos antes del ciclo
    de reconciliación (5 min) y liberar slots inmediatamente.
    """
    return auto_trader.get_capacity_status()
_usdt_per_trade = max(1.0, float(bot_config.get('usdt_per_trade', 10.0)))
if _usdt_per_trade != float(bot_config.get('usdt_per_trade', 10.0)):
    bot_config['usdt_per_trade'] = _usdt_per_trade
_leverage = max(1, min(10, int(bot_config.get('leverage', 10))))
if int(bot_config.get('leverage', 10)) != _leverage:
    bot_config['leverage'] = _leverage
os.environ['AI_ENTRY_THRESHOLD'] = str(bot_config.get('ai_entry_threshold', 0.75))
MarketScanner.MACRO_SOFT_GATE = bool(bot_config.get('macro_soft_gate', True))
MarketScanner.MACRO_PENALTY_OPPOSITE = float(bot_config.get('macro_penalty_opposite', 12.0))
MarketScanner.MACRO_PENALTY_NEUTRAL = float(bot_config.get('macro_penalty_neutral', 5.0))
scanner = MarketScanner(spot_client=spot_client, futures_client=futures_client, engine=engine, scan_interval=bot_config.get('scan_interval', 60), batch_size=bot_config.get('scan_batch_size', 32), batch_delay=float(bot_config.get('scan_batch_delay', 0.05) or 0.05), max_workers=bot_config.get('scan_max_workers', 12), min_volume_24h_usdt=bot_config.get('min_volume_24h_usdt', 100000000.0), whitelist_pairs=bot_config.get('whitelist_pairs', []), scan_all_pairs=bot_config.get('scan_all_pairs', False), capacity_check=_capacity_check, eviction_callback=auto_trader.evict_weakest_for_priority)

def _execute_scanner_signal(signal):
    """Puente único Scanner → AutoTrader con trazabilidad de ejecución.

    El scanner solo confirma la calidad técnica de una señal. El AutoTrader
    aplica los gates finales de capacidad, riesgo, IA, rentabilidad y mercado.
    El estado final se devuelve al registro visible del scanner para no
    confundir ``SEÑAL DETECTADA`` con una orden ejecutada.
    """
    try:
        trade = auto_trader.execute_signal(signal)
        execution = auto_trader.get_execution_status()
        if not execution or execution.get('symbol') != signal.symbol:
            execution = {'status': 'NO_STATUS', 'symbol': signal.symbol, 'market_type': signal.market_type, 'reason': 'AutoTrader no devolvió estado de ejecución', 'ts': time.time()}
        scanner.update_signal_execution(signal, execution)
        logger.info('[SCANNER-EXECUTION] %s %s %s | %s', signal.symbol, execution.get('status', 'UNKNOWN'), signal.market_type, execution.get('reason', ''))
        if trade is None and execution.get('status') not in {'BLOCKED', 'PENDING_LIMIT'}:
            logger.warning('[SCANNER-EXECUTION] %s devolvió None con estado inesperado=%s', signal.symbol, execution.get('status', 'UNKNOWN'))
        if trade is None:
            try:
                from signal_tracker import get_tracker
                direction = getattr(signal.direction, 'value', signal.direction)
                get_tracker().register_signal({'signal_id': f'shadow_{signal.symbol}_{int(time.time())}', 'symbol': signal.symbol, 'market_type': signal.market_type, 'direction': direction, 'entry_price': getattr(signal, 'entry_price', 0.0), 'stop_loss': getattr(signal, 'stop_loss', 0.0), 'tp1': getattr(signal, 'tp1', 0.0), 'tp2': getattr(signal, 'tp2', 0.0), 'take_profit': getattr(signal, 'take_profit', 0.0), 'combined_score': getattr(signal, 'combined_score', 0.0), 'neural_confidence': getattr(signal, 'neural_confidence', 0.0), 'technical_score': getattr(signal, 'technical_confidence', 0.0), 'execution_mode': getattr(signal, 'execution_mode', '')}, executed=False)
            except Exception as _sh_err:
                logger.debug('[SHADOW] registro omitido: %s', _sh_err)
        return trade
    except Exception as exc:
        execution = {'status': 'ERROR', 'symbol': signal.symbol, 'market_type': getattr(signal, 'market_type', ''), 'reason': f'error en puente Scanner→AutoTrader: {str(exc)[:240]}', 'ts': time.time()}
        scanner.update_signal_execution(signal, execution)
        logger.exception('[SCANNER-EXECUTION] error procesando %s', signal.symbol)
        return None
scanner.add_signal_callback(_execute_scanner_signal)
auto_trader._scanner_ref = scanner
scanner.set_markets(scan_futures=bot_config.get('scan_futures', True), scan_spot=bot_config.get('scan_spot', True))
if os.getenv('CRYPTO_BOT_BACKGROUND_ENABLED', '1') == '1' and bot_config.get('scan_all_pairs', False):
    try:
        uni = scanner.load_full_universe(futures=bot_config.get('scan_futures', True), spot=bot_config.get('scan_spot', True))
        logger.info(f"🌐 UNIVERSO COMPLETO BINANCE activado: FUTURES={uni.get('futures', {}).get('loaded', 0)} ({uni.get('futures', {}).get('source', 'fallback')}) · SPOT={uni.get('spot', {}).get('loaded', 0)} ({uni.get('spot', {}).get('source', 'fallback')}) · Vol mínimo USDT ${bot_config.get('min_volume_24h_usdt', 100000000):,.0f}")
    except Exception as e:
        logger.warning(f'No se pudo cargar universo completo (usa whitelist/respaldo): {e}')
_maintenance_running = False
_last_monitor_ts = 0.0
_monitor_thread = None

def _monitor_loop():
    """
    Ciclo de monitoreo de trades abiertos — se ejecuta cada 1 segundo.
    Comprueba TP1/TP2/TP3, SL y trailing stop de todos los trades abiertos.
    Completamente independiente del ciclo de escaneo de señales.
    """
    global _last_monitor_ts
    while _maintenance_running:
        try:
            _last_monitor_ts = time.time()
            auto_trader.monitor_trades()
        except Exception as e:
            logger.debug(f'monitor_loop error: {e}')
        time.sleep(1.0)

def _maintenance_loop():
    """
    Ciclo de mantenimiento en background:
    - Cada 30 s: límites sin liquidar posiciones externas
    - Cada 60 min: elimina solo entradas expiradas de cachés de mercado.
    - Watchdog: Verifica que el monitor_loop esté vivo (soft-restart anti-freeze).
    - Heartbeat: Log de actividad cada 5 minutos.
    """
    global _monitor_thread
    _last_heartbeat = 0.0
    _last_cache_cleanup = 0.0
    _block_streak = 0
    while _maintenance_running:
        now = time.time()
        try:
            if now - _last_cache_cleanup >= 3600.0:
                _removed = {'prices': 0, 'klines': 0, 'exchange_info': 0}
                _seen_clients = set()
                for _client in (auto_trader.futures_client, auto_trader.spot_client):
                    if _client is None or id(_client) in _seen_clients:
                        continue
                    _seen_clients.add(id(_client))
                    _cleanup = getattr(_client, 'cleanup_expired_caches', None)
                    if callable(_cleanup):
                        try:
                            _counts = _cleanup()
                            for _key in _removed:
                                _removed[_key] += int(_counts.get(_key, 0))
                        except Exception as _cache_error:
                            logger.warning('[CACHE-CLEANUP] No se pudo purgar una caché: %s', _cache_error)
                logger.info('[CACHE-CLEANUP] Purga horaria de vencidas: precios=%d klines=%d exchangeInfo=%d', _removed['prices'], _removed['klines'], _removed['exchange_info'])
                _last_cache_cleanup = now
            if now - _last_heartbeat >= 300.0:
                _rss_mb = 0.0
                try:
                    import resource as _resource
                    _rss_mb = _resource.getrusage(_resource.RUSAGE_SELF).ru_maxrss / 1024.0
                except Exception:
                    pass
                logger.info(f'💓 [HEARTBEAT] Sistema Activo | Portfolio: {len(auto_trader.get_open_trades_list())}/{auto_trader.max_concurrent} gestionados' + (f' | RSS≈{_rss_mb:.0f} MB' if _rss_mb > 0 else ''))
                _last_heartbeat = now
            _wd_sec = float(bot_config.get('monitor_watchdog_seconds', 60) or 60)
            _restart_after = int(bot_config.get('monitor_soft_restart_after_streak', 4) or 4)
            if _last_monitor_ts > 0 and now - _last_monitor_ts > _wd_sec:
                _block_streak += 1
                logger.warning('🚨 [WATCHDOG] monitor_loop lento o bloqueado (>%.0fs, racha=%d); no se lanza reconciliación de red para no agravar la saturación', _wd_sec, _block_streak)
                if _block_streak == 3:
                    try:
                        get_monitor().mejora_detectada('Monitor de trades lento', 'El ciclo de monitoreo supera el umbral de forma repetida (posible red lenta, llamadas LLM/timers largos o saturación de API). Revise conectividad Binance, OPENAI_TIMEOUT_SEC y recursos de memoria/CPU. Soft-restart automático si la racha continúa.', 'MEDIO')
                    except Exception:
                        pass
                if _block_streak >= _restart_after and _block_streak % _restart_after == 0:
                    try:
                        logger.error('🔄 [WATCHDOG-RESTART] Relanzando trade-monitor tras racha=%d (último heartbeat hace %.0fs)', _block_streak, now - _last_monitor_ts)
                        _monitor_thread = threading.Thread(target=_monitor_loop, daemon=True, name=f'trade-monitor-r{_block_streak}')
                        _monitor_thread.start()
                        try:
                            get_monitor().mejora_detectada('Soft-restart del monitor de trades', f'Se relanzó el hilo trade-monitor tras {_block_streak} ciclos lentos. Si el problema persiste, revise latencia de API y logs de MONITOR-HEARTBEAT.', 'ALTO')
                        except Exception:
                            pass
                    except Exception as _re:
                        logger.error('WATCHDOG soft-restart falló: %s', _re)
            else:
                _block_streak = 0
            has_any_key = auto_trader.futures_client and auto_trader.futures_client.api_key or (auto_trader.spot_client and auto_trader.spot_client.api_key)
            if has_any_key:
                result = auto_trader.enforce_position_limits()
                if result.get('closed_unmanaged') or result.get('closed_excess'):
                    logger.info(f"🛡 enforce_position_limits: externas_cerradas={result['closed_unmanaged']} exceso_cerrado={result['closed_excess']}")
        except Exception as e:
            logger.debug(f'maintenance_loop error: {e}')
        for _ in range(300):
            if not _maintenance_running:
                break
            time.sleep(0.1)

def _reconcile_loop():
    """
    Ciclo de reconciliación automática con Binance — cada 5 minutos.
    Detecta trades cerrados externamente (liquidaciones, cierres manuales en Binance,
    etc.) y los elimina del registro local. Reporta posiciones no rastreadas sin apropiárselas ni liquidarlas. Solo actúa cuando hay API key configurada.
    """
    for _ in range(600):
        if not _maintenance_running:
            return
        time.sleep(0.1)
    while _maintenance_running:
        try:
            has_keys = bool(auto_trader.futures_client and auto_trader.futures_client.api_key or (auto_trader.spot_client and auto_trader.spot_client.api_key))
            if has_keys:
                result = auto_trader.reconcile_with_binance()
                if result.get('removed') or result.get('imported'):
                    logger.info(f"🔄 reconcile_with_binance: removidos={result['removed']} importados={result['imported']} verificados={result['checked']}")
                if result.get('errors'):
                    for err in result['errors']:
                        logger.debug(f'reconcile error: {err}')
        except Exception as e:
            logger.debug(f'reconcile_loop error: {e}')
        for _ in range(900):
            if not _maintenance_running:
                break
            time.sleep(0.1)

def _evaluar_sugerencias_proactivas():
    """
    Analiza el estado actual del sistema y emite sugerencias de mejora al monitor.
    Cubre configuración, rendimiento, conectividad y patrones operativos para las
    4 combinaciones: demo/real × spot/futures.
    """
    mon = get_monitor()
    try:
        trader_stats = auto_trader.get_stats()
        scanner_stats = scanner.get_stats()
        mon_stats = mon.get_stats()
    except Exception:
        return
    spot_has_key = bool(auto_trader.spot_client and auto_trader.spot_client.api_key and auto_trader.spot_client.api_secret)
    fut_has_key = bool(auto_trader.futures_client and auto_trader.futures_client.api_key and auto_trader.futures_client.api_secret)
    has_any_key = spot_has_key or fut_has_key
    trading_mode = auto_trader.trading_mode
    total_trades = trader_stats.get('total_trades', 0)
    wins = trader_stats.get('wins', 0)
    losses = trader_stats.get('losses', 0)
    win_rate = trader_stats.get('win_rate')
    decisive_trades = int(trader_stats.get('verified_decisive_trades', 0) or 0)
    open_count = len(auto_trader.get_open_trades_list())
    max_concurrent = int(auto_trader.max_concurrent)
    balance = trader_stats.get('account_balance', 0.0)
    senales_total = mon_stats.get('senales_generadas', 0)
    trades_exec = mon_stats.get('trades_ejecutados', 0)
    errores_total = mon_stats.get('errores', 0)
    uptime_s = mon_stats.get('uptime_s', 0)
    cfg = bot_config
    leverage = cfg.get('leverage', 10)
    usdt_per_trade = cfg.get('usdt_per_trade', 10.0)
    trailing_pct = cfg.get('trailing_stop_pct', 1.4)
    scan_futures = cfg.get('scan_futures', True)
    scan_spot = cfg.get('scan_spot', True)
    scan_interval = cfg.get('scan_interval', 60)
    is_running = scanner_stats.get('is_running', True)
    total_scans = scanner_stats.get('total_scans', 0)
    if not has_any_key:
        mon.mejora_detectada(f'Credenciales Binance incompletas — modo {trading_mode}', f'Los clientes activos del modo {trading_mode} no tienen cargados a la vez API Key y Secret. Sin el par completo el bot puede detectar señales, pero no operar. Revisa API Config y confirma que las credenciales correspondan al modo seleccionado: las claves DEMO no autentican en REAL y viceversa. Tras guardarlas, verifica el estado de conexión.', 'ALTO')
    if has_any_key and senales_total >= 3 and (trades_exec == 0) and (uptime_s > 300):
        causas = []
        if not cfg.get('auto_trading', False):
            causas.append('auto_trading deshabilitado en configuración')
        if usdt_per_trade < 1.0:
            causas.append(f'usdt_per_trade ${usdt_per_trade:.1f} por debajo del mínimo absoluto ($1)')
        blocked_reasons = auto_trader.get_blocked_reason_counts(3)
        if blocked_reasons:
            causas.extend((f"{item['reason']} ({item['count']}x)" for item in blocked_reasons))
        if not causas:
            if getattr(scanner, 'futures_geo_blocked', False):
                causas.append('geo-bloqueo HTTP 451 detectado en FUTURES')
            else:
                causas.append("bloqueo por Agente IA (revisar 'Ejecución' en dashboard) o falta de saldo/notional")
        mon.mejora_detectada('Señales sin ejecutar', f"Se generaron {senales_total} señales válidas pero 0 trades ejecutados. Motivos registrados: {'; '.join(causas)}. Consulta Ejecución para el historial por señal.", 'ALTO')
    if has_any_key and (not cfg.get('auto_trading', False)) and (uptime_s > 120):
        mon.mejora_detectada('Auto-Trading deshabilitado', "Hay API Keys configuradas pero auto_trading está desactivado. El bot detecta señales y las muestra en el dashboard pero no abre ningún trade. Actívalo en Configuración → 'Auto Trading' para que el sistema opere automáticamente.", 'ALTO')
    if decisive_trades >= 10 and win_rate is not None and (win_rate < 31.0):
        mon.mejora_detectada('Win Rate Bajo', f'En {decisive_trades} cierres verificados el win rate es {win_rate:.1f}% ({wins}W / {losses}L). No cambies MIN_COMBINED_SCORE por esta cifra aislada. Revisa el PnL neto, costes y regímenes con validación walk-forward fuera de muestra.', 'ALTO')
    if fut_has_key and leverage >= 20 and (0 < balance < 50.0):
        liquidation_move = round(100.0 / leverage, 1)
        mon.mejora_detectada('Apalancamiento Elevado — Balance Bajo', f"Leverage {leverage}x con balance ${balance:.2f} USDT. Un movimiento adverso de apenas {liquidation_move}% liquida la posición completa. Con balance < $50, se recomienda 5–10x para tener margen de maniobra. Ajústalo en Configuración → 'Apalancamiento'.", 'ALTO')
    if errores_total >= 15 and uptime_s > 180:
        mon.mejora_detectada('Errores Frecuentes Detectados', f'{errores_total} errores registrados en {uptime_s / 60:.0f} min. Los más comunes son: geo-bloqueo HTTP 451 en endpoints de Binance (usa VPS o ejecuta localmente), rate limit 429 por intervalo de escaneo muy corto, o símbolo -1121 no disponible en modo Binance DEMO. Filtra por ERROR en el Log de Análisis para ver el detalle.', 'ALTO')
    if not is_running and uptime_s > 120:
        mon.mejora_detectada('Scanner Detenido Inesperadamente', 'El scanner está detenido mientras el sistema sigue activo. Posibles causas: error en la inicialización del universo de pares, fallo de klines en Futuros por geo-bloqueo (fapi.binance.com retorna 451 desde servidores cloud), o excepción no capturada. Revisa el Log de Análisis y reinicia el bot si persiste.', 'ALTO')
    if usdt_per_trade < 1.0:
        mon.mejora_detectada('Inversión por Trade Demasiado Baja', f"usdt_per_trade = ${usdt_per_trade:.2f} USDT. Binance exige un notional mínimo de $5–10 USDT en SPOT y $5–20 USDT en Futuros según el par. Con este valor muchos trades son rechazados silenciosamente por 'quantity below minimum'. Aumenta a ≥ $10 USDT en Configuración.", 'MEDIO')
    try:
        with auto_trader._lock:
            import_ids = [tid for tid, trade in auto_trader.open_trades.items() if auto_trader._is_external_trade(trade)]
        all_open_are_imports = open_count > 0 and len(import_ids) == open_count
    except Exception:
        all_open_are_imports = False
    if open_count >= max_concurrent and all_open_are_imports and (uptime_s > 300):
        mon.mejora_detectada('Posiciones Externas Ocupando Slots', f"{open_count}/{max_concurrent} slots bloqueados por posiciones importadas de otra sesión ({', '.join((s.split('_IMPORT_')[0] for s in import_ids))}). Estas posiciones no fueron abiertas por el scanner actual — el bot las importó automáticamente desde Binance. Opciones: (1) Ciérralas en Binance y el bot las liberará en el siguiente ciclo de reconciliación; (2) usa el botón 'Limpiar imports' en la pestaña Trades para purgar el registro local inmediatamente sin tocar Binance; (3) el bot las purgará automáticamente tras 4 h si la API sigue inaccesible.", 'MEDIO')
    if decisive_trades >= 10 and win_rate is not None and (31.0 <= win_rate < 50.0):
        ratio_needed = round((1 - win_rate / 100) / (win_rate / 100 + 1e-09), 1)
        mon.mejora_detectada('Win Rate por Debajo del 50%', f'Win rate verificado {win_rate:.1f}% con {decisive_trades} resultados decisivos. La rentabilidad depende del R/R neto realizado. El punto de equilibrio aproximado requiere R/R medio ≥ {ratio_needed}:1 tras parciales, comisiones y slippage. El motor ya genera TP3 a 4R del SL; no aumentes el objetivo sin validar datos out-of-sample. Revisa el R/R neto realmente cobrado y el efecto del trailing stop ({trailing_pct:.1f}%) sobre las salidas antes de cambiar TP2/TP3.', 'MEDIO')
    if scan_futures and (not scan_spot) and (uptime_s > 300):
        mon.mejora_detectada('SPOT Desactivado — Solo Futuros', "El escaneo SPOT está deshabilitado. SPOT tiene ventajas importantes: sin riesgo de liquidación, klines públicos sin geo-bloqueo (data-api.binance.vision funciona desde cualquier servidor), y mayor liquidez en pares como BTCUSDT y ETHUSDT. Actívalo en Configuración → 'Mercados' para ampliar el universo de oportunidades.", 'MEDIO')
    if scan_spot and (not scan_futures) and (uptime_s > 300):
        mon.mejora_detectada('Futuros Desactivado — Solo SPOT', "El escaneo de Futuros está deshabilitado. Futuros USDT-M Perpetual ofrece mayor variedad de pares, apalancamiento configurable y posibilidad de posiciones SHORT (SELL). Si ejecutas el bot localmente (sin geo-bloqueo) puedes activarlo en Configuración → 'Mercados'.", 'BAJO')
    if trailing_pct < 0.4 and cfg.get('use_trailing', True) and (total_trades >= 3):
        mon.mejora_detectada('Trailing Stop Muy Ajustado', f"trailing_stop_pct = {trailing_pct:.2f}%. Para criptos de alta volatilidad un trailing tan pequeño puede cerrar trades rentables por ruido de mercado antes de alcanzar TP2/TP3. Se recomienda 0.5–1.5% para Futuros y 0.8–2.0% para SPOT. Ajústalo en Configuración → 'Trailing Stop'.", 'BAJO')
    if scan_interval < 30 and total_scans > 5:
        mon.mejora_detectada('Intervalo de Escaneo Muy Corto', f'scan_interval = {scan_interval}s. Intervalos < 30 s con muchos pares pueden generar rate limit 429 en Binance y degradar la calidad de los klines (velas incompletas). Se recomienda 45–120 s para equilibrar velocidad de detección con estabilidad de la conexión.', 'BAJO')
    if trading_mode == 'DEMO' and decisive_trades >= 30 and (win_rate is not None) and (win_rate >= 58.0) and has_any_key:
        mon.mejora_detectada('Buenos Resultados en DEMO', f'Win rate verificado {win_rate:.1f}% con {decisive_trades} resultados en DEMO. Antes de cualquier cambio de modo, valida PnL neto, costes, drawdown y estabilidad en varios periodos walk-forward fuera de muestra.', 'BAJO')

def _proactive_suggestions_loop():
    """
    Hilo de sugerencias proactivas. Analiza el estado del sistema cada 5 minutos
    y emite sugerencias de mejora al monitor basadas en patrones reales detectados.
    Primera evaluación a los 90 s del arranque para dar tiempo al scanner.
    """
    for _ in range(900):
        if not _maintenance_running:
            return
        time.sleep(0.1)
    while _maintenance_running:
        try:
            _evaluar_sugerencias_proactivas()
        except Exception as e:
            logger.debug(f'proactive_suggestions_loop error: {e}')
        for _ in range(3000):
            if not _maintenance_running:
                break
            time.sleep(0.1)
_sl_watchdog_stop = threading.Event()
_sl_watchdog_thread = None
_sl_watchdog_lock = threading.Lock()
_sl_watchdog_last_alert = {}

def _watchdog_truthy(value) -> bool:
    return value is True or str(value).strip().lower() in {'1', 'true', 'yes'}

def _watchdog_has_protective_sl(position: dict, orders: list, hedge_mode: bool) -> bool:
    """Valida lado, modo, estado, tipo y cobertura total de STOP_MARKET activos."""
    try:
        amount = float(position.get('positionAmt') or 0.0)
    except (TypeError, ValueError):
        return False
    if abs(amount) <= 1e-12:
        return True
    position_side = str(position.get('positionSide', 'BOTH')).upper()
    if position_side == 'LONG':
        close_side = 'SELL'
        expected_position_side = 'LONG'
    elif position_side == 'SHORT':
        close_side = 'BUY'
        expected_position_side = 'SHORT'
    elif position_side == 'BOTH':
        close_side = 'SELL' if amount > 0 else 'BUY'
        expected_position_side = 'BOTH'
    else:
        return False
    required_qty = abs(amount)
    covered_qty = 0.0
    for order in orders:
        if not isinstance(order, dict):
            continue
        order_type = str(order.get('orderType') or order.get('type') or '').upper()
        if order_type != 'STOP_MARKET' or str(order.get('algoStatus', '')).upper() != 'NEW':
            continue
        if str(order.get('side', '')).upper() != close_side:
            continue
        order_position_side = str(order.get('positionSide', '')).upper()
        if hedge_mode:
            if order_position_side != expected_position_side:
                continue
        elif order_position_side not in {'', 'BOTH'}:
            continue
        reduce_only = _watchdog_truthy(order.get('reduceOnly'))
        close_position = _watchdog_truthy(order.get('closePosition'))
        if not (reduce_only or close_position or hedge_mode):
            continue
        if close_position:
            return True
        try:
            order_qty = float(order.get('quantity', order.get('origQty', 0)) or 0.0)
        except (TypeError, ValueError):
            continue
        covered_qty += max(0.0, order_qty)
    tolerance = max(1e-12, required_qty * 1e-08)
    return covered_qty + tolerance >= required_qty

def _send_sl_watchdog_alert(symbol: str, detail: str) -> None:
    try:
        cooldown = max(0.0, float(os.environ.get('BINANCE_SL_WATCHDOG_COOLDOWN_SEC', '900')))
    except (TypeError, ValueError):
        cooldown = 900.0
    now = time.monotonic()
    with _sl_watchdog_lock:
        last = _sl_watchdog_last_alert.get(symbol)
        if last is not None and now - last < cooldown:
            return
        _sl_watchdog_last_alert[symbol] = now
    message = f'⚠️ Binance Futures watchdog — {symbol}\n{detail}'
    logger.error('[SL-WATCHDOG] %s: %s', symbol, detail)
    if notifier.enabled:
        try:
            if not notifier.send_message(message):
                logger.warning('[SL-WATCHDOG] Telegram no confirmó alerta para %s', symbol)
        except Exception:
            logger.exception('[SL-WATCHDOG] Error enviando alerta Telegram para %s', symbol)

def _positions_sl_watchdog(stop_event: threading.Event) -> None:
    """Vigila posiciones reales Futures con llamadas GET firmadas únicamente."""
    try:
        interval = max(15.0, float(os.environ.get('BINANCE_SL_WATCHDOG_INTERVAL_SEC', '60')))
    except (TypeError, ValueError):
        interval = 60.0
    known_symbols = set()
    while not stop_event.is_set():
        try:
            futures_client = auto_trader.futures_client
            # Las claves pueden guardarse desde el panel sin reiniciar: esperar, no salir.
            if futures_client is None or not (futures_client.api_key and futures_client.api_secret):
                known_symbols = set()
                stop_event.wait(interval)
                continue
            positions = futures_client.get_position_risk()
            if positions is None:
                logger.warning('[SL-WATCHDOG] Estado de posiciones desconocido; no se asume ausencia de riesgo')
                for symbol in sorted(known_symbols):
                    _send_sl_watchdog_alert(symbol, 'No se pudo consultar el estado actual de posiciones; exposición desconocida.')
            else:
                active = []
                for pos in positions:
                    if not isinstance(pos, dict):
                        continue
                    try:
                        if abs(float(pos.get('positionAmt') or 0.0)) > 1e-12:
                            active.append(pos)
                    except (TypeError, ValueError):
                        symbol = str(pos.get('symbol') or 'UNKNOWN')
                        _send_sl_watchdog_alert(symbol, 'Respuesta de posición inválida; no se pudo confirmar su exposición ni el SL.')
                active_symbols = {str(pos.get('symbol', '')).upper() for pos in active if pos.get('symbol')}
                with _sl_watchdog_lock:
                    for resolved_symbol in list(_sl_watchdog_last_alert):
                        if resolved_symbol not in active_symbols:
                            _sl_watchdog_last_alert.pop(resolved_symbol, None)
                hedge_mode = futures_client.get_position_mode() if active else False
                for position in active:
                    symbol = str(position.get('symbol', '')).upper()
                    if not symbol:
                        continue
                    if hedge_mode is None:
                        _send_sl_watchdog_alert(symbol, 'Modo Hedge/One-way desconocido; validación del SL no concluyente.')
                        continue
                    orders = futures_client.get_open_algo_orders(symbol)
                    if orders is None:
                        _send_sl_watchdog_alert(symbol, 'Consulta de órdenes condicionales falló; el SL es desconocido, no se asume ausente ni protegido.')
                    elif not _watchdog_has_protective_sl(position, orders, hedge_mode):
                        qty = position.get('positionAmt', '?')
                        side = position.get('positionSide', 'BOTH')
                        _send_sl_watchdog_alert(symbol, f'Posición {side} amt={qty} sin STOP_MARKET activo correcto o con cobertura insuficiente.')
                    else:
                        with _sl_watchdog_lock:
                            _sl_watchdog_last_alert.pop(symbol, None)
                known_symbols = active_symbols
        except Exception:
            logger.exception('[SL-WATCHDOG] Error al inspeccionar posiciones Futures')
            for symbol in sorted(known_symbols):
                _send_sl_watchdog_alert(symbol, 'Error consultando posiciones/SL; estado de riesgo desconocido.')
        stop_event.wait(interval)

@asynccontextmanager
async def lifespan(app_: FastAPI):
    global _maintenance_running, _sl_watchdog_thread
    if os.getenv('CRYPTO_BOT_BACKGROUND_ENABLED', '1') != '1':
        yield
        return
    scanner.start()
    _maintenance_running = True
    _sl_watchdog_stop.clear()
    _sl_watchdog_thread = threading.Thread(target=_positions_sl_watchdog, args=(_sl_watchdog_stop,), daemon=True, name='binance-futures-sl-watchdog')
    _sl_watchdog_thread.start()
    logger.info('[SL-WATCHDOG] Vigilancia Futures (solo GET); intervalo=%s s; %s', os.environ.get('BINANCE_SL_WATCHDOG_INTERVAL_SEC', '60'),
                'activa' if futures_client.api_key and futures_client.api_secret else 'empezará al guardar las claves')
    global _monitor_thread
    _mt = threading.Thread(target=_maintenance_loop, daemon=True, name='maintenance')
    _mt.start()
    _monitor_thread = threading.Thread(target=_monitor_loop, daemon=True, name='trade-monitor')
    _monitor_thread.start()
    _rec = threading.Thread(target=_reconcile_loop, daemon=True, name='binance-reconcile')
    _rec.start()
    _sug = threading.Thread(target=_proactive_suggestions_loop, daemon=True, name='suggestions')
    _sug.start()
    try:
        from strategy.llm_client import startup_sync as _agent_startup_sync
        _agent_startup_sync(delay=3.0)
        logger.info('🤖 Agente IA: sincronización en background iniciada')
    except Exception as _e:
        logger.debug(f'agent startup_sync no disponible: {_e}')
    logger.info(f'✅ Crypto Binance System IA {APP_VERSION} iniciado en modo {_mode}')
    _order_manager: Optional[OrderManager] = None
    _event_monitor: Optional[EventMonitor] = None
    if bot_config.get('event_monitor_enabled', False):
        try:
            from execution.binance_executor import BinanceExecutor
            _llm_prompt = None
            _executor = None
            try:
                from strategy.llm_client import QuantTraderPrompt
                _llm_prompt = QuantTraderPrompt()
                _executor = BinanceExecutor(spot_client, futures_client)
            except Exception:
                pass
            _usdt_amt = bot_config.get('usdt_per_trade', 1.0)

            def _quant_signal_handler(symbol: str, data: dict) -> None:
                """
                Callback invocado por EventMonitor cuando un símbolo supera los
                3 filtros en cascada (Funding → Nivel Clave → Volumen).

                Modo LLM   — si OPENAI_API_KEY configurado: pasa datos al
                             Trader Cuantitativo y ejecuta vía BinanceExecutor.
                Modo técnico — sin LLM: registra el evento en el monitor del
                             sistema para que el operador lo vea en el dashboard.
                             El scanner principal actuará en el siguiente ciclo.
                """
                try:
                    if _llm_prompt and auto_trader and auto_trader.enabled:
                        import threading as _threading
                        _llm_box: dict = {}

                        def _event_llm_call():
                            try:
                                _llm_box['signal'] = _llm_prompt.call_llm(data)
                            except Exception as _ce:
                                _llm_box['error'] = str(_ce)[:160]
                        _lt = _threading.Thread(target=_event_llm_call, daemon=True, name='event-llm')
                        _lt.start()
                        _lt.join(timeout=8.0)
                        if _lt.is_alive():
                            logger.warning('EventMonitor [%s]: LLM sin respuesta en 8s; se omite validación sin bloquear el monitor.', symbol)
                        ai_signal = _llm_box.get('signal')
                        if _llm_box.get('error'):
                            logger.debug('EventMonitor LLM error %s: %s', symbol, _llm_box['error'])
                        if ai_signal is None:
                            logger.info('EventMonitor [%s]: IA no aprobó setup | %s', symbol, data.get('reason', ''))
                        else:
                            logger.warning('EventMonitor [%s]: IA aprobó solo el análisis; ejecución omitida porque faltan validaciones NN/MTF 5m/15m/1h. El scanner principal debe validar la señal.', symbol)
                    else:
                        logger.info('EventMonitor [TÉCNICO] %s: setup detectado — %s; pendiente de validación central del scanner.', symbol, data.get('reason', ''))
                    _mon = get_monitor()
                    if _mon:
                        try:
                            _mon.mejora_detectada(f'Setup EventMonitor — {symbol}', f"Evento informativo; no ejecutado sin validación central. razón={data.get('reason', '')} | precio={data.get('price', 0)} vol={data.get('vol_ratio', 0)}x", 'MEDIO')
                        except Exception:
                            pass
                except Exception as _exc:
                    logger.error('_quant_signal_handler error para %s: %s', symbol, _exc)
            _event_monitor = EventMonitor(spot_client, futures_client, on_signal=_quant_signal_handler, poll_interval=float(bot_config.get('scan_interval', 20)), kline_interval='5m')
            _event_monitor.add_symbols(['BTCUSDT', 'ETHUSDT'])
            _event_monitor.start()
            _dashboard_state['event_monitor'] = _event_monitor
            _llm_tag = 'LLM+Técnico' if _llm_prompt else 'Técnico (sin LLM)'
            logger.info(f'✅ EventMonitor iniciado [{_llm_tag}] — Funding → Nivel Clave → Volumen')
        except Exception as _e:
            logger.warning(f'EventMonitor no pudo iniciarse: {_e}')
    try:
        _saoc = init_saoc(auto_trader, scanner, get_monitor())
        _saoc.start()
    except Exception as _e:
        logger.warning(f'SAOC Auditor no pudo iniciarse: {_e}')
    _model_path = os.path.join(DATA_DIR, 'neural_net_model_v20_optimized.pth')
    try:
        import train_neural
        from trading_engine import TORCH_AVAILABLE
        if TORCH_AVAILABLE and bot_config.get('daily_training_enabled', False):
            train_neural.start_daily_candidate_training(interval_hours=24.0, epochs=30)
            if not os.path.exists(_model_path):
                logger.info('🧠 Modelo activo ausente — generando candidato inicial (no se promoverá automáticamente)')
                train_neural.train_background(epochs=30)
            else:
                logger.info('🧠 Modelo activo encontrado; ciclo diario generará solo candidatos')
        else:
            logger.info('🧠 PyTorch no disponible — entrenamiento candidato omitido')
    except Exception as _e:
        logger.warning(f'🧠 No se pudo iniciar entrenamiento candidato: {_e}')
    yield
    _sl_watchdog_stop.set()
    if _sl_watchdog_thread is not None and _sl_watchdog_thread.is_alive():
        _sl_watchdog_thread.join(timeout=3.0)
    try:
        import train_neural
        train_neural.stop_daily_candidate_training()
    except Exception:
        pass
    _maintenance_running = False
    scanner.stop()
    if getattr(auto_trader, '_position_ai_pool', None):
        auto_trader._position_ai_pool.shutdown(wait=False, cancel_futures=True)
    auto_trader._save_pending()
    auto_trader._save_trades()
    auto_trader._save_account()
    if _event_monitor is not None:
        _event_monitor.stop()
    if _order_manager is not None:
        _order_manager.stop()
    _saoc_inst = get_saoc()
    if _saoc_inst is not None:
        _saoc_inst.stop()
app = FastAPI(title='Crypto Binance System IA', lifespan=lifespan)
_cors_origins = ['http://localhost:5000', 'http://127.0.0.1:5000']
_replit_domain = os.environ.get('REPLIT_DEV_DOMAIN', '')
if _replit_domain:
    _cors_origins.append(f'https://{_replit_domain}')
app.add_middleware(CORSMiddleware, allow_origins=_cors_origins, allow_methods=['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'], allow_headers=['*'], allow_credentials=False)
app.include_router(server_admin_router, prefix='/api')
app.include_router(server_registro_router)
app.include_router(server_registro_pages_router)
app.include_router(server_license_router)
static_path = os.path.join(BASE_DIR, 'static')
if os.path.exists(static_path):
    app.mount('/static', StaticFiles(directory=static_path), name='static')
templates_path = os.path.join(BASE_DIR, 'templates')
templates = Jinja2Templates(directory=templates_path)
templates.env.globals['app_version'] = APP_VERSION.split('-')[0]
_dashboard_state = {'bot_config': bot_config, 'save_config': save_config, 'spot_client': spot_client, 'futures_client': futures_client, 'auto_trader': auto_trader, 'scanner': scanner, 'engine': engine, 'monitor': get_monitor(), 'notifier': notifier, 'license_mgr': license_mgr, 'security_status': _sec_status, 'log_file': LOG_FILE, 'central_signal_execution': True}
install_dashboard_api(app, templates, _dashboard_state)

@app.get('/')
async def index(request: Request):
    """Entrada principal: abre siempre el dashboard operativo real.

    El alta de clientes y la activación de licencias permanecen disponibles en
    la pestaña Licencia del propio dashboard; la interfaz heredada sigue
    accesible en /legacy para compatibilidad y diagnóstico.
    """
    return templates.TemplateResponse(request, 'dashboard.html')

@app.get('/legacy')
async def legacy_index(request: Request):
    return templates.TemplateResponse(request, 'index.html')
if __name__ == '__main__':
    import uvicorn
    _is_replit = bool(os.environ.get('REPLIT_DEV_DOMAIN'))
    host = os.getenv('BOT_HOST', '127.0.0.1')
    port = int(os.getenv('BOT_PORT', '5000'))
    if not _is_replit and os.getenv('BOT_OPEN_BROWSER', '0') == '1':

        def _auto_open():
            import urllib.request, time as _t
            for _ in range(30):
                _t.sleep(0.8)
                try:
                    urllib.request.urlopen(f'http://127.0.0.1:{port}', timeout=1)
                    webbrowser.open(f'http://127.0.0.1:{port}')
                    break
                except Exception:
                    continue
        threading.Thread(target=_auto_open, daemon=True).start()
    uvicorn.run(app, host=host, port=port)

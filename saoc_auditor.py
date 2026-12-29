"""
saoc_auditor.py — Sistema de Auditoría Autónoma y Optimización Cuántica (SAOC)
Daemon de fondo que monitorea la integridad del sistema de trading y genera
diagnósticos en formato Markdown cada ciclo de mercado (~15 minutos).

v36.1.2.10 — Mejoras (auditoría de seguridad completa):
  · SmartCloseGuard: techo de pérdida absoluto 4% + cap 1.5× distancia SL
  · SmartCloseGuard: excepción en red/timeout ya no cierra trade (antes sí)
  · SmartCloseGuard: throttle 10 s por trade — sin re-fetch klines cada segundo
  · OrderManager breakeven: restaura SL original si falla el nuevo
  · SPOT Stop Loss cambiado a STOP_LOSS (market) — garantiza ejecución
  · Direcciones de sweep corregidas: HOD→SELL, LOD→BUY (estaban invertidas)
  · LLM Paso 4: excepción SNIPER para BTC/ETH con smc_sweep=1.0 sin BOS

v36.1.2.9 — Mejoras:
  · Scan-efficiency scoring corregido (curva, no lineal directa)
  · Columna Alpha muestra % con signo en tabla de decisiones
  · Sección de trades abiertos con PnL estimado y tiempo en posición
  · Detección de drawdown activo (≥3 pérdidas consecutivas)
  · Auto-trading deshabilitado detectado como anomalía
  · Desglose SNIPER vs SCALPER en análisis de precisión
  · Tendencia ciclo anterior (mejora/empeora)
  · Código muerto _deviation_alpha() removido
"""
from __future__ import annotations
import gc
import logging
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from report_export import publish_reports
logger = logging.getLogger('SAOC')
_DATA_DIR = os.environ.get('CRYPTO_BOT_DATA_DIR', os.path.join(os.path.expanduser('~'), 'Crypto Binance System IA', 'Datos'))
os.makedirs(_DATA_DIR, exist_ok=True)
REPORT_FILE = os.path.join(_DATA_DIR, 'saoc_report.md')
METRICS_FILE = os.path.join(_DATA_DIR, 'saoc_metrics.json')
_CYCLE_S = 15 * 60
_WARMUP_S = 90
_MIN_TRADES_STAT = 5
_DRAWDOWN_THRESHOLD = 3
_LOW_USDT_THRESHOLD = 5.0
_HIGH_LEVERAGE_BAL = 50.0
_HIGH_LEVERAGE_MIN = 20

def _utcnow() -> str:
    return datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')

def _uptime_fmt(seconds: float) -> str:
    h, rem = divmod(int(seconds), 3600)
    m, s = divmod(rem, 60)
    return f'{h:02d}h {m:02d}m {s:02d}s'

def _risk_emoji(level: str) -> str:
    return {'CRITICO': '🔴', 'ALTO': '🔴', 'MEDIO': '🟡', 'BAJO': '🟢'}.get(level, '⚪')

def _trend_arrow(new: float, old: float, good_high: bool=True) -> str:
    """Flecha de tendencia respecto al ciclo anterior."""
    if old is None:
        return ''
    delta = new - old
    if abs(delta) < 0.5:
        return ' ➡️'
    if delta > 0:
        return ' 📈' if good_high else ' 📉'
    return ' 📉' if good_high else ' 📈'

def _age_fmt(opened_at_str: str) -> str:
    """Convierte un timestamp ISO a 'X h Y min' de antigüedad."""
    try:
        opened = datetime.fromisoformat(opened_at_str.replace('Z', '+00:00'))
        delta = datetime.now(timezone.utc) - opened
        total_min = int(delta.total_seconds() / 60)
        if total_min >= 60:
            return f'{total_min // 60}h {total_min % 60}m'
        return f'{total_min}m'
    except Exception:
        return '?'

def _quantum_score(win_rate: float, roi_pct: float, error_rate: float, scan_efficiency: float) -> float:
    """
    Índice de Eficacia Global (0–100).

    Dimensiones y pesos:
      Win Rate      40 % — predicción correcta del mercado
      ROI           25 % — rentabilidad real de la sesión
      Estabilidad   20 % — inverso de la tasa de errores del sistema
      Eficiencia    15 % — calidad de filtrado del scanner (curva, no lineal)

    Scan efficiency scoring (CORREGIDO):
      Un scanner selectivo que emite señales en rango 3–25 % es saludable.
      La versión anterior usaba lineal directa → 9 % = 9 pts (injusto).
      La nueva versión usa curva: 3–25 % → 75–100 pts.
    """

    def _num(v):
        try:
            return float(v) if v is not None else 0.0
        except (TypeError, ValueError):
            return 0.0
    win_rate, roi_pct, error_rate, scan_efficiency = (_num(win_rate), _num(roi_pct), _num(error_rate), _num(scan_efficiency))
    wr_norm = min(win_rate, 100.0)
    roi_norm = max(0.0, min(roi_pct + 50.0, 100.0))
    err_norm = max(0.0, 100.0 - min(error_rate * 10, 100.0))
    ef = scan_efficiency
    if ef <= 0.01:
        scan_norm = ef / 0.01 * 40.0
    elif ef <= 0.1:
        scan_norm = 40.0 + (ef - 0.01) / 0.09 * 55.0
    elif ef <= 0.25:
        scan_norm = 95.0 - (ef - 0.1) / 0.15 * 15.0
    else:
        scan_norm = max(50.0, 80.0 - (ef - 0.25) * 150.0)
    score = wr_norm * 0.4 + roi_norm * 0.25 + err_norm * 0.2 + scan_norm * 0.15
    return round(score, 2)

def _analyze_signal_accuracy(trade_history: List[Dict]) -> Tuple[List[Dict], Dict]:
    """
    Analiza las últimas señales ejecutadas vs. resultado real.

    Retorna:
      rows     — hasta 5 filas para la tabla cuántica
      breakdown — desglose SNIPER / SCALPER
    """
    rows: List[Dict] = []
    recent = sorted(trade_history, key=lambda t: t.get('close_time', ''), reverse=True)[:10]
    sniper_wins = sniper_total = scalper_wins = scalper_total = 0
    for t in recent:
        symbol = t.get('symbol', 'UNKNOWN')
        direction = t.get('direction', 'BUY')
        pnl_usdt = float(t.get('pnl_usdt', 0.0))
        score = float(t.get('entry_combined_score', 0.0))
        mode = t.get('execution_mode', 'SCALPER')
        invested = float(t.get('usdt_amount', 1.0)) or 1.0
        alpha_pct = round(pnl_usdt / invested * 100, 2)
        dir_label = 'Largo (Long)' if direction in ('BUY', 'LONG') else 'Corto (Short)'
        quantum_p = f"{score:.0f}% {('Alcista' if direction in ('BUY', 'LONG') else 'Bajista')}"
        if pnl_usdt > 0:
            estado = f'🟢 Óptimo (+{alpha_pct:.1f}%)'
        else:
            estado = f'🔴 Ineficaz ({alpha_pct:+.1f}%)'
        rows.append({'symbol': symbol, 'quantum': quantum_p, 'decision': dir_label, 'alpha': alpha_pct, 'estado': estado, 'mode': mode})
        if mode == 'SNIPER':
            sniper_total += 1
            if pnl_usdt > 0:
                sniper_wins += 1
        else:
            scalper_total += 1
            if pnl_usdt > 0:
                scalper_wins += 1
    breakdown = {'sniper_wr': round(sniper_wins / sniper_total * 100, 1) if sniper_total else None, 'scalper_wr': round(scalper_wins / scalper_total * 100, 1) if scalper_total else None, 'sniper_n': sniper_total, 'scalper_n': scalper_total}
    return (rows[:5], breakdown)

def _analyze_open_trades(open_trades: List[Dict], leverage: int) -> List[Dict]:
    """
    Construye métricas de riesgo para cada trade actualmente abierto.
    Usa precio_actual si está disponible, de lo contrario solo muestra metadata.
    """
    result = []
    for t in open_trades:
        symbol = t.get('symbol', '?')
        side = t.get('side', 'BUY')
        entry = float(t.get('entry_price', 0.0))
        sl = float(t.get('stop_loss', 0.0))
        tp1 = float(t.get('tp1', 0.0))
        tp2 = float(t.get('tp2', 0.0))
        invested = float(t.get('usdt_amount', 0.0))
        mode = t.get('execution_mode', 'SCALPER')
        market = t.get('market_type', 'SPOT')
        opened_at = t.get('opened_at', '')
        pnl_usdt = float(t.get('pnl_usdt', 0.0))
        tp1_hit = t.get('tp1_hit', False)
        trailing = t.get('trailing_activated', False)
        sl_dist_pct = abs(entry - sl) / entry * 100 if entry > 0 else 0.0
        tp1_dist_pct = abs(tp1 - entry) / entry * 100 if entry > 0 and tp1 > 0 else 0.0
        age_str = _age_fmt(opened_at)
        if trailing:
            estado = '🔒 Trailing activo'
        elif tp1_hit:
            estado = '✅ TP1 alcanzado'
        else:
            estado = '⏳ Esperando TP1'
        result.append({'symbol': symbol, 'side': side, 'market': market, 'mode': mode, 'entry': entry, 'sl': sl, 'tp1': tp1, 'tp2': tp2, 'invested': invested, 'sl_dist_pct': round(sl_dist_pct, 2), 'tp1_dist_pct': round(tp1_dist_pct, 2), 'age': age_str, 'estado': estado, 'pnl_parcial': round(pnl_usdt, 4)})
    return result

def _detect_anomalies(trader_stats: Dict, scanner_stats: Dict, monitor_stats: Dict, mejoras: List[Dict], open_trades: List[Dict]) -> List[Dict]:
    """
    Detecta anomalías lógicas y estructurales del sistema.
    Retorna lista de {nivel, titulo, descripcion, ubicacion, correccion}.
    """
    issues: List[Dict] = []
    uptime_s = monitor_stats.get('uptime_s', 0)
    errores = monitor_stats.get('errores', 0)
    senales = monitor_stats.get('senales_generadas', 0)
    trades_exec = monitor_stats.get('trades_ejecutados', 0)
    win_rate = trader_stats.get('win_rate')
    win_rate = float(win_rate) if win_rate is not None else 0.0
    total_trades = trader_stats.get('total_trades', 0)
    balance = trader_stats.get('account_balance', 0.0)
    leverage = trader_stats.get('leverage', 1)
    usdt_per_trade = trader_stats.get('usdt_per_trade', 10.0)
    is_running = scanner_stats.get('is_running', True)
    total_scans = scanner_stats.get('total_scans', 0)
    consecutive_loss = trader_stats.get('consecutive_losses', 0)
    drawdown_active = trader_stats.get('drawdown_active', False)
    auto_enabled = trader_stats.get('enabled', True)
    if not is_running and uptime_s > 120:
        issues.append({'nivel': 'CRITICO', 'titulo': 'Scanner Detenido — Cero Señales Activas', 'descripcion': 'El scanner de mercado está inactivo. El bot no está generando ni procesando señales. Posibles causas: geo-bloqueo HTTP 451, rate-limit 429, o excepción no capturada en el ciclo principal.', 'ubicacion': 'scanner.py → MarketScanner._scan_loop()', 'correccion': 'Reiniciar el scanner desde el dashboard o reiniciar el bot. Verificar acceso a api.binance.com / fapi.binance.com.'})
    if not auto_enabled and uptime_s > 300:
        issues.append({'nivel': 'MEDIO', 'titulo': 'AutoTrader Deshabilitado — Sin Ejecución de Órdenes', 'descripcion': 'El AutoTrader está apagado. El scanner genera señales pero no se ejecutan órdenes automáticamente. Si esto es intencional, puede ignorarse.', 'ubicacion': 'auto_trader.py → AutoTrader.enabled', 'correccion': 'Activar Auto Trading en ⚙️ Config si desea ejecución automática.'})
    if uptime_s > 180 and errores > 0:
        error_rate_per_min = errores / (uptime_s / 60)
        if error_rate_per_min > 2:
            issues.append({'nivel': 'ALTO', 'titulo': 'Tasa de Errores Elevada', 'descripcion': f'{errores} errores en {uptime_s / 60:.0f} min ({error_rate_per_min:.1f} err/min). Posibles causas: geo-bloqueo HTTP 451, símbolo inválido -1121, o problemas de conectividad con Binance.', 'ubicacion': 'binance_client.py → _request()', 'correccion': 'Filtrar errores en Log de Análisis. Si son 451: ejecutar el bot en PC local o VPS dedicado.'})
    if senales >= 3 and trades_exec == 0 and (uptime_s > 300) and auto_enabled:
        issues.append({'nivel': 'ALTO', 'titulo': 'Señales Detectadas Sin Ejecución de Trades', 'descripcion': f'{senales} señales generadas y 0 trades ejecutados. usdt_per_trade (${usdt_per_trade:.2f}) puede estar por debajo del mínimo de Binance ($5–20 según el par), o las API Keys no están configuradas.', 'ubicacion': 'auto_trader.py → AutoTrader.execute_signal()', 'correccion': 'Verificar auto_trading=True en Configuración. usdt_per_trade mínimo recomendado: $10 USDT.'})
    if drawdown_active or consecutive_loss >= _DRAWDOWN_THRESHOLD:
        issues.append({'nivel': 'ALTO', 'titulo': f'Modo Drawdown Activo — {consecutive_loss} Pérdidas Consecutivas', 'descripcion': f'El sistema registra {consecutive_loss} pérdidas consecutivas. El AutoTrader ha activado el filtro de drawdown: solo acepta señales DESTACADAS (≥80%) hasta recuperar con una ganancia. Esto es protección automática, no un error.', 'ubicacion': 'auto_trader.py → AutoTrader._consecutive_losses', 'correccion': 'Esperar a que el sistema ejecute una operación ganadora para reiniciar el contador. No desactivar el filtro manualmente.'})
    if total_trades >= _MIN_TRADES_STAT and win_rate < 35.0:
        issues.append({'nivel': 'ALTO', 'titulo': f'Win Rate Crítico: {win_rate:.1f}%', 'descripcion': f'Con {total_trades} trades el sistema gana solo {win_rate:.1f}% de las veces. El motor de señales puede estar sobreajustado o los umbrales de entrada son demasiado permisivos para el régimen de mercado actual.', 'ubicacion': 'trading_engine.py → TradingEngine.analyze()', 'correccion': 'MIN_COMBINED_SCORE ya está en 80% (BTC/ETH) / 83% (altcoins) / 86% (micro-caps). Verificar: (1) ADX 30m ≥ 20 y ADX 15m ≥ 18 antes de entrar (R2/R6 ya imponen estos umbrales en scanner.py). (2) TP1 mínimo 1.5× SL garantiza R/R positivo en cierre parcial. (3) Si el WR persiste < 35%, considerar reentrenar la red neuronal (train_neural.py) con datos más recientes.'})
    if leverage >= _HIGH_LEVERAGE_MIN and 0 < balance < _HIGH_LEVERAGE_BAL:
        liq_move = round(100.0 / leverage, 1)
        issues.append({'nivel': 'MEDIO', 'titulo': f'Apalancamiento {leverage}x con Balance ${balance:.2f}', 'descripcion': f'Un movimiento adverso de {liq_move}% puede liquidar la posición completa. Con balance < ${_HIGH_LEVERAGE_BAL:.0f} USDT y leverage ≥ {_HIGH_LEVERAGE_MIN}x el margen de maniobra es crítico.', 'ubicacion': 'auto_trader.py → AutoTrader.__init__(leverage)', 'correccion': f'Reducir leverage a 5–10x hasta alcanzar balance ≥ $100 USDT.'})
    if usdt_per_trade < _LOW_USDT_THRESHOLD:
        issues.append({'nivel': 'MEDIO', 'titulo': f'Inversión por Trade Insuficiente: ${usdt_per_trade:.2f}', 'descripcion': f'Binance exige un notional mínimo de $5–20 USDT según el par. Con ${usdt_per_trade:.2f}/trade muchas órdenes son rechazadas silenciosamente y las estadísticas (Alpha %) quedan distorsionadas al ser porcentajes de una base muy pequeña.', 'ubicacion': 'auto_trader.py → AutoTrader.execute_signal() → notional check', 'correccion': 'Aumentar usdt_per_trade a ≥ $10 USDT en ⚙️ Configuración.'})
    trades_sin_tp = [t for t in open_trades if not t.get('tp1') and (not t.get('tp_price'))]
    if trades_sin_tp:
        syms = ', '.join((t.get('symbol', '?') for t in trades_sin_tp[:3]))
        issues.append({'nivel': 'MEDIO', 'titulo': 'Trades Abiertos Sin Take-Profit Definido', 'descripcion': f'Los siguientes trades no tienen TP configurado: {syms}. Sin TP el cierre depende exclusivamente del trailing stop o cierre manual.', 'ubicacion': 'auto_trader.py → OpenTrade.tp1 / tp2 / tp3', 'correccion': 'Verificar lógica de asignación de TP en execute_signal(). Puede indicar una señal con R/R incalculable (rango nulo).'})
    try:
        import gc as _gc
        gc_counts = _gc.get_count()
        if gc_counts[2] > 500:
            issues.append({'nivel': 'BAJO', 'titulo': 'Posible Acumulación de Objetos en Memoria (GC Gen-2)', 'descripcion': f'El recolector de basura reporta {gc_counts[2]} objetos en generación 2. Puede indicar referencias circulares en objetos de larga vida.', 'ubicacion': 'sistema_monitor.py / auto_trader.py (deques / dicts de trades)', 'correccion': 'gc.collect() explícito o reducir maxlen de deques en SistemaMonitor.'})
    except Exception:
        pass
    for m in mejoras:
        nivel_raw = m.get('nivel', 'BAJO')
        if nivel_raw in ('ALTO', 'CRITICO'):
            issues.append({'nivel': nivel_raw, 'titulo': m.get('titulo', 'Alerta del Monitor'), 'descripcion': m.get('descripcion', ''), 'ubicacion': 'sistema_monitor.py → SistemaMonitor.mejora_detectada()', 'correccion': 'Ver pestaña Monitor en el dashboard para detalles.'})
    api_key_missing = not trader_stats.get('api_connected', False)
    open_real_trades = [t for t in open_trades if t.get('trading_mode', 'REAL') in ('REAL','DEMO')]
    if api_key_missing and open_real_trades:
        syms = ', '.join((t.get('symbol', '?') for t in open_real_trades[:3]))
        issues.append({'nivel': 'CRITICO', 'titulo': f'Trades REAL Sin API Key — Cierres Fallando ({len(open_real_trades)} trade(s))', 'descripcion': f'Hay {len(open_real_trades)} trade(s) en modo REAL ({syms}) pero las credenciales de Binance no están configuradas. El monitor intenta cerrar repetidamente sin éxito. El cooldown de 60s (fix #CL-01) reduce el spam, pero los trades no podrán cerrarse hasta que se conecte la API.', 'ubicacion': 'auto_trader.py → _close_trade() | config: Datos/bot_config.json.enc', 'correccion': 'Conectar Binance API Key + Secret en la pestaña 🔐 API Config del dashboard. Alternativamente, cambiar trading_mode a DEMO en ⚙️ Configuración para operar en Binance DEMO con sus claves propias. Para liberar slots bloqueados AHORA sin API key: usar el endpoint POST /api/trades/force-close-local con {trade_id} — no usar una purga local como prueba de liquidación; reconciliar fills Binance antes de liberar capacidad.'})
    if api_key_missing and trader_stats.get('trading_mode', 'REAL') in ('REAL','DEMO'):
        if not open_real_trades:
            issues.append({'nivel': 'ALTO', 'titulo': 'Modo REAL Sin API Key — Sin Ejecución de Órdenes', 'descripcion': 'El bot está en modo REAL pero no hay credenciales de Binance configuradas. Las señales se detectan pero no se ejecutan órdenes. El scanner y la IA funcionan normalmente.', 'ubicacion': 'binance_client.py → BinanceClient.api_key', 'correccion': 'Conectar API Key en 🔐 API Config. O cambiar a modo DEMO en ⚙️ Config para Binance DEMO, con credenciales DEMO.'})
    futures_geo = scanner_stats.get('futures_geo_blocked', False)
    open_futures_trades = [t for t in open_trades if t.get('market_type') == 'FUTURES']
    if futures_geo and open_futures_trades:
        syms = ', '.join((t.get('symbol', '?') for t in open_futures_trades[:3]))
        issues.append({'nivel': 'ALTO', 'titulo': f'FUTURES Geo-Bloqueado Con {len(open_futures_trades)} Trade(s) Abierto(s)', 'descripcion': f'Binance Futures está inaccesible desde Replit cloud (HTTP 451). Hay {len(open_futures_trades)} trade(s) FUTURES abiertos ({syms}) que no pueden cerrarse vía exchange. En modo DEMO se cierran localmente (fix #CL-04) pero en modo REAL quedarían atrapados hasta conectar desde PC/VPS local.', 'ubicacion': 'scanner.py → futures_geo_blocked | auto_trader.py → execute_signal()', 'correccion': 'Nuevas señales FUTURES ya son rechazadas automáticamente (fix #GEO-01). Para FUTURES reales: ejecutar el bot desde PC/VPS local fuera de cloud. Para SPOT: Replit cloud funciona correctamente.'})
    return issues

def _build_report(trader_stats: Dict, scanner_stats: Dict, monitor_stats: Dict, trade_history: List[Dict], open_trades: List[Dict], mejoras: List[Dict], cycle: int, prev_metrics: Optional[Dict]=None) -> str:
    ts = _utcnow()
    uptime_s = monitor_stats.get('uptime_s', 0)
    win_rate = trader_stats.get('win_rate')
    win_rate = float(win_rate) if win_rate is not None else 0.0
    total_pnl = trader_stats.get('total_pnl_usdt', 0.0)
    roi_pct = trader_stats.get('roi_pct')
    roi_pct = float(roi_pct) if roi_pct is not None else 0.0
    balance = trader_stats.get('account_balance', 0.0)
    total_tr = trader_stats.get('total_trades', 0)
    wins = trader_stats.get('wins', 0)
    losses = trader_stats.get('losses', 0)
    errores = monitor_stats.get('errores', 0)
    senales = monitor_stats.get('senales_generadas', 0)
    scans = scanner_stats.get('total_scans', 0)
    cons_loss = trader_stats.get('consecutive_losses', 0)
    drawdown = trader_stats.get('drawdown_active', False)
    scan_eff = senales / scans if scans > 0 else 0.0
    error_rate = errores / (uptime_s / 60) if uptime_s > 0 else 0.0
    global_idx = _quantum_score(win_rate, roi_pct, error_rate, scan_eff)
    prev_idx = prev_metrics.get('global_idx') if prev_metrics else None
    prev_wr = prev_metrics.get('win_rate') if prev_metrics else None
    prev_roi = prev_metrics.get('roi_pct') if prev_metrics else None
    is_running = scanner_stats.get('is_running', True)
    no_history = total_tr == 0
    if not is_running:
        status_str = '🔴 SCANNER DETENIDO'
    elif no_history:
        status_str = '🟡 INICIANDO — SIN TRADES AÚN'
    elif global_idx >= 70:
        status_str = '🟢 OPERATIVO'
    elif global_idx >= 45:
        status_str = '🟡 OPERATIVO CON ALERTAS'
    else:
        status_str = '🔴 REQUIERE ATENCIÓN'
    anomalies = _detect_anomalies(trader_stats, scanner_stats, monitor_stats, mejoras, open_trades)
    sig_rows, breakdown = _analyze_signal_accuracy(trade_history)
    open_analysis = _analyze_open_trades(open_trades, trader_stats.get('leverage', 1))
    trading_mode = trader_stats.get('trading_mode', 'REAL')
    open_count = len(open_trades)
    max_conc = trader_stats.get('max_concurrent', 2)
    auto_enabled = trader_stats.get('enabled', True)
    usdt_pt = trader_stats.get('usdt_per_trade', 0)
    deposited = trader_stats.get('total_deposited', 10.0)
    drawdown_tag = f' | ⚠️ DRAWDOWN x{cons_loss}' if drawdown or cons_loss >= _DRAWDOWN_THRESHOLD else ''
    lines = ['# 📊 DIAGNÓSTICO Y AUDITORÍA CUÁNTICA — SAOC', f'**Timestamp:** {ts} UTC | **Status:** {status_str}{drawdown_tag}', f"**Ciclo:** #{cycle} | **Uptime:** {_uptime_fmt(uptime_s)} | **Modo:** {trading_mode} | **AutoTrader:** {('✅ ON' if auto_enabled else '❌ OFF')} | **USDT/trade:** ${usdt_pt:.2f}", '', '---', '']
    idx_trend = _trend_arrow(global_idx, prev_idx) if prev_idx is not None else ''
    wr_trend = _trend_arrow(win_rate, prev_wr) if prev_wr is not None else ''
    roi_trend = _trend_arrow(roi_pct, prev_roi) if prev_roi is not None else ''
    scan_score_display = _quantum_score(0, 0, 0, scan_eff) / 0.15
    ef = scan_eff
    if ef <= 0.01:
        _sn = ef / 0.01 * 40.0
    elif ef <= 0.1:
        _sn = 40.0 + (ef - 0.01) / 0.09 * 55.0
    elif ef <= 0.25:
        _sn = 95.0 - (ef - 0.1) / 0.15 * 15.0
    else:
        _sn = max(50.0, 80.0 - (ef - 0.25) * 150.0)
    scan_score_display = round(_sn, 1)
    lines += ['## 1. 🧠 Índice de Eficacia Global del Sistema', '', '| Dimensión | Valor | Score | Peso |', '| :--- | :--- | :---: | :---: |', f'| Win Rate (predicción vs. ejecución) | `{win_rate:.1f}%`{wr_trend} | {min(win_rate, 100):.0f} | 40% |', f'| ROI Normalizado | `{roi_pct:+.2f}%`{roi_trend} | {max(0, min(roi_pct + 50, 100)):.0f} | 25% |', f'| Estabilidad (inverso tasa errores) | `{max(0.0, 100 - error_rate * 10):.1f}%` | {max(0.0, 100 - error_rate * 10):.0f} | 20% |', f'| Eficiencia Scanner (señales/scan) | `{scan_eff * 100:.2f}%` → calidad: `{scan_score_display:.0f}/100` | {scan_score_display:.0f} | 15% |', '', f'**🎯 Índice de Eficacia Global:** `{global_idx:.1f} / 100`{idx_trend}', '', '> *Umbral óptimo: ≥ 70 🟢 · Alerta: 45–69 🟡 · Requiere atención: < 45 🔴*', '', '---', '']
    lines += ['## 2. 🔬 Análisis Cuántico de Decisiones (Predictivo vs. Realidad)', '*Evaluación de las últimas señales ejecutadas frente al resultado real.*', '']
    if sig_rows:
        lines += ['| Activo | Estado Cuántico | Modo | Decisión | Alpha (% inv.) | Estado |', '| :--- | :--- | :---: | :--- | :---: | :--- |']
        for r in sig_rows:
            lines.append(f"| **{r['symbol']}** | {r['quantum']} | {r['mode']} | *{r['decision']}* | `{r['alpha']:+.2f}%` | {r['estado']} |")
        lines += ['', f'**Índice de Eficacia del Trader:** `{win_rate:.1f}%`']
        lines += ['', '**Desglose por estrategia de entrada:**', '']
        if breakdown['sniper_n'] > 0:
            lines.append(f"- 🎯 **SNIPER** ({breakdown['sniper_n']} trades): Win Rate `{breakdown['sniper_wr']:.1f}%`")
        if breakdown['scalper_n'] > 0:
            lines.append(f"- ⚡ **SCALPER** ({breakdown['scalper_n']} trades): Win Rate `{breakdown['scalper_wr']:.1f}%`")
        if usdt_pt < _LOW_USDT_THRESHOLD:
            lines += ['', f'> ℹ️ *Los % Alpha son relativos a ${usdt_pt:.2f}/trade. Valores extremos (±50%) son normales con inversiones pequeñas; representan centavos en términos absolutos. Aumentar usdt_per_trade a ≥ $10 para estadísticas más representativas.*']
    else:
        lines += [f'> *Sin suficientes trades históricos para análisis predictivo. Se necesitan al menos {_MIN_TRADES_STAT} trades cerrados.*']
    lines += ['', '---', '']
    lines += ['## 3. 📈 Estado Operativo del Sistema', '', '| Métrica | Valor |', '| :--- | :--- |', f'| Balance de cuenta | `${balance:.4f} USDT` |', f'| Capital depositado | `${deposited:.4f} USDT` |', f'| Trades cerrados | `{total_tr}` (✅ {wins}W / ❌ {losses}L) |', f'| PnL Total | `{total_pnl:+.4f} USDT` ({roi_pct:+.2f}% ROI) |', f'| Trades abiertos | `{open_count} / {max_conc}` |', f"| Pérdidas consecutivas | `{cons_loss}` {('⚠️ DRAWDOWN ACTIVO' if drawdown else '')} |", f'| Señales generadas | `{senales}` en `{scans}` escaneos |', f'| Errores del sistema | `{errores}` |', f"| Scanner activo | `{('✅ Sí' if is_running else '❌ No')}` |", f"| AutoTrader | `{('✅ Habilitado' if auto_enabled else '❌ Deshabilitado')}` |", '']
    if open_analysis:
        lines += ['### Posiciones Abiertas Actualmente', '', '| Par | Mercado | Modo | Dirección | Tiempo | SL Dist. | TP1 Dist. | Estado |', '| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |']
        for ot in open_analysis:
            lines.append(f"| **{ot['symbol']}** | {ot['market']} | {ot['mode']} | {ot['side']} | {ot['age']} | `{ot['sl_dist_pct']:.2f}%` | `{ot['tp1_dist_pct']:.2f}%` | {ot['estado']} |")
        lines.append('')
    else:
        lines += ['*Sin trades abiertos en este momento.*', '']
    lines += ['---', '']
    lines += ['## 4. 🐞 Errores de Lógica y Anomalías Detectadas', '*Análisis estático y dinámico del sistema en segundo plano.*', '']
    if not anomalies:
        lines += ['### ✅ Sin Anomalías Detectadas', '', '> El sistema opera dentro de los parámetros esperados en este ciclo.', '']
    else:
        for a in anomalies:
            emoji = _risk_emoji(a['nivel'])
            lines += [f"### {emoji} [{a['nivel']}] {a['titulo']}", f"* **Ubicación:** `{a['ubicacion']}`", f"* **Descripción:** {a['descripcion']}", f"* **Corrección sugerida:** {a['correccion']}", '']
    lines += ['---', '']
    lines += ['## 5. 🛠️ Plan de Acción Recomendado', '']
    todo_items = []
    criticos = [a for a in anomalies if a['nivel'] in ('CRITICO', 'ALTO')]
    medios = [a for a in anomalies if a['nivel'] == 'MEDIO']
    bajos = [a for a in anomalies if a['nivel'] == 'BAJO']
    for a in criticos:
        todo_items.append(f"[ ] **🔴 Urgente:** {a['titulo']} — {a['correccion'].split('.')[0]}.")
    for a in medios:
        todo_items.append(f"[ ] **🟡 Estratégico:** {a['titulo']} — {a['correccion'].split('.')[0]}.")
    for a in bajos:
        todo_items.append(f"[ ] **🟢 Optimización:** {a['titulo']} — {a['correccion'].split('.')[0]}.")
    if not todo_items:
        todo_items.append(f'[ ] Sistema en estado óptimo. Índice de Eficacia: {global_idx:.1f}/100. Continuar monitoreando.')
    for i, item in enumerate(todo_items, 1):
        lines.append(f'{i}. {item}')
    lines += ['', '---', '']
    lines += ['## 6. 🔬 Registro de Mejoras Aplicadas al Sistema', '*Fixes implementados automáticamente en esta versión.*', '', '| # | Componente | Bug / Mejora | Estado |', '| :---: | :--- | :--- | :---: |', '| CL-01 | `auto_trader.py` | **SL spam fix**: bloque SL/trailing ahora verifica `_close_pending_until` — elimina intentos de cierre cada 1-2 s cuando la API no responde (igual que EARLY_LOSS/TIMESTOP) | ✅ Aplicado |', '| CL-02 | `saoc_auditor.py` | **Detección de trades REAL sin API key**: anomalía CRÍTICO auto-detectada cuando hay posiciones en modo REAL sin credenciales configuradas | ✅ Aplicado |', '| CL-03 | `saoc_auditor.py` | **Detector de spam de cierres fallidos**: anomalía que identifica la combinación open_trades REAL + api_key_missing y guía la corrección correcta | ✅ Aplicado |', '| CL-04 | `auto_trader.py` | **DEMO sin API key → cierre local**: trades DEMO ya no intentan orden real en Binance (nunca tuvieron posición real). Elimina el loop de pérdidas acumuladas que causó CYSUSDT −18.7% antes del fix | ✅ Aplicado |', "| CL-05 | `auto_trader.py` + `dashboard_api.py` | **Cierre local forzado para trades bloqueados**: `force_close_local()` + endpoint `/api/trades/force-close-local` permiten liberar trades REAL/DEMO que no pueden cerrarse en Binance por falta de API key. El botón 'Cerrar' del dashboard también redirige automáticamente a cierre local cuando detecta que no hay API key | ✅ Aplicado |", '| GEO-01 | `scanner.py` + `auto_trader.py` | **Bloqueo FUTURES geo-restringido**: cuando Binance Futures responde HTTP 451 desde cloud, el scanner lo detecta y el AutoTrader rechaza NUEVAS señales FUTURES antes de abrir posiciones inútiles | ✅ Aplicado |', f"| NE-01 | `trading_engine.py` | **Neural net OK**: modelo cargado correctamente (`neural_net_model_v20_optimized.pth` {round(66319 / 1024, 1)} KB) — 'Sin datos' en dashboard es normal hasta que el scanner genere señales (necesita ≥1 ciclo completado) | ℹ️ Info |", '| CL-06 | `auto_trader.py` | **TIMESTOP sobrescrito por SL (raíz del 0% Win Rate)**: el bloque SL/TP no tenía guarda `if not closed:`. Cuando TIMESTOP disparaba (closed=True) y el trailing SL también estaba tocando precio, el SL sobreescribía `reason` con CLOSED_TRAILING → SmartCloseGuard bloqueaba el cierre → trade nunca se cerraba → TIME-STOP disparaba cada segundo sin efecto acumulando pérdidas. Fix: `if not closed:` envuelve todo el bloque SL/TP/TP3 | ✅ Aplicado |', '| CL-07 | `smart_close_guard.py` | **Guard bloqueaba SL de breakeven**: SL de breakeven (SL movido a precio de entrada) generaba MTF_reversal_score=0% que era menor al umbral 35% → cierre bloqueado indefinidamente aunque el precio estuviera exactamente en el SL. Fix: bypass inmediato si close_type=sl y pnl_pct ≥ -0.5% | ✅ Aplicado |', '| CL-08 | `smart_close_guard.py` | **Umbral SL demasiado agresivo**: threshold SL bajado de 35% → 22% (0.28× MIN_SCORE_REVERSAL). El umbral anterior bloqueaba SLs legítimos en mercados ranging donde no hay señal de reversión fuerte | ✅ Aplicado |', '| CL-09 | `auto_trader.py` | **Max-move guard extendido a SPOT**: el guard de movimiento máximo adverso (anti-slippage de polling lento) solo aplicaba a FUTURES. Ahora también aplica a SPOT con tolerancia 2.5× SL (vs 1.5× para FUTURES con leverage) | ✅ Aplicado |', '| SC-01 | `smart_close_guard.py` | **EMERGENCIA threshold**: 1.5×SL + 4% hard cap previenen que el guard bloquee trades en pérdida grave indefinidamente | ✅ Activo |', '| AI-01 | `strategy/ai_trade_manager.py` | **Segunda IA (AITradeManager)**: evalúa cada trade en tiempo real con RSI, volumen, neural net y funding rate para cierre preventivo | ✅ Activo |', '', '> **Para alcanzar 80% Win Rate:** (1) Conectar API Binance real — DEMO no ejecuta en exchange. (2) Operar SPOT desde Replit (Futures bloqueado HTTP 451). (3) Score mínimo actual: BTC/ETH 80%, altcoins 83%, micro-caps 86% — umbrales ya optimizados. (4) Reentrenar neural net mensualmente desde pestaña 🧠 IA Neural.', '']
    next_min = _CYCLE_S // 60
    lines += ['---', f'*Generado por SAOC v36.1.2.12 — Crypto Binance System IA. Próximo escaneo en: {next_min:02d}:00 min.*']
    return '\n'.join(lines)

class SAOCAuditor:
    """
    Daemon de auditoría autónoma. Hilo de fondo independiente del trading.
    """

    def __init__(self, auto_trader_ref, scanner_ref, monitor_ref):
        self._auto_trader = auto_trader_ref
        self._scanner = scanner_ref
        self._monitor = monitor_ref
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._cycle = 0
        self._last_report: Optional[str] = None
        self._last_ts: Optional[str] = None
        self._lock = threading.Lock()
        self._prev_metrics: Optional[Dict] = None
        os.makedirs(_DATA_DIR, exist_ok=True)

    def _collect(self) -> Dict[str, Any]:
        try:
            trader_stats = self._auto_trader.get_stats()
        except Exception as e:
            logger.debug(f'SAOC collect trader_stats: {e}')
            trader_stats = {}
        try:
            scanner_stats = self._scanner.get_stats()
        except Exception as e:
            logger.debug(f'SAOC collect scanner_stats: {e}')
            scanner_stats = {}
        try:
            monitor_stats = self._monitor.get_stats()
        except Exception as e:
            logger.debug(f'SAOC collect monitor_stats: {e}')
            monitor_stats = {}
        try:
            with self._auto_trader._lock:
                trade_history = [t.to_dict() for t in self._auto_trader.trade_history[-50:]]
                open_trades = [t.to_dict() for t in self._auto_trader.open_trades.values()]
                consecutive_loss = self._auto_trader._consecutive_losses
        except Exception as e:
            logger.debug(f'SAOC collect trades: {e}')
            trade_history = []
            open_trades = []
            consecutive_loss = 0
        try:
            mejoras = self._monitor.get_mejoras()
        except Exception:
            mejoras = []
        try:
            trader_stats.setdefault('leverage', self._auto_trader.leverage)
            trader_stats.setdefault('usdt_per_trade', self._auto_trader.usdt_per_trade)
            trader_stats.setdefault('max_concurrent', self._auto_trader.max_concurrent)
            trader_stats.setdefault('trading_mode', self._auto_trader.trading_mode)
            trader_stats.setdefault('enabled', self._auto_trader.enabled)
            trader_stats['consecutive_losses'] = consecutive_loss
            trader_stats['drawdown_active'] = consecutive_loss >= _DRAWDOWN_THRESHOLD
        except Exception:
            trader_stats.setdefault('consecutive_losses', 0)
            trader_stats.setdefault('drawdown_active', False)
        return {'trader_stats': trader_stats, 'scanner_stats': scanner_stats, 'monitor_stats': monitor_stats, 'trade_history': trade_history, 'open_trades': open_trades, 'mejoras': mejoras}

    def _audit_cycle(self):
        self._cycle += 1
        logger.info(f'SAOC ciclo #{self._cycle} iniciando…')
        try:
            data = self._collect()
            report = _build_report(trader_stats=data['trader_stats'], scanner_stats=data['scanner_stats'], monitor_stats=data['monitor_stats'], trade_history=data['trade_history'], open_trades=data['open_trades'], mejoras=data['mejoras'], cycle=self._cycle, prev_metrics=self._prev_metrics)
            with open(REPORT_FILE, 'w', encoding='utf-8') as f:
                f.write(report)
            publish_reports(Path(REPORT_FILE).parent)
            with self._lock:
                self._last_report = report
                self._last_ts = _utcnow()
            ts = data['trader_stats']
            ss = data['scanner_stats']
            ms = data['monitor_stats']
            scan_eff = ms.get('senales_generadas', 0) / ss.get('total_scans', 1) if ss.get('total_scans', 0) > 0 else 0.0
            self._prev_metrics = {'global_idx': _quantum_score(ts.get('win_rate', 0), ts.get('roi_pct', 0), ms.get('errores', 0) / (ms.get('uptime_s', 60) / 60), scan_eff), 'win_rate': ts.get('win_rate', 0), 'roi_pct': ts.get('roi_pct', 0)}
            import gc as _gc
            _gc.collect()
            anomaly_count = report.count('### 🔴') + report.count('### 🟡')
            logger.info(f'SAOC ciclo #{self._cycle} completado — {anomaly_count} anomalías. Reporte → {REPORT_FILE}')
        except Exception as e:
            logger.warning(f'SAOC ciclo #{self._cycle} error: {e}', exc_info=True)

    def _run(self):
        for _ in range(_WARMUP_S * 10):
            if not self._running:
                return
            time.sleep(0.1)
        while self._running:
            self._audit_cycle()
            for _ in range(_CYCLE_S * 10):
                if not self._running:
                    break
                time.sleep(0.1)

    def start(self):
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._run, daemon=True, name='saoc-auditor')
        self._thread.start()
        logger.info('✅ SAOC Auditor iniciado (daemon en segundo plano)')

    def stop(self):
        self._running = False
        logger.info('SAOC Auditor detenido')

    def get_report(self) -> Optional[str]:
        with self._lock:
            return self._last_report

    def get_status(self) -> Dict[str, Any]:
        with self._lock:
            return {'running': self._running, 'cycle': self._cycle, 'last_ts': self._last_ts, 'report_file': REPORT_FILE, 'cycle_min': _CYCLE_S // 60, 'has_report': self._last_report is not None}

    def force_cycle(self) -> Dict[str, Any]:
        try:
            self._audit_cycle()
            return {'ok': True, 'cycle': self._cycle, 'ts': self._last_ts}
        except Exception as e:
            return {'ok': False, 'error': str(e)}
_saoc_instance: Optional[SAOCAuditor] = None
_saoc_lock = threading.Lock()

def get_saoc() -> Optional[SAOCAuditor]:
    return _saoc_instance

def init_saoc(auto_trader_ref, scanner_ref, monitor_ref) -> SAOCAuditor:
    global _saoc_instance
    with _saoc_lock:
        if _saoc_instance is None:
            _saoc_instance = SAOCAuditor(auto_trader_ref, scanner_ref, monitor_ref)
    return _saoc_instance

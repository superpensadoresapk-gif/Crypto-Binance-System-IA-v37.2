"""
sistema_monitor.py — Monitor en tiempo real paso a paso del sistema de trading.
Registra cada acción del scanner, motor de análisis y ejecución de trades.
Genera logs estructurados para auditoría y mejoras.
"""
from utils import latency, prom_metrics
import os
import json
import time
import logging
import logging.handlers
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Dict, Optional, Any
from collections import deque
from logging_utils import SafeRotatingFileHandler
from report_export import publish_reports
logger = logging.getLogger('Monitor')
_DATA_DIR = os.environ.get('CRYPTO_BOT_DATA_DIR', os.path.join(os.path.expanduser('~'), 'Crypto Binance System IA', 'Datos'))
ANALYSIS_LOG_FILE = os.path.join(_DATA_DIR, 'analysis_log.json')
ANALYSIS_TXT_FILE = os.path.join(_DATA_DIR, 'analysis.log')
_MAX_EVENTS = 500
_MAX_LOG_LINES = 5000

class SistemaMonitor:
    """
    Monitor central del sistema.
    Registra cada paso del análisis en tiempo real y genera logs de auditoría.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._events: deque = deque(maxlen=_MAX_EVENTS)
        self._session_stats = {'pares_analizados': 0, 'pares_rechazados': 0, 'senales_generadas': 0, 'trades_ejecutados': 0, 'trades_ganados': 0, 'trades_perdidos': 0, 'errores': 0, 'iniciado_en': datetime.now(timezone.utc).isoformat()}
        self._current_scan: Optional[Dict] = None
        self._analysis_file_handler = None
        self._mejoras_emitidas: Dict[str, float] = {}
        self._MEJORA_TTL_S: float = 6 * 3600
        self._setup_analysis_log()

    def _setup_analysis_log(self):
        """Configura el logger de análisis en archivo separado.
        Solo escribe WARNING+ al archivo — los eventos DEBUG/INFO van a memoria
        únicamente para evitar saturar el disco con 920 eventos por ciclo.
        """
        os.makedirs(_DATA_DIR, exist_ok=True)
        self._alog = logging.getLogger('Analisis')
        if not self._alog.handlers:
            fh = SafeRotatingFileHandler(ANALYSIS_TXT_FILE, maxBytes=5 * 1024 * 1024, backupCount=2, encoding='utf-8')
            fh.setFormatter(logging.Formatter('%(asctime)s [%(levelname)s] %(message)s'))
            fh.setLevel(logging.WARNING)
            self._alog.addHandler(fh)
            self._alog.setLevel(logging.DEBUG)
            self._alog.propagate = False

    def _emit(self, tipo: str, datos: Dict, nivel: str='INFO'):
        """Registra un evento en el buffer en memoria y en el log de análisis."""
        evento = {'id': int(time.time() * 1000), 'ts': datetime.now(timezone.utc).isoformat(), 'tipo': tipo, 'nivel': nivel, 'datos': datos}
        with self._lock:
            self._events.append(evento)
        mensaje = f'[{tipo}] {json.dumps(datos, ensure_ascii=False)}'
        if nivel == 'ERROR':
            self._alog.error(mensaje)
        elif nivel == 'WARNING':
            self._alog.warning(mensaje)
        elif nivel == 'DEBUG':
            self._alog.debug(mensaje)
        else:
            self._alog.info(mensaje)
        if nivel in ('WARNING', 'ERROR'):
            try:
                publish_reports(Path(ANALYSIS_TXT_FILE).parent)
            except Exception:
                pass

    def scan_iniciado(self, mercados: List[str], total_pares: int):
        self._emit('SCAN_INICIO', {'mercados': mercados, 'total_pares': total_pares, 'msg': f'Iniciando escaneo: {total_pares} pares en {mercados}'})

    def scan_par(self, simbolo: str, mercado: str):
        with self._lock:
            self._session_stats['pares_analizados'] += 1
        self._emit('SCAN_PAR', {'simbolo': simbolo, 'mercado': mercado, 'msg': f'Analizando {simbolo} [{mercado}]'}, nivel='DEBUG')

    def par_analizado(self):
        """Contador silencioso: no genera un evento por par."""
        with self._lock:
            self._session_stats['pares_analizados'] += 1
        prom_metrics.inc('analyzed')

    def scan_rechazado(self, simbolo: str, mercado: str, razon: str, detalle: str=''):
        with self._lock:
            self._session_stats['pares_rechazados'] += 1
        prom_metrics.inc('rejected', reason=razon)
        self._emit('SCAN_RECHAZADO', {'simbolo': simbolo, 'mercado': mercado, 'razon': razon, 'detalle': detalle, 'msg': f'❌ {simbolo} rechazado → {razon}' + (f' ({detalle})' if detalle else '')}, nivel='DEBUG')

    def scan_completado(self, duracion_s: float, senales: int):
        self._emit('SCAN_FIN', {'duracion_s': round(duracion_s, 2), 'senales': senales, 'msg': f'Escaneo completado en {duracion_s:.1f}s — {senales} señal(es)', 'latencia': latency.summary_line()})

    def fast_fail(self, simbolo: str, mercado: str, filtro: str, valor: float, umbral: float, paso: bool):
        estado = '✅ PASÓ' if paso else '⛔ FALLÓ'
        self._emit('FAST_FAIL', {'simbolo': simbolo, 'mercado': mercado, 'filtro': filtro, 'valor': round(valor, 6), 'umbral': round(umbral, 6), 'paso': paso, 'msg': f"{estado} {filtro}: {valor:.4f} {('≥' if paso else '<')} {umbral:.4f} [{simbolo}]"}, nivel='DEBUG')

    def tecnico_resultado(self, simbolo: str, mercado: str, bias: str, score: float, condiciones: List[str]):
        nivel = 'INFO' if bias != 'NEUTRAL' else 'DEBUG'
        self._emit('TECNICO', {'simbolo': simbolo, 'mercado': mercado, 'bias': bias, 'score': round(score, 2), 'condiciones': condiciones, 'n_cond': len(condiciones), 'msg': f'📊 Técnico {simbolo}: bias={bias} score={score:.1f}% ({len(condiciones)} condiciones)'}, nivel=nivel)

    def patron_velas(self, simbolo: str, patron_bias: str, patrones: List[str]):
        if patrones:
            self._emit('PATRON_VELAS', {'simbolo': simbolo, 'bias': patron_bias, 'patrones': patrones, 'msg': f"🕯️ Patrones {simbolo}: {', '.join(patrones)} → {patron_bias}"}, nivel='DEBUG')

    def adx_check(self, simbolo: str, adx: float, tendencial: bool):
        self._emit('ADX', {'simbolo': simbolo, 'adx': round(adx, 2), 'tendencial': tendencial, 'msg': f"📉 ADX {simbolo}: {adx:.1f} → {('Tendencia fuerte' if tendencial else 'Mercado lateral')}"}, nivel='DEBUG')

    def ia_prediccion(self, simbolo: str, bias: str, confianza: float, lista_ready: bool):
        self._emit('IA_PREDICCION', {'simbolo': simbolo, 'bias': bias, 'confianza': round(confianza, 2), 'modelo_ok': lista_ready, 'msg': f"🧠 IA {simbolo}: bias={bias} confianza={confianza:.1f}% {('[Modelo activo]' if lista_ready else '[Sin modelo — modo técnico]')}"})

    def confluencia(self, simbolo: str, tech_bias: str, ia_bias: str, alineados: bool, combined: float):
        self._emit('CONFLUENCIA', {'simbolo': simbolo, 'tech_bias': tech_bias, 'ia_bias': ia_bias, 'alineados': alineados, 'combined': round(combined, 2), 'msg': f"🔗 Confluencia {simbolo}: Técnico={tech_bias} IA={ia_bias} {('✅ ALINEADOS' if alineados else '❌ DIVERGEN')} combined={combined:.1f}%"}, nivel='INFO' if alineados else 'DEBUG')

    def senal_generada(self, simbolo: str, direccion: str, fuerza: str, rr: float, sl: float, tp: float, precio: float, combined: float, condiciones: List[str]):
        with self._lock:
            self._session_stats['senales_generadas'] += 1
        prom_metrics.inc('signals')
        emoji = '🟢' if direccion == 'BUY' else '🔴'
        self._emit('SENAL', {'simbolo': simbolo, 'direccion': direccion, 'fuerza': fuerza, 'rr': round(rr, 2), 'sl': sl, 'tp': tp, 'precio': precio, 'combined': round(combined, 2), 'condiciones': condiciones, 'msg': f'{emoji} SEÑAL {fuerza} {direccion} {simbolo} | R/R={rr:.2f} Combined={combined:.1f}% | Entrada={precio:.6f} SL={sl:.6f} TP={tp:.6f}'}, nivel='INFO')

    def senal_descartada_htf(self, simbolo: str, direccion: str, razon: str):
        self._emit('SENAL_DESCARTADA_HTF', {'simbolo': simbolo, 'direccion': direccion, 'razon': razon, 'msg': f'⚠️ Señal {simbolo} {direccion} descartada por HTF: {razon}'})

    def trade_abierto(self, simbolo: str, lado: str, precio: float, sl: float, tp: float, usdt: float, modo: str):
        with self._lock:
            self._session_stats['trades_ejecutados'] += 1
        emoji = '🟢' if lado == 'BUY' else '🔴'
        self._emit('TRADE_ABIERTO', {'simbolo': simbolo, 'lado': lado, 'precio': precio, 'sl': sl, 'tp': tp, 'usdt': usdt, 'modo': modo, 'msg': f'{emoji} TRADE ABIERTO [{modo}] {lado} {simbolo} @ {precio:.6f} | SL={sl:.6f} TP={tp:.6f} | ${usdt:.2f} USDT'}, nivel='INFO')

    def trade_cerrado(self, simbolo: str, lado: str, razon: str, pnl: float, pnl_pct: float, modo: str):
        prom_metrics.inc('trades', result='win' if pnl >= 0 else 'loss')
        with self._lock:
            if pnl >= 0:
                self._session_stats['trades_ganados'] += 1
            else:
                self._session_stats['trades_perdidos'] += 1
        emoji = '✅' if pnl >= 0 else '❌'
        self._emit('TRADE_CERRADO', {'simbolo': simbolo, 'lado': lado, 'razon': razon, 'pnl': round(pnl, 4), 'pnl_pct': round(pnl_pct, 4), 'modo': modo, 'msg': f'{emoji} TRADE CERRADO [{razon}][{modo}] {simbolo} PnL={pnl:+.4f} USDT ({pnl_pct:+.2f}%)'}, nivel='INFO')

    def info(self, componente: str, mensaje: str):
        """Evento informativo genérico (p.ej. pausa/reanudación de escaneo)."""
        self._emit('INFO', {'componente': componente, 'mensaje': mensaje, 'msg': f'ℹ️ [{componente}] {mensaje}'}, nivel='INFO')

    def warning(self, componente: str, mensaje: str):
        """Evento de advertencia genérico — usado por enforce_position_limits y otros."""
        self._emit('WARNING_EVENT', {'componente': componente, 'mensaje': mensaje, 'msg': f'⚠️ [{componente}] {mensaje}'}, nivel='WARNING')

    def error(self, componente: str, mensaje: str, detalle: str=''):
        with self._lock:
            self._session_stats['errores'] += 1
        prom_metrics.inc('errors')
        self._emit('ERROR', {'componente': componente, 'mensaje': mensaje, 'detalle': detalle, 'msg': f'🔴 ERROR [{componente}] {mensaje}' + (f' — {detalle}' if detalle else '')}, nivel='ERROR')

    def mejora_detectada(self, categoria: str, descripcion: str, impacto: str='MEDIO'):
        """
        Registra una sugerencia de mejora basada en el comportamiento observado.
        Impacto: ALTO | MEDIO | BAJO

        Deduplicación temporal: la misma categoría solo se re-emite después de
        _MEJORA_TTL_S segundos (6 h por defecto), evitando spam pero permitiendo
        que sugerencias proactivas reaparezcan si el problema persiste entre sesiones.
        """
        now = time.time()
        with self._lock:
            last = self._mejoras_emitidas.get(categoria, 0.0)
            if now - last < self._MEJORA_TTL_S:
                return
            self._mejoras_emitidas[categoria] = now
            if len(self._mejoras_emitidas) > 80:
                cutoff = now - self._MEJORA_TTL_S
                self._mejoras_emitidas = {k: v for k, v in self._mejoras_emitidas.items() if v > cutoff}
        emoji = {'ALTO': '🔴', 'MEDIO': '🟡', 'BAJO': '🟢'}.get(impacto, '⚪')
        self._emit('MEJORA', {'categoria': categoria, 'descripcion': descripcion, 'impacto': impacto, 'msg': f'{emoji} MEJORA [{impacto}] {categoria}: {descripcion}'}, nivel='WARNING')

    def get_mejoras(self) -> List[Dict]:
        """
        Retorna las mejoras/alertas emitidas en esta sesión (eventos tipo MEJORA).
        Usado por el SAOC Auditor para incorporar alertas del monitor en el reporte.
        """
        with self._lock:
            eventos = list(self._events)
        return [{'titulo': e['datos'].get('categoria', 'Alerta'), 'descripcion': e['datos'].get('descripcion', ''), 'nivel': e['datos'].get('impacto', 'MEDIO'), 'ts': e.get('ts', '')} for e in eventos if e.get('tipo') == 'MEJORA']

    def conexion_error(self, endpoint: str, error: str, intento: int):
        self._emit('CONEXION_ERROR', {'endpoint': endpoint, 'error': error[:200], 'intento': intento, 'msg': f'🌐 Conexión fallida intento {intento}: {endpoint} → {error[:100]}'}, nivel='WARNING')

    def conexion_ok(self, endpoint: str):
        self._emit('CONEXION_OK', {'endpoint': endpoint, 'msg': f'🌐 Conexión OK: {endpoint}'}, nivel='DEBUG')

    def get_eventos(self, limit: int=100, tipo: Optional[str]=None, nivel: Optional[str]=None) -> List[Dict]:
        with self._lock:
            events = list(self._events)
        if tipo:
            events = [e for e in events if e['tipo'] == tipo]
        if nivel:
            events = [e for e in events if e['nivel'] == nivel]
        return list(reversed(events[-limit:]))

    def get_stats(self) -> Dict:
        with self._lock:
            stats = dict(self._session_stats)
        stats['uptime_s'] = round(datetime.now(timezone.utc).timestamp() - datetime.fromisoformat(stats['iniciado_en'].replace('Z', '+00:00')).timestamp(), 1)
        total_trades = stats['trades_ganados'] + stats['trades_perdidos']
        stats['win_rate'] = round(stats['trades_ganados'] / total_trades * 100 if total_trades > 0 else 0.0, 2)
        return stats

    def get_analisis_log_lines(self, lines: int=200, nivel: Optional[str]=None) -> List[str]:
        """
        Lee las últimas líneas del log de análisis.
        Primero intenta el archivo en disco; si está vacío usa el buffer en memoria.
        """
        if os.path.exists(ANALYSIS_TXT_FILE):
            try:
                with open(ANALYSIS_TXT_FILE, 'r', encoding='utf-8', errors='replace') as f:
                    all_lines = f.readlines()
                if all_lines:
                    if nivel:
                        all_lines = [l for l in all_lines if f'[{nivel.upper()}]' in l]
                    return [l.rstrip('\n') for l in all_lines[-lines:]]
            except Exception:
                pass
        with self._lock:
            events = list(self._events)
        NIVEL_MAP = {'INFO': 'INFO', 'WARNING': 'WARNING', 'ERROR': 'ERROR', 'DEBUG': 'DEBUG'}
        if nivel:
            niv_up = NIVEL_MAP.get(nivel.upper(), nivel.upper())
            events = [e for e in events if e.get('nivel', 'INFO') == niv_up]
        events = events[-lines:]
        result = []
        for e in events:
            ts = (e.get('ts') or '')[:19].replace('T', ' ')
            niv = e.get('nivel', 'INFO')
            tipo = e.get('tipo', '')
            msg = (e.get('datos') or {}).get('msg', '') or str(e.get('datos', {}))[:150]
            result.append(f'{ts} [{niv}] [{tipo}] {msg}')
        return result

    def resumen_sesion(self) -> str:
        """Genera un resumen textual de la sesión actual."""
        s = self.get_stats()
        total = s['trades_ganados'] + s['trades_perdidos']
        lineas = ['=' * 60, f"RESUMEN SESIÓN — {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC", '=' * 60, f"  Uptime:              {s['uptime_s']:.0f}s ({s['uptime_s'] / 60:.1f}min)", f"  Pares analizados:    {s['pares_analizados']}", f"  Pares rechazados:    {s['pares_rechazados']}", f"  Señales generadas:   {s['senales_generadas']}", f"  Trades ejecutados:   {s['trades_ejecutados']}", f"  Trades ganados:      {s['trades_ganados']}", f"  Trades perdidos:     {s['trades_perdidos']}", f"  Win Rate:            {s['win_rate']:.1f}%", f"  Errores:             {s['errores']}", '=' * 60]
        return '\n'.join(lineas)
_monitor_instance: Optional[SistemaMonitor] = None
_monitor_lock = threading.Lock()

def get_monitor() -> SistemaMonitor:
    global _monitor_instance
    with _monitor_lock:
        if _monitor_instance is None:
            _monitor_instance = SistemaMonitor()
    return _monitor_instance

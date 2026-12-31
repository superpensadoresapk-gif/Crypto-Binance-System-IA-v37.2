"""
Scanner - Escanea pares de Binance en busca de señales de trading
Soporta Spot + Futuros con análisis por lotes para respetar rate limits.
"""
from utils import latency
import time
import logging
import os
import threading
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, wait
from typing import Tuple, Optional, List, Dict, Callable, Any
from datetime import datetime, timezone
from binance_client import BinanceClient
from trading_engine import TradingEngine, TradeSignal, get_engine
from sistema_monitor import get_monitor
from market_data import validate_ohlcv, MarketDataError
from signal_integrity import validate_mtf_direction
from adaptive_learner import get_learner
logger = logging.getLogger('Scanner')
DEFAULT_FUTURES_PAIRS = ['BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'ADAUSDT', 'NEARUSDT', 'INJUSDT', 'SUIUSDT']
MIN_VOLUME_24H_USDT = max(0.0, float(os.getenv('MIN_VOLUME_24H_USDT', '100000000')))
BTC_ALT_LONG_DROP_PCT = max(0.0, float(os.getenv('BTC_ALT_LONG_DROP_PCT', '2.0')))
BTC_CONTEXT_HOURS = max(1.0, float(os.getenv('BTC_CONTEXT_HOURS', '4.0')))
DEFAULT_SPOT_PAIRS = ['BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'ADAUSDT', 'NEARUSDT', 'INJUSDT', 'SUIUSDT']

class MarketScanner:
    MACRO_SOFT_GATE = os.getenv('MACRO_SOFT_GATE', '1').strip().lower() not in {'0', 'false', 'no', 'off'}
    MACRO_PENALTY_OPPOSITE = float(os.getenv('MACRO_PENALTY_OPPOSITE', '12.0'))
    MACRO_PENALTY_NEUTRAL = float(os.getenv('MACRO_PENALTY_NEUTRAL', '5.0'))
    _NO_DATA_TTL = max(60.0, float(os.getenv('SCANNER_NO_DATA_TTL_SEC', '1800')))
    '\n    Escanea pares de Binance buscando señales.\n    - Análisis por lotes para respetar rate limits\n    - Timeframes: 1m (sub-entrada) → 5m (entrada) → 15m (confirmación) → 1h (macro)\n    - Callback cuando se detecta señal\n    - Estadísticas de escaneo en tiempo real\n\n    ARQUITECTURA DE PRIORIDAD Y CONCURRENCIA:\n    ─────────────────────────────────────────\n    1. Aislamiento de pares de prioridad (BTC/ETH): En cada ciclo de escaneo,\n       BTCUSDT y ETHUSDT se evalúan PRIMERO e INDEPENDIENTEMENTE del resto.\n       Esto garantiza que el par más dominante siempre tenga la primera oportunidad.\n\n    2. Política de desalojo activo (Eviction Policy): Si el portafolio está lleno\n       y aparece una señal DESTACADA (score ≥ 80%) en un par de prioridad, el\n       orquestador invoca `eviction_callback(signal)` para que el AutoTrader cierre\n       la altcoin con el menor combined_score de entrada y libere un slot.\n\n    3. Escaneo de altcoins por confluencia: Las posiciones restantes se rellenan\n       exclusivamente en orden descendente de fuerza (combined_score). Solo se\n       ejecutan si hay slots libres y el activo no tiene trade activo.\n    '
    ENTRY_TF = '1m'
    PRIMARY_TF = '5m'
    CONFIRM_TF = '15m'
    MACRO_TF = '1h'
    KLINES_1M = 500
    KLINES_LIMIT = 500
    KLINES_15M = 300
    KLINES_1H = 300
    PRIORITY_PAIRS = ['BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'NEARUSDT', 'INJUSDT', 'SUIUSDT', 'BNBUSDT', 'ADAUSDT']
    BLUE_CHIP_PAIRS = frozenset(PRIORITY_PAIRS)

    def __init__(self, spot_client: Optional[BinanceClient]=None, futures_client: Optional[BinanceClient]=None, engine: Optional[TradingEngine]=None, scan_interval: int=60, batch_size: int=100, batch_delay: float=0.05, capacity_check: Optional[Callable[[], tuple]]=None, eviction_callback: Optional[Callable]=None, max_workers: int=16, min_volume_24h_usdt: float=MIN_VOLUME_24H_USDT, whitelist_pairs: Optional[List[str]]=None, scan_all_pairs: bool=False, cycle_timeout: Optional[float]=None):
        """
        capacity_check:   callback opcional → (hay_cupo: bool, motivo: str).
        eviction_callback: callback opcional → recibe TradeSignal de par prioritario.
                           Retorna True si se ejecutó desalojo y se liberó un slot,
                           False en caso contrario.
                           Cuando hay_cupo=False y el par de prioridad tiene señal
                           DESTACADA, el scanner invoca este callback para que el
                           AutoTrader cierre la altcoin más débil y habilite la entrada.
        """
        self.spot_client = spot_client
        self.futures_client = futures_client
        self.engine = engine or get_engine()
        self.scan_interval = scan_interval
        self.batch_size = batch_size
        self.batch_delay = batch_delay
        self.capacity_check = capacity_check
        self.eviction_callback = eviction_callback
        self.max_workers = max(1, min(32, int(max_workers)))
        self.cycle_timeout = float(cycle_timeout or max(180.0, float(scan_interval) * 2.0))
        self.min_volume_24h_usdt = max(0.0, float(min_volume_24h_usdt))
        self.whitelist_pairs = {str(symbol).upper() for symbol in whitelist_pairs or [] if str(symbol).strip()}
        self.scan_all_pairs = bool(scan_all_pairs)
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._scan_active_lock = threading.Lock()
        self._manual_scan = False
        self._evaluated_bars = {}
        self._market_offsets = {}
        self._outstanding_market_jobs = []
        self._btc_market_cache = {}
        self._market_executors: Dict[str, ThreadPoolExecutor] = {}
        self._market_executor_lock = threading.Lock()
        if self.whitelist_pairs:
            sorted_wl = sorted(self.whitelist_pairs)
            self.futures_pairs = list(sorted_wl)
            self.spot_pairs = list(sorted_wl)
        else:
            self.futures_pairs = list(DEFAULT_FUTURES_PAIRS)
            self.spot_pairs = list(DEFAULT_SPOT_PAIRS)
        self.scan_markets = []
        self.universe_source = {'futures': 'fallback', 'spot': 'fallback'}
        self.universe_refreshed_at: Optional[str] = None
        self._universe_lock = threading.Lock()
        self._UNIVERSE_TTL = 6 * 3600
        self._universe_last_check = 0.0
        self.futures_geo_blocked: bool = False
        self.signals_found: List[Dict] = []
        self.signal_callbacks: List[Callable[[TradeSignal], Any]] = []
        self._prices_cache: Dict[str, Dict] = {}
        self._movers_cache: Dict[str, Dict] = {}
        self._PRICES_TTL = 30
        self._MOVERS_TTL = 60
        self.stats = {'total_scans': 0, 'pairs_scanned': 0, 'signals_found': 0, 'last_scan': None, 'last_scan_ran': False, 'skipped_scans': 0, 'scan_duration': 0.0, 'phase_durations': {}, 'errors': 0, 'is_running': False, 'scan_paused': False, 'pause_reason': ''}
        self._was_paused = False
        self._cycle_htf_rejects = 0
        self._cycle_atr_rejects = 0
        self._cycle_ia_rejects = 0
        self._cycle_signals_raw = 0
        self._no_data_quarantine: Dict[str, float] = {}
        self._btc_ctx_cache: Tuple[float, float] = (0.0, 0.0)
        self._btc_ctx_ttl: float = 30.0

    def set_markets(self, scan_futures: bool=True, scan_spot: bool=True):
        self.scan_markets = []
        if scan_futures and self.futures_client:
            self.scan_markets.append(('FUTURES', self.futures_pairs))
        if scan_spot and self.spot_client:
            self.scan_markets.append(('SPOT', self.spot_pairs))
        logger.info(f'Mercados configurados: {[m[0] for m in self.scan_markets]}')

    def add_signal_callback(self, cb: Callable[[TradeSignal], Any]):
        if any((existing is cb for existing in self.signal_callbacks)):
            logger.warning('[SIGNAL-CALLBACK] callback repetido ignorado; total=%d', len(self.signal_callbacks))
            return False
        self.signal_callbacks.append(cb)
        logger.info('[SIGNAL-CALLBACK] registrado %s; total=%d', getattr(cb, '__name__', repr(cb)), len(self.signal_callbacks))
        return True

    def load_full_universe(self, futures: bool=True, spot: bool=True) -> Dict:
        """
        Reemplaza futures_pairs/spot_pairs por TODOS los pares USDT que
        Binance tiene actualmente abiertos para trading (vía exchangeInfo),
        en vez de la lista fija DEFAULT_*_PAIRS.
        
        Aplica filtro de volumen mínimo (MIN_VOLUME_24H_USDT) para excluir
        monedas ilíquidas con spreads altos y movimientos erráticos.

        Si la consulta a Binance falla (geo-bloqueo 451 típico en servidores
        cloud, timeout, etc.) se conserva la lista que ya estaba cargada
        (la fija de respaldo la primera vez, o la última lista "live" que sí
        se cargó con éxito) — nunca se vacía la lista de pares por un fallo
        de red puntual.

        Retorna un resumen {"futures": {...}, "spot": {...}} con la cantidad
        cargada y el origen ("live"/"fallback"), útil para loguear al inicio
        y para el endpoint /api/scanner/universe.
        """
        summary = {}
        with self._universe_lock:
            if futures and self.futures_client:
                symbols = self.futures_client.get_all_usdt_symbols(min_volume_24h=self.min_volume_24h_usdt)
                if symbols and self.whitelist_pairs and (not self.scan_all_pairs):
                    symbols = [symbol for symbol in symbols if symbol in self.whitelist_pairs]
                if symbols:
                    self.futures_pairs = symbols
                    self.universe_source['futures'] = 'live'
                    self.futures_geo_blocked = False
                    logger.info(f'Universo FUTURES: {len(symbols)} pares USDT-PERPETUAL cargados desde Binance exchangeInfo (vol ≥ ${self.min_volume_24h_usdt:,.0f}) [scan_all_pairs={self.scan_all_pairs}]')
                else:
                    self.futures_geo_blocked = True
                    logger.info(f"exchangeInfo FUTURES no disponible (geo-restricción en cloud) — usando {len(self.futures_pairs)} pares de respaldo ({self.universe_source['futures']})")
                summary['futures'] = {'loaded': len(self.futures_pairs), 'source': self.universe_source['futures']}
            if spot and self.spot_client:
                symbols = self.spot_client.get_all_usdt_symbols(min_volume_24h=self.min_volume_24h_usdt)
                if symbols and self.whitelist_pairs and (not self.scan_all_pairs):
                    symbols = [symbol for symbol in symbols if symbol in self.whitelist_pairs]
                if symbols:
                    self.spot_pairs = symbols
                    self.universe_source['spot'] = 'live'
                    logger.info(f'Universo SPOT: {len(symbols)} pares USDT cargados desde Binance exchangeInfo (vol ≥ ${self.min_volume_24h_usdt:,.0f}) [scan_all_pairs={self.scan_all_pairs}]')
                else:
                    logger.warning(f"No se pudo consultar exchangeInfo SPOT — se conservan {len(self.spot_pairs)} pares ({self.universe_source['spot']})")
                summary['spot'] = {'loaded': len(self.spot_pairs), 'source': self.universe_source['spot']}
            self.universe_refreshed_at = datetime.now(timezone.utc).isoformat()
            self._universe_last_check = time.time()
        scan_f = any((m[0] == 'FUTURES' for m in self.scan_markets))
        scan_s = any((m[0] == 'SPOT' for m in self.scan_markets))
        if not self.scan_markets:
            scan_f = bool(self.futures_client)
            scan_s = bool(self.spot_client)
        self.set_markets(scan_futures=scan_f, scan_spot=scan_s)
        return summary

    def get_universe_info(self) -> Dict:
        return {'futures': {'loaded': len(self.futures_pairs), 'source': self.universe_source['futures']}, 'spot': {'loaded': len(self.spot_pairs), 'source': self.universe_source['spot']}, 'refreshed_at': self.universe_refreshed_at}

    def _maybe_refresh_universe(self):
        """Refresca el universo de pares cada _UNIVERSE_TTL si está en modo 'live'
        (si está en 'fallback' porque Binance no respondió, se reintenta igual —
        así se recupera solo en cuanto Binance vuelva a estar accesible)."""
        if time.time() - self._universe_last_check < self._UNIVERSE_TTL:
            return
        self.load_full_universe(futures=bool(self.futures_client), spot=bool(self.spot_client))

    def start(self):
        if self._running:
            return
        self._running = True
        with self._lock:
            self.stats['is_running'] = True
        self._thread = threading.Thread(target=self._scan_loop, daemon=True)
        self._thread.start()
        logger.info('Scanner iniciado')

    def stop(self):
        self._running = False
        with self._lock:
            self.stats['is_running'] = False
        with self._market_executor_lock:
            _executors = list(self._market_executors.values())
            self._market_executors.clear()
        for _executor in _executors:
            _executor.shutdown(wait=False, cancel_futures=True)
        logger.info('Scanner detenido')

    def _get_market_executor(self, market_type: str) -> Optional[ThreadPoolExecutor]:
        """Devuelve el único hilo coordinador persistente de FUTURES o SPOT."""
        market_type = str(market_type).upper()
        client = self.futures_client if market_type == 'FUTURES' else self.spot_client
        if client is None:
            return None
        with self._market_executor_lock:
            executor = self._market_executors.get(market_type)
            if executor is None:
                executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix=f'scanner-{market_type.lower()}-coordinator')
                self._market_executors[market_type] = executor
            return executor

    def _scan_loop(self):
        while self._running:
            try:
                t0 = time.monotonic()
                ran = self._run_full_scan()
                duration = time.monotonic() - t0
                if ran:
                    with self._lock:
                        self.stats['scan_duration'] = round(duration, 1)
                        self.stats['last_scan'] = datetime.now(timezone.utc).isoformat()
                        self.stats['total_scans'] += 1
                wait = max(2.0, self.scan_interval - duration)
                if ran and duration > self.scan_interval:
                    wait = max(wait, min(30.0, duration * 0.25))
                    with self._lock:
                        phases = dict(self.stats.get('phase_durations', {}))
                    slowest = max(phases.items(), key=lambda item: item[1], default=('', 0.0))
                    evidence = f'; fase observada más lenta={slowest[0]} ({slowest[1]:.1f}s)' if slowest[0] else ''
                    logger.warning(f'⚠ [SCAN-SLOW] Ciclo tardó {duration:.1f}s > intervalo {self.scan_interval}s{evidence}; pausa adaptativa de {wait:.1f}s')
                for _ in range(int(wait * 10)):
                    if not (self._running or getattr(self, '_manual_scan', False)):
                        break
                    time.sleep(0.1)
            except Exception as e:
                logger.error(f'Scan loop error: {e}')
                with self._lock:
                    self.stats['errors'] += 1
                    self.stats['last_scan_ran'] = False
                time.sleep(10)

    def _record_skipped_scan(self, reason: str) -> None:
        with self._lock:
            self.stats['last_scan_ran'] = False
            self.stats['skipped_scans'] += 1
            skipped = self.stats['skipped_scans']
        logger.info('[SCAN-SKIP] reason=%s skipped_scans=%d', reason, skipped)

    def _check_capacity(self) -> tuple:
        """Consulta si hay cupo para nuevos trades (capacity_check callback)."""
        if not self.capacity_check:
            return (True, '')
        try:
            return self.capacity_check()
        except Exception as e:
            reason = f'capacidad no verificable; nuevas entradas pausadas ({type(e).__name__})'
            logger.error('capacity_check error: %s; fail-closed', e)
            return (False, reason)

    def _run_full_scan(self):
        """
        Escanea todos los mercados configurados con arquitectura de prioridad.

        Fase 1 — Pares de prioridad (BTC/ETH):
          Se evalúan SIEMPRE. Si el portafolio está lleno y hay señal CONFIRMADA
          (score ≥ MIN_SCORE_FOR_EVICTION), se intenta desalojar la altcoin más
          débil o reemplazar el mismo símbolo antes de procesar la señal.

        Fase 2 — Altcoins (pares restantes):
          Se escanean SIEMPRE en segundo plano para detectar oportunidades
          incluso cuando el portafolio está lleno. execute_signal rechaza
          graciosamente si no hay slot disponible.
        """
        if not self._scan_active_lock.acquire(blocking=False):
            self._record_skipped_scan('scan_already_active')
            return False
        try:
            unfinished = [f for f in getattr(self, '_outstanding_market_jobs', []) if not f.done()]
            self._outstanding_market_jobs = unfinished
            if unfinished:
                self._record_skipped_scan('previous_market_io_pending')
                return False
            with latency.span('scan.cycle'):
                self._run_full_scan_impl()
            with self._lock:
                self.stats['last_scan_ran'] = True
            return True
        finally:
            self._scan_active_lock.release()

    def _run_full_scan_impl(self):
        """Implementación interna de _run_full_scan (llamar siempre bajo _scan_active_lock)."""
        cycle_started = time.monotonic()
        mon = get_monitor()
        self._maybe_refresh_universe()
        if hasattr(self.engine, 'diagnostics'):
            self.engine.diagnostics.begin_cycle()
        self._cycle_htf_rejects = 0
        self._cycle_atr_rejects = 0
        self._cycle_ia_rejects = 0
        self._cycle_signals_raw = 0
        _priority_jobs = {}
        priority_started = time.monotonic()
        priority_errors = 0
        for _market_type, _pairs in self.scan_markets:
            _executor = self._get_market_executor(_market_type)
            if _executor is not None:
                _priority_jobs[_market_type] = _executor.submit(self._scan_priority_pairs, _market_type)
        priority_signals = []
        for _market_type, _pairs in self.scan_markets:
            _future = _priority_jobs.get(_market_type)
            if _future is None:
                continue
            try:
                priority_signals.extend(_future.result(timeout=max(30.0, self.cycle_timeout)))
            except Exception as _market_error:
                if not _future.done():
                    self._outstanding_market_jobs.append(_future)
                logger.exception('Error en análisis prioritario %s: %s', _market_type, _market_error)
                priority_errors += 1
                with self._lock:
                    self.stats['errors'] += 1
        priority_duration = time.monotonic() - priority_started
        priority_pairs = sum(1 for market, pairs in self.scan_markets if market in _priority_jobs
                             for pair in pairs if pair in self.PRIORITY_PAIRS)
        logger.info('[SCAN-PHASES] phase=priority duration_s=%.3f markets=%d pairs=%d signals=%d errors=%d',
                    priority_duration, len(_priority_jobs), priority_pairs, len(priority_signals), priority_errors)
        min_score = getattr(self.engine, 'MIN_SCORE_FOR_EVICTION', 80.0)
        for sig in priority_signals:
            if self._is_spot_short_signal(sig):
                self._handle_signal(sig)
                continue
            hay_cupo_now, _ = self._check_capacity()
            if not hay_cupo_now:
                if os.getenv('ALLOW_EVICTION', '0') == '1' and sig.combined_score >= min_score and self.eviction_callback:
                    logger.info(f'⭐ PRIORIDAD {sig.symbol} score={sig.combined_score:.1f}% [{sig.strength.value}] — portafolio lleno, intentando desalojo/reemplazo')
                    try:
                        evicted = self.eviction_callback(sig)
                        if evicted:
                            hay_cupo_despues, motivo_despues = self._check_capacity()
                            if hay_cupo_despues:
                                logger.info(f'✅ Slot confirmado → ejecutando señal de prioridad {sig.symbol}')
                                mon.info('Scanner', f'Desalojo/reemplazo confirmado: {sig.symbol}')
                            else:
                                logger.warning(f'⚠ Evicción reportó éxito para {sig.symbol}, pero la capacidad sigue llena ({motivo_despues}); la señal será validada de nuevo')
                        else:
                            logger.warning(f'⚠ No se liberó slot para la señal prioritaria {sig.symbol}; se conserva la posición existente')
                    except Exception as e:
                        logger.error(f'Error en eviction_callback: {e}')
                else:
                    logger.info(f'⭐ PRIORIDAD {sig.symbol} score={sig.combined_score:.1f}% [{sig.strength.value}] — portafolio lleno, evicción NO intentada (score {sig.combined_score:.1f}% < umbral_evicción={min_score:.0f}% o sin eviction_callback configurado)')
            self._handle_signal(sig)
        hay_cupo, motivo = self._check_capacity()
        with self._lock:
            self.stats['scan_paused'] = not hay_cupo
            self.stats['pause_reason'] = motivo if not hay_cupo else ''
        self._was_paused = False
        mercados = [m[0] for m in self.scan_markets]
        total_pares = sum((len(p) for _, p in self.scan_markets))
        mon.scan_iniciado(mercados, total_pares)
        t0 = time.time()
        senales_ciclo = len(priority_signals)
        altcoins_started = time.monotonic()
        altcoin_errors = 0
        _markets = [(m, p) for m, p in self.scan_markets if self._running or getattr(self, '_manual_scan', False)]
        _market_count = max(1, len(_markets))
        _base_workers, _extra_workers = divmod(max(1, self.max_workers), _market_count)
        _market_jobs = {}
        for _index, (market_type, pairs) in enumerate(_markets):
            if not (self._running or getattr(self, '_manual_scan', False)):
                break
            alt_pairs = [p for p in pairs if p not in self.PRIORITY_PAIRS]
            _executor = self._get_market_executor(market_type)
            if _executor is None:
                continue
            _budget = max(1, _base_workers + (1 if _index < _extra_workers else 0))
            _signal_sink = []
            _future = _executor.submit(self._scan_market, market_type, alt_pairs, _budget, _signal_sink)
            _market_jobs[market_type] = (_future, _signal_sink)
        for market_type, _pairs in _markets:
            _job = _market_jobs.get(market_type)
            if _job is None:
                continue
            _future, _signal_sink = _job
            try:
                senales_ciclo += _future.result(timeout=max(30.0, self.cycle_timeout))
                for _signal in _signal_sink:
                    self._handle_signal(_signal)
            except Exception as _market_error:
                if not _future.done():
                    self._outstanding_market_jobs.append(_future)
                logger.exception('Error escaneando mercado %s: %s', market_type, _market_error)
                altcoin_errors += 1
                with self._lock:
                    self.stats['errors'] += 1
        altcoins_duration = time.monotonic() - altcoins_started
        altcoin_pairs = sum(1 for _, pairs in _markets for pair in pairs
                            if pair not in self.PRIORITY_PAIRS)
        logger.info('[SCAN-PHASES] phase=altcoins duration_s=%.3f markets=%d pairs=%d signals=%d errors=%d',
                    altcoins_duration, len(_market_jobs), altcoin_pairs,
                    senales_ciclo - len(priority_signals), altcoin_errors)
        mon.scan_completado(time.time() - t0, senales_ciclo)
        phase_durations = {'priority': round(priority_duration, 3), 'altcoins': round(altcoins_duration, 3)}
        with self._lock:
            self.stats['scan_duration'] = round(time.monotonic() - cycle_started, 1)
            self.stats['phase_durations'] = phase_durations
        self._generar_sugerencias_ciclo(mon, senales_ciclo)
        return True

    def _scan_priority_pairs(self, market_filter: Optional[str]=None) -> list:
        found = []
        deadline = time.monotonic() + max(10.0, self.cycle_timeout)
        for market_type, pairs in self.scan_markets:
            if market_filter is not None and market_type != market_filter:
                continue
            client = self.futures_client if market_type == 'FUTURES' else self.spot_client
            if client is None:
                continue
            for symbol in self.PRIORITY_PAIRS:
                if symbol not in pairs or not (self._running or getattr(self, '_manual_scan', False)):
                    continue
                if time.monotonic() >= deadline:
                    break
                signal = self._analyze_pair(symbol, market_type, client)
                if signal is not None:
                    found.append(signal)
        return found

    def _scan_market(self, market_type: str, pairs: List[str], worker_budget: Optional[int]=None, signal_sink: Optional[List[TradeSignal]]=None) -> int:
        """
        Escanea todos los pares del mercado en lotes (`batch_size` pares a la
        vez, resueltos en paralelo con un pool de hilos) con una pausa
        (`batch_delay`) entre lotes para no exceder los límites de peso de la
        API de Binance. Con universos grandes (todos los pares USDT reales
        de Binance pueden ser 400-450 por mercado) el paralelismo dentro de
        cada lote es lo que hace viable escanearlos todos en un tiempo
        razonable en vez de uno por uno de forma puramente secuencial.
        """
        client = self.futures_client if market_type == 'FUTURES' else self.spot_client
        if not client:
            return 0
        mon = get_monitor()
        senales = 0
        _slow_recovery = hasattr(self, 'stats') and isinstance(self.stats, dict) and (float(self.stats.get('scan_duration', 0.0) or 0.0) > float(getattr(self, 'scan_interval', 60)))
        _base_workers = max(1, int(worker_budget if worker_budget is not None else self.max_workers))
        _workers = _base_workers
        _batch = int(self.batch_size)
        _delay = float(self.batch_delay) * 0.5 if _slow_recovery else float(self.batch_delay)
        _started = time.monotonic()
        logger.info('[MARKET-COORDINATOR] start market=%s phase=pairs thread=%s pairs=%d workers=%d batch=%d', market_type, threading.current_thread().name, len(pairs), _workers, _batch)
        if _slow_recovery:
            logger.info('[SCAN-OPTIMIZE] Modo recuperación de latencia activado: workers %s→%s batch_delay %.4fs→%.4fs', self.max_workers, _workers, float(self.batch_delay), _delay)
        with self._lock:
            offset = getattr(self, '_market_offsets', {}).get(market_type, 0) % max(1, len(pairs))
        pairs = pairs[offset:] + pairs[:offset]
        visited = 0
        cycle_deadline = time.monotonic() + max(30.0, self.cycle_timeout)
        pool = ThreadPoolExecutor(max_workers=_workers, thread_name_prefix=f'scan-{market_type.lower()}')
        try:
            for i in range(0, len(pairs), _batch):
                if not (self._running or getattr(self, '_manual_scan', False)) or time.monotonic() >= cycle_deadline:
                    logger.warning('[SCAN-TIMEOUT] %s: ciclo acotado a %.1fs; se omiten pares restantes', market_type, self.cycle_timeout)
                    break
                batch = pairs[i:i + _batch]
                visited += len(batch)
                futures_map = {pool.submit(self._analyze_pair, symbol, market_type, client): symbol for symbol in batch if self._running or getattr(self, '_manual_scan', False)}
                pending = set(futures_map)
                while pending and (self._running or getattr(self, '_manual_scan', False)) and (time.monotonic() < cycle_deadline):
                    remaining = max(0.05, cycle_deadline - time.monotonic())
                    done, pending = wait(pending, timeout=min(1.0, remaining))
                    for fut in done:
                        symbol = futures_map[fut]
                        try:
                            signal = fut.result()
                            if signal:
                                if signal_sink is None:
                                    self._handle_signal(signal)
                                else:
                                    signal_sink.append(signal)
                                senales += 1
                            with self._lock:
                                self.stats['pairs_scanned'] += 1
                        except Exception as e:
                            logger.debug(f'Error analizando {symbol}: {e}')
                            with self._lock:
                                self.stats['errors'] += 1
                for fut in pending:
                    fut.cancel()
                if pending:
                    logger.warning('[SCAN-TIMEOUT] %s: %d workers siguen en I/O; no se bloquea el siguiente ciclo', market_type, len(pending))
                if i + _batch < len(pairs) and time.monotonic() < cycle_deadline:
                    time.sleep(max(0.0, _delay))
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
            with self._lock:
                if not hasattr(self, '_market_offsets'):
                    self._market_offsets = {}
                self._market_offsets[market_type] = (offset + visited) % max(1, len(pairs))
        logger.info('[MARKET-COORDINATOR] done market=%s phase=pairs signals=%d duration=%.2fs thread=%s', market_type, senales, time.monotonic() - _started, threading.current_thread().name)
        return senales

    @staticmethod
    def _feed_tracker(symbol: str, market_type: str, df) -> None:
        """v38: alimenta el SignalTracker con el último cierre conocido.

        Mantiene vivo el seguimiento de señales ejecutadas y en sombra
        (MFE/MAE, barreras TP/SL de sombras) sin llamadas extra al exchange:
        reutiliza las velas que el scanner ya descargó en su ciclo.
        """
        try:
            from signal_tracker import get_tracker
            tracker = get_tracker()
            price = float(df['close'].iloc[-1])
            if price > 0:
                tracker.update_price(symbol, market_type, price)
        except Exception:
            pass

    def _analyze_pair(self, symbol: str, market_type: str, client: BinanceClient) -> Optional[TradeSignal]:
        """Única ruta para prioridad y altcoins; HTF REALES antes del motor.

        Un par/mercado se evalúa una vez por vela cerrada. Fallos transitorios de
        descarga no consumen la vela. 1m es timing opcional; 5m/15m/1h son obligatorios.
        """
        mon = get_monitor()
        diag = getattr(self.engine, 'diagnostics', None)
        key = f'{market_type}:{symbol}'
        now = datetime.now(timezone.utc)

        def reject(code, reason):
            if diag:
                diag.record(symbol, market_type, code, reason, stage='scanner')
            if mon:
                mon.scan_rechazado(symbol, market_type, code, str(reason))
            return None
        with self._lock:
            evaluated = getattr(self, '_evaluated_bars', {})
            last_close = evaluated.get(key)
            if last_close and pd.Timestamp(now).floor('5min') <= pd.Timestamp(last_close):
                if diag:
                    diag.record(symbol, market_type, 'DUPLICATE_BAR', 'Vela ya evaluada', stage='scanner', status='SKIPPED')
                return None
        quarantine = self._no_data_quarantine.get(key)
        if quarantine and time.time() - quarantine < min(60.0, self._NO_DATA_TTL):
            return reject('DATA_RETRY_WAIT', 'Feed falló recientemente; reintento acotado en 60 s')
        if get_learner().is_blacklisted(symbol, market_type):
            return reject('ADAPTIVE_BLACKLIST', 'Activo en blacklist adaptativa')
        if mon:
            mon.par_analizado()
        try:
            df = validate_ohlcv(client.get_klines(symbol, self.PRIMARY_TF, self.KLINES_LIMIT), '5m', now=now, min_bars=200)
            df_15m = validate_ohlcv(client.get_klines(symbol, self.CONFIRM_TF, self.KLINES_15M), '15m', now=now, min_bars=30)
            df_1h = validate_ohlcv(client.get_klines(symbol, self.MACRO_TF, self.KLINES_1H), '1h', now=now, min_bars=30)
        except (MarketDataError, ValueError, TypeError) as exc:
            self._no_data_quarantine[key] = time.time()
            return reject('SCANNER_DATA', str(exc))
        except Exception as exc:
            self._no_data_quarantine[key] = time.time()
            return reject('SCANNER_FETCH_ERROR', f'{type(exc).__name__}: {exc}')
        self._no_data_quarantine.pop(key, None)
        self._feed_tracker(symbol, market_type, df)
        with self._lock:
            if not hasattr(self, '_evaluated_bars'):
                self._evaluated_bars = {}
            if self._evaluated_bars.get(key) == df.attrs['last_bar_close']:
                return None
            self._evaluated_bars[key] = df.attrs['last_bar_close']
        try:
            signal = self.engine.analyze_no_lock(symbol, df, market_type, df_15m=df_15m, df_1h=df_1h)
        except Exception:
            with self._lock:
                self._evaluated_bars.pop(key, None)
            raise
        if signal is None:
            return None
        with self._lock:
            self._cycle_signals_raw += 1
        try:
            df_1m = client.get_klines(symbol, self.ENTRY_TF, self.KLINES_1M)
        except Exception:
            df_1m = None
        signal = self._validate_all_timeframes(signal, df_1m, df_15m, df_1h, priority=symbol in self.PRIORITY_PAIRS)
        if signal is None:
            return None
        if symbol != 'BTCUSDT':
            try:
                with self._lock:
                    if not hasattr(self, '_btc_market_cache'):
                        self._btc_market_cache = {}
                    cached = self._btc_market_cache.get(market_type, (0.0, None))
                if time.time() - cached[0] < self._btc_ctx_ttl and cached[1] is not None:
                    change = cached[1]
                else:
                    btc = validate_ohlcv(client.get_klines('BTCUSDT', '5m', max(50, int(BTC_CONTEXT_HOURS * 12))), '5m', now=now, min_bars=2)
                    change = (float(btc['close'].iloc[-1]) / float(btc['close'].iloc[0]) - 1) * 100
                    with self._lock:
                        self._btc_market_cache[market_type] = (time.time(), change)
                side = getattr(signal.direction, 'value', signal.direction)
                if side == 'BUY' and change <= -BTC_ALT_LONG_DROP_PCT or (side == 'SELL' and change >= BTC_ALT_LONG_DROP_PCT):
                    return reject('BTC_CONTEXT_CONFLICT', f'BTC {BTC_CONTEXT_HOURS}h={change:+.2f}% contradice {side}')
            except Exception as exc:
                if diag:
                    diag.record(symbol, market_type, 'BTC_CONTEXT_UNAVAILABLE', str(exc), stage='scanner', status='WARNING')
        return signal

    def _analyze_tf(self, df, label: str) -> dict:
        """
        Ejecuta análisis técnico completo sobre un DataFrame de cualquier timeframe.
        Usa el mismo TechnicalAnalyzer que el motor 15m para garantizar coherencia.

        Retorna un dict con:
          bias   — "BULLISH" | "BEARISH" | "NEUTRAL"
          score  — 0-100
          adx    — ADX calculado
          rsi    — RSI(14) del último cierre
          ema_stack  — True si EMA20>EMA50 (bull) o EMA20<EMA50 (bear)
          ema200_ok  — True si precio está del lado correcto de EMA200
          macd_ok    — True si histograma MACD concuerda con bias
          conditions — lista de condiciones detectadas
        """
        result = dict(bias='NEUTRAL', score=0.0, adx=0.0, rsi=50.0, ema_stack=False, ema200_ok=False, macd_ok=False, conditions=[])
        try:
            if df is None or len(df) < 50:
                return result
            bias, score, conds = self.engine.technical.analyze(df)
            adx = self.engine.technical.get_adx(df)
            result['bias'] = bias
            result['score'] = score
            result['adx'] = adx
            result['conditions'] = conds
            close = df['close'].astype(float)
            ema20 = close.ewm(span=20, adjust=False).mean()
            ema50 = close.ewm(span=50, adjust=False).mean()
            ema200 = close.ewm(span=200, adjust=False).mean()
            price = close.iloc[-1]
            e20, e50, e200 = (ema20.iloc[-1], ema50.iloc[-1], ema200.iloc[-1])
            delta = close.diff()
            gain = delta.clip(lower=0).rolling(14).mean()
            loss = (-delta.clip(upper=0)).rolling(14).mean()
            rsi = float((100 - 100 / (1 + gain / (loss + 1e-10))).clip(0, 100).iloc[-1])
            result['rsi'] = rsi
            ema12 = close.ewm(span=12, adjust=False).mean()
            ema26 = close.ewm(span=26, adjust=False).mean()
            macd = ema12 - ema26
            sig = macd.ewm(span=9, adjust=False).mean()
            hist = float((macd - sig).iloc[-1])
            if bias == 'BULLISH':
                result['ema_stack'] = e20 > e50
                result['ema200_ok'] = price > e200
                result['macd_ok'] = hist > 0
            elif bias == 'BEARISH':
                result['ema_stack'] = e20 < e50
                result['ema200_ok'] = price < e200
                result['macd_ok'] = hist < 0
        except Exception as e:
            logger.debug(f'_analyze_tf({label}) error: {e}')
        return result

    def _validate_all_timeframes(self, signal: TradeSignal, df_1m, df_15m, df_1h, priority=False):
        """Misma política que el motor: 5m y al menos un HTF confirma; ninguno opuesto.

        No se aplica una segunda política incompatible ni se suman probabilidades
        ficticias. La penalización por HTF neutral ya fue aplicada por el motor.
        """
        diag = getattr(self.engine, 'diagnostics', None)
        try:
            as_of = pd.Timestamp(signal.bar_close_time) if signal.bar_close_time else None
            h15 = validate_ohlcv(df_15m, '15m', now=as_of, min_bars=30)
            h1 = validate_ohlcv(df_1h, '1h', now=as_of, min_bars=30)
            snapshots = {'5m': {'bias': signal.tf_5m_bias, 'score': signal.tf_5m_score, 'adx': signal.tf_5m_adx, 'ok': True}, '15m': self.engine.technical.tf_snapshot(h15, min_bars=30), '1h': self.engine.technical.tf_snapshot(h1, min_bars=30)}
            side = getattr(signal.direction, 'value', signal.direction)
            valid, reason = validate_mtf_direction(side, snapshots, require_all=False)
            if not valid:
                raise MarketDataError(reason)
            signal.mtf_validated = signal.mtf_aligned = True
            signal.tf_15m_closed_at = h15.attrs['last_bar_close']
            signal.tf_1h_closed_at = h1.attrs['last_bar_close']
            if df_1m is not None:
                try:
                    one_minute = validate_ohlcv(df_1m, '1m', now=datetime.now(timezone.utc), min_bars=30)
                    timing = self.engine.technical.tf_snapshot(one_minute, min_bars=30)
                    signal.tf_1m_bias = timing['bias']
                    signal.tf_1m_score, signal.tf_1m_adx = (timing['score'], timing['adx'])
                except MarketDataError:
                    signal.tf_1m_bias = 'UNKNOWN'
            else:
                signal.tf_1m_bias = 'UNKNOWN'
            signal.probability_pct = min(99.0, max(0.0, float(signal.combined_score)))
            return signal
        except (MarketDataError, ValueError, TypeError) as exc:
            with self._lock:
                self._cycle_htf_rejects += 1
            if diag:
                diag.record(signal.symbol, signal.market_type, 'SCANNER_MTF', str(exc), stage='scanner')
            logger.info('[MTF-SKIP] %s: %s', signal.symbol, exc)
            return None

    def _generar_sugerencias_ciclo(self, mon, senales_ciclo: int):
        """
        Analiza los contadores del ciclo y emite sugerencias de mejora si detecta
        patrones recurrentes que el usuario debería conocer.
        Solo se emite una vez por categoría por sesión (throttle en SistemaMonitor).
        """
        try:
            total_analizados = self.stats.get('pairs_scanned', 0)
            htf = self._cycle_htf_rejects
            if htf >= 5:
                mon.mejora_detectada('Alineación Multi-Timeframe', f'En el último ciclo {htf} señales fueron descartadas por el filtro MTF (análisis 1m/15m/1h; señal base 5m). 1h NEUTRAL/opuesto y 15m NEUTRAL/opuesto se rechazan; 15m ADX <18 y EMA estructurales también pueden bloquear. El 1m solo avisa/reduce score. Mínimo MTF: 78% BTC/ETH y 70% altcoins; ADX 1h puede penalizar o rechazar según la configuración macro. Cuando los marcos no confirman, la señal se descarta para mantener coherencia estructural. Esto es normal en mercados laterales o en reversión. Consulta el estado macro en la pestaña Mercado.', 'MEDIO')
            if senales_ciclo >= 3:
                from auto_trader import AutoTrader as _AT
                spot_ok = bool(self.spot_client and self.spot_client.api_key)
                fut_ok = bool(self.futures_client and self.futures_client.api_key)
                if not spot_ok and not fut_ok:
                    mon.mejora_detectada('Credenciales API', f"Se detectaron {senales_ciclo} señales válidas en este ciclo pero ninguna se puede ejecutar porque no hay API Keys de Binance configuradas. Ve a la pestaña 'API Config' para añadirlas y empezar a operar.", 'ALTO')
            current_duration = self.stats.get('scan_duration', 0)
            if current_duration > self.scan_interval:
                phases = self.stats.get('phase_durations', {})
                slowest = max(phases.items(), key=lambda item: item[1], default=('', 0.0))
                observed = f' La fase observada de mayor duración fue {slowest[0]} ({slowest[1]:.1f}s).' if slowest[0] else ''
                mon.mejora_detectada('Optimización de Ciclo (SCAN-SLOW)', f'El escaneo tardó {current_duration:.1f}s, por encima del intervalo configurado ({self.scan_interval}s).{observed} Revisar los tiempos de fase antes de atribuir una causa.', 'ALTO')
            if self._cycle_atr_rejects >= 10:
                mon.mejora_detectada('Baja Volatilidad General', f"{self._cycle_atr_rejects} pares fueron descartados por ATR bajo (< {getattr(self.engine, 'MIN_ATR_PCT', 0.15):.2f}%). El mercado está en fase de consolidación. Las señales de alta calidad serán menos frecuentes hasta que aumente el rango de movimiento.", 'BAJO')
        except Exception as e:
            logger.debug(f'Error generando sugerencias de ciclo: {e}')

    def update_signal_execution(self, signal: TradeSignal, execution: Dict[str, Any]):
        """Actualiza la señal visible sin confundir confirmación con orden ejecutada."""
        with self._lock:
            for item in reversed(self.signals_found):
                if item.get('symbol') == signal.symbol and item.get('market_type') == signal.market_type:
                    item['execution_status'] = str(execution.get('status', 'UNKNOWN'))
                    item['execution_reason'] = str(execution.get('reason', ''))[:300]
                    item['execution_ts'] = execution.get('ts')
                    item['execution_backend'] = execution.get('backend')
                    break

    @staticmethod
    def _is_spot_short_signal(signal: TradeSignal) -> bool:
        direction = getattr(getattr(signal, 'direction', None), 'value', getattr(signal, 'direction', ''))
        return str(getattr(signal, 'market_type', '') or '').upper() == 'SPOT' and str(direction or '').upper() == 'SELL'

    def _handle_signal(self, signal: TradeSignal):
        """Notifica callbacks y registra señal (una por par por categoría) tras superar umbral de probabilidad."""
        is_priority = signal.symbol in self.PRIORITY_PAIRS
        min_prob = float(getattr(self, '_PRIO_PROB_MIN', 60.0)) if is_priority else 85.0
        if signal.probability_pct < min_prob:
            logger.info(f'🎯 {signal.symbol}: señal descartada por score de calidad insuficiente ({signal.probability_pct:.1f}% < {min_prob:.1f}%)')
            diag = getattr(self.engine, 'diagnostics', None)
            if diag:
                diag.record(signal.symbol, signal.market_type, 'SCANNER_QUALITY_SCORE', f'Score {signal.probability_pct:.1f} < {min_prob}', stage='scanner')
            return None
        if getattr(signal, 'signal_id', ''):
            with self._lock:
                if any((x.get('signal_id') == signal.signal_id for x in self.signals_found)):
                    return None
        diag = getattr(self.engine, 'diagnostics', None)
        if diag:
            diag.record(signal.symbol, signal.market_type, 'SIGNAL', 'Señal válida para panel/despacho', stage='scanner', status='SIGNAL', signal_id=signal.signal_id, analysis_mode=signal.analysis_mode, quality_score=signal.probability_pct)
        sig_dict = signal.to_dict()
        sig_dict['priority'] = is_priority
        spot_short = self._is_spot_short_signal(signal)
        sig_dict['execution_status'] = 'BLOCKED' if spot_short else 'PENDING_EXECUTION'
        sig_dict['execution_reason'] = 'SELL en SPOT no abre cortos; señal descartada antes de ejecución. Habilite FUTURES para operar a la baja.' if spot_short else 'Señal confirmada por Scanner; pendiente de AutoTrader'
        with self._lock:
            self.signals_found = [s for s in self.signals_found if not (s.get('symbol') == signal.symbol and s.get('market_type') == signal.market_type)]
            self.signals_found.append(sig_dict)
            if len(self.signals_found) > 200:
                self.signals_found = self.signals_found[-200:]
            self.stats['signals_found'] += 1
        if spot_short:
            logger.info('[SIGNAL-BLOCKED] %s SELL SPOT: sin despacho ni evicción', signal.symbol)
            self.engine.clear_signal()
            return None
        logger.info(f'🎯 SEÑAL DETECTADA: {signal.symbol} {signal.direction.value} SCORE_CALIDAD={signal.probability_pct:.1f}% combined={signal.combined_score:.1f}%')
        try:
            mon = get_monitor()
            risk = abs(signal.entry_price - signal.stop_loss)
            rr = abs(signal.tp1 - signal.entry_price) / (risk + 1e-10)
            mon.senal_generada(simbolo=signal.symbol, direccion=signal.direction.value, fuerza=signal.strength.value, rr=rr, sl=signal.stop_loss, tp=signal.take_profit, precio=signal.entry_price, combined=signal.combined_score, condiciones=signal.conditions)
        except Exception as e:
            logger.debug(f'Monitor senal_generada error: {e}')
        callbacks = tuple(self.signal_callbacks)
        logger.info('[SIGNAL-DISPATCH] %s %s; callbacks=%d', signal.symbol, signal.direction.value, len(callbacks))
        for cb in callbacks:
            try:
                cb(signal)
            except Exception as e:
                logger.error(f'Callback error: {e}')
        self.engine.clear_signal()

    def scan_once(self, force=False) -> List[Dict]:
        """Escaneo manual también funciona estando el scanner detenido.

        `force` solo reevalúa velas; no omite controles de riesgo ni fuerza órdenes.
        """
        previous = list(self.signals_found)
        self._manual_scan = True
        try:
            if force:
                with self._lock:
                    self._evaluated_bars = {}
            self._run_full_scan()
            return [x for x in self.signals_found if x not in previous]
        finally:
            self._manual_scan = False

    def get_top_movers(self, market_type: str='FUTURES', limit: int=10) -> List[Dict]:
        """Top movers en 24h (cacheados 60s para no saturar Binance)."""
        key = market_type
        cached = self._movers_cache.get(key)
        if cached and time.time() - cached['ts'] < self._MOVERS_TTL:
            return cached['data'][:limit]
        client = self.futures_client if market_type == 'FUTURES' else self.spot_client
        if not client:
            return []
        pairs = self.futures_pairs if market_type == 'FUTURES' else self.spot_pairs
        movers = []
        for symbol in pairs[:20]:
            try:
                ticker = client.get_24h_ticker(symbol)
                if ticker:
                    movers.append({'symbol': symbol, 'price': float(ticker.get('lastPrice', 0)), 'change_pct': float(ticker.get('priceChangePercent', 0)), 'volume': float(ticker.get('quoteVolume', 0))})
                time.sleep(0.1)
            except Exception:
                pass
        movers.sort(key=lambda x: abs(x['change_pct']), reverse=True)
        if movers:
            self._movers_cache[key] = {'ts': time.time(), 'data': movers}
        return movers[:limit]

    def get_prices(self, market_type: str='FUTURES') -> Dict[str, float]:
        """Precios actuales de los pares escaneados (cacheados 30s para no saturar Binance)."""
        key = market_type
        cached = self._prices_cache.get(key)
        if cached and time.time() - cached['ts'] < self._PRICES_TTL:
            return cached['data']
        client = self.futures_client if market_type == 'FUTURES' else self.spot_client
        if not client:
            return {}
        pairs = self.futures_pairs if market_type == 'FUTURES' else self.spot_pairs
        prices = {}
        for symbol in pairs[:15]:
            try:
                price = client.get_price(symbol)
                if price:
                    prices[symbol] = price
                time.sleep(0.1)
            except Exception:
                pass
        if prices:
            self._prices_cache[key] = {'ts': time.time(), 'data': prices}
        return prices

    def get_stats(self) -> Dict:
        with self._lock:
            d = dict(self.stats)
        d['futures_geo_blocked'] = self.futures_geo_blocked
        return d

    def clear_signals_for_trade(self, symbol: str, market_type: Optional[str]=None) -> int:
        """Retira de la UI las señales del símbolo cuando el trade ya terminó."""
        symbol = str(symbol or '').upper()
        market_type = str(market_type or '').upper()
        with self._lock:
            before = len(self.signals_found)
            self.signals_found = [item for item in self.signals_found if not (str(item.get('symbol', '')).upper() == symbol and (not market_type or str(item.get('market_type', '')).upper() == market_type))]
        try:
            self.engine.clear_signal()
        except Exception:
            pass
        return before - len(self.signals_found)

    def get_recent_signals(self, limit: int=20) -> List[Dict]:
        with self._lock:
            return list(reversed(self.signals_found[-limit:]))

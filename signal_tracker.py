"""
SignalTracker v38 — Seguimiento activo del ciclo de vida de las señales.

Institucionaliza el seguimiento señal → ejecución → objetivo/pérdida:

1. TRACKING DE SEÑALES EJECUTADAS (integrado con AutoTrader):
   estado PENDING → ACTIVE → TP1 → TP2 → TP3 | SL | TRAILING | BE | MANUAL,
   con MFE/MAE (excursión máxima favorable/adversa), R-múltiplo alcanzado,
   tiempo en trade y causa de cierre.

2. SHADOW TRACKING (señales NO ejecutadas):
   las señales generadas por el motor que no llegaron a ejecutarse se
   siguen en sombra hasta SHADOW_HORIZON_BARS velas para registrar si
   habrían tocado TP1 o SL primero. Esto mide el edge real del generador
   de señales (calidad predictiva) y el coste de oportunidad de los filtros
   — métrica estándar institucional para auditar un pipeline de alpha.

3. PERSISTENCIA JSONL append-only en Datos/signal_tracking.jsonl
   (auditoría inmutable) + agregados en memoria para el dashboard.

APIs principales:
    register_signal(signal_dict)            # alta (ejecutada o sombra)
    update_price(symbol, market_type, price, ts=None)
    mark_partial(symbol, market_type, level)   # "TP1" | "TP2"
    close(symbol, market_type, reason, exit_price, pnl_usdt=0.0, pnl_pct=0.0)
    expire_shadow(...)                      # limpieza periódica
    get_active() / get_stats() / get_history(limit)

Thread-safe. No llama al exchange ni ejecuta órdenes.
"""
from __future__ import annotations
import json
import logging
import os
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Deque, Dict, List, Optional
logger = logging.getLogger('SignalTracker')
_DATA_DIR = os.environ.get('CRYPTO_BOT_DATA_DIR') or os.path.join(os.path.dirname(os.path.abspath(__file__)), 'Datos')
TRACKING_FILE = os.path.join(_DATA_DIR, 'signal_tracking.jsonl')
_MAX_EVENTS_MEMORY = max(200, int(os.getenv('TRACKER_MAX_EVENTS', '2000')))
_SHADOW_TTL_SEC = max(900.0, float(os.getenv('TRACKER_SHADOW_TTL_SEC', '21600')))
_SHADOW_MAX = max(50, int(os.getenv('TRACKER_SHADOW_MAX', '400')))
TERMINAL_STATES = {'TP3', 'SL', 'TRAILING', 'BE', 'MANUAL', 'EXPIRED', 'CANCELLED', 'EVICTED'}

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

class TrackedSignal:
    """Estado mutable de una señal seguida (ejecutada o en sombra)."""
    __slots__ = ('trading_mode', 'backend', 'analysis_mode', 'signal_id', 'symbol', 'market_type', 'direction', 'entry_price', 'stop_loss', 'tp1', 'tp2', 'tp3', 'combined_score', 'neural_conf', 'technical_score', 'execution_mode', 'shadow', 'state', 'created_at', 'created_ts', 'executed_at', 'closed_at', 'close_reason', 'exit_price', 'pnl_usdt', 'pnl_pct', 'mfe_pct', 'mae_pct', '_closed_ts', 'max_r', 'min_r', 'tp1_hit', 'tp2_hit', 'last_price', 'last_update_ts', 'updates', 'agent_approved')

    def __init__(self, data: Dict[str, Any], shadow: bool):
        self.trading_mode = str(data.get('trading_mode', os.getenv('CRYPTO_BOT_TRADING_MODE', 'DEMO')))
        self.backend = str(data.get('backend', os.getenv('CRYPTO_BOT_EXECUTION_BACKEND', 'EXCHANGE')))
        self.analysis_mode = str(data.get('analysis_mode', 'UNKNOWN'))
        self.signal_id = str(data.get('signal_id') or data.get('id') or '')
        self.symbol = str(data.get('symbol', '')).upper()
        self.market_type = str(data.get('market_type', 'FUTURES')).upper()
        self.direction = str(data.get('direction', '')).upper()
        self.entry_price = float(data.get('entry_price') or 0.0)
        self.stop_loss = float(data.get('stop_loss') or 0.0)
        self.tp1 = float(data.get('tp1') or 0.0)
        self.tp2 = float(data.get('tp2') or 0.0)
        self.tp3 = float(data.get('take_profit') or data.get('tp3') or 0.0)
        self.combined_score = float(data.get('combined_score') or 0.0)
        self.neural_conf = float(data.get('neural_confidence') or 0.0)
        self.technical_score = float(data.get('technical_confidence') or data.get('technical_score') or 0.0)
        self.execution_mode = str(data.get('execution_mode', '') or '')
        self.agent_approved = data.get('agent_approved')
        self.shadow = bool(shadow)
        self.state = 'SHADOW' if shadow else 'ACTIVE'
        self.created_at = _now_iso()
        self.created_ts = time.time()
        self.executed_at = None if shadow else self.created_at
        self.closed_at = None
        self.close_reason = ''
        self.exit_price = 0.0
        self.pnl_usdt = 0.0
        self.pnl_pct = 0.0
        self.mfe_pct = 0.0
        self.mae_pct = 0.0
        self.max_r = 0.0
        self.min_r = 0.0
        self.tp1_hit = False
        self.tp2_hit = False
        self._closed_ts = 0.0
        self.last_price = self.entry_price
        self.last_update_ts = self.created_ts
        self.updates = 0

    @property
    def key(self) -> str:
        return f'{self.market_type}:{self.symbol}'

    @property
    def is_buy(self) -> bool:
        return self.direction in ('BUY', 'LONG', 'BULLISH')

    @property
    def sl_dist(self) -> float:
        return abs(self.entry_price - self.stop_loss)

    def _excursion(self, price: float) -> float:
        """Excursión firmada en % a favor de la dirección."""
        if self.entry_price <= 0:
            return 0.0
        raw = (price - self.entry_price) / self.entry_price
        return raw * 100.0 if self.is_buy else -raw * 100.0

    def update_price(self, price: float, ts: Optional[float]=None) -> Optional[str]:
        """Actualiza MFE/MAE y evalúa barreras TP/SL en modo sombra.

        Devuelve el evento disparado ("TP1", "TP2", "TP3", "SL") o None.
        En señales ejecutadas las barreras las gestiona el AutoTrader; aquí
        solo se registran MFE/MAE/R para auditoría.
        """
        if self.state in TERMINAL_STATES or price <= 0:
            return None
        self.last_price = float(price)
        self.last_update_ts = float(ts or time.time())
        self.updates += 1
        exc = self._excursion(price)
        if exc > self.mfe_pct:
            self.mfe_pct = round(exc, 4)
        if exc < self.mae_pct:
            self.mae_pct = round(exc, 4)
        if self.sl_dist > 0:
            r = exc / 100.0 * self.entry_price / self.sl_dist
            if r > self.max_r:
                self.max_r = round(r, 4)
            if r < self.min_r:
                self.min_r = round(r, 4)
        if not self.shadow:
            return None
        event: Optional[str] = None
        if self.is_buy:
            if self.stop_loss > 0 and price <= self.stop_loss:
                event = 'SL'
            elif self.tp3 > 0 and self.tp2_hit and (price >= self.tp3):
                event = 'TP3'
            elif self.tp2 > 0 and self.tp1_hit and (not self.tp2_hit) and (price >= self.tp2):
                event = 'TP2'
            elif self.tp1 > 0 and (not self.tp1_hit) and (price >= self.tp1):
                event = 'TP1'
        elif self.stop_loss > 0 and price >= self.stop_loss:
            event = 'SL'
        elif self.tp3 > 0 and self.tp2_hit and (price <= self.tp3):
            event = 'TP3'
        elif self.tp2 > 0 and self.tp1_hit and (not self.tp2_hit) and (price <= self.tp2):
            event = 'TP2'
        elif self.tp1 > 0 and (not self.tp1_hit) and (price <= self.tp1):
            event = 'TP1'
        if event == 'TP1':
            self.tp1_hit = True
            self.state = 'TP1'
        elif event == 'TP2':
            self.tp2_hit = True
            self.state = 'TP2'
        elif event in ('TP3', 'SL'):
            self.exit_price = float(price)
            self.pnl_pct = round(self._excursion(price), 4)
            self.close(event, price)
        return event

    def mark_partial(self, level: str) -> None:
        level = str(level or '').upper()
        if level == 'TP1' and (not self.tp1_hit):
            self.tp1_hit = True
            if self.state == 'ACTIVE':
                self.state = 'TP1'
        elif level == 'TP2' and (not self.tp2_hit):
            self.tp2_hit = True
            if self.state in ('ACTIVE', 'TP1'):
                self.state = 'TP2'

    def close(self, reason: str, exit_price: float, pnl_usdt: float=0.0, pnl_pct: Optional[float]=None) -> None:
        if self.state in TERMINAL_STATES:
            return
        reason = str(reason or '').upper()
        mapping = {'CLOSED_TP3': 'TP3', 'CLOSED_TP2': 'TP2', 'CLOSED_TP1': 'TP1', 'CLOSED_SL': 'SL', 'CLOSED_TRAILING': 'TRAILING', 'CLOSED_BREAK_EVEN': 'BE', 'CLOSED_EVICTION': 'EVICTED', 'CLOSED_RECONCILED': 'MANUAL', 'CLOSED_LIMIT_ENFORCED': 'MANUAL', 'CLOSED_STALE_IMPORT': 'CANCELLED'}
        state = mapping.get(reason)
        if state is None:
            state = 'TP3' if 'TP3' in reason else 'TRAILING' if 'TRAILING' in reason else 'SL' if 'SL' in reason or 'STOP' in reason else 'MANUAL'
        self.state = state
        self.close_reason = reason or state
        self.closed_at = _now_iso()
        self._closed_ts = time.time()
        self.exit_price = float(exit_price or 0.0)
        self.pnl_usdt = float(pnl_usdt or 0.0)
        self.pnl_pct = round(float(pnl_pct), 4) if pnl_pct is not None else round(self._excursion(self.exit_price), 4) if self.exit_price > 0 else 0.0

    def to_dict(self) -> Dict[str, Any]:
        return {'signal_id': self.signal_id, 'trading_mode': self.trading_mode, 'backend': self.backend, 'analysis_mode': self.analysis_mode, 'symbol': self.symbol, 'market_type': self.market_type, 'direction': self.direction, 'state': self.state, 'shadow': self.shadow, 'entry_price': self.entry_price, 'stop_loss': self.stop_loss, 'tp1': self.tp1, 'tp2': self.tp2, 'tp3': self.tp3, 'combined_score': self.combined_score, 'neural_confidence': self.neural_conf, 'technical_score': self.technical_score, 'execution_mode': self.execution_mode, 'agent_approved': self.agent_approved, 'created_at': self.created_at, 'executed_at': self.executed_at, 'closed_at': self.closed_at, 'close_reason': self.close_reason, 'exit_price': self.exit_price, 'pnl_usdt': self.pnl_usdt, 'pnl_pct': self.pnl_pct, 'mfe_pct': self.mfe_pct, 'mae_pct': self.mae_pct, 'max_r': self.max_r, 'min_r': self.min_r, 'tp1_hit': self.tp1_hit, 'tp2_hit': self.tp2_hit, 'last_price': self.last_price, 'updates': self.updates, 'duration_sec': round((self._closed_ts if self._closed_ts else self.last_update_ts) - self.created_ts, 1)}

class SignalTracker:
    """Registro central de señales con auditoría JSONL append-only."""

    def __init__(self, tracking_file: str=TRACKING_FILE):
        self.tracking_file = tracking_file
        self._lock = threading.RLock()
        self._active: Dict[str, TrackedSignal] = {}
        self._shadow: Dict[str, TrackedSignal] = {}
        self._history: Deque[Dict[str, Any]] = deque(maxlen=_MAX_EVENTS_MEMORY)
        self._stats = {'registered': 0, 'executed': 0, 'shadow': 0, 'closed_win': 0, 'closed_loss': 0, 'closed_flat': 0, 'shadow_tp_first': 0, 'shadow_sl_first': 0, 'shadow_expired': 0}

    def _append_event(self, event: str, payload: Dict[str, Any]) -> None:
        record = {'ts': _now_iso(), 'event': event, **payload}
        try:
            os.makedirs(os.path.dirname(self.tracking_file), exist_ok=True)
            with open(self.tracking_file, 'a', encoding='utf-8') as f:
                f.write(json.dumps(record, ensure_ascii=False) + '\n')
        except Exception as exc:
            logger.warning('[TRACKER] No se pudo persistir evento %s: %s', event, exc)

    def register_signal(self, signal: Dict[str, Any], executed: bool=True) -> TrackedSignal:
        """Alta de señal. `executed=False` la registra en modo sombra."""
        with self._lock:
            ts_obj = TrackedSignal(signal, shadow=not executed)
            store = self._active if executed else self._shadow
            key = ts_obj.key
            if key in store and store[key].state not in TERMINAL_STATES:
                return store[key]
            if not executed and len(self._shadow) >= _SHADOW_MAX:
                oldest_key = min(self._shadow, key=lambda k: self._shadow[k].created_ts)
                self._expire_shadow_locked(oldest_key)
            store[key] = ts_obj
            self._stats['registered'] += 1
            self._stats['executed' if executed else 'shadow'] += 1
            self._append_event('REGISTER_SHADOW' if not executed else 'REGISTER', {'symbol': ts_obj.symbol, 'market_type': ts_obj.market_type, 'backend': ts_obj.backend, 'trading_mode': ts_obj.trading_mode, 'analysis_mode': ts_obj.analysis_mode, 'direction': ts_obj.direction, 'entry_price': ts_obj.entry_price, 'stop_loss': ts_obj.stop_loss, 'tp1': ts_obj.tp1, 'tp2': ts_obj.tp2, 'tp3': ts_obj.tp3, 'combined_score': ts_obj.combined_score, 'neural_confidence': ts_obj.neural_conf})
            return ts_obj

    def update_price(self, symbol: str, market_type: str, price: float, ts: Optional[float]=None) -> Optional[str]:
        """Actualización de precio para una señal activa o en sombra."""
        if price is None or price <= 0:
            return None
        key = f"{str(market_type or 'FUTURES').upper()}:{str(symbol).upper()}"
        with self._lock:
            sig = self._active.get(key) or self._shadow.get(key)
            if sig is None or sig.state in TERMINAL_STATES:
                return None
            event = sig.update_price(float(price), ts)
            if event:
                self._append_event('BARRIER', {'symbol': sig.symbol, 'market_type': sig.market_type, 'barrier': event, 'price': float(price), 'mfe_pct': sig.mfe_pct, 'mae_pct': sig.mae_pct, 'shadow': sig.shadow})
                if sig.shadow and sig.state in TERMINAL_STATES:
                    self._finalize_shadow_locked(key, sig)
            return event

    def mark_partial(self, symbol: str, market_type: str, level: str) -> None:
        key = f"{str(market_type or 'FUTURES').upper()}:{str(symbol).upper()}"
        with self._lock:
            sig = self._active.get(key)
            if sig and sig.state not in TERMINAL_STATES:
                sig.mark_partial(level)
                self._append_event('PARTIAL', {'symbol': sig.symbol, 'market_type': sig.market_type, 'level': level})

    def close(self, symbol: str, market_type: str, reason: str, exit_price: float, pnl_usdt: float=0.0, pnl_pct: Optional[float]=None) -> Optional[Dict[str, Any]]:
        """Cierre definitivo (ejecutada). Devuelve el snapshot cerrado."""
        key = f"{str(market_type or 'FUTURES').upper()}:{str(symbol).upper()}"
        with self._lock:
            sig = self._active.pop(key, None)
            if sig is None:
                return None
            sig.close(reason, exit_price, pnl_usdt, pnl_pct)
            snapshot = sig.to_dict()
            self._history.append(snapshot)
            if sig.pnl_pct > 0:
                self._stats['closed_win'] += 1
            elif sig.pnl_pct < 0:
                self._stats['closed_loss'] += 1
            else:
                self._stats['closed_flat'] += 1
            self._append_event('CLOSE', snapshot)
            return snapshot

    def cancel(self, symbol: str, market_type: str, reason: str='CANCELLED') -> None:
        """Marca una señal (activa o sombra) como cancelada/expirada."""
        key = f"{str(market_type or 'FUTURES').upper()}:{str(symbol).upper()}"
        with self._lock:
            for store in (self._active, self._shadow):
                sig = store.pop(key, None)
                if sig is not None:
                    sig.close(reason, sig.last_price)
                    snap = sig.to_dict()
                    self._history.append(snap)
                    self._append_event('CANCEL', snap)
                    if sig.shadow:
                        self._stats['shadow_expired'] += 1
                    return

    def _finalize_shadow_locked(self, key: str, sig: TrackedSignal) -> None:
        self._shadow.pop(key, None)
        snapshot = sig.to_dict()
        self._history.append(snapshot)
        if sig.state == 'SL':
            self._stats['shadow_sl_first'] += 1
        else:
            self._stats['shadow_tp_first'] += 1
        self._append_event('SHADOW_CLOSE', snapshot)

    def _expire_shadow_locked(self, key: str) -> None:
        sig = self._shadow.pop(key, None)
        if sig is None:
            return
        sig.close('EXPIRED', sig.last_price)
        snap = sig.to_dict()
        self._history.append(snap)
        self._stats['shadow_expired'] += 1
        self._append_event('SHADOW_EXPIRED', snap)

    def expire_shadows(self, ttl_sec: float=_SHADOW_TTL_SEC) -> int:
        """Expira sombras que superan el TTL sin tocar TP ni SL."""
        now = time.time()
        expired: List[str] = []
        with self._lock:
            for key, sig in list(self._shadow.items()):
                if now - sig.created_ts >= ttl_sec:
                    expired.append(key)
            for key in expired:
                self._expire_shadow_locked(key)
        return len(expired)

    def get_active(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [s.to_dict() for s in self._active.values()]

    def get_shadow(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [s.to_dict() for s in self._shadow.values()]

    def get_history(self, limit: int=100) -> List[Dict[str, Any]]:
        with self._lock:
            items = list(self._history)
        return items[-max(1, int(limit)):]

    def get_stats(self) -> Dict[str, Any]:
        with self._lock:
            stats = dict(self._stats)
            stats['scope'] = 'CURRENT_PROCESS'
            stats['journal'] = self.tracking_file
            stats['active_count'] = len(self._active)
            stats['shadow_count'] = len(self._shadow)
            closed = stats['closed_win'] + stats['closed_loss']
            stats['win_rate'] = round(stats['closed_win'] / closed, 4) if closed else None
            shadow_done = stats['shadow_tp_first'] + stats['shadow_sl_first']
            stats['shadow_tp_first_rate'] = round(stats['shadow_tp_first'] / shadow_done, 4) if shadow_done else None
            hist = list(self._history)
            mfes = [h['mfe_pct'] for h in hist if not h.get('shadow')]
            maes = [h['mae_pct'] for h in hist if not h.get('shadow')]
            stats['avg_mfe_pct'] = round(sum(mfes) / len(mfes), 4) if mfes else None
            stats['avg_mae_pct'] = round(sum(maes) / len(maes), 4) if maes else None
            return stats
_trackers = {}
_tracker_lock = threading.Lock()

def get_tracker(mode=None, backend=None):
    mode = str(mode or os.getenv('CRYPTO_BOT_TRADING_MODE', 'DEMO')).upper()
    backend = str(backend or os.getenv('CRYPTO_BOT_EXECUTION_BACKEND', 'EXCHANGE')).upper()
    if mode not in {'DEMO','REAL'} or backend!='EXCHANGE':raise ValueError('Solo namespaces Binance DEMO/REAL')
    namespace=mode.lower()
    folder = os.getenv('CRYPTO_BOT_DATA_DIR', os.path.dirname(TRACKING_FILE))
    path = os.path.join(folder, f'signal_tracking_{namespace}.jsonl')
    with _tracker_lock:
        if path not in _trackers:
            _trackers[path] = SignalTracker(path)
        return _trackers[path]

"""Contadores estructurados, acotados y concurrentes de TODO el embudo de señal."""
from __future__ import annotations
from collections import Counter, OrderedDict, deque
from datetime import datetime, timezone
import threading
import time

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()

class SignalDiagnostics:

    def __init__(self, max_symbols: int=2000, max_events: int=250):
        self._lock = threading.RLock()
        self._started = time.time()
        self._counts = Counter()
        self._cycle = Counter()
        self._last = OrderedDict()
        self._events = deque(maxlen=max_events)
        self._max_symbols = max_symbols
        self._last_signal_ts = None
        self._last_cycle = None

    def begin_cycle(self):
        with self._lock:
            self._cycle.clear()
            self._last_cycle = utc_now()

    def record(self, symbol: str, market_type: str, code: str, reason: str, *, stage: str='engine', status: str='REJECTED', **metrics):
        row = {'ts': utc_now(), 'symbol': str(symbol), 'market_type': str(market_type), 'stage': stage, 'status': status, 'code': code, 'reason': str(reason)[:600], 'metrics': metrics}
        with self._lock:
            self._counts[code] += 1
            self._cycle[code] += 1
            key = f'{market_type}:{symbol}'
            self._last.pop(key, None)
            self._last[key] = row
            while len(self._last) > self._max_symbols:
                self._last.popitem(last=False)
            self._events.append(row)
            if status == 'SIGNAL':
                self._last_signal_ts = time.time()
        return row

    def snapshot(self, limit: int=100):
        with self._lock:
            return {'started_at': datetime.fromtimestamp(self._started, timezone.utc).isoformat(), 'last_cycle_at': self._last_cycle, 'last_signal_at': datetime.fromtimestamp(self._last_signal_ts, timezone.utc).isoformat() if self._last_signal_ts else None, 'seconds_without_signal': round(time.time() - (self._last_signal_ts or self._started), 1), 'counts': dict(self._counts), 'cycle_counts': dict(self._cycle), 'top_rejections': [{'code': k, 'count': v} for k, v in self._counts.most_common(20) if k not in {'SIGNAL', 'DUPLICATE_BAR', 'SIGNAL_DISPATCHED'}], 'last_by_symbol': list(self._last.values())[-max(1, min(limit, self._max_symbols)):], 'recent_events': list(self._events)[-max(1, min(limit, len(self._events) or 1)):]}

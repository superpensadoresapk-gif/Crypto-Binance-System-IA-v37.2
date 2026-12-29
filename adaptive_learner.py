"""Memoria adaptativa de resultados y fallos recientes.

El módulo no llama al exchange ni ejecuta órdenes. Mantiene la blacklist
operativa existente y añade una ventana móvil simétrica de resultados para
modular la admisión de señales sin reglas asimétricas que puedan bloquear
permanentemente el sistema.
"""
from __future__ import annotations
import json
import math
from persistence import atomic_json_write
import logging
import os
import threading
import time
from collections import deque
from pathlib import Path
from typing import Any, Dict, Optional
logger = logging.getLogger('AdaptiveLearner')
_DEFAULT_STORE = Path(os.getenv('ADAPTIVE_LEARNER_FILE', str(Path(os.getenv('CRYPTO_BOT_DATA_DIR', Path(__file__).resolve().parent / 'Datos')) / 'adaptive_learner.json')))
_DEFAULT_COOLDOWN_MIN = max(1, int(os.getenv('ADAPTIVE_BLACKLIST_MINUTES', '30')))
_MAX_ENTRIES = max(10, int(os.getenv('ADAPTIVE_MAX_ENTRIES', '500')))
_WINDOW_SIZE = max(10, int(os.getenv('ADAPTIVE_WINDOW_SIZE', '40')))

class AdaptiveLearner:
    """Blacklist temporal + calibración móvil y simétrica por símbolo."""

    def __init__(self, store_path: Path | str=_DEFAULT_STORE, default_cooldown_minutes: int=_DEFAULT_COOLDOWN_MIN) -> None:
        self.store_path = Path(store_path)
        self.default_cooldown_minutes = max(1, int(default_cooldown_minutes))
        self._lock = threading.RLock()
        self._entries: Dict[str, Dict[str, Any]] = {}
        self._outcomes: Dict[str, deque] = {}
        self._outcome_ids = {}
        self.storage_error = ''
        self._load()

    @staticmethod
    def _key(symbol: str, market_type: Optional[str]=None) -> str:
        return f"{str(market_type or 'ALL').strip().upper()}:{str(symbol or '').strip().upper()}"

    def _load(self) -> None:
        with self._lock:
            try:
                if self.store_path.exists():
                    raw = json.loads(self.store_path.read_text(encoding='utf-8'))
                    if isinstance(raw, dict) and 'entries' in raw:
                        self._entries = raw.get('entries', {}) if isinstance(raw.get('entries'), dict) else {}
                        outcomes = raw.get('outcomes', {})
                        self._outcome_ids = raw.get('outcome_ids', {})
                    else:
                        self._entries = raw if isinstance(raw, dict) else {}
                        outcomes = {}
                    for key, values in outcomes.items() if isinstance(outcomes, dict) else []:
                        if isinstance(values, list):
                            self._outcomes[key] = deque(values[-_WINDOW_SIZE:], maxlen=_WINDOW_SIZE)
            except Exception as exc:
                logger.warning('[LEARNER] No se pudo cargar memoria: %s', exc)
                self.storage_error = f'Memoria adaptativa no verificable: {exc}'
                self._entries, self._outcomes = ({}, {})
            self._purge_locked(save=False)

    def _persist_locked(self):
        payload = {'entries': self._entries, 'outcomes': {k: list(v) for k, v in self._outcomes.items()}, 'outcome_ids': self._outcome_ids}
        atomic_json_write(str(self.store_path), payload)

    def _purge_locked(self, save: bool=True) -> None:
        now = time.time()
        before = len(self._entries)
        self._entries = {k: v for k, v in self._entries.items() if float(v.get('blacklisted_until', 0) or 0) > now}
        if len(self._entries) > _MAX_ENTRIES:
            ordered = sorted(self._entries.items(), key=lambda item: float(item[1].get('last_failure_at', 0) or 0), reverse=True)
            self._entries = dict(ordered[:_MAX_ENTRIES])
        if save and len(self._entries) != before:
            self._persist_locked()

    def record_outcome(self, symbol: str, pnl_usdt: float, market_type: Optional[str]=None, *, event_id=None) -> Dict[str, Any]:
        """Registra resultado en una ventana móvil; wins/losses se ponderan igual."""
        if not math.isfinite(float(pnl_usdt)):
            raise ValueError('Outcome no finito')
        key = self._key(symbol, market_type)
        with self._lock:
            if event_id and event_id in self._outcome_ids:
                return {'duplicate': True}
            if event_id:
                self._outcome_ids[event_id] = float(pnl_usdt)
            window = self._outcomes.setdefault(key, deque(maxlen=_WINDOW_SIZE))
            window.append(1 if float(pnl_usdt or 0.0) > 0 else -1 if float(pnl_usdt or 0.0) < 0 else 0)
            values = list(window)
            wins = sum((v > 0 for v in values))
            losses = sum((v < 0 for v in values))
            total = wins + losses
            stats = {'symbol': str(symbol).upper(), 'market_type': str(market_type or 'ALL').upper(), 'samples': len(values), 'wins': wins, 'losses': losses, 'win_rate': round(wins / total, 4) if total else 0.5, 'bias': round(sum(values) / total, 4) if total else 0.0}
            self._persist_locked()
            return stats

    def admission_score(self, symbol: str, market_type: Optional[str]=None) -> float:
        """Devuelve factor 0.75–1.0; nunca bloquea por sí solo ni favorece sesgos."""
        key = self._key(symbol, market_type)
        with self._lock:
            values = list(self._outcomes.get(key, ()))
        if len(values) < 10:
            return 1.0
        rate = sum((v > 0 for v in values)) / max(1, sum((v != 0 for v in values)))
        return round(max(0.75, min(1.0, 0.85 + (rate - 0.5) * 0.3)), 4)

    def record_failure(self, symbol: str, reason: str, market_type: Optional[str]=None, cooldown_minutes: Optional[int]=None) -> Dict[str, Any]:
        key = self._key(symbol, market_type)
        now = time.time()
        cooldown = max(1, int(cooldown_minutes or self.default_cooldown_minutes))
        with self._lock:
            self._purge_locked(save=False)
            previous = self._entries.get(key, {})
            entry = {'symbol': str(symbol or '').upper(), 'market_type': str(market_type or 'ALL').upper(), 'reason': str(reason or 'unspecified')[:240], 'failure_count': int(previous.get('failure_count', 0) or 0) + 1, 'last_failure_at': now, 'blacklisted_until': now + cooldown * 60}
            self._entries[key] = entry
            self._persist_locked()
            logger.warning('[LEARNER] Added %s to blacklist for %d min: %s', key, cooldown, entry['reason'])
            return dict(entry)

    def is_blacklisted(self, symbol: str, market_type: Optional[str]=None) -> bool:
        with self._lock:
            if self.storage_error:
                return True
            self._purge_locked()
            now = time.time()
            return any((self._entries.get(key, {}).get('blacklisted_until', 0) > now for key in (self._key(symbol, market_type), self._key(symbol, 'ALL'))))

    def get_blacklist(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            self._purge_locked()
            return {key: dict(value) for key, value in self._entries.items()}

    def clear(self, symbol: Optional[str]=None, market_type: Optional[str]=None) -> None:
        with self._lock:
            if symbol:
                self._entries.pop(self._key(symbol, market_type), None)
            else:
                self._entries.clear()
            self._persist_locked()
_learners = {}
_default_lock = threading.Lock()

def get_learner(mode=None, backend=None):
    mode = str(mode or os.getenv('CRYPTO_BOT_TRADING_MODE', 'DEMO')).upper()
    backend = str(backend or os.getenv('CRYPTO_BOT_EXECUTION_BACKEND', 'EXCHANGE')).upper()
    if mode not in {'DEMO','REAL'} or backend!='EXCHANGE':raise ValueError('Solo namespaces Binance DEMO/REAL')
    namespace=mode.lower()
    folder = Path(os.getenv('CRYPTO_BOT_DATA_DIR', Path(__file__).resolve().parent / 'Datos')).resolve()
    path = Path(os.getenv('ADAPTIVE_LEARNER_FILE', str(folder / f'adaptive_learner_{namespace}.json')))
    with _default_lock:
        if str(path) not in _learners:
            _learners[str(path)] = AdaptiveLearner(path)
        return _learners[str(path)]

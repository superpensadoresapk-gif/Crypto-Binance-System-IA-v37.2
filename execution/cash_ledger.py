"""Cashflows idempotentes en UN archivo atómico; snapshots de cuenta son derivados."""
from __future__ import annotations
import json
import math
import os
import threading
from persistence import atomic_json_write

class CashLedger:

    def __init__(self, path, initial_balance):
        self.path = path
        self._lock = threading.RLock()
        if os.path.exists(path):
            with open(path, encoding='utf-8') as stream:
                self.state = json.load(stream)
        else:
            self.state = {'version': 1, 'balance': float(initial_balance), 'events': {}}
        if self.state.get('version') != 1 or not math.isfinite(float(self.state['balance'])):
            raise ValueError('Cash ledger inválido; no se reinicia automáticamente')

    @property
    def balance(self):
        with self._lock:
            return float(self.state['balance'])

    def apply(self, delta, event_id):
        delta = float(delta)
        if not math.isfinite(delta) or not event_id:
            raise ValueError('Cashflow inválido')
        with self._lock:
            if event_id in self.state['events']:
                if abs(float(self.state['events'][event_id]) - delta) > 1e-08:
                    raise ValueError('Mismo event_id con distinto importe; requiere reconciliación')
                return False
            new = {**self.state, 'events': dict(self.state['events']), 'balance': self.balance + delta}
            new['events'][event_id] = delta
            atomic_json_write(self.path, new)
            self.state = new
            return True

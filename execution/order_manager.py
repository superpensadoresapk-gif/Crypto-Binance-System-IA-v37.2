"""
execution/order_manager.py
──────────────────────────
Gestor asíncrono de órdenes abiertas en Binance.

Dos tareas que corren en background (threading):

  1. Cancelación de Huérfanas
     Cada `orphan_interval` segundos revisa get_open_orders().
     Si una orden LIMIT no fue ejecutada y el precio actual se aleja
     más de `orphan_drift_pct` % del precio de la orden → la cancela.

  2. Gestión Dinámica de Breakeven
     Cada `breakeven_interval` segundos revisa posiciones abiertas.
     Si la ganancia alcanza R:R ≥ `rr_breakeven` (default 1.5) → mueve
     el Stop Loss al precio de entrada (breakeven).

Uso:
    from execution.order_manager import OrderManager

    mgr = OrderManager(spot_client, futures_client)
    mgr.start()
    # …
    mgr.stop()
"""
from __future__ import annotations
import logging
import json
import os
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional, Any
from utils.binance_precision import PrecisionFormatter
logger = logging.getLogger('OrderManager')

class OrderManager:
    """
    Args:
        spot_client:       BinanceClient para SPOT.
        futures_client:    BinanceClient para FUTURES.
        orphan_drift_pct:  % de alejamiento máximo antes de cancelar una orden límite huérfana.
                           Default 1.5 (%).
        orphan_interval:   Segundos entre cada revisión de huérfanas. Default 30.
        rr_breakeven:      R:R mínimo para mover SL a breakeven. Default 1.5.
        breakeven_interval:Segundos entre cada revisión de breakeven. Default 15.
    """

    def __init__(self, spot_client, futures_client, *, orphan_drift_pct: float=1.5, orphan_interval: float=30.0, rr_breakeven: float=1.5, breakeven_interval: float=15.0, breakeven_buffer_spot_pct: float=0.0025, breakeven_buffer_futures_pct: float=0.0012, reconciliation_path: Optional[str]=None):
        self._spot = spot_client
        self._futures = futures_client
        self._fmt_spot = PrecisionFormatter(spot_client)
        self._fmt_futures = PrecisionFormatter(futures_client)
        self._orphan_drift = orphan_drift_pct / 100.0
        self._orphan_interval = orphan_interval
        self._rr_breakeven = rr_breakeven
        self._be_interval = breakeven_interval
        self._be_buffer_spot = max(0.0, float(breakeven_buffer_spot_pct))
        self._be_buffer_futures = max(0.0, float(breakeven_buffer_futures_pct))
        self._stop_event = threading.Event()
        self._threads: List[threading.Thread] = []
        self.sl_registry: Dict[int, Dict[str, Any]] = {}
        self._reg_lock = threading.Lock()
        default_state_path = Path(os.environ.get('CRYPTO_BOT_DATA_DIR') or Path(__file__).resolve().parents[1] / 'Datos') / 'sl_reconciliation.json'
        self._reconciliation_path = Path(reconciliation_path or os.environ.get('SL_RECONCILIATION_PATH') or default_state_path)
        self._replacement_records: Dict[str, Dict[str, Any]] = {}
        self._journal_lock = threading.RLock()
        self._load_replacement_records()

    def _load_replacement_records(self) -> None:
        """Carga estados pendientes para bloquear reintentos tras un reinicio."""
        try:
            payload = json.loads(self._reconciliation_path.read_text(encoding='utf-8'))
            records = payload.get('entries', {}) if isinstance(payload, dict) else {}
            if isinstance(records, dict):
                self._replacement_records = {str(key): value for key, value in records.items() if isinstance(value, dict)}
        except FileNotFoundError:
            self._replacement_records = {}
        except Exception as exc:
            logger.critical('No se pudo leer journal de reemplazos SL (%s): %s', self._reconciliation_path, exc)
            self._replacement_records = {'__JOURNAL_ERROR__': {'state': 'UNKNOWN'}}

    def _persist_replacement(self, entry_oid: int, state: str, **details: Any) -> Dict[str, Any]:
        """Guarda estado/referencias sin credenciales; escritura atómica por rename."""
        key = str(entry_oid)
        with self._journal_lock:
            previous = self._replacement_records.get(key, {})
            record = {**previous, **details, 'entry_order_id': key, 'state': state, 'updated_at': datetime.now(timezone.utc).isoformat()}
            record.pop('journal_write_failed', None)
            self._replacement_records[key] = record
            try:
                self._reconciliation_path.parent.mkdir(parents=True, exist_ok=True)
                fd, temp_name = tempfile.mkstemp(prefix=self._reconciliation_path.name + '.', suffix='.tmp', dir=str(self._reconciliation_path.parent))
                try:
                    with os.fdopen(fd, 'w', encoding='utf-8') as stream:
                        json.dump({'version': 1, 'entries': self._replacement_records}, stream, ensure_ascii=False, indent=2)
                        stream.flush()
                        os.fsync(stream.fileno())
                    os.replace(temp_name, self._reconciliation_path)
                finally:
                    if os.path.exists(temp_name):
                        os.unlink(temp_name)
            except Exception as exc:
                logger.critical('No se pudo persistir estado de reemplazo SL entry=%s state=%s: %s', key, state, exc)
                record['journal_write_failed'] = True
            return record

    @staticmethod
    def _order_state(client, symbol: str, order_id: Any, market_label: str) -> str:
        """Devuelve ACTIVE/INACTIVE/UNKNOWN; cualquier consulta ambigua falla cerrada."""
        if order_id in (None, ''):
            return 'UNKNOWN'
        try:
            query = client.get_algo_order if market_label == 'FUTURES' else client.get_order
            response = query(symbol, int(order_id))
        except Exception:
            return 'UNKNOWN'
        if not isinstance(response, dict):
            return 'UNKNOWN'
        status = str(response.get('algoStatus') or response.get('status') or '').upper()
        if status in {'NEW', 'PARTIALLY_FILLED', 'PENDING_NEW', 'PENDING_CANCEL'}:
            return 'ACTIVE'
        if status in {'CANCELED', 'CANCELLED', 'FILLED', 'EXPIRED', 'REJECTED', 'EXPIRED_IN_MATCH'}:
            return 'INACTIVE'
        return 'UNKNOWN'

    def reconcile_stop_replacement(self, entry_order_id: int, client=None, market_label: Optional[str]=None) -> str:
        """Consulta ambos IDs y adopta estado solo cuando el resultado es inequívoco.

        Este método nunca crea/cancela órdenes. Es seguro repetirlo; un estado
        ambiguo permanece bloqueado hasta una nueva consulta o intervención.
        """
        record = self._replacement_records.get(str(entry_order_id))
        if not record:
            return 'UNKNOWN'
        info = self.sl_registry.get(entry_order_id, {})
        market = str(market_label or record.get('market_type') or info.get('market_type') or 'FUTURES').upper()
        client = client or (self._futures if market == 'FUTURES' else self._spot)
        old_id, new_id = (record.get('old_sl_id'), record.get('new_sl_id'))
        old_state = self._order_state(client, record.get('symbol') or info.get('symbol'), old_id, market)
        new_state = self._order_state(client, record.get('symbol') or info.get('symbol'), new_id, market)
        symbol = record.get('symbol') or info.get('symbol')
        side = record.get('side') or info.get('side')
        qty_now = self._current_exposure_qty(client, symbol, side, market)
        if old_state == 'ACTIVE' and new_state == 'INACTIVE':
            state = 'OLD_ACTIVE'
        elif old_state == 'INACTIVE' and new_state == 'ACTIVE':
            state = 'NEW_ACTIVE'
        elif old_state == 'ACTIVE' and new_state == 'ACTIVE':
            state = 'BOTH_ACTIVE'
        elif old_state == 'INACTIVE' and new_state == 'INACTIVE':
            state = 'NEITHER_CONFIRMED'
        else:
            state = 'UNKNOWN'
        record = self._persist_replacement(entry_order_id, state, old_status=old_state, new_status=new_state, market_type=market, symbol=symbol, current_quantity=qty_now)
        with self._reg_lock:
            active_info = self.sl_registry.get(entry_order_id)
            if active_info is not None:
                active_info['sl_replacement_state'] = state
                active_info['sl_replacement_blocked'] = state != 'NEW_ACTIVE'
                if state == 'NEW_ACTIVE':
                    active_info['sl_order_id'] = record.get('new_sl_id')
                    active_info['initial_sl'] = active_info['entry_price']
                    active_info['breakeven_set'] = True
        if state != 'NEW_ACTIVE':
            logger.critical('[%s] %s entry=%s reemplazo SL requiere reconciliación: %s (old=%s new=%s)', market, record.get('symbol'), entry_order_id, state, old_state, new_state)
        return state

    def _current_exposure_qty(self, client, symbol: str, side: str, market_label: str) -> Optional[float]:
        """Lectura de posición/exposición; None significa que no pudo verificarse."""
        try:
            if market_label == 'FUTURES':
                return self._get_position_qty(client, symbol, side)
            symbol_info = client.get_symbol_info(symbol)
            base_asset = symbol_info.get('baseAsset') if isinstance(symbol_info, dict) else None
            account = client.get_account()
            if not base_asset or not isinstance(account, dict):
                return None
            for balance in account.get('balances', []):
                if balance.get('asset') == base_asset:
                    return float(balance.get('free', 0) or 0) + float(balance.get('locked', 0) or 0)
        except Exception as exc:
            logger.warning('No se pudo consultar exposición actual %s %s: %s', market_label, symbol, exc)
        return None

    def start(self) -> None:
        """Inicia los dos threads de monitoreo en background."""
        if self._threads:
            logger.warning('OrderManager ya está en ejecución.')
            return
        self._stop_event.clear()
        t1 = threading.Thread(target=self._orphan_loop, daemon=True, name='OM-Orphan')
        t2 = threading.Thread(target=self._breakeven_loop, daemon=True, name='OM-Breakeven')
        t1.start()
        t2.start()
        self._threads = [t1, t2]
        logger.info('OrderManager iniciado — orphan_drift=%.1f%% rr_breakeven=%.1f', self._orphan_drift * 100, self._rr_breakeven)

    def stop(self, timeout: float=10.0) -> None:
        """Detiene los threads de monitoreo."""
        self._stop_event.set()
        for t in self._threads:
            t.join(timeout=timeout)
        self._threads.clear()
        logger.info('OrderManager detenido.')

    def register_sl(self, entry_order_id: int, symbol: str, side: str, sl_order_id: int, entry_price: float, initial_sl: float, market_type: str='FUTURES', quantity: Optional[float]=None) -> None:
        """
        Registra un stop loss activo para seguimiento de breakeven.

        Args:
            entry_order_id: ID de la orden de entrada.
            symbol:         Ej. "BTCUSDT".
            side:           "BUY" o "SELL".
            sl_order_id:    ID de la orden de stop loss.
            entry_price:    Precio de entrada real.
            initial_sl:     Precio inicial del SL (para calcular R).
        """
        with self._reg_lock:
            info = {'symbol': symbol, 'side': side, 'sl_order_id': sl_order_id, 'entry_price': entry_price, 'initial_sl': initial_sl, 'market_type': str(market_type or 'FUTURES').upper(), 'quantity': float(quantity) if quantity is not None else None, 'breakeven_set': False}
            record = self._replacement_records.get(str(entry_order_id))
            if record:
                state = str(record.get('state', 'UNKNOWN'))
                info['sl_replacement_state'] = state
                info['sl_replacement_blocked'] = state != 'NEW_ACTIVE'
                if state == 'NEW_ACTIVE' and record.get('new_sl_id'):
                    info['sl_order_id'] = record['new_sl_id']
                    info['initial_sl'] = entry_price
                    info['breakeven_set'] = True
            if '__JOURNAL_ERROR__' in self._replacement_records:
                info['sl_replacement_state'] = 'UNKNOWN'
                info['sl_replacement_blocked'] = True
            self.sl_registry[entry_order_id] = info

    def unregister_sl(self, entry_order_id: int) -> None:
        """Elimina un registro (p.ej. al cerrar la posición)."""
        with self._reg_lock:
            self.sl_registry.pop(entry_order_id, None)

    def _orphan_loop(self) -> None:
        logger.info('Loop huérfanas iniciado (intervalo=%.0fs drift=%.1f%%)', self._orphan_interval, self._orphan_drift * 100)
        while not self._stop_event.wait(self._orphan_interval):
            try:
                self._check_orphans(self._spot, 'SPOT')
                self._check_orphans(self._futures, 'FUTURES')
            except Exception as exc:
                logger.error('Error en loop de huérfanas: %s', exc, exc_info=True)

    def _check_orphans(self, client, market_label: str) -> None:
        """
        Revisa órdenes LIMIT abiertas. Cancela las que se alejaron del precio actual
        más del umbral `orphan_drift_pct`.
        """
        open_orders: List[Dict] = client.get_open_orders() or []
        if not open_orders:
            return
        for order in open_orders:
            if order.get('type') != 'LIMIT':
                continue
            if order.get('status') not in ('NEW', 'PARTIALLY_FILLED'):
                continue
            client_order_id = str(order.get('clientOrderId') or order.get('origClientOrderId') or '')
            if not client_order_id.startswith('cbs_'):
                continue
            symbol = order['symbol']
            order_id = int(order['orderId'])
            ord_price = float(order.get('price', 0))
            if ord_price <= 0:
                continue
            current_price = client.get_price(symbol)
            if not current_price or current_price <= 0:
                continue
            drift = abs(current_price - ord_price) / ord_price
            if drift > self._orphan_drift:
                logger.info('[%s] Cancelando orden huérfana %d %s — drift=%.2f%% (precio_orden=%.4f precio_actual=%.4f)', market_label, order_id, symbol, drift * 100, ord_price, current_price)
                result = client.cancel_order(symbol, order_id)
                if result:
                    logger.info('[%s] Orden %d cancelada OK.', market_label, order_id)
                else:
                    logger.warning('[%s] No se pudo cancelar orden %d — %s', market_label, order_id, client.last_error)

    def _breakeven_loop(self) -> None:
        logger.info('Loop breakeven iniciado (intervalo=%.0fs rr=%.1f)', self._be_interval, self._rr_breakeven)
        while not self._stop_event.wait(self._be_interval):
            try:
                self._check_breakeven(self._futures, 'FUTURES')
                self._check_breakeven(self._spot, 'SPOT')
            except Exception as exc:
                logger.error('Error en loop de breakeven: %s', exc, exc_info=True)

    def _check_breakeven(self, client, market_label: str) -> None:
        """
        Para cada posición registrada en sl_registry:
        Si la ganancia actual alcanza R:R ≥ rr_breakeven, mueve el SL a entry_price.
        """
        with self._reg_lock:
            entries = list(self.sl_registry.items())
        for entry_oid, info in entries:
            if info.get('breakeven_set'):
                continue
            if info.get('sl_replacement_blocked'):
                continue
            registered_market = str(info.get('market_type', 'FUTURES')).upper()
            if registered_market != market_label:
                continue
            symbol = info['symbol']
            side = info['side']
            entry_price = info['entry_price']
            initial_sl = info['initial_sl']
            sl_order_id = info['sl_order_id']
            current_price = client.get_price(symbol)
            if not current_price:
                continue
            risk = abs(entry_price - initial_sl)
            if risk <= 0:
                continue
            if side == 'BUY':
                profit = current_price - entry_price
            else:
                profit = entry_price - current_price
            rr_actual = profit / risk
            if rr_actual < self._rr_breakeven:
                continue
            logger.info('[%s] %s R:R=%.2f ≥ %.1f → moviendo SL a breakeven (%.4f)', market_label, symbol, rr_actual, self._rr_breakeven, entry_price)
            fmt = self._fmt_futures if market_label == 'FUTURES' else self._fmt_spot
            be_buffer = self._be_buffer_futures if market_label == 'FUTURES' else self._be_buffer_spot
            be_target = entry_price * (1.0 + be_buffer if side == 'BUY' else 1.0 - be_buffer)
            be_price = fmt.format_price(symbol, be_target)
            sl_side = 'SELL' if side == 'BUY' else 'BUY'
            qty = info.get('quantity') if market_label == 'SPOT' else self._get_position_qty(client, symbol, side)
            if qty is None or qty <= 0:
                logger.warning('[%s] %s: cantidad de posición no disponible, saltando breakeven.', market_label, symbol)
                continue
            qty_fmt = fmt.format_quantity(symbol, qty)
            old_sl_id = sl_order_id
            journal = self._persist_replacement(entry_oid, 'REPLACING', symbol=symbol, side=side, market_type=market_label, old_sl_id=old_sl_id, new_sl_id=None, target_price=float(be_price), requested_quantity=float(qty_fmt), old_status='UNKNOWN', new_status='UNKNOWN')
            if journal.get('journal_write_failed'):
                with self._reg_lock:
                    if entry_oid in self.sl_registry:
                        self.sl_registry[entry_oid]['sl_replacement_state'] = 'UNKNOWN'
                        self.sl_registry[entry_oid]['sl_replacement_blocked'] = True
                logger.critical('[%s] %s entry=%s: journal no disponible; no se envía SL nuevo', market_label, symbol, entry_oid)
                continue
            with self._reg_lock:
                if entry_oid in self.sl_registry:
                    self.sl_registry[entry_oid]['sl_replacement_state'] = 'REPLACING'
                    self.sl_registry[entry_oid]['sl_replacement_blocked'] = True
            try:
                new_sl = client.place_stop_market_order(symbol, sl_side, be_price, qty_fmt)
            except Exception as exc:
                new_sl = None
                logger.error('[%s] %s: excepción al colocar SL nuevo: %s', market_label, symbol, exc)
            new_sl_id = new_sl.get('orderId') or new_sl.get('algoId') if isinstance(new_sl, dict) else None
            if not new_sl_id:
                old_state = self._order_state(client, symbol, old_sl_id, market_label)
                qty_now = self._current_exposure_qty(client, symbol, side, market_label)
                state = 'UNKNOWN'
                self._persist_replacement(entry_oid, state, old_status=old_state, new_status='UNKNOWN', current_quantity=qty_now, error='SL nuevo sin acuse/ID verificable; no cancelar el stop anterior')
                with self._reg_lock:
                    if entry_oid in self.sl_registry:
                        self.sl_registry[entry_oid]['sl_replacement_state'] = state
                        self.sl_registry[entry_oid]['sl_replacement_blocked'] = True
                logger.critical('[%s] %s entry=%s: SL nuevo no verificable; viejo=%s; estado=%s. Se requiere reconciliación', market_label, symbol, entry_oid, old_state, state)
                continue
            journal = self._persist_replacement(entry_oid, 'REPLACING', new_sl_id=str(new_sl_id))
            if journal.get('journal_write_failed'):
                logger.critical('[%s] %s entry=%s: no se pudo persistir ID del SL nuevo; no se cancela el anterior', market_label, symbol, entry_oid)
                continue
            new_state = self._order_state(client, symbol, new_sl_id, market_label)
            if new_state != 'ACTIVE':
                old_state = self._order_state(client, symbol, old_sl_id, market_label)
                qty_now = self._current_exposure_qty(client, symbol, side, market_label)
                state = 'OLD_ACTIVE' if old_state == 'ACTIVE' and new_state == 'INACTIVE' else 'UNKNOWN'
                self._persist_replacement(entry_oid, state, old_status=old_state, new_status=new_state, current_quantity=qty_now, error='No se confirmó que el nuevo SL esté activo; no cancelar el anterior')
                with self._reg_lock:
                    if entry_oid in self.sl_registry:
                        self.sl_registry[entry_oid]['sl_replacement_state'] = state
                        self.sl_registry[entry_oid]['sl_replacement_blocked'] = True
                logger.critical('[%s] %s entry=%s: nuevo SL no activo/verificable (%s), viejo=%s; bloqueado', market_label, symbol, entry_oid, new_state, old_state)
                continue
            try:
                cancel_response = client.cancel_algo_order(symbol, int(old_sl_id)) if market_label == 'FUTURES' else client.cancel_order(symbol, int(old_sl_id))
            except Exception as exc:
                cancel_response = None
                logger.warning('[%s] %s: excepción cancelando SL anterior: %s', market_label, symbol, exc)
            old_state = self._order_state(client, symbol, old_sl_id, market_label)
            new_state = self._order_state(client, symbol, new_sl_id, market_label)
            qty_now = self._current_exposure_qty(client, symbol, side, market_label)
            if old_state == 'INACTIVE' and new_state == 'ACTIVE':
                state = 'NEW_ACTIVE'
            elif old_state == 'ACTIVE' and new_state == 'ACTIVE':
                state = 'BOTH_ACTIVE'
            elif old_state == 'ACTIVE' and new_state == 'INACTIVE':
                state = 'OLD_ACTIVE'
            elif old_state == 'INACTIVE' and new_state == 'INACTIVE':
                state = 'NEITHER_CONFIRMED'
            else:
                state = 'UNKNOWN'
            self._persist_replacement(entry_oid, state, old_sl_id=str(old_sl_id), new_sl_id=str(new_sl_id), old_status=old_state, new_status=new_state, current_quantity=qty_now, cancel_ack=bool(cancel_response))
            with self._reg_lock:
                if entry_oid in self.sl_registry:
                    current = self.sl_registry[entry_oid]
                    current['sl_replacement_state'] = state
                    current['sl_replacement_blocked'] = state != 'NEW_ACTIVE'
                    if state == 'NEW_ACTIVE':
                        current['sl_order_id'] = new_sl_id
                        current['initial_sl'] = entry_price
                        current['breakeven_set'] = True
            if state == 'NEW_ACTIVE':
                logger.info('[%s] %s entry=%s reemplazo SL confirmado: old=%s inactivo; new=%s activo', market_label, symbol, entry_oid, old_sl_id, new_sl_id)
            else:
                logger.critical('[%s] %s entry=%s reconciliación SL=%s old=%s new=%s qty=%s; bloqueado sin cancelar otro stop', market_label, symbol, entry_oid, state, old_state, new_state, qty_now)

    def _get_position_qty(self, client, symbol: str, side: str) -> Optional[float]:
        """Obtiene la cantidad de la posición abierta para un símbolo."""
        try:
            positions = client.get_open_positions() or []
            for pos in positions:
                if pos.get('symbol') != symbol:
                    continue
                amt = float(pos.get('positionAmt', 0))
                if side == 'BUY' and amt > 0:
                    return abs(amt)
                if side == 'SELL' and amt < 0:
                    return abs(amt)
        except Exception as exc:
            logger.error('get_position_qty error para %s: %s', symbol, exc)
        return None

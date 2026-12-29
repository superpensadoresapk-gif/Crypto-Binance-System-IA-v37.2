"""Cierres y parciales serializados, cashflows idempotentes y protección verificable.

Las pausas de entradas nunca bloquean SL/TP. Una respuesta incierta se consulta
por ID/CID; no se reenvía la cantidad completa ni se acredita PnL sin fill.
"""
from __future__ import annotations
import math
from decimal import Decimal
import threading
import time
import uuid
from datetime import datetime, timezone
from execution.entry_pipeline import TERMINAL, _definite_rejection
from execution.stop_controller import order_status, ACTIVE, never_accepted

class PositionPipelineMixin:

    def _apply_cashflow(self, delta, event_id, closed=False):
        try:
            changed = self._cash_ledger.apply(delta, event_id)
            if not event_id.startswith(('DEPOSIT:', 'WITHDRAW:', 'RESET:')):
                self._get_risk_manager().register_realized(delta, event_id, closed=closed)
            return changed
        except Exception as exc:
            self._storage_error = f'Cashflow no persistido/reconciliable: {exc}'
            self.enabled = False
            raise

    @staticmethod
    def _remaining(trade):
        remaining = Decimal(str(trade.quantity)) - Decimal(str(trade.qty_tp1_executed)) - Decimal(str(trade.qty_tp2_executed)) - Decimal(str(getattr(trade, 'qty_final_executed', 0)))
        return float(max(Decimal('0'), remaining))

    def _record_position_fill(self,trade,order,level,expected_qty):
        from auto_trader import _extract_fill,_extract_fill_qty
        client=self._client(trade.market_type)
        if client is not None:order=client.enrich_order_fills(trade.symbol,order)
        qty=_extract_fill_qty(order);price,commission=_extract_fill(order,0)
        if not all(math.isfinite(x) and x>0 for x in (qty,price)):return False
        if qty>expected_qty+max(1e-10,expected_qty*1e-8):
            self._status(trade.symbol,'CLOSE_UNCERTAIN','Fill supera cantidad solicitada; no atribuir operación ajena',trade.market_type);return False
        records=trade.position_fill_accounting;oid=str(order.get('orderId') or order.get('clientOrderId') or 'UNKNOWN');key=f'{level}:{oid}'
        prev=records.get(key,{'qty':0.0,'quote':0.0,'fee':0.0});dq=qty-float(prev['qty']);quote=qty*price
        if dq< -1e-10:return False
        fee=float(commission) if commission is not None else quote*self._fee_rate_for(trade.market_type)
        dquote=quote-float(prev['quote']);dfee=fee-float(prev['fee'])
        if not all(math.isfinite(x) for x in (dquote,dfee,fee)) or fee<0:return False
        if dq>1e-12 and dquote<=0:return False
        gross=dquote-dq*trade.entry_price
        if trade.side=='SELL':gross=-gross
        if not trade.entry_fee_accounted and dq>0:dfee+=dq*trade.entry_price*self._fee_rate_for(trade.market_type)
        net=gross-dfee
        if abs(dq)>1e-12 or abs(net)>1e-12:
            event=f'{trade.id}:{level}:{oid}:{qty:.12g}:{quote:.12g}:{fee:.12g}'
            self._apply_cashflow(net,event)
            if level in {'TP1','TP2'}:
                label=level.lower();setattr(trade,'qty_'+label+'_executed',getattr(trade,'qty_'+label+'_executed')+dq)
                setattr(trade,'pnl_'+label+'_usdt',getattr(trade,'pnl_'+label+'_usdt')+net)
                setattr(trade,'commission_'+label+'_usdt',getattr(trade,'commission_'+label+'_usdt')+dfee)
                if dq>0:setattr(trade,label+'_exit_price',dquote/dq)
            else:
                trade.qty_final_executed+=dq;trade.pnl_tp3_usdt+=net;trade.commission_tp3_usdt+=dfee
            trade.pnl_usdt+=net;trade.commission_usdt+=dfee
            trade.partial_events.append({'level':level,'order_id':oid,'hit_at':datetime.now(timezone.utc).isoformat(),
              'price':price,'quantity':dq,'pnl_gross_usdt':gross,'commission_usdt':dfee,'pnl_net_usdt':net,'event_id':event,'execution_status':order.get('status'),'fee_source':'BINANCE_FILLS_USDT' if commission is not None else 'ESTIMATED'})
        records[key]={'qty':qty,'quote':quote,'fee':fee,'fee_verified':commission is not None}
        trade.commission_estimated=not (trade.entry_commission_verified and all(r.get('fee_verified',False) for r in records.values()))
        self._save_trades();self._save_account()
        return True

    def _resolve_algo_fill(self,client,trade,oid):
        try:
            raw=client.get_algo_order(trade.symbol,oid) if trade.market_type=='FUTURES' else client.get_order(trade.symbol,oid)
            if not isinstance(raw,dict):return None
            if trade.market_type=='SPOT':return raw
            actual=raw.get('actualOrderId')
            if actual and str(actual)!='0':
                normal=client.get_order(trade.symbol,actual)
                if isinstance(normal,dict):return normal
            # FINISHED/TRIGGERED no prueban execution. No usar algoId como orderId normal.
            return raw
        except Exception:return None

    def _partial_close(self, trade, price, level, client):
        lock = self.__dict__.setdefault('_position_action_lock', threading.RLock())
        with lock:
            if client is None or trade.id not in self.open_trades or level not in {'TP1', 'TP2'}:
                return False
            label = level.lower()
            if getattr(trade, label + '_hit'):
                return True
            state = getattr(trade, label + '_close_state')
            target_qty = float(getattr(trade, 'qty_' + label))
            if target_qty <= 0 or state.startswith('BLOCKED'):
                return False
            order = None
            if state in {'IN_PROGRESS', 'UNCERTAIN'}:
                oid = getattr(trade, label + '_uncertain_order_id')
                cid = getattr(trade, label + '_uncertain_client_order_id')
                try:
                    order = client.get_order(trade.symbol, oid) if oid else client.get_order_by_client_id(trade.symbol, cid)
                except Exception:
                    order = None
                if not isinstance(order, dict):
                    if not oid and never_accepted(client, getattr(trade, label + '_close_state_at')):
                        self._reopen_decision(trade, client, label + '_close_state', f'El cierre parcial {level}')
                    return False
            else:
                native_id = getattr(trade, label + '_order_id')
                if native_id:
                    order = self._resolve_algo_fill(client, trade, native_id)
                    if not isinstance(order, dict):
                        setattr(trade, label + '_close_state', 'UNCERTAIN')
                        self._save_trades()
                        return False
                    if order_status(order) in ACTIVE:
                        cancel = client.cancel_algo_order if trade.market_type == 'FUTURES' else client.cancel_order
                        cancel(trade.symbol, native_id)
                        order = self._resolve_algo_fill(client, trade, native_id)
                        if not isinstance(order, dict) or order_status(order) not in TERMINAL:
                            setattr(trade, label + '_close_state', 'UNCERTAIN')
                            self._save_trades()
                            return False
                from auto_trader import _extract_fill_qty
                if not order or _extract_fill_qty(order) <= 0:
                    remaining = min(target_qty - float(getattr(trade, 'qty_' + label + '_executed')), self._remaining(trade))
                    lot = client.get_lot_size(trade.symbol) or {}
                    qty = client.adjust_quantity(remaining, lot.get('marketStepSize') or lot.get('stepSize', '0'))
                    minimum = float(lot.get('minNotional', 0))
                    if qty <= 0 or qty * price + 1e-09 < minimum or qty < float(lot.get('minQty', 0)):
                        setattr(trade, label + '_close_state', 'BLOCKED_MINIMUM')
                        self._save_trades()
                        return False
                    if trade.market_type=='SPOT' and not self._release_spot_stop(trade,client):
                        self._status(trade.symbol,'PROTECTION_UNCERTAIN','Cancelación de stop SPOT sin confirmar; NO vender BASE bloqueada',trade.market_type)
                        return False
                    if self._remaining(trade)<=1e-10:
                        return self._retire_trade(trade,price,'CLOSED_SL',client)
                    qty=min(qty,self._remaining(trade))
                    cid = 'cbs_' + label + '_' + uuid.uuid4().hex[:24]
                    # Sin el ID de un intento anterior: si este queda sin respuesta, se consulta por su propio CID.
                    setattr(trade, label + '_uncertain_order_id', None)
                    setattr(trade, label + '_uncertain_client_order_id', cid)
                    setattr(trade, label + '_close_state', 'IN_PROGRESS')
                    setattr(trade, label + '_close_state_at', time.time())
                    self._save_trades()
                    try:
                        order = client.place_market_order(trade.symbol, 'SELL' if trade.side == 'BUY' else 'BUY', quantity=qty, reduce_only=trade.market_type == 'FUTURES', client_order_id=cid)
                    except Exception:
                        order = None
                    if not isinstance(order, dict):
                        rejected=_definite_rejection(client)
                        setattr(trade,label+'_close_state','BLOCKED_REJECTED' if rejected else 'UNCERTAIN')
                        if rejected and trade.market_type=='SPOT':self._restore_spot_stop(trade,client)
                        elif trade.market_type=='SPOT':
                            self.enabled=False;trade.protection_state='UNKNOWN_CLOSE_NO_RESEND'
                            # Protección mínima garantizada: reservar cantidad máxima que pudo venderse.
                            safe=max(0,self._remaining(trade)-qty)
                            if safe>1e-10:
                                protected,_=self._stop_controller.replace(client,trade,trade.stop_loss,safe)
                                trade.protection_state='NATIVE_PARTIAL_COVERAGE_UNCERTAIN_CLOSE' if protected else 'UNPROTECTED_OR_UNKNOWN' 
                        self._save_trades()
                        return False
            oid = order.get('orderId')
            setattr(trade, label + '_uncertain_order_id', oid)
            setattr(trade, label + '_uncertain_order_snapshot', order)
            setattr(trade, label + '_uncertain_last_status', str(order.get('status', 'UNKNOWN')))
            status = str(order.get('status', 'UNKNOWN')).upper()
            if not self._record_position_fill(trade,order,level,target_qty):return False
            if status not in TERMINAL:
                setattr(trade, label + '_close_state', 'UNCERTAIN')
                self._save_trades()
                return False
            done = float(getattr(trade, 'qty_' + label + '_executed'))
            hit = done >= target_qty - max(1e-10, target_qty * 1e-08)
            setattr(trade, label + '_hit', hit)
            setattr(trade, label + '_close_state', 'CONFIRMED' if hit else 'READY')
            if trade.market_type=='SPOT':self._restore_spot_stop(trade,client)
            if hit:
                setattr(trade, label + '_hit_at', datetime.now(timezone.utc).isoformat())
                trade.trailing_activated = True
                self._ratchet_sl(trade, price, client)
            if hit:
                self._get_tracker().mark_partial(trade.symbol, trade.market_type, level)
            self._save_trades()
            return hit

    def _reopen_decision(self, trade, client, field, what):
        """Binance confirma que ese cierre no existe: no se reenvía, se vuelve a decidir con el precio actual."""
        setattr(trade, field, 'READY')
        self._save_trades()
        self._status(trade.symbol, 'OPEN', what + ' no llegó a Binance (confirmado: la orden no existe); se decide de nuevo con el precio actual', trade.market_type)
        self._restore_spot_stop(trade, client)

    def _reconcile_uncertain_tp1(self, trade, *, now=None):
        client = self._client(trade.market_type)
        return self._partial_close(trade, float(getattr(trade, '_live_price', 0) or trade.entry_price), 'TP1', client)

    def _place_close_order(self, client, trade, side, quantity):
        cid = trade.close_client_order_id
        if self.use_limit_orders_on_close:
            price = float(client.get_price(trade.symbol) or 0)
            if price <= 0:
                return None
            limit = price * (0.9995 if side == 'SELL' else 1.0005)
            order = client.place_limit_order(trade.symbol, side, quantity, limit, reduce_only=trade.market_type == 'FUTURES', client_order_id=cid)
            if not isinstance(order, dict) or not order.get('orderId'):
                return order
            oid = order['orderId']
            deadline = time.monotonic() + min(5.0, self.limit_order_timeout_sec)
            while time.monotonic() < deadline:
                checked = client.get_order(trade.symbol, oid)
                if not isinstance(checked, dict):
                    return order
                order = checked
                if str(order.get('status')).upper() == 'FILLED':
                    return order
                time.sleep(0.2)
            client.cancel_order(trade.symbol, oid)
            final = client.get_order(trade.symbol, oid)
            if not isinstance(final, dict) or str(final.get('status')).upper() not in TERMINAL:
                return order
            from auto_trader import _extract_fill_qty
            if _extract_fill_qty(final) > 0:
                return final
            cid = 'cbs_cls_m_' + uuid.uuid4().hex[:22]
            trade.close_client_order_id, trade.close_state_at = (cid, time.time())
            self._save_trades()
        return client.place_market_order(trade.symbol, side, quantity=quantity, reduce_only=trade.market_type == 'FUTURES', client_order_id=cid)

    def _flat(self, client, trade):
        if trade.market_type == 'FUTURES':
            try:
                return client.verify_position_flat(trade.symbol, trade.side, attempts=1)
            except Exception:
                return None
        return self._remaining(trade) <= 1e-10

    def _close_trade(self, trade, price, reason, client, *, exchange_position_confirmed_closed=False):
        lock = self.__dict__.setdefault('_position_action_lock', threading.RLock())
        with lock:
            if client is None or trade.id not in self.open_trades or trade.status != 'OPEN':
                return False
            try:
                price = float(price)
                if not math.isfinite(price) or price <= 0:
                    return False
                for level in ('TP1','TP2'):
                    if getattr(trade,level.lower()+'_close_state') in {'IN_PROGRESS','UNCERTAIN'}:
                        self._partial_close(trade,price,level,client)
                        if getattr(trade,level.lower()+'_close_state') in {'IN_PROGRESS','UNCERTAIN'}:
                            if self._flat(client,trade) is True:
                                return self._retire_trade(trade,price,reason,client,unknown=True)
                            self._status(trade.symbol,'CLOSE_UNCERTAIN','Parcial anterior sin confirmar; no duplicar cantidad con cierre final',trade.market_type)
                            return False
                trade.close_trigger_price = price
                trade.technical_close_reason = reason
                order = None
                expected = self._remaining(trade)
                if trade.close_state in {'IN_PROGRESS', 'UNCERTAIN'}:
                    try:
                        order = client.get_order(trade.symbol, trade.close_order_id) if trade.close_order_id else client.get_order_by_client_id(trade.symbol, trade.close_client_order_id)
                    except Exception:
                        order = None
                    if not isinstance(order, dict):
                        absent = not trade.close_order_id and never_accepted(client, trade.close_state_at)
                        flat = self._flat(client, trade)
                        if flat is True:
                            return self._retire_trade(trade, price, reason, client, unknown=self._remaining(trade) > 1e-10)
                        if absent and flat is False:
                            self._reopen_decision(trade, client, 'close_state', 'El cierre')
                        return False
                    expected = float(trade.close_requested_qty or expected)
                if order is None:
                    native_id = trade.tp_order_id if reason == 'CLOSED_TP3' else trade.sl_order_id
                    if native_id:
                        native = self._resolve_algo_fill(client, trade, native_id)
                        from auto_trader import _extract_fill_qty
                        if native and _extract_fill_qty(native) > 0:
                            order = native
                    if trade.market_type == 'FUTURES' and (exchange_position_confirmed_closed or self._remaining(trade) <= 1e-10):
                        if self._flat(client, trade) is not True:
                            return False
                        if order is None:
                            return self._retire_trade(trade, price, reason, client, unknown=self._remaining(trade) > 1e-10)
                if order is None and trade.market_type=='SPOT':
                    if not self._release_spot_stop(trade,client):return False
                    expected=self._remaining(trade)
                if order is None:
                    if expected <= 1e-10:
                        return self._retire_trade(trade, price, reason, client)
                    cid = 'cbs_cls_' + uuid.uuid4().hex[:24]
                    trade.close_state, trade.close_client_order_id, trade.close_requested_qty = ('IN_PROGRESS', cid, expected)
                    trade.close_order_id, trade.close_state_at = (None, time.time())
                    self._save_trades()
                    try:
                        order = self._place_close_order(client, trade, 'SELL' if trade.side == 'BUY' else 'BUY', expected)
                    except Exception:
                        order = None
                    if not isinstance(order, dict):
                        rejected=_definite_rejection(client)
                        trade.close_state='READY' if rejected else 'UNCERTAIN'
                        if rejected and trade.market_type=='SPOT':self._restore_spot_stop(trade,client)
                        elif trade.market_type=='SPOT':
                            self.enabled=False;trade.protection_state='UNKNOWN_CLOSE_NO_RESEND' 
                        self._save_trades()
                        if self._flat(client, trade) is True:
                            return self._retire_trade(trade, price, reason, client, unknown=True)
                        self._status(trade.symbol, 'CLOSE_UNCERTAIN', 'Cierre sin confirmar; SL retenido, no se reenvía si resultado incierto', trade.market_type)
                        return False
                trade.close_order_id = str(order.get('orderId') or '') or None
                trade.close_order_snapshot = order
                trade.close_state = 'UNCERTAIN'
                self._save_trades()
                if order.get('orderId'):
                    previous=trade.position_fill_accounting.get('FINAL:'+str(order['orderId']),{}).get('qty',0)
                    expected=max(expected,self._remaining(trade)+previous) if not trade.close_requested_qty else float(trade.close_requested_qty)
                recorded=self._record_position_fill(trade,order,'FINAL',expected)
                from auto_trader import _extract_fill, _extract_fill_qty
                fill_price, _ = _extract_fill(order, 0)
                if fill_price > 0:
                    trade.close_price, trade.close_price_source = (fill_price, 'order_fill')
                status = str(order.get('status', 'UNKNOWN')).upper()
                flat = self._flat(client, trade)
                if flat is True:
                    unknown = self._remaining(trade) > 1e-10 or (_extract_fill_qty(order) > 0 and fill_price <= 0)
                    return self._retire_trade(trade, fill_price or price, reason, client, unknown=unknown)
                if status in TERMINAL and self._remaining(trade)>1e-10 and recorded:
                    trade.close_state='READY'
                    if trade.market_type=='SPOT':self._restore_spot_stop(trade,client)
                    self._save_trades()
                return False
            except Exception as exc:
                trade.close_state = 'UNCERTAIN'
                self._save_trades()
                self._status(trade.symbol, 'CLOSE_UNCERTAIN', f'{type(exc).__name__}: {exc}', trade.market_type)
                return False

    def _retire_trade(self, trade, price, reason, client, unknown=False):
        clean = True
        ids = self._stop_controller.ids_for(trade) | {x for x in (trade.tp_order_id, trade.tp1_order_id, trade.tp2_order_id) if x}
        for oid in ids:
            try:
                cancel = client.cancel_algo_order if trade.market_type == 'FUTURES' else client.cancel_order
                cancel(trade.symbol, oid)
                result = self._stop_controller.query(client, trade.market_type, trade.symbol, oid)
                if order_status(result) not in TERMINAL:
                    clean = False
            except Exception:
                clean = False
        if clean:
            clean = self._stop_controller.forget(trade)
        if not clean:
            self._stop_controller.mark_flat_cleanup(trade, ids)
        trade.protection_state = 'RETIRED' if clean else 'FLAT_CLEANUP_PENDING'
        if unknown:
            trade.pnl_accounting_status, trade.result_class = ('UNKNOWN', 'UNKNOWN')
            trade.close_price_estimated = True
            trade.close_price_source = 'reconciliation_no_fill'
            self.accounting_uncertain = True
            self.enabled = False
        else:
            trade.execution_accounting_verified=trade.entry_commission_verified and not trade.commission_estimated
            trade.pnl_accounting_status='VERIFIED' if trade.market_type=='SPOT' and trade.execution_accounting_verified else 'ESTIMATED'
            if trade.market_type=='FUTURES':trade.pnl_basis='BINANCE_EXECUTIONS_EXCLUDES_FUNDING'
            trade.result_class = 'WIN' if trade.pnl_usdt > 0 else 'LOSS' if trade.pnl_usdt < 0 else 'FLAT'
        trade.is_win, trade.is_loss, trade.is_flat = (trade.result_class == x for x in ('WIN', 'LOSS', 'FLAT'))
        trade.status = trade.technical_close_reason = reason
        trade.closed_at = datetime.now(timezone.utc).isoformat()
        trade.close_state = 'CONFIRMED'
        trade.close_price = float(price)
        trade.pnl_pct = trade.pnl_usdt / trade.usdt_amount * 100 if trade.usdt_amount else 0
        self._apply_cashflow(0.0, trade.id + ':RETIRED', closed=True)
        with self._lock:
            self.open_trades.pop(trade.id, None)
            self.trade_history.append(trade)
            self.trade_history = self.trade_history[-200:]
            self._recently_closed[f'{trade.symbol}_{trade.market_type}'] = time.time()
        if not unknown:
            try:
                get_learner = self._get_learner
                get_learner().record_outcome(trade.symbol, trade.pnl_usdt, trade.market_type, event_id=trade.id)
            except Exception:
                pass
            if trade.is_loss:
                self._consecutive_losses += 1
                self._recovery_loss_pool += abs(trade.pnl_usdt)
                self._recovery_active = True
                self._recovery_entry_score_floor = min(92.0, 85.0 + max(0, self._consecutive_losses - 1))
                self._recovery_max_leverage_cap = 3 if self._consecutive_losses < 4 else 2
                self._recovery_force_bluechip = self._consecutive_losses >= 3
                if self._consecutive_losses >= self.max_consecutive_losses and self.drawdown_pause_minutes > 0:
                    self._loss_lock_until = time.time() + self.drawdown_pause_minutes * 60
            elif trade.is_win:
                self._consecutive_losses = 0
                self._recovery_loss_pool = max(0, self._recovery_loss_pool - trade.pnl_usdt)
                if self._recovery_loss_pool <= 1e-08:
                    self._recovery_active, self._recovery_force_bluechip = (False, False)
            try:
                from signal_tracker import get_tracker
                self._get_tracker().close(trade.symbol, trade.market_type, reason, price, pnl_usdt=trade.pnl_usdt, pnl_pct=trade.pnl_pct)
            except Exception:
                pass
        self._save_trades()
        self._save_account()
        try:
            self._ai_trade_mgr.remove_trade(trade.id)
            if self.on_trade_closed:
                self.on_trade_closed(trade.symbol, reason)
            from sistema_monitor import get_monitor
            get_monitor().trade_cerrado(simbolo=trade.symbol, lado=trade.side, razon=reason, pnl=trade.pnl_usdt, pnl_pct=trade.pnl_pct, modo=trade.trading_mode)
        except Exception:
            pass
        self._status(trade.symbol, 'CLOSED', f'{reason}; PnL {trade.pnl_usdt:+.6f} {trade.pnl_accounting_status}', trade.market_type)
        return True


    def _release_spot_stop(self,trade,client):
        if trade.market_type!='SPOT':return True
        from auto_trader import _extract_fill_qty
        ids=self._stop_controller.ids_for(trade)
        for oid in ids:
            known=client.get_order(trade.symbol,oid)
            if not isinstance(known,dict):return False
            if order_status(known) not in TERMINAL:
                client.cancel_order(trade.symbol,oid)
                known=client.get_order(trade.symbol,oid)
            if not isinstance(known,dict) or order_status(known) not in TERMINAL:return False
            if _extract_fill_qty(known)>0:
                previous=trade.position_fill_accounting.get('FINAL:'+str(known.get('orderId')),{}).get('qty',0)
                if not self._record_position_fill(trade,known,'FINAL',self._remaining(trade)+previous):return False
        trade.protection_state='LOCAL_DURING_SPOT_CLOSE';self._save_trades()
        return True

    def _restore_spot_stop(self,trade,client):
        remaining=self._remaining(trade)
        if trade.market_type!='SPOT' or remaining<=1e-10:return True
        ok,reason=self._stop_controller.replace(client,trade,trade.stop_loss,remaining)
        trade.protection_state='NATIVE_VERIFIED' if ok else 'UNPROTECTED_OR_UNKNOWN'
        self._save_trades()
        if not ok:
            self.enabled=False;self._status(trade.symbol,'OPEN_UNPROTECTED','SPOT: '+reason,trade.market_type)
        return ok

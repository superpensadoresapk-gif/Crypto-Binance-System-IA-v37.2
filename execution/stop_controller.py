"""Propietario único de SL: intent durable/CID, crear, verificar, cancelar, verificar.

No hay hilo propio. UNKNOWN conserva los IDs y NO autoriza volver a crear, salvo que
Binance confirme que la orden no existe (never_accepted).
Los stops de un trade flat no reconciliados bloquean reentradas del símbolo.
"""
from __future__ import annotations
import json
import math
import os
import threading
import time
import uuid
from persistence import atomic_json_write
ACTIVE = {'NEW', 'ACCEPTED', 'PENDING', 'WORKING', 'TRIGGERING', 'PARTIALLY_FILLED'}
TERMINAL = {'CANCELED', 'CANCELLED', 'EXPIRED', 'EXPIRED_IN_MATCH', 'REJECTED', 'FILLED', 'FINISHED'}

# Binance rechaza toda petición firmada que recibe después de timestamp + recvWindow (60 s como máximo).
ABSENT_AFTER_SEC = 120

def never_accepted(client, sent_at):
    """True solo si la consulta que ESTE hilo acaba de hacer respondió -2013 (la orden no existe) y el
    envío ya no puede llegar tarde. Con otro error o sin hora de envío no se sabe: False."""
    error = getattr(client, 'last_error', None) or {}
    return error.get('kind') == 'binance_http' and error.get('code') == -2013 and bool(sent_at) and time.time() - float(sent_at) >= ABSENT_AFTER_SEC

def order_status(order):
    return str((order or {}).get('algoStatus') or (order or {}).get('status') or 'UNKNOWN').upper()

class StopController:

    def __init__(self, journal_path):
        self.journal_path = journal_path
        self._lock = threading.RLock()
        self._records = {}
        if os.path.exists(journal_path):
            with open(journal_path, encoding='utf-8') as stream:
                self._records = json.load(stream)
            if not isinstance(self._records, dict):
                raise ValueError('Stop journal inválido')

    def _write(self):
        atomic_json_write(self.journal_path, self._records)

    @staticmethod
    def query(client, market, symbol, oid):
        if not oid:
            return None
        try:
            return client.get_algo_order(symbol, oid) if market == 'FUTURES' else client.get_order(symbol, oid)
        except Exception:
            return None

    @staticmethod
    def active_for(client, trade, order, price, quantity):
        if not isinstance(order, dict) or order_status(order) not in ACTIVE:
            return False
        if order.get('symbol') != trade.symbol or str(order.get('side', '')).upper() != ('SELL' if trade.side == 'BUY' else 'BUY'):
            return False
        if str(order.get('type', order.get('orderType', ''))).upper() not in {'STOP_MARKET', 'STOP_LOSS', 'STOP_LOSS_LIMIT'}:
            return False
        try:
            trigger = float(order.get('triggerPrice', order.get('stopPrice', 0)))
            if not math.isfinite(trigger) or abs(trigger - float(price)) > max(1e-08, abs(float(price)) * 1e-08):
                return False
            close = str(order.get('closePosition', False)).lower() == 'true'
            if not close:
                qty = float(order.get('quantity', order.get('origQty', 0)))
                if not math.isfinite(qty) or qty + max(1e-10, quantity * 1e-08) < quantity:
                    return False
            if trade.market_type == 'FUTURES':
                mode = client.get_position_mode()
                if mode is None:
                    return False
                expected = ('LONG' if trade.side == 'BUY' else 'SHORT') if mode else 'BOTH'
                if str(order.get('positionSide', '')).upper() != expected:
                    return False
                if not mode and (not close) and (str(order.get('reduceOnly', False)).lower() != 'true'):
                    return False
            return True
        except (ValueError, TypeError, AttributeError):
            return False

    def register(self, trade):
        if not trade.sl_order_id:
            return
        with self._lock:
            if trade.id not in self._records:
                self._records[trade.id] = {'symbol': trade.symbol, 'market': trade.market_type, 'old_id': trade.sl_order_id, 'state': 'ACTIVE', 'price': trade.stop_loss, 'updated': time.time()}
                self._write()

    def adopt(self, old_key, trade):
        with self._lock:
            record = self._records.pop(old_key, None)
            if record is not None:
                self._records[trade.id] = record
                trade.sl_order_id = record.get('old_id') or trade.sl_order_id
                if record.get('state') == 'ACTIVE':
                    trade.exchange_stop_price = float(record.get('price', trade.stop_loss))
                self._write()

    def replace(self,client,trade,desired_price,remaining_qty):
        if trade.market_type=='SPOT' and hasattr(client,'cancel_replace_spot_stop'):
            return self._replace_spot(client,trade,desired_price,remaining_qty)
        with self._lock:
            if hasattr(client, 'adjust_price') and hasattr(client, 'get_tick_size'):
                desired_price = client.adjust_price(desired_price, client.get_tick_size(trade.symbol))
            if not math.isfinite(float(desired_price)) or desired_price <= 0 or remaining_qty <= 0:
                return (False, 'Precio/cantidad de SL inválidos')
            key = trade.id
            record = self._records.get(key, {})
            pending = record.get('state') in {'CREATING', 'NEW_UNKNOWN', 'CANCEL_UNKNOWN'}
            old_id = record.get('old_id') or trade.sl_order_id
            if pending:
                oid = record.get('new_id')
                try:
                    new = self.query(client, trade.market_type, trade.symbol, oid) if oid else client.get_algo_order_by_client_id(trade.symbol, record['client_order_id']) if trade.market_type == 'FUTURES' else client.get_order_by_client_id(trade.symbol, record['client_order_id'])
                except Exception:
                    new = None
                if not self.active_for(client, trade, new, record['price'], record.get('qty', remaining_qty)):
                    if new is None and not oid and never_accepted(client, record.get('updated')):
                        record['state'] = 'REJECTED'
                        self._write()
                        return (False, 'El SL pedido no llegó a Binance; anterior retenido, se volverá a intentar')
                    return (False, 'SL anterior/intent retenido; creación previa no activa verificable, NO reenviar')
                new_id = (new or {}).get('algoId') or (new or {}).get('orderId') or oid
                record['new_id'] = new_id
                self._write()
            else:
                cid = 'cbs_sl_' + uuid.uuid4().hex[:24]
                record = {'symbol': trade.symbol, 'market': trade.market_type, 'old_id': old_id, 'price': float(desired_price), 'qty': float(remaining_qty), 'client_order_id': cid, 'state': 'CREATING', 'updated': time.time()}
                self._records[key] = record
                self._write()
                try:
                    response = client.place_stop_market_order(trade.symbol, 'SELL' if trade.side == 'BUY' else 'BUY', desired_price, remaining_qty, client_order_id=cid)
                except Exception:
                    response = None
                new_id = (response or {}).get('algoId') or (response or {}).get('orderId')
                record.update(new_id=new_id, state='NEW_UNKNOWN')
                self._write()
                if not new_id:
                    err = getattr(client, 'last_error', {}) or {}
                    if not err.get('result_unknown') and err.get('kind') == 'binance_http' and (400 <= int(err.get('status', 0)) < 500):
                        record['state'] = 'REJECTED'
                        self._write()
                        return False,'SL rechazado explícitamente; anterior retenido'
                    try:
                        found=client.get_algo_order_by_client_id(trade.symbol,cid) if trade.market_type=='FUTURES' else client.get_order_by_client_id(trade.symbol,cid)
                    except Exception:found=None
                    if not self.active_for(client,trade,found,record['price'],remaining_qty):
                        return False,'Nuevo SL sin ID; anterior NO cancelado, CID conservado'
                    new_id=found.get('algoId') or found.get('orderId')
                    record['new_id']=new_id;self._write()
                new = self.query(client, trade.market_type, trade.symbol, new_id)
                if not self.active_for(client, trade, new, record['price'], record.get('qty', remaining_qty)):
                    return (False, 'Nuevo SL no verificado activo; anterior NO cancelado')
            if old_id and str(old_id) != str(new_id):
                record['state'] = 'CANCEL_UNKNOWN'
                self._write()
                try:
                    cancel = client.cancel_algo_order if trade.market_type == 'FUTURES' else client.cancel_order
                    cancel(trade.symbol, old_id)
                except Exception:
                    pass
                old_state = order_status(self.query(client, trade.market_type, trade.symbol, old_id))
                new_checked = self.query(client, trade.market_type, trade.symbol, new_id)
                new_state = order_status(new_checked)
                if old_state not in TERMINAL or not self.active_for(client, trade, new_checked, record['price'], record.get('qty', remaining_qty)):
                    return (False, f'Transición incierta old={old_state}, new={new_state}; ambos IDs conservados')
            trade.sl_order_id = new_id
            trade.exchange_stop_price = trade._exchange_sl = float(record['price'])
            record.update(old_id=new_id, new_id=None, state='ACTIVE', updated=time.time())
            self._write()
            return (True, 'SL activo y anterior terminal verificados')

    def ids_for(self, trade):
        with self._lock:
            record = self._records.get(trade.id, {})
            ids = {x for x in (record.get('old_id'), record.get('new_id'), trade.sl_order_id) if x}
            return ids | set(record.get('cleanup_ids', []))

    def has_uncertain(self, symbol, market):
        with self._lock:
            return any((r.get('symbol') == symbol and r.get('market') == market and (r.get('state') == 'FLAT_CLEANUP_PENDING') for r in self._records.values()))

    def mark_flat_cleanup(self, trade, ids):
        with self._lock:
            record = self._records.setdefault(trade.id, {'symbol': trade.symbol, 'market': trade.market_type})
            record.update(state='FLAT_CLEANUP_PENDING', cleanup_ids=list(ids))
            self._write()

    def forget(self, trade):
        with self._lock:
            record = self._records.get(trade.id, {})
            if record.get('state') in {'CREATING', 'NEW_UNKNOWN'} and (not record.get('new_id')):
                record['state'] = 'FLAT_CLEANUP_PENDING'
                self._write()
                return False
            self._records.pop(trade.id, None)
            self._write()
            return True

    def cleanup_flat(self, clients, open_ids):
        with self._lock:
            if not any((r.get('state') == 'FLAT_CLEANUP_PENDING' for r in self._records.values())):
                return
            for key, r in list(self._records.items()):
                if key in open_ids or r.get('state') != 'FLAT_CLEANUP_PENDING':
                    continue
                client = clients.get(r['market'])
                if client is None:
                    continue
                r.setdefault('updated', time.time())  # sin hora conocida, la espera empieza ahora
                try:
                    if r['market'] == 'FUTURES':
                        positions = client.get_position_risk(r['symbol'])
                        if positions is None or any((abs(float(p.get('positionAmt', 0))) > 1e-12 for p in positions)):
                            continue
                    ids = set(r.get('cleanup_ids', [])) | {x for x in (r.get('old_id'), r.get('new_id')) if x}
                    if r.get('client_order_id') and (not r.get('new_id')):
                        method = client.get_algo_order_by_client_id if r['market'] == 'FUTURES' else client.get_order_by_client_id
                        found = method(r['symbol'], r['client_order_id'])
                        if isinstance(found, dict):
                            ids.add(found.get('algoId') or found.get('orderId'))
                        elif not never_accepted(client, r.get('updated')):
                            continue
                    clean = True
                    for oid in ids:
                        cancel = client.cancel_algo_order if r['market'] == 'FUTURES' else client.cancel_order
                        cancel(r['symbol'], oid)
                        # Binance deja de devolver las canceladas sin fills a los 3 días: tampoco están activas.
                        if order_status(self.query(client, r['market'], r['symbol'], oid)) not in TERMINAL and not never_accepted(client, r.get('updated')):
                            clean = False
                    if clean:
                        self._records.pop(key, None)
                except Exception:
                    continue
            self._write()


    def _replace_spot(self,client,trade,desired_price,remaining_qty):
        with self._lock:
            price=client.adjust_price(desired_price,client.get_tick_size(trade.symbol))
            if not math.isfinite(price) or price<=0 or remaining_qty<=0:return False,'SL SPOT inválido'
            record=self._records.get(trade.id,{})
            old=record.get('old_id') or trade.sl_order_id
            pending=record.get('state') in {'CREATING','NEW_UNKNOWN','REPLACE_UNKNOWN','CANCEL_UNKNOWN'}
            if pending:
                cid=record['client_order_id']
                new=client.get_order(trade.symbol,record['new_id']) if record.get('new_id') else client.get_order_by_client_id(trade.symbol,cid)
                if not self.active_for(client,trade,new,record['price'],record.get('qty',remaining_qty)):
                    if new is None and not record.get('new_id') and never_accepted(client,record.get('updated')):
                        record['state']='REJECTED';self._write()
                        return False,'El SL pedido no llegó a Binance; se volverá a intentar'
                    return False,'Intent SPOT previo no verificable; conservar CID y NO reenviar'
                new_id=new.get('orderId')
            else:
                known=self.query(client,'SPOT',trade.symbol,old) if old else None
                if old and not isinstance(known,dict):return False,'SL SPOT previo desconocido; no reemplazar'
                from auto_trader import _extract_fill_qty
                if known and _extract_fill_qty(known)>0:return False,'SL SPOT tiene fill; conciliar antes de reemplazar'
                cid='cbs_sl_'+uuid.uuid4().hex[:24]
                record={'symbol':trade.symbol,'market':'SPOT','old_id':old,'price':price,'qty':remaining_qty,
                        'client_order_id':cid,'new_id':None,'state':'CREATING','updated':time.time()}
                self._records[trade.id]=record;self._write()
                try:
                    if known and order_status(known) in ACTIVE:
                        response=client.cancel_replace_spot_stop(trade.symbol,old,'SELL' if trade.side=='BUY' else 'BUY',remaining_qty,price,cid)
                        result=response.get('newOrderResponse') if isinstance(response,dict) else None
                    else:result=client.place_stop_market_order(trade.symbol,'SELL' if trade.side=='BUY' else 'BUY',price,remaining_qty,client_order_id=cid)
                except Exception:result=None
                write_error=dict(client.last_error or {})
                new_id=(result or {}).get('orderId')
                record.update(new_id=new_id,state='REPLACE_UNKNOWN');self._write()
                new=self.query(client,'SPOT',trade.symbol,new_id) if new_id else client.get_order_by_client_id(trade.symbol,cid)
                if not self.active_for(client,trade,new,price,remaining_qty):
                    outcome=write_error.get('operation_results',{})
                    rejected=(outcome.get('newOrderResult') in {'FAILURE','NOT_ATTEMPTED'} and not write_error.get('result_unknown')) or (not outcome and write_error.get('kind')=='binance_http' and 400<=int(write_error.get('status') or 0)<500 and write_error.get('status') not in {418,429} and not write_error.get('result_unknown'))
                    if rejected:
                        record['state']='REJECTED';self._write()
                        old_checked=self.query(client,'SPOT',trade.symbol,old) if old else None
                        if old_checked and order_status(old_checked) in TERMINAL and _extract_fill_qty(old_checked)<=0:
                            fallback=float(getattr(trade,'exchange_stop_price',0) or trade.stop_loss)
                            restored,why=self._replace_spot(client,trade,fallback,remaining_qty)
                            return False,'Nuevo SL rechazado; '+('SL anterior restaurado' if restored else 'protección pendiente: '+why)
                    elif isinstance(new,dict) and order_status(new) in TERMINAL:
                        record['state']='REJECTED';self._write()
                    return False,'Reemplazo SPOT no activo: consultar ambas patas, no asumir atomicidad ni reenviar'
                new_id=new.get('orderId')
            if old and str(old)!=str(new_id):
                old_checked=self.query(client,'SPOT',trade.symbol,old)
                new_checked=self.query(client,'SPOT',trade.symbol,new_id)
                if order_status(old_checked) not in TERMINAL or not self.active_for(client,trade,new_checked,record['price'],record['qty']):
                    return False,'Dos patas SPOT no reconciliadas; conservar ambos IDs'
            trade.sl_order_id=new_id;trade.exchange_stop_price=trade._exchange_sl=float(record['price'])
            record.update(old_id=new_id,new_id=None,state='ACTIVE',updated=time.time());self._write()
            return True,'Stop SPOT activo y previo terminal; BASE liberada por Binance'


    def has_any_uncertain(self):
        with self._lock:
            return any(r.get('state') in {'CREATING','NEW_UNKNOWN','REPLACE_UNKNOWN','CANCEL_UNKNOWN','FLAT_CLEANUP_PENDING'} for r in self._records.values())

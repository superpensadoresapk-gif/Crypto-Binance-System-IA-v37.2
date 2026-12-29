"""
execution/binance_executor.py
─────────────────────────────
Mapea el JSON de salida de la IA (Trader Cuantitativo) a llamadas nativas de Binance.

Acciones soportadas (campo "accion" del JSON):
  COMPRA_LIMITE   → LIMIT BUY  (Maker, GTC)
  VENTA_LIMITE    → LIMIT SELL (Maker, GTC)
  COMPRA_MERCADO  → MARKET BUY  (Taker — solo altcoins / breakouts)
  VENTA_MERCADO   → MARKET SELL (Taker — cierre de emergencia)
  SIN_ACCION      → No-op

Para cada operación coloca automáticamente:
  - Stop Loss  → STOP_MARKET (Futures) / STOP_LOSS_LIMIT (Spot)
  - Take Profit → TAKE_PROFIT_MARKET (Futures) / LIMIT opuesto (Spot)

Uso:
    from execution.binance_executor import BinanceExecutor, ExecutionResult

    executor = BinanceExecutor(spot_client, futures_client)
    result   = executor.execute(ai_json_dict, usdt_per_trade=10.0)
    if result.ok:
        print(result.order_id, result.filled_price)
    else:
        print(result.error)
"""
from __future__ import annotations
import logging
from dataclasses import dataclass, field
from typing import Optional, Dict, Any
from utils.binance_precision import PrecisionFormatter
logger = logging.getLogger('BinanceExecutor')
PRIORITY_PAIRS = {'BTCUSDT', 'ETHUSDT'}
LIMIT_ACTIONS = {'COMPRA_LIMITE', 'VENTA_LIMITE'}
MARKET_ACTIONS = {'COMPRA_MERCADO', 'VENTA_MERCADO'}
SELL_ACTIONS = {'VENTA_LIMITE', 'VENTA_MERCADO'}

def _executed_quantity(order: Optional[Dict[str, Any]]) -> float:
    if not isinstance(order, dict):
        return 0.0
    try:
        return max(0.0, float(order.get('executedQty') or order.get('cumQty') or 0.0))
    except (TypeError, ValueError):
        return 0.0

def _average_fill_price(order: Optional[Dict[str, Any]], fallback: float) -> float:
    if not isinstance(order, dict):
        return fallback
    for key in ('avgPrice', 'price'):
        try:
            value = float(order.get(key) or 0.0)
            if value > 0:
                return value
        except (TypeError, ValueError):
            pass
    fills = order.get('fills') or []
    try:
        qty = sum((float(fill.get('qty', 0) or 0) for fill in fills))
        quote = sum((float(fill.get('qty', 0) or 0) * float(fill.get('price', 0) or 0) for fill in fills))
        if qty > 0 and quote > 0:
            return quote / qty
    except (TypeError, ValueError, AttributeError):
        pass
    return fallback

@dataclass
class ExecutionResult:
    ok: bool
    symbol: str
    action: str
    order_id: Optional[int] = None
    filled_price: Optional[float] = None
    quantity: Optional[float] = None
    sl_order_id: Optional[int] = None
    tp1_order_id: Optional[int] = None
    tp2_order_id: Optional[int] = None
    error: Optional[str] = None
    raw_orders: Dict[str, Any] = field(default_factory=dict)

class BinanceExecutor:
    """
    Transforma un dict JSON de la IA en órdenes reales de Binance.

    Args:
        spot_client:    BinanceClient con market_type="SPOT"
        futures_client: BinanceClient con market_type="FUTURES"
    """

    def __init__(self, spot_client, futures_client):
        self._spot = spot_client
        self._futures = futures_client
        self._fmt_spot = PrecisionFormatter(spot_client)
        self._fmt_futures = PrecisionFormatter(futures_client)

    def execute(self, ai_signal: Dict[str, Any], usdt_per_trade: float=10.0, market_type: str='FUTURES', leverage: int=1) -> ExecutionResult:
        """
        Ejecuta el JSON de la IA.

        Args:
            ai_signal:      Dict parseado del JSON que devuelve la IA.
            usdt_per_trade: Capital USDT a arriesgar en la operación.
            market_type:    "FUTURES" (default) o "SPOT".

        Returns:
            ExecutionResult con estado completo.
        """
        action = str(ai_signal.get('accion', 'SIN_ACCION')).upper()
        symbol = str(ai_signal.get('activo', '')).upper()
        if action == 'SIN_ACCION' or not symbol:
            logger.info('SIN_ACCION para %s — no se envía ninguna orden.', symbol)
            return ExecutionResult(ok=True, symbol=symbol, action=action)
        use_futures = market_type.upper() == 'FUTURES'
        client = self._futures if use_futures else self._spot
        fmt = self._fmt_futures if use_futures else self._fmt_spot
        entry_price = float(ai_signal.get('precio_entrada_limite') or 0.0)
        sl_price = float(ai_signal.get('stop_loss') or 0.0)
        tp1_price = float(ai_signal.get('take_profit_1') or 0.0)
        tp2_price = float(ai_signal.get('take_profit_2') or 0.0)
        ref_price = entry_price if entry_price > 0 else client.get_price(symbol)
        if not ref_price:
            return ExecutionResult(ok=False, symbol=symbol, action=action, error=f'No se pudo obtener precio de referencia para {symbol}')
        effective_notional = usdt_per_trade * (leverage if use_futures else 1)
        try:
            lot = client.get_lot_size(symbol)
            min_notional = float(lot.get('minNotional', '5.0') or '5.0')
            if effective_notional < min_notional:
                logger.info(f'🔄 [ADAPT-MIN] {symbol}: Ajustando notional de ${effective_notional:.2f} a ${min_notional:.2f}')
                effective_notional = min_notional
        except Exception:
            pass
        raw_qty = effective_notional / ref_price
        qty, price_fmt, valid, reason = fmt.prepare_order(symbol, raw_qty, entry_price if action in LIMIT_ACTIONS else None)
        if not valid:
            return ExecutionResult(ok=False, symbol=symbol, action=action, error=f'Validación de precisión fallida: {reason}')
        side = 'SELL' if action in SELL_ACTIONS else 'BUY'
        if not use_futures and side == 'SELL':
            return ExecutionResult(ok=False, symbol=symbol, action=action, error='SPOT no soporta posiciones cortas (SELL). Las operaciones SELL requieren FUTURES.')
        try:
            lot_check = client.get_lot_size(symbol)
            if not lot_check or not lot_check.get('stepSize'):
                return ExecutionResult(ok=False, symbol=symbol, action=action, error=f'símbolo {symbol} no listado o no operable en {market_type} (invalid symbol)')
        except Exception as sym_err:
            logger.warning('Error validando símbolo %s en %s: %s', symbol, market_type, sym_err)
        if qty <= 0 and usdt_per_trade > 0 and (ref_price > 0):
            try:
                lot = client.get_lot_size(symbol)
                step = float(lot.get('stepSize', '0.001'))
                min_notional = float(lot.get('minNotional', 5.0) or 5.0)
                if step > 0 and step * ref_price >= min_notional:
                    qty = step
                    logger.info(f'⚡ [PRECISION-FIX] {symbol}: qty ajustada de 0 a lote mínimo {step} (notional={step * ref_price:.2f})')
                elif step > 0:
                    logger.warning(f'[PRECISION-FIX] {symbol}: lote mínimo {step} tiene notional {step * ref_price:.2f} < minNotional {min_notional:.2f} — no rescatado')
            except Exception:
                pass
        if qty <= 0:
            return ExecutionResult(ok=False, symbol=symbol, action=action, error='cantidad calculada = 0; revisar minNotional, precio y stepSize')
        logger.info('Ejecutando %s %s | side=%s qty=%.6f price=%.4f', action, symbol, side, qty, ref_price)
        if sl_price <= 0:
            return ExecutionResult(ok=False, symbol=symbol, action=action, error='Stop Loss obligatorio para enviar una orden ejecutable')
        entry_order = None
        try:
            if action in LIMIT_ACTIONS:
                if price_fmt is None or price_fmt <= 0:
                    return ExecutionResult(ok=False, symbol=symbol, action=action, error='precio_entrada_limite requerido para LIMIT')
                entry_order = client.place_limit_order(symbol, side, qty, price_fmt)
            elif action in MARKET_ACTIONS:
                entry_order = client.place_market_order(symbol, side, quantity=qty)
            else:
                return ExecutionResult(ok=False, symbol=symbol, action=action, error=f'Acción desconocida: {action}')
        except Exception as exc:
            return ExecutionResult(ok=False, symbol=symbol, action=action, error=f'Excepción al colocar orden de entrada: {exc}')
        if not entry_order:
            return ExecutionResult(ok=False, symbol=symbol, action=action, error=f'Binance no retornó orden — {client.last_error}')
        order_id = entry_order.get('orderId')
        entry_state = str(entry_order.get('status', '')).upper()
        executed_qty = _executed_quantity(entry_order)
        if order_id and entry_state != 'FILLED':
            try:
                latest = client.get_order(symbol, int(order_id))
                if isinstance(latest, dict):
                    entry_order = latest
                    entry_state = str(latest.get('status', entry_state)).upper()
                    executed_qty = _executed_quantity(latest)
                if action in LIMIT_ACTIONS and entry_state in {'NEW', 'PARTIALLY_FILLED'}:
                    client.cancel_order(symbol, int(order_id))
                    latest = client.get_order(symbol, int(order_id))
                    if isinstance(latest, dict):
                        entry_order = latest
                        entry_state = str(latest.get('status', entry_state)).upper()
                        executed_qty = _executed_quantity(latest)
            except Exception as exc:
                return ExecutionResult(ok=False, symbol=symbol, action=action, order_id=order_id, error=f'Estado/fill de entrada incierto; no se colocaron protecciones: {exc}', raw_orders={'entry': entry_order})
        if executed_qty <= 0 or entry_state not in {'FILLED', 'PARTIALLY_FILLED', 'CANCELED', 'EXPIRED'}:
            return ExecutionResult(ok=False, symbol=symbol, action=action, order_id=order_id, error=f"Entrada no ejecutada o fill no verificable (status={entry_state or 'UNKNOWN'}); revisar exchange", raw_orders={'entry': entry_order})
        qty = fmt.format_quantity(symbol, executed_qty)
        if qty <= 0:
            return ExecutionResult(ok=False, symbol=symbol, action=action, order_id=order_id, error='Cantidad ejecutada quedó en cero al aplicar stepSize; requiere reconciliación', raw_orders={'entry': entry_order})
        filled_price = _average_fill_price(entry_order, ref_price)
        result = ExecutionResult(ok=True, symbol=symbol, action=action, order_id=order_id, filled_price=filled_price, quantity=qty, raw_orders={'entry': entry_order})
        if sl_price > 0:
            sl_side = 'BUY' if side == 'SELL' else 'SELL'
            sl_price_fmt = fmt.format_price(symbol, sl_price)
            try:
                sl_order = client.place_stop_market_order(symbol, sl_side, sl_price_fmt, qty)
                if sl_order:
                    result.sl_order_id = sl_order.get('orderId') or sl_order.get('algoId')
                    result.raw_orders['sl'] = sl_order
                else:
                    logger.warning('%s: Stop Loss NO colocado — %s', symbol, client.last_error)
            except Exception as exc:
                logger.error('%s: error al colocar SL: %s', symbol, exc)
        if not result.sl_order_id:
            logger.critical('%s: entrada aceptada pero SL no confirmado; cierre de emergencia', symbol)
            close_response = None
            try:
                if use_futures:
                    close_response = client.close_position(symbol, side, qty)
                else:
                    close_response = client.place_market_order(symbol, 'SELL', quantity=qty)
            except Exception as exc:
                logger.critical('%s: resultado del cierre de emergencia desconocido: %s', symbol, exc)
            result.raw_orders['emergency_close'] = close_response
            verification = {'state': 'UNKNOWN', 'order_ack': False}
            verifier = getattr(client, 'verify_emergency_close', None)
            if use_futures and callable(verifier):
                try:
                    verification = verifier(symbol, side, close_response)
                except Exception as exc:
                    logger.warning('%s: no se pudo verificar posición tras cierre: %s', symbol, exc)
            if not isinstance(verification, dict):
                verification = {'state': 'UNKNOWN', 'order_ack': False}
            result.raw_orders['emergency_close_verification'] = verification
            close_state = str(verification.get('state', 'UNKNOWN')).upper()
            if close_state == 'FLAT':
                close_note = 'orden de cierre aceptada y posición verificada plana' if verification.get('order_ack') else 'posición verificada plana, pero acuse del cierre no confirmado (posible cierre concurrente)'
            elif close_state == 'SIMULATED':
                close_note = 'cierre FILLED solo en ledger DEMO local; no verifica Binance'
            elif close_state == 'OPEN':
                close_note = 'cierre aceptado pero la posición sigue abierta' if verification.get('order_ack') else 'posición sigue abierta y acuse del cierre no confirmado'
            else:
                close_note = 'estado del cierre/posición desconocido; revisar Binance'
            logger.critical('%s: emergencia %s, ack=%s orderId=%s status=%s', symbol, close_state, verification.get('order_ack'), verification.get('order_id'), verification.get('order_status'))
            return ExecutionResult(ok=False, symbol=symbol, action=action, order_id=order_id, filled_price=filled_price, quantity=qty, error=f'Entrada aceptada pero no se confirmó el Stop Loss; {close_note}', raw_orders=result.raw_orders)
        half_qty = fmt.format_quantity(symbol, qty / 2.0)
        if half_qty <= 0:
            result.raw_orders['tp_warning'] = 'qty/2 bajo minQty tras stepSize; revisar distribución TP'
        if tp1_price > 0 and half_qty > 0:
            tp_side = 'SELL' if side == 'BUY' else 'BUY'
            tp1_fmt = fmt.format_price(symbol, tp1_price)
            try:
                if use_futures:
                    tp1_order = client.place_conditional_market_order(symbol, tp_side, 'TAKE_PROFIT_MARKET', tp1_fmt, half_qty)
                else:
                    tp1_order = client.place_limit_order(symbol, tp_side, half_qty, tp1_fmt)
                if tp1_order:
                    result.tp1_order_id = tp1_order.get('orderId') or tp1_order.get('algoId')
                    result.raw_orders['tp1'] = tp1_order
            except Exception as exc:
                logger.error('%s: error al colocar TP1: %s', symbol, exc)
        if tp2_price > 0 and half_qty > 0:
            tp2_fmt = fmt.format_price(symbol, tp2_price)
            try:
                if use_futures:
                    tp2_order = client.place_conditional_market_order(symbol, tp_side, 'TAKE_PROFIT_MARKET', tp2_fmt, half_qty)
                else:
                    tp2_order = client.place_limit_order(symbol, tp_side, half_qty, tp2_fmt)
                if tp2_order:
                    result.tp2_order_id = tp2_order.get('orderId') or tp2_order.get('algoId')
                    result.raw_orders['tp2'] = tp2_order
            except Exception as exc:
                logger.error('%s: error al colocar TP2: %s', symbol, exc)
        logger.info('%s ejecutado OK — entry_id=%s sl_id=%s tp1_id=%s tp2_id=%s', symbol, order_id, result.sl_order_id, result.tp1_order_id, result.tp2_order_id)
        return result

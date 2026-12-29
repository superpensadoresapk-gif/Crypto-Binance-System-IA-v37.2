"""PAPER explícito y persistente. NO es Binance Demo ni ejecución verificada.

MARKET usa una cotización pública muestreada más slippage estimado. LIMIT solo
llena cuando una cotización cruza su precio; sin tick histórico/libro de órdenes.
Las protecciones son LOCALES y las ejecuta AutoTrader: este ledger no crea un
segundo gestor que cierre simultáneamente. Sin precio o ID conocido no hay fill.
La contabilidad de cashflows tiene un único propietario: AutoTrader.
"""
from __future__ import annotations

import copy
import json
import logging
import math
import os
import threading
import time
from datetime import datetime, timezone
from typing import Optional
from persistence import atomic_json_write

logger = logging.getLogger("DemoLedger")
_DATA_DIR = os.environ.get("CRYPTO_BOT_DATA_DIR") or os.path.join(os.path.dirname(__file__), "Datos")
ACCOUNT_FILE = os.path.join(_DATA_DIR, "account_balance_paper.json")
ORDERS_FILE = os.path.join(_DATA_DIR, "paper_orders.json")
TRADES_FILE = os.path.join(_DATA_DIR, "trades_binance_paper.json")
PENDING_FILE = os.path.join(_DATA_DIR, "pending_entries_paper.json")
_lock = threading.RLock()
_order_counter = time.time_ns() // 1000
COMMISSION_SPOT_TAKER = .001
COMMISSION_FUTURES_TAKER = .0005


def _load():
    if not os.path.exists(ORDERS_FILE):
        return {"version": 2, "backend": "PAPER", "orders": {}}
    with open(ORDERS_FILE, encoding="utf-8") as stream:
        state = json.load(stream)
    if state.get("version") != 2 or not isinstance(state.get("orders"), dict):
        raise ValueError("Ledger PAPER incompatible/corrupto; no se reinicia automáticamente")
    return state


def _save(state):
    state["updated"] = datetime.now(timezone.utc).isoformat()
    atomic_json_write(ORDERS_FILE, state)


def _next_order_id():
    global _order_counter
    _order_counter = max(_order_counter + 1, time.time_ns() // 1000)
    return _order_counter


def _valid(symbol, side, quantity, price):
    try:
        return (bool(symbol) and side in {"BUY", "SELL"}
                and all(math.isfinite(float(x)) and float(x) > 0 for x in (quantity, price)))
    except (ValueError, TypeError):
        return False


def _positions(state, market_type="FUTURES"):
    amounts, costs = {}, {}
    for order in state["orders"].values():
        if order.get("market_type") != market_type:
            continue
        quantity = float(order.get("executedQty", 0))
        if not quantity:
            continue
        key = order["symbol"]
        delta = quantity if order["side"] == "BUY" else -quantity
        old = amounts.get(key, 0.0)
        if not order.get("reduceOnly") and (old == 0 or old*delta > 0):
            costs[key] = (abs(old)*costs.get(key, 0) + quantity*float(order["avgPrice"])) / (abs(old)+quantity)
        amounts[key] = old + delta
    return [{"symbol": key, "positionAmt": str(amount), "entryPrice": str(costs.get(key, 0)),
             "positionSide": "BOTH", "backend": "PAPER"}
            for key, amount in amounts.items() if abs(amount) > 1e-10]


def _fill(state, order, price, slippage_pct):
    side, qty = order["side"], float(order["origQty"])
    if order.get("reduceOnly"):
        position = next((x for x in _positions(state, order["market_type"]) if x["symbol"] == order["symbol"]), None)
        amount = float((position or {}).get("positionAmt", 0))
        if (side == "SELL" and amount <= 0) or (side == "BUY" and amount >= 0):
            order.update(status="REJECTED", rejectReason="NO_REDUCIBLE_POSITION")
            return order
        qty = min(qty, abs(amount))
    fill_price = price * (1 + slippage_pct/100 if side == "BUY" else 1-slippage_pct/100)
    if order["type"] == "LIMIT":
        limit = float(order["price"])
        fill_price = min(fill_price, limit) if side == "BUY" else max(fill_price, limit)
    rate = COMMISSION_FUTURES_TAKER if order["market_type"] == "FUTURES" else COMMISSION_SPOT_TAKER
    commission = qty * fill_price * rate
    order.update(status="FILLED", executedQty=str(qty), avgPrice=str(fill_price),
                 cummulativeQuoteQty=str(qty*fill_price), cumQuote=str(qty*fill_price),
                 updateTime=int(time.time()*1000),
                 fills=[{"price": str(fill_price), "qty": str(qty), "commission": str(commission),
                         "commissionAsset": "USDT"}], execution_estimated=True)
    return order


def _new(symbol, side, quantity, order_type, market_type, client_order_id=None, **extra):
    return {"orderId": _next_order_id(), "symbol": symbol, "side": side, "type": order_type,
            "status": "NEW", "origQty": str(quantity), "quantity": str(quantity),
            "executedQty": "0", "avgPrice": "0", "cummulativeQuoteQty": "0", "fills": [],
            "market_type": market_type, "backend": "PAPER", "exchange_verified": False,
            "clientOrderId": client_order_id or "", "time": int(time.time()*1000), **extra}


def read_balance(default: float = 100.0, asset: str = "USDT", *, available=True) -> Optional[float]:
    """Cero sigue siendo cero; un archivo corrupto devuelve desconocido, no dinero nuevo."""
    try:
        with _lock:
            if asset != "USDT":
                amount = 0.0
                for position in _positions(_load(), "SPOT"):
                    if position["symbol"] == asset + "USDT":
                        amount += float(position["positionAmt"])
                return max(0.0, amount)
            balance = float(default)
            if os.path.exists(ACCOUNT_FILE):
                with open(ACCOUNT_FILE, encoding="utf-8") as stream:
                    balance = float(json.load(stream)["account_balance"])
            cash = os.path.join(_DATA_DIR,"cash_ledger_paper.json")
            if os.path.exists(cash):
                with open(cash,encoding="utf-8") as stream:
                    balance = float(json.load(stream)["balance"])
            if not math.isfinite(balance):
                return None
            if not available:
                return balance
            reserved = 0.0
            if os.path.exists(TRADES_FILE):
                with open(TRADES_FILE, encoding="utf-8") as stream:
                    for trade in json.load(stream).get("open", []):
                        remaining = max(0, float(trade["quantity"]) - float(trade.get("qty_tp1_executed",0)) - float(trade.get("qty_tp2_executed",0)) - float(trade.get("qty_final_executed",0)))
                        lev = float(trade.get("leverage",1)) if trade["market_type"] == "FUTURES" else 1.0
                        reserved += remaining * float(trade["entry_price"]) / max(1,lev)
            if os.path.exists(PENDING_FILE):
                with open(PENDING_FILE, encoding="utf-8") as stream:
                    for entry in json.load(stream).get("entries", {}).values():
                        if not entry.get("registered_trade_id"):
                            reserved += float(entry.get("usdt_amount",0))
            return max(0, balance-reserved)
    except (OSError, ValueError, TypeError, KeyError) as exc:
        logger.error("Balance PAPER desconocido: %s", exc)
        return None


def simulate_market_fill(symbol, side, quantity, price, market_type="FUTURES", slippage_pct=.1,
                         reduce_only=False, client_order_id=None):
    side = str(side).upper()
    if not _valid(symbol, side, quantity, price) or not math.isfinite(float(slippage_pct)) or not 0 <= float(slippage_pct) < 100:
        return None
    with _lock:
        state = _load()
        if client_order_id:
            existing = next((x for x in state["orders"].values() if x.get("clientOrderId") == client_order_id), None)
            if existing:
                return copy.deepcopy(existing)
        order = _new(symbol, side, quantity, "MARKET", market_type, client_order_id, reduceOnly=bool(reduce_only))
        _fill(state, order, float(price), float(slippage_pct))
        state["orders"][str(order["orderId"])] = order
        _save(state)
        return copy.deepcopy(order)


def simulate_limit_order(symbol, side, quantity, price, reduce_only=False, *, market_type="FUTURES", client_order_id=None):
    side = str(side).upper()
    if not _valid(symbol, side, quantity, price):
        return None
    with _lock:
        state = _load()
        if client_order_id:
            existing = next((x for x in state["orders"].values() if x.get("clientOrderId") == client_order_id), None)
            if existing:
                return copy.deepcopy(existing)
        order = _new(symbol, side, quantity, "LIMIT", market_type, client_order_id,
                     price=str(price), timeInForce="GTC", reduceOnly=bool(reduce_only))
        state["orders"][str(order["orderId"])] = order
        _save(state)
        return copy.deepcopy(order)


def simulate_stop_market_order(symbol, side, stop_price, quantity, market_type="FUTURES", order_type="STOP_MARKET", client_order_id=None):
    side = str(side).upper()
    if not _valid(symbol, side, quantity, stop_price):
        return None
    with _lock:
        state = _load()
        order = _new(symbol, side, quantity, order_type, market_type, client_order_id,
                     stopPrice=str(stop_price), triggerPrice=str(stop_price), reduceOnly=True,
                     protection_source="LOCAL_AUTOTRADER", native_exchange_protection=False)
        if market_type == "FUTURES":
            order["algoId"] = order["orderId"]
        state["orders"][str(order["orderId"])] = order
        _save(state)
        return copy.deepcopy(order)


def simulate_get_order(symbol, order_id, current_price=None):
    with _lock:
        state = _load()
        order = state["orders"].get(str(order_id))
        if not order or order["symbol"] != symbol:
            return None
        if order["type"] == "LIMIT" and order["status"] == "NEW" and current_price is not None:
            price = float(current_price)
            limit = float(order["price"])
            if math.isfinite(price) and price > 0 and ((order["side"] == "BUY" and price <= limit) or (order["side"] == "SELL" and price >= limit)):
                _fill(state, order, price, float(os.getenv("PAPER_SLIPPAGE_PCT", ".1")))
                _save(state)
        return copy.deepcopy(order)


def simulate_get_order_by_client_id(symbol, client_order_id, current_price=None):
    with _lock:
        state = _load()
        order = next((x for x in state["orders"].values() if x["symbol"] == symbol and x.get("clientOrderId") == client_order_id), None)
        return simulate_get_order(symbol, order["orderId"], current_price) if order else None


def simulate_cancel(order_id, symbol=None):
    with _lock:
        state = _load()
        order = state["orders"].get(str(order_id))
        if not order or (symbol and order["symbol"] != symbol):
            return None
        if order["status"] in {"NEW", "PARTIALLY_FILLED"}:
            order.update(status="CANCELED", updateTime=int(time.time()*1000))
            _save(state)
        return copy.deepcopy(order)


def simulate_open_orders(symbol=None, *, algo=False, market_type=None):
    with _lock:
        return copy.deepcopy([x for x in _load()["orders"].values()
                              if x["status"] in {"NEW","PARTIALLY_FILLED"}
                              and (symbol is None or x["symbol"] == symbol)
                              and (market_type is None or x["market_type"] == market_type)
                              and (bool(x.get("algoId")) == algo)])


def simulate_leverage(symbol, leverage):
    if not symbol or not 1 <= int(leverage) <= 10:
        return None
    return {"symbol": symbol, "leverage": int(leverage), "backend": "PAPER"}


def simulate_margin_type(symbol, margin_type="ISOLATED"):
    return {"symbol": symbol, "marginType": margin_type, "code": 200, "backend": "PAPER"}


def simulate_close_position(symbol, side, quantity, price=None, market_type="FUTURES"):
    close_side = "SELL" if str(side).upper() == "BUY" else "BUY"
    return simulate_market_fill(symbol, close_side, quantity, price, market_type,
                                slippage_pct=float(os.getenv("PAPER_SLIPPAGE_PCT", ".1")), reduce_only=True)


def simulate_account(market_type="SPOT"):
    balance = read_balance(available=False)
    free = read_balance()
    if balance is None or free is None:
        return None
    assets = [{"asset": "USDT", "free": str(free), "locked": str(max(0,balance-free)),
               "availableBalance": str(free), "walletBalance": str(balance)}]
    return {"balances": assets, "assets": assets, "totalWalletBalance": str(balance),
            "totalMarginBalance": str(balance), "availableBalance": str(free),
            "canTrade": free > 0, "accountType": "PAPER", "backend": "PAPER", "exchange_verified": False}


def simulate_open_positions():
    with _lock:
        return _positions(_load())

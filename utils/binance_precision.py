"""
utils/binance_precision.py
──────────────────────────
Validación y formateo de precisión de precio y cantidad para la API de Binance.

Evita el error más común:
  APIError(code=-1111): Precision is over the maximum defined for this asset.

Uso:
    from utils.binance_precision import PrecisionFormatter

    fmt = PrecisionFormatter(binance_client)
    qty   = fmt.format_quantity("BTCUSDT", 0.001234567)
    price = fmt.format_price("BTCUSDT", 64123.456789)
"""
from __future__ import annotations

import logging
import math
from decimal import Decimal, ROUND_DOWN
from typing import Optional, Tuple, Dict

logger = logging.getLogger("PrecisionFormatter")


# ── Helpers internos ──────────────────────────────────────────────────────────

def _step_precision(step: str) -> int:
    """Retorna el número de decimales que implica un stepSize / tickSize."""
    d = Decimal(step)
    if d >= 1:
        return 0
    return abs(d.normalize().as_tuple().exponent)


def _round_down(value: float, step: str) -> float:
    """Redondea *hacia abajo* al múltiplo de step más cercano (evita OVER_MAX)."""
    step_dec   = Decimal(str(step))
    value_dec  = Decimal(str(value))
    result     = (value_dec // step_dec) * step_dec
    decimals   = _step_precision(step)
    return float(result.quantize(Decimal("0." + "0" * decimals), rounding=ROUND_DOWN))


# ── Clase principal ───────────────────────────────────────────────────────────

class PrecisionFormatter:
    """
    Obtiene stepSize / tickSize / minQty / minNotional desde exchangeInfo de Binance
    (via BinanceClient.get_exchange_info / get_lot_size) y formatea cantidades y precios
    correctamente antes de enviarlos a la API.

    Los valores se cachean por símbolo durante la sesión para no saturar la API.
    """

    def __init__(self, client):
        """
        Args:
            client: instancia de BinanceClient (binance_client.py)
        """
        self._client = client
        # cache: symbol -> {step_size, tick_size, min_qty, min_notional}
        self._cache: Dict[str, Dict] = {}

    # ── Recuperación de info ──────────────────────────────────────────────────

    def _fetch_symbol_info(self, symbol: str) -> Dict:
        """Obtiene y cachea las reglas de precisión para un símbolo."""
        if symbol in self._cache:
            return self._cache[symbol]

        # Reutilizar get_lot_size del cliente existente (ya parsea exchangeInfo)
        lot = self._client.get_lot_size(symbol)
        if not lot:
            logger.warning("No se pudo obtener lot_size para %s; usando defaults seguros.", symbol)
            lot = {"stepSize": "0.001", "minQty": "0.001", "minNotional": "5.0"}

        # tick_size: lo obtenemos del exchangeInfo raw
        tick_size = self._fetch_tick_size(symbol)

        info = {
            "step_size":    lot.get("stepSize", "0.001"),
            "tick_size":    tick_size,
            "min_qty":      float(lot.get("minQty", 0.001)),
            "min_notional": float(lot.get("minNotional", 5.0)),
        }
        self._cache[symbol] = info
        return info

    def _fetch_tick_size(self, symbol: str) -> str:
        """Extrae el tickSize del filtro PRICE_FILTER de exchangeInfo."""
        try:
            ei = self._client.get_exchange_info()
            if not ei:
                return "0.01"
            symbols_list = ei.get("symbols", [])
            for s in symbols_list:
                if s.get("symbol") != symbol:
                    continue
                for f in s.get("filters", []):
                    if f.get("filterType") == "PRICE_FILTER":
                        return f.get("tickSize", "0.01")
            return "0.01"
        except Exception as exc:
            logger.warning("tick_size fetch error para %s: %s", symbol, exc)
            return "0.01"

    def invalidate(self, symbol: str) -> None:
        """Fuerza re-fetch en la próxima llamada (p.ej. tras cambio de mercado)."""
        self._cache.pop(symbol, None)

    # ── API pública ───────────────────────────────────────────────────────────

    def format_quantity(self, symbol: str, quantity: float) -> float:
        """
        Formatea la cantidad según stepSize del símbolo.
        Siempre redondea hacia abajo para no exceder el saldo disponible.

        Returns:
            float correctamente redondeado, o 0.0 si queda bajo min_qty.
        """
        info = self._fetch_symbol_info(symbol)
        qty  = _round_down(quantity, info["step_size"])
        if qty < info["min_qty"]:
            logger.warning(
                "%s: qty calculada %.8f es menor que min_qty %.8f → retornando 0",
                symbol, qty, info["min_qty"],
            )
            return 0.0
        return qty

    def format_price(self, symbol: str, price: float) -> float:
        """
        Formatea el precio según tickSize del símbolo.
        v36.2.2.61: Delegar en BinanceClient.adjust_price para máxima coherencia.
        """
        info = self._fetch_symbol_info(symbol)
        if hasattr(self._client, "adjust_price"):
            return self._client.adjust_price(price, info["tick_size"])
        return _round_down(price, info["tick_size"])

    def validate_notional(self, symbol: str, quantity: float, price: float) -> Tuple[bool, str]:
        """
        Verifica que quantity * price >= min_notional.

        Returns:
            (ok: bool, motivo: str)
        """
        info     = self._fetch_symbol_info(symbol)
        notional = quantity * price
        if notional < info["min_notional"]:
            return False, (
                f"Notional {notional:.4f} USDT < mínimo {info['min_notional']} USDT "
                f"para {symbol}"
            )
        return True, "ok"

    def get_symbol_info(self, symbol: str) -> Dict:
        """Retorna el dict completo de info de precisión para un símbolo."""
        return self._fetch_symbol_info(symbol)

    def prepare_order(
        self,
        symbol: str,
        quantity: float,
        price: Optional[float] = None,
    ) -> Tuple[float, Optional[float], bool, str]:
        """
        Formatea cantidad y precio juntos y valida el notional.

        Returns:
            (qty_fmt, price_fmt, valid, motivo)
        """
        qty_fmt   = self.format_quantity(symbol, quantity)
        price_fmt = self.format_price(symbol, price) if price is not None else None

        if qty_fmt == 0.0:
            return 0.0, price_fmt, False, "quantity por debajo del mínimo tras formateo"

        if price_fmt is not None:
            ok, msg = self.validate_notional(symbol, qty_fmt, price_fmt)
        else:
            # Para MARKET orders usamos el precio actual como referencia aproximada
            ok, msg = True, "ok (MARKET order, notional no verificado localmente)"

        return qty_fmt, price_fmt, ok, msg

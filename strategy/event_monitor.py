"""
strategy/event_monitor.py
─────────────────────────
Monitor de eventos de mercado — Ciclo de 3 Crypto (100% ciego al reloj).

FILOSOFÍA (Documento Maestro):
  El sistema es 100% ciego al reloj. NO hay sesiones Asia/Londres/NY.
  El mercado cripto es 24/7 y se mueve por TRES FASES de ciclo de liquidez:

  FASE 1 — COMPRESIÓN/ACUMULACIÓN
    Detección: ADX < 20 Y RVOL < 0.8×
    Regla: ⛔ BLOQUEADO — el motor descarta cualquier par en esta fase.

  FASE 2 — CAZA DE LIQUIDEZ / STOP HUNT
    Detección: smc_sweep (precio barrió HOD/LOD + mecha de rechazo + cierre opuesto)
    Regla: ✅ MONITOREAR — trampa del Market Maker, buscar patrón de entrada.

  FASE 3 — EXPANSIÓN / TENDENCIA VERDADERA
    Detección: smc_bos (ruptura de estructura) + RVOL sostenido > 1.0×
    Regla: ✅ ZONA DE ENTRADA — el MM empuja en dirección contraria a la trampa.

Tres filtros en cascada ANTES de elevar señal al LLM:
  Filtro 1 (Macro/FR)  — Funding rate extremo o nivel técnico clave
  Filtro 2 (Nivel)     — Precio en BB, VWAP o zona HOD/LOD
  Filtro 3 (Volumen)   — RVOL ≥ vol_multiplier (default 1.3×)
  Filtro 4 (Fase 1)    — Bloqueo duro si ADX<20 + RVOL<0.8 (compresión)
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Callable, Dict, List, Optional, Set, Tuple

import pandas as pd

logger = logging.getLogger("EventMonitor")

# ── Constantes de filtros ────────────────────────────────────────────────────
DEFAULT_POLL_INTERVAL   = 20
DEFAULT_VOL_MULTIPLIER  = 1.3
DEFAULT_BB_BAND_MULT    = 2.0
DEFAULT_FUNDING_THRESH  = 0.001
DEFAULT_VWAP_BAND_PCT   = 0.002

# Caché HOD/LOD/ADR: TTL en segundos (10 min)
_DAILY_CTX_TTL = 600


class EventMonitor:
    """
    Monitor de eventos Binance — filtros en cascada + Fase 1/2/3 Ciclo de 3.

    Args:
        spot_client / futures_client: BinanceClient.
        on_signal: Callback on_signal(symbol, data) invocado al pasar todos los filtros.
        poll_interval: Segundos entre sondeos por símbolo.
        vol_multiplier: Multiplicador para Filtro 3 (RVOL explosivo).
        bb_band_mult: σ para Bollinger Bands.
        funding_threshold: |FR| > umbral → alerta macro (Filtro 1 bypass).
        vwap_band_pct: ±% alrededor del VWAP para zona clave.
        kline_limit: Velas a descargar (≥ 50 recomendado).
        kline_interval: Intervalo de velas de trabajo ("5m", "15m").
    """

    def __init__(
        self,
        spot_client,
        futures_client,
        *,
        on_signal:         Callable[[str, Dict], None],
        poll_interval:     float = DEFAULT_POLL_INTERVAL,
        vol_multiplier:    float = DEFAULT_VOL_MULTIPLIER,
        bb_band_mult:      float = DEFAULT_BB_BAND_MULT,
        funding_threshold: float = DEFAULT_FUNDING_THRESH,
        vwap_band_pct:     float = DEFAULT_VWAP_BAND_PCT,
        kline_limit:       int   = 50,
        kline_interval:    str   = "5m",
    ):
        self._spot    = spot_client
        self._futures = futures_client
        self._on_signal         = on_signal
        self._poll_interval     = poll_interval
        self._vol_multiplier    = vol_multiplier
        self._bb_band_mult      = bb_band_mult
        self._funding_threshold = funding_threshold
        self._vwap_band_pct     = vwap_band_pct
        self._kline_limit       = kline_limit
        self._kline_interval    = kline_interval

        self._symbols: Set[str] = set()
        self._sym_lock  = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

        # Caché de contexto diario {symbol: (ts_expire, hod, lod, adr)}
        self._daily_ctx_cache: Dict[str, Tuple] = {}

    def set_clients(self, spot_client, futures_client) -> None:
        """Cambia de cuenta o de entorno sin reiniciar el monitor."""
        self._spot, self._futures = spot_client, futures_client

    # ── Gestión de símbolos ───────────────────────────────────────────────────

    def add_symbols(self, symbols: List[str]) -> None:
        with self._sym_lock:
            for s in symbols:
                self._symbols.add(s.upper())

    def remove_symbol(self, symbol: str) -> None:
        with self._sym_lock:
            self._symbols.discard(symbol.upper())

    def set_symbols(self, symbols: List[str]) -> None:
        with self._sym_lock:
            self._symbols = {s.upper() for s in symbols}

    # ── Ciclo de vida ─────────────────────────────────────────────────────────

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            logger.warning("EventMonitor ya está en ejecución.")
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._poll_loop, daemon=True, name="EventMonitor"
        )
        self._thread.start()
        logger.info(
            "EventMonitor iniciado — intervalo=%ss vol_mult=%.1f BB=%.1fσ",
            self._poll_interval, self._vol_multiplier, self._bb_band_mult,
        )

    def stop(self, timeout: float = 10.0) -> None:
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=timeout)
        logger.info("EventMonitor detenido.")

    # ── Loop principal ────────────────────────────────────────────────────────

    def _poll_loop(self) -> None:
        while not self._stop_event.is_set():
            with self._sym_lock:
                symbols = list(self._symbols)
            for symbol in symbols:
                if self._stop_event.is_set():
                    break
                try:
                    self._analyze_symbol(symbol)
                except Exception as exc:
                    logger.error("Error analizando %s: %s", symbol, exc, exc_info=True)
                time.sleep(0.5)
            self._stop_event.wait(self._poll_interval)

    # ── Análisis por símbolo ──────────────────────────────────────────────────

    def _analyze_symbol(self, symbol: str) -> None:
        # ── Klines de trabajo (Futures → SPOT fallback) ───────────────────────
        df = self._futures.get_klines(symbol, self._kline_interval, limit=self._kline_limit)
        if df is None or len(df) < 21:
            df = self._spot.get_klines(symbol, self._kline_interval, limit=self._kline_limit)
        if df is None or len(df) < 21:
            logger.debug("%s: datos insuficientes para análisis.", symbol)
            return

        close  = df["close"].astype(float)
        volume = df["volume"].astype(float)
        high   = df["high"].astype(float)
        low    = df["low"].astype(float)
        opens  = df["open"].astype(float)

        current_price  = float(close.iloc[-1])
        current_volume = float(volume.iloc[-1])

        # ── Indicadores base (BB, VWAP, volumen) ─────────────────────────────
        bb_upper, bb_lower, vwap = self._calc_indicators(close, high, low, volume)
        at_key_level = self._is_at_key_level(current_price, bb_upper, bb_lower, vwap)

        # ── Filtro 1: Funding Rate / Macro ────────────────────────────────────
        funding_rate = self._get_funding_rate(symbol)
        macro_alert  = funding_rate is not None and abs(funding_rate) > self._funding_threshold

        if not macro_alert and not at_key_level:
            logger.debug(
                "%s F1 FAIL: sin macro (FR=%.4f%%) y precio fuera de nivel clave.",
                symbol, (funding_rate or 0) * 100,
            )
            return

        # ── Filtro 3: Volumen Explosivo (RVOL) ────────────────────────────────
        sma_vol20 = float(volume.iloc[-21:-1].mean()) if len(volume) >= 21 else float(volume.mean())
        vol_ratio = current_volume / sma_vol20 if sma_vol20 > 0 else 0.0
        if vol_ratio < self._vol_multiplier:
            logger.debug(
                "%s F3 FAIL: RVOL %.2fx < %.1fx requerido.",
                symbol, vol_ratio, self._vol_multiplier,
            )
            return

        # ── Indicadores técnicos ──────────────────────────────────────────────
        ema5    = self._ema(close, 5)
        ema13   = self._ema(close, 13)
        ema50   = self._ema(close, 50)
        ema200  = self._ema(close, 200)
        rsi14   = self._rsi(close, 14)
        adx_val = self._adx(high, low, close, 14)
        atr14   = self._atr(high, low, close, 14)

        # v36.2.2.88: Filtro de Tendencia Macro (1h)
        # No permitir órdenes BUY si la tendencia macro (EMA200 en 1h) es bajista.
        # Obtenemos klines de 1h para el contexto macro
        df_1h = self._futures.get_klines(symbol, "1h", limit=50)
        if df_1h is None or len(df_1h) < 20:
            df_1h = self._spot.get_klines(symbol, "1h", limit=50)
        
        macro_trend = "NEUTRAL"
        if df_1h is not None and len(df_1h) >= 20:
            close_1h = df_1h["close"].astype(float)
            ema200_1h = self._ema(close_1h, 200) if len(close_1h) >= 200 else self._ema(close_1h, 50)
            if ema200_1h:
                macro_trend = "BULLISH" if close_1h.iloc[-1] > ema200_1h else "BEARISH"

        # ── FILTRO 4 — FASE 1 COMPRESIÓN: bloqueo duro ───────────────────────
        # Documento Maestro: "ADX < 20 Y RVOL < 0.8 → PROHIBIDO OPERAR"
        # Sistema 100% ciego al reloj; solo volumen + estructura determinan la fase.
        fase1_block = (adx_val is not None and adx_val < 20.0 and vol_ratio < 0.8)
        if fase1_block:
            logger.debug(
                "%s FASE_1_COMPRESION bloqueada: ADX=%.1f RVOL=%.2fx — mercado lateral.",
                symbol, adx_val, vol_ratio,
            )
            return

        # ── HOD / LOD / ADR desde contexto diario (1h klines + 1d klines) ────
        hod, lod, adr = self._get_daily_context(symbol, current_price)
        total_range   = hod - lod if hod > lod else 0.0
        adr_pct_used  = round(total_range / adr * 100, 1) if adr > 0 else 0.0
        near_hod      = current_price >= hod * 0.995 if hod > 0 else False
        near_lod      = current_price <= lod * 1.005 if lod > 0 else False

        # ── SMC_SWEEP — Caza de Liquidez / Stop Hunt (Fase 2) ────────────────
        # Documento: smc_sweep = precio barrió HOD/LOD + mecha de rechazo
        # + cerró en dirección contraria + pico de volumen (RVOL > 1.2×)
        smc_sweep, sweep_hint, sweep_dir = self._calc_smc_sweep(
            high, low, close, opens, hod, lod, atr14, current_price, vol_ratio
        )

        # ── SMC_BOS — Ruptura de Estructura / Break of Structure (Fase 3) ─────
        # Documento: ruptura del máximo/mínimo anterior en 5m + volumen sostenido
        smc_bos, bos_hint, bos_dir = self._calc_smc_bos(high, low, close, vol_ratio)

        # ── Clasificación de Fase del Ciclo ───────────────────────────────────
        if smc_bos:
            fase_ciclo = "FASE_3_EXPANSION"
            fase_label = "Fase 3 — Expansión (BOS confirmado, entrada válida)"
        elif smc_sweep:
            fase_ciclo = "FASE_2_STOP_HUNT"
            fase_label = "Fase 2 — Caza de Liquidez (Sweep detectado, buscar patrón)"
        else:
            fase_ciclo = "TRANSICION"
            fase_label = "Transición (sin BOS ni Sweep claro aún)"

        # ── Patrones de velas (M/W, RRT) ─────────────────────────────────────
        pattern_hint, pattern_flag = self._detect_patterns(
            opens, high, low, close, atr14
        )

        # ── Motivo / Reason parts ─────────────────────────────────────────────
        reason_parts: List[str] = []
        if macro_alert:
            reason_parts.append(f"Funding extremo: {(funding_rate or 0)*100:.3f}%")
        if current_price >= bb_upper * 0.998:
            reason_parts.append("BB Superior")
        elif current_price <= bb_lower * 1.002:
            reason_parts.append("BB Inferior")
        if vwap and abs(current_price - vwap) / vwap < self._vwap_band_pct:
            reason_parts.append(f"Zona VWAP ({vwap:.4f})")
        reason_parts.append(f"RVOL {vol_ratio:.1f}x")
        reason_parts.append(fase_label)
        if smc_sweep:
            reason_parts.append(sweep_hint)
        if smc_bos:
            reason_parts.append(bos_hint)

        signal_data = {
            "symbol":       symbol,
            "price":        current_price,
            "bb_upper":     round(bb_upper, 8),
            "bb_lower":     round(bb_lower, 8),
            "vwap":         round(vwap, 8) if vwap else None,
            "volume":       current_volume,
            "vol_ratio":    round(vol_ratio, 3),
            "funding_rate": funding_rate,
            "macro_alert":  macro_alert,
            "macro_trend":  macro_trend, # v36.2.2.88
            "reason":       " | ".join(reason_parts),
            # ── Ciclo de 3 Crypto — Fase y SMC ──────────────────────────────
            "fase_ciclo":   fase_ciclo,
            "fase_label":   fase_label,
            "smc_sweep":    1.0 if smc_sweep else 0.0,
            "smc_bos":      1.0 if smc_bos else 0.0,
            "sweep_hint":   sweep_hint,
            "sweep_dir":    sweep_dir,      # "BUY" | "SELL" | "NONE"
            "bos_hint":     bos_hint,
            "bos_dir":      bos_dir,        # "BUY" | "SELL" | "NONE"
            "pattern_hint": pattern_hint,
            "pattern_flag": pattern_flag,
            # ── Contexto de precio del día (1h klines) ───────────────────────
            "hod":          round(hod, 8),
            "lod":          round(lod, 8),
            "near_hod":     near_hod,
            "near_lod":     near_lod,
            "adr":          round(adr, 8),
            "adr_pct_used": adr_pct_used,
            # ── Indicadores técnicos ─────────────────────────────────────────
            "ema5":         round(ema5,    8) if ema5    else "N/D",
            "ema13":        round(ema13,   8) if ema13   else "N/D",
            "ema50":        round(ema50,   8) if ema50   else "N/D",
            "ema200":       round(ema200,  8) if ema200  else "N/D",
            "rsi":          round(rsi14,   2) if rsi14   else "N/D",
            "adx":          round(adx_val, 2) if adx_val else "N/D",
            "atr":          round(atr14,   8) if atr14   else "N/D",
            "df":           df,
        }

        logger.info(
            "✅ %s setup detectado [%s] — %s",
            symbol, fase_ciclo, signal_data["reason"],
        )
        try:
            self._on_signal(symbol, signal_data)
        except Exception as exc:
            logger.error("on_signal callback error para %s: %s", symbol, exc, exc_info=True)

    # ── Contexto diario cacheado (HOD / LOD / ADR) ───────────────────────────

    def _get_daily_context(
        self, symbol: str, fallback_price: float
    ) -> Tuple[float, float, float]:
        """
        Devuelve (HOD, LOD, ADR) usando klines de 1h (últimas 24h) y 1d (últimos 7d).
        Resultado cacheado 10 minutos para minimizar llamadas a la API.
        """
        now = time.monotonic()
        cached = self._daily_ctx_cache.get(symbol)
        if cached and now < cached[0]:
            return cached[1], cached[2], cached[3]

        hod = fallback_price * 1.01
        lod = fallback_price * 0.99
        adr = fallback_price * 0.02   # fallback: 2% del precio

        try:
            # HOD/LOD: últimas 24 horas via klines de 1h
            df1h = self._spot.get_klines(symbol, "1h", limit=24)
            if df1h is None or len(df1h) < 4:
                df1h = self._futures.get_klines(symbol, "1h", limit=24)
            if df1h is not None and len(df1h) >= 4:
                hod = float(df1h["high"].astype(float).max())
                lod = float(df1h["low"].astype(float).min())

            # ADR: promedio del rango diario (high-low) de los últimos 5 días completos
            df1d = self._spot.get_klines(symbol, "1d", limit=7)
            if df1d is None or len(df1d) < 2:
                df1d = self._futures.get_klines(symbol, "1d", limit=7)
            if df1d is not None and len(df1d) >= 2:
                # Excluir la vela actual (incompleta) — usar las N-1 anteriores
                df_complete = df1d.iloc[:-1] if len(df1d) > 1 else df1d
                daily_ranges = (
                    df_complete["high"].astype(float) - df_complete["low"].astype(float)
                )
                adr = float(daily_ranges.tail(5).mean())
        except Exception as exc:
            logger.debug("_get_daily_context error para %s: %s", symbol, exc)

        self._daily_ctx_cache[symbol] = (now + _DAILY_CTX_TTL, hod, lod, adr)
        return hod, lod, adr

    # ── SMC_SWEEP — Caza de Liquidez ─────────────────────────────────────────

    def _calc_smc_sweep(
        self,
        high: pd.Series,
        low: pd.Series,
        close: pd.Series,
        opens: pd.Series,
        hod: float,
        lod: float,
        atr: Optional[float],
        current_price: float,
        vol_ratio: float,
    ) -> Tuple[bool, str, str]:
        """
        Detecta un Sweep (Caza de Liquidez / Stop Hunt).

        Criterios del Documento Maestro:
          • La vela penetró HOD o LOD (o máximo/mínimo local reciente)
          • La vela CERRÓ en dirección contraria al barrido (mecha de rechazo)
          • Volumen de la vela de sweep ≥ 1.2× SMA20
          • El precio actual está de regreso del extremo (no seguimos en el extremo)

        Retorna: (detectado: bool, descripción: str, dirección: "BUY"|"SELL"|"NONE")
        """
        try:
            n = len(close)
            if n < 5:
                return False, "Sin datos suficientes", "NONE"

            # Umbral de penetración: 0.3× ATR (escalado por volatilidad)
            atr_val = atr if atr and atr > 0 else current_price * 0.003
            threshold = atr_val * 0.3

            # Buscar sweep en las últimas 5 velas
            for i in range(n - 1, max(n - 6, 0), -1):
                h = float(high.iloc[i])
                l = float(low.iloc[i])
                c = float(close.iloc[i])
                o = float(opens.iloc[i])

                # Sweep de HOD con rechazo bajista → operación SELL
                # El MM barre la liquidez sobre el HOD y revierta hacia abajo.
                # La mecha superior es el "dedo del Market Maker" — el trade es SELL.
                if h >= hod - threshold and c < o:
                    # Vela penetró HOD y cerró bajista (mecha superior = rechazo)
                    if current_price < h * 0.998:  # ya revertió
                        return (
                            True,
                            f"Sweep HOD en {h:.6f} — mecha de rechazo bajista, "
                            f"precio revertió (RVOL {vol_ratio:.1f}x)",
                            "SELL",   # ← corregido: HOD sweep = SELL reversal
                        )

                # Sweep de LOD con rechazo alcista → operación BUY
                # El MM barre la liquidez bajo el LOD y revierte hacia arriba.
                # La mecha inferior es el "dedo del Market Maker" — el trade es BUY.
                if l <= lod + threshold and c > o:
                    # Vela penetró LOD y cerró alcista (mecha inferior = rechazo)
                    if current_price > l * 1.002:  # ya revertió
                        return (
                            True,
                            f"Sweep LOD en {l:.6f} — mecha de rechazo alcista, "
                            f"precio revertió (RVOL {vol_ratio:.1f}x)",
                            "BUY",    # ← corregido: LOD sweep = BUY reversal
                        )

            # Buscar sweep de máximo/mínimo local (últimas 10 velas)
            lookback = min(10, n - 2)
            local_high = float(high.iloc[-lookback - 1:-1].max())
            local_low  = float(low.iloc[-lookback - 1:-1].min())

            last_h = float(high.iloc[-1])
            last_l = float(low.iloc[-1])
            last_c = float(close.iloc[-1])
            last_o = float(opens.iloc[-1])

            if last_h > local_high + threshold and last_c < last_o:
                return (
                    True,
                    f"Sweep máximo local {local_high:.6f} — "
                    f"mecha de rechazo bajista (RVOL {vol_ratio:.1f}x)",
                    "SELL",  # ← corregido: sweep de máximo = SELL reversal
                )
            if last_l < local_low - threshold and last_c > last_o:
                return (
                    True,
                    f"Sweep mínimo local {local_low:.6f} — "
                    f"mecha de rechazo alcista (RVOL {vol_ratio:.1f}x)",
                    "BUY",   # ← corregido: sweep de mínimo = BUY reversal
                )

        except Exception as exc:
            logger.debug("_calc_smc_sweep error: %s", exc)

        return False, "Sin sweep detectado", "NONE"

    # ── SMC_BOS — Ruptura de Estructura ──────────────────────────────────────

    def _calc_smc_bos(
        self,
        high: pd.Series,
        low: pd.Series,
        close: pd.Series,
        vol_ratio: float,
    ) -> Tuple[bool, str, str]:
        """
        Detecta un BOS (Break of Structure / Ruptura de Estructura).

        Criterios del Documento Maestro:
          • El último cierre rompió el máximo/mínimo de las N velas anteriores
          • El volumen es sostenido (RVOL ≥ 1.0×)
          • La vela de ruptura cerró FUERA del rango previo

        Retorna: (detectado: bool, descripción: str, dirección: "BUY"|"SELL"|"NONE")
        """
        try:
            n = len(close)
            if n < 10:
                return False, "Sin datos suficientes", "NONE"

            lookback = min(20, n - 2)
            last_close = float(close.iloc[-1])
            prev_high  = float(high.iloc[-lookback - 1:-1].max())
            prev_low   = float(low.iloc[-lookback - 1:-1].min())

            if vol_ratio < 1.0:
                return False, f"RVOL {vol_ratio:.2f}x insuficiente para BOS", "NONE"

            if last_close > prev_high:
                return (
                    True,
                    f"BOS alcista: cierre {last_close:.6f} > máximo previo {prev_high:.6f} "
                    f"(RVOL {vol_ratio:.1f}x)",
                    "BUY",
                )
            if last_close < prev_low:
                return (
                    True,
                    f"BOS bajista: cierre {last_close:.6f} < mínimo previo {prev_low:.6f} "
                    f"(RVOL {vol_ratio:.1f}x)",
                    "SELL",
                )

        except Exception as exc:
            logger.debug("_calc_smc_bos error: %s", exc)

        return False, "Sin BOS detectado", "NONE"

    # ── Detección de patrones de velas ────────────────────────────────────────

    def _detect_patterns(
        self,
        opens:  pd.Series,
        high:   pd.Series,
        low:    pd.Series,
        close:  pd.Series,
        atr:    Optional[float],
    ) -> Tuple[str, bool]:
        """
        Detecta patrones del Documento Maestro: M/W (Doble techo/suelo), RRT.
        Usa ATR para umbral de cuerpo significativo (evita señales en velas pequeñas).
        """
        try:
            n = len(close)
            if n < 5:
                return "Sin datos", False

            avg_body = atr if atr and atr > 0 else float((high - low).tail(20).mean())
            min_body = avg_body * 0.6

            c_1 = float(close.iloc[-1]); o_1 = float(opens.iloc[-1])
            c_2 = float(close.iloc[-2]); o_2 = float(opens.iloc[-2])
            body_1 = abs(c_1 - o_1)
            body_2 = abs(c_2 - o_2)

            # ── RRT — Railroad Tracks: dos velas grandes opuestas ─────────────
            if body_1 >= min_body and body_2 >= min_body:
                if c_2 > o_2 and c_1 < o_1:   # Alcista + Bajista
                    return (
                        f"⚠️ RRT (Railroad Tracks) — vela alcista + bajista "
                        f"(posible techo, buscar SELL reversal)",
                        True,
                    )
                if c_2 < o_2 and c_1 > o_1:   # Bajista + Alcista
                    return (
                        f"⚠️ RRT (Railroad Tracks) — vela bajista + alcista "
                        f"(posible suelo, buscar BUY reversal)",
                        True,
                    )

            # ── M/W — Doble Techo / Doble Suelo ─────────────────────────────
            lookback_mw = min(12, n - 1)
            highs = high.iloc[-lookback_mw:]
            lows  = low.iloc[-lookback_mw:]
            top2  = highs.nlargest(2)
            bot2  = lows.nsmallest(2)
            if len(top2) == 2:
                diff_pct = abs(top2.iloc[0] - top2.iloc[1]) / top2.iloc[0]
                if diff_pct < 0.004:   # Dos máximos dentro del 0.4%
                    return (
                        f"⚠️ Patrón M (Doble Techo) en {top2.iloc[0]:.6f} — "
                        f"buscar SELL en segunda pierna",
                        True,
                    )
            if len(bot2) == 2:
                diff_pct = abs(bot2.iloc[0] - bot2.iloc[1]) / bot2.iloc[0]
                if diff_pct < 0.004:
                    return (
                        f"⚠️ Patrón W (Doble Suelo) en {bot2.iloc[0]:.6f} — "
                        f"buscar BUY en segunda pierna",
                        True,
                    )

        except Exception as exc:
            logger.debug("_detect_patterns error: %s", exc)

        return "Sin patrón claro", False

    # ── Indicadores técnicos (métodos estáticos) ─────────────────────────────

    @staticmethod
    def _ema(series: pd.Series, period: int) -> Optional[float]:
        try:
            if len(series) < period:
                return None
            return float(series.ewm(span=period, adjust=False).mean().iloc[-1])
        except Exception:
            return None

    @staticmethod
    def _rsi(close: pd.Series, period: int = 14) -> Optional[float]:
        try:
            if len(close) < period + 1:
                return None
            delta = close.diff()
            gain  = delta.clip(lower=0).rolling(period).mean()
            loss  = (-delta.clip(upper=0)).rolling(period).mean()
            rs    = gain / loss.replace(0, float("nan"))
            return float((100 - 100 / (1 + rs)).iloc[-1])
        except Exception:
            return None

    @staticmethod
    def _adx(high: pd.Series, low: pd.Series, close: pd.Series, period: int = 14) -> Optional[float]:
        try:
            if len(close) < period + 2:
                return None
            tr = pd.concat([
                high - low,
                (high - close.shift()).abs(),
                (low  - close.shift()).abs(),
            ], axis=1).max(axis=1)
            atr = tr.rolling(period).mean()
            dmp = high.diff().clip(lower=0).rolling(period).mean()
            dmn = (-low.diff()).clip(lower=0).rolling(period).mean()
            dip = 100 * dmp / atr.replace(0, float("nan"))
            din = 100 * dmn / atr.replace(0, float("nan"))
            dx  = (100 * (dip - din).abs() / (dip + din).replace(0, float("nan")))
            return float(dx.rolling(period).mean().iloc[-1])
        except Exception:
            return None

    @staticmethod
    def _atr(high: pd.Series, low: pd.Series, close: pd.Series, period: int = 14) -> Optional[float]:
        try:
            if len(close) < period + 1:
                return None
            tr = pd.concat([
                high - low,
                (high - close.shift()).abs(),
                (low  - close.shift()).abs(),
            ], axis=1).max(axis=1)
            return float(tr.rolling(period).mean().iloc[-1])
        except Exception:
            return None

    def _calc_indicators(
        self, close: pd.Series, high: pd.Series, low: pd.Series, volume: pd.Series
    ):
        """Calcula BB superior/inferior y VWAP."""
        sma20 = float(close.iloc[-20:].mean())
        std20 = float(close.iloc[-20:].std())
        bb_up = sma20 + self._bb_band_mult * std20
        bb_lo = sma20 - self._bb_band_mult * std20
        try:
            typical = (high + low + close) / 3
            vwap    = float((typical * volume).sum() / volume.sum())
        except Exception:
            vwap = sma20
        return bb_up, bb_lo, vwap

    def _is_at_key_level(
        self, price: float, bb_upper: float, bb_lower: float, vwap: Optional[float]
    ) -> bool:
        """True si el precio toca BB o está dentro del ±0.2% del VWAP."""
        bb_tol    = 0.003
        near_bb_up = price >= bb_upper * (1 - bb_tol)
        near_bb_lo = price <= bb_lower * (1 + bb_tol)
        near_vwap  = (
            vwap is not None and abs(price - vwap) / vwap < self._vwap_band_pct
        )
        return near_bb_up or near_bb_lo or near_vwap

    def _get_funding_rate(self, symbol: str) -> Optional[float]:
        """Funding rate del par via /premiumIndex (solo Futuros)."""
        try:
            data = self._futures._request(
                "GET", "/premiumIndex", params={"symbol": symbol}, signed=False,
            )
            if data and "lastFundingRate" in data:
                return float(data["lastFundingRate"])
        except Exception as exc:
            logger.debug("funding_rate error para %s: %s", symbol, exc)
        return None

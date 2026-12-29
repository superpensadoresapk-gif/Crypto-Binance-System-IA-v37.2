"""
strategy/ai_trade_manager.py
─────────────────────────────
Gestor inteligente de trades abiertos basado en IA (red neuronal local + técnico).

Modificado para estabilización:
- CLOSE_PARTIAL desactivado por defecto.
- MOVE_BREAKEVEN solo con ganancia mínima.
- CLOSE_FULL solo con confianza mínima y pérdida relevante.
- Umbrales más conservadores para reducir cierres prematuros.
"""

from __future__ import annotations

import logging
import time
import threading
from datetime import datetime, timezone
from dataclasses import dataclass
from enum import Enum
from typing import Optional, Dict, Any, Tuple

import numpy as np
import pandas as pd


logger = logging.getLogger("AITradeManager")


# ── Decisiones posibles ─────────────────────────────────────────────────────
class TradeAction(str, Enum):
    HOLD = "HOLD"
    CLOSE_FULL = "CLOSE_FULL"
    CLOSE_PARTIAL = "CLOSE_PARTIAL"
    MOVE_BREAKEVEN = "MOVE_BREAKEVEN"
    EXTEND_TIMESTOP = "EXTEND_TIMESTOP"
    UPGRADE_TARGETS = "UPGRADE_TARGETS"


@dataclass
class TradeDecision:
    action: TradeAction
    reason: str
    confidence: float  # 0–100

    # Detalles extra para logging
    pnl_pct: float = 0.0
    rsi: float = 0.0
    vol_ratio: float = 0.0
    neural_bias: str = ""
    
    # Nuevos objetivos sugeridos por IA (opcional)
    new_tp1: Optional[float] = None
    new_tp2: Optional[float] = None
    new_tp3: Optional[float] = None


# ── Interruptores de estabilización ─────────────────────────────────────────
# Durante la fase de corrección del win rate:
# - No se permiten parciales automáticos de IA.
# - El break-even solo se permite cuando ya hay ganancia suficiente.
# - El cierre completo exige confianza alta y pérdida relevante.
ALLOW_AI_CLOSE_FULL = True
ALLOW_AI_CLOSE_PARTIAL = False
ALLOW_AI_MOVE_BREAKEVEN = True

MIN_CLOSE_CONFIDENCE = 85.0 # Confianza base para cierres técnicos
MIN_ADVERSE_PRICE_PCT_FOR_CLOSE = -0.20 # Margen mínimo de precio
MIN_PROFIT_PCT_FOR_BREAKEVEN = 1.00 # Solo permitir BE si ya hay ganancia real (1%)


# ── Constantes SCALPER — Altcoins (v36.2.2.58: Leverage-Aware) ──────────────
# pnl_pct aquí es porcentaje de precio. 
# NOTA: Con 25x leverage, un -0.8% de precio es -20% de capital.
SCALPER_EARLY_LOSS_PCT = -0.35 # Optimizado v36.2.2.79: Corte temprano agresivo para 25x (evita pérdidas del 15%)
SCALPER_MAX_LOSS_PCT = -1.0   # Optimizado v36.2.2.79: Máxima pérdida de precio permitida en 25x (-25% margen)
EQUITY_LOSS_EMERGENCY = -20.0 # Si el capital cae >20%, el Success Coach debe actuar con menos requisitos.


SCALPER_VOL_MIN_RATIO = 0.6
SCALPER_RSI_AGAINST_BUY = 42.0
SCALPER_RSI_AGAINST_SEL = 58.0

# Subido de 70 a 78 para exigir más confianza antes de cerrar por neural flip.
SCALPER_NEURAL_FLIP_THR = 78.0

SCALPER_GAIN_PROTECT = 1.5


# ── Constantes SNIPER — BTC/ETH ─────────────────────────────────────────────
SNIPER_MAX_LOSS_PCT = -3.0
SNIPER_FUNDING_THRESH = 0.0008
SNIPER_RSI_OVERSOLD = 30.0
SNIPER_RSI_OVERBOUGHT = 78.0


# ── Eval rate ───────────────────────────────────────────────────────────────
# No evaluamos cada segundo para no sobrecargar la API.
MIN_EVAL_INTERVAL = 30.0


# ── Clase principal ─────────────────────────────────────────────────────────
class AITradeManager:
    """
    Gestor de trades activos basado en IA.

    Args:
        engine:     TradingEngine singleton (para red neuronal y análisis técnico).
        llm_client: QuantTraderPrompt opcional (para enriquecer con LLM externo).
    """

    def __init__(self, engine=None, llm_client=None):
        self._engine = engine
        self._llm = llm_client
        self._last_eval: Dict[str, float] = {}
        self._lock = threading.Lock()
        self._market_regime: Optional[Dict[str, Any]] = None

    # ── API pública ───────────────────────────────────────────────────────
    def update_market_regime(self, regime: Optional[Dict[str, Any]]) -> None:
        """
        Recibe el régimen de mercado desde AutoTrader / Agent 1.
        Se guarda para posibles ajustes futuros.
        """
        self._market_regime = regime

    def evaluate_trade_extension(
        self,
        trade,
        current_price: float,
        client,
    ) -> TradeDecision:
        """
        Evalúa si un trade cerca de su TIMESTOP merece una extensión de tiempo.
        Retorna EXTEND_TIMESTOP si la tendencia es fuerte y la IA confía en más ganancias.
        """
        try:
            symbol = trade.symbol
            side = trade.side
            
            # Obtener datos de 15m y 1h para validación de tendencia real
            df_15m = self._get_klines(client, symbol, "15m", 50)
            df_1h = self._get_klines(client, symbol, "1h", 50)
            
            if df_15m is None or len(df_15m) < 20:
                return TradeDecision(TradeAction.HOLD, "datos_insuficientes_extension", 0.0)

            close_15m = df_15m["close"].astype(float)
            vol_15m = df_15m["volume"].astype(float)
            
            rsi_15m = self._calc_rsi(close_15m, 14)
            vol_ratio_15m = self._calc_vol_ratio(vol_15m)
            
            # Análisis de tendencia 15m
            ema20_15 = float(close_15m.iloc[-20:].mean())
            ema50_15 = float(close_15m.iloc[-50:].mean())
            trend_15m = (side == "BUY" and ema20_15 > ema50_15) or (side == "SELL" and ema20_15 < ema50_15)
            
            # Análisis de tendencia MACRO 1h (Tendencia Real del Mercado)
            macro_aligned = True
            if df_1h is not None and len(df_1h) >= 20:
                close_1h = df_1h["close"].astype(float)
                ema20_1h = float(close_1h.iloc[-20:].mean())
                ema50_1h = float(close_1h.iloc[-50:].mean())
                macro_aligned = (side == "BUY" and ema20_1h > ema50_1h) or (side == "SELL" and ema20_1h < ema50_1h)
            
            rsi_good = (side == "BUY" and rsi_15m > 50) or (side == "SELL" and rsi_15m < 50)
            vol_good = vol_ratio_15m > 1.05
            
            neural_bias, neural_conf = self._neural_predict(self._get_klines(client, symbol, "5m", 200), symbol)
            ai_aligned = (neural_bias == side and neural_conf >= 65.0)
            
            # Si estamos en ganancia, ser más permisivos con la extensión
            in_profit = (side == "BUY" and current_price > trade.entry_price) or (side == "SELL" and current_price < trade.entry_price)
            
            # Criterio de extensión dinámico v36.2.2.32:
            # 1. Si la MACRO (1h) y 15m están alineadas -> Extender.
            # 2. Si hay ganancia real y la IA confirma dirección -> Extender.
            # 3. Si la tendencia macro es muy fuerte aunque el momentum corto sea neutral -> Extender.
            should_extend = False
            ext_reason = ""
            
            # Si el trade es muy ganador y el momentum es fuerte, pedimos a OpenAI que re-mapee los TPs
            if in_profit and macro_aligned and trend_15m and vol_good:
                # Si tenemos cliente LLM, delegamos la decisión de "Upgrade"
                if self._llm:
                    trade_data = self._prepare_trade_data(trade, current_price, rsi_15m, vol_ratio_15m, neural_bias, neural_conf)
                    llm_decision = self._llm.call_trade_management(trade_data)
                    if llm_decision and llm_decision.get("accion") == "UPGRADE_TARGETS":
                        return TradeDecision(
                            TradeAction.UPGRADE_TARGETS,
                            f"IA sugiere maximizar: {llm_decision.get('justificacion')}",
                            90.0,
                            new_tp1=llm_decision.get("new_tp1"),
                            new_tp2=llm_decision.get("new_tp2"),
                            new_tp3=llm_decision.get("new_tp3")
                        )

            if macro_aligned and trend_15m and ai_aligned:
                should_extend = True
                ext_reason = f"Tendencia Real Confirmada (Macro 1h + 15m + IA {neural_conf:.0f}%)"
            elif in_profit and ai_aligned:
                should_extend = True
                ext_reason = f"Trade Ganador con Respaldo Neural ({neural_conf:.0f}%)"
            elif macro_aligned and in_profit:
                should_extend = True
                ext_reason = "Estructura Macro 1h Alcista/Bajista a favor de posición ganadora"
            elif ai_aligned and neural_conf > 80.0:
                should_extend = True
                ext_reason = f"IA detecta impulso inminente ({neural_conf:.0f}%)"

            if should_extend:
                return TradeDecision(
                    TradeAction.EXTEND_TIMESTOP,
                    f"{ext_reason}. Extendiendo para maximizar margen.",
                    max(neural_conf, 70.0),
                    rsi=rsi_15m,
                    vol_ratio=vol_ratio_15m,
                    neural_bias=neural_bias
                )
                
            return TradeDecision(TradeAction.HOLD, "no_cumple_criterios_extension", 0.0)
            
        except Exception as e:
            logger.debug(f"Error evaluando extensión: {e}")
            return TradeDecision(TradeAction.HOLD, f"error_extension: {e}", 0.0)

    def evaluate_trade(
        self,
        trade,
        current_price: float,
        client,
    ) -> TradeDecision:
        """
        Evalúa un trade abierto y retorna una decisión de gestión.
        Rate-limited: retorna HOLD sin procesar si el trade fue evaluado recientemente.
        """
        now = time.monotonic()

        with self._lock:
            last = self._last_eval.get(trade.id, 0.0)
            if now - last < MIN_EVAL_INTERVAL:
                return TradeDecision(TradeAction.HOLD, "rate-limited", 0.0)

            self._last_eval[trade.id] = now

        try:
            decision = self._evaluate(trade, current_price, client)
            # Pasar apalancamiento real para filtros de equity
            lev = getattr(trade, "leverage", 1)
            return self._apply_global_filters(decision, decision.pnl_pct, leverage=lev)
        except Exception as exc:
            logger.warning("AITradeManager error en %s: %s", trade.symbol, exc)
            return TradeDecision(TradeAction.HOLD, f"error: {exc}", 0.0)

    def remove_trade(self, trade_id: str) -> None:
        """Elimina el historial de evaluación cuando un trade se cierra."""
        with self._lock:
            self._last_eval.pop(trade_id, None)

    def _prepare_trade_data(self, trade, current_price, rsi, vol_ratio, n_bias, n_conf) -> Dict[str, Any]:
        """Prepara el diccionario de datos para el LLM."""
        opened_dt = datetime.fromisoformat(trade.opened_at.replace("Z", "+00:00"))
        age_min = (datetime.now(timezone.utc) - opened_dt).total_seconds() / 60
        
        pnl_pct = 0.0
        if trade.entry_price > 0:
            if trade.side == "BUY":
                pnl_pct = (current_price - trade.entry_price) / trade.entry_price * 100
            else:
                pnl_pct = (trade.entry_price - current_price) / trade.entry_price * 100

        return {
            "symbol": trade.symbol,
            "side": trade.side,
            "mode": trade.execution_mode,
            "entry_price": trade.entry_price,
            "current_price": current_price,
            "pnl_pct": pnl_pct,
            "age_min": age_min,
            "rsi": rsi,
            "vol_ratio": vol_ratio,
            "neural_bias": n_bias,
            "neural_conf": n_conf,
            "tp1_hit": trade.tp1_hit,
            "scalper_breakeven_done": trade.scalper_breakeven_done,
            "fase_ciclo": getattr(trade, "fase_ciclo", "DESCONOCIDA")
        }

    # ── Filtros globales de estabilización ────────────────────────────────
    def _apply_global_filters(
        self,
        decision: TradeDecision,
        pnl_pct: float,
        leverage: int = 1,
    ) -> TradeDecision:
        """
        Filtros duros para evitar que la IA sobreopere.
        v36.2.2.58: Ahora consciente del apalancamiento (leverage).
        """
        action = decision.action
        equity_pnl = pnl_pct * leverage

        if action == TradeAction.HOLD:
            # v36.2.2.58: Salida de Emergencia por Capital (Equity Loss)
            if equity_pnl <= EQUITY_LOSS_EMERGENCY:
                return TradeDecision(
                    TradeAction.CLOSE_FULL,
                    f"EMERGENCIA: Pérdida de capital {equity_pnl:.1f}% supera umbral de seguridad (-20%)",
                    95.0,
                    pnl_pct=pnl_pct
                )
            return decision

        if action == TradeAction.CLOSE_FULL:
            if not ALLOW_AI_CLOSE_FULL:
                return TradeDecision(
                    TradeAction.HOLD,
                    f"CLOSE_FULL desactivado por configuración: {decision.reason}",
                    0.0,
                    pnl_pct=pnl_pct,
                )

            # v36.2.2.58: Confianza dinámica. Si la pérdida es grande, exigimos menos confianza para cerrar.
            required_conf = MIN_CLOSE_CONFIDENCE
            if equity_pnl < -15.0: required_conf = 70.0
            if equity_pnl < -25.0: required_conf = 50.0 # A -25% equity, cualquier duda es cierre.

            if decision.confidence < required_conf:
                return TradeDecision(
                    TradeAction.HOLD,
                    (
                        f"CLOSE_FULL bloqueado por baja confianza "
                        f"({decision.confidence:.0f}% < {required_conf:.0f}%): "
                        f"{decision.reason}"
                    ),
                    decision.confidence,
                    pnl_pct=pnl_pct,
                )

            # Si la confianza es muy alta (>92%), ignoramos el umbral de pérdida mínima
            if pnl_pct > MIN_ADVERSE_PRICE_PCT_FOR_CLOSE and decision.confidence < 92.0:
                return TradeDecision(
                    TradeAction.HOLD,
                    (
                        f"CLOSE_FULL bloqueado por pérdida insuficiente "
                        f"({pnl_pct:+.2f}% > {MIN_ADVERSE_PRICE_PCT_FOR_CLOSE:+.2f}%): "
                        f"{decision.reason}"
                    ),
                    decision.confidence,
                    pnl_pct=pnl_pct,
                )

            return decision

        if action == TradeAction.CLOSE_PARTIAL:
            if not ALLOW_AI_CLOSE_PARTIAL:
                return TradeDecision(
                    TradeAction.HOLD,
                    f"CLOSE_PARTIAL desactivado por configuración: {decision.reason}",
                    0.0,
                    pnl_pct=pnl_pct,
                )

            if decision.confidence < MIN_CLOSE_CONFIDENCE:
                return TradeDecision(
                    TradeAction.HOLD,
                    (
                        f"CLOSE_PARTIAL bloqueado por baja confianza "
                        f"({decision.confidence:.0f}% < {MIN_CLOSE_CONFIDENCE:.0f}%): "
                        f"{decision.reason}"
                    ),
                    decision.confidence,
                    pnl_pct=pnl_pct,
                )

            return decision

        if action == TradeAction.MOVE_BREAKEVEN:
            if not ALLOW_AI_MOVE_BREAKEVEN:
                return TradeDecision(
                    TradeAction.HOLD,
                    f"MOVE_BREAKEVEN desactivado por configuración: {decision.reason}",
                    0.0,
                    pnl_pct=pnl_pct,
                )

            if pnl_pct < MIN_PROFIT_PCT_FOR_BREAKEVEN:
                return TradeDecision(
                    TradeAction.HOLD,
                    (
                        f"MOVE_BREAKEVEN bloqueado por ganancia insuficiente "
                        f"({pnl_pct:+.2f}% < {MIN_PROFIT_PCT_FOR_BREAKEVEN:+.2f}%): "
                        f"{decision.reason}"
                    ),
                    decision.confidence,
                    pnl_pct=pnl_pct,
                )

            return decision

        return decision

    # ── Evaluación interna ────────────────────────────────────────────────
    def _evaluate(self, trade, current_price: float, client) -> TradeDecision:
        symbol = trade.symbol
        side = trade.side
        mode = trade.execution_mode

        entry = trade.entry_price
        if entry <= 0:
            return TradeDecision(TradeAction.HOLD, "entry_price inválido", 0.0)

        if side == "BUY":
            pnl_pct = (current_price - entry) / entry * 100
        else:
            pnl_pct = (entry - current_price) / entry * 100

        df_5m = self._get_klines(client, symbol, "5m", 50)
        df_15m = self._get_klines(client, symbol, "15m", 50)

        if df_5m is None or len(df_5m) < 20:
            return self._pnl_only_decision(pnl_pct, mode, side)

        close_5m = df_5m["close"].astype(float)
        vol_5m = df_5m["volume"].astype(float)

        rsi = self._calc_rsi(close_5m, 14)
        vol_ratio = self._calc_vol_ratio(vol_5m)

        ema20 = float(close_5m.iloc[-20:].mean())
        ema9 = float(close_5m.iloc[-9:].mean())
        momentum_up = ema9 > ema20

        neural_bias, neural_conf = self._neural_predict(
            df_15m if df_15m is not None else df_5m,
            symbol,
        )

        funding_rate = self._get_funding_rate(client, symbol)
        funding_against = (
            funding_rate is not None
            and (
                (side == "BUY" and funding_rate > SNIPER_FUNDING_THRESH)
                or (side == "SELL" and funding_rate < -SNIPER_FUNDING_THRESH)
            )
        )

        logger.debug(
            "AITradeManager %s [%s] pnl=%.2f%% rsi=%.1f vol=%.2fx "
            "momentum=%s neural=%s(%.1f%%) funding_against=%s",
            symbol,
            mode,
            pnl_pct,
            rsi,
            vol_ratio,
            "↑" if momentum_up else "↓",
            neural_bias,
            neural_conf,
            funding_against,
        )

        if mode == "SCALPER":
            return self._scalper_rules(
                trade,
                pnl_pct,
                rsi,
                vol_ratio,
                momentum_up,
                neural_bias,
                neural_conf,
                funding_against,
                side,
            )

        return self._sniper_rules(
            trade,
            pnl_pct,
            rsi,
            vol_ratio,
            momentum_up,
            neural_bias,
            neural_conf,
            funding_against,
            side,
            df_15m,
        )

    # ── Lógica SCALPER ────────────────────────────────────────────────────
    def _scalper_rules(
        self,
        trade,
        pnl_pct,
        rsi,
        vol_ratio,
        momentum_up,
        neural_bias,
        neural_conf,
        funding_against,
        side,
    ) -> TradeDecision:
        # Pérdida máxima incondicional.
        if pnl_pct <= SCALPER_MAX_LOSS_PCT:
            return TradeDecision(
                TradeAction.CLOSE_FULL,
                (
                    f"Pérdida máxima SCALPER {pnl_pct:.2f}% ≤ "
                    f"{SCALPER_MAX_LOSS_PCT}% — capital liberado"
                ),
                90.0,
                pnl_pct=pnl_pct,
                rsi=rsi,
                vol_ratio=vol_ratio,
                neural_bias=neural_bias,
            )

        rsi_against = (
            (side == "BUY" and rsi < SCALPER_RSI_AGAINST_BUY)
            or (side == "SELL" and rsi > SCALPER_RSI_AGAINST_SEL)
        )

        vol_dead = vol_ratio < SCALPER_VOL_MIN_RATIO

        neural_reversed = (
            (
                side == "BUY"
                and neural_bias == "SELL"
                and neural_conf >= SCALPER_NEURAL_FLIP_THR
            )
            or (
                side == "SELL"
                and neural_bias == "BUY"
                and neural_conf >= SCALPER_NEURAL_FLIP_THR
            )
        )

        # Pérdida moderada + momentum muerto + RSI en contra.
        if pnl_pct <= SCALPER_EARLY_LOSS_PCT and rsi_against and vol_dead:
            return TradeDecision(
                TradeAction.CLOSE_FULL,
                (
                    f"Salida inteligente temprana: pnl={pnl_pct:.2f}% "
                    f"RSI={rsi:.1f} vol={vol_ratio:.2f}x — momentum agotado"
                ),
                82.0,
                pnl_pct=pnl_pct,
                rsi=rsi,
                vol_ratio=vol_ratio,
                neural_bias=neural_bias,
            )

        # Pérdida moderada + neural net revirtió dirección.
        if pnl_pct <= SCALPER_EARLY_LOSS_PCT and neural_reversed:
            return TradeDecision(
                TradeAction.CLOSE_FULL,
                (
                    f"IA revirtió dirección ({neural_bias} {neural_conf:.1f}%) "
                    f"con pnl={pnl_pct:.2f}% — cierre proactivo"
                ),
                neural_conf,
                pnl_pct=pnl_pct,
                rsi=rsi,
                vol_ratio=vol_ratio,
                neural_bias=neural_bias,
            )

        # Pérdida moderada + funding en contra.
        if pnl_pct <= SCALPER_EARLY_LOSS_PCT and funding_against:
            return TradeDecision(
                TradeAction.CLOSE_FULL,
                (
                    f"Funding rate extremo en contra + pnl={pnl_pct:.2f}% — "
                    f"riesgo de squeeze"
                ),
                82.0,
                pnl_pct=pnl_pct,
                rsi=rsi,
                vol_ratio=vol_ratio,
                neural_bias=neural_bias,
            )

        # Ganancia positiva pero momentum debilitándose.
        if pnl_pct >= SCALPER_GAIN_PROTECT:
            if neural_reversed or (vol_dead and rsi_against):
                if not trade.tp1_hit:
                    return TradeDecision(
                        TradeAction.CLOSE_PARTIAL,
                        (
                            f"Ganancia {pnl_pct:.2f}% pero momentum debilitando "
                            f"(neural={neural_bias}, vol={vol_ratio:.2f}x)"
                        ),
                        72.0,
                        pnl_pct=pnl_pct,
                        rsi=rsi,
                        vol_ratio=vol_ratio,
                        neural_bias=neural_bias,
                    )

            if funding_against and not trade.scalper_breakeven_done:
                return TradeDecision(
                    TradeAction.MOVE_BREAKEVEN,
                    (
                        f"Ganancia {pnl_pct:.2f}% + funding en contra — "
                        f"moviendo SL a breakeven"
                    ),
                    75.0,
                    pnl_pct=pnl_pct,
                    rsi=rsi,
                    vol_ratio=vol_ratio,
                    neural_bias=neural_bias,
                )

        # En pérdida nunca mover SL a breakeven (quedaría por encima del precio
        # actual en BUY o por debajo en SELL y provocaría cierre inmediato en pérdida).
        # Dejar que el Stop Loss estructural o el time-stop gestionen la posición.
        if (
            pnl_pct < 0
            and vol_dead
            and not momentum_up
            and side == "BUY"
            and rsi < 45
        ):
            return TradeDecision(
                TradeAction.HOLD,
                (
                    f"Momentum cayendo en pérdida (pnl={pnl_pct:.2f}%, vol={vol_ratio:.2f}x, "
                    f"ema9<ema20, rsi={rsi:.1f}) — respetando SL sin mover a BE"
                ),
                60.0,
                pnl_pct=pnl_pct,
                rsi=rsi,
                vol_ratio=vol_ratio,
                neural_bias=neural_bias,
            )

        return TradeDecision(
            TradeAction.HOLD,
            (
                f"Condiciones aceptables: pnl={pnl_pct:.2f}% "
                f"rsi={rsi:.1f} vol={vol_ratio:.2f}x"
            ),
            50.0,
            pnl_pct=pnl_pct,
            rsi=rsi,
            vol_ratio=vol_ratio,
            neural_bias=neural_bias,
        )

    # ── Lógica SNIPER ─────────────────────────────────────────────────────
    def _sniper_rules(
        self,
        trade,
        pnl_pct,
        rsi,
        vol_ratio,
        momentum_up,
        neural_bias,
        neural_conf,
        funding_against,
        side,
        df_15m,
    ) -> TradeDecision:
        # Pérdida máxima.
        if pnl_pct <= SNIPER_MAX_LOSS_PCT:
            return TradeDecision(
                TradeAction.CLOSE_FULL,
                f"Pérdida máxima SNIPER {pnl_pct:.2f}% ≤ {SNIPER_MAX_LOSS_PCT}%",
                90.0,
                pnl_pct=pnl_pct,
                rsi=rsi,
                vol_ratio=vol_ratio,
                neural_bias=neural_bias,
            )

        # Funding extremo + pérdida.
        if funding_against and pnl_pct < -2.0:
            return TradeDecision(
                TradeAction.CLOSE_FULL,
                (
                    f"Funding extremo en contra + pérdida {pnl_pct:.2f}% "
                    f"en BTC/ETH — riesgo de squeeze"
                ),
                80.0,
                pnl_pct=pnl_pct,
                rsi=rsi,
                vol_ratio=vol_ratio,
                neural_bias=neural_bias,
            )

        # Funding extremo sin pérdida suficiente → solo BE si hay ganancia.
        if funding_against and pnl_pct >= 0 and not trade.scalper_breakeven_done:
            return TradeDecision(
                TradeAction.MOVE_BREAKEVEN,
                "Funding extremo en contra (BTC/ETH) — protegiendo ganancia",
                75.0,
                pnl_pct=pnl_pct,
                rsi=rsi,
                vol_ratio=vol_ratio,
                neural_bias=neural_bias,
            )

        # RSI extremo en contra.
        rsi_extreme = (
            (side == "BUY" and rsi < SNIPER_RSI_OVERSOLD)
            or (side == "SELL" and rsi > SNIPER_RSI_OVERBOUGHT)
        )

        if rsi_extreme and pnl_pct < -1.0:
            # Nunca mover SL a breakeven cuando pnl_pct < 0 (SL quedaría al lado
            # equivocado del precio actual); respetar el SL o evaluar cierre defensivo.
            return TradeDecision(
                TradeAction.HOLD,
                f"RSI extremo en contra ({rsi:.1f}) en BTC/ETH con pnl={pnl_pct:.2f}% — respetando SL",
                70.0,
                pnl_pct=pnl_pct,
                rsi=rsi,
                vol_ratio=vol_ratio,
                neural_bias=neural_bias,
            )

        # Ganancia en SNIPER + neural revierte.
        neural_reversed = (
            (side == "BUY" and neural_bias == "SELL" and neural_conf >= 78.0)
            or (side == "SELL" and neural_bias == "BUY" and neural_conf >= 78.0)
        )

        if pnl_pct > 0.5 and neural_reversed:
            return TradeDecision(
                TradeAction.CLOSE_PARTIAL,
                (
                    f"IA revirtió en BTC/ETH ({neural_bias} {neural_conf:.1f}%) "
                    f"con ganancia {pnl_pct:.2f}%"
                ),
                neural_conf,
                pnl_pct=pnl_pct,
                rsi=rsi,
                vol_ratio=vol_ratio,
                neural_bias=neural_bias,
            )

        return TradeDecision(
            TradeAction.HOLD,
            f"SNIPER OK: pnl={pnl_pct:.2f}% rsi={rsi:.1f}",
            50.0,
            pnl_pct=pnl_pct,
            rsi=rsi,
            vol_ratio=vol_ratio,
            neural_bias=neural_bias,
        )

    # ── Decisión solo por PnL ─────────────────────────────────────────────
    def _pnl_only_decision(
        self,
        pnl_pct: float,
        mode: str,
        side: str,
    ) -> TradeDecision:
        threshold = (
            SCALPER_MAX_LOSS_PCT if mode == "SCALPER" else SNIPER_MAX_LOSS_PCT
        )

        if pnl_pct <= threshold:
            return TradeDecision(
                TradeAction.CLOSE_FULL,
                f"Pérdida máxima {pnl_pct:.2f}% (sin datos de mercado disponibles)",
                85.0,
                pnl_pct=pnl_pct,
            )

        return TradeDecision(
            TradeAction.HOLD,
            "Sin datos de mercado — hold conservador",
            40.0,
            pnl_pct=pnl_pct,
        )

    # ── Helpers técnicos ──────────────────────────────────────────────────
    @staticmethod
    def _get_klines(
        client,
        symbol: str,
        interval: str,
        limit: int,
    ) -> Optional[pd.DataFrame]:
        try:
            return client.get_klines(symbol, interval, limit=limit)
        except Exception:
            return None

    @staticmethod
    def _calc_rsi(close: pd.Series, period: int = 14) -> float:
        try:
            delta = close.diff()
            gain = delta.clip(lower=0).ewm(alpha=1 / period, adjust=False).mean()
            loss = (-delta.clip(upper=0)).ewm(alpha=1 / period, adjust=False).mean()
            rs = gain / (loss + 1e-10)
            rsi = float((100 - 100 / (1 + rs)).iloc[-1])
            return max(0.0, min(100.0, rsi))
        except Exception:
            return 50.0

    @staticmethod
    def _calc_vol_ratio(volume: pd.Series) -> float:
        try:
            current = float(volume.iloc[-1])
            sma20 = (
                float(volume.iloc[-21:-1].mean())
                if len(volume) >= 21
                else float(volume.mean())
            )
            return current / sma20 if sma20 > 0 else 1.0
        except Exception:
            return 1.0

    def _neural_predict(self, df: pd.DataFrame, symbol: str) -> Tuple[str, float]:
        """
        Pide predicción directa a la red neuronal.
        No usa filtros de entrada del scanner.
        """
        try:
            if self._engine is None:
                from trading_engine import get_engine

                self._engine = get_engine()

            if self._engine is None:
                return "UNKNOWN", 0.0

            if not getattr(self._engine.neural, "ready", False):
                return "UNKNOWN", 0.0

            features = self._engine.extractor.calculate_versioned(df, getattr(self._engine.neural, "feature_version", 1))
            if features is None:
                return "UNKNOWN", 0.0

            bias, confidence = self._engine.neural.predict(features)
            return bias, float(confidence)

        except Exception:
            return "UNKNOWN", 0.0

    @staticmethod
    def _get_funding_rate(client, symbol: str) -> Optional[float]:
        try:
            data = client._request(
                "GET",
                "/premiumIndex",
                params={"symbol": symbol},
                signed=False,
            )

            if data and "lastFundingRate" in data:
                return float(data["lastFundingRate"])

        except Exception:
            pass

        return None
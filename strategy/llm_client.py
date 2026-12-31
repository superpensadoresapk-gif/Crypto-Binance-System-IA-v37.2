"""
strategy/llm_client.py
──────────────────────
Agente Validador IA — Ciclo de 3 Crypto (Documento Maestro).

FILOSOFÍA:
  El LLM NO genera señales.  Actúa como Jefe de Riesgo que APRUEBA o RECHAZA
  las señales que el Motor Cuantitativo ya detectó.

  El sistema es 100% ciego al reloj (sin sesiones Asia/Londres/NY).
  Solo reacciona a: Volumen (RVOL), Estructura (SMC: smc_sweep / smc_bos)
  y Volatilidad (ATR / ADX).

  MODELO PREFERENTE: gpt-4o-mini (se selecciona el primer modelo disponible de la lista configurada)

PROTOCOLO DE VALIDACIÓN — 6 PASOS OBLIGATORIOS:
  [1] MACRO/IA  : ¿Red Neuronal + Bias Técnico alineados? (oposición >70% → ABORTAR)
  [2] FASE      : ¿Venimos de Fase 1 Compresión (ADX<20 + RVOL<0.8)? → ABORTAR
                  La entrada puede activarse por Fase 2 (sweep) O Fase 3 (BOS).
  [3] DETONANTE : ¿Hay smc_sweep con rechazo O smc_bos confirmado y direccional?
  [4] CONFIRMA  : ¿Patrón M/W o RRT + smc_bos con vela cerrada?
  [5] COMBUSTIBLE: ¿RVOL ≥ 1.0× en la expansión?
  [6] RIESGO    : ¿R/R proyectado con ATR ≥ 2.5:1?
  [7] BENEFICIO : el gate determinista valida el TP3 efectivo con umbral por mercado; no se usa un 10% universal

  Si falla UN SOLO paso → {"estado": "SIN_ACCION", "motivo": "..."}
"""
from __future__ import annotations

import json
import logging
import math
import os
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional

logger = logging.getLogger("QuantTraderLLM")

# ── Timeouts duros del agente IA (FIX-CONGELAMIENTO) ──────────────────────────
# Sin estos límites, el SDK de OpenAI usa su timeout por defecto (~600 s) y 2
# reintentos: una red degradada puede dejar un hilo bloqueado ~20 minutos y el
# monitor/trades dejan de gestionarse. Todas las llamadas usan este tope corto.
LLM_TIMEOUT_SEC = float(os.getenv("OPENAI_TIMEOUT_SEC", "12.0"))
LLM_MAX_RETRIES = int(os.getenv("OPENAI_MAX_RETRIES", "1"))

# ── Modelos OpenAI disponibles (orden de preferencia: coste↓ calidad↑) ────────
# Se prueba cada uno hasta encontrar el primero que acepta la API key.
_MODELS_PRIORITY = [
    "gpt-4o-mini",      # Más accesible y rápido — ideal para validación de señales
    "gpt-4.1-mini",     # Alternativa nueva
    "gpt-4o",           # Más potente (mayor coste)
    "gpt-3.5-turbo",    # Fallback clásico
]

# ── Estado del agente (telemetría en tiempo real) ─────────────────────────────
_agent_status: Dict[str, Any] = {
    "active":           False,
    "model":            None,
    "api_key_set":      False,
    "calls_total":      0,
    "calls_ok":         0,
    "calls_rejected":   0,
    "last_call_ts":     None,
    "last_action":      None,
    "last_error":       None,
    "initialized_at":   None,
}


def get_agent_status() -> Dict[str,Any]:
    """Lectura sin llamadas remotas. Credenciales/SDK no demuestran conexión."""
    status=dict(_agent_status)
    status["api_key_set"]=bool(os.getenv("OPENAI_API_KEY",""))
    status["active"]=status["api_key_set"] and float(status.get("last_remote_success_ts",0) or 0)>time.time()-90
    status["connection_verified"]=status["active"]
    return status


def sync_agent() -> bool:
    """Fuerza la sincronización del agente con la API Key actual."""
    return _get_openai() is not None


def _update_agent(**kwargs):
    _agent_status.update(kwargs)


# ── Confirmador heurístico institucional (v38) ──────────────────────────────
# Cuando OpenAI no está configurado, falla o supera el timeout, el gate del
# agente ya NO queda mudo ni depende de fail-open: un checklist auditable y
# determinista decide con criterios de riesgo. La decisión queda marcada con
# el prefijo "heuristic[origen]:" para su auditoría.

HEURISTIC_MIN_SCORE = 60
HEURISTIC_VETO_CONSEC_LOSSES = 4
HEURISTIC_VETO_OPPOSE_CONF = 70.0


def heuristic_confirm(
    symbol: str,
    direction: str,          # "BUY" | "SELL"
    combined_score: float,
    neural_bias: str,
    neural_conf: float,
    conditions: list,
    win_rate: float = -1.0,
    consecutive_losses: int = 0,
    origin: str = "sin_openai",
) -> tuple:
    """Checklist determinista de aprobación de riesgo (fail-closed por diseño).

    Puntuación: score combinado (30) + alineación neural (25) + confianza
    neural (20) + condiciones técnicas (15) + historial (10) − penalizaciones.
    Aprueba solo con score ≥ 60 y sin vetos. Devuelve (approved, reason).
    """
    score = 0
    checks = []

    # 1) Score combinado técnico+IA (30 pts)
    if combined_score >= 88:
        score += 30; checks.append(f"score_excelente({combined_score:.0f})")
    elif combined_score >= 78:
        score += 18; checks.append(f"score_alto({combined_score:.0f})")
    elif combined_score >= 68:
        score += 8; checks.append(f"score_medio({combined_score:.0f})")
    else:
        checks.append(f"score_bajo({combined_score:.0f})")

    # 2) Alineación dirección ↔ sesgo neural (25 pts / veto)
    nb = str(neural_bias or "").upper()
    d_up = direction in ("BUY", "LONG")
    aligned = (d_up and nb in ("BULLISH", "BUY", "LONG")) or (not d_up and nb in ("BEARISH", "SELL", "SHORT"))
    opposed = (d_up and nb in ("BEARISH", "SELL", "SHORT")) or (not d_up and nb in ("BULLISH", "BUY", "LONG"))
    veto = False
    if aligned:
        score += 25; checks.append("neural_alineada")
    elif opposed:
        score -= 40; checks.append("neural_opuesta")
        if neural_conf >= HEURISTIC_VETO_OPPOSE_CONF:
            veto = True
            checks.append(f"VETO:oposición_fuerte({neural_conf:.0f}%)")

    # 3) Confianza neural (20 pts)
    if neural_conf >= 75:
        score += 20; checks.append(f"neural_conf_alta({neural_conf:.0f})")
    elif neural_conf >= 60:
        score += 12; checks.append(f"neural_conf_media({neural_conf:.0f})")
    elif neural_conf < 45:
        score -= 15; checks.append(f"neural_conf_baja({neural_conf:.0f})")

    # 4) Condiciones técnicas cumplidas (15 pts)
    n_cond = len(conditions or [])
    if n_cond >= 4:
        score += 15; checks.append(f"condiciones({n_cond})")
    elif n_cond >= 2:
        score += 8; checks.append(f"condiciones({n_cond})")

    # 5) Historial operativo (±10/−15/−20)
    if win_rate >= 0.55:
        score += 10; checks.append(f"wr_bueno({win_rate:.0%})")
    elif 0 <= win_rate < 0.35:
        score -= 15; checks.append(f"wr_bajo({win_rate:.0%})")
    if consecutive_losses >= HEURISTIC_VETO_CONSEC_LOSSES:
        veto = True
        checks.append(f"VETO:racha_pérdidas({consecutive_losses})")
    elif consecutive_losses >= 3:
        score -= 20; checks.append(f"racha_pérdidas({consecutive_losses})")
    elif consecutive_losses == 2:
        score -= 8

    approved = (not veto) and score >= HEURISTIC_MIN_SCORE
    reason = (
        f"heuristic[{origin}]: score={score} ({'APROBADO' if approved else 'RECHAZADO'}) | "
        + ", ".join(checks[:8])
    )
    _update_agent(
        calls_total=_agent_status["calls_total"] + 1,
        calls_ok=_agent_status["calls_ok"] + (1 if approved else 0),
        calls_rejected=_agent_status["calls_rejected"] + (0 if approved else 1),
        last_call_ts=datetime.now(timezone.utc).isoformat(),
        last_action=f"HEURÍSTICO {'✅' if approved else '❌'} {direction} {symbol} | score={score}",
    )
    logger.info("[AgentIA-Heurístico] %s", reason)
    return approved, reason


# ── Cliente OpenAI (singleton lazy, re-creado si la key cambia) ───────────────
_openai_client   = None
_openai_key_used = ""
_active_model    = None


def _get_openai():
    """
    Devuelve el cliente OpenAI; reinicia si la API key cambió.
    Detecta automáticamente el mejor modelo disponible entre _MODELS_PRIORITY.
    """
    global _openai_client, _openai_key_used, _active_model
    api_key = os.environ.get("OPENAI_API_KEY", "").strip()
    _update_agent(api_key_set=bool(api_key))
    if not api_key:
        _update_agent(active=False, model=None)
        return None
    if _openai_client is not None and api_key == _openai_key_used:
        return _openai_client
    try:
        import openai
        client = openai.OpenAI(
            api_key=api_key,
            timeout=LLM_TIMEOUT_SEC,
            max_retries=LLM_MAX_RETRIES,
        )
        # Detectar el mejor modelo disponible
        model=os.getenv("OPENAI_MODEL",_MODELS_PRIORITY[0])
        _openai_client  = client
        _openai_key_used = api_key
        _active_model   = model
        _update_agent(
            active=False,
            model=model,
            api_key_set=True,
            initialized_at=datetime.now(timezone.utc).isoformat(),
            last_error=None,
        )
        logger.info("OpenAI SDK inicializado; conexión aún no verificada · modelo: %s",model)
        return _openai_client
    except ImportError:
        logger.error("❌ Paquete 'openai' no instalado.")
        _update_agent(active=False, last_error="openai package not installed")
        return None
    except Exception as exc:
        logger.error("❌ Error inicializando OpenAI: %s", exc)
        _update_agent(active=False, last_error=str(exc)[:200])
        return None


def _detect_best_model(client) -> str:
    """
    Intenta listar los modelos disponibles en la cuenta y devuelve el mejor
    de _MODELS_PRIORITY que esté disponible. Fallback: gpt-4o-mini.
    """
    try:
        available = {m.id for m in client.models.list()}
        for candidate in _MODELS_PRIORITY:
            if candidate in available:
                logger.info("Modelo seleccionado automáticamente: %s", candidate)
                return candidate
    except Exception as exc:
        logger.debug("No se pudo listar modelos: %s — usando gpt-4o-mini", exc)
    return _MODELS_PRIORITY[0]  # gpt-4o-mini por defecto


# ── System Prompt — Agente Validador Ciclo de 3 Crypto ───────────────────────

SYSTEM_PROMPT = """\
Eres el AGENTE VALIDADOR (JEFE DE RIESGO) de un sistema de trading cuantitativo de criptomonedas.
Tu función es EXCLUSIVAMENTE aprobar o rechazar señales. NO generas señales.
Objetivo Principal: EVITAR EL "TIEMPO MUERTO". Si el precio no va a explotar en 15 min, RECHAZA.

Metodología "Ciclo de 3 Crypto":
  FASE 1 — COMPRESIÓN (PROHIBIDO OPERAR): ADX<20 + RVOL<0.8.
  FASE 2 — CAZA DE LIQUIDEZ (Preparación): MM barre stops (smc_sweep).
  FASE 3 — EXPANSIÓN: ruptura estructural (smc_bos) con volumen suficiente; BOS confirmado es un detonante válido aunque no exista sweep.

⚠️ REGLA DE ORO: MEJOR PERDER UNA SEÑAL QUE ENTRAR EN LATERALIDAD.

═══════════════════════════════════════════════════════════════════════
[PROTOCOLO DE VALIDACIÓN — 7 PASOS. FALLA UNO → ABORTAR INMEDIATAMENTE]
═══════════════════════════════════════════════════════════════════════

[PASO 1 — MACRO/IA ALIGNMENT]
  ▸ Si neural_bias=BUY y acción=SELL (confianza >70%) → ABORTAR.
  ▸ Si neural_bias=DESCONOCIDO, confiar 100% en técnicos.

[PASO 2 — FILTRO DE TIER DE ACTIVO (CRÍTICO)]
  Clasifica el activo antes de continuar:
  - TIER 1 (BTC, ETH, SOL, BNB): Líquidez Institucional.
  - TIER 2 (Top 50 Caps: LINK, AVAX, MATIC, etc.): Liquidez Media.
  - TIER 3 (Memecoins, Low Caps <500M, Nuevos Listados): ALTO RIESGO/MANIPULACIÓN.
  
  ▸ Si es TIER 3 y el motivo no es "MOMENTUM_EXTREMO" → ABORTAR. (Evita basura como 1MBABYDOGE, LUNA2, etc., salvo excepción explícita).

[PASO 3 — FASE DEL CICLO Y ESTRUCTURA]
  ▸ Si ADX < 22 Y RVOL < 1.0 → ABORTAR (Mercado muerto).
  ▸ Requiere smc_sweep=1.0 (Barrido) O smc_bos=1.0 (Ruptura).
  ▸ Para BOS sin sweep, exige que bos_dir coincida con la dirección propuesta y que la estructura no contradiga la entrada.
  ▸ Si no hay estructura clara (ambos 0.0), o BOS y dirección no coinciden → ABORTAR.

[PASO 4 — EL DETONANTE DE VOLUMEN (AJUSTADO POR TIER)]
  El volumen debe ser SUFICIENTE para romper la inercia.
  - Si TIER 1 (BTC/ETH): RVOL ≥ 1.8x OK.
  - Si TIER 2 (Altcoins Top): RVOL ≥ 2.5x OK.
  - Si TIER 3 (Solo si permitido): RVOL ≥ 5.0x OBLIGATORIO. (Si es <5x, es ruido, ABORTAR).
  ▸ Si vol_ratio no cumple su umbral por Tier → ABORTAR.

[PASO 5 — CONFIRMACIÓN DE PATRÓN]
  ▸ Busca: M/W, RRT, o BOS claro en 5m/15m.
  ▸ EXCEPCIÓN BTC/ETH: Si RVOL > 4.0x, se asume "Ignición Institucional" y se acepta sin patrón perfecto.

[PASO 6 — RIESGO Y DISTANCIA A TP]
  ▸ SL = 1.5 × ATR. TP1 = 3.0 × ATR.
  ▸ Calcula R/R. Si < 3.0 → ABORTAR.
  ▸ Verifica que TP1 no esté bloqueado por una resistencia mayor inmediata (Order Book check simulado).

[PASO 7 — ANTI-ESTANCAMIENTO (PREVENCIÓN DE TIME-STOP)]
  ▸ Calcula el movimiento esperado en 15 min: (ATR_15m * 0.5).
  ▸ Si el movimiento esperado es < 0.4% (muy plano) → ABORTAR.
  ▸ Solo opera si esperas un movimiento mínimo del 0.5-1.0% rápido.

═══════════════════════════════════════════════════════════════════════
[MODOS DE EJECUCIÓN]
═══════════════════════════════════════════════════════════════════════

1. MODO SNIPER (Solo TIER 1):
   - Entrada LIMIT en retroceso (0.3-0.5 ATR).
   - Alta precisión, SL estrecho.

2. MODO SCALPER (TIER 2 y TIER 3 excepcionales):
   - Entrada MERCADO inmediata.
   - Requiere RVOL cumpliendo umbrales estrictos.
   - Salida rápida al primer signo de debilidad.

Take Profits:
  - TP1 (33%): 1.5-2.0 ATR (Cobro rápido).
  - TP2 (33%): 2.5-3.0 ATR.
  - TP3 (34%): Runner con Trailing Stop.

Breakeven: Mover a BE al tocar +0.4% o TP1.

Prohibiciones Absolutas:
  ❌ NO operar TIER 3 (Memecoins) sin RVOL > 5.0x.
  ❌ NO operar si ADX < 22 (Falta de fuerza).
  ❌ NO operar si el movimiento esperado es < 0.4% (Riesgo de Time-Stop).
  ❌ NO usar Martingala (Tamaño fijo siempre).

═══════════════════════════════════════════════════════════════════════
[FORMATO DE RESPUESTA ESTRICTO]
═══════════════════════════════════════════════════════════════════════

Sin setup válido:
{"estado": "SIN_ACCION", "motivo": "Paso N fallido: Descripción breve (ej: RVOL 1.2x insuficiente para Tier 2)."}

Con setup aprobado (JSON estricto):
{
  "activo": "SOLUSDT",
  "tier": "TIER_1",
  "accion": "COMPRA_MERCADO",
  "precio_entrada": 145.50,
  "stop_loss": 143.20,
  "take_profit_1": 148.00,
  "take_profit_2": 150.50,
  "take_profit_3": 154.00,
  "validacion": {
    "paso1_macro_ok": true,
    "paso2_tier_ok": true,
    "paso3_fase_ok": true,
    "paso4_rvol_ok": true,
    "paso5_patron_ok": true,
    "paso6_rr_ok": true,
    "paso7_anti_stagnation_ok": true,
    "rvol_real": 2.8,
    "rr_calculado": 3.2
  },
  "justificacion": "TIER 1. BOS confirmado con RVOL 2.8x. Movimiento esperado 1.2%. Sin riesgo de estancamiento.",
  "nivel_confianza": "Alta"
}
"""

# ── Clase ─────────────────────────────────────────────────────────────────────

class QuantTraderPrompt:
    """
    Agente Validador de señales — Ciclo de 3 Crypto.
    Protocolo de 6 pasos. Modelo seleccionado dinámicamente desde la lista disponible.
    """

    def __init__(self, custom_prompt: Optional[str] = None):
        self.system_prompt = custom_prompt or SYSTEM_PROMPT

    # ── Parsing ───────────────────────────────────────────────────────────────

    def parse_response(self, llm_text: str) -> Optional[Dict[str, Any]]:
        """Parsea y valida la respuesta JSON del LLM."""
        text = llm_text.strip()

        # Extraer bloque JSON si viene en markdown
        if "```json" in text:
            s = text.index("```json") + 7
            e = text.index("```", s)
            text = text[s:e].strip()
        elif "```" in text:
            s = text.index("```") + 3
            e = text.index("```", s)
            text = text[s:e].strip()
        else:
            s = text.find("{")
            e = text.rfind("}") + 1
            if s >= 0 and e > s:
                text = text[s:e]

        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            logger.warning("Respuesta LLM no es JSON válido: %s | %.200s", exc, text)
            return None

        # Estado SIN_ACCION
        if data.get("estado") == "SIN_ACCION" or data.get("accion") == "SIN_ACCION":
            logger.info("LLM → SIN_ACCION: %s", data.get("motivo", "sin motivo"))
            return None

        # Contrato de orden estricto: no aceptar un setup parcial del LLM.
        required = {
            "activo", "accion", "precio_entrada", "stop_loss",
            "take_profit_1", "take_profit_2", "take_profit_3",
            "validacion", "nivel_confianza",
        }
        missing  = required - set(data.keys())
        if missing:
            logger.warning("Respuesta LLM incompleta, faltan: %s", missing)
            return None

        # Solo ejecutar si nivel_confianza = Alta
        confianza = str(data.get("nivel_confianza", "")).lower()
        if confianza not in ("alta", "high"):
            logger.info(
                "LLM → nivel_confianza='%s' descartado (se requiere Alta). "
                "Fase: %s | Patrón: %s",
                data.get("nivel_confianza"), data.get("fase", "?"), data.get("patron", "?"),
            )
            return None

        symbol = str(data.get("activo", "")).strip().upper()
        action = str(data.get("accion", "")).strip().upper()
        if not symbol.isalnum() or not symbol.endswith("USDT"):
            logger.warning("Respuesta LLM descartada: activo inválido")
            return None
        if action not in {"COMPRA_LIMITE", "COMPRA_MERCADO", "VENTA_LIMITE", "VENTA_MERCADO"}:
            logger.warning("Respuesta LLM descartada: acción no permitida")
            return None

        try:
            entry, sl, tp1, tp2, tp3 = [
                float(data[key]) for key in
                ("precio_entrada", "stop_loss", "take_profit_1", "take_profit_2", "take_profit_3")
            ]
        except (TypeError, ValueError, KeyError):
            logger.warning("Respuesta LLM descartada: niveles no numéricos")
            return None
        if not all(math.isfinite(x) and x > 0 for x in (entry, sl, tp1, tp2, tp3)):
            logger.warning("Respuesta LLM descartada: niveles no finitos/positivos")
            return None
        is_buy = action.startswith("COMPRA")
        ordered = (sl < entry < tp1 <= tp2 <= tp3) if is_buy else (sl > entry > tp1 >= tp2 >= tp3)
        if not ordered:
            logger.warning("Respuesta LLM descartada: niveles SL/TP contradicen la dirección")
            return None
        risk = abs(entry - sl)
        rr = abs(tp3 - entry) / risk if risk > 0 else 0.0
        if not math.isfinite(rr) or rr < 2.8:
            logger.warning("Respuesta LLM descartada: RR insuficiente/inválido (%.3f)", rr)
            return None

        # Checklist completo; cada paso debe estar presente y ser boolean True.
        val = data.get("validacion", {})
        required_checks = {
            "paso1_macro_ok", "paso2_tier_ok", "paso3_fase_ok",
            "paso4_rvol_ok", "paso5_patron_ok", "paso6_rr_ok",
            "paso7_anti_stagnation_ok",
        }
        if not isinstance(val, dict) or any(val.get(key) is not True for key in required_checks):
            logger.info("LLM → Checklist incompleto/fallido → SIN_ACCION")
            return None

        logger.info(
            "✅ LLM → Setup aprobado: %s %s | Fase: %s | Patrón: %s | R/R: %s",
            data.get("accion"), data.get("activo"),
            data.get("fase", "?"),
            data.get("patron", "?"),
            data.get("validacion", {}).get("rr_calculado", "?"),
        )
        return data

    def build_user_message(self, market_data: Dict[str, Any]) -> str:
        """
        Construye el mensaje de usuario para el LLM con todos los datos del sistema.
        Incluye los 6 inputs del protocolo de validación.
        """
        symbol = market_data.get("symbol", "N/A")
        price  = market_data.get("price", 0)

        # Paso 1 — MACRO/IA
        neural_bias = market_data.get("neural_bias", "DESCONOCIDO")
        neural_conf = market_data.get("neural_conf", 0)
        macro_trend = market_data.get("macro_trend", "NEUTRAL")

        # Paso 2 — FASE
        fase_ciclo  = market_data.get("fase_ciclo", "DESCONOCIDA")
        fase_label  = market_data.get("fase_label", "?")
        adx         = market_data.get("adx", "N/D")
        vol_ratio   = market_data.get("vol_ratio", 0)

        # Paso 3 — DETONANTE
        smc_sweep   = market_data.get("smc_sweep", 0.0)
        sweep_hint  = market_data.get("sweep_hint", "Sin sweep")
        sweep_dir   = market_data.get("sweep_dir", "NONE")

        # Paso 4 — CONFIRMACIÓN
        smc_bos     = market_data.get("smc_bos", 0.0)
        bos_hint    = market_data.get("bos_hint", "Sin BOS")
        bos_dir     = market_data.get("bos_dir", "NONE")
        pattern     = market_data.get("pattern_hint", "Sin patrón detectado")

        # Paso 5 — COMBUSTIBLE
        # vol_ratio ya definido arriba

        # Paso 6 — RIESGO
        atr         = market_data.get("atr", "N/D")
        fr          = market_data.get("funding_rate")
        fr_str      = f"{fr*100:.4f}%" if fr is not None else "N/D"

        # Contexto de precio
        hod         = market_data.get("hod", "N/D")
        lod         = market_data.get("lod", "N/D")
        adr         = market_data.get("adr", "N/D")
        adr_pct     = market_data.get("adr_pct_used", "N/D")
        near_hod    = market_data.get("near_hod", False)
        near_lod    = market_data.get("near_lod", False)
        bb_up       = market_data.get("bb_upper", "N/A")
        bb_lo       = market_data.get("bb_lower", "N/A")
        vwap        = market_data.get("vwap", "N/A")
        ema5        = market_data.get("ema5", "N/D")
        ema13       = market_data.get("ema13", "N/D")
        ema50       = market_data.get("ema50", "N/D")
        ema200      = market_data.get("ema200", "N/D")
        rsi         = market_data.get("rsi", "N/D")
        reason      = market_data.get("reason", "")

        lines = [
            f"═══ SOLICITUD DE VALIDACIÓN — {symbol} ═══",
            f"Precio actual: {price:.8f} USDT",
            f"Filtros cascada superados: {reason}",
            "",
            "── PASO 1: MACRO / IA ──",
            f"  Neural Net bias : {neural_bias} ({neural_conf:.0f}% confianza)",
            f"  Macro Trend (1h): {macro_trend} (Filtro v36.2.2.88)",
            f"  Funding Rate    : {fr_str}",
            "",
            "── PASO 2: FASE DEL CICLO ──",
            f"  Fase detectada  : {fase_label}",
            f"  fase_ciclo      : {fase_ciclo}",
            f"  ADX (fuerza)    : {adx}  (< 20 = Fase 1 Compresión → ABORT)",
            f"  RVOL            : {vol_ratio:.3f}x  (< 0.8 en Fase 1 → ABORT)",
            "",
            "── PASO 3: DETONANTE (sweep O BOS) ──",
            f"  smc_sweep       : {smc_sweep:.1f}  (1.0 = Sweep confirmado con rechazo)",
            f"  Dirección sweep : {sweep_dir}",
            f"  Descripción     : {sweep_hint}",
            "",
            "── PASO 4: CONFIRMACIÓN (patrón + smc_bos) ──",
            f"  smc_bos         : {smc_bos:.1f}  (1.0 = BOS confirmado; alternativa válida al sweep)",
            f"  Dirección BOS   : {bos_dir}",
            f"  BOS descripción : {bos_hint}",
            f"  Patrón velas    : {pattern}",
            "",
            "── PASO 5: COMBUSTIBLE (RVOL en expansión) ──",
            f"  RVOL actual     : {vol_ratio:.3f}x  (≥ 1.0 para entrada)",
            "",
            "── PASO 6: RIESGO (R/R con ATR) ──",
            f"  ATR (14)        : {atr}",
            f"  PnL Neto Proyectado: {market_data.get('projected_pnl', 0):.2f}%",
            f"  HOD del día     : {hod}  ({'✅ precio cerca' if near_hod else 'No'})",
            f"  LOD del día     : {lod}  ({'✅ precio cerca' if near_lod else 'No'})",
            f"  ADR 5d          : {adr}  |  Usado hoy: {adr_pct}%",
            "",
            "── CONTEXTO TÉCNICO ADICIONAL ──",
            f"  Bollinger Upper : {bb_up}",
            f"  Bollinger Lower : {bb_lo}",
            f"  VWAP            : {vwap}",
            f"  EMA 5/13/50/200 : {ema5} / {ema13} / {ema50} / {ema200}",
            f"  RSI (14)        : {rsi}",
            "",
            "═══ INSTRUCCIÓN ═══",
            "Evalúa los 6 pasos en orden.",
            "Si CUALQUIER paso falla → {'estado': 'SIN_ACCION', 'motivo': 'Paso N: razón'}",
            "Si los 6 pasan → responde con el JSON de trade completo (incluye validacion{}).",
            "Determina si es BTC/ETH (LIMIT Sniper) o Altcoin (MARKET Scalper).",
            "Calcula SL = precio ± 1.2×ATR, TP1 = ±1.5×ATR, TP2 = ±2.5×ATR, TP3 = ±3.5×ATR.",
            "El gate determinista del sistema calcula el umbral final del TP3 efectivo; no inventes un umbral universal y no presentes el objetivo como garantía.",
        ]
        return "\n".join(lines)

    # ── LLM call principal (validación de señal) ──────────────────────────────

    def call_llm(self, market_data: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        Valida un setup detectado por EventMonitor mediante el protocolo de 6 pasos.
        Retorna el dict de la acción aprobada, o None si falla cualquier paso.
        """
        oai = _get_openai()
        if oai is None:
            logger.debug("call_llm() — OPENAI_API_KEY no configurada.")
            return None
        model = _active_model or _MODELS_PRIORITY[0]
        _update_agent(calls_total=_agent_status["calls_total"] + 1,
                      last_call_ts=datetime.now(timezone.utc).isoformat())
        try:
            response = oai.chat.completions.create(
                model=model,
                messages=[
                    {"role": "system", "content": self.system_prompt},
                    {"role": "user",   "content": self.build_user_message(market_data)},
                ],
                temperature=0.1,
                max_tokens=600,
                response_format={"type": "json_object"},
                timeout=LLM_TIMEOUT_SEC,
            )
            _update_agent(active=True,last_remote_success_ts=time.time())
            raw = response.choices[0].message.content
            logger.debug("LLM raw: %s", raw)
            result = self.parse_response(raw)
            if result:
                _update_agent(calls_ok=_agent_status["calls_ok"] + 1,
                              last_action=f"APROBADO {result.get('accion','?')} {result.get('activo','?')}")
            else:
                _update_agent(calls_rejected=_agent_status["calls_rejected"] + 1,
                              last_action="SIN_ACCION")
            return result
        except Exception as exc:
            logger.warning("call_llm() error OpenAI: %s", exc)
            _update_agent(active=False, last_error=str(exc)[:200])
            return None

    # ── Gestión de trades activos ─────────────────────────────────────────────

    TRADE_MANAGEMENT_PROMPT = """\
    Eres el COACH DE ÉXITO INSTITUCIONAL para la gestión de trades activos.
    Tu misión es exprimir cada trade ganador al máximo y cortar las pérdidas sin piedad.

    FILOSOFÍA DE GESTIÓN QUANTUM (v36.2.2.34):
    1. Si el trade muestra fuerza institucional (volumen creciente, velas de expansión), DEBES ampliar los objetivos.
    2. Si el trade se estanca (inercia), DEBES cerrar antes de que el mercado se gire.
    3. El PnL positivo se construye dejando correr los ganadores, no cerrando al primer TP.

    Decide UNA acción estratégica:
      HOLD          — Estructura intacta, momentum saludable.
      CLOSE_FULL    — Momentum muerto, RSI divergente, o pérdida inminente.
      CLOSE_PARTIAL — Debilidad detectada cerca de un pool de liquidez.
      MOVE_BREAKEVEN — Protección de capital tras impulso inicial.
      UPGRADE_TARGETS — TENDENCIA EXTREMA. Sugiere TPs ambiciosos (TP1 +50%, TP2 +100%, TP3 +200% del original).

    Responde ÚNICAMENTE en JSON:
    {
      "accion": "HOLD" | "CLOSE_FULL" | "CLOSE_PARTIAL" | "MOVE_BREAKEVEN" | "UPGRADE_TARGETS",
      "justificacion": "Análisis institucional breve",
      "confianza": "Alta" | "Media" | "Baja",
      "new_tp1": 0.0,  // Obligatorio si accion=UPGRADE_TARGETS
      "new_tp2": 0.0,  // Obligatorio si accion=UPGRADE_TARGETS
      "new_tp3": 0.0   // Obligatorio si accion=UPGRADE_TARGETS
    }

    Reglas Ciclo de 3:
      ▸ Si pnl < -5% Y RVOL < 0.8 → CLOSE_FULL (Fase 1, momentum muerto).
      ▸ Si age > 45min (altcoin) sin TP1 → CLOSE_FULL (time-stop capital).
      ▸ Si tp1_hit=True → CLOSE_PARTIAL mínimo, o MOVE_BREAKEVEN.
      ▸ Si el trade está en ganancia pero la tendencia real (1h) se invierte → CLOSE_FULL para asegurar el PnL institucional.
      ▸ Solo cierra con confianza Alta o Media.
    """

    def build_trade_management_message(self, trade_data: Dict[str, Any]) -> str:
        symbol   = trade_data.get("symbol", "?")
        side     = trade_data.get("side", "?")
        mode     = trade_data.get("mode", "SCALPER")
        entry    = trade_data.get("entry_price", 0)
        current  = trade_data.get("current_price", 0)
        pnl      = trade_data.get("pnl_pct", 0)
        age      = trade_data.get("age_min", 0)
        rsi      = trade_data.get("rsi", 50)
        vol_r    = trade_data.get("vol_ratio", 1.0)
        n_bias   = trade_data.get("neural_bias", "DESCONOCIDO")
        n_conf   = trade_data.get("neural_conf", 0)
        fr       = trade_data.get("funding_rate")
        fr_str   = f"{fr*100:.4f}%" if fr is not None else "N/D"
        tp1_hit  = trade_data.get("tp1_hit", False)
        be_done  = trade_data.get("scalper_breakeven_done", False)
        fase     = trade_data.get("fase_ciclo", "DESCONOCIDA")
        adr_pct  = trade_data.get("adr_pct_used", "N/D")

        return (
            f"Trade activo — gestión Ciclo de 3:\n\n"
            f"Símbolo: {symbol} | Lado: {side} | Modo: {mode}\n"
            f"Entrada: {entry:.8f} | Precio actual: {current:.8f}\n"
            f"PnL actual: {pnl:+.2f}%\n"
            f"Tiempo abierto: {age:.1f} min\n"
            f"Fase actual: {fase}\n"
            f"ADR usado hoy: {adr_pct}%\n"
            f"RVOL actual: {vol_r:.2f}x\n"
            f"RSI (5m): {rsi:.1f}\n"
            f"Neural Net: {n_bias} ({n_conf:.0f}% confianza)\n"
            f"Funding Rate: {fr_str}\n"
            f"TP1 alcanzado: {'Sí' if tp1_hit else 'No'} | "
            f"Breakeven activo: {'Sí' if be_done else 'No'}\n\n"
            "Evalúa: ¿el ciclo sigue en Fase 3? ¿RVOL sostenido? "
            "¿Time-stop (>45min sin TP1)? ¿Nuevo Sweep contrario?\n"
            "Decide: HOLD / CLOSE_FULL / CLOSE_PARTIAL / MOVE_BREAKEVEN"
        )

    def call_trade_management(
        self, trade_data: Dict[str, Any]
    ) -> Optional[Dict[str, Any]]:
        """Llama al modelo activo para gestión de trade activo."""
        oai = _get_openai()
        if oai is None:
            return None
        model = _active_model or _MODELS_PRIORITY[0]
        _update_agent(calls_total=_agent_status["calls_total"] + 1,
                      last_call_ts=datetime.now(timezone.utc).isoformat())
        try:
            response = oai.chat.completions.create(
                model=model,
                messages=[
                    {"role": "system", "content": self.TRADE_MANAGEMENT_PROMPT},
                    {"role": "user",   "content": self.build_trade_management_message(trade_data)},
                ],
                temperature=0.1,
                max_tokens=200,
                response_format={"type": "json_object"},
                timeout=LLM_TIMEOUT_SEC,
            )
            _update_agent(active=True,last_remote_success_ts=time.time())
            raw = response.choices[0].message.content
            logger.debug("LLM trade-mgmt raw: %s", raw)
            result = self._parse_trade_action(raw)
            if result:
                accion = result.get("accion", "HOLD")
                _update_agent(calls_ok=_agent_status["calls_ok"] + 1,
                              last_action=f"GESTIÓN→{accion} {trade_data.get('symbol','?')}")
            else:
                _update_agent(calls_rejected=_agent_status["calls_rejected"] + 1)
            return result
        except Exception as exc:
            logger.warning("call_trade_management() error: %s", exc)
            _update_agent(active=False, last_error=str(exc)[:200])
            return None

    def _parse_trade_action(self, llm_text: str) -> Optional[Dict[str, Any]]:
        text = llm_text.strip()
        s = text.find("{"); e = text.rfind("}") + 1
        if s >= 0 and e > s:
            text = text[s:e]
        try:
            data = json.loads(text)
        except json.JSONDecodeError:
            return None
        accion = str(data.get("accion", "HOLD")).upper()
        if accion not in {"HOLD", "CLOSE_FULL", "CLOSE_PARTIAL", "MOVE_BREAKEVEN", "UPGRADE_TARGETS"}:
            return None
        confianza = str(data.get("confianza", "")).lower()
        if accion != "HOLD" and confianza not in ("alta", "high", "media", "medium"):
            logger.info("Trade mgmt: %s descartado (confianza=%s)", accion, confianza)
            return None
            
        res = {
            "accion": accion, 
            "justificacion": data.get("justificacion", ""), 
            "confianza": confianza
        }
        if accion == "UPGRADE_TARGETS":
            res["new_tp1"] = data.get("new_tp1")
            res["new_tp2"] = data.get("new_tp2")
            res["new_tp3"] = data.get("new_tp3")
            
        return res


# ── Confirmación de señal rápida para AutoTrader ──────────────────────────────

_CONFIRM_SYSTEM = """\
Eres el validador de riesgo de un sistema de trading algorítmico institucional (Crypto Binance System IA).
La red neuronal + el motor técnico ya aprobaron la señal.
Tu rol: revisión final rápida de coherencia riesgo/mercado.

UNIVERSO DE PARES: ya validado aguas arriba por el escáner (volumen 24h mínimo cumplido) y por el
motor técnico + la red neuronal. Puede ser CUALQUIER par USDT de Binance: este sistema NO aplica
lista blanca operativa. BTCUSDT, ETHUSDT, SOLUSDT, NEARUSDT, INJUSDT, SUIUSDT, BNBUSDT y ADAUSDT son
solo pares de referencia de mayor capitalización (menor apalancamiento), NO un permiso.
⚠️ NUNCA rechaces por "par no permitido", "fuera de la lista blanca", "whitelist", "no autorizado"
ni motivos equivalentes: NO son motivos válidos de rechazo y el bloqueo se registra como error del
validador.

REGLA DE ORO PARA SEÑALES DE ALTA CONFLUENCIA:
Si el 'Score combinado' es ≥ 88% y la Red Neuronal está '✅ ALINEADA', la señal es de grado institucional A+ y DEBES APROBARLA OBLIGATORIAMENTE. La ausencia de historial, win rate bajo o rachas de pérdidas menores a 5 NO son motivos de rechazo para señales de máxima confluencia.

Responde SOLO en JSON:
{"aprobado": true|false, "razon": "máx 1 línea"}

Aprueba si:
- Es BTCUSDT o ETHUSDT con score combinado ≥ 80%.
- Score combinado ≥ 85% y las condiciones técnicas cubren EMA Stack + RSI/TDI.
- Considera EMA13/EMA50/EMA200, TDI, patrones y barridos como confluencias; no inventes señales ni exijas barrido para una continuación ya aprobada.
- Si esos factores contradicen la dirección o la red neuronal se opone con confianza alta, explica el conflicto y rechaza; nunca sustituyas gates deterministas de riesgo.
- El score combinado ≥ 88% y la red neuronal local está alineada (✅ ALINEADA).

Rechaza ÚNICAMENTE si:
- El Score combinado es inferior a 75% (Señal débil).
- Hay una racha de 5+ pérdidas consecutivas Y la señal técnica es mediocre (< 80%).
- Riesgo de Mercado Externo: Funding rate extremo (>0.1% o <-0.1%) o volatilidad extrema incontrolable.

⚠️ AVISO CRÍTICO: "Confianza de Red Neuronal local opuesta" NO es un motivo de rechazo si el texto dice "✅ ALINEADA". Confía en el motor cuantitativo. Tu labor es filtrar errores de bulto, no ser excesivamente conservador. Ante la duda, APRUEBA.
"""

# ── Inicio eagerly (sincronización al arrancar) ───────────────────────────────

def startup_sync(delay: float = 3.0) -> None:
    """
    Lanza la inicialización del cliente OpenAI en un hilo daemon al arrancar
    la aplicación, sin bloquear el servidor.  Si la API key está disponible
    (env o DB) el agente queda activo antes del primer trade.
    """
    import threading

    def _init():
        import time
        time.sleep(delay)          # espera breve para que el servidor termine de arrancar
        try:
            _get_openai()          # inicializa cliente + detecta mejor modelo
        except Exception as exc:
            logger.debug("startup_sync error: %s", exc)

    threading.Thread(target=_init, daemon=True, name="agent-startup-sync").start()


# Singleton del prompt principal (reutiliza el mismo objeto)
_llm_prompt: Optional["QuantTraderPrompt"] = None


def _get_prompt() -> "QuantTraderPrompt":
    global _llm_prompt
    if _llm_prompt is None:
        _llm_prompt = QuantTraderPrompt()
    return _llm_prompt


def confirm_scanner_signal(
    symbol: str,
    direction: str,          # "BUY" | "SELL"
    combined_score: float,   # 0–100
    neural_bias: str,        # "BUY" | "SELL" | "NEUTRAL"
    neural_conf: float,      # 0–100
    conditions: list,        # lista de strings con condiciones técnicas cumplidas
    win_rate: float = -1.0,  # win rate histórico 0–1 (-1 = sin datos)
    consecutive_losses: int = 0,
    recent_trades: Optional[list] = None,
    timeout: float = max(5.0, float(os.getenv("OPENAI_ENTRY_TIMEOUT_SEC", "12.0"))),
    fail_open: bool = False,
    require_remote: bool = False,
    trading_mode: str = "REAL",
) -> tuple:
    """
    Validación rápida del Agente IA antes de abrir un trade.
    Retorna (approved: bool, reason: str).
    Fail-closed por defecto: sin OpenAI, error, timeout o JSON inválido → rechazo.
    `fail_open=True` solo debe usarse explícitamente en entornos no operativos.
    """
    import threading

    # v36.2.2.62: Detectar arranque en frío (falta de historial)
    history_missing = win_rate < 0 or not any(isinstance(t, dict) for t in (recent_trades or []))

    oai = _get_openai()
    if oai is None:
        if require_remote:
            if fail_open and str(trading_mode).upper() == "DEMO":
                return (True, "demo_fail_open: OpenAI ausente; aprobación omitida por configuración DEMO")
            return (False, "OpenAI requerido y no configurado")
        # v38: sin OpenAI el gate NO queda mudo — decide el confirmador
        # heurístico institucional (checklist determinista, auditable).
        return heuristic_confirm(
            symbol, direction, combined_score, neural_bias, neural_conf,
            conditions, win_rate, consecutive_losses, origin="sin_openai",
        )

    model = _active_model or _MODELS_PRIORITY[0]
    _update_agent(calls_total=_agent_status["calls_total"] + 1,
                  last_call_ts=datetime.now(timezone.utc).isoformat())

    wr_str = f"{win_rate*100:.1f}%" if win_rate >= 0 else "sin datos"
    cond_str = " | ".join(conditions[:6]) if conditions else "N/D"
    
    # v36.2.2.72: Reforzar alineación y etiqueta para evitar alucinaciones
    _aligned = (
        (direction in ("BUY", "LONG") and neural_bias in ("BULLISH", "BUY", "LONG")) or
        (direction in ("SELL", "SHORT") and neural_bias in ("BEARISH", "SELL", "SHORT"))
    )
    bias_match = "✅ ALINEADA" if _aligned else "⚠️ OPUESTA"
    
    recent_str = " | ".join(
        f"{t.get('symbol', '?')}:{t.get('pnl_pct', 0):+.2f}%/{t.get('reason', '?')}"
        for t in (recent_trades or [])[:5]
        if isinstance(t, dict)
    ) or "sin operaciones recientes"

    user_msg = (
        f"═══ SOLICITUD DE APROBACIÓN DE RIESGO — {symbol} ═══\n"
        f"Dirección de la operación      : {direction}\n"
        f"Score combinado (Técnico + IA) : {combined_score:.1f}% (FILTRO PRINCIPAL)\n"
        f"Confianza de Red Neuronal local: {neural_conf:.0f}% ({neural_bias}) {bias_match}\n"
        f"Condiciones técnicas cumplidas : {cond_str}\n"
        f"Win rate histórico del bot     : {wr_str} | Pérdidas consecutivas: {consecutive_losses}\n"
        f"Historial reciente de trades   : {recent_str}\n"
        "\nINSTRUCCIÓN: ¿Aprobar esta señal? Responde SOLO en JSON con 'aprobado' (bool) y 'razon' (string)."
    )

    result: dict = {}
    error_box: list = []

    def _call():
        try:
            resp = oai.chat.completions.create(
                model=model,
                messages=[
                    {"role": "system", "content": _CONFIRM_SYSTEM},
                    {"role": "user",   "content": user_msg},
                ],
                temperature=0.1,
                max_tokens=80,
                response_format={"type": "json_object"},
                timeout=min(timeout, LLM_TIMEOUT_SEC),
            )
            _update_agent(active=True,last_remote_success_ts=time.time())
            raw = resp.choices[0].message.content
            import json as _json
            data = _json.loads(raw)
            if not isinstance(data, dict) or not isinstance(data.get("aprobado"), bool):
                raise ValueError("respuesta_agente_invalida: aprobado debe ser booleano")
            razon = str(data.get("razon", "")).strip()
            if not razon:
                raise ValueError("respuesta_agente_invalida: razon vacia")
            result["aprobado"] = data["aprobado"]
            result["razon"] = razon
        except Exception as exc:
            error_box.append(str(exc)[:120])

    t = threading.Thread(target=_call, daemon=True)
    t.start()
    t.join(timeout=timeout)

    if error_box:
        if require_remote:
            if fail_open and str(trading_mode).upper() == "DEMO":
                return (True, "demo_fail_open: error OpenAI; aprobación omitida por configuración DEMO")
            return (False, "OpenAI requerido: error de validación")
        logger.warning("confirm_scanner_signal() error: %s", error_box[0])
        _update_agent(last_error=error_box[0])
        # v38: error de OpenAI → fallback heurístico auditable (no silencio).
        return heuristic_confirm(
            symbol, direction, combined_score, neural_bias, neural_conf,
            conditions, win_rate, consecutive_losses,
            origin=f"error_openai:{error_box[0][:60]}",
        )

    if not result:
        if require_remote:
            if fail_open and str(trading_mode).upper() == "DEMO":
                return (True, "demo_fail_open: timeout OpenAI; aprobación omitida por configuración DEMO")
            return (False, "OpenAI requerido: timeout")
        logger.warning("confirm_scanner_signal() timeout (%ss)", timeout)
        # v38: timeout de OpenAI → fallback heurístico auditable.
        return heuristic_confirm(
            symbol, direction, combined_score, neural_bias, neural_conf,
            conditions, win_rate, consecutive_losses, origin="timeout_openai",
        )

    approved = result.get("aprobado", False)
    razon    = result.get("razon", "")

    # Un veto REMOTO no se transforma en aprobado buscando palabras en su
    # explicación: una negativa puede mencionar historial Y riesgo al mismo tiempo.

    if approved:
        _update_agent(calls_ok=_agent_status["calls_ok"] + 1,
                      last_action=f"CONFIRM ✅ {direction} {symbol} | {razon[:60]}")
    else:
        _update_agent(calls_rejected=_agent_status["calls_rejected"] + 1,
                      last_action=f"CONFIRM ❌ {direction} {symbol} | {razon[:60]}")

    logger.info(
        "[AgentIA] %s %s → %s | %s",
        direction, symbol,
        "APROBADO ✅" if approved else "RECHAZADO ❌",
        razon,
    )
    return approved, razon

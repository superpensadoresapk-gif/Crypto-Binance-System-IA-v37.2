"""Configuración central: mismo contrato al arrancar y al editar desde la API."""
from __future__ import annotations

import math
import os

DEFAULT_CONFIG = {
    "usdt_per_trade": 10.0, "leverage": 3, "max_concurrent": 3,
    "trailing_stop_pct": 1.2, "trailing_activation_pct": 1.2,
    "trailing_before_tp1_demo": False, "use_trailing": True, "auto_trading": False,
    "scan_interval": 60, "scan_batch_size": 100, "scan_batch_delay": 0.05,
    "scan_max_workers": 8, "scan_futures": True, "scan_spot": False,
    "market_type": "FUTURES", "trading_mode": "DEMO", "initial_deposit": 0.0,
    "compound_auto": False, "scan_all_pairs": True, "min_volume_24h_usdt": 100_000_000.0,
    "whitelist_pairs": ["BTCUSDT", "ETHUSDT", "SOLUSDT", "NEARUSDT", "INJUSDT", "SUIUSDT", "BNBUSDT", "ADAUSDT"],
    "bluechip_pairs": ["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT"],
    "event_monitor_enabled": False, "order_manager_enabled": False,
    "min_projected_net_pnl_pct": 1.5, "min_projected_net_pnl_pct_spot": 1.8,
    "min_projected_net_pnl_pct_futures": 1.5, "profit_gate_target": "TP1",
    "engine_min_rr": 1.2, "engine_min_target_pct": 0.8,
    "default_slippage_pct": 0.10, "min_tp1_cost_multiple": 3.0,
    "require_openai_entry_approval": False, "openai_entry_timeout_sec": 8.0,
    "openai_fail_open_demo": False, "auto_capacity_demo": False,
    "sell_filter_enabled": True, "sell_min_score": 90.0,
    "loss_cooldown_minutes": 30, "max_symbol_losses": 2,
    "symbol_loss_window_minutes": 120, "max_consecutive_losses": 3,
    "drawdown_pause_minutes": 30, "max_altcoin_leverage": 5, "max_microcap_leverage": 3,
    "ai_entry_threshold": 0.55, "macro_soft_gate": True,
    "macro_penalty_opposite": 12.0, "macro_penalty_neutral": 8.0,
    "timestop_min": 0, "timestop_enabled": False, "timestop_profit_buffer_pct": 0.0,
    "engine_min_technical_score": 70.0, "engine_min_combined_score": 80.0,
    "engine_min_neural_confidence": 65.0, "engine_min_neural_priority": 60.0,
    "engine_altcoin_min_combined_score": 85.0, "engine_altcoin_min_technical_score": 72.0,
    "engine_altcoin_min_neural_confidence": 75.0,
    "engine_min_volume_ratio": 0.8, "engine_altcoin_min_volume_ratio": 0.85,
    "engine_min_adx": 14.0, "engine_high_vol_atr_trigger": 1.2,
    "engine_high_vol_volume_ratio": 1.0, "engine_high_vol_min_adx": 22.0,
    "rsi_priority_filter_enabled": False, "quality_mode": True,
    "require_neural_alignment": True, "reject_neural_neutral": True,
    "risk_history_max_age_hours": 72.0, "state_stale_after_hours": 72.0,
    "demo_execution_backend":"EXCHANGE", "signal_analysis_mode":"TECHNICAL",
    "use_limit_orders_on_close": False, "limit_order_timeout_sec": 5.0,
    "sniper_timeout_sec": 120.0, "sniper_market_fallback": False,
    "max_signal_age_sec": 600.0, "max_entry_drift_pct": 0.25,
    "fast_track_enabled": False, "fast_track_min_score": 92.0, "fast_track_min_neural": 70.0,
    "monitor_soft_restart_after_streak": 4, "monitor_watchdog_seconds": 60,
    "model_interval": "5m", "daily_training_enabled": False,
    "altcoin_size_multiplier": 0.5, "altcoin_tp1_r_multiple": 1.6,
    "bluechip_tp1_r_multiple": 1.6, "altcoin_trailing_activation_pct": 0.9,
    "altcoin_trailing_stop_pct": 1.0, "drawdown_reset_after_pause": True,
}

# Valores fuera del contrato se RECHAZAN; no se convierten silenciosamente.
BOUNDS = {
    "usdt_per_trade": (1.0, 1_000_000), "initial_deposit": (0.0, 1e12),
    "leverage": (1, 10), "max_concurrent": (1, 20), "scan_interval": (10, 3600),
    "scan_batch_size": (1, 100), "scan_batch_delay": (0, 5), "scan_max_workers": (1, 32),
    "min_volume_24h_usdt": (0, 1e13), "trailing_stop_pct": (0.01, 20),
    "trailing_activation_pct": (0.01, 50), "engine_min_rr": (0.5, 8),
    "engine_min_target_pct": (0.3, 50), "engine_min_technical_score": (65, 95),
    "engine_min_combined_score": (78, 99), "engine_min_neural_confidence": (55, 99),
    "engine_min_neural_priority": (55, 99), "engine_altcoin_min_combined_score": (78, 99),
    "engine_altcoin_min_technical_score": (65, 95), "engine_altcoin_min_neural_confidence": (55, 99),
    "engine_min_volume_ratio": (0.4, 5), "engine_altcoin_min_volume_ratio": (0.4, 5),
    "engine_min_adx": (12, 50), "engine_high_vol_atr_trigger": (0.2, 5),
    "engine_high_vol_volume_ratio": (0.4, 5), "engine_high_vol_min_adx": (12, 50),
    "ai_entry_threshold": (0.33, 0.85), "default_slippage_pct": (0, 5),
    "min_tp1_cost_multiple": (1, 20), "altcoin_size_multiplier": (0.1, 1),
    "altcoin_tp1_r_multiple": (1.15, 4), "bluechip_tp1_r_multiple": (1.15, 4),
    "min_projected_net_pnl_pct": (.1,100), "min_projected_net_pnl_pct_spot": (.1,100), "min_projected_net_pnl_pct_futures": (.1,100),
    "max_signal_age_sec": (60, 900), "max_entry_drift_pct": (0.01, 2),
    "sniper_timeout_sec": (5, 600), "openai_entry_timeout_sec": (1, 30),
    "max_altcoin_leverage": (1, 10), "max_microcap_leverage": (1, 10),
    "sell_min_score": (0, 99), "fast_track_min_score": (50, 100),
    "fast_track_min_neural": (0, 100), "limit_order_timeout_sec": (1, 15),
}


class ConfigError(ValueError):
    pass


def normalize_config(config: dict) -> dict:
    if not isinstance(config, dict):
        raise ConfigError("La configuración debe ser un objeto JSON")
    forbidden={"paper_trading_enabled","demo_simulation_enabled","allow_technical_paper","allow_technical_signals"}
    if forbidden.intersection(config):raise ConfigError("Opciones de simulación local eliminadas; usar Binance DEMO/REAL")
    result={**DEFAULT_CONFIG,**config}
    if result.get("scan_batch_delay") is None:
        result["scan_batch_delay"] = DEFAULT_CONFIG["scan_batch_delay"]
    for key, default in DEFAULT_CONFIG.items():
        value = result[key]
        if isinstance(default, bool):
            if not isinstance(value, bool):
                raise ConfigError(f"{key} requiere true/false JSON, no texto")
        elif isinstance(default, (int, float)):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ConfigError(f"{key} requiere un número finito")
            if isinstance(default, int) and int(value) != value:
                raise ConfigError(f"{key} requiere un entero")
            lo, hi = BOUNDS.get(key, (0, 1e9))
            if not lo <= value <= hi:
                raise ConfigError(f"{key} debe estar entre {lo} y {hi}")
            result[key] = int(value) if isinstance(default, int) else float(value)
        elif isinstance(default, list):
            if not isinstance(value, list) or any(not isinstance(s, str) for s in value):
                raise ConfigError(f"{key} requiere una lista de símbolos")
            result[key] = list(dict.fromkeys(s.strip().upper() for s in value if s.strip()))
    for key, allowed in {"trading_mode":{"DEMO","REAL"},
                         "signal_analysis_mode":{"TECHNICAL","NEURAL"},
                         "market_type": {"SPOT", "FUTURES"},
                         "demo_execution_backend":{"EXCHANGE"},
                         "profit_gate_target": {"TP1", "TP3"}, "model_interval": {"5m"}}.items():
        value = str(result[key]).strip().upper() if key != "model_interval" else str(result[key])
        if value not in allowed:
            raise ConfigError(f"{key} inválido: {value}")
        result[key] = value
    if result["max_microcap_leverage"] > result["max_altcoin_leverage"]:
        raise ConfigError("max_microcap_leverage no puede superar max_altcoin_leverage")
    if result["trading_mode"] == "REAL":
        result["openai_fail_open_demo"] = False
    # No-Martingala es una política, no un switch que el formulario pueda anular.
    result["compound_auto"]=False
    result["order_manager_enabled"]=False  # propietario único: StopController de AutoTrader
    result["timestop_enabled"] = result["timestop_enabled"] and result["timestop_min"] > 0
    return result


def configure_environment(cfg:dict):
    # Ningún valor de entorno habilita ejecución local en este build.
    os.environ.pop("CRYPTO_BOT_PAPER_MODE",None)
    os.environ["CRYPTO_BOT_TRADING_MODE"]=cfg["trading_mode"]
    os.environ["CRYPTO_BOT_EXECUTION_BACKEND"]="EXCHANGE"
    for key,env in {"ai_entry_threshold":"AI_ENTRY_THRESHOLD","risk_history_max_age_hours":"RISK_HISTORY_MAX_AGE_HOURS","state_stale_after_hours":"STATE_STALE_AFTER_HOURS"}.items():os.environ[env]=str(cfg[key])
    os.environ.setdefault("NEURAL_AUTO_PROMOTE","0")
    os.environ.setdefault("ALLOW_EVICTION","0")


def resolve_credentials(cfg: dict, db_row: dict = None):
    row = db_row or {}
    prefix = {"REAL":"BINANCE","DEMO":"BINANCE_DEMO"}[cfg["trading_mode"]]
    db_prefix = {"REAL":"binance","DEMO":"binance_demo"}[cfg["trading_mode"]]
    env_key=os.environ.get(prefix+'_API_KEY','').strip();env_secret=os.environ.get(prefix+'_API_SECRET','').strip()
    if env_key or env_secret:return env_key,env_secret
    return str(row.get(db_prefix+'_api_key') or '').strip(),str(row.get(db_prefix+'_api_secret') or '').strip()


def resolve_telegram(db_row: dict = None):
    """Token y chat efectivos: .env primero, después lo guardado en el panel."""
    row = db_row or {}
    return (os.environ.get('TELEGRAM_BOT_TOKEN','').strip() or str(row.get('telegram_token') or '').strip(),
            os.environ.get('TELEGRAM_CHAT_ID','').strip() or str(row.get('telegram_chat') or '').strip())

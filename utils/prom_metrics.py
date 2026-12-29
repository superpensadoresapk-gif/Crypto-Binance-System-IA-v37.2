"""Exportación Prometheus opcional (PROMETHEUS_ENABLED=1 y prometheus-client)."""
from __future__ import annotations

import os
import re
import threading
import time
import unicodedata

try:
    import prometheus_client as _pc
except ImportError:  # dependencia opcional
    _pc = None

_BUCKETS = (0.05, 0.1, 0.25, 0.5, 1, 2, 2.5, 5, 10, 20, 30, 60, 90, 120)
_MAX_REASONS = 30

_lock = threading.Lock()
_m = None
_reasons: set = set()
_last_bar_close = None  # epoch (s) de la última vela cerrada recibida


def enabled() -> bool:
    flag = os.environ.get("PROMETHEUS_ENABLED", "").strip().lower()
    return _pc is not None and flag in {"1", "true", "yes", "on"}


def _metrics():
    global _m
    if not enabled():
        return None
    with _lock:
        if _m is None:
            reg = _pc.CollectorRegistry()

            def counter(name, doc, labels=()):
                return _pc.Counter(name, doc, labels, registry=reg)

            def gauge(name, doc):
                return _pc.Gauge(name, doc, registry=reg)

            _m = {
                "registry": reg,
                "latency": _pc.Histogram(
                    "bot_stage_latency_seconds", "Latencia por etapa", ["stage"],
                    buckets=_BUCKETS, registry=reg),
                "lat_warn": counter("bot_lat_warnings_total", "Avisos LAT-WARN", ["stage"]),
                "analyzed": counter("bot_pairs_analyzed_total", "Pares analizados"),
                "rejected": counter("bot_pairs_rejected_total", "Pares rechazados", ["reason"]),
                "signals": counter("bot_signals_total", "Señales generadas"),
                "trades": counter("bot_trades_total", "Cierres vistos por el monitor", ["result"]),
                "errors": counter("bot_errors_total", "Errores registrados por el monitor"),
                "gauges": {name: gauge(name, doc) for name, doc in (
                    ("bot_up", "Proceso vivo"),
                    ("bot_scanner_running", "Scanner en marcha"),
                    ("bot_auto_trading_enabled", "Auto trading activo"),
                    ("bot_neural_ready", "Modelo neural listo"),
                    ("bot_open_trades", "Trades abiertos"),
                    ("bot_account_balance_usdt", "Balance de la cuenta"),
                    ("bot_scan_interval_seconds", "Intervalo de escaneo"),
                    ("bot_data_age_seconds", "Edad de la última vela cerrada recibida"),
                    ("bot_verified_pnl_usdt", "PnL VERIFIED"),
                    ("bot_verified_win_rate", "Win rate VERIFIED (0-100)"),
                )},
            }
            for result in ("win", "loss"):
                _m["trades"].labels(result=result)
        return _m


def observe_stage(stage: str, ms: float, warned: bool = False) -> None:
    m = _metrics()
    if m:
        m["latency"].labels(stage=stage).observe(ms / 1000.0)
        if warned:
            m["lat_warn"].labels(stage=stage).inc()


def _reason_label(reason: str) -> str:
    text = unicodedata.normalize("NFKD", str(reason)).encode("ascii", "ignore").decode()
    label = re.sub(r"[^a-z]+", "_", text.lower()).strip("_")[:40] or "other"
    with _lock:
        if label not in _reasons:
            if len(_reasons) >= _MAX_REASONS:
                return "other"
            _reasons.add(label)
    return label


def inc(metric: str, **labels) -> None:
    """Incrementa un contador. Nunca lanza: las métricas no deben parar el bot."""
    try:
        m = _metrics()
        if not m:
            return
        if "reason" in labels:
            labels["reason"] = _reason_label(labels["reason"])
        counter = m[metric]
        (counter.labels(**labels) if labels else counter).inc()
    except Exception:
        pass


def set_last_bar_close(epoch_s: float) -> None:
    global _last_bar_close
    _last_bar_close = float(epoch_s)


def render(gauges: dict):
    """Devuelve (cuerpo, content_type); None en un gauge se publica como NaN."""
    m = _metrics()
    values = dict(gauges, bot_up=1)
    values["bot_data_age_seconds"] = (
        time.time() - _last_bar_close if _last_bar_close else None)
    for name, value in values.items():
        if name in m["gauges"]:
            m["gauges"][name].set(float("nan") if value is None else float(value))
    return _pc.generate_latest(m["registry"]), _pc.CONTENT_TYPE_LATEST

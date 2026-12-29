"""Histogramas de latencia en proceso (ring buffer thread-safe).

Variables de entorno: LATENCY_HISTOGRAMS=0 desactiva; LAT_HIST_SAMPLES (2048);
LAT_WARN_{FETCH,ANALYZE,SCAN,ORDER,SL}_MS.
"""
from __future__ import annotations

import logging
import math
import os
import threading
import time
from collections import deque
from contextlib import contextmanager
from typing import Callable, Optional

logger = logging.getLogger(__name__)

# métrica -> (variable de entorno, umbral por defecto en ms)
_THRESHOLDS = {
    "fetch.klines": ("LAT_WARN_FETCH_MS", 1500.0),
    "analyze.total": ("LAT_WARN_ANALYZE_MS", 800.0),
    "scan.cycle": ("LAT_WARN_SCAN_MS", 60000.0),
    "order.ack": ("LAT_WARN_ORDER_MS", 1000.0),
    "order.sl_place": ("LAT_WARN_SL_MS", 1500.0),
}

_lock = threading.Lock()
_samples: dict = {}
_alert_callback: Optional[Callable[[str, float, float], None]] = None


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, "") or default)
    except ValueError:
        return default


def enabled() -> bool:
    return os.environ.get("LATENCY_HISTOGRAMS", "1").strip() != "0"


def set_alert_callback(
    callback: Optional[Callable[[str, float, float], None]]
) -> None:
    """Registra/desactiva callback para muestras sobre su umbral.

    Recibe nombre de métrica, duración en ms y umbral en ms. El callback debe
    retornar rápidamente; para notificaciones de red, solo debe encolar el evento.
    """
    if callback is not None and not callable(callback):
        raise TypeError("callback debe ser callable o None")

    global _alert_callback
    with _lock:
        _alert_callback = callback


def observe(name: str, ms: float) -> None:
    """Registra una muestra en milisegundos. Nunca lanza hacia el llamante."""
    if not enabled():
        return
    size = max(1, int(_env_float("LAT_HIST_SAMPLES", 2048)))
    with _lock:
        ring = _samples.get(name)
        if ring is None:
            ring = _samples[name] = deque(maxlen=size)
        ring.append(float(ms))

    warned = False
    alert_callback = None
    threshold_ms = None
    limit = _THRESHOLDS.get(name)
    if limit:
        threshold_ms = _env_float(*limit)
        if ms > threshold_ms:
            warned = True
            logger.warning("[LAT-WARN] %s tardó %.0f ms (umbral %.0f ms)",
                           name, ms, threshold_ms)
            # Copiar el callback bajo lock y ejecutarlo fuera para no bloquear
            # el registro concurrente de las muestras.
            with _lock:
                alert_callback = _alert_callback
    try:
        from utils import prom_metrics
        prom_metrics.observe_stage(name, ms, warned)
    except Exception:
        logger.debug("No se pudo exportar %s a Prometheus", name, exc_info=True)

    # Callback de baja latencia: debe encolar, nunca hacer HTTP aquí.
    if warned and alert_callback is not None:
        try:
            alert_callback(name, float(ms), float(threshold_ms))
        except Exception:
            logger.exception("[LAT-ALERT] Falló el callback de latencia")


@contextmanager
def span(name: str):
    """Mide el bloque; deja la duración en meta["ms"] (también si hay excepción)."""
    meta = {"ms": 0.0}
    start = time.perf_counter()
    try:
        yield meta
    finally:
        meta["ms"] = (time.perf_counter() - start) * 1000.0
        observe(name, meta["ms"])


def _percentile(ordered: list, q: float) -> float:
    return ordered[max(0, math.ceil(q * len(ordered)) - 1)]


def snapshot() -> dict:
    with _lock:
        data = {k: list(v) for k, v in _samples.items() if v}
    out = {}
    for name, values in data.items():
        s = sorted(values)
        out[name] = {
            "count": len(s),
            "p50_ms": round(_percentile(s, 0.50), 2),
            "p95_ms": round(_percentile(s, 0.95), 2),
            "p99_ms": round(_percentile(s, 0.99), 2),
            "mean_ms": round(sum(s) / len(s), 2),
            "min_ms": round(s[0], 2),
            "max_ms": round(s[-1], 2),
            "last_ms": round(values[-1], 2),
        }
    return out


def summary_line() -> str:
    return " | ".join(
        f"{n}:n={v['count']} p50={v['p50_ms']} p95={v['p95_ms']}"
        for n, v in sorted(snapshot().items())
    )


def reset() -> None:
    with _lock:
        _samples.clear()

"""Validación causal de OHLCV. No sustituye un mercado por otro ni inventa velas."""
from __future__ import annotations
import re
from typing import Optional
import numpy as np
import pandas as pd

class MarketDataError(ValueError):
    pass

def interval_ms(interval: str) -> int:
    match = re.fullmatch('([1-9][0-9]*)([mhdw])', str(interval))
    if not match:
        raise MarketDataError(f'Intervalo no soportado: {interval!r}')
    return int(match[1]) * {'m': 60000, 'h': 3600000, 'd': 86400000, 'w': 604800000}[match[2]]

def utc_timestamps(values):
    """Binance expresa epoch en MILISEGUNDOS, no en nanosegundos."""
    if pd.api.types.is_numeric_dtype(values):
        return pd.to_datetime(values, unit='ms', utc=True, errors='coerce')
    return pd.to_datetime(values, utc=True, errors='coerce')

def validate_ohlcv(df: pd.DataFrame, interval: str='5m', *, now: Optional[object]=None, min_bars: int=1, max_stale_intervals: float=2.0, require_contiguous: bool=True) -> pd.DataFrame:
    """Devuelve una copia validada. `now=None` permite replay histórico explícito.

    No corrige OHLC imposibles/NaN, ni utiliza la vela en formación. La frescura
    se mide respecto al último cierre esperado de CADA timeframe, no a 5m
    para todos los marcos. Los duplicados con valores diferentes fallan.
    """
    if not isinstance(df, pd.DataFrame) or df.empty:
        raise MarketDataError('OHLCV ausente o vacío')
    required = ['open', 'high', 'low', 'close', 'volume']
    missing = [col for col in required if col not in df]
    if missing:
        raise MarketDataError('Columnas OHLCV ausentes: ' + ', '.join(missing))
    out = df.copy(deep=True)
    if 'timestamp' not in out:
        if not isinstance(out.index, pd.DatetimeIndex):
            raise MarketDataError('OHLCV sin timestamp UTC')
        out['timestamp'] = out.index
    out['timestamp'] = utc_timestamps(out['timestamp'])
    if out['timestamp'].isna().any():
        raise MarketDataError('Timestamp inválido')
    for col in required:
        out[col] = pd.to_numeric(out[col], errors='coerce')
    values = out[required].to_numpy(dtype=float)
    if not np.isfinite(values).all():
        raise MarketDataError('OHLCV contiene NaN o infinito')
    if (out[['open', 'high', 'low', 'close']] <= 0).any().any() or (out['volume'] < 0).any():
        raise MarketDataError('Precios no positivos o volumen negativo')
    eps = np.maximum(out['high'].to_numpy() * 1e-12, 1e-12)
    if (out['high'] + eps < out[['open', 'close', 'low']].max(axis=1)).any() or (out['low'] - eps > out[['open', 'close', 'high']].min(axis=1)).any():
        raise MarketDataError('OHLC imposible (high/low no contienen open/close)')
    duplicates = out[out['timestamp'].duplicated(keep=False)]
    if not duplicates.empty:
        if (duplicates.groupby('timestamp')[required].nunique() > 1).any().any():
            raise MarketDataError('Velas duplicadas contradictorias')
        out = out.drop_duplicates('timestamp', keep='last')
    out = out.sort_values('timestamp').reset_index(drop=True)
    step = pd.Timedelta(milliseconds=interval_ms(interval))
    closed_at = out['timestamp'] + step
    if now is not None:
        clock = pd.Timestamp(now)
        clock = clock.tz_localize('UTC') if clock.tzinfo is None else clock.tz_convert('UTC')
        out = out.loc[closed_at <= clock].copy()
        if out.empty:
            raise MarketDataError('Solo hay velas en formación')
        last_close = out['timestamp'].iloc[-1] + step
        expected_close = clock.floor(step)
        age = (expected_close - last_close).total_seconds()
        if age > max(0.0, max_stale_intervals - 1.0) * step.total_seconds() + 2.0:
            raise MarketDataError(f'Feed obsoleto {interval}: último cierre {last_close.isoformat()}')
    if len(out) < min_bars:
        raise MarketDataError(f'Historia insuficiente {interval}: {len(out)} < {min_bars}')
    tail = out['timestamp'].tail(max(min_bars, 200))
    if require_contiguous and len(tail) > 1 and (not (tail.diff().iloc[1:] == step).all()):
        raise MarketDataError(f'Huecos o timestamps desalineados en {interval}')
    out.attrs.update(df.attrs)
    out.attrs.update(interval=interval, closed_candles=True, last_bar_open=out['timestamp'].iloc[-1].isoformat(), last_bar_close=(out['timestamp'].iloc[-1] + step).isoformat())
    return out.reset_index(drop=True)

def closed_resample(df: pd.DataFrame, target: str, base: str='5m') -> Optional[pd.DataFrame]:
    """Agrega SOLO bloques completos: elimina primera/última vela HTF parcial."""
    aliases = {'15min': '15m', '60min': '1h'}
    target = aliases.get(target, target)
    try:
        source = validate_ohlcv(df, base, require_contiguous=False)
        base_ms, target_ms = (interval_ms(base), interval_ms(target))
        if target_ms < base_ms or target_ms % base_ms:
            return None
        indexed = source.set_index('timestamp')
        rule = pd.Timedelta(milliseconds=target_ms)
        agg = indexed.resample(rule, origin='epoch', label='left', closed='left').agg({'open': 'first', 'high': 'max', 'low': 'min', 'close': 'last', 'volume': 'sum'})
        counts = indexed['close'].resample(rule, origin='epoch', label='left', closed='left').count()
        as_of = source['timestamp'].iloc[-1] + pd.Timedelta(milliseconds=base_ms)
        agg = agg.loc[(counts == target_ms // base_ms) & (agg.index + rule <= as_of)].dropna()
        if agg.empty:
            return None
        agg = agg.reset_index()
        return validate_ohlcv(agg, target, require_contiguous=True)
    except (MarketDataError, ValueError, KeyError, TypeError):
        return None

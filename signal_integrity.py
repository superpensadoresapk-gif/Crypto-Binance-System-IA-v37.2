"""Fail-closed validation helpers for multi-timeframe signal integrity."""
from typing import Mapping, Tuple
_REQUIRED_TIMEFRAMES = ('5m', '15m', '1h')

def validate_mtf_direction(direction: str, snapshots: Mapping[str, Mapping[str, object]], require_all: bool=True) -> Tuple[bool, str]:
    """Require fresh/valid directional snapshots matching the proposed side.

    Callers are responsible for setting ``ok`` only when the data are complete,
    closed-candle, and within their freshness policy. Missing/neutral/conflicting
    data fail closed; no model score can override this structural gate.

    v37.2 (BUG-4): con ``require_all=False`` se permite que 15m/1h estén en
    NEUTRAL siempre que (a) el TF de entrada 5m alinee con la señal y (b) al
    menos uno de los TF de confirmación alinee. Un sesgo OPUESTO en cualquier
    TF sigue siendo fail-closed. Esto evita descartar setups válidos cuando un
    TF superior está plano, sin abrir la puerta a señales contra-tendencia.
    """
    side = str(direction or '').strip().upper()
    expected = {'BUY': 'BULLISH', 'LONG': 'BULLISH', 'SELL': 'BEARISH', 'SHORT': 'BEARISH'}.get(side)
    if expected is None:
        return (False, 'bias_neutral_sin_direccion')
    snap_5m = snapshots.get('5m')
    if not isinstance(snap_5m, Mapping) or snap_5m.get('ok') is not True:
        return (False, '5m: datos ausentes o inválidos')
    bias_5m = str(snap_5m.get('bias') or '').strip().upper()
    if bias_5m != expected:
        return (False, f"5m: sesgo {bias_5m or 'UNKNOWN'} distinto de {expected}")
    if require_all:
        for timeframe in ('15m', '1h'):
            snap = snapshots.get(timeframe)
            if not isinstance(snap, Mapping) or snap.get('ok') is not True:
                return (False, f'{timeframe}: datos ausentes o inválidos')
            bias = str(snap.get('bias') or '').strip().upper()
            if bias != expected:
                return (False, f"{timeframe}: sesgo {bias or 'UNKNOWN'} distinto de {expected}")
        return (True, '5m/15m/1h alineados con la señal')
    confirmations = 0
    for timeframe in ('15m', '1h'):
        snap = snapshots.get(timeframe)
        if not isinstance(snap, Mapping) or snap.get('ok') is not True:
            return (False, f'{timeframe}: datos ausentes o inválidos')
        bias = str(snap.get('bias') or '').strip().upper()
        if bias == expected:
            confirmations += 1
        elif bias in ('', 'UNKNOWN', 'NEUTRAL'):
            continue
        else:
            return (False, f'{timeframe}: sesgo {bias} opuesto a {expected}')
    if confirmations >= 1:
        if confirmations >= 2:
            return (True, '5m/15m/1h alineados con la señal')
        return (True, '5m alineado + 1 confirmación (NEUTRAL tolerado en el otro TF)')
    return (False, 'sin confirmación en 15m/1h (ambos NEUTRAL)')

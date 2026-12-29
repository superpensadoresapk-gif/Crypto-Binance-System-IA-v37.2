"""Filtro de costos en TP1. Fracciones de fee y porcentajes de slippage explícitos."""
from __future__ import annotations
import math

def round_trip_cost_pct(fee_rate: float, slippage_pct: float) -> float:
    fee_rate, slippage_pct = (float(fee_rate), float(slippage_pct))
    if not all((math.isfinite(x) and x >= 0 for x in (fee_rate, slippage_pct))):
        raise ValueError('Comisión/slippage deben ser finitos y no negativos')
    return 2.0 * fee_rate * 100.0 + 2.0 * slippage_pct

def tp1_cost_check(side: str, entry: float, tp1: float, fee_rate: float, slippage_pct: float, multiple: float) -> tuple[bool, dict]:
    try:
        entry, tp1, multiple = (float(entry), float(tp1), float(multiple))
        cost = round_trip_cost_pct(fee_rate, slippage_pct)
    except (TypeError, ValueError, OverflowError):
        return (False, {'reason': 'COST_INPUT_INVALID'})
    info = {'round_trip_cost_pct': round(cost, 4), 'required_multiple': multiple}
    if str(side).upper() not in {'BUY', 'SELL'}:
        return (False, {**info, 'reason': 'DIRECTION_INVALID'})
    if not all((math.isfinite(x) and x > 0 for x in (entry, tp1, multiple))):
        return (False, {**info, 'reason': 'COST_INPUT_INVALID'})
    move = (tp1 - entry) / entry * 100 if str(side).upper() == 'BUY' else (entry - tp1) / entry * 100
    info.update(tp1_move_pct=round(move, 4), multiple_achieved=round(move / cost, 3) if cost else None)
    if move <= 0 or move + 1e-09 < multiple * cost:
        return (False, {**info, 'reason': 'TP1_INFERIOR_A_N_VECES_EL_COSTO'})
    return (True, {**info, 'reason': 'TP1_SUPERA_COSTO'})

def tp1_covers_costs(*, side, entry, tp1, fee_rate, slippage_pct, multiple):
    ok, info = tp1_cost_check(side, entry, tp1, fee_rate, slippage_pct, multiple)
    return (ok, f"{info['reason']}: {info}")

"""
smart_close_guard.py — Módulo de Cierre Inteligente
═══════════════════════════════════════════════════

Modificado para estabilización:
- El SL se respeta si el precio ya tocó el stop.
- Se mantiene bypass de breakeven.
- Se mantienen límites de emergencia.
- Corrección de errores de sintaxis.
"""
import os
import json
import logging
import threading
from typing import Optional, Dict, Tuple, Any
from datetime import datetime, timezone
import numpy as np
import pandas as pd
logger = logging.getLogger('SmartCloseGuard')
MIN_CONFIRMING_TFS = 2
TP1_GRACE_DISTANCE_PCT = 0.5
TP1_GRACE_PERIOD_SECS = 120
MIN_VOLUME_RATIO_FOR_CLOSE = 0.4
FLASH_MOVE_THRESHOLD_PCT = 2.0
IA_REVERSAL_CONFIDENCE = 78.0
ADX_MIN_TREND = 18.0
MIN_SCORE_REVERSAL = 78.0
RESPECT_SL_ALWAYS = True
MAX_SL_BREACH_MULTIPLE = 1.25
HARD_MAX_LOSS_PCT = 4.0
ALLOW_GUARD_FOR_TRAILING = True
ANTI_ZOMBIE_ENABLED = os.getenv('ANTI_ZOMBIE_ENABLED', '1').strip().lower() not in {'0', 'false', 'no', 'off'}
ANTI_ZOMBIE_HOURS = max(0.25, float(os.getenv('ANTI_ZOMBIE_HOURS', '4')))
ANTI_ZOMBIE_MAX_MOVE_PCT = max(0.01, float(os.getenv('ANTI_ZOMBIE_MAX_MOVE_PCT', '1.0')))
_guard_cache: Dict[str, Any] = {}
_cache_lock = None

def _get_cache_lock():
    global _cache_lock
    if _cache_lock is None:
        _cache_lock = threading.Lock()
    return _cache_lock

def get_cache_key(trade_id: str, interval: str) -> str:
    return f'{trade_id}{interval}'

def _cache_df(trade_id: str, interval: str, df: pd.DataFrame):
    with _get_cache_lock():
        _guard_cache[get_cache_key(trade_id, interval)] = df

def _get_cached_df(trade_id: str, interval: str) -> Optional[pd.DataFrame]:
    with _get_cache_lock():
        return _guard_cache.get(get_cache_key(trade_id, interval))

def clear_cache():
    global _guard_cache
    with _get_cache_lock():
        _guard_cache.clear()

def _calculate_pnl_pct(trade, current_price: float) -> float:
    if trade.side == 'BUY':
        return (current_price - trade.entry_price) / trade.entry_price * 100
    return (trade.entry_price - current_price) / trade.entry_price * 100

def _price_at_or_beyond_sl(trade, current_price: float) -> bool:
    """
    Retorna True si el precio actual ya tocó o superó el SL.
    """
    try:
        if trade.stop_loss <= 0:
            return False
        if trade.side == 'BUY':
            return current_price <= trade.stop_loss
        return current_price >= trade.stop_loss
    except Exception:
        return False

def should_close_smart(trade, current_price: float, client: Optional[Any], engine: Optional[Any]=None, *, close_type: str='monitor') -> Tuple[bool, str]:
    """
    Decisión inteligente de cierre.

    Returns:
        (should_close: bool, reason: str)
    """
    try:
        pnl_pct = _calculate_pnl_pct(trade, current_price)
        sl_hit = _price_at_or_beyond_sl(trade, current_price)
        if ANTI_ZOMBIE_ENABLED:
            try:
                opened_at = datetime.fromisoformat(str(trade.opened_at).replace('Z', '+00:00'))
                if opened_at.tzinfo is None:
                    opened_at = opened_at.replace(tzinfo=timezone.utc)
                age_hours = (datetime.now(timezone.utc) - opened_at).total_seconds() / 3600.0
                move_pct = abs(float(pnl_pct))
                if age_hours >= ANTI_ZOMBIE_HOURS and move_pct <= ANTI_ZOMBIE_MAX_MOVE_PCT:
                    logger.warning('[ANTI-ZOMBIE] %s: %.2fh abierta, movimiento %.2f%% <= %.2f%%; cierre forzado', trade.symbol, age_hours, move_pct, ANTI_ZOMBIE_MAX_MOVE_PCT)
                    return (True, f'ANTI_ZOMBIE: {age_hours:.2f}h abierta, movimiento {move_pct:.2f}% <= {ANTI_ZOMBIE_MAX_MOVE_PCT:.2f}%')
            except Exception as exc:
                logger.debug('Anti-Zombie no pudo evaluar %s: %s', getattr(trade, 'symbol', '?'), exc)
        if close_type == 'eviction' and trade.tp1_hit:
            return (False, 'PROTECTED: TP1 already hit — never evict profitable trade')
        if close_type == 'sl' and sl_hit and (pnl_pct >= -0.5):
            return (True, f'BREAKEVEN_SL: PnL={pnl_pct:+.2f}% — cierre en breakeven/positivo siempre permitido')
        if RESPECT_SL_ALWAYS and close_type in ('sl', 'max_move') and sl_hit:
            return (True, f'SL_PRICE_REACHED: precio actual tocó SL técnico — cierre permitido sin bloqueo MTF')
        if pnl_pct < 0 and abs(pnl_pct) >= HARD_MAX_LOSS_PCT:
            logger.warning(f'🚨 SmartCloseGuard EMERGENCIA [{trade.symbol}]: PnL={pnl_pct:+.2f}% supera techo absoluto {HARD_MAX_LOSS_PCT}%')
            return (True, f'EMERGENCY_MAX_LOSS: PnL={pnl_pct:+.2f}% ≥ {HARD_MAX_LOSS_PCT}% — cierre inmediato')
        if pnl_pct < 0:
            try:
                sl_dist_pct = abs(trade.entry_price - trade.stop_loss) / trade.entry_price * 100
                if sl_dist_pct > 0:
                    max_allowed_loss = sl_dist_pct * MAX_SL_BREACH_MULTIPLE
                    if abs(pnl_pct) >= max_allowed_loss:
                        logger.warning(f'🚨 SmartCloseGuard EMERGENCIA [{trade.symbol}]: PnL={pnl_pct:+.2f}% supera {MAX_SL_BREACH_MULTIPLE}×SL ({sl_dist_pct:.2f}% → límite={max_allowed_loss:.2f}%)')
                        return (True, f'EMERGENCY_SL_BREACH: PnL={pnl_pct:+.2f}% ≥ {MAX_SL_BREACH_MULTIPLE}× distancia SL — cierre forzado')
            except Exception:
                pass
        if not client:
            logger.warning(f'SmartCloseGuard [{trade.symbol}]: sin cliente — manteniendo trade por precaución')
            return (False, 'No client available — maintaining trade for safety')
        if not engine:
            try:
                from trading_engine import get_engine
                engine = get_engine()
            except Exception:
                engine = None
        if not ALLOW_GUARD_FOR_TRAILING and close_type == 'trailing':
            return (True, 'ALLOW_GUARD_FOR_TRAILING=False — trailing permitido')
        df_5m = _get_klines_safe(client, trade.symbol, '5m', 100, trade.id)
        df_15m = _get_klines_safe(client, trade.symbol, '15m', 50, trade.id)
        df_30m = _get_klines_safe(client, trade.symbol, '30m', 50, trade.id)
        reversal_direction = 'BEARISH' if trade.side == 'BUY' else 'BULLISH'
        mtf_reversal_score = _calculate_mtf_reversal_score(trade, current_price, reversal_direction, df_5m, df_15m, df_30m, engine)
        logger.info(f'🧠 SMART-CLOSE [{trade.symbol}] {close_type}: PnL={pnl_pct:+.2f}%, MTF_reversal_score={mtf_reversal_score:.1f}%')
        thresholds = {'eviction': MIN_SCORE_REVERSAL, 'trailing': MIN_SCORE_REVERSAL * 0.7, 'sl': MIN_SCORE_REVERSAL * 0.28, 'max_move': MIN_SCORE_REVERSAL * 0.28}
        threshold = thresholds.get(close_type, MIN_SCORE_REVERSAL * 0.7)
        if mtf_reversal_score < threshold:
            return (False, f'BLOCKED: MTF score={mtf_reversal_score:.1f}% < threshold={threshold:.1f}% — reversión no confirmada')
        if engine and getattr(engine, 'neural', None) and getattr(engine.neural, 'ready', False) and (df_15m is not None):
            ia_result = _ia_reversal_check(trade, current_price, df_15m, engine, reversal_direction)
            if ia_result['block']:
                return (False, f"BLOCKED BY IA: IA predicts continuation (conf={ia_result['confidence']:.1f}%)")
        if close_type in ('trailing', 'eviction') and df_15m is not None:
            vol_result = _volume_check(trade, df_15m, reversal_direction)
            if vol_result['block']:
                return (False, f"BLOCKED BY VOLUME: volumen insuficiente ({vol_result['ratio']:.2f}x avg)")
        if close_type in ('trailing', 'eviction'):
            grace_result = _tp1_grace_check(trade, current_price)
            if grace_result['block']:
                return (False, f"GRACE PERIOD: price is {grace_result['distance_pct']:.2f}% from TP1")
        if close_type in ('trailing', 'eviction') and df_5m is not None:
            flash_result = _flash_move_check(df_5m, trade.side)
            if flash_result['block']:
                return (False, f"FLASH MOVE DETECTED: {flash_result['pct']:.2f}% in one candle")
        return (True, f'CONFIRMED: All checks passed (MTF={mtf_reversal_score:.1f}%, close_type={close_type})')
    except Exception as e:
        logger.warning(f'⚠️ SmartCloseGuard error transitorio [{trade.symbol}]: {e} — manteniendo trade por precaución')
        return (False, f'ERROR_TRANSITORIO en SmartCloseGuard: {e}')

def _get_klines_safe(client, symbol: str, interval: str, limit: int, trade_id: str) -> Optional[pd.DataFrame]:
    cached = _get_cached_df(trade_id, interval)
    if cached is not None:
        return cached
    try:
        df = client.get_klines(symbol, interval, limit)
        if df is not None and len(df) > 0:
            _cache_df(trade_id, interval, df)
            return df
    except Exception as e:
        logger.debug(f'get_klines({symbol}, {interval}) failed: {e}')
    return None

def _calculate_mtf_reversal_score(trade, current_price: float, reversal_direction: str, df_5m: Optional[pd.DataFrame], df_15m: Optional[pd.DataFrame], df_30m: Optional[pd.DataFrame], engine: Optional[Any]) -> float:
    score = 0.0
    weights_total = 0.0
    tf_data = [('5m', df_5m, 20), ('15m', df_15m, 30), ('30m', df_30m, 30)]
    for tf_name, df, weight in tf_data:
        if df is None or len(df) < 30:
            continue
        weights_total += weight
        tf_score = _score_tf_reversal(trade, df, reversal_direction, engine)
        if tf_score > 0:
            score += weight * (tf_score / 100.0)
    if weights_total == 0:
        return 30.0
    return min(100.0, score / weights_total * 100.0)

def _score_tf_reversal(trade, df: pd.DataFrame, reversal_direction: str, engine: Optional[Any]) -> float:
    """
    Score 0-100 de cuánto confirma este TF que hay reversión.
    """
    score = 0.0
    try:
        close = df['close'].astype(float)
        high = df['high'].astype(float)
        low = df['low'].astype(float)
        vol = df['volume'].astype(float)
        open_ = df['open'].astype(float)
        c = close.iloc[-1]
        prev_c = close.iloc[-2]
        ema20 = close.ewm(span=20, adjust=False).mean()
        e20 = ema20.iloc[-1]
        if reversal_direction == 'BEARISH':
            if c < e20 and prev_c >= ema20.iloc[-2]:
                score += 25
            elif c < e20:
                score += 10
        elif c > e20 and prev_c <= ema20.iloc[-2]:
            score += 25
        elif c > e20:
            score += 10
        ema50 = close.ewm(span=50, adjust=False).mean()
        e50 = ema50.iloc[-1]
        if reversal_direction == 'BEARISH':
            if c < e50:
                score += 15
        elif c > e50:
            score += 15
        try:
            adx = _calculate_adx(df)
            if adx > ADX_MIN_TREND:
                h = df['high'].astype(float)
                l = df['low'].astype(float)
                c_adx = df['close'].astype(float)
                tr = pd.concat([h - l, (h - c_adx.shift(1)).abs(), (l - c_adx.shift(1)).abs()], axis=1).max(axis=1)
                dm_plus = h.diff()
                dm_minus = -l.diff()
                dm_plus = dm_plus.where((dm_plus > dm_minus) & (dm_plus > 0), 0.0)
                dm_minus = dm_minus.where((dm_minus > dm_plus) & (dm_minus > 0), 0.0)
                atr14 = tr.rolling(14).mean()
                di_pos = 100 * dm_plus.rolling(14).mean() / (atr14 + 1e-10)
                di_neg = 100 * dm_minus.rolling(14).mean() / (atr14 + 1e-10)
                di_pos_v = float(di_pos.iloc[-1]) if np.isfinite(di_pos.iloc[-1]) else 0.0
                di_neg_v = float(di_neg.iloc[-1]) if np.isfinite(di_neg.iloc[-1]) else 0.0
                if reversal_direction == 'BEARISH' and di_neg_v > di_pos_v:
                    score += 20
                elif reversal_direction == 'BULLISH' and di_pos_v > di_neg_v:
                    score += 20
        except Exception:
            pass
        try:
            ema12 = close.ewm(span=12, adjust=False).mean()
            ema26 = close.ewm(span=26, adjust=False).mean()
            macd = ema12 - ema26
            sig = macd.ewm(span=9, adjust=False).mean()
            hist = (macd - sig).iloc[-1]
            hist_prev = (macd - sig).iloc[-2]
            if reversal_direction == 'BEARISH':
                if hist < 0:
                    score += 10
                if hist < 0 and hist_prev >= 0:
                    score += 15
            else:
                if hist > 0:
                    score += 10
                if hist > 0 and hist_prev <= 0:
                    score += 15
        except Exception:
            pass
        try:
            rh = high.rolling(10).max().shift(1)
            rl = low.rolling(10).min().shift(1)
            if reversal_direction == 'BEARISH':
                if c < rl.iloc[-1] and c > 0:
                    score += 15
            elif c > rh.iloc[-1] and c > 0:
                score += 15
        except Exception:
            pass
        try:
            vol_avg = vol.rolling(20).mean()
            vol_ratio = vol.iloc[-1] / (vol_avg.iloc[-1] + 1e-10)
            is_bearish_candle = c < open_.iloc[-1]
            is_bullish_candle = c > open_.iloc[-1]
            if reversal_direction == 'BEARISH' and is_bearish_candle and (vol_ratio > 1.0):
                score += 10
            elif reversal_direction == 'BULLISH' and is_bullish_candle and (vol_ratio > 1.0):
                score += 10
        except Exception:
            pass
        return min(100.0, score)
    except Exception as e:
        logger.debug(f'TF reversal score error: {e}')
        return 0.0

def _calculate_adx(df: pd.DataFrame, period: int=14) -> float:
    try:
        h = df['high'].astype(float)
        l = df['low'].astype(float)
        c = df['close'].astype(float)
        if len(df) < period * 2:
            return 0.0
        tr = pd.concat([h - l, (h - c.shift(1)).abs(), (l - c.shift(1)).abs()], axis=1).max(axis=1)
        dm_plus = h.diff()
        dm_minus = -l.diff()
        dm_plus = dm_plus.where((dm_plus > dm_minus) & (dm_plus > 0), 0.0)
        dm_minus = dm_minus.where((dm_minus > dm_plus) & (dm_minus > 0), 0.0)
        atr14 = tr.rolling(period).mean()
        di_pos = 100 * dm_plus.rolling(period).mean() / (atr14 + 1e-10)
        di_neg = 100 * dm_minus.rolling(period).mean() / (atr14 + 1e-10)
        dx = 100 * (di_pos - di_neg).abs() / (di_pos + di_neg + 1e-10)
        adx = dx.rolling(period).mean()
        val = float(adx.iloc[-1])
        return val if np.isfinite(val) else 0.0
    except Exception:
        return 0.0

def _ia_reversal_check(trade, current_price: float, df_15m: pd.DataFrame, engine: Any, reversal_direction: str) -> Dict[str, Any]:
    try:
        from trading_engine import FeatureExtractor
        fe = FeatureExtractor()
        features = fe.calculate(df_15m)
        if features is None:
            return {'block': False, 'confidence': 0.0, 'bias': 'NEUTRAL'}
        ia_bias, ia_confidence = engine.neural.predict(features)
        if trade.side == 'BUY':
            if ia_bias == 'BULLISH' and ia_confidence >= IA_REVERSAL_CONFIDENCE:
                return {'block': True, 'confidence': ia_confidence, 'bias': ia_bias}
        elif ia_bias == 'BEARISH' and ia_confidence >= IA_REVERSAL_CONFIDENCE:
            return {'block': True, 'confidence': ia_confidence, 'bias': ia_bias}
        return {'block': False, 'confidence': ia_confidence, 'bias': ia_bias}
    except Exception as e:
        logger.debug(f'IA reversal check error: {e}')
        return {'block': False, 'confidence': 0.0, 'bias': 'NEUTRAL'}

def _volume_check(trade, df_15m: pd.DataFrame, reversal_direction: str) -> Dict[str, Any]:
    try:
        vol = df_15m['volume'].astype(float)
        vol_avg = vol.rolling(20).mean()
        vol_ratio = float(vol.iloc[-1] / (vol_avg.iloc[-1] + 1e-10))
        if vol_ratio < MIN_VOLUME_RATIO_FOR_CLOSE:
            return {'block': True, 'ratio': vol_ratio}
        return {'block': False, 'ratio': vol_ratio}
    except Exception as e:
        logger.debug(f'Volume check error: {e}')
        return {'block': False, 'ratio': 1.0}

def _tp1_grace_check(trade, current_price: float) -> Dict[str, Any]:
    if trade.tp1 <= 0:
        return {'block': False, 'distance_pct': 0.0}
    if trade.side == 'BUY':
        distance_pct = (trade.tp1 - current_price) / current_price * 100
        is_close = distance_pct <= TP1_GRACE_DISTANCE_PCT and distance_pct >= 0
    else:
        distance_pct = (current_price - trade.tp1) / current_price * 100
        is_close = distance_pct <= TP1_GRACE_DISTANCE_PCT and distance_pct >= 0
    if is_close:
        return {'block': True, 'distance_pct': distance_pct}
    return {'block': False, 'distance_pct': distance_pct}

def _flash_move_check(df_5m: pd.DataFrame, side: str) -> Dict[str, Any]:
    try:
        open_ = df_5m['open'].astype(float)
        close = df_5m['close'].astype(float)
        high = df_5m['high'].astype(float)
        low = df_5m['low'].astype(float)
        last_candle_change = abs(close.iloc[-1] - open_.iloc[-1]) / (open_.iloc[-1] + 1e-10) * 100
        ranges = (high - low) / (open_ + 1e-10) * 100
        avg_range = ranges.rolling(10).mean().iloc[-2]
        last_range = ranges.iloc[-1]
        if avg_range > 0 and last_range > avg_range * 3 and (last_candle_change > FLASH_MOVE_THRESHOLD_PCT):
            return {'block': True, 'pct': last_candle_change}
        return {'block': False, 'pct': last_candle_change}
    except Exception as e:
        logger.debug(f'Flash move check error: {e}')
        return {'block': False, 'pct': 0.0}

def quick_reversal_check(trade, current_price: float, client: Optional[Any]) -> bool:
    """
    Verificación rápida sin IA para usar en ticks de trailing.
    """
    try:
        if not client:
            return True
        df = client.get_klines(trade.symbol, '5m', 50)
        if df is None or len(df) < 30:
            return True
        close = df['close'].astype(float)
        ema20 = close.ewm(span=20, adjust=False).mean()
        c = close.iloc[-1]
        e20 = ema20.iloc[-1]
        if trade.side == 'BUY':
            if c > e20:
                if close.iloc[-1] > close.iloc[-5]:
                    return False
        elif c < e20:
            if close.iloc[-1] < close.iloc[-5]:
                return False
        return True
    except Exception as e:
        logger.debug(f'Quick reversal check error: {e}')
        return True

def log_close_decision(trade, current_price: float, close_reason: str, close_decision: Dict[str, Any]):
    try:
        log_entry = {'symbol': trade.symbol, 'side': trade.side, 'entry_price': trade.entry_price, 'close_price': current_price, 'close_reason': close_reason, 'pnl_pct': round(_calculate_pnl_pct(trade, current_price), 3), 'tp1_hit': trade.tp1_hit, 'entry_score': trade.entry_combined_score, 'ia_confidence': trade.entry_neural_confidence, 'close_decision': close_decision, 'timestamp': datetime.now(timezone.utc).isoformat()}
        data_dir = os.environ.get('CRYPTO_BOT_DATA_DIR', os.path.join(os.path.expanduser('~'), 'Crypto Binance System IA', 'Datos'))
        os.makedirs(data_dir, exist_ok=True)
        log_file = os.path.join(data_dir, 'close_decisions_log.json')
        try:
            existing = []
            if os.path.exists(log_file):
                with open(log_file, 'r') as f:
                    existing = json.load(f)
            existing.append(log_entry)
            existing = existing[-1000:]
            with open(log_file, 'w') as f:
                json.dump(existing, f, indent=2)
        except Exception:
            pass
    except Exception as e:
        logger.debug(f'Log close decision error: {e}')

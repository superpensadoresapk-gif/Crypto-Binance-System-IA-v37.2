"""
Backtester v38 — Validación histórica del pipeline de señales.

Ejecuta el MISMO TradingEngine de producción sobre datos históricos
descargados de Binance (público, sin API key) y simula la gestión de
posición del AutoTrader (TP1/TP2/TP3 parciales, SL, break-even y trailing
multi-etapa) barra a barra con precios high/low — sin lookahead: cada
señal se genera solo con las velas disponibles hasta ese instante y la
entrada se ejecuta en la apertura de la vela siguiente.

Produce métricas institucionales por símbolo y agregadas:
trades, win rate, profit factor, expectancy (R y USDT), max drawdown,
racha máxima de pérdidas, distribución por motivo de cierre, y un informe
Markdown en Datos/backtest_report.md.

Uso CLI:
    python backtest.py --symbols BTCUSDT,ETHUSDT --days 30 --step 3

Uso programático:
    from backtest import run_backtest
    report = run_backtest(["BTCUSDT", "ETHUSDT"], days=30)

NOTA: es una validación de investigación, no una garantía de resultados
futuros. El slippage y las comisiones se modelan de forma conservadora.
"""
from __future__ import annotations
import argparse
import json
import logging
import os
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import numpy as np
import pandas as pd
logger = logging.getLogger('Backtest')
_DATA_DIR = os.environ.get('CRYPTO_BOT_DATA_DIR') or os.path.join(os.path.dirname(os.path.abspath(__file__)), 'Datos')
REPORT_PATH = os.path.join(_DATA_DIR, 'backtest_report.md')
RESULTS_PATH = os.path.join(_DATA_DIR, 'backtest_results.json')
FEE_RATES = {'SPOT': 0.001, 'FUTURES': 0.0005}
DEFAULT_SLIPPAGE_PCT = 0.1
TP1_FRACTION = 1 / 3
TP2_FRACTION = 1 / 3
_backtest_state: Dict[str, Any] = {'running': False, 'progress': 0, 'status': 'idle', 'started_at': None, 'finished_at': None, 'error': None}
_state_lock = threading.Lock()

def get_backtest_state() -> Dict[str, Any]:
    with _state_lock:
        return dict(_backtest_state)

def _update_state(**kwargs) -> None:
    with _state_lock:
        _backtest_state.update(kwargs)

class _SimPosition:
    __slots__ = ('symbol', 'side', 'entry', 'qty_left', 'sl', 'tp1', 'tp2', 'tp3', 'sl_dist', 'usdt_amount', 'leverage', 'market_type', 'opened_bar', 'tp1_hit', 'tp2_hit', 'be_active', 'trail_active', 'trail_stop', 'max_price', 'min_price', 'realized', 'score', 'neural_conf')

    def __init__(self, signal, entry_price: float, usdt_amount: float, leverage: float, market_type: str, opened_bar: int):
        self.symbol = signal.symbol
        self.side = 'BUY' if str(signal.direction.value if hasattr(signal.direction, 'value') else signal.direction).upper() == 'BUY' else 'SELL'
        self.entry = float(entry_price)
        self.qty_left = 1.0
        self.sl = float(signal.stop_loss)
        self.tp1 = float(getattr(signal, 'tp1', 0.0) or 0.0)
        self.tp2 = float(getattr(signal, 'tp2', 0.0) or 0.0)
        self.tp3 = float(signal.take_profit)
        self.sl_dist = abs(self.entry - self.sl) or self.entry * 0.005
        self.usdt_amount = float(usdt_amount)
        self.leverage = float(leverage)
        self.market_type = market_type
        self.opened_bar = opened_bar
        self.tp1_hit = False
        self.tp2_hit = False
        self.be_active = False
        self.trail_active = False
        self.trail_stop = 0.0
        self.max_price = self.entry
        self.min_price = self.entry
        self.realized = 0.0
        self.score = float(getattr(signal, 'combined_score', 0.0) or 0.0)
        self.neural_conf = float(getattr(signal, 'neural_confidence', 0.0) or 0.0)

    @property
    def is_buy(self) -> bool:
        return self.side == 'BUY'

    def _pnl_for(self, exit_price: float, fraction: float) -> float:
        move = (exit_price - self.entry) / self.entry
        if not self.is_buy:
            move = -move
        gross = self.usdt_amount * self.leverage * move * fraction
        fees = self.usdt_amount * self.leverage * fraction * (FEE_RATES.get(self.market_type, 0.0005) * 2 + DEFAULT_SLIPPAGE_PCT / 100.0)
        return gross - fees

    def _close_fraction(self, price: float, fraction: float) -> float:
        pnl = self._pnl_for(price, fraction)
        self.realized += pnl
        self.qty_left -= fraction
        return pnl

def _simulate_bar(pos: _SimPosition, bar_high: float, bar_low: float, trail_activation_pct: float=1.2, trail_stop_pct: float=1.0, post_tp1_lock_pct: float=0.0035):
    """Procesa una vela contra la posición. Devuelve (closed, reason)."""
    if pos.is_buy:
        sl_hit = bar_low <= _effective_sl(pos)
        tp1_hit = not pos.tp1_hit and pos.tp1 > 0 and (bar_high >= pos.tp1)
        tp2_hit = pos.tp1_hit and (not pos.tp2_hit) and (pos.tp2 > 0) and (bar_high >= pos.tp2)
        tp3_hit = pos.tp3 > 0 and bar_high >= pos.tp3
    else:
        sl_hit = bar_high >= _effective_sl(pos)
        tp1_hit = not pos.tp1_hit and pos.tp1 > 0 and (bar_low <= pos.tp1)
        tp2_hit = pos.tp1_hit and (not pos.tp2_hit) and (pos.tp2 > 0) and (bar_low <= pos.tp2)
        tp3_hit = pos.tp3 > 0 and bar_low <= pos.tp3
    if sl_hit:
        pos._close_fraction(_effective_sl(pos), pos.qty_left)
        reason = 'CLOSED_TRAILING' if pos.trail_active else 'CLOSED_BREAK_EVEN' if pos.be_active else 'CLOSED_SL'
        return (True, reason)
    if tp1_hit:
        pos._close_fraction(pos.tp1, TP1_FRACTION)
        pos.tp1_hit = True
        pos.be_active = True
    if tp2_hit:
        pos._close_fraction(pos.tp2, min(TP2_FRACTION, pos.qty_left))
        pos.tp2_hit = True
    if tp3_hit and pos.qty_left > 0:
        pos._close_fraction(pos.tp3, pos.qty_left)
        return (True, 'CLOSED_TP3')
    pos.max_price = max(pos.max_price, bar_high)
    pos.min_price = min(pos.min_price, bar_low)
    if pos.qty_left > 0:
        fav_pct = (pos.max_price - pos.entry) / pos.entry * 100.0 if pos.is_buy else (pos.entry - pos.min_price) / pos.entry * 100.0
        if fav_pct >= trail_activation_pct:
            pos.trail_active = True
            if pos.is_buy:
                trail = pos.max_price * (1.0 - trail_stop_pct / 100.0)
                pos.trail_stop = max(pos.trail_stop, trail)
            else:
                trail = pos.min_price * (1.0 + trail_stop_pct / 100.0)
                pos.trail_stop = min(pos.trail_stop, trail) if pos.trail_stop else trail
    return (False, '')

def _effective_sl(pos: _SimPosition) -> float:
    sl = pos.sl
    if pos.be_active:
        be = pos.entry * (1.0 + post_lock(pos)) if pos.is_buy else pos.entry * (1.0 - post_lock(pos))
        sl = max(sl, be) if pos.is_buy else min(sl, be)
    if pos.trail_active and pos.trail_stop > 0:
        sl = max(sl, pos.trail_stop) if pos.is_buy else min(sl, pos.trail_stop)
    return sl

def post_lock(pos: _SimPosition) -> float:
    return 0.0035 if pos.tp1_hit else 0.0012

def run_backtest(symbols: Optional[List[str]]=None, days: int=30, interval: str='5m', step_bars: int=3, initial_balance: float=1000.0, usdt_per_trade: float=10.0, leverage: float=10.0, market_type: str='FUTURES', max_concurrent: int=3, engine_overrides: Optional[Dict[str, Any]]=None, progress_cb=None) -> Dict[str, Any]:
    """Backtest walk-forward del pipeline de señales de producción."""
    from trading_engine import TradingEngine
    from train_neural import download_30d, DAYS_HISTORY
    _update_state(running=True, progress=0, status='iniciando', started_at=datetime.now(timezone.utc).isoformat(), finished_at=None, error=None)
    t0 = time.time()
    engine = TradingEngine()
    if interval != '5m':
        raise ValueError('Pipeline causal de producción requiere base 5m')
    if market_type not in {'SPOT', 'FUTURES'}:
        raise ValueError('Mercado inválido')
    from runtime_config import DEFAULT_CONFIG
    overrides = {**DEFAULT_CONFIG, 'trading_mode': 'DEMO', 'demo_execution_backend':'EXCHANGE','signal_analysis_mode':'TECHNICAL'}
    if engine_overrides:
        overrides.update(engine_overrides)
    try:
        engine.configure_from_config(overrides)
    except Exception as exc:
        logger.warning('[BACKTEST] overrides parciales: %s', exc)
    days = max(3, int(days))
    symbols = [s.upper() for s in symbols or ['BTCUSDT', 'ETHUSDT', 'SOLUSDT']]
    equity = float(initial_balance)
    equity_curve: List[float] = [equity]
    trades: List[Dict[str, Any]] = []
    per_symbol: Dict[str, Dict[str, Any]] = {}
    for s_idx, symbol in enumerate(symbols):
        _update_state(status=f'descargando {symbol}', progress=int(s_idx / len(symbols) * 90))
        df = download_30d(symbol, interval, days=days, market_type=market_type)
        if df is None or len(df) < 400:
            logger.warning('[BACKTEST] %s sin datos suficientes', symbol)
            continue
        sym_trades: List[Dict[str, Any]] = []
        open_pos: Optional[_SimPosition] = None
        min_bar = 400
        for i in range(min_bar, len(df)):
            bar = df.iloc[i]
            if open_pos is not None:
                closed, reason = _simulate_bar(open_pos, float(bar['high']), float(bar['low']))
                if closed:
                    pnl = open_pos.realized
                    equity += pnl
                    equity_curve.append(equity)
                    sym_trades.append({'symbol': symbol, 'side': open_pos.side, 'entry': open_pos.entry, 'entry_bar': open_pos.opened_bar, 'exit_bar': i, 'pnl_usdt': round(pnl, 4), 'reason': reason, 'score': open_pos.score, 'neural_conf': open_pos.neural_conf, 'bars_held': i - open_pos.opened_bar})
                    open_pos = None
            if open_pos is None and i % max(1, step_bars) == 0 and (i + 1 < len(df)):
                window = df.iloc[:i + 1]
                try:
                    signal = engine.analyze_no_lock(symbol, window, market_type=market_type)
                except Exception:
                    signal = None
                if signal is not None:
                    entry = float(df.iloc[i + 1]['open'])
                    slip = entry * (DEFAULT_SLIPPAGE_PCT / 100.0)
                    entry = entry + slip if str(signal.direction.value) == 'BUY' else entry - slip
                    d = 1 if signal.direction.value == 'BUY' else -1
                    risk = (entry - signal.stop_loss) * d
                    reward = (signal.tp1 - entry) * d
                    if risk <= 0 or reward / risk < engine.MIN_RR or equity < usdt_per_trade:
                        continue
                    open_pos = _SimPosition(signal, entry, usdt_per_trade, leverage, market_type, i + 1)
        if open_pos is not None:
            last_close = float(df.iloc[-1]['close'])
            open_pos._close_fraction(last_close, open_pos.qty_left)
            pnl = open_pos.realized
            equity += pnl
            equity_curve.append(equity)
            sym_trades.append({'symbol': symbol, 'side': open_pos.side, 'entry': open_pos.entry, 'entry_bar': open_pos.opened_bar, 'exit_bar': len(df) - 1, 'pnl_usdt': round(pnl, 4), 'reason': 'CLOSED_END_OF_DATA', 'score': open_pos.score, 'neural_conf': open_pos.neural_conf, 'bars_held': len(df) - 1 - open_pos.opened_bar})
        trades.extend(sym_trades)
        per_symbol[symbol] = _symbol_metrics(sym_trades)
        if progress_cb:
            progress_cb(symbol, s_idx + 1, len(symbols))
    metrics = _aggregate_metrics(trades, equity_curve, initial_balance)
    report = {'ok': True, 'validation_type': 'RESEARCH_SIMULATION_NOT_INDEPENDENT_OOS', 'limitations': ['Símbolos secuenciales, no simulación simultánea de cartera', 'Sin funding/libro de órdenes', 'Costos estimados; no evidencia de rentabilidad', 'No se modifica el motor operativo'], 'generated_at': datetime.now(timezone.utc).isoformat(), 'params': {'symbols': symbols, 'days': days, 'interval': interval, 'step_bars': step_bars, 'initial_balance': initial_balance, 'usdt_per_trade': usdt_per_trade, 'leverage': leverage, 'market_type': market_type, 'fees': FEE_RATES.get(market_type, 0.0005), 'slippage_pct': DEFAULT_SLIPPAGE_PCT}, 'metrics': metrics, 'per_symbol': per_symbol, 'trades_count': len(trades), 'duration_sec': round(time.time() - t0, 1)}
    _persist_results(report, trades)
    _update_state(running=False, progress=100, status='completado', finished_at=report['generated_at'])
    return report

def _download_days(symbol: str, interval: str, days: int):
    """Descarga N días reutilizando el fetcher paginado de train_neural."""
    import train_neural as tn
    return tn.download_30d(symbol, interval, days=max(3, int(days)))

def _symbol_metrics(trades: List[Dict[str, Any]]) -> Dict[str, Any]:
    if not trades:
        return {'trades': 0}
    pnls = [t['pnl_usdt'] for t in trades]
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p < 0]
    gross_w = sum(wins)
    gross_l = abs(sum(losses))
    reasons: Dict[str, int] = {}
    for t in trades:
        reasons[t['reason']] = reasons.get(t['reason'], 0) + 1
    return {'trades': len(trades), 'wins': len(wins), 'losses': len(losses), 'win_rate': round(len(wins) / len(trades), 4), 'pnl_total': round(sum(pnls), 4), 'profit_factor': round(gross_w / gross_l, 3) if gross_l > 0 else None if gross_w == 0 else None, 'avg_win': round(gross_w / len(wins), 4) if wins else 0.0, 'avg_loss': round(-gross_l / len(losses), 4) if losses else 0.0, 'expectancy_usdt': round(sum(pnls) / len(trades), 4), 'close_reasons': reasons, 'avg_bars_held': round(float(np.mean([t['bars_held'] for t in trades])), 1)}

def _aggregate_metrics(trades: List[Dict[str, Any]], equity_curve: List[float], initial_balance: float) -> Dict[str, Any]:
    pnls = [t['pnl_usdt'] for t in trades]
    wins = [p for p in pnls if p > 0]
    losses = [p for p in pnls if p < 0]
    gross_w = sum(wins)
    gross_l = abs(sum(losses))
    eq = np.asarray(equity_curve, dtype=float)
    peak = np.maximum.accumulate(eq)
    drawdowns = (eq - peak) / np.maximum(peak, 1e-10)
    max_dd = float(drawdowns.min()) * 100.0 if len(drawdowns) else 0.0
    max_streak = streak = 0
    for p in pnls:
        if p < 0:
            streak += 1
            max_streak = max(max_streak, streak)
        else:
            streak = 0
    final_eq = float(eq[-1]) if len(eq) else initial_balance
    return {'trades': len(trades), 'wins': len(wins), 'losses': len(losses), 'win_rate': round(len(wins) / len(trades), 4) if trades else None, 'pnl_total_usdt': round(sum(pnls), 4), 'roi_pct': round(100.0 * (final_eq - initial_balance) / initial_balance, 3), 'profit_factor': round(gross_w / gross_l, 3) if gross_l > 0 else None if gross_w == 0 else None, 'expectancy_usdt': round(sum(pnls) / len(trades), 4) if trades else None, 'max_drawdown_pct': round(max_dd, 3), 'max_consecutive_losses': max_streak, 'final_equity': round(final_eq, 4)}

def _persist_results(report: Dict[str, Any], trades: List[Dict[str, Any]]) -> None:
    os.makedirs(_DATA_DIR, exist_ok=True)
    payload = dict(report)
    payload['trades'] = trades[-500:]
    tmp = RESULTS_PATH + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(payload, f, indent=2, ensure_ascii=False, default=str)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, RESULTS_PATH)
    m = report['metrics']
    lines = ['# 📈 BACKTEST — Validación histórica del pipeline de señales', f"**Generado:** {report['generated_at']} | **Duración:** {report['duration_sec']}s", '', f"- Símbolos: {', '.join(report['params']['symbols'])}", f"- Ventana: {report['params']['days']} días @ {report['params']['interval']}", f"- Balance inicial: ${report['params']['initial_balance']:.2f} → final: ${m['final_equity']:.2f}", '', '## Métricas agregadas', '', '| Métrica | Valor |', '|---|---|', f"| Trades | {m['trades']} |", f"| Win rate | {100 * (m['win_rate'] or 0):.1f}% |", f"| Profit factor | {m['profit_factor']} |", f"| Expectancy | ${m['expectancy_usdt']} / trade |", f"| PnL total | ${m['pnl_total_usdt']} ({m['roi_pct']}%) |", f"| Max drawdown | {m['max_drawdown_pct']}% |", f"| Rachas de pérdidas máx. | {m['max_consecutive_losses']} |", '', '## Por símbolo', '', '| Símbolo | Trades | WR | PF | PnL |', '|---|---|---|---|---|']
    for sym, sm in report['per_symbol'].items():
        if not sm.get('trades'):
            lines.append(f'| {sym} | 0 | — | — | — |')
            continue
        lines.append(f"| {sym} | {sm['trades']} | {100 * sm['win_rate']:.1f}% | {sm['profit_factor']} | ${sm['pnl_total']} |")
    lines += ['', '> Validación de investigación. Comisiones taker y slippage conservadores', '> incluidos. Resultados pasados no garantizan rendimientos futuros.']
    with open(REPORT_PATH, 'w', encoding='utf-8') as f:
        f.write('\n'.join(lines))
    logger.info('[BACKTEST] Informe → %s', REPORT_PATH)

def run_backtest_background(**kwargs) -> bool:
    """Lanza el backtest en hilo daemon. False si ya hay uno en curso."""
    with _state_lock:
        if _backtest_state['running']:
            return False
        _backtest_state['running'] = True

    def _run():
        try:
            run_backtest(**kwargs)
        except Exception as exc:
            logger.exception('[BACKTEST] error')
            _update_state(running=False, status='error', error=str(exc))
    threading.Thread(target=_run, daemon=True, name='BacktestRunner').start()
    return True

def main() -> None:
    parser = argparse.ArgumentParser(description='Backtest del pipeline de señales')
    parser.add_argument('--symbols', default='BTCUSDT,ETHUSDT,SOLUSDT')
    parser.add_argument('--days', type=int, default=30)
    parser.add_argument('--interval', default='5m')
    parser.add_argument('--step', type=int, default=3)
    parser.add_argument('--balance', type=float, default=1000.0)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(name)s — %(message)s')
    symbols = [s.strip().upper() for s in args.symbols.split(',') if s.strip()]
    report = run_backtest(symbols=symbols, days=args.days, interval=args.interval, step_bars=args.step, initial_balance=args.balance)
    print(json.dumps(report['metrics'], indent=2, ensure_ascii=False))
    print(f'Informe: {REPORT_PATH}')
if __name__ == '__main__':
    main()

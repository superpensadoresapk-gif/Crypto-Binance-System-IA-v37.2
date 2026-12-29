"""
RiskManager v38 — Gestión de riesgo de cartera a nivel institucional.

Centraliza en un único módulo auditable las decisiones de riesgo que antes
estaban dispersas. Fail-closed: ante datos inconsistentes o errores, bloquea
la entrada y registra el motivo (nunca arriesga por silencio).

Controles implementados:
1. Circuit breakers de pérdida diaria / semanal (persistidos en disco, con
   reanudación automática al cambiar de período).
2. Límites de exposición: margen total en uso (% del equity), exposición
   nocional máxima, tope por símbolo y por cesta de correlación
   (BTC-majors, L1, DeFi, meme…). Las altcoins correlacionadas con BTC
   comparten cesta para no apilar el mismo riesgo tres veces.
3. Concentración direccional: máximo de posiciones simultáneas en la misma
   dirección (evita 3 LONGs que son la misma apuesta).
4. Position sizing Kelly-lite adaptativo: fracción de Kelly (default ¼)
   calculada con el win rate reciente por símbolo (adaptive_learner) y el
   R/R de la señal, acotada a [0.25, 1.5] y combinada con el resto de
   multiplicadores existentes del AutoTrader.
5. Riesgo por trade: tope de pérdida potencial por trade (% del equity).

API:
    rm = get_risk_manager()
    decision = rm.evaluate_entry(signal_dict, portfolio)   # → RiskDecision
    mult = rm.size_multiplier(symbol, market_type, rr)
    rm.register_close(pnl_usdt, symbol, market_type)
    rm.status()

Todos los límites son configurables por variables de entorno (prefijo RISK_).
No ejecuta órdenes ni habla con el exchange.
"""
from __future__ import annotations
import json
import logging
import os
import threading
import time
import math
import uuid
from persistence import atomic_json_write
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
logger = logging.getLogger('RiskManager')
_DATA_DIR = os.environ.get('CRYPTO_BOT_DATA_DIR') or os.path.join(os.path.dirname(os.path.abspath(__file__)), 'Datos')
RISK_STATE_FILE = os.path.join(_DATA_DIR, 'risk_state.json')

def _env_f(name: str, default: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
        return value if math.isfinite(value) and value >= 0 else float(default)
    except (TypeError, ValueError):
        return float(default)

def _env_i(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return int(default)

class RiskConfig:
    enabled: bool = os.getenv('RISK_MANAGER_ENABLED', '1').strip().lower() not in {'0', 'false', 'no', 'off'}
    max_daily_loss_pct: float = _env_f('RISK_MAX_DAILY_LOSS_PCT', 3.0)
    max_weekly_loss_pct: float = _env_f('RISK_MAX_WEEKLY_LOSS_PCT', 6.0)
    breaker_pause_hours: float = _env_f('RISK_BREAKER_PAUSE_HOURS', 12.0)
    max_margin_usage_pct: float = _env_f('RISK_MAX_MARGIN_USAGE_PCT', 30.0)
    max_notional_exposure_pct: float = _env_f('RISK_MAX_NOTIONAL_PCT', 300.0)
    max_symbol_margin_pct: float = _env_f('RISK_MAX_SYMBOL_MARGIN_PCT', 15.0)
    max_bucket_margin_pct: float = _env_f('RISK_MAX_BUCKET_MARGIN_PCT', 20.0)
    max_same_direction: int = _env_i('RISK_MAX_SAME_DIRECTION', 2)
    max_trade_risk_pct: float = _env_f('RISK_MAX_TRADE_RISK_PCT', 1.5)
    kelly_enabled: bool = os.getenv('RISK_KELLY_ENABLED', '1').strip().lower() not in {'0', 'false', 'no', 'off'}
    kelly_fraction: float = _env_f('RISK_KELLY_FRACTION', 0.25)
    kelly_min_mult: float = _env_f('RISK_KELLY_MIN_MULT', 0.25)
    kelly_max_mult: float = _env_f('RISK_KELLY_MAX_MULT', 1.5)
    kelly_min_samples: int = _env_i('RISK_KELLY_MIN_SAMPLES', 10)
CORRELATION_BUCKETS: Dict[str, str] = {'BTCUSDT': 'BTC', 'ETHUSDT': 'ETH', 'BNBUSDT': 'BTC', 'XRPUSDT': 'BTC', 'LTCUSDT': 'BTC', 'BCHUSDT': 'BTC', 'SOLUSDT': 'BTC', 'ADAUSDT': 'BTC', 'AVAXUSDT': 'BTC', 'DOTUSDT': 'BTC', 'NEARUSDT': 'BTC', 'ATOMUSDT': 'BTC', 'INJUSDT': 'BTC', 'SUIUSDT': 'BTC', 'SEIUSDT': 'BTC', 'APTUSDT': 'BTC', 'TIAUSDT': 'BTC', 'FTMUSDT': 'BTC', 'ARBUSDT': 'ETH', 'OPUSDT': 'ETH', 'POLUSDT': 'ETH', 'STXUSDT': 'BTC', 'DOGEUSDT': 'MEME', 'PEPEUSDT': 'MEME', 'FLOKIUSDT': 'MEME', 'WIFUSDT': 'MEME', 'BRETTUSDT': 'MEME', 'SHIBUSDT': 'MEME', 'UNIUSDT': 'DEFI', 'LINKUSDT': 'DEFI', 'AAVEUSDT': 'DEFI', 'PENDLEUSDT': 'DEFI', 'JUPUSDT': 'DEFI', 'RUNEUSDT': 'DEFI', 'ENAUSDT': 'DEFI'}
DEFAULT_BUCKET = 'ALT'

def bucket_for(symbol: str) -> str:
    return CORRELATION_BUCKETS.get(str(symbol or '').upper(), DEFAULT_BUCKET)

@dataclass
class RiskDecision:
    allowed: bool
    reasons: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)
    size_multiplier: float = 1.0
    breaker_active: bool = False

    def to_dict(self) -> Dict[str, Any]:
        return {'allowed': self.allowed, 'reasons': self.reasons, 'warnings': self.warnings, 'size_multiplier': round(self.size_multiplier, 4), 'breaker_active': self.breaker_active}

class RiskManager:
    """Gestor de riesgo de cartera con estado persistente."""

    def __init__(self, state_file: str=RISK_STATE_FILE, config: Optional[RiskConfig]=None):
        self.config = config or RiskConfig()
        self.state_file = state_file
        self._lock = threading.RLock()
        self._daily: Dict[str, Any] = {'date': '', 'pnl_usdt': 0.0, 'trades': 0}
        self._weekly: Dict[str, Any] = {'week': '', 'pnl_usdt': 0.0, 'trades': 0}
        self._breaker_until: float = 0.0
        self._breaker_reason: str = ''
        self._storage_error = ''
        self._cashflow_ids = {}
        self._breaker_period = ''
        self._load()
        self._roll_periods()

    def _load(self) -> None:
        try:
            if os.path.exists(self.state_file):
                with open(self.state_file, encoding='utf-8') as f:
                    data = json.load(f)
                self._daily = data.get('daily', self._daily)
                self._weekly = data.get('weekly', self._weekly)
                self._breaker_until = float(data.get('breaker_until', 0.0) or 0.0)
                self._breaker_reason = str(data.get('breaker_reason', '') or '')
                self._breaker_period = str(data.get('breaker_period', ''))
                self._cashflow_ids = dict(data.get('cashflow_ids', {}))
                for values in (self._daily, self._weekly):
                    if not math.isfinite(float(values.get('pnl_usdt', 0))):
                        raise ValueError('PnL persistido no finito')
        except Exception as exc:
            self._storage_error = f'Estado de riesgo no verificable: {exc}'
            logger.error(self._storage_error)

    def _save(self) -> None:
        try:
            atomic_json_write(self.state_file, {'daily': self._daily, 'weekly': self._weekly, 'breaker_until': self._breaker_until, 'breaker_reason': self._breaker_reason, 'breaker_period': self._breaker_period, 'cashflow_ids': self._cashflow_ids})
        except Exception as exc:
            self._storage_error = f'No se pudo persistir riesgo: {exc}'
            logger.error(self._storage_error)

    @staticmethod
    def _today() -> str:
        return datetime.now(timezone.utc).strftime('%Y-%m-%d')

    @staticmethod
    def _week() -> str:
        return datetime.now(timezone.utc).strftime('%G-W%V')

    def _roll_periods(self) -> None:
        today, week = (self._today(), self._week())
        changed = False
        if self._daily.get('date') != today:
            self._daily = {'date': today, 'pnl_usdt': 0.0, 'trades': 0, 'anchor_equity': 0.0}
            if self._breaker_period == 'daily':
                self._breaker_until, self._breaker_reason, self._breaker_period = (0.0, '', '')
            changed = True
        if self._weekly.get('week') != week:
            self._weekly = {'week': week, 'pnl_usdt': 0.0, 'trades': 0, 'anchor_equity': 0.0}
            if self._breaker_period == 'weekly':
                self._breaker_until, self._breaker_reason, self._breaker_period = (0.0, '', '')
            changed = True
        if changed:
            self._save()

    def breaker_active(self) -> bool:
        return time.time() < self._breaker_until

    def _trigger_breaker(self, reason: str) -> None:
        hours = max(0.5, self.config.breaker_pause_hours)
        self._breaker_until = time.time() + hours * 3600.0
        self._breaker_reason = reason
        self._save()
        logger.warning('🚨 [RISK-BREAKER] %s — entradas bloqueadas %.1fh', reason, hours)

    def evaluate_entry(self, signal: Dict[str, Any], portfolio: Dict[str, Any]) -> RiskDecision:
        """Evalúa si una nueva entrada es admisible a nivel de cartera.

        signal:    dict con symbol, direction, market_type, entry_price,
                   stop_loss, combined_score, leverage, usdt_amount, risk_reward.
        portfolio: dict con equity (USDT), open_margin (USDT), open_notional
                   (USDT), open_trades: [{symbol, side, usdt_amount, leverage}].
        """
        cfg = self.config
        decision = RiskDecision(allowed=True)
        if not cfg.enabled:
            return decision
        try:
            if self._storage_error:
                return RiskDecision(False, reasons=[self._storage_error])
            limit_names = ('max_daily_loss_pct', 'max_weekly_loss_pct', 'max_margin_usage_pct', 'max_notional_exposure_pct', 'max_symbol_margin_pct', 'max_bucket_margin_pct', 'max_trade_risk_pct', 'max_same_direction')
            if any((not math.isfinite(float(getattr(cfg, k))) or float(getattr(cfg, k)) < 0 for k in limit_names)):
                return RiskDecision(False, reasons=['Límites de riesgo inválidos'])
            self.check_breakers(float(portfolio.get('equity', 0)))
            with self._lock:
                self._roll_periods()
                if self.breaker_active():
                    decision.allowed = False
                    decision.breaker_active = True
                    remaining_h = (self._breaker_until - time.time()) / 3600.0
                    decision.reasons.append(f'circuit breaker activo ({self._breaker_reason}, quedan {remaining_h:.1f}h)')
                    return decision
            equity = float(portfolio.get('equity', 0.0) or 0.0)
            if not math.isfinite(equity) or equity <= 0:
                decision.allowed = False
                decision.reasons.append('equity no positivo o desconocido')
                return decision
            open_trades = list(portfolio.get('open_trades') or [])
            open_margin = float(portfolio.get('open_margin', 0.0) or 0.0)
            open_notional = float(portfolio.get('open_notional', 0.0) or 0.0)
            symbol = str(signal.get('symbol', '')).upper()
            direction = str(signal.get('direction', '')).upper()
            leverage = float(signal.get('leverage', 1))
            usdt_amount = float(signal.get('usdt_amount', 0.0) or 0.0)
            entry = float(signal.get('entry_price', 0.0) or 0.0)
            stop = float(signal.get('stop_loss', 0.0) or 0.0)
            market = str(signal.get('market_type', 'FUTURES')).upper()
            if direction not in {'BUY', 'SELL'} or market not in {'SPOT', 'FUTURES'} or (not symbol):
                return RiskDecision(False, reasons=['Símbolo/dirección/mercado inválidos'])
            if market == 'SPOT' and (direction != 'BUY' or leverage != 1):
                return RiskDecision(False, reasons=['SPOT no abre cortos ni usa apalancamiento Futures'])
            values = (equity, open_margin, open_notional, leverage, usdt_amount, entry, stop, usdt_amount * leverage)
            if not all((math.isfinite(x) for x in values)) or min(leverage, usdt_amount, entry, stop) <= 0 or min(open_margin, open_notional) < 0:
                return RiskDecision(False, reasons=['Datos financieros no finitos/no positivos'])
            if direction == 'BUY' and stop >= entry or (direction == 'SELL' and stop <= entry):
                return RiskDecision(False, reasons=['Stop-loss en lado incorrecto de la entrada'])
            for position in open_trades:
                amount = float(position.get('usdt_amount', 0))
                lev = float(position.get('leverage', 1))
                if not math.isfinite(amount) or not math.isfinite(lev) or amount < 0 or (lev < 1):
                    return RiskDecision(False, reasons=['Exposición de cartera no verificable'])
            margin_pct = 100.0 * (open_margin + usdt_amount) / equity
            if margin_pct > cfg.max_margin_usage_pct:
                decision.allowed = False
                decision.reasons.append(f'margen total {margin_pct:.1f}% > límite {cfg.max_margin_usage_pct:.1f}%')
            new_notional = usdt_amount * leverage
            notional_pct = 100.0 * (open_notional + new_notional) / equity
            if notional_pct > cfg.max_notional_exposure_pct:
                decision.allowed = False
                decision.reasons.append(f'nocional {notional_pct:.0f}% > límite {cfg.max_notional_exposure_pct:.0f}%')
            sym_margin = sum((float(t.get('usdt_amount', 0.0) or 0.0) for t in open_trades if str(t.get('symbol', '')).upper() == symbol))
            sym_pct = 100.0 * (sym_margin + usdt_amount) / equity
            if sym_pct > cfg.max_symbol_margin_pct:
                decision.allowed = False
                decision.reasons.append(f'margen en {symbol} {sym_pct:.1f}% > límite {cfg.max_symbol_margin_pct:.1f}%')
            bucket = bucket_for(symbol)
            bucket_margin = sum((float(t.get('usdt_amount', 0.0) or 0.0) for t in open_trades if bucket_for(t.get('symbol', '')) == bucket))
            bucket_pct = 100.0 * (bucket_margin + usdt_amount) / equity
            if bucket_pct > cfg.max_bucket_margin_pct:
                decision.allowed = False
                decision.reasons.append(f'cesta {bucket} {bucket_pct:.1f}% > límite {cfg.max_bucket_margin_pct:.1f}% (concentración correlacionada)')
            same_dir = sum((1 for t in open_trades if str(t.get('side', '')).upper() in (('BUY', 'LONG') if direction in ('BUY', 'LONG') else ('SELL', 'SHORT'))))
            if same_dir >= cfg.max_same_direction:
                decision.allowed = False
                decision.reasons.append(f'{same_dir} posiciones ya abiertas en dirección {direction} (máx {cfg.max_same_direction})')
            if entry > 0 and stop > 0 and (entry != stop):
                sl_pct = abs(entry - stop) / entry
                cost_fraction = 2 * (0.0005 if market == 'FUTURES' else 0.001) + 2 * float(signal.get('slippage_pct', 0.1)) / 100
                if not math.isfinite(cost_fraction) or cost_fraction < 0:
                    return RiskDecision(False, reasons=['Costo de riesgo inválido'])
                potential_loss = new_notional * (sl_pct + cost_fraction)
                risk_pct = 100.0 * potential_loss / equity
                if risk_pct > cfg.max_trade_risk_pct:
                    decision.allowed = False
                    decision.reasons.append(f'riesgo del trade {risk_pct:.2f}% del equity > {cfg.max_trade_risk_pct:.2f}%')
                elif risk_pct > cfg.max_trade_risk_pct * 0.75:
                    decision.warnings.append(f'riesgo del trade alto: {risk_pct:.2f}% del equity')
            else:
                decision.warnings.append('SL no verificable: riesgo por trade no computado')
            decision.size_multiplier = self.size_multiplier(symbol, str(signal.get('market_type', 'FUTURES')), float(signal.get('risk_reward', 0.0) or 0.0))
            if decision.size_multiplier < 1.0:
                decision.warnings.append(f'Kelly-lite reduce tamaño a ×{decision.size_multiplier:.2f}')
            if not decision.allowed:
                logger.info('[RISK] Entrada bloqueada %s %s: %s', direction, symbol, '; '.join(decision.reasons))
            return decision
        except Exception as exc:
            logger.error('[RISK] Error evaluando entrada: %s', exc)
            return RiskDecision(allowed=False, reasons=[f'error_risk_manager: {exc}'])

    def size_multiplier(self, symbol: str, market_type: str='FUTURES', risk_reward: float=0.0) -> float:
        """Kelly-lite: f* = (p·b − q)/b con p = win rate reciente del símbolo
        (adaptive_learner) y b = R/R de la señal. Fracción de Kelly (¼ por
        defecto) acotada a [min, max]. Con pocos datos → 1.0 (neutro)."""
        cfg = self.config
        if not cfg.kelly_enabled:
            return 1.0
        try:
            from adaptive_learner import get_learner
            learner = get_learner(getattr(self, 'mode', None), getattr(self, 'backend', None))
            key = learner._key(symbol, market_type)
            with learner._lock:
                values = list(learner._outcomes.get(key, ()))
            decided = [v for v in values if v != 0]
            if len(decided) < cfg.kelly_min_samples:
                return 1.0
            p = sum((1 for v in decided if v > 0)) / len(decided)
            q = 1.0 - p
            b = max(0.3, float(risk_reward or 0.0) or 1.0)
            kelly_full = (p * b - q) / b
            if kelly_full <= 0:
                return cfg.kelly_min_mult
            mult = 1.0 + kelly_full * cfg.kelly_fraction * 2.0
            return round(max(cfg.kelly_min_mult, min(1.0, cfg.kelly_max_mult, mult)), 4)
        except Exception as exc:
            logger.debug('[RISK] Kelly-lite omitido: %s', exc)
            return 1.0

    def register_close(self, pnl_usdt: float, symbol: str='', market_type: str='FUTURES', event_id=None):
        self.register_realized(pnl_usdt, event_id or 'legacy:' + uuid.uuid4().hex, closed=True)

    def register_realized(self, pnl_usdt: float, event_id: str, closed=False):
        """Cashflows idempotentes: entrada, parciales y saldo del cierre, no el total dos veces."""
        pnl = float(pnl_usdt)
        if not math.isfinite(pnl) or not event_id:
            raise ValueError('Cashflow de riesgo inválido')
        with self._lock:
            if event_id in self._cashflow_ids:
                return False
            self._roll_periods()
            self._cashflow_ids[event_id] = time.time()
            while len(self._cashflow_ids) > 4000:
                self._cashflow_ids.pop(next(iter(self._cashflow_ids)))
            for period in (self._daily, self._weekly):
                period['pnl_usdt'] = round(float(period.get('pnl_usdt', 0)) + pnl, 8)
                period['trades'] = int(period.get('trades', 0)) + int(bool(closed))
            self._save()
            return True

    def check_breakers(self, equity: float) -> None:
        cfg = self.config
        if not cfg.enabled or not math.isfinite(float(equity)) or equity <= 0:
            return
        with self._lock:
            self._roll_periods()
            for period in (self._daily, self._weekly):
                if float(period.get('anchor_equity', 0)) <= 0:
                    period['anchor_equity'] = max(float(equity) - float(period.get('pnl_usdt', 0)), 1e-09)
            if self.breaker_active():
                return
            daily = 100 * float(self._daily['pnl_usdt']) / float(self._daily['anchor_equity'])
            weekly = 100 * float(self._weekly['pnl_usdt']) / float(self._weekly['anchor_equity'])
            if daily <= -abs(cfg.max_daily_loss_pct):
                self._breaker_period = 'daily'
                self._trigger_breaker(f'pérdida diaria {daily:.2f}% ≤ −{cfg.max_daily_loss_pct}%')
            elif weekly <= -abs(cfg.max_weekly_loss_pct):
                self._breaker_period = 'weekly'
                self._trigger_breaker(f'pérdida semanal {weekly:.2f}% ≤ −{cfg.max_weekly_loss_pct}%')

    def status(self) -> Dict[str, Any]:
        with self._lock:
            self._roll_periods()
            return {'enabled': self.config.enabled, 'state_file': self.state_file, 'storage_error': self._storage_error, 'breaker_active': self.breaker_active(), 'breaker_reason': self._breaker_reason, 'breaker_remaining_h': round(max(0.0, self._breaker_until - time.time()) / 3600.0, 2), 'daily': dict(self._daily), 'weekly': dict(self._weekly), 'limits': {'max_daily_loss_pct': self.config.max_daily_loss_pct, 'max_weekly_loss_pct': self.config.max_weekly_loss_pct, 'max_margin_usage_pct': self.config.max_margin_usage_pct, 'max_notional_exposure_pct': self.config.max_notional_exposure_pct, 'max_symbol_margin_pct': self.config.max_symbol_margin_pct, 'max_bucket_margin_pct': self.config.max_bucket_margin_pct, 'max_same_direction': self.config.max_same_direction, 'max_trade_risk_pct': self.config.max_trade_risk_pct, 'kelly_fraction': self.config.kelly_fraction}}
_risk_managers = {}
_risk_manager_lock = threading.Lock()

def get_risk_manager(mode=None, backend=None) -> RiskManager:
    mode = str(mode or os.getenv('CRYPTO_BOT_TRADING_MODE', 'DEMO')).upper()
    backend = str(backend or os.getenv('CRYPTO_BOT_EXECUTION_BACKEND', 'EXCHANGE')).upper()
    if mode not in {'REAL','DEMO'} or backend!='EXCHANGE':
        raise ValueError('Namespace de riesgo inválido')
    data_dir = os.environ.get('CRYPTO_BOT_DATA_DIR', _DATA_DIR)
    if mode not in {'DEMO','REAL'} or backend!='EXCHANGE':raise ValueError('Solo namespaces Binance DEMO/REAL')
    namespace=mode.lower()
    key = (os.path.abspath(data_dir), namespace)
    with _risk_manager_lock:
        if key not in _risk_managers:
            _risk_managers[key] = RiskManager(os.path.join(data_dir, f'risk_state_{namespace}.json'))
            _risk_managers[key].mode, _risk_managers[key].backend = (mode, backend)
        return _risk_managers[key]

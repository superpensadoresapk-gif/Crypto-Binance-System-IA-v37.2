"""
AutoTrader — Ejecución automática de órdenes en Binance Spot + Futuros
Modos: Binance REAL | DEMO

Corregido y saneado:
- Compatibilidad con señales antiguas sin neural_bias.
- Límite duro de apalancamiento.
- Mínimo por trade elevado.
- Compound automático limitado.
- IA filtrada para evitar cierres prematuros.
- Break-even consciente de comisiones.
- Early-loss corregido.
- Time-stop mínimo.
- TPs por R-múltiplos.
- Registro del apalancamiento real confirmado por Binance.
- Eviction por prioridad habilitado por defecto y configurable por entorno.
"""
import os
import json
import uuid
import time
import math
import logging
import threading
import tempfile
from datetime import datetime, timezone
from typing import Optional, Dict, List, Any
from dataclasses import asdict, dataclass, field
from types import SimpleNamespace
try:
    import pandas as pd
except Exception:
    pd = None
from binance_client import BinanceClient
from trading_engine import TradeSignal
from sistema_monitor import get_monitor
from smart_close_guard import should_close_smart, clear_cache as _scg_clear_cache
from adaptive_learner import get_learner
from cost_gate import tp1_cost_check
from persistence import atomic_json_write
from execution.entry_pipeline import EntryPipelineMixin
from execution.position_pipeline import PositionPipelineMixin
from execution.stop_controller import StopController
from execution.cash_ledger import CashLedger
from strategy.ai_trade_manager import AITradeManager, TradeAction
try:
    from signal_tracker import get_tracker
except Exception:
    get_tracker = None
try:
    from risk_manager import get_risk_manager
except Exception:
    get_risk_manager = None
logger = logging.getLogger('AutoTrader')
_DATA_DIR = os.environ.get('CRYPTO_BOT_DATA_DIR') or os.path.join(os.path.dirname(os.path.abspath(__file__)), 'Datos')
os.makedirs(_DATA_DIR, exist_ok=True)
TRADES_FILE = os.path.join(_DATA_DIR, 'trades_binance.json')
ACCOUNT_FILE = os.path.join(_DATA_DIR, 'account_balance.json')

def _mode_data_path(filename: str, mode: str) -> str:
    """Ruta aislada por modo; los ledgers legados se conservan sin importación implícita."""
    stem, extension = os.path.splitext(filename)
    safe_mode = str(mode or 'DEMO').strip().upper()
    if safe_mode not in {'DEMO','REAL'}:
        safe_mode = 'DEMO'
    return os.path.join(_DATA_DIR, f'{stem}_{safe_mode.lower()}{extension}')
MIN_USDT = 1.0
MAX_LEVERAGE = 10
COMMISSION_SPOT_TAKER = 0.001
COMMISSION_FUTURES_TAKER = 0.0005
BE_BUFFER_FUTURES = 0.0012
BE_BUFFER_SPOT = 0.0025
POST_TP1_LOCK_PCT = 0.0035
POST_TP2_LOCK_R = 1.2
POST_TP1_TRAIL_FACTOR = 0.75
POST_TP2_TRAIL_FACTOR = 0.55
DEFAULT_TRAIL_STOP_PCT = 1.4
DEFAULT_TRAIL_ACTIVATION_PCT = 1.6
MIN_PROJECTED_NET_PNL_PCT = max(0.0, float(os.getenv('MIN_PROJECTED_NET_PNL_PCT', '3.5')))
MIN_PROJECTED_NET_PNL_PCT_SPOT = max(0.0, float(os.getenv('MIN_PROJECTED_NET_PNL_PCT_SPOT', '3.5')))
MIN_PROJECTED_NET_PNL_PCT_FUTURES = max(0.0, float(os.getenv('MIN_PROJECTED_NET_PNL_PCT_FUTURES', '3.0')))
DEFAULT_SLIPPAGE_PCT = max(0.0, float(os.getenv('DEFAULT_SLIPPAGE_PCT', '0.10')))
REQUIRE_OPENAI_ENTRY_APPROVAL = os.getenv('REQUIRE_OPENAI_ENTRY_APPROVAL', '1').strip().lower() not in {'0', 'false', 'no', 'off'}
OPENAI_ENTRY_TIMEOUT_SEC = max(5.0, float(os.getenv('OPENAI_ENTRY_TIMEOUT_SEC', '5.0')))
OPENAI_FAIL_OPEN_DEMO = os.getenv('OPENAI_FAIL_OPEN_DEMO', '0').strip().lower() in {'1', 'true', 'yes', 'on'}
DEMO_AUTO_CAPACITY = os.getenv('DEMO_AUTO_CAPACITY', '1').strip().lower() in {'1', 'true', 'yes', 'on'}
DEMO_MAX_CONCURRENT = max(1, int(os.getenv('DEMO_MAX_CONCURRENT', '3')))
AI_CLOSE_MIN_CONFIDENCE = 80.0
AI_CLOSE_MIN_ADVERSE_PRICE_PCT = float(os.getenv('AI_CLOSE_MIN_ADVERSE_PRICE_PCT', '-1.50'))
ALLOW_EVICTION = os.getenv('ALLOW_EVICTION', '0').strip().lower() in {'1', 'true', 'yes', 'on'}
MIN_EVICTION_SCORE_IMPROVEMENT = max(0.0, float(os.getenv('MIN_EVICTION_SCORE_IMPROVEMENT', '15.0')))
COMPOUND_BALANCE_PCT = 0.02
COMPOUND_MAX_USDT = 100.0
MIN_TIMESTOP_MIN = max(0, int(os.getenv('MIN_TIMESTOP_MIN', '0')))
TIMESTOP_PROFIT_BUFFER_PCT = max(0.0, float(os.getenv('TIMESTOP_PROFIT_BUFFER_PCT', '0.00')))
MICRO_CAP_PRICE = 0.05
NO_MARTINGALE = True
SNIPER_AFTER_CONSECUTIVE_LOSSES = max(1, int(os.getenv('SNIPER_AFTER_CONSECUTIVE_LOSSES', '2')))
SNIPER_MIN_SCORE = max(0.0, min(100.0, float(os.getenv('SNIPER_MIN_SCORE', '95'))))
SNIPER_SIZE_MULTIPLIER = max(0.05, min(1.0, float(os.getenv('SNIPER_SIZE_MULTIPLIER', '0.5'))))

class _DirectionCompat:

    def __init__(self, value):
        self.value = value

    def __str__(self):
        return str(self.value)

    def __repr__(self):
        return f'Direction({self.value})'

def _normalize_trade_signal(signal, SignalStrength):
    """
    Capa de compatibilidad para señales antiguas/nuevas.

    Evita errores tipo:
    AttributeError: 'TradeSignal' object has no attribute 'neural_bias'
    """
    direction = getattr(signal, 'direction', None)
    direction_value = getattr(direction, 'value', direction)
    direction_value = str(direction_value).upper() if direction_value else ''
    strength = getattr(signal, 'strength', None)
    if isinstance(strength, str):
        try:
            strength = SignalStrength[strength.upper()]
        except Exception:
            strength = SignalStrength.CONFIRMADA
    if strength is None:
        strength = SignalStrength.CONFIRMADA
    return SimpleNamespace(symbol=str(getattr(signal, 'symbol', '') or ''), direction=_DirectionCompat(direction_value), market_type=str(getattr(signal, 'market_type', 'SPOT') or 'SPOT'), entry_price=float(getattr(signal, 'entry_price', 0.0) or 0.0), stop_loss=float(getattr(signal, 'stop_loss', 0.0) or 0.0), take_profit=float(getattr(signal, 'take_profit', 0.0) or 0.0), risk_reward=float(getattr(signal, 'risk_reward', 0.0) or 0.0), combined_score=float(getattr(signal, 'combined_score', 0.0) or 0.0), neural_bias=str(getattr(signal, 'neural_bias', 'NEUTRAL') or 'NEUTRAL'), neural_confidence=float(getattr(signal, 'neural_confidence', 0.0) or 0.0), technical_confidence=float(getattr(signal, 'technical_confidence', 0.0) or 0.0), strength=strength, conditions=list(getattr(signal, 'conditions', []) or []), execution_mode=str(getattr(signal, 'execution_mode', 'SCALPER') or 'SCALPER'), sniper_limit_price=float(getattr(signal, 'sniper_limit_price', 0.0) or 0.0), tp1=float(getattr(signal, 'tp1', 0.0) or 0.0), tp2=float(getattr(signal, 'tp2', 0.0) or 0.0), **{name: getattr(signal, name, None) for name in ('timestamp', 'analysis_mode', 'model_id', 'signal_id', 'source_interval', 'bar_open_time', 'bar_close_time', 'tf_15m_closed_at', 'tf_1h_closed_at', 'mtf_validated', 'mtf_aligned', 'mtf_score', 'tf_5m_bias', 'tf_5m_score', 'tf_15m_bias', 'tf_15m_score', 'tf_1h_bias', 'tf_1h_score')})

@dataclass
class OpenTrade:
    id: str
    symbol: str
    side: str
    market_type: str
    entry_price: float
    quantity: float
    stop_loss: float
    take_profit: float
    order_id: Optional[int]
    sl_order_id: Optional[int]
    tp_order_id: Optional[int]
    leverage: int
    usdt_amount: float
    opened_at: str
    trading_mode: str = 'REAL'
    execution_backend: str = 'EXCHANGE'
    analysis_mode: str = 'NEURAL'
    entry_signal_id: str = ''
    protection_state: str = 'UNKNOWN'
    exchange_stop_price: float = 0.0
    entry_order_snapshot: Dict[str, Any] = field(default_factory=dict)
    entry_commission_usdt: float = 0.0
    execution_accounting_verified: bool = False
    entry_execution_price: float = 0.0
    entry_gross_quantity: float = 0.0
    entry_base_commission: float = 0.0
    inventory_dust_quantity: float = 0.0
    inventory_dust_cost_usdt: float = 0.0
    inventory_source: str = 'BINANCE_EXECUTED_QTY'

    entry_commission_verified: bool = False
    entry_fee_accounted: bool = False
    commission_estimated: bool = False
    position_fill_accounting: Dict[str, Any] = field(default_factory=dict)
    qty_final_executed: float = 0.0
    close_state: str = 'READY'
    close_state_at: float = 0.0
    close_client_order_id: str = ''
    close_requested_qty: float = 0.0
    close_order_snapshot: Dict[str, Any] = field(default_factory=dict)
    tp2_close_state: str = 'READY'
    tp2_close_state_at: float = 0.0
    tp2_close_error: str = ''
    tp2_uncertain_order_id: Optional[int] = None
    tp2_uncertain_client_order_id: str = ''
    tp2_uncertain_last_status: str = ''
    tp2_uncertain_order_snapshot: Dict[str, Any] = field(default_factory=dict)
    status: str = 'OPEN'
    technical_close_reason: str = ''
    result_class: str = 'OPEN'
    is_win: bool = False
    is_loss: bool = False
    is_flat: bool = False
    pnl_usdt: float = 0.0
    pnl_pct: float = 0.0
    closed_at: Optional[str] = None
    close_price: float = 0.0
    close_price_estimated: bool = False
    close_price_source: str = ''
    close_trigger_price: float = 0.0
    close_order_id: Optional[str] = None
    pnl_accounting_status: str = ''
    commission_usdt: float = 0.0
    peak_price: float = 0.0
    tp1: float = 0.0
    tp2: float = 0.0
    tp3: float = 0.0
    neural_bias: str = 'NEUTRAL'
    tp1_order_id: Optional[int] = None
    tp2_order_id: Optional[int] = None
    tp1_hit: bool = False
    tp2_hit: bool = False
    tp1_close_state: str = 'READY'
    tp1_close_state_at: float = 0.0
    tp1_close_error: str = ''
    tp1_uncertain_order_id: Optional[int] = None
    tp1_uncertain_client_order_id: str = ''
    tp1_uncertain_last_status: str = ''
    tp1_uncertain_last_check_ts: float = 0.0
    tp1_uncertain_executed_qty: float = 0.0
    tp1_uncertain_order_snapshot: Dict[str, Any] = field(default_factory=dict)
    qty_tp1: float = 0.0
    qty_tp2: float = 0.0
    qty_tp3: float = 0.0
    tp1_hit_at: Optional[str] = None
    tp2_hit_at: Optional[str] = None
    tp1_exit_price: float = 0.0
    tp2_exit_price: float = 0.0
    qty_tp1_executed: float = 0.0
    qty_tp2_executed: float = 0.0
    pnl_tp1_usdt: float = 0.0
    pnl_tp2_usdt: float = 0.0
    pnl_tp3_usdt: float = 0.0
    commission_tp1_usdt: float = 0.0
    commission_tp2_usdt: float = 0.0
    commission_tp3_usdt: float = 0.0
    partial_events: List[Dict[str, Any]] = field(default_factory=list)
    entry_combined_score: float = 0.0
    entry_neural_confidence: float = 0.0
    entry_technical_confidence: float = 0.0
    projected_net_pnl_pct: float = 0.0
    projected_slippage_pct: float = 0.0
    entry_gate_reason: str = ''
    agent_approved: bool = False
    agent_model: str = ''
    agent_reason: str = ''
    pnl_basis: str = 'margin'
    trailing_activated: bool = False
    execution_mode: str = 'SCALPER'
    scalper_breakeven_done: bool = False
    sniper_limit_price: float = 0.0
    sniper_order_id: Optional[int] = None
    timestop_extended: bool = False

    def __post_init__(self):
        _f0 = lambda v, d=0.0: float(v) if v is not None else d
        _i1 = lambda v, d=1: int(v) if v is not None else d
        _b0 = lambda v: bool(v) if v is not None else False
        self.entry_price = _f0(self.entry_price)
        self.quantity = _f0(self.quantity)
        self.stop_loss = _f0(self.stop_loss)
        self.take_profit = _f0(self.take_profit)
        self.leverage = _i1(self.leverage)
        self.usdt_amount = _f0(self.usdt_amount)
        self.pnl_usdt = _f0(self.pnl_usdt)
        self.pnl_pct = _f0(self.pnl_pct)
        self.close_price = _f0(self.close_price)
        self.close_trigger_price = _f0(self.close_trigger_price)
        self.commission_usdt = _f0(self.commission_usdt)
        self.peak_price = _f0(self.peak_price)
        self.tp1 = _f0(self.tp1)
        self.tp2 = _f0(self.tp2)
        self.tp3 = _f0(self.tp3)
        if not isinstance(self.neural_bias, str):
            self.neural_bias = 'NEUTRAL'
        self.neural_bias = self.neural_bias.upper() if self.neural_bias else 'NEUTRAL'
        self.qty_tp1 = _f0(self.qty_tp1)
        self.qty_tp2 = _f0(self.qty_tp2)
        self.qty_tp3 = _f0(self.qty_tp3)
        self.tp1_exit_price = _f0(self.tp1_exit_price)
        self.tp2_exit_price = _f0(self.tp2_exit_price)
        self.qty_tp1_executed = _f0(self.qty_tp1_executed)
        self.qty_tp2_executed = _f0(self.qty_tp2_executed)
        self.pnl_tp1_usdt = _f0(self.pnl_tp1_usdt)
        self.pnl_tp2_usdt = _f0(self.pnl_tp2_usdt)
        self.pnl_tp3_usdt = _f0(self.pnl_tp3_usdt)
        self.commission_tp1_usdt = _f0(self.commission_tp1_usdt)
        self.commission_tp2_usdt = _f0(self.commission_tp2_usdt)
        self.commission_tp3_usdt = _f0(self.commission_tp3_usdt)
        if not isinstance(self.partial_events, list):
            self.partial_events = []
        self.entry_combined_score = _f0(self.entry_combined_score)
        self.entry_neural_confidence = _f0(self.entry_neural_confidence)
        self.projected_net_pnl_pct = _f0(self.projected_net_pnl_pct)
        self.projected_slippage_pct = _f0(self.projected_slippage_pct)
        self.entry_technical_confidence = _f0(self.entry_technical_confidence)
        self.trailing_activated = _b0(self.trailing_activated)
        self.scalper_breakeven_done = _b0(self.scalper_breakeven_done)
        self.timestop_extended = _b0(self.timestop_extended)
        self.sniper_limit_price = _f0(self.sniper_limit_price)
        self.is_win = _b0(self.is_win)
        self.is_loss = _b0(self.is_loss)
        self.is_flat = _b0(self.is_flat)
        if not self.close_price_source:
            if self.status == 'OPEN':
                self.close_price_source = 'not_closed'
            elif self.status == 'CLOSED_RECONCILED' and self.close_price_estimated:
                self.close_price_source = 'reconciliation_no_fill'
            else:
                self.close_price_source = 'legacy_unverified'
        if not self.pnl_accounting_status:
            if self.status == 'OPEN':
                self.pnl_accounting_status = 'OPEN'
            elif self.close_price_source == 'reconciliation_no_fill':
                self.pnl_accounting_status = 'UNKNOWN'
            else:
                self.pnl_accounting_status = 'LEGACY_UNVERIFIED'
        if self.status != 'OPEN':
            self.technical_close_reason = self.technical_close_reason or self.status
            if self.pnl_accounting_status in ('UNKNOWN', 'LEGACY_UNVERIFIED'):
                self.result_class = 'UNKNOWN'
            else:
                self.result_class = 'WIN' if self.pnl_usdt > 0.0 else 'LOSS' if self.pnl_usdt < 0.0 else 'FLAT'
            self.is_win = self.result_class == 'WIN'
            self.is_loss = self.result_class == 'LOSS'
            self.is_flat = self.result_class == 'FLAT'
        if self.execution_mode not in ('SNIPER', 'SCALPER'):
            self.execution_mode = 'SCALPER'

    def to_dict(self):
        return asdict(self)

def _extract_fill(order,fallback_price):
    """Precio/fee nativos. USDC/BUSD/BNB NO se equiparan a USDT."""
    if not isinstance(order,dict):return fallback_price,None
    commission=None
    fills=order.get('fills') or []
    try:
        if fills:
            quantity=sum(float(f['qty']) for f in fills)
            if quantity>0 and all(math.isfinite(float(f['price'])) and float(f['price'])>0 for f in fills):
                price=sum(float(f['qty'])*float(f['price']) for f in fills)/quantity
                if all(f.get('commissionAsset')=='USDT' and math.isfinite(float(f['commission'])) and float(f['commission'])>=0 for f in fills):
                    commission=sum(float(f['commission']) for f in fills)
                return price,commission
        avg=float(order.get('avgPrice') or 0)
        if math.isfinite(avg) and avg>0:return avg,commission
        qty=float(order.get('executedQty') or 0)
        quote=float(order.get('cummulativeQuoteQty',order.get('cumQuote',0)) or 0)
        if all(math.isfinite(x) and x>0 for x in (qty,quote)):return quote/qty,commission
    except (ValueError,TypeError,KeyError):pass
    return fallback_price,commission

def _fill_price_source(order: Optional[Dict]) -> str:
    """Identifica la fuente del precio de cierre sin inferir un fill inexistente."""
    if not isinstance(order, dict) or not order:
        return 'market_quote_fallback'
    try:
        for fill in order.get('fills', []) or []:
            if float(fill.get('qty', 0) or 0) > 0 and float(fill.get('price', 0) or 0) > 0:
                return 'trade_fills'
        if float(order.get('avgPrice', 0) or 0) > 0:
            return 'order_avg_price'
        if float(order.get('cummulativeQuoteQty', 0) or 0) > 0 and float(order.get('executedQty', 0) or 0) > 0:
            return 'cumulative_quote_qty'
    except (TypeError, ValueError, AttributeError):
        return 'invalid_order_price_data'
    return 'market_quote_fallback'

def _extract_fill_qty(order):
    if not isinstance(order,dict):return 0.0
    for key in ('executedQty','cumQty'):
        try:
            qty=float(order.get(key) or 0)
            if math.isfinite(qty) and qty>0:return qty
        except (ValueError,TypeError):pass
    try:
        fills=order.get('fills') or []
        if fills and all(math.isfinite(float(f['qty'])) and float(f['qty'])>=0 for f in fills):return sum(float(f['qty']) for f in fills)
    except (ValueError,TypeError,KeyError):pass
    return 0.0

class AutoTrader(EntryPipelineMixin, PositionPipelineMixin):
    """
    Ejecuta señales en Binance.
    """
    _STALE_IMPORT_HOURS = 48.0
    _STALE_IMPORT_FULL_HOURS = 1.0

    def __init__(self, spot_client: Optional[BinanceClient]=None, futures_client: Optional[BinanceClient]=None, usdt_per_trade: float=10.0, leverage: int=3, max_concurrent: int=1, trailing_stop_pct: float=DEFAULT_TRAIL_STOP_PCT, trailing_activation_pct: float=DEFAULT_TRAIL_ACTIVATION_PCT, use_trailing: bool=True, enabled: bool=False, trading_mode: str='DEMO', initial_deposit: float=0.0, compound_auto: bool=False, on_trade_closed=None, min_projected_net_pnl_pct: float=1.5, min_projected_net_pnl_pct_spot: float=1.8, min_projected_net_pnl_pct_futures: float=1.5, default_slippage_pct: float=DEFAULT_SLIPPAGE_PCT, require_openai_entry_approval: bool=REQUIRE_OPENAI_ENTRY_APPROVAL, openai_entry_timeout_sec: float=OPENAI_ENTRY_TIMEOUT_SEC, openai_fail_open_demo: bool=OPENAI_FAIL_OPEN_DEMO, auto_capacity_demo: bool=DEMO_AUTO_CAPACITY, sell_filter_enabled: bool=True, sell_min_score: float=88.0, loss_cooldown_minutes: int=30, max_symbol_losses: int=2, symbol_loss_window_minutes: int=120, max_consecutive_losses: int=3, drawdown_pause_minutes: int=30, max_altcoin_leverage: int=8, max_microcap_leverage: int=5, timestop_min: int=MIN_TIMESTOP_MIN, timestop_enabled: bool=False, timestop_profit_buffer_pct: float=TIMESTOP_PROFIT_BUFFER_PCT, use_limit_orders_on_close: bool=False, limit_order_timeout_sec: float=5.0, trailing_before_tp1_demo: bool=False):
        self.spot_client = spot_client
        self.futures_client = futures_client
        self.usdt_per_trade = max(MIN_USDT, float(usdt_per_trade))
        self.leverage = min(max(1, int(leverage)), MAX_LEVERAGE)
        self.max_concurrent = max(1, int(max_concurrent))
        self.trailing_stop_pct = trailing_stop_pct / 100.0
        self.trailing_activation_pct = trailing_activation_pct / 100.0
        self.use_trailing = use_trailing
        self.enabled = enabled
        self.trading_mode = str(trading_mode).strip().upper()
        if self.trading_mode not in {'DEMO','REAL'}:
            raise ValueError('Modo inválido')
        backends = set()
        for expected, client in (('SPOT', spot_client), ('FUTURES', futures_client)):
            if client is None:
                continue
            if client.trading_mode != self.trading_mode or client.market_type != expected:
                raise ValueError('Cliente/mode/mercado no coinciden con AutoTrader')
            backends.add('EXCHANGE')
        if len(backends) > 1:
            raise ValueError('Clientes no coinciden con cuenta Binance')
        self.execution_backend = 'EXCHANGE'
        namespace = self.trading_mode.lower()
        self._trades_file = os.path.join(_DATA_DIR, f'trades_binance_{namespace}.json')
        self._account_file = os.path.join(_DATA_DIR, f'account_balance_{namespace}.json')
        if self.trading_mode == 'REAL':
            for new, old in ((self._trades_file, TRADES_FILE), (self._account_file, ACCOUNT_FILE)):
                if new != old and (not os.path.exists(new)) and os.path.isfile(old):
                    with open(old, encoding='utf-8') as stream:
                        legacy = json.load(stream)
                    atomic_json_write(new, legacy)
        self._pending_file = os.path.join(_DATA_DIR, f'pending_entries_{namespace}.json')
        self._cash_file = os.path.join(_DATA_DIR, f'cash_ledger_{namespace}.json')
        self._stop_controller = StopController(os.path.join(_DATA_DIR, f'stop_journal_{namespace}.json'))
        self.max_signal_age_sec, self.max_entry_drift_pct = (600.0, 0.25)
        self.sniper_timeout_sec, self.sniper_market_fallback = (120.0, False)
        self.allow_technical_signals=False
        self.min_entry_rr = 1.2
        self.profit_gate_target = 'TP1'
        self.trailing_before_tp1_demo = bool(trailing_before_tp1_demo)
        self.compound_auto = bool(compound_auto) and (not NO_MARTINGALE)
        self.on_trade_closed = on_trade_closed
        self.min_projected_net_pnl_pct = max(0.0, float(min_projected_net_pnl_pct))
        self.min_projected_net_pnl_pct_spot = max(0.0, float(min_projected_net_pnl_pct_spot))
        self.min_projected_net_pnl_pct_futures = max(0.0, float(min_projected_net_pnl_pct_futures))
        self.default_slippage_pct = max(0.0, float(default_slippage_pct))
        self.require_openai_entry_approval = bool(require_openai_entry_approval)
        self.openai_entry_timeout_sec = max(5.0, float(openai_entry_timeout_sec))
        self._openai_fail_open_demo_setting = bool(openai_fail_open_demo)
        self.openai_fail_open_demo = self._openai_fail_open_demo_setting and self.trading_mode == 'DEMO'
        self.auto_capacity_demo = bool(auto_capacity_demo) and self.trading_mode == 'DEMO'
        self.fast_track_enabled = False
        self.fast_track_min_score = 92.0
        self.fast_track_min_neural = 70.0
        self.sell_filter_enabled = bool(sell_filter_enabled)
        self.sell_min_score = max(0.0, min(100.0, float(sell_min_score)))
        self.loss_cooldown_minutes = max(0, int(loss_cooldown_minutes))
        self.max_symbol_losses = max(1, int(max_symbol_losses))
        self.symbol_loss_window_minutes = max(1, int(symbol_loss_window_minutes))
        self.max_consecutive_losses = max(1, int(max_consecutive_losses))
        self.drawdown_pause_minutes = max(0, int(drawdown_pause_minutes))
        self.max_altcoin_leverage = max(1, min(MAX_LEVERAGE, int(max_altcoin_leverage)))
        self.max_microcap_leverage = max(1, min(self.max_altcoin_leverage, int(max_microcap_leverage)))
        self.timestop_min = max(0, int(timestop_min))
        self.timestop_enabled = bool(timestop_enabled) and self.timestop_min > 0
        self.timestop_profit_buffer_pct = max(0.0, float(timestop_profit_buffer_pct))
        self.use_limit_orders_on_close = bool(use_limit_orders_on_close)
        self.limit_order_timeout_sec = max(1.0, min(15.0, float(limit_order_timeout_sec)))
        self._loss_lock_until = 0.0
        self._daily_pause_until = 0.0
        self._circuit_breaker_auto_paused = False
        self.open_trades: Dict[str, OpenTrade] = {}
        self.trade_history: List[OpenTrade] = []
        self._lock = threading.RLock()
        self._entry_execution_lock = threading.RLock()
        self._position_action_lock = threading.RLock()
        self._storage_error = ''
        self.accounting_uncertain = False
        self._monitor_cycle_lock = threading.Lock()
        self._exchange_sync_lock = threading.RLock()
        self._monitor_cycle_skips = 0
        self._last_monitor_duration = 0.0
        self._last_monitor_heartbeat = 0.0
        self._eviction_in_progress = False
        self._last_eviction_time = 0.0
        self._last_quick_sync = 0.0
        self._recently_closed: Dict[str, float] = {}
        self._consecutive_losses = 0
        self._pending_snipers: Dict[str, dict] = {}
        self._recovery_loss_pool: float = 0.0
        self._recovery_active: bool = False
        self._recovery_entry_score_floor: float = 85.0
        self._recovery_max_leverage_cap: int = 3
        self._recovery_force_bluechip: bool = False
        self._recovery_force_aligned_valence: bool = True
        self._recovery_size_multiplier: float = 1.0
        self._last_recovery_trade_ts: float = 0.0
        self._recovery_min_neural_conf: float = 55.0
        self._recovery_min_neural_conf_streak2: float = 58.0
        try:
            from strategy.llm_client import QuantTraderPrompt, _get_openai
            _llm = QuantTraderPrompt() if _get_openai() else None
        except Exception:
            _llm = None
        self._ai_trade_mgr: AITradeManager = AITradeManager(llm_client=_llm)
        self._market_regime: Optional[Dict[str, Any]] = None
        self._last_regime_analysis = 0.0
        self._REGIME_ANALYSIS_INTERVAL = 300.0
        self._last_execution_status: Dict[str, Any] = {'status': 'IDLE', 'symbol': '', 'market_type': '', 'reason': '', 'ts': time.time()}
        self._execution_events: List[Dict[str, Any]] = []
        self._execution_reason_counts: Dict[str, int] = {}
        self._load_account(initial_deposit)
        self._cash_ledger = CashLedger(self._cash_file, 0.0)
        self._load_trades()
        self._load_pending()
        self._save_account()
        risk_history_hours = float(os.getenv('RISK_HISTORY_MAX_AGE_HOURS', '72'))
        for closed_trade in reversed(self.trade_history):
            try:
                closed_ts = datetime.fromisoformat(str(closed_trade.closed_at or closed_trade.opened_at).replace('Z', '+00:00'))
                age_hours = (datetime.now(timezone.utc) - closed_ts).total_seconds() / 3600
                if age_hours > risk_history_hours:
                    break
            except Exception:
                break
            if closed_trade.pnl_usdt < 0:
                self._consecutive_losses += 1
                self._recovery_loss_pool += abs(float(closed_trade.pnl_usdt or 0.0))
            else:
                if self._recovery_active and closed_trade.pnl_usdt > 0:
                    self._recovery_loss_pool = max(0.0, self._recovery_loss_pool - float(closed_trade.pnl_usdt or 0.0))
                break
        self._recovery_active = self._consecutive_losses >= 1 and self._recovery_loss_pool > 0.0
        if self._recovery_active:
            if self._consecutive_losses >= 3:
                self._recovery_force_bluechip = True
                self._recovery_entry_score_floor = 88.0
            elif self._consecutive_losses >= 2:
                self._recovery_entry_score_floor = 86.0
            else:
                self._recovery_entry_score_floor = 85.0
        if self._consecutive_losses >= self.max_consecutive_losses and self.drawdown_pause_minutes > 0 and self.trade_history:
            last_closed_trade = self.trade_history[-1]
            last_ts = 0.0
            if getattr(last_closed_trade, 'closed_at', None):
                try:
                    last_ts = datetime.fromisoformat(last_closed_trade.closed_at.replace('Z', '+00:00')).timestamp()
                except Exception:
                    last_ts = 0.0
            pause_sec = self.drawdown_pause_minutes * 60
            now = time.time()
            if last_ts > 0 and now - last_ts < pause_sec:
                remaining = pause_sec - (now - last_ts)
                self._loss_lock_until = now + remaining
                logger.warning('[RISK] Racha restaurada al iniciar: %s pérdidas; pausa activa (%d min restantes)', self._consecutive_losses, int(remaining / 60) + 1)
            elif last_ts == 0.0:
                self._loss_lock_until = now + pause_sec
                logger.warning('[RISK] Racha restaurada al iniciar: %s pérdidas; pausa activada', self._consecutive_losses)
            else:
                logger.info('[RISK] Racha restaurada al iniciar: %s pérdidas; pausa de drawdown ya expiró hace %.1f min', self._consecutive_losses, (now - last_ts) / 60)
                self._reset_drawdown_state('pausa de drawdown expirada antes del arranque')
        if self._recovery_active:
            logger.warning('[RECOVERY] Modo recuperación activado al arrancar | racha=%s | pool=$%.2f USDT | score_min=%.1f%% | bluechip=%s | valence_alineado=%s', self._consecutive_losses, self._recovery_loss_pool, self._recovery_entry_score_floor, self._recovery_force_bluechip, self._recovery_force_aligned_valence)
        logger.info(f'AutoTrader init | mode={self.trading_mode}/{self.execution_backend} enabled={self.enabled} usdt={self.usdt_per_trade} leverage={self.leverage}x max={self.max_concurrent} cuenta=${self.account_balance:.2f} USDT')

    def _reset_drawdown_state(self, reason: str='pausa de drawdown cumplida') -> None:
        """Restablece el estado restrictivo cuando termina la pausa temporizada.

        La pausa de drawdown es un circuito de enfriamiento, no un bloqueo
        permanente. Antes la pausa expiraba, pero la racha seguía en 3 y
        mantenía activo SNIPER/RECOVERY indefinidamente hasta conseguir una
        ganancia. Este reset centralizado evita que el dashboard y el motor
        queden en estados distintos.
        """
        previous_losses = int(self._consecutive_losses)
        previous_pool = float(self._recovery_loss_pool)
        self._loss_lock_until = 0.0
        self._consecutive_losses = 0
        self._recovery_loss_pool = 0.0
        self._recovery_active = False
        self._recovery_force_bluechip = False
        self._recovery_entry_score_floor = 85.0
        self._recovery_max_leverage_cap = 3
        self._recovery_size_multiplier = 1.0
        self._last_recovery_trade_ts = 0.0
        logger.info('[RISK] Estado restablecido: %s | pérdidas=%s→0 | pool=$%.4f→$0.0000', reason, previous_losses, previous_pool)

    def _expire_drawdown_pause_if_due(self, now: float | None=None) -> bool:
        """Expira la pausa y limpia la racha exactamente al llegar su deadline."""
        now = time.time() if now is None else float(now)
        if self._loss_lock_until > 0.0 and now >= self._loss_lock_until and (self._consecutive_losses >= self.max_consecutive_losses):
            self._reset_drawdown_state('temporizador de drawdown cumplido')
            return True
        return False

    def _set_execution_status(self, symbol: str, status: str, reason: str='', market_type: str=''):
        event = {'status': str(status), 'symbol': str(symbol), 'market_type': str(market_type or ''), 'reason': str(reason)[:300], 'ts': time.time(), 'backend': getattr(self, 'execution_backend', 'EXCHANGE')}
        with self._lock:
            self._last_execution_status = event
            self._execution_events.append(event)
            self._execution_events = self._execution_events[-100:]
            reason_key = str(reason or status)[:160]
            self._execution_reason_counts[reason_key] = self._execution_reason_counts.get(reason_key, 0) + 1
            if len(self._execution_reason_counts) > 48:
                ordered = sorted(self._execution_reason_counts.items(), key=lambda kv: kv[1])
                for _k, _ in ordered[:len(ordered) - 48]:
                    self._execution_reason_counts.pop(_k, None)
        logger.info('[EXECUTION-STATUS] %s %s %s | %s', symbol, status, market_type or '', reason)

    def get_execution_status(self) -> Dict[str, Any]:
        with self._lock:
            return dict(self._last_execution_status)

    def get_execution_events(self, limit: int=20) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(x) for x in self._execution_events[-max(1, int(limit)):]]

    def get_execution_reason_counts(self, limit: int=20) -> List[Dict[str, Any]]:
        with self._lock:
            rows = [{'reason': k, 'count': v} for k, v in self._execution_reason_counts.items()]
        return sorted(rows, key=lambda x: x['count'], reverse=True)[:max(1, int(limit))]

    def get_blocked_reason_counts(self, limit: int=5) -> List[Dict[str, Any]]:
        """Motivos reales de bloqueo recientes, sin mezclar estados exitosos."""
        with self._lock:
            blocked = [event.get('reason', 'sin motivo') for event in self._execution_events if event.get('status') == 'BLOCKED']
        counts: Dict[str, int] = {}
        for reason in blocked:
            key = str(reason)[:160]
            counts[key] = counts.get(key, 0) + 1
        rows = [{'reason': reason, 'count': count} for reason, count in counts.items()]
        return sorted(rows, key=lambda row: row['count'], reverse=True)[:max(1, int(limit))]

    def _capacity_limit(self) -> int:
        return self.max_concurrent

    def _be_buffer_for(self, market_type: str) -> float:
        fee = self._fee_rate_for(market_type)
        safety = BE_BUFFER_FUTURES if str(market_type).upper() == 'FUTURES' else BE_BUFFER_SPOT
        return max(2.0 * fee + safety, 2.0 * fee + 1e-06)

    def _be_price(self, trade: 'OpenTrade') -> float:
        buf = self._be_buffer_for(trade.market_type)
        return trade.entry_price * (1.0 + buf) if trade.side == 'BUY' else trade.entry_price * (1.0 - buf)

    def _fee_rate_for(self, market_type: str) -> float:
        return COMMISSION_FUTURES_TAKER if str(market_type).upper() == 'FUTURES' else COMMISSION_SPOT_TAKER

    def _projected_net_pnl_pct(self, side: str, entry_price: float, target_price: float, market_type: str, leverage: int) -> tuple[float, float, float]:
        """Calcula el PnL proyectado neto sobre margen, sin tocar la protección SL."""
        entry = float(entry_price or 0.0)
        target = float(target_price or 0.0)
        lev = max(1, int(leverage or 1)) if str(market_type).upper() == 'FUTURES' else 1
        if entry <= 0 or target <= 0:
            return (0.0, 0.0, 0.0)
        move_pct = (target - entry) / entry * 100.0 if str(side).upper() == 'BUY' else (entry - target) / entry * 100.0
        fee_pct_on_margin = self._fee_rate_for(market_type) * 2.0 * 100.0 * lev
        slippage_pct_on_margin = 2.0 * self.default_slippage_pct * lev
        net_pct = move_pct * lev - fee_pct_on_margin - slippage_pct_on_margin
        return (net_pct, fee_pct_on_margin, slippage_pct_on_margin)
    BLUE_CHIP_PAIRS = frozenset({'BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'NEARUSDT', 'INJUSDT', 'SUIUSDT', 'BNBUSDT', 'ADAUSDT'})
    MICROCAP_PRICE_THRESHOLD = 0.05
    min_tp1_cost_multiple = 3.0

    def classify_pair_tier(self, symbol: str, price: Optional[float]=None) -> str:
        """Retorna 'blue_chip' | 'altcoin' | 'microcap'"""
        s = str(symbol).upper()
        if s in self.BLUE_CHIP_PAIRS:
            return 'blue_chip'
        try:
            p = float(price) if price is not None else None
        except (TypeError, ValueError):
            p = None
        if p is not None and p < self.MICROCAP_PRICE_THRESHOLD:
            return 'microcap'
        return 'altcoin'

    def max_leverage_for_pair(self, symbol: str, price: Optional[float]=None) -> int:
        tier = self.classify_pair_tier(symbol, price)
        if tier == 'blue_chip':
            return max(1, min(MAX_LEVERAGE, int(self.leverage)))
        if tier == 'microcap':
            return max(1, min(self.max_altcoin_leverage, int(self.max_microcap_leverage)))
        return max(1, min(MAX_LEVERAGE, int(self.max_altcoin_leverage)))

    def _effective_tp3_price(self, signal, fill_price: float) -> float:
        """Replica exactamente el TP3 de 3R que se colocará después de llenar la orden."""
        side = str(getattr(getattr(signal, 'direction', None), 'value', getattr(signal, 'side', 'BUY'))).upper()
        target = float(getattr(signal, 'take_profit', 0.0) or 0.0)
        stop = float(getattr(signal, 'stop_loss', 0.0) or 0.0)
        if fill_price <= 0 or stop <= 0:
            return target
        sl_dist = abs(fill_price - stop)
        if sl_dist <= 0:
            return target
        symbol = str(getattr(signal, 'symbol', ''))
        tier = self.classify_pair_tier(symbol, fill_price)
        r3 = 3.5 if tier == 'altcoin' else 4.0
        tp3_r = fill_price + sl_dist * r3 if side == 'BUY' else fill_price - sl_dist * r3
        if target <= 0:
            return tp3_r
        return max(target, tp3_r) if side == 'BUY' else min(target, tp3_r)

    def _canonical_signal_rr(self, signal):
        entry, stop, target = (float(signal.entry_price), float(signal.stop_loss), float(signal.tp1))
        risk = abs(entry - stop)
        rr = abs(target - entry) / risk if risk > 0 else 0.0
        declared = float(signal.risk_reward)
        return (rr, declared, abs(rr - declared) > max(0.05, rr * 0.05))

    def _entry_profit_gate(self, signal, fill_price, actual_leverage):
        side = getattr(getattr(signal, 'direction', None), 'value', getattr(signal, 'side', ''))
        market = str(signal.market_type).upper()
        target_type = getattr(self, 'profit_gate_target', 'TP1')
        target = float(getattr(signal, 'tp1', 0)) if target_type == 'TP1' else float(signal.take_profit)
        threshold = self.min_projected_net_pnl_pct_futures if market == 'FUTURES' else self.min_projected_net_pnl_pct_spot
        net, fee, slip = self._projected_net_pnl_pct(side, fill_price, target, market, actual_leverage)
        result = {'target': target_type, 'target_price': target, 'threshold_pct': threshold, 'projected_net_pnl_pct': net, 'projected_fee_pct': fee, 'projected_slippage_pct': slip, 'pnl_basis': 'margin' if market == 'FUTURES' else 'notional'}
        ok, cost = tp1_cost_check(side, fill_price, float(getattr(signal, 'tp1', 0)), self._fee_rate_for(market), self.default_slippage_pct, max(1, float(self.min_tp1_cost_multiple)))
        result.update(cost)
        if not ok or target <= 0 or net < threshold:
            result['reason'] = cost.get('reason') if not ok else f'{target_type}_NETO_INFERIOR_AL_UMBRAL'
            return (False, result)
        result['reason'] = f'{target_type}_NETO_SUPERA_UMBRAL'
        return (True, result)

    def apply_quality_config(self, cfg: dict) -> None:
        """Aplica parámetros de calidad v37.1.1 (bluechip/alt size y trailing)."""
        if not isinstance(cfg, dict):
            return
        self._quality_config=dict(cfg)
        self.require_openai_entry_approval=cfg.get('require_openai_entry_approval',False) is True
        self.openai_entry_timeout_sec=float(cfg.get('openai_entry_timeout_sec',8.0))
        self._openai_fail_open_demo_setting=cfg.get('openai_fail_open_demo',False) is True
        self.openai_fail_open_demo=self._openai_fail_open_demo_setting and self.trading_mode == 'DEMO'
        if cfg.get('bluechip_pairs'):
            self.bluechip_pairs = {str(x).upper() for x in cfg['bluechip_pairs']}
            self.BLUE_CHIP_PAIRS = frozenset(self.bluechip_pairs)
        if cfg.get('min_tp1_cost_multiple') is not None:
            self.min_tp1_cost_multiple = max(1.0, float(cfg['min_tp1_cost_multiple']))
        if cfg.get('altcoin_size_multiplier') is not None:
            self.altcoin_size_multiplier = max(0.1, min(1.0, float(cfg['altcoin_size_multiplier'])))
        if cfg.get('altcoin_trailing_activation_pct') is not None:
            self.altcoin_trailing_activation_pct = float(cfg['altcoin_trailing_activation_pct']) / 100.0
        if cfg.get('altcoin_trailing_stop_pct') is not None:
            self.altcoin_trailing_stop_pct = float(cfg['altcoin_trailing_stop_pct']) / 100.0
        if cfg.get('trailing_activation_pct') is not None:
            self.trailing_activation_pct = float(cfg['trailing_activation_pct']) / 100.0
        if cfg.get('trailing_stop_pct') is not None:
            self.trailing_stop_pct = float(cfg['trailing_stop_pct']) / 100.0
        self.max_signal_age_sec = float(cfg.get('max_signal_age_sec', 600))
        self.max_entry_drift_pct = float(cfg.get('max_entry_drift_pct', 0.25))
        self.sniper_timeout_sec = float(cfg.get('sniper_timeout_sec', 120))
        self.sniper_market_fallback = bool(cfg.get('sniper_market_fallback', False))
        self.allow_technical_signals = False
        self.min_entry_rr = float(cfg.get('engine_min_rr', 1.2))
        self.profit_gate_target = str(cfg.get('profit_gate_target', 'TP1'))
        self.fast_track_enabled = bool(cfg.get('fast_track_enabled', getattr(self, 'fast_track_enabled', False)))
        self.fast_track_min_score = max(50.0, min(100.0, float(cfg.get('fast_track_min_score', getattr(self, 'fast_track_min_score', 92.0)))))
        self.fast_track_min_neural = max(0.0, min(100.0, float(cfg.get('fast_track_min_neural', getattr(self, 'fast_track_min_neural', 70.0)))))
        self.allow_technical_signals=cfg.get('signal_analysis_mode','TECHNICAL')=='TECHNICAL'

    def set_usdt_per_trade(self, value: float):
        self.usdt_per_trade = max(MIN_USDT, float(value))

    def _load_account(self,initial_deposit=0.0):
        """Ledger vacío se inicializa; ni ruina, ni antigüedad, ni corrupción crean fondos."""
        self.initial_deposit = float(initial_deposit)
        self.compound_milestone = self.initial_deposit
        self.account_balance = self.total_deposited = 0.0
        self.total_withdrawn = 0.0
        self.exchange_balance=None
        self._exchange_market_balances={}
        self._exchange_balance_ts=0
        path = getattr(self, '_account_file', ACCOUNT_FILE)
        if not os.path.exists(path):
            return
        try:
            with open(path, encoding='utf-8') as stream:
                data = json.load(stream)
            self.accounting_uncertain = bool(data.get('accounting_uncertain', False))
            if self.accounting_uncertain:
                self.enabled = False
            for key in ('initial_deposit', 'account_balance', 'total_deposited', 'total_withdrawn', 'compound_milestone'):
                value = float(data.get(key, getattr(self, key)))
                if not math.isfinite(value):
                    raise ValueError('Saldo no finito')
                setattr(self, key, value)
        except Exception as exc:
            self._storage_error = f'Estado de cuenta no verificable: {exc}'
            self.enabled = False

    @staticmethod
    def _atomic_json_write(path: str, payload: dict) -> None:
        """Escribe JSON en el mismo directorio y lo reemplaza de forma atómica."""
        directory = os.path.dirname(path) or '.'
        os.makedirs(directory, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(prefix='.state-', suffix='.tmp', dir=directory)
        try:
            with os.fdopen(fd, 'w') as f:
                json.dump(payload, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, path)
        finally:
            if os.path.exists(tmp_path):
                try:
                    os.unlink(tmp_path)
                except OSError:
                    pass

    def _save_account(self):
        try:
            atomic_json_write(self._account_file, {'version': 2, 'initial_deposit': self.initial_deposit, 'account_balance': self.account_balance, 'total_deposited': self.total_deposited, 'total_withdrawn': self.total_withdrawn, 'compound_milestone': self.compound_milestone, 'execution_backend': self.execution_backend, 'accounting_uncertain': self.accounting_uncertain, 'updated': datetime.now(timezone.utc).isoformat()})
        except Exception as exc:
            self._storage_error = f'No se pudo persistir cuenta: {exc}'
            self.enabled = False
            raise RuntimeError(self._storage_error) from exc

    def _check_compound_interest(self):
        if NO_MARTINGALE:
            return
        while self.account_balance >= self.compound_milestone * 2:
            self.compound_milestone = round(self.compound_milestone * 2, 4)
            new_usdt = round(self.account_balance * COMPOUND_BALANCE_PCT, 2)
            new_usdt = min(new_usdt, COMPOUND_MAX_USDT)
            new_usdt = max(MIN_USDT, new_usdt)
            old_usdt = self.usdt_per_trade
            self.usdt_per_trade = new_usdt
            logger.info(f'🎯 INTERÉS COMPUESTO LIMITADO: cuenta ${self.account_balance:.2f} duplicó milestone → ${self.compound_milestone:.2f}. Inversión por trade: ${old_usdt:.2f} → ${new_usdt:.2f} USDT')

    def _analyze_market_regime(self) -> Optional[Dict[str, Any]]:
        now = time.time()
        if now - self._last_regime_analysis < self._REGIME_ANALYSIS_INTERVAL:
            return self._market_regime
        try:
            from strategy.llm_client import analyze_market_regime
            market_data = {'btc_trend': 'NEUTRAL', 'btc_rsi': 50.0, 'adx_avg': 20.0, 'vol_ratio': 1.0, 'fear_greed': 50.0, 'recent_win_rate': -1.0, 'consecutive_losses': self._consecutive_losses, 'btc_dominance': 50.0}
            try:
                btc_client = self._client('FUTURES') or self._client('SPOT')
                if btc_client and pd is not None:
                    btc_df = btc_client.get_klines('BTCUSDT', '1h', 24)
                    if btc_df is not None and len(btc_df) > 14:
                        closes = btc_df['close'].astype(float)
                        ema20 = closes.ewm(span=20, adjust=False).mean().iloc[-1]
                        ema50 = closes.ewm(span=50, adjust=False).mean().iloc[-1]
                        last = closes.iloc[-1]
                        if last > ema20 > ema50:
                            market_data['btc_trend'] = 'BULLISH'
                        elif last < ema20 < ema50:
                            market_data['btc_trend'] = 'BEARISH'
                        else:
                            market_data['btc_trend'] = 'RANGING'
                        delta = closes.diff()
                        gain = delta.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
                        loss = (-delta.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
                        rs = gain / (loss + 1e-10)
                        market_data['btc_rsi'] = float((100 - 100 / (1 + rs)).iloc[-1])
                        vol = btc_df['volume'].astype(float)
                        vol_avg = vol.rolling(20).mean().iloc[-1]
                        market_data['vol_ratio'] = float(vol.iloc[-1] / (vol_avg + 1e-10)) if vol_avg > 0 else 1.0
                        h = btc_df['high'].astype(float)
                        l = btc_df['low'].astype(float)
                        tr = pd.concat([h - l, (h - closes.shift()).abs(), (l - closes.shift()).abs()], axis=1).max(axis=1)
                        atr14 = tr.ewm(alpha=1 / 14, adjust=False).mean()
                        dm_plus = h.diff().where((h.diff() > 0) & (h.diff() > -l.diff()), 0.0)
                        dm_minus = (-l.diff()).where((-l.diff() > 0) & (-l.diff() > h.diff()), 0.0)
                        pdi = 100 * dm_plus.ewm(alpha=1 / 14, adjust=False).mean() / (atr14 + 1e-10)
                        mdi = 100 * dm_minus.ewm(alpha=1 / 14, adjust=False).mean() / (atr14 + 1e-10)
                        dx = 100 * (pdi - mdi).abs() / (pdi + mdi + 1e-10)
                        market_data['adx_avg'] = float(dx.ewm(alpha=1 / 14, adjust=False).mean().iloc[-1])
            except Exception:
                pass
            try:
                with self._lock:
                    recent = [t for t in self.trade_history[-20:] if t.status != 'OPEN']
                if recent:
                    wins = sum((1 for t in recent if t.pnl_usdt > 0))
                    market_data['recent_win_rate'] = wins / len(recent)
            except Exception:
                pass
            trade_summary = None
            try:
                with self._lock:
                    closed = [t for t in self.trade_history if t.status != 'OPEN']
                if closed:
                    wins = sum((1 for t in closed if t.pnl_usdt > 0))
                    pnl = sum((t.pnl_usdt for t in closed))
                    trade_summary = {'total': len(closed), 'wins': wins, 'losses': len(closed) - wins, 'pnl': pnl}
            except Exception:
                pass
            regime = analyze_market_regime(market_data, trade_summary)
            if regime:
                self._market_regime = regime
                self._last_regime_analysis = now
                self._ai_trade_mgr.update_market_regime(regime)
                logger.info(f"[Agent1-Régimen] Actualizado: {regime.get('regime')} | Bias={regime.get('direction_bias')} | Size×{regime.get('position_size_multiplier', 1.0):.1f} | SL×{regime.get('sl_distance_multiplier', 1.0):.1f}")
                return regime
        except Exception as exc:
            logger.debug(f'Market regime analysis error: {exc}')
        return self._market_regime

    def _get_regime_param(self, key: str, default: Any) -> Any:
        if self._market_regime is None:
            return default
        return self._market_regime.get(key, default)

    def _get_position_size_multiplier(self) -> float:
        default = 1.0
        if self._consecutive_losses >= 5:
            default = 0.5
        elif self._consecutive_losses >= 3:
            default = 0.7
        regime_mult = self._get_regime_param('position_size_multiplier', 1.0)
        multiplier = max(0.3, min(1.5, regime_mult * default))
        if NO_MARTINGALE:
            multiplier = min(1.0, multiplier)
        return multiplier

    def _get_sl_distance_multiplier(self) -> float:
        return self._get_regime_param('sl_distance_multiplier', 1.0)

    def _get_tp_distance_multiplier(self) -> float:
        return self._get_regime_param('tp_distance_multiplier', 1.0)

    def _get_early_loss_pct(self) -> float:
        default = -4.0
        if self._consecutive_losses >= 5:
            default = -3.0
        elif self._consecutive_losses >= 3:
            default = -3.5
        return self._get_regime_param('early_loss_pct', default)

    def _get_timestop_min(self) -> int:
        default = self.timestop_min
        if self._consecutive_losses >= 5:
            default = 30
        elif self._consecutive_losses >= 3:
            default = 35
        return int(self._get_regime_param('timestop_min', default))

    def _get_direction_bias(self) -> str:
        return self._get_regime_param('direction_bias', 'NEUTRAL')

    def _is_direction_allowed(self, direction: str) -> bool:
        bias = self._get_direction_bias()
        if bias == 'NEUTRAL':
            return True
        if bias == 'BUY' and direction == 'SELL':
            return False
        if bias == 'SELL' and direction == 'BUY':
            return False
        if bias == 'AGGRESSIVE_BUY' and direction == 'SELL':
            return False
        if bias == 'AGGRESSIVE_SELL' and direction == 'BUY':
            return False
        return True

    def deposit(self,amount):return {"ok":False,"error":"Fondos se gestionan directamente en Binance; no hay depósitos locales"}

    def withdraw(self,amount):return {"ok":False,"error":"Retiros solo desde Binance; el bot no solicita permiso de retiro"}

    def sync_account_balance(self):
        equity=available=0.0;markets={}
        for client in (self.spot_client,self.futures_client):
            if not client or not(client.api_key and client.api_secret):continue
            try:
                account=client.get_account()
                if not isinstance(account,dict):continue
                if client.market_type=='FUTURES':
                    if account.get('multiAssetsMargin'):
                        row=next((r for r in account.get('assets',[]) if r.get('asset')=='USDT'),{})
                        wallet=float(row.get('walletBalance',float('nan')));free=float(row.get('availableBalance',float('nan')))
                    else:
                        wallet=float(account.get('totalWalletBalance',float('nan')));free=float(account.get('availableBalance',float('nan')))
                else:
                    row=next((r for r in account.get('balances',[]) if r.get('asset')=='USDT'),{})
                    free=float(row.get('free',float('nan')));wallet=free+float(row.get('locked',float('nan')))
                if not all(math.isfinite(x) and x>=0 for x in (wallet,free)):continue
                markets[client.market_type]={'wallet_usdt':wallet,'available_usdt':free,'can_trade':account.get('canTrade') is True,'at':time.time()}
                equity+=wallet;available+=free
            except (KeyError,ValueError,TypeError):continue
        with self._lock:
            self._exchange_market_balances=markets
            if not markets:self.exchange_balance=None;return None
            self.account_balance=equity;self.exchange_balance=available;self._exchange_balance_ts=time.time();self._save_account()
        return available

    def get_account_info(self):
        with self._lock:
            fresh=self.exchange_balance is not None and time.time()-getattr(self,'_exchange_balance_ts',0)<=90
            margin=sum(self._remaining(t)*t.entry_price/max(1,t.leverage) for t in self.open_trades.values())
            margin+=sum(float(r.get('usdt_amount',0)) for r in self._pending_snipers.values() if not r.get('registered_trade_id'))
            pnl=sum(t.pnl_usdt for t in self.trade_history)
            return {'account_balance':round(self.account_balance,4) if fresh else None,
                    'ledger_balance':round(self._cash_ledger.balance,4),'ledger_role':'AUDIT_CASHFLOWS_NOT_ACCOUNT_BALANCE',
                    'exchange_balance':self.exchange_balance if fresh else None,
                    'balance_source':'BINANCE_'+self.trading_mode if fresh else 'UNVERIFIED',
                    'backend':'EXCHANGE','exchange_verified':fresh,'available':self.exchange_balance if fresh else None,
                    'exchange_snapshot_at':getattr(self,'_exchange_balance_ts',None),'in_trades':round(margin,4),
                    'total_deposited':self.total_deposited,'total_withdrawn':self.total_withdrawn,'net_pnl':round(pnl,4),
                    'roi_pct':None,'roi_reason':'No inventar depósitos; usar historial de cuenta Binance para ROI de cartera',
                    'market_balances':dict(getattr(self,'_exchange_market_balances',{})),'dust_positions':[{'symbol':t.symbol,'base_quantity':t.inventory_dust_quantity,'cost_usdt':t.inventory_dust_cost_usdt}
                                      for t in list(self.open_trades.values())+self.trade_history if t.inventory_dust_quantity>0]}

    def set_mode(self, mode, spot_client=None, futures_client=None):
        selected = str(mode).upper()
        if selected not in {'DEMO','REAL'}:
            raise ValueError('Modo inválido')
        for client in (spot_client, futures_client):
            if client and client.trading_mode != selected:
                raise ValueError('Cliente/mode no coincide')
        with self._entry_execution_lock, self._position_action_lock, self._lock:
            if self.open_trades or self._pending_snipers or self._stop_controller.has_any_uncertain():
                raise RuntimeError('No cambiar cuenta con exposición, entradas o protecciones inciertas')
            self._save_trades()
            self._save_account()
            self.enabled = False
            self.trading_mode = selected
            self.spot_client, self.futures_client = (spot_client, futures_client)
            self.execution_backend = 'EXCHANGE'
            namespace = selected.lower()
            self._trades_file = os.path.join(_DATA_DIR, f'trades_binance_{namespace}.json')
            self._account_file = os.path.join(_DATA_DIR, f'account_balance_{namespace}.json')
            self._pending_file = os.path.join(_DATA_DIR, f'pending_entries_{namespace}.json')
            self._cash_file = os.path.join(_DATA_DIR, f'cash_ledger_{namespace}.json')
            self._stop_controller = StopController(os.path.join(_DATA_DIR, f'stop_journal_{namespace}.json'))
            self.trade_history.clear()
            self.open_trades.clear()
            self._pending_snipers.clear()
            self._recently_closed.clear()
            self._symbol_blocks = {}
            self._reset_drawdown_state('Cambio de entorno')
            self._storage_error = ''
            self.accounting_uncertain = False
            self._load_account(self.initial_deposit)
            self._cash_ledger = CashLedger(self._cash_file, 0.0)
            self._load_trades()
            self._load_pending()
            self.openai_fail_open_demo = False

    def _load_trades(self):
        try:
            if not os.path.exists(self._trades_file):return
            with open(self._trades_file,encoding='utf-8') as f:data=json.load(f)
            if data.get('backend')!='EXCHANGE' or data.get('version')!=2:raise ValueError('Estado no nativo; requiere importación/reconciliación explícita')
            valid=set(OpenTrade.__dataclass_fields__)
            for row in data.get('open',[]):
                if row.get('execution_backend')!='EXCHANGE' or row.get('trading_mode')!=self.trading_mode:raise ValueError('Exposición de otra cuenta/backend')
                trade=OpenTrade(**{k:v for k,v in row.items() if k in valid})
                if not math.isfinite(trade.quantity) or trade.quantity<=0:raise ValueError('Cantidad abierta inválida')
                for field in ('close_state','tp1_close_state','tp2_close_state'):
                    if getattr(trade,field)=='IN_PROGRESS':setattr(trade,field,'UNCERTAIN')
                    # Guardado por una versión sin hora de envío: la espera empieza ahora.
                    if getattr(trade,field)=='UNCERTAIN' and not getattr(trade,field+'_at'):setattr(trade,field+'_at',time.time())
                self.open_trades[trade.id]=trade
            for row in data.get('history',[])[-200:]:
                if row.get('execution_backend')!='EXCHANGE' or row.get('trading_mode')!=self.trading_mode:raise ValueError('Histórico de otra cuenta/backend')
                self.trade_history.append(OpenTrade(**{k:v for k,v in row.items() if k in valid}))
            logger.info('Estado Binance %s: %s abiertos, %s cerrados',self.trading_mode,len(self.open_trades),len(self.trade_history))
        except Exception as exc:
            self._storage_error='Exposiciones no verificables: '+str(exc);self.enabled=False
            logger.error(self._storage_error)

    def _save_trades(self):
        try:
            with self._lock:
                data = {'version': 2, 'backend': self.execution_backend, 'open': [t.to_dict() for t in self.open_trades.values()], 'history': [t.to_dict() for t in self.trade_history[-200:]], 'updated': datetime.now(timezone.utc).isoformat()}
            atomic_json_write(self._trades_file, data)
        except Exception as exc:
            self._storage_error = f'No se pudo persistir exposición: {exc}'
            self.enabled = False
            raise RuntimeError(self._storage_error) from exc

    def _client(self, market_type: str) -> Optional[BinanceClient]:
        return self.futures_client if market_type == 'FUTURES' else self.spot_client

    @staticmethod
    def _is_external_trade(trade: OpenTrade) -> bool:
        """Posición importada/observada en Binance, no creada por este bot."""
        trade_id = str(getattr(trade, 'id', ''))
        return '_IMPORT_' in trade_id or '_BALANCE_' in trade_id

    def _purge_stale_imports(self, max_age_hours: float=None) -> int:
        from datetime import timezone as _tz
        threshold = max_age_hours if max_age_hours is not None else self._STALE_IMPORT_HOURS
        now_utc = datetime.now(_tz.utc)
        purged = 0
        with self._lock:
            import_ids = [tid for tid in list(self.open_trades.keys()) if '_IMPORT_' in tid or '_BALANCE_' in tid]
        for tid in import_ids:
            with self._lock:
                trade = self.open_trades.get(tid)
            if trade is None:
                continue
            try:
                age_hours = (now_utc - datetime.fromisoformat(trade.opened_at.replace('Z', '+00:00'))).total_seconds() / 3600
            except Exception:
                age_hours = 9999
            if age_hours < threshold:
                continue
            client = self._client(trade.market_type)
            price = None
            if client and client.api_key:
                try:
                    price = client.get_price(trade.symbol)
                except Exception:
                    pass
            price = price or trade.entry_price
            closed = self._close_trade(trade, price, 'CLOSED_STALE_IMPORT' if '_IMPORT_' in trade.id else 'CLOSED_STALE_BALANCE', client, exchange_position_confirmed_closed=True)
            if closed:
                purged += 1
                logger.warning(f'🗑 Posición importada/sintética obsoleta purgada: {trade.symbol} [{trade.market_type}]')
        if purged > 0:
            self._save_trades()
        return purged

    def purge_imported_trades(self) -> Dict:
        with self._lock:
            import_ids = [tid for tid in list(self.open_trades.keys()) if '_IMPORT_' in tid or '_BALANCE_' in tid]
        symbols = []
        purged = 0
        for tid in import_ids:
            with self._lock:
                trade = self.open_trades.get(tid)
            if trade is None:
                continue
            client = self._client(trade.market_type)
            price = None
            if client and client.api_key:
                try:
                    price = client.get_price(trade.symbol)
                except Exception:
                    pass
            price = price or trade.entry_price
            closed = self._close_trade(trade, price, 'CLOSED_IMPORT_MANUAL', client, exchange_position_confirmed_closed=True)
            if closed:
                purged += 1
                symbols.append(trade.symbol)
                logger.info(f'🗑 Import purgado manualmente: {trade.symbol}')
        if purged > 0:
            self._save_trades()
        return {'purged': purged, 'symbols': symbols}

    def get_capacity_status(self, symbol=None):
        """Lectura local acotada: cuenta exposición, imports y TODAS las entradas pendientes."""
        with self._lock:
            count = len(self.open_trades)
            pending = sum((1 for row in self._pending_snipers.values() if not row.get('registered_trade_id')))
            if count + pending >= self.max_concurrent:
                return (False, f'Portafolio lleno: {count} abiertos + {pending} pendientes / {self.max_concurrent}')
            return (True, '')

    def _block_symbol(self, symbol: str, market_type: str, seconds: int=1800) -> None:
        """Pausa un par tras un fallo de ejecución para no repetir comisiones."""
        blocks = self.__dict__.setdefault('_symbol_blocks', {})
        blocks[symbol, market_type] = time.time() + seconds

    def _place_entry_sl(self, client, symbol, side, price, qty):
        """(orden, causa). Reintenta una vez solo si Binance rechazó con código."""
        error = 'sin detalle'
        for attempt in (1, 2):
            try:
                order = client.place_stop_market_order(symbol, side, price, qty)
            except Exception as exc:
                return (None, str(exc)[:200])
            if order and (order.get('orderId') or order.get('algoId')):
                return (order, '')
            last = getattr(client, 'last_error', None) or {}
            error = f"código {last.get('code')}: {last.get('message') or last.get('kind') or 'sin respuesta'}"
            logger.warning('SL %s intento %s rechazado: %s', symbol, attempt, error)
            if last.get('code') is None:
                break
            if attempt == 1:
                time.sleep(1)
        return (None, error)

    def _can_open(self, symbol, market_type):
        until = self.__dict__.get('_symbol_blocks', {}).get((symbol, market_type), 0)
        if until > time.time():
            reason = f'par en pausa por fallo de ejecución ({int((until - time.time()) / 60) + 1} min)'
            self._set_execution_status(symbol, 'BLOCKED', reason, market_type)
            return (False, reason)
        if not self.enabled:
            reason = 'AutoTrader deshabilitado'
            self._set_execution_status(symbol, 'BLOCKED', reason, market_type)
            return (False, reason)
        ok, reason = self.get_capacity_status(symbol)
        if not ok:
            self._set_execution_status(symbol, 'BLOCKED', reason, market_type)
            return (False, reason)
        with self._lock:
            duplicate = any((t.symbol == symbol and t.market_type == market_type for t in self.open_trades.values())) or any((row.get('symbol') == symbol and row.get('mtype') == market_type for row in self._pending_snipers.values()))
        if duplicate:
            reason = 'Símbolo ya abierto o con entrada pendiente en el mismo mercado'
            self._set_execution_status(symbol, 'BLOCKED', reason, market_type)
            return (False, reason)
        client = self._client(market_type)
        if client is None or not (client.api_key and client.api_secret):
            reason = 'Faltan API key/secret de la cuenta Binance seleccionada'
            self._set_execution_status(symbol, 'BLOCKED', reason, market_type)
            return (False, reason)
        if client.trading_mode != self.trading_mode or client.market_type != market_type:
            reason = 'Cliente no coincide con modo/mercado del trader'
            self._set_execution_status(symbol, 'BLOCKED', reason, market_type)
            return (False, reason)
        info = client.get_symbol_info(symbol)
        if not info.get('is_tradable'):
            reason = str(info.get('reason') or 'Símbolo no operable/catálogo no disponible')
            self._set_execution_status(symbol, 'BLOCKED', reason, market_type)
            return (False, reason)
        self._set_execution_status(symbol, 'READY', 'Capacidad, cliente y símbolo verificados', market_type)
        return (True, 'OK')

    def _calculate_qty(self, client, symbol, price, market_type, leverage=None, budget=None):
        """Redondea HACIA ABAJO. Si un mínimo no cabe, rechaza; nunca incrementa inversión."""
        try:
            price = float(price)
            amount = float(self.usdt_per_trade if budget is None else budget)
            lev = int(leverage or self.leverage) if market_type == 'FUTURES' else 1
            lot = client.get_lot_size(symbol) or {}
            step = lot.get('marketStepSize') or lot.get('stepSize', '0')
            if not lot or not all((math.isfinite(x) and x > 0 for x in (price, amount, lev))):
                return 0.0
            qty = client.adjust_quantity(amount * lev / price, step)
            minimum = float(lot.get('marketMinQty', lot.get('minQty', 0)))
            maximum = float(lot.get('marketMaxQty', lot.get('maxQty', 0)))
            min_notional = float(lot.get('minNotional', 0))
            max_notional = float(lot.get('maxNotional', 0))
            if qty <= 0 or qty < minimum or (maximum > 0 and qty > maximum) or (qty * price + 1e-09 < min_notional) or (max_notional > 0 and qty * price > max_notional):
                return 0.0
            if qty * price / lev > amount + 1e-08:
                return 0.0
            return qty
        except (TypeError, ValueError, ArithmeticError):
            return 0.0

    def _split_qty(self, qty, step_size='.001'):
        from decimal import Decimal, ROUND_DOWN
        try:
            value, step = (Decimal(str(qty)), Decimal(str(step_size)))
            if not value.is_finite() or not step.is_finite() or value <= 0 or (step <= 0):
                return (0.0, 0.0, 0.0)
            units = int(value // step)
            one, two = (units // 3, units // 3)
            if one < 1:
                return (0.0, 0.0, float(value))
            return (float(one * step), float(two * step), float((units - one - two) * step))
        except (ValueError, TypeError, ArithmeticError):
            return (0.0, 0.0, float(qty))

    def _register_trade(self, symbol, side, mtype, price, qty, sl, tp, order_id, sl_id, tp_id, leverage, mode=None, tp1=0.0, tp2=0.0, tp3=0.0, tp1_id=None, tp2_id=None, qty_tp1=0.0, qty_tp2=0.0, qty_tp3=0.0, entry_combined_score=0.0, entry_neural_confidence=0.0, entry_technical_confidence=0.0, projected_net_pnl_pct=0.0, projected_slippage_pct=0.0, entry_gate_reason='', agent_approved=False, agent_model='', agent_reason='', pnl_basis='margin', execution_mode='SCALPER', neural_bias='NEUTRAL'):
        with self._lock:
            for old in self.open_trades.values():
                if old.order_id == order_id and old.symbol == symbol and (old.market_type == mtype) and order_id:
                    return old
            trade = OpenTrade(id=f'{symbol}_{side}_{uuid.uuid4().hex[:8]}', symbol=symbol, side=side, market_type=mtype, entry_price=float(price), quantity=float(qty), stop_loss=float(sl), take_profit=float(tp), order_id=order_id, sl_order_id=sl_id, tp_order_id=tp_id, leverage=int(leverage), usdt_amount=float(qty) * float(price) / max(1, int(leverage)), opened_at=datetime.now(timezone.utc).isoformat(), trading_mode=mode or self.trading_mode, tp1=tp1, tp2=tp2, tp3=tp3 or tp, tp1_order_id=tp1_id, tp2_order_id=tp2_id, qty_tp1=qty_tp1, qty_tp2=qty_tp2, qty_tp3=qty_tp3, entry_combined_score=entry_combined_score, entry_neural_confidence=entry_neural_confidence, entry_technical_confidence=entry_technical_confidence, projected_net_pnl_pct=projected_net_pnl_pct, projected_slippage_pct=projected_slippage_pct, entry_gate_reason=entry_gate_reason, agent_approved=agent_approved, agent_model=agent_model, agent_reason=agent_reason, pnl_basis=pnl_basis, execution_mode=execution_mode, neural_bias=neural_bias, execution_backend=self.execution_backend)
            self.open_trades[trade.id] = trade
        self._save_trades()
        logger.info('TRADE ABIERTO [%s/%s] %s %s qty=%g @ %g', self.trading_mode, self.execution_backend, side, symbol, qty, price)
        return trade

    def monitor_trades(self):
        if not self._monitor_cycle_lock.acquire(blocking=False):
            self._monitor_cycle_skips += 1
            logger.debug('[MONITOR] tick omitido: ciclo anterior aún activo')
            return
        started = time.monotonic()
        try:
            self._monitor_trades_impl()
        finally:
            self._last_monitor_duration = round(time.monotonic() - started, 3)
            now = time.monotonic()
            if now - self._last_monitor_heartbeat >= 60.0:
                with self._lock:
                    open_count = len(self.open_trades)
                    pending_count = len(self._pending_snipers)
                    stale_count = sum((1 for t in self.open_trades.values() if getattr(t, '_price_stale_ticks', 0) >= 3))
                rss_mb = 0.0
                try:
                    import resource as _resource
                    rss_mb = _resource.getrusage(_resource.RUSAGE_SELF).ru_maxrss / 1024.0
                except Exception:
                    pass
                logger.info('[MONITOR-HEARTBEAT] ciclo activo duration=%.3fs open=%d pending_snipers=%d ticks_omitidos=%d exec_events=%d history=%d%s%s', self._last_monitor_duration, open_count, pending_count, self._monitor_cycle_skips, len(self._execution_events), len(self.trade_history), f' RSS={rss_mb:.0f}MB' if rss_mb > 0 else '', f' stale_price={stale_count}' if stale_count else '')
                self._last_monitor_heartbeat = now
            self._monitor_cycle_lock.release()

    def _monitor_trades_impl(self):
        """Dos pasadas: SL/TP3 de TODAS las posiciones antes de IA o entradas pendientes."""
        with self._lock:
            trades = [t for t in self.open_trades.values() if not self._is_external_trade(t)]
        prices = {}
        for trade in trades:
            client = self._client(trade.market_type)
            try:
                price = float(client.get_price(trade.symbol) or 0) if client else 0
                if not math.isfinite(price) or price <= 0:
                    trade._price_stale_ticks = getattr(trade, '_price_stale_ticks', 0) + 1
                    continue
                trade._price_stale_ticks = 0
                prices[trade.id] = price
                trade._live_price = price
                trade._live_price_ts = time.time()
            except Exception:
                trade._price_stale_ticks = getattr(trade, '_price_stale_ticks', 0) + 1
        for trade in trades:
            client, price = (self._client(trade.market_type), prices.get(trade.id))
            if not client:
                continue
            if trade.close_state in {'IN_PROGRESS', 'UNCERTAIN'}:
                self._close_trade(trade, float(trade.close_trigger_price or price or trade.entry_price), trade.technical_close_reason or 'CLOSED_RECONCILED', client)
                continue
            if price is None:
                continue
            d = 1 if trade.side == 'BUY' else -1
            if (price - trade.stop_loss) * d <= 0:
                reason = 'CLOSED_TRAILING' if trade.trailing_activated else 'CLOSED_BREAK_EVEN' if (trade.stop_loss - trade.entry_price) * d >= 0 else 'CLOSED_SL'
                self._close_trade(trade, price, reason, client)
            elif trade.take_profit > 0 and (price - trade.take_profit) * d >= 0:
                self._close_trade(trade, price, 'CLOSED_TP3', client)
        for trade in trades:
            if trade.id not in self.open_trades or trade.close_state != 'READY':
                continue
            client, price = (self._client(trade.market_type), prices.get(trade.id))
            if not client or price is None:
                continue
            d = 1 if trade.side == 'BUY' else -1
            try:
                for level in ('TP1', 'TP2'):
                    label = level.lower()
                    if getattr(trade, label + '_close_state') in {'IN_PROGRESS', 'UNCERTAIN'}:
                        self._partial_close(trade, price, level, client)
                if trade.tp1 > 0 and (not trade.tp1_hit) and ((price - trade.tp1) * d >= 0):
                    self._partial_close(trade, price, 'TP1', client)
                if trade.tp1_hit and (not trade.tp2_hit) and (trade.tp2 > 0) and ((price - trade.tp2) * d >= 0):
                    self._partial_close(trade, price, 'TP2', client)
                if self.use_trailing:
                    hit, reason = self._check_trailing(trade, price)
                    if hit:
                        self._close_trade(trade, price, reason, client)
                        continue
                self._ratchet_sl(trade, price, client)
                if self.timestop_enabled and self.timestop_min > 0:
                    opened = datetime.fromisoformat(trade.opened_at.replace('Z', '+00:00'))
                    if opened.tzinfo is None:
                        opened = opened.replace(tzinfo=timezone.utc)
                    age = (datetime.now(timezone.utc) - opened).total_seconds() / 60
                    if age >= self.timestop_min:
                        self._close_trade(trade, price, 'CLOSED_TIMESTOP', client)
            except Exception as exc:
                logger.error('Monitor posición %s: %s', trade.symbol, exc)
        self._monitor_pending_snipers()
        self._stop_controller.cleanup_flat({'SPOT': self.spot_client, 'FUTURES': self.futures_client}, set(self.open_trades))
        self._get_risk_manager().check_breakers(float(self.account_balance))
        self._expire_drawdown_pause_if_due()
        try:
            from signal_tracker import get_tracker
            get_tracker().expire_shadows()
        except Exception:
            pass
        if os.getenv('CRYPTO_BOT_BACKGROUND_ENABLED', '1') == '1':
            if not getattr(self, '_position_ai_pool', None):
                from concurrent.futures import ThreadPoolExecutor
                self._position_ai_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix='position-advice')
                self._position_ai_jobs = {}
                self._position_ai_last = {}
            for tid, job in list(self._position_ai_jobs.items()):
                if job.done():
                    try:
                        result = job.result()
                        if result and tid in self.open_trades:
                            self.open_trades[tid].ai_notes.append({'ts': time.time(), 'action': result.action.value, 'reason': result.reason, 'advisory_only': True})
                            self.open_trades[tid].ai_notes = self.open_trades[tid].ai_notes[-20:]
                    except Exception:
                        pass
                    self._position_ai_jobs.pop(tid, None)
            for trade in trades:
                if len(self._position_ai_jobs) >= 2:
                    break
                if trade.id not in self.open_trades or trade.id in self._position_ai_jobs:
                    continue
                price = prices.get(trade.id)
                if price and time.time() - self._position_ai_last.get(trade.id, 0) >= 120:
                    self._position_ai_last[trade.id] = time.time()
                    self._position_ai_jobs[trade.id] = self._position_ai_pool.submit(self._ai_trade_mgr.evaluate_trade, trade, price, self._client(trade.market_type))
            self._position_ai_last = {k: v for k, v in self._position_ai_last.items() if k in self.open_trades}
        self._save_trades()

    def _trailing_distance(self, trade: 'OpenTrade', profit_pct: float) -> float:
        """Trailing dinámico (v36.2.2.95-tp1f).

        Compresión por profit vs activación, distancia a TP1 y etapa TP1/TP2.
        Floor 0.35% para fees/slippage.
        """
        act = max(self.trailing_activation_pct, 1e-09)
        ratio = profit_pct / act
        if ratio >= 5.0:
            factor = 0.38
        elif ratio >= 3.5:
            factor = 0.5
        elif ratio >= 2.5:
            factor = 0.62
        elif ratio >= 1.5:
            factor = 0.78
        elif ratio >= 1.0:
            factor = 0.95
        else:
            factor = 1.2
        try:
            entry = float(trade.entry_price or 0.0)
            tp1 = float(getattr(trade, 'tp1', 0.0) or 0.0)
            if entry > 0 and tp1 > 0:
                tp1_dist = abs(tp1 - entry) / entry
                if tp1_dist > 1e-06 and (not getattr(trade, 'tp1_hit', False)):
                    factor = max(factor, 0.45 * tp1_dist / max(self.trailing_stop_pct, 1e-09))
        except Exception:
            pass
        if getattr(trade, 'tp2_hit', False):
            factor *= POST_TP2_TRAIL_FACTOR
        elif getattr(trade, 'tp1_hit', False):
            factor *= POST_TP1_TRAIL_FACTOR
        _blue = set(getattr(self, 'bluechip_pairs', {'BTCUSDT', 'ETHUSDT', 'BNBUSDT'}))
        sym = str(getattr(trade, 'symbol', '') or '').upper()
        base_trail = float(self.trailing_stop_pct)
        if sym and sym not in _blue:
            base_trail = float(getattr(self, 'altcoin_trailing_stop_pct', base_trail))
        return max(base_trail * factor, 0.0035)

    def _dynamic_trailing_activation(self, trade: 'OpenTrade') -> float:
        """Activación dinámica: respeta la configuración y el camino a TP1.

        QUALITY v37.1.1: en alts activa trailing más temprano para no morir en SL
        antes de TP3.
        """
        _blue = set(getattr(self, 'bluechip_pairs', {'BTCUSDT', 'ETHUSDT', 'BNBUSDT'}))
        sym = str(getattr(trade, 'symbol', '') or '').upper()
        if sym and sym not in _blue:
            base = float(getattr(self, 'altcoin_trailing_activation_pct', 0.009))
        else:
            base = float(self.trailing_activation_pct)
        try:
            entry = float(trade.entry_price or 0.0)
            tp1 = float(getattr(trade, 'tp1', 0.0) or 0.0)
            if entry > 0 and tp1 > 0:
                tp1_dist = abs(tp1 - entry) / entry
                if tp1_dist > 0:
                    return max(0.006, min(base, tp1_dist * 0.7))
        except Exception:
            pass
        return max(0.006, base)

    def _calculate_daily_pnl_pct(self) -> float:
        """Calcula el PnL porcentual de los trades cerrados hoy respecto al balance actual."""
        try:
            now = datetime.now(timezone.utc)
            start_of_day = now.replace(hour=0, minute=0, second=0, microsecond=0)
            daily_trades = [t for t in self.trade_history if t.closed_at and datetime.fromisoformat(t.closed_at.replace('Z', '+00:00')) >= start_of_day and (str(getattr(t, 'pnl_accounting_status', '')).upper() in ('VERIFIED', 'ESTIMATED'))]
            if not daily_trades:
                return 0.0
            total_pnl = sum((t.pnl_usdt for t in daily_trades))
            ref_balance = max(100.0, self.account_balance - total_pnl)
            return total_pnl / ref_balance * 100.0
        except Exception:
            return 0.0

    def _ratchet_sl(self, t, price, client):
        d = 1 if t.side == 'BUY' else -1
        desired = float(t.stop_loss)
        be = t.entry_price * (1 + d * self._be_buffer_for(t.market_type))
        if t.tp1 > 0 and (price - t.tp1) * d >= 0:
            desired = max(desired, be) if d == 1 else min(desired, be)
        if t.tp2 > 0 and (price - t.tp2) * d >= 0 and t.tp1_hit:
            desired = max(desired, t.tp1) if d == 1 else min(desired, t.tp1)
        if (price - desired) * d <= 0:
            return
        t.stop_loss = desired
        qty = self._remaining(t)
        if qty <= 0 or client is None:
            return
        current_exchange = float(getattr(t, 'exchange_stop_price', 0) or getattr(t, '_exchange_sl', 0) or t.entry_price - 2 * d)
        if hasattr(self, '_stop_controller'):
            comparison = client.adjust_price(desired, client.get_tick_size(t.symbol)) if hasattr(client, 'get_tick_size') else desired
            if (comparison - current_exchange) * d > 1e-12 or not t.sl_order_id:
                ok, reason = self._stop_controller.replace(client, t, desired, qty)
                t._trailing_dirty = True
                if not ok:
                    self._status(t.symbol, 'PROTECTION_RECONCILE', reason, t.market_type)
            return
        raise RuntimeError('Controlador de protección no inicializado; no aceptar ACK sin verificación')

    def _check_trailing(self, trade: OpenTrade, price: float) -> tuple:
        try:
            with self._lock:
                t = self.open_trades.get(trade.id)
                if not t:
                    return (False, '')
                tp1_hit = bool(getattr(t, 'tp1_hit', False))
                trailing_activated = bool(getattr(t, 'trailing_activated', False))
                trade_mode = str(getattr(t, 'trading_mode', None) or self.trading_mode).upper()
                allow_pre_tp1_trailing = trade_mode != 'DEMO' or bool(getattr(self, 'trailing_before_tp1_demo', False)) or tp1_hit
                if t.side == 'BUY':
                    profit_pct = (price - t.entry_price) / t.entry_price
                    if price > t.peak_price:
                        t.peak_price = price
                    should_trail = allow_pre_tp1_trailing and profit_pct >= self._dynamic_trailing_activation(t) or tp1_hit or trailing_activated
                    if should_trail:
                        trail_dist = self._trailing_distance(t, max(profit_pct, 1e-09))
                        peak = t.peak_price if t.peak_price > 0 else price
                        new_sl = peak * (1.0 - trail_dist)
                        if getattr(t, 'tp2_hit', False) and t.tp1 > 0:
                            r_dist = abs(t.entry_price - float(getattr(t, 'stop_loss', t.entry_price) or t.entry_price))
                            if t.tp1 > t.entry_price:
                                r_unit = (t.tp1 - t.entry_price) / 1.5
                                lock_sl = t.entry_price + r_unit * POST_TP2_LOCK_R
                            else:
                                lock_sl = t.entry_price * (1.0 + POST_TP1_LOCK_PCT * 3)
                            lock_sl = max(lock_sl, t.entry_price * (1.0 + POST_TP1_LOCK_PCT))
                        elif getattr(t, 'tp1_hit', False):
                            lock_sl = t.entry_price * (1.0 + POST_TP1_LOCK_PCT)
                        else:
                            lock_sl = t.entry_price * (1.0 + self._be_buffer_for(t.market_type))
                        new_sl = max(new_sl, lock_sl)
                        if new_sl > t.stop_loss:
                            t.stop_loss = new_sl
                            t.trailing_activated = True
                            t._trailing_dirty = True
                    if price <= t.stop_loss and t.trailing_activated:
                        return (True, 'CLOSED_TRAILING')
                else:
                    profit_pct = (t.entry_price - price) / t.entry_price
                    if t.peak_price == 0 or price < t.peak_price:
                        t.peak_price = price
                    should_trail = allow_pre_tp1_trailing and profit_pct >= self._dynamic_trailing_activation(t) or tp1_hit or trailing_activated
                    if should_trail:
                        trail_dist = self._trailing_distance(t, max(profit_pct, 1e-09))
                        peak = t.peak_price if t.peak_price > 0 else price
                        new_sl = peak * (1.0 + trail_dist)
                        if getattr(t, 'tp2_hit', False) and t.tp1 > 0:
                            if t.tp1 < t.entry_price:
                                r_unit = (t.entry_price - t.tp1) / 1.5
                                lock_sl = t.entry_price - r_unit * POST_TP2_LOCK_R
                            else:
                                lock_sl = t.entry_price * (1.0 - POST_TP1_LOCK_PCT * 3)
                            lock_sl = min(lock_sl, t.entry_price * (1.0 - POST_TP1_LOCK_PCT))
                        elif getattr(t, 'tp1_hit', False):
                            lock_sl = t.entry_price * (1.0 - POST_TP1_LOCK_PCT)
                        else:
                            lock_sl = t.entry_price * (1.0 - self._be_buffer_for(t.market_type))
                        new_sl = min(new_sl, lock_sl)
                        if new_sl < t.stop_loss or t.stop_loss == 0:
                            t.stop_loss = new_sl
                            t.trailing_activated = True
                            t._trailing_dirty = True
                    if price >= t.stop_loss and t.trailing_activated:
                        return (True, 'CLOSED_TRAILING')
        except Exception as e:
            logger.debug(f'Trailing check error: {e}')
        return (False, '')

    def close_trade_manual(self, trade_id: str) -> bool:
        with self._lock:
            trade = self.open_trades.get(trade_id)
        if not trade:
            return False
        client = self._client(trade.market_type)
        if client is None:
            return False
        price = client.get_price(trade.symbol) or trade.entry_price
        return self._close_trade(trade, price, 'CLOSED_MANUAL', client)

    def get_stats(self) -> Dict:
        self._expire_drawdown_pause_if_due()
        with self._lock:
            history = list(self.trade_history)
            open_t = [t for t in self.open_trades.values() if not self._is_external_trade(t)]
            bal = self.account_balance
            deposited = self.total_deposited
            in_trades = sum((t.usdt_amount for t in open_t))
        closed = [t for t in history if t.status != 'OPEN']
        verified = [t for t in closed if str(getattr(t, 'pnl_accounting_status', '')).upper() == 'VERIFIED']
        estimated = [t for t in closed if str(getattr(t, 'pnl_accounting_status', '')).upper() == 'ESTIMATED']
        unknown = [t for t in closed if str(getattr(t, 'pnl_accounting_status', 'LEGACY_UNVERIFIED')).upper() == 'UNKNOWN']
        legacy_unverified = [t for t in closed if str(getattr(t, 'pnl_accounting_status', 'LEGACY_UNVERIFIED')).upper() == 'LEGACY_UNVERIFIED']
        legacy_pnl = sum((t.pnl_usdt for t in legacy_unverified))
        estimated_wins = [t for t in estimated if t.pnl_usdt > 0]
        estimated_losses = [t for t in estimated if t.pnl_usdt < 0]
        wins = [t for t in verified if t.pnl_usdt > 0]
        losses = [t for t in verified if t.pnl_usdt < 0]
        break_even = [t for t in verified if t.pnl_usdt == 0]
        total_pnl = sum((t.pnl_usdt for t in verified))
        total_com = sum((t.commission_usdt for t in verified))
        estimated_pnl = sum((t.pnl_usdt for t in estimated))
        verified_pnl = sum((t.pnl_usdt for t in verified))
        gross_profit = sum((max(0.0, float(t.pnl_usdt or 0.0)) for t in verified))
        gross_loss = abs(sum((min(0.0, float(t.pnl_usdt or 0.0)) for t in verified)))
        profit_factor = gross_profit / gross_loss if gross_loss > 0 else None
        expectancy = total_pnl / len(verified) if verified else None
        equity = peak_equity = max_drawdown = 0.0
        for verified_trade in sorted(verified, key=lambda t: str(getattr(t, 'closed_at', '') or getattr(t, 'opened_at', ''))):
            equity += float(verified_trade.pnl_usdt or 0.0)
            peak_equity = max(peak_equity, equity)
            max_drawdown = max(max_drawdown, peak_equity - equity)
        max_drawdown_pct = max_drawdown / max(float(self.initial_deposit or 0.0), 1e-12) * 100.0 if verified else None
        decisive = len(wins) + len(losses)
        win_rate = len(wins) / decisive * 100 if decisive else None
        estimated_decisive = len(estimated_wins) + len(estimated_losses)
        estimated_win_rate = len(estimated_wins) / estimated_decisive * 100 if estimated_decisive else None
        win_rate_basis = 'verified' if decisive else 'no_verified_decisive_results'
        ledger_recorded_pnl = sum((t.pnl_usdt for t in closed))
        ledger_recorded_commission = sum((t.commission_usdt for t in closed))
        available = max(0.0, bal - in_trades)
        next_milestone = round(self.compound_milestone * 2, 4)
        progress_to_next = round((bal - self.compound_milestone) / (next_milestone - self.compound_milestone) * 100 if next_milestone > self.compound_milestone else 100.0, 2)
        stats = {'open_trades': len(open_t), 'pending_entries': len(self._pending_snipers), 'execution_backend': self.execution_backend, 'accounting_uncertain': self.accounting_uncertain, 'total_trades': len(closed), 'counted_result_trades': len(verified), 'verified_decisive_trades': decisive, 'unknown_result_trades': len(unknown) + len(legacy_unverified), 'legacy_unverified_trades': len(legacy_unverified), 'estimated_trades': len(estimated), 'verified_trades': len(verified), 'estimated_wins': len(estimated_wins), 'estimated_losses': len(estimated_losses), 'estimated_win_rate': round(estimated_win_rate, 2) if estimated_win_rate is not None else None, 'wins': len(wins), 'losses': len(losses), 'break_even': len(break_even), 'win_rate': round(win_rate, 2) if win_rate is not None else None, 'win_rate_basis': win_rate_basis, 'total_pnl_usdt': round(total_pnl, 4), 'estimated_pnl_usdt': round(estimated_pnl, 4), 'legacy_unverified_pnl_usdt': round(legacy_pnl, 4), 'ledger_recorded_pnl_usdt': round(ledger_recorded_pnl, 4), 'ledger_recorded_commission_usdt': round(ledger_recorded_commission, 4), 'verified_pnl_usdt': round(verified_pnl, 4), 'verified_profit_factor': round(profit_factor, 4) if profit_factor is not None else None, 'verified_expectancy_usdt': round(expectancy, 4) if expectancy is not None else None, 'verified_max_drawdown_usdt': round(max_drawdown, 4) if verified else None, 'verified_max_drawdown_pct_initial_balance': round(max_drawdown_pct, 4) if max_drawdown_pct is not None else None, 'total_pnl_excludes_unknown': True, 'total_commission': round(total_com, 4), 'enabled': self.enabled, 'usdt_per_trade': self.usdt_per_trade, 'leverage': self.leverage, 'max_altcoin_leverage': self.max_altcoin_leverage, 'max_microcap_leverage': self.max_microcap_leverage, 'max_concurrent': self.max_concurrent, 'trading_mode': self.trading_mode, 'account_balance': round(bal, 4), 'account_available': round(available, 4), 'account_in_trades': round(in_trades, 4), 'monitor_cycle_skips': self._monitor_cycle_skips, 'last_monitor_duration': self._last_monitor_duration, 'total_deposited': round(deposited, 4), 'roi_pct': round(total_pnl / deposited * 100 if deposited > 0 else 0.0, 2), 'compound_milestone': round(self.compound_milestone, 4), 'compound_next': next_milestone, 'compound_progress_pct': max(0.0, min(100.0, progress_to_next)), 'risk_controls': {'sell_filter_enabled': self.sell_filter_enabled, 'sell_min_score': self.sell_min_score, 'consecutive_losses': self._consecutive_losses, 'max_consecutive_losses': self.max_consecutive_losses, 'drawdown_paused': self._loss_lock_until > time.time(), 'loss_lock_until': self._loss_lock_until, 'loss_cooldown_minutes': self.loss_cooldown_minutes, 'max_symbol_losses': self.max_symbol_losses, 'symbol_loss_window_minutes': self.symbol_loss_window_minutes}}
        native=self.get_account_info()
        stats.update(account_balance=native['account_balance'],account_available=native['available'],
                     exchange_verified=native['exchange_verified'],balance_source=native['balance_source'],roi_pct=None,
                     compound_milestone=None,compound_next=None,compound_progress_pct=0,
                     verified_max_drawdown_pct_initial_balance=None,
                     execution_verified_trades=sum(t.execution_accounting_verified for t in closed),
                     execution_pnl_excludes_funding=True)
        return stats

    def get_open_trades_list(self) -> List[Dict]:
        """Trades creados por esta instancia; respeta max_concurrent en la UI."""
        with self._lock:
            return [{**t.to_dict(), 'live': self._live_view(t)} for t in self.open_trades.values() if not self._is_external_trade(t)]

    @staticmethod
    def _live_view(t) -> Optional[Dict]:
        """Estado en vivo de una operación; None si el monitor aún no vio precio."""
        price = float(getattr(t, '_live_price', 0) or 0)
        entry, sl, tp3 = (float(t.entry_price), float(t.stop_loss), float(t.take_profit))
        if price <= 0 or entry <= 0:
            return None
        d = 1 if t.side == 'BUY' else -1
        remaining = PositionPipelineMixin._remaining(t)
        name, target = ('TP3', tp3)
        if t.tp1 > 0 and (not t.tp1_hit):
            name, target = ('TP1', float(t.tp1))
        elif t.tp2 > 0 and (not t.tp2_hit):
            name, target = ('TP2', float(t.tp2))

        def position(level):
            if sl <= 0 or tp3 <= 0 or tp3 == sl:
                return None
            return round(max(0.0, min(100.0, (level - sl) / (tp3 - sl) * 100)), 1)
        age = time.time() - float(getattr(t, '_live_price_ts', 0) or 0)
        return {'price': price, 'age_s': round(age), 'stale': age > 10, 'open_pnl_usdt': round((price - entry) * remaining * d, 4), 'price_move_pct': round((price - entry) / entry * 100 * d, 2), 'next_target': name if target > 0 else None, 'to_target_pct': round((target - price) / price * 100 * d, 2) if target > 0 else None, 'to_sl_pct': round((price - sl) / price * 100 * d, 2) if sl > 0 else None, 'progress': position(price), 'entry_mark': position(entry)}

    def get_external_positions_list(self) -> List[Dict]:
        """Posiciones externas observadas, separadas de los trades gestionados."""
        with self._lock:
            return [t.to_dict() for t in self.open_trades.values() if self._is_external_trade(t)]

    def get_trade_history(self, limit: int=50) -> List[Dict]:
        with self._lock:
            return [t.to_dict() for t in self.trade_history[-limit:]]

    def import_binance_positions(self) -> Dict:
        with self._exchange_sync_lock:
            return self._import_binance_positions_impl()

    def _import_binance_positions_impl(self):
        """Inspección únicamente: no asignar posiciones ajenas a un algoritmo."""
        result={'imported':0,'skipped':0,'errors':[],'detail':[],'observed':[],'policy':'READ_ONLY_EXTERNAL_POSITIONS'}
        client=self.futures_client
        if client and client.api_key and client.api_secret:
            rows=client.get_open_positions()
            if rows is None:result['errors'].append('FUTURES positionRisk no verificable')
            else:
                result['observed']+=[{'market':'FUTURES','symbol':r['symbol'],'quantity':abs(float(r['positionAmt'])),'side':'BUY' if float(r['positionAmt'])>0 else 'SELL'} for r in rows if float(r['positionAmt'])!=0]
        client=self.spot_client
        if client and client.api_key and client.api_secret:
            account=client.get_account()
            if not isinstance(account,dict):result['errors'].append('SPOT account no verificable')
            else:
                for row in account.get('balances',[]):
                    qty=float(row.get('free',0))+float(row.get('locked',0))
                    if qty>0 and row.get('asset')!='USDT':result['observed'].append({'market':'SPOT','asset':row['asset'],'quantity':qty})
        result['detail']=['Posiciones externas observadas; no se crearon trades, stops ni órdenes.']
        return result

    def sync_from_binance(self):
        """Reconciliar por orderId/CID propio. Income/tradeId no son orderId."""
        result={'orders_updated':0,'spot_trades_fetched':0,'futures_income_fetched':0,'errors':[],
                'policy':'NATIVE_OWN_ORDER_IDS_ONLY_FUNDING_EXCLUDED'}
        with self._lock:trades=list(self.open_trades.values())+list(self.trade_history[-20:])
        for trade in trades:
            client=self._client(trade.market_type)
            if not client or not(client.api_key and client.api_secret):continue
            try:
                entry=client.get_order(trade.symbol,trade.order_id) if trade.order_id else None
                if isinstance(entry,dict):
                    entry=client.enrich_order_fills(trade.symbol,entry)
                    price,fee=_extract_fill(entry,0)
                    if trade.market_type=='SPOT':
                        inventory=self._spot_entry_inventory(client,trade.symbol,entry)
                        if inventory is None:fee=None
                        elif abs(inventory['quantity']-trade.quantity)>max(1e-10,trade.quantity*1e-8):
                            result['errors'].append(trade.symbol+': inventario de entrada cambió; revisión manual');continue
                        else:fee=inventory['commission']
                    # No sustituir el coste neto Spot por el precio de UN trade suelto.
                    if fee is not None:
                        with self._position_action_lock:
                            if trade not in self.open_trades.values() and trade not in self.trade_history:continue
                            before=trade.entry_commission_usdt
                            self._reconcile_entry_fee(trade,entry,fee)
                            if before!=trade.entry_commission_usdt:result['orders_updated']+=1
                for level in ('TP1','TP2','FINAL'):
                    if level=='FINAL':oid=trade.close_order_id;cid=trade.close_client_order_id;expected=trade.close_requested_qty or trade.quantity-trade.qty_tp1_executed-trade.qty_tp2_executed
                    else:
                        label=level.lower();oid=getattr(trade,label+'_uncertain_order_id');cid=getattr(trade,label+'_uncertain_client_order_id');expected=getattr(trade,'qty_'+label)
                    if not (oid or cid):continue
                    order=client.get_order(trade.symbol,oid) if oid else client.get_order_by_client_id(trade.symbol,cid)
                    if not isinstance(order,dict) or _extract_fill_qty(order)<=0:continue
                    order=client.enrich_order_fills(trade.symbol,order)
                    with self._position_action_lock:
                        if trade not in self.open_trades.values() and trade not in self.trade_history:continue
                        before=trade.pnl_usdt
                        self._record_position_fill(trade,order,level,float(expected))
                        if before!=trade.pnl_usdt:result['orders_updated']+=1
                if trade.status!='OPEN' and self._remaining(trade)<=1e-10:
                    trade.execution_accounting_verified=trade.entry_commission_verified and not trade.commission_estimated
                    trade.pnl_accounting_status='VERIFIED' if trade.market_type=='SPOT' and trade.execution_accounting_verified else 'ESTIMATED'
                    trade.result_class='WIN' if trade.pnl_usdt>0 else 'LOSS' if trade.pnl_usdt<0 else 'FLAT'
                    trade.is_win,trade.is_loss,trade.is_flat=(trade.result_class==x for x in ('WIN','LOSS','FLAT'))
                    self._save_trades()
            except Exception as exc:result['errors'].append(trade.symbol+': '+str(exc)[:200])
        return result

    def evict_weakest_for_priority(self, priority_signal) -> bool:
        if not ALLOW_EVICTION:
            logger.info('[EVICTION] Política de desalojo desactivada por ALLOW_EVICTION=False')
            return False
        if not self.enabled:
            return False
        from trading_engine import SignalStrength
        is_destacada = getattr(priority_signal, 'strength', None) == SignalStrength.DESTACADA
        score = getattr(priority_signal, 'combined_score', 0.0)
        is_high_prio = is_destacada or score >= 80.0
        MIN_HOLD_BEFORE_EVICTION = 0 if is_high_prio else 5 * 60
        EVICTION_COOLDOWN = 5 * 60 if is_high_prio else 10 * 60
        with self._lock:
            if self._eviction_in_progress:
                return False
            elapsed_since_last = time.time() - self._last_eviction_time
            if elapsed_since_last < EVICTION_COOLDOWN:
                return False
            managed_trades = [t for t in self.open_trades.values() if not self._is_external_trade(t)]
            open_count = len(managed_trades)
            if open_count < self.max_concurrent:
                return False
            for t in managed_trades:
                if t.symbol == priority_signal.symbol and t.market_type == priority_signal.market_type:
                    return False
            now_utc = datetime.now(timezone.utc)
            MAX_HOLD_FALLBACK = 20 * 60

            def _trade_age_secs(t) -> float:
                try:
                    dt = datetime.fromisoformat(t.opened_at.replace('Z', '+00:00'))
                    return (now_utc - dt).total_seconds()
                except Exception:
                    return MAX_HOLD_FALLBACK
            candidates = []
            for t in managed_trades:
                if t.symbol == priority_signal.symbol or t.tp1_hit:
                    continue
                age = _trade_age_secs(t)
                if age >= MIN_HOLD_BEFORE_EVICTION:
                    candidates.append(t)
            if not candidates:
                return False
            self._eviction_in_progress = True
        weakest = None
        try:
            eligible = [t for t in candidates if float(priority_signal.combined_score) >= float(t.entry_combined_score) + MIN_EVICTION_SCORE_IMPROVEMENT]
            if not eligible:
                logger.info('[EVICTION] %s score=%.1f no supera en %.1f puntos el score de ninguna posición desalojable', priority_signal.symbol, float(priority_signal.combined_score), MIN_EVICTION_SCORE_IMPROVEMENT)
                return False
            losing_cands = sorted([t for t in eligible if t.pnl_usdt <= 0], key=lambda t: (t.pnl_usdt, t.entry_combined_score))
            profitable_cands = sorted([t for t in eligible if t.pnl_usdt > 0], key=lambda t: (t.pnl_usdt, t.entry_combined_score))
            ordered = losing_cands + profitable_cands
            weakest = ordered[0]
            client = self._client(weakest.market_type)
            if not client:
                return False
            price = client.get_price(weakest.symbol) or weakest.entry_price
            closed = self._close_trade(weakest, price, 'CLOSED_EVICTION', client)
            if not closed:
                return False
            with self._lock:
                self._last_eviction_time = time.time()
            return True
        except Exception as e:
            logger.error(f'Error cerrando trade por evicción: {e}')
            return False
        finally:
            with self._lock:
                self._eviction_in_progress = False

    def reconcile_with_binance(self) -> Dict:
        with self._exchange_sync_lock:
            return self._reconcile_with_binance_impl()

    def _reconcile_with_binance_impl(self):
        result={'removed':0,'imported':0,'checked':0,'errors':[],'orders_synced':0,'unmanaged':[]}
        with self._lock:trades=list(self.open_trades.values())
        client=self.futures_client
        if client and client.api_key and client.api_secret:
            positions=client.get_open_positions()
            if positions is None:result['errors'].append('positionRisk no verificable')
            else:
                live={(p['symbol'],'BUY' if float(p['positionAmt'])>0 else 'SELL'):abs(float(p['positionAmt'])) for p in positions if float(p['positionAmt'])!=0}
                owned={(t.symbol,t.side) for t in trades if t.market_type=='FUTURES'}
                result['unmanaged']=[{'symbol':s,'side':side,'quantity':q,'market':'FUTURES'} for (s,side),q in live.items() if (s,side) not in owned]
                for trade in trades:
                    if trade.market_type!='FUTURES':continue
                    result['checked']+=1
                    if live.get((trade.symbol,trade.side),0)<=1e-10:
                        price=float(client.get_price(trade.symbol) or trade.entry_price)
                        if self._close_trade(trade,price,'CLOSED_RECONCILED',client,exchange_position_confirmed_closed=True):result['removed']+=1
                    elif abs(live[trade.symbol,trade.side]-self._remaining(trade))>max(1e-10,trade.quantity*1e-8):
                        self.enabled=False
                        result['errors'].append(trade.symbol+': cantidad nativa difiere de cantidad gestionada; revisar operativa concurrente')
        client=self.spot_client
        if client and client.api_key and client.api_secret:
            account=client.get_account()
            if not isinstance(account,dict):result['errors'].append('SPOT account no verificable')
            else:
                assets={b['asset']:float(b.get('free',0))+float(b.get('locked',0)) for b in account.get('balances',[])}
                for trade in trades:
                    if trade.market_type!='SPOT':continue
                    result['checked']+=1;remaining=self._remaining(trade);held=assets.get(trade.symbol[:-4],0)
                    if held+1e-10>=remaining:continue
                    native=client.get_order(trade.symbol,trade.sl_order_id) if trade.sl_order_id else None
                    from auto_trader import _extract_fill_qty
                    price=float(client.get_price(trade.symbol) or trade.entry_price)
                    if isinstance(native,dict) and _extract_fill_qty(native)>0:
                        if self._close_trade(trade,price,'CLOSED_RECONCILED',client):result['removed']+=1
                    elif held<=1e-10:
                        if self._retire_trade(trade,price,'CLOSED_RECONCILED',client,unknown=True):result['removed']+=1
                    else:
                        self.enabled=False;self.accounting_uncertain=True
                        result['errors'].append(trade.symbol+': inventario reducido externamente; requiere fills/conciliación manual')
        return result

    def enforce_position_limits(self):
        return {'closed_unmanaged': 0, 'closed_excess': 0, 'errors': [], 'policy': 'No liquidar posiciones ajenas. Exceso bloquea nuevas entradas; importar/reconciliar con autorización.'}

    def get_binance_account_balances(self) -> Dict:
        out = {'spot': None, 'futures': None, 'has_api': False}
        try:
            if self.spot_client and self.spot_client.api_key:
                out['has_api'] = True
                out['spot'] = self.spot_client.get_balance('USDT')
        except Exception:
            pass
        try:
            if self.futures_client and self.futures_client.api_key:
                out['has_api'] = True
                out['futures'] = self.futures_client.get_balance('USDT')
        except Exception:
            pass
        return out

"""Pipeline de entrada y reconciliación de pendientes de AutoTrader.

No modifica el presupuesto global, no reenvía una mutación incierta, registra
exposición REALMENTE llenada y reserva capacidad ANTES del envío. El mismo
preflight se utiliza en el fallback MARKET explícito, nunca a ciegas.
"""
from __future__ import annotations
from datetime import datetime, timezone
from decimal import Decimal
import json
import math
import os
import re
import threading
import time
import uuid
from types import SimpleNamespace
from persistence import atomic_json_write
from signal_integrity import validate_mtf_direction
from trading_engine import SignalDirection, SignalStrength
from adaptive_learner import get_learner
from execution.stop_controller import StopController, order_status, ACTIVE, never_accepted
TERMINAL = {'FILLED', 'CANCELED', 'CANCELLED', 'EXPIRED', 'EXPIRED_IN_MATCH', 'REJECTED'}
UNCONFIRMED = {'SENDING', 'UNCERTAIN', 'CANCEL_UNCERTAIN', 'PARTIAL_UNCERTAIN'}

def _normalize(signal):
    if isinstance(signal, dict):
        data = dict(signal)
    elif hasattr(signal, 'to_dict'):
        data = dict(signal.to_dict())
    else:
        data = dict(vars(signal))
    symbol = str(data.get('symbol', '')).strip().upper()
    if not re.fullmatch('[A-Z0-9]{2,24}USDT', symbol):
        raise ValueError('Símbolo USDT inválido')
    side = str(getattr(data.get('direction'), 'value', data.get('direction', ''))).upper()
    if side not in {'BUY', 'SELL'}:
        raise ValueError('Dirección ausente/inválida (no se supone BUY)')
    market = str(data.get('market_type', '')).upper()
    if market not in {'FUTURES', 'SPOT'}:
        raise ValueError('Mercado inválido')
    data.update(symbol=symbol, direction=SignalDirection(side), market_type=market)
    strength = str(getattr(data.get('strength'), 'value', data.get('strength', ''))).upper()
    data['strength'] = SignalStrength(strength)
    for key in ('entry_price', 'stop_loss', 'tp1', 'tp2', 'take_profit', 'risk_reward', 'combined_score', 'neural_confidence', 'technical_confidence', 'volume_ratio', 'sniper_limit_price', 'tf_5m_score', 'tf_15m_score', 'tf_1h_score'):
        value = float(data.get(key, 0) or 0)
        if not math.isfinite(value):
            raise ValueError(f'{key} no finito')
        data[key] = value
    if any((data[k] <= 0 for k in ('entry_price', 'stop_loss', 'tp1', 'tp2', 'take_profit'))):
        raise ValueError('Niveles de señal incompletos/no positivos')
    entry, sl, tp1, tp2, tp3 = (data[k] for k in ('entry_price', 'stop_loss', 'tp1', 'tp2', 'take_profit'))
    if not (side == 'BUY' and sl < entry < tp1 <= tp2 <= tp3 or (side == 'SELL' and tp3 <= tp2 <= tp1 < entry < sl)):
        raise ValueError('SL/TP invertidos o fuera de orden')
    for key in ('analysis_mode', 'source_interval', 'signal_id', 'model_id', 'bar_open_time', 'bar_close_time', 'tf_15m_closed_at', 'tf_1h_closed_at', 'tf_5m_bias', 'tf_15m_bias', 'tf_1h_bias', 'neural_bias'):
        data[key] = str(data.get(key, '') or '')
    data['execution_mode'] = str(data.get('execution_mode', 'SCALPER')).upper()
    if data['execution_mode'] not in {'SCALPER', 'SNIPER'}:
        raise ValueError('Modo de entrada inválido')
    data['mtf_validated'] = data.get('mtf_validated') is True
    data['conditions'] = list(data.get('conditions') or [])
    return SimpleNamespace(**data)

def _signal_json(signal):
    data = dict(vars(signal)) if not isinstance(signal, dict) else dict(signal)
    for key in ('direction', 'strength'):
        data[key] = getattr(data.get(key), 'value', data.get(key))
    if isinstance(data.get('timestamp'), datetime):
        data['timestamp'] = data['timestamp'].isoformat()
    return data

def _parse_time(value):
    if isinstance(value, datetime):
        dt = value
    else:
        dt = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)

def _definite_rejection(client):
    error = getattr(client, 'last_error', {}) or {}
    if error.get('result_unknown') or error.get('code') in {-1006, -1007}:
        return False
    if error.get('kind') in {'live_trading_disabled', 'credentials_required', 'symbol_filters_unknown', 'quantity_below_minimum', 'invalid_side', 'position_mode_unknown', 'rate_limit_pause'}:
        return True
    return error.get('kind') == 'binance_http' and 400 <= int(error.get('status') or 0) < 500

class EntryPipelineMixin:

    def _status(self, symbol, status, reason, market=''):
        try:
            self._set_execution_status(symbol, status, reason, market)
        except AttributeError:
            pass

    def _get_learner(self):
        return get_learner(self.trading_mode, getattr(self, 'execution_backend', 'EXCHANGE'))

    def _get_tracker(self):
        from signal_tracker import get_tracker
        return get_tracker(self.trading_mode, getattr(self, 'execution_backend', 'EXCHANGE'))

    def _get_risk_manager(self):
        from risk_manager import get_risk_manager
        return get_risk_manager(self.trading_mode, getattr(self, 'execution_backend', 'EXCHANGE'))

    def _save_pending(self):
        path = getattr(self, '_pending_file', None)
        if path is None:
            return
        with self._lock:
            entries = {}
            for key, value in self._pending_snipers.items():
                row = dict(value)
                if row.get('signal') is not None:
                    row['signal'] = _signal_json(row['signal'])
                entries[str(key)] = row
            atomic_json_write(path, {'version': 2, 'backend': getattr(self, 'execution_backend', 'EXCHANGE'), 'entries': entries, 'updated': datetime.now(timezone.utc).isoformat()})

    def _load_pending(self):
        path = getattr(self, '_pending_file', '')
        if not path or not os.path.exists(path):
            return
        try:
            with open(path, encoding='utf-8') as stream:
                data = json.load(stream)
            if data.get('version') != 2:
                raise ValueError('Journal de entradas incompatible')
            for key, row in data.get('entries', {}).items():
                if row.get('signal'):
                    row['signal'] = _normalize(row['signal'])
                if row.get('state') == 'SENDING':
                    row['state'] = 'UNCERTAIN'
                self._pending_snipers[str(key)] = row
        except Exception as exc:
            self._storage_error = f'Pendientes no verificables: {exc}'
            self.enabled = False

    def _signal_preflight(self, signal, client):
        side = signal.direction.value
        if signal.market_type == 'SPOT' and side != 'BUY':
            return (False, 'SPOT no abre cortos; SELL solo es cierre de una posición existente')
        if signal.strength == SignalStrength.WEAK:
            return (False, 'Señal WEAK no ejecutable')
        if not signal.mtf_validated or signal.source_interval != '5m':
            return (False, 'Señal sin validación causal 5m/15m/1h')
        snapshots = {tf: {'ok': True, 'bias': getattr(signal, f'tf_{tf}_bias'), 'score': getattr(signal, f'tf_{tf}_score', 0)} for tf in ('5m', '15m', '1h')}
        ok, reason = validate_mtf_direction(side, snapshots, require_all=False)
        if not ok:
            return (False, 'MTF: ' + reason)
        now = datetime.now(timezone.utc)
        try:
            bar = _parse_time(signal.bar_close_time)
            opened = _parse_time(signal.bar_open_time)
            age = (now - bar).total_seconds()
            if not -2 <= age <= float(getattr(self, 'max_signal_age_sec', 600)) or abs((bar - opened).total_seconds() - 300) > 0.01:
                return (False, 'Señal caducada/futura o vela 5m inválida')
            if getattr(signal, 'timestamp', None):
                created = _parse_time(signal.timestamp)
                if not -2 <= (now - created).total_seconds() <= float(getattr(self, 'max_signal_age_sec', 600)):
                    return (False, 'Timestamp de señal caducado/futuro')
            for field, seconds in (('tf_15m_closed_at', 900), ('tf_1h_closed_at', 3600)):
                stamp = _parse_time(getattr(signal, field))
                if not 0 <= (bar - stamp).total_seconds() <= seconds * 2:
                    return (False, 'HTF no cerrado/obsoleto: ' + field)
        except (ValueError, TypeError, AttributeError):
            return (False, 'Metadatos temporales ausentes/inválidos')
        if signal.analysis_mode=='TECHNICAL':
            source=getattr(self,'_engine_ref',None)
            if not (self.allow_technical_signals and source is not None and source.ALLOW_TECHNICAL and signal.model_id==source.strategy_id):
                return False,'Estrategia técnica de origen no verificable/no habilitada'
            if signal.neural_confidence!=0 or signal.neural_bias not in {'','NEUTRAL','UNKNOWN'}:
                return False,'Análisis técnico no puede fingir confirmación neural'
        elif signal.analysis_mode == 'NEURAL':
            source = getattr(self, '_engine_ref', None)
            if source is None or not source.neural.ready or (not source.neural.entry_eligible) or (source.neural.model_id != signal.model_id):
                return (False, 'Modelo de origen no verificable/no elegible o ID no coincide')
            expected = {'BUY': 'BULLISH', 'SELL': 'BEARISH'}[side]
            if signal.neural_bias.upper() not in {expected, side} or signal.neural_confidence < 55:
                return (False, 'Alineación/confianza neuronal insuficiente')
        else:
            return (False, 'Modo de análisis no declarado')
        tier = self.classify_pair_tier(signal.symbol, signal.entry_price)
        quality = getattr(self, '_quality_config', {})
        floor = max(97 if tier == 'microcap' else 85 if tier == 'altcoin' else 80, float(quality.get('engine_altcoin_min_combined_score' if tier != 'blue_chip' else 'engine_min_combined_score', 80)))
        tech_floor = float(quality.get('engine_altcoin_min_technical_score' if tier != 'blue_chip' else 'engine_min_technical_score', 65))
        if signal.technical_confidence < tech_floor:
            return (False, 'Confianza técnica inferior a configuración vigente')
        if signal.analysis_mode == 'NEURAL':
            neural_floor = float(quality.get('engine_altcoin_min_neural_confidence' if tier != 'blue_chip' else 'engine_min_neural_confidence', 55))
            if signal.neural_confidence < neural_floor:
                return (False, 'Confianza neural inferior a configuración vigente')
        if signal.combined_score < floor or not 0 <= signal.combined_score <= 100:
            return (False, f'Score de entrada {signal.combined_score:.1f} < {floor} ({tier})')
        if self.sell_filter_enabled and side == 'SELL' and (signal.combined_score < self.sell_min_score):
            return (False, f'Filtro SELL: {signal.combined_score:.1f} < {self.sell_min_score}')
        if not self._is_direction_allowed(side):
            return (False, 'Dirección bloqueada por régimen de mercado')
        self._expire_drawdown_pause_if_due()
        if time.time() < max(self._loss_lock_until, self._daily_pause_until):
            return (False, 'Pausa por pérdidas/drawdown activa')
        if getattr(self, '_recovery_active', False):
            if signal.combined_score < self._recovery_entry_score_floor:
                return (False, 'Score inferior al piso de recuperación defensiva')
            if self._recovery_force_bluechip and tier != 'blue_chip':
                return (False, 'Recuperación restringida a blue chips')
        recent = [t for t in self.trade_history if t.symbol == signal.symbol and t.market_type == signal.market_type and t.is_loss and t.closed_at and (t.pnl_accounting_status not in {'UNKNOWN', 'LEGACY_UNVERIFIED'})]
        losses = [_parse_time(t.closed_at).timestamp() for t in recent]
        if losses and time.time() - max(losses) < self.loss_cooldown_minutes * 60:
            return (False, 'Cooldown después de pérdida del símbolo')
        if sum((time.time() - stamp < self.symbol_loss_window_minutes * 60 for stamp in losses)) >= self.max_symbol_losses:
            return (False, 'Límite de pérdidas del símbolo en ventana temporal')
        if self._get_learner().is_blacklisted(signal.symbol, signal.market_type):
            return (False, 'Blacklist adaptativa activa')
        return (True, 'Señal íntegra, fresca y autorizada')

    def _risk_portfolio(self, client):
        with self._lock:
            rows = []
            for trade in self.open_trades.values():
                qty = max(0, trade.quantity - trade.qty_tp1_executed - trade.qty_tp2_executed - getattr(trade, 'qty_final_executed', 0))
                leverage = trade.leverage if trade.market_type == 'FUTURES' else 1
                margin = qty * trade.entry_price / leverage
                rows.append({'symbol': trade.symbol, 'side': trade.side, 'usdt_amount': margin, 'leverage': leverage})
            for row in self._pending_snipers.values():
                if not row.get('registered_trade_id'):
                    rows.append({'symbol': row['symbol'], 'side': row['side'], 'usdt_amount': float(row.get('usdt_amount', 0)), 'leverage': int(row.get('leverage', 1))})
        equity = float(self.account_balance)
        account = client.get_account()
        if not isinstance(account, dict):
            raise ValueError('Equity remoto no verificable')
        if client.market_type=='FUTURES' and account.get('multiAssetsMargin'):raise ValueError('Usar Futures USD-M Single-Asset/ISOLATED; Multi-Assets no está soportado')
        if account.get('canTrade') is not True:raise ValueError('Cuenta Binance no confirma canTrade/permisos de trading')
        if client.market_type == 'FUTURES':
            equity = float(account.get('totalMarginBalance', account.get('totalWalletBalance', 0)))
            remote = client.get_open_positions()
            if remote is None:
                raise ValueError('Exposición remota no verificable')
            known = {(x['symbol'], x['side']) for x in rows}
            for position in remote:
                amount = float(position.get('positionAmt', 0))
                side = 'BUY' if amount > 0 else 'SELL'
                if amount and (position['symbol'], side) not in known:
                    raise ValueError('Exposición remota no gestionada: ' + position['symbol'] + '; importa/reconcilia antes de entrar')
        else:
            free = client.get_balance('USDT')
            if free is None:
                raise ValueError('Saldo SPOT remoto no verificable')
            equity = float(free) + sum((x['usdt_amount'] for x in rows))
        orders=client.get_open_orders()
        if not isinstance(orders,list):raise ValueError('openOrders nativo no verificable')
        known_ids={str(t.order_id) for t in self.open_trades.values() if t.market_type==client.market_type}
        known_ids|={str(r.get('order_id')) for r in self._pending_snipers.values() if r['mtype']==client.market_type}
        known_cids={str(r.get('client_order_id')) for r in self._pending_snipers.values() if r['mtype']==client.market_type}
        known_ids|={str(t.sl_order_id) for t in self.open_trades.values() if t.market_type==client.market_type}
        if any(str(o.get('orderId')) not in known_ids and str(o.get('clientOrderId')) not in known_cids for o in orders):
            raise ValueError('Hay órdenes nativas no gestionadas; no cancelar ni aumentar exposición automáticamente')
        if client.market_type=='FUTURES':
            algos=client.get_open_algo_orders()
            if not isinstance(algos,list):raise ValueError('openAlgoOrders no verificable')
            owned=set()
            for t in self.open_trades.values():
                if t.market_type=='FUTURES':owned|={str(x) for x in self._stop_controller.ids_for(t)}
            if any(str(o.get('algoId')) not in owned for o in algos):raise ValueError('Hay órdenes Algo ajenas/no reconciliadas')
        return {'equity': equity, 'open_margin': sum((x['usdt_amount'] for x in rows)), 'open_notional': sum((x['usdt_amount'] * x['leverage'] for x in rows)), 'open_trades': rows}

    def execute_signal(self, signal):
        lock = self.__dict__.setdefault('_entry_execution_lock', threading.RLock())
        if not lock.acquire(timeout=5):
            self._status(getattr(signal, 'symbol', ''), 'BUSY', 'Otra entrada está en validación/envío')
            return None
        try:
            normalized = _normalize(signal)
            return self._execute_signal_impl(normalized)
        except Exception as exc:
            self._status(getattr(signal, 'symbol', ''), 'BLOCKED', f'Preflight/ejecución: {type(exc).__name__}: {exc}', getattr(signal, 'market_type', ''))
            return None
        finally:
            lock.release()

    def _execute_signal_impl(self, signal):
        from auto_trader import _extract_fill_qty
        symbol, side, market = (signal.symbol, signal.direction.value, signal.market_type)
        client = self._client(market)
        signal_mode = str(getattr(signal, 'trading_mode', self.trading_mode)).upper()
        if signal_mode != self.trading_mode or client is None or client.trading_mode != self.trading_mode:
            self._status(symbol, 'BLOCKED', 'Modo de señal/cliente no coincide con la cuenta activa', market)
            return None
        if getattr(self, 'accounting_uncertain', False):
            self._status(symbol, 'BLOCKED', 'Contabilidad UNKNOWN: reconciliación manual necesaria', market)
            return None
        if any((row.get('state') in UNCONFIRMED for row in self._pending_snipers.values())):
            self._status(symbol, 'BLOCKED', 'Entrada anterior incierta; no agregar riesgo', market)
            return None
        if any((t.close_state in {'IN_PROGRESS', 'UNCERTAIN'} or t.tp1_close_state in {'IN_PROGRESS', 'UNCERTAIN'} or t.tp2_close_state in {'IN_PROGRESS', 'UNCERTAIN'} for t in self.open_trades.values())):
            self._status(symbol, 'BLOCKED', 'Exposición en cierre incierto; no agregar riesgo', market)
            return None
        if self._stop_controller.has_uncertain(symbol, market):
            self._status(symbol, 'BLOCKED', 'Protección huérfana de cierre anterior pendiente de cancelar/verificar', market)
            return None
        if getattr(self, '_storage_error', ''):
            self._status(symbol, 'BLOCKED', self._storage_error, market)
            return None
        if self.trading_mode == 'REAL':
            manager = getattr(self, '_license_mgr', None)
            try:
                if manager is None or not callable(getattr(manager, 'can_real_trading', None)):
                    raise RuntimeError('gestor de licencia ausente')
                if not manager.can_real_trading():
                    self._status(symbol, 'BLOCKED', 'Licencia no habilita operaciones REAL', market)
                    return None
            except Exception as exc:
                self._status(symbol, 'BLOCKED', f'Licencia REAL no verificable; entrada bloqueada ({type(exc).__name__})', market)
                return None
        if self.trading_mode == 'REAL' and os.getenv('BINANCE_REAL_TRADING_ENABLED', '').lower() not in {'1', 'true', 'yes', 'on'}:
            self._status(symbol, 'BLOCKED', 'REAL requiere autorización local explícita BINANCE_REAL_TRADING_ENABLED=1', market)
            return None
        allowed, reason = self._can_open(symbol, market)
        if not allowed:
            return None
        ok, reason = self._signal_preflight(signal, client)
        if not ok:
            self._status(symbol, 'BLOCKED', reason, market)
            return None
        price = float(client.get_price(symbol) or 0)
        if not math.isfinite(price) or price <= 0:
            self._status(symbol, 'BLOCKED', 'Precio vivo del mercado no verificable', market)
            return None
        drift = abs(price / signal.entry_price - 1) * 100
        if drift > float(getattr(self, 'max_entry_drift_pct', 0.25)):
            self._status(symbol, 'BLOCKED', f'Precio se alejó {drift:.3f}% de la señal; reanalizar', market)
            return None
        tier = self.classify_pair_tier(symbol, price)
        leverage = min(int(self.leverage), self.max_leverage_for_pair(symbol, price)) if market == 'FUTURES' else 1
        if self._recovery_active:
            leverage = min(leverage, self._recovery_max_leverage_cap)
        multiplier = min(1.0, max(0.1, float(self._get_position_size_multiplier())))
        if tier != 'blue_chip':
            multiplier *= float(getattr(self, 'altcoin_size_multiplier', 0.5))
        if self._recovery_active:
            multiplier *= 0.7 if self._consecutive_losses >= 3 else 0.85 if self._consecutive_losses >= 2 else 1
        rm = self._get_risk_manager()
        multiplier *= min(1.0, max(0.1, float(rm.size_multiplier(symbol, market, signal.risk_reward))))
        budget = float(self.usdt_per_trade) * multiplier
        gate_ok, gate = self._entry_profit_gate(signal, price, leverage)
        if not gate_ok:
            self._status(symbol, 'BLOCKED', str(gate), market)
            return None
        stressed = price * (1 + self.default_slippage_pct / 100 if side == 'BUY' else 1 - self.default_slippage_pct / 100)
        if signal.execution_mode == 'SNIPER' and signal.sniper_limit_price > 0:
            stressed = signal.sniper_limit_price
        risk = abs(stressed - signal.stop_loss)
        reward = signal.tp1 - stressed if side == 'BUY' else stressed - signal.tp1
        min_rr = float(getattr(self, 'min_entry_rr', 1.2))
        if risk <= 0 or reward <= 0 or reward / risk + 1e-09 < min_rr:
            self._status(symbol, 'BLOCKED', f'R/R TP1 bajo precio esperado {(reward / risk if risk else 0):.3f} < {min_rr}', market)
            return None
        qty = self._calculate_qty(client, symbol, stressed, market, leverage=leverage, budget=budget)
        if qty <= 0:
            self._status(symbol, 'BLOCKED', 'Presupuesto/lote insuficiente para minQty/minNotional (no se aumenta inversión a escondidas)', market)
            return None
        amount = qty * stressed / leverage
        available = client.get_balance('USDT')
        fee_buffer = qty * stressed * self._fee_rate_for(market)
        if available is None or not math.isfinite(float(available)) or float(available) < amount + fee_buffer:
            self._status(symbol, 'BLOCKED', 'Saldo disponible insuficiente/desconocido incluyendo comisión', market)
            return None
        risk_signal = {'symbol': symbol, 'direction': side, 'market_type': market, 'entry_price': stressed, 'stop_loss': signal.stop_loss, 'leverage': leverage, 'usdt_amount': amount, 'risk_reward': reward / risk, 'slippage_pct': self.default_slippage_pct}
        decision = rm.evaluate_entry(risk_signal, self._risk_portfolio(client))
        if not decision.allowed:
            self._status(symbol, 'BLOCKED', 'RiskManager: ' + '; '.join(decision.reasons), market)
            return None
        agent_approved, agent_reason = (False, 'No requerido por configuración')
        if self.require_openai_entry_approval:
            from strategy.llm_client import confirm_scanner_signal
            approved, agent_reason = confirm_scanner_signal(symbol=symbol, direction=side, combined_score=signal.combined_score, neural_bias=signal.neural_bias, neural_conf=signal.neural_confidence, conditions=signal.conditions, win_rate=-1, consecutive_losses=self._consecutive_losses, recent_trades=[], timeout=self.openai_entry_timeout_sec, fail_open=bool(self.openai_fail_open_demo and self.trading_mode == 'DEMO'), require_remote=True, trading_mode=self.trading_mode)
            if not approved:
                self._status(symbol, 'BLOCKED', 'AgentIA: ' + agent_reason, market)
                return None
            agent_approved = not agent_reason.startswith(('heuristic', 'demo_fail_open', 'analysis_without_remote_approval'))
        ok, reason = self._signal_preflight(signal, client)
        if not ok:
            self._status(symbol, 'BLOCKED', reason, market)
            return None
        if market == 'FUTURES':
            margin = client.set_margin_type(symbol, 'ISOLATED')
            if margin is None and (getattr(client, 'last_error', {}) or {}).get('code') != -4046:
                self._status(symbol, 'BLOCKED', 'No se pudo confirmar margen ISOLATED', market)
                return None
            applied = client.set_leverage(symbol, leverage)
            if not isinstance(applied, dict) or int(applied.get('leverage', 0)) != leverage:
                self._status(symbol, 'BLOCKED', 'Apalancamiento solicitado no confirmado; no se registra uno ficticio', market)
                return None
        limit = signal.execution_mode == 'SNIPER' and signal.sniper_limit_price > 0
        cid = 'cbs_ent_' + uuid.uuid4().hex[:24]
        intent = {'symbol': symbol, 'side': side, 'mtype': market, 'qty': qty, 'sl': signal.stop_loss, 'tp': signal.take_profit, 'tp1': signal.tp1, 'tp2': signal.tp2, 'leverage': leverage, 'usdt_amount': amount, 'placed_at': time.time(), 'state': 'SENDING', 'order_id': None, 'client_order_id': cid, 'order_type': 'LIMIT' if limit else 'MARKET', 'signal': signal, 'sniper_limit_px': signal.sniper_limit_price, 'gate': gate, 'agent_approved': agent_approved, 'agent_reason': agent_reason, 'is_external': False}
        with self._lock:
            self._pending_snipers[cid] = intent
        self._save_pending()
        try:
            response = client.place_limit_order(symbol, side, qty, signal.sniper_limit_price, client_order_id=cid) if limit else client.place_market_order(symbol, side, quantity=qty, client_order_id=cid)
        except Exception:
            response = None
        if not isinstance(response, dict) or not response.get('orderId'):
            if _definite_rejection(client):
                with self._lock:
                    self._pending_snipers.pop(cid, None)
                self._save_pending()
                self._status(symbol, 'BLOCKED', 'Orden rechazada de forma explícita: ' + str(getattr(client, 'last_error', {})), market)
            else:
                intent['state'] = 'UNCERTAIN'
                self._save_pending()
                self._status(symbol, 'PENDING_UNCERTAIN', 'Resultado de entrada desconocido; solo consulta por clientOrderId, NO reenvío', market)
            return None
        intent.update(order_id=response['orderId'], state=str(response.get('status', 'UNKNOWN')).upper(), snapshot=response)
        self._save_pending()
        qty_filled = _extract_fill_qty(response)
        if qty_filled > 0 and intent['state'] == 'FILLED':
            return self._finish_entry(cid, intent, response, client)
        if intent['state'] in TERMINAL and qty_filled <= 0:
            with self._lock:
                self._pending_snipers.pop(cid, None)
            self._save_pending()
            self._status(symbol, 'BLOCKED', 'Entrada terminal sin fill: ' + intent['state'], market)
            return None
        self._status(symbol, 'PENDING_LIMIT' if limit else 'PENDING_UNCERTAIN', 'Orden aceptada, fill aún no confirmado', market)
        return None

    def _finish_entry(self, key, info, response, client):
        from auto_trader import _extract_fill, _extract_fill_qty
        signal=info.get('signal')
        inventory=None
        if info['mtype']=='SPOT':
            response=client.enrich_order_fills(info['symbol'],response)
            try:inventory=self._spot_entry_inventory(client,info['symbol'],response)
            except (ValueError,TypeError,KeyError,ArithmeticError):inventory=None
            if inventory is None:
                info['state']='PARTIAL_UNCERTAIN';self.enabled=False;self._save_pending()
                self._status(info['symbol'],'PENDING_INVENTORY','Fill SPOT sin inventario/fee BASE verificable; conservar CID y consultar trades, no fabricar cantidad',info['mtype'])
                return None
        qty = _extract_fill_qty(response)
        price, commission = _extract_fill(response, 0)
        if not math.isfinite(price) or price <= 0 or qty <= 0 or (not math.isfinite(qty)):
            info['state'] = 'PARTIAL_UNCERTAIN'
            self._save_pending()
            self._status(info['symbol'], 'PENDING_UNCERTAIN', 'Fill sin precio/cantidad verificables; se conserva reserva', info['mtype'])
            return None
        if any((t.id == info.get('registered_trade_id') or (str(t.order_id) == str(response.get('orderId')) and t.symbol == info['symbol'] and (t.market_type == info['mtype'])) for t in self.trade_history)):
            self._pending_snipers.pop(key, None)
            self._save_pending()
            return None
        trade = self.open_trades.get(info.get('registered_trade_id', ''))
        if trade is None:
            trade = next((t for t in self.open_trades.values() if t.symbol == info['symbol'] and t.market_type == info['mtype'] and (str(t.order_id) == str(response.get('orderId')))), None)
        execution_price=price
        if inventory is not None:qty,price,commission=inventory['quantity'],inventory['price'],inventory['commission']
        leverage = int(info.get('leverage', 1))
        sl = float(info['sl'])
        tp1, tp2, tp3 = (float(info.get(k, 0)) for k in ('tp1', 'tp2', 'tp'))
        mode = getattr(signal, 'execution_mode', 'SNIPER') if signal else 'SNIPER'
        q1, q2, q3 = self._split_qty(qty, (client.get_lot_size(info['symbol']) or {}).get('stepSize', '.001'))
        if trade is None:
            trade = self._register_trade(info['symbol'], info['side'], info['mtype'], price, qty, sl, tp3, response.get('orderId'), None, None, leverage, tp1=tp1, tp2=tp2, tp3=tp3, qty_tp1=q1, qty_tp2=q2, qty_tp3=q3, execution_mode=mode, entry_combined_score=float(getattr(signal, 'combined_score', 0)), entry_neural_confidence=float(getattr(signal, 'neural_confidence', 0)), entry_technical_confidence=float(getattr(signal, 'technical_confidence', 0)), neural_bias=str(getattr(signal, 'neural_bias', 'NEUTRAL')), projected_net_pnl_pct=float(info.get('gate', {}).get('projected_net_pnl_pct', 0)), agent_approved=bool(info.get('agent_approved', False)), agent_reason=info.get('agent_reason', ''))
        if trade is None:
            raise RuntimeError('No se pudo registrar exposición llenada; mantener intent, no borrar ni reenviar')
        info['registered_trade_id'] = trade.id
        self._save_pending()
        trade.entry_signal_id = str(getattr(signal, 'signal_id', ''))
        trade.analysis_mode = str(getattr(signal, 'analysis_mode', 'NEURAL'))
        trade.execution_backend = getattr(self, 'execution_backend', 'EXCHANGE')
        trade.entry_order_snapshot = response
        trade.entry_execution_price=execution_price
        trade.entry_gross_quantity=_extract_fill_qty(response)
        if inventory is not None:
            trade.entry_base_commission=inventory['base_commission'];trade.inventory_dust_quantity=inventory['dust_quantity'];trade.inventory_dust_cost_usdt=inventory['dust_cost']
            trade.inventory_source='BINANCE_FILLS_NET_BASE';trade.pnl_basis='SPOT_TRADABLE_NET_BASE_EXCLUDES_HELD_DUST'
        close_side = 'SELL' if trade.side == 'BUY' else 'BUY'
        protected = False
        if info.get('partial_protection_key'):
            self._stop_controller.adopt(info['partial_protection_key'], trade)
        if trade.side == 'BUY' and sl < price or (trade.side == 'SELL' and sl > price):
            existing = StopController.query(client, trade.market_type, trade.symbol, trade.sl_order_id)
            expected_stop = float(getattr(trade, 'exchange_stop_price', 0) or sl)
            protected = bool(trade.sl_order_id and self._stop_controller.active_for(client, trade, existing, expected_stop, qty))
            if trade.market_type == 'SPOT' and protected and (float(existing.get('origQty', existing.get('quantity', 0))) + 1e-10 < qty):
                protected = False
            if not protected:
                protected, why = self._stop_controller.replace(client, trade, sl, qty)
        with self._lock:
            self._pending_snipers.pop(key, None)
        self._save_pending()
        self._save_trades()
        if not protected:
            self._reconcile_entry_fee(trade,response,commission)
            self.enabled = False
            trade.protection_state = 'UNPROTECTED_OR_UNKNOWN'
            self._status(trade.symbol, 'OPEN_UNPROTECTED', 'Exposición llenada y registrada; SL no confirmado, cierre de emergencia reduce-only', trade.market_type)
            self._close_trade(trade, price, 'CLOSED_PROTECTION_FAILURE', client)
            return None
        trade.protection_state='NATIVE_VERIFIED'
        if trade.market_type=='FUTURES':
            response=client.enrich_order_fills(trade.symbol,response)
            _,commission=_extract_fill(response,0)
        self._reconcile_entry_fee(trade,response,commission)
        self._status(trade.symbol, 'OPEN', f'Fill qty={qty:g} @ {price:g}; SL confirmado; backend={trade.execution_backend}', trade.market_type)
        self._save_trades()
        if signal is not None:
            try:
                self._get_tracker().register_signal({**_signal_json(signal), 'entry_price': price, 'signal_id': trade.entry_signal_id, 'trading_mode': self.trading_mode, 'backend': self.execution_backend, 'agent_approved': trade.agent_approved}, executed=True)
            except Exception as exc:
                import logging
                logging.getLogger('AutoTrader').warning('Fill protegido; fallo SOLO de observabilidad: %s', exc)
        return trade

    def _monitor_pending_snipers(self):
        lock = self.__dict__.setdefault('_entry_execution_lock', threading.RLock())
        if not lock.acquire(blocking=False):
            return
        try:
            with self._lock:
                rows = list(self._pending_snipers.items())
            for key, info in rows:
                client = self._client(info['mtype'])
                if client is None:
                    continue
                try:
                    oid = info.get('order_id')
                    response = client.get_order(info['symbol'], oid) if oid else client.get_order_by_client_id(info['symbol'], info.get('client_order_id', key))
                    absent = not isinstance(response, dict) and not oid and never_accepted(client, info.get('placed_at'))
                    if absent and info['mtype'] == 'FUTURES':
                        absent = client.verify_position_flat(info['symbol'], info['side'], attempts=1) is True
                except Exception:
                    response, absent = None, False
                if absent:
                    with self._lock:
                        self._pending_snipers.pop(key, None)
                    self._save_pending()
                    self._status(info['symbol'], 'CANCELED', 'La entrada no llegó a Binance (confirmado: la orden no existe). Reserva liberada, sin reenvío', info['mtype'])
                    continue
                if not isinstance(response, dict):
                    info['state'] = 'UNCERTAIN'
                    self._status(info['symbol'], 'PENDING_UNCERTAIN', 'Estado desconocido; no se cancela/borra ni envía MARKET', info['mtype'])
                    continue
                from auto_trader import _extract_fill_qty
                status, executed = (str(response.get('status', 'UNKNOWN')).upper(), _extract_fill_qty(response))
                info.update(order_id=response.get('orderId', oid), snapshot=response, state=status)
                if info.get('is_external'):
                    if status in TERMINAL:
                        self._pending_snipers.pop(key, None)
                    continue
                age = time.time() - float(info.get('placed_at', time.time()))
                timed_out = age >= float(getattr(self, 'sniper_timeout_sec', 120))
                blocked = not getattr(self, 'enabled', False) or time.time() < float(getattr(self, '_daily_pause_until', 0))
                if status == 'PARTIALLY_FILLED' or ((timed_out or blocked) and status not in TERMINAL):
                    try:
                        client.cancel_order(info['symbol'], info['order_id'])
                        final = client.get_order(info['symbol'], info['order_id'])
                    except Exception:
                        final = None
                    if not isinstance(final, dict) or str(final.get('status', 'UNKNOWN')).upper() not in TERMINAL:
                        info['state'] = 'CANCEL_UNCERTAIN'
                        self._status(info['symbol'], 'PENDING_UNCERTAIN', 'Cancelación no terminal; reserva conservada, sin fallback', info['mtype'])
                        if executed > 0:
                            protected_qty=executed
                            if info['mtype']=='SPOT':
                                enriched=client.enrich_order_fills(info['symbol'],response)
                                inventory=self._spot_entry_inventory(client,info['symbol'],enriched)
                                if inventory is None:continue
                                protected_qty=inventory['quantity']
                            proxy = SimpleNamespace(id=info.setdefault('partial_protection_key', 'pending:' + str(key)), symbol=info['symbol'], market_type=info['mtype'], side=info['side'], sl_order_id=info.get('partial_sl_id'), stop_loss=float(info['sl']))
                            if not info.get('partial_sl_id') or (info['mtype'] == 'SPOT' and executed > float(info.get('partial_protected_qty', 0))):
                                ok, _ = self._stop_controller.replace(client,proxy,info['sl'],protected_qty)
                                if ok:
                                    info.update(partial_sl_id=proxy.sl_order_id, partial_protected_qty=protected_qty)
                        continue
                    response = final
                    status, executed = (str(final['status']).upper(), _extract_fill_qty(final))
                    info.update(state=status, snapshot=final)
                if status in TERMINAL:
                    if executed > 0:
                        self._finish_entry(key, info, response, client)
                    else:
                        self._pending_snipers.pop(key, None)
                        self._save_pending()
                        if timed_out and (not blocked) and getattr(self, 'sniper_market_fallback', False) and (info.get('signal') is not None):
                            signal = _normalize(_signal_json(info['signal']))
                            signal.execution_mode, signal.sniper_limit_price = ('SCALPER', 0.0)
                            self.execute_signal(signal)
                        else:
                            self._status(info['symbol'], 'CANCELED', 'Pendiente terminal sin fill; fallback MARKET no autorizado/caducado', info['mtype'])
        finally:
            self._save_pending()
            lock.release()


    @staticmethod
    def _spot_entry_inventory(client,symbol,order):
        from auto_trader import _extract_fill_qty,_extract_fill
        fills=order.get('fills') or [];gross=_extract_fill_qty(order);price,_=_extract_fill(order,0);base=symbol[:-4]
        if not fills or any(not all(math.isfinite(float(f[k])) for k in ('qty','price','commission')) or float(f['qty'])<=0 or float(f['price'])<=0 or float(f['commission'])<0 or not f.get('commissionAsset') for f in fills):return None
        if abs(sum(float(f['qty']) for f in fills)-gross)>max(1e-10,gross*1e-8):return None
        base_fee=sum(float(f['commission']) for f in fills if f.get('commissionAsset')==base)
        if not math.isfinite(base_fee) or not 0<=base_fee<gross:return None
        net=gross-base_fee
        qty=client.adjust_quantity(net,(client.get_lot_size(symbol) or {}).get('stepSize','0'))
        if qty<=0 or price<=0:return None
        basis=gross*price/net
        quote_fee=sum(float(f['commission']) for f in fills if f.get('commissionAsset')=='USDT')
        if all(f.get('commissionAsset') in {base,'USDT'} for f in fills):commission=quote_fee
        else:commission=None
        return {'quantity':qty,'price':basis,'commission':commission,'execution_price':price,'gross_quantity':gross,
                'base_commission':base_fee,'dust_quantity':max(0,net-qty),'dust_cost':max(0,net-qty)*basis}

    def _reconcile_entry_fee(self,trade,order,commission):
        if commission is None and trade.entry_fee_accounted:return
        fee=float(commission) if commission is not None else trade.quantity*trade.entry_price*self._fee_rate_for(trade.market_type)
        previous=trade.entry_commission_usdt if trade.entry_fee_accounted else 0
        if trade.entry_fee_accounted and abs(fee-previous)<=1e-12 and trade.entry_commission_verified==(commission is not None):return
        delta=fee-previous
        self._apply_cashflow(-delta,trade.id+(':ENTRY' if not trade.entry_fee_accounted else ':ENTRY_FEE:'+format(fee,'.12g')))
        trade.pnl_usdt-=delta;trade.commission_usdt+=delta
        trade.entry_commission_usdt=fee;trade.entry_fee_accounted=True;trade.entry_commission_verified=commission is not None
        trade.commission_estimated=not (trade.entry_commission_verified and all(r.get('fee_verified',False) for r in trade.position_fill_accounting.values()))
        trade.entry_order_snapshot=order
        self._save_trades();self._save_account()

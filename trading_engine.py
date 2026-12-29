"""
Trading Engine - Motor de análisis técnico + IA para Binance
Estrategia: EMA + TDI + SMC/ICT + Red Neuronal PyTorch
"""
import functools
from utils import latency
import os
import sys
import shutil
import time
import logging
import threading
import numpy as np
import pandas as pd
try:
    import joblib
except Exception:
    joblib = None
import warnings
from typing import Optional, Dict, List, Tuple, Any
from dataclasses import dataclass, field
from enum import Enum
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP, ROUND_CEILING, ROUND_FLOOR, localcontext
logger = logging.getLogger('TradingEngine')
from sistema_monitor import get_monitor
from market_data import validate_ohlcv, closed_resample, MarketDataError
from signal_diagnostics import SignalDiagnostics
from safe_model_io import load_scaler, resolve_active_pair, independent_oos_valid
try:
    import torch
    import torch.nn as nn
    import torch.nn.functional as F
    TORCH_AVAILABLE = True
except Exception:
    TORCH_AVAILABLE = False
    logger.warning('PyTorch no disponible — modo técnico puro')
LIVE_INTERVAL = '5m'

class SignalDirection(Enum):
    BUY = 'BUY'
    SELL = 'SELL'
    NONE = 'NONE'

class SignalStrength(Enum):
    DESTACADA = 'DESTACADA'
    CONFIRMADA = 'CONFIRMADA'
    WEAK = 'WEAK'

@dataclass
class TradeSignal:
    symbol: str
    direction: SignalDirection
    strength: SignalStrength
    entry_price: float
    stop_loss: float
    take_profit: float
    risk_reward: float
    neural_confidence: float
    technical_confidence: float
    alignment_score: float
    combined_score: float
    conditions: List[str]
    market_type: str
    neural_bias: str = 'NEUTRAL'
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    atr: float = 0.0
    volume_ratio: float = 0.0
    tp1: float = 0.0
    tp2: float = 0.0
    tf_1m_bias: str = ''
    tf_1m_score: float = 0.0
    tf_1m_adx: float = 0.0
    tf_5m_bias: str = ''
    tf_5m_score: float = 0.0
    tf_5m_adx: float = 0.0
    tf_15m_bias: str = ''
    tf_15m_score: float = 0.0
    tf_15m_adx: float = 0.0
    tf_1h_bias: str = ''
    tf_1h_score: float = 0.0
    tf_1h_adx: float = 0.0
    mtf_score: float = 0.0
    mtf_aligned: bool = False
    probability_pct: float = 0.0
    analysis_mode: str = 'NEURAL'
    model_id: str = ''
    signal_id: str = ''
    source_interval: str = '5m'
    bar_open_time: str = ''
    bar_close_time: str = ''
    tf_15m_closed_at: str = ''
    tf_1h_closed_at: str = ''
    mtf_validated: bool = False
    mtf_partial_penalty: float = 0.0
    execution_mode: str = ''
    sniper_limit_price: float = 0.0

    def to_dict(self) -> Dict:
        return {'probability_semantics':'QUALITY_SCORE_NOT_WIN_PROBABILITY','symbol':self.symbol, 'direction': self.direction.value, 'strength': self.strength.value, 'entry_price': self.entry_price, 'stop_loss': self.stop_loss, 'tp1': self.tp1, 'tp2': self.tp2, 'take_profit': self.take_profit, 'risk_reward': round(self.risk_reward, 2), 'neural_confidence': round(self.neural_confidence, 2), 'neural_bias': self.neural_bias, 'technical_confidence': round(self.technical_confidence, 2), 'alignment_score': round(self.alignment_score, 2), 'combined_score': round(self.combined_score, 2), 'conditions': self.conditions, 'market_type': self.market_type, 'timestamp': self.timestamp.isoformat(), 'atr': round(self.atr, 8), 'volume_ratio': round(self.volume_ratio, 2), 'tf_1m_bias': self.tf_1m_bias, 'tf_1m_score': round(self.tf_1m_score, 1), 'tf_1m_adx': round(self.tf_1m_adx, 1), 'tf_5m_bias': self.tf_5m_bias, 'tf_5m_score': round(self.tf_5m_score, 1), 'tf_5m_adx': round(self.tf_5m_adx, 1), 'tf_15m_bias': self.tf_15m_bias, 'tf_15m_score': round(self.tf_15m_score, 1), 'tf_15m_adx': round(self.tf_15m_adx, 1), 'tf_1h_bias': self.tf_1h_bias, 'tf_1h_score': round(self.tf_1h_score, 1), 'tf_1h_adx': round(self.tf_1h_adx, 1), 'mtf_score': round(self.mtf_score, 1), 'mtf_aligned': self.mtf_aligned, 'execution_mode': self.execution_mode, 'sniper_limit_price': round(self.sniper_limit_price, 8), 'probability_pct': round(self.probability_pct, 2), 'quality_score': round(self.probability_pct, 2), 'score_is_probability': False, 'analysis_mode': self.analysis_mode, 'model_id': self.model_id, 'signal_id': self.signal_id, 'source_interval': self.source_interval, 'bar_open_time': self.bar_open_time, 'bar_close_time': self.bar_close_time, 'tf_15m_closed_at': self.tf_15m_closed_at, 'tf_1h_closed_at': self.tf_1h_closed_at, 'mtf_validated': self.mtf_validated, 'mtf_partial_penalty': self.mtf_partial_penalty}
if TORCH_AVAILABLE:

    class _SafeBatchNorm1d(nn.BatchNorm1d):
        """BatchNorm1d seguro frente a batches residuales de tamaño 1 en modo train().

        Conserva exactamente las mismas claves de ``state_dict`` y hereda de
        ``nn.BatchNorm1d``, pero evita ``ValueError: Expected more than 1 value
        per channel when training, got input size torch.Size([1, 128])`` si un
        llamador directo pasa un batch unitario en modo entrenamiento.
        """

        def forward(self, input):
            if self.training and input.dim() >= 2 and (input.size(0) <= 1):
                if self.running_mean is None:
                    return F.batch_norm(input, None, None, self.weight, self.bias, False, self.momentum, self.eps)
                return F.batch_norm(input, self.running_mean, self.running_var, self.weight, self.bias, False, self.momentum, self.eps)
            return super().forward(input)
else:
    _SafeBatchNorm1d = None

class CryptoNet(nn.Module if TORCH_AVAILABLE else object):
    """Red neuronal de dirección de mercado.

    Arquitecturas soportadas (metadata ``arch`` en el checkpoint):
    - ``mlp_v1``      : MLP clásico Linear→ReLU→Dropout (checkpoints legacy).
    - ``residual_v2`` : v38 institucional — BatchNorm1d + SiLU + bloque
                        residual. Mejor flujo de gradiente, activaciones
                        normalizadas (menos drift entre train/inferencia) y
                        mayor capacidad sin sobreajuste gracias a BN+Dropout.

    La arquitectura por defecto sigue siendo ``mlp_v1`` para que los
    checkpoints antiguos carguen sin conversión; los nuevos entrenamientos
    (train_neural v38) declaran ``arch="residual_v2"`` explícitamente.
    """

    def __init__(self, input_size: int=37, hidden: List[int]=None, dropout: float=0.2, arch: str='mlp_v1'):
        if not TORCH_AVAILABLE:
            return
        super().__init__()
        self.arch = str(arch or 'mlp_v1')
        self.input_size = int(input_size)
        if self.arch == 'residual_v2':
            h0 = 128
            self.stem = nn.Sequential(nn.Linear(input_size, h0), _SafeBatchNorm1d(h0), nn.SiLU(), nn.Dropout(dropout))
            self.res1 = nn.Sequential(nn.Linear(h0, h0), _SafeBatchNorm1d(h0), nn.SiLU(), nn.Dropout(dropout), nn.Linear(h0, h0), _SafeBatchNorm1d(h0))
            self.res_act = nn.SiLU()
            self.trunk = nn.Sequential(nn.Linear(h0, 64), _SafeBatchNorm1d(64), nn.SiLU(), nn.Dropout(dropout), nn.Linear(64, 32), _SafeBatchNorm1d(32), nn.SiLU())
            self.head = nn.Linear(32, 3)
            self.net = None
        else:
            self.arch = 'mlp_v1'
            hidden = hidden or [128, 64, 32]
            layers = []
            prev = input_size
            for h in hidden:
                layers += [nn.Linear(prev, h), nn.ReLU(), nn.Dropout(dropout)]
                prev = h
            layers += [nn.Linear(prev, 3)]
            self.net = nn.Sequential(*layers)

    def forward(self, x):
        if self.arch == 'residual_v2':
            z = self.stem(x)
            z = self.res_act(self.res1(z) + z)
            z = self.trunk(z)
            return self.head(z)
        return self.net(x)

class FeatureExtractor:
    """
    Calcula 37 características técnicas de forma determinista.
    """
    FEATURE_NAMES = ['dist_ema_20', 'dist_ema_50', 'dist_ema_200', 'rsi', 'volatility', 'vol_spike', 'close_lag1', 'close_lag2', 'high_lag1', 'low_lag1', 'body_lag1', 'price_change_t1', 'price_change_t2', 'ema_slope', 'price_vs_ema_range', 'volume_avg_diff', 'macd', 'macd_hist', 'stoch_k', 'stoch_d', 'atr', 'momentum', 'tendencia', 'fuerza_senal', 'ema_21', 'ema_50_long', 'tdi_rsi', 'tdi_precio_linea', 'tdi_senal_linea', 'tdi_baseline', 'tdi_bb_upper', 'tdi_bb_lower', 'smc_bos', 'smc_sweep', 'smc_ob', 'smc_fvg', 'smc_mss']
    MIN_CANDLES = 60
    FEATURE_NAMES_V2_EXTRA = ['adx14', 'roc_10', 'bb_width', 'bb_percent_b', 'obv_slope', 'atr_pct', 'hour_sin', 'hour_cos', 'choppiness', 'ret_skew_20']
    FEATURE_NAMES_V2 = FEATURE_NAMES + FEATURE_NAMES_V2_EXTRA
    FEATURE_VERSIONS = {1: FEATURE_NAMES, 2: FEATURE_NAMES_V2}
    LATEST_FEATURE_VERSION = 2

    @staticmethod
    def input_size_for_version(version: int) -> int:
        return len(FeatureExtractor.FEATURE_VERSIONS.get(int(version or 1), FeatureExtractor.FEATURE_NAMES))

    @staticmethod
    def _build_features(df: pd.DataFrame) -> Optional[pd.DataFrame]:
        """Pipeline completo de indicadores (compartido por v1/v2 y por
        calculate/calculate_bulk). Devuelve el frame enriquecido o None.
        Todos los indicadores son causales: la fila i solo usa datos ≤ i,
        por lo que el cálculo bulk equivale exactamente al por-ventana.
        """
        if df is None or len(df) < FeatureExtractor.MIN_CANDLES:
            return None
        d = df.copy()
        for c in ['open', 'high', 'low', 'close']:
            d[c] = d[c].astype(float)
        d['volume'] = d.get('volume', pd.Series(1.0, index=d.index)).astype(float)
        d['ema_20'] = d['close'].ewm(span=20, adjust=False).mean()
        d['ema_21'] = d['close'].ewm(span=21, adjust=False).mean()
        d['ema_50_long'] = d['close'].ewm(span=50, adjust=False).mean()
        d['ema_200'] = d['close'].ewm(span=200, adjust=False).mean()
        d['dist_ema_20'] = (d['close'] - d['ema_20']) / (d['ema_20'] + 1e-10)
        d['dist_ema_50'] = (d['close'] - d['ema_50_long']) / (d['ema_50_long'] + 1e-10)
        d['dist_ema_200'] = (d['close'] - d['ema_200']) / (d['ema_200'] + 1e-10)
        d['ema_slope'] = d['ema_20'].diff() / (d['ema_20'] + 1e-10)
        delta = d['close'].diff()
        gain = delta.clip(lower=0).rolling(14).mean()
        loss = (-delta.clip(upper=0)).rolling(14).mean()
        d['rsi'] = (100 - 100 / (1 + gain / (loss + 1e-10))).clip(0, 100)
        hl = d['high'] - d['low']
        hc = (d['high'] - d['close'].shift()).abs()
        lc = (d['low'] - d['close'].shift()).abs()
        tr = pd.concat([hl, hc, lc], axis=1).max(axis=1)
        d['atr'] = tr.rolling(14).mean()
        d['volatility'] = d['atr'] / (d['close'] + 1e-10)
        d['vol_sma'] = d['volume'].rolling(20).mean()
        d['vol_spike'] = d['volume'] / (d['vol_sma'] + 1e-10)
        d['volume_avg_diff'] = (d['volume'] - d['vol_sma']) / (d['vol_sma'] + 1e-10)
        d['close_lag1'] = (d['close'].shift(1) - d['close']) / (d['close'] + 1e-10)
        d['close_lag2'] = (d['close'].shift(2) - d['close']) / (d['close'] + 1e-10)
        d['high_lag1'] = (d['high'].shift(1) - d['close']) / (d['close'] + 1e-10)
        d['low_lag1'] = (d['low'].shift(1) - d['close']) / (d['close'] + 1e-10)
        d['body_lag1'] = (d['close'].shift(1) - d['open'].shift(1)) / (d['close'] + 1e-10)
        d['price_change_t1'] = d['close'].pct_change(1)
        d['price_change_t2'] = d['close'].pct_change(2)
        d['price_vs_ema_range'] = abs(d['close'] - d['ema_20']) / (d['atr'] + 1e-10)
        ema12 = d['close'].ewm(span=12, adjust=False).mean()
        ema26 = d['close'].ewm(span=26, adjust=False).mean()
        d['macd'] = ema12 - ema26
        sig = d['macd'].ewm(span=9, adjust=False).mean()
        d['macd_hist'] = d['macd'] - sig
        lo14 = d['low'].rolling(14).min()
        hi14 = d['high'].rolling(14).max()
        d['stoch_k'] = (d['close'] - lo14) / (hi14 - lo14 + 1e-10) * 100
        d['stoch_d'] = d['stoch_k'].rolling(3).mean()
        tdi_g = delta.clip(lower=0).rolling(13).mean()
        tdi_l = (-delta.clip(upper=0)).rolling(13).mean()
        d['tdi_rsi'] = (100 - 100 / (1 + tdi_g / (tdi_l + 1e-10))).clip(0, 100)
        tdi_std = d['tdi_rsi'].rolling(34).std()
        tdi_mid = d['tdi_rsi'].rolling(34).mean()
        d['tdi_bb_upper'] = tdi_mid + 2 * tdi_std
        d['tdi_bb_lower'] = tdi_mid - 2 * tdi_std
        d['tdi_precio_linea'] = d['tdi_rsi'].rolling(2).mean()
        d['tdi_senal_linea'] = d['tdi_precio_linea'].rolling(7).mean()
        d['tdi_baseline'] = tdi_mid
        rh = d['high'].rolling(10).max().shift(1)
        rl = d['low'].rolling(10).min().shift(1)
        d['smc_bos'] = 0.0
        d['smc_sweep'] = 0.0
        d['smc_ob'] = 0.0
        d['smc_fvg'] = 0.0
        d['smc_mss'] = 0.0
        d.loc[d['close'] > rh, 'smc_bos'] = 1.0
        d.loc[d['close'] < rl, 'smc_bos'] = -1.0
        d.loc[(d['high'] > rh) & (d['close'] < rh), 'smc_sweep'] = 1.0
        d.loc[(d['low'] < rl) & (d['close'] > rl), 'smc_sweep'] = -1.0
        body = abs(d['close'] - d['open'])
        avg_body = body.rolling(10).mean().shift(1)
        d.loc[(d['smc_bos'] != 0) & (body > avg_body * 1.5), 'smc_ob'] = d['smc_bos']
        d['smc_fvg'] = (d['low'] > d['high'].shift(2)).astype(float) - (d['high'] < d['low'].shift(2)).astype(float)
        d['smc_mss'] = d['smc_bos'].diff().fillna(0.0)
        d['momentum'] = d['close'].diff(4)
        d['tendencia'] = d['ema_50_long'].diff(10)
        d['fuerza_senal'] = abs(d['close'].diff(1))
        px = d['close'] + 1e-10
        ema_50_raw = d['ema_50_long'].copy()
        d['ema_21'] = (d['close'] - d['ema_21']) / px
        d['ema_50_long'] = (d['close'] - d['ema_50_long']) / px
        d['atr'] = d['atr'] / px
        d['macd'] = d['macd'] / px
        d['macd_hist'] = d['macd_hist'] / px
        d['momentum'] = d['momentum'] / px
        d['tendencia'] = ema_50_raw.diff(10) / (ema_50_raw + 1e-10)
        d['fuerza_senal'] = d['fuerza_senal'] / px
        return d

    @staticmethod
    def _augment_v2(d: pd.DataFrame) -> pd.DataFrame:
        """Calcula las 10 features adicionales del set v2 sobre el frame ya
        enriquecido por _build_features (usa columnas ya normalizadas)."""
        high, low, close = (d['high'], d['low'], d['close'])
        up_move = high.diff()
        down_move = -low.diff()
        plus_dm = pd.Series(np.where((up_move > down_move) & (up_move > 0), up_move, 0.0), index=d.index)
        minus_dm = pd.Series(np.where((down_move > up_move) & (down_move > 0), down_move, 0.0), index=d.index)
        hl = high - low
        hc = (high - close.shift()).abs()
        lc = (low - close.shift()).abs()
        tr = pd.concat([hl, hc, lc], axis=1).max(axis=1)
        atr_w = tr.ewm(alpha=1.0 / 14, adjust=False).mean()
        plus_di = 100.0 * plus_dm.ewm(alpha=1.0 / 14, adjust=False).mean() / (atr_w + 1e-10)
        minus_di = 100.0 * minus_dm.ewm(alpha=1.0 / 14, adjust=False).mean() / (atr_w + 1e-10)
        dx = 100.0 * (plus_di - minus_di).abs() / (plus_di + minus_di + 1e-10)
        d['adx14'] = dx.ewm(alpha=1.0 / 14, adjust=False).mean() / 100.0
        d['roc_10'] = close.pct_change(10)
        mid = close.rolling(20).mean()
        std = close.rolling(20).std()
        upper = mid + 2.0 * std
        lower = mid - 2.0 * std
        d['bb_width'] = (upper - lower) / (mid + 1e-10)
        d['bb_percent_b'] = ((close - lower) / (upper - lower + 1e-10)).clip(0, 1)
        direction = np.sign(close.diff().fillna(0.0))
        obv = (direction * d['volume']).cumsum()
        vol_mean = d['volume'].rolling(20).mean().replace(0.0, np.nan)
        d['obv_slope'] = (obv.diff(10) / (vol_mean * 10.0 + 1e-10)).fillna(0.0).clip(-5, 5)
        d['atr_pct'] = d['atr']
        if 'timestamp' in d.columns:
            try:
                ts = pd.to_datetime(d['timestamp'], utc=True, errors='coerce')
                hour = ts.dt.hour + ts.dt.minute / 60.0
                hour = hour.fillna(0.0)
                d['hour_sin'] = np.sin(2.0 * np.pi * hour / 24.0)
                d['hour_cos'] = np.cos(2.0 * np.pi * hour / 24.0)
            except Exception:
                d['hour_sin'] = 0.0
                d['hour_cos'] = 0.0
        else:
            d['hour_sin'] = 0.0
            d['hour_cos'] = 0.0
        n = 14
        tr_sum = tr.rolling(n).sum()
        hh = high.rolling(n).max()
        ll = low.rolling(n).min()
        with np.errstate(divide='ignore', invalid='ignore'):
            chop = 100.0 * np.log10((tr_sum / (hh - ll + 1e-10)).clip(lower=1e-10)) / np.log10(n)
        d['choppiness'] = (chop / 100.0).clip(0, 1)
        d['ret_skew_20'] = close.pct_change().rolling(20).skew().clip(-5, 5)
        return d

    @staticmethod
    def _select(d: pd.DataFrame, names: List[str], tail_only: bool) -> np.ndarray:
        for f in names:
            if f not in d.columns:
                d[f] = 0.0
        sub = d[names].fillna(0.0)
        arr = sub.tail(1).values if tail_only else sub.values
        return arr.astype(np.float32)

    def calculate(self, df: pd.DataFrame) -> Optional[np.ndarray]:
        d = self._build_features(df)
        if d is None:
            return None
        return self._select(d, self.FEATURE_NAMES, tail_only=True)

    def calculate_bulk(self, df: pd.DataFrame) -> Optional[np.ndarray]:
        """Calcula features v1 para todas las filas (para entrenamiento)."""
        d = self._build_features(df)
        if d is None:
            return None
        return self._select(d, self.FEATURE_NAMES, tail_only=False)

    def calculate_v2(self, df: pd.DataFrame) -> Optional[np.ndarray]:
        d = self._build_features(df)
        if d is None:
            return None
        return self._select(self._augment_v2(d), self.FEATURE_NAMES_V2, tail_only=True)

    def calculate_bulk_v2(self, df: pd.DataFrame) -> Optional[np.ndarray]:
        """Calcula features v2 (47) para todas las filas (entrenamiento)."""
        d = self._build_features(df)
        if d is None:
            return None
        return self._select(self._augment_v2(d), self.FEATURE_NAMES_V2, tail_only=False)

    def calculate_versioned(self, df: pd.DataFrame, version: int=1) -> Optional[np.ndarray]:
        """Dispatcher por versión: el motor usa la que declare el checkpoint."""
        if int(version or 1) >= 2:
            return self.calculate_v2(df)
        return self.calculate(df)

    def calculate_bulk_versioned(self, df: pd.DataFrame, version: int=1) -> Optional[np.ndarray]:
        if int(version or 1) >= 2:
            return self.calculate_bulk_v2(df)
        return self.calculate_bulk(df)

class TechnicalAnalyzer:
    """
    Genera bias técnico a partir de indicadores calculados.
    """

    def _candle_patterns(self, df: pd.DataFrame) -> Tuple[str, List[str]]:
        patterns = []
        bias = 'NEUTRAL'
        try:
            o = df['open'].astype(float)
            h = df['high'].astype(float)
            l = df['low'].astype(float)
            c = df['close'].astype(float)
            if len(df) < 3:
                return ('NEUTRAL', [])
            o1, h1, l1, c1 = (o.iloc[-1], h.iloc[-1], l.iloc[-1], c.iloc[-1])
            o2, h2, l2, c2 = (o.iloc[-2], h.iloc[-2], l.iloc[-2], c.iloc[-2])
            o3, h3, l3, c3 = (o.iloc[-3], h.iloc[-3], l.iloc[-3], c.iloc[-3])
            body1 = abs(c1 - o1)
            body2 = abs(c2 - o2)
            body3 = abs(c3 - o3)
            wick_up1 = h1 - max(o1, c1)
            wick_dn1 = min(o1, c1) - l1
            rng1 = h1 - l1 + 1e-10
            avg_body = (body1 + body2 + body3) / 3 + 1e-10
            bull_score = 0
            bear_score = 0
            if c2 < o2 and c1 > o1 and (c1 > o2) and (o1 < c2):
                patterns.append('Engulfing Alcista')
                bull_score += 3
            if c2 > o2 and c1 < o1 and (c1 < o2) and (o1 > c2):
                patterns.append('Engulfing Bajista')
                bear_score += 3
            if wick_dn1 > body1 * 2 and wick_dn1 > wick_up1 * 2 and (body1 < rng1 * 0.35):
                patterns.append('Pin Bar Alcista (Martillo)')
                bull_score += 2
            if wick_up1 > body1 * 2 and wick_up1 > wick_dn1 * 2 and (body1 < rng1 * 0.35):
                patterns.append('Pin Bar Bajista (Shooting Star)')
                bear_score += 2
            if c1 > o1 and body1 > avg_body * 1.5 and (wick_up1 < body1 * 0.1) and (wick_dn1 < body1 * 0.1):
                patterns.append('Marubozu Alcista')
                bull_score += 2
            if c1 < o1 and body1 > avg_body * 1.5 and (wick_up1 < body1 * 0.1) and (wick_dn1 < body1 * 0.1):
                patterns.append('Marubozu Bajista')
                bear_score += 2
            if body1 < rng1 * 0.1:
                patterns.append('Doji (Indecisión)')
            if c3 < o3 and c2 < o2 and (c1 > o1) and (body1 > body2) and (c1 > o2):
                patterns.append('Giro de 3 Velas Alcista (G3V)')
                bull_score += 2
            if c3 > o3 and c2 > o2 and (c1 < o1) and (body1 > body2) and (c1 < o2):
                patterns.append('Giro de 3 Velas Bajista (G3V)')
                bear_score += 2
            if c3 < o3 and body3 > avg_body and (body2 < avg_body * 0.5) and (c1 > o1) and (body1 > avg_body) and (c1 > (o3 + c3) / 2):
                patterns.append('Morning Star Alcista')
                bull_score += 3
            if c3 > o3 and body3 > avg_body and (body2 < avg_body * 0.5) and (c1 < o1) and (body1 > avg_body) and (c1 < (o3 + c3) / 2):
                patterns.append('Evening Star Bajista')
                bear_score += 3
            if h1 < h2 and l1 > l2:
                patterns.append('Inside Bar (Compresión)')
            if bull_score > bear_score:
                bias = 'BULLISH'
            elif bear_score > bull_score:
                bias = 'BEARISH'
        except Exception as e:
            logger.debug(f'Candle pattern error: {e}')
        return (bias, patterns)

    def get_adx(self, df: pd.DataFrame, period: int=14) -> float:
        try:
            h = df['high'].astype(float)
            l = df['low'].astype(float)
            c = df['close'].astype(float)
            if len(df) < period * 2:
                return 0.0
            hl = h - l
            hpc = (h - c.shift(1)).abs()
            lpc = (l - c.shift(1)).abs()
            tr = pd.concat([hl, hpc, lpc], axis=1).max(axis=1)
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

    def analyze(self, df: pd.DataFrame, priority: bool=False) -> Tuple[str, float, List[str]]:
        if df is None or len(df) < 50:
            return ('NEUTRAL', 0.0, [])
        conditions = []
        try:
            close = df['close'].astype(float)
            high = df['high'].astype(float)
            low = df['low'].astype(float)
            ema13 = close.ewm(span=13, adjust=False).mean()
            ema50 = close.ewm(span=50, adjust=False).mean()
            ema200 = close.ewm(span=200, adjust=False).mean()
            c = close.iloc[-1]
            e13 = ema13.iloc[-1]
            e50 = ema50.iloc[-1]
            e200 = ema200.iloc[-1]
            bull_stack = c > e13 > e50
            bear_stack = c < e13 < e50
            bull_macro = c > e200
            bear_macro = c < e200
            delta = close.diff()
            gain = delta.clip(lower=0).rolling(14).mean()
            loss = (-delta.clip(upper=0)).rolling(14).mean()
            rsi = (100 - 100 / (1 + gain / (loss + 1e-10))).clip(0, 100)
            rsi_v = rsi.iloc[-1]
            tdi_g = delta.clip(lower=0).rolling(13).mean()
            tdi_l = (-delta.clip(upper=0)).rolling(13).mean()
            tdi = (100 - 100 / (1 + tdi_g / (tdi_l + 1e-10))).clip(0, 100)
            tdi_pl = tdi.rolling(2).mean()
            tdi_sl = tdi_pl.rolling(7).mean()
            tdi_bullish = tdi_pl.iloc[-1] > tdi_sl.iloc[-1]
            tdi_bearish = tdi_pl.iloc[-1] < tdi_sl.iloc[-1]
            ema12 = close.ewm(span=12, adjust=False).mean()
            ema26 = close.ewm(span=26, adjust=False).mean()
            macd = ema12 - ema26
            sig = macd.ewm(span=9, adjust=False).mean()
            hist = macd - sig
            macd_bullish_cross = hist.iloc[-1] > 0 and hist.iloc[-2] <= 0
            macd_bearish_cross = hist.iloc[-1] < 0 and hist.iloc[-2] >= 0
            macd_bullish = hist.iloc[-1] > 0
            macd_bearish = hist.iloc[-1] < 0
            rh = high.rolling(10).max().shift(1)
            rl = low.rolling(10).min().shift(1)
            bos_bull = c > rh.iloc[-1]
            bos_bear = c < rl.iloc[-1]
            sweep_bull = low.iloc[-1] < rl.iloc[-1] and c > rl.iloc[-1]
            sweep_bear = high.iloc[-1] > rh.iloc[-1] and c < rh.iloc[-1]
            candle_bias, candle_pats = self._candle_patterns(df)
            adx = self.get_adx(df)
            trending = adx > 20
            min_votes = 3 if priority else 4
            bull_votes = sum([bull_stack, bull_macro, rsi_v > 55, tdi_bullish, macd_bullish, bos_bull, candle_bias == 'BULLISH'])
            bear_votes = sum([bear_stack, bear_macro, rsi_v < 45, tdi_bearish, macd_bearish, bos_bear, candle_bias == 'BEARISH'])
            if bull_votes >= min_votes and bull_votes > bear_votes:
                bias = 'BULLISH'
            elif bear_votes >= min_votes and bear_votes > bull_votes:
                bias = 'BEARISH'
            else:
                bias = 'NEUTRAL'
            if bias == 'NEUTRAL':
                return ('NEUTRAL', 0.0, [])
            score = 0.0
            if bias == 'BULLISH':
                if bull_stack:
                    score += 20
                    conditions.append('EMA Stack Alcista (precio>EMA13>EMA50)')
                if bull_macro:
                    score += 10
                    conditions.append('Precio sobre EMA200')
                if rsi_v > 55:
                    score += 15
                    conditions.append(f'RSI Alcista ({rsi_v:.1f})')
                if tdi_bullish:
                    score += 15
                    conditions.append('TDI Price > Signal (Alcista)')
                if macd_bullish_cross:
                    score += 20
                    conditions.append('MACD Cruce Alcista')
                elif macd_bullish:
                    score += 5
                    conditions.append('MACD Histograma Positivo')
                if bos_bull:
                    score += 10
                    conditions.append('BOS Alcista (Break of Structure)')
                if candle_bias == 'BULLISH' and candle_pats:
                    score += min(15, len(candle_pats) * 5)
                    conditions.extend(candle_pats)
                if sweep_bull:
                    score += 5
                    conditions.append('BTMM-inspired: barrido de mínimo y cierre de recuperación')
            else:
                if bear_stack:
                    score += 20
                    conditions.append('EMA Stack Bajista (precio<EMA13<EMA50)')
                if bear_macro:
                    score += 10
                    conditions.append('Precio bajo EMA200')
                if rsi_v < 45:
                    score += 15
                    conditions.append(f'RSI Bajista ({rsi_v:.1f})')
                if tdi_bearish:
                    score += 15
                    conditions.append('TDI Price < Signal (Bajista)')
                if macd_bearish_cross:
                    score += 20
                    conditions.append('MACD Cruce Bajista')
                elif macd_bearish:
                    score += 5
                    conditions.append('MACD Histograma Negativo')
                if bos_bear:
                    score += 10
                    conditions.append('BOS Bajista (Break of Structure)')
                if candle_bias == 'BEARISH' and candle_pats:
                    score += min(15, len(candle_pats) * 5)
                    conditions.extend(candle_pats)
                if sweep_bear:
                    score += 5
                    conditions.append('BTMM-inspired: barrido de máximo y cierre de rechazo')
            vol = df['volume'].astype(float)
            vol_avg = vol.rolling(20).mean()
            v_ratio = vol.iloc[-1] / (vol_avg.iloc[-1] + 1e-10)
            if v_ratio >= 1.5:
                score += 10
                conditions.append(f'Volumen Alto ({v_ratio:.1f}x)')
            elif v_ratio >= 1.2:
                score += 5
                conditions.append(f'Volumen Moderado ({v_ratio:.1f}x)')
            if trending:
                score += 5
                conditions.append(f'ADX Tendencia ({adx:.1f})')
            if adx < 15:
                score = score * 0.7
                conditions.append(f'ADX Lateral ({adx:.1f}) — score reducido 30%')
        except Exception as e:
            logger.error(f'Technical analyze error: {e}')
            return ('NEUTRAL', 0.0, [])
        final_score = min(score, 100.0)
        if not priority and final_score < 40.0:
            return ('NEUTRAL', 0.0, [])
        return (bias, final_score, conditions)

    def get_atr_series(self, df: pd.DataFrame, period: int=14) -> Optional[pd.Series]:
        try:
            h = df['high'].astype(float)
            l = df['low'].astype(float)
            c = df['close'].astype(float)
            tr = pd.concat([h - l, (h - c.shift()).abs(), (l - c.shift()).abs()], axis=1).max(axis=1)
            return tr.rolling(period).mean()
        except Exception:
            return None

    def get_atr(self, df: pd.DataFrame, period: int=14) -> float:
        try:
            atr_s = self.get_atr_series(df, period=period)
            if atr_s is None or len(atr_s) == 0:
                return 0.0
            val = float(atr_s.iloc[-1])
            return val if np.isfinite(val) else 0.0
        except Exception:
            return 0.0

    def get_volume_ratio(self, df: pd.DataFrame) -> float:
        try:
            vol = df['volume'].astype(float)
            avg = vol.rolling(20).mean()
            return float(vol.iloc[-1] / (avg.iloc[-1] + 1e-10))
        except Exception:
            return 1.0

    @staticmethod
    def resample_ohlcv(df: pd.DataFrame, rule: str) -> Optional[pd.DataFrame]:
        return closed_resample(df, rule, '5m')

    def tf_snapshot(self, df: Optional[pd.DataFrame], min_bars: int=30) -> Dict[str, Any]:
        """Bias + score + ADX de un timeframe (análisis ligero)."""
        out = {'bias': 'NEUTRAL', 'score': 0.0, 'adx': 0.0, 'ok': False}
        try:
            if df is None or len(df) < min_bars:
                return out
            close = df['close'].astype(float)
            high = df['high'].astype(float)
            low = df['low'].astype(float)
            c = float(close.iloc[-1])
            n = len(close)
            if n >= 200:
                fast_span, slow_span, macro_span = (20, 50, 200)
            elif n >= 50:
                fast_span, slow_span, macro_span = (20, 50, 50)
            else:
                fast_span, slow_span, macro_span = (9, 21, 21)
            ema_fast = float(close.ewm(span=fast_span, adjust=False).mean().iloc[-1])
            ema_slow = float(close.ewm(span=slow_span, adjust=False).mean().iloc[-1])
            ema_macro = float(close.ewm(span=macro_span, adjust=False).mean().iloc[-1])
            adx = float(self.get_adx(df) or 0.0)
            delta = close.diff()
            gain = delta.clip(lower=0).rolling(14).mean()
            loss = (-delta.clip(upper=0)).rolling(14).mean()
            rsi = float((100 - 100 / (1 + gain / (loss + 1e-10))).iloc[-1])
            ema12 = close.ewm(span=12, adjust=False).mean()
            ema26 = close.ewm(span=26, adjust=False).mean()
            macd_hist = ema12 - ema26 - (ema12 - ema26).ewm(span=9, adjust=False).mean()
            macd_up = float(macd_hist.iloc[-1]) > 0
            bull = 0
            bear = 0
            if c > ema_fast > ema_slow:
                bull += 2
            elif c < ema_fast < ema_slow:
                bear += 2
            if c > ema_macro:
                bull += 1
            elif c < ema_macro:
                bear += 1
            if rsi > 55:
                bull += 1
            elif rsi < 45:
                bear += 1
            if macd_up:
                bull += 1
            else:
                bear += 1
            if bull >= 3 and bull > bear:
                bias = 'BULLISH'
                score = min(100.0, 55.0 + bull * 8.0 + (5.0 if adx > 22 else 0.0))
            elif bear >= 3 and bear > bull:
                bias = 'BEARISH'
                score = min(100.0, 55.0 + bear * 8.0 + (5.0 if adx > 22 else 0.0))
            else:
                bias = 'NEUTRAL'
                score = 40.0 + abs(bull - bear) * 5.0
            out = {'bias': bias, 'score': float(score), 'adx': adx, 'ok': True}
        except Exception as e:
            logger.debug(f'tf_snapshot error: {e}')
        return out

def calibrated_confidence(dir_p: float, other_p: float) -> float:
    """Confianza útil (0-99): fuerza direccional + margen relativo.

    Ignora la masa NEUTRAL. Función compartida por NeuralEngine.predict y por
    el pipeline de entrenamiento (train_neural) para que los umbrales
    operativos del model card se deriven en las MISMAS unidades que la
    confianza que el motor usa en producción.
    """
    pairwise = dir_p / (dir_p + other_p + 1e-12)
    margin = abs(dir_p - other_p)
    conf = (0.55 * pairwise + 0.45 * dir_p) * 100.0
    conf = conf + min(12.0, margin * 40.0)
    return float(min(99.0, max(0.0, conf)))

class NeuralEngine:
    DATA_DIR = os.environ.get('CRYPTO_BOT_DATA_DIR', os.path.join(os.getcwd(), 'Datos'))
    MODEL_PATH = os.path.join(DATA_DIR, 'neural_net_model_v20_optimized.pth')
    SCALER_PATH = os.path.join(DATA_DIR, 'scaler_v20_optimized.pkl')

    def __init__(self):
        self.model = self.scaler = self.device = None
        self.ready = self.entry_eligible = False
        self.health_reason = 'Modelo no cargado'
        self._prediction_lock = threading.RLock()
        self._prediction_history = {}
        self._prediction_details = {}
        self._HISTORY_SIZE = 1
        self.last_buy_confidence = self.last_sell_confidence = 0.0
        self.output_type = 'probabilities'
        self.checkpoint_interval = self.checkpoint_market = self.model_id = ''
        self.arch, self.input_size, self.feature_version = ('mlp_v1', 37, 1)
        self.temperature = None
        self.operating_thresholds, self.ckpt_metrics = ({}, {})
        self._load()

    def _load(self):
        with self._prediction_lock:
            self.ready = self.entry_eligible = False
            self.model = self.scaler = None
            self._prediction_history.clear()
            self._prediction_details.clear()
            if not TORCH_AVAILABLE:
                self.health_reason = 'PyTorch no disponible'
                return
            try:
                data_dir = os.environ.get('CRYPTO_BOT_DATA_DIR', self.DATA_DIR)
                model_path, scaler_path, manifest = resolve_active_pair(data_dir)
                self.MODEL_PATH, self.SCALER_PATH = (str(model_path), str(scaler_path))
                if not model_path.exists() or not scaler_path.exists():
                    self.health_reason = 'Faltan modelo/scaler; entradas neuronales bloqueadas'
                    logger.warning(self.health_reason)
                    return
                self.device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
                ckpt = torch.load(str(model_path), map_location=self.device, weights_only=True)
                if not isinstance(ckpt, dict):
                    raise ValueError('Checkpoint no es un diccionario de tensores/metadatos')
                state = ckpt.get('model_state_dict', ckpt)
                self.arch = str(ckpt.get('arch', 'mlp_v1'))
                self.input_size = int(ckpt.get('input_size', 37))
                self.feature_version = int(ckpt.get('feature_version', 1))
                if self.arch not in {'mlp_v1', 'residual_v2'}:
                    raise ValueError('Arquitectura no soportada')
                if self.feature_version not in {1, 2} or self.input_size != FeatureExtractor.input_size_for_version(self.feature_version):
                    raise ValueError('Arquitectura/features incompatibles')
                if ckpt.get('class_order', ['SELL', 'NEUTRAL', 'BUY']) != ['SELL', 'NEUTRAL', 'BUY']:
                    raise ValueError('Orden de clases incompatible')
                self.checkpoint_interval = str(ckpt.get('interval', ''))
                self.checkpoint_market = str(ckpt.get('market_type', '')).upper()
                if self.checkpoint_interval and self.checkpoint_interval != LIVE_INTERVAL:
                    raise ValueError(f'Modelo entrenado en {self.checkpoint_interval}; scanner en {LIVE_INTERVAL}')
                self.output_type = str(ckpt.get('output_type', 'probabilities'))
                if self.output_type not in {'logits', 'probabilities'}:
                    raise ValueError('Tipo de salida incompatible')
                self.temperature = ckpt.get('temperature')
                self.operating_thresholds = ckpt.get('operating_thresholds', {}) or {}
                self.ckpt_metrics = ckpt.get('metrics', {}) or {}
                self.model_id = str((manifest or {}).get('candidate_id') or ckpt.get('trained_at') or model_path.name)
                net = CryptoNet(input_size=self.input_size, hidden=ckpt.get('hidden', [128, 64, 32]), dropout=float(ckpt.get('dropout', 0.2)), arch=self.arch).to(self.device)
                net.load_state_dict(state, strict=True)
                net.eval()
                scaler = load_scaler(scaler_path)
                if scaler.n_features_in_ != self.input_size:
                    raise ValueError('Scaler/modelo con distinta dimensión')
                self.model, self.scaler, self.ready = (net, scaler, True)
                degraded = [key for key, value in self.operating_thresholds.items() if key.startswith('degraded_') and bool(value)]
                if degraded:
                    self.health_reason = 'Modelo degradado según validación: ' + ', '.join(degraded)
                elif self.checkpoint_interval != LIVE_INTERVAL or self.checkpoint_market not in {'SPOT', 'FUTURES'}:
                    self.health_reason = 'Metadatos de timeframe/mercado insuficientes para entradas'
                elif not independent_oos_valid((manifest or {}).get('independent_oos')):
                    self.health_reason = 'Falta evidencia OOS independiente revisada en el manifiesto activo'
                else:
                    self.entry_eligible = True
                    self.health_reason = 'Modelo cargado y contrato operativo válido; rentabilidad no demostrada'
                logger.info('Red neuronal: ready=%s entry_eligible=%s arch=%s features=%d razón=%s', self.ready, self.entry_eligible, self.arch, self.input_size, self.health_reason)
            except Exception as exc:
                self.ready = self.entry_eligible = False
                self.model = self.scaler = None
                self.health_reason = f'Carga segura de IA falló: {type(exc).__name__}: {exc}'
                logger.warning(self.health_reason)

    def _effective_temperature(self) -> float:
        value = os.getenv('NEURAL_TEMPERATURE') or self.temperature or 1.15
        try:
            value = float(value)
            return max(0.5, min(4.0, value)) if np.isfinite(value) else 1.15
        except (ValueError, TypeError):
            return 1.15

    def get_model_card(self) -> Dict[str, Any]:
        return {'ready': bool(self.ready), 'entry_eligible': bool(self.entry_eligible), 'health_reason': self.health_reason, 'model_id': self.model_id, 'arch': self.arch, 'input_size': self.input_size, 'feature_version': self.feature_version, 'output_type': self.output_type, 'interval': self.checkpoint_interval or None, 'market_type': self.checkpoint_market or None, 'temperature': self.temperature, 'effective_temperature': self._effective_temperature(), 'operating_thresholds': self.operating_thresholds, 'metrics': self.ckpt_metrics, 'confidence_is_win_probability': False, 'smoothing_window': self._HISTORY_SIZE, 'model_path': self.MODEL_PATH}

    def suggest_min_confidence(self, tier: str='altcoin') -> Optional[float]:
        suffix = {'blue_chip': 'bluechip', 'priority': 'bluechip', 'altcoin': 'altcoin', 'microcap': 'microcap'}.get(str(tier).lower(), 'altcoin')
        if self.operating_thresholds.get(f'degraded_{suffix}', False):
            return None
        value = self.operating_thresholds.get(f'min_confidence_{suffix}')
        try:
            value = float(value)
            return value if np.isfinite(value) and 0 <= value <= 99 else None
        except (TypeError, ValueError):
            return None

    def prediction_details(self, symbol, market_type):
        with self._prediction_lock:
            return dict(self._prediction_details.get(f'{market_type}:{symbol}'.upper(), {}))

    def predict(self, features: np.ndarray, symbol: str='GENERIC', market_type: str='UNSPECIFIED', bar_id: str='') -> Tuple[str, float]:
        with self._prediction_lock:
            if not self.ready or features is None:
                return ('NEUTRAL', 0.0)
            key = f'{market_type}:{symbol}'.upper()
            previous = self._prediction_details.get(key)
            if bar_id and previous and (previous.get('bar_id') == bar_id):
                return (previous['bias'], previous['confidence'])
            try:
                x = self.scaler.transform(features)
                with torch.no_grad():
                    raw = self.model(torch.as_tensor(x, dtype=torch.float32, device=self.device)).cpu().numpy()[0].astype(float)
                if raw.shape != (3,) or not np.isfinite(raw).all():
                    raise ValueError('Salida neural inválida')
                looks_prob = (raw >= 0).all() and abs(raw.sum() - 1) <= 0.05
                if self.output_type == 'logits' or not looks_prob:
                    z = raw / self._effective_temperature()
                    z -= np.max(z)
                    prob = np.exp(z) / np.exp(z).sum()
                else:
                    prob = raw / raw.sum()
                history = self._prediction_history.setdefault(key, [])
                history.append(prob)
                del history[:-self._HISTORY_SIZE]
                if len(self._prediction_history) > 2500:
                    old_key = next(iter(self._prediction_history))
                    self._prediction_history.pop(old_key, None)
                    self._prediction_details.pop(old_key, None)
                weights = np.exp(np.linspace(-1, 0, len(history)))
                avg = np.average(history, axis=0, weights=weights)
                sell, neutral, buy = map(float, avg)
                thr = max(0.33, min(0.85, float(os.getenv('AI_ENTRY_THRESHOLD', '.55'))))
                margin = max(0, min(0.5, float(os.getenv('AI_MIN_MARGIN', '.04'))))
                if buy >= thr and buy > neutral and (buy >= sell + margin):
                    bias, conf = ('BULLISH', calibrated_confidence(buy, sell))
                elif sell >= thr and sell > neutral and (sell >= buy + margin):
                    bias, conf = ('BEARISH', calibrated_confidence(sell, buy))
                else:
                    bias, conf = ('NEUTRAL', calibrated_confidence(max(buy, sell), min(buy, sell)) * 0.85)
                conf = round(conf, 2)
                self.last_buy_confidence, self.last_sell_confidence = (round(buy * 100, 2), round(sell * 100, 2))
                self._prediction_details[key] = {'bias': bias, 'confidence': conf, 'bar_id': bar_id, 'buy_pct': buy * 100, 'sell_pct': sell * 100, 'neutral_pct': neutral * 100, 'model_id': self.model_id}
                return (bias, conf)
            except Exception as exc:
                self._prediction_details[key] = {'bias': 'NEUTRAL', 'confidence': 0.0, 'error': str(exc)}
                logger.error('Neural predict %s: %s', key, exc)
                return ('NEUTRAL', 0.0)
_engine_instance = None
_engine_lock = threading.Lock()

def get_engine() -> 'TradingEngine':
    global _engine_instance
    with _engine_lock:
        if _engine_instance is None:
            _engine_instance = TradingEngine()
        return _engine_instance
import math

def _dec(x) -> Decimal:
    if isinstance(x, Decimal):
        return x
    return Decimal(str(x))

def infer_tick_size(price: float, symbol: str='') -> str:
    """Tick de respaldo cuando no hay exchangeInfo."""
    sym = (symbol or '').upper()
    if sym in ('BTCUSDT', 'BCHUSDT', 'LTCUSDT', 'ETCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'XMRUSDT'):
        return '0.01'
    if price >= 100:
        return '0.01'
    if price >= 10:
        return '0.001'
    if price >= 1:
        return '0.0001'
    if price >= 0.1:
        return '0.00001'
    if price >= 0.01:
        return '0.000001'
    if price >= 0.001:
        return '0.0000001'
    return '0.00000001'

def quantize_to_tick_float(value: float, tick: float, mode: str='half_up') -> float:
    """Quantize rápido con float (equivalente práctico a Decimal para ticks de exchange)."""
    if tick <= 0:
        return value
    n = value / tick
    if mode == 'down':
        return math.floor(n + 1e-12) * tick
    if mode == 'up':
        return math.ceil(n - 1e-12) * tick
    return round(n) * tick

def quantize_to_tick(value: Decimal, tick: Decimal, mode: str='half_up') -> Decimal:
    """Variante Decimal (tests / auditoría)."""
    if tick <= 0:
        return value
    if mode == 'down':
        return value // tick * tick
    if mode == 'up':
        q = (value / tick).to_integral_value(rounding=ROUND_CEILING)
        return q * tick
    q = (value / tick).to_integral_value(rounding=ROUND_HALF_UP)
    return q * tick

def validate_tick_alignment(price: float, tick: float, tol_ticks: float=0.05) -> bool:
    if tick <= 0:
        return True
    rem = abs(price % tick)
    return rem <= tick * tol_ticks or abs(rem - tick) <= tick * tol_ticks

def build_risk_levels_decimal(price: float, atr: float, *, is_buy: bool, market_type: str, regime: str, is_altcoin: bool, atr_multiplier: float, min_target_pct: float, min_rr: float, tick_size: Optional[str]=None, symbol: str='', altcoin_tp1_r: Optional[float]=None, bluechip_tp1_r: Optional[float]=None) -> Optional[Dict[str, Any]]:
    """
    SL/TP con float de alto rendimiento + validación de tick.
    API estable (mismo nombre que tp1c). Tolerancia de umbral = 0.5 tick en %.
    """
    tick_str = tick_size or infer_tick_size(price, symbol)
    try:
        tick = float(tick_str)
    except (TypeError, ValueError):
        tick = 0.01
    if tick <= 0:
        tick = 0.01
    mult = float(atr_multiplier) + (0.25 if is_altcoin else 0.0)
    if market_type == 'FUTURES':
        ceil_pct = 0.03 if regime == 'HIGH_VOLATILITY' else 0.024
    else:
        ceil_pct = 0.038 if regime == 'HIGH_VOLATILITY' else 0.03
    sl_dist = max(price * 0.009, min(float(atr) * mult, price * ceil_pct))
    if is_altcoin:
        r1 = max(1.15, float(altcoin_tp1_r)) if altcoin_tp1_r else 1.25
        r2, r3 = (max(1.8, r1 + 0.75), max(3.0, r1 + 2.25))
    else:
        r1 = max(1.15, float(bluechip_tp1_r)) if bluechip_tp1_r else 1.35
        r2, r3 = (max(2.0, r1 + 0.95), max(3.5, r1 + 2.65))
    if is_buy:
        stop_loss = quantize_to_tick_float(price - sl_dist, tick, 'down')
        tp1 = quantize_to_tick_float(price + sl_dist * r1, tick, 'half_up')
        tp2 = quantize_to_tick_float(price + sl_dist * r2, tick, 'half_up')
        tp_min = price * (1.0 + min_target_pct / 100.0)
        take_profit = quantize_to_tick_float(max(price + sl_dist * r3, tp_min), tick, 'up')
        if take_profit < tp_min:
            take_profit = quantize_to_tick_float(tp_min, tick, 'up')
    else:
        stop_loss = quantize_to_tick_float(price + sl_dist, tick, 'up')
        tp1 = quantize_to_tick_float(price - sl_dist * r1, tick, 'half_up')
        tp2 = quantize_to_tick_float(price - sl_dist * r2, tick, 'half_up')
        tp_min = price * (1.0 - min_target_pct / 100.0)
        take_profit = quantize_to_tick_float(min(price - sl_dist * r3, tp_min), tick, 'down')
        if take_profit > tp_min:
            take_profit = quantize_to_tick_float(tp_min, tick, 'down')
    if stop_loss <= 0 or take_profit <= 0 or tp1 <= 0 or (tp2 <= 0):
        return None
    for label, val, mode in (('SL', stop_loss, 'down' if is_buy else 'up'), ('TP1', tp1, 'half_up'), ('TP2', tp2, 'half_up'), ('TP3', take_profit, 'up' if is_buy else 'down')):
        if not validate_tick_alignment(val, tick):
            fixed = quantize_to_tick_float(val, tick, mode)
            if label == 'SL':
                stop_loss = fixed
            elif label == 'TP1':
                tp1 = fixed
            elif label == 'TP2':
                tp2 = fixed
            else:
                take_profit = fixed
    risk = abs(price - stop_loss)
    if risk <= 0:
        return None
    reward = abs(tp1 - price)
    rr = reward / risk
    target_pct = reward / price * 100.0
    rr_tp3 = abs(take_profit - price) / risk
    target_pct_tp3 = abs(take_profit - price) / price * 100.0
    tick_pct = tick / price * 100.0
    if target_pct + tick_pct * 0.5 + 1e-12 < min_target_pct:
        return {'_reject': 'target', 'target_pct': target_pct, 'min_target_pct': float(min_target_pct), 'rr': rr}
    if rr + 1e-12 < min_rr:
        return {'_reject': 'rr', 'target_pct': target_pct, 'rr': rr, 'min_rr': float(min_rr)}
    return {'stop_loss': float(stop_loss), 'tp1': float(tp1), 'tp2': float(tp2), 'take_profit': float(take_profit), 'sl_dist': float(risk), 'sl_pct': float(risk / price * 100.0), 'rr': float(rr), 'target_pct': float(target_pct), 'rr_tp3': float(rr_tp3), 'target_pct_tp3': float(target_pct_tp3), 'tick_size': str(tick_str), 'target_pct_exact': f'{target_pct:.10f}', 'rr_exact': f'{rr:.10f}'}

def build_risk_levels_numpy(prices: 'np.ndarray', atrs: 'np.ndarray', is_buy: 'np.ndarray', *, min_target_pct: float=5.0, min_rr: float=3.0, tick: float=0.01, atr_multiplier: float=2.2, market_type: str='FUTURES') -> Dict[str, 'np.ndarray']:
    """
    Versión vectorizada (numpy) para pre-filtrar muchos símbolos de una vez.
    ~0.2µs/señal en batch. No sustituye el path por símbolo (tick distinto por par).
    """
    prices = np.asarray(prices, dtype=np.float64)
    atrs = np.asarray(atrs, dtype=np.float64)
    is_buy = np.asarray(is_buy, dtype=bool)
    ceil = 0.024 if market_type == 'FUTURES' else 0.03
    sl = np.maximum(prices * 0.009, np.minimum(atrs * atr_multiplier, prices * ceil))
    stop_raw = np.where(is_buy, prices - sl, prices + sl)
    tp1_raw = np.where(is_buy, prices + sl * 1.35, prices - sl * 1.35)
    tp2_raw = np.where(is_buy, prices + sl * 2.3, prices - sl * 2.3)
    tp3_raw = np.where(is_buy, prices + sl * 4.0, prices - sl * 4.0)
    tp_min = np.where(is_buy, prices * (1.0 + min_target_pct / 100.0), prices * (1.0 - min_target_pct / 100.0))
    take_raw = np.where(is_buy, np.maximum(tp3_raw, tp_min), np.minimum(tp3_raw, tp_min))
    stop = np.where(is_buy, np.floor(stop_raw / tick + 1e-12) * tick, np.ceil(stop_raw / tick - 1e-12) * tick)
    tp1 = np.round(tp1_raw / tick) * tick
    tp2 = np.round(tp2_raw / tick) * tick
    take = np.where(is_buy, np.ceil(take_raw / tick - 1e-12) * tick, np.floor(take_raw / tick + 1e-12) * tick)
    risk = np.abs(prices - stop)
    reward = np.abs(tp1 - prices)
    with np.errstate(divide='ignore', invalid='ignore'):
        rr = np.where(risk > 0, reward / risk, 0.0)
        target_pct = np.where(prices > 0, reward / prices * 100.0, 0.0)
    tick_pct = np.where(prices > 0, tick / prices * 100.0, 0.0)
    ok = (risk > 0) & (target_pct + tick_pct * 0.5 + 1e-12 >= min_target_pct) & (rr + 1e-12 >= min_rr)
    return {'ok': ok, 'stop_loss': stop, 'tp1': tp1, 'tp2': tp2, 'take_profit': take, 'rr': rr, 'target_pct': target_pct}

def _timed_analyze(fn):
    """Mide analyze.total solo cuando hay datos suficientes para analizar."""

    @functools.wraps(fn)
    def wrapper(self, symbol, df, *args, **kwargs):
        if df is None or len(df) < 200:
            return fn(self, symbol, df, *args, **kwargs)
        with latency.span('analyze.total'):
            return fn(self, symbol, df, *args, **kwargs)
    return wrapper

class TradingEngine:
    MIN_TECHNICAL_SCORE = 72.0
    MIN_NEURAL_CONFIDENCE = 75.0
    MIN_NEURAL_ENTRY_CONFIDENCE = 80.0
    MIN_NEURAL_PRIORITY_CONFIDENCE = 75.0
    SELL_MIN_NEURAL_CONFIDENCE = 75.0
    SELL_MIN_COMBINED_SCORE = 88.0
    SATURATED_SCORE_THRESHOLD = 94.0
    SATURATED_SCORE_MIN_NEURAL = 88.0
    MIN_COMBINED_SCORE = 88.0
    MIN_ATR_PCT = 0.1
    MIN_ATR_PCT_PRIORITY = 0.05
    MIN_ADX_PRIORITY = 14.0
    MIN_VOLUME_RATIO = 1.1
    IDEAL_VOLUME_RATIO = 1.35
    SCAN_MIN_VOLUME_PRIORITY = 0.99
    MIN_RR = 0.9
    MIN_TARGET_PCT = 0.5
    MIN_ADX = 15.0
    HIGH_VOL_ATR_TRIGGER = 1.2
    HIGH_VOL_VOLUME_RATIO = 1.0
    HIGH_VOL_MIN_ADX = 22.0
    ALTCOIN_MIN_TECHNICAL_SCORE = 75.0
    ALTCOIN_MIN_COMBINED_SCORE = 90.0
    ALTCOIN_MIN_VOLUME_RATIO = 1.5
    MICRO_CAP_PRICE_THRESHOLD = 0.05
    MICRO_CAP_MIN_COMBINED_SCORE = 97.0
    RSI_OVERBOUGHT_BLOCK = 68.0
    RSI_OVERSOLD_BLOCK = 32.0
    MIN_SCORE_FOR_EVICTION = 80.0
    BLUE_CHIP_PAIRS = frozenset({'BTCUSDT', 'ETHUSDT', 'SOLUSDT', 'NEARUSDT', 'INJUSDT', 'SUIUSDT', 'BNBUSDT', 'ADAUSDT'})

    def classify_pair_tier(self, symbol: str, price: Optional[float]=None) -> str:
        """Clasifica por símbolo/precio usando la lista bluechip configurada en la instancia."""
        normalized = str(symbol or '').upper()
        pairs = getattr(self, 'BLUE_CHIP_PAIRS', self.BLUE_CHIP_PAIRS)
        if normalized in pairs:
            return 'blue_chip'
        try:
            if price is not None and float(price) < self.MICRO_CAP_PRICE_THRESHOLD:
                return 'microcap'
        except (TypeError, ValueError):
            pass
        return 'altcoin'

    def __init__(self):
        self.extractor = FeatureExtractor()
        self.technical = TechnicalAnalyzer()
        self.neural = NeuralEngine()
        self.diagnostics = SignalDiagnostics()
        self.ALLOW_TECHNICAL = False
        self.active_signal: Optional[TradeSignal] = None
        self._lock = threading.Lock()
        logger.info(f"TradingEngine listo | Neural={('OK' if self.neural.ready else 'OFF')}")

    def configure_from_config(self, cfg: Dict[str, Any]) -> None:
        """Aplica umbrales de calidad sin permitir valores inseguros o extremos.
        Pisos calibrados (v36.2.2.90-post): coherentes con evidencia de bot.log
        1728 SKIP / 0 señales. Se mantienen calidad en Neural/Combined/RR."""
        self.MIN_TECHNICAL_SCORE = max(65.0, min(95.0, float(cfg.get('engine_min_technical_score', self.MIN_TECHNICAL_SCORE))))
        self.MIN_COMBINED_SCORE = max(78.0, min(99.0, float(cfg.get('engine_min_combined_score', self.MIN_COMBINED_SCORE))))
        self.MIN_VOLUME_RATIO = max(0.4, min(5.0, float(cfg.get('engine_min_volume_ratio', self.MIN_VOLUME_RATIO))))
        self.MIN_ADX = max(12.0, min(50.0, float(cfg.get('engine_min_adx', self.MIN_ADX))))
        self.MIN_RR = max(0.5, min(8.0, float(cfg.get('engine_min_rr', self.MIN_RR))))
        self.MIN_TARGET_PCT = max(0.3, min(50.0, float(cfg.get('engine_min_target_pct', self.MIN_TARGET_PCT))))
        _min_nn_floor = 0.0 if bool(cfg.get('_allow_zero_neural', False)) else 55.0
        self.MIN_NEURAL_ENTRY_CONFIDENCE = max(_min_nn_floor, min(99.0, float(cfg.get('engine_min_neural_confidence', self.MIN_NEURAL_ENTRY_CONFIDENCE))))
        self.MIN_NEURAL_PRIORITY_CONFIDENCE = max(_min_nn_floor, min(99.0, float(cfg.get('engine_min_neural_priority', self.MIN_NEURAL_PRIORITY_CONFIDENCE))))
        self.REQUIRE_NEURAL_ALIGNMENT = bool(cfg.get('require_neural_alignment', True))
        self.REJECT_NEURAL_NEUTRAL = bool(cfg.get('reject_neural_neutral', True))
        self.RSI_PRIORITY_FILTER_ENABLED = bool(cfg.get('rsi_priority_filter_enabled', True))
        self.SCAN_MIN_VOLUME_PRIORITY = max(0.3, min(2.0, float(cfg.get('engine_min_volume_ratio', self.MIN_VOLUME_RATIO)) * 0.9))
        self.SELL_MIN_COMBINED_SCORE = max(82.0, min(99.0, float(cfg.get('sell_min_score', self.SELL_MIN_COMBINED_SCORE))))
        self.ALTCOIN_MIN_COMBINED_SCORE = max(85.0, min(99.0, float(cfg.get('engine_altcoin_min_combined_score', self.ALTCOIN_MIN_COMBINED_SCORE))))
        self.ALTCOIN_MIN_VOLUME_RATIO = max(0.4, min(5.0, float(cfg.get('engine_altcoin_min_volume_ratio', self.ALTCOIN_MIN_VOLUME_RATIO))))
        self.ALTCOIN_MIN_TECHNICAL_SCORE = max(65.0, min(95.0, float(cfg.get('engine_altcoin_min_technical_score', self.ALTCOIN_MIN_TECHNICAL_SCORE))))
        self.HIGH_VOL_ATR_TRIGGER = max(0.2, min(5.0, float(cfg.get('engine_high_vol_atr_trigger', self.HIGH_VOL_ATR_TRIGGER))))
        self.HIGH_VOL_VOLUME_RATIO = max(0.4, min(5.0, float(cfg.get('engine_high_vol_volume_ratio', self.HIGH_VOL_VOLUME_RATIO))))
        self.HIGH_VOL_MIN_ADX = max(12.0, min(50.0, float(cfg.get('engine_high_vol_min_adx', self.HIGH_VOL_MIN_ADX))))
        self.ALTCOIN_MIN_NEURAL_CONFIDENCE = max(_min_nn_floor, min(99.0, float(cfg.get('engine_altcoin_min_neural_confidence', 90.0))))
        self.ALTCOIN_TP1_R = max(1.15, min(4.0, float(cfg.get('altcoin_tp1_r_multiple', 1.25))))
        self.BLUECHIP_TP1_R = max(1.15, min(4.0, float(cfg.get('bluechip_tp1_r_multiple', 1.35))))
        self.BLUECHIP_PAIRS = set((str(x).upper() for x in cfg.get('bluechip_pairs', ['BTCUSDT', 'ETHUSDT', 'BNBUSDT'])))
        self.BLUE_CHIP_PAIRS = frozenset(self.BLUECHIP_PAIRS)
        self.TRADING_MODE = str(cfg.get('trading_mode', 'DEMO')).upper()
        self.EXECUTION_BACKEND = str(cfg.get('demo_execution_backend', 'EXCHANGE')).upper()
        self.ANALYSIS_MODE=str(cfg.get('signal_analysis_mode','TECHNICAL')).upper()
        self.ALLOW_TECHNICAL=self.ANALYSIS_MODE=='TECHNICAL'
        self.strategy_id='TECHNICAL_V1'
        self.DEFAULT_SLIPPAGE_PCT = float(cfg.get('default_slippage_pct', 0.1))
        self.MIN_TP1_COST_MULTIPLE = float(cfg.get('min_tp1_cost_multiple', 3.0))
        self.MTF_NEUTRAL_PENALTY = float(cfg.get('macro_penalty_neutral', 8.0))
        logger.info('TradingEngine thresholds | tech=%.1f combined=%.1f neural=%.1f vol=%.2fx adx=%.1f rr=%.2f target=%.2f%%', self.MIN_TECHNICAL_SCORE, self.MIN_COMBINED_SCORE, self.MIN_NEURAL_ENTRY_CONFIDENCE, self.MIN_VOLUME_RATIO, self.MIN_ADX, self.MIN_RR, self.MIN_TARGET_PCT)

    def _reject(self, symbol, market_type, code, reason):
        self.diagnostics.record(symbol, market_type, code, reason)
        return None

    @_timed_analyze
    def analyze(self, symbol: str, df: pd.DataFrame, market_type: str='SPOT', skip_lock_check: bool=False, df_15m: Optional[pd.DataFrame]=None, df_1h: Optional[pd.DataFrame]=None) -> Optional[TradeSignal]:
        if not skip_lock_check:
            with self._lock:
                if self.active_signal is not None:
                    return self._reject(symbol, market_type, 'ENGINE_REJECT', 'Motor ocupado o datos/niveles insuficientes')
        if market_type not in {'SPOT', 'FUTURES'}:
            return self._reject(symbol, market_type, 'INVALID_MARKET', 'Mercado inválido')
        try:
            df = validate_ohlcv(df, '5m', min_bars=200)
        except MarketDataError as exc:
            return self._reject(symbol, market_type, 'INVALID_DATA', str(exc))
        mon = get_monitor()
        try:
            with latency.span('analyze.technical_metrics'):
                price = float(df['close'].iloc[-1])
                if price <= 0:
                    return self._reject(symbol, market_type, 'ENGINE_REJECT', 'Motor ocupado o datos/niveles insuficientes')
                atr = self.technical.get_atr(df)
                atr_pct = atr / price * 100
                adx_now = self.technical.get_adx(df)
                vol_ratio = self.technical.get_volume_ratio(df)
            pair_tier = self.classify_pair_tier(symbol, price)
            is_altcoin = pair_tier in {'altcoin', 'microcap'}
            priority_pair = pair_tier == 'blue_chip'
            is_microcap = pair_tier == 'microcap'
            if priority_pair:
                regime = 'PRIORITY_SNIPER'
                atr_threshold = self.MIN_ATR_PCT_PRIORITY
                adx_threshold = self.MIN_ADX_PRIORITY
                vol_min = self.SCAN_MIN_VOLUME_PRIORITY
                min_tech = self.MIN_TECHNICAL_SCORE
            elif atr_pct < 0.08:
                regime = 'LOW_VOLATILITY'
                atr_threshold = 0.015
                adx_threshold = 16.0
                vol_min = 1.1
                min_tech = 68.0 if not is_altcoin else 78.0
                logger.info(f'[REGIME] 📉 {symbol} en Baja Volatilidad (ATR={atr_pct:.3f}%): umbrales adaptados para capturar micro-tendencias.')
            elif atr_pct > self.HIGH_VOL_ATR_TRIGGER:
                regime = 'HIGH_VOLATILITY'
                atr_threshold = 0.15
                adx_threshold = self.HIGH_VOL_MIN_ADX
                vol_min = self.HIGH_VOL_VOLUME_RATIO
                min_tech = 70.0 if not is_altcoin else 82.0
                logger.info(f'[REGIME] ⚡ {symbol} en Alta Volatilidad (ATR={atr_pct:.3f}%): umbrales reforzados contra latigazos.')
            else:
                regime = 'NORMAL_TRENDING'
                atr_threshold = self.MIN_ATR_PCT
                adx_threshold = self.MIN_ADX
                vol_min = self.MIN_VOLUME_RATIO if not is_altcoin else self.ALTCOIN_MIN_VOLUME_RATIO
                min_tech = self.MIN_TECHNICAL_SCORE if not is_altcoin else self.ALTCOIN_MIN_TECHNICAL_SCORE
            if atr_pct < atr_threshold:
                logger.info(f'[SKIP] {symbol} [{regime}] ATR demasiado bajo ({atr_pct:.3f}% < {atr_threshold}%)')
                return self._reject(symbol, market_type, 'ATR_LOW', f'[SKIP] {symbol} [{regime}] ATR demasiado bajo ({atr_pct:.3f}% < {atr_threshold}%)')
            if adx_now < adx_threshold:
                logger.info(f'[SKIP] {symbol} [{regime}] ADX bajo ({adx_now:.1f} < {adx_threshold}) — mercado ranging')
                return self._reject(symbol, market_type, 'ADX_LOW', f'[SKIP] {symbol} [{regime}] ADX bajo ({adx_now:.1f} < {adx_threshold}) — mercado ranging')
            if vol_ratio < vol_min:
                logger.info(f'[SKIP] {symbol} [{regime}] Volumen bajo ({vol_ratio:.2f}x < {vol_min}x)')
                return self._reject(symbol, market_type, 'VOLUME_LOW', f'[SKIP] {symbol} [{regime}] Volumen bajo ({vol_ratio:.2f}x < {vol_min}x)')
            with latency.span('analyze.technical'):
                tech_bias, tech_score, tech_conditions = self.technical.analyze(df, priority=priority_pair)
            if mon:
                mon.tecnico_resultado(symbol, market_type, tech_bias, tech_score, tech_conditions)
            if tech_bias == 'NEUTRAL':
                logger.info(f'[SKIP] {symbol} Bias NEUTRAL (score={tech_score:.1f} condiciones={len(tech_conditions)})')
                return self._reject(symbol, market_type, 'TECH_NEUTRAL', f'[SKIP] {symbol} Bias NEUTRAL (score={tech_score:.1f} condiciones={len(tech_conditions)})')
            snap_5m = {'bias': tech_bias, 'score': float(tech_score or 0.0), 'adx': float(adx_now or 0.0), 'ok': True}
            with latency.span('analyze.mtf_resample'):
                _df15 = df_15m if df_15m is not None else self.technical.resample_ohlcv(df, '15min')
                _df1h = df_1h if df_1h is not None else self.technical.resample_ohlcv(df, '1h')
                as_of = pd.Timestamp(df.attrs['last_bar_close'])
                try:
                    _df15 = validate_ohlcv(_df15, '15m', now=as_of, min_bars=30)
                    _df1h = validate_ohlcv(_df1h, '1h', now=as_of, min_bars=30)
                except MarketDataError as exc:
                    return self._reject(symbol, market_type, 'MTF_DATA', str(exc))
            with latency.span('analyze.mtf_snapshot'):
                snap_15m = self.technical.tf_snapshot(_df15, min_bars=30)
                snap_1h = self.technical.tf_snapshot(_df1h, min_bars=30)
            mtf_aligned = False
            mtf_score = float(snap_5m['score'])
            mtf_notes: List[str] = []
            from signal_integrity import validate_mtf_direction
            snapshots = {'5m': snap_5m, '15m': snap_15m, '1h': snap_1h}
            with latency.span('analyze.mtf_validate'):
                _mtf_ok, _mtf_reason = validate_mtf_direction('BUY' if tech_bias == 'BULLISH' else 'SELL', snapshots, require_all=False)
            if not _mtf_ok:
                logger.info(f"[MTF-SKIP] {symbol} señal descartada por falta de alineación 5m/15m/1h: {_mtf_reason} | 5m={snap_5m.get('bias')} 15m={snap_15m.get('bias')} 1h={snap_1h.get('bias')}")
                return self._reject(symbol, market_type, 'MTF_CONFLICT', f"[MTF-SKIP] {symbol} señal descartada por falta de alineación 5m/15m/1h: {_mtf_reason} | 5m={snap_5m.get('bias')} 15m={snap_15m.get('bias')} 1h={snap_1h.get('bias')}")
            mtf_aligned = True
            _expected_bias = tech_bias
            confirming = [snapshots[tf] for tf in ('15m', '1h') if snapshots[tf].get('bias') == _expected_bias]
            _confirms = len(confirming)
            mtf_score = sum([float(tech_score)] + [float(x['score']) for x in confirming]) / (1 + _confirms)
            mtf_partial_penalty = float(getattr(self, 'MTF_NEUTRAL_PENALTY', 8.0)) if _confirms < 2 else 0.0
            mtf_score = max(0, mtf_score - mtf_partial_penalty)
            if mtf_partial_penalty:
                mtf_notes.append(f'MTF parcial: un HTF neutral, penalización única {mtf_partial_penalty:g}')
            mtf_notes.append(f"MTF 5m={snap_5m['bias']}({snap_5m['score']:.0f}) 15m={snap_15m['bias']}({snap_15m['score']:.0f}/ADX{snap_15m['adx']:.0f}) 1h={snap_1h['bias']}({snap_1h['score']:.0f}/ADX{snap_1h['adx']:.0f}) aligned={mtf_aligned}")
            logger.info(f'[MTF] {symbol} | {mtf_notes[-1]}')
            if tech_score < min_tech:
                logger.info(f'[SKIP] {symbol} [{regime}] Score técnico bajo ({tech_score:.1f} < {min_tech})')
                return self._reject(symbol, market_type, 'TECH_SCORE', f'[SKIP] {symbol} [{regime}] Score técnico bajo ({tech_score:.1f} < {min_tech})')
            try:
                _close_ff = df['close'].astype(float)
                _delta_ff = _close_ff.diff()
                _gain_ff = _delta_ff.clip(lower=0).rolling(14).mean()
                _loss_ff = (-_delta_ff.clip(upper=0)).rolling(14).mean()
                rsi_entry = float((100 - 100 / (1 + _gain_ff / (_loss_ff + 1e-10))).clip(0, 100).iloc[-1])
                rsi_block = bool(getattr(self, 'RSI_PRIORITY_FILTER_ENABLED', True))
                if tech_bias == 'BULLISH' and rsi_entry > self.RSI_OVERBOUGHT_BLOCK:
                    if rsi_block:
                        logger.info(f'[SKIP] {symbol} RSI sobrecomprado ({rsi_entry:.1f}) — BUY bloqueado')
                        return self._reject(symbol, market_type, 'RSI_GATE', f'[SKIP] {symbol} RSI sobrecomprado ({rsi_entry:.1f}) — BUY bloqueado')
                    logger.info(f'[RSI-WARN] {symbol} RSI sobrecomprado ({rsi_entry:.1f}) — prioridad continúa por tendencia técnica')
                if tech_bias == 'BEARISH' and rsi_entry < self.RSI_OVERSOLD_BLOCK:
                    if rsi_block:
                        logger.info(f'[SKIP] {symbol} RSI sobrevendido ({rsi_entry:.1f}) — SELL bloqueado')
                        return self._reject(symbol, market_type, 'RSI_GATE', f'[SKIP] {symbol} RSI sobrevendido ({rsi_entry:.1f}) — SELL bloqueado')
                    logger.info(f'[RSI-WARN] {symbol} RSI sobrevendido ({rsi_entry:.1f}) — prioridad continúa por tendencia técnica')
            except Exception:
                pass
            try:
                _c = df['close'].astype(float)
                _o = df['open'].astype(float)
                _v = df['volume'].astype(float) if 'volume' in df.columns else None
                last_close = float(_c.iloc[-1])
                last_open = float(_o.iloc[-1])
                prev_close = float(_c.iloc[-2]) if len(_c) >= 2 else last_close
                body = last_close - last_open
                ema20 = float(_c.ewm(span=20, adjust=False).mean().iloc[-1])
                vol_ok = True
                if _v is not None and len(_v) >= 20:
                    vol_ma = float(_v.tail(20).mean())
                    vol_ok = vol_ma <= 0 or float(_v.iloc[-1]) >= vol_ma * 0.85
                _has_pullback_trigger = any((any((tok in p for tok in ('Engulfing', 'Pin Bar', 'G3V', 'Morning Star', 'Evening Star', 'Barrido'))) for p in tech_conditions))
                if tech_bias == 'BULLISH':
                    ema200_ref = float(_c.ewm(span=200, adjust=False).mean().iloc[-1])
                    if _has_pullback_trigger:
                        mom_ok = last_close >= ema200_ref * 0.995 and vol_ok
                    else:
                        mom_ok = last_close >= ema20 * 0.997 and last_close >= prev_close * 0.9995 and (body >= -abs(last_close) * 0.0005) and vol_ok
                else:
                    ema200_ref = float(_c.ewm(span=200, adjust=False).mean().iloc[-1])
                    if _has_pullback_trigger:
                        mom_ok = last_close <= ema200_ref * 1.005 and vol_ok
                    else:
                        mom_ok = last_close <= ema20 * 1.003 and last_close <= prev_close * 1.0005 and (body <= abs(last_close) * 0.0005) and vol_ok
                if not mom_ok:
                    logger.info(f'[SKIP] {symbol} sin momentum de confirmación (bias={tech_bias} close={last_close:.6f} ema20={ema20:.6f} body={body:.6f})')
                    return self._reject(symbol, market_type, 'MOMENTUM', f'[SKIP] {symbol} sin momentum de confirmación (bias={tech_bias} close={last_close:.6f} ema20={ema20:.6f} body={body:.6f})')
            except Exception as _mom_err:
                return self._reject(symbol, market_type, 'MOMENTUM_ERROR', str(_mom_err))
            neural_usable = getattr(self,'ANALYSIS_MODE','NEURAL')=='NEURAL' and bool(self.neural.ready) and bool(getattr(self.neural, 'entry_eligible', self.neural.ready)) and (getattr(self.neural, 'checkpoint_market', market_type) in {'', market_type})
            analysis_mode = 'NEURAL' if neural_usable else 'TECHNICAL'
            if not neural_usable and (not self.ALLOW_TECHNICAL):
                return self._reject(symbol, market_type, 'NEURAL_UNAVAILABLE', getattr(self.neural, 'health_reason', 'Modelo no disponible/operativo'))
            neural_bias, neural_conf = ('NEUTRAL', 0.0)
            STRONG_CONFLICT_THRESHOLD = 70.0
            if neural_usable:
                with latency.span('analyze.features'):
                    features = self.extractor.calculate_versioned(df, getattr(self.neural, 'feature_version', 1))
                with latency.span('analyze.neural'):
                    neural_bias, neural_conf = self.neural.predict(features, symbol=symbol, market_type=market_type, bar_id=df.attrs['last_bar_open'])
            if atr > 0:
                atr_col = df.get('atr')
                if atr_col is not None:
                    atr_col = pd.to_numeric(atr_col, errors='coerce').dropna()
                    atr_avg = float(atr_col.tail(20).mean()) if len(atr_col) else 0.0
                    atr_last = float(atr_col.iloc[-1]) if len(atr_col) else atr
                else:
                    atr_series = self.technical.get_atr_series(df, period=14)
                    if atr_series is not None and len(atr_series.dropna()) >= 20:
                        atr_last = float(atr_series.iloc[-1])
                        atr_avg = float(atr_series.tail(20).mean())
                    else:
                        atr_last = atr
                        atr_avg = atr
                if atr_avg > 0 and atr_last > atr_avg * 2.0:
                    logger.info(f'🚫 [ATR-SPIKE] {symbol}: Volatilidad extrema detectada. Entrada suspendida.')
                    return self._reject(symbol, market_type, 'ATR_SPIKE', f'🚫 [ATR-SPIKE] {symbol}: Volatilidad extrema detectada. Entrada suspendida.')
            if mon:
                mon.ia_prediccion(symbol, neural_bias, neural_conf, self.neural.ready)
            if neural_usable:
                required_neural = self.MIN_NEURAL_PRIORITY_CONFIDENCE if priority_pair else self.MIN_NEURAL_ENTRY_CONFIDENCE
                _sym_u = str(symbol or '').upper()
                _blue = set(getattr(self, 'BLUECHIP_PAIRS', {'BTCUSDT', 'ETHUSDT', 'BNBUSDT'}))
                if _sym_u not in _blue:
                    required_neural = max(required_neural, float(getattr(self, 'ALTCOIN_MIN_NEURAL_CONFIDENCE', 90.0)))
                if os.getenv('NEURAL_AUTO_THRESHOLDS', '1').strip().lower() not in {'0', 'false', 'no', 'off'}:
                    _tier_thr = 'blue_chip' if _sym_u in _blue else 'microcap' if is_microcap else 'altcoin'
                    _suggested = self.neural.suggest_min_confidence(_tier_thr)
                    if _suggested is not None:
                        required_neural = max(required_neural, _suggested)
                if neural_conf < required_neural:
                    logger.info(f'[SKIP] {symbol} confianza neural insuficiente ({neural_conf:.1f} < {required_neural:.1f})')
                    return self._reject(symbol, market_type, 'NEURAL_CONFIDENCE', f'[SKIP] {symbol} confianza neural insuficiente ({neural_conf:.1f} < {required_neural:.1f})')
                opposite_bias = 'BEARISH' if tech_bias == 'BULLISH' else 'BULLISH'
                _nb = str(neural_bias or '').upper()
                _tb = str(tech_bias or '').upper()
                aligned_dir = _tb == 'BULLISH' and _nb in ('BULLISH', 'BUY') or (_tb == 'BEARISH' and _nb in ('BEARISH', 'SELL'))
                if aligned_dir and neural_conf >= max(55.0, float(getattr(self, 'MIN_NEURAL_ENTRY_CONFIDENCE', 55.0)) * 0.9):
                    combined_score = tech_score * 0.5 + neural_conf * 0.5
                    alignment_score = 100.0
                    alineados = True
                    if neural_conf > 90.0 and tech_score > 85.0:
                        combined_score = min(100.0, combined_score + 5.0)
                elif neural_bias == opposite_bias and neural_conf > STRONG_CONFLICT_THRESHOLD:
                    logger.info(f'[SKIP] {symbol} IA se opone: técnico={tech_bias} IA={neural_bias}')
                    if mon:
                        mon.confluencia(symbol, tech_bias, neural_bias, False, tech_score)
                    return self._reject(symbol, market_type, 'NEURAL_OPPOSED', f'[SKIP] {symbol} IA se opone: técnico={tech_bias} IA={neural_bias}')
                else:
                    require_align = bool(getattr(self, 'REQUIRE_NEURAL_ALIGNMENT', True))
                    if require_align or _nb in ('NEUTRAL', 'NONE', 'UNKNOWN', ''):
                        logger.info(f'[SKIP] {symbol} sin alineación neural-técnico (tech={tech_bias} neural={neural_bias} conf={neural_conf:.1f}) — calidad')
                        if mon:
                            mon.confluencia(symbol, tech_bias, neural_bias, False, tech_score)
                        return self._reject(symbol, market_type, 'NEURAL_ALIGNMENT', f'[SKIP] {symbol} sin alineación neural-técnico (tech={tech_bias} neural={neural_bias} conf={neural_conf:.1f}) — calidad')
                    combined_score = max(0.0, tech_score - 15.0)
                    alignment_score = 35.0
                    alineados = False
            else:
                neural_bias = 'NEUTRAL'
                neural_conf = 0.0
                combined_score = tech_score * 0.7 + mtf_score * 0.3
                alignment_score = 0.0
                alineados = False
            if mon:
                mon.confluencia(symbol, tech_bias, neural_bias, alineados, combined_score)
            if is_microcap:
                min_combined = self.MICRO_CAP_MIN_COMBINED_SCORE
                tier_label = 'micro-cap'
            elif is_altcoin:
                if price < self.MICRO_CAP_PRICE_THRESHOLD:
                    min_combined = self.MICRO_CAP_MIN_COMBINED_SCORE
                    tier_label = 'micro-cap'
                else:
                    min_combined = self.ALTCOIN_MIN_COMBINED_SCORE
                    tier_label = 'altcoin'
            else:
                min_combined = self.MIN_COMBINED_SCORE
                tier_label = 'priority'
            if neural_usable and combined_score >= self.SATURATED_SCORE_THRESHOLD and (neural_conf < self.SATURATED_SCORE_MIN_NEURAL):
                logger.info(f'[SKIP] {symbol} score saturado sin confirmación neural ({combined_score:.1f}, neural={neural_conf:.1f})')
                return self._reject(symbol, market_type, 'SATURATED_SCORE', f'[SKIP] {symbol} score saturado sin confirmación neural ({combined_score:.1f}, neural={neural_conf:.1f})')
            if not mtf_aligned and combined_score > 94.0:
                logger.info(f'[MTF-CAP] {symbol} combined {combined_score:.1f}→94.0 (sin mtf_aligned)')
                combined_score = 94.0
            if neural_usable and bool(getattr(self, 'REJECT_NEURAL_NEUTRAL', True)) and isinstance(neural_bias, str) and (neural_bias.upper() in ('NEUTRAL', 'NONE', 'UNKNOWN', '')):
                logger.info(f'[SKIP] {symbol} neural NEUTRAL — entrada bloqueada (calidad v37.1, hard gate)')
                return self._reject(symbol, market_type, 'NEURAL_NEUTRAL', f'[SKIP] {symbol} neural NEUTRAL — entrada bloqueada (calidad v37.1, hard gate)')
            if tech_bias == 'BEARISH':
                if neural_bias == 'BULLISH' and neural_conf > STRONG_CONFLICT_THRESHOLD:
                    logger.info(f'[SKIP] {symbol} SELL rechazado: IA fuertemente alcista (bias={neural_bias}, conf={neural_conf:.1f})')
                    return self._reject(symbol, market_type, 'SHORT_CONFLICT', f'[SKIP] {symbol} SELL rechazado: IA fuertemente alcista (bias={neural_bias}, conf={neural_conf:.1f})')
                min_combined = max(min_combined, self.SELL_MIN_COMBINED_SCORE)
            if combined_score < min_combined:
                logger.info(f'[SKIP] {symbol} Score combinado {tier_label} bajo ({combined_score:.1f} < {min_combined})')
                return self._reject(symbol, market_type, 'COMBINED_SCORE', f'[SKIP] {symbol} Score combinado {tier_label} bajo ({combined_score:.1f} < {min_combined})')
            if regime == 'LOW_VOLATILITY':
                atr_multiplier = 2.6
            elif regime == 'HIGH_VOLATILITY':
                atr_multiplier = 1.9
            elif regime == 'PRIORITY_SNIPER':
                atr_multiplier = 1.7
            else:
                atr_multiplier = 2.2
            is_buy = tech_bias == 'BULLISH'
            direction = SignalDirection.BUY if is_buy else SignalDirection.SELL
            _tick = None
            _client = getattr(self, 'client', None) or getattr(self, 'binance', None)
            if _client is not None and hasattr(_client, 'get_tick_size'):
                try:
                    _tick = _client.get_tick_size(symbol)
                except Exception:
                    _tick = None
            risk_out = build_risk_levels_decimal(price, atr, is_buy=is_buy, market_type=market_type, regime=regime, is_altcoin=is_altcoin, atr_multiplier=atr_multiplier, min_target_pct=self.MIN_TARGET_PCT, min_rr=self.MIN_RR, tick_size=_tick, symbol=symbol, altcoin_tp1_r=getattr(self, 'ALTCOIN_TP1_R', 1.25), bluechip_tp1_r=getattr(self, 'BLUECHIP_TP1_R', 1.35))
            if risk_out is None:
                return self._reject(symbol, market_type, 'ENGINE_REJECT', 'Motor ocupado o datos/niveles insuficientes')
            if risk_out.get('_reject') == 'target':
                logger.info(f"[SKIP] {symbol} objetivo insuficiente ({risk_out['target_pct']:.4f}% < {risk_out['min_target_pct']:.2f}%)")
                return self._reject(symbol, market_type, 'TARGET_LOW', f"[SKIP] {symbol} objetivo insuficiente ({risk_out['target_pct']:.4f}% < {risk_out['min_target_pct']:.2f}%)")
            if risk_out.get('_reject') == 'rr':
                logger.info(f"[SKIP] {symbol} R/R insuficiente ({risk_out['rr']:.2f} < {risk_out['min_rr']})")
                return self._reject(symbol, market_type, 'RR_LOW', f"[SKIP] {symbol} R/R insuficiente ({risk_out['rr']:.2f} < {risk_out['min_rr']})")
            stop_loss = risk_out['stop_loss']
            tp1 = risk_out['tp1']
            tp2 = risk_out['tp2']
            take_profit = risk_out['take_profit']
            sl_dist = risk_out['sl_dist']
            sl_pct = risk_out['sl_pct']
            rr = risk_out['rr']
            target_pct = risk_out['target_pct']
            levels_valid = is_buy and stop_loss < price < tp1 <= tp2 <= take_profit or (not is_buy and take_profit <= tp2 <= tp1 < price < stop_loss)
            if not levels_valid:
                logger.error('[RISK-LEVELS-INVALID] %s %s entry=%.10g sl=%.10g tp1=%.10g tp2=%.10g tp3=%.10g', symbol, 'BUY' if is_buy else 'SELL', price, stop_loss, tp1, tp2, take_profit)
                return self._reject(symbol, market_type, 'INVALID_LEVELS', '[RISK-LEVELS-INVALID] %s %s entry=%.10g sl=%.10g tp1=%.10g tp2=%.10g tp3=%.10g')
            from cost_gate import tp1_covers_costs
            fee_rate = 0.0005 if market_type == 'FUTURES' else 0.001
            cost_ok, cost_reason = tp1_covers_costs(entry=price, tp1=tp1, side=direction.value, fee_rate=fee_rate, slippage_pct=getattr(self, 'DEFAULT_SLIPPAGE_PCT', 0.1), multiple=getattr(self, 'MIN_TP1_COST_MULTIPLE', 3.0))
            if not cost_ok:
                return self._reject(symbol, market_type, 'COST_GATE', cost_reason)
            logger.info(f"[ATR-RISK] {symbol} [{regime}] ATR={atr:.8f} ({atr_pct:.3f}%) mult={atr_multiplier:.2f} SL_dist={sl_dist:.8f} ({sl_pct:.2f}%) RR={rr:.2f} TP1={tp1:.8f} TP2={tp2:.8f} TP3={take_profit:.8f} tick={risk_out.get('tick_size')} target={risk_out.get('target_pct_exact')}")
            if combined_score >= 80.0:
                strength = SignalStrength.CONFIRMADA
            elif combined_score >= 70.0:
                strength = SignalStrength.DESTACADA
            else:
                strength = SignalStrength.WEAK
            if pair_tier == 'blue_chip':
                exec_mode = 'SNIPER'
                if combined_score >= 90.0:
                    sniper_pullback = atr * 0.1
                elif combined_score >= 85.0:
                    sniper_pullback = atr * 0.2
                else:
                    sniper_pullback = atr * 0.3
                if direction == SignalDirection.BUY:
                    sniper_limit_price = price - sniper_pullback
                else:
                    sniper_limit_price = price + sniper_pullback
                if direction == SignalDirection.BUY:
                    sniper_limit_price = max(stop_loss + 1e-08, min(sniper_limit_price, price))
                else:
                    sniper_limit_price = min(stop_loss - 1e-08, max(sniper_limit_price, price))
            else:
                exec_mode = 'SCALPER'
                sniper_limit_price = 0.0
            prob = min(99.0, max(0.0, combined_score))
            if not isinstance(neural_bias, str) or neural_bias.strip().upper() in ('', 'NONE', 'UNKNOWN'):
                neural_bias = 'NEUTRAL'
            signal = TradeSignal(symbol=symbol, direction=direction, strength=strength, entry_price=price, stop_loss=stop_loss, take_profit=take_profit, risk_reward=rr, neural_confidence=neural_conf, neural_bias=neural_bias, technical_confidence=tech_score, alignment_score=alignment_score, combined_score=combined_score, conditions=tech_conditions + mtf_notes if mtf_notes else tech_conditions, market_type=market_type, atr=atr, volume_ratio=vol_ratio, tp1=tp1, tp2=tp2, execution_mode=exec_mode, sniper_limit_price=sniper_limit_price, tf_5m_bias=snap_5m.get('bias', tech_bias), tf_5m_score=float(snap_5m.get('score', tech_score) or 0), tf_5m_adx=float(snap_5m.get('adx', adx_now) or 0), tf_15m_bias=str(snap_15m.get('bias', '') or ''), tf_15m_score=float(snap_15m.get('score', 0) or 0), tf_15m_adx=float(snap_15m.get('adx', 0) or 0), tf_1h_bias=str(snap_1h.get('bias', '') or ''), tf_1h_score=float(snap_1h.get('score', 0) or 0), tf_1h_adx=float(snap_1h.get('adx', 0) or 0), mtf_score=float(mtf_score or 0), mtf_aligned=bool(mtf_aligned), probability_pct=prob, analysis_mode=analysis_mode, model_id=getattr(self.neural,'model_id','') if analysis_mode=='NEURAL' else self.strategy_id, source_interval='5m', bar_open_time=df.attrs['last_bar_open'], bar_close_time=df.attrs['last_bar_close'], tf_15m_closed_at=_df15.attrs['last_bar_close'], tf_1h_closed_at=_df1h.attrs['last_bar_close'], signal_id=f"{market_type}:{symbol}:{direction.value}:{df.attrs['last_bar_open']}", mtf_validated=True, mtf_partial_penalty=mtf_partial_penalty)
            if mon:
                mon.info('TradingEngine', f'Nueva señal para {symbol}: {direction.value} ({strength.value}) | Score: {combined_score:.1f}')
            self.diagnostics.record(symbol, market_type, 'ENGINE_CANDIDATE', 'Candidato validado', status='CANDIDATE', analysis_mode=analysis_mode, combined_score=combined_score, signal_id=signal.signal_id)
            return signal
        except Exception as e:
            logger.error(f'Error en el ciclo de análisis del motor principal: {e}')
            if mon:
                mon.error('TradingEngine', 'Error en análisis', str(e))
            return self._reject(symbol, market_type, 'ANALYSIS_ERROR', f'Error en el ciclo de análisis del motor principal: {e}')

    def analyze_no_lock(self, symbol: str, df: pd.DataFrame, market_type: str='SPOT', df_15m: Optional[pd.DataFrame]=None, df_1h: Optional[pd.DataFrame]=None) -> Optional[TradeSignal]:
        return self.analyze(symbol, df, market_type, skip_lock_check=True, df_15m=df_15m, df_1h=df_1h)

    def set_active_signal(self, signal: Optional[TradeSignal]):
        with self._lock:
            self.active_signal = signal

    def clear_active_signal(self):
        with self._lock:
            self.active_signal = None

    def get_active_signal(self) -> Optional[TradeSignal]:
        with self._lock:
            return self.active_signal

    def clear_signal(self):
        self.clear_active_signal()

    def has_active_signal(self) -> bool:
        with self._lock:
            return self.active_signal is not None

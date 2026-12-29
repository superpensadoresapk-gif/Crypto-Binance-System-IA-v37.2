"""Tests de regresión para las correcciones de la auditoría integral v38."""
from __future__ import annotations

import os
import sys
import time
import unittest
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from trading_engine import (
    CryptoNet,
    SignalDirection,
    SignalStrength,
    TechnicalAnalyzer,
    TradeSignal,
    TradingEngine,
    build_risk_levels_decimal,
)
import train_neural as tn
from risk_manager import CORRELATION_BUCKETS
from strategy.ai_trade_manager import AITradeManager, TradeAction


def _make_ohlcv(n: int = 240, start: float = 100.0, step_pct: float = 0.0005) -> pd.DataFrame:
    rng = np.random.default_rng(123)
    rets = rng.normal(step_pct, 0.004, n)
    close = start * np.exp(np.cumsum(rets))
    open_ = np.roll(close, 1)
    open_[0] = start
    high = np.maximum(open_, close) * 1.003
    low = np.minimum(open_, close) * 0.997
    vol = rng.uniform(500.0, 2000.0, n)
    return pd.DataFrame({
        "timestamp": pd.date_range("2026-06-01", periods=n, freq="5min", tz="UTC"),
        "open": open_,
        "high": high,
        "low": low,
        "close": close,
        "volume": vol,
    })


def _make_signal(symbol: str = "BTCUSDT", execution_mode: str = "SCALPER", prob: float = 90.0) -> TradeSignal:
    return TradeSignal(
        symbol=symbol,
        direction=SignalDirection.BUY,
        strength=SignalStrength.CONFIRMADA,
        entry_price=100.0,
        stop_loss=98.5,
        take_profit=105.0,
        risk_reward=1.33,
        neural_confidence=88.0,
        technical_confidence=88.0,
        alignment_score=90.0,
        combined_score=88.0,
        conditions=["test"],
        market_type="FUTURES",
        neural_bias="BUY",
        atr=1.0,
        volume_ratio=1.5,
        tp1=102.0,
        tp2=103.5,
        probability_pct=prob,
        execution_mode=execution_mode,
    )


class TestBatchNormAndTrainingFixes(unittest.TestCase):
    def test_residual_v2_safe_batchnorm_size1_train(self):
        try:
            import torch
            import torch.nn as nn
        except ImportError:
            self.skipTest("torch no disponible")

        model = CryptoNet(input_size=47, arch="residual_v2")
        bn_layers = [m for m in model.modules() if isinstance(m, nn.BatchNorm1d)]
        self.assertGreaterEqual(len(bn_layers), 5)

        # En modo train(), un batch de tamaño 1 NO debe lanzar ValueError
        model.train()
        x_one = torch.randn(1, 47)
        out_one = model(x_one)
        self.assertEqual(tuple(out_one.shape), (1, 3))

        # Batch normal funciona y actualiza estadísticas de BN sin error
        x_batch = torch.randn(32, 47)
        out_batch = model(x_batch)
        self.assertEqual(tuple(out_batch.shape), (32, 3))

        # En eval(), batch de tamaño 1 funciona idénticamente
        model.eval()
        with torch.no_grad():
            out_eval = model(x_one)
        self.assertEqual(tuple(out_eval.shape), (1, 3))

    def test_make_safe_loader_drops_remainder_1(self):
        try:
            import torch
            from torch.utils.data import TensorDataset
        except ImportError:
            self.skipTest("torch no disponible")

        X = torch.randn(65, 47)
        y = torch.randint(0, 3, (65,))
        ds = TensorDataset(X, y)

        loader = tn._make_safe_loader(ds, batch_size=64, shuffle=False)
        batch_sizes = [len(xb) for xb, _ in loader]
        self.assertEqual(batch_sizes, [64])
        self.assertTrue(all(bs >= 2 for bs in batch_sizes))

        # batch_size=1 se eleva automáticamente a 2 para evitar crash de BN
        loader_bs1 = tn._make_safe_loader(TensorDataset(X[:6], y[:6]), batch_size=1, shuffle=False)
        self.assertTrue(all(len(xb) >= 2 for xb, _ in loader_bs1))

        # < 2 muestras lanza ValueError explícito
        with self.assertRaises(ValueError):
            tn._make_safe_loader(TensorDataset(X[:1], y[:1]), batch_size=64)

    def test_walk_forward_purged_cv_remainder_1_no_crash(self):
        try:
            import torch  # noqa: F401
        except ImportError:
            self.skipTest("torch no disponible")

        df = _make_ohlcv(600)
        X, y, ts = tn.extract_features_and_labels_v2(df, return_timestamps=True)
        res = tn.walk_forward_purged_cv(
            X, y, ts, folds=2, epochs=2, batch_size=64, arch="residual_v2", input_size=47
        )
        self.assertIsInstance(res, list)

    def test_usable_trade_record_accepts_estimated_and_rejects_unknown(self):
        self.assertTrue(tn._is_usable_trade_record({
            "result_class": "WIN", "pnl_accounting_status": "VERIFIED", "pnl_usdt": 5.0,
        }))
        self.assertTrue(tn._is_usable_trade_record({
            "result_class": "LOSS", "pnl_accounting_status": "ESTIMATED", "pnl_usdt": -2.0,
        }))
        self.assertFalse(tn._is_usable_trade_record({
            "result_class": "LOSS", "pnl_accounting_status": "UNKNOWN", "pnl_usdt": 0.0,
        }))
        self.assertFalse(tn._is_usable_trade_record({
            "result_class": "BREAKEVEN", "pnl_accounting_status": "ESTIMATED", "pnl_usdt": 0.0,
        }))


class TestEngineAndRiskFixes(unittest.TestCase):
    def test_g3v_candle_pattern_detection(self):
        ta = TechnicalAnalyzer()
        df_bull = pd.DataFrame({
            "open":  [105.0, 103.0, 102.0],
            "high":  [105.5, 103.2, 104.2],
            "low":   [103.1, 101.9, 101.8],
            "close": [103.2, 102.0, 104.0],
        })
        bias, patterns = ta._candle_patterns(df_bull)
        self.assertEqual(bias, "BULLISH")
        self.assertTrue(any("G3V" in p for p in patterns))

        df_bear = pd.DataFrame({
            "open":  [100.0, 102.0, 103.0],
            "high":  [102.1, 103.1, 103.2],
            "low":   [ 99.9, 101.8, 100.8],
            "close": [101.9, 102.9, 101.0],
        })
        bias_b, patterns_b = ta._candle_patterns(df_bear)
        self.assertEqual(bias_b, "BEARISH")
        self.assertTrue(any("G3V" in p for p in patterns_b))

    def test_atr_spike_filter_triggers_on_real_series(self):
        engine = TradingEngine()
        df = _make_ohlcv(240, start=100.0, step_pct=0.001)
        last_c = float(df["close"].iloc[-2])
        df.loc[df.index[-1], "open"] = last_c
        df.loc[df.index[-1], "high"] = last_c * 1.15
        df.loc[df.index[-1], "low"] = last_c * 0.85
        df.loc[df.index[-1], "close"] = last_c * 1.05
        df.loc[df.index[-1], "volume"] = df["volume"].mean() * 3.0

        sig = engine.analyze("BTCUSDT", df, market_type="FUTURES")
        self.assertIsNone(sig)

    def test_bluechip_pairs_sync_with_classify_pair_tier(self):
        engine = TradingEngine()
        engine.configure_from_config({"bluechip_pairs": ["BTCUSDT", "ETHUSDT", "BNBUSDT"]})
        self.assertEqual(engine.classify_pair_tier("BTCUSDT"), "blue_chip")
        self.assertEqual(engine.classify_pair_tier("SOLUSDT"), "altcoin")

        engine.configure_from_config({"bluechip_pairs": ["BTCUSDT", "ETHUSDT", "SOLUSDT"]})
        self.assertEqual(engine.classify_pair_tier("SOLUSDT"), "blue_chip")

    def test_altcoin_risk_levels_clear_cost_gate(self):
        res = build_risk_levels_decimal(
            price=10.0,
            atr=0.02,
            is_buy=True,
            market_type="FUTURES",
            regime="NORMAL",
            is_altcoin=True,
            atr_multiplier=2.0,
            min_target_pct=0.4,
            min_rr=1.1,
            tick_size="0.001",
            symbol="SOLUSDT",
        )
        self.assertIsNotNone(res)
        self.assertNotIn("_reject", res)
        self.assertGreaterEqual(res["target_pct"], 1.10)
        self.assertGreaterEqual(res["rr"], 1.20)

    def test_backtest_allow_zero_neural_not_clamped(self):
        engine = TradingEngine()
        engine.configure_from_config({
            "_allow_zero_neural": True,
            "require_neural_alignment": False,
            "reject_neural_neutral": False,
            "engine_min_neural_confidence": 0.0,
            "engine_altcoin_min_neural_confidence": 0.0,
        })
        self.assertEqual(engine.MIN_NEURAL_ENTRY_CONFIDENCE, 0.0)
        self.assertEqual(engine.ALTCOIN_MIN_NEURAL_CONFIDENCE, 0.0)

    def test_risk_manager_correlation_buckets_include_new_pairs(self):
        for pair in ("XRPUSDT", "LTCUSDT", "BCHUSDT", "POLUSDT", "FTMUSDT", "RUNEUSDT", "ENAUSDT"):
            self.assertIn(pair, CORRELATION_BUCKETS)


class TestAITradeManagerAndScannerFixes(unittest.TestCase):
    def test_ai_trade_manager_never_moves_be_in_loss(self):
        class DummyTrade:
            id = "t1"
            symbol = "BTCUSDT"
            side = "BUY"
            entry_price = 100.0
            stop_loss = 97.0
            tp1 = 102.0
            tp2 = 104.0
            take_profit = 106.0
            market_type = "FUTURES"
            execution_mode = "SCALPER"
            scalper_breakeven_done = False
            opened_at = (datetime.now(timezone.utc) - timedelta(minutes=15)).isoformat()
            tp1_hit = False
            leverage = 10

        mgr = AITradeManager()
        trade = DummyTrade()
        # Reglas internas SCALPER en pérdida (-0.8%) con momentum muerto → jamás MOVE_BREAKEVEN
        dec_scalper = mgr._scalper_rules(
            trade, pnl_pct=-0.8, rsi=38.0, vol_ratio=0.4,
            momentum_up=False, neural_bias="BUY", neural_conf=70.0,
            funding_against=False, side="BUY",
        )
        self.assertNotEqual(dec_scalper.action, TradeAction.MOVE_BREAKEVEN)

        # Reglas internas SNIPER con RSI extremo y pérdida (-1.5%) → jamás MOVE_BREAKEVEN
        trade.execution_mode = "SNIPER"
        dec_sniper = mgr._sniper_rules(
            trade, pnl_pct=-1.5, rsi=22.0, vol_ratio=0.9,
            momentum_up=False, neural_bias="BUY", neural_conf=70.0,
            funding_against=False, side="BUY", df_15m=None,
        )
        self.assertNotEqual(dec_sniper.action, TradeAction.MOVE_BREAKEVEN)

    def test_scanner_handle_signal_respects_priority_threshold(self):
        from scanner import MarketScanner
        from unittest.mock import MagicMock

        scanner = MarketScanner(MagicMock(), MagicMock(), MagicMock())
        received = []
        scanner.add_signal_callback(lambda sig: received.append(sig.symbol))

        # BTCUSDT con 70% (>= 60% prioridad) SÍ debe pasar
        sig_btc = _make_signal("BTCUSDT", prob=70.0)
        scanner._handle_signal(sig_btc)
        self.assertIn("BTCUSDT", received)

        # XRPUSDT (no prioritario) con 70% (< 85%) debe descartarse
        sig_xrp = _make_signal("XRPUSDT", prob=70.0)
        scanner._handle_signal(sig_xrp)
        self.assertNotIn("XRPUSDT", received)


if __name__ == "__main__":
    unittest.main()

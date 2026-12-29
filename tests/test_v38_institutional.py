"""Tests v38 — mejoras institucionales:
feature set v2, arquitectura residual, calibración, tracker, risk manager.
"""
import os
import sys

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from trading_engine import FeatureExtractor, calibrated_confidence, TORCH_AVAILABLE


def _synth_df(n=400, seed=42, trend=0.0005):
    rng = np.random.default_rng(seed)
    ret = rng.normal(trend, 0.008, n).cumsum()
    close = 100 * np.exp(ret)
    high = close * (1 + np.abs(rng.normal(0, 0.003, n)))
    low = close * (1 - np.abs(rng.normal(0, 0.003, n)))
    op = np.roll(close, 1)
    op[0] = close[0]
    vol = rng.uniform(500, 2000, n)
    ts = pd.date_range("2026-01-01", periods=n, freq="5min", tz="UTC")
    return pd.DataFrame({"timestamp": ts, "open": op, "high": high,
                         "low": low, "close": close, "volume": vol})


class TestFeatureV2:
    def test_v1_shape_y_finitos(self):
        fe = FeatureExtractor()
        out = fe.calculate(_synth_df())
        assert out.shape == (1, 37)
        assert np.isfinite(out).all()

    def test_v2_shape_y_prefijo_v1(self):
        fe = FeatureExtractor()
        df = _synth_df()
        v1 = fe.calculate(df)
        v2 = fe.calculate_v2(df)
        assert v2.shape == (1, 47)
        assert np.isfinite(v2).all()
        # v2 extiende v1: las primeras 37 columnas deben ser idénticas
        assert np.allclose(v1[0], v2[0][:37], atol=1e-6)

    def test_bulk_equivale_ventana(self):
        fe = FeatureExtractor()
        df = _synth_df()
        assert np.allclose(fe.calculate(df)[0], fe.calculate_bulk(df)[-1], atol=1e-6)
        assert np.allclose(fe.calculate_v2(df)[0], fe.calculate_bulk_v2(df)[-1], atol=1e-6)

    def test_dispatcher_versionado(self):
        fe = FeatureExtractor()
        df = _synth_df()
        assert fe.calculate_versioned(df, 1).shape[1] == 37
        assert fe.calculate_versioned(df, 2).shape[1] == 47
        assert FeatureExtractor.input_size_for_version(1) == 37
        assert FeatureExtractor.input_size_for_version(2) == 47

    def test_datos_insuficientes(self):
        fe = FeatureExtractor()
        assert fe.calculate(_synth_df(n=30)) is None
        assert fe.calculate_v2(_synth_df(n=30)) is None

    def test_sin_timestamp_no_rompe(self):
        fe = FeatureExtractor()
        df = _synth_df().drop(columns=["timestamp"])
        out = fe.calculate_v2(df)
        assert out.shape == (1, 47)
        assert np.isfinite(out).all()


class TestCalibratedConfidence:
    def test_rango(self):
        for a, b in [(0.5, 0.1), (0.4, 0.35), (0.9, 0.05), (0.33, 0.33)]:
            c = calibrated_confidence(a, b)
            assert 0.0 <= c <= 99.0

    def test_monotona_en_margen(self):
        assert calibrated_confidence(0.6, 0.1) > calibrated_confidence(0.6, 0.5)


@pytest.mark.skipif(not TORCH_AVAILABLE, reason="torch no disponible")
class TestArchV2:
    def test_forward_residual(self):
        import torch
        from trading_engine import CryptoNet
        net = CryptoNet(input_size=47, arch="residual_v2", dropout=0.2)
        net.eval()
        x = torch.randn(16, 47)
        out = net(x)
        assert out.shape == (16, 3)

    def test_forward_legacy_inalterado(self):
        import torch
        from trading_engine import CryptoNet
        net = CryptoNet(input_size=37, hidden=[128, 64, 32], dropout=0.2)
        net.eval()
        out = net(torch.randn(8, 37))
        assert out.shape == (8, 3)


class TestTrainHelpers:
    def test_temperature_scaling_mejora_nll(self):
        from train_neural import fit_temperature, _softmax_np, _nll
        rng = np.random.default_rng(0)
        # Logits sobre-confiados → T > 1 debe reducir NLL
        logits = rng.normal(0, 6, size=(500, 3))
        y = rng.integers(0, 3, 500)
        t = fit_temperature(logits, y)
        assert 0.5 <= t <= 4.0
        assert _nll(_softmax_np(logits, t), y) <= _nll(_softmax_np(logits, 1.0), y) + 1e-9

    def test_ece_perfecto_es_cero(self):
        from train_neural import expected_calibration_error
        # 100% confianza y 100% aciertos → ECE 0
        probs = np.array([[0.0, 0.0, 1.0]] * 100)
        y = np.array([2] * 100)
        assert expected_calibration_error(probs, y) < 1e-9

    def test_balanced_accuracy(self):
        from train_neural import balanced_accuracy
        y = np.array([0, 0, 1, 1, 2, 2])
        assert balanced_accuracy(y, y) == 1.0
        assert balanced_accuracy(y, np.zeros(6, dtype=int)) < 0.5

    def test_operating_thresholds_estructura(self):
        from train_neural import operating_thresholds_from_validation
        rng = np.random.default_rng(1)
        n = 3000
        # Probabilidades calibradas con edge: buy_p alto → label BUY
        buy_p = rng.uniform(0.2, 0.8, n)
        sell_p = (1 - buy_p) * rng.uniform(0.2, 0.8, n)
        neut_p = np.clip(1 - buy_p - sell_p, 0.01, None)
        probs = np.stack([sell_p, neut_p, buy_p], axis=1)
        probs /= probs.sum(axis=1, keepdims=True)
        y = np.where(buy_p > 0.55, 2, np.where(sell_p > 0.3, 0, 1))
        out = operating_thresholds_from_validation(probs, y)
        for tier in ("bluechip", "altcoin", "microcap"):
            assert 45.0 <= out[f"min_confidence_{tier}"] <= 92.0
            assert f"precision_{tier}" in out

    def test_labels_adaptativas_limpian_ambiguedad_en_volatilidad(self):
        from train_neural import make_labels, make_labels_adaptive
        # mercado muy volátil: rango de vela 6%, paseo 5%/vela
        rng = np.random.default_rng(6)
        n = 300
        ret = rng.normal(0, 0.05, n).cumsum()
        close = 100 * np.exp(ret)
        df_vol = pd.DataFrame({
            "timestamp": pd.date_range("2026-01-01", periods=n, freq="5min", tz="UTC"),
            "open": close, "high": close * 1.03, "low": close * 0.97,
            "close": close, "volume": np.ones(n) * 1000,
        })
        lab_base = make_labels(df_vol)
        lab_adap = make_labels_adaptive(df_vol, base_pct=0.015, atr_k=1.5)
        # Con barreras fijas pequeñas (1.5%) en un rango de vela del 6%, ambas
        # barreras se tocan en la misma vela → NEUTRAL por ambigüedad intrabar.
        # El etiquetado adaptativo escala la barrera a la volatilidad y produce
        # etiquetas direccionales más limpias (menos neutrales por ambigüedad).
        assert (lab_adap == 1).sum() < (lab_base == 1).sum()

    def test_labels_adaptativas_equivalen_en_calma(self):
        from train_neural import make_labels, make_labels_adaptive
        # mercado calmado: ATR% ≪ base_pct → umbral efectivo = base_pct
        rng = np.random.default_rng(7)
        n = 300
        ret = rng.normal(0, 0.001, n).cumsum()
        close = 100 * np.exp(ret)
        df_calm = pd.DataFrame({
            "timestamp": pd.date_range("2026-01-01", periods=n, freq="5min", tz="UTC"),
            "open": close, "high": close * 1.0005, "low": close * 0.9995,
            "close": close, "volume": np.ones(n) * 1000,
        })
        lab_base = make_labels(df_calm)
        lab_adap = make_labels_adaptive(df_calm, base_pct=0.015, atr_k=1.5)
        assert (lab_adap == lab_base).mean() > 0.95


class TestSignalTracker:
    def test_ciclo_completo_ejecutada(self, tmp_path):
        from signal_tracker import SignalTracker
        t = SignalTracker(tracking_file=str(tmp_path / "t.jsonl"))
        t.register_signal({
            "symbol": "BTCUSDT", "market_type": "FUTURES", "direction": "BUY",
            "entry_price": 100.0, "stop_loss": 98.0, "tp1": 102.0,
            "tp2": 103.0, "take_profit": 105.0,
        }, executed=True)
        t.update_price("BTCUSDT", "FUTURES", 102.5)
        t.mark_partial("BTCUSDT", "FUTURES", "TP1")
        t.update_price("BTCUSDT", "FUTURES", 99.0)  # retroceso
        snap = t.close("BTCUSDT", "FUTURES", "CLOSED_TRAILING", 101.0,
                       pnl_usdt=1.0, pnl_pct=1.0)
        assert snap["state"] == "TRAILING"
        assert snap["mfe_pct"] == 2.5
        assert snap["mae_pct"] == -1.0
        assert snap["tp1_hit"] is True
        assert t.get_stats()["closed_win"] == 1

    def test_sombra_tp_antes_que_sl(self, tmp_path):
        from signal_tracker import SignalTracker
        t = SignalTracker(tracking_file=str(tmp_path / "t.jsonl"))
        t.register_signal({
            "symbol": "ETHUSDT", "market_type": "FUTURES", "direction": "SELL",
            "entry_price": 100.0, "stop_loss": 102.0, "tp1": 98.0,
            "tp2": 97.0, "take_profit": 95.0,
        }, executed=False)
        assert t.update_price("ETHUSDT", "FUTURES", 98.0) == "TP1"
        assert t.update_price("ETHUSDT", "FUTURES", 97.0) == "TP2"
        assert t.update_price("ETHUSDT", "FUTURES", 95.0) == "TP3"
        stats = t.get_stats()
        assert stats["shadow_tp_first"] == 1
        assert stats["shadow_count"] == 0

    def test_sombra_sl_primero(self, tmp_path):
        from signal_tracker import SignalTracker
        t = SignalTracker(tracking_file=str(tmp_path / "t.jsonl"))
        t.register_signal({
            "symbol": "SOLUSDT", "market_type": "FUTURES", "direction": "BUY",
            "entry_price": 100.0, "stop_loss": 98.0, "tp1": 102.0,
            "tp2": 103.0, "take_profit": 105.0,
        }, executed=False)
        assert t.update_price("SOLUSDT", "FUTURES", 97.9) == "SL"
        assert t.get_stats()["shadow_sl_first"] == 1

    def test_expiracion_sombra(self, tmp_path):
        from signal_tracker import SignalTracker
        t = SignalTracker(tracking_file=str(tmp_path / "t.jsonl"))
        t.register_signal({
            "symbol": "XRPUSDT", "market_type": "FUTURES", "direction": "BUY",
            "entry_price": 1.0, "stop_loss": 0.9, "tp1": 1.1,
            "tp2": 1.2, "take_profit": 1.3,
        }, executed=False)
        assert t.expire_shadows(ttl_sec=0) == 1
        assert t.get_stats()["shadow_expired"] == 1

    def test_jsonl_audit_escrito(self, tmp_path):
        from signal_tracker import SignalTracker
        f = tmp_path / "audit.jsonl"
        t = SignalTracker(tracking_file=str(f))
        t.register_signal({"symbol": "BTCUSDT", "market_type": "FUTURES",
                           "direction": "BUY", "entry_price": 100.0,
                           "stop_loss": 98.0, "tp1": 102.0, "tp2": 103.0,
                           "take_profit": 105.0}, executed=True)
        t.close("BTCUSDT", "FUTURES", "CLOSED_TP3", 105.0, pnl_usdt=5, pnl_pct=5)
        content = f.read_text(encoding="utf-8")
        assert "REGISTER" in content and "CLOSE" in content


class TestRiskManager:
    def _portfolio(self, equity=1000.0):
        return {"equity": equity, "open_margin": 0.0, "open_notional": 0.0,
                "open_trades": []}

    def _signal(self, symbol="BTCUSDT", direction="BUY"):
        return {"symbol": symbol, "direction": direction, "market_type": "FUTURES",
                "entry_price": 100.0, "stop_loss": 98.0, "usdt_amount": 10.0,
                "leverage": 10, "risk_reward": 1.5}

    def test_entrada_base_permitida(self, tmp_path):
        from risk_manager import RiskManager
        rm = RiskManager(state_file=str(tmp_path / "r.json"))
        d = rm.evaluate_entry(self._signal(), self._portfolio())
        assert d.allowed and d.size_multiplier > 0

    def test_bloqueo_margen_total(self, tmp_path):
        from risk_manager import RiskManager
        rm = RiskManager(state_file=str(tmp_path / "r.json"))
        pf = self._portfolio()
        pf["open_margin"] = 400.0  # 40% del equity ya en uso
        d = rm.evaluate_entry(self._signal(), pf)
        assert not d.allowed and any("margen total" in r for r in d.reasons)

    def test_bloqueo_cesta_correlacion(self, tmp_path):
        from risk_manager import RiskManager, RiskConfig
        rm = RiskManager(state_file=str(tmp_path / "r.json"))
        pf = self._portfolio()
        # Cesta BTC ya con 205 USDT (20.5%) → supera el límite 20% al añadir 10
        pf["open_trades"] = [{"symbol": "SOLUSDT", "side": "BUY",
                              "usdt_amount": 205.0, "leverage": 1}]
        pf["open_margin"] = 205.0
        d = rm.evaluate_entry(self._signal("NEARUSDT"), pf)  # misma cesta BTC
        assert not d.allowed and any("cesta" in r for r in d.reasons)

    def test_bloqueo_riesgo_por_trade(self, tmp_path):
        from risk_manager import RiskManager
        rm = RiskManager(state_file=str(tmp_path / "r.json"))
        sig = self._signal()
        sig["stop_loss"] = 80.0  # 20% de distancia ×10x = 2% del equity > 1.5%
        d = rm.evaluate_entry(sig, self._portfolio())
        assert not d.allowed and any("riesgo del trade" in r for r in d.reasons)

    def test_breaker_persistente(self, tmp_path):
        from risk_manager import RiskManager
        path = str(tmp_path / "r.json")
        rm = RiskManager(state_file=path)
        rm.register_close(-40.0)
        rm.check_breakers(equity=1000.0)
        assert rm.breaker_active()
        # Recargar desde disco: el breaker sobrevive al reinicio
        rm2 = RiskManager(state_file=path)
        assert rm2.breaker_active()

    def test_fail_closed_en_error(self, tmp_path):
        from risk_manager import RiskManager
        rm = RiskManager(state_file=str(tmp_path / "r.json"))
        d = rm.evaluate_entry(self._signal(), {"equity": -100})  # equity inválido
        assert not d.allowed

    def test_kelly_neutro_sin_datos(self, tmp_path):
        from risk_manager import RiskManager
        rm = RiskManager(state_file=str(tmp_path / "r.json"))
        assert rm.size_multiplier("BTCUSDT", "FUTURES", 1.5) == 1.0

    def test_deshabilitado_permite_todo(self, tmp_path):
        from risk_manager import RiskManager, RiskConfig
        cfg = RiskConfig()
        cfg.enabled = False
        rm = RiskManager(state_file=str(tmp_path / "r.json"), config=cfg)
        d = rm.evaluate_entry(self._signal(), {"equity": -1})
        assert d.allowed


class TestHeuristicConfirmer:
    def test_aprueba_alta_confluencia(self):
        from strategy.llm_client import heuristic_confirm
        ok, reason = heuristic_confirm(
            "BTCUSDT", "BUY", combined_score=92.0, neural_bias="BULLISH",
            neural_conf=85.0, conditions=["a", "b", "c", "d"],
            win_rate=0.6, consecutive_losses=0)
        assert ok and "APROBADO" in reason

    def test_rechaza_baja_confluencia(self):
        from strategy.llm_client import heuristic_confirm
        ok, reason = heuristic_confirm(
            "XXXUSDT", "BUY", combined_score=60.0, neural_bias="NEUTRAL",
            neural_conf=40.0, conditions=[], win_rate=-1, consecutive_losses=0)
        assert not ok

    def test_veto_oposicion_neural_fuerte(self):
        from strategy.llm_client import heuristic_confirm
        ok, reason = heuristic_confirm(
            "BTCUSDT", "BUY", combined_score=95.0, neural_bias="BEARISH",
            neural_conf=80.0, conditions=["a", "b", "c", "d"],
            win_rate=0.7, consecutive_losses=0)
        assert not ok and "VETO" in reason

    def test_veto_racha_perdidas(self):
        from strategy.llm_client import heuristic_confirm
        ok, _ = heuristic_confirm(
            "BTCUSDT", "BUY", combined_score=95.0, neural_bias="BULLISH",
            neural_conf=90.0, conditions=["a", "b", "c", "d"],
            win_rate=0.6, consecutive_losses=4)
        assert not ok

"""
train_neural.py — Entrenamiento de la red neuronal CryptoNet
Descarga 90 días de datos históricos de Binance (público, sin API key)
y entrena el modelo con 47 features v2 (37 en modo legacy).
Auto-aprendizaje: ajusta épocas/lr/umbral según historial real de trades.
"""
import os
import json
import time
import logging
import threading
import uuid
import numpy as np
import requests
import pandas as pd
try:
    import joblib
except ImportError:
    joblib = None
from datetime import datetime, timedelta, timezone
from typing import List, Tuple, Optional, Dict, Any
logger = logging.getLogger('TrainNeural')
DATA_DIR = os.environ.get('CRYPTO_BOT_DATA_DIR', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'Datos'))
MODEL_PATH = os.path.join(DATA_DIR, 'neural_net_model_v20_optimized.pth')
SCALER_PATH = os.path.join(DATA_DIR, 'scaler_v20_optimized.pkl')
os.makedirs(DATA_DIR, exist_ok=True)
TRAIN_PAIRS = ['BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'XRPUSDT', 'SOLUSDT', 'DOGEUSDT', 'ADAUSDT', 'AVAXUSDT', 'DOTUSDT', 'LINKUSDT', 'LTCUSDT', 'BCHUSDT', 'UNIUSDT', 'ATOMUSDT', 'NEARUSDT', 'POLUSDT', 'FTMUSDT', 'INJUSDT', 'SEIUSDT', 'ARBUSDT', 'OPUSDT', 'SUIUSDT', 'APTUSDT', 'STXUSDT', 'RUNEUSDT', 'PEPEUSDT', 'FLOKIUSDT', 'ENAUSDT', 'JUPUSDT', 'TIAUSDT', 'WIFUSDT', 'PENDLEUSDT', 'LPTUSDT', 'SXTUSDT', 'FORMUSDT', 'COTIUSDT', 'MEUSDT', '0GUSDT', 'GASUSDT', 'FLUXUSDT', 'BRETTUSDT', 'DEEPUSDT', 'TREEUSDT', 'ACHUSDT', 'ETHWUSDT']
INTERVAL = '5m'
CANDLES_LIMIT = 1000
DAYS_HISTORY = max(7, int(os.getenv('TRAIN_DAYS_HISTORY', '90')))
LABEL_HORIZON = 10
LABEL_PCT = 0.015
_training_state: Dict[str, Any] = {'running': False, 'progress': 0, 'total': 0, 'status': 'idle', 'error': None, 'started_at': None, 'finished_at': None, 'pairs_done': 0, 'samples': 0, 'val_acc': None}
_state_lock = threading.Lock()
_daily_stop = threading.Event()
_daily_thread: Optional[threading.Thread] = None

def get_training_state() -> Dict[str, Any]:
    with _state_lock:
        return dict(_training_state)

def _update_state(**kwargs):
    with _state_lock:
        _training_state.update(kwargs)
BINANCE_KLINES_URL = 'https://data-api.binance.vision/api/v3/klines'

def _fetch_klines_chunk(symbol: str, interval: str, start_ms: int, end_ms: int, limit: int=1000, market_type: str='SPOT') -> Optional[pd.DataFrame]:
    """Descarga un bloque de velas de Binance (API pública)."""
    params = {'symbol': symbol, 'interval': interval, 'startTime': start_ms, 'endTime': end_ms, 'limit': limit}
    try:
        resp = requests.get('https://fapi.binance.com/fapi/v1/klines' if market_type == 'FUTURES' else BINANCE_KLINES_URL, params=params, timeout=(3, 6))
        if resp.status_code != 200:
            logger.warning(f'Binance {symbol} → {resp.status_code}')
            return None
        data = resp.json()
        if not data:
            return None
        df = pd.DataFrame(data, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume', 'close_time', 'quote_volume', 'trades', 'taker_buy_base', 'taker_buy_quote', 'ignore'])
        df['timestamp'] = pd.to_datetime(df['timestamp'], unit='ms', utc=True)
        df['close_time'] = pd.to_numeric(df['close_time'], errors='coerce')
        for col in ['open', 'high', 'low', 'close', 'volume']:
            df[col] = df[col].astype(float)
        now_ms = int(time.time() * 1000)
        df = df.loc[df['close_time'] <= now_ms]
        return df[['timestamp', 'open', 'high', 'low', 'close', 'volume']]
    except Exception as e:
        logger.error(f'Error descargando {symbol}: {e}')
        return None

def download_30d(symbol: str, interval: str=INTERVAL, *, days=None, market_type='SPOT') -> Optional[pd.DataFrame]:
    """
    Descarga 30 días de velas para un símbolo.
    Binance limita 1000 velas por request; hacemos varios chunks.
    """
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - int(days or DAYS_HISTORY) * 24 * 3600 * 1000
    chunks = []
    cursor = start_ms
    while cursor < now_ms:
        chunk_end = min(cursor + CANDLES_LIMIT * _interval_ms(interval), now_ms)
        df_chunk = _fetch_klines_chunk(symbol, interval, cursor, chunk_end, market_type=market_type)
        if df_chunk is not None and (not df_chunk.empty):
            chunks.append(df_chunk)
            cursor = int(df_chunk['timestamp'].iloc[-1].timestamp() * 1000) + 1
        else:
            cursor = chunk_end + 1
        time.sleep(0.25)
    if not chunks:
        return None
    df = pd.concat(chunks, ignore_index=True)
    df.drop_duplicates(subset='timestamp', inplace=True)
    df.sort_values('timestamp', inplace=True)
    now_ms = int(time.time() * 1000)
    interval_ms = _interval_ms(interval)
    df = df.loc[df['timestamp'].astype('int64') // 1000000 + interval_ms <= now_ms]
    df.reset_index(drop=True, inplace=True)
    logger.info(f'  {symbol}: {len(df)} velas descargadas')
    return df

def _interval_ms(interval: str) -> int:
    """Convierte intervalo Binance a milisegundos."""
    map_ = {'1m': 60000, '5m': 300000, '15m': 900000, '1h': 3600000, '4h': 14400000, '1d': 86400000}
    return map_.get(interval, 900000)

def chronological_purged_split(timestamps, test_size: float=0.15, purge_bars: int=LABEL_HORIZON, interval_ms: int=_interval_ms(INTERVAL)):
    """Índices train/validación en un corte temporal común, con purga de labels.

    Todas las filas con timestamp de validación igual o posterior al corte
    quedan juntas, incluso cuando proceden de pares distintos. Las muestras
    train cuya ventana objetivo pueda alcanzar el corte se eliminan.
    """
    ts = pd.to_datetime(timestamps, utc=True, errors='coerce').as_unit('ns')
    ts_ns = ts.asi8
    valid = ts_ns != np.iinfo(np.int64).min
    if not valid.all():
        raise ValueError('timestamps contienen valores ausentes o inválidos')
    unique_ns = np.unique(ts_ns)
    if not 0.0 < float(test_size) < 1.0 or len(unique_ns) < 3:
        raise ValueError('Se requieren al menos tres timestamps y test_size entre 0 y 1')
    split_at = int(np.floor((1.0 - float(test_size)) * len(unique_ns)))
    split_at = min(max(split_at, 1), len(unique_ns) - 1)
    validation_start_ns = int(unique_ns[split_at])
    purge_ns = int(max(0, purge_bars) * max(1, interval_ms) * 1000000)
    train_mask = ts_ns + purge_ns < validation_start_ns
    val_mask = ts_ns >= validation_start_ns
    train_idx = np.flatnonzero(train_mask)
    val_idx = np.flatnonzero(val_mask)
    if not len(train_idx) or not len(val_idx):
        raise ValueError('Split temporal vacío; faltan muestras tras aplicar la purga')
    details = {'validation_start': pd.Timestamp(validation_start_ns, unit='ns', tz='UTC').isoformat(), 'purge_bars': int(purge_bars), 'purge_interval_ms': int(interval_ms), 'purged_samples': int(len(ts_ns) - len(train_idx) - len(val_idx))}
    return (train_idx, val_idx, details)

def make_labels(df: pd.DataFrame, horizon: int=LABEL_HORIZON, pct: float=LABEL_PCT) -> np.ndarray:
    """
    Etiquetas first-touch basadas en barreras de precio, no en el extremo
    alcanzado más tarde: 0=SELL, 1=NEUTRAL, 2=BUY. Si ambas barreras se
    tocan en la misma vela, la secuencia intrabar es desconocida y se etiqueta
    NEUTRAL. Esto sigue siendo una etiqueta de precio, no PnL neto ejecutable.
    """
    close = df['close'].values.astype(float)
    high = df['high'].values.astype(float)
    low = df['low'].values.astype(float)
    n = len(close)
    labels = np.ones(n, dtype=np.int64)
    for i in range(n - horizon):
        current = close[i]
        if not np.isfinite(current) or current <= 0:
            continue
        upper = current * (1.0 + pct)
        lower = current * (1.0 - pct)
        for j in range(i + 1, i + 1 + horizon):
            hit_up = high[j] >= upper
            hit_down = low[j] <= lower
            if hit_up and hit_down:
                break
            if hit_up:
                labels[i] = 2
                break
            if hit_down:
                labels[i] = 0
                break
    return labels

def make_labels_adaptive(df: pd.DataFrame, horizon: int=LABEL_HORIZON, base_pct: float=LABEL_PCT, atr_k: float=1.5) -> np.ndarray:
    """Etiquetas first-touch con barrera escalada por volatilidad.

    Umbral por vela = clip(max(base_pct, atr_k × ATR%₁₄), base_pct, 3×base_pct).
    En mercados volátiles exige movimientos mayores para BUY/SELL (menos
    etiquetas de ruido); en mercados planos mantiene el piso base_pct.
    Misma regla de ambigüedad intrabar que make_labels: → NEUTRAL.
    """
    close = df['close'].values.astype(float)
    high = df['high'].values.astype(float)
    low = df['low'].values.astype(float)
    n = len(close)
    labels = np.ones(n, dtype=np.int64)
    hl = high - low
    hc = np.abs(high - np.roll(close, 1))
    hc[0] = hl[0]
    lc = np.abs(low - np.roll(close, 1))
    lc[0] = hl[0]
    tr = np.maximum(hl, np.maximum(hc, lc))
    atr = pd.Series(tr).rolling(14).mean().values
    with np.errstate(divide='ignore', invalid='ignore'):
        atr_pct = np.where(close > 0, atr / np.maximum(close, 1e-10), 0.0)
    thr = np.maximum(base_pct, atr_k * atr_pct)
    thr = np.clip(thr, base_pct, base_pct * 3.0)
    thr = np.where(np.isfinite(thr), thr, base_pct)
    for i in range(n - horizon):
        current = close[i]
        if not np.isfinite(current) or current <= 0:
            continue
        upper = current * (1.0 + thr[i])
        lower = current * (1.0 - thr[i])
        for j in range(i + 1, i + 1 + horizon):
            hit_up = high[j] >= upper
            hit_down = low[j] <= lower
            if hit_up and hit_down:
                break
            if hit_up:
                labels[i] = 2
                break
            if hit_down:
                labels[i] = 0
                break
    return labels

def extract_features_and_labels(df: pd.DataFrame, horizon: int=LABEL_HORIZON, pct: float=LABEL_PCT, return_timestamps: bool=False) -> Tuple[np.ndarray, np.ndarray]:
    """
    Extrae features y etiquetas para todas las velas válidas.
    Importa FeatureExtractor del motor para mantener consistencia exacta.
    """
    from trading_engine import FeatureExtractor
    fe = FeatureExtractor()
    labels = make_labels(df, horizon, pct)
    min_c = fe.MIN_CANDLES
    X_rows, y_rows, time_rows = ([], [], [])
    for i in range(min_c, len(df) - horizon):
        window = df.iloc[:i + 1].copy()
        feat = fe.calculate(window)
        if feat is not None:
            X_rows.append(feat[0])
            y_rows.append(labels[i])
            if return_timestamps:
                time_rows.append(df['timestamp'].iloc[i])
    if not X_rows:
        empty = (np.empty((0, 37), dtype=np.float32), np.empty(0, dtype=np.int64))
        return (*empty, np.empty(0, dtype='datetime64[ns]')) if return_timestamps else empty
    result = (np.array(X_rows, dtype=np.float32), np.array(y_rows, dtype=np.int64))
    if return_timestamps:
        return (*result, pd.to_datetime(time_rows, utc=True).to_numpy())
    return result

def extract_features_and_labels_v2(df: pd.DataFrame, horizon: int=LABEL_HORIZON, pct: float=LABEL_PCT, adaptive_labels: bool=True, return_timestamps: bool=False) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Extracción vectorizada v38: 47 features (set v2) en O(n).

    La versión legacy llamaba FeatureExtractor.calculate() por ventana
    (O(n²) en EWM/rolling). Los indicadores son causales, por lo que el
    cálculo bulk sobre el frame completo produce valores idénticos en cada
    fila. En 45 pares × ~26k velas esto reduce el tiempo de extracción de
    horas a minutos.
    """
    from trading_engine import FeatureExtractor
    fe = FeatureExtractor()
    min_c = fe.MIN_CANDLES
    feats = fe.calculate_bulk_v2(df)
    if feats is None or len(feats) == 0:
        empty = (np.empty((0, fe.input_size_for_version(2)), dtype=np.float32), np.empty(0, dtype=np.int64))
        return (*empty, np.empty(0, dtype='datetime64[ns]')) if return_timestamps else empty
    if adaptive_labels:
        labels = make_labels_adaptive(df, horizon, pct)
    else:
        labels = make_labels(df, horizon, pct)
    n = len(df)
    first = min_c
    last = n - horizon
    if last <= first:
        empty = (np.empty((0, fe.input_size_for_version(2)), dtype=np.float32), np.empty(0, dtype=np.int64))
        return (*empty, np.empty(0, dtype='datetime64[ns]')) if return_timestamps else empty
    X = feats[first:last].astype(np.float32)
    y = labels[first:last].astype(np.int64)
    if return_timestamps:
        ts = pd.to_datetime(df['timestamp'].iloc[first:last], utc=True).to_numpy()
        return (X, y, ts)
    return (X, y)

def _softmax_np(logits: np.ndarray, temperature: float=1.0) -> np.ndarray:
    z = np.asarray(logits, dtype=np.float64) / max(1e-06, float(temperature))
    z = z - z.max(axis=1, keepdims=True)
    e = np.exp(z)
    return e / (np.sum(e, axis=1, keepdims=True) + 1e-12)

def _nll(probs: np.ndarray, y: np.ndarray) -> float:
    p = np.clip(probs[np.arange(len(y)), y], 1e-12, 1.0)
    return float(-np.mean(np.log(p)))

def fit_temperature(logits: np.ndarray, y: np.ndarray) -> float:
    """Temperature scaling: minimiza el NLL de validación sobre una rejilla.
    Devuelve T ∈ [0.5, 4.0]; T>1 suaviza (modelo sobre-confiado), T<1 afila.
    """
    best_t, best_nll = (1.0, float('inf'))
    for t in np.arange(0.5, 4.001, 0.05):
        nll = _nll(_softmax_np(logits, t), y)
        if nll < best_nll - 1e-09:
            best_nll, best_t = (nll, float(t))
    return round(best_t, 3)

def expected_calibration_error(probs: np.ndarray, y: np.ndarray, n_bins: int=15) -> float:
    """ECE: media ponderada |accuracy_bin − confianza_bin| (15 bins)."""
    conf = probs.max(axis=1)
    pred = probs.argmax(axis=1)
    acc = (pred == y).astype(float)
    ece = 0.0
    edges = np.linspace(0.0, 1.0, n_bins + 1)
    for b in range(n_bins):
        m = (conf > edges[b]) & (conf <= edges[b + 1])
        if m.sum() == 0:
            continue
        ece += m.sum() / len(y) * abs(float(acc[m].mean()) - float(conf[m].mean()))
    return float(ece)

def balanced_accuracy(y_true: np.ndarray, y_pred: np.ndarray, n_classes: int=3) -> float:
    recalls = []
    for c in range(n_classes):
        m = y_true == c
        if m.sum() == 0:
            continue
        recalls.append(float((y_pred[m] == c).mean()))
    return float(np.mean(recalls)) if recalls else 0.0

def operating_thresholds_from_validation(probs_cal: np.ndarray, y: np.ndarray, min_support: int=30) -> Dict[str, Any]:
    """Umbrales mínimos de confianza por tier, derivados de la precisión
    direccional MEDIDA en validación (mismas unidades que NeuralEngine.predict).

    Para cada muestra se calcula la confianza con la fórmula exacta del motor
    (calibrated_confidence) sobre el lado dominante BUY/SELL; se barre el
    umbral y se elige el mínimo que alcanza la precisión objetivo del tier con
    soporte suficiente. Objetivos: bluechip 55%, altcoin 60%, microcap 65%.
    """
    from trading_engine import calibrated_confidence
    buy_p = probs_cal[:, 2]
    sell_p = probs_cal[:, 0]
    dir_is_buy = buy_p >= sell_p
    conf = np.array([calibrated_confidence(max(b, s), min(b, s)) for b, s in zip(buy_p, sell_p)])
    pred_dir = np.where(dir_is_buy, 2, 0)
    correct = pred_dir == y

    def _threshold_for(target: float) -> Dict[str, Any]:
        for t in range(40, 96):
            m = conf >= t
            if m.sum() < min_support:
                continue
            prec = float(correct[m].mean())
            if prec >= target:
                return {'threshold': float(t), 'precision': round(prec, 4), 'coverage': round(float(m.mean()), 4), 'degraded': False}
        best_t, best_p, best_cov, found = (92.0, 0.0, 0.0, False)
        for t in range(40, 96):
            m = conf >= t
            if m.sum() < min_support:
                continue
            prec = float(correct[m].mean())
            if prec > best_p:
                best_t, best_p, best_cov, found = (float(t), prec, float(m.mean()), True)
        return {'threshold': best_t, 'precision': round(best_p, 4), 'coverage': round(best_cov, 4), 'degraded': True}
    out = {}
    for tier, target in (('bluechip', 0.55), ('altcoin', 0.6), ('microcap', 0.65)):
        r = _threshold_for(target)
        out[f'min_confidence_{tier}'] = round(max(45.0, min(92.0, r['threshold'])), 1)
        out[f'precision_{tier}'] = r['precision']
        out[f'coverage_{tier}'] = r['coverage']
        out[f'degraded_{tier}'] = r['degraded']
    return out

def _make_safe_loader(dataset, batch_size: int, shuffle: bool=True):
    """Construye un DataLoader seguro para arquitecturas con BatchNorm1d.

    Evita ``ValueError: Expected more than 1 value per channel when training``
    cuando ``len(dataset) % batch_size == 1`` o ``batch_size < 2``.
    """
    from torch.utils.data import DataLoader
    n_samples = len(dataset)
    if n_samples < 2:
        raise ValueError(f'Dataset insuficiente para entrenamiento con BatchNorm1d: {n_samples} muestras (mínimo 2).')
    effective_bs = max(2, min(int(batch_size), n_samples))
    drop_last = n_samples > effective_bs and n_samples % effective_bs == 1
    return DataLoader(dataset, batch_size=effective_bs, shuffle=shuffle, drop_last=drop_last)

def walk_forward_purged_cv(X: np.ndarray, y: np.ndarray, timestamps, folds: int=3, epochs: int=25, batch_size: int=64, lr: float=0.001, arch: str='residual_v2', input_size: int=47, device=None) -> List[Dict[str, Any]]:
    """Validación cruzada walk-forward con purga de horizonte entre bloques.

    Bloques temporales contiguos: fold k entrena con todo lo anterior al
    bloque k y valida en él. Reporta balanced accuracy / macro F1 por fold —
    evidencia de robustez temporal exigida a nivel institucional.
    """
    import torch
    import torch.nn as nn
    from torch.utils.data import TensorDataset, DataLoader
    from sklearn.preprocessing import StandardScaler
    from trading_engine import CryptoNet
    device = device or torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    ts = pd.to_datetime(timestamps, utc=True, errors='coerce').as_unit('ns')
    ts_ns = ts.asi8
    unique_ns = np.unique(ts_ns)
    if len(unique_ns) < folds + 2:
        return []
    blocks = np.array_split(unique_ns, folds + 1)
    purge_ns = int(LABEL_HORIZON * _interval_ms(INTERVAL) * 1000000)
    results = []
    for k in range(1, folds + 1):
        val_start, val_end = (int(blocks[k][0]), int(blocks[k][-1]))
        train_mask = ts_ns + purge_ns < val_start
        val_mask = (ts_ns >= val_start) & (ts_ns <= val_end)
        tr_idx, val_idx = (np.flatnonzero(train_mask), np.flatnonzero(val_mask))
        if len(tr_idx) < 500 or len(val_idx) < 200:
            continue
        scaler = StandardScaler()
        X_tr = scaler.fit_transform(X[tr_idx]).astype(np.float32)
        X_val = scaler.transform(X[val_idx]).astype(np.float32)
        y_tr, y_val = (y[tr_idx], y[val_idx])
        counts = np.bincount(y_tr, minlength=3).astype(float)
        w = 1.0 / (counts + 1e-06)
        w /= w.sum()
        w_t = torch.tensor(w, dtype=torch.float32).to(device)
        model = CryptoNet(input_size=input_size, dropout=0.2, arch=arch).to(device)
        opt = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=0.0001)
        sched = torch.optim.lr_scheduler.CosineAnnealingLR(opt, T_max=max(1, epochs))
        crit = nn.CrossEntropyLoss(weight=w_t)
        X_tr_t = torch.tensor(X_tr).to(device)
        y_tr_t = torch.tensor(y_tr, dtype=torch.long).to(device)
        X_val_t = torch.tensor(X_val).to(device)
        loader = _make_safe_loader(TensorDataset(X_tr_t, y_tr_t), batch_size=batch_size, shuffle=True)
        for _epoch in range(max(1, epochs)):
            model.train()
            for xb, yb in loader:
                opt.zero_grad()
                loss = crit(model(xb), yb)
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
                opt.step()
            sched.step()
        model.eval()
        with torch.no_grad():
            logits = model(X_val_t).cpu().numpy()
        pred = logits.argmax(1)
        results.append({'fold': k, 'train_samples': int(len(tr_idx)), 'val_samples': int(len(val_idx)), 'balanced_acc': round(balanced_accuracy(y_val, pred), 4), 'macro_f1': round(_macro_f1_np(y_val, pred), 4)})
        logger.info('[CV] fold %d/%d → bal_acc=%.4f macro_f1=%.4f', k, folds, results[-1]['balanced_acc'], results[-1]['macro_f1'])
    return results

def _macro_f1_np(y_true: np.ndarray, y_pred: np.ndarray, n_classes: int=3) -> float:
    f1s = []
    for c in range(n_classes):
        tp = int(((y_pred == c) & (y_true == c)).sum())
        fp = int(((y_pred == c) & (y_true != c)).sum())
        fn = int(((y_pred != c) & (y_true == c)).sum())
        denom = 2 * tp + fp + fn
        f1s.append(2 * tp / denom if denom else 0.0)
    return float(np.mean(f1s))
REGISTRY_PATH = os.path.join(DATA_DIR, 'model_registry.json')

def load_registry() -> Dict[str, Any]:
    try:
        if os.path.exists(REGISTRY_PATH):
            with open(REGISTRY_PATH, encoding='utf-8') as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
    except Exception as exc:
        logger.warning('[REGISTRY] No se pudo leer: %s', exc)
    return {'champion': None, 'history': []}

def _save_registry(reg: Dict[str, Any]) -> None:
    tmp = REGISTRY_PATH + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(reg, f, indent=2, ensure_ascii=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, REGISTRY_PATH)

def promotion_gate(candidate_metrics: Dict[str, Any], min_val_samples: int=2000, min_bal_acc_gain: float=0.002) -> Tuple[bool, List[str]]:
    """Compara el aspirante con el campeón en servicio.

    Promueve solo si: muestras suficientes, balanced accuracy mejora ≥ 0.2pp,
    macro F1 no empeora > 0.5pp y el ECE calibrado no empeora > 0.02.
    Sin campeón previo solo se admite promoción tras revisión OOS independiente.
    """
    reasons: List[str] = []
    import math
    oos = candidate_metrics.get('independent_oos', {})
    if not isinstance(oos, dict) or oos.get('verified') is not True or oos.get('disjoint_from_training') is not True:
        return (False, ['Falta evaluación OOS INDEPENDIENTE y disjunta; validación interna no basta'])
    from safe_model_io import independent_oos_valid
    if not independent_oos_valid(oos, min_val_samples):
        return (False, ['OOS insuficiente, no finito, fuera de rango o sin SHA256 válido'])
    required = ('val_balanced_acc', 'val_macro_f1', 'ece_calibrated')
    if any((k not in candidate_metrics or not math.isfinite(float(candidate_metrics[k])) for k in required)):
        return (False, ['Métricas ausentes/no finitas'])
    if candidate_metrics['val_balanced_acc'] < 0.5 or candidate_metrics['val_macro_f1'] < 0.45 or candidate_metrics['ece_calibrated'] > 0.15:
        return (False, ['Calidad mínima por clase/calibración no satisfecha'])
    if oos.get('balanced_accuracy', 0) < 0.5 or oos.get('macro_f1', 0) < 0.45:
        return (False, ['OOS no satisface umbrales por clase'])
    reg = load_registry()
    champion = reg.get('champion')
    n_val = int(candidate_metrics.get('validation_samples', 0) or 0)
    if n_val < min_val_samples:
        reasons.append(f'val_samples={n_val} < {min_val_samples}')
        return (False, reasons)
    if not champion:
        reasons.append('sin campeón: solo tras OOS independiente validado')
        return (True, reasons)
    champ_m = champion.get('metrics', {}) or {}
    c_bal = float(candidate_metrics.get('val_balanced_acc', 0.0) or 0.0)
    h_bal = float(champ_m.get('val_balanced_acc', 0.0) or 0.0)
    c_f1 = float(candidate_metrics.get('val_macro_f1', 0.0) or 0.0)
    h_f1 = float(champ_m.get('val_macro_f1', 0.0) or 0.0)
    c_ece = float(candidate_metrics.get('ece_calibrated', 1.0))
    h_ece = float(champ_m.get('ece_calibrated', 1.0))
    ok = True
    if c_bal < h_bal + min_bal_acc_gain:
        ok = False
        reasons.append(f'balanced_acc {c_bal:.4f} no supera campeón {h_bal:.4f} +{min_bal_acc_gain}')
    else:
        reasons.append(f'balanced_acc {c_bal:.4f} ≥ {h_bal:.4f}+{min_bal_acc_gain} ✅')
    if c_f1 < h_f1 - 0.005:
        ok = False
        reasons.append(f'macro_f1 {c_f1:.4f} < campeón {h_f1:.4f}−0.005')
    if c_ece > h_ece + 0.02:
        ok = False
        reasons.append(f'ECE calibrado {c_ece:.4f} > campeón {h_ece:.4f}+0.02')
    return (ok, reasons)

def promote_candidate(model_candidate_path: str, scaler_candidate_path: str, candidate_card: Dict[str, Any], candidate_metrics: Dict[str, Any], reasons: List[str]) -> Dict[str, Any]:
    """Promueve el aspirante a producción con rollback del campeón anterior."""
    import shutil as _shutil
    from pathlib import Path
    import torch
    from safe_model_io import load_scaler, save_scaler_json, sha256_file
    from persistence import atomic_json_write
    if os.getenv('NEURAL_MANUAL_PROMOTION_ACK') != 'OOS_REVISADO':
        raise ValueError('Promoción manual requiere NEURAL_MANUAL_PROMOTION_ACK=OOS_REVISADO')
    ok, gate_reasons = promotion_gate(candidate_metrics)
    if not ok:
        raise ValueError('Promoción bloqueada: ' + '; '.join(gate_reasons))
    checkpoint = torch.load(model_candidate_path, map_location='cpu', weights_only=True)
    scaler = load_scaler(scaler_candidate_path)
    if checkpoint.get('input_size') != scaler.n_features_in_ or checkpoint.get('interval') != '5m':
        raise ValueError('Par modelo/scaler incompatible o intervalo ausente')
    ts = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid.uuid4().hex[:8]
    root = Path(DATA_DIR).resolve()
    folder = root / 'promoted_models' / ts
    folder.mkdir(parents=True, exist_ok=False)
    model, scaler_path = (folder / 'model.pth', folder / 'scaler.json')
    _shutil.copy2(model_candidate_path, model)
    save_scaler_json(scaler, scaler_path)
    manifest = {'version': 1, 'model': str(model.relative_to(root)), 'scaler': str(scaler_path.relative_to(root)), 'model_sha256': sha256_file(model), 'scaler_sha256': sha256_file(scaler_path), 'promoted_at': datetime.now(timezone.utc).isoformat(), 'candidate_id': candidate_card.get('candidate_id'), 'independent_oos': candidate_metrics['independent_oos']}
    previous = root / 'active_model.json'
    rollback = {'active_manifest': json.loads(previous.read_text()) if previous.exists() else None}
    atomic_json_write(str(previous), manifest)
    reg = load_registry()
    entry = {'candidate_id': candidate_card.get('candidate_id'), 'promoted_at': datetime.now(timezone.utc).isoformat(), 'metrics': candidate_metrics, 'card': candidate_card, 'gate_reasons': reasons, 'rollback': rollback}
    reg['champion'] = entry
    history = reg.get('history') or []
    history.append({k: entry[k] for k in ('candidate_id', 'promoted_at', 'metrics')})
    reg['history'] = history[-50:]
    _save_registry(reg)
    logger.info('[REGISTRY] 🏆 Nuevo campeón promovido: %s | %s', candidate_card.get('candidate_id'), '; '.join(reasons))
    return {'promoted': True, 'rollback': rollback, 'registry': REGISTRY_PATH}
TRADES_FILE = os.path.join(DATA_DIR, 'trades_binance.json')

def load_closed_trades() -> List[Dict[str, Any]]:
    """
    Carga el historial de trades cerrados desde el archivo de persistencia
    del AutoTrader (Datos/trades_binance.json).
    Devuelve lista de dicts con al menos: symbol, side, pnl_pct, opened_at, closed_at.
    """
    if not os.path.exists(TRADES_FILE):
        return []
    try:
        with open(TRADES_FILE) as f:
            data = json.load(f)
        history = data.get('history', [])
        logger.info(f'Historial cargado: {len(history)} trades cerrados')
        return history
    except Exception as e:
        logger.warning(f'No se pudo cargar historial de trades: {e}')
        return []

def _is_usable_trade_record(t: Dict[str, Any]) -> bool:
    """Acepta cierres reales con resultado WIN/LOSS y contabilidad VERIFIED o ESTIMATED.

    Excluye cierres administrativos o con PnL desconocido (UNKNOWN) para no
    bloquear el bucle adaptativo cuando Binance no devuelve avgPrice exacto.
    """
    if str(t.get('result_class', '')).upper() not in {'WIN', 'LOSS'}:
        return False
    acct = str(t.get('pnl_accounting_status', '')).upper()
    if acct in {'VERIFIED', 'ESTIMATED'}:
        return True
    return not acct and (t.get('pnl_usdt') is not None or t.get('pnl_pct') is not None)

def adaptive_training_params(base_epochs: int=90, base_lr: float=0.001) -> Tuple[int, float, float]:
    """
    Ajusta épocas, learning rate y umbral de etiqueta según el rendimiento
    histórico real del sistema.

    Retorna: (epochs, lr, label_pct)
    - Si win rate < 35%: más épocas + umbral más exigente (reduce señales falsas)
    - Si win rate > 60%: refinamiento rápido (−10 épocas)
    - Si pocos trades: parámetros neutros
    """
    trades = [t for t in load_closed_trades() if _is_usable_trade_record(t)]
    if len(trades) < 20:
        return (base_epochs, base_lr, LABEL_PCT)
    wins = sum((1 for t in trades if str(t.get('result_class', '')).upper() == 'WIN'))
    total = len(trades)
    wr = wins / total
    if wr < 0.35:
        epochs = min(base_epochs + 20, 120)
        lr = base_lr * 0.7
        label_pct = 0.02
        logger.info(f'[AdaptiveParams] WR={wr:.1%} bajo → epochs={epochs}, lr={lr:.4f}, label_pct={label_pct:.1%} (umbral más exigente)')
    elif wr < 0.5:
        epochs = base_epochs
        lr = base_lr
        label_pct = 0.017
        logger.info(f'[AdaptiveParams] WR={wr:.1%} moderado → epochs={epochs}, lr={lr:.4f}, label_pct={label_pct:.1%}')
    elif wr > 0.6:
        epochs = max(base_epochs - 10, 30)
        lr = base_lr * 1.1
        label_pct = LABEL_PCT
        logger.info(f'[AdaptiveParams] WR={wr:.1%} bueno → epochs={epochs} (refinamiento rápido)')
    else:
        epochs = base_epochs
        lr = base_lr
        label_pct = LABEL_PCT
    return (epochs, lr, label_pct)

def get_history_extra_pairs() -> List[str]:
    """
    Añade a la lista de entrenamiento los pares en los que el sistema tuvo
    más trades perdedores (para que la red aprenda mejor esos patrones).
    Devuelve hasta 5 pares extra únicos que no estén en TRAIN_PAIRS.
    """
    trades = load_closed_trades()
    if not trades:
        return []
    losses: Dict[str, int] = {}
    for t in trades:
        sym = t.get('symbol', '')
        if sym and _is_usable_trade_record(t) and (str(t.get('result_class', '')).upper() == 'LOSS'):
            losses[sym] = losses.get(sym, 0) + 1
    ranked = sorted(losses.items(), key=lambda x: x[1], reverse=True)
    extra = [s for s, _ in ranked if s not in TRAIN_PAIRS][:5]
    if extra:
        logger.info(f'[HistoryExtra] Añadiendo pares con más pérdidas: {extra}')
    return extra

def get_success_weighted_pairs() -> Dict[str, int]:
    """
    Devuelve pesos legacy de referencia por símbolo basados solo en wins VERIFIED.

    El entrenamiento actual no aplica estos valores a las muestras ni duplica
    pares. Se conserva el helper para compatibilidad y diagnóstico; no debe
    interpretarse como un ajuste activo del modelo.
    """
    trades = load_closed_trades()
    weights: Dict[str, int] = {}
    weights['BTCUSDT'] = 2
    if not trades:
        return weights
    wins_by_symbol: Dict[str, int] = {}
    for t in trades:
        sym = t.get('symbol', '')
        if sym and _is_usable_trade_record(t) and (str(t.get('result_class', '')).upper() == 'WIN'):
            wins_by_symbol[sym] = wins_by_symbol.get(sym, 0) + 1
    for sym, win_count in wins_by_symbol.items():
        if win_count >= 2:
            weights[sym] = max(weights.get(sym, 1), 2)
        elif win_count == 1:
            weights[sym] = max(weights.get(sym, 1), 1)
    if weights:
        boosted = {s: r for s, r in weights.items() if r > 1}
        logger.info(f'[SuccessWeight] {len(wins_by_symbol)} pares con wins | Boosted ×2: {list(boosted.keys())}')
    return weights

def get_success_reference_conditions() -> List[Dict[str, Any]]:
    """
    Extrae las condiciones de entrada de los trades EXITOSOS del historial
    (CLOSED_TP3, CLOSED_TRAILING, CLOSED_TIMESTOP con pnl>0) para uso
    como referencia de calibración en el log de entrenamiento.
    No modifica el dataset directamente; sirve para diagnóstico y futuras
    mejoras de la función de etiquetado.

    Devuelve lista de dicts con: symbol, side, entry_score, neural_conf,
    tech_conf, pnl_pct, close_reason.
    """
    SUCCESS_STATUSES = {'CLOSED_TP3', 'CLOSED_TRAILING', 'CLOSED_TIMESTOP'}
    trades = load_closed_trades()
    refs = []
    for t in trades:
        if t.get('status') in SUCCESS_STATUSES and _is_usable_trade_record(t) and (str(t.get('result_class', '')).upper() == 'WIN'):
            refs.append({'symbol': t.get('symbol'), 'side': t.get('side'), 'entry_score': t.get('entry_combined_score', 0), 'neural_conf': t.get('entry_neural_confidence', 0), 'tech_conf': t.get('entry_technical_confidence', 0), 'pnl_pct': float(t.get('pnl_pct', 0)), 'close_reason': t.get('status')})
    refs.sort(key=lambda x: x['pnl_pct'], reverse=True)
    return refs

def train(pairs: List[str]=None, epochs: int=90, batch_size: int=64, lr: float=0.001, use_adaptive: bool=False) -> Dict[str, Any]:
    """Pipeline de entrenamiento institucional v38.

    Mejoras sobre la versión anterior:
    - Feature set v2 (47) con extracción vectorizada O(n) — antes O(n²) por vela.
    - Arquitectura residual_v2 (BatchNorm + SiLU + skip connections).
    - Etiquetado first-touch adaptado a volatilidad (ATR) — configurable.
    - Walk-forward purgado de K folds como evidencia de robustez temporal.
    - Early stopping con restauración del mejor checkpoint.
    - Calibración de probabilidades por temperature scaling + ECE reportado.
    - Umbrales operativos por tier derivados de la precisión medida.
    - Puerta de promoción campeón/aspirante con manifiesto de rollback.
    """
    try:
        import torch
        import torch.nn as nn
        from torch.utils.data import TensorDataset, DataLoader
        from sklearn.preprocessing import StandardScaler
    except ImportError as e:
        msg = f'Dependencia no disponible: {e} — instala torch y scikit-learn'
        logger.error(msg)
        return {'ok': False, 'error': msg}
    from trading_engine import CryptoNet, FeatureExtractor
    arch = os.getenv('NEURAL_ARCH', 'residual_v2')
    feature_version = 2 if os.getenv('NEURAL_FEATURE_VERSION', '2') == '2' else 1
    input_size = FeatureExtractor.input_size_for_version(feature_version)
    adaptive_labels = os.getenv('TRAIN_LABEL_ADAPTIVE', '1').strip().lower() not in {'0', 'false', 'no', 'off'}
    run_cv = os.getenv('TRAIN_RUN_CV', '1').strip().lower() not in {'0', 'false', 'no', 'off'}
    cv_folds = max(2, int(os.getenv('TRAIN_CV_FOLDS', '3')))
    patience = max(3, int(os.getenv('TRAIN_EARLY_STOP_PATIENCE', '12')))
    auto_promote = os.getenv('NEURAL_AUTO_PROMOTE', '0').strip().lower() not in {'0', 'false', 'no', 'off'}
    label_pct = LABEL_PCT
    if use_adaptive:
        epochs, lr, label_pct = adaptive_training_params(base_epochs=epochs, base_lr=lr)
        logger.info(f'[AdaptiveTraining] epochs={epochs} lr={lr:.5f} label_pct={label_pct:.2%}')
    success_refs = get_success_reference_conditions()
    if success_refs:
        avg_score = sum((r['entry_score'] for r in success_refs)) / len(success_refs)
        avg_neural = sum((r['neural_conf'] for r in success_refs)) / len(success_refs)
        avg_tech = sum((r['tech_conf'] for r in success_refs)) / len(success_refs)
        avg_pnl = sum((r['pnl_pct'] for r in success_refs)) / len(success_refs)
        top3 = [f"{r['symbol']}({r['pnl_pct']:+.1f}%)" for r in success_refs[:3]]
        logger.info(f'[SuccessRef] {len(success_refs)} trades exitosos | avg_score={avg_score:.1f} neural={avg_neural:.1f}% tech={avg_tech:.1f}% avg_pnl={avg_pnl:+.1f}% | Top3: {top3}')
    base_pairs = pairs or TRAIN_PAIRS
    if 'BTCUSDT' not in base_pairs:
        base_pairs = ['BTCUSDT'] + list(base_pairs)
    all_pairs = list(dict.fromkeys(base_pairs))
    _update_state(running=True, progress=0, total=len(all_pairs), status='Descargando datos históricos…', error=None, started_at=datetime.now(timezone.utc).isoformat(), finished_at=None, pairs_done=0, samples=0, val_acc=None)
    os.makedirs(DATA_DIR, exist_ok=True)
    all_X, all_y, all_timestamps = ([], [], [])
    for idx, symbol in enumerate(all_pairs):
        _update_state(status=f'Descargando {symbol} ({idx + 1}/{len(all_pairs)})…', progress=int(idx / len(all_pairs) * 40))
        logger.info(f'[{idx + 1}/{len(all_pairs)}] Descargando {symbol}…')
        df = download_30d(symbol, INTERVAL)
        if df is None or len(df) < 200:
            logger.warning(f'  {symbol}: datos insuficientes, salteando')
            continue
        if feature_version >= 2:
            X, y, timestamps = extract_features_and_labels_v2(df, pct=label_pct, adaptive_labels=adaptive_labels, return_timestamps=True)
        else:
            X, y, timestamps = extract_features_and_labels(df, pct=label_pct, return_timestamps=True)
        if len(X) == 0:
            continue
        all_X.append(X)
        all_y.append(y)
        all_timestamps.append(timestamps)
        _update_state(pairs_done=idx + 1)
        time.sleep(0.1)
    if not all_X:
        msg = 'No se pudieron obtener datos de ningún par'
        _update_state(running=False, status='error', error=msg)
        return {'ok': False, 'error': msg}
    X_all = np.vstack(all_X)
    y_all = np.concatenate(all_y)
    timestamps_all = np.concatenate(all_timestamps)
    total_samples = len(X_all)
    _update_state(samples=total_samples, status='Preparando datos de entrenamiento…', progress=45)
    logger.info(f'Dataset total: {total_samples} muestras | BUY={np.sum(y_all == 2)} SELL={np.sum(y_all == 0)} NEU={np.sum(y_all == 1)}')
    device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    logger.info(f'Entrenando en: {device} | arch={arch} features=v{feature_version}({input_size})')
    cv_results: List[Dict[str, Any]] = []
    if run_cv:
        try:
            _update_state(status='Validación walk-forward purgada…', progress=47)
            cv_epochs = max(12, epochs // 3)
            cv_results = walk_forward_purged_cv(X_all, y_all, timestamps_all, folds=cv_folds, epochs=cv_epochs, batch_size=batch_size, lr=lr, arch=arch, input_size=input_size, device=device)
            if cv_results:
                _bal = [r['balanced_acc'] for r in cv_results]
                logger.info('[CV] walk-forward: bal_acc=%.4f ± %.4f | folds=%d', float(np.mean(_bal)), float(np.std(_bal)), len(cv_results))
        except Exception as cv_err:
            logger.warning('[CV] walk-forward omitido: %s', cv_err)
    train_idx, val_idx, split_info = chronological_purged_split(timestamps_all, test_size=0.15, purge_bars=LABEL_HORIZON, interval_ms=_interval_ms(INTERVAL))
    X_tr_raw, X_val_raw = (X_all[train_idx], X_all[val_idx])
    y_tr, y_val = (y_all[train_idx], y_all[val_idx])
    scaler = StandardScaler()
    X_tr = scaler.fit_transform(X_tr_raw).astype(np.float32)
    X_val = scaler.transform(X_val_raw).astype(np.float32)
    X_tr_t = torch.tensor(X_tr, dtype=torch.float32).to(device)
    y_tr_t = torch.tensor(y_tr, dtype=torch.long).to(device)
    X_val_t = torch.tensor(X_val, dtype=torch.float32).to(device)
    y_val_t = torch.tensor(y_val, dtype=torch.long).to(device)
    dataset = TensorDataset(X_tr_t, y_tr_t)
    loader = _make_safe_loader(dataset, batch_size=batch_size, shuffle=True)
    counts = np.bincount(y_tr, minlength=3).astype(float)
    weights = 1.0 / (counts + 1e-06)
    weights /= weights.sum()
    w_tensor = torch.tensor(weights, dtype=torch.float32).to(device)
    model = CryptoNet(input_size=input_size, dropout=0.2, arch=arch).to(device)
    optimizer = torch.optim.AdamW(model.parameters(), lr=lr, weight_decay=0.0001)
    scheduler = torch.optim.lr_scheduler.CosineAnnealingLR(optimizer, T_max=epochs)
    criterion = nn.CrossEntropyLoss(weight=w_tensor)
    best_val_acc = 0.0
    best_val_loss = float('inf')
    best_val_macro_f1 = 0.0
    best_state = None
    best_epoch = 0
    epochs_no_improve = 0
    history = []
    _update_state(status='Entrenando red neuronal…', progress=50)
    for epoch in range(1, epochs + 1):
        model.train()
        total_loss = 0.0
        correct_tr = 0
        seen_tr = 0
        for xb, yb in loader:
            optimizer.zero_grad()
            out = model(xb)
            loss = criterion(out, yb)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
            optimizer.step()
            total_loss += loss.item() * len(xb)
            correct_tr += (out.argmax(1) == yb).sum().item()
            seen_tr += len(xb)
        scheduler.step()
        model.eval()
        with torch.no_grad():
            val_out = model(X_val_t)
            val_loss = criterion(val_out, y_val_t).item()
            val_pred = val_out.argmax(1).cpu().numpy()
            val_true = y_val_t.cpu().numpy()
            val_correct = int((val_pred == val_true).sum())
            val_macro_f1 = _macro_f1_np(val_true, val_pred)
        denom_tr = max(1, seen_tr)
        tr_acc = correct_tr / denom_tr * 100
        val_acc = val_correct / len(X_val) * 100
        avg_loss = total_loss / denom_tr
        history.append({'epoch': epoch, 'loss': round(avg_loss, 4), 'tr_acc': round(tr_acc, 2), 'val_acc': round(val_acc, 2), 'val_loss': round(val_loss, 4), 'val_macro_f1': round(val_macro_f1, 4)})
        if val_loss < best_val_loss - 0.0001:
            best_val_loss = val_loss
            best_val_acc = val_acc
            best_val_macro_f1 = val_macro_f1
            best_epoch = epoch
            best_state = {k: v.cpu().clone() for k, v in model.state_dict().items()}
            epochs_no_improve = 0
        else:
            epochs_no_improve += 1
        progress = 50 + int(epoch / epochs * 45)
        _update_state(progress=progress, status=f'Epoch {epoch}/{epochs} | val_acc={val_acc:.1f}%', val_acc=round(best_val_acc, 2))
        logger.info(f'Epoch {epoch:3d}/{epochs} | loss={avg_loss:.4f} | tr_acc={tr_acc:.1f}% | val_acc={val_acc:.1f}%')
        if epochs_no_improve >= patience:
            logger.info('[EARLY-STOP] Sin mejora en %d épocas (mejor epoch=%d) — parada anticipada', patience, best_epoch)
            break
    _update_state(status='Calibrando y guardando modelo…', progress=96)
    if best_state:
        model.load_state_dict(best_state)
    model.eval()
    with torch.no_grad():
        val_logits = model(X_val_t).cpu().numpy().astype(np.float64)
    temperature = fit_temperature(val_logits, y_val)
    probs_raw = _softmax_np(val_logits, 1.0)
    probs_cal = _softmax_np(val_logits, temperature)
    ece_before = expected_calibration_error(probs_raw, y_val)
    ece_after = expected_calibration_error(probs_cal, y_val)
    val_pred_cal = probs_cal.argmax(1)
    val_balanced_acc = balanced_accuracy(y_val, val_pred_cal)
    op_thresholds = operating_thresholds_from_validation(probs_cal, y_val)
    logger.info('[CALIBRATION] T=%.3f | ECE %.4f → %.4f | balanced_acc=%.4f | umbrales=%s', temperature, ece_before, ece_after, val_balanced_acc, op_thresholds)
    boosted_pairs = []
    candidate_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid.uuid4().hex[:8]
    candidate_dir = os.path.join(DATA_DIR, 'model_candidates')
    os.makedirs(candidate_dir, exist_ok=True)
    model_candidate_path = os.path.join(candidate_dir, f'neural_{candidate_id}.pth')
    scaler_candidate_path = os.path.join(candidate_dir, f'scaler_{candidate_id}.pkl')
    model_tmp_path = model_candidate_path + '.tmp'
    scaler_tmp_path = scaler_candidate_path + '.tmp'
    metrics = {'val_acc': round(best_val_acc, 4), 'val_loss': round(best_val_loss, 6), 'val_macro_f1': round(best_val_macro_f1, 6), 'val_balanced_acc': round(val_balanced_acc, 4), 'ece_raw': round(ece_before, 5), 'ece_calibrated': round(ece_after, 5), 'temperature': temperature, 'validation_samples': int(len(val_idx)), 'train_samples': int(len(train_idx)), 'best_epoch': int(best_epoch), 'cv_folds': cv_results, 'cv_balanced_acc_mean': round(float(np.mean([r['balanced_acc'] for r in cv_results])), 4) if cv_results else None}
    card = {'candidate_id': candidate_id, 'arch': arch, 'feature_version': feature_version, 'input_size': input_size, 'interval': INTERVAL, 'label_horizon': LABEL_HORIZON, 'label_pct': round(label_pct, 5), 'adaptive_labels': bool(adaptive_labels), 'trained_at': datetime.now(timezone.utc).isoformat()}
    torch.save({'model_state_dict': model.state_dict(), 'output_type': 'logits', 'arch': arch, 'feature_version': feature_version, 'input_size': input_size, 'hidden': [128, 64, 32], 'dropout': 0.2, 'temperature': temperature, 'operating_thresholds': op_thresholds, 'metrics': metrics, 'trained_at': datetime.now(timezone.utc).isoformat(), 'val_acc': best_val_acc, 'val_loss': best_val_loss, 'val_macro_f1': best_val_macro_f1, 'val_samples': int(len(val_idx)), 'train_samples': int(len(train_idx)), 'validation_split': split_info, 'class_order': ['SELL', 'NEUTRAL', 'BUY'], 'interval': INTERVAL, 'label_horizon': LABEL_HORIZON, 'data_start': str(pd.Timestamp(timestamps_all.min())), 'data_end': str(pd.Timestamp(timestamps_all.max())), 'samples': total_samples, 'pairs': all_pairs, 'label_pct': label_pct, 'adaptive_labels': bool(adaptive_labels), 'adaptive': use_adaptive, 'success_refs_count': len(success_refs), 'boosted_pairs': boosted_pairs, 'card': card}, model_tmp_path)
    joblib.dump(scaler, scaler_tmp_path)
    os.replace(model_tmp_path, model_candidate_path)
    os.replace(scaler_tmp_path, scaler_candidate_path)
    gate_ok, gate_reasons = promotion_gate(metrics)
    promotion_status = 'PENDING_GATE_DISABLED'
    promotion_info: Dict[str, Any] = {'promoted': False}
    if gate_ok and auto_promote:
        try:
            promotion_info = promote_candidate(model_candidate_path, scaler_candidate_path, card, metrics, gate_reasons)
            promotion_status = 'PROMOTED'
        except Exception as promo_err:
            logger.error('[REGISTRY] Promoción falló: %s', promo_err)
            promotion_status = f'ERROR: {promo_err}'
    elif gate_ok:
        promotion_status = 'GATE_PASSED_AUTO_PROMOTE_OFF'
        logger.info('[REGISTRY] Aspirante supera la puerta pero NEURAL_AUTO_PROMOTE=0')
    else:
        promotion_status = 'REJECTED_BY_GATE'
        logger.info('[REGISTRY] Aspirante rechazado: %s', '; '.join(gate_reasons))
    manifest = {'candidate_id': candidate_id, 'model_path': os.path.basename(model_candidate_path), 'scaler_path': os.path.basename(scaler_candidate_path), 'created_at': datetime.now(timezone.utc).isoformat(), 'status': promotion_status, 'arch': arch, 'feature_version': feature_version, 'interval': INTERVAL, 'data_start': str(pd.Timestamp(timestamps_all.min())), 'data_end': str(pd.Timestamp(timestamps_all.max())), 'metrics': metrics, 'operating_thresholds': op_thresholds, 'gate': {'passed': bool(gate_ok), 'reasons': gate_reasons, 'auto_promote': bool(auto_promote)}}
    manifest_path = os.path.join(candidate_dir, f'candidate_{candidate_id}.json')
    manifest_tmp_path = manifest_path + '.tmp'
    with open(manifest_tmp_path, 'w', encoding='utf-8') as manifest_file:
        json.dump(manifest, manifest_file, indent=2)
        manifest_file.flush()
        os.fsync(manifest_file.fileno())
    os.replace(manifest_tmp_path, manifest_path)
    logger.info('Candidato registrado (%s) → %s', promotion_status, manifest_path)
    result = {'ok': True, 'val_acc': round(best_val_acc, 2), 'val_loss': round(best_val_loss, 4), 'val_macro_f1': round(best_val_macro_f1, 4), 'val_balanced_acc': round(val_balanced_acc, 4), 'ece_raw': round(ece_before, 5), 'ece_calibrated': round(ece_after, 5), 'temperature': temperature, 'operating_thresholds': op_thresholds, 'cv_folds': cv_results, 'validation_split': split_info, 'samples': total_samples, 'pairs': len(all_pairs), 'epochs': epochs, 'best_epoch': int(best_epoch), 'label_pct': round(label_pct * 100, 2), 'adaptive': use_adaptive, 'arch': arch, 'feature_version': feature_version, 'history': history[-5:], 'model_path': model_candidate_path, 'scaler_path': scaler_candidate_path, 'promotion_status': promotion_status, 'promotion': promotion_info, 'candidate_manifest': manifest_path, 'finished_at': datetime.now(timezone.utc).isoformat(), 'success_refs_count': len(success_refs), 'boosted_pairs': boosted_pairs}
    _update_state(running=False, progress=100, status=f'Entrenamiento completado ✅ | val_acc={best_val_acc:.1f}% | {promotion_status}', finished_at=result['finished_at'], val_acc=round(best_val_acc, 2), error=None)
    return result

def train_background(pairs: List[str]=None, epochs: int=90) -> None:
    """Lanza el entrenamiento en un hilo daemon (90 épocas por defecto)."""
    state = get_training_state()
    if state['running']:
        logger.warning('Ya hay un entrenamiento en curso')
        return
    t = threading.Thread(target=_safe_train, args=(pairs, epochs), daemon=True, name='NeuralTrainer')
    t.start()

def start_daily_candidate_training(interval_hours: float=24.0, epochs: int=30) -> None:
    """Programa candidatos periódicos; la promoción a producción no es automática."""
    global _daily_thread
    if _daily_thread is not None and _daily_thread.is_alive():
        return
    interval_seconds = max(3600.0, float(interval_hours) * 3600.0)
    _daily_stop.clear()

    def _daily_loop():
        logger.info('Scheduler de candidatos iniciado: intervalo=%.1f h; promoción automática deshabilitada', interval_seconds / 3600.0)
        while not _daily_stop.wait(interval_seconds):
            state = get_training_state()
            if state.get('running'):
                logger.warning('Ciclo diario omitido: hay otro entrenamiento en curso')
                continue
            train_background(epochs=epochs)
    _daily_thread = threading.Thread(target=_daily_loop, daemon=True, name='DailyCandidateTrainer')
    _daily_thread.start()

def stop_daily_candidate_training(timeout: float=5.0) -> None:
    _daily_stop.set()
    if _daily_thread is not None and _daily_thread.is_alive():
        _daily_thread.join(timeout=max(0.0, float(timeout)))

def _safe_train(pairs, epochs):
    try:
        train(pairs=pairs, epochs=epochs, use_adaptive=True)
    except Exception as e:
        logger.error(f'Error en entrenamiento: {e}', exc_info=True)
        _update_state(running=False, progress=100, status='error', error=str(e), finished_at=datetime.now(timezone.utc).isoformat())

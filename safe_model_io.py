"""Carga restringida de StandardScaler y manifiestos atómicos de modelos.

No deserializa clases arbitrarias desde los .pkl aportados. Los nuevos
entrenamientos publican además un scaler JSON portable y sin código ejecutable.
"""
from __future__ import annotations
import hashlib
import json
from pathlib import Path
import warnings
import numpy as np

def sha256_file(path) -> str:
    h = hashlib.sha256()
    with open(path, 'rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(block)
    return h.hexdigest()

def save_scaler_json(scaler, path):
    from persistence import atomic_json_write
    atomic_json_write(str(path), {'format': 'standard_scaler_v1', 'n_features': int(scaler.n_features_in_), 'mean': np.asarray(scaler.mean_, dtype=float).tolist(), 'scale': np.asarray(scaler.scale_, dtype=float).tolist()})

class PortableScaler:

    def __init__(self, payload):
        if payload.get('format') != 'standard_scaler_v1':
            raise ValueError('Formato de scaler JSON desconocido')
        self.n_features_in_ = int(payload['n_features'])
        self.mean_ = np.asarray(payload['mean'], dtype=float)
        self.scale_ = np.asarray(payload['scale'], dtype=float)
        if self.mean_.shape != (self.n_features_in_,) or self.scale_.shape != self.mean_.shape or (not np.isfinite(self.mean_).all()) or (not np.isfinite(self.scale_).all()) or (self.scale_ <= 0).any():
            raise ValueError('Scaler inválido: dimensión, finitud o escala')

    def transform(self, features):
        x = np.asarray(features, dtype=float)
        if x.ndim != 2 or x.shape[1] != self.n_features_in_ or (not np.isfinite(x).all()):
            raise ValueError('Features inválidas para el scaler')
        return (x - self.mean_) / self.scale_

def load_scaler(path):
    path = Path(path)
    if path.suffix == '.json':
        return PortableScaler(json.loads(path.read_text(encoding='utf-8')))
    from joblib.numpy_pickle import NumpyUnpickler
    from sklearn.preprocessing import StandardScaler

    class RestrictedUnpickler(NumpyUnpickler):

        def find_class(self, module, name):
            allowed = {('sklearn.preprocessing._data', 'StandardScaler'), ('joblib.numpy_pickle', 'NumpyArrayWrapper'), ('numpy', 'ndarray'), ('numpy', 'dtype'), ('numpy.core.multiarray', 'scalar'), ('numpy._core.multiarray', 'scalar'), ('numpy.core.multiarray', '_reconstruct'), ('numpy._core.multiarray', '_reconstruct')}
            if (module, name) not in allowed:
                raise ValueError(f'Clase no permitida en scaler: {module}.{name}')
            return super().find_class(module, name)
    with path.open('rb') as stream, warnings.catch_warnings():
        warnings.simplefilter('ignore', category=UserWarning)
        result = RestrictedUnpickler(str(path), stream, ensure_native_byte_order=True, mmap_mode=None).load()
    if type(result) is not StandardScaler:
        raise ValueError('El pickle no contiene exclusivamente un StandardScaler')
    return PortableScaler({'format': 'standard_scaler_v1', 'n_features': result.n_features_in_, 'mean': result.mean_, 'scale': result.scale_})

def resolve_active_pair(data_dir):
    root = Path(data_dir).resolve()
    manifest = root / 'active_model.json'
    if not manifest.exists():
        model = root / 'neural_net_model_v20_optimized.pth'
        scaler_json = root / 'scaler_v20_optimized.json'
        scaler = scaler_json if scaler_json.exists() else root / 'scaler_v20_optimized.pkl'
        return (model, scaler, None)
    payload = json.loads(manifest.read_text(encoding='utf-8'))
    paths = []
    for kind in ('model', 'scaler'):
        path = (root / payload[kind]).resolve()
        if not path.is_relative_to(root) or not path.is_file():
            raise ValueError('Manifiesto apunta fuera de Datos o a un archivo ausente')
        if sha256_file(path) != payload.get(f'{kind}_sha256'):
            raise ValueError(f'Integridad del {kind} no verificable')
        paths.append(path)
    return (paths[0], paths[1], payload)

def independent_oos_valid(evidence, min_samples=2000):
    """Evidencia revisada declarada; no demuestra por sí sola resultados futuros."""
    import math, re
    if not isinstance(evidence, dict) or evidence.get('verified') is not True or evidence.get('disjoint_from_training') is not True:
        return False
    samples = evidence.get('samples')
    if isinstance(samples, bool) or not isinstance(samples, (int, float)) or (not math.isfinite(samples)) or (samples < min_samples):
        return False
    if not re.fullmatch('[0-9a-fA-F]{64}', str(evidence.get('dataset_sha256', ''))):
        return False
    for name, minimum in (('balanced_accuracy', 0.5), ('macro_f1', 0.45)):
        value = evidence.get(name)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or (not math.isfinite(value)) or (not minimum <= value <= 1):
            return False
    return True

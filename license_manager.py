"""
License Manager — Sistema de licencias con validación contra servidor
Tiers: Demo | Real |
"""
import os
import json
import time
import hashlib
import logging
import threading
import requests
from typing import Dict, Optional
from config_security import _get_machine_id
logger = logging.getLogger('LicenseManager')
DATA_DIR = os.environ.get('CRYPTO_BOT_DATA_DIR', os.path.join(os.path.expanduser('~'), 'Crypto Binance System IA', 'Datos'))
LICENSE_FILE = os.path.join(DATA_DIR, 'license.json')
LICENSE_SERVER = os.environ.get('LICENSE_SERVER_URL', '').rstrip('/')
TIERS: Dict[str, Dict] = {'Demo': {'name': 'Demo', 'auto_trader': True, 'max_pairs': 10, 'min_usdt': 1.0, 'max_usdt': 99999.0, 'real_trading': False, 'binance_demo':True, 'color': '#94a3b8', 'desc': 'AutoTrader Demo Binance. Sin comisión mensual. Ilimitado según balance.', 'comision': False}, 'Real': {'name': 'Real', 'auto_trader': True, 'max_pairs': 20, 'min_usdt': 1.0, 'max_usdt': 99999.0, 'real_trading': True, 'binance_demo':True, 'color': '#f0b90b', 'desc': 'AutoTrader Real Binance. Comisión 30% sobre ganancias mensuales. Ilimitado según balance.', 'comision': True}}
DEMO_KEYS = {'DEMO-Demo-0000-0001': 'Demo'}

def _machine_id() -> str:
    """ID del dispositivo (no sensible). Estable entre arranques: la licencia se asocia a él."""
    return hashlib.sha256(_get_machine_id().encode()).hexdigest()[:20]

class LicenseManager:
    CACHE_TTL = 6 * 3600

    def __init__(self):
        self._key = ''
        self._status = 'Demo'
        self._tier = 'Demo'
        self._user = ''
        self._expires = ''
        self._cached_at = 0
        os.makedirs(DATA_DIR, exist_ok=True)
        self._load()
        logger.info(f"Licencia: tier={self._tier} status={self._status} user={self._user or '—'}")

    def _load(self):
        try:
            if os.path.exists(LICENSE_FILE):
                with open(LICENSE_FILE) as f:
                    d = json.load(f)
                self._key = d.get('key', '')
                self._status = d.get('status', 'Demo')
                self._tier = d.get('tier', 'Demo')
                self._user = d.get('user', '')
                self._expires = d.get('expires', '')
                self._cached_at = d.get('cached_at', 0)
        except Exception as e:
            logger.debug(f'Licencia nueva (sin archivo previo): {e}')

    def _save(self):
        try:
            with open(LICENSE_FILE, 'w') as f:
                json.dump({'key': self._key, 'status': self._status, 'tier': self._tier, 'user': self._user, 'expires': self._expires, 'cached_at': self._cached_at}, f, indent=2)
        except Exception as e:
            logger.error(f'Error guardando licencia: {e}')

    def activate(self, key: str) -> Dict:
        """Activa una licencia. Valida contra servidor o modo demo."""
        key = key.strip().upper()
        if not key:
            return {'ok': False, 'error': 'Clave de licencia vacía'}
        if key in DEMO_KEYS:
            tier = DEMO_KEYS[key]
            self._set_valid(key, tier, 'Demo User', '2099-12-31')
            logger.info(f'Licencia DEMO activada: {tier}')
            return {'ok': True, 'tier': tier, 'user': 'Demo User', 'expires': '2099-12-31', 'mode': 'demo'}
        if LICENSE_SERVER:
            try:
                resp = requests.post(f'{LICENSE_SERVER}/api/validate', json={'key': key, 'machine_id': _machine_id(), 'product': 'CryptoBotPro'}, timeout=10, headers={'Content-Type': 'application/json'})
                if resp.status_code == 200:
                    data = resp.json()
                    if data.get('valid'):
                        raw_tier = data.get('tier', 'Real')
                        tier_map = {t.upper(): t for t in TIERS}
                        tier = tier_map.get(raw_tier.upper(), 'Real')
                        user = data.get('user', '')
                        expires = data.get('expires', '')
                        self._set_valid(key, tier, user, expires)
                        logger.info(f'Licencia VÁLIDA: {tier} | usuario={user}')
                        return {'ok': True, 'tier': tier, 'user': user, 'expires': expires, 'mode': 'server'}
                    else:
                        self._invalidate()
                        msg = data.get('message', 'Licencia inválida o expirada')
                        return {'ok': False, 'error': msg}
                else:
                    return {'ok': False, 'error': f'Servidor respondió HTTP {resp.status_code}'}
            except requests.exceptions.Timeout:
                return {'ok': False, 'error': 'Servidor no responde (timeout 10s)'}
            except requests.exceptions.ConnectionError:
                return {'ok': False, 'error': 'No se pudo conectar al servidor de licencias'}
            except Exception as e:
                logger.error(f'Error validando licencia: {e}')
                return {'ok': False, 'error': str(e)}
        return {'ok': False, 'error': 'Sin servidor de licencias configurado. Usa una clave DEMO o configura LICENSE_SERVER_URL en los Secrets.'}

    def refresh(self):
        """Revalida la licencia si el caché expiró."""
        if not self._key or self._tier == 'Demo' or (not LICENSE_SERVER):
            return
        if time.time() - self._cached_at > self.CACHE_TTL:
            logger.info('Refrescando licencia contra servidor...')
            self.activate(self._key)

    def _set_valid(self, key: str, tier: str, user: str, expires: str):
        if tier not in TIERS:
            tier = 'Real'
        self._key = key
        self._status = 'VALID'
        self._tier = tier
        self._user = user
        self._expires = expires
        self._cached_at = int(time.time())
        self._save()

    def _invalidate(self):
        self._status = 'INVALID'
        self._tier = 'Demo'
        self._save()

    def deactivate(self):
        """Desactiva la licencia local."""
        self._key = ''
        self._status = 'Demo'
        self._tier = 'Demo'
        self._user = ''
        self._expires = ''
        self._cached_at = 0
        self._save()

    def get_status(self) -> Dict:
        self.refresh()
        tier_info = TIERS.get(self._tier, TIERS['Demo'])
        masked_key = self._key[:9] + '****' + self._key[-4:] if len(self._key) > 13 else self._key
        return {'key': masked_key, 'status': self._status, 'tier': self._tier, 'user': self._user, 'expires': self._expires, 'features': tier_info, 'server_configured': bool(LICENSE_SERVER), 'server_url': LICENSE_SERVER or '(no configurado)', 'machine_id': _machine_id()}

    @property
    def tier(self) -> str:
        return self._tier

    @property
    def is_valid(self) -> bool:
        return self._status in ('VALID', 'Demo')

    def can_autotrader(self) -> bool:
        return TIERS.get(self._tier, TIERS['Demo']).get('auto_trader', False)

    def can_real_trading(self) -> bool:
        return TIERS.get(self._tier, TIERS['Demo']).get('real_trading', False)

    def max_usdt(self) -> float:
        return float(TIERS.get(self._tier, TIERS['Demo']).get('max_usdt', 10.0))

    def min_usdt(self) -> float:
        return 1.0

    def max_pairs(self) -> int:
        return int(TIERS.get(self._tier, TIERS['Demo']).get('max_pairs', 10))
_instance: Optional[LicenseManager] = None
_instance_lock = threading.Lock()

def get_license() -> LicenseManager:
    global _instance
    if _instance is None:
        with _instance_lock:
            if _instance is None:
                _instance = LicenseManager()
    return _instance

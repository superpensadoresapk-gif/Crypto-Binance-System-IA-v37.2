"""Cliente nativo Binance DEMO/REAL. Sin simulación local ni fondos sintéticos."""
from utils import latency, prom_metrics
import hashlib
import hmac
import time
import logging
import requests
import threading
import os
import math
import uuid
from decimal import Decimal, ROUND_DOWN
from market_data import validate_ohlcv, MarketDataError
from datetime import datetime, timezone
from urllib.parse import urlencode
from typing import Optional, Dict, List, Any
import pandas as pd
logger = logging.getLogger('BinanceClient')
_STABLE_BASES = {'USDC', 'FDUSD', 'TUSD', 'USDP', 'BUSD', 'DAI', 'FRAX', 'USD1', 'USDE', 'RLUSD', 'AEUR', 'EURI', 'XUSD', 'PYUSD', 'USDS', 'BFUSD', 'EUR'}
SPOT_ENDPOINTS = ['https://data-api.binance.vision', 'https://api.binance.com', 'https://api1.binance.com', 'https://api2.binance.com']
FUTURES_ENDPOINTS = ['https://fapi.binance.com', 'https://fapi1.binance.com']
SPOT_DEMO = 'https://demo-api.binance.com'
FUTURES_DEMO = 'https://demo-fapi.binance.com'
MIN_NOTIONAL_USDT = 1.0
ACCOUNT_SNAPSHOT_MAX_AGE_SEC = 90.0
_CB_COOLDOWN = 300

class BinanceClient:
    """
    Cliente unificado Binance Spot + Futuros.
    trading_mode:  "REAL" | "DEMO"
    market_type:   "SPOT" | "FUTURES"
    """
    _exchange_info_cache = {}
    _exchange_info_lock = threading.Lock()
    _CACHE_TTL = 3600

    def __init__(self, api_key: str='', api_secret: str='', use_testnet: bool=False, market_type: str='SPOT', trading_mode: str='REAL'):
        normalized_mode = str(trading_mode).strip().upper()
        normalized_market = str(market_type).strip().upper()
        if normalized_mode not in {'REAL','DEMO'}:
            raise ValueError(f'Modo de trading inválido: {trading_mode!r}')
        if normalized_market not in {'SPOT', 'FUTURES'}:
            raise ValueError(f'Tipo de mercado inválido: {market_type!r}')
        self.api_key = api_key
        self.api_secret = api_secret
        self.market_type = normalized_market
        self.trading_mode = normalized_mode
        if use_testnet:raise ValueError('Usar trading_mode=DEMO; modo TESTNET separado eliminado')
        self.use_testnet=False
        self.execution_backend='EXCHANGE'
        self.use_demo = self.trading_mode == 'DEMO'
        self._endpoint_idx = 0
        self._lock = threading.Lock()
        self._time_offset_ms: float = 0.0
        self._time_sync_monotonic: float = 0.0
        self._time_sync_ttl: float = 30 * 60
        self._time_lock = threading.Lock()
        self.recv_window_ms: int = 5000
        self._thread_errors = threading.local()
        self.last_signed_success = 0.0
        self.account_verified_at = 0.0
        self.account_can_trade: Optional[bool] = None
        self._account_snapshot_record = (0.0, '')
        self._cb_down_until: float = 0.0
        self._cb_fail_count: int = 0
        self._rl_until_public: float = 0.0
        self._rl_until_signed: float = 0.0
        self.session = requests.Session()
        _adapter = requests.adapters.HTTPAdapter(pool_connections=60, pool_maxsize=100, max_retries=0)
        self.session.mount('https://', _adapter)
        self.session.mount('http://', _adapter)
        self.session.headers.update({'Content-Type': 'application/json', 'User-Agent': 'CryptoBotPro/36.2.2.88'})
        self._PRICE_TTL = float(os.getenv('PRICE_CACHE_TTL_SEC', '2.0'))
        self._KL_TTL = float(os.getenv('KLINE_CACHE_TTL_SEC', '8.0'))
        self._KL_MAX = int(os.getenv('KLINE_CACHE_MAX', '120'))
        self._price_cache: Dict[str, tuple] = {}
        self._klines_cache: Dict[tuple, tuple] = {}
        self._cache_lock = threading.Lock()
        self._position_mode_cache = None
        self._position_mode_cache_at = 0.0

    def _base_url(self,signed=False):
        if self.trading_mode=="DEMO":return FUTURES_DEMO if self.market_type=="FUTURES" else SPOT_DEMO
        return "https://fapi.binance.com" if self.market_type=="FUTURES" else "https://api.binance.com"

    def _api_prefix(self, base_url: str, version: int=1) -> str:
        if 'data-api.binance.vision' in base_url:
            return '/api/v3'
        if self.market_type == 'FUTURES':
            return f'/fapi/v{version}'
        return '/api/v3'

    def _rotate_endpoint(self):
        with self._lock:
            self._endpoint_idx += 1

    def _timestamp_ms(self) -> int:
        return int(time.time() * 1000 + self._time_offset_ms)

    def _sign(self, params: dict) -> dict:
        signed_params = dict(params)
        signed_params.pop('signature', None)
        signed_params['recvWindow'] = signed_params.get('recvWindow', self.recv_window_ms)
        signed_params['timestamp'] = self._timestamp_ms()
        query = urlencode(signed_params)
        sig = hmac.new(self.api_secret.encode('utf-8'), query.encode('utf-8'), hashlib.sha256).hexdigest()
        signed_params['signature'] = sig
        return signed_params

    def _sync_time(self, force: bool=False) -> bool:
        now_mono = time.monotonic()
        if not force and self._time_sync_monotonic and (now_mono - self._time_sync_monotonic < self._time_sync_ttl):
            return True
        with self._time_lock:
            now_mono = time.monotonic()
            if not force and self._time_sync_monotonic and (now_mono - self._time_sync_monotonic < self._time_sync_ttl):
                return True
            base = self._base_url(signed=True)
            url = base + self._api_prefix(base) + '/time'
            best_sample = None
            for _ in range(1):
                local_start_ms = time.time() * 1000
                mono_start = time.monotonic()
                try:
                    resp = self.session.request('GET', url, timeout=(3, 3))
                    elapsed_ms = (time.monotonic() - mono_start) * 1000
                    if resp.status_code != 200:
                        continue
                    server_time = float(resp.json()['serverTime'])
                    local_midpoint_ms = local_start_ms + elapsed_ms / 2
                    sample = (elapsed_ms, server_time - local_midpoint_ms)
                    if best_sample is None or sample[0] < best_sample[0]:
                        best_sample = sample
                except Exception:
                    continue
            if best_sample is None:
                return False
            elapsed_ms, offset_ms = best_sample
            self._time_offset_ms = offset_ms
            self._time_sync_monotonic = time.monotonic()
            return True

    @property
    def last_error(self) -> Optional[Dict[str, Any]]:
        """Error de la última petición de ESTE hilo. El escáner y las órdenes comparten cliente:
        un error ajeno no debe decidir si una orden sin respuesta fue rechazada."""
        return getattr(self._thread_errors, 'value', None)

    @last_error.setter
    def last_error(self, value: Optional[Dict[str, Any]]) -> None:
        self._thread_errors.value = value

    def _set_last_error(self, kind: str, message: str, *, status: int=None, code: int=None, path: str=None):
        self.last_error = {'kind': kind, 'message': message, 'status': status, 'code': code, 'path': path}

    def _last_error_summary(self) -> str:
        if not self.last_error:
            return 'causa no determinada'
        parts = []
        if self.last_error.get('code') is not None:
            parts.append(f"código Binance {self.last_error['code']}")
        elif self.last_error.get('status') is not None:
            parts.append(f"HTTP {self.last_error['status']}")
        parts.append(self.last_error.get('message') or self.last_error.get('kind', 'error'))
        return ' — '.join(parts)

    def _reset_session(self):
        try:
            self.session.close()
        except Exception:
            pass
        self.session = requests.Session()
        _adapter = requests.adapters.HTTPAdapter(pool_connections=60, pool_maxsize=100, max_retries=0)
        self.session.mount('https://', _adapter)
        self.session.mount('http://', _adapter)
        self.session.headers.update({'Content-Type': 'application/json', 'User-Agent': 'CryptoBotPro/36.2.2.88'})

    def _is_dns_error(self, exc: Exception) -> bool:
        msg = str(exc)
        return any((x in msg for x in ['NameResolutionError', 'getaddrinfo', 'Failed to resolve']))

    def _request(self, method: str, path: str, params: dict=None, signed: bool=False, retries: int=2, version: int=1) -> Optional[Any]:
        method = str(method).upper()
        mutating = method not in {'GET', 'HEAD'}
        if mutating:
            live_gate = os.environ.get('BINANCE_REAL_TRADING_ENABLED', '').strip().lower() in {'1', 'true', 'yes', 'on'}
            if method not in {'POST', 'PUT', 'PATCH', 'DELETE'} or not signed or (not self.api_key) or (not self.api_secret):
                self._set_last_error('credentials_required', 'Mutación requiere método admitido, firma y API key/secret', path=path)
                return None
            if self.trading_mode == 'REAL' and (not live_gate or os.environ.get('REPLIT_DEV_DOMAIN')):
                detail = 'Órdenes REAL bloqueadas: requieren BINANCE_REAL_TRADING_ENABLED=1 en ejecución local; hosting Replit expuesto no está permitido.'
                self._set_last_error('live_trading_disabled', detail, path=path)
                return None
        if signed and (not self.api_key or not self.api_secret):
            self._set_last_error('credentials_required', 'Consulta firmada requiere key/secret', path=path)
            return None
        base_params = dict(params or {})
        self.last_error = None
        if mutating:
            retries = 1
        now = time.time()
        rl_check = self._rl_until_signed if signed else self._rl_until_public
        if now < rl_check:
            self._set_last_error('rate_limit_pause', 'pausa local por rate limit activa', path=path)
            return None
        if signed and self._cb_down_until and (now < self._cb_down_until):
            self._set_last_error('circuit_breaker', 'circuit-breaker de conectividad activo', path=path)
            return None
        if signed:
            self._sync_time()
        timeout = (3, 8) if signed else (3, 6)
        attempt = 0
        time_retry_used = False
        while attempt < retries:
            attempt += 1
            try:
                base = self._base_url(signed=signed)
                url = base + self._api_prefix(base, version=version) + path
                request_params = self._sign(base_params) if signed else dict(base_params)
                if attempt > 1:
                    time.sleep(0.5 * attempt)
                resp = self.session.request(method, url, params=request_params, timeout=timeout, headers={'X-MBX-APIKEY': self.api_key} if signed else {})
                if resp.status_code in (200, 202):
                    if signed:
                        self.last_signed_success = time.time()
                    if self._cb_fail_count > 0:
                        self._cb_fail_count = 0
                        self._cb_down_until = 0.0
                    self.last_error = None
                    try:
                        return resp.json()
                    except Exception:
                        return {} if resp.status_code == 202 else None
                try:
                    error_payload = resp.json()
                except Exception:
                    error_payload = {}
                error_code = error_payload.get('code')
                error_message = error_payload.get('msg') or resp.text[:200]
                self._set_last_error('binance_http', error_message, status=resp.status_code, code=error_code, path=path)
                if path=='/order/cancelReplace' and isinstance(error_payload.get('data'),dict):self.last_error['operation_results']=error_payload['data']
                if mutating and (resp.status_code >= 500 or error_code in {-1006, -1007}):
                    self.last_error['result_unknown'] = True
                if signed and error_code == -1021 and (not time_retry_used):
                    time_retry_used = True
                    if self._sync_time(force=True):
                        attempt -= 1
                        continue
                    return None
                if resp.status_code in (429, 418):
                    pause = 60
                    if 'Retry-After' in resp.headers:
                        try:
                            pause = int(resp.headers['Retry-After'])
                        except Exception:
                            pass
                    if signed:
                        self._rl_until_signed = time.time() + pause
                    else:
                        self._rl_until_public = time.time() + pause
                    return None
                if error_code == -1121:
                    return None
                return None
            except requests.exceptions.Timeout:
                self._set_last_error('mutation_unknown' if mutating else 'timeout', 'tiempo de espera agotado', path=path)
                if mutating:
                    self.last_error['result_unknown'] = True
                if signed:
                    return None
                self._rotate_endpoint()
                time.sleep(1)
            except Exception as e:
                if mutating:
                    self._set_last_error('mutation_unknown', f'Resultado desconocido ({type(e).__name__}); no se reintenta', path=path)
                    self.last_error['result_unknown'] = True
                    return None
                if self._is_dns_error(e) and signed and self.use_demo:
                    self._cb_fail_count += 1
                    self._cb_down_until = time.time() + _CB_COOLDOWN
                    self._set_last_error('dns', f'DNS no resuelve ({type(e).__name__})', path=path)
                    return None
                self._set_last_error('connection', f'Conectividad falló ({type(e).__name__})', path=path)
                self._reset_session()
                self._rotate_endpoint()
                time.sleep(2 ** attempt)
        return None

    def ping(self) -> bool:
        """Verifica conectividad con Binance via /ping (endpoint público, sin firma).
        Retorna True si Binance respondió correctamente, False en cualquier otro caso.
        Si la respuesta es negativa, self.last_error contiene el detalle del error.
        """
        data = self._request('GET', '/ping', retries=1)
        return data is not None

    def get_price(self, symbol: str) -> float:
        now = time.time()
        with self._cache_lock:
            cached = self._price_cache.get(symbol)
            if cached and now - cached[0] < self._PRICE_TTL:
                return cached[1]
        data = self._request('GET', '/ticker/price', {'symbol': symbol})
        price = 0.0
        if data and data.get('price'):
            price = float(data['price'])
        if not math.isfinite(price):
            self._set_last_error('invalid_price', 'Cotización no finita', path='/ticker/price')
            return 0.0
        if price > 0.0:
            with self._cache_lock:
                self._price_cache[symbol] = (now, price)
        return price

    def get_klines(self, symbol: str, interval: str, limit: int=500) -> Optional[pd.DataFrame]:
        cache_key = (symbol, interval, int(limit))
        now = time.time()
        with self._cache_lock:
            cached = self._klines_cache.get(cache_key)
            if cached and now - cached[0] < self._KL_TTL:
                return cached[1].copy(deep=True)
        with latency.span('fetch.klines'):
            data = self._request('GET', '/klines', {'symbol': symbol, 'interval': interval, 'limit': limit})
        if not data:
            return None
        try:
            df = pd.DataFrame(data, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume', 'close_time', 'quote_volume', 'trades', 'taker_buy_base', 'taker_buy_quote', 'ignore'])
            df['timestamp'] = pd.to_datetime(df['timestamp'], unit='ms', utc=True)
            df['close_time'] = pd.to_numeric(df['close_time'], errors='coerce')
            for col in ['open', 'high', 'low', 'close', 'volume']:
                df[col] = df[col].astype(float)
            df = df.loc[df['close_time'] <= int(time.time() * 1000)]
            if not df.empty:
                prom_metrics.set_last_bar_close(df['close_time'].iloc[-1] / 1000.0)
            df = df[['timestamp', 'open', 'high', 'low', 'close', 'volume']]
            df = validate_ohlcv(df, interval, now=datetime.now(timezone.utc), min_bars=1)
        except (MarketDataError, TypeError, ValueError, KeyError, OverflowError) as exc:
            self._set_last_error('invalid_klines', str(exc), path='/klines')
            return None
        df.attrs.update(market_type=self.market_type, trading_mode=self.trading_mode, data_source=self._base_url(signed=False))
        with self._cache_lock:
            if len(self._klines_cache) >= self._KL_MAX:
                oldest_key = next(iter(self._klines_cache))
                self._klines_cache.pop(oldest_key, None)
            self._klines_cache[cache_key] = (now, df)
        return df

    def cleanup_expired_caches(self, now: Optional[float]=None) -> Dict[str, int]:
        """Elimina solo cachés de mercado expiradas; nunca purga datos vigentes."""
        now = time.time() if now is None else float(now)
        removed = {'prices': 0, 'klines': 0, 'exchange_info': 0}
        with self._cache_lock:
            for key, value in list(self._price_cache.items()):
                try:
                    expired = now - float(value[0]) >= self._PRICE_TTL
                except (TypeError, ValueError, IndexError):
                    expired = True
                if expired:
                    self._price_cache.pop(key, None)
                    removed['prices'] += 1
            for key, value in list(self._klines_cache.items()):
                try:
                    expired = now - float(value[0]) >= self._KL_TTL
                except (TypeError, ValueError, IndexError):
                    expired = True
                if expired:
                    self._klines_cache.pop(key, None)
                    removed['klines'] += 1
        info_key = f"{self.market_type}_{self.trading_mode}_{'EXCHANGE'}"
        with type(self)._exchange_info_lock:
            cached_info = self._exchange_info_cache.get(info_key)
            if cached_info is not None:
                try:
                    expired = now - float(cached_info.get('time', 0)) >= self._CACHE_TTL
                except (AttributeError, TypeError, ValueError):
                    expired = True
                if expired:
                    self._exchange_info_cache.pop(info_key, None)
                    removed['exchange_info'] = 1
        return removed

    def get_exchange_info(self) -> Optional[Dict]:
        cache_key = f"{self.market_type}_{self.trading_mode}_{'EXCHANGE'}"
        with type(self)._exchange_info_lock:
            cached = self._exchange_info_cache.get(cache_key)
            if cached and time.time() - cached['time'] < self._CACHE_TTL:
                return cached['data']
        data = self._request('GET', '/exchangeInfo')
        if data:
            with type(self)._exchange_info_lock:
                self._exchange_info_cache[cache_key] = {'time': time.time(), 'data': data}
        return data

    def get_symbol_info(self, symbol: str) -> Dict:
        """
        Devuelve la información de negociación de un símbolo.

        AutoTrader necesita esta validación antes de abrir una posición. La
        respuesta de ``exchangeInfo`` es específica del mercado (Spot o
        Futures) y ya está cacheada por ``get_exchange_info``, por lo que no
        hacemos una petición adicional por símbolo.

        Siempre devuelve un diccionario con ``is_tradable``. En caso de fallo
        de red o símbolo inexistente se devuelve ``False`` de forma
        conservadora: nunca se debe intentar abrir una orden si no se pudo
        verificar el símbolo.
        """
        normalized = str(symbol or '').strip().upper()
        unavailable = {'symbol': normalized, 'status': 'UNKNOWN', 'is_tradable': False, 'reason': 'exchangeInfo no disponible o símbolo inválido'}
        if not normalized:
            return unavailable
        try:
            exchange_info = self.get_exchange_info()
            if not exchange_info:
                return unavailable
            symbol_info = next((item for item in exchange_info.get('symbols', []) if str(item.get('symbol', '')).upper() == normalized), None)
            if not symbol_info:
                return {**unavailable, 'reason': f'Símbolo {normalized} no encontrado en exchangeInfo'}
            status = str(symbol_info.get('status', 'UNKNOWN')).upper()
            if status != 'TRADING':
                return {**symbol_info, 'is_tradable': False, 'reason': f'Estado de símbolo no operable: {status}'}
            if self.market_type == 'FUTURES':
                is_tradable = symbol_info.get('contractType', 'PERPETUAL') == 'PERPETUAL'
            else:
                is_tradable = symbol_info.get('isSpotTradingAllowed', True) is True
            return {**symbol_info, 'is_tradable': bool(is_tradable), 'reason': 'OK' if is_tradable else 'Símbolo no permitido para este mercado'}
        except Exception as exc:
            logger.warning('Error obteniendo información de %s: %s', normalized, exc)
            return {**unavailable, 'reason': f'Error verificando símbolo: {exc}'}

    def get_all_usdt_symbols(self, min_volume_24h: float=0.0) -> Optional[List[str]]:
        """
        Obtiene todos los símbolos USDT en trading.
        
        Parámetro opcional:
            min_volume_24h: Si > 0, filtra solo pares con volumen 24h >= este valor en USDT.
                           Requiere una llamada adicional a /ticker/24hr para obtener volúmenes.
        
        Retorna lista ordenada de símbolos que cumplen los criterios.
        """
        info = self.get_exchange_info()
        if not info or 'symbols' not in info:
            return None
        result = []
        symbols_to_check = []
        for s in info['symbols']:
            if s.get('quoteAsset') != 'USDT' or s.get('status') != 'TRADING':
                continue
            _base = str(s.get('baseAsset', '')).upper()
            if _base in _STABLE_BASES:
                continue
            if self.market_type == 'FUTURES':
                if s.get('contractType') != 'PERPETUAL':
                    continue
            elif not s.get('isSpotTradingAllowed', True):
                continue
            symbols_to_check.append(s['symbol'])
        if min_volume_24h > 0 and symbols_to_check:
            try:
                tickers = self._request('GET', '/ticker/24hr', version=1)
                if tickers:
                    volume_map = {}
                    if isinstance(tickers, list):
                        for t in tickers:
                            sym = t.get('symbol', '')
                            vol_quote = float(t.get('quoteVolume', 0) or 0)
                            volume_map[sym] = vol_quote
                    elif isinstance(tickers, dict):
                        sym = tickers.get('symbol', '')
                        vol_quote = float(tickers.get('quoteVolume', 0) or 0)
                        volume_map[sym] = vol_quote
                    for sym in symbols_to_check:
                        vol = volume_map.get(sym, 0)
                        if vol >= min_volume_24h:
                            result.append(sym)
                        else:
                            logger.debug(f'Filtro volumen: {sym} tiene {vol:.2f} USDT < {min_volume_24h:.2f}')
                    logger.info(f'📊 Filtro volumen 24h (≥${min_volume_24h:,.0f}): {len(result)}/{len(symbols_to_check)} pares seleccionados')
                else:
                    logger.warning(f'No se pudo obtener datos de volumen 24h. Usando lista segura de alta liquidez.')
                    safe_defaults = {'BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'ADAUSDT', 'NEARUSDT', 'INJUSDT', 'SUIUSDT'}
                    result = [s for s in symbols_to_check if s in safe_defaults]
            except Exception as e:
                logger.warning(f'Error al obtener volumen 24h: {e}. Usando lista segura de alta liquidez.')
                safe_defaults = {'BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'ADAUSDT', 'NEARUSDT', 'INJUSDT', 'SUIUSDT'}
                result = [s for s in symbols_to_check if s in safe_defaults]
        else:
            result = symbols_to_check
        result.sort()
        return result

    def get_account(self) -> Optional[Dict]:
        if not self.api_key or not self.api_secret:
            return None
        v = 2 if self.market_type == 'FUTURES' else 1
        fingerprint = self._account_credential_fingerprint()
        account=self._request('GET','/account',signed=True,version=v)
        holdings = 'assets' if self.market_type == 'FUTURES' else 'balances'
        valid = isinstance(account, dict) and isinstance(account.get('canTrade'), bool) and isinstance(account.get(holdings), list)
        self.account_can_trade = account['canTrade'] if valid else None
        self.account_verified_at = time.time() if valid else 0.0
        self._account_snapshot_record = (self.account_verified_at, fingerprint if valid else '')
        return account

    def _account_credential_fingerprint(self) -> str:
        """Huella de claves y destino: el snapshot de una cuenta no sirve para otra."""
        material = '\0'.join((self.api_key, self.api_secret, self.trading_mode, self.market_type))
        return hashlib.sha256(material.encode('utf-8')).hexdigest()

    @property
    def account_snapshot_verified(self) -> bool:
        """GET /account correcto y reciente con estas mismas claves y destino. No consulta Binance."""
        verified_at, fingerprint = self._account_snapshot_record
        age = time.time() - verified_at
        return 0 <= age <= ACCOUNT_SNAPSHOT_MAX_AGE_SEC and hmac.compare_digest(fingerprint, self._account_credential_fingerprint())

    def get_balance(self, asset: str='USDT') -> Optional[float]:
        if not self.api_key or not self.api_secret:
            return None
        if self.market_type == 'FUTURES':
            data = self._request('GET', '/balance', signed=True, version=2)
            if data and isinstance(data, list):
                for b in data:
                    if b.get('asset') == asset:
                        return float(b.get('availableBalance', b.get('balance', 0)))
                return 0.0
        account = self.get_account()
        if account is None:
            return None
        balances = account.get('assets' if self.market_type == 'FUTURES' else 'balances', [])
        for b in balances:
            if b.get('asset') == asset:
                return float(b.get('availableBalance' if self.market_type == 'FUTURES' else 'free', 0))
        return 0.0

    def get_open_positions(self) -> Optional[List[Dict]]:
        if self.market_type != 'FUTURES':
            return []
        if not self.api_key or not self.api_secret:
            return None
        data = self._request('GET', '/positionRisk', signed=True, version=2)
        if data is None:
            return None
        return [p for p in data if float(p.get('positionAmt', 0)) != 0]

    def place_market_order(self, symbol: str, side: str, quantity: float=None, quote_quantity: float=None, reduce_only: bool=False, client_order_id: str=None) -> Optional[Dict]:
        side = str(side).upper()
        if side not in {'BUY', 'SELL'} or not symbol:
            self._set_last_error('invalid_side', 'Dirección/símbolo inválido', path='/order')
            return None
        lot = self.get_lot_size(symbol)
        if not lot:
            self._set_last_error('symbol_filters_unknown', 'Filtros del símbolo no verificables', path='/exchangeInfo')
            return None
        step = lot.get('marketStepSize') or lot.get('stepSize')
        qty = self.adjust_quantity(quantity, step) if quantity is not None else None
        if qty is not None and (qty <= 0 or qty < float(lot.get('marketMinQty', lot.get('minQty', 0)))):
            self._set_last_error('quantity_below_minimum', 'Cantidad inválida/bajo mínimo', path='/order')
            return None
        if not self.api_key or not self.api_secret:
            return None
        params = {'symbol': symbol, 'side': side, 'type': 'MARKET', 'newOrderRespType': 'FULL' if self.market_type=='SPOT' else 'RESULT', 'newClientOrderId': client_order_id or 'cbs_m_' + uuid.uuid4().hex[:24]}
        if self.market_type == 'FUTURES':
            mode = self.get_position_mode()
            if mode is None or qty is None:
                return None
            params['quantity'] = format(Decimal(str(qty)), 'f')
            if mode:
                params['positionSide'] = ('SHORT' if side == 'BUY' else 'LONG') if reduce_only else 'LONG' if side == 'BUY' else 'SHORT'
            elif reduce_only:
                params['reduceOnly'] = 'true'
        elif quote_quantity is not None:
            if not math.isfinite(float(quote_quantity)) or float(quote_quantity) <= 0:
                return None
            params['quoteOrderQty'] = format(Decimal(str(quote_quantity)), 'f')
        elif qty is not None:
            params['quantity'] = format(Decimal(str(qty)), 'f')
        else:
            return None
        with latency.span('order.ack'):
            return self._request('POST', '/order', params=params, signed=True)

    def place_limit_order(self, symbol: str, side: str, quantity: float, price: float, reduce_only: bool=False, client_order_id: str=None) -> Optional[Dict]:
        side = str(side).upper()
        lot, tick = (self.get_lot_size(symbol), self.get_tick_size(symbol))
        qty, limit = (self.adjust_quantity(quantity, lot.get('stepSize', '0')), self.adjust_price(price, tick))
        if side not in {'BUY', 'SELL'} or qty <= 0 or limit <= 0 or (not lot):
            return None
        if not self.api_key or not self.api_secret:
            return None
        params = {'symbol': symbol, 'side': side, 'type': 'LIMIT', 'timeInForce': 'GTC', 'quantity': format(Decimal(str(qty)), 'f'), 'price': format(Decimal(str(limit)), 'f'), 'newClientOrderId': client_order_id or 'cbs_l_' + uuid.uuid4().hex[:24], 'newOrderRespType': 'FULL' if self.market_type=='SPOT' else 'RESULT'}
        if self.market_type == 'FUTURES':
            mode = self.get_position_mode()
            if mode is None:
                return None
            if mode:
                params['positionSide'] = ('SHORT' if side == 'BUY' else 'LONG') if reduce_only else 'LONG' if side == 'BUY' else 'SHORT'
            elif reduce_only:
                params['reduceOnly'] = 'true'
        with latency.span('order.ack'):
            return self._request('POST', '/order', params=params, signed=True)

    def place_stop_market_order(self, symbol: str, side: str, stop_price: float, quantity: float, close_position: bool=True, client_order_id: str=None) -> Optional[Dict]:
        if self.market_type == 'FUTURES':
            return self.place_conditional_market_order(symbol, side, 'STOP_MARKET', stop_price, quantity, close_position=close_position, client_order_id=client_order_id)
        lot, tick = (self.get_lot_size(symbol), self.get_tick_size(symbol))
        qty, stop = (self.adjust_quantity(quantity, lot.get('stepSize', '0')), self.adjust_price(stop_price, tick))
        if qty <= 0 or stop <= 0 or str(side).upper() not in {'BUY', 'SELL'}:
            return None
        params = {'symbol': symbol, 'side': side, 'type': 'STOP_LOSS', 'stopPrice': format(Decimal(str(stop)), 'f'), 'quantity': format(Decimal(str(qty)), 'f'), 'newClientOrderId': client_order_id or 'cbs_sl_' + uuid.uuid4().hex[:24]}
        return self._request('POST', '/order', params=params, signed=True)

    def place_conditional_market_order(self, symbol: str, side: str, order_type: str, trigger_price: float, quantity: float, *, tick_size: Optional[str]=None, close_position: bool=True, client_order_id: str=None) -> Optional[Dict]:
        order_type, side = (str(order_type).upper(), str(side).upper())
        if order_type not in {'STOP_MARKET', 'TAKE_PROFIT_MARKET'} or side not in {'BUY', 'SELL'}:
            return None
        lot, tick = (self.get_lot_size(symbol), tick_size or self.get_tick_size(symbol))
        qty = self.adjust_quantity(quantity, lot.get('stepSize', '0'))
        trigger = self.adjust_price(trigger_price, tick)
        if self.market_type != 'FUTURES' or not lot or qty <= 0 or (trigger <= 0):
            return None
        if not self.api_key or not self.api_secret:
            return None
        mode = self.get_position_mode()
        if mode is None:
            return None
        params = {'algoType': 'CONDITIONAL', 'symbol': symbol, 'side': side, 'type': order_type, 'triggerPrice': format(Decimal(str(trigger)), 'f'), 'clientAlgoId': client_order_id or 'cbs_a_' + uuid.uuid4().hex[:24], 'workingType': 'MARK_PRICE'}
        if close_position:
            params['closePosition'] = 'true'
        else:
            params['quantity'] = format(Decimal(str(qty)), 'f')
            if not mode:
                params['reduceOnly'] = 'true'
        if mode:
            params['positionSide'] = 'LONG' if side == 'SELL' else 'SHORT'
        data = self._request('POST', '/algoOrder', params=params, signed=True)
        if isinstance(data, dict) and data.get('algoId'):
            data.setdefault('orderId', data['algoId'])
            data.setdefault('status', data.get('algoStatus', 'NEW'))
        return data

    def cancel_algo_order(self,symbol,algo_id=None,client_order_id=None):
        if self.market_type!="FUTURES" or not (algo_id or client_order_id):return None
        # La tabla oficial usa nombres lowercase para CANCEL (QUERY usa camelCase).
        params={"algoid":algo_id} if algo_id else {"clientalgoid":client_order_id}
        result=self._request("DELETE","/algoOrder",params,signed=True)
        error=self.last_error or {}
        if result is None and not error.get("result_unknown") and error.get("code") in {-1102,-1103,-1104}:
            # Compatibilidad solo ante rechazo PARAMÉTRICO definitivo; nunca ante timeout.
            params={"algoId":algo_id} if algo_id else {"clientAlgoId":client_order_id}
            result=self._request("DELETE","/algoOrder",params,signed=True)
        return result

    def get_algo_order(self, symbol: str, algo_id: int) -> Optional[Dict]:
        if self.market_type != 'FUTURES' or not self.api_key or (not self.api_secret) or (not symbol) or (not algo_id):
            return None
        return self._request('GET', '/algoOrder', {'algoId': algo_id}, signed=True)

    def get_algo_order_by_client_id(self, symbol, client_order_id):
        if self.market_type != 'FUTURES' or not self.api_key or (not self.api_secret) or (not client_order_id):
            return None
        return self._request('GET', '/algoOrder', {'clientAlgoId': client_order_id}, signed=True)

    def get_open_algo_orders(self, symbol: str=None) -> Optional[List[Dict]]:
        if self.market_type != 'FUTURES' or not self.api_key or (not self.api_secret):
            return None
        params = {'symbol': symbol} if symbol else {}
        data = self._request('GET', '/openAlgoOrders', params=params, signed=True)
        return data if isinstance(data, list) else None

    def get_position_mode(self) -> Optional[bool]:
        """Devuelve True para Hedge, False para One-way y None si no se verificó."""
        if self.market_type != 'FUTURES' or not self.api_key or (not self.api_secret):
            return None
        if self._position_mode_cache is not None and time.monotonic() - self._position_mode_cache_at < 60:
            return self._position_mode_cache
        data = self._request('GET', '/positionSide/dual', signed=True)
        if not isinstance(data, dict) or 'dualSidePosition' not in data:
            return None
        value = data.get('dualSidePosition')
        if isinstance(value, bool):
            self._position_mode_cache, self._position_mode_cache_at = (value, time.monotonic())
            return value
        if isinstance(value, str) and value.strip().lower() in {'true', 'false'}:
            result = value.strip().lower() == 'true'
            self._position_mode_cache, self._position_mode_cache_at = (result, time.monotonic())
            return result
        self._set_last_error('invalid_response', 'Respuesta inválida al consultar el modo Futures', path='/positionSide/dual')
        return None

    def get_position_risk(self, symbol: str=None) -> Optional[List[Dict]]:
        """Consulta Position Information V3; None significa que no pudo verificarse."""
        if self.market_type != 'FUTURES' or not self.api_key or (not self.api_secret):
            return None
        params = {'symbol': symbol} if symbol else {}
        data = self._request('GET', '/positionRisk', params=params, signed=True, version=3)
        return data if isinstance(data, list) else None

    def verify_position_flat(self, symbol: str, entry_side: str, *, attempts: int=3, poll_interval: float=0.35, tolerance: float=1e-12) -> Optional[bool]:
        """Verifica solo la dirección de la posición cerrada; None = consulta desconocida."""
        if not symbol or str(entry_side).upper() not in {'BUY', 'SELL'}:
            return None
        side = str(entry_side).upper()
        for attempt in range(max(1, min(int(attempts), 5))):
            rows = self.get_position_risk(symbol)
            if rows is None:
                return None
            still_open = False
            for row in rows:
                if not isinstance(row, dict):
                    return None
                if str(row.get('symbol', '')).upper() != symbol.upper():
                    continue
                try:
                    amount = float(row.get('positionAmt') or 0.0)
                except (TypeError, ValueError):
                    return None
                if not math.isfinite(amount):
                    return None
                position_side = str(row.get('positionSide', 'BOTH')).upper()
                if position_side == 'LONG':
                    matches = side == 'BUY'
                elif position_side == 'SHORT':
                    matches = side == 'SELL'
                elif position_side == 'BOTH':
                    matches = side == 'BUY' and amount > tolerance or (side == 'SELL' and amount < -tolerance)
                else:
                    return None
                if matches and abs(amount) > tolerance:
                    still_open = True
                    break
            if not still_open:
                return True
            if attempt + 1 < max(1, min(int(attempts), 5)):
                time.sleep(max(0.0, min(float(poll_interval), 2.0)))
        return False

    def verify_emergency_close(self, symbol: str, entry_side: str, close_response: Optional[Dict]) -> Dict[str, Any]:
        """Confirma ACK y exposición tras cierre; no reenvía órdenes nunca."""
        response = close_response if isinstance(close_response, dict) else {}
        order_id = response.get('orderId')
        status = str(response.get('status') or '').upper()
        accepted_statuses = {'NEW', 'PARTIALLY_FILLED', 'FILLED'}
        order_state = response
        if order_id and status not in accepted_statuses:
            queried = self.get_order(symbol, order_id)
            if isinstance(queried, dict):
                order_state = queried
                status = str(queried.get('status') or '').upper()
        ack = bool(order_id and status in accepted_statuses)
        flat = self.verify_position_flat(symbol, entry_side)
        state = 'FLAT' if flat is True else 'OPEN' if flat is False else 'UNKNOWN'
        return {'state': state, 'order_ack': ack, 'order_id': order_id, 'order_status': status or None, 'executed_qty': (order_state or {}).get('executedQty'), 'verification_source': 'futures_position_risk_v3' if flat is not None else 'unavailable'}

    def cancel_order(self, symbol: str, order_id: int) -> Optional[Dict]:
        if not self.api_key or not self.api_secret:
            return None
        return self._request('DELETE', '/order', {'symbol': symbol, 'orderId': order_id}, signed=True)

    def cancel_all_orders(self, symbol: str) -> Optional[Dict]:
        if not self.api_key or not self.api_secret:
            return None
        return self._request('DELETE', '/allOpenOrders', {'symbol': symbol}, signed=True)

    def set_leverage(self, symbol: str, leverage: int) -> Optional[Dict]:
        if self.market_type != 'FUTURES' or not self.api_key or (not self.api_secret):
            return None
        return self._request('POST', '/leverage', {'symbol': symbol, 'leverage': leverage}, signed=True)

    def set_margin_type(self, symbol: str, margin_type: str='ISOLATED') -> Optional[Dict]:
        if self.market_type != 'FUTURES' or not self.api_key or (not self.api_secret):
            return None
        return self._request('POST', '/marginType', {'symbol': symbol, 'marginType': margin_type}, signed=True)

    def close_position(self, symbol: str, side: str, quantity: float) -> Optional[Dict]:
        if self.market_type != 'FUTURES':
            return None
        close_side = 'SELL' if str(side).upper() == 'BUY' else 'BUY' if str(side).upper() == 'SELL' else ''
        return self.place_market_order(symbol, close_side, quantity=quantity, reduce_only=True)

    def get_lot_size(self, symbol):
        try:
            info = self.get_exchange_info() or {}
            row = next((r for r in info.get('symbols', []) if r.get('symbol') == symbol), None)
            if not row:
                return {}
            result = {'minNotional': '0', 'maxNotional': '0'}
            for f in row.get('filters', []):
                kind = f.get('filterType')
                if kind == 'LOT_SIZE':
                    result.update(stepSize=f['stepSize'], minQty=f['minQty'], maxQty=f.get('maxQty', '0'))
                elif kind == 'MARKET_LOT_SIZE':
                    for key in ('stepSize', 'minQty', 'maxQty'):
                        if float(f.get(key, 0)) > 0:
                            result['market' + key[0].upper() + key[1:]] = str(f[key])
                elif kind in {'MIN_NOTIONAL', 'NOTIONAL'}:
                    result['minNotional'] = str(f.get('minNotional', f.get('notional', 0)))
                    result['maxNotional'] = str(f.get('maxNotional', 0))
            if float(result.get('stepSize', 0)) <= 0 or any((not math.isfinite(float(v)) or float(v) < 0 for v in result.values())):
                return {}
            return result
        except (TypeError, ValueError, KeyError, AttributeError):
            return {}

    def get_tick_size(self, symbol: str) -> str:
        info = self.get_exchange_info()
        if not info:
            return '0'
        for s in info.get('symbols', []):
            if s.get('symbol') == symbol:
                for f in s.get('filters', []):
                    if f.get('filterType') == 'PRICE_FILTER':
                        return str(f.get('tickSize', '0'))
        return '0'

    def adjust_price(self, price: float, tick_size: str) -> float:
        return self.adjust_quantity(price, tick_size)

    def adjust_quantity(self, quantity: float, step_size: str) -> float:
        try:
            step, value = (Decimal(str(step_size)), Decimal(str(quantity)))
            if not step.is_finite() or step <= 0 or (not value.is_finite()) or (value <= 0):
                return 0.0
            return float((value // step * step).quantize(step.normalize(), rounding=ROUND_DOWN))
        except (ValueError, TypeError, ArithmeticError):
            return 0.0

    def get_order(self, symbol: str, order_id: int) -> Optional[Dict]:
        """Estado de una orden específica por ID."""
        if not self.api_key or not self.api_secret or (not symbol) or (not order_id):
            return None
        return self._request('GET', '/order', {'symbol': symbol, 'orderId': order_id}, signed=True)

    def get_order_by_client_id(self, symbol: str, client_order_id: str) -> Optional[Dict]:
        if not symbol or not client_order_id:
            return None
        return self._request('GET', '/order', {'symbol': symbol, 'origClientOrderId': client_order_id}, signed=True)

    def get_open_orders(self, symbol: str=None) -> Optional[List[Dict]]:
        """Órdenes abiertas para Spot o Futuros. None = estado no verificable."""
        if not self.api_key:
            return None
        params: Dict = {}
        if symbol:
            params['symbol'] = symbol
        data = self._request('GET', '/openOrders', params=params, signed=True)
        if data is None:
            return None
        return data if isinstance(data, list) else None

    def get_all_orders(self, symbol: str, limit: int=20) -> List[Dict]:
        """Historial de órdenes (abiertas + cerradas) para un símbolo."""
        if not self.api_key or not symbol:
            return []
        params = {'symbol': symbol, 'limit': min(max(1, limit), 500)}
        data = self._request('GET', '/allOrders', params=params, signed=True)
        if data is None:
            return []
        return data if isinstance(data, list) else []

    def get_my_trades(self, symbol: str, limit: int=50) -> List[Dict]:
        """Trades ejecutados para un símbolo Spot (GET /myTrades)."""
        if not self.api_key or not symbol:
            return []
        params = {'symbol': symbol, 'limit': min(max(1, limit), 1000)}
        data = self._request('GET', '/myTrades', params=params, signed=True)
        if data is None:
            return []
        return data if isinstance(data, list) else []

    def get_my_trades_multi(self, sym_list: List[str], limit: int=50) -> List[Dict]:
        """Trades ejecutados para varios símbolos Spot, combinados y ordenados."""
        result = []
        for sym in sym_list or []:
            try:
                result.extend(self.get_my_trades(sym, limit))
            except Exception as e:
                logger.debug('get_my_trades_multi skip %s: %s', sym, e)
        result.sort(key=lambda x: x.get('time', 0), reverse=True)
        return result[:limit]

    def get_user_trades_futures(self, symbol: str, limit: int=50) -> List[Dict]:
        """Trades ejecutados para un símbolo Futuros (GET /fapi/v1/userTrades)."""
        if not self.api_key or not symbol:
            return []
        params = {'symbol': symbol, 'limit': min(max(1, limit), 1000)}
        data = self._request('GET', '/userTrades', params=params, signed=True)
        if data is None:
            return []
        return data if isinstance(data, list) else []

    def get_user_trades_futures_multi(self, sym_list: List[str], limit: int=50) -> List[Dict]:
        """Trades ejecutados para varios símbolos Futuros, combinados y ordenados."""
        result = []
        for sym in sym_list or []:
            try:
                result.extend(self.get_user_trades_futures(sym, limit))
            except Exception as e:
                logger.debug('get_user_trades_futures_multi skip %s: %s', sym, e)
        result.sort(key=lambda x: x.get('time', 0), reverse=True)
        return result[:limit]

    def get_income_history(self, income_type: str='REALIZED_PNL', limit: int=100) -> List[Dict]:
        """Historial de ingresos Futuros (PNL realizado, comisiones, funding, etc.)."""
        if not self.api_key or self.market_type != 'FUTURES':
            return []
        params: Dict = {'limit': min(max(1, limit), 1000)}
        if income_type:
            params['incomeType'] = income_type
        data = self._request('GET', '/income', params=params, signed=True)
        if data is None:
            return []
        return data if isinstance(data, list) else []


    def enrich_order_fills(self,symbol,order):
        """Añade fills solo si su cantidad acumulada coincide con la orden nativa."""
        if not isinstance(order,dict):return order
        if order.get('fills'):
            try:
                amount=sum(float(f['qty']) for f in order['fills'])
                expected=float(order.get('executedQty') or amount)
                if abs(amount-expected)<=max(1e-10,expected*1e-8):return order
            except (TypeError,ValueError,KeyError):pass
            order={k:v for k,v in order.items() if k!='fills'}
        try:executed=float(order.get("executedQty",0));oid=order.get("orderId")
        except (ValueError,TypeError):return order
        if not oid or executed<=0:return order
        endpoint="/userTrades" if self.market_type=="FUTURES" else "/myTrades"
        rows=self._request("GET",endpoint,{"symbol":symbol,"orderId":oid,"limit":1000},signed=True)
        if not isinstance(rows,list):return order
        rows=[r for r in rows if str(r.get("orderId"))==str(oid) and r.get("symbol",symbol)==symbol]
        try:
            quantity=sum(float(r["qty"]) for r in rows)
            if not rows or abs(quantity-executed)>max(1e-10,executed*1e-8):return order
            if any(not all(math.isfinite(float(r[k])) for k in ("qty","price","commission")) or float(r["qty"])<=0 or float(r["price"])<=0 or float(r["commission"])<0 for r in rows):return order
        except (KeyError,ValueError,TypeError):return order
        return {**order,"fills":rows,"fills_source":"BINANCE_TRADES"}

    def cancel_replace_spot_stop(self,symbol,old_order_id,side,quantity,stop_price,client_order_id):
        """Cancel/replace nativo libera BASE bloqueada. No simula atomicidad total."""
        if self.market_type!="SPOT":return None
        lot=self.get_lot_size(symbol) or {};qty=self.adjust_quantity(quantity,lot.get("stepSize","0"))
        stop=self.adjust_price(stop_price,self.get_tick_size(symbol))
        if qty<=0 or stop<=0:return None
        params={"symbol":symbol,"side":side,"type":"STOP_LOSS","quantity":format(Decimal(str(qty)),"f"),
                "stopPrice":format(Decimal(str(stop)),"f"),"cancelOrderId":old_order_id,"newClientOrderId":client_order_id,
                "cancelReplaceMode":"STOP_ON_FAILURE","newOrderRespType":"RESULT"}
        return self._request("POST","/order/cancelReplace",params,signed=True)

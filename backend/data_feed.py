"""
Data feed module — Binance OHLCV and account data via ccxt / httpx.
Supports both Futures and Spot, and enforces strict Futures-only market data
when allow_spot_fallback=False (live trading mode).
"""

import logging
import os
import random
import threading
import time
from typing import Optional

import httpx
import pandas as pd

logger = logging.getLogger(__name__)


def _normalize_httpx_proxy(proxy: Optional[str]) -> Optional[str]:
    if not proxy:
        return None
    p = proxy.strip()
    if p.startswith("socks5h://"):
        return "socks5://" + p[len("socks5h://"):]
    return p or None


def _is_geo_block_error(exc: Exception) -> bool:
    err_str = str(exc)
    return "451" in err_str or "restricted location" in err_str.lower()


def _is_rate_limit_error(exc: Exception) -> bool:
    """HTTP 429 / 418 (IP ban) / Binance -1003: never retry these, back off instead."""
    try:
        import ccxt
        if isinstance(exc, (ccxt.RateLimitExceeded, ccxt.DDoSProtection)):
            return True
    except Exception:  # noqa: BLE001
        pass
    msg = str(exc).lower()
    return (
        "429" in msg or "418" in msg or "-1003" in msg
        or "too many requests" in msg or "rate limit" in msg or "banned" in msg
    )


def _rate_limit_backoff_sec(exc: Exception) -> float:
    msg = str(exc).lower()
    return 120.0 if ("418" in msg or "banned" in msg) else 30.0


def _call_with_jitter_retry(fn, attempts: int = 2, base_delay: float = 0.4, jitter: float = 0.8):
    """
    Run *fn*; on a transient error wait base_delay + random jitter and retry once.
    Geo-block (451) and rate-limit (429/418) errors are NEVER retried: retrying would only extend an IP ban.
    """
    last_exc: Optional[Exception] = None
    for i in range(max(1, attempts)):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if _is_geo_block_error(exc) or _is_rate_limit_error(exc) or i + 1 >= attempts:
                break
            time.sleep(base_delay + random.random() * jitter)
    assert last_exc is not None
    raise last_exc


_TF_SECONDS = {"1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "2h": 7200, "4h": 14400}


class DataFeed:
    _rate_limited_until: float = 0.0
    """
    Thin wrapper around ccxt for Binance market data and account info.

    - Provide api_key / secret for authenticated (trading) mode.
    - use_futures=True (default) connects to Binance USD-M Futures.
    - allow_spot_fallback=False prevents silent fallback to Spot prices during live Futures trading.
    """

    def __init__(
        self,
        api_key: Optional[str] = None,
        secret: Optional[str] = None,
        use_futures: bool = True,
        proxy: Optional[str] = None,
        ws_streamer: Optional[object] = None,
        allow_spot_fallback: bool = True,
    ):
        self._ws_streamer = ws_streamer
        self._use_futures = use_futures
        self._allow_spot_fallback = allow_spot_fallback
        self._geo_blocked = False
        self._api_key = api_key or ""
        self._secret = secret or ""
        self._authenticated = bool(api_key and secret)
        self._proxy = (proxy or "").strip() or os.environ.get("HTTP_PROXY") or os.environ.get("HTTPS_PROXY") or ""
        # R3: _call_lock only guards short in-memory state (caches / exchange swap) and is NEVER held across
        # network I/O or sleeps. Concurrent identical requests are de-duplicated by per-key in-flight locks.
        self._call_lock = threading.Lock()
        self._inflight: dict = {}
        self._rate_limited_until: float = 0.0
        self._ohlcv_cache: dict[tuple[str, str, int], tuple[float, pd.DataFrame]] = {}
        self._ticker_cache: dict[str, tuple[float, float]] = {}
        self._ohlcv_ttl: float = 2.5
        self._ticker_ttl: float = 1.5
        self._exchange = self._create_exchange()

    def _create_exchange(self):
        try:
            import ccxt
            options: dict = {}
            if self._use_futures:
                options["defaultType"] = "future"

            params = {
                "apiKey": self._api_key,
                "secret": self._secret,
                "options": options,
                "enableRateLimit": True,
                "timeout": 10000,
            }
            if self._proxy:
                params["proxies"] = {"http": self._proxy, "https": self._proxy}

            ex = ccxt.binance(params)
            logger.info(
                "DataFeed initialised (futures=%s, auth=%s, proxy=%s, spot_fallback=%s)",
                self._use_futures,
                self._authenticated,
                bool(self._proxy),
                self._allow_spot_fallback,
            )
            return ex
        except Exception as exc:
            logger.error("DataFeed init failed: %s", exc)
            return None

    def update_proxy(self, proxy: Optional[str]) -> None:
        """Hot-reload proxy setting without restarting the bot."""
        new_proxy = (proxy or "").strip() or os.environ.get("HTTP_PROXY") or os.environ.get("HTTPS_PROXY") or ""
        if new_proxy != self._proxy:
            with self._call_lock:
                self._proxy = new_proxy
                self._geo_blocked = False
                self._ohlcv_cache.clear()
                self._ticker_cache.clear()
                self._exchange = self._create_exchange()

    def update_credentials(self, api_key: Optional[str], secret: Optional[str], proxy: Optional[str] = None) -> None:
        """Hot-reload Binance API credentials and proxy on a running live DataFeed."""
        new_key = (api_key or "").strip()
        new_secret = (secret or "").strip()
        new_proxy = (
            (proxy or "").strip() if proxy is not None else self._proxy
        ) or os.environ.get("HTTP_PROXY") or os.environ.get("HTTPS_PROXY") or ""
        if new_key != self._api_key or new_secret != self._secret or new_proxy != self._proxy:
            with self._call_lock:
                self._api_key = new_key
                self._secret = new_secret
                self._authenticated = bool(new_key and new_secret)
                self._proxy = new_proxy
                self._geo_blocked = False
                self._ohlcv_cache.clear()
                self._ticker_cache.clear()
                self._exchange = self._create_exchange()

    def set_ws_streamer(self, ws_streamer):
        """Attach or update the WebSocket real-time price streamer."""
        self._ws_streamer = ws_streamer

    # ------------------------------------------------------------------
    # REST Fallbacks (respects allow_spot_fallback)
    # ------------------------------------------------------------------
    def _build_kline_urls(self, clean_symbol: str, timeframe: str, limit: int) -> list[str]:
        urls = []
        if self._use_futures and not self._geo_blocked:
            urls.append(f"https://fapi.binance.com/fapi/v1/klines?symbol={clean_symbol}&interval={timeframe}&limit={limit}")
        if self._allow_spot_fallback or not self._use_futures:
            urls.append(f"https://data-api.binance.vision/api/v3/klines?symbol={clean_symbol}&interval={timeframe}&limit={limit}")
            if not self._geo_blocked:
                urls.append(f"https://api.binance.com/api/v3/klines?symbol={clean_symbol}&interval={timeframe}&limit={limit}")
        return urls

    def _build_ticker_urls(self, clean_symbol: str) -> list[str]:
        urls = []
        if self._use_futures and not self._geo_blocked:
            urls.append(f"https://fapi.binance.com/fapi/v1/ticker/price?symbol={clean_symbol}")
        if self._allow_spot_fallback or not self._use_futures:
            urls.append(f"https://data-api.binance.vision/api/v3/ticker/price?symbol={clean_symbol}")
            if not self._geo_blocked:
                urls.append(f"https://api.binance.com/api/v3/ticker/price?symbol={clean_symbol}")
        return urls

    def _proxy_candidates(self) -> list[Optional[str]]:
        p = _normalize_httpx_proxy(self._proxy)
        return [p, None] if p else [None]

    def _fetch_fallback_ohlcv(self, symbol: str, timeframe: str = "1m", limit: int = 200) -> Optional[pd.DataFrame]:
        clean_symbol = symbol.replace("/", "").replace(":USDT", "").upper()
        urls = self._build_kline_urls(clean_symbol, timeframe, limit)
        for url in urls:
            for proxy in self._proxy_candidates():
                try:
                    kwargs = {"timeout": 6.0}
                    if proxy:
                        kwargs["proxy"] = proxy
                    with httpx.Client(**kwargs) as client:
                        resp = client.get(url)
                    if resp.status_code in (418, 429):
                        self._note_rate_limit(Exception(f"HTTP {resp.status_code}"))
                        return None
                    if resp.status_code == 200:
                        raw = resp.json()
                        if raw and isinstance(raw, list):
                            parsed = [
                                [row[0], float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5])]
                                for row in raw
                            ]
                            df = pd.DataFrame(parsed, columns=["timestamp", "open", "high", "low", "close", "volume"])
                            df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True)
                            return df
                except Exception:
                    pass
        return None

    def _fetch_fallback_ticker(self, symbol: str) -> Optional[float]:
        clean_symbol = symbol.replace("/", "").replace(":USDT", "").upper()
        urls = self._build_ticker_urls(clean_symbol)
        for url in urls:
            for proxy in self._proxy_candidates():
                try:
                    kwargs = {"timeout": 4.0}
                    if proxy:
                        kwargs["proxy"] = proxy
                    with httpx.Client(**kwargs) as client:
                        resp = client.get(url)
                    if resp.status_code in (418, 429):
                        self._note_rate_limit(Exception(f"HTTP {resp.status_code}"))
                        return None
                    if resp.status_code == 200:
                        p = float(resp.json().get("price") or 0)
                        if p > 0:
                            return p
                except Exception:
                    pass
        return None

    # ------------------------------------------------------------------
    # OHLCV (thread-safe with short TTL cache for multi-bot sharing)
    # ------------------------------------------------------------------
    def _inflight_lock(self, key) -> threading.Lock:
        with self._call_lock:
            inflight = self.__dict__.setdefault("_inflight", {})
            lk = inflight.get(key)
            if lk is None:
                if len(inflight) > 256:
                    inflight = self._inflight = {k: v for k, v in inflight.items() if v.locked()}
                lk = threading.Lock()
                inflight[key] = lk
            return lk

    def _note_rate_limit(self, exc: Exception) -> None:
        backoff = _rate_limit_backoff_sec(exc)
        with self._call_lock:
            self._rate_limited_until = max(self._rate_limited_until, time.monotonic() + backoff)
        logger.warning("Binance rate limit (%s); pausing REST market-data calls for %.0fs", str(exc)[:120], backoff)

    def _rate_limited(self) -> bool:
        return time.monotonic() < self._rate_limited_until

    def get_ohlcv(
        self, symbol: str, timeframe: str = "1m", limit: int = 200
    ) -> Optional[pd.DataFrame]:
        cache_key = (symbol.upper(), timeframe, int(limit))

        def _cached() -> Optional[pd.DataFrame]:
            with self._call_lock:
                entry = self._ohlcv_cache.get(cache_key)
                if entry is not None and (time.monotonic() - entry[0]) <= self._ohlcv_ttl:
                    return entry[1].copy()
            return None

        hit = _cached()
        if hit is not None:
            return hit

        with self._inflight_lock(("ohlcv",) + cache_key):
            # another thread may have just fetched the same key while we waited
            hit = _cached()
            if hit is not None:
                return hit
            if self._rate_limited():
                return None

            # R3: spread bots that all wake at candle close (>=5m bars) with a small pre-request jitter
            tf_sec = _TF_SECONDS.get(timeframe, 60)
            if tf_sec >= 300 and (time.time() % tf_sec) < 3.0:
                time.sleep(random.random() * 1.0)

            with self._call_lock:
                exchange = self._exchange
                geo_blocked = self._geo_blocked
            df: Optional[pd.DataFrame] = None
            if exchange is not None and not geo_blocked:
                try:
                    raw = _call_with_jitter_retry(
                        lambda: exchange.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
                    )
                    if raw:
                        df = pd.DataFrame(
                            raw, columns=["timestamp", "open", "high", "low", "close", "volume"]
                        )
                        df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", utc=True)
                        for col in ("open", "high", "low", "close", "volume"):
                            df[col] = pd.to_numeric(df[col], errors="coerce")
                        df = df.dropna(subset=["close"]).reset_index(drop=True)
                except Exception as exc:
                    if _is_rate_limit_error(exc):
                        self._note_rate_limit(exc)
                        return None
                    if _is_geo_block_error(exc):
                        if not self._geo_blocked:
                            logger.warning(
                                "Binance API returned HTTP 451 (geo-restricted). "
                                "Spot fallback enabled=%s.",
                                self._allow_spot_fallback,
                            )
                            self._geo_blocked = True
                    else:
                        logger.warning("get_ohlcv ccxt error (%s): %s", symbol, exc)

            if df is None:
                df = self._fetch_fallback_ohlcv(symbol, timeframe, limit)

            if df is not None:
                with self._call_lock:
                    if len(self._ohlcv_cache) > 64:
                        self._ohlcv_cache.clear()
                    self._ohlcv_cache[cache_key] = (time.monotonic(), df)
                return df.copy()

            logger.error(
                "Failed to fetch OHLCV for %s (futures=%s, spot_fallback=%s).",
                symbol, self._use_futures, self._allow_spot_fallback,
            )
            return None

    # ------------------------------------------------------------------
    # Ticker
    # ------------------------------------------------------------------
    def get_ticker(self, symbol: str) -> Optional[float]:
        # 1. Zero-HTTP WebSocket cache (require Futures stream when spot fallback is disabled)
        if self._ws_streamer is not None:
            require_futures = self._use_futures and not self._allow_spot_fallback
            cached = self._ws_streamer.get_cached_price(symbol, require_futures=require_futures)
            if cached is not None and cached > 0:
                return cached

        sym_key = symbol.upper()

        def _fresh() -> Optional[float]:
            with self._call_lock:
                ct = self._ticker_cache.get(sym_key)
                if ct is not None and (time.monotonic() - ct[0]) <= self._ticker_ttl:
                    return ct[1]
            return None

        px = _fresh()
        if px is not None:
            return px

        with self._inflight_lock(("ticker", sym_key)):
            px = _fresh()
            if px is not None:
                return px
            with self._call_lock:
                cached_t = self._ticker_cache.get(sym_key)
                exchange = self._exchange
                geo_blocked = self._geo_blocked

            # 2. REST fallback (skipped while rate-limited)
            if not self._rate_limited():
                if exchange is not None and not geo_blocked:
                    try:
                        ticker = _call_with_jitter_retry(lambda: exchange.fetch_ticker(symbol))
                        price = float(ticker.get("last") or ticker.get("close") or 0)
                        if price > 0:
                            with self._call_lock:
                                self._ticker_cache[sym_key] = (time.monotonic(), price)
                            return price
                    except Exception as exc:
                        if _is_rate_limit_error(exc):
                            self._note_rate_limit(exc)
                        elif _is_geo_block_error(exc):
                            if not self._geo_blocked:
                                logger.warning("Binance API returned HTTP 451 on fetch_ticker.")
                                self._geo_blocked = True
                        else:
                            logger.warning("get_ticker ccxt error (%s): %s", symbol, exc)

                if not self._rate_limited():
                    real_p = self._fetch_fallback_ticker(symbol)
                    if real_p is not None:
                        with self._call_lock:
                            self._ticker_cache[sym_key] = (time.monotonic(), real_p)
                        return real_p

            # 3. Last resort: very recent cached price (<=15s) rather than skipping the bar entirely
            if cached_t is not None and (time.monotonic() - cached_t[0]) <= 15.0:
                logger.warning("get_ticker(%s): live fetch failed, using %.0fs-old cached price", symbol, time.monotonic() - cached_t[0])
                return cached_t[1]

            logger.error("Failed to fetch ticker for %s.", symbol)
            return None

    # ------------------------------------------------------------------
    # Account balance & margin funds
    # ------------------------------------------------------------------
    def get_account_funds(self) -> Optional[dict]:
        """
        Return both total account equity (margin/wallet balance) and free available margin in USDT:
            {"equity": float, "free": float}
        Separating total equity from free margin prevents open positions' margin usage from
        shrinking the daily-loss circuit breaker denominator or subsequent risk-per-trade sizing.
        """
        if self._exchange is None:
            return None
        if not self._authenticated:
            logger.warning("get_account_funds called without API credentials")
            return None
        try:
            balance = self._exchange.fetch_balance()
            free_val: Optional[float] = None
            total_val: Optional[float] = None

            assets = balance.get("info", {}).get("assets", []) if isinstance(balance, dict) else []
            if isinstance(assets, list):
                for asset in assets:
                    if isinstance(asset, dict) and asset.get("asset") == "USDT":
                        if asset.get("availableBalance") is not None:
                            free_val = float(asset["availableBalance"])
                        mb = asset.get("marginBalance") if asset.get("marginBalance") is not None else asset.get("walletBalance")
                        if mb is not None:
                            total_val = float(mb)
                        break

            usdt = balance.get("USDT") if isinstance(balance, dict) else None
            if isinstance(usdt, dict):
                if free_val is None and usdt.get("free") is not None:
                    free_val = float(usdt["free"])
                if total_val is None and usdt.get("total") is not None:
                    total_val = float(usdt["total"])
            elif isinstance(usdt, (int, float)):
                free_val = float(usdt) if free_val is None else free_val
                total_val = float(usdt) if total_val is None else total_val

            if free_val is None and isinstance(balance, dict):
                raw_free = (balance.get("free") or {}).get("USDT")
                if raw_free is not None:
                    free_val = float(raw_free)
            if total_val is None and isinstance(balance, dict):
                raw_tot = (balance.get("total") or {}).get("USDT")
                if raw_tot is not None:
                    total_val = float(raw_tot)

            if total_val is None and free_val is None:
                return None
            eff_free = max(0.0, float(free_val if free_val is not None else total_val or 0.0))
            eff_equity = max(eff_free, float(total_val if (total_val is not None and total_val > 0) else eff_free))
            return {"equity": eff_equity, "free": eff_free}
        except Exception as exc:
            logger.error("get_account_funds error: %s", exc)
            return None

    def get_account_balance(self) -> Optional[float]:
        """Return total USDT account equity (margin/wallet balance)."""
        funds = self.get_account_funds()
        if funds is None:
            return None
        return float(funds["equity"])

"""
MA Trader - Paper-Only Alpha Strategies Engine
Implements two independent Paper-only strategies reusing the shared market data infrastructure:
  1. short_squeeze  : 极端负费率逼空策略 (Long-only, catches early-to-mid negative funding squeeze,
                      rejects tail-end -1.2%~-2% dump traps, protects profits before settlement)
  2. blowoff_short  : 妖币暴拉衰竭做空策略 (Short-only, right-side breakdown + lower-high +
                      anti-squeeze funding guard + volume/OI exhaustion + strict above-peak hard SL)

NOTE: Both strategies are strictly PAPER-ONLY. If ever promoted to Live Mode on the Binance
sub-account, cross-strategy per-symbol mutex MUST be added first (see TODO.md).
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import ccxt
import httpx
from sqlalchemy import and_, or_

from anomaly_trader import max_anomaly_sl_pct_for_leverage
from config import ConfigManager, extract_env_settings
from data_feed import _normalize_httpx_proxy
from database import (
    AnomalyTrade,
    PaperAlphaSignal,
    PaperAlphaTrade,
    SessionLocal,
    record_operation_log,
)
from executor import Executor, _clean_symbol
from notifier import TelegramNotifier, _format_neutral_symbol

logger = logging.getLogger(__name__)

FUTURES_PREMIUM_URL = "https://fapi.binance.com/fapi/v1/premiumIndex"
FUTURES_TICKER_24HR_URL = "https://fapi.binance.com/fapi/v1/ticker/24hr"
FUTURES_KLINES_URL = "https://fapi.binance.com/fapi/v1/klines"
FUTURES_FUNDING_URL = "https://fapi.binance.com/fapi/v1/fundingRate"
FUTURES_OI_HIST_URL = "https://fapi.binance.com/futures/data/openInterestHist"
FUTURES_TICKER_PRICE_URL = "https://fapi.binance.com/fapi/v1/ticker/price"

TAKER_FEE_RATE = 0.0005  # 0.05% Binance Futures Taker
_SCAN_INTERVAL_SEC = 60.0
_MONITOR_INTERVAL_SEC = 3.0
_FUNDING_CHECK_INTERVAL_SEC = 600.0
_SIGNAL_DEDUP_SEC = 600.0
_SL_COOLDOWN_HOURS = 2.0
_MAX_CANDIDATES_PER_SCAN = 8
_HTTP_CONCURRENCY = 4
_LIVE_SYNC_INTERVAL_SEC = 15.0
_MAX_SL_REPAIR_FAILURES = 3

VALID_STRATEGIES = ("short_squeeze", "blowoff_short")


def _ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def _fmt_price(price: float) -> str:
    if price >= 100:
        return f"{price:.2f}"
    if price >= 1:
        return f"{price:.4f}"
    return f"{price:.6f}".rstrip("0").rstrip(".") or "0"


def _ema(values: List[float], period: int) -> List[float]:
    if not values:
        return []
    k = 2.0 / (period + 1.0)
    out = [values[0]]
    for v in values[1:]:
        out.append(v * k + out[-1] * (1.0 - k))
    return out


class PaperAlphaEngine:
    """Unified Paper-only engine for Strategy 1 (short_squeeze) and Strategy 2 (blowoff_short)."""

    def __init__(
        self,
        config: ConfigManager,
        anomaly_monitor: Any = None,
        ws_callback: Any = None,
    ):
        self.config = config
        self.anomaly_monitor = anomaly_monitor
        self._ws_callback = ws_callback
        self._running = False
        self._scan_task: Optional[asyncio.Task] = None
        self._monitor_task: Optional[asyncio.Task] = None
        self._entry_lock = asyncio.Lock()
        self._trade_locks: Dict[int, asyncio.Lock] = {}
        self._http_sem = asyncio.Semaphore(_HTTP_CONCURRENCY)

        # Cached market snapshots from the 60s scanner
        self._premium_cache: Dict[str, dict] = {}
        self._premium_cache_ts: float = 0.0
        self._ticker24_cache: Dict[str, dict] = {}
        self._ticker24_cache_ts: float = 0.0

        # Per-trade runtime guards
        self._last_funding_check: Dict[int, float] = {}
        # (strategy, symbol) -> (last_ts, last_decision)
        self._signal_dedup: Dict[Tuple[str, str], Tuple[float, str]] = {}
        # Latest live scan summary per strategy
        self._last_scan_ts: Dict[str, float] = {"short_squeeze": 0.0, "blowoff_short": 0.0}
        self._blowoff_callbacks: List[Any] = []
        # Sub-account live execution state (used ONLY by blowoff_short mode="live")
        self._sub_executor: Optional[Executor] = None
        self._sub_executor_fp: Optional[Tuple[str, str, str]] = None
        self._last_live_pos_sync: float = 0.0
        self._sl_repair_failures: Dict[int, int] = {}
        self._pending_orphan_short_symbols: Dict[str, float] = {}

    def register_blowoff_callback(self, callback: Any) -> None:
        if callback and callback not in self._blowoff_callbacks:
            self._blowoff_callbacks.append(callback)

    async def _emit_blowoff_signal(self, payload: dict) -> None:
        for cb in list(self._blowoff_callbacks):
            try:
                res = cb(payload)
                if asyncio.iscoroutine(res):
                    await res
            except Exception as exc:
                logger.warning(f"PaperAlphaEngine blowoff callback error: {exc}")

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._scan_task = asyncio.create_task(self._scan_loop(), name="paper-alpha-scan")
        self._monitor_task = asyncio.create_task(self._monitor_loop(), name="paper-alpha-monitor")
        logger.info("PaperAlphaEngine started (short_squeeze + blowoff_short, paper-only).")

    async def stop(self) -> None:
        self._running = False
        for task in (self._scan_task, self._monitor_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
        self._scan_task = None
        self._monitor_task = None
        logger.info("PaperAlphaEngine stopped.")

    # ------------------------------------------------------------------
    # Settings & Sub-account Executor helpers
    # ------------------------------------------------------------------

    def _read_settings(self, strategy: str, mode: str = "paper") -> dict:
        norm_mode = "live" if (strategy == "blowoff_short" and str(mode).strip().lower() == "live") else "paper"
        raw_all = self.config.get_all_cached()
        scoped = extract_env_settings(raw_all, norm_mode)
        proxy = _normalize_httpx_proxy(scoped.get("http_proxy"))

        def _f(key: str, default: float) -> float:
            try:
                v = scoped.get(key)
                return float(v) if v not in (None, "") else default
            except (TypeError, ValueError):
                return default

        def _i(key: str, default: int) -> int:
            try:
                v = scoped.get(key)
                return int(float(v)) if v not in (None, "") else default
            except (TypeError, ValueError):
                return default

        def _b(key: str, default: bool) -> bool:
            v = scoped.get(key)
            if v in (None, ""):
                return default
            return str(v).strip().lower() in {"1", "true", "yes", "on"}

        common = {
            "mode": norm_mode,
            "proxy": proxy,
            "tg_token": (scoped.get("telegram_token") or "").strip(),
            "tg_chat_id": (scoped.get("telegram_chat_id") or "").strip(),
            "pushplus_token": (raw_all.get("pushplus_token") or "").strip() if norm_mode == "live" else "",
            "sub_binance_key": (raw_all.get("anomaly_sub_binance_key") or "").strip() if norm_mode == "live" else "",
            "sub_binance_secret": (raw_all.get("anomaly_sub_binance_secret") or "").strip() if norm_mode == "live" else "",
            "main_binance_key": (raw_all.get("binance_key") or "").strip() if norm_mode == "live" else "",
        }

        if strategy == "short_squeeze":
            return {
                **common,
                "enabled": _b("squeeze_paper_enabled", True),
                "notional_usdt": max(10.0, _f("squeeze_paper_notional_usdt", 100.0)),
                "leverage": max(1, min(20, _i("squeeze_paper_leverage", 3))),
                "sl_pct": max(1.0, min(50.0, _f("squeeze_paper_sl_pct", 12.0))),
                "tp_half_pct": max(3.0, min(95.0, _f("squeeze_paper_tp_half_pct", 15.0))),
                "trail_dd_pct": max(1.0, min(40.0, _f("squeeze_paper_trail_dd_pct", 6.0))),
                "max_concurrent": max(1, min(30, _i("squeeze_paper_max_concurrent", 5))),
                "min_neg_funding_pct": _f("squeeze_paper_min_neg_funding_pct", -0.25),
                "max_neg_funding_pct": _f("squeeze_paper_max_neg_funding_pct", -0.80),
                "min_vol_usdt": max(0.0, _f("squeeze_paper_min_vol_usdt", 10_000_000.0)),
                "min_settle_mins": max(0.0, _f("squeeze_paper_min_settle_mins", 15.0)),
            }

        is_live = norm_mode == "live"
        return {
            **common,
            "enabled": _b("blowoff_paper_enabled", False if is_live else True),
            "notional_usdt": max(10.0, _f("blowoff_paper_notional_usdt", 50.0 if is_live else 100.0)),
            "leverage": max(1, min(20, _i("blowoff_paper_leverage", 2 if is_live else 3))),
            "sl_pct": max(1.0, min(50.0, _f("blowoff_paper_sl_pct", 12.0))),
            "tp_half_pct": max(3.0, min(95.0, _f("blowoff_paper_tp_half_pct", 15.0))),
            "trail_dd_pct": max(1.0, min(40.0, _f("blowoff_paper_trail_dd_pct", 6.0))),
            "max_concurrent": max(1, min(30, _i("blowoff_paper_max_concurrent", 3 if is_live else 5))),
            "min_24h_gain_pct": max(5.0, _f("blowoff_paper_min_24h_gain_pct", 35.0)),
            "min_pullback_pct": max(1.0, _f("blowoff_paper_min_pullback_pct", 5.0)),
            "max_pullback_pct": max(2.0, _f("blowoff_paper_max_pullback_pct", 22.0)),
            "funding_guard_pct": _f("blowoff_paper_funding_guard_pct", -0.30),
            "min_vol_usdt": max(0.0, _f("blowoff_paper_min_vol_usdt", 20_000_000.0)),
        }

    def _get_sub_executor(self, live_cfg: dict) -> Optional[Executor]:
        sub_k = (live_cfg.get("sub_binance_key") or "").strip()
        sub_s = (live_cfg.get("sub_binance_secret") or "").strip()
        main_k = (live_cfg.get("main_binance_key") or "").strip()
        if not sub_k or not sub_s:
            return None
        if main_k and sub_k == main_k:
            logger.warning("[BLOWOFF_LIVE] Refusing to use main Binance API key for sub-account live trading.")
            return None
        proxy = live_cfg.get("proxy") or ""
        fp = (sub_k, sub_s, proxy)
        if self._sub_executor is not None and self._sub_executor_fp == fp:
            return self._sub_executor
        try:
            ccxt_cfg: Dict[str, Any] = {
                "apiKey": sub_k,
                "secret": sub_s,
                "options": {"defaultType": "future"},
                "enableRateLimit": True,
                "timeout": 10000,
            }
            if proxy:
                ccxt_cfg["proxies"] = {"http": proxy, "https": proxy}
            ex = ccxt.binance(ccxt_cfg)
            self._sub_executor = Executor(
                exchange=ex,
                config={"trading_mode": "live"},
                is_paper=False,
            )
            self._sub_executor_fp = fp
            return self._sub_executor
        except Exception as exc:
            logger.warning(f"[BLOWOFF_LIVE] Failed to initialize sub-account Executor: {exc}")
            return None

    @staticmethod
    def _fetch_sub_exchange_short_sizes(sub_exec: Executor, symbols: List[str]) -> Optional[Dict[str, float]]:
        """Batch-query current sub-account SHORT leg contract sizes on Binance Futures (never touches LONG leg)."""
        if sub_exec.exchange is None or sub_exec.is_paper or not symbols:
            return None
        unique_syms = list(dict.fromkeys(symbols))
        try:
            sub_exec._ensure_markets()
            raw_positions = sub_exec.exchange.fetch_positions(unique_syms)
            sizes: Dict[str, float] = {_clean_symbol(s): 0.0 for s in unique_syms}
            for p in raw_positions or []:
                if not isinstance(p, dict):
                    continue
                info = p.get("info") if isinstance(p.get("info"), dict) else {}
                p_sym = _clean_symbol(p.get("symbol") or info.get("symbol", ""))
                if p_sym not in sizes:
                    continue
                pos_side = str(info.get("positionSide") or p.get("side") or "").upper()
                if pos_side == "LONG":
                    continue
                raw_amt = info.get("positionAmt")
                if raw_amt is not None:
                    amt = float(raw_amt)
                else:
                    contracts = float(p.get("contracts") or 0.0)
                    side_s = str(p.get("side") or "").lower()
                    amt = -contracts if side_s == "short" else contracts
                if amt < 0:
                    sizes[p_sym] = abs(amt)
            return sizes
        except Exception as exc:
            logger.debug(f"[BLOWOFF_LIVE] Batch fetch_positions(short) failed: {exc}")
            return None

    # ------------------------------------------------------------------
    # HTTP Market Data Helpers
    # ------------------------------------------------------------------

    async def _fetch_json(self, url: str, params: Optional[dict] = None, proxy: Optional[str] = None, timeout: float = 10.0) -> Any:
        async with self._http_sem:
            async with httpx.AsyncClient(timeout=timeout, proxy=proxy) as client:
                resp = await client.get(url, params=params)
                resp.raise_for_status()
                return resp.json()

    async def _refresh_market_snapshots(self, proxy: Optional[str], force: bool = False) -> Tuple[Dict[str, dict], Dict[str, dict]]:
        now = time.monotonic()
        if force or (now - self._premium_cache_ts) >= 50.0 or not self._premium_cache:
            try:
                rows = await self._fetch_json(FUTURES_PREMIUM_URL, proxy=proxy, timeout=12.0)
                if isinstance(rows, list):
                    self._premium_cache = {
                        str(r.get("symbol", "")).upper(): r
                        for r in rows
                        if isinstance(r, dict) and str(r.get("symbol", "")).upper().endswith("USDT")
                    }
                    self._premium_cache_ts = now
            except Exception as exc:
                logger.debug(f"PaperAlphaEngine premiumIndex fetch failed: {exc}")

        if force or (now - self._ticker24_cache_ts) >= 50.0 or not self._ticker24_cache:
            try:
                rows = await self._fetch_json(FUTURES_TICKER_24HR_URL, proxy=proxy, timeout=12.0)
                if isinstance(rows, list):
                    self._ticker24_cache = {
                        str(r.get("symbol", "")).upper(): r
                        for r in rows
                        if isinstance(r, dict) and str(r.get("symbol", "")).upper().endswith("USDT")
                    }
                    self._ticker24_cache_ts = now
            except Exception as exc:
                logger.debug(f"PaperAlphaEngine ticker/24hr fetch failed: {exc}")

        return self._premium_cache, self._ticker24_cache

    async def _fetch_klines_15m(self, symbol: str, limit: int, proxy: Optional[str]) -> List[list]:
        try:
            data = await self._fetch_json(
                FUTURES_KLINES_URL,
                params={"symbol": symbol, "interval": "15m", "limit": limit},
                proxy=proxy,
                timeout=8.0,
            )
            return data if isinstance(data, list) else []
        except Exception as exc:
            logger.debug(f"PaperAlphaEngine klines failed for {symbol}: {exc}")
            return []

    async def _fetch_oi_hist_15m(self, symbol: str, limit: int, proxy: Optional[str]) -> List[dict]:
        try:
            data = await self._fetch_json(
                FUTURES_OI_HIST_URL,
                params={"symbol": symbol, "period": "15m", "limit": limit},
                proxy=proxy,
                timeout=8.0,
            )
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def _get_live_price_fast(self, symbol: str) -> Optional[float]:
        mon = self.anomaly_monitor
        if mon is not None:
            ticks = getattr(mon, "_latest_ticks", None)
            if isinstance(ticks, dict):
                row = ticks.get(symbol)
                if row and len(row) >= 3 and (time.time() - float(row[2])) < 30.0:
                    p = float(row[0] or 0.0)
                    if p > 0:
                        return p
        prem = self._premium_cache.get(symbol)
        if prem and (time.monotonic() - self._premium_cache_ts) < 30.0:
            p = float(prem.get("markPrice") or 0.0)
            if p > 0:
                return p
        return None

    async def _fetch_live_price(self, symbol: str, proxy: Optional[str]) -> Optional[float]:
        fast = self._get_live_price_fast(symbol)
        if fast is not None:
            return fast
        try:
            data = await self._fetch_json(
                FUTURES_TICKER_PRICE_URL,
                params={"symbol": symbol},
                proxy=proxy,
                timeout=6.0,
            )
            p = float(data.get("price") or 0.0) if isinstance(data, dict) else 0.0
            return p if p > 0 else None
        except Exception:
            return None

    # ------------------------------------------------------------------
    # Signal Persistence Helper
    # ------------------------------------------------------------------

    def _record_signal_sync(
        self,
        *,
        strategy: str,
        symbol: str,
        decision: str,
        price: float,
        funding_pct: Optional[float] = None,
        basis_pct: Optional[float] = None,
        change_24h_pct: Optional[float] = None,
        pullback_pct: Optional[float] = None,
        quote_vol_24h: Optional[float] = None,
        oi_usdt: Optional[float] = None,
        oi_change_pct: Optional[float] = None,
        next_settle_mins: Optional[float] = None,
        reason: str = "",
    ) -> None:
        key = (strategy, symbol)
        now_m = time.monotonic()
        prev = self._signal_dedup.get(key)
        if prev and decision != "opened" and prev[1] == decision and (now_m - prev[0]) < _SIGNAL_DEDUP_SEC:
            return
        self._signal_dedup[key] = (now_m, decision)

        session = SessionLocal()
        try:
            row = PaperAlphaSignal(
                strategy=strategy,
                symbol=symbol,
                decision=decision,
                price=price,
                funding_pct=round(funding_pct, 4) if funding_pct is not None else None,
                basis_pct=round(basis_pct, 2) if basis_pct is not None else None,
                change_24h_pct=round(change_24h_pct, 2) if change_24h_pct is not None else None,
                pullback_pct=round(pullback_pct, 2) if pullback_pct is not None else None,
                quote_vol_24h=quote_vol_24h,
                oi_usdt=oi_usdt,
                oi_change_pct=round(oi_change_pct, 2) if oi_change_pct is not None else None,
                next_settle_mins=round(next_settle_mins, 1) if next_settle_mins is not None else None,
                reason=reason[:300] if reason else None,
                created_at=datetime.now(timezone.utc),
            )
            session.add(row)
            session.commit()
            if row.id and row.id % 200 == 0:
                session.query(PaperAlphaSignal).filter(PaperAlphaSignal.id <= row.id - 20_000).delete(
                    synchronize_session=False
                )
                session.commit()
        except Exception as exc:
            session.rollback()
            logger.debug(f"Failed to persist PaperAlphaSignal: {exc}")
        finally:
            session.close()

    # ------------------------------------------------------------------
    # Scanning Loops
    # ------------------------------------------------------------------

    async def _scan_loop(self) -> None:
        await asyncio.sleep(8.0)
        while self._running:
            try:
                await self.run_scan_cycle(strategy="all", force_refresh=False)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"PaperAlphaEngine scan cycle error: {exc}")
            await asyncio.sleep(_SCAN_INTERVAL_SEC)

    async def run_scan_cycle(self, strategy: str = "all", force_refresh: bool = False) -> dict:
        cfg_sq = self._read_settings("short_squeeze")
        proxy = cfg_sq.get("proxy")
        prem_map, tick_map = await self._refresh_market_snapshots(proxy, force=force_refresh)
        if not prem_map:
            return {"scanned": 0}

        res = {}
        if strategy in ("all", "short_squeeze"):
            res["short_squeeze"] = await self._scan_short_squeeze(prem_map, tick_map)
            self._last_scan_ts["short_squeeze"] = time.time()
            await self.broadcast_snapshot("short_squeeze")
        if strategy in ("all", "blowoff_short"):
            res["blowoff_short"] = await self._scan_blowoff_short(prem_map, tick_map)
            self._last_scan_ts["blowoff_short"] = time.time()
            await self.broadcast_snapshot("blowoff_short", mode="paper")
            await self.broadcast_snapshot("blowoff_short", mode="live")
        return res

    async def _scan_short_squeeze(self, prem_map: Dict[str, dict], tick_map: Dict[str, dict]) -> int:
        cfg = self._read_settings("short_squeeze")
        proxy = cfg["proxy"]
        min_neg = float(cfg["min_neg_funding_pct"])  # e.g. -0.25 (must be <= -0.25)
        max_neg = float(cfg["max_neg_funding_pct"])  # e.g. -1.20 (must be >= -1.20 to avoid -2% tail-end dump)
        if max_neg > min_neg:
            max_neg, min_neg = min_neg, max_neg
        min_vol = float(cfg["min_vol_usdt"])
        min_settle_mins = float(cfg["min_settle_mins"])
        now_ms = time.time() * 1000.0

        # Gather all symbols with funding <= min_neg (including extreme ones so we can log why they were filtered!)
        candidates: List[Tuple[float, str, dict, dict]] = []
        for sym, prem in prem_map.items():
            try:
                fr = float(prem.get("lastFundingRate") or 0.0) * 100.0
            except (TypeError, ValueError):
                continue
            if fr > min_neg:
                continue
            tick = tick_map.get(sym) or {}
            qvol = float(tick.get("quoteVolume") or 0.0)
            if qvol < min_vol:
                continue
            candidates.append((fr, sym, prem, tick))

        candidates.sort(key=lambda x: x[0])  # most negative first
        evaluated = 0

        for fr_pct, sym, prem, tick in candidates[:_MAX_CANDIDATES_PER_SCAN]:
            evaluated += 1
            mark_p = float(prem.get("markPrice") or 0.0)
            idx_p = float(prem.get("indexPrice") or 0.0)
            price = self._get_live_price_fast(sym) or mark_p or float(tick.get("lastPrice") or 0.0)
            if price <= 0:
                continue
            basis_pct = ((price - idx_p) / idx_p * 100.0) if idx_p > 0 else None
            chg_24h = float(tick.get("priceChangePercent") or 0.0)
            qvol = float(tick.get("quoteVolume") or 0.0)
            next_ft = float(prem.get("nextFundingTime") or 0.0)
            mins_to_settle = max(0.0, (next_ft - now_ms) / 60000.0) if next_ft > now_ms else 0.0

            # Filter 1: Tail-end extreme negative funding trap (e.g. -2% settlement dump)
            if fr_pct < max_neg:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="short_squeeze",
                    symbol=sym,
                    decision="filtered",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    quote_vol_24h=qvol,
                    next_settle_mins=mins_to_settle,
                    reason=f"负费率过深({fr_pct:.3f}% < {max_neg:.2f}%)，防结算前尾声砸盘，转观察衰竭做空",
                )
                continue

            # Filter 2: Too close to settlement
            if mins_to_settle < min_settle_mins:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="short_squeeze",
                    symbol=sym,
                    decision="filtered",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    quote_vol_24h=qvol,
                    next_settle_mins=mins_to_settle,
                    reason=f"距资金费率结算仅 {mins_to_settle:.1f} 分钟 (< {min_settle_mins:.0f}m)，避开结算踩踏",
                )
                continue

            # Filter 3: Reject downtrend dumps (24h < -3%) and over-extended pumps (24h > +20%)
            if chg_24h < -3.0:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="short_squeeze",
                    symbol=sym,
                    decision="filtered",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    quote_vol_24h=qvol,
                    next_settle_mins=mins_to_settle,
                    reason=f"24h已下跌 {chg_24h:.1f}% (< -3%)，属阴跌主跌浪而非逼空，跳过",
                )
                continue
            if chg_24h > 20.0:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="short_squeeze",
                    symbol=sym,
                    decision="filtered",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    quote_vol_24h=qvol,
                    next_settle_mins=mins_to_settle,
                    reason=f"24h已上涨 +{chg_24h:.1f}% (> +20%)，已错过逼空初期不追高",
                )
                continue

            # Fetch 15m klines + OI hist to verify price holds & OI rising
            k15, oi_hist = await asyncio.gather(
                self._fetch_klines_15m(sym, 12, proxy),
                self._fetch_oi_hist_15m(sym, 6, proxy),
            )
            if len(k15) < 6:
                continue

            closes = [float(b[4]) for b in k15]
            lows = [float(b[3]) for b in k15]
            opens = [float(b[1]) for b in k15]
            ema7 = _ema(closes, 7)

            # Check OI trend
            oi_usdt = None
            oi_change_pct = None
            if len(oi_hist) >= 2:
                try:
                    oi_now = float(oi_hist[-1].get("sumOpenInterestValue") or 0.0)
                    oi_prev = float(oi_hist[0].get("sumOpenInterestValue") or 0.0)
                    if oi_now > 0:
                        oi_usdt = oi_now
                    if oi_prev > 0 and oi_now > 0:
                        oi_change_pct = (oi_now - oi_prev) / oi_prev * 100.0
                except (TypeError, ValueError):
                    pass

            # Price must be holding firm (not actively crashing):
            # - Last closed 15m bar did not dump > 2%
            # - Current price >= EMA7 * 0.992 and higher than lowest low of last 4 closed bars
            prev_open = opens[-2]
            prev_close = closes[-2]
            prev_bar_ret = ((prev_close - prev_open) / prev_open * 100.0) if prev_open > 0 else 0.0
            recent_4_low = min(lows[-5:-1])
            holds_structure = (
                prev_bar_ret >= -2.0
                and price >= ema7[-1] * 0.992
                and price >= recent_4_low * 1.003
            )
            if not holds_structure:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="short_squeeze",
                    symbol=sym,
                    decision="watching",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    quote_vol_24h=qvol,
                    oi_usdt=oi_usdt,
                    oi_change_pct=oi_change_pct,
                    next_settle_mins=mins_to_settle,
                    reason=f"等待企稳：15m未站稳EMA7或仍在回踩(前K {prev_bar_ret:+.1f}%)",
                )
                continue

            if oi_change_pct is not None and oi_change_pct < -3.0:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="short_squeeze",
                    symbol=sym,
                    decision="watching",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    quote_vol_24h=qvol,
                    oi_usdt=oi_usdt,
                    oi_change_pct=oi_change_pct,
                    next_settle_mins=mins_to_settle,
                    reason=f"OI近1.5h下降 {oi_change_pct:.1f}%，空头正在离场而非加仓",
                )
                continue

            if not cfg["enabled"]:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="short_squeeze",
                    symbol=sym,
                    decision="watching",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    quote_vol_24h=qvol,
                    oi_usdt=oi_usdt,
                    oi_change_pct=oi_change_pct,
                    next_settle_mins=mins_to_settle,
                    reason="满足逼空做多条件（模拟自动开仓开关未开启）",
                )
                continue

            note = (
                f"负费率 {fr_pct:.3f}% | 距结算 {mins_to_settle:.0f}m | 24h {chg_24h:+.1f}%"
                + (f" | OI {oi_change_pct:+.1f}%" if oi_change_pct is not None else "")
            )
            opened, skip_reason = await self._try_open_trade(
                strategy="short_squeeze",
                direction="long",
                symbol=sym,
                entry_price=price,
                cfg=cfg,
                custom_sl_price=None,
                entry_funding_pct=fr_pct,
                entry_basis_pct=basis_pct,
                entry_oi_usdt=oi_usdt,
                entry_change_24h_pct=chg_24h,
                entry_note=note,
            )
            await asyncio.to_thread(
                self._record_signal_sync,
                strategy="short_squeeze",
                symbol=sym,
                decision="opened" if opened else "filtered",
                price=price,
                funding_pct=fr_pct,
                basis_pct=basis_pct,
                change_24h_pct=chg_24h,
                quote_vol_24h=qvol,
                oi_usdt=oi_usdt,
                oi_change_pct=oi_change_pct,
                next_settle_mins=mins_to_settle,
                reason=("触发模拟逼空做多开仓：" + note) if opened else skip_reason,
            )

        return evaluated

    async def _scan_blowoff_short(self, prem_map: Dict[str, dict], tick_map: Dict[str, dict]) -> int:
        cfg = self._read_settings("blowoff_short", mode="paper")
        live_cfg = self._read_settings("blowoff_short", mode="live")
        proxy = live_cfg.get("proxy") or cfg["proxy"]
        # P2-2: Pre-filter using the union envelope of active environments so live candidates are never dropped by stricter paper settings
        active_cfgs = [c for c in (cfg, live_cfg) if c.get("enabled")] or [cfg]
        min_gain = min(float(c["min_24h_gain_pct"]) for c in active_cfgs)
        min_pb = min(min(float(c["min_pullback_pct"]), float(c["max_pullback_pct"])) for c in active_cfgs)
        max_pb = max(max(float(c["min_pullback_pct"]), float(c["max_pullback_pct"])) for c in active_cfgs)
        funding_guard = min(float(c["funding_guard_pct"]) for c in active_cfgs)
        min_vol = min(float(c["min_vol_usdt"]) for c in active_cfgs)

        # Top 24h parabolic gainers
        candidates: List[Tuple[float, str, dict, dict]] = []
        for sym, tick in tick_map.items():
            try:
                chg = float(tick.get("priceChangePercent") or 0.0)
                qvol = float(tick.get("quoteVolume") or 0.0)
            except (TypeError, ValueError):
                continue
            if chg < min_gain or qvol < min_vol:
                continue
            prem = prem_map.get(sym) or {}
            candidates.append((chg, sym, prem, tick))

        candidates.sort(key=lambda x: x[0], reverse=True)
        evaluated = 0

        for chg_24h, sym, prem, tick in candidates[:_MAX_CANDIDATES_PER_SCAN]:
            evaluated += 1
            fr_pct = float(prem.get("lastFundingRate") or 0.0) * 100.0 if prem else 0.0
            idx_p = float(prem.get("indexPrice") or 0.0) if prem else 0.0
            price = self._get_live_price_fast(sym) or float(tick.get("lastPrice") or 0.0)
            if price <= 0:
                continue
            basis_pct = ((price - idx_p) / idx_p * 100.0) if idx_p > 0 else None
            qvol = float(tick.get("quoteVolume") or 0.0)

            # Anti-Squeeze Funding Guard: refuse to short if funding is deeply negative
            if fr_pct < funding_guard:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="blowoff_short",
                    symbol=sym,
                    decision="filtered",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    quote_vol_24h=qvol,
                    reason=f"负费率过深({fr_pct:.3f}% < {funding_guard:.2f}%)，空头燃料充足，严禁摸顶做空",
                )
                continue

            k15, oi_hist = await asyncio.gather(
                self._fetch_klines_15m(sym, 24, proxy),
                self._fetch_oi_hist_15m(sym, 6, proxy),
            )
            if len(k15) < 12:
                continue

            highs = [float(b[2]) for b in k15]
            closes = [float(b[4]) for b in k15]
            opens = [float(b[1]) for b in k15]
            vols = [float(b[7]) for b in k15]  # quote asset volume
            ema10 = _ema(closes, 10)

            # Locate parabolic peak in last 24 15m bars (exclude current forming bar -1)
            closed_highs = highs[:-1]
            peak_val = max(closed_highs)
            peak_idx = len(closed_highs) - 1 - closed_highs[::-1].index(peak_val)
            bars_since_peak = (len(closed_highs) - 1) - peak_idx  # 0 means last closed bar was the peak

            pullback_pct = ((peak_val - price) / peak_val * 100.0) if peak_val > 0 else 0.0

            oi_usdt = None
            oi_change_pct = None
            if len(oi_hist) >= 2:
                try:
                    oi_vals = [float(x.get("sumOpenInterestValue") or 0.0) for x in oi_hist]
                    oi_now = oi_vals[-1]
                    oi_peak = max(oi_vals)
                    if oi_now > 0:
                        oi_usdt = oi_now
                    if oi_peak > 0 and oi_now > 0:
                        oi_change_pct = (oi_now - oi_peak) / oi_peak * 100.0
                except (TypeError, ValueError):
                    pass

            # Condition 1: Must be post-peak (at least 2 closed 15m bars since peak, within 16 bars)
            if bars_since_peak < 2:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="blowoff_short",
                    symbol=sym,
                    decision="watching",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    pullback_pct=pullback_pct,
                    quote_vol_24h=qvol,
                    oi_usdt=oi_usdt,
                    oi_change_pct=oi_change_pct,
                    reason=f"仍在主升冲高阶段(距峰值仅 {bars_since_peak} 根15mK)，不左侧摸顶",
                )
                continue

            # Condition 2: Pullback inside [min_pb, max_pb]
            if pullback_pct < min_pb or pullback_pct > max_pb:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="blowoff_short",
                    symbol=sym,
                    decision="watching" if pullback_pct < min_pb else "filtered",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    pullback_pct=pullback_pct,
                    quote_vol_24h=qvol,
                    oi_usdt=oi_usdt,
                    oi_change_pct=oi_change_pct,
                    reason=(
                        f"距峰值仅回撤 {pullback_pct:.1f}% (< {min_pb:.0f}%)，未确认跌破"
                        if pullback_pct < min_pb
                        else f"距峰值已回撤 {pullback_pct:.1f}% (> {max_pb:.0f}%)，已跌深不追空"
                    ),
                )
                continue

            # Condition 3: Right-side confirmation — lower high + bearish last closed 15m bar below EMA10
            last_closed_open = opens[-2]
            last_closed_close = closes[-2]
            recent_2_high = max(highs[-3:-1])
            lower_high_ok = recent_2_high <= peak_val * 0.985
            bearish_break_ok = (last_closed_close < last_closed_open) and (price < ema10[-1])

            if not (lower_high_ok and bearish_break_ok):
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="blowoff_short",
                    symbol=sym,
                    decision="watching",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    pullback_pct=pullback_pct,
                    quote_vol_24h=qvol,
                    oi_usdt=oi_usdt,
                    oi_change_pct=oi_change_pct,
                    reason="等待右侧确认：需次高不过前高且15m收阴跌破EMA10（防诱空洗盘）",
                )
                continue

            # Condition 4: Volume exhaustion or OI retreat from peak
            peak_vol_zone = max(vols[max(0, peak_idx - 1) : min(len(vols) - 1, peak_idx + 2)])
            recent_avg_vol = (vols[-2] + vols[-3]) / 2.0
            vol_fading = peak_vol_zone > 0 and recent_avg_vol <= peak_vol_zone * 0.85
            oi_retreating = oi_change_pct is not None and oi_change_pct <= -1.5
            if not (vol_fading or oi_retreating):
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="blowoff_short",
                    symbol=sym,
                    decision="watching",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    pullback_pct=pullback_pct,
                    quote_vol_24h=qvol,
                    oi_usdt=oi_usdt,
                    oi_change_pct=oi_change_pct,
                    reason="量能与OI均未明显衰减，谨防主力诱空二次拉升",
                )
                continue

            note = (
                f"24h +{chg_24h:.1f}% | 峰值{_fmt_price(peak_val)}回撤{pullback_pct:.1f}% | "
                f"费率{fr_pct:+.3f}% | {'量能衰减' if vol_fading else ''}{' OI撤退' if oi_retreating else ''}"
            ).strip()

            # Always notify linked listeners (e.g. AnomalyAutoTrader profit-protection Action A)
            await self._emit_blowoff_signal({
                "symbol": sym,
                "price": price,
                "peak_price": peak_val,
                "pullback_pct": round(pullback_pct, 2),
                "change_24h_pct": round(chg_24h, 2),
                "funding_pct": round(fr_pct, 4),
                "oi_change_pct": round(oi_change_pct, 2) if oi_change_pct is not None else None,
                "note": note,
            })

            if not cfg["enabled"] and not live_cfg["enabled"]:
                await asyncio.to_thread(
                    self._record_signal_sync,
                    strategy="blowoff_short",
                    symbol=sym,
                    decision="watching",
                    price=price,
                    funding_pct=fr_pct,
                    basis_pct=basis_pct,
                    change_24h_pct=chg_24h,
                    pullback_pct=pullback_pct,
                    quote_vol_24h=qvol,
                    oi_usdt=oi_usdt,
                    oi_change_pct=oi_change_pct,
                    reason="满足衰竭做空条件（模拟与实盘自动开仓开关均未开启）",
                )
                continue

            # Paper environment open (evaluated against exact paper thresholds)
            opened_paper = False
            skip_paper = ""
            if cfg["enabled"]:
                p_min_pb = min(cfg["min_pullback_pct"], cfg["max_pullback_pct"])
                p_max_pb = max(cfg["min_pullback_pct"], cfg["max_pullback_pct"])
                paper_ok = (
                    chg_24h >= cfg["min_24h_gain_pct"]
                    and qvol >= cfg["min_vol_usdt"]
                    and fr_pct >= cfg["funding_guard_pct"]
                    and p_min_pb <= pullback_pct <= p_max_pb
                )
                if paper_ok:
                    peak_sl_p = peak_val * 1.025
                    cap_sl_p = price * (1.0 + cfg["sl_pct"] / 100.0)
                    hard_sl_p = min(peak_sl_p, cap_sl_p)
                    if hard_sl_p <= price * 1.015:
                        hard_sl_p = price * (1.0 + min(cfg["sl_pct"], 8.0) / 100.0)
                    opened_paper, skip_paper = await self._try_open_trade(
                        strategy="blowoff_short",
                        direction="short",
                        symbol=sym,
                        entry_price=price,
                        cfg=cfg,
                        custom_sl_price=hard_sl_p,
                        entry_funding_pct=fr_pct,
                        entry_basis_pct=basis_pct,
                        entry_oi_usdt=oi_usdt,
                        entry_change_24h_pct=chg_24h,
                        entry_note=note,
                    )

            # Sub-account LIVE environment open (if enabled, evaluated against live thresholds)
            opened_live = False
            skip_live = ""
            if live_cfg["enabled"]:
                l_min_pb = min(live_cfg["min_pullback_pct"], live_cfg["max_pullback_pct"])
                l_max_pb = max(live_cfg["min_pullback_pct"], live_cfg["max_pullback_pct"])
                live_ok = (
                    chg_24h >= live_cfg["min_24h_gain_pct"]
                    and qvol >= live_cfg["min_vol_usdt"]
                    and fr_pct >= live_cfg["funding_guard_pct"]
                    and l_min_pb <= pullback_pct <= l_max_pb
                )
                if live_ok:
                    max_safe_sl = max_anomaly_sl_pct_for_leverage(int(live_cfg["leverage"]))
                    eff_sl_pct = min(float(live_cfg["sl_pct"]), max_safe_sl)
                    peak_sl_l = peak_val * 1.025
                    cap_sl_l = price * (1.0 + eff_sl_pct / 100.0)
                    hard_sl_l = min(peak_sl_l, cap_sl_l)
                    if hard_sl_l <= price * 1.015:
                        hard_sl_l = price * (1.0 + min(eff_sl_pct, 8.0) / 100.0)
                    opened_live, skip_live = await self._try_open_live_blowoff(
                        symbol=sym,
                        entry_price=price,
                        live_cfg=live_cfg,
                        hard_sl=hard_sl_l,
                        entry_funding_pct=fr_pct,
                        entry_basis_pct=basis_pct,
                        entry_oi_usdt=oi_usdt,
                        entry_change_24h_pct=chg_24h,
                        entry_note=note,
                    )

            opened = opened_paper or opened_live
            skip_reason = skip_paper or skip_live or "未触发开仓"
            await asyncio.to_thread(
                self._record_signal_sync,
                strategy="blowoff_short",
                symbol=sym,
                decision="opened" if opened else "filtered",
                price=price,
                funding_pct=fr_pct,
                basis_pct=basis_pct,
                change_24h_pct=chg_24h,
                pullback_pct=pullback_pct,
                quote_vol_24h=qvol,
                oi_usdt=oi_usdt,
                oi_change_pct=oi_change_pct,
                reason=("触发模拟衰竭做空开仓：" + note) if opened else skip_reason,
            )

        return evaluated

    # ------------------------------------------------------------------
    # Trade Opening (Paper-Only)
    # ------------------------------------------------------------------

    async def _try_open_trade(
        self,
        *,
        strategy: str,
        direction: str,
        symbol: str,
        entry_price: float,
        cfg: dict,
        custom_sl_price: Optional[float],
        entry_funding_pct: Optional[float],
        entry_basis_pct: Optional[float],
        entry_oi_usdt: Optional[float],
        entry_change_24h_pct: Optional[float],
        entry_note: str,
    ) -> Tuple[bool, str]:
        async with self._entry_lock:
            result = await asyncio.to_thread(
                self._open_trade_sync,
                strategy,
                direction,
                symbol,
                entry_price,
                cfg,
                custom_sl_price,
                entry_funding_pct,
                entry_basis_pct,
                entry_oi_usdt,
                entry_change_24h_pct,
                entry_note,
            )
            opened, trade_dict, reason = result
            if opened and trade_dict:
                await self._notify_paper_tg(
                    cfg,
                    (
                        f"{'🔥 【负费率逼空·模拟开多】' if strategy == 'short_squeeze' else '📉 【妖币衰竭·模拟开空】'}\n"
                        f"币种: `{_format_neutral_symbol(symbol)}`\n"
                        f"入场价: `{_fmt_price(entry_price)}` | 仓位: `{cfg['notional_usdt']:.0f} U` ({cfg['leverage']}x)\n"
                        f"止损位: `{_fmt_price(trade_dict['stop_loss_price'])}` | 出半位: `{_fmt_price(trade_dict['tp_half_price'])}`\n"
                        f"触发依据: {entry_note}"
                    ),
                )
            return opened, reason

    def _open_trade_sync(
        self,
        strategy: str,
        direction: str,
        symbol: str,
        entry_price: float,
        cfg: dict,
        custom_sl_price: Optional[float],
        entry_funding_pct: Optional[float],
        entry_basis_pct: Optional[float],
        entry_oi_usdt: Optional[float],
        entry_change_24h_pct: Optional[float],
        entry_note: str,
    ) -> Tuple[bool, Optional[dict], str]:
        session = SessionLocal()
        try:
            # 1. Per-strategy symbol mutex (paper mode)
            existing = (
                session.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == strategy,
                    PaperAlphaTrade.mode == "paper",
                    PaperAlphaTrade.symbol == symbol,
                    PaperAlphaTrade.status.in_(["open", "half_closed"]),
                )
                .first()
            )
            if existing is not None:
                return False, None, f"{symbol} 当前已有该策略持仓(#{existing.id})"

            # 2. Max concurrent cap (paper mode)
            active_cnt = (
                session.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == strategy,
                    PaperAlphaTrade.mode == "paper",
                    PaperAlphaTrade.status.in_(["open", "half_closed"]),
                )
                .count()
            )
            if active_cnt >= cfg["max_concurrent"]:
                return False, None, f"已达最大并发持仓上限 ({active_cnt}/{cfg['max_concurrent']})"

            # 3. 2h SL cooldown per symbol (paper mode)
            cd_cutoff = datetime.now(timezone.utc) - timedelta(hours=_SL_COOLDOWN_HOURS)
            recent_sl = (
                session.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == strategy,
                    PaperAlphaTrade.mode == "paper",
                    PaperAlphaTrade.symbol == symbol,
                    PaperAlphaTrade.status == "closed",
                    PaperAlphaTrade.close_reason == "stop_loss",
                    PaperAlphaTrade.close_time >= cd_cutoff,
                )
                .first()
            )
            if recent_sl is not None:
                return False, None, f"{symbol} 处于止损冷却期内({_SL_COOLDOWN_HOURS:.0f}h)"

            notional = float(cfg["notional_usdt"])
            qty = notional / entry_price
            open_fee = notional * TAKER_FEE_RATE

            if direction == "long":
                sl_price = custom_sl_price if custom_sl_price else entry_price * (1.0 - cfg["sl_pct"] / 100.0)
                tp_half_price = entry_price * (1.0 + cfg["tp_half_pct"] / 100.0)
            else:
                sl_price = custom_sl_price if custom_sl_price else entry_price * (1.0 + cfg["sl_pct"] / 100.0)
                tp_half_price = entry_price * (1.0 - cfg["tp_half_pct"] / 100.0)

            now_utc = datetime.now(timezone.utc)
            trade = PaperAlphaTrade(
                strategy=strategy,
                mode="paper",
                symbol=symbol,
                direction=direction,
                status="open",
                notional_usdt=notional,
                leverage=int(cfg["leverage"]),
                entry_price=entry_price,
                initial_qty=qty,
                remaining_qty=qty,
                stop_loss_price=sl_price,
                tp_half_price=tp_half_price,
                tp_half_done=False,
                tp_half_pnl=0.0,
                peak_price=entry_price,
                peak_time=now_utc,
                breakeven_armed=False,
                last_price=entry_price,
                funding_paid=0.0,
                last_funding_ts=now_utc.timestamp(),
                fee_paid=open_fee,
                realized_pnl=-open_fee,
                unrealized_pnl=0.0,
                entry_funding_pct=entry_funding_pct,
                entry_basis_pct=entry_basis_pct,
                entry_oi_usdt=entry_oi_usdt,
                entry_change_24h_pct=entry_change_24h_pct,
                entry_note=entry_note,
                open_time=now_utc,
            )
            session.add(trade)
            session.commit()
            session.refresh(trade)

            label = "负费率逼空" if strategy == "short_squeeze" else "妖币衰竭做空"
            record_operation_log(
                log_type=f"{strategy}_open",
                title=f"{symbol} {label}模拟开仓",
                message=(
                    f"#{trade.id} {direction.upper()} | 入场: {_fmt_price(entry_price)} | "
                    f"止损: {_fmt_price(sl_price)} | 出半: {_fmt_price(tp_half_price)} | {entry_note}"
                ),
                level="info",
                symbol=symbol,
                mode="paper",
            )
            return True, self.serialize_trade(trade), ""
        except Exception as exc:
            session.rollback()
            logger.warning(f"PaperAlphaEngine open trade failed for {strategy}/{symbol}: {exc}")
            return False, None, str(exc)
        finally:
            session.close()

    # ------------------------------------------------------------------
    # Sub-Account LIVE Blow-Off Short Execution (Hedge-Mode Safe)
    # ------------------------------------------------------------------

    async def _try_open_live_blowoff(
        self,
        *,
        symbol: str,
        entry_price: float,
        live_cfg: dict,
        hard_sl: float,
        entry_funding_pct: Optional[float],
        entry_basis_pct: Optional[float],
        entry_oi_usdt: Optional[float],
        entry_change_24h_pct: Optional[float],
        entry_note: str,
    ) -> Tuple[bool, str]:
        sub_exec = self._get_sub_executor(live_cfg)
        if sub_exec is None:
            return False, "子账户 API Key 未配置或与主账户相同"
        async with self._entry_lock:
            opened, trade_dict, reason = await asyncio.to_thread(
                self._open_live_blowoff_sync,
                sub_exec,
                symbol,
                entry_price,
                live_cfg,
                hard_sl,
                entry_funding_pct,
                entry_basis_pct,
                entry_oi_usdt,
                entry_change_24h_pct,
                entry_note,
            )
            if opened and trade_dict:
                await self._send_notice(
                    live_cfg,
                    (
                        f"📉 【妖币衰竭·子账户实盘开空】\n"
                        f"币种: `{_format_neutral_symbol(symbol)}` (#{trade_dict['id']})\n"
                        f"成交价: `{_fmt_price(trade_dict['entry_price'])}` | 仓位: `{trade_dict['notional_usdt']:.0f} U` ({trade_dict['leverage']}x 逐仓)\n"
                        f"交易所硬止损: `{_fmt_price(trade_dict['stop_loss_price'])}` | 出半位: `{_fmt_price(trade_dict['tp_half_price'])}`\n"
                        f"触发依据: {entry_note}"
                    ),
                    wx_title=f"衰竭做空实盘开空: {_format_neutral_symbol(symbol)}",
                )
            elif "双向持仓" in reason:
                await self._send_notice(
                    live_cfg,
                    f"⚠️ 【衰竭做空实盘安全拦截】\n币种: `{_format_neutral_symbol(symbol)}`\n原因: {reason}",
                    wx_title=f"衰竭做空未开双向持仓拦截: {_format_neutral_symbol(symbol)}",
                )
            return opened, reason

    def _open_live_blowoff_sync(
        self,
        sub_exec: Executor,
        symbol: str,
        entry_price: float,
        cfg: dict,
        hard_sl: float,
        entry_funding_pct: Optional[float],
        entry_basis_pct: Optional[float],
        entry_oi_usdt: Optional[float],
        entry_change_24h_pct: Optional[float],
        entry_note: str,
    ) -> Tuple[bool, Optional[dict], str]:
        session = SessionLocal()
        try:
            existing = (
                session.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == "blowoff_short",
                    PaperAlphaTrade.mode == "live",
                    PaperAlphaTrade.symbol == symbol,
                    PaperAlphaTrade.status.in_(["open", "half_closed"]),
                )
                .first()
            )
            if existing is not None:
                return False, None, f"{symbol} 当前已有衰竭做空实盘持仓(#{existing.id})"

            active_cnt = (
                session.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == "blowoff_short",
                    PaperAlphaTrade.mode == "live",
                    PaperAlphaTrade.status.in_(["open", "half_closed"]),
                )
                .count()
            )
            if active_cnt >= cfg["max_concurrent"]:
                return False, None, f"实盘已达最大并发持仓上限 ({active_cnt}/{cfg['max_concurrent']})"

            cd_cutoff = datetime.now(timezone.utc) - timedelta(hours=_SL_COOLDOWN_HOURS)
            recent_sl = (
                session.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == "blowoff_short",
                    PaperAlphaTrade.mode == "live",
                    PaperAlphaTrade.symbol == symbol,
                    PaperAlphaTrade.status == "closed",
                    PaperAlphaTrade.close_reason.in_(["stop_loss", "liquidation", "exchange_closed"]),
                    PaperAlphaTrade.close_time >= cd_cutoff,
                )
                .first()
            )
            if recent_sl is not None:
                return False, None, f"{symbol} 实盘处于止损冷却期内({_SL_COOLDOWN_HOURS:.0f}h)"

            # P0-3: Fail-closed exchange-level SHORT check + One-Way Mode LONG conflict guard
            pos_short = sub_exec.get_position(symbol, direction="short")
            if pos_short is None:
                return False, None, f"{symbol} 无法核实子账户交易所空单持仓（fail-closed）"
            if float(pos_short.get("size") or 0.0) > 0:
                return False, None, f"{symbol} 交易所子账户已存在空单持仓(size={pos_short.get('size')})"
            self._pending_orphan_short_symbols.pop(symbol, None)

            is_hedged = bool(sub_exec._is_hedge_mode())
            if not is_hedged:
                conflict_long = (
                    session.query(AnomalyTrade)
                    .filter(
                        AnomalyTrade.mode == "live",
                        AnomalyTrade.symbol == symbol,
                        AnomalyTrade.status.in_(["open", "half_closed"]),
                    )
                    .first()
                )
                if conflict_long is not None:
                    return (
                        False,
                        None,
                        f"子账户未开启双向持仓模式且存在同币种异动实盘多单(#{conflict_long.id})，已跳过防误平",
                    )
                pos_long = sub_exec.get_position(symbol, direction="long")
                if pos_long is None or float(pos_long.get("size") or 0.0) > 0:
                    return (
                        False,
                        None,
                        f"子账户未开启双向持仓模式且交易所存在同币种多单或无法核实，已跳过防误平",
                    )
        finally:
            session.close()

        notional = float(cfg["notional_usdt"])
        leverage = int(cfg["leverage"])
        raw_qty = notional / entry_price
        try:
            sub_exec._ensure_markets()
            qty = float(sub_exec._fmt_qty(symbol, raw_qty))
            if qty <= 0:
                return False, None, f"{symbol} 计算下单数量低于交易所最小步长"
            _, lim_notional = sub_exec._get_market_limits(symbol)
            min_notional = float(lim_notional if (lim_notional and lim_notional > 0) else 5.0)
            if qty * entry_price < min_notional:
                return False, None, f"{symbol} 名义价值低于交易所最小下单额 ({min_notional:.1f} U)"
        except Exception as exc:
            return False, None, f"{symbol} 交易对精度校验失败: {exc}"

        try:
            order_res = sub_exec.open_trade(
                symbol=symbol,
                direction="short",
                entry_price=entry_price,
                stop_loss=hard_sl,
                take_profit=0.0,
                quantity=qty,
                leverage=leverage,
                is_paper=False,
                margin_mode="isolated",
            )
        except Exception as exc:
            self._pending_orphan_short_symbols[symbol] = time.time()
            logger.error(f"[BLOWOFF_LIVE] open_trade failed for {symbol}: {exc}")
            return False, None, f"交易所开空失败: {exc}"

        if not isinstance(order_res, dict) or not order_res.get("success", True):
            return False, None, f"交易所开空未成功: {order_res}"

        fill_price = float(order_res.get("entry_price") or order_res.get("fill_price") or entry_price)
        filled_qty = float(order_res.get("quantity") or qty)
        actual_sl = float(order_res.get("stop_loss") or hard_sl)
        open_fee = (
            float(order_res["entry_fee"])
            if order_res.get("entry_fee") is not None
            else (filled_qty * fill_price * TAKER_FEE_RATE)
        )
        tp_half_price = max(fill_price * 0.05, fill_price * (1.0 - cfg["tp_half_pct"] / 100.0))
        ex_oid = str(order_res.get("exchange_order_id") or order_res.get("order_id") or "") or None
        sl_oid = str(order_res.get("sl_order_id") or "") or None

        session2 = SessionLocal()
        try:
            now_utc = datetime.now(timezone.utc)
            trade = PaperAlphaTrade(
                strategy="blowoff_short",
                mode="live",
                symbol=symbol,
                direction="short",
                status="open",
                notional_usdt=filled_qty * fill_price,
                leverage=leverage,
                entry_price=fill_price,
                initial_qty=filled_qty,
                remaining_qty=filled_qty,
                stop_loss_price=actual_sl,
                tp_half_price=tp_half_price,
                tp_half_done=False,
                tp_half_pnl=0.0,
                peak_price=fill_price,
                peak_time=now_utc,
                breakeven_armed=False,
                last_price=fill_price,
                funding_paid=0.0,
                last_funding_ts=now_utc.timestamp(),
                fee_paid=open_fee,
                realized_pnl=-open_fee,
                unrealized_pnl=0.0,
                entry_funding_pct=entry_funding_pct,
                entry_basis_pct=entry_basis_pct,
                entry_oi_usdt=entry_oi_usdt,
                entry_change_24h_pct=entry_change_24h_pct,
                entry_note=entry_note,
                exchange_order_id=ex_oid,
                sl_order_id=sl_oid,
                open_time=now_utc,
            )
            session2.add(trade)
            session2.commit()
            session2.refresh(trade)
            record_operation_log(
                log_type="blowoff_short_live_open",
                title=f"{symbol} 妖币衰竭实盘开空",
                message=(
                    f"#{trade.id} SHORT ({leverage}x) | 成交: {_fmt_price(fill_price)} | "
                    f"硬止损: {_fmt_price(actual_sl)} | 出半: {_fmt_price(tp_half_price)} | {entry_note}"
                ),
                level="info",
                symbol=symbol,
                mode="live",
            )
            return True, self.serialize_trade(trade), ""
        except Exception as exc:
            session2.rollback()
            # P1-3: Register for orphan cleanup so a filled live short is never left untracked on DB failure
            self._pending_orphan_short_symbols[symbol] = time.time()
            logger.error(f"[BLOWOFF_LIVE] Persist live trade failed for {symbol}: {exc}")
            return False, None, str(exc)
        finally:
            session2.close()

    def _reconcile_pending_orphan_shorts_sync(self, sub_exec: Executor) -> List[Tuple[str, float]]:
        closed_orphans: List[Tuple[str, float]] = []
        for sym in list(self._pending_orphan_short_symbols.keys()):
            pos = sub_exec.get_position(sym, direction="short")
            if pos is None:
                continue
            self._pending_orphan_short_symbols.pop(sym, None)
            orphan_qty = float(pos.get("size") or 0.0)
            if orphan_qty <= 0:
                continue
            s = SessionLocal()
            try:
                has_active = (
                    s.query(PaperAlphaTrade)
                    .filter(
                        PaperAlphaTrade.strategy == "blowoff_short",
                        PaperAlphaTrade.mode == "live",
                        PaperAlphaTrade.symbol == sym,
                        PaperAlphaTrade.status.in_(["open", "half_closed"]),
                    )
                    .first()
                    is not None
                )
            finally:
                s.close()
            if not has_active:
                sub_exec._cancel_all_open_sl_orders(sym, direction="short")
                sub_exec._emergency_close(sym, "short", orphan_qty)
                record_operation_log(
                    log_type="blowoff_live_orphan_closed",
                    title=f"{sym} 衰竭做空孤儿空单已自动平仓",
                    message=f"检测到未入库残留空单 qty={orphan_qty}，已自动市价平仓避免裸露风险",
                    level="error",
                    symbol=sym,
                    mode="live",
                )
                closed_orphans.append((sym, orphan_qty))
        return closed_orphans

    # ------------------------------------------------------------------
    # Active Position Monitor Loop (every 3s, Paper + Sub-account Live)
    # ------------------------------------------------------------------

    async def _monitor_loop(self) -> None:
        while self._running:
            try:
                await self._monitor_active_trades_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"PaperAlphaEngine monitor loop error: {exc}")
            await asyncio.sleep(_MONITOR_INTERVAL_SEC)

    async def _monitor_active_trades_once(self) -> None:
        live_bo_cfg = self._read_settings("blowoff_short", mode="live")
        if self._pending_orphan_short_symbols:
            orphan_exec = self._get_sub_executor(live_bo_cfg)
            if orphan_exec is not None:
                async with self._entry_lock:
                    closed_orphans = await asyncio.to_thread(self._reconcile_pending_orphan_shorts_sync, orphan_exec)
                for sym, o_qty in closed_orphans:
                    await self._send_notice(
                        live_bo_cfg,
                        f"⚠️ 【衰竭做空子账户孤儿空单已自动平仓】\n币种: `{_format_neutral_symbol(sym)}` | 数量: `{o_qty}`",
                        wx_title=f"衰竭做空孤儿仓位清理: {_format_neutral_symbol(sym)}",
                    )

        active_list = await asyncio.to_thread(self._load_active_trades_brief)
        if not active_list:
            return

        cfg_map = {
            ("short_squeeze", "paper"): self._read_settings("short_squeeze", mode="paper"),
            ("blowoff_short", "paper"): self._read_settings("blowoff_short", mode="paper"),
            ("blowoff_short", "live"): live_bo_cfg,
        }
        proxy = live_bo_cfg.get("proxy") or cfg_map[("short_squeeze", "paper")]["proxy"]

        # Periodic 15s SHORT-leg exchange reconciliation for live blowoff_short positions
        live_rows = [r for r in active_list if r["mode"] == "live" and r["strategy"] == "blowoff_short"]
        sub_exec: Optional[Executor] = self._get_sub_executor(live_bo_cfg) if live_rows else None
        exchange_closed_tids: set[int] = set()
        now_m = time.monotonic()
        did_live_sync = False
        if live_rows and sub_exec is not None and (now_m - self._last_live_pos_sync) >= _LIVE_SYNC_INTERVAL_SEC:
            self._last_live_pos_sync = now_m
            did_live_sync = True
            live_syms = [r["symbol"] for r in live_rows]
            short_sizes = await asyncio.to_thread(self._fetch_sub_exchange_short_sizes, sub_exec, live_syms)
            if short_sizes is not None:
                for r in live_rows:
                    if float(short_sizes.get(_clean_symbol(r["symbol"]), 0.0)) <= 0.0:
                        exchange_closed_tids.add(r["id"])

        # Fetch prices in parallel (fast path uses anomaly_monitor WS ticks)
        symbols = sorted({row["symbol"] for row in active_list})
        prices_list = await asyncio.gather(*(self._fetch_live_price(sym, proxy) for sym in symbols))
        price_map = {sym: p for sym, p in zip(symbols, prices_list) if p is not None and p > 0}
        if not price_map and not exchange_closed_tids:
            return

        touched_pairs = set()

        for brief in active_list:
            tid = brief["id"]
            strat = brief["strategy"]
            mode = brief["mode"]
            sym = brief["symbol"]
            is_ex_closed = tid in exchange_closed_tids
            price = price_map.get(sym)
            if (not price or price <= 0) and not is_ex_closed:
                continue
            eff_price = float(price) if (price and price > 0) else float(brief.get("last_price") or 0.0)
            if eff_price <= 0:
                continue

            touched_pairs.add((strat, mode))
            cfg = cfg_map.get((strat, mode)) or self._read_settings(strat, mode=mode)

            # Funding settlement check every 10 min
            funding_events: List[Tuple[float, float]] = []
            if (now_m - self._last_funding_check.get(tid, 0.0)) >= _FUNDING_CHECK_INTERVAL_SEC:
                self._last_funding_check[tid] = now_m
                funding_events = await self._fetch_recent_funding(sym, brief["last_funding_ts"], proxy)

            # Next funding time for pre-settlement protection on short_squeeze
            mins_to_settle: Optional[float] = None
            if strat == "short_squeeze":
                prem = self._premium_cache.get(sym)
                if prem:
                    nft = float(prem.get("nextFundingTime") or 0.0)
                    now_ms = time.time() * 1000.0
                    if nft > now_ms:
                        mins_to_settle = (nft - now_ms) / 60000.0

            lock = self._trade_locks.setdefault(tid, asyncio.Lock())
            async with lock:
                if mode == "live":
                    if sub_exec is None:
                        continue
                    event_msg, is_closed = await asyncio.to_thread(
                        self._step_live_blowoff_sync,
                        tid,
                        eff_price,
                        cfg,
                        sub_exec,
                        funding_events,
                        is_ex_closed,
                        did_live_sync or (tid in self._sl_repair_failures),
                    )
                else:
                    event_msg = await asyncio.to_thread(
                        self._step_trade_sync, tid, eff_price, cfg, funding_events, mins_to_settle
                    )
                    is_closed = bool(event_msg and "模拟平仓" in event_msg)

            if is_closed:
                self._trade_locks.pop(tid, None)
                self._last_funding_check.pop(tid, None)
                self._sl_repair_failures.pop(tid, None)
            if event_msg:
                await self._send_notice(cfg, event_msg, wx_title=f"衰竭做空实盘通知: {_format_neutral_symbol(sym)}")

        for strat, mode in touched_pairs:
            await self.broadcast_snapshot(strat, mode=mode)

    def _load_active_trades_brief(self) -> List[dict]:
        session = SessionLocal()
        try:
            rows = (
                session.query(PaperAlphaTrade)
                .filter(PaperAlphaTrade.status.in_(["open", "half_closed"]))
                .all()
            )
            return [
                {
                    "id": r.id,
                    "strategy": r.strategy,
                    "mode": r.mode or "paper",
                    "symbol": r.symbol,
                    "last_price": float(r.last_price or r.entry_price or 0.0),
                    "last_funding_ts": float(r.last_funding_ts or 0.0),
                }
                for r in rows
            ]
        finally:
            session.close()

    async def _fetch_recent_funding(self, symbol: str, since_ts: float, proxy: Optional[str]) -> List[Tuple[float, float]]:
        try:
            start_ms = int(since_ts * 1000) + 1000
            data = await self._fetch_json(
                FUTURES_FUNDING_URL,
                params={"symbol": symbol, "startTime": start_ms, "limit": 20},
                proxy=proxy,
                timeout=8.0,
            )
            if not isinstance(data, list):
                return []
            out: List[Tuple[float, float]] = []
            for item in data:
                ft = float(item.get("fundingTime") or 0.0) / 1000.0
                fr = float(item.get("fundingRate") or 0.0)
                if ft > since_ts:
                    out.append((ft, fr))
            return out
        except Exception:
            return []

    def _step_trade_sync(
        self,
        trade_id: int,
        price: float,
        cfg: dict,
        funding_events: List[Tuple[float, float]],
        mins_to_settle: Optional[float],
    ) -> Optional[str]:
        session = SessionLocal()
        try:
            trade = session.query(PaperAlphaTrade).filter(PaperAlphaTrade.id == trade_id).first()
            if trade is None or trade.status == "closed":
                return None

            is_long = trade.direction == "long"
            now_utc = datetime.now(timezone.utc)
            trade.last_price = price

            # Update best favorable peak price
            if is_long:
                if price > trade.peak_price:
                    trade.peak_price = price
                    trade.peak_time = now_utc
            else:
                if price < trade.peak_price:
                    trade.peak_price = price
                    trade.peak_time = now_utc

            # Apply funding settlements
            if funding_events:
                max_ft = float(trade.last_funding_ts or 0.0)
                for ft, fr in funding_events:
                    if ft <= max_ft:
                        continue
                    pos_val = trade.remaining_qty * price
                    # Long pays positive rate, earns negative rate; Short is opposite
                    paid = (pos_val * fr) if is_long else (-pos_val * fr)
                    trade.funding_paid = float(trade.funding_paid or 0.0) + paid
                    trade.realized_pnl = float(trade.realized_pnl or 0.0) - paid
                    if ft > max_ft:
                        max_ft = ft
                trade.last_funding_ts = max_ft

            def _calc_unrealized(qty: float, cur_p: float) -> float:
                return ((cur_p - trade.entry_price) * qty) if is_long else ((trade.entry_price - cur_p) * qty)

            def _close_all(reason: str) -> str:
                rem = float(trade.remaining_qty or 0.0)
                gross = _calc_unrealized(rem, price)
                close_fee = rem * price * TAKER_FEE_RATE
                trade.fee_paid = float(trade.fee_paid or 0.0) + close_fee
                trade.realized_pnl = float(trade.realized_pnl or 0.0) + gross - close_fee
                trade.unrealized_pnl = 0.0
                trade.remaining_qty = 0.0
                trade.exit_price = price
                trade.close_reason = reason
                trade.status = "closed"
                trade.close_time = now_utc
                session.commit()

                label = "负费率逼空" if trade.strategy == "short_squeeze" else "妖币衰竭做空"
                pnl = float(trade.realized_pnl or 0.0)
                record_operation_log(
                    log_type=f"{trade.strategy}_close",
                    title=f"{trade.symbol} {label}模拟平仓",
                    message=(
                        f"#{trade.id} {reason} | 入场: {_fmt_price(trade.entry_price)} | "
                        f"出场: {_fmt_price(price)} | 净盈亏: {pnl:+.2f} U"
                    ),
                    level="success" if pnl >= 0 else "warning",
                    symbol=trade.symbol,
                    mode="paper",
                )
                return (
                    f"{'✅' if pnl >= 0 else '🛑'} 【{label}·模拟平仓】\n"
                    f"币种: `{_format_neutral_symbol(trade.symbol)}` (#{trade.id})\n"
                    f"原因: `{reason}` | 入场: `{_fmt_price(trade.entry_price)}` → 出场: `{_fmt_price(price)}`\n"
                    f"总净盈亏: `{pnl:+.2f} U` (含费率 `{float(trade.funding_paid or 0.0):+.2f} U`)"
                )

            # 1. Hard Stop Loss / Breakeven Stop
            sl_hit = (price <= trade.stop_loss_price) if is_long else (price >= trade.stop_loss_price)
            if sl_hit:
                return _close_all("breakeven_stop" if trade.breakeven_armed else "stop_loss")

            # 2. Pre-Settlement Dump Protection for Strategy 1 (short_squeeze)
            # Only close if already in profit >= +3%; never tighten SL to -3% on flat/red trades.
            if trade.strategy == "short_squeeze" and mins_to_settle is not None and 0.0 < mins_to_settle <= 4.0:
                gain_pct = (price - trade.entry_price) / trade.entry_price * 100.0
                if gain_pct >= 3.0:
                    return _close_all("pre_settlement_protect")

            # 3. TP-Half (+tp_half_pct% favorable move -> close 50% & move SL to breakeven)
            tp_hit = (
                (not trade.tp_half_done)
                and ((price >= trade.tp_half_price) if is_long else (price <= trade.tp_half_price))
            )
            if tp_hit:
                half_qty = trade.remaining_qty * 0.5
                gross_half = _calc_unrealized(half_qty, price)
                half_fee = half_qty * price * TAKER_FEE_RATE
                net_half = gross_half - half_fee
                trade.remaining_qty -= half_qty
                trade.tp_half_done = True
                trade.tp_half_time = now_utc
                trade.tp_half_pnl = net_half
                trade.fee_paid = float(trade.fee_paid or 0.0) + half_fee
                trade.realized_pnl = float(trade.realized_pnl or 0.0) + net_half
                trade.breakeven_armed = True
                trade.stop_loss_price = trade.entry_price * (1.005 if is_long else 0.995)
                trade.status = "half_closed"
                trade.unrealized_pnl = _calc_unrealized(trade.remaining_qty, price)
                session.commit()

                label = "负费率逼空" if trade.strategy == "short_squeeze" else "妖币衰竭做空"
                record_operation_log(
                    log_type=f"{trade.strategy}_tp_half",
                    title=f"{trade.symbol} {label}模拟止盈出半",
                    message=(
                        f"#{trade.id} 出半落袋 {net_half:+.2f} U | 现价: {_fmt_price(price)} | "
                        f"止损已上移至保本 {_fmt_price(trade.stop_loss_price)}"
                    ),
                    level="success",
                    symbol=trade.symbol,
                    mode="paper",
                )
                return (
                    f"🎯 【{label}·止盈出半并保本】\n"
                    f"币种: `{_format_neutral_symbol(trade.symbol)}` (#{trade.id})\n"
                    f"出半价: `{_fmt_price(price)}` | 落袋: `{net_half:+.2f} U`\n"
                    f"剩余半仓已设保本止损 `{_fmt_price(trade.stop_loss_price)}`，开启 {cfg['trail_dd_pct']:.1f}% 追踪止盈"
                )

            # 4. Trailing stop on remaining half after TP-half
            if trade.tp_half_done:
                trail_pct = float(cfg["trail_dd_pct"])
                if is_long:
                    dd_pct = ((trade.peak_price - price) / trade.peak_price * 100.0) if trade.peak_price > 0 else 0.0
                else:
                    dd_pct = ((price - trade.peak_price) / trade.peak_price * 100.0) if trade.peak_price > 0 else 0.0
                if dd_pct >= trail_pct:
                    return _close_all("trailing_stop")

            # Normal mark-to-market update
            trade.unrealized_pnl = _calc_unrealized(trade.remaining_qty, price)

            # 5. Profit milestone notifications (+100% / +200% margin ROE) for blowoff_short (Paper TG only)
            milestone_msg: Optional[str] = None
            if trade.strategy == "blowoff_short":
                notional = float(trade.notional_usdt or 100.0)
                lev = max(1, int(trade.leverage or 3))
                margin = notional / lev
                total_pnl = float(trade.realized_pnl or 0.0) + float(trade.unrealized_pnl or 0.0)
                roe_pct = (total_pnl / margin * 100.0) if margin > 0 else 0.0
                cur_lvl = int(trade.profit_notified_level or 0)
                target_lvl = 0
                if roe_pct >= 200.0 and cur_lvl < 200:
                    target_lvl = 200
                elif roe_pct >= 100.0 and cur_lvl < 100:
                    target_lvl = 100
                if target_lvl > 0:
                    trade.profit_notified_level = target_lvl
                    record_operation_log(
                        log_type="blowoff_profit_milestone",
                        title=f"{trade.symbol} 衰竭做空盈利突破 +{target_lvl}%",
                        message=(
                            f"#{trade.id} (模拟盘) 保证金收益率 +{roe_pct:.1f}% | 总净盈亏 {total_pnl:+.2f} U | "
                            f"入场 {_fmt_price(trade.entry_price)} → 现价 {_fmt_price(price)}"
                        ),
                        level="success",
                        symbol=trade.symbol,
                        mode="paper",
                    )
                    milestone_msg = (
                        f"🚀 【妖币衰竭做空·模拟盘盈利突破 +{target_lvl}%】\n"
                        f"币种: `{_format_neutral_symbol(trade.symbol)}` (#{trade.id})\n"
                        f"入场: `{_fmt_price(trade.entry_price)}` → 现价: `{_fmt_price(price)}`\n"
                        f"总净盈亏: `+{total_pnl:.2f} U`（{lev}x 保证金收益率 `+{roe_pct:.1f}%`）"
                    )

            session.commit()
            return milestone_msg
        except Exception as exc:
            session.rollback()
            logger.debug(f"PaperAlphaEngine step trade #{trade_id} error: {exc}")
            return None
        finally:
            session.close()

    # ------------------------------------------------------------------
    # Sub-Account LIVE Blow-Off Short Monitor / Reconcile / Partial Close
    # ------------------------------------------------------------------

    def _execute_live_close_and_persist(
        self,
        trade_id: int,
        sub_exec: Executor,
        price: float,
        reason: str,
        *,
        is_passive_reconcile: bool = False,
    ) -> Tuple[Optional[dict], Optional[str]]:
        session = SessionLocal()
        try:
            t = session.query(PaperAlphaTrade).filter(PaperAlphaTrade.id == trade_id).first()
            if t is None or t.status == "closed":
                return None, None
            req = {
                "symbol": t.symbol,
                "direction": "short",
                "entry_price": float(t.entry_price),
                "stop_loss": float(t.stop_loss_price),
                "quantity": float(t.remaining_qty),
                "is_paper": False,
                "sl_order_id": t.sl_order_id,
                "open_time": _ensure_utc(t.tp_half_time) if t.tp_half_done else _ensure_utc(t.open_time),
                "strict_close_since": bool(t.tp_half_done),
                "entry_fee": 0.0,
                "skip_entry_fee_recovery": True,
            }
            sym = t.symbol
        finally:
            session.close()

        if is_passive_reconcile:
            pos_chk = sub_exec.get_position(sym, direction="short")
            # P1-1: Fail-closed when get_position returns None (transient API failure) so we never cancel SL or close an open position
            if pos_chk is None or float(pos_chk.get("size") or 0.0) > 0:
                return None, None
            sub_exec._cancel_all_open_sl_orders(sym, direction="short")
            close_res = sub_exec.close_position(req, exit_price=price, reason=reason)
        else:
            close_res = sub_exec.close_position(req, exit_price=price, reason=reason)

        session2 = SessionLocal()
        try:
            t = session2.query(PaperAlphaTrade).filter(PaperAlphaTrade.id == trade_id).first()
            if t is None or t.status == "closed":
                return None, None
            now_utc = datetime.now(timezone.utc)
            exit_p = float(close_res.get("exit_price") or price) if isinstance(close_res, dict) else price
            rem = float(t.remaining_qty or 0.0)
            gross = (float(t.entry_price) - exit_p) * rem
            close_fee = (
                float(close_res["fee"])
                if isinstance(close_res, dict) and close_res.get("fee") is not None
                else (rem * exit_p * TAKER_FEE_RATE)
            )
            final_reason = (
                str(close_res.get("close_reason") or "").strip()
                if isinstance(close_res, dict) and close_res.get("close_reason")
                else reason
            )
            t.fee_paid = float(t.fee_paid or 0.0) + close_fee
            t.realized_pnl = float(t.realized_pnl or 0.0) + gross - close_fee
            t.unrealized_pnl = 0.0
            t.remaining_qty = 0.0
            t.last_price = exit_p
            t.exit_price = exit_p
            t.close_reason = final_reason
            t.status = "closed"
            t.close_time = now_utc
            t.sl_order_id = None
            session2.commit()
            session2.refresh(t)
            ser = self.serialize_trade(t)
            pnl = float(t.realized_pnl or 0.0)
            record_operation_log(
                log_type="blowoff_short_live_close",
                title=f"{t.symbol} 妖币衰竭实盘平仓",
                message=(
                    f"#{t.id} {final_reason} | 入场: {_fmt_price(t.entry_price)} | "
                    f"出场: {_fmt_price(exit_p)} | 净盈亏: {pnl:+.2f} U"
                ),
                level="success" if pnl >= 0 else "warning",
                symbol=t.symbol,
                mode="live",
            )
            msg = (
                f"{'✅' if pnl >= 0 else '🛑'} 【妖币衰竭做空·实盘平仓】\n"
                f"币种: `{_format_neutral_symbol(t.symbol)}` (#{t.id})\n"
                f"原因: `{final_reason}` | 入场: `{_fmt_price(t.entry_price)}` → 出场: `{_fmt_price(exit_p)}`\n"
                f"总净盈亏: `{pnl:+.2f} U` (含费率 `{float(t.funding_paid or 0.0):+.2f} U`)"
            )
            return ser, msg
        except Exception as exc:
            session2.rollback()
            logger.error(f"[BLOWOFF_LIVE] Persist live close failed for #{trade_id}: {exc}")
            return None, None
        finally:
            session2.close()

    def _step_live_blowoff_sync(
        self,
        trade_id: int,
        price: float,
        cfg: dict,
        sub_exec: Executor,
        funding_events: List[Tuple[float, float]],
        is_exchange_closed: bool,
        check_sl_health: bool,
    ) -> Tuple[Optional[str], bool]:
        session = SessionLocal()
        try:
            t = session.query(PaperAlphaTrade).filter(PaperAlphaTrade.id == trade_id).first()
            if t is None or t.status == "closed":
                return None, False

            now_utc = datetime.now(timezone.utc)
            t.last_price = price
            if price < t.peak_price:
                t.peak_price = price
                t.peak_time = now_utc

            if funding_events:
                max_ft = float(t.last_funding_ts or 0.0)
                for ft, fr in sorted(funding_events, key=lambda x: x[0]):
                    if ft <= max_ft:
                        continue
                    paid = -(float(t.remaining_qty) * price * fr)
                    t.funding_paid = float(t.funding_paid or 0.0) + paid
                    t.realized_pnl = float(t.realized_pnl or 0.0) - paid
                    max_ft = ft
                t.last_funding_ts = max_ft

            t.unrealized_pnl = (float(t.entry_price) - price) * float(t.remaining_qty)

            action = None
            close_reason = None
            if is_exchange_closed:
                action = "passive_close"
                close_reason = "breakeven_stop" if (t.tp_half_done or t.breakeven_armed) else "stop_loss"
            elif price >= t.stop_loss_price:
                action = "close"
                close_reason = "breakeven_stop" if t.breakeven_armed else "stop_loss"
            elif (not t.tp_half_done) and price <= t.tp_half_price:
                action = "tp_half"
            elif t.tp_half_done:
                dd_pct = ((price - t.peak_price) / t.peak_price * 100.0) if t.peak_price > 0 else 0.0
                if dd_pct >= float(cfg["trail_dd_pct"]):
                    action = "close"
                    close_reason = "trailing_stop"

            # Check +100% / +200% ROE milestone on live blowoff_short
            milestone_msg = None
            if action is None:
                notional = float(t.notional_usdt or 50.0)
                lev = max(1, int(t.leverage or 2))
                margin = notional / lev
                total_pnl = float(t.realized_pnl or 0.0) + float(t.unrealized_pnl or 0.0)
                roe_pct = (total_pnl / margin * 100.0) if margin > 0 else 0.0
                cur_lvl = int(t.profit_notified_level or 0)
                target_lvl = 200 if (roe_pct >= 200.0 and cur_lvl < 200) else (100 if (roe_pct >= 100.0 and cur_lvl < 100) else 0)
                if target_lvl > 0:
                    t.profit_notified_level = target_lvl
                    milestone_msg = (
                        f"🚀 【妖币衰竭做空·实盘盈利突破 +{target_lvl}%】\n"
                        f"币种: `{_format_neutral_symbol(t.symbol)}` (#{t.id})\n"
                        f"入场: `{_fmt_price(t.entry_price)}` → 现价: `{_fmt_price(price)}`\n"
                        f"总净盈亏: `+{total_pnl:.2f} U`（{lev}x 保证金收益率 `+{roe_pct:.1f}%`）"
                    )

            partial_req = None
            be_sl = float(t.entry_price) * 0.995
            sl_check_info = (t.symbol, float(t.remaining_qty), float(t.stop_loss_price), t.sl_order_id)
            if action == "tp_half":
                partial_req = {
                    "symbol": t.symbol,
                    "direction": "short",
                    "entry_price": float(t.entry_price),
                    "stop_loss": float(t.stop_loss_price),
                    "quantity": float(t.remaining_qty),
                    "is_paper": False,
                    "sl_order_id": t.sl_order_id,
                }
            session.commit()
        except Exception as exc:
            session.rollback()
            logger.debug(f"[BLOWOFF_LIVE] Pre-step failed for #{trade_id}: {exc}")
            return None, False
        finally:
            session.close()

        if action == "passive_close":
            _, msg = self._execute_live_close_and_persist(trade_id, sub_exec, price, close_reason or "stop_loss", is_passive_reconcile=True)
            return msg, bool(msg)

        if action == "close":
            _, msg = self._execute_live_close_and_persist(trade_id, sub_exec, price, close_reason or "trailing_stop", is_passive_reconcile=False)
            return msg, bool(msg)

        if action == "tp_half" and partial_req is not None:
            try:
                part_res = sub_exec.partial_close_position(partial_req, close_ratio=0.5, new_sl=be_sl, fallback_price=price)
            except Exception as exc:
                rearmed_id = getattr(exc, "rearmed_sl_order_id", None)
                if rearmed_id:
                    s_r = SessionLocal()
                    try:
                        tr = s_r.query(PaperAlphaTrade).filter(PaperAlphaTrade.id == trade_id).first()
                        if tr and tr.status != "closed":
                            tr.sl_order_id = str(rearmed_id)
                            s_r.commit()
                    except Exception:
                        s_r.rollback()
                    finally:
                        s_r.close()
                logger.warning(f"[BLOWOFF_LIVE] TP-half failed for #{trade_id}: {exc}")
                return None, False

            if not isinstance(part_res, dict):
                return None, False
            if part_res.get("already_closed_on_exchange"):
                _, msg = self._execute_live_close_and_persist(trade_id, sub_exec, price, "stop_loss", is_passive_reconcile=True)
                return msg, bool(msg)
            # P1-2: Persist breakeven SL when position is unsplittable (1 min lot) to prevent infinite 3s SL-replace loop
            if part_res.get("unsplittable"):
                s_u = SessionLocal()
                try:
                    t = s_u.query(PaperAlphaTrade).filter(PaperAlphaTrade.id == trade_id).first()
                    if not t or t.status != "open":
                        return None, False
                    t.tp_half_done = True
                    t.tp_half_time = datetime.now(timezone.utc) + timedelta(seconds=1)
                    t.breakeven_armed = True
                    t.status = "half_closed"
                    t.stop_loss_price = float(part_res.get("stop_loss") or be_sl)
                    sl_ok = bool(part_res.get("sl_updated", True))
                    new_sl_id = part_res.get("sl_order_id")
                    t.sl_order_id = str(new_sl_id) if (sl_ok and new_sl_id) else None
                    if sl_ok:
                        self._sl_repair_failures.pop(trade_id, None)
                    else:
                        self._sl_repair_failures[trade_id] = self._sl_repair_failures.get(trade_id, 0) + 1
                    s_u.commit()
                    return (
                        f"🛡️ 【妖币衰竭做空·实盘保本追踪（最小步长不可拆）】\n"
                        f"币种: `{_format_neutral_symbol(t.symbol)}` (#{t.id}) | 止损已移至保本 `{_fmt_price(t.stop_loss_price)}`"
                    ), False
                except Exception:
                    s_u.rollback()
                    return None, False
                finally:
                    s_u.close()

            s2 = SessionLocal()
            try:
                t = s2.query(PaperAlphaTrade).filter(PaperAlphaTrade.id == trade_id).first()
                if not t or t.status != "open":
                    return None, False
                now_utc = datetime.now(timezone.utc)
                fill_p = float(part_res.get("fill_price") or price)
                closed_q = float(part_res["closed_qty"]) if part_res.get("closed_qty") is not None else (t.remaining_qty * 0.5)
                rem_q = float(part_res["remaining_qty"]) if part_res.get("remaining_qty") is not None else max(0.0, t.remaining_qty - closed_q)
                close_fee = float(part_res["fee"]) if part_res.get("fee") is not None else (closed_q * fill_p * TAKER_FEE_RATE)
                half_net = (float(t.entry_price) - fill_p) * closed_q - close_fee
                t.last_price = fill_p
                t.fee_paid = float(t.fee_paid or 0.0) + close_fee
                t.tp_half_done = True
                t.tp_half_time = now_utc + timedelta(seconds=1)
                t.tp_half_pnl = half_net
                t.realized_pnl = float(t.realized_pnl or 0.0) + half_net
                t.remaining_qty = max(0.0, rem_q)
                t.breakeven_armed = True
                if rem_q <= 0.0:
                    t.unrealized_pnl = 0.0
                    t.exit_price = fill_p
                    t.status = "closed"
                    t.close_reason = "tp_half_sl_fail_close"
                    t.close_time = now_utc
                    t.sl_order_id = None
                    s2.commit()
                    return f"⚠️ 【妖币衰竭做空·实盘出半保本失败已紧急全平】\n币种: `{_format_neutral_symbol(t.symbol)}` (#{t.id}) | 净盈亏: `{t.realized_pnl:+.2f} U`", True
                t.unrealized_pnl = (float(t.entry_price) - fill_p) * rem_q
                t.status = "half_closed"
                t.stop_loss_price = float(part_res.get("stop_loss") or be_sl)
                sl_ok = bool(part_res.get("sl_updated", True))
                new_sl_id = part_res.get("sl_order_id")
                t.sl_order_id = str(new_sl_id) if (sl_ok and new_sl_id) else None
                if sl_ok:
                    self._sl_repair_failures.pop(trade_id, None)
                else:
                    self._sl_repair_failures[trade_id] = self._sl_repair_failures.get(trade_id, 0) + 1
                s2.commit()
                return (
                    f"🎯 【妖币衰竭做空·实盘止盈出半并保本】\n"
                    f"币种: `{_format_neutral_symbol(t.symbol)}` (#{t.id}) | 成交: `{_fmt_price(fill_p)}` | 落袋: `{half_net:+.2f} U`\n"
                    f"剩余半仓止损已移至 `{_fmt_price(t.stop_loss_price)}`"
                ), False
            except Exception as exc:
                s2.rollback()
                logger.error(f"[BLOWOFF_LIVE] Persist TP-half failed for #{trade_id}: {exc}")
                return None, False
            finally:
                s2.close()

        # Periodic SL health check & 3-strike emergency close fallback
        if check_sl_health:
            sym_c, rem_c, sl_c, sl_oid_c = sl_check_info
            if rem_c > 0 and sl_c > 0:
                rep = sub_exec.verify_or_repair_sl_order(sym_c, "short", rem_c, sl_c, sl_oid_c)
                if rep.get("healthy"):
                    self._sl_repair_failures.pop(trade_id, None)
                    if rep.get("repaired"):
                        s_u = SessionLocal()
                        try:
                            tr = s_u.query(PaperAlphaTrade).filter(PaperAlphaTrade.id == trade_id).first()
                            if tr and tr.status != "closed":
                                tr.sl_order_id = rep.get("sl_order_id")
                                tr.stop_loss_price = float(rep.get("stop_loss") or tr.stop_loss_price)
                                s_u.commit()
                        except Exception:
                            s_u.rollback()
                        finally:
                            s_u.close()
                else:
                    fails = self._sl_repair_failures.get(trade_id, 0) + 1
                    self._sl_repair_failures[trade_id] = fails
                    if fails >= _MAX_SL_REPAIR_FAILURES:
                        self._sl_repair_failures.pop(trade_id, None)
                        _, msg = self._execute_live_close_and_persist(trade_id, sub_exec, price, "sl_repair_failed_close", is_passive_reconcile=False)
                        return msg, bool(msg)

        return milestone_msg, False

    # ------------------------------------------------------------------
    # Manual Close / Clear / Snapshots / Serialization
    # ------------------------------------------------------------------

    async def close_trade_manually(self, trade_id: int) -> Optional[dict]:
        session = SessionLocal()
        try:
            trade = session.query(PaperAlphaTrade).filter(PaperAlphaTrade.id == trade_id).first()
            if trade is None or trade.status == "closed":
                return None
            sym = trade.symbol
            strat = trade.strategy
            mode = trade.mode or "paper"
            fallback_price = float(trade.last_price or trade.entry_price or 0.0)
        finally:
            session.close()

        cfg = self._read_settings(strat, mode=mode)
        price = await self._fetch_live_price(sym, cfg["proxy"])
        lock = self._trade_locks.setdefault(trade_id, asyncio.Lock())
        async with lock:
            if mode == "live":
                sub_exec = self._get_sub_executor(cfg)
                if sub_exec is None:
                    raise RuntimeError("子账户 API Key 未配置，无法执行实盘平仓")
                closed, msg = await asyncio.to_thread(
                    self._execute_live_close_and_persist,
                    trade_id,
                    sub_exec,
                    float(price or fallback_price),
                    "manual",
                    is_passive_reconcile=False,
                )
                if msg:
                    await self._send_notice(cfg, msg, wx_title=f"衰竭做空手动平仓: {_format_neutral_symbol(sym)}")
            else:
                closed = await asyncio.to_thread(self._manual_close_sync, trade_id, price)
        if closed:
            self._trade_locks.pop(trade_id, None)
            self._last_funding_check.pop(trade_id, None)
            self._sl_repair_failures.pop(trade_id, None)
            await self.broadcast_snapshot(strat, mode=mode)
        return closed

    def _manual_close_sync(self, trade_id: int, live_price: Optional[float]) -> Optional[dict]:
        session = SessionLocal()
        try:
            trade = session.query(PaperAlphaTrade).filter(PaperAlphaTrade.id == trade_id).first()
            if trade is None or trade.status == "closed":
                return None
            price = live_price if (live_price and live_price > 0) else float(trade.last_price or trade.entry_price)
            is_long = trade.direction == "long"
            rem = float(trade.remaining_qty or 0.0)
            gross = ((price - trade.entry_price) * rem) if is_long else ((trade.entry_price - price) * rem)
            close_fee = rem * price * TAKER_FEE_RATE
            trade.fee_paid = float(trade.fee_paid or 0.0) + close_fee
            trade.realized_pnl = float(trade.realized_pnl or 0.0) + gross - close_fee
            trade.unrealized_pnl = 0.0
            trade.remaining_qty = 0.0
            trade.last_price = price
            trade.exit_price = price
            trade.close_reason = "manual"
            trade.status = "closed"
            trade.close_time = datetime.now(timezone.utc)
            session.commit()
            session.refresh(trade)
            return self.serialize_trade(trade)
        except Exception:
            session.rollback()
            return None
        finally:
            session.close()

    @staticmethod
    def serialize_trade(r: PaperAlphaTrade) -> dict:
        open_dt = _ensure_utc(r.open_time)
        close_dt = _ensure_utc(r.close_time)
        tp_dt = _ensure_utc(r.tp_half_time)
        peak_dt = _ensure_utc(r.peak_time)
        total_pnl = float(r.realized_pnl or 0.0) + (
            float(r.unrealized_pnl or 0.0) if r.status != "closed" else 0.0
        )
        notional = float(r.notional_usdt or 100.0)
        return {
            "id": r.id,
            "strategy": r.strategy,
            "mode": r.mode or "paper",
            "symbol": r.symbol,
            "direction": r.direction,
            "status": r.status,
            "notional_usdt": notional,
            "leverage": int(r.leverage or 3),
            "entry_price": float(r.entry_price or 0.0),
            "initial_qty": float(r.initial_qty or 0.0),
            "remaining_qty": float(r.remaining_qty or 0.0),
            "stop_loss_price": float(r.stop_loss_price or 0.0),
            "tp_half_price": float(r.tp_half_price or 0.0),
            "tp_half_done": bool(r.tp_half_done),
            "tp_half_time": tp_dt.isoformat() if tp_dt else None,
            "tp_half_pnl": round(float(r.tp_half_pnl or 0.0), 4),
            "peak_price": float(r.peak_price or 0.0),
            "peak_time": peak_dt.isoformat() if peak_dt else None,
            "breakeven_armed": bool(r.breakeven_armed),
            "last_price": float(r.last_price or 0.0),
            "exit_price": float(r.exit_price) if r.exit_price is not None else None,
            "close_reason": r.close_reason,
            "funding_paid": round(float(r.funding_paid or 0.0), 4),
            "fee_paid": round(float(r.fee_paid or 0.0), 4),
            "realized_pnl": round(float(r.realized_pnl or 0.0), 4),
            "unrealized_pnl": round(float(r.unrealized_pnl or 0.0), 4),
            "total_pnl": round(total_pnl, 4),
            "pnl_pct": round((total_pnl / notional * 100.0) if notional > 0 else 0.0, 2),
            "entry_funding_pct": r.entry_funding_pct,
            "entry_basis_pct": r.entry_basis_pct,
            "entry_oi_usdt": r.entry_oi_usdt,
            "entry_change_24h_pct": r.entry_change_24h_pct,
            "entry_note": r.entry_note or "",
            "open_time": open_dt.isoformat() if open_dt else None,
            "close_time": close_dt.isoformat() if close_dt else None,
        }

    def build_snapshot_sync(self, strategy: str, status: str = "all", limit: int = 500, mode: str = "paper") -> dict:
        norm_mode = "live" if (strategy == "blowoff_short" and str(mode).strip().lower() == "live") else "paper"
        cfg = self._read_settings(strategy, mode=norm_mode)
        session = SessionLocal()
        try:
            all_rows = (
                session.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == strategy,
                    PaperAlphaTrade.mode == norm_mode,
                    PaperAlphaTrade.archive_id.is_(None),
                )
                .order_by(PaperAlphaTrade.id.desc())
                .all()
            )
            active_rows = [r for r in all_rows if r.status in ("open", "half_closed")]
            closed_rows = [r for r in all_rows if r.status == "closed"]
            win_closed = [r for r in closed_rows if float(r.realized_pnl or 0.0) > 0]

            total_realized = sum(float(r.realized_pnl or 0.0) for r in all_rows)
            closed_realized = sum(float(r.realized_pnl or 0.0) for r in closed_rows)
            total_unrealized = sum(float(r.unrealized_pnl or 0.0) for r in active_rows)
            total_funding = sum(float(r.funding_paid or 0.0) for r in all_rows)
            win_rate = round(len(win_closed) / len(closed_rows) * 100.0, 1) if closed_rows else 0.0

            if status == "active":
                chosen = active_rows[:limit]
            elif status == "closed":
                chosen = closed_rows[:limit]
            else:
                chosen = all_rows[:limit]

            live_ready = True
            hedge_mode: Optional[bool] = None
            if norm_mode == "live":
                sub_k = (cfg.get("sub_binance_key") or "").strip()
                sub_s = (cfg.get("sub_binance_secret") or "").strip()
                main_k = (cfg.get("main_binance_key") or "").strip()
                live_ready = bool(sub_k and sub_s and (not main_k or sub_k != main_k))
                if self._sub_executor is not None:
                    hedge_mode = self._sub_executor._hedge_mode

            return {
                "strategy": strategy,
                "mode": norm_mode,
                "enabled": bool(cfg["enabled"]),
                "live_ready": live_ready,
                "hedge_mode": hedge_mode,
                "max_concurrent": int(cfg["max_concurrent"]),
                "notional_usdt": float(cfg["notional_usdt"]),
                "leverage": int(cfg["leverage"]),
                "sl_pct": float(cfg["sl_pct"]),
                "tp_half_pct": float(cfg["tp_half_pct"]),
                "trail_dd_pct": float(cfg["trail_dd_pct"]),
                "active_count": len(active_rows),
                "closed_count": len(closed_rows),
                "win_count": len(win_closed),
                "win_rate": win_rate,
                "realized_pnl": round(total_realized, 2),
                "closed_realized_pnl": round(closed_realized, 2),
                "unrealized_pnl": round(total_unrealized, 2),
                "total_pnl": round(total_realized + total_unrealized, 2),
                "total_funding_paid": round(total_funding, 2),
                "last_scan_ts": self._last_scan_ts.get(strategy, 0.0),
                "items": [self.serialize_trade(r) for r in chosen],
            }
        finally:
            session.close()

    async def broadcast_snapshot(self, strategy: str, mode: str = "paper") -> None:
        if self._ws_callback is None:
            return
        norm_mode = "live" if (strategy == "blowoff_short" and mode == "live") else "paper"
        try:
            snap = await asyncio.to_thread(self.build_snapshot_sync, strategy, "all", 500, norm_mode)
            self._ws_callback({
                "type": "paper_alpha_update",
                "mode": norm_mode,
                "strategy": strategy,
                "data": snap,
            })
        except Exception as exc:
            logger.debug(f"PaperAlphaEngine broadcast failed: {exc}")

    async def _send_notice(self, cfg: dict, text: str, wx_title: str = "") -> None:
        tok = (cfg.get("tg_token") or "").strip()
        cid = (cfg.get("tg_chat_id") or "").strip()
        pp = (cfg.get("pushplus_token") or "").strip() if cfg.get("mode") == "live" else ""
        if not ((tok and cid) or pp):
            return
        try:
            notifier = TelegramNotifier(
                token=tok,
                chat_id=cid,
                proxy=cfg.get("proxy"),
                pushplus_token=pp,
            )
            await notifier.send(text, wechat_title=wx_title or None)
        except Exception as exc:
            logger.debug(f"PaperAlphaEngine notify failed: {exc}")

    async def _notify_paper_tg(self, cfg: dict, text: str) -> None:
        await self._send_notice(cfg, text)

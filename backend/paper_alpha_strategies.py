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

import httpx
from sqlalchemy import and_, or_

from config import ConfigManager, extract_env_settings
from data_feed import _normalize_httpx_proxy
from database import (
    PaperAlphaSignal,
    PaperAlphaTrade,
    SessionLocal,
    record_operation_log,
)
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
    # Settings helpers (strictly Paper-scoped)
    # ------------------------------------------------------------------

    def _read_settings(self, strategy: str) -> dict:
        raw_all = self.config.get_all_cached()
        scoped = extract_env_settings(raw_all, "paper")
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
            "proxy": proxy,
            "tg_token": (scoped.get("telegram_token") or "").strip(),
            "tg_chat_id": (scoped.get("telegram_chat_id") or "").strip(),
        }

        if strategy == "short_squeeze":
            return {
                **common,
                "enabled": _b("squeeze_paper_enabled", True),
                "notional_usdt": max(10.0, _f("squeeze_paper_notional_usdt", 100.0)),
                "leverage": max(1, min(20, _i("squeeze_paper_leverage", 3))),
                "sl_pct": max(1.0, min(50.0, _f("squeeze_paper_sl_pct", 12.0))),
                "tp_half_pct": max(3.0, min(200.0, _f("squeeze_paper_tp_half_pct", 15.0))),
                "trail_dd_pct": max(1.0, min(40.0, _f("squeeze_paper_trail_dd_pct", 6.0))),
                "max_concurrent": max(1, min(30, _i("squeeze_paper_max_concurrent", 5))),
                "min_neg_funding_pct": _f("squeeze_paper_min_neg_funding_pct", -0.25),
                "max_neg_funding_pct": _f("squeeze_paper_max_neg_funding_pct", -0.80),
                "min_vol_usdt": max(0.0, _f("squeeze_paper_min_vol_usdt", 10_000_000.0)),
                "min_settle_mins": max(0.0, _f("squeeze_paper_min_settle_mins", 15.0)),
            }

        return {
            **common,
            "enabled": _b("blowoff_paper_enabled", True),
            "notional_usdt": max(10.0, _f("blowoff_paper_notional_usdt", 100.0)),
            "leverage": max(1, min(20, _i("blowoff_paper_leverage", 3))),
            "sl_pct": max(1.0, min(50.0, _f("blowoff_paper_sl_pct", 12.0))),
            "tp_half_pct": max(3.0, min(200.0, _f("blowoff_paper_tp_half_pct", 15.0))),
            "trail_dd_pct": max(1.0, min(40.0, _f("blowoff_paper_trail_dd_pct", 6.0))),
            "max_concurrent": max(1, min(30, _i("blowoff_paper_max_concurrent", 5))),
            "min_24h_gain_pct": max(5.0, _f("blowoff_paper_min_24h_gain_pct", 35.0)),
            "min_pullback_pct": max(1.0, _f("blowoff_paper_min_pullback_pct", 5.0)),
            "max_pullback_pct": max(2.0, _f("blowoff_paper_max_pullback_pct", 22.0)),
            "funding_guard_pct": _f("blowoff_paper_funding_guard_pct", -0.30),
            "min_vol_usdt": max(0.0, _f("blowoff_paper_min_vol_usdt", 20_000_000.0)),
        }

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
            await self.broadcast_snapshot("blowoff_short")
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
        cfg = self._read_settings("blowoff_short")
        proxy = cfg["proxy"]
        min_gain = float(cfg["min_24h_gain_pct"])
        min_pb = float(cfg["min_pullback_pct"])
        max_pb = float(cfg["max_pullback_pct"])
        funding_guard = float(cfg["funding_guard_pct"])  # e.g. -0.30; refuse short if funding < -0.30%
        min_vol = float(cfg["min_vol_usdt"])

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

            if not cfg["enabled"]:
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
                    reason="满足衰竭做空条件（模拟自动开仓开关未开启）",
                )
                continue

            # Hard SL strictly above recent parabolic peak (+2.5%), capped by max sl_pct
            peak_sl = peak_val * 1.025
            cap_sl = price * (1.0 + cfg["sl_pct"] / 100.0)
            hard_sl = min(peak_sl, cap_sl)
            if hard_sl <= price * 1.015:
                hard_sl = price * (1.0 + min(cfg["sl_pct"], 8.0) / 100.0)

            opened, skip_reason = await self._try_open_trade(
                strategy="blowoff_short",
                direction="short",
                symbol=sym,
                entry_price=price,
                cfg=cfg,
                custom_sl_price=hard_sl,
                entry_funding_pct=fr_pct,
                entry_basis_pct=basis_pct,
                entry_oi_usdt=oi_usdt,
                entry_change_24h_pct=chg_24h,
                entry_note=note,
            )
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
            # 1. Per-strategy symbol mutex
            existing = (
                session.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == strategy,
                    PaperAlphaTrade.symbol == symbol,
                    PaperAlphaTrade.status.in_(["open", "half_closed"]),
                )
                .first()
            )
            if existing is not None:
                return False, None, f"{symbol} 当前已有该策略持仓(#{existing.id})"

            # 2. Max concurrent cap
            active_cnt = (
                session.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == strategy,
                    PaperAlphaTrade.status.in_(["open", "half_closed"]),
                )
                .count()
            )
            if active_cnt >= cfg["max_concurrent"]:
                return False, None, f"已达最大并发持仓上限 ({active_cnt}/{cfg['max_concurrent']})"

            # 3. 2h SL cooldown per symbol
            cd_cutoff = datetime.now(timezone.utc) - timedelta(hours=_SL_COOLDOWN_HOURS)
            recent_sl = (
                session.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == strategy,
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
    # Active Position Monitor Loop (every 3s)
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
        active_list = await asyncio.to_thread(self._load_active_trades_brief)
        if not active_list:
            return

        cfg_map = {s: self._read_settings(s) for s in VALID_STRATEGIES}
        proxy = cfg_map["short_squeeze"]["proxy"]

        # Fetch prices in parallel (fast path uses anomaly_monitor WS ticks)
        symbols = sorted({row["symbol"] for row in active_list})
        prices_list = await asyncio.gather(*(self._fetch_live_price(sym, proxy) for sym in symbols))
        price_map = {sym: p for sym, p in zip(symbols, prices_list) if p is not None and p > 0}
        if not price_map:
            return

        touched_strategies = set()
        now_m = time.monotonic()

        for brief in active_list:
            tid = brief["id"]
            strat = brief["strategy"]
            sym = brief["symbol"]
            price = price_map.get(sym)
            if not price:
                continue
            touched_strategies.add(strat)
            cfg = cfg_map[strat]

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
                event_msg = await asyncio.to_thread(
                    self._step_trade_sync, tid, price, cfg, funding_events, mins_to_settle
                )
            if event_msg:
                if "模拟平仓" in event_msg:
                    self._trade_locks.pop(tid, None)
                    self._last_funding_check.pop(tid, None)
                await self._notify_paper_tg(cfg, event_msg)

        for strat in touched_strategies:
            await self.broadcast_snapshot(strat)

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
                    "symbol": r.symbol,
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
        finally:
            session.close()

        cfg = self._read_settings(strat)
        price = await self._fetch_live_price(sym, cfg["proxy"])
        lock = self._trade_locks.setdefault(trade_id, asyncio.Lock())
        async with lock:
            closed = await asyncio.to_thread(self._manual_close_sync, trade_id, price)
        if closed:
            self._trade_locks.pop(trade_id, None)
            self._last_funding_check.pop(trade_id, None)
            await self.broadcast_snapshot(strat)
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

    def build_snapshot_sync(self, strategy: str, status: str = "all", limit: int = 500) -> dict:
        cfg = self._read_settings(strategy)
        session = SessionLocal()
        try:
            all_rows = (
                session.query(PaperAlphaTrade)
                .filter(PaperAlphaTrade.strategy == strategy, PaperAlphaTrade.archive_id.is_(None))
                .order_by(PaperAlphaTrade.id.desc())
                .all()
            )
            active_rows = [r for r in all_rows if r.status in ("open", "half_closed")]
            closed_rows = [r for r in all_rows if r.status == "closed"]
            win_closed = [r for r in closed_rows if float(r.realized_pnl or 0.0) > 0]

            total_realized = sum(float(r.realized_pnl or 0.0) for r in all_rows)
            total_unrealized = sum(float(r.unrealized_pnl or 0.0) for r in active_rows)
            total_funding = sum(float(r.funding_paid or 0.0) for r in all_rows)
            win_rate = round(len(win_closed) / len(closed_rows) * 100.0, 1) if closed_rows else 0.0

            if status == "active":
                chosen = active_rows[:limit]
            elif status == "closed":
                chosen = closed_rows[:limit]
            else:
                chosen = all_rows[:limit]

            return {
                "strategy": strategy,
                "mode": "paper",
                "enabled": bool(cfg["enabled"]),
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
                "unrealized_pnl": round(total_unrealized, 2),
                "total_pnl": round(total_realized + total_unrealized, 2),
                "total_funding_paid": round(total_funding, 2),
                "last_scan_ts": self._last_scan_ts.get(strategy, 0.0),
                "items": [self.serialize_trade(r) for r in chosen],
            }
        finally:
            session.close()

    async def broadcast_snapshot(self, strategy: str) -> None:
        if self._ws_callback is None:
            return
        try:
            snap = await asyncio.to_thread(self.build_snapshot_sync, strategy, "all", 500)
            self._ws_callback({
                "type": "paper_alpha_update",
                "mode": "paper",
                "strategy": strategy,
                "data": snap,
            })
        except Exception as exc:
            logger.debug(f"PaperAlphaEngine broadcast failed: {exc}")

    async def _notify_paper_tg(self, cfg: dict, text: str) -> None:
        tok = (cfg.get("tg_token") or "").strip()
        cid = (cfg.get("tg_chat_id") or "").strip()
        if not (tok and cid):
            return
        try:
            notifier = TelegramNotifier(
                token=tok,
                chat_id=cid,
                proxy=cfg.get("proxy"),
                pushplus_token="",  # Paper mode never sends to live WeChat PushPlus
            )
            await notifier.send(text)
        except Exception as exc:
            logger.debug(f"PaperAlphaEngine TG notify failed: {exc}")

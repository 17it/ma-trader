"""
MA Trader - All-Market Futures Volatility / Anomaly Monitor
Subscribes to Binance Futures !miniTicker@arr (1 connection for all USDT-M symbols),
maintains lightweight in-memory sliding windows (sampled every few seconds),
and sends Telegram alerts when a liquid symbol's short-term amplitude exceeds threshold.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import deque
from typing import Any, Deque, Dict, List, Optional, Tuple

import httpx
import websockets

from binance_ws import _WS_SUPPORTS_PROXY, _normalize_ws_proxy
from config import ConfigManager
from data_feed import _normalize_httpx_proxy
from database import load_recent_market_anomalies, record_market_anomaly_log
from notifier import TelegramNotifier, _format_neutral_symbol

logger = logging.getLogger(__name__)

FUTURES_MINI_TICKER_ALL_URL = "wss://fstream.binance.com/ws/!miniTicker@arr"
FUTURES_REST_24HR_URL = "https://fapi.binance.com/fapi/v1/ticker/24hr"
FUTURES_PREMIUM_URL = "https://fapi.binance.com/fapi/v1/premiumIndex"
FUTURES_OI_URL = "https://fapi.binance.com/fapi/v1/openInterest"
SPOT_TICKER_URL = "https://api.binance.com/api/v3/ticker/price"
_SCAN_INTERVAL_SEC = 5.0
_WS_FRAME_TIMEOUT_SEC = 15.0
_REST_FALLBACK_DURATION_SEC = 180.0
_REST_FALLBACK_SCHEDULE_SEC = (180.0, 600.0, 1800.0, 3600.0)
# REST /ticker/24hr (all symbols) costs weight 40; poll sparingly to protect the shared IP quota used by live trading.
_REST_POLL_INTERVAL_SEC = 20.0
_REST_RATE_LIMIT_BACKOFF_SEC = 120.0


def _format_usdt_compact(amount: float) -> str:
    if amount >= 1e8:
        return f"{amount / 1e8:.2f}亿 USDT"
    if amount >= 1e4:
        return f"{amount / 1e4:.0f}万 USDT"
    return f"{amount:,.0f} USDT"


def _format_price(price: float) -> str:
    if price >= 100:
        return f"{price:.2f}"
    if price >= 1:
        return f"{price:.4f}"
    return f"{price:.6f}".rstrip("0").rstrip(".") or "0"


def _build_anomaly_suggestion(item: dict, ctx: Optional[dict] = None) -> dict:
    """
    Generate a rule-based directional & risk-control suggestion from 5m price action
    plus live Futures/Spot basis, funding rate, and open interest microstructure.
    """
    ctx = ctx or {}
    direction = item.get("direction", "up")
    price = float(item.get("price") or 0.0)
    win_low = float(item.get("win_low") or 0.0)
    win_high = float(item.get("win_high") or 0.0)
    span = max(0.0, win_high - win_low)

    spot_price = ctx.get("spot_price")
    index_price = ctx.get("index_price")
    ref_spot = spot_price if (spot_price and spot_price > 0) else index_price
    basis_pct = ((price - ref_spot) / ref_spot * 100.0) if (ref_spot and ref_spot > 0 and price > 0) else None
    funding_rate = ctx.get("funding_rate")
    funding_pct = (funding_rate * 100.0) if funding_rate is not None else None
    oi_usdt = ctx.get("oi_usdt")

    retrace_from_high = ((win_high - price) / span * 100.0) if span > 0 else 0.0
    bounce_from_low = ((price - win_low) / span * 100.0) if span > 0 else 0.0

    if direction == "up":
        if (basis_pct is not None and basis_pct <= -3.0) or (funding_pct is not None and funding_pct <= -0.15):
            action = "谨慎偏多 / 严禁摸顶做空（防逼空）"
            reason = "合约较现货深度贴水或负费率过高，现货买盘/上币预期领涨，空头极易被向现货指数暴力挤压"
        elif (basis_pct is not None and basis_pct >= 3.0) and (funding_pct is not None and funding_pct >= 0.10):
            action = "警惕追高 / 转弱可轻仓试空"
            reason = "合约高溢价追多拥挤且多头费率偏高，谨防获利盘集中回吐踩踏"
        elif retrace_from_high >= 40.0:
            action = "观望 / 跌破起涨中枢可轻仓短空"
            reason = f"冲高后已回吐 {retrace_from_high:.0f}%，上方抛压较重，不宜盲目追多"
        else:
            action = "顺势轻仓偏多（不追高，等小回踩企稳）"
            reason = "短时买盘动能占优且盘口未见极端过热，等 1m/5m 回踩不破再顺势跟进"
    else:
        if (basis_pct is not None and basis_pct >= 3.0) or (funding_pct is not None and funding_pct >= 0.15):
            action = "谨慎偏空 / 严禁盲目抄底"
            reason = "现货抛压更重且合约仍偏高溢价，多头尚未出清，谨防二次下杀"
        elif bounce_from_low >= 40.0 or (funding_pct is not None and funding_pct <= -0.25):
            action = "不追空 / 企稳可轻仓博反弹"
            reason = (
                f"下探后已反抽 {bounce_from_low:.0f}%，下方承接明显，谨防 V 反扫空"
                if bounce_from_low >= 40.0
                else "空头费率极度拥挤，谨防超跌空头回补反弹"
            )
        else:
            action = "顺势轻仓偏空（等反抽受阻后再跟）"
            reason = "空头动能占优，避免接飞刀，关注反抽均线受阻后的顺势机会"

    return {
        "action": action,
        "reason": reason,
        "basis_pct": round(basis_pct, 2) if basis_pct is not None else None,
        "funding_pct": round(funding_pct, 4) if funding_pct is not None else None,
        "spot_price": spot_price,
        "oi_usdt": oi_usdt,
    }


def _classify_action_bias(head: str) -> str:
    """Classify directional bias of suggestion headline: 'bull' | 'bear' | 'neutral'."""
    if any(k in head for k in ("偏多", "做多", "博反弹")):
        return "bull"
    if any(k in head for k in ("偏空", "做空", "试空", "短空")):
        return "bear"
    return "neutral"


def _format_wx_action_html(action: str) -> str:
    """Highlight directional suggestion in PushPlus HTML: green for bullish/long, red for bearish/short."""
    text = str(action or "")
    head, sep, tail = text.partition("（")
    bias = _classify_action_bias(head)
    color = "#16a34a" if bias == "bull" else ("#dc2626" if bias == "bear" else "#d97706")
    styled_head = f'<strong style="color:{color};">{head}</strong>'
    return f"{styled_head}{sep}{tail}" if sep else styled_head


def _format_tg_action_md(action: str) -> str:
    """Highlight directional suggestion in Telegram Markdown (TG does not support CSS text colors, so use 🟢/🔴 + bold)."""
    text = str(action or "")
    head, sep, tail = text.partition("（")
    bias = _classify_action_bias(head)
    dot = "🟢" if bias == "bull" else ("🔴" if bias == "bear" else "🟡")
    styled_head = f"{dot} *{head}*"
    return f"{styled_head}{sep}{tail}" if sep else styled_head


class MarketAnomalyMonitor:
    """Lightweight all-market amplitude scanner backed by Binance !miniTicker@arr."""

    def __init__(self, config: ConfigManager):
        self.config = config
        self._proxy: Optional[str] = _normalize_ws_proxy(config.get("http_proxy"))
        self._running: bool = False
        self._ws_task: Optional[asyncio.Task] = None
        self._scan_task: Optional[asyncio.Task] = None

        # symbol -> (price, quote_vol_24h, recv_ts)
        self._latest_ticks: Dict[str, Tuple[float, float, float]] = {}
        # symbol -> (interval_low, low_ts, interval_high, high_ts) accumulated between 5s scans
        self._pending_extremes: Dict[str, Tuple[float, float, float, float]] = {}
        # symbol -> deque[(bucket_ts, low, low_ts, high, high_ts, last_price)]
        self._windows: Dict[str, Deque[Tuple[float, float, float, float, float, float]]] = {}
        # symbol -> last alert epoch ts
        self._last_alert_ts: Dict[str, float] = {}
        self._alert_tasks: set[asyncio.Task] = set()
        self._alert_callbacks: List[Any] = []
        self._send_sem = asyncio.Semaphore(4)

        self.recent_alerts: Deque[dict] = deque(maxlen=50)
        self.top_movers: List[dict] = []
        self.ws_connected: bool = False
        self.data_source: str = "disconnected"
        self._last_frame_ts: float = 0.0
        self._rest_fallback_until: float = 0.0
        self._ws_zero_frame_streak: int = 0
        self._rest_backoff_until: float = 0.0
        self._direct_fallback_warned: bool = False

    def _read_settings(self) -> dict:
        raw = self.config.get_all_cached() if self.config else {}

        def _num(key: str, default: float, lo: float, hi: float) -> float:
            try:
                val = float(raw.get(key, default))
                return max(lo, min(hi, val))
            except (TypeError, ValueError):
                return default

        enabled_raw = str(raw.get("anomaly_alert_enabled", "1")).strip().lower()
        enabled = enabled_raw not in {"0", "false", "no", "off"}

        # Prefer live TG credentials; fall back to paper TG credentials if live is blank
        tg_token = (raw.get("telegram_token") or raw.get("paper:telegram_token") or "").strip()
        tg_chat_id = (raw.get("telegram_chat_id") or raw.get("paper:telegram_chat_id") or "").strip()
        pushplus_token = (raw.get("pushplus_token") or "").strip()
        proxy = (raw.get("http_proxy") or "").strip()

        return {
            "enabled": enabled,
            "window_minutes": int(_num("anomaly_window_minutes", 5, 1, 60)),
            "amp_threshold_pct": _num("anomaly_amp_threshold_pct", 8.0, 0.5, 500.0),
            "min_quote_vol_usdt": _num("anomaly_min_quote_vol_usdt", 10_000_000.0, 0.0, 1e11),
            "cooldown_minutes": int(_num("anomaly_cooldown_minutes", 15, 1, 1440)),
            "tg_token": tg_token,
            "tg_chat_id": tg_chat_id,
            "pushplus_token": pushplus_token,
            "proxy": proxy,
        }

    def update_proxy(self, proxy: Optional[str]) -> None:
        new_proxy = _normalize_ws_proxy(proxy)
        if new_proxy != self._proxy:
            self._proxy = new_proxy
            self._rest_fallback_until = 0.0
            self._ws_zero_frame_streak = 0
            if self._running and self._ws_task and not self._ws_task.done():
                self._ws_task.cancel()
                self._ws_task = asyncio.create_task(self._ws_loop(), name="market-anomaly-ws")

    def register_alert_callback(self, callback: Any) -> None:
        """Register an async/sync callback(item, suggestion) invoked on every anomaly alert."""
        if callback not in self._alert_callbacks:
            self._alert_callbacks.append(callback)

    def start(self) -> None:
        if self._running:
            return
        if not self.recent_alerts:
            try:
                for row in load_recent_market_anomalies(limit=self.recent_alerts.maxlen or 50):
                    self.recent_alerts.append(row)
            except Exception as exc:
                logger.debug("Failed to hydrate recent_alerts from DB: %s", exc)
        self._running = True
        self._ws_task = asyncio.create_task(self._ws_loop(), name="market-anomaly-ws")
        self._scan_task = asyncio.create_task(self._scan_loop(), name="market-anomaly-scan")
        logger.info("MarketAnomalyMonitor started (Binance Futures !miniTicker@arr)")

    async def stop(self) -> None:
        self._running = False
        self.ws_connected = False
        for task in (self._ws_task, self._scan_task, *list(self._alert_tasks)):
            if task:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._alert_tasks.clear()
        self._ws_task = None
        self._scan_task = None
        logger.info("MarketAnomalyMonitor stopped")

    def _ingest_mini_tickers(self, payload: Any, now_ts: Optional[float] = None) -> int:
        if not isinstance(payload, list):
            return 0
        ts = now_ts if now_ts is not None else time.time()
        count = 0
        for item in payload:
            if not isinstance(item, dict):
                continue
            sym = item.get("s")
            if not sym or not isinstance(sym, str) or not sym.endswith("USDT"):
                continue
            try:
                price = float(item.get("c", 0))
                qvol = float(item.get("q", 0))
            except (TypeError, ValueError):
                continue
            if price <= 0:
                continue
            self._latest_ticks[sym] = (price, qvol, ts)
            prev_ext = self._pending_extremes.get(sym)
            if prev_ext is None:
                self._pending_extremes[sym] = (price, ts, price, ts)
            else:
                low_v, low_t, high_v, high_t = prev_ext
                if price < low_v:
                    low_v, low_t = price, ts
                if price > high_v:
                    high_v, high_t = price, ts
                self._pending_extremes[sym] = (low_v, low_t, high_v, high_t)
            count += 1
        return count

    async def _poll_futures_rest_once(self, proxy: Optional[str] = None) -> int:
        """Fetch all USDT-M Futures 24hr tickers via REST when WS stream is stalled or geo-blocked."""
        if time.time() < self._rest_backoff_until:
            return 0
        norm_proxy = _normalize_httpx_proxy(proxy or self._proxy)
        candidates = [norm_proxy, None] if norm_proxy else [None]
        for cand in candidates:
            try:
                kwargs: Dict[str, Any] = {"timeout": 8.0}
                if cand:
                    kwargs["proxy"] = cand
                elif norm_proxy and not self._direct_fallback_warned:
                    self._direct_fallback_warned = True
                    logger.warning(
                        "MarketAnomalyMonitor REST fallback: proxy failed, falling back to DIRECT connection (server IP exposed)"
                    )
                async with httpx.AsyncClient(**kwargs) as client:
                    resp = await client.get(FUTURES_REST_24HR_URL)
                if resp.status_code in (418, 429):
                    try:
                        retry_after = float(resp.headers.get("Retry-After", 0))
                    except (TypeError, ValueError):
                        retry_after = 0.0
                    wait = max(retry_after, _REST_RATE_LIMIT_BACKOFF_SEC)
                    self._rest_backoff_until = time.time() + wait
                    logger.warning(
                        "MarketAnomalyMonitor REST fallback rate-limited (HTTP %s); backing off %.0fs",
                        resp.status_code,
                        wait,
                    )
                    self.ws_connected = False
                    self.data_source = "disconnected"
                    return 0
                if resp.status_code != 200:
                    continue
                raw = resp.json()
                if not isinstance(raw, list):
                    continue
                adapted = [
                    {
                        "s": row.get("symbol"),
                        "c": row.get("lastPrice"),
                        "q": row.get("quoteVolume"),
                    }
                    for row in raw
                    if isinstance(row, dict)
                ]
                cnt = self._ingest_mini_tickers(adapted)
                if cnt > 0:
                    self._last_frame_ts = time.time()
                    self.ws_connected = True
                    self.data_source = "rest_futures"
                    return cnt
            except Exception as exc:
                logger.debug("MarketAnomalyMonitor REST fallback error: %s", exc)
        self.ws_connected = False
        self.data_source = "disconnected"
        return 0

    async def _ws_loop(self) -> None:
        backoff = 2.0
        while self._running:
            cfg = self._read_settings()
            if not cfg["enabled"]:
                self.ws_connected = False
                self.data_source = "disconnected"
                await asyncio.sleep(5.0)
                continue

            if time.time() < self._rest_fallback_until:
                await self._poll_futures_rest_once(proxy=cfg.get("proxy"))
                await asyncio.sleep(_REST_POLL_INTERVAL_SEC)
                continue

            ws_kwargs: Dict[str, Any] = {
                "ping_interval": 20,
                "ping_timeout": 10,
                "close_timeout": 5,
                "max_size": 4 * 1024 * 1024,
            }
            if self._proxy and _WS_SUPPORTS_PROXY:
                ws_kwargs["proxy"] = self._proxy

            try:
                async with websockets.connect(FUTURES_MINI_TICKER_ALL_URL, **ws_kwargs) as ws:
                    backoff = 2.0
                    logger.info("MarketAnomalyMonitor connected to !miniTicker@arr")
                    while self._running:
                        raw = await asyncio.wait_for(ws.recv(), timeout=_WS_FRAME_TIMEOUT_SEC)
                        try:
                            data = json.loads(raw)
                        except Exception:
                            continue
                        if isinstance(data, dict) and "data" in data:
                            data = data["data"]
                        if self._ingest_mini_tickers(data) > 0:
                            self._last_frame_ts = time.time()
                            self._ws_zero_frame_streak = 0
                            self.ws_connected = True
                            self.data_source = "ws_futures"
            except asyncio.CancelledError:
                self.ws_connected = False
                self.data_source = "disconnected"
                raise
            except asyncio.TimeoutError:
                self.ws_connected = False
                if not self._running:
                    break
                fallback_sec = _REST_FALLBACK_SCHEDULE_SEC[
                    min(self._ws_zero_frame_streak, len(_REST_FALLBACK_SCHEDULE_SEC) - 1)
                ]
                self._ws_zero_frame_streak += 1
                logger.warning(
                    "MarketAnomalyMonitor WS received 0 frames for %.0fs (streak=%d); switching to Futures REST /fapi/v1/ticker/24hr fallback for %.0fs",
                    _WS_FRAME_TIMEOUT_SEC,
                    self._ws_zero_frame_streak,
                    fallback_sec,
                )
                self._rest_fallback_until = time.time() + fallback_sec
                await self._poll_futures_rest_once(proxy=cfg.get("proxy"))
            except Exception as exc:
                self.ws_connected = False
                self.data_source = "disconnected"
                if not self._running:
                    break
                logger.warning(
                    "MarketAnomalyMonitor WS disconnected: %s. Reconnecting in %.1fs...",
                    exc,
                    backoff,
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, 60.0)

    async def _scan_loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(_SCAN_INTERVAL_SEC)
                if not self._running:
                    break
                await self.scan_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("MarketAnomalyMonitor scan error: %s", exc)

    async def scan_once(self, now_ts: Optional[float] = None) -> List[dict]:
        """Update sliding windows from latest ticks, compute amplitudes, and send TG alerts."""
        cfg = self._read_settings()
        if not cfg["enabled"]:
            self.top_movers = []
            return []

        now = now_ts if now_ts is not None else time.time()
        window_sec = cfg["window_minutes"] * 60
        cooldown_sec = cfg["cooldown_minutes"] * 60
        min_qvol = cfg["min_quote_vol_usdt"]
        amp_threshold = cfg["amp_threshold_pct"]

        movers: List[dict] = []
        triggered: List[dict] = []

        # Append latest fresh tick + intra-interval (low, low_ts, high, high_ts) extremes and prune expired points
        for sym, (price, qvol, tick_ts) in list(self._latest_ticks.items()):
            if (now - tick_ts) > max(60.0, window_sec):
                # Stale symbol (delisted or inactive)
                self._latest_ticks.pop(sym, None)
                self._pending_extremes.pop(sym, None)
                self._windows.pop(sym, None)
                self._last_alert_ts.pop(sym, None)
                continue

            ext = self._pending_extremes.pop(sym, None)
            if ext is not None:
                bar_low, bar_low_ts, bar_high, bar_high_ts = ext
            else:
                bar_low, bar_low_ts, bar_high, bar_high_ts = price, now, price, now

            dq = self._windows.get(sym)
            if dq is None:
                dq = deque()
                self._windows[sym] = dq
            dq.append((now, bar_low, bar_low_ts, bar_high, bar_high_ts, price))

            cutoff = now - window_sec
            while dq and dq[0][0] < cutoff:
                dq.popleft()

            if qvol < min_qvol or not dq:
                continue

            low_item = min(dq, key=lambda x: x[1])
            high_item = max(dq, key=lambda x: x[3])
            win_low, win_low_ts = low_item[1], low_item[2]
            win_high, win_high_ts = high_item[3], high_item[4]
            if win_low <= 0 or (len(dq) < 2 and win_high <= win_low):
                continue
            amp_pct = (win_high - win_low) / win_low * 100.0
            oldest_price = dq[0][5]
            net_change_pct = ((price - oldest_price) / oldest_price * 100.0) if oldest_price > 0 else 0.0

            # A3-B7: Determine dominant impulse direction so pump-and-retrace spikes aren't mislabeled as crashes
            up_exc = max(0.0, win_high - oldest_price)
            down_exc = max(0.0, oldest_price - win_low)
            if up_exc > down_exc * 1.15 or (abs(up_exc - down_exc) <= oldest_price * 0.002 and win_low_ts <= win_high_ts and net_change_pct >= 0):
                impulse_dir = "up"
                trend_label = "📈 急涨" if net_change_pct >= -0.2 else "📈 急涨插针回落"
            else:
                impulse_dir = "down"
                trend_label = "📉 急跌" if net_change_pct <= 0.2 else "📉 急跌插针反抽"

            entry = {
                "symbol": sym,
                "price": price,
                "win_low": win_low,
                "win_high": win_high,
                "amp_pct": round(amp_pct, 2),
                "net_change_pct": round(net_change_pct, 2),
                "direction": impulse_dir,
                "trend_label": trend_label,
                "quote_vol_24h": qvol,
                "ts": now,
            }
            movers.append(entry)

            if amp_pct >= amp_threshold:
                last_sent = self._last_alert_ts.get(sym, 0.0)
                if (now - last_sent) >= cooldown_sec:
                    self._last_alert_ts[sym] = now
                    triggered.append(entry)

        movers.sort(key=lambda x: x["amp_pct"], reverse=True)
        self.top_movers = movers[:15]

        if triggered:
            for item in triggered:
                self.recent_alerts.appendleft(item)
            if self._running:
                t = asyncio.create_task(self._dispatch_alerts(triggered, cfg), name="anomaly-tg-dispatch")
                self._alert_tasks.add(t)
                t.add_done_callback(self._alert_tasks.discard)
            else:
                await self._dispatch_alerts(triggered, cfg)

        return triggered

    async def _fetch_symbol_microstructure(self, symbol: str, price: float, proxy: Optional[str] = None) -> dict:
        """Fetch live Futures premium/funding, Spot price, and Open Interest with fast 3s timeout."""
        norm_proxy = _normalize_httpx_proxy(proxy or self._proxy)
        kwargs: Dict[str, Any] = {"timeout": 3.0}
        if norm_proxy:
            kwargs["proxy"] = norm_proxy

        out: Dict[str, Any] = {}
        try:
            async with httpx.AsyncClient(**kwargs) as client:
                r_prem, r_spot, r_oi = await asyncio.gather(
                    client.get(FUTURES_PREMIUM_URL, params={"symbol": symbol}),
                    client.get(SPOT_TICKER_URL, params={"symbol": symbol}),
                    client.get(FUTURES_OI_URL, params={"symbol": symbol}),
                    return_exceptions=True,
                )
            if not isinstance(r_prem, Exception) and r_prem.status_code == 200:
                pj = r_prem.json()
                if pj.get("indexPrice"):
                    out["index_price"] = float(pj["indexPrice"])
                if pj.get("lastFundingRate") is not None:
                    out["funding_rate"] = float(pj["lastFundingRate"])
            if not isinstance(r_spot, Exception) and r_spot.status_code == 200:
                sj = r_spot.json()
                if sj.get("price"):
                    out["spot_price"] = float(sj["price"])
            if not isinstance(r_oi, Exception) and r_oi.status_code == 200:
                oj = r_oi.json()
                if oj.get("openInterest") and price > 0:
                    out["oi_usdt"] = float(oj["openInterest"]) * price
        except Exception as exc:
            logger.debug("Microstructure fetch skipped for %s: %s", symbol, exc)
        return out

    async def get_ai_market_context(self, symbol: str, price: float) -> dict:
        """
        Return a compact microstructure + all-market anomaly snapshot for AI entry/exit review:
          - funding_pct: Futures funding rate (%)
          - basis_pct: Futures vs Spot/Index basis (%)
          - oi_usdt: Open Interest in USDT
          - anomaly_count_15m / anomaly_up_15m / anomaly_down_15m: recent market-wide anomaly breadth
        Cached for 30s per symbol to avoid redundant HTTP calls across concurrent bots.
        """
        sym = str(symbol or "").replace("/", "").replace(":USDT", "").upper()
        now_ts = time.time()
        cache = self.__dict__.setdefault("_micro_cache", {})
        cached = cache.get(sym)
        if cached and (now_ts - cached[0]) <= 30.0:
            micro = cached[1]
        else:
            micro = await self._fetch_symbol_microstructure(sym, float(price or 0.0))
            if micro:
                cache[sym] = (now_ts, micro)

        funding_pct = None
        if micro.get("funding_rate") is not None:
            funding_pct = round(float(micro["funding_rate"]) * 100.0, 4)

        basis_pct = None
        ref_spot = micro.get("spot_price") or micro.get("index_price")
        if ref_spot and ref_spot > 0 and price and price > 0:
            basis_pct = round((float(price) - float(ref_spot)) / float(ref_spot) * 100.0, 3)

        oi_usdt = round(float(micro["oi_usdt"]), 0) if micro.get("oi_usdt") else None

        cutoff = now_ts - 900.0
        up_cnt = 0
        dn_cnt = 0
        for al in list(self.recent_alerts):
            al_ts = float(al.get("ts") or al.get("timestamp") or 0.0)
            if al_ts >= cutoff:
                d_val = al.get("direction")
                if d_val == "up" or (d_val is None and float(al.get("net_change_pct") or 0.0) >= 0):
                    up_cnt += 1
                else:
                    dn_cnt += 1

        return {
            "funding_pct": funding_pct,
            "basis_pct": basis_pct,
            "oi_usdt": oi_usdt,
            "anomaly_count_15m": up_cnt + dn_cnt,
            "anomaly_up_15m": up_cnt,
            "anomaly_down_15m": dn_cnt,
        }

    async def _dispatch_alerts(self, triggered: List[dict], cfg: dict) -> None:
        """Enrich triggered anomalies with basis/funding suggestion and send TG/WeChat notifications."""
        notifier = TelegramNotifier(
            token=cfg["tg_token"],
            chat_id=cfg["tg_chat_id"],
            proxy=cfg["proxy"] or None,
            pushplus_token=cfg.get("pushplus_token") or None,
        )

        async def _send_one(item: dict) -> None:
            ctx = await self._fetch_symbol_microstructure(item["symbol"], float(item.get("price") or 0.0), cfg.get("proxy"))
            sug = _build_anomaly_suggestion(item, ctx)
            item["suggestion"] = sug

            is_up = item.get("direction") == "up" if item.get("direction") else (item["net_change_pct"] >= 0)
            trend = "🟢 *急涨*" if is_up else "🔴 *急跌*"
            sign = "+" if item["net_change_pct"] >= 0 else ""
            tg_action_md = _format_tg_action_md(sug["action"])

            # Structured log (captured by systemd journal / stdout) + persistent SQLite storage
            basis_s = f"{sug['basis_pct']:+.2f}%" if sug.get("basis_pct") is not None else "N/A"
            fund_s = f"{sug['funding_pct']:+.4f}%" if sug.get("funding_pct") is not None else "N/A"
            oi_s = _format_usdt_compact(sug["oi_usdt"]) if sug.get("oi_usdt") is not None else "N/A"
            logger.info(
                "[ANOMALY_ALERT] %s dir=%s price=%s range=[%s,%s] %dm_amp=%.2f%% net=%s%.2f%% "
                "vol24h=%s basis=%s funding=%s oi=%s action=%s | reason=%s",
                item["symbol"],
                item.get("direction") or ("up" if is_up else "down"),
                _format_price(item["price"]),
                _format_price(item["win_low"]),
                _format_price(item["win_high"]),
                cfg["window_minutes"],
                item["amp_pct"],
                sign,
                item["net_change_pct"],
                _format_usdt_compact(item["quote_vol_24h"]),
                basis_s,
                fund_s,
                oi_s,
                sug.get("action") or "",
                sug.get("reason") or "",
            )
            try:
                await asyncio.to_thread(
                    record_market_anomaly_log,
                    item,
                    window_minutes=cfg["window_minutes"],
                    suggestion=sug,
                )
            except Exception as exc:
                logger.warning("Failed to persist anomaly log for %s: %s", item["symbol"], exc)

            # Dispatch to registered independent consumers (e.g. AnomalyAutoTrader)
            for cb in list(self._alert_callbacks):
                try:
                    res = cb(item, sug)
                    if asyncio.iscoroutine(res):
                        t_cb = asyncio.create_task(res, name=f"anomaly-cb-{item['symbol']}")
                        self._alert_tasks.add(t_cb)
                        t_cb.add_done_callback(self._alert_tasks.discard)
                except Exception as exc:
                    logger.warning("Anomaly alert callback failed for %s: %s", item["symbol"], exc)

            micro_parts = []
            if sug["basis_pct"] is not None:
                b_sign = "+" if sug["basis_pct"] >= 0 else ""
                micro_parts.append(f"期现基差 `{b_sign}{sug['basis_pct']:.2f}%`")
            if sug["funding_pct"] is not None:
                f_sign = "+" if sug["funding_pct"] >= 0 else ""
                micro_parts.append(f"费率 `{f_sign}{sug['funding_pct']:.4f}%`")
            if sug["oi_usdt"] is not None:
                micro_parts.append(f"持仓 `{_format_usdt_compact(sug['oi_usdt'])}`")
            micro_line = f"\n盘口透视: {' | '.join(micro_parts)}" if micro_parts else ""

            msg = (
                f"⚡ *全市场振幅异动提醒*\n"
                f"币种: `{item['symbol']}` ({trend})\n"
                f"{cfg['window_minutes']}分钟振幅: *{item['amp_pct']:.2f}%* "
                f"(区间净变动: {sign}{item['net_change_pct']:.2f}%)\n"
                f"当前价格: `{_format_price(item['price'])}` "
                f"(低 `{_format_price(item['win_low'])}` / 高 `{_format_price(item['win_high'])}`)\n"
                f"24h 成交额: `{_format_usdt_compact(item['quote_vol_24h'])}`"
                f"{micro_line}\n"
                f"🧭 建议方向: {tg_action_md}\n"
                f"💡 逻辑: {sug['reason']}\n"
                f"⚠️ _异动币波动剧烈，仅供参考，务必轻仓并设止损_"
            )
            wx_sym = _format_neutral_symbol(item["symbol"])
            wx_dir = (
                '<strong style="color:#16a34a;">上行</strong>'
                if item.get("direction") == "up"
                else '<strong style="color:#dc2626;">下行</strong>'
            )
            wx_action_html = _format_wx_action_html(sug["action"])
            wx_qvol = _format_usdt_compact(item["quote_vol_24h"]).replace(" USDT", "")
            wx_title = f"波动率提醒: {wx_sym} ({item['amp_pct']:.1f}%)"
            wx_micro = []
            if sug["basis_pct"] is not None:
                b_sign = "+" if sug["basis_pct"] >= 0 else ""
                wx_micro.append(f"基差 {b_sign}{sug['basis_pct']:.2f}%")
            if sug["funding_pct"] is not None:
                f_sign = "+" if sug["funding_pct"] >= 0 else ""
                wx_micro.append(f"费率 {f_sign}{sug['funding_pct']:.4f}%")
            wx_micro_line = f"\n指标: {' | '.join(wx_micro)}" if wx_micro else ""
            wx_content = (
                f"标的: {wx_sym} ({wx_dir})\n"
                f"{cfg['window_minutes']}m波幅: {item['amp_pct']:.2f}% ({sign}{item['net_change_pct']:.2f}%)\n"
                f"现价: {_format_price(item['price'])} (区间 {_format_price(item['win_low'])} ~ {_format_price(item['win_high'])})\n"
                f"24h量级: {wx_qvol}"
                f"{wx_micro_line}\n"
                f"参考偏向: {wx_action_html}\n"
                f"分析: {sug['reason']}"
            )
            async with self._send_sem:
                try:
                    await notifier.send(msg, wechat_title=wx_title, wechat_content=wx_content)
                except Exception as exc:
                    logger.warning("Failed to send anomaly TG alert for %s: %s", item["symbol"], exc)

        await asyncio.gather(*(_send_one(it) for it in triggered), return_exceptions=True)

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
from notifier import TelegramNotifier

logger = logging.getLogger(__name__)

FUTURES_MINI_TICKER_ALL_URL = "wss://fstream.binance.com/ws/!miniTicker@arr"
FUTURES_REST_24HR_URL = "https://fapi.binance.com/fapi/v1/ticker/24hr"
_SCAN_INTERVAL_SEC = 5.0
_WS_FRAME_TIMEOUT_SEC = 15.0
_REST_FALLBACK_DURATION_SEC = 180.0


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
        self._send_sem = asyncio.Semaphore(4)

        self.recent_alerts: Deque[dict] = deque(maxlen=50)
        self.top_movers: List[dict] = []
        self.ws_connected: bool = False
        self.data_source: str = "disconnected"
        self._last_frame_ts: float = 0.0
        self._rest_fallback_until: float = 0.0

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
        proxy = (raw.get("http_proxy") or "").strip()

        return {
            "enabled": enabled,
            "window_minutes": int(_num("anomaly_window_minutes", 5, 1, 60)),
            "amp_threshold_pct": _num("anomaly_amp_threshold_pct", 8.0, 0.5, 500.0),
            "min_quote_vol_usdt": _num("anomaly_min_quote_vol_usdt", 10_000_000.0, 0.0, 1e11),
            "cooldown_minutes": int(_num("anomaly_cooldown_minutes", 15, 1, 1440)),
            "tg_token": tg_token,
            "tg_chat_id": tg_chat_id,
            "proxy": proxy,
        }

    def update_proxy(self, proxy: Optional[str]) -> None:
        new_proxy = _normalize_ws_proxy(proxy)
        if new_proxy != self._proxy:
            self._proxy = new_proxy
            self._rest_fallback_until = 0.0
            if self._running and self._ws_task and not self._ws_task.done():
                self._ws_task.cancel()
                self._ws_task = asyncio.create_task(self._ws_loop(), name="market-anomaly-ws")

    def start(self) -> None:
        if self._running:
            return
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
        norm_proxy = _normalize_httpx_proxy(proxy or self._proxy)
        candidates = [norm_proxy, None] if norm_proxy else [None]
        for cand in candidates:
            try:
                kwargs: Dict[str, Any] = {"timeout": 8.0}
                if cand:
                    kwargs["proxy"] = cand
                async with httpx.AsyncClient(**kwargs) as client:
                    resp = await client.get(FUTURES_REST_24HR_URL)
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
                await asyncio.sleep(_SCAN_INTERVAL_SEC)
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
                logger.warning(
                    "MarketAnomalyMonitor WS received 0 frames for %.0fs; switching to Futures REST /fapi/v1/ticker/24hr fallback for %.0fs",
                    _WS_FRAME_TIMEOUT_SEC,
                    _REST_FALLBACK_DURATION_SEC,
                )
                self._rest_fallback_until = time.time() + _REST_FALLBACK_DURATION_SEC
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

    async def _dispatch_alerts(self, triggered: List[dict], cfg: dict) -> None:
        """Send Telegram notifications with bounded concurrency so slow HTTP never stalls 5s sampling."""
        notifier = TelegramNotifier(
            token=cfg["tg_token"],
            chat_id=cfg["tg_chat_id"],
            proxy=cfg["proxy"] or None,
        )

        async def _send_one(item: dict) -> None:
            trend = item.get("trend_label") or ("📈 急涨" if item["net_change_pct"] >= 0 else "📉 急跌")
            sign = "+" if item["net_change_pct"] >= 0 else ""
            msg = (
                f"⚡ *全市场振幅异动提醒*\n"
                f"币种: `{item['symbol']}` ({trend})\n"
                f"{cfg['window_minutes']}分钟振幅: *{item['amp_pct']:.2f}%* "
                f"(区间净变动: {sign}{item['net_change_pct']:.2f}%)\n"
                f"当前价格: `{_format_price(item['price'])}` "
                f"(低 `{_format_price(item['win_low'])}` / 高 `{_format_price(item['win_high'])}`)\n"
                f"24h 成交额: `{_format_usdt_compact(item['quote_vol_24h'])}`"
            )
            async with self._send_sem:
                try:
                    await notifier.send(msg)
                except Exception as exc:
                    logger.warning("Failed to send anomaly TG alert for %s: %s", item["symbol"], exc)

        await asyncio.gather(*(_send_one(it) for it in triggered), return_exceptions=True)

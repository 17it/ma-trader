"""
MA Trader - Independent Anomaly Auto-Trader Engine
Executes "Long-term low-volume consolidation + First high-volume breakout + Bullish trend anomaly"
trades completely isolated from the main MA strategy.

Core Rules:
  - Long-only ("顺势轻仓偏多")
  - Paper Mode first (default); Live Mode requires dedicated Binance sub-account API credentials
  - Per-symbol open position mutex (no duplicate/add-on)
  - Per-symbol stop-loss cooldown (default 2h)
  - Configurable max concurrent open anomaly positions (default 8)
  - Fixed notional (default 100 USDT), -50% SL, +100% TP half (locks +50U), remaining half trails
  - Remaining half monitors funding rate: consecutive high funding OR funding eating profit + momentum exhaustion -> trailing exit
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import httpx

from config import ConfigManager
from data_feed import _normalize_httpx_proxy
from database import AnomalyTrade, SessionLocal
from notifier import TelegramNotifier, _format_neutral_symbol

logger = logging.getLogger(__name__)

FUTURES_KLINES_URL = "https://fapi.binance.com/fapi/v1/klines"
FUTURES_FUNDING_URL = "https://fapi.binance.com/fapi/v1/fundingRate"
FUTURES_TICKER_PRICE_URL = "https://fapi.binance.com/fapi/v1/ticker/price"
TAKER_FEE_RATE = 0.0005  # 0.05% Binance Futures Taker
_MONITOR_INTERVAL_SEC = 5.0
_FUNDING_CHECK_INTERVAL_SEC = 600.0  # check funding settlements every 10 minutes
_MOMENTUM_EXHAUSTION_DD_PCT = 10.0   # >=10% pullback from peak counts as momentum fading


def _fmt_price(price: float) -> str:
    if price >= 100:
        return f"{price:.2f}"
    if price >= 1:
        return f"{price:.4f}"
    return f"{price:.6f}".rstrip("0").rstrip(".") or "0"


def _ensure_utc(dt: Optional[datetime]) -> Optional[datetime]:
    if dt is None:
        return None
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


class AnomalyAutoTrader:
    """Independent anomaly breakout auto-trader (Paper Mode + Sub-account Live guard)."""

    def __init__(self, config: ConfigManager, anomaly_monitor: Any = None):
        self.config = config
        self.anomaly_monitor = anomaly_monitor
        self._running: bool = False
        self._monitor_task: Optional[asyncio.Task] = None
        self._entry_lock = asyncio.Lock()
        self._last_funding_check: Dict[int, float] = {}

    def _read_settings(self) -> dict:
        raw = self.config.get_all_cached() if self.config else {}

        def _num(key: str, default: float, lo: float, hi: float) -> float:
            try:
                val = float(raw.get(key, default))
                return max(lo, min(hi, val))
            except (TypeError, ValueError):
                return default

        enabled_raw = str(raw.get("anomaly_auto_enabled", "0")).strip().lower()
        enabled = enabled_raw in {"1", "true", "yes", "on"}
        mode = str(raw.get("anomaly_auto_mode", "paper")).strip().lower()
        if mode not in {"paper", "live", "both"}:
            mode = "paper"

        tg_token = (raw.get("telegram_token") or raw.get("paper:telegram_token") or "").strip()
        tg_chat_id = (raw.get("telegram_chat_id") or raw.get("paper:telegram_chat_id") or "").strip()
        pushplus_token = (raw.get("pushplus_token") or "").strip()
        proxy = (raw.get("http_proxy") or "").strip()

        return {
            "enabled": enabled,
            "mode": mode,
            "notional_usdt": _num("anomaly_auto_notional_usdt", 100.0, 10.0, 100000.0),
            "leverage": int(_num("anomaly_auto_leverage", 10, 1, 50)),
            "sl_pct": _num("anomaly_auto_sl_pct", 50.0, 1.0, 95.0),
            "tp_half_pct": _num("anomaly_auto_tp_half_pct", 100.0, 5.0, 2000.0),
            "max_concurrent": int(_num("anomaly_auto_max_concurrent", 8, 1, 50)),
            "sl_cooldown_hours": _num("anomaly_auto_sl_cooldown_hours", 2.0, 0.0, 168.0),
            "vol_spike_ratio": _num("anomaly_auto_vol_spike_ratio", 5.0, 0.0, 500.0),
            "max_pre_24h_amp_pct": _num("anomaly_auto_max_pre_24h_amp_pct", 35.0, 0.0, 500.0),
            "trail_drawdown_pct": _num("anomaly_auto_trail_drawdown_pct", 25.0, 3.0, 80.0),
            "high_funding_pct": _num("anomaly_auto_high_funding_pct", 0.15, 0.01, 10.0),
            "high_funding_streak": int(_num("anomaly_auto_high_funding_streak", 3, 1, 20)),
            "funding_profit_ratio_pct": _num("anomaly_auto_funding_profit_ratio_pct", 15.0, 1.0, 90.0),
            "sub_binance_key": (raw.get("anomaly_sub_binance_key") or "").strip(),
            "sub_binance_secret": (raw.get("anomaly_sub_binance_secret") or "").strip(),
            "main_binance_key": (raw.get("binance_key") or "").strip(),
            "tg_token": tg_token,
            "tg_chat_id": tg_chat_id,
            "pushplus_token": pushplus_token,
            "proxy": proxy,
        }

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._monitor_task = asyncio.create_task(self._monitor_loop(), name="anomaly-auto-trader-monitor")
        logger.info("AnomalyAutoTrader started (independent monitor loop)")

    async def stop(self) -> None:
        self._running = False
        if self._monitor_task:
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except asyncio.CancelledError:
                pass
            self._monitor_task = None
        logger.info("AnomalyAutoTrader stopped")

    async def _send_notice(self, cfg: dict, tg_msg: str, wx_title: str, wx_content: str) -> None:
        try:
            notifier = TelegramNotifier(
                token=cfg.get("tg_token", ""),
                chat_id=cfg.get("tg_chat_id", ""),
                proxy=cfg.get("proxy") or None,
                pushplus_token=cfg.get("pushplus_token") or None,
            )
            await notifier.send(tg_msg, wechat_title=wx_title, wechat_content=wx_content)
        except Exception as exc:
            logger.debug("AnomalyAutoTrader notice failed: %s", exc)

    async def _check_consolidation_and_volume_spike(
        self, symbol: str, proxy: Optional[str] = None
    ) -> Tuple[Optional[float], Optional[float]]:
        """
        Fetch recent 1h (24 bars) & 5m (2 bars) klines to measure:
          - pre_24h_amp_pct: price amplitude of the 23h consolidation window BEFORE the current 1h breakout bar
          - vol_ratio: current 5m quote volume / average 5m quote volume over the prior 23h
        """
        norm_proxy = _normalize_httpx_proxy(proxy)
        kwargs: Dict[str, Any] = {"timeout": 2.5}
        if norm_proxy:
            kwargs["proxy"] = norm_proxy

        try:
            async with httpx.AsyncClient(**kwargs) as client:
                r1h, r5m = await asyncio.gather(
                    client.get(FUTURES_KLINES_URL, params={"symbol": symbol, "interval": "1h", "limit": 24}),
                    client.get(FUTURES_KLINES_URL, params={"symbol": symbol, "interval": "5m", "limit": 2}),
                    return_exceptions=True,
                )
            if isinstance(r1h, Exception) or r1h.status_code != 200:
                return None, None
            if isinstance(r5m, Exception) or r5m.status_code != 200:
                return None, None

            k1h = r1h.json()
            k5m = r5m.json()
            if not isinstance(k1h, list) or len(k1h) < 6 or not isinstance(k5m, list) or not k5m:
                return None, None

            # Exclude the current breaking 1h bar so we measure the prior consolidation base
            prior_1h = k1h[:-1]
            lows = [float(b[3]) for b in prior_1h if float(b[3]) > 0]
            highs = [float(b[2]) for b in prior_1h if float(b[2]) > 0]
            qvols = [float(b[7]) for b in prior_1h]
            if not lows or not highs:
                return None, None

            min_l = min(lows)
            max_h = max(highs)
            pre_24h_amp_pct = round((max_h - min_l) / min_l * 100.0, 2) if min_l > 0 else None

            avg_5m_qvol = (sum(qvols) / (len(prior_1h) * 12.0)) if prior_1h else 0.0
            cur_5m_qvol = max(float(b[7]) for b in k5m)
            vol_ratio = round(cur_5m_qvol / avg_5m_qvol, 2) if avg_5m_qvol > 0 else None
            return vol_ratio, pre_24h_amp_pct
        except Exception as exc:
            logger.debug("Consolidation/volume check failed for %s: %s", symbol, exc)
            return None, None

    async def on_anomaly_alert(self, item: dict, suggestion: dict) -> Optional[dict]:
        """Entry hook invoked by MarketAnomalyMonitor after suggestion generation."""
        cfg = self._read_settings()
        if not cfg["enabled"]:
            return None

        action = str((suggestion or {}).get("action") or "")
        # Long-only rule: strictly match "顺势轻仓偏多"
        if not action.startswith("顺势轻仓偏多"):
            return None

        symbol = str(item.get("symbol") or "").upper()
        price = float(item.get("price") or 0.0)
        if not symbol or price <= 0:
            return None

        # Check consolidation + first volume breakout before acquiring entry lock
        vol_ratio: Optional[float] = None
        pre_24h_amp_pct: Optional[float] = None
        need_breakout_check = cfg["vol_spike_ratio"] > 0 or cfg["max_pre_24h_amp_pct"] > 0
        if need_breakout_check:
            vol_ratio, pre_24h_amp_pct = await self._check_consolidation_and_volume_spike(symbol, cfg.get("proxy"))
            if cfg["vol_spike_ratio"] > 0:
                if vol_ratio is None or vol_ratio < cfg["vol_spike_ratio"]:
                    logger.info(
                        "[ANOMALY_AUTO] Skip %s: vol_ratio=%s < threshold %.1fx",
                        symbol, vol_ratio, cfg["vol_spike_ratio"],
                    )
                    return None
            if cfg["max_pre_24h_amp_pct"] > 0:
                if pre_24h_amp_pct is None or pre_24h_amp_pct > cfg["max_pre_24h_amp_pct"]:
                    logger.info(
                        "[ANOMALY_AUTO] Skip %s: pre_24h_amp=%s%% > max %.1f%% (not low-vol consolidation)",
                        symbol, pre_24h_amp_pct, cfg["max_pre_24h_amp_pct"],
                    )
                    return None

        run_paper = cfg["mode"] in ("paper", "both")
        run_live = cfg["mode"] in ("live", "both")

        # Safety guard for Live Mode: must use dedicated Binance sub-account credentials
        if run_live:
            if not cfg["sub_binance_key"] or not cfg["sub_binance_secret"]:
                logger.warning(
                    "[ANOMALY_AUTO] Skip LIVE entry for %s: dedicated sub-account API Key/Secret not configured.",
                    symbol,
                )
            elif cfg["main_binance_key"] and cfg["sub_binance_key"] == cfg["main_binance_key"]:
                logger.warning(
                    "[ANOMALY_AUTO] Skip LIVE entry for %s: sub-account API Key must differ from main account!",
                    symbol,
                )
            else:
                logger.warning(
                    "[ANOMALY_AUTO] Live sub-account order execution is staged behind paper validation; "
                    "skipping live order for %s while paper continues independently.",
                    symbol,
                )

        if not run_paper:
            return None

        paper_cfg = dict(cfg)
        paper_cfg["mode"] = "paper"
        async with self._entry_lock:
            created = await asyncio.to_thread(
                self._try_open_paper_trade_sync,
                symbol,
                price,
                paper_cfg,
                vol_ratio,
                pre_24h_amp_pct,
                item,
                suggestion,
            )

        if created:
            logger.info(
                "[ANOMALY_AUTO] OPENED [%s] LONG %s @ %s notional=%.1fU qty=%.4f SL=%s TP_HALF=%s vol_ratio=%sx pre24h_amp=%s%%",
                created["mode"].upper(),
                symbol,
                _fmt_price(price),
                created["notional_usdt"],
                created["initial_qty"],
                _fmt_price(created["stop_loss_price"]),
                _fmt_price(created["tp_half_price"]),
                vol_ratio,
                pre_24h_amp_pct,
            )
            wx_sym = _format_neutral_symbol(symbol)
            tg_msg = (
                f"🤖 *异动自动交易开多 ({created['mode'].upper()})*\n"
                f"币种: `{symbol}` | 仓位: `{created['notional_usdt']:.0f} U` ({created['leverage']}x)\n"
                f"开仓价: `{_fmt_price(price)}` | 数量: `{created['initial_qty']:.4f}`\n"
                f"止损位 (-{cfg['sl_pct']:.0f}%): `{_fmt_price(created['stop_loss_price'])}`\n"
                f"翻倍出半 (+{cfg['tp_half_pct']:.0f}%): `{_fmt_price(created['tp_half_price'])}`\n"
                f"起爆特征: 5m量比 `{vol_ratio if vol_ratio is not None else 'N/A'}x` | 前24h振幅 `{pre_24h_amp_pct if pre_24h_amp_pct is not None else 'N/A'}%`"
            )
            wx_title = f"异动模拟开多: {wx_sym} @ {_fmt_price(price)}"
            wx_content = (
                f"标的: {wx_sym} ({created['mode'].upper()})\n"
                f"仓位: {created['notional_usdt']:.0f} U ({created['leverage']}x)\n"
                f"开仓价: {_fmt_price(price)}\n"
                f"止损: {_fmt_price(created['stop_loss_price'])} | 翻倍出半: {_fmt_price(created['tp_half_price'])}\n"
                f"量比: {vol_ratio}x | 前24h振幅: {pre_24h_amp_pct}%"
            )
            await self._send_notice(cfg, tg_msg, wx_title, wx_content)
        return created

    def _try_open_paper_trade_sync(
        self,
        symbol: str,
        price: float,
        cfg: dict,
        vol_ratio: Optional[float],
        pre_24h_amp_pct: Optional[float],
        item: dict,
        suggestion: dict,
    ) -> Optional[dict]:
        session = SessionLocal()
        try:
            mode = cfg["mode"]
            # 1. Per-symbol open mutex
            existing = (
                session.query(AnomalyTrade)
                .filter(
                    AnomalyTrade.mode == mode,
                    AnomalyTrade.symbol == symbol,
                    AnomalyTrade.status.in_(["open", "half_closed"]),
                )
                .first()
            )
            if existing is not None:
                logger.info("[ANOMALY_AUTO] Skip %s: already holding open anomaly position #%d", symbol, existing.id)
                return None

            # 2. Per-symbol stop-loss cooldown (default 2h)
            if cfg["sl_cooldown_hours"] > 0:
                last_sl = (
                    session.query(AnomalyTrade)
                    .filter(
                        AnomalyTrade.mode == mode,
                        AnomalyTrade.symbol == symbol,
                        AnomalyTrade.status == "closed",
                        AnomalyTrade.close_reason == "stop_loss",
                    )
                    .order_by(AnomalyTrade.close_time.desc(), AnomalyTrade.id.desc())
                    .first()
                )
                if last_sl and last_sl.close_time:
                    closed_utc = _ensure_utc(last_sl.close_time)
                    elapsed_h = (datetime.now(timezone.utc) - closed_utc).total_seconds() / 3600.0
                    if elapsed_h < cfg["sl_cooldown_hours"]:
                        logger.info(
                            "[ANOMALY_AUTO] Skip %s: in stop-loss cooldown (%.2fh < %.1fh)",
                            symbol, elapsed_h, cfg["sl_cooldown_hours"],
                        )
                        return None

            # 3. Max concurrent open positions (default 8)
            active_count = (
                session.query(AnomalyTrade)
                .filter(
                    AnomalyTrade.mode == mode,
                    AnomalyTrade.status.in_(["open", "half_closed"]),
                )
                .count()
            )
            if active_count >= cfg["max_concurrent"]:
                logger.info(
                    "[ANOMALY_AUTO] Skip %s: active positions %d >= max_concurrent %d",
                    symbol, active_count, cfg["max_concurrent"],
                )
                return None

            notional = cfg["notional_usdt"]
            qty = notional / price
            open_fee = notional * TAKER_FEE_RATE
            sl_price = price * (1.0 - cfg["sl_pct"] / 100.0)
            tp_half_price = price * (1.0 + cfg["tp_half_pct"] / 100.0)
            now_utc = datetime.now(timezone.utc)

            note = (
                f"5m振幅 {item.get('amp_pct')}% | 净变动 {item.get('net_change_pct')}% | "
                f"{suggestion.get('action', '')}"
            )
            trade = AnomalyTrade(
                symbol=symbol,
                direction="long",
                mode=mode,
                status="open",
                notional_usdt=notional,
                leverage=cfg["leverage"],
                entry_price=price,
                initial_qty=qty,
                remaining_qty=qty,
                stop_loss_price=sl_price,
                tp_half_price=tp_half_price,
                tp_half_done=False,
                tp_half_pnl=0.0,
                peak_price=price,
                last_price=price,
                funding_paid=0.0,
                high_funding_streak=0,
                last_funding_ts=now_utc.timestamp(),
                fee_paid=open_fee,
                realized_pnl=-open_fee,
                unrealized_pnl=0.0,
                vol_ratio=vol_ratio,
                pre_24h_amp_pct=pre_24h_amp_pct,
                entry_note=note,
                open_time=now_utc,
            )
            session.add(trade)
            session.commit()
            session.refresh(trade)
            return self.serialize_trade(trade)
        except Exception as exc:
            session.rollback()
            logger.warning("[ANOMALY_AUTO] Failed to open paper trade for %s: %s", symbol, exc)
            return None
        finally:
            session.close()

    async def _get_live_price(self, symbol: str, proxy: Optional[str] = None) -> Optional[float]:
        # Prefer zero-cost in-memory tick from MarketAnomalyMonitor
        if self.anomaly_monitor is not None:
            ticks = getattr(self.anomaly_monitor, "_latest_ticks", None)
            if isinstance(ticks, dict) and symbol in ticks:
                p, _qvol, recv_ts = ticks[symbol]
                if p > 0 and (time.time() - recv_ts) <= 60.0:
                    return float(p)
        # Fallback REST price lookup
        norm_proxy = _normalize_httpx_proxy(proxy)
        kwargs: Dict[str, Any] = {"timeout": 3.0}
        if norm_proxy:
            kwargs["proxy"] = norm_proxy
        try:
            async with httpx.AsyncClient(**kwargs) as client:
                r = await client.get(FUTURES_TICKER_PRICE_URL, params={"symbol": symbol})
                if r.status_code == 200:
                    p = float(r.json().get("price") or 0.0)
                    return p if p > 0 else None
        except Exception:
            return None
        return None

    async def _fetch_new_funding_events(
        self, symbol: str, since_ts: float, proxy: Optional[str] = None
    ) -> List[dict]:
        norm_proxy = _normalize_httpx_proxy(proxy)
        kwargs: Dict[str, Any] = {"timeout": 3.0}
        if norm_proxy:
            kwargs["proxy"] = norm_proxy
        start_ms = int(since_ts * 1000) + 1000
        try:
            async with httpx.AsyncClient(**kwargs) as client:
                r = await client.get(
                    FUTURES_FUNDING_URL,
                    params={"symbol": symbol, "startTime": start_ms, "limit": 20},
                )
                if r.status_code == 200:
                    data = r.json()
                    return data if isinstance(data, list) else []
        except Exception as exc:
            logger.debug("Funding fetch failed for %s: %s", symbol, exc)
        return []

    async def _monitor_loop(self) -> None:
        while self._running:
            try:
                await asyncio.sleep(_MONITOR_INTERVAL_SEC)
                if not self._running:
                    break
                await self.evaluate_open_positions()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("[ANOMALY_AUTO] Monitor loop error: %s", exc)

    async def evaluate_open_positions(self) -> None:
        """Evaluate all active anomaly positions for SL, TP-half, funding-exhaustion, and trailing stop."""
        cfg = self._read_settings()
        active_rows = await asyncio.to_thread(self._load_active_trades_sync)
        if not active_rows:
            return

        now_ts = time.time()
        for row in active_rows:
            tid = row["id"]
            sym = row["symbol"]
            price = await self._get_live_price(sym, cfg.get("proxy"))
            if price is None or price <= 0:
                continue

            # Fetch new funding settlements periodically for held positions
            funding_events: List[dict] = []
            last_chk = self._last_funding_check.get(tid, 0.0)
            if (now_ts - last_chk) >= _FUNDING_CHECK_INTERVAL_SEC:
                self._last_funding_check[tid] = now_ts
                since_ts = float(row.get("last_funding_ts") or 0.0)
                if since_ts > 0:
                    funding_events = await self._fetch_new_funding_events(sym, since_ts, cfg.get("proxy"))

            event = await asyncio.to_thread(
                self._update_single_trade_sync, tid, price, funding_events, cfg
            )
            if event:
                await self._notify_trade_event(event, cfg)

    def _load_active_trades_sync(self) -> List[dict]:
        session = SessionLocal()
        try:
            rows = (
                session.query(AnomalyTrade)
                .filter(AnomalyTrade.status.in_(["open", "half_closed"]))
                .all()
            )
            return [
                {
                    "id": r.id,
                    "symbol": r.symbol,
                    "status": r.status,
                    "last_funding_ts": r.last_funding_ts,
                }
                for r in rows
            ]
        finally:
            session.close()

    def _update_single_trade_sync(
        self, trade_id: int, price: float, funding_events: List[dict], cfg: dict
    ) -> Optional[dict]:
        session = SessionLocal()
        try:
            t = session.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status == "closed":
                return None

            t.last_price = price
            if price > t.peak_price:
                t.peak_price = price

            # Apply any new funding rate settlements
            for ev in funding_events:
                ft_ms = int(ev.get("fundingTime") or 0)
                ft_sec = ft_ms / 1000.0
                if ft_sec <= (t.last_funding_ts or 0.0):
                    continue
                rate = float(ev.get("fundingRate") or 0.0)
                mp = float(ev.get("markPrice") or price)
                cost = t.remaining_qty * mp * rate  # positive = long pays
                t.funding_paid = float(t.funding_paid or 0.0) + cost
                t.realized_pnl = float(t.realized_pnl or 0.0) - cost
                t.last_funding_ts = ft_sec
                if t.status == "half_closed":
                    if (rate * 100.0) >= cfg["high_funding_pct"]:
                        t.high_funding_streak = int(t.high_funding_streak or 0) + 1
                    else:
                        t.high_funding_streak = 0

            t.unrealized_pnl = t.remaining_qty * (price - t.entry_price)
            now_utc = datetime.now(timezone.utc)
            event_out: Optional[dict] = None

            if t.status == "open":
                # 1. Stop loss (-50% default)
                if price <= t.stop_loss_price:
                    close_fee = t.remaining_qty * price * TAKER_FEE_RATE
                    pnl_gross = t.remaining_qty * (price - t.entry_price)
                    t.fee_paid += close_fee
                    t.realized_pnl += pnl_gross - close_fee
                    t.unrealized_pnl = 0.0
                    t.remaining_qty = 0.0
                    t.exit_price = price
                    t.status = "closed"
                    t.close_reason = "stop_loss"
                    t.close_time = now_utc
                    event_out = {"type": "closed", "trade": self.serialize_trade(t)}
                # 2. Take profit half (+100% default -> locks ~+50U, move SL to breakeven)
                elif price >= t.tp_half_price:
                    half_qty = t.remaining_qty * 0.5
                    close_fee = half_qty * price * TAKER_FEE_RATE
                    half_gross = half_qty * (price - t.entry_price)
                    half_net = half_gross - close_fee
                    t.fee_paid += close_fee
                    t.tp_half_done = True
                    t.tp_half_time = now_utc
                    t.tp_half_pnl = half_net
                    t.realized_pnl += half_net
                    t.remaining_qty = max(0.0, t.remaining_qty - half_qty)
                    t.unrealized_pnl = t.remaining_qty * (price - t.entry_price)
                    t.status = "half_closed"
                    # Move SL to breakeven (+0.5% buffer) to protect principal & realized profit
                    t.stop_loss_price = t.entry_price * 1.005
                    event_out = {"type": "tp_half", "trade": self.serialize_trade(t)}

            elif t.status == "half_closed":
                dd_pct = ((t.peak_price - price) / t.peak_price * 100.0) if t.peak_price > 0 else 0.0
                momentum_fading = dd_pct >= _MOMENTUM_EXHAUSTION_DD_PCT

                funding_exhausted = False
                if momentum_fading:
                    if int(t.high_funding_streak or 0) >= cfg["high_funding_streak"]:
                        funding_exhausted = True
                    elif (
                        t.unrealized_pnl > 0
                        and float(t.funding_paid or 0.0)
                        >= t.unrealized_pnl * (cfg["funding_profit_ratio_pct"] / 100.0)
                    ):
                        funding_exhausted = True

                close_reason: Optional[str] = None
                if funding_exhausted:
                    close_reason = "funding_exhaustion_trailing"
                elif dd_pct >= cfg["trail_drawdown_pct"] and price > t.stop_loss_price:
                    close_reason = "trailing_stop"
                elif price <= t.stop_loss_price:
                    close_reason = "breakeven_stop"

                if close_reason:
                    close_fee = t.remaining_qty * price * TAKER_FEE_RATE
                    pnl_gross = t.remaining_qty * (price - t.entry_price)
                    t.fee_paid += close_fee
                    t.realized_pnl += pnl_gross - close_fee
                    t.unrealized_pnl = 0.0
                    t.remaining_qty = 0.0
                    t.exit_price = price
                    t.status = "closed"
                    t.close_reason = close_reason
                    t.close_time = now_utc
                    event_out = {"type": "closed", "trade": self.serialize_trade(t)}

            session.commit()
            return event_out
        except Exception as exc:
            session.rollback()
            logger.warning("[ANOMALY_AUTO] Update trade #%d failed: %s", trade_id, exc)
            return None
        finally:
            session.close()

    async def close_trade_manually(self, trade_id: int) -> Optional[dict]:
        """Manually close an open/half_closed anomaly position at current market price."""
        cfg = self._read_settings()
        session = SessionLocal()
        try:
            t = session.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status == "closed":
                return None
            sym = t.symbol
            fallback_p = t.last_price
        finally:
            session.close()

        price = await self._get_live_price(sym, cfg.get("proxy")) or fallback_p

        def _do_close() -> Optional[dict]:
            s = SessionLocal()
            try:
                t = s.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
                if not t or t.status == "closed":
                    return None
                close_fee = t.remaining_qty * price * TAKER_FEE_RATE
                pnl_gross = t.remaining_qty * (price - t.entry_price)
                t.fee_paid += close_fee
                t.realized_pnl += pnl_gross - close_fee
                t.unrealized_pnl = 0.0
                t.remaining_qty = 0.0
                t.last_price = price
                t.exit_price = price
                t.status = "closed"
                t.close_reason = "manual"
                t.close_time = datetime.now(timezone.utc)
                s.commit()
                return self.serialize_trade(t)
            except Exception:
                s.rollback()
                return None
            finally:
                s.close()

        return await asyncio.to_thread(_do_close)

    async def _notify_trade_event(self, event: dict, cfg: dict) -> None:
        t = event["trade"]
        sym = t["symbol"]
        wx_sym = _format_neutral_symbol(sym)
        if event["type"] == "tp_half":
            logger.info(
                "[ANOMALY_AUTO] TP_HALF %s @ %s locked=+%.2fU remaining_qty=%.4f new_SL=%s",
                sym, _fmt_price(t["last_price"]), t["tp_half_pnl"], t["remaining_qty"], _fmt_price(t["stop_loss_price"]),
            )
            tg_msg = (
                f"🎯 *异动单翻倍出一半 ({t['mode'].upper()})*\n"
                f"币种: `{sym}` | 成交价: `{_fmt_price(t['last_price'])}`\n"
                f"已落袋利润: `+{t['tp_half_pnl']:.2f} U`\n"
                f"剩余半仓继续长拿，止损已上移至保本位 `{_fmt_price(t['stop_loss_price'])}`"
            )
            await self._send_notice(cfg, tg_msg, f"异动翻倍出半: {wx_sym}", tg_msg.replace("*", "").replace("`", ""))
        elif event["type"] == "closed":
            reason = t.get("close_reason") or "closed"
            logger.info(
                "[ANOMALY_AUTO] CLOSED %s @ %s reason=%s realized_pnl=%+.2fU funding_paid=%.2fU",
                sym, _fmt_price(t["exit_price"] or t["last_price"]), reason, t["realized_pnl"], t["funding_paid"],
            )
            icon = "✅" if t["realized_pnl"] >= 0 else "🛑"
            tg_msg = (
                f"{icon} *异动单平仓 ({t['mode'].upper()})*\n"
                f"币种: `{sym}` | 平仓价: `{_fmt_price(t['exit_price'] or t['last_price'])}`\n"
                f"原因: `{reason}`\n"
                f"累计净盈亏: `{t['realized_pnl']:+.2f} U` (资金费率 `{t['funding_paid']:+.2f} U`)"
            )
            await self._send_notice(cfg, tg_msg, f"异动平仓: {wx_sym} ({t['realized_pnl']:+.2f}U)", tg_msg.replace("*", "").replace("`", ""))

    @staticmethod
    def serialize_trade(t: AnomalyTrade) -> dict:
        open_dt = _ensure_utc(t.open_time)
        tp_dt = _ensure_utc(t.tp_half_time)
        close_dt = _ensure_utc(t.close_time)
        total_pnl = float(t.realized_pnl or 0.0) + (float(t.unrealized_pnl or 0.0) if t.status != "closed" else 0.0)
        return {
            "id": t.id,
            "symbol": t.symbol,
            "direction": t.direction,
            "mode": t.mode,
            "status": t.status,
            "notional_usdt": round(float(t.notional_usdt or 0.0), 2),
            "leverage": int(t.leverage or 10),
            "entry_price": float(t.entry_price or 0.0),
            "initial_qty": float(t.initial_qty or 0.0),
            "remaining_qty": float(t.remaining_qty or 0.0),
            "stop_loss_price": float(t.stop_loss_price or 0.0),
            "tp_half_price": float(t.tp_half_price or 0.0),
            "tp_half_done": bool(t.tp_half_done),
            "tp_half_time": tp_dt.isoformat() if tp_dt else None,
            "tp_half_pnl": round(float(t.tp_half_pnl or 0.0), 2),
            "peak_price": float(t.peak_price or 0.0),
            "last_price": float(t.last_price or 0.0),
            "exit_price": float(t.exit_price) if t.exit_price is not None else None,
            "close_reason": t.close_reason,
            "funding_paid": round(float(t.funding_paid or 0.0), 4),
            "high_funding_streak": int(t.high_funding_streak or 0),
            "fee_paid": round(float(t.fee_paid or 0.0), 4),
            "realized_pnl": round(float(t.realized_pnl or 0.0), 2),
            "unrealized_pnl": round(float(t.unrealized_pnl or 0.0), 2),
            "total_pnl": round(total_pnl, 2),
            "roi_notional_pct": round(total_pnl / t.notional_usdt * 100.0, 2) if t.notional_usdt else 0.0,
            "vol_ratio": t.vol_ratio,
            "pre_24h_amp_pct": t.pre_24h_amp_pct,
            "entry_note": t.entry_note,
            "open_time": open_dt.isoformat() if open_dt else None,
            "close_time": close_dt.isoformat() if close_dt else None,
        }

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
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import ccxt
import httpx
from sqlalchemy import and_, or_

from config import ConfigManager, extract_env_settings
from data_feed import _normalize_httpx_proxy
from database import AnomalyTrade, SessionLocal, record_operation_log
from executor import Executor, _clean_symbol
from notifier import TelegramNotifier, _format_neutral_symbol

logger = logging.getLogger(__name__)

FUTURES_KLINES_URL = "https://fapi.binance.com/fapi/v1/klines"
FUTURES_FUNDING_URL = "https://fapi.binance.com/fapi/v1/fundingRate"
FUTURES_TICKER_PRICE_URL = "https://fapi.binance.com/fapi/v1/ticker/price"
TAKER_FEE_RATE = 0.0005  # 0.05% Binance Futures Taker
_MONITOR_INTERVAL_SEC = 3.0
_FUNDING_CHECK_INTERVAL_SEC = 600.0  # check funding settlements every 10 minutes
_FUNDING_TRANSITION_MIN_GAP_SEC = 15.0
_MOMENTUM_EXHAUSTION_DD_PCT = 10.0   # >=10% pullback from peak counts as momentum fading
_KLINE_CACHE_TTL_SEC = 45.0
_KLINE_CONCURRENCY = 4
_FUNDING_CONCURRENCY = 4
_PRICE_FALLBACK_CONCURRENCY = 8
_LIVE_EXCHANGE_SYNC_INTERVAL_SEC = 15.0
_MAX_SL_REPAIR_FAILURES = 3


def max_anomaly_sl_pct_for_leverage(leverage: int, mmr: float = 0.03) -> float:
    """
    Upper bound on SL % so STOP_MARKET triggers safely ahead of isolated-margin liquidation,
    accounting for altcoin Maintenance Margin Rate (MMR, conservative default 3%) & fees.
    """
    lev = max(1, int(leverage))
    eff_mmr = max(0.005, min(0.25, float(mmr)))
    liq_dist = ((1.0 / lev) - eff_mmr) / max(0.5, 1.0 - eff_mmr)
    if liq_dist <= 0:
        return 1.0
    return max(1.0, min(95.0, round(liq_dist * 0.85 * 100.0, 2)))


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
    """Independent anomaly breakout auto-trader (Paper Mode + Dedicated Sub-account Live Mode)."""

    def __init__(
        self,
        config: ConfigManager,
        anomaly_monitor: Any = None,
        sub_executor: Optional[Executor] = None,
        ws_callback: Any = None,
    ):
        self.config = config
        self.anomaly_monitor = anomaly_monitor
        self._injected_sub_executor: Optional[Executor] = sub_executor
        self._sub_executor: Optional[Executor] = sub_executor
        self._sub_executor_fp: Optional[Tuple[str, str, str]] = None
        self._ws_callback = ws_callback
        self._running: bool = False
        self._monitor_task: Optional[asyncio.Task] = None
        self._entry_lock = asyncio.Lock()
        self._trade_locks: Dict[int, asyncio.Lock] = {}
        self._last_funding_check: Dict[int, float] = {}
        self._sl_repair_failures: Dict[int, int] = {}
        self._unverified_zero_alerted: set[int] = set()
        self._pending_orphan_symbols: Dict[str, float] = {}
        self._last_live_pos_sync: float = 0.0
        self._kline_sem = asyncio.Semaphore(_KLINE_CONCURRENCY)
        self._funding_sem = asyncio.Semaphore(_FUNDING_CONCURRENCY)
        self._price_sem = asyncio.Semaphore(_PRICE_FALLBACK_CONCURRENCY)
        self._kline_cache: Dict[str, Tuple[float, Optional[float], Optional[float]]] = {}
        self._pending_confirm_tasks: Dict[str, asyncio.Task] = {}

    def register_ws_callback(self, callback: Any) -> None:
        self._ws_callback = callback

    async def on_blowoff_signal(self, signal: dict) -> List[dict]:
        """
        Action A profit protection: when the Blow-Off Short scanner detects confirmed right-side
        exhaustion on a symbol, take 50% profit on any matching open AnomalyTrade currently in
        profit (>= blowoff_min_gain_pct, default 10%), move SL to breakeven/locked level, and
        let the remaining 50% trail for multi-baggers.
        """
        if not isinstance(signal, dict):
            return []
        sym = str(signal.get("symbol") or "").upper().strip()
        sig_price = float(signal.get("price") or 0.0)
        sig_note = str(signal.get("note") or "右侧衰竭确认")
        if not sym or sig_price <= 0:
            return []

        def _find_open_trades() -> List[Tuple[int, str]]:
            s = SessionLocal()
            try:
                # P1-1: PaperAlphaEngine._scan_blowoff_short is configured via paper:blowoff_paper_*
                # so only link paper AnomalyTrade rows to prevent paper settings from firing live orders.
                rows = (
                    s.query(AnomalyTrade)
                    .filter(
                        AnomalyTrade.symbol == sym,
                        AnomalyTrade.mode == "paper",
                        AnomalyTrade.status == "open",
                        AnomalyTrade.tp_half_done.is_(False),
                    )
                    .all()
                )
                return [(int(r.id), str(r.mode or "paper")) for r in rows]
            finally:
                s.close()

        targets = await asyncio.to_thread(_find_open_trades)
        if not targets:
            return []

        acted: List[dict] = []
        touched_modes = set()

        for trade_id, mode in targets:
            cfg = self._read_settings(mode)
            if not cfg.get("blowoff_protect_enabled", True):
                continue
            min_gain = float(cfg.get("blowoff_min_gain_pct", 10.0) or 10.0)
            lock = self._trade_locks.setdefault(trade_id, asyncio.Lock())
            async with lock:
                if mode == "paper":
                    ev = await asyncio.to_thread(
                        self._execute_blowoff_half_tp_paper_sync, trade_id, sig_price, min_gain, sig_note
                    )
                else:
                    ev = await asyncio.to_thread(
                        self._execute_blowoff_half_tp_live_sync, trade_id, sig_price, min_gain, cfg, sig_note
                    )
                if ev:
                    acted.append(ev)
                    touched_modes.add(mode)
                    t = ev["trade"]
                    wx_sym = _format_neutral_symbol(sym)
                    tg_msg = (
                        f"⚡ *异动单触发衰竭联动 · 已止盈出半 ({mode.upper()})*\n"
                        f"币种: `{sym}` (#{trade_id}) | 成交价: `{_fmt_price(t['last_price'])}`\n"
                        f"先落袋利润: `{t['tp_half_pnl']:+.2f} U` | 止损已抬至 `{_fmt_price(t['stop_loss_price'])}`\n"
                        f"触发信号: {sig_note}\n"
                        f"剩余半仓已转入追踪止盈，继续博大妖币"
                    )
                    await self._send_notice(
                        cfg, tg_msg, f"异动衰竭联动出半: {wx_sym}", tg_msg.replace("*", "").replace("`", "")
                    )

        for m in touched_modes:
            await self.broadcast_snapshot(m)
        return acted

    def _execute_blowoff_half_tp_paper_sync(
        self, trade_id: int, price: float, min_gain_pct: float, sig_note: str
    ) -> Optional[dict]:
        session = SessionLocal()
        try:
            t = session.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status != "open" or t.tp_half_done:
                return None
            entry = float(t.entry_price or 0.0)
            if entry <= 0:
                return None
            gain_pct = (price / entry - 1.0) * 100.0
            if gain_pct < min_gain_pct:
                return None
            now_utc = datetime.now(timezone.utc)
            if price > float(t.peak_price or 0.0):
                t.peak_price = price
                t.peak_time = now_utc
            t.last_price = price
            half_qty = float(t.remaining_qty) * 0.5
            close_fee = half_qty * price * TAKER_FEE_RATE
            half_gross = half_qty * (price - entry)
            half_net = half_gross - close_fee
            t.fee_paid = float(t.fee_paid or 0.0) + close_fee
            t.tp_half_done = True
            t.tp_half_time = now_utc
            t.tp_half_pnl = half_net
            t.realized_pnl = float(t.realized_pnl or 0.0) + half_net
            t.remaining_qty = max(0.0, float(t.remaining_qty) - half_qty)
            t.unrealized_pnl = t.remaining_qty * (price - entry)
            t.status = "half_closed"
            t.stop_loss_price = max(float(t.stop_loss_price or 0.0), entry * 1.005)
            t.breakeven_armed = True
            session.commit()
            serialized = self.serialize_trade(t)
            record_operation_log(
                log_type="anomaly_blowoff_tp_half",
                title=f"{t.symbol} 异动单衰竭联动出半",
                message=(
                    f"#{t.id} 收到右侧衰竭信号({sig_note})，在 {_fmt_price(price)} (+{gain_pct:.1f}%) "
                    f"止盈平半仓落袋 {half_net:+.2f} U，剩余半仓保本追踪"
                ),
                level="success",
                symbol=t.symbol,
                mode="paper",
            )
            return {"type": "blowoff_tp_half", "trade": serialized}
        except Exception as exc:
            session.rollback()
            logger.warning("[ANOMALY_AUTO] Blowoff half-TP (paper) failed for #%d: %s", trade_id, exc)
            return None
        finally:
            session.close()

    def _execute_blowoff_half_tp_live_sync(
        self, trade_id: int, price: float, min_gain_pct: float, cfg: dict, sig_note: str
    ) -> Optional[dict]:
        sub_exec = self._get_sub_executor(cfg)
        if sub_exec is None:
            return None
        session = SessionLocal()
        try:
            t = session.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status != "open" or t.tp_half_done:
                return None
            entry = float(t.entry_price or 0.0)
            if entry <= 0:
                return None
            gain_pct = (price / entry - 1.0) * 100.0
            if gain_pct < min_gain_pct:
                return None
            be_sl = max(float(t.stop_loss_price or 0.0), entry * 1.005)
            partial_req = {
                "symbol": t.symbol,
                "direction": "long",
                "entry_price": entry,
                "stop_loss": float(t.stop_loss_price),
                "quantity": float(t.remaining_qty),
                "is_paper": False,
                "sl_order_id": t.sl_order_id,
            }
        finally:
            session.close()

        try:
            part_res = sub_exec.partial_close_position(
                partial_req, close_ratio=0.5, new_sl=be_sl, fallback_price=price
            )
        except Exception as exc:
            rearmed_id = getattr(exc, "rearmed_sl_order_id", None)
            if rearmed_id:
                s_rearm = SessionLocal()
                try:
                    tr = s_rearm.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
                    if tr and tr.status != "closed":
                        tr.sl_order_id = str(rearmed_id)
                        s_rearm.commit()
                except Exception:
                    s_rearm.rollback()
                finally:
                    s_rearm.close()
            logger.warning("[ANOMALY_AUTO] Blowoff half-TP (live) failed for #%d: %s", trade_id, exc)
            return None

        if not isinstance(part_res, dict) or part_res.get("unsplittable"):
            return None

        if part_res.get("already_closed_on_exchange"):
            return self._execute_live_close_and_persist(
                trade_id,
                sub_exec,
                price,
                "breakeven_stop" if bool(partial_req.get("stop_loss", 0) >= partial_req.get("entry_price", 0)) else "stop_loss",
                is_passive_reconcile=True,
            )

        session2 = SessionLocal()
        try:
            t = session2.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status != "open":
                return None
            now_utc = datetime.now(timezone.utc)
            fill_p = float(part_res.get("fill_price") or price)
            if fill_p > float(t.peak_price or 0.0):
                t.peak_price = fill_p
                t.peak_time = now_utc
            closed_q = (
                float(part_res["closed_qty"])
                if part_res.get("closed_qty") is not None
                else (t.remaining_qty * 0.5)
            )
            rem_q = (
                float(part_res["remaining_qty"])
                if part_res.get("remaining_qty") is not None
                else max(0.0, t.remaining_qty - closed_q)
            )
            close_fee = (
                float(part_res["fee"])
                if part_res.get("fee") is not None
                else (closed_q * fill_p * TAKER_FEE_RATE)
            )
            half_net = closed_q * (fill_p - t.entry_price) - close_fee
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
                self._sl_repair_failures.pop(trade_id, None)
            else:
                t.unrealized_pnl = rem_q * (fill_p - t.entry_price)
                t.status = "half_closed"
                t.stop_loss_price = float(part_res.get("stop_loss") or be_sl)
                sl_ok = bool(part_res.get("sl_updated", True))
                new_sl_id = part_res.get("sl_order_id")
                t.sl_order_id = str(new_sl_id) if (sl_ok and new_sl_id) else None
                if sl_ok:
                    self._sl_repair_failures.pop(trade_id, None)
                else:
                    self._sl_repair_failures[trade_id] = self._sl_repair_failures.get(trade_id, 0) + 1

            session2.commit()
            serialized = self.serialize_trade(t)
            record_operation_log(
                log_type="anomaly_blowoff_tp_half",
                title=f"{t.symbol} 异动实盘衰竭联动出半",
                message=(
                    f"#{t.id} 收到右侧衰竭信号({sig_note})，在 {_fmt_price(fill_p)} "
                    f"止盈平仓落袋 {half_net:+.2f} U"
                    + ("（SL重挂失败已紧急全平）" if rem_q <= 0.0 else "，剩余半仓保本追踪")
                ),
                level="success" if rem_q > 0.0 else "warning",
                symbol=t.symbol,
                mode="live",
            )
            return {"type": "closed" if rem_q <= 0.0 else "blowoff_tp_half", "trade": serialized}
        except Exception as exc:
            session2.rollback()
            logger.error("[ANOMALY_AUTO] Persist blowoff half-TP (live) failed for #%d: %s", trade_id, exc)
            return None
        finally:
            session2.close()

    def _build_snapshot_sync(self, mode: str, limit: int = 500) -> dict:
        cfg = self._read_settings(mode)
        session = SessionLocal()
        try:
            all_rows = (
                session.query(AnomalyTrade)
                .filter(AnomalyTrade.mode == mode, AnomalyTrade.archive_id.is_(None))
                .order_by(AnomalyTrade.id.desc())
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
            sub_k = (cfg.get("sub_binance_key") or "").strip()
            sub_s = (cfg.get("sub_binance_secret") or "").strip()
            main_k = (cfg.get("main_binance_key") or "").strip()
            live_ready = bool(sub_k and sub_s and (not main_k or sub_k != main_k))
            return {
                "enabled": bool(cfg.get("enabled", False)),
                "mode": cfg.get("mode", "paper"),
                "filter_mode": mode,
                "live_ready": live_ready,
                "max_concurrent": int(cfg.get("max_concurrent", 8)),
                "notional_usdt": float(cfg.get("notional_usdt", 100.0)),
                "leverage": int(cfg.get("leverage", 2)),
                "sl_pct": float(cfg.get("sl_pct", 45.0)),
                "tp_half_pct": float(cfg.get("tp_half_pct", 100.0)),
                "active_count": len(active_rows),
                "closed_count": len(closed_rows),
                "win_count": len(win_closed),
                "win_rate": win_rate,
                "realized_pnl": round(total_realized, 2),
                "closed_realized_pnl": round(closed_realized, 2),
                "unrealized_pnl": round(total_unrealized, 2),
                "total_pnl": round(total_realized + total_unrealized, 2),
                "total_funding_paid": round(total_funding, 2),
                "items": [self.serialize_trade(r) for r in all_rows[:limit]],
            }
        finally:
            session.close()

    async def broadcast_snapshot(self, mode: str) -> None:
        if self._ws_callback is None:
            return
        try:
            snap = await asyncio.to_thread(self._build_snapshot_sync, mode)
            self._ws_callback({
                "type": "anomaly_trades_update",
                "mode": mode,
                "data": snap,
            })
        except Exception as exc:
            logger.debug("AnomalyAutoTrader WS broadcast failed: %s", exc)

    def _get_trade_lock(self, trade_id: int) -> asyncio.Lock:
        lock = self._trade_locks.get(trade_id)
        if lock is None:
            lock = asyncio.Lock()
            self._trade_locks[trade_id] = lock
        return lock

    def _get_sub_executor(self, cfg: dict, *, warn_symbol: Optional[str] = None) -> Optional[Executor]:
        """Return a dedicated Binance Futures Executor isolated to the configured sub-account."""
        if self._injected_sub_executor is not None:
            return self._injected_sub_executor

        sub_key = (cfg.get("sub_binance_key") or "").strip()
        sub_secret = (cfg.get("sub_binance_secret") or "").strip()
        main_key = (cfg.get("main_binance_key") or "").strip()

        if not sub_key or not sub_secret:
            if warn_symbol:
                logger.warning(
                    "[ANOMALY_AUTO] Skip LIVE entry for %s: dedicated sub-account API Key/Secret not configured.",
                    warn_symbol,
                )
            return None
        if main_key and sub_key == main_key:
            if warn_symbol:
                logger.warning(
                    "[ANOMALY_AUTO] Skip LIVE entry for %s: sub-account API Key must differ from main account!",
                    warn_symbol,
                )
            return None

        proxy = (
            (cfg.get("proxy") or "").strip()
            or os.environ.get("HTTP_PROXY", "").strip()
            or os.environ.get("HTTPS_PROXY", "").strip()
        )
        fp = (sub_key, sub_secret, proxy)
        if self._sub_executor is not None and self._sub_executor_fp == fp:
            return self._sub_executor

        try:
            ccxt_cfg: Dict[str, Any] = {
                "apiKey": sub_key,
                "secret": sub_secret,
                "options": {"defaultType": "future"},
                "enableRateLimit": True,
                "timeout": 10000,
            }
            if proxy:
                ccxt_cfg["proxies"] = {"http": proxy, "https": proxy}
            ex = ccxt.binance(ccxt_cfg)
            self._sub_executor = Executor(exchange=ex, config={"trading_mode": "live"}, is_paper=False)
            self._sub_executor_fp = fp
            return self._sub_executor
        except Exception as exc:
            logger.error("[ANOMALY_AUTO] Failed to initialize sub-account Binance exchange: %s", exc)
            return None

    def _read_settings(self, env: str = "live") -> dict:
        norm_env = "paper" if str(env or "").strip().lower() == "paper" else "live"
        raw_all = self.config.get_all_cached() if self.config else {}
        raw = extract_env_settings(raw_all, norm_env)

        def _num(key: str, default: float, lo: float, hi: float) -> float:
            try:
                val = float(raw.get(key, default))
                return max(lo, min(hi, val))
            except (TypeError, ValueError):
                return default

        enabled_raw = str(raw.get("anomaly_auto_enabled", "0")).strip().lower()
        enabled = enabled_raw in {"1", "true", "yes", "on"}

        # Strict per-environment notification isolation:
        #   - paper: ONLY paper:telegram_token / paper:telegram_chat_id, NO live TG fallback, NO WeChat PushPlus
        #   - live : live telegram_token / telegram_chat_id + live pushplus_token
        tg_token = (raw.get("telegram_token") or "").strip()
        tg_chat_id = (raw.get("telegram_chat_id") or "").strip()
        pushplus_token = "" if norm_env == "paper" else (raw.get("pushplus_token") or "").strip()
        proxy = (raw.get("http_proxy") or "").strip()

        return {
            "enabled": enabled,
            "mode": norm_env,
            "notional_usdt": _num("anomaly_auto_notional_usdt", 100.0, 10.0, 100000.0),
            "leverage": int(_num("anomaly_auto_leverage", 2, 1, 50)),
            "sl_pct": _num("anomaly_auto_sl_pct", 45.0, 1.0, 95.0),
            "tp_half_pct": _num("anomaly_auto_tp_half_pct", 100.0, 5.0, 2000.0),
            "max_concurrent": int(_num("anomaly_auto_max_concurrent", 8, 1, 50)),
            "sl_cooldown_hours": _num("anomaly_auto_sl_cooldown_hours", 2.0, 0.0, 168.0),
            "vol_spike_ratio": _num("anomaly_auto_vol_spike_ratio", 5.0, 0.0, 500.0),
            "max_pre_24h_amp_pct": _num("anomaly_auto_max_pre_24h_amp_pct", 20.0, 0.0, 500.0),
            "require_breakout_24h": str(raw.get("anomaly_auto_require_breakout_24h", "1")).strip().lower()
            not in {"0", "false", "no", "off"},
            "max_5m_wick_retrace_pct": _num("anomaly_auto_max_5m_wick_retrace_pct", 30.0, 0.0, 95.0),
            "confirm_delay_sec": int(_num("anomaly_auto_confirm_delay_sec", 45, 0, 300)),
            "max_5m_gain_pct": _num("anomaly_auto_max_5m_gain_pct", 100.0, 0.0, 500.0),
            "trail_drawdown_pct": _num("anomaly_auto_trail_drawdown_pct", 25.0, 3.0, 80.0),
            "high_funding_pct": _num("anomaly_auto_high_funding_pct", 0.15, 0.01, 10.0),
            "high_funding_streak": int(_num("anomaly_auto_high_funding_streak", 3, 1, 20)),
            "funding_profit_ratio_pct": _num("anomaly_auto_funding_profit_ratio_pct", 15.0, 1.0, 90.0),
            "stagnation_be_enabled": str(raw.get("anomaly_auto_stagnation_be_enabled", "1")).strip().lower()
            not in {"0", "false", "no", "off"},
            "stagnation_peak_pct": _num("anomaly_auto_stagnation_peak_pct", 20.0, 5.0, 200.0),
            "stagnation_hours": _num("anomaly_auto_stagnation_hours", 2.0, 0.25, 72.0),
            "instant_be_peak_pct": _num("anomaly_auto_instant_be_peak_pct", 30.0, 0.0, 500.0),
            "profit_lock_peak_pct": _num("anomaly_auto_profit_lock_peak_pct", 50.0, 0.0, 500.0),
            "profit_lock_sl_pct": _num("anomaly_auto_profit_lock_sl_pct", 15.0, 1.0, 200.0),
            "blowoff_protect_enabled": str(raw.get("anomaly_auto_blowoff_protect_enabled", "1")).strip().lower()
            not in {"0", "false", "no", "off"},
            "blowoff_min_gain_pct": _num("anomaly_auto_blowoff_min_gain_pct", 10.0, 1.0, 200.0),
            "sub_binance_key": (raw_all.get("anomaly_sub_binance_key") or "").strip() if norm_env == "live" else "",
            "sub_binance_secret": (raw_all.get("anomaly_sub_binance_secret") or "").strip() if norm_env == "live" else "",
            "main_binance_key": (raw_all.get("binance_key") or "").strip() if norm_env == "live" else "",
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
        for sym, task in list(self._pending_confirm_tasks.items()):
            if task and not task.done():
                task.cancel()
        self._pending_confirm_tasks.clear()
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
        self, symbol: str, proxy: Optional[str] = None, force_refresh: bool = False
    ) -> Tuple[Optional[float], Optional[float], Optional[float], Optional[Tuple[float, float]], Optional[float], Optional[float]]:
        """
        Fetch recent 1h (24 bars) & 5m (2 bars) klines to measure:
          - vol_ratio: current 5m quote volume / average 5m quote volume over prior consolidation
          - pre_24h_amp_pct: price amplitude of the prior 22-23h consolidation window
          - pre_24h_max_close: highest 1h close in the prior 22-23h window (hour-boundary safe)
          - cur_5m_hl: (high, low) of the latest 5m impulse window (merges k5m[-2] if k5m[-1] < 60s old)
          - latest_price: fresh close price from k5m[-1]
          - cur_5m_open: open price of the latest 5m impulse window
        """
        now_mono = time.monotonic()
        cached = None if force_refresh else self._kline_cache.get(symbol)
        if cached is not None and (now_mono - cached[0]) < _KLINE_CACHE_TTL_SEC:
            return cached[1], cached[2], cached[3], cached[4], cached[5], cached[6]

        async with self._kline_sem:
            now_mono = time.monotonic()
            cached = None if force_refresh else self._kline_cache.get(symbol)
            if cached is not None and (now_mono - cached[0]) < _KLINE_CACHE_TTL_SEC:
                return cached[1], cached[2], cached[3], cached[4], cached[5], cached[6]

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
                    return None, None, None, None, None, None
                if isinstance(r5m, Exception) or r5m.status_code != 200:
                    return None, None, None, None, None, None

                k1h = r1h.json()
                k5m = r5m.json()
                if not isinstance(k1h, list) or len(k1h) < 6 or not isinstance(k5m, list) or not k5m:
                    return None, None, None, None, None, None

                # Hour-boundary guard: within first 10 min of the hour, exclude last 2 1h bars
                now_utc = datetime.now(timezone.utc)
                exclude_tail = 2 if (now_utc.minute < 10 and len(k1h) >= 8) else 1
                prior_1h = k1h[:-exclude_tail]

                lows = [float(b[3]) for b in prior_1h if float(b[3]) > 0]
                highs = [float(b[2]) for b in prior_1h if float(b[2]) > 0]
                closes = [float(b[4]) for b in prior_1h if float(b[4]) > 0]
                qvols = [float(b[7]) for b in prior_1h]
                if not lows or not highs:
                    return None, None, None, None, None, None

                min_l = min(lows)
                max_h = max(highs)
                pre_24h_amp_pct = round((max_h - min_l) / min_l * 100.0, 2) if min_l > 0 else None
                pre_24h_max_close = max(closes) if closes else None

                avg_5m_qvol = (sum(qvols) / (len(prior_1h) * 12.0)) if prior_1h else 0.0
                cur_5m_qvol = max(float(b[7]) for b in k5m)
                vol_ratio = round(cur_5m_qvol / avg_5m_qvol, 2) if avg_5m_qvol > 0 else None

                latest_5m = k5m[-1]
                latest_open_ms = int(latest_5m[0])
                latest_price = float(latest_5m[4]) if float(latest_5m[4]) > 0 else None
                # If latest 5m bar just rolled over (< 60s old), merge previous 5m bar so rollover wicks aren't missed
                if len(k5m) >= 2 and (time.time() * 1000.0 - latest_open_ms) < 60_000:
                    cur_5m_hl = (
                        max(float(k5m[-2][2]), float(latest_5m[2])),
                        min(float(k5m[-2][3]), float(latest_5m[3])),
                    )
                    cur_5m_open = float(k5m[-2][1]) if float(k5m[-2][1]) > 0 else float(latest_5m[1])
                else:
                    cur_5m_hl = (float(latest_5m[2]), float(latest_5m[3]))
                    cur_5m_open = float(latest_5m[1]) if float(latest_5m[1]) > 0 else None

                store_mono = time.monotonic()
                for k, v in list(self._kline_cache.items()):
                    if (store_mono - v[0]) >= _KLINE_CACHE_TTL_SEC:
                        self._kline_cache.pop(k, None)
                self._kline_cache[symbol] = (
                    store_mono, vol_ratio, pre_24h_amp_pct, pre_24h_max_close, cur_5m_hl, latest_price, cur_5m_open
                )
                return vol_ratio, pre_24h_amp_pct, pre_24h_max_close, cur_5m_hl, latest_price, cur_5m_open
            except Exception as exc:
                logger.debug("Consolidation/volume check failed for %s: %s", symbol, exc)
                return None, None, None, None, None, None

    @staticmethod
    def _passes_entry_filters(
        symbol: str,
        price: float,
        env_cfg: dict,
        vol_ratio: Optional[float],
        pre_24h_amp_pct: Optional[float],
        pre_24h_max_close: Optional[float],
        cur_5m_hl: Optional[Tuple[float, float]],
        cur_5m_open: Optional[float] = None,
    ) -> bool:
        tag = env_cfg["mode"].upper()
        if env_cfg["vol_spike_ratio"] > 0:
            if vol_ratio is None or vol_ratio < env_cfg["vol_spike_ratio"]:
                logger.info(
                    "[ANOMALY_AUTO][%s] Skip %s: vol_ratio=%s < threshold %.1fx",
                    tag, symbol, vol_ratio, env_cfg["vol_spike_ratio"],
                )
                return False
        if env_cfg["max_pre_24h_amp_pct"] > 0:
            if pre_24h_amp_pct is None or pre_24h_amp_pct > env_cfg["max_pre_24h_amp_pct"]:
                logger.info(
                    "[ANOMALY_AUTO][%s] Skip %s: pre_24h_amp=%s%% > max %.1f%% (not low-vol consolidation)",
                    tag, symbol, pre_24h_amp_pct, env_cfg["max_pre_24h_amp_pct"],
                )
                return False
        if env_cfg["require_breakout_24h"] and pre_24h_max_close is not None:
            if price < pre_24h_max_close:
                logger.info(
                    "[ANOMALY_AUTO][%s] Skip %s: price=%s < prior 22-23h max 1h close=%s (downtrend bounce filter)",
                    tag, symbol, _fmt_price(price), _fmt_price(pre_24h_max_close),
                )
                return False
        if env_cfg.get("max_5m_gain_pct", 0.0) > 0 and cur_5m_open is not None and cur_5m_open > 0:
            gain_5m_pct = (price - cur_5m_open) / cur_5m_open * 100.0
            if gain_5m_pct > env_cfg["max_5m_gain_pct"]:
                logger.info(
                    "[ANOMALY_AUTO][%s] Skip %s: 5m gain=+%.1f%% > max %.1f%% (anti-spike chase)",
                    tag, symbol, gain_5m_pct, env_cfg["max_5m_gain_pct"],
                )
                return False
        if env_cfg["max_5m_wick_retrace_pct"] > 0 and cur_5m_hl is not None:
            h5, l5 = cur_5m_hl
            span5 = h5 - l5
            if span5 > 0 and h5 > price:
                wick_pct = (h5 - price) / span5 * 100.0
                if wick_pct > env_cfg["max_5m_wick_retrace_pct"]:
                    logger.info(
                        "[ANOMALY_AUTO][%s] Skip %s: 5m upper wick retrace=%.1f%% > max %.1f%% (h=%s cur=%s)",
                        tag, symbol, wick_pct, env_cfg["max_5m_wick_retrace_pct"], _fmt_price(h5), _fmt_price(price),
                    )
                    return False
        return True

    async def on_anomaly_alert(self, item: dict, suggestion: dict) -> Optional[dict]:
        """Entry hook invoked by MarketAnomalyMonitor after suggestion generation."""
        paper_cfg = self._read_settings("paper")
        live_cfg = self._read_settings("live")
        run_paper = bool(paper_cfg["enabled"])
        run_live = bool(live_cfg["enabled"])
        if not run_paper and not run_live:
            return None

        action = str((suggestion or {}).get("action") or "")
        # Long-only rule: strictly match "顺势轻仓偏多"
        if not action.startswith("顺势轻仓偏多"):
            return None

        symbol = str(item.get("symbol") or "").upper()
        price = float(item.get("price") or 0.0)
        if not symbol or price <= 0:
            return None

        delay_sec = max(
            int(paper_cfg.get("confirm_delay_sec", 45)) if run_paper else 0,
            int(live_cfg.get("confirm_delay_sec", 45)) if run_live else 0,
        )
        if delay_sec > 0:
            existing = self._pending_confirm_tasks.get(symbol)
            if existing is not None and not existing.done():
                return None
            alert_high = max(price, float(item.get("win_high") or price))
            alert_low = min(price, float(item.get("win_low") or price))
            logger.info(
                "[ANOMALY_AUTO] Queued %s for %ds pulse-wick confirmation (alert_p=%s range=[%s,%s])",
                symbol, delay_sec, _fmt_price(price), _fmt_price(alert_low), _fmt_price(alert_high),
            )

            async def _delayed_runner():
                try:
                    await asyncio.sleep(delay_sec)
                    if not self._running:
                        return
                    await self._evaluate_and_open_alert(
                        item, suggestion, force_kline_refresh=True, alert_high=alert_high, alert_low=alert_low
                    )
                except asyncio.CancelledError:
                    pass
                except Exception as exc:
                    logger.warning("[ANOMALY_AUTO] Delayed confirm error for %s: %s", symbol, exc)
                finally:
                    self._pending_confirm_tasks.pop(symbol, None)

            self._pending_confirm_tasks[symbol] = asyncio.create_task(
                _delayed_runner(), name=f"anomaly-confirm-{symbol}"
            )
            return None

        return await self._evaluate_and_open_alert(item, suggestion, force_kline_refresh=False)

    async def _evaluate_and_open_alert(
        self,
        item: dict,
        suggestion: dict,
        *,
        force_kline_refresh: bool = False,
        alert_high: Optional[float] = None,
        alert_low: Optional[float] = None,
    ) -> Optional[dict]:
        paper_cfg = self._read_settings("paper")
        live_cfg = self._read_settings("live")
        run_paper = bool(paper_cfg["enabled"])
        run_live = bool(live_cfg["enabled"])
        if not run_paper and not run_live:
            return None

        symbol = str(item.get("symbol") or "").upper()
        price = float(item.get("price") or 0.0)
        if not symbol or price <= 0:
            return None

        sub_exec: Optional[Executor] = None
        if run_live:
            sub_exec = self._get_sub_executor(live_cfg, warn_symbol=symbol)

        # Fast local DB eligibility check (open mutex, SL cooldown, max concurrent) BEFORE hitting Binance klines REST
        can_paper = (
            await asyncio.to_thread(self._can_open_paper_trade_sync, symbol, paper_cfg)
            if run_paper
            else False
        )
        can_live = (
            await asyncio.to_thread(self._can_open_paper_trade_sync, symbol, live_cfg)
            if (run_live and sub_exec is not None)
            else False
        )
        if not can_paper and not can_live:
            return None

        # Shared single kline fetch for both environments, evaluated independently against each env's thresholds
        vol_ratio: Optional[float] = None
        pre_24h_amp_pct: Optional[float] = None
        pre_24h_max_close: Optional[float] = None
        cur_5m_hl: Optional[Tuple[float, float]] = None
        cur_5m_open: Optional[float] = None

        def _needs_kline(c: dict) -> bool:
            return bool(
                c["vol_spike_ratio"] > 0
                or c["max_pre_24h_amp_pct"] > 0
                or c["require_breakout_24h"]
                or c["max_5m_wick_retrace_pct"] > 0
                or c.get("max_5m_gain_pct", 0.0) > 0
            )

        need_breakout_check = (
            force_kline_refresh
            or (can_paper and _needs_kline(paper_cfg))
            or (can_live and _needs_kline(live_cfg))
        )
        if need_breakout_check:
            proxy = live_cfg.get("proxy") or paper_cfg.get("proxy")
            chk_res = await self._check_consolidation_and_volume_spike(
                symbol, proxy, force_refresh=force_kline_refresh
            )
            fresh_p = None
            if isinstance(chk_res, tuple) and len(chk_res) >= 6:
                vol_ratio, pre_24h_amp_pct, pre_24h_max_close, cur_5m_hl, fresh_p, cur_5m_open = chk_res[:6]
                if fresh_p is not None and fresh_p > 0:
                    price = float(fresh_p)
            elif isinstance(chk_res, tuple) and len(chk_res) >= 5:
                vol_ratio, pre_24h_amp_pct, pre_24h_max_close, cur_5m_hl, fresh_p = chk_res[:5]
                if fresh_p is not None and fresh_p > 0:
                    price = float(fresh_p)
            elif isinstance(chk_res, tuple) and len(chk_res) >= 4:
                vol_ratio, pre_24h_amp_pct, pre_24h_max_close, cur_5m_hl = chk_res[0], chk_res[1], chk_res[2], chk_res[3]
            elif isinstance(chk_res, tuple) and len(chk_res) == 2:
                vol_ratio, pre_24h_amp_pct = chk_res[0], chk_res[1]

            # P2-1: Fail-closed on 45s delayed confirmation if fresh kline/price could not be fetched
            if force_kline_refresh and (fresh_p is None or float(fresh_p) <= 0):
                logger.info("[ANOMALY_AUTO] Skip %s: 45s delayed confirm failed to fetch fresh kline/price (fail-closed)", symbol)
                return None

            # Merge alert-time peak/low into cur_5m_hl so 45s delayed confirm always catches pulse-wick retrace
            if alert_high is not None and alert_low is not None:
                if cur_5m_hl is not None:
                    cur_5m_hl = (max(cur_5m_hl[0], alert_high), min(cur_5m_hl[1], alert_low))
                else:
                    cur_5m_hl = (max(alert_high, price), min(alert_low, price))

            if can_paper and _needs_kline(paper_cfg):
                can_paper = self._passes_entry_filters(
                    symbol, price, paper_cfg, vol_ratio, pre_24h_amp_pct, pre_24h_max_close, cur_5m_hl, cur_5m_open
                )
            if can_live and _needs_kline(live_cfg):
                can_live = self._passes_entry_filters(
                    symbol, price, live_cfg, vol_ratio, pre_24h_amp_pct, pre_24h_max_close, cur_5m_hl, cur_5m_open
                )
            if not can_paper and not can_live:
                return None

        opened_pairs: List[Tuple[dict, dict]] = []
        async with self._entry_lock:
            if can_paper:
                created_paper = await asyncio.to_thread(
                    self._try_open_paper_trade_sync,
                    symbol,
                    price,
                    paper_cfg,
                    vol_ratio,
                    pre_24h_amp_pct,
                    item,
                    suggestion,
                )
                if created_paper:
                    opened_pairs.append((created_paper, paper_cfg))

            if can_live and sub_exec is not None:
                created_live = await asyncio.to_thread(
                    self._try_open_live_trade_sync,
                    symbol,
                    price,
                    live_cfg,
                    sub_exec,
                    vol_ratio,
                    pre_24h_amp_pct,
                    item,
                    suggestion,
                )
                if created_live:
                    opened_pairs.append((created_live, live_cfg))

        for created, env_cfg in opened_pairs:
            entry_p = float(created["entry_price"])
            mode_label = "子账户实盘" if created["mode"] == "live" else "模拟"
            logger.info(
                "[ANOMALY_AUTO] OPENED [%s] LONG %s @ %s notional=%.1fU qty=%.4f SL=%s TP_HALF=%s vol_ratio=%sx pre24h_amp=%s%%",
                created["mode"].upper(),
                symbol,
                _fmt_price(entry_p),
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
                f"开仓价: `{_fmt_price(entry_p)}` | 数量: `{created['initial_qty']:.4f}`\n"
                f"止损位 (-{env_cfg['sl_pct']:.0f}%): `{_fmt_price(created['stop_loss_price'])}`\n"
                f"翻倍出半 (+{env_cfg['tp_half_pct']:.0f}%): `{_fmt_price(created['tp_half_price'])}`\n"
                f"起爆特征: 5m量比 `{vol_ratio if vol_ratio is not None else 'N/A'}x` | 前24h振幅 `{pre_24h_amp_pct if pre_24h_amp_pct is not None else 'N/A'}%`"
            )
            wx_title = f"异动{mode_label}开多: {wx_sym} @ {_fmt_price(entry_p)}"
            wx_content = (
                f"标的: {wx_sym} ({created['mode'].upper()})\n"
                f"仓位: {created['notional_usdt']:.0f} U ({created['leverage']}x)\n"
                f"开仓价: {_fmt_price(entry_p)}\n"
                f"止损: {_fmt_price(created['stop_loss_price'])} | 翻倍出半: {_fmt_price(created['tp_half_price'])}\n"
                f"量比: {vol_ratio}x | 前24h振幅: {pre_24h_amp_pct}%"
            )
            await self._send_notice(env_cfg, tg_msg, wx_title, wx_content)
            await self.broadcast_snapshot(created["mode"])

        return opened_pairs[-1][0] if opened_pairs else None

    @staticmethod
    def _is_eligible_to_open(session: Any, symbol: str, cfg: dict) -> bool:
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
            return False

        # 2. Per-symbol stop-loss / liquidation / losing external-close cooldown (default 2h)
        if cfg["sl_cooldown_hours"] > 0:
            last_sl = (
                session.query(AnomalyTrade)
                .filter(
                    AnomalyTrade.mode == mode,
                    AnomalyTrade.symbol == symbol,
                    AnomalyTrade.status == "closed",
                    or_(
                        AnomalyTrade.close_reason.in_(["stop_loss", "liquidation"]),
                        and_(
                            AnomalyTrade.close_reason == "exchange_closed",
                            AnomalyTrade.realized_pnl < 0,
                        ),
                    ),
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
                    return False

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
            return False
        return True

    def _can_open_paper_trade_sync(self, symbol: str, cfg: dict) -> bool:
        session = SessionLocal()
        try:
            return self._is_eligible_to_open(session, symbol, cfg)
        except Exception as exc:
            logger.debug("[ANOMALY_AUTO] Pre-check open eligibility failed for %s: %s", symbol, exc)
            # Fail-closed for live mode, fail-open to locked check for paper
            return cfg.get("mode") != "live"
        finally:
            session.close()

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
            if not self._is_eligible_to_open(session, symbol, cfg):
                return None
            mode = cfg["mode"]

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
                peak_time=now_utc,
                breakeven_armed=False,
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

    def _try_open_live_trade_sync(
        self,
        symbol: str,
        price: float,
        cfg: dict,
        sub_exec: Executor,
        vol_ratio: Optional[float],
        pre_24h_amp_pct: Optional[float],
        item: dict,
        suggestion: dict,
    ) -> Optional[dict]:
        """Execute a real long entry + protective STOP_MARKET order on the isolated Binance sub-account."""
        check_session = SessionLocal()
        try:
            if not self._is_eligible_to_open(check_session, symbol, cfg):
                return None
        finally:
            check_session.close()

        # Verify sub-account does not already hold an active long position for this symbol on Binance (fail-closed)
        pos = sub_exec.get_position(symbol, direction="long")
        if pos is None:
            logger.warning(
                "[ANOMALY_AUTO] Skip LIVE %s: unable to verify sub-account exchange position (fail-closed)",
                symbol,
            )
            return None
        if pos.get("size", 0.0) > 0:
            logger.warning(
                "[ANOMALY_AUTO] Skip LIVE %s: sub-account already holds exchange long position (size=%s)",
                symbol, pos["size"],
            )
            return None

        # P0-3: Reverse One-Way Mode guard — refuse live LONG if sub-account is not in Hedge Mode and holds an active SHORT
        if not bool(sub_exec._is_hedge_mode()):
            from database import PaperAlphaTrade
            cs2 = SessionLocal()
            try:
                conflict_short = (
                    cs2.query(PaperAlphaTrade)
                    .filter(
                        PaperAlphaTrade.strategy == "blowoff_short",
                        PaperAlphaTrade.mode == "live",
                        PaperAlphaTrade.symbol == symbol,
                        PaperAlphaTrade.status.in_(["open", "half_closed"]),
                    )
                    .first()
                )
            finally:
                cs2.close()
            if conflict_short is not None:
                logger.warning(
                    "[ANOMALY_AUTO] Skip LIVE %s: sub-account is in One-Way Mode and has active live BlowOffShort #%d",
                    symbol, conflict_short.id,
                )
                return None
            pos_short = sub_exec.get_position(symbol, direction="short")
            if pos_short is None or float(pos_short.get("size") or 0.0) > 0:
                logger.warning(
                    "[ANOMALY_AUTO] Skip LIVE %s: sub-account is in One-Way Mode and holds/cannot verify exchange short position",
                    symbol,
                )
                return None
        # Confirmed flat on Binance -> clear any stale pending-orphan marker for this symbol (C-2)
        self._pending_orphan_symbols.pop(symbol, None)

        lev = max(1, int(cfg["leverage"]))
        max_sl = max_anomaly_sl_pct_for_leverage(lev)
        live_sl_pct = float(cfg["sl_pct"])
        if live_sl_pct > max_sl:
            logger.warning(
                "[ANOMALY_AUTO] Clamping LIVE SL %% for %s at %dx isolated margin from %.2f%% -> %.2f%%",
                symbol, lev, live_sl_pct, max_sl,
            )
            live_sl_pct = max_sl

        notional = cfg["notional_usdt"]
        raw_qty = notional / price
        target_sl = price * (1.0 - live_sl_pct / 100.0)
        target_tp_half = price * (1.0 + cfg["tp_half_pct"] / 100.0)

        live_res: Optional[dict] = None
        adopted_orphan = False
        try:
            live_res = sub_exec.open_trade(
                symbol=symbol,
                direction="long",
                entry_price=price,
                stop_loss=target_sl,
                take_profit=target_tp_half,
                quantity=raw_qty,
                leverage=lev,
                is_paper=False,
                margin_mode="isolated",
            )
        except Exception as exc:
            logger.error("[ANOMALY_AUTO] Sub-account LIVE open failed for %s: %s", symbol, exc)
            # M2: Check whether the timed-out/failed order actually created an orphan position on Binance
            post_pos = sub_exec.get_position(symbol, direction="long")
            if post_pos is None:
                time.sleep(0.3)
                post_pos = sub_exec.get_position(symbol, direction="long")

            if post_pos is None:
                self._pending_orphan_symbols[symbol] = time.time()
                record_operation_log(
                    log_type="anomaly_live_orphan_pending",
                    title=f"{symbol} 异动子账户开仓超时待核查",
                    message=f"开仓异常且无法立即查询持仓 ({exc})，已加入后续孤儿仓位自动核查清理队列",
                    level="error",
                    symbol=symbol,
                    mode="live",
                )
                return None

            orphan_qty = float(post_pos.get("size") or 0.0)
            if orphan_qty <= 0:
                record_operation_log(
                    log_type="anomaly_live_open_error",
                    title=f"{symbol} 异动子账户开仓失败",
                    message=f"子账户实盘开多失败（已确认无残留持仓）: {exc}",
                    level="warning",
                    symbol=symbol,
                    mode="live",
                )
                return None

            # Orphan position confirmed (>0): attach protective STOP_MARKET and adopt, or emergency close!
            orphan_entry = float(post_pos.get("entry_price") or price)
            if orphan_entry <= 0:
                orphan_entry = price
            orphan_sl = sub_exec._fmt_price(symbol, orphan_entry * (1.0 - live_sl_pct / 100.0))
            try:
                sl_ord = sub_exec._place_sl_order(symbol, "long", orphan_qty, orphan_sl)
                sl_id_adopted = sl_ord.get("id") if isinstance(sl_ord, dict) else None
                live_res = {
                    "entry_price": orphan_entry,
                    "quantity": orphan_qty,
                    "stop_loss": orphan_sl,
                    "entry_fee": 0.0,
                    "exchange_order_id": None,
                    "sl_order_id": sl_id_adopted,
                    "open_time": datetime.now(timezone.utc),
                }
                adopted_orphan = True
                logger.warning(
                    "[ANOMALY_AUTO] Adopted orphan LIVE position %s qty=%s @ %s with protective SL=%s (sl_oid=%s)",
                    symbol, orphan_qty, orphan_entry, orphan_sl, sl_id_adopted,
                )
            except Exception as sl_exc:
                logger.error(
                    "[ANOMALY_AUTO] Failed to attach SL to orphan LIVE position %s (%s); emergency closing!",
                    symbol, sl_exc,
                )
                sub_exec._emergency_close(symbol, "long", orphan_qty)
                record_operation_log(
                    log_type="anomaly_live_orphan_closed",
                    title=f"{symbol} 孤儿仓位补挂止损失败已紧急平仓",
                    message=f"开仓超时后发现残留多单 qty={orphan_qty}，补挂止损失败 ({sl_exc})，已自动市价平仓",
                    level="error",
                    symbol=symbol,
                    mode="live",
                )
                return None

        actual_entry = float(live_res.get("entry_price") or price)
        actual_qty = float(live_res.get("quantity") or raw_qty)
        actual_sl = float(live_res.get("stop_loss") or target_sl)
        actual_notional = actual_entry * actual_qty
        actual_tp_half = actual_entry * (1.0 + cfg["tp_half_pct"] / 100.0)
        entry_fee = float(live_res.get("entry_fee") or 0.0)
        ex_oid = str(live_res.get("exchange_order_id") or "") or None
        sl_oid = str(live_res.get("sl_order_id") or "") or None
        open_dt = _ensure_utc(live_res.get("open_time")) or datetime.now(timezone.utc)
        note = (
            f"5m振幅 {item.get('amp_pct')}% | 净变动 {item.get('net_change_pct')}% | "
            f"{suggestion.get('action', '')}"
        )

        session = SessionLocal()
        try:
            trade = AnomalyTrade(
                symbol=symbol,
                direction="long",
                mode="live",
                status="open",
                notional_usdt=actual_notional,
                leverage=cfg["leverage"],
                entry_price=actual_entry,
                initial_qty=actual_qty,
                remaining_qty=actual_qty,
                stop_loss_price=actual_sl,
                tp_half_price=actual_tp_half,
                tp_half_done=False,
                tp_half_pnl=0.0,
                peak_price=actual_entry,
                peak_time=open_dt,
                breakeven_armed=False,
                last_price=actual_entry,
                funding_paid=0.0,
                high_funding_streak=0,
                last_funding_ts=open_dt.timestamp(),
                fee_paid=entry_fee,
                realized_pnl=-entry_fee,
                unrealized_pnl=0.0,
                vol_ratio=vol_ratio,
                pre_24h_amp_pct=pre_24h_amp_pct,
                entry_note=note,
                exchange_order_id=ex_oid,
                sl_order_id=sl_oid,
                open_time=open_dt,
            )
            session.add(trade)
            session.commit()
            session.refresh(trade)
            serialized = self.serialize_trade(trade)
        except Exception as db_exc:
            session.rollback()
            logger.critical(
                "[ANOMALY_AUTO] DB persist failed after LIVE open for %s (%s); emergency closing on sub-account!",
                symbol, db_exc,
            )
            if sl_oid:
                sub_exec._cancel_sl_order(symbol, sl_oid)
            sub_exec._emergency_close(symbol, "long", actual_qty)
            return None
        finally:
            session.close()

        record_operation_log(
            log_type="anomaly_live_orphan_adopted" if adopted_orphan else "anomaly_live_open",
            title=(
                f"{symbol} 开仓超时孤儿仓位已自动补损接管"
                if adopted_orphan
                else f"{symbol} 异动子账户实盘开多 (逐仓 {lev}x)"
            ),
            message=(
                f"成交均价: {actual_entry} | 数量: {actual_qty} ({actual_notional:.1f}U, 逐仓 {lev}x) | "
                f"交易所止损: {actual_sl} | 翻倍出半: {_fmt_price(actual_tp_half)}"
            ),
            level="warning" if adopted_orphan else "info",
            symbol=symbol,
            mode="live",
        )
        return serialized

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

    async def _get_live_prices_batch(
        self, symbols: List[str], proxy: Optional[str] = None
    ) -> Dict[str, float]:
        """Resolve live prices via zero-cost memory ticks first, then batch REST fallback."""
        unique_syms = list(dict.fromkeys(s for s in symbols if s))
        if not unique_syms:
            return {}

        prices: Dict[str, float] = {}
        now_ts = time.time()
        if self.anomaly_monitor is not None:
            ticks = getattr(self.anomaly_monitor, "_latest_ticks", None)
            if isinstance(ticks, dict):
                for sym in unique_syms:
                    entry = ticks.get(sym)
                    if entry:
                        p, _qvol, recv_ts = entry
                        if p > 0 and (now_ts - recv_ts) <= 60.0:
                            prices[sym] = float(p)

        missing = [s for s in unique_syms if s not in prices]
        if not missing:
            return prices

        if len(missing) == 1:
            p = await self._get_live_price(missing[0], proxy)
            if p is not None and p > 0:
                prices[missing[0]] = p
            return prices

        # Batch fetch all Binance Futures ticker prices in a single HTTP request
        norm_proxy = _normalize_httpx_proxy(proxy)
        kwargs: Dict[str, Any] = {"timeout": 3.0}
        if norm_proxy:
            kwargs["proxy"] = norm_proxy
        missing_set = set(missing)
        try:
            async with httpx.AsyncClient(**kwargs) as client:
                r = await client.get(FUTURES_TICKER_PRICE_URL)
                if r.status_code == 200:
                    data = r.json()
                    if isinstance(data, list):
                        for item in data:
                            if not isinstance(item, dict):
                                continue
                            sym = str(item.get("symbol") or "").upper()
                            if sym in missing_set:
                                p = float(item.get("price") or 0.0)
                                if p > 0:
                                    prices[sym] = p
        except Exception as exc:
            logger.debug("Batch ticker price fetch failed: %s", exc)

        still_missing = [s for s in missing if s not in prices]
        if still_missing:
            async def _fetch_one(sym: str) -> Tuple[str, Optional[float]]:
                async with self._price_sem:
                    return sym, await self._get_live_price(sym, proxy)

            results = await asyncio.gather(*(_fetch_one(s) for s in still_missing), return_exceptions=True)
            for res in results:
                if isinstance(res, tuple):
                    sym, p = res
                    if p is not None and p > 0:
                        prices[sym] = p
        return prices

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

    @staticmethod
    def _fetch_sub_exchange_long_sizes(sub_exec: Executor, symbols: List[str]) -> Optional[Dict[str, float]]:
        """Batch-query current sub-account long contract sizes on Binance Futures."""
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
                if pos_side == "SHORT":
                    # In Hedge Mode, strictly ignore the SHORT leg (owned by BlowOffShort live engine)
                    continue
                raw_amt = info.get("positionAmt")
                if raw_amt is not None:
                    amt = float(raw_amt)
                else:
                    contracts = float(p.get("contracts") or 0.0)
                    side_s = str(p.get("side") or "").lower()
                    amt = -contracts if side_s == "short" else contracts
                if amt > 0:
                    sizes[p_sym] = abs(amt)
            return sizes
        except Exception as exc:
            logger.debug("[ANOMALY_AUTO] Batch fetch_positions failed: %s", exc)
            return None

    def _reconcile_pending_orphans_sync(self, sub_exec: Executor) -> List[Tuple[str, float]]:
        """M2 fallback: once network recovers, emergency-close any unrecorded orphan positions from timed-out opens."""
        closed_orphans: List[Tuple[str, float]] = []
        for sym in list(self._pending_orphan_symbols.keys()):
            pos = sub_exec.get_position(sym, direction="long")
            if pos is None:
                continue
            self._pending_orphan_symbols.pop(sym, None)
            orphan_qty = float(pos.get("size") or 0.0)
            if orphan_qty <= 0:
                continue
            s = SessionLocal()
            try:
                has_active = (
                    s.query(AnomalyTrade)
                    .filter(
                        AnomalyTrade.mode == "live",
                        AnomalyTrade.symbol == sym,
                        AnomalyTrade.status.in_(["open", "half_closed"]),
                    )
                    .first()
                    is not None
                )
            finally:
                s.close()
            if not has_active:
                sub_exec._cancel_all_open_sl_orders(sym, direction="long")
                sub_exec._emergency_close(sym, "long", orphan_qty)
                record_operation_log(
                    log_type="anomaly_live_orphan_closed",
                    title=f"{sym} 延迟核查发现孤儿仓位已自动平仓",
                    message=f"网络恢复后检测到未入库残留多单 qty={orphan_qty}，已自动市价平仓避免裸露风险",
                    level="error",
                    symbol=sym,
                    mode="live",
                )
                closed_orphans.append((sym, orphan_qty))
        return closed_orphans

    def _verify_and_repair_live_sl_sync(
        self, trade_id: int, eff_price: float, sub_exec: Executor
    ) -> Optional[dict]:
        """M3: Ensure exchange STOP_MARKET exists and matches remaining_qty & stop_loss_price; close after 3 failures."""
        s = SessionLocal()
        try:
            t = s.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status == "closed" or t.mode != "live":
                self._sl_repair_failures.pop(trade_id, None)
                return None
            sym = t.symbol
            rem_qty = float(t.remaining_qty or 0.0)
            sl_price = float(t.stop_loss_price or 0.0)
            sl_oid = t.sl_order_id
        finally:
            s.close()

        if rem_qty <= 0 or sl_price <= 0:
            return None

        rep = sub_exec.verify_or_repair_sl_order(sym, "long", rem_qty, sl_price, sl_oid)
        if rep.get("healthy"):
            self._sl_repair_failures.pop(trade_id, None)
            if rep.get("repaired"):
                s_upd = SessionLocal()
                try:
                    tr = s_upd.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
                    if tr and tr.status != "closed":
                        tr.sl_order_id = rep.get("sl_order_id")
                        tr.stop_loss_price = float(rep.get("stop_loss") or tr.stop_loss_price)
                        s_upd.commit()
                except Exception:
                    s_upd.rollback()
                finally:
                    s_upd.close()
                record_operation_log(
                    log_type="anomaly_live_sl_repaired",
                    title=f"{sym} 异动实盘止损单已自动重挂同步",
                    message=f"异动单 #{trade_id} 止损单已同步为 qty={rem_qty} @ {rep.get('stop_loss')} (oid={rep.get('sl_order_id')})",
                    level="info",
                    symbol=sym,
                    mode="live",
                )
            return None

        fails = self._sl_repair_failures.get(trade_id, 0) + 1
        self._sl_repair_failures[trade_id] = fails
        logger.warning(
            "[ANOMALY_AUTO] Live SL repair failed (%d/%d) for #%d (%s): %s",
            fails, _MAX_SL_REPAIR_FAILURES, trade_id, sym, rep.get("error"),
        )
        if fails >= _MAX_SL_REPAIR_FAILURES:
            self._sl_repair_failures.pop(trade_id, None)
            closed = self._execute_live_close_and_persist(
                trade_id, eff_price, "sl_repair_failed_close", sub_exec
            )
            if closed and not closed.get("_unverified_zero_pos"):
                return {"type": "closed", "trade": closed}
        return None

    async def evaluate_open_positions(self) -> None:
        """Evaluate all active anomaly positions for SL, TP-half, funding-exhaustion, and trailing stop."""
        paper_cfg = self._read_settings("paper")
        live_cfg = self._read_settings("live")
        proxy = live_cfg.get("proxy") or paper_cfg.get("proxy")
        if self._pending_orphan_symbols:
            orphan_exec = self._get_sub_executor(live_cfg)
            if orphan_exec is not None:
                async with self._entry_lock:
                    closed_orphans = await asyncio.to_thread(self._reconcile_pending_orphans_sync, orphan_exec)
                for sym, o_qty in closed_orphans:
                    await self._send_notice(
                        live_cfg,
                        f"⚠️ *异动子账户孤儿仓位已自动平仓*\n币种: `{sym}` | 数量: `{o_qty}`\n原因: 开仓请求超时后网络恢复，检测到未入库多单已自动市价清理",
                        f"异动孤儿仓位清理: {_format_neutral_symbol(sym)}",
                        f"币种: {_format_neutral_symbol(sym)} 数量 {o_qty} 已自动市价平仓",
                    )

        active_rows = await asyncio.to_thread(self._load_active_trades_sync)
        if not active_rows:
            self._last_funding_check.clear()
            self._sl_repair_failures.clear()
            self._unverified_zero_alerted.clear()
            self._trade_locks.clear()
            return

        active_ids = {row["id"] for row in active_rows}
        for cached_id in list(self._last_funding_check.keys()):
            if cached_id not in active_ids:
                self._last_funding_check.pop(cached_id, None)
        for rep_id in list(self._sl_repair_failures.keys()):
            if rep_id not in active_ids:
                self._sl_repair_failures.pop(rep_id, None)
        self._unverified_zero_alerted.intersection_update(active_ids)
        for lock_id in list(self._trade_locks.keys()):
            if lock_id not in active_ids and not self._trade_locks[lock_id].locked():
                self._trade_locks.pop(lock_id, None)

        prices = await self._get_live_prices_batch(
            [row["symbol"] for row in active_rows], proxy
        )

        now_ts = time.time()
        live_rows = [r for r in active_rows if r.get("mode") == "live"]
        sub_exec = self._get_sub_executor(live_cfg) if live_rows else None
        exchange_closed_tids: set[int] = set()
        did_periodic_live_sync = False
        if live_rows and sub_exec is not None:
            near_sl = any(
                (prices.get(r["symbol"]) or 0.0) > 0
                and (prices.get(r["symbol"]) or 0.0) <= r["stop_loss_price"] * 1.02
                for r in live_rows
            )
            if near_sl or (now_ts - self._last_live_pos_sync) >= _LIVE_EXCHANGE_SYNC_INTERVAL_SEC:
                did_periodic_live_sync = True
                self._last_live_pos_sync = now_ts
                live_sizes = await asyncio.to_thread(
                    self._fetch_sub_exchange_long_sizes,
                    sub_exec,
                    [r["symbol"] for r in live_rows],
                )
                if isinstance(live_sizes, dict):
                    for r in live_rows:
                        clean_s = _clean_symbol(r["symbol"])
                        if clean_s in live_sizes:
                            if live_sizes[clean_s] == 0.0:
                                exchange_closed_tids.add(r["id"])
                            else:
                                self._unverified_zero_alerted.discard(r["id"])

        funding_by_tid: Dict[int, List[dict]] = {}
        due_rows: List[dict] = []
        for row in active_rows:
            tid = row["id"]
            row_cfg = live_cfg if row.get("mode") == "live" else paper_cfg
            price = prices.get(row["symbol"])
            if (price is None or price <= 0) and tid not in exchange_closed_tids:
                continue
            eff_price = price if (price is not None and price > 0) else float(row.get("last_price") or 0.0)
            since_ts = float(row.get("last_funding_ts") or 0.0)
            if since_ts <= 0:
                continue
            last_chk = self._last_funding_check.get(tid, 0.0)
            peak_p = max(float(row.get("peak_price") or 0.0), eff_price)
            dd_pct = ((peak_p - eff_price) / peak_p * 100.0) if peak_p > 0 else 0.0
            will_transition = (
                tid in exchange_closed_tids
                or (row["status"] == "open" and (eff_price <= row["stop_loss_price"] or eff_price >= row["tp_half_price"]))
                or (
                    row["status"] == "half_closed"
                    and (
                        eff_price <= row["stop_loss_price"]
                        or dd_pct >= _MOMENTUM_EXHAUSTION_DD_PCT
                        or dd_pct >= row_cfg["trail_drawdown_pct"]
                    )
                )
            )
            if (now_ts - last_chk) >= _FUNDING_CHECK_INTERVAL_SEC or (
                will_transition and (now_ts - last_chk) >= _FUNDING_TRANSITION_MIN_GAP_SEC
            ):
                self._last_funding_check[tid] = now_ts
                due_rows.append(row)

        if due_rows:
            async def _fetch_funding_for_row(r: dict) -> Tuple[int, List[dict]]:
                async with self._funding_sem:
                    evs = await self._fetch_new_funding_events(
                        r["symbol"], float(r.get("last_funding_ts") or 0.0), proxy
                    )
                    return r["id"], evs

            fetched = await asyncio.gather(
                *(_fetch_funding_for_row(r) for r in due_rows),
                return_exceptions=True,
            )
            for item in fetched:
                if isinstance(item, tuple):
                    tid, evs = item
                    funding_by_tid[tid] = evs

        events: List[Tuple[dict, dict]] = []
        touched_modes: set[str] = set()
        for row in active_rows:
            tid = row["id"]
            row_mode = row.get("mode") or "paper"
            row_cfg = live_cfg if row_mode == "live" else paper_cfg
            is_ex_closed = tid in exchange_closed_tids
            price = prices.get(row["symbol"])
            if (price is None or price <= 0) and not is_ex_closed:
                continue
            eff_price = float(price) if (price is not None and price > 0) else float(row.get("last_price") or 0.0)
            if eff_price <= 0:
                continue

            touched_modes.add(row_mode)
            async with self._get_trade_lock(tid):
                if row_mode == "live":
                    if sub_exec is None:
                        continue
                    event = await asyncio.to_thread(
                        self._update_live_trade_sync,
                        tid,
                        eff_price,
                        funding_by_tid.get(tid, []),
                        live_cfg,
                        sub_exec,
                        is_ex_closed,
                    )
                    if (
                        event is None
                        and not is_ex_closed
                        and (did_periodic_live_sync or tid in self._sl_repair_failures)
                    ):
                        event = await asyncio.to_thread(
                            self._verify_and_repair_live_sl_sync,
                            tid,
                            eff_price,
                            sub_exec,
                        )
                else:
                    event = await asyncio.to_thread(
                        self._update_single_trade_sync,
                        tid,
                        eff_price,
                        funding_by_tid.get(tid, []),
                        paper_cfg,
                    )
                milestone_ev = None
                if not (event and event.get("type") == "closed"):
                    milestone_ev = await asyncio.to_thread(self._check_profit_milestone_sync, tid)
            if event:
                if event.get("type") == "closed":
                    self._last_funding_check.pop(tid, None)
                    self._sl_repair_failures.pop(tid, None)
                    self._unverified_zero_alerted.discard(tid)
                    self._trade_locks.pop(tid, None)
                events.append((event, row_cfg))
            if milestone_ev:
                events.append((milestone_ev, row_cfg))

        if events:
            await asyncio.gather(
                *(self._notify_trade_event(ev, ev_cfg) for ev, ev_cfg in events),
                return_exceptions=True,
            )
        for md in touched_modes:
            await self.broadcast_snapshot(md)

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
                    "mode": r.mode,
                    "status": r.status,
                    "last_funding_ts": r.last_funding_ts,
                    "stop_loss_price": float(r.stop_loss_price or 0.0),
                    "tp_half_price": float(r.tp_half_price or 0.0),
                    "peak_price": float(r.peak_price or 0.0),
                    "last_price": float(r.last_price or r.entry_price or 0.0),
                }
                for r in rows
            ]
        finally:
            session.close()

    @staticmethod
    def _apply_funding_events(
        t: AnomalyTrade, funding_events: List[dict], cfg: dict, fallback_price: float
    ) -> None:
        if not funding_events:
            return
        tp_half_dt = _ensure_utc(t.tp_half_time) if (t.tp_half_done and t.tp_half_time) else None
        tp_half_ts = tp_half_dt.timestamp() if tp_half_dt is not None else None
        sorted_events = sorted(funding_events, key=lambda e: int(e.get("fundingTime") or 0))
        for ev in sorted_events:
            ft_ms = int(ev.get("fundingTime") or 0)
            ft_sec = ft_ms / 1000.0
            if ft_sec <= (t.last_funding_ts or 0.0):
                continue
            rate = float(ev.get("fundingRate") or 0.0)
            mp = float(ev.get("markPrice") or fallback_price)
            # Bill against the actual position quantity held at the settlement timestamp
            if tp_half_ts is not None and ft_sec < tp_half_ts:
                settled_qty = float(t.initial_qty)
            else:
                settled_qty = float(t.remaining_qty)
            cost = settled_qty * mp * rate  # positive = long pays
            t.funding_paid = float(t.funding_paid or 0.0) + cost
            t.realized_pnl = float(t.realized_pnl or 0.0) - cost
            t.last_funding_ts = ft_sec
            if (rate * 100.0) >= cfg["high_funding_pct"]:
                t.high_funding_streak = int(t.high_funding_streak or 0) + 1
            else:
                t.high_funding_streak = 0

    def _update_single_trade_sync(
        self, trade_id: int, price: float, funding_events: List[dict], cfg: dict
    ) -> Optional[dict]:
        session = SessionLocal()
        try:
            t = session.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status == "closed":
                return None

            t.last_price = price
            now_utc = datetime.now(timezone.utc)
            if price > t.peak_price:
                t.peak_price = price
                t.peak_time = now_utc

            # Apply any new funding rate settlements with settlement-time quantity accounting
            self._apply_funding_events(t, funding_events, cfg, price)

            t.unrealized_pnl = t.remaining_qty * (price - t.entry_price)
            event_out: Optional[dict] = None

            if t.status == "open":
                # 1. Stop loss (-50% default, or breakeven_stop if stagnation breakeven was armed)
                if price <= t.stop_loss_price:
                    close_fee = t.remaining_qty * price * TAKER_FEE_RATE
                    pnl_gross = t.remaining_qty * (price - t.entry_price)
                    t.fee_paid += close_fee
                    t.realized_pnl += pnl_gross - close_fee
                    t.unrealized_pnl = 0.0
                    t.remaining_qty = 0.0
                    t.exit_price = price
                    t.status = "closed"
                    t.close_reason = "breakeven_stop" if t.breakeven_armed else "stop_loss"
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
                    # Move SL to breakeven (+0.5% buffer), never lowering an already-locked higher SL
                    t.stop_loss_price = max(float(t.stop_loss_price or 0.0), t.entry_price * 1.005)
                    t.breakeven_armed = True
                    event_out = {"type": "tp_half", "trade": self.serialize_trade(t)}
                # 3. Tiered instant breakeven/profit-lock OR stagnation breakeven protection
                else:
                    prot_sl, prot_kind = self._compute_profit_protection_sl(t, price, cfg, now_utc)
                    if prot_sl is not None:
                        t.stop_loss_price = prot_sl
                        t.breakeven_armed = True
                        event_out = {"type": "breakeven_armed", "reason": prot_kind, "trade": self.serialize_trade(t)}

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

    def _check_profit_milestone_sync(self, trade_id: int) -> Optional[dict]:
        """Notify once when an active AnomalyTrade reaches +100% or +200% total net profit."""
        session = SessionLocal()
        try:
            t = session.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status == "closed":
                return None
            notional = float(t.notional_usdt or 100.0)
            if notional <= 0:
                return None
            total_pnl = float(t.realized_pnl or 0.0) + float(t.unrealized_pnl or 0.0)
            pnl_pct = total_pnl / notional * 100.0
            cur_lvl = int(t.profit_notified_level or 0)
            target_lvl = 0
            if pnl_pct >= 200.0 and cur_lvl < 200:
                target_lvl = 200
            elif pnl_pct >= 100.0 and cur_lvl < 100:
                target_lvl = 100
            if target_lvl == 0:
                return None
            t.profit_notified_level = target_lvl
            session.commit()
            serialized = self.serialize_trade(t)
            record_operation_log(
                log_type="anomaly_profit_milestone",
                title=f"{t.symbol} 异动单盈利突破 +{target_lvl}%",
                message=(
                    f"#{t.id} ({t.mode}) 当前总净盈亏 {total_pnl:+.2f} U (+{pnl_pct:.1f}%) | "
                    f"入场 {_fmt_price(t.entry_price)} → 现价 {_fmt_price(t.last_price)}"
                ),
                level="success",
                symbol=t.symbol,
                mode=t.mode or "paper",
            )
            return {
                "type": "profit_milestone",
                "milestone": target_lvl,
                "pnl_pct": round(pnl_pct, 1),
                "trade": serialized,
            }
        except Exception as exc:
            session.rollback()
            logger.debug("[ANOMALY_AUTO] Profit milestone check failed for #%d: %s", trade_id, exc)
            return None
        finally:
            session.close()

    @staticmethod
    def _should_arm_stagnation_breakeven(
        t: AnomalyTrade, price: float, cfg: dict, now_utc: Optional[datetime] = None
    ) -> bool:
        """
        True when an open trade surged >= stagnation_peak_pct (default 20%) and then failed
        to make a new high for >= stagnation_hours (default 2h) while still safely above breakeven.
        """
        if not cfg.get("stagnation_be_enabled", True):
            return False
        if t.status != "open" or bool(t.breakeven_armed):
            return False
        entry = float(t.entry_price or 0.0)
        peak = float(t.peak_price or 0.0)
        if entry <= 0 or peak <= entry:
            return False
        peak_gain_pct = (peak / entry - 1.0) * 100.0
        if peak_gain_pct < float(cfg.get("stagnation_peak_pct", 20.0)):
            return False
        # Require live price at least +1.5% above entry so moving SL to +0.5% won't immediately reject/trigger
        if price < entry * 1.015:
            return False
        ref_dt = _ensure_utc(t.peak_time) or _ensure_utc(t.open_time)
        if ref_dt is None:
            return False
        now = now_utc or datetime.now(timezone.utc)
        elapsed_h = (now - ref_dt).total_seconds() / 3600.0
        return elapsed_h >= float(cfg.get("stagnation_hours", 2.0))

    @staticmethod
    def _compute_profit_protection_sl(
        t: AnomalyTrade, price: float, cfg: dict, now_utc: Optional[datetime] = None
    ) -> Tuple[Optional[float], Optional[str]]:
        """
        Compute stepped SL upgrade for an open trade (strictly ratchet-up only):
          Tier 2 (instant profit lock): peak >= profit_lock_peak_pct (default 50%) -> SL = entry * (1 + profit_lock_sl_pct%)
          Tier 1 (instant breakeven)  : peak >= instant_be_peak_pct (default 30%)  -> SL = entry * 1.005
          Stagnation breakeven        : peak >= 20% + >=2h without new high        -> SL = entry * 1.005
        Returns (target_sl, kind) only if target_sl meaningfully raises current SL and live price is >= target_sl * 1.01.
        """
        if t.status != "open":
            return None, None
        entry = float(t.entry_price or 0.0)
        peak = float(t.peak_price or 0.0)
        cur_sl = float(t.stop_loss_price or 0.0)
        if entry <= 0 or peak <= entry:
            return None, None

        peak_gain_pct = (peak / entry - 1.0) * 100.0
        target_sl: Optional[float] = None
        kind: Optional[str] = None

        # Tier 2: Instant profit-lock (e.g. peak >= +50% -> lock SL at +15%)
        lock_peak = float(cfg.get("profit_lock_peak_pct", 50.0) or 0.0)
        lock_sl_pct = float(cfg.get("profit_lock_sl_pct", 15.0) or 15.0)
        if lock_peak > 0 and peak_gain_pct >= lock_peak:
            cand = entry * (1.0 + lock_sl_pct / 100.0)
            if cand > cur_sl * 1.001 and price >= cand * 1.01:
                target_sl, kind = cand, "profit_lock"

        # Tier 1: Instant breakeven (e.g. peak >= +30% -> lock SL at +0.5%)
        if target_sl is None:
            inst_be = float(cfg.get("instant_be_peak_pct", 30.0) or 0.0)
            if inst_be > 0 and peak_gain_pct >= inst_be:
                cand = entry * 1.005
                if cand > cur_sl * 1.001 and price >= cand * 1.01:
                    target_sl, kind = cand, "instant_breakeven"

        # Fallback: Stagnation breakeven (peak >= 20% + >= 2h flat)
        if target_sl is None and AnomalyAutoTrader._should_arm_stagnation_breakeven(t, price, cfg, now_utc):
            cand = entry * 1.005
            if cand > cur_sl * 1.001:
                target_sl, kind = cand, "stagnation_breakeven"

        return target_sl, kind

    @staticmethod
    def _evaluate_exit_decision(t: AnomalyTrade, price: float, cfg: dict) -> Tuple[Optional[str], Optional[str]]:
        """Determine ('tp_half', None), ('arm_breakeven', kind), ('close', reason), or (None, None)."""
        if t.status == "open":
            if price <= t.stop_loss_price:
                return "close", ("breakeven_stop" if t.breakeven_armed else "stop_loss")
            if price >= t.tp_half_price:
                return "tp_half", None
            prot_sl, prot_kind = AnomalyAutoTrader._compute_profit_protection_sl(t, price, cfg)
            if prot_sl is not None:
                return "arm_breakeven", prot_kind
            return None, None

        if t.status == "half_closed":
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

            if funding_exhausted:
                return "close", "funding_exhaustion_trailing"
            if dd_pct >= cfg["trail_drawdown_pct"] and price > t.stop_loss_price:
                return "close", "trailing_stop"
            if price <= t.stop_loss_price:
                return "close", "breakeven_stop"
        return None, None

    def _execute_live_close_and_persist(
        self,
        trade_id: int,
        price: float,
        reason: str,
        sub_exec: Executor,
        *,
        is_passive_reconcile: bool = False,
        raise_on_exchange_error: bool = False,
    ) -> Optional[dict]:
        """Close (or reconcile already-closed) live sub-account position and update SQLite."""
        s_read = SessionLocal()
        try:
            t = s_read.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status == "closed":
                return None
            leg_open_dt = (
                _ensure_utc(t.tp_half_time)
                if (t.tp_half_done and t.tp_half_time)
                else _ensure_utc(t.open_time)
            )
            recorded_open_fee = 0.0 if t.tp_half_done else float(t.fee_paid or 0.0)
            trade_dict = {
                "id": t.id,
                "symbol": t.symbol,
                "direction": "long",
                "entry_price": float(t.entry_price),
                "stop_loss": float(t.stop_loss_price),
                "quantity": float(t.remaining_qty),
                "is_paper": False,
                "sl_order_id": t.sl_order_id,
                "entry_fee": recorded_open_fee,
                "open_time": leg_open_dt,
                "trailing_active": bool(t.tp_half_done),
                "strict_close_since": bool(t.tp_half_done and t.tp_half_time),
                "skip_entry_fee_recovery": bool(t.tp_half_done),
            }
            tp_half_done = bool(t.tp_half_done)
        finally:
            s_read.close()

        try:
            close_res = sub_exec.close_position(trade_dict, price, reason)
        except Exception as exc:
            rearmed_id = getattr(exc, "rearmed_sl_order_id", None)
            if rearmed_id:
                s_rearm = SessionLocal()
                try:
                    tr = s_rearm.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
                    if tr and tr.status != "closed":
                        tr.sl_order_id = str(rearmed_id)
                        s_rearm.commit()
                except Exception:
                    s_rearm.rollback()
                finally:
                    s_rearm.close()
            logger.error("[ANOMALY_AUTO] Sub-account LIVE close failed for #%d (%s): %s", trade_id, trade_dict["symbol"], exc)
            if raise_on_exchange_error:
                raise
            return None

        # M1: Never fabricate a passive close when exchange position=0 has zero order/fill evidence
        if (
            is_passive_reconcile
            and close_res.get("already_closed_on_exchange")
            and not close_res.get("has_close_evidence")
        ):
            logger.error(
                "[ANOMALY_AUTO] Refusing unverified passive close for #%d (%s): position=0 but no SL trigger or closing fill found!",
                trade_id, trade_dict["symbol"],
            )
            if trade_id not in self._unverified_zero_alerted:
                self._unverified_zero_alerted.add(trade_id)
                record_operation_log(
                    log_type="anomaly_live_reconcile_unverified",
                    title=f"{trade_dict['symbol']} 异动实盘持仓待人工核对",
                    message=(
                        f"异动单 #{trade_id} 子账户查询持仓为 0，但未查到止损单成交或平仓成交记录，"
                        f"已拒绝自动结单以防误判，请核对子账户实际持仓（若确已手动平掉可点击手动平仓同步）"
                    ),
                    level="error",
                    symbol=trade_dict["symbol"],
                    mode="live",
                )
                return {
                    "_unverified_zero_pos": True,
                    "trade_id": trade_id,
                    "symbol": trade_dict["symbol"],
                }
            return None

        s_write = SessionLocal()
        try:
            t = s_write.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status == "closed":
                return None

            actual_exit = float(close_res.get("exit_price") or price)
            leg_net_pnl = float(close_res.get("pnl") or 0.0)
            leg_total_fee = float(close_res.get("fee") or 0.0)

            if tp_half_done:
                t.fee_paid = float(t.fee_paid or 0.0) + leg_total_fee
                t.realized_pnl = float(t.realized_pnl or 0.0) + leg_net_pnl
            else:
                # open_fee was already subtracted at open; add it back before applying close_res["pnl"]
                # (which subtracts final entry_fee + exit_fee, including any recovered entry_fee)
                t.realized_pnl = float(t.realized_pnl or 0.0) + recorded_open_fee + leg_net_pnl
                t.fee_paid = leg_total_fee

            if close_res.get("already_closed_on_exchange"):
                ex_reason = str(close_res.get("close_reason") or "")
                if ex_reason == "liquidation":
                    final_reason = "liquidation"
                elif ex_reason == "exchange_closed":
                    final_reason = "exchange_closed"
                else:
                    final_reason = "breakeven_stop" if (tp_half_done or bool(t.breakeven_armed)) else "stop_loss"
            else:
                final_reason = reason

            t.unrealized_pnl = 0.0
            t.remaining_qty = 0.0
            t.last_price = actual_exit
            if actual_exit > t.peak_price:
                t.peak_price = actual_exit
            t.exit_price = actual_exit
            t.status = "closed"
            t.close_reason = final_reason
            t.close_time = datetime.now(timezone.utc)
            s_write.commit()
            serialized = self.serialize_trade(t)
        except Exception as exc:
            s_write.rollback()
            logger.error("[ANOMALY_AUTO] Persist LIVE close failed for #%d: %s", trade_id, exc)
            return None
        finally:
            s_write.close()

        pnl_val = float(serialized["realized_pnl"])
        record_operation_log(
            log_type="anomaly_live_close",
            title=f"{serialized['symbol']} 异动子账户平仓 ({serialized['close_reason']})",
            message=(
                f"异动单 #{trade_id} 实盘平仓 | 入场: {serialized['entry_price']} | "
                f"出场: {serialized['exit_price']} | 累计净盈亏: {pnl_val:+.2f} U"
            ),
            level="success" if pnl_val >= 0 else "warning",
            symbol=serialized["symbol"],
            mode="live",
        )
        return serialized

    def _update_live_trade_sync(
        self,
        trade_id: int,
        price: float,
        funding_events: List[dict],
        cfg: dict,
        sub_exec: Executor,
        force_exchange_reconcile: bool = False,
    ) -> Optional[dict]:
        """Update a live sub-account anomaly trade without holding DB locks across exchange network calls."""
        session = SessionLocal()
        action_type: Optional[str] = None
        close_reason: Optional[str] = None
        partial_req: Optional[dict] = None
        be_sl: float = 0.0
        try:
            t = session.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
            if not t or t.status == "closed":
                return None

            t.last_price = price
            now_utc = datetime.now(timezone.utc)
            if price > t.peak_price:
                t.peak_price = price
                t.peak_time = now_utc
            self._apply_funding_events(t, funding_events, cfg, price)
            t.unrealized_pnl = t.remaining_qty * (price - t.entry_price)

            if force_exchange_reconcile:
                action_type = "close"
                close_reason = "breakeven_stop" if (t.status == "half_closed" or t.breakeven_armed) else "stop_loss"
            else:
                action_type, close_reason = self._evaluate_exit_decision(t, price, cfg)

            if action_type == "tp_half":
                be_sl = max(float(t.stop_loss_price or 0.0), t.entry_price * 1.005)
                partial_req = {
                    "symbol": t.symbol,
                    "direction": "long",
                    "entry_price": float(t.entry_price),
                    "stop_loss": float(t.stop_loss_price),
                    "quantity": float(t.remaining_qty),
                    "is_paper": False,
                    "sl_order_id": t.sl_order_id,
                }
            elif action_type == "arm_breakeven":
                prot_sl, _ = self._compute_profit_protection_sl(t, price, cfg, now_utc)
                be_sl = prot_sl if prot_sl is not None else max(float(t.stop_loss_price or 0.0), t.entry_price * 1.005)
                partial_req = {
                    "symbol": t.symbol,
                    "quantity": float(t.remaining_qty),
                    "sl_order_id": t.sl_order_id,
                }
            session.commit()
        except Exception as exc:
            session.rollback()
            logger.warning("[ANOMALY_AUTO] Pre-update LIVE trade #%d failed: %s", trade_id, exc)
            return None
        finally:
            session.close()

        if action_type is None:
            return None

        if action_type == "arm_breakeven" and partial_req is not None:
            new_sl_id = None
            sl_ok = False
            actual_be_sl = float(be_sl)
            try:
                upd_res = sub_exec.update_stop_loss(
                    partial_req["symbol"],
                    "long",
                    be_sl,
                    partial_req["quantity"],
                    old_sl_order_id=partial_req.get("sl_order_id"),
                )
                if isinstance(upd_res, dict) and upd_res.get("updated"):
                    sl_ok = True
                    if upd_res.get("sl_order_id"):
                        new_sl_id = str(upd_res["sl_order_id"])
                    if upd_res.get("stop_loss"):
                        actual_be_sl = float(upd_res["stop_loss"])
                else:
                    logger.warning(
                        "[ANOMALY_AUTO] Sub-account LIVE breakeven SL update returned updated=False for #%d (%s): %s",
                        trade_id, partial_req["symbol"], upd_res,
                    )
            except Exception as exc:
                logger.warning(
                    "[ANOMALY_AUTO] Sub-account LIVE breakeven SL update failed for #%d (%s): %s",
                    trade_id, partial_req["symbol"], exc,
                )

            s_be = SessionLocal()
            try:
                t = s_be.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
                if not t or t.status != "open":
                    return None
                t.stop_loss_price = actual_be_sl
                t.breakeven_armed = True
                if sl_ok:
                    if new_sl_id:
                        t.sl_order_id = new_sl_id
                    self._sl_repair_failures.pop(trade_id, None)
                else:
                    self._sl_repair_failures[trade_id] = self._sl_repair_failures.get(trade_id, 0) + 1
                s_be.commit()
                serialized = self.serialize_trade(t)
            except Exception as exc:
                s_be.rollback()
                logger.error("[ANOMALY_AUTO] Persist LIVE breakeven_armed failed for #%d: %s", trade_id, exc)
                return None
            finally:
                s_be.close()

            return {"type": "breakeven_armed", "reason": close_reason, "trade": serialized}

        if action_type == "tp_half" and partial_req is not None:
            try:
                part_res = sub_exec.partial_close_position(
                    partial_req, close_ratio=0.5, new_sl=be_sl, fallback_price=price
                )
            except Exception as exc:
                rearmed_id = getattr(exc, "rearmed_sl_order_id", None)
                if rearmed_id:
                    s_rearm = SessionLocal()
                    try:
                        tr = s_rearm.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
                        if tr and tr.status != "closed":
                            tr.sl_order_id = str(rearmed_id)
                            s_rearm.commit()
                    except Exception:
                        s_rearm.rollback()
                    finally:
                        s_rearm.close()
                logger.error("[ANOMALY_AUTO] Sub-account LIVE tp_half failed for #%d: %s", trade_id, exc)
                return None

            if part_res.get("already_closed_on_exchange"):
                closed = self._execute_live_close_and_persist(
                    trade_id, price, "stop_loss", sub_exec, is_passive_reconcile=True
                )
                if closed and closed.get("_unverified_zero_pos"):
                    return {"type": "unverified_zero_pos", "info": closed}
                return {"type": "closed", "trade": closed} if closed else None

            sl_updated = bool(part_res.get("sl_updated", True))
            s_tp = SessionLocal()
            try:
                t = s_tp.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
                if not t or t.status == "closed":
                    return None
                now_utc = datetime.now(timezone.utc)
                closed_qty = float(part_res.get("closed_qty") or 0.0)
                rem_qty = float(part_res.get("remaining_qty") or 0.0)
                fill_p = float(part_res.get("fill_price") or price)
                part_fee = float(part_res.get("fee") or 0.0)
                half_gross = closed_qty * (fill_p - t.entry_price)
                half_net = half_gross - part_fee

                t.fee_paid = float(t.fee_paid or 0.0) + part_fee
                t.tp_half_done = True
                # Advance tp_half_time by +1s so strict_close_since never re-matches the tp_half fill itself (H-2)
                t.tp_half_time = now_utc + timedelta(seconds=1)
                t.tp_half_pnl = half_net
                t.realized_pnl = float(t.realized_pnl or 0.0) + half_net
                t.remaining_qty = rem_qty
                t.breakeven_armed = True
                # M3: Always persist breakeven SL in DB so local breakeven_stop monitor protects immediately,
                # and schedule exchange SL repair on subsequent ticks if exchange SL update failed.
                t.stop_loss_price = float(part_res.get("stop_loss") or be_sl) if sl_updated else float(be_sl)
                t.sl_order_id = part_res.get("sl_order_id")
                t.last_price = fill_p
                if fill_p > t.peak_price:
                    t.peak_price = fill_p

                if rem_qty <= 0:
                    t.unrealized_pnl = 0.0
                    t.exit_price = fill_p
                    t.status = "closed"
                    t.close_reason = "tp_half_sl_fail_close"
                    t.close_time = now_utc
                    ev_type = "closed"
                    self._sl_repair_failures.pop(trade_id, None)
                else:
                    t.unrealized_pnl = rem_qty * (fill_p - t.entry_price)
                    t.status = "half_closed"
                    ev_type = "breakeven_armed" if part_res.get("unsplittable") else "tp_half"
                    if not sl_updated:
                        self._sl_repair_failures[trade_id] = 1
                        logger.warning(
                            "[ANOMALY_AUTO] Breakeven SL placement failed after tp_half for #%d (%s); "
                            "armed local breakeven SL=%s and queued exchange SL repair.",
                            trade_id, t.symbol, be_sl,
                        )
                    else:
                        self._sl_repair_failures.pop(trade_id, None)

                s_tp.commit()
                serialized = self.serialize_trade(t)
            except Exception as exc:
                s_tp.rollback()
                logger.error("[ANOMALY_AUTO] Persist LIVE tp_half failed for #%d: %s", trade_id, exc)
                return None
            finally:
                s_tp.close()

            record_operation_log(
                log_type="anomaly_live_tp_half",
                title=f"{serialized['symbol']} 异动子账户翻倍平半仓",
                message=(
                    f"异动单 #{trade_id} 翻倍平半仓 @ {serialized['last_price']} | "
                    f"已落袋: {serialized['tp_half_pnl']:+.2f} U | 剩余数量: {serialized['remaining_qty']} | "
                    f"保本止损: {serialized['stop_loss_price']}"
                ),
                level="success",
                symbol=serialized["symbol"],
                mode="live",
            )
            return {"type": ev_type, "trade": serialized}

        if action_type == "close" and close_reason:
            closed = self._execute_live_close_and_persist(
                trade_id,
                price,
                close_reason,
                sub_exec,
                is_passive_reconcile=force_exchange_reconcile,
            )
            if closed and closed.get("_unverified_zero_pos"):
                return {"type": "unverified_zero_pos", "info": closed}
            return {"type": "closed", "trade": closed} if closed else None

        return None

    async def close_trade_manually(self, trade_id: int) -> Optional[dict]:
        """Manually close an open/half_closed anomaly position at current market price."""
        async with self._get_trade_lock(trade_id):
            session = SessionLocal()
            try:
                t = session.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
                if not t or t.status == "closed":
                    self._last_funding_check.pop(trade_id, None)
                    return None
                sym = t.symbol
                trade_mode = t.mode
                fallback_p = t.last_price
                since_ts = float(t.last_funding_ts or 0.0)
            finally:
                session.close()

            cfg = self._read_settings(trade_mode)

            sub_exec: Optional[Executor] = None
            if trade_mode == "live":
                sub_exec = self._get_sub_executor(cfg)
                if sub_exec is None:
                    raise RuntimeError("未配置有效的异动子账户 API Key/Secret，无法执行实盘平仓")

            if since_ts > 0:
                live_p, funding_events = await asyncio.gather(
                    self._get_live_price(sym, cfg.get("proxy")),
                    self._fetch_new_funding_events(sym, since_ts, cfg.get("proxy")),
                )
            else:
                live_p = await self._get_live_price(sym, cfg.get("proxy"))
                funding_events = []
            price = live_p or fallback_p

            if trade_mode == "live" and sub_exec is not None:
                def _do_live_manual_close() -> Optional[dict]:
                    if funding_events:
                        s_f = SessionLocal()
                        try:
                            tr = s_f.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
                            if tr and tr.status != "closed":
                                self._apply_funding_events(tr, funding_events, cfg, price)
                                s_f.commit()
                        except Exception:
                            s_f.rollback()
                        finally:
                            s_f.close()
                    return self._execute_live_close_and_persist(
                        trade_id, price, "manual", sub_exec, raise_on_exchange_error=True
                    )

                result = await asyncio.to_thread(_do_live_manual_close)
                if result is not None:
                    self._last_funding_check.pop(trade_id, None)
                    self._sl_repair_failures.pop(trade_id, None)
                    self._unverified_zero_alerted.discard(trade_id)
                    await self.broadcast_snapshot(result["mode"])
                return result

            def _do_paper_close() -> Optional[dict]:
                s = SessionLocal()
                try:
                    t = s.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
                    if not t or t.status == "closed":
                        return None
                    self._apply_funding_events(t, funding_events, cfg, price)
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

            result = await asyncio.to_thread(_do_paper_close)
            self._last_funding_check.pop(trade_id, None)
            if result is not None:
                await self.broadcast_snapshot(result["mode"])
            return result

    async def _notify_trade_event(self, event: dict, cfg: dict) -> None:
        if event.get("type") == "unverified_zero_pos":
            info = event.get("info") or {}
            sym = info.get("symbol") or "UNKNOWN"
            wx_sym = _format_neutral_symbol(sym)
            tid = info.get("trade_id")
            tg_msg = (
                f"⚠️ *异动子账户持仓异常待核对*\n"
                f"币种: `{sym}` (单号 `#{tid}`)\n"
                f"子账户查询持仓为 0，但未查到止损成交或平仓成交记录，系统已暂停自动结单以防误判，请检查子账户实际仓位。"
            )
            await self._send_notice(cfg, tg_msg, f"异动持仓待核对: {wx_sym}", tg_msg.replace("*", "").replace("`", ""))
            return

        t = event["trade"]
        sym = t["symbol"]
        wx_sym = _format_neutral_symbol(sym)
        if event["type"] == "profit_milestone":
            ms = int(event.get("milestone") or 100)
            pnl_pct = float(event.get("pnl_pct") or t.get("pnl_pct") or ms)
            env_tag = "实盘" if t["mode"] == "live" else "模拟盘"
            logger.info(
                "[ANOMALY_AUTO] PROFIT_MILESTONE +%d%% %s (%s) pnl=%+.2fU (+%.1f%%)",
                ms, sym, t["mode"].upper(), t["total_pnl"], pnl_pct,
            )
            tg_msg = (
                f"🚀 *异动单盈利突破 +{ms}% ({env_tag})*\n"
                f"币种: `{sym}` (#{t['id']}) | 入场 `{_fmt_price(t['entry_price'])}` → 现价 `{_fmt_price(t['last_price'])}`\n"
                f"当前总净盈亏: `+{t['total_pnl']:.2f} U` (`+{pnl_pct:.1f}%`)"
            )
            await self._send_notice(
                cfg, tg_msg, f"异动{env_tag}盈利+{ms}%: {wx_sym}", tg_msg.replace("*", "").replace("`", "")
            )
        elif event["type"] == "breakeven_armed":
            prot_reason = event.get("reason") or "stagnation_breakeven"
            title_map = {
                "profit_lock": "异动单冲高锁利 · 止损已上移至盈利位",
                "instant_breakeven": "异动单冲高即时保本 · 已上移保本止损",
                "stagnation_breakeven": "异动单冲高滞涨 · 已上移保本止损",
            }
            head_title = title_map.get(prot_reason, "异动单已上移保本/锁利止损")
            logger.info(
                "[ANOMALY_AUTO] BREAKEVEN_ARMED (%s) %s (%s) peak=%s cur=%s new_SL=%s",
                prot_reason, sym, t["mode"].upper(), _fmt_price(t["peak_price"]), _fmt_price(t["last_price"]), _fmt_price(t["stop_loss_price"]),
            )
            tg_msg = (
                f"🛡️ *{head_title} ({t['mode'].upper()})*\n"
                f"币种: `{sym}` | 现价: `{_fmt_price(t['last_price'])}` (峰值 `{_fmt_price(t['peak_price'])}`)\n"
                f"止损已上移至: `{_fmt_price(t['stop_loss_price'])}`（保留全仓继续博翻倍）"
            )
            wx_title = f"异动单已锁利: {wx_sym}" if prot_reason == "profit_lock" else f"异动单已保本: {wx_sym}"
            await self._send_notice(cfg, tg_msg, wx_title, tg_msg.replace("*", "").replace("`", ""))
        elif event["type"] == "tp_half":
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
        peak_dt = _ensure_utc(t.peak_time)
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
            "peak_time": peak_dt.isoformat() if peak_dt else None,
            "breakeven_armed": bool(t.breakeven_armed),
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
            "exchange_order_id": t.exchange_order_id,
            "sl_order_id": t.sl_order_id,
            "open_time": open_dt.isoformat() if open_dt else None,
            "close_time": close_dt.isoformat() if close_dt else None,
        }

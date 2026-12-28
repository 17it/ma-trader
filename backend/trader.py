"""
TradingBot — multi-symbol async monitoring loop.

Each symbol runs in its own asyncio.Task aligned to candle-close boundaries.
Strategy signals trigger trade execution (real or paper) via *executor*,
exchange stop-loss synchronization, exchange position reconciliation, and
notifications via *notifier*.
"""

import asyncio
import logging
import math
import queue
import sys
import threading
import time
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional

sys.modules.setdefault("trader", sys.modules[__name__])
sys.modules.setdefault("backend.trader", sys.modules[__name__])

from strategy import (
    BREAKEVEN_BUFFER,
    DEFAULT_COOLDOWN_BARS,
    DEFAULT_FEE_RATE,
    DEFAULT_SLIPPAGE_RATE,
    MAStrategy,
    TRAILING_ACTIVATE_R,
    TRAILING_MA_DEFAULT,
    VALID_STRATEGY_MODES,
    VALID_TRAILING_MAS,
    range_risk_scale,
)
from binance_ws import BinanceWSStreamer
from notifier import build_wechat_close, build_wechat_open

logger = logging.getLogger(__name__)

# Shared cross-bot deduplication cache so dual Paper+Live bots don't emit duplicate signal logs per bar
_RECENT_SIGNAL_EVENTS: Dict[str, tuple] = {}
# Shared per-trade asyncio locks preventing concurrent auto-close and manual-close races
_TRADE_CLOSE_LOCKS: Dict[int, asyncio.Lock] = {}
# Single-consumer batch queue preventing SQLite thread storms at minute bar-close boundaries
_SYSLOG_QUEUE: "queue.SimpleQueue[tuple]" = queue.SimpleQueue()
_SYSLOG_WORKER_LOCK = threading.Lock()
_SYSLOG_WORKER_ACTIVE = False


def get_trade_close_lock(trade_id: Optional[int]) -> asyncio.Lock:
    key = int(trade_id or 0)
    lock = _TRADE_CLOSE_LOCKS.get(key)
    if lock is None:
        if len(_TRADE_CLOSE_LOCKS) > 512:
            for old_k, old_lk in list(_TRADE_CLOSE_LOCKS.items()):
                if not old_lk.locked():
                    _TRADE_CLOSE_LOCKS.pop(old_k, None)
                    if len(_TRADE_CLOSE_LOCKS) <= 256:
                        break
        lock = asyncio.Lock()
        _TRADE_CLOSE_LOCKS[key] = lock
    return lock


def release_trade_close_lock(trade_id: Optional[int]) -> None:
    if not trade_id:
        return
    key = int(trade_id)
    lk = _TRADE_CLOSE_LOCKS.get(key)
    if lk is not None and not lk.locked():
        _TRADE_CLOSE_LOCKS.pop(key, None)


def _drain_syslog_queue() -> None:
    global _SYSLOG_WORKER_ACTIVE
    from database import SystemLog
    from sqlalchemy import text

    try:
        while True:
            batch = []
            try:
                batch.append(_SYSLOG_QUEUE.get_nowait())
            except queue.Empty:
                break
            while len(batch) < 64:
                try:
                    batch.append(_SYSLOG_QUEUE.get_nowait())
                except queue.Empty:
                    break

            by_factory: Dict[object, list] = {}
            for item in batch:
                by_factory.setdefault(item[0], []).append(item[1:])

            for factory, rows in by_factory.items():
                if not callable(factory):
                    continue
                session = factory()
                try:
                    last_entry = None
                    for msg, level, sym, mode in rows:
                        norm_lv = (level or "info").lower()
                        if norm_lv == "danger":
                            norm_lv = "error"
                        if norm_lv not in {"info", "success", "warning", "error"}:
                            norm_lv = "info"
                        last_entry = SystemLog(
                            level=norm_lv,
                            mode=mode,
                            symbol=sym.upper() if sym else None,
                            message=str(msg),
                            created_at=datetime.now(timezone.utc),
                        )
                        session.add(last_entry)
                    session.commit()
                    if last_entry is not None and last_entry.id and (last_entry.id // 200 != (last_entry.id - len(rows)) // 200):
                        session.execute(
                            text("DELETE FROM system_logs WHERE id <= :cutoff"),
                            {"cutoff": last_entry.id - 20_000},
                        )
                        session.commit()
                except Exception:
                    session.rollback()
                finally:
                    session.close()
    finally:
        with _SYSLOG_WORKER_LOCK:
            _SYSLOG_WORKER_ACTIVE = False
        if not _SYSLOG_QUEUE.empty():
            with _SYSLOG_WORKER_LOCK:
                if not _SYSLOG_WORKER_ACTIVE:
                    _SYSLOG_WORKER_ACTIVE = True
                    threading.Thread(target=_drain_syslog_queue, daemon=True, name="syslog-batch-writer").start()

# Maximum polling interval per timeframe (seconds); actual sleep also aligns to bar-close + 2s.
_TF_SECONDS: Dict[str, int] = {
    "1m": 60,
    "3m": 180,
    "5m": 300,
    "15m": 900,
    "30m": 1800,
    "1h": 3600,
    "2h": 7200,
    "4h": 14400,
    "6h": 21600,
    "12h": 43200,
    "1d": 86400,
}

_TF_MAX_POLL: Dict[str, int] = {
    "1m": 15,
    "3m": 25,
    "5m": 30,
    "15m": 45,
    "30m": 60,
    "1h": 60,
}
_DEFAULT_MAX_POLL = 60


def _sleep_until_next_poll(timeframe: str) -> float:
    """
    Compute a sleep duration that wakes up ~2s after the next candle closes
    while still polling periodically for UI MA updates.
    """
    tf_sec = _TF_SECONDS.get(timeframe, 60)
    max_poll = _TF_MAX_POLL.get(timeframe, _DEFAULT_MAX_POLL)
    now = time.time()
    sec_into_bar = now % tf_sec
    to_bar_close = tf_sec - sec_into_bar + 2.0
    return max(2.0, min(float(max_poll), to_bar_close))


def _to_utc_ts(val) -> float:
    """Convert naive/aware datetime, pandas Timestamp, ISO string, or numeric epoch to UTC seconds."""
    if val is None:
        return 0.0
    if isinstance(val, (int, float)):
        v = float(val)
        return v / 1000.0 if v > 1e11 else v
    if hasattr(val, "timestamp"):
        if getattr(val, "tzinfo", None) is None and isinstance(val, datetime):
            return val.replace(tzinfo=timezone.utc).timestamp()
        return float(val.timestamp())
    try:
        dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return 0.0


def _config_signature(cfg) -> tuple:
    return (
        getattr(cfg, "timeframe", "1m"),
        getattr(cfg, "htf_timeframe", "15m"),
        getattr(cfg, "confirm_candles", 2),
        getattr(cfg, "leverage", 5),
        getattr(cfg, "risk_per_trade", 0.01),
        getattr(cfg, "rr_ratio", 1.5),
        getattr(cfg, "trailing_activate_r", TRAILING_ACTIVATE_R),
        getattr(cfg, "breakeven_buffer", BREAKEVEN_BUFFER),
        getattr(cfg, "trailing_ma", TRAILING_MA_DEFAULT),
    )


STRATEGY_MODE_NAMES: Dict[str, str] = {
    "balanced": "方案A(高胜率均衡)",
    "breakout": "方案B(单边爆发)",
    "classic": "经典多均线",
    "ribbon": "方案C(双均线贴线)",
}
STRATEGY_SHORT_NAMES: Dict[str, str] = {
    "balanced": "方案A",
    "breakout": "方案B",
    "classic": "经典",
    "ribbon": "方案C",
}
_LAST_MA_BROADCAST: Dict[str, tuple] = {}


class TradingBot:
    """Manages concurrent monitoring of multiple trading symbols."""

    def __init__(
        self,
        db_session_factory,
        data_feed,
        executor,
        notifier,
        ws_streamer: Optional[BinanceWSStreamer] = None,
        is_paper: Optional[bool] = None,
        fixed_strategy_mode: Optional[str] = None,
        ai_advisor=None,
        anomaly_monitor=None,
    ):
        self.db_session_factory = db_session_factory
        self.data_feed = data_feed
        self.executor = executor
        self.notifier = notifier
        self.ai_advisor = ai_advisor
        self.anomaly_monitor = anomaly_monitor
        if is_paper is not None:
            self.is_paper = bool(is_paper)
        elif executor is not None and hasattr(executor, "is_paper"):
            self.is_paper = bool(executor.is_paper)
        else:
            self.is_paper = True

        self.fixed_strategy_mode: Optional[str] = (
            MAStrategy.normalize_mode(fixed_strategy_mode) if fixed_strategy_mode else None
        )
        self.running: bool = False
        self._started_at: Optional[float] = None
        self.last_known_equity: Optional[float] = None
        self.strategy_mode: str = self.fixed_strategy_mode or "balanced"
        self.cooldown_bars: int = DEFAULT_COOLDOWN_BARS
        self.cooldown_until_ts: Dict[str, float] = {}
        self.cooldown_last_dir: Dict[str, str] = {}
        self.strategies: Dict[str, MAStrategy] = {}
        self.positions: Dict[str, dict] = {}
        self.confirm_counts: Dict[str, int] = {}
        self.ws_callbacks: List[Callable[[dict], None]] = []

        self._tasks: Dict[str, asyncio.Task] = {}
        self._config_sigs: Dict[str, tuple] = {}
        self._exit_task: Optional[asyncio.Task] = None
        self._exit_cycle_count: int = 0

        if ws_streamer is not None:
            self.ws_streamer = ws_streamer
            self._owns_ws_streamer = False
        else:
            self.ws_streamer = BinanceWSStreamer()
            self.ws_streamer.register_callback(lambda msg: self.broadcast(msg))
            self._owns_ws_streamer = True
        if hasattr(self.data_feed, "set_ws_streamer"):
            self.data_feed.set_ws_streamer(self.ws_streamer)

    def _mode_display_label(self) -> str:
        if self.is_paper:
            short = STRATEGY_SHORT_NAMES.get(self.strategy_mode, self.strategy_mode)
            return f"模拟·{short}"
        return "实盘交易"

    def _scope_paper_query(self, query, trade_cls):
        """When running as a pinned strategy paper bot, isolate trades to its own strategy_mode."""
        if not self.is_paper or not self.fixed_strategy_mode:
            return query
        from sqlalchemy import or_
        if self.fixed_strategy_mode == "balanced":
            return query.filter(
                or_(trade_cls.strategy_mode == "balanced", trade_cls.strategy_mode.is_(None))
            )
        return query.filter(trade_cls.strategy_mode == self.fixed_strategy_mode)

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------
    async def start(self):
        """Load enabled symbol configs from DB and start monitoring tasks."""
        if self.running:
            logger.warning("TradingBot.start() called while already running")
            return

        self.running = True
        self._started_at = time.time()
        self._load_global_strategy_settings()
        status_key = "paper_running" if self.is_paper else "live_running"
        status_msg = {"type": "bot_status", "running": True, status_key: True}
        if self.is_paper and self.fixed_strategy_mode:
            status_msg["paper_mode"] = self.fixed_strategy_mode
            status_msg["paper_mode_running"] = True
        self.broadcast(status_msg)
        tag = self._mode_display_label()
        self.broadcast({
            "type": "log",
            "level": "info",
            "message": f"[{tag}] Bot started · 策略: {STRATEGY_MODE_NAMES.get(self.strategy_mode, self.strategy_mode)} (冷却 {self.cooldown_bars} 根K线)",
        })

        symbol_configs = self._load_symbol_configs()
        htf_by_symbol = {c.symbol: getattr(c, "htf_timeframe", "15m") for c in symbol_configs}
        rr_by_symbol = {c.symbol: getattr(c, "rr_ratio", 1.5) for c in symbol_configs}
        trail_r_by_symbol = {
            c.symbol: float(getattr(c, "trailing_activate_r", None) or TRAILING_ACTIVATE_R)
            for c in symbol_configs
        }
        be_buf_by_symbol = {
            c.symbol: float(
                getattr(c, "breakeven_buffer")
                if getattr(c, "breakeven_buffer", None) is not None
                else BREAKEVEN_BUFFER
            )
            for c in symbol_configs
        }
        trail_ma_by_symbol = {
            c.symbol: str(getattr(c, "trailing_ma", None) or TRAILING_MA_DEFAULT).lower()
            for c in symbol_configs
        }

        active_symbols = [c.symbol for c in symbol_configs if getattr(c, "symbol", None)]
        all_ws_symbols = self._load_all_enabled_symbols() or active_symbols
        if not getattr(self.ws_streamer, "_running", False):
            self.ws_streamer.start(all_ws_symbols)
        else:
            self.ws_streamer.update_symbols(all_ws_symbols)

        try:
            from database import record_operation_log
            mode_str = "paper" if self.is_paper else "live"
            mode_label = self._mode_display_label()
            syms_label = ", ".join(active_symbols) if active_symbols else "无"
            record_operation_log(
                log_type="start",
                title=f"系统启动 ({mode_label})",
                message=f"交易系统已启动（{mode_label}），监控交易对：{syms_label}",
                level="info",
                mode=mode_str,
            )
            self.broadcast({"type": "operation_log"})
        except Exception:
            pass

        # Restore open trades from DB into memory (scoped by is_paper and fixed_strategy_mode)
        try:
            from database import Trade
            session = self.db_session_factory()
            try:
                open_q = session.query(Trade).filter(
                    Trade.status == "open",
                    Trade.is_paper == self.is_paper,
                    Trade.archive_id.is_(None),
                )
                open_trades = self._scope_paper_query(open_q, Trade).all()
                for ot in open_trades:
                    saved_risk = getattr(ot, "initial_risk", None)
                    if not saved_risk or saved_risk <= 0:
                        if (ot.direction == "long" and ot.stop_loss < ot.entry_price) or (
                            ot.direction == "short" and ot.stop_loss > ot.entry_price
                        ):
                            saved_risk = abs(ot.entry_price - ot.stop_loss)
                        else:
                            sym_rr = rr_by_symbol.get(ot.symbol, 1.5)
                            if sym_rr and sym_rr > 0 and ot.take_profit and abs(ot.take_profit - ot.entry_price) > 0:
                                saved_risk = abs(ot.take_profit - ot.entry_price) / sym_rr
                            else:
                                saved_risk = ot.entry_price * 0.003
                    self.positions[ot.symbol] = {
                        "id": ot.id,
                        "symbol": ot.symbol,
                        "direction": ot.direction,
                        "entry_price": ot.entry_price,
                        "stop_loss": ot.stop_loss,
                        "take_profit": ot.take_profit,
                        "quantity": ot.quantity,
                        "status": "open",
                        "is_paper": ot.is_paper,
                        "open_time": ot.open_time,
                        "timeframe": ot.timeframe or "1m",
                        "htf_timeframe": htf_by_symbol.get(ot.symbol, "15m"),
                        "exchange_order_id": getattr(ot, "exchange_order_id", None),
                        "sl_order_id": getattr(ot, "sl_order_id", None),
                        "trailing_active": bool(getattr(ot, "trailing_active", False)),
                        "trailing_activated_at": getattr(ot, "trailing_activated_at", None),
                        "best_price": (
                            float(ot.best_price)
                            if getattr(ot, "best_price", None) and float(ot.best_price) > 0
                            else float(ot.entry_price)
                        ),
                        "needs_best_backfill": getattr(ot, "best_price", None) is None,
                        "risk_r": saved_risk,
                        "trailing_activate_r": (
                            float(ot.trailing_activate_r)
                            if getattr(ot, "trailing_activate_r", None) is not None
                            else trail_r_by_symbol.get(ot.symbol, TRAILING_ACTIVATE_R)
                        ),
                        "breakeven_buffer": (
                            float(ot.breakeven_buffer)
                            if getattr(ot, "breakeven_buffer", None) is not None
                            else be_buf_by_symbol.get(ot.symbol, BREAKEVEN_BUFFER)
                        ),
                        "trailing_ma": (
                            str(ot.trailing_ma).lower()
                            if getattr(ot, "trailing_ma", None)
                            else trail_ma_by_symbol.get(ot.symbol, TRAILING_MA_DEFAULT)
                        ),
                        "strategy_mode": (
                            str(ot.strategy_mode).lower()
                            if getattr(ot, "strategy_mode", None)
                            else self.strategy_mode
                        ),
                        "entry_fee": float(getattr(ot, "fee", 0.0) or 0.0),
                    }
                if open_trades:
                    logger.info("Restored %d open trades from database into memory", len(open_trades))

                # Restore remaining post-close cooldown across restarts (fixes V2-B3)
                if self.cooldown_bars > 0 and self.strategy_mode != "classic":
                    closed_q = session.query(Trade).filter(
                        Trade.status == "closed",
                        Trade.is_paper == self.is_paper,
                        Trade.close_time.isnot(None),
                        Trade.archive_id.is_(None),
                    )
                    recent_closed = (
                        self._scope_paper_query(closed_q, Trade)
                        .order_by(Trade.close_time.desc())
                        .limit(50)
                        .all()
                    )
                    seen_syms = set()
                    for ct in recent_closed:
                        if ct.symbol in seen_syms:
                            continue
                        seen_syms.add(ct.symbol)
                        self.register_close_cooldown(
                            ct.symbol, ct.timeframe, close_dt=ct.close_time, direction=ct.direction
                        )
            finally:
                session.close()
        except Exception as exc:
            logger.warning("Failed to restore open trades on start: %s", exc)

        for config in symbol_configs:
            await self._start_symbol(config)

        self._exit_task = asyncio.create_task(self._exit_monitor(), name="exit-monitor")
        logger.info("TradingBot started with %d symbols (is_paper=%s)", len(symbol_configs), self.is_paper)

    async def stop(self):
        """Cancel all monitoring tasks and mark bot as stopped."""
        self.running = False
        self._started_at = None

        if getattr(self, "_owns_ws_streamer", True):
            await self.ws_streamer.stop()

        for sym, task in list(self._tasks.items()):
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._tasks.clear()
        self._config_sigs.clear()

        if self._exit_task:
            self._exit_task.cancel()
            try:
                await self._exit_task
            except asyncio.CancelledError:
                pass
            self._exit_task = None

        tag = self._mode_display_label()
        if self.is_paper and self.fixed_strategy_mode:
            self.broadcast({
                "type": "bot_status",
                "paper_mode": self.fixed_strategy_mode,
                "paper_mode_running": False,
            })
        else:
            status_key = "paper_running" if self.is_paper else "live_running"
            self.broadcast({"type": "bot_status", status_key: False})
        self.broadcast({"type": "log", "level": "info", "message": f"[{tag}] Bot stopped"})
        try:
            from database import record_operation_log
            mode_str = "paper" if self.is_paper else "live"
            record_operation_log(
                log_type="stop",
                title=f"系统停止 ({tag})",
                message=f"交易系统已停止（{tag}）",
                level="warning",
                mode=mode_str,
            )
            self.broadcast({"type": "operation_log"})
        except Exception:
            pass
        logger.info("TradingBot stopped (is_paper=%s, mode=%s)", self.is_paper, self.strategy_mode)

    # ------------------------------------------------------------------
    # Symbol management
    # ------------------------------------------------------------------
    def _load_global_strategy_settings(self) -> None:
        """Load strategy_mode (unless pinned) and cooldown_bars from DB settings (env-scoped)."""
        try:
            from database import SettingModel
            session = self.db_session_factory()
            try:
                keys = (
                    ["paper:strategy_mode", "paper:cooldown_bars", "strategy_mode", "cooldown_bars"]
                    if self.is_paper
                    else ["strategy_mode", "cooldown_bars"]
                )
                rows = session.query(SettingModel).filter(SettingModel.key.in_(keys)).all()
                kv = {r.key: (r.value or "").strip() for r in rows}
                if self.fixed_strategy_mode:
                    self.strategy_mode = self.fixed_strategy_mode
                else:
                    mode = (kv.get("paper:strategy_mode") if self.is_paper else kv.get("strategy_mode") or "").lower()
                    if not mode and self.is_paper:
                        mode = kv.get("strategy_mode", "").lower()
                    if mode in VALID_STRATEGY_MODES:
                        self.strategy_mode = mode
                raw_cd = (kv.get("paper:cooldown_bars") if self.is_paper else kv.get("cooldown_bars")) or ""
                if raw_cd == "" and self.is_paper:
                    raw_cd = kv.get("cooldown_bars", "")
                if raw_cd != "":
                    self.cooldown_bars = max(0, min(500, int(float(raw_cd))))
            finally:
                session.close()
        except Exception as exc:
            logger.debug("Using default strategy settings: %s", exc)

    def update_strategy_settings(self, strategy_mode: str, cooldown_bars) -> None:
        """Hot-reload global strategy_mode (for unpinned/live bots) and cooldown_bars."""
        norm_mode = str(strategy_mode or "").strip().lower()
        mode_changed = False
        if not self.fixed_strategy_mode and norm_mode in VALID_STRATEGY_MODES and norm_mode != self.strategy_mode:
            self.strategy_mode = norm_mode
            mode_changed = True
            for sym, st in self.strategies.items():
                st.set_strategy_mode(norm_mode)
                self.confirm_counts[sym] = 0
        try:
            if cooldown_bars is not None and str(cooldown_bars).strip() != "":
                self.cooldown_bars = max(0, min(500, int(float(cooldown_bars))))
        except Exception:
            pass
        if mode_changed and self.running:
            self.broadcast({
                "type": "log",
                "level": "info",
                "message": f"⚙️ 已热切换策略模式为: {STRATEGY_MODE_NAMES.get(self.strategy_mode, self.strategy_mode)} (平仓冷却 {self.cooldown_bars} 根K线)",
            })

    def register_close_cooldown(
        self,
        symbol: str,
        timeframe: Optional[str] = None,
        close_dt: Optional[datetime] = None,
        direction: Optional[str] = None,
    ) -> None:
        """Record post-close cooldown expiry for *symbol* (shared by auto-close, manual-close, and restart)."""
        if direction:
            self.cooldown_last_dir[symbol] = str(direction).lower()
        if self.cooldown_bars <= 0 or self.strategy_mode == "classic":
            return
        base_ts = _to_utc_ts(close_dt) if close_dt is not None else time.time()
        tf_sec = _TF_SECONDS.get(timeframe or "1m", 60)
        until_ts = base_ts + self.cooldown_bars * tf_sec
        if until_ts > time.time():
            self.cooldown_until_ts[symbol] = max(self.cooldown_until_ts.get(symbol, 0.0), until_ts)

    async def _start_symbol(self, config):
        symbol = config.symbol
        if symbol not in self.strategies:
            self.strategies[symbol] = MAStrategy(strategy_mode=self.strategy_mode)
            self.confirm_counts[symbol] = 0
        else:
            self.strategies[symbol].set_strategy_mode(self.strategy_mode)
        self._config_sigs[symbol] = _config_signature(config)
        task = asyncio.create_task(
            self._monitor_symbol(config), name=f"monitor-{symbol}"
        )
        self._tasks[symbol] = task
        logger.info("Monitoring started for %s", symbol)

    def _load_symbol_configs(self) -> list:
        """Load enabled SymbolConfig rows for this bot's environment (live vs paper)."""
        try:
            try:
                from backend.database import SymbolConfig
            except ImportError:
                from database import SymbolConfig
            session = self.db_session_factory()
            try:
                rows = (
                    session.query(SymbolConfig)
                    .filter_by(enabled=True, is_paper=bool(self.is_paper))
                    .all()
                )
                for r in rows:
                    session.expunge(r)
                return rows
            finally:
                session.close()
        except Exception as exc:
            logger.error("Failed to load symbol configs: %s", exc)
            return []

    def _load_all_enabled_symbols(self) -> list:
        """Return deduplicated union of enabled symbols across live & paper for shared WS."""
        try:
            try:
                from backend.database import SymbolConfig
            except ImportError:
                from database import SymbolConfig
            session = self.db_session_factory()
            try:
                rows = session.query(SymbolConfig.symbol).filter_by(enabled=True).distinct().all()
                return sorted({r[0] for r in rows if r and r[0]})
            finally:
                session.close()
        except Exception:
            return []

    async def reload_symbols(self):
        """Hot-reload enabled symbols without resetting untouched symbols' confirmation state."""
        if not self.running:
            return
        symbol_configs = self._load_symbol_configs()
        desired = {c.symbol: c for c in symbol_configs}

        # Stop removed or disabled symbols
        for sym in list(self._tasks.keys()):
            if sym not in desired:
                task = self._tasks.pop(sym)
                self._config_sigs.pop(sym, None)
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
                logger.info("Hot-reload: stopped monitoring %s", sym)

        # Start newly enabled symbols, or restart ONLY those whose config actually changed
        for sym, cfg in desired.items():
            new_sig = _config_signature(cfg)
            if sym not in self._tasks:
                await self._start_symbol(cfg)
            elif self._config_sigs.get(sym) != new_sig:
                old_task = self._tasks.pop(sym)
                old_task.cancel()
                try:
                    await old_task
                except asyncio.CancelledError:
                    pass
                await self._start_symbol(cfg)
                logger.info("Hot-reload: restarted %s with updated config", sym)

        all_ws_symbols = self._load_all_enabled_symbols() or list(desired.keys())
        self.ws_streamer.update_symbols(all_ws_symbols)
        logger.info("Hot-reload completed: active symbols = %s", list(desired.keys()))

    # ------------------------------------------------------------------
    # Per-symbol monitoring loop
    # ------------------------------------------------------------------
    async def _monitor_symbol(self, symbol_config):
        """
        Infinite loop for one symbol:
            pull K-lines → run strategy on newly closed bar → handle signal → sleep aligned to bar close.
        """
        symbol: str = symbol_config.symbol
        timeframe: str = getattr(symbol_config, "timeframe", "1m")
        htf_timeframe: str = getattr(symbol_config, "htf_timeframe", "15m")
        confirm_candles: int = getattr(symbol_config, "confirm_candles", 2)

        strategy: MAStrategy = self.strategies[symbol]
        last_closed_bar_ts = None
        first_cycle = True

        while self.running:
            try:
                df_1m = await asyncio.to_thread(self.data_feed.get_ohlcv, symbol, timeframe, 200)
                df_htf = await asyncio.to_thread(self.data_feed.get_ohlcv, symbol, htf_timeframe, 250)
                price = await asyncio.to_thread(self.data_feed.get_ticker, symbol)

                if df_1m is None or df_1m.empty or len(df_1m) < 3:
                    logger.warning("No data for %s, skipping cycle", symbol)
                    await asyncio.sleep(_sleep_until_next_poll(timeframe))
                    continue

                df_1m_ma = strategy.calculate_ma(df_1m)
                last = df_1m_ma.iloc[-1]
                ma7 = round(float(last["ma7"]), 4)
                ma25 = round(float(last["ma25"]), 4)
                ma60 = round(float(last["ma60"]), 4)
                close = round(float(last["close"]), 4)

                direction_str = strategy.check_alignment(df_1m_ma)
                direction_label = (
                    "long_aligned" if direction_str == "long"
                    else "short_aligned" if direction_str == "short"
                    else "neutral"
                )
                ma_fp = (ma7, ma25, ma60, close, direction_label)
                ma_cache_key = (self.is_paper, timeframe, symbol)
                if len(_LAST_MA_BROADCAST) > 256:
                    _LAST_MA_BROADCAST.clear()
                if _LAST_MA_BROADCAST.get(ma_cache_key) != ma_fp:
                    _LAST_MA_BROADCAST[ma_cache_key] = ma_fp
                    if price is not None:
                        self.broadcast({"type": "ticker", "symbol": symbol, "price": price})
                    self.broadcast({
                        "type": "ma_update",
                        "symbol": symbol,
                        "timeframe": timeframe,
                        "is_paper": self.is_paper,
                        "mode": "paper" if self.is_paper else "live",
                        "ma7": ma7,
                        "ma25": ma25,
                        "ma60": ma60,
                        "close": close,
                        "direction": direction_label,
                    })

                # Evaluate strictly on newly closed bars (drop the forming last bar on BOTH LTF and HTF!)
                closed_df = df_1m_ma.iloc[:-1].copy()
                closed_htf = df_htf.iloc[:-1].copy() if (df_htf is not None and len(df_htf) >= 2) else df_htf
                closed_candle_ts = closed_df.iloc[-1]["timestamp"]
                sig_event_key = f"{'paper' if self.is_paper else 'live'}:{self.strategy_mode}:{symbol}"

                if first_cycle:
                    last_closed_bar_ts = closed_candle_ts
                    first_cycle = False
                elif last_closed_bar_ts != closed_candle_ts:
                    last_closed_bar_ts = closed_candle_ts
                    signal = strategy.get_signal(
                        closed_df, closed_htf, confirm_candles, strategy_mode=self.strategy_mode
                    )

                    if signal is None:
                        _RECENT_SIGNAL_EVENTS.pop(sig_event_key, None)
                        if self.confirm_counts.get(symbol, 0) != 0:
                            self.confirm_counts[symbol] = 0
                            self.broadcast({
                                "type": "signal_reset",
                                "symbol": symbol,
                                "strategy_mode": self.strategy_mode,
                                "is_paper": self.is_paper,
                                "mode": "paper" if self.is_paper else "live",
                            })
                    elif signal.get("pending"):
                        self.confirm_counts[symbol] = signal["confirm"]
                        pending_reason = signal.get("pending_reason")
                        is_full_confirm_hold = (
                            int(signal.get("confirm", 0)) >= int(signal.get("max_confirm", 2))
                            and bool(pending_reason)
                        )
                        sig_fp = (
                            "held" if is_full_confirm_hold else str(closed_candle_ts),
                            signal["direction"],
                            signal["confirm"],
                            signal["max_confirm"],
                            pending_reason,
                            bool(signal.get("blocked_by_wick")),
                        )
                        if _RECENT_SIGNAL_EVENTS.get(sig_event_key) != sig_fp:
                            _RECENT_SIGNAL_EVENTS[sig_event_key] = sig_fp
                            self.broadcast({
                                "type": "signal",
                                "symbol": symbol,
                                "strategy_mode": self.strategy_mode,
                                "is_paper": self.is_paper,
                                "direction": signal["direction"],
                                "confirm": signal["confirm"],
                                "max_confirm": signal["max_confirm"],
                                "pending": True,
                                "pending_reason": pending_reason,
                                "blocked_by_wick": bool(signal.get("blocked_by_wick")),
                            })
                    else:
                        self.confirm_counts[symbol] = signal["confirm"]
                        if len(_RECENT_SIGNAL_EVENTS) > 200:
                            _RECENT_SIGNAL_EVENTS.clear()
                        raw_in_cd = (symbol not in self.positions) and (time.time() < self.cooldown_until_ts.get(symbol, 0.0))
                        last_cd_dir = self.cooldown_last_dir.get(symbol)
                        exempt_rev_cd = bool(
                            signal.get("fast_momentum") and last_cd_dir and signal["direction"] != last_cd_dir
                        )
                        in_cd = raw_in_cd and not exempt_rev_cd
                        rem_min = max(1, int((self.cooldown_until_ts[symbol] - time.time()) / 60)) if in_cd else 0
                        sig_fp = (
                            str(closed_candle_ts),
                            signal["direction"],
                            signal["confirm"],
                            bool(signal.get("blocked_by_wick")),
                            in_cd,
                            bool(signal.get("fast_momentum")),
                        )
                        if _RECENT_SIGNAL_EVENTS.get(sig_event_key) != sig_fp:
                            _RECENT_SIGNAL_EVENTS[sig_event_key] = sig_fp
                            self.broadcast({
                                "type": "signal",
                                "symbol": symbol,
                                "strategy_mode": self.strategy_mode,
                                "is_paper": self.is_paper,
                                "direction": signal["direction"],
                                "confirm": signal["confirm"],
                                "max_confirm": signal["max_confirm"],
                                "blocked_by_wick": bool(signal.get("blocked_by_wick")),
                                "fast_momentum": bool(signal.get("fast_momentum")),
                                "cooldown_left_min": rem_min,
                            })
                        if symbol not in self.positions:
                            if in_cd:
                                logger.info("[%s] Signal skipped due to post-close cooldown (%dm left)", symbol, rem_min)
                            else:
                                await self._handle_signal(symbol, signal, closed_df, symbol_config, closed_htf=closed_htf)
                            if symbol in self.positions:
                                strategy.reset()
                                self.confirm_counts[symbol] = 0

            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("Error in _monitor_symbol(%s): %s", symbol, exc, exc_info=True)
                self.broadcast({
                    "type": "log",
                    "level": "error",
                    "message": f"[{symbol}] monitor error: {exc}",
                })

            await asyncio.sleep(_sleep_until_next_poll(timeframe))

    def _is_daily_loss_exceeded(self, session, is_paper: bool, base_balance: float) -> bool:
        """Return True if today's realized loss exceeds max_daily_loss % of base_balance."""
        try:
            from database import Trade, SettingModel

            loss_key = "paper:max_daily_loss" if is_paper else "max_daily_loss"
            row = session.query(SettingModel).filter(SettingModel.key == loss_key).first()
            if row is None and is_paper:
                row = session.query(SettingModel).filter(SettingModel.key == "max_daily_loss").first()
            max_pct = float(row.value) if row and row.value else 5.0
            if max_pct <= 0:
                return False
            if max_pct <= 0.5:
                max_pct *= 100.0

            today_start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
            closed_q = session.query(Trade).filter(
                Trade.status == "closed",
                Trade.is_paper == is_paper,
                Trade.close_time >= today_start,
                Trade.archive_id.is_(None),
            )
            closed_today = self._scope_paper_query(closed_q, Trade).all()
            today_pnl = sum(t.pnl or 0.0 for t in closed_today)
            max_loss_amount = base_balance * (max_pct / 100.0)
            if today_pnl <= -max_loss_amount:
                logger.warning(
                    "Daily loss limit reached: today_pnl=%.2f <= -%.2f (%.1f%% of %.2f)",
                    today_pnl, max_loss_amount, max_pct, base_balance,
                )
                return True
        except Exception as exc:
            logger.warning("Daily loss check error: %s", exc)
        return False

    # ------------------------------------------------------------------
    # Signal handling → open trade
    # ------------------------------------------------------------------
    async def _handle_signal(self, symbol: str, signal: dict, df, config, closed_htf=None):
        """Open a trade when a confirmed signal arrives."""
        direction = signal["direction"]
        last = df.iloc[-1]
        ticker_price = await asyncio.to_thread(self.data_feed.get_ticker, symbol)
        entry_price = float(ticker_price) if ticker_price and ticker_price > 0 else float(last["close"])
        ma7 = float(last["ma7"])
        ma25 = float(last["ma25"])
        ma60 = float(last["ma60"])

        leverage = getattr(config, "leverage", 5)
        risk_pct = getattr(config, "risk_per_trade", 0.01)
        rr = getattr(config, "rr_ratio", 1.5)
        trailing_activate_r = float(
            getattr(config, "trailing_activate_r")
            if getattr(config, "trailing_activate_r", None) is not None
            else TRAILING_ACTIVATE_R
        )
        breakeven_buffer = float(
            getattr(config, "breakeven_buffer")
            if getattr(config, "breakeven_buffer", None) is not None
            else BREAKEVEN_BUFFER
        )
        trailing_ma = str(getattr(config, "trailing_ma", None) or TRAILING_MA_DEFAULT).lower()
        if trailing_ma not in VALID_TRAILING_MAS:
            trailing_ma = TRAILING_MA_DEFAULT

        cur_mode = MAStrategy.normalize_mode(self.strategy_mode)
        htf_atr14 = math.nan
        htf_ma60 = math.nan
        if closed_htf is not None and not closed_htf.empty:
            st_ref = self.strategies.get(symbol) or MAStrategy(strategy_mode=cur_mode)
            htf_calc = st_ref.calculate_ma(closed_htf)
            htf_last = htf_calc.iloc[-1]
            htf_atr14 = float(htf_last["atr14"])
            htf_ma60 = float(htf_last["ma60"])

        stop_loss, take_profit, sl_distance = MAStrategy.compute_mode_sl_tp(
            direction=direction,
            entry_price=entry_price,
            ma60=ma60,
            candle_low=float(last["low"]),
            candle_high=float(last["high"]),
            rr_ratio=rr,
            strategy_mode=cur_mode,
            htf_atr14=htf_atr14,
            htf_ma60=htf_ma60,
            fast_momentum=bool(signal.get("fast_momentum")),
            ltf_atr14=float(last["atr14"]) if "atr14" in last else math.nan,
            ma25=ma25,
        )
        if sl_distance <= 0:
            return

        is_paper = self.is_paper
        free_margin: Optional[float] = None

        if is_paper:
            from database import get_paper_equity
            balance = get_paper_equity(strategy_mode=self.fixed_strategy_mode)
        else:
            funds = None
            if hasattr(self.data_feed, "get_account_funds"):
                res_f = await asyncio.to_thread(self.data_feed.get_account_funds)
                if isinstance(res_f, dict) and "equity" in res_f:
                    funds = res_f
            if funds is not None:
                balance = float(funds.get("equity") or 0.0)
                free_margin = float(funds.get("free") if funds.get("free") is not None else balance)
            else:
                balance = await asyncio.to_thread(self.data_feed.get_account_balance)
            if balance is None or balance <= 0 or (free_margin is not None and free_margin <= 0):
                msg = f"[{symbol}] 实盘权益或可用保证金不足（equity={balance}, free={free_margin}），已中止开仓"
                logger.error(msg)
                self.broadcast({"type": "log", "level": "error", "message": msg})
                return
            self.last_known_equity = float(balance)

        # Range-regime throttle (balanced only): halve risk when trailing-24h range < 3.5% (choppy market). Fail-open.
        if cur_mode == "balanced":
            try:
                df_24h = await asyncio.to_thread(self.data_feed.get_ohlcv, symbol, "5m", 288)
                if df_24h is not None and not df_24h.empty:
                    r_scale = range_risk_scale(
                        float(df_24h["high"].max()), float(df_24h["low"].min()), float(df_24h["close"].iloc[-1]),
                        bars=len(df_24h), expected_bars=288,
                    )
                    if r_scale < 1.0:
                        risk_pct = risk_pct * r_scale
                        self.broadcast({
                            "type": "log", "level": "info",
                            "message": f"[{symbol}] 24h 波幅 <3.5%（震荡行情），本单风险降为 {r_scale:.0%}",
                        })
            except Exception as exc:  # never block an entry on this helper
                logger.warning("[%s] range risk throttle skipped: %s", symbol, exc)

        quantity = MAStrategy.calc_position_size(
            capital=balance,
            risk_pct=risk_pct,
            entry_price=entry_price,
            sl_distance=sl_distance,
            leverage=leverage,
            free_margin=free_margin,
        )
        if quantity <= 0:
            return

        try:
            from database import Trade
            session = self.db_session_factory()
            try:
                if self._is_daily_loss_exceeded(session, is_paper, balance):
                    msg = f"🛑 [{symbol}] 已触发每日最大亏损风控阈值，暂停开仓"
                    self.broadcast({"type": "log", "level": "warning", "message": msg})
                    return

                # Optional AI Entry Review (SenseNova / OpenAI-compatible, Fail-Open)
                ai_note = ""
                if self.ai_advisor is not None and self.ai_advisor.is_ready():
                    ai_snap = await self._build_ai_entry_snapshot(
                        symbol=symbol,
                        direction=direction,
                        entry_price=entry_price,
                        stop_loss=stop_loss,
                        df=df,
                        closed_htf=closed_htf,
                        signal=signal,
                    )
                    verdict = await self.ai_advisor.review_entry(ai_snap)
                    if not verdict.get("skipped"):
                        conf_pct = int(round(float(verdict.get("confidence") or 0.0) * 100))
                        ai_reason = verdict.get("reason") or ""
                        lat_ms = verdict.get("latency_ms", 0)
                        dir_cn = "做多" if direction == "long" else "做空"
                        mode_tag_ai = f"PAPER·{STRATEGY_SHORT_NAMES.get(self.strategy_mode, self.strategy_mode)}" if is_paper else "LIVE"
                        if self.ai_advisor.should_block_entry(verdict):
                            try:
                                try:
                                    from backend.database import record_operation_log
                                except ImportError:
                                    from database import record_operation_log
                                strat_sfx = f" ({STRATEGY_SHORT_NAMES.get(self.strategy_mode, self.strategy_mode)})" if is_paper else ""
                                record_operation_log(
                                    log_type="ai_reject",
                                    title=f"🤖 {symbol} AI拦截{dir_cn}开仓{strat_sfx}",
                                    message=f"置信度: {conf_pct}% | 耗时: {lat_ms}ms | 参考价: {entry_price} | 理由: {ai_reason}",
                                    level="warning",
                                    symbol=symbol,
                                    mode="paper" if is_paper else "live",
                                    db=session,
                                )
                                self.broadcast({"type": "operation_log"})
                            except Exception:
                                pass
                            block_msg = (
                                f"🤖🚫 [{symbol}] AI拦截{dir_cn}开仓 [{mode_tag_ai}]\n"
                                f"参考价: {entry_price} | 置信度: {conf_pct}% ({lat_ms}ms)\n"
                                f"理由: {ai_reason}"
                            )
                            self.broadcast({"type": "log", "level": "warning", "message": block_msg})
                            # Send Telegram ONLY (no wechat_title/wechat_content -> never consumes WeChat quota)
                            if self.notifier:
                                self.notifier.send_nowait(block_msg, parse_mode=None)
                            return
                        ai_tag = "影子拦截" if verdict.get("decision") == "reject" else "通过"
                        ai_note = f" | AI:{ai_tag}({conf_pct}% {ai_reason})"
                        self.broadcast({
                            "type": "log",
                            "level": "info",
                            "message": f"🤖 [{symbol}] AI开仓复核({self.ai_advisor.mode}): {verdict.get('decision')} {conf_pct}% ({lat_ms}ms) - {ai_reason}",
                        })

                exchange_order_id = None
                sl_order_id = None
                entry_fee = 0.0
                if self.executor is not None:
                    result = await asyncio.to_thread(
                        self.executor.open_trade,
                        symbol=symbol,
                        direction=direction,
                        entry_price=entry_price,
                        stop_loss=stop_loss,
                        take_profit=take_profit,
                        quantity=quantity,
                        leverage=leverage,
                        is_paper=is_paper,
                    )
                    if isinstance(result, dict):
                        is_paper = bool(result.get("is_paper", is_paper))
                        entry_price = float(result.get("entry_price") or entry_price)
                        # Sync exchange-precision quantity and stop_loss back to DB (fixes T3)
                        if result.get("quantity") and float(result["quantity"]) > 0:
                            quantity = float(result["quantity"])
                        if result.get("stop_loss") and float(result["stop_loss"]) > 0:
                            stop_loss = float(result["stop_loss"])
                        exchange_order_id = result.get("exchange_order_id")
                        sl_order_id = result.get("sl_order_id")
                        entry_fee = float(result.get("entry_fee") or 0.0)

                        # Recompute actual 1R distance & TP from actual fill price and formatted SL (only when SL is on valid side)
                        valid_side = (direction == "long" and stop_loss < entry_price) or (
                            direction == "short" and stop_loss > entry_price
                        )
                        actual_r = abs(entry_price - stop_loss) if valid_side else sl_distance
                        if actual_r > 0:
                            sl_distance = actual_r
                            take_profit = (
                                entry_price + sl_distance * rr
                                if direction == "long"
                                else entry_price - sl_distance * rr
                            )

                trade = Trade(
                    symbol=symbol,
                    direction=direction,
                    entry_price=entry_price,
                    stop_loss=stop_loss,
                    take_profit=take_profit,
                    quantity=quantity,
                    status="open",
                    is_paper=is_paper,
                    open_time=datetime.now(timezone.utc),
                    timeframe=getattr(config, "timeframe", "1m"),
                    confirm_count=signal["confirm"],
                    ma7_at_entry=ma7,
                    ma25_at_entry=ma25,
                    ma60_at_entry=ma60,
                    exchange_order_id=exchange_order_id,
                    sl_order_id=sl_order_id,
                    trailing_active=False,
                    best_price=entry_price,
                    initial_risk=sl_distance,
                    trailing_activate_r=trailing_activate_r,
                    breakeven_buffer=breakeven_buffer,
                    trailing_ma=trailing_ma,
                    strategy_mode=cur_mode,
                    fee=round(entry_fee, 6),
                )
                session.add(trade)
                session.commit()
                session.refresh(trade)

                self.positions[symbol] = {
                    "id": trade.id,
                    "symbol": trade.symbol,
                    "direction": trade.direction,
                    "entry_price": trade.entry_price,
                    "stop_loss": trade.stop_loss,
                    "take_profit": trade.take_profit,
                    "quantity": trade.quantity,
                    "status": "open",
                    "is_paper": trade.is_paper,
                    "open_time": trade.open_time,
                    "timeframe": getattr(config, "timeframe", "1m"),
                    "htf_timeframe": getattr(config, "htf_timeframe", "15m"),
                    "exchange_order_id": exchange_order_id,
                    "sl_order_id": sl_order_id,
                    "trailing_active": False,
                    "trailing_activated_at": None,
                    "best_price": trade.entry_price,
                    "risk_r": sl_distance,
                    "trailing_activate_r": trailing_activate_r,
                    "breakeven_buffer": breakeven_buffer,
                    "trailing_ma": trailing_ma,
                    "strategy_mode": cur_mode,
                    "entry_fee": entry_fee,
                }
                if cur_mode == "ribbon" and symbol in self.strategies:
                    self.strategies[symbol].mark_ribbon_traded(direction)

                trade_dict = {
                    "id": trade.id,
                    "symbol": trade.symbol,
                    "direction": trade.direction,
                    "entry_price": trade.entry_price,
                    "stop_loss": trade.stop_loss,
                    "take_profit": trade.take_profit,
                    "quantity": trade.quantity,
                    "is_paper": trade.is_paper,
                    "strategy_mode": cur_mode,
                    "open_time": trade.open_time.isoformat(),
                }
                self.broadcast({"type": "trade_opened", "trade": trade_dict})

                mode_tag_str = f"PAPER·{STRATEGY_SHORT_NAMES.get(cur_mode, cur_mode)}" if is_paper else "LIVE"
                regime_map = {"surge_continuation": "单边中继", "v_reversal": "V反切换"}
                regime_cn = regime_map.get(signal.get("htf_regime") or "", "")
                regime_tag = f" [{regime_cn}]" if regime_cn else ""
                msg = (
                    f"🟢 {symbol} {'LONG' if direction == 'long' else 'SHORT'} opened\n"
                    f"Entry: {entry_price}  SL: {stop_loss:.4f}  TP: {take_profit:.4f}\n"
                    f"Qty: {quantity}  [{mode_tag_str}]{regime_tag}"
                )
                try:
                    try:
                        from backend.database import record_operation_log
                    except ImportError:
                        from database import record_operation_log
                    dir_label = "做多" if direction == "long" else "做空"
                    strat_suffix = f" ({STRATEGY_SHORT_NAMES.get(cur_mode, cur_mode)})" if is_paper else ""
                    record_operation_log(
                        log_type="open",
                        title=f"{symbol} {dir_label}开仓{strat_suffix}{regime_tag}",
                        message=f"入场价: {entry_price} | 止损: {stop_loss:.4f} | 止盈: {take_profit:.4f} | 数量: {quantity}{ai_note}",
                        level="info",
                        symbol=symbol,
                        mode="paper" if is_paper else "live",
                        db=session,
                    )
                    self.broadcast({"type": "operation_log"})
                except Exception:
                    pass
                self.broadcast({"type": "log", "level": "info", "message": msg})
                if self.notifier:
                    try:
                        wx_t = wx_c = None
                        if not is_paper:
                            wx_t, wx_c = build_wechat_open(
                                symbol, direction, entry_price, f"{stop_loss:.4f}", f"{take_profit:.4f}",
                                getattr(config, "timeframe", "1m"), signal.get("confirm", "?"),
                            )
                        # R1/R2: non-blocking; live opens also go to WeChat (PushPlus)
                        self.notifier.send_nowait(msg, parse_mode=None, wechat_title=wx_t, wechat_content=wx_c)
                    except Exception as exc:
                        logger.warning("Open notification dispatch failed: %s", exc)

            finally:
                session.close()

        except Exception as exc:
            logger.error("_handle_signal(%s) failed: %s", symbol, exc, exc_info=True)
            self.broadcast({
                "type": "log",
                "level": "error",
                "message": f"[{symbol}] open trade error: {exc}",
            })
            if self.notifier and not is_paper:
                try:
                    await self.notifier.notify_error(f"[{symbol}] 实盘开仓失败: {exc}", wechat=True)
                except Exception:
                    pass

    # ------------------------------------------------------------------
    # Exit monitoring + live exchange position reconciliation
    # ------------------------------------------------------------------
    async def _exit_monitor(self):
        """Background task that checks open positions every 15 seconds."""
        while self.running:
            try:
                self._exit_cycle_count += 1
                await self._check_exits()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("_exit_monitor error: %s", exc, exc_info=True)
            await asyncio.sleep(15)

    async def _sync_exchange_sl(self, symbol: str, pos: dict, new_sl: float) -> float:
        """
        In live mode, move the resting exchange STOP_MARKET order to match *new_sl*
        and update pos['sl_order_id']. Returns the resulting stop_loss price.
        """
        if pos.get("is_paper", True) or self.executor is None:
            return new_sl
        if not hasattr(self.executor, "update_stop_loss"):
            return new_sl
        res = await asyncio.to_thread(
            self.executor.update_stop_loss,
            symbol,
            pos["direction"],
            new_sl,
            pos["quantity"],
            pos.get("sl_order_id"),
        )
        if isinstance(res, dict) and res.get("updated"):
            pos["sl_order_id"] = res.get("sl_order_id")
            return float(res.get("stop_loss") or new_sl)
        # V2-T2: NEVER overwrite local/DB stop_loss when exchange SL placement failed — preserve old SL so next cycle retries!
        old_sl = float(pos.get("stop_loss") or new_sl)
        err_detail = res.get("error") if isinstance(res, dict) else "unknown"
        logger.warning("[LIVE] _sync_exchange_sl failed for %s (target=%s, keeping=%s): %s", symbol, new_sl, old_sl, err_detail)
        self.broadcast({
            "type": "log",
            "level": "warning",
            "symbol": symbol,
            "message": f"⚠️ [{symbol}] 交易所移动止损同步未成功，保留原止损 {old_sl:.4f}，将在下轮自动重试",
        })
        return old_sl

    async def _reconcile_live_position(self, symbol: str, pos: dict, fallback_price: Optional[float]) -> bool:
        """
        Verify a live position still exists on the exchange.
        - If partially reduced externally, syncs pos['quantity'], DB quantity, and exchange SL qty.
        - If already closed (size == 0, e.g. SL filled), reconciles DB & memory using Algo SL fill
          and returns True so the caller skips further checks.
        """
        if pos.get("is_paper", True) or self.executor is None or not hasattr(self.executor, "get_position"):
            return False
        try:
            ex_pos = await asyncio.to_thread(self.executor.get_position, symbol, pos.get("direction"))
        except TypeError:
            ex_pos = await asyncio.to_thread(self.executor.get_position, symbol)
        if ex_pos is None:
            return False

        if ex_pos["size"] > 0:
            local_qty = float(pos.get("quantity") or 0.0)
            if local_qty > 0 and abs(ex_pos["size"] - local_qty) / local_qty > 0.001:
                new_qty = float(ex_pos["size"])
                logger.info(
                    "[LIVE] Reconciled partial size change for %s: %s -> %s",
                    symbol, local_qty, new_qty,
                )
                pos["quantity"] = new_qty
                try:
                    from database import Trade
                    session = self.db_session_factory()
                    try:
                        session.query(Trade).filter_by(id=pos["id"], status="open").update({"quantity": new_qty})
                        session.commit()
                    finally:
                        session.close()
                except Exception as exc:
                    logger.warning("Failed to persist reconciled quantity for %s: %s", symbol, exc)
                if pos.get("stop_loss"):
                    await self._sync_exchange_sl(symbol, pos, float(pos["stop_loss"]))
                    self._persist_trailing_update(
                        pos["id"], float(pos["stop_loss"]), bool(pos.get("trailing_active", False)), pos.get("sl_order_id")
                    )
            return False

        # Exchange reports 0 position — check if our Algo SL order was filled & reconcile exact Binance userTrades
        fill_price = fallback_price or pos["stop_loss"]
        close_reason = "exchange_closed"
        exit_fee = 0.0
        exact_realized_pnl = None
        sl_order_id = pos.get("sl_order_id")
        if sl_order_id and hasattr(self.executor, "fetch_order_fill"):
            try:
                sl_order = await asyncio.to_thread(self.executor.fetch_order_fill, symbol, sl_order_id, True)
            except TypeError:
                sl_order = await asyncio.to_thread(self.executor.fetch_order_fill, symbol, sl_order_id)
            if isinstance(sl_order, dict):
                status_s = str(sl_order.get("status") or "").lower()
                avg = float(sl_order.get("average") or sl_order.get("price") or 0.0)
                if avg > 0:
                    fill_price = avg
                if hasattr(self.executor, "_resolve_order_fee"):
                    exit_fee = float(self.executor._resolve_order_fee(symbol, sl_order) or 0.0)
                if status_s in {"closed", "filled", "triggered"}:
                    if pos.get("trailing_active"):
                        close_reason = "trailing_stop"
                    elif (pos["direction"] == "long" and pos["stop_loss"] > pos["entry_price"]) or (
                        pos["direction"] == "short" and pos["stop_loss"] < pos["entry_price"]
                    ):
                        close_reason = "profit_lock_stop"
                    else:
                        close_reason = "stop_loss"

        # Authoritative Binance userTrades lookup (recovers exact market fill price, exit commission & missing entry fee)
        if hasattr(self.executor, "fetch_position_close_fills"):
            open_ts_ms = int(_to_utc_ts(pos.get("open_time")) * 1000)
            if open_ts_ms > 0:
                fill_info = await asyncio.to_thread(
                    self.executor.fetch_position_close_fills,
                    symbol,
                    pos.get("direction", "long"),
                    open_ts_ms,
                    float(pos.get("quantity") or 0.0),
                )
                if isinstance(fill_info, dict):
                    if fill_info.get("exit_price", 0) > 0:
                        fill_price = float(fill_info["exit_price"])
                    if fill_info.get("exit_fee", 0) > 0:
                        exit_fee = float(fill_info["exit_fee"])
                    if fill_info.get("realized_pnl") is not None:
                        exact_realized_pnl = float(fill_info["realized_pnl"])
                    if float(pos.get("entry_fee") or 0.0) <= 0 and fill_info.get("entry_fee", 0) > 0:
                        pos["entry_fee"] = float(fill_info["entry_fee"])

        # A3-P2: Clean up any residual resting reduceOnly SL orders even on the skip_exchange_order reconciliation path
        if sl_order_id and hasattr(self.executor, "_cancel_sl_order"):
            await asyncio.to_thread(self.executor._cancel_sl_order, symbol, sl_order_id)
        if hasattr(self.executor, "_cancel_all_open_sl_orders"):
            try:
                await asyncio.to_thread(self.executor._cancel_all_open_sl_orders, symbol, pos.get("direction"))
            except TypeError:
                await asyncio.to_thread(self.executor._cancel_all_open_sl_orders, symbol)

        logger.info(
            "[LIVE] Reconciled %s: exchange position is 0; marking trade #%s closed (%s @ %s, exit_fee=%.4f)",
            symbol, pos.get("id"), close_reason, fill_price, exit_fee,
        )
        await self._close_trade(
            symbol,
            pos,
            close_reason,
            float(fill_price),
            skip_exchange_order=True,
            extra_exit_fee=exit_fee,
            exact_realized_pnl=exact_realized_pnl,
        )
        return True

    async def _check_exits(self):
        """Check all open positions for exit conditions and keep live exchange SL synced."""
        for symbol, pos in list(self.positions.items()):
            try:
                direction = pos["direction"]
                entry_price = float(pos["entry_price"])
                stop_loss = float(pos["stop_loss"])
                take_profit = float(pos["take_profit"])
                open_time = pos["open_time"]
                timeframe = pos.get("timeframe", "1m")
                trailing_active = bool(pos.get("trailing_active", False))
                risk_r = float(pos.get("risk_r") or 0.0)
                if risk_r <= 0:
                    risk_r = abs(entry_price - stop_loss) if (
                        (direction == "long" and stop_loss < entry_price)
                        or (direction == "short" and stop_loss > entry_price)
                    ) else max(entry_price * 0.003, abs(take_profit - entry_price) / 1.5 if take_profit else 0.0)
                    pos["risk_r"] = risk_r

                price = await asyncio.to_thread(self.data_feed.get_ticker, symbol)

                # Periodically reconcile live position with exchange (fixes T5)
                if not pos.get("is_paper", True) and (self._exit_cycle_count % 2 == 1):
                    if await self._reconcile_live_position(symbol, pos, price):
                        continue

                close_reason = None
                sl_updated = False
                prev_sl = stop_loss

                pos_trail_ma = str(pos.get("trailing_ma") or TRAILING_MA_DEFAULT).lower()
                if pos_trail_ma not in VALID_TRAILING_MAS:
                    pos_trail_ma = TRAILING_MA_DEFAULT
                pos_mode = MAStrategy.normalize_mode(pos.get("strategy_mode") or self.strategy_mode)
                htf_timeframe = pos.get("htf_timeframe", "15m")
                use_htf_rail = pos_mode not in ("classic", "ribbon")
                trail_ma_label = (
                    "MA7×MA25"
                    if pos_mode == "ribbon"
                    else (f"{htf_timeframe} {pos_trail_ma.upper()}" if use_htf_rail else pos_trail_ma.upper())
                )

                # Track post-entry peak excursion from live price, recent closed wicks, and persisted DB best_price (A3-T3)
                prev_best = float(pos.get("best_price") or entry_price)
                best_price = prev_best
                if price is not None and price > 0:
                    best_price = max(best_price, price) if direction == "long" else min(best_price, price)
                try:
                    chk_tf = timeframe if pos.get("needs_best_backfill") else "1m"
                    chk_limit = 200 if pos.get("needs_best_backfill") else 5
                    df_1m_chk = await asyncio.to_thread(self.data_feed.get_ohlcv, symbol, chk_tf, chk_limit)
                    if df_1m_chk is not None and len(df_1m_chk) >= 2 and "timestamp" in df_1m_chk.columns:
                        open_ts_sec = _to_utc_ts(open_time)
                        for _, r_bar in df_1m_chk.iloc[:-1].iterrows():
                            if _to_utc_ts(r_bar["timestamp"]) >= open_ts_sec:
                                if direction == "long":
                                    best_price = max(best_price, float(r_bar["high"]))
                                else:
                                    best_price = min(best_price, float(r_bar["low"]))
                        pos["needs_best_backfill"] = False
                except Exception:
                    pass
                pos["best_price"] = best_price
                best_moved = risk_r > 0 and abs(best_price - prev_best) >= 0.05 * risk_r

                if price is not None and risk_r > 0:
                    pos_act_r = float(
                        pos["trailing_activate_r"]
                        if pos.get("trailing_activate_r") is not None
                        else TRAILING_ACTIVATE_R
                    )
                    eff_act_r = MAStrategy.effective_activate_r(pos_mode, pos_act_r)
                    pos_be_buf = float(
                        pos["breakeven_buffer"]
                        if pos.get("breakeven_buffer") is not None
                        else BREAKEVEN_BUFFER
                    )
                    if direction == "long" and price <= stop_loss:
                        close_reason = "trailing_stop" if (trailing_active or stop_loss > entry_price) else "stop_loss"
                    elif direction == "short" and price >= stop_loss:
                        close_reason = "trailing_stop" if (trailing_active or stop_loss < entry_price) else "stop_loss"
                    else:
                        new_ratchet_sl, activated = MAStrategy.compute_dynamic_ratchet_sl(
                            direction,
                            entry_price,
                            risk_r,
                            stop_loss,
                            best_price,
                            strategy_mode=pos_mode,
                            activate_r=pos_act_r,
                            breakeven_buffer=pos_be_buf,
                            live_price=price,
                        )
                        if activated:
                            if not trailing_active:
                                trailing_active = True
                                act_now = datetime.now(timezone.utc)
                                stop_loss = new_ratchet_sl
                                sl_updated = True
                                pos["trailing_active"] = True
                                pos["trailing_activated_at"] = act_now
                                self.broadcast({
                                    "type": "log",
                                    "level": "info",
                                    "message": f"🔒 [{symbol}] 浮盈达 {eff_act_r:.2f}R，已锁定利润止损 ({stop_loss:.4f}) 并开启 {trail_ma_label} + 动态阶梯锁盈",
                                })
                            elif (
                                (direction == "long" and new_ratchet_sl > stop_loss * 1.0005)
                                or (direction == "short" and new_ratchet_sl < stop_loss * 0.9995)
                            ):
                                stop_loss = new_ratchet_sl
                                sl_updated = True
                                peak_r_now = abs(best_price - entry_price) / risk_r
                                self.broadcast({
                                    "type": "log",
                                    "level": "info",
                                    "message": f"📈 [{symbol}] 浮盈峰值达 {peak_r_now:.2f}R，动态阶梯上移止损 -> {stop_loss:.4f}",
                                })
                        elif (
                            (direction == "long" and new_ratchet_sl > stop_loss * 1.0005)
                            or (direction == "short" and new_ratchet_sl < stop_loss * 0.9995)
                        ):
                            stop_loss = new_ratchet_sl
                            sl_updated = True
                            peak_r_now = abs(best_price - entry_price) / risk_r
                            self.broadcast({
                                "type": "log",
                                "level": "info",
                                "message": f"🛡️ [{symbol}] 浮盈达 {peak_r_now:.2f}R，止损已上移至保本位 ({stop_loss:.4f})",
                            })

                if close_reason:
                    await self._close_trade(symbol, pos, close_reason, price)
                    continue

                # 2. Indicator exit checks:
                #    - ribbon: check closed LTF MA7xMA25 cross (with MA60 structure guard before trailing activates)
                #    - other modes: once trailing is active, ONLY evaluate candles CLOSED AFTER max(open_time, trailing_activated_at)
                strategy = self.strategies.get(symbol)
                if pos_mode == "ribbon" and strategy is not None:
                    df_rib = await asyncio.to_thread(self.data_feed.get_ohlcv, symbol, timeframe, 80)
                    if df_rib is not None and not df_rib.empty:
                        df_rib = strategy.calculate_ma(df_rib)
                        eval_rib = df_rib.iloc[:-1] if len(df_rib) >= 2 else df_rib
                        if len(eval_rib) >= 1:
                            last_rib = eval_rib.iloc[-1]
                            rib_close_ts = (
                                (_to_utc_ts(last_rib["timestamp"]) + _TF_SECONDS.get(timeframe, 60))
                                if "timestamp" in eval_rib.columns
                                else float("inf")
                            )
                            if rib_close_ts > _to_utc_ts(open_time):
                                rib_sig = MAStrategy.evaluate_ribbon_exit(
                                    direction,
                                    float(last_rib["ma7"]),
                                    float(last_rib["ma25"]),
                                    close=float(last_rib["close"]),
                                    ma60=float(last_rib["ma60"]),
                                    atr14=float(last_rib["atr14"]),
                                    trailing_active=trailing_active,
                                )
                                if rib_sig:
                                    await self._close_trade(
                                        symbol, pos, rib_sig, price or float(df_rib.iloc[-1]["close"])
                                    )
                                    continue
                elif trailing_active and strategy is not None:
                    rail_tf = htf_timeframe if use_htf_rail else timeframe
                    df = await asyncio.to_thread(self.data_feed.get_ohlcv, symbol, rail_tf, 100)
                    if df is not None and not df.empty:
                        df = strategy.calculate_ma(df)
                        eval_df = df.iloc[:-1] if len(df) >= 2 else df

                        if len(eval_df) >= 1:
                            last_eval = eval_df.iloc[-1]
                            bar_close_ts = (
                                (_to_utc_ts(last_eval["timestamp"]) + _TF_SECONDS.get(rail_tf, 60))
                                if "timestamp" in eval_df.columns
                                else float("inf")
                            )
                            min_req_ts = max(
                                _to_utc_ts(open_time),
                                _to_utc_ts(pos.get("trailing_activated_at")),
                            )
                            if bar_close_ts > min_req_ts:
                                trail_ma_val = float(last_eval[pos_trail_ma])
                                pad_long = 0.999 if use_htf_rail else 0.9995
                                pad_short = 1.001 if use_htf_rail else 1.0005
                                if direction == "long":
                                    cand_sl = trail_ma_val * pad_long
                                    # V2-T2: Clamp inside live price to prevent Binance -2021 immediate-trigger rejection
                                    if price is not None and price > 0:
                                        cand_sl = min(cand_sl, price * 0.999)
                                    new_sl = max(stop_loss, cand_sl)
                                    if new_sl > stop_loss:
                                        stop_loss = new_sl
                                        sl_updated = True
                                else:
                                    cand_sl = trail_ma_val * pad_short
                                    if price is not None and price > 0:
                                        cand_sl = max(cand_sl, price * 1.001)
                                    new_sl = min(stop_loss, cand_sl)
                                    if new_sl < stop_loss:
                                        stop_loss = new_sl
                                        sl_updated = True

                                position_dict = {
                                    "direction": direction,
                                    "open_time": open_time,
                                    "trailing_active": True,
                                    "trailing_ma": pos_trail_ma,
                                }
                                exit_sig = strategy.check_exit(eval_df, position_dict, is_htf_rail=use_htf_rail)
                                if exit_sig:
                                    await self._close_trade(
                                        symbol, pos, exit_sig, price or float(df.iloc[-1]["close"])
                                    )
                                    continue

                # 3. Persist updated SL / best_price & sync exchange SL order (only if SL moved meaningfully >= 0.02% or trailing toggled)
                if sl_updated or best_moved:
                    if sl_updated:
                        moved_enough = (prev_sl <= 0) or (abs(stop_loss - prev_sl) / prev_sl >= 0.0002)
                        if moved_enough and not pos.get("is_paper", True):
                            stop_loss = await self._sync_exchange_sl(symbol, pos, stop_loss)
                        pos["stop_loss"] = stop_loss
                    self._persist_trailing_update(
                        pos["id"],
                        stop_loss,
                        trailing_active,
                        pos.get("sl_order_id"),
                        pos.get("trailing_activated_at"),
                        best_price=best_price,
                    )

                # 4. Optional AI 15m-bar-close Position Review (NEVER delays hard SL or R-Ratchet above)
                if (
                    self.ai_advisor is not None
                    and self.ai_advisor.is_ready()
                    and price is not None
                    and price > 0
                    and symbol in self.positions
                ):
                    try:
                        df_htf_ai = await asyncio.to_thread(self.data_feed.get_ohlcv, symbol, htf_timeframe, 210)
                        if df_htf_ai is not None and len(df_htf_ai) >= 62:
                            eval_htf_ai = df_htf_ai.iloc[:-1]
                            htf_ts_key = str(eval_htf_ai.iloc[-1]["timestamp"])
                            htf_bar_close_ts = _to_utc_ts(eval_htf_ai.iloc[-1]["timestamp"]) + _TF_SECONDS.get(htf_timeframe, 900)
                            if (
                                pos.get("_last_ai_exit_htf_ts") != htf_ts_key
                                and htf_bar_close_ts > _to_utc_ts(open_time)
                            ):
                                pos["_last_ai_exit_htf_ts"] = htf_ts_key
                                exit_snap = await self._build_ai_exit_snapshot(
                                    symbol=symbol,
                                    pos=pos,
                                    price=float(price),
                                    risk_r=risk_r,
                                    best_price=best_price,
                                    stop_loss=stop_loss,
                                    trailing_active=trailing_active,
                                    eval_htf=eval_htf_ai,
                                )
                                verdict = await self.ai_advisor.review_position(exit_snap)
                                if not verdict.get("skipped"):
                                    conf_pct = int(round(float(verdict.get("confidence") or 0.0) * 100))
                                    ai_reason = verdict.get("reason") or ""
                                    lat_ms = verdict.get("latency_ms", 0)
                                    self.broadcast({
                                        "type": "log",
                                        "level": "info",
                                        "message": f"🤖 [{symbol}] AI 15m持仓评估({self.ai_advisor.mode}): {verdict.get('decision')} {conf_pct}% ({lat_ms}ms) - {ai_reason}",
                                    })
                                    if self.ai_advisor.should_exit_position(verdict):
                                        await self._close_trade(symbol, pos, "ai_exit", float(price))
                                        continue
                    except Exception as ai_exc:
                        logger.debug("AI 15m exit review skipped for %s: %s", symbol, ai_exc)

            except Exception as exc:
                logger.error("_check_exits(%s) error: %s", symbol, exc, exc_info=True)

    async def _build_ai_entry_snapshot(
        self,
        *,
        symbol: str,
        direction: str,
        entry_price: float,
        stop_loss: float,
        df,
        closed_htf,
        signal: dict,
    ) -> dict:
        last = df.iloc[-1]
        ltf_tail = []
        for _, r in df.iloc[-4:].iterrows():
            ltf_tail.append({
                "o": round(float(r["open"]), 4),
                "h": round(float(r["high"]), 4),
                "l": round(float(r["low"]), 4),
                "c": round(float(r["close"]), 4),
                "v": round(float(r.get("volume", 0.0)), 2),
            })
        vol_ratio = None
        if len(df) >= 25 and "volume" in df.columns:
            v20 = float(df["volume"].iloc[-25:-5].mean())
            if v20 > 0:
                vol_ratio = round(float(df["volume"].iloc[-5:].mean()) / v20, 2)

        htf_info = {}
        if closed_htf is not None and len(closed_htf) >= 60:
            st = self.strategies.get(symbol) or MAStrategy(self.strategy_mode)
            df_h = st.calculate_ma(closed_htf, include_ma200=True)
            hl = df_h.iloc[-1]
            htf_info = {
                "close": round(float(hl["close"]), 4),
                "ma7": round(float(hl["ma7"]), 4),
                "ma25": round(float(hl["ma25"]), 4),
                "ma60": round(float(hl["ma60"]), 4),
                "ma99": round(float(hl["ma99"]), 4) if "ma99" in df_h.columns and not math.isnan(float(hl["ma99"])) else None,
                "ma200": round(float(hl["ma200"]), 4) if "ma200" in df_h.columns and not math.isnan(float(hl["ma200"])) else None,
                "atr14": round(float(hl["atr14"]), 4),
            }

        market_ctx = {}
        if self.anomaly_monitor is not None and hasattr(self.anomaly_monitor, "get_ai_market_context"):
            try:
                market_ctx = await self.anomaly_monitor.get_ai_market_context(symbol, entry_price)
            except Exception:
                market_ctx = {}

        return {
            "symbol": symbol,
            "direction": direction,
            "strategy_mode": self.strategy_mode,
            "entry_price": round(float(entry_price), 4),
            "stop_loss": round(float(stop_loss), 4),
            "sl_pct": round(abs(entry_price - stop_loss) / entry_price * 100.0, 3) if entry_price > 0 else 0.0,
            "fast_momentum": bool(signal.get("fast_momentum")),
            "htf_regime": signal.get("htf_regime"),
            "ltf": {
                "ma7": round(float(last["ma7"]), 4),
                "ma25": round(float(last["ma25"]), 4),
                "ma60": round(float(last["ma60"]), 4),
                "atr14": round(float(last["atr14"]), 4),
                "vol_5_vs_20": vol_ratio,
                "recent_bars": ltf_tail,
            },
            "htf": htf_info,
            "market_context": market_ctx,
        }

    async def _build_ai_exit_snapshot(
        self,
        *,
        symbol: str,
        pos: dict,
        price: float,
        risk_r: float,
        best_price: float,
        stop_loss: float,
        trailing_active: bool,
        eval_htf,
    ) -> dict:
        entry_p = float(pos.get("entry_price") or 0.0)
        direction = str(pos.get("direction") or "long")
        pnl_r = ((price - entry_p) / risk_r if direction == "long" else (entry_p - price) / risk_r) if risk_r > 0 else 0.0
        peak_r = ((best_price - entry_p) / risk_r if direction == "long" else (entry_p - best_price) / risk_r) if risk_r > 0 else 0.0

        st = self.strategies.get(symbol) or MAStrategy(self.strategy_mode)
        df_h = st.calculate_ma(eval_htf, include_ma200=True)
        hl = df_h.iloc[-1]
        htf_tail = [
            {"o": round(float(r["open"]), 4), "h": round(float(r["high"]), 4), "l": round(float(r["low"]), 4), "c": round(float(r["close"]), 4)}
            for _, r in df_h.iloc[-4:].iterrows()
        ]
        market_ctx = {}
        if self.anomaly_monitor is not None and hasattr(self.anomaly_monitor, "get_ai_market_context"):
            try:
                market_ctx = await self.anomaly_monitor.get_ai_market_context(symbol, price)
            except Exception:
                market_ctx = {}

        return {
            "symbol": symbol,
            "direction": direction,
            "entry_price": round(entry_p, 4),
            "current_price": round(price, 4),
            "stop_loss": round(stop_loss, 4),
            "pnl_r": round(pnl_r, 2),
            "peak_r": round(peak_r, 2),
            "trailing_active": bool(trailing_active),
            "htf": {
                "close": round(float(hl["close"]), 4),
                "ma7": round(float(hl["ma7"]), 4),
                "ma25": round(float(hl["ma25"]), 4),
                "ma60": round(float(hl["ma60"]), 4),
                "ma99": round(float(hl["ma99"]), 4) if "ma99" in df_h.columns and not math.isnan(float(hl["ma99"])) else None,
                "ma200": round(float(hl["ma200"]), 4) if "ma200" in df_h.columns and not math.isnan(float(hl["ma200"])) else None,
                "atr14": round(float(hl["atr14"]), 4),
                "recent_bars": htf_tail,
            },
            "market_context": market_ctx,
        }

    def _persist_trailing_update(
        self,
        trade_id: int,
        stop_loss: float,
        trailing_active: bool,
        sl_order_id: Optional[str] = None,
        trailing_activated_at: Optional[datetime] = None,
        best_price: Optional[float] = None,
    ):
        """Persist updated trailing stop_loss / trailing_active / sl_order_id / best_price to SQLite."""
        try:
            from database import Trade
            session = self.db_session_factory()
            try:
                updates = {
                    "stop_loss": stop_loss,
                    "trailing_active": trailing_active,
                }
                if sl_order_id is not None:
                    updates["sl_order_id"] = sl_order_id
                if trailing_activated_at is not None:
                    updates["trailing_activated_at"] = trailing_activated_at
                if best_price is not None and best_price > 0:
                    updates["best_price"] = best_price
                session.query(Trade).filter_by(id=trade_id, status="open").update(updates)
                session.commit()
            finally:
                session.close()
        except Exception as exc:
            logger.warning("Failed to persist trailing SL update for trade %s: %s", trade_id, exc)

    async def _close_trade(
        self,
        symbol: str,
        pos,
        reason: str,
        exit_price: float,
        skip_exchange_order: bool = False,
        extra_exit_fee: float = 0.0,
        exact_realized_pnl: Optional[float] = None,
    ):
        """Execute live close if needed, atomically persist closure under per-trade lock, and broadcast."""
        trade_id = pos["id"] if isinstance(pos, dict) else getattr(pos, "id", None)
        is_paper = pos.get("is_paper", True) if isinstance(pos, dict) else getattr(pos, "is_paper", True)
        total_fee = (
            float(pos.get("entry_fee") or 0.0) + float(extra_exit_fee or 0.0)
            if isinstance(pos, dict)
            else float(extra_exit_fee or 0.0)
        )

        close_lock = get_trade_close_lock(trade_id)
        async with close_lock:
            try:
                # Quick DB check before sending an exchange order if manual_close_trade already finished
                from database import Trade, record_operation_log
                pre_s = self.db_session_factory()
                try:
                    pre_row = pre_s.query(Trade).filter_by(id=trade_id).first()
                    if pre_row is None or pre_row.status != "open":
                        self.positions.pop(symbol, None)
                        return
                finally:
                    pre_s.close()

                if is_paper and not skip_exchange_order:
                    pos_dir_tmp = pos.get("direction") if isinstance(pos, dict) else getattr(pos, "direction", "long")
                    pos_qty_tmp = float(pos.get("quantity") if isinstance(pos, dict) else getattr(pos, "quantity", 0.0) or 0.0)
                    exit_price = (
                        round(float(exit_price) * (1.0 - DEFAULT_SLIPPAGE_RATE), 6)
                        if pos_dir_tmp == "long"
                        else round(float(exit_price) * (1.0 + DEFAULT_SLIPPAGE_RATE), 6)
                    )
                    total_fee += round(exit_price * pos_qty_tmp * DEFAULT_FEE_RATE, 6)
                elif not is_paper and not skip_exchange_order and self.executor is not None:
                    close_res = await asyncio.to_thread(
                        self.executor.close_trade, pos, exit_price, reason
                    )
                    if isinstance(close_res, dict):
                        if close_res.get("exit_price"):
                            exit_price = float(close_res["exit_price"])
                        if close_res.get("close_reason"):
                            reason = str(close_res["close_reason"])
                        if close_res.get("fee") is not None:
                            total_fee = float(close_res["fee"])
                        if close_res.get("realized_pnl") is not None:
                            exact_realized_pnl = float(close_res["realized_pnl"])

                trade_dict = None
                pnl = 0.0
                pnl_pct = 0.0

                session = self.db_session_factory()
                try:
                    db_trade = session.query(Trade).filter_by(id=trade_id).first()
                    if db_trade is None:
                        logger.warning("Trade id=%s not found in DB when closing", trade_id)
                        self.positions.pop(symbol, None)
                        return

                    # Guard against double-close race with manual_close_trade (fixes T9)
                    if db_trade.status != "open":
                        logger.info("Trade id=%s already closed (status=%s); skipping overwrite.", trade_id, db_trade.status)
                        self.positions.pop(symbol, None)
                        return

                    db_trade.exit_price = exit_price
                    db_trade.close_reason = reason
                    db_trade.close_time = datetime.now(timezone.utc)
                    db_trade.status = "closed"

                    if exact_realized_pnl is not None:
                        gross_pnl = float(exact_realized_pnl)
                    elif db_trade.direction == "long":
                        gross_pnl = (exit_price - db_trade.entry_price) * db_trade.quantity
                    else:
                        gross_pnl = (db_trade.entry_price - exit_price) * db_trade.quantity

                    db_trade.fee = round(total_fee, 6)
                    db_trade.pnl = round(gross_pnl - total_fee, 4)
                    notional = db_trade.entry_price * db_trade.quantity
                    db_trade.pnl_pct = round((db_trade.pnl / notional * 100.0) if notional > 0 else 0.0, 4)

                    pnl = db_trade.pnl
                    pnl_pct = db_trade.pnl_pct
                    trade_dict = {
                        "id": db_trade.id,
                        "symbol": db_trade.symbol,
                        "direction": db_trade.direction,
                        "entry_price": db_trade.entry_price,
                        "exit_price": db_trade.exit_price,
                        "pnl": db_trade.pnl,
                        "pnl_pct": db_trade.pnl_pct,
                        "fee": db_trade.fee,
                        "is_paper": db_trade.is_paper,
                        "strategy_mode": db_trade.strategy_mode,
                        "close_reason": reason,
                        "close_time": db_trade.close_time.isoformat() if db_trade.close_time else None,
                    }
                    session.commit()
                finally:
                    session.close()

                self.positions.pop(symbol, None)
                pos_tf = (pos.get("timeframe") if isinstance(pos, dict) else getattr(pos, "timeframe", None)) or "1m"
                pos_dir = pos.get("direction") if isinstance(pos, dict) else getattr(pos, "direction", None)
                self.register_close_cooldown(symbol, pos_tf, direction=pos_dir)

                if trade_dict:
                    self.broadcast({"type": "trade_closed", "trade": trade_dict})

                emoji = "✅" if pnl >= 0 else "❌"
                pnl_sign = "+" if pnl >= 0 else ""
                closed_mode = (trade_dict.get("strategy_mode") if trade_dict else None) or self.strategy_mode
                short_name = STRATEGY_SHORT_NAMES.get(closed_mode, closed_mode)
                mode_tag = f"PAPER·{short_name}" if is_paper else "LIVE"
                entry_p = trade_dict["entry_price"] if trade_dict else ""
                msg = (
                    f"{emoji} {symbol} closed ({reason}) [{mode_tag}]\n"
                    f"Entry: {entry_p}  Exit: {exit_price}\n"
                    f"PnL: {pnl_sign}${pnl:.2f} ({pnl_sign}{pnl_pct:.2f}%)"
                )
                try:
                    strat_suffix = f" [{short_name}]" if is_paper else ""
                    record_operation_log(
                        log_type="close",
                        title=f"{symbol} 平仓 ({reason}){strat_suffix}",
                        message=f"入场: {entry_p} | 出场: {exit_price} | 盈亏: {pnl_sign}${pnl:.2f} ({pnl_sign}{pnl_pct:.2f}%)",
                        level="success" if pnl >= 0 else "warning",
                        symbol=symbol,
                        mode="paper" if is_paper else "live",
                    )
                    self.broadcast({"type": "operation_log"})
                except Exception:
                    pass
                self.broadcast({"type": "log", "level": "info", "message": msg})
                if self.notifier:
                    try:
                        wx_t = wx_c = None
                        if not is_paper:
                            wx_t, wx_c = build_wechat_close(
                                symbol, pos_dir or "?", entry_p, exit_price, float(pnl), float(pnl_pct), reason
                            )
                        # R1/R2: non-blocking (we hold the trade close lock here); live closes also go to WeChat
                        self.notifier.send_nowait(msg, parse_mode=None, wechat_title=wx_t, wechat_content=wx_c)
                    except Exception as exc:
                        logger.warning("Close notification dispatch failed: %s", exc)

            except Exception as exc:
                rearmed_id = getattr(exc, "rearmed_sl_order_id", None)
                if rearmed_id and isinstance(pos, dict):
                    pos["sl_order_id"] = rearmed_id
                    self._persist_trailing_update(
                        pos["id"], float(pos.get("stop_loss") or 0.0), bool(pos.get("trailing_active", False)), rearmed_id
                    )
                logger.error("_close_trade(%s) failed: %s", symbol, exc, exc_info=True)
                if self.notifier and not is_paper:
                    try:
                        await self.notifier.notify_error(f"[{symbol}] 实盘平仓失败 ({reason}): {exc}", wechat=True)
                    except Exception:
                        pass
        release_trade_close_lock(trade_id)

    # ------------------------------------------------------------------
    # WebSocket broadcasting & Status
    # ------------------------------------------------------------------
    def register_ws_callback(self, callback: Callable[[dict], None]):
        if callback not in self.ws_callbacks:
            self.ws_callbacks.append(callback)

    def broadcast(self, message: dict):
        if isinstance(message, dict) and message.get("type") not in {"ticker", "ma_update", "bot_status", "pong"}:
            message.setdefault("is_paper", self.is_paper)
            message.setdefault("mode", "paper" if self.is_paper else "live")
        self._persist_system_log_event(message)
        for cb in list(self.ws_callbacks):
            try:
                cb(message)
            except Exception as exc:
                logger.warning("ws_callback error: %s", exc)

    def _persist_system_log_event(self, message: dict) -> None:
        """Persist homepage-style system log events (signals, logs, trade notices) into SQLite."""
        if not isinstance(message, dict):
            return
        mtype = message.get("type")
        if mtype not in {"signal", "log", "trade_opened", "trade_closed"}:
            return
        try:
            from database import record_system_log

            log_msg = None
            log_level = "info"
            log_symbol = None

            if mtype == "signal":
                log_symbol = message.get("symbol")
                direction = str(message.get("direction") or "").upper()
                confirm = message.get("confirm", 0)
                max_c = message.get("max_confirm", 2)
                smode = str(message.get("strategy_mode") or "").lower()
                mode_tag = f"·{STRATEGY_SHORT_NAMES[smode]}" if smode in STRATEGY_SHORT_NAMES else ""
                p_reason = str(message.get("pending_reason") or "")
                reason_map = {
                    "htf_wait": "等待大周期趋势共振，暂缓开仓",
                    "traded_cross": "本轮均线交叉已交易，等待重新交叉",
                    "low_vol": "ATR波幅过低过滤，暂缓开仓",
                    "spread_wait": "均线开口未发散，暂缓开仓",
                    "slope_wait": "均线斜率未共振，暂缓开仓",
                    "bias_wait": "偏离均线过大防追单，暂缓开仓",
                    "wick_wait": "反向长影线拦截，暂缓开仓",
                }
                if p_reason in reason_map:
                    suffix = f"（{reason_map[p_reason]}）"
                else:
                    suffix = "（反向长影线拦截，暂缓开仓）" if message.get("blocked_by_wick") else ""
                cd_left = int(message.get("cooldown_left_min") or 0)
                if cd_left > 0:
                    suffix += f"（平仓冷却剩余 {cd_left}m，暂缓开仓）"
                log_msg = f"[信号{mode_tag}] {log_symbol} {direction} 确认 {confirm}/{max_c}{suffix}"
                log_level = "info"
            elif mtype == "log":
                text_msg = str(message.get("message") or "").strip()
                if text_msg:
                    log_msg = text_msg
                    log_level = str(message.get("level") or "info")
                    log_symbol = message.get("symbol")
            elif mtype == "trade_opened":
                t = message.get("trade") or {}
                log_symbol = t.get("symbol")
                d = str(t.get("direction") or "").upper()
                log_msg = f"[开仓通知] {d} {log_symbol} 价格:{t.get('entry_price')} 止损:{t.get('stop_loss')} 追踪目标:MA25"
                log_level = "success"
            elif mtype == "trade_closed":
                t = message.get("trade") or {}
                log_symbol = t.get("symbol")
                pnl = t.get("pnl")
                pnl_str = f"{'+' if pnl >= 0 else ''}${pnl:.2f}" if isinstance(pnl, (int, float)) else ""
                log_level = "success" if (isinstance(pnl, (int, float)) and pnl >= 0) else "warning"
                log_msg = f"[平仓通知] {log_symbol} ({t.get('close_reason') or '平仓'}) 盈亏:{pnl_str}"

            if log_msg:
                log_mode = message.get("mode") or ("paper" if self.is_paper else "live")
                try:
                    asyncio.get_running_loop()
                    global _SYSLOG_WORKER_ACTIVE
                    _SYSLOG_QUEUE.put((self.db_session_factory, log_msg, log_level, log_symbol, log_mode))
                    with _SYSLOG_WORKER_LOCK:
                        if not _SYSLOG_WORKER_ACTIVE:
                            _SYSLOG_WORKER_ACTIVE = True
                            threading.Thread(
                                target=_drain_syslog_queue,
                                daemon=True,
                                name="syslog-batch-writer",
                            ).start()
                except RuntimeError:
                    session = self.db_session_factory() if callable(self.db_session_factory) else None
                    try:
                        record_system_log(log_msg, level=log_level, symbol=log_symbol, mode=log_mode, db=session)
                    finally:
                        if session is not None:
                            session.close()
        except Exception as exc:
            logger.debug("Failed to persist system log event: %s", exc)

    def get_status(self) -> dict:
        return {
            "running": self.running,
            "symbols": {
                sym: {
                    "has_position": sym in self.positions,
                    "confirm_count": self.confirm_counts.get(sym, 0),
                    "strategy_direction": (
                        self.strategies[sym]._last_direction
                        if sym in self.strategies
                        else None
                    ),
                }
                for sym in self.strategies
            },
        }

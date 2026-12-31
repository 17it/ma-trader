"""
MA Trader - Trading Router
Endpoints for starting/stopping the bot, querying trades, manual ops, and K-line data.
"""
import asyncio
import json
import logging
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import ccxt
import httpx
from fastapi import APIRouter, Body, Depends, HTTPException, Query, Request
from sqlalchemy import or_
from sqlalchemy.orm import Session

from database import (
    get_db,
    get_paper_equity,
    Trade,
    TradeArchive,
    SymbolConfig,
    OperationLog,
    SystemLog,
    MarketAnomalyLog,
    AnomalyTrade,
    PaperAlphaTrade,
    PaperAlphaSignal,
    record_operation_log,
    record_system_log,
)
from models import (
    ArchiveTradesRequest,
    ManualCloseRequest,
    OperationLogPageResponse,
    SimulateTradeRequest,
    SystemLogPageResponse,
    TradeArchiveDetailResponse,
    TradeArchiveResponse,
    TradeResponse,
    TradingStatus,
    TIMEFRAME_MS,
    VALID_TIMEFRAMES,
    validate_symbol_str,
)
from executor import Executor
from notifier import TelegramNotifier
from strategy import DEFAULT_FEE_RATE, MAStrategy
from trader import get_trade_close_lock, release_trade_close_lock

logger = logging.getLogger(__name__)

router = APIRouter(tags=["trading"])

# ---------------------------------------------------------------------------
# Cached public exchange singleton (avoids reloading markets on every /klines call)
# ---------------------------------------------------------------------------
_public_exchange_lock = threading.Lock()
_public_exchange_call_lock = threading.Lock()
_public_exchange_cache: dict = {"exchange": None, "proxy": None}


def invalidate_public_exchange_cache() -> None:
    with _public_exchange_lock:
        _public_exchange_cache["exchange"] = None
        _public_exchange_cache["proxy"] = None


def _get_cached_public_exchange(proxy: Optional[str]) -> Optional[object]:
    norm_proxy = (proxy or "").strip() or os.environ.get("HTTP_PROXY") or os.environ.get("HTTPS_PROXY") or ""
    with _public_exchange_lock:
        if _public_exchange_cache["exchange"] is not None and _public_exchange_cache["proxy"] == norm_proxy:
            return _public_exchange_cache["exchange"]
        try:
            cfg = {
                "options": {"defaultType": "future"},
                "enableRateLimit": True,
                "timeout": 8000,
            }
            if norm_proxy:
                cfg["proxies"] = {"http": norm_proxy, "https": norm_proxy}
            ex = ccxt.binance(cfg)
            _public_exchange_cache["exchange"] = ex
            _public_exchange_cache["proxy"] = norm_proxy
            return ex
        except Exception as exc:
            logger.warning("Failed to build cached public exchange: %s", exc)
            return None


# ---------------------------------------------------------------------------
# Dependency helpers
# ---------------------------------------------------------------------------

PAPER_STRATEGY_MODES = ("balanced", "breakout", "classic", "ribbon")


def _paper_slot_key(strategy_mode: str) -> str:
    return f"paper:{MAStrategy.normalize_mode(strategy_mode)}"


def _get_bots(request: Request) -> dict:
    bots = getattr(request.app.state, "bots", None)
    if bots is None:
        bots = {
            "paper:balanced": None,
            "paper:breakout": None,
            "paper:classic": None,
            "paper:ribbon": None,
            "live": None,
        }
        request.app.state.bots = bots
    else:
        for sm in PAPER_STRATEGY_MODES:
            bots.setdefault(f"paper:{sm}", None)
        bots.setdefault("live", None)
    return bots


def _iter_paper_bots(bots: dict):
    """Yield (strategy_mode, bot) for all configured paper slots (plus legacy 'paper' if present)."""
    for sm in PAPER_STRATEGY_MODES:
        b = bots.get(f"paper:{sm}")
        if b is not None:
            yield sm, b
    legacy = bots.get("paper")
    if legacy is not None:
        yield getattr(legacy, "strategy_mode", "balanced"), legacy


def _get_shared_paper_feed(app, cfg: dict, shared_ws=None):
    """Return or create the single shared DataFeed for all paper bots (saves ~30MB per extra bot)."""
    from data_feed import DataFeed
    feed = getattr(app.state, "shared_paper_feed", None)
    proxy = cfg.get("http_proxy")
    if feed is None:
        feed = DataFeed(
            api_key=None,
            secret=None,
            use_futures=True,
            proxy=proxy,
            ws_streamer=shared_ws,
            allow_spot_fallback=True,
        )
        app.state.shared_paper_feed = feed
    else:
        if hasattr(feed, "update_proxy"):
            feed.update_proxy(proxy)
        if shared_ws is not None and hasattr(feed, "set_ws_streamer"):
            feed.set_ws_streamer(shared_ws)
    return feed


BOT_DESIRED_STATE_KEY = "bot_desired_state"


def _get_bot_lock(request: Request) -> asyncio.Lock:
    lock = getattr(request.app.state, "bot_lock", None)
    if lock is None:
        lock = asyncio.Lock()
        request.app.state.bot_lock = lock
    return lock


def load_bot_desired_state(db: Session) -> dict:
    """Load persisted desired bot running state {'live': bool, 'paper_modes': list[str]}."""
    from config import get_setting
    raw = (get_setting(db, BOT_DESIRED_STATE_KEY, "") or "").strip()
    if not raw:
        return {"live": False, "paper_modes": []}
    try:
        parsed = json.loads(raw)
        if not isinstance(parsed, dict):
            return {"live": False, "paper_modes": []}
        live = bool(parsed.get("live", False))
        raw_modes = parsed.get("paper_modes") or []
        modes: list[str] = []
        if isinstance(raw_modes, list):
            for m in raw_modes:
                if m in PAPER_STRATEGY_MODES and m not in modes:
                    modes.append(m)
        return {"live": live, "paper_modes": modes}
    except Exception:
        return {"live": False, "paper_modes": []}


def save_bot_desired_state(db: Session, bots: dict) -> dict:
    """Persist current live & paper strategy running flags into settings."""
    from config import set_setting
    payload = _bot_status_payload(bots)
    state = {
        "live": bool(payload["live_running"]),
        "paper_modes": [sm for sm in PAPER_STRATEGY_MODES if payload["paper_modes"].get(sm)],
    }
    set_setting(db, BOT_DESIRED_STATE_KEY, json.dumps(state))
    return state


def _bot_status_payload(bots: dict) -> dict:
    paper_modes = {
        sm: bool(bots.get(f"paper:{sm}") is not None and bots[f"paper:{sm}"].running)
        for sm in PAPER_STRATEGY_MODES
    }
    legacy_paper = bots.get("paper")
    if legacy_paper is not None and legacy_paper.running:
        leg_mode = MAStrategy.normalize_mode(getattr(legacy_paper, "strategy_mode", "balanced"))
        paper_modes[leg_mode] = True
    paper_running = any(paper_modes.values())
    live_bot = bots.get("live")
    live_running = bool(live_bot is not None and live_bot.running)
    return {
        "type": "bot_status",
        "running": paper_running or live_running,
        "paper_running": paper_running,
        "live_running": live_running,
        "paper_modes": paper_modes,
    }


def _get_ws_manager(request: Request):
    return getattr(request.app.state, "ws_manager", None)


def _get_config(request: Request):
    return getattr(request.app.state, "config", None)


def _build_exchange(settings: dict, require_auth: bool = False) -> Optional[object]:
    """Build a ccxt Binance Futures instance from settings dict with proxy support."""
    key = settings.get("binance_key", "") if require_auth else ""
    secret = settings.get("binance_secret", "") if require_auth else ""
    if require_auth and (not key or not secret):
        return None
    try:
        cfg = {
            "apiKey": key,
            "secret": secret,
            "options": {"defaultType": "future"},
            "enableRateLimit": True,
            "timeout": 10000,
        }
        proxy = (settings.get("http_proxy") or "").strip() or os.environ.get("HTTP_PROXY") or os.environ.get("HTTPS_PROXY")
        if proxy:
            cfg["proxies"] = {"http": proxy, "https": proxy}
        return ccxt.binance(cfg)
    except Exception as exc:
        logger.warning("Failed to build exchange: %s", exc)
        return None


def _normalize_httpx_proxy(proxy: Optional[str]) -> Optional[str]:
    if not proxy:
        return None
    p = proxy.strip()
    if p.startswith("socks5h://"):
        return "socks5://" + p[len("socks5h://"):]
    return p or None


# ---------------------------------------------------------------------------
# Bot control
# ---------------------------------------------------------------------------

async def _start_live_bot(app, cfg: dict) -> tuple[bool, Optional[TelegramNotifier]]:
    """Start the live TradingBot on *app*; returns (started, notifier)."""
    from trader import TradingBot
    from data_feed import DataFeed
    from database import SessionLocal

    bots = app.state.bots
    existing = bots.get("live")
    if existing is not None and existing.running:
        return False, None

    if not (cfg.get("binance_key") or "").strip() or not (cfg.get("binance_secret") or "").strip():
        raise ValueError("实盘启动失败：请先在设置中配置 Binance API Key 和 Secret")

    exchange = _build_exchange(cfg, require_auth=True)
    if exchange is None:
        raise ValueError("实盘启动失败：无法初始化 Binance 交易所实例")

    shared_ws = getattr(app.state, "ws_streamer", None)
    ws_manager = getattr(app.state, "ws_manager", None)
    notifier = TelegramNotifier(
        token=cfg.get("telegram_token"),
        chat_id=cfg.get("telegram_chat_id"),
        proxy=cfg.get("http_proxy") or None,
        pushplus_token=cfg.get("pushplus_token"),
    )
    data_feed = DataFeed(
        api_key=cfg.get("binance_key"),
        secret=cfg.get("binance_secret"),
        use_futures=True,
        proxy=cfg.get("http_proxy"),
        ws_streamer=shared_ws,
        allow_spot_fallback=False,
    )
    from ai_advisor import AIAdvisor
    anomaly_monitor = getattr(app.state, "anomaly_monitor", None)
    ai_advisor = AIAdvisor.from_settings(cfg)
    executor = Executor(exchange=exchange, config=cfg, is_paper=False)
    bot = TradingBot(
        db_session_factory=SessionLocal,
        data_feed=data_feed,
        executor=executor,
        notifier=notifier,
        ws_streamer=shared_ws,
        is_paper=False,
        ai_advisor=ai_advisor,
        anomaly_monitor=anomaly_monitor,
    )
    if ws_manager is not None:
        bot.register_ws_callback(ws_manager.broadcast_threadsafe)
    bots["live"] = bot
    await bot.start()
    return True, notifier


async def _start_paper_bots(app, cfg: dict, target_modes: list[str]) -> tuple[list[str], Optional[TelegramNotifier]]:
    """Start one or more paper TradingBots on *app*; returns (started_modes, last_notifier)."""
    from trader import TradingBot
    from config import extract_env_settings
    from database import SessionLocal

    bots = app.state.bots
    shared_ws = getattr(app.state, "ws_streamer", None)
    ws_manager = getattr(app.state, "ws_manager", None)
    paper_cfg = extract_env_settings(cfg, "paper")
    shared_feed = _get_shared_paper_feed(app, cfg, shared_ws=shared_ws)
    started_modes: list[str] = []
    last_notifier = None

    for sm in target_modes:
        slot = _paper_slot_key(sm)
        existing = bots.get(slot)
        if existing is not None and existing.running:
            continue

        notifier = TelegramNotifier(
            token=paper_cfg.get("telegram_token"),
            chat_id=paper_cfg.get("telegram_chat_id"),
            proxy=paper_cfg.get("http_proxy") or None,
        )
        from ai_advisor import AIAdvisor
        anomaly_monitor = getattr(app.state, "anomaly_monitor", None)
        ai_advisor = AIAdvisor.from_settings(cfg)
        executor = Executor(exchange=None, config=paper_cfg, is_paper=True)
        bot = TradingBot(
            db_session_factory=SessionLocal,
            data_feed=shared_feed,
            executor=executor,
            notifier=notifier,
            ws_streamer=shared_ws,
            is_paper=True,
            fixed_strategy_mode=sm,
            ai_advisor=ai_advisor,
            anomaly_monitor=anomaly_monitor,
        )
        if ws_manager is not None:
            bot.register_ws_callback(ws_manager.broadcast_threadsafe)
        bots[slot] = bot
        await bot.start()
        started_modes.append(sm)
        last_notifier = notifier

    return started_modes, last_notifier


async def restore_desired_bots(app, resume_live: bool = True) -> dict:
    """Restore bots from persisted bot_desired_state on app startup.

    When *resume_live* is False the live bot is deliberately NOT restarted (requires manual confirmation
    from the UI); the persisted desired state is left untouched.
    """
    from database import SessionLocal

    lock = getattr(app.state, "bot_lock", None)
    if lock is None:
        lock = asyncio.Lock()
        app.state.bot_lock = lock

    restored = {"live": False, "paper_modes": []}
    async with lock:
        db = SessionLocal()
        try:
            desired = load_bot_desired_state(db)
            if not desired["live"] and not desired["paper_modes"]:
                return restored
            cfg = app.state.config.get_all(db)
        finally:
            db.close()

        if desired["live"] and not resume_live:
            logger.warning(
                "Live bot was running before shutdown but AUTO_RESUME_LIVE is disabled; "
                "NOT auto-resuming live trading — start it manually from the UI (open exchange positions keep their SL orders)."
            )
        elif desired["live"]:
            try:
                started, _ = await _start_live_bot(app, cfg)
                restored["live"] = started
                if started:
                    logger.info("Auto-resumed live TradingBot from saved state")
            except Exception as exc:
                logger.warning("Failed to auto-resume live TradingBot: %s", exc)

        if desired["paper_modes"]:
            try:
                started_modes, _ = await _start_paper_bots(app, cfg, desired["paper_modes"])
                restored["paper_modes"] = started_modes
                if started_modes:
                    logger.info("Auto-resumed paper TradingBots from saved state: %s", started_modes)
            except Exception as exc:
                logger.warning("Failed to auto-resume paper TradingBots %s: %s", desired["paper_modes"], exc)

        ws_manager = getattr(app.state, "ws_manager", None)
        if ws_manager is not None and (restored["live"] or restored["paper_modes"]):
            await ws_manager.broadcast(_bot_status_payload(app.state.bots))

    return restored


@router.post("/trading/start")
async def start_trading(
    request: Request,
    mode: str = Query("paper", pattern="^(paper|live)$"),
    strategy_mode: Optional[str] = Query(None, pattern="^(balanced|breakout|classic|ribbon|all)$"),
    db: Session = Depends(get_db),
):
    """Start TradingBot(s): 'live' (single) or 'paper' (one strategy_mode or 'all', sharing DataFeed & WS)."""
    lock = _get_bot_lock(request)
    async with lock:
        app = request.app
        bots = _get_bots(request)
        cfg: dict = app.state.config.get_all(db)
        is_paper = (mode == "paper")
        ws_manager = _get_ws_manager(request)

        if not is_paper:
            try:
                started, notifier = await _start_live_bot(app, cfg)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc))

            status_payload = _bot_status_payload(bots)
            if not started:
                return {"status": "already_running", "mode": "live", "paper_modes": status_payload["paper_modes"]}

            save_bot_desired_state(db, bots)
            if hasattr(app.state.config, "invalidate"):
                app.state.config.invalidate()
            if ws_manager is not None:
                await ws_manager.broadcast(status_payload)
            if notifier is not None:
                await notifier.notify_bot_started()
            return {"status": "started", "mode": "live", "paper_modes": status_payload["paper_modes"]}

        # Paper mode: support starting a specific strategy_mode, 'all', or default global strategy_mode
        if strategy_mode == "all":
            target_modes = list(PAPER_STRATEGY_MODES)
        elif strategy_mode in PAPER_STRATEGY_MODES:
            target_modes = [strategy_mode]
        else:
            target_modes = [MAStrategy.normalize_mode(cfg.get("strategy_mode") or "balanced")]

        started_modes, last_notifier = await _start_paper_bots(app, cfg, target_modes)
        status_payload = _bot_status_payload(bots)
        if not started_modes:
            return {
                "status": "already_running",
                "mode": "paper",
                "strategy_modes": target_modes,
                "paper_modes": status_payload["paper_modes"],
            }

        save_bot_desired_state(db, bots)
        if hasattr(app.state.config, "invalidate"):
            app.state.config.invalidate()
        if ws_manager is not None:
            await ws_manager.broadcast(status_payload)
        if last_notifier is not None:
            await last_notifier.notify_bot_started()

        return {
            "status": "started",
            "mode": "paper",
            "strategy_modes": started_modes,
            "paper_modes": status_payload["paper_modes"],
        }


@router.post("/trading/stop")
async def stop_trading(
    request: Request,
    mode: Optional[str] = Query(None, pattern="^(paper|live)$"),
    strategy_mode: Optional[str] = Query(None, pattern="^(balanced|breakout|classic|ribbon|all)$"),
    db: Session = Depends(get_db),
):
    """Stop TradingBot(s): specific paper strategy_mode, all paper bots, live bot, or everything."""
    lock = _get_bot_lock(request)
    async with lock:
        bots = _get_bots(request)
        ws_manager = _get_ws_manager(request)

        slot_targets: list[str] = []
        if mode == "live":
            slot_targets = ["live"]
        elif mode == "paper":
            if strategy_mode in PAPER_STRATEGY_MODES:
                slot_targets = [_paper_slot_key(strategy_mode)]
            else:
                slot_targets = [_paper_slot_key(sm) for sm in PAPER_STRATEGY_MODES] + ["paper"]
        else:
            slot_targets = [_paper_slot_key(sm) for sm in PAPER_STRATEGY_MODES] + ["paper", "live"]

        stopped_any = False
        live_stopped = False
        stopped_paper_modes: list[str] = []
        for slot in slot_targets:
            bot = bots.get(slot)
            if bot is not None and bot.running:
                await bot.stop()
                stopped_any = True
                if slot == "live":
                    live_stopped = True
                elif slot.startswith("paper:"):
                    stopped_paper_modes.append(slot.split(":", 1)[1])

        status_payload = _bot_status_payload(bots)
        if not stopped_any:
            return {
                "status": "not_running",
                "mode": mode,
                "strategy_mode": strategy_mode,
                "paper_modes": status_payload["paper_modes"],
            }

        save_bot_desired_state(db, bots)
        cfg_mgr = _get_config(request)
        if cfg_mgr is not None and hasattr(cfg_mgr, "invalidate"):
            cfg_mgr.invalidate()

        if not status_payload["running"]:
            shared_ws = getattr(request.app.state, "ws_streamer", None)
            if shared_ws is not None:
                await shared_ws.stop()

        if ws_manager is not None:
            await ws_manager.broadcast(status_payload)

        open_live_count = (
            db.query(Trade).filter(
                Trade.status == "open",
                Trade.is_paper == False,  # noqa: E712
                Trade.archive_id.is_(None),
            ).count()
            if live_stopped
            else 0
        )
        warning_msg = (
            f"注意：交易所仍有 {open_live_count} 笔实盘持仓未平仓，停止后仅剩交易所已挂止损单保护。"
            if open_live_count > 0
            else None
        )

        from config import extract_env_settings
        raw_cfg = _get_config(request).get_all_cached()
        cfg = extract_env_settings(raw_cfg, "paper" if (mode == "paper") else "live")
        notifier = TelegramNotifier(
            token=cfg.get("telegram_token"),
            chat_id=cfg.get("telegram_chat_id"),
            proxy=cfg.get("http_proxy") or None,
        )
        await notifier.notify_bot_stopped()
        if warning_msg:
            await notifier.send(f"⚠️ {warning_msg}")

        resp = {
            "status": "stopped",
            "mode": mode,
            "stopped_paper_modes": stopped_paper_modes,
            "paper_modes": status_payload["paper_modes"],
        }
        if warning_msg:
            resp["warning"] = warning_msg
            resp["open_live_trades"] = open_live_count
        return resp


@router.get("/trading/status", response_model=TradingStatus)
async def get_trading_status(
    request: Request,
    is_paper: Optional[bool] = Query(None),
    db: Session = Depends(get_db),
):
    """Return bot running status (per-strategy paper & live), active symbols, and today's realized PnL."""
    bots = _get_bots(request)
    status_payload = _bot_status_payload(bots)
    paper_running = status_payload["paper_running"]
    live_running = status_payload["live_running"]
    paper_modes = status_payload["paper_modes"]
    running = status_payload["running"]

    cfg_mgr = _get_config(request)
    cfg = cfg_mgr.get_all(db) if cfg_mgr else {}
    if is_paper is not None:
        mode = "paper" if is_paper else "live"
    elif paper_running and live_running:
        mode = "both"
    elif live_running:
        mode = "live"
    elif paper_running:
        mode = "paper"
    else:
        mode = cfg.get("trading_mode", "paper")

    active_symbols_set = set()
    started_at_candidates = []
    live_bot = bots.get("live")
    paper_bots = [b for _, b in _iter_paper_bots(bots) if b.running]
    running_bots = (
        paper_bots if is_paper is True
        else ([live_bot] if (is_paper is False and live_bot is not None and live_bot.running)
              else (paper_bots + ([live_bot] if (live_bot is not None and live_bot.running) else [])))
    )

    for bot in running_bots:
        status_info = bot.get_status()
        active_symbols_set.update(status_info.get("symbols", {}).keys())
        started = getattr(bot, "_started_at", None)
        if started:
            started_at_candidates.append(started)

    open_q = db.query(Trade).filter(Trade.status == "open", Trade.archive_id.is_(None))
    if is_paper is not None:
        open_q = open_q.filter(Trade.is_paper == bool(is_paper))
    open_trades_count = open_q.count()

    # Calculate today's UTC realized PnL across closed trades
    today_start = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=None)
    today_q = db.query(Trade).filter(
        Trade.status == "closed",
        Trade.close_time >= today_start,
        Trade.archive_id.is_(None),
    )
    if mode in ("paper", "live"):
        today_q = today_q.filter(Trade.is_paper == (mode == "paper"))
    today_trades = today_q.all()
    daily_pnl = sum(t.pnl or 0.0 for t in today_trades)
    if mode == "paper":
        active_paper_n = max(1, sum(1 for v in paper_modes.values() if v))
        base_equity = 10_000.0 * active_paper_n
    elif mode == "live":
        live_eq = getattr(live_bot, "last_known_equity", None) if live_bot is not None else None
        base_equity = float(live_eq) if (live_eq and live_eq > 0) else 10_000.0
    else:
        active_paper_n = max(1, sum(1 for v in paper_modes.values() if v))
        live_eq = getattr(live_bot, "last_known_equity", None) if live_bot is not None else None
        base_equity = 10_000.0 * active_paper_n + (float(live_eq) if (live_eq and live_eq > 0) else 0.0)
    daily_pnl_pct = round(daily_pnl / base_equity * 100.0, 2) if base_equity > 0 else 0.0

    uptime_seconds = int(time.time() - min(started_at_candidates)) if started_at_candidates else 0

    return TradingStatus(
        running=running,
        paper_running=paper_running,
        live_running=live_running,
        paper_modes=paper_modes,
        mode=mode,
        active_symbols=sorted(active_symbols_set),
        open_trades=open_trades_count,
        daily_pnl=round(daily_pnl, 4),
        daily_pnl_pct=daily_pnl_pct,
        uptime_seconds=max(0, uptime_seconds),
    )


# ---------------------------------------------------------------------------
# Trade records
# ---------------------------------------------------------------------------

@router.get("/trades", response_model=list[TradeResponse])
def list_trades(
    db: Session = Depends(get_db),
    symbol: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    is_paper: Optional[bool] = Query(None),
    strategy_mode: Optional[str] = Query(None, pattern="^(balanced|breakout|classic|ribbon)$"),
    archive_id: Optional[int] = Query(None),
    limit: int = Query(50, ge=1, le=500),
):
    """Query trade records with optional filters (defaults to active unarchived trades)."""
    q = db.query(Trade)
    if archive_id is not None:
        q = q.filter(Trade.archive_id == archive_id)
    else:
        q = q.filter(Trade.archive_id.is_(None))
    if symbol:
        q = q.filter(Trade.symbol == symbol.upper())
    if status:
        q = q.filter(Trade.status == status)
    if is_paper is not None:
        q = q.filter(Trade.is_paper == is_paper)
    if strategy_mode:
        if strategy_mode == "balanced":
            q = q.filter(or_(Trade.strategy_mode == "balanced", Trade.strategy_mode.is_(None)))
        else:
            q = q.filter(Trade.strategy_mode == strategy_mode)
    trades = q.order_by(Trade.open_time.desc()).limit(limit).all()
    return [TradeResponse.model_validate(t) for t in trades]


@router.get("/trades/archives", response_model=list[TradeArchiveResponse])
def list_trade_archives(
    is_paper: Optional[bool] = Query(None),
    db: Session = Depends(get_db),
):
    """List saved trade archive batches (optionally filtered by is_paper, newest first)."""
    q = db.query(TradeArchive)
    if is_paper is not None:
        q = q.filter(TradeArchive.is_paper == bool(is_paper))
    rows = q.order_by(TradeArchive.id.desc()).all()
    return [TradeArchiveResponse.model_validate(r) for r in rows]


@router.get("/trades/archives/{archive_id}", response_model=TradeArchiveDetailResponse)
def get_trade_archive_detail(archive_id: int, db: Session = Depends(get_db)):
    """Get metadata and full trade list for a specific archive batch."""
    arc = db.query(TradeArchive).filter(TradeArchive.id == archive_id).first()
    if arc is None:
        raise HTTPException(status_code=404, detail="存档记录不存在")
    trades = (
        db.query(Trade)
        .filter(Trade.archive_id == archive_id)
        .order_by(Trade.open_time.desc())
        .all()
    )
    return TradeArchiveDetailResponse(
        archive=TradeArchiveResponse.model_validate(arc),
        trades=[TradeResponse.model_validate(t) for t in trades],
    )


@router.delete("/trades/archives/{archive_id}")
def delete_trade_archive(archive_id: int, db: Session = Depends(get_db)):
    """Delete an archived batch and its archived trade rows."""
    arc = db.query(TradeArchive).filter(TradeArchive.id == archive_id).first()
    if arc is None:
        raise HTTPException(status_code=404, detail="存档记录不存在")
    deleted_trades = db.query(Trade).filter(Trade.archive_id == archive_id).delete()
    db.delete(arc)
    db.commit()
    return {"status": "deleted", "id": archive_id, "deleted_trades": deleted_trades}


@router.post("/trades/archive", response_model=TradeArchiveResponse)
async def archive_trades(
    request: Request,
    is_paper: Optional[bool] = Query(None),
    body: Optional[ArchiveTradesRequest] = Body(default=None),
    db: Session = Depends(get_db),
):
    """
    Archive active trades (scoped to is_paper when provided) into a snapshot batch
    and reset that environment's active state back to initial values.
    Refuses if any LIVE position is still open when archiving live/all trades.
    """
    bot_lock = _get_bot_lock(request)
    async with bot_lock:
        if is_paper is not True:
            open_live = db.query(Trade).filter(
                Trade.status == "open",
                Trade.is_paper == False,  # noqa: E712
                Trade.archive_id.is_(None),
            ).count()
            if open_live > 0:
                raise HTTPException(
                    status_code=400,
                    detail=f"当前仍有 {open_live} 笔持仓中的实盘订单，请先平仓后再执行存档！",
                )

        arc_q = db.query(Trade).filter(Trade.archive_id.is_(None))
        if is_paper is not None:
            arc_q = arc_q.filter(Trade.is_paper == bool(is_paper))
        active_trades = arc_q.order_by(Trade.open_time.asc()).all()
        if not active_trades:
            raise HTTPException(status_code=400, detail="当前暂无可存档的交易记录")

        cfg_mgr = _get_config(request)
        cfg = cfg_mgr.get_all_cached() if (cfg_mgr is not None and hasattr(cfg_mgr, "get_all_cached")) else {}
        now_utc = datetime.now(timezone.utc)

        # Settle any still-open paper positions at current live price (with paper exit fee) under per-trade lock
        price_cache: dict[str, float] = {}
        settled_ids: list[int] = []
        for t in active_trades:
            if t.status == "open" and t.is_paper:
                t_lock = get_trade_close_lock(t.id)
                async with t_lock:
                    db.refresh(t)
                    if t.status == "open":
                        if t.symbol not in price_cache:
                            px = await _resolve_live_price(request, t.symbol, cfg, allow_spot=True)
                            price_cache[t.symbol] = float(px) if (px and px > 0) else float(t.entry_price)
                        exit_px = price_cache[t.symbol]
                        gross = (
                            (exit_px - t.entry_price) * t.quantity
                            if t.direction == "long"
                            else (t.entry_price - exit_px) * t.quantity
                        )
                        exit_fee = round(exit_px * t.quantity * DEFAULT_FEE_RATE, 6)
                        fee_val = round(float(t.fee or 0.0) + exit_fee, 6)
                        net_pnl = gross - fee_val
                        notional = t.entry_price * t.quantity
                        t.exit_price = exit_px
                        t.fee = fee_val
                        t.pnl = round(net_pnl, 4)
                        t.pnl_pct = round((net_pnl / notional * 100.0) if notional > 0 else 0.0, 4)
                        t.close_time = now_utc
                        t.close_reason = "archived"
                        t.status = "closed"
                        settled_ids.append(t.id)

        total_cnt = len(active_trades)
        closed_list = [t for t in active_trades if t.status == "closed"]
        closed_cnt = len(closed_list)
        win_cnt = sum(1 for t in closed_list if (t.pnl or 0.0) > 0)
        win_rate = round((win_cnt / closed_cnt * 100.0) if closed_cnt > 0 else 0.0, 2)
        total_pnl = round(sum(float(t.pnl or 0.0) for t in closed_list), 4)
        paper_cnt = sum(1 for t in active_trades if t.is_paper)
        live_cnt = total_cnt - paper_cnt

        def _utc_naive(dt_val: Optional[datetime]) -> Optional[datetime]:
            if dt_val is None:
                return None
            return dt_val.astimezone(timezone.utc).replace(tzinfo=None) if dt_val.tzinfo else dt_val

        now_naive = _utc_naive(now_utc)
        start_dt = min((_utc_naive(t.open_time) for t in active_trades if t.open_time), default=now_naive)
        end_dt = max(
            (_utc_naive(t.close_time or t.open_time) for t in active_trades if (t.close_time or t.open_time)),
            default=now_naive,
        )

        bj_now = now_utc.astimezone(timezone(timedelta(hours=8)))
        raw_title = (body.title or "").strip() if body else ""
        raw_note = (body.note or "").strip() if body else ""
        title = raw_title or f"存档 {bj_now.strftime('%Y-%m-%d %H:%M')}"

        arc_is_paper = bool(is_paper) if is_paper is not None else (paper_cnt == total_cnt and total_cnt > 0)
        arc = TradeArchive(
            title=title,
            note=raw_note or None,
            is_paper=arc_is_paper,
            total_trades=total_cnt,
            closed_trades=closed_cnt,
            win_trades=win_cnt,
            win_rate=win_rate,
            total_pnl=total_pnl,
            paper_trades=paper_cnt,
            live_trades=live_cnt,
            start_time=start_dt,
            end_time=end_dt,
            created_at=now_utc,
        )
        db.add(arc)
        db.flush()

        for t in active_trades:
            t.archive_id = arc.id
        db.commit()
        db.refresh(arc)
        for sid in settled_ids:
            release_trade_close_lock(sid)

        # Reset matching paper bots' in-memory positions, cooldowns, and signal state (A3-B4: NEVER wipe live post-close cooldown!)
        bots = _get_bots(request)
        for slot_key, bot in bots.items():
            if bot is None:
                continue
            bot_is_paper = getattr(bot, "is_paper", True)
            if is_paper is not None and bot_is_paper != bool(is_paper):
                continue
            if bot_is_paper:
                if hasattr(bot, "positions"):
                    bot.positions.clear()
                if hasattr(bot, "cooldown_until_ts"):
                    bot.cooldown_until_ts.clear()
                if hasattr(bot, "cooldown_last_dir"):
                    bot.cooldown_last_dir.clear()
                if hasattr(bot, "confirm_counts"):
                    for k in list(bot.confirm_counts.keys()):
                        bot.confirm_counts[k] = 0
                if hasattr(bot, "strategies"):
                    for st in bot.strategies.values():
                        st.reset()
                        st._ribbon_traded_cross_dir = None

    pnl_sign = "+" if total_pnl >= 0 else ""
    op_mode = "paper" if arc_is_paper else "live"
    record_operation_log(
        log_type="archive",
        title=f"交易记录存档 ({arc.title})",
        message=f"归档 {total_cnt} 笔交易（胜率 {win_rate:.1f}%，净盈亏 {pnl_sign}${total_pnl:.2f}），当前账户已恢复初始状态",
        level="info",
        mode=op_mode,
        db=db,
    )
    ws_manager = _get_ws_manager(request)
    if ws_manager is not None:
        await ws_manager.broadcast({"type": "trades_archived", "archive_id": arc.id, "is_paper": arc_is_paper, "mode": op_mode})
        await ws_manager.broadcast({"type": "operation_log", "is_paper": arc_is_paper, "mode": op_mode})

    return TradeArchiveResponse.model_validate(arc)


@router.get("/trades/{trade_id}", response_model=TradeResponse)
def get_trade(trade_id: int, db: Session = Depends(get_db)):
    """Get a single trade by ID."""
    trade = db.query(Trade).filter(Trade.id == trade_id).first()
    if trade is None:
        raise HTTPException(status_code=404, detail="Trade not found")
    return TradeResponse.model_validate(trade)


# ---------------------------------------------------------------------------
# Manual operations
# ---------------------------------------------------------------------------

@router.post("/simulate")
async def simulate_trade(
    request: Request,
    body: SimulateTradeRequest,
    db: Session = Depends(get_db),
):
    """
    Manually open a simulated (paper) trade and sync it with the running paper bot.
    """
    symbol = body.symbol
    direction = body.direction
    entry_price = body.entry_price

    from config import extract_env_settings

    config_mgr = getattr(request.app.state, "config", None)
    cfg = config_mgr.get_all_cached() if (config_mgr is not None and hasattr(config_mgr, "get_all_cached")) else {}
    paper_cfg = extract_env_settings(cfg, "paper")
    strategy_mode = MAStrategy.normalize_mode(
        body.strategy_mode or paper_cfg.get("strategy_mode") or cfg.get("strategy_mode") or "balanced"
    )

    # Prevent duplicate open paper position on the same symbol within the same strategy_mode
    dup_q = db.query(Trade).filter(
        Trade.symbol == symbol,
        Trade.status == "open",
        Trade.is_paper == True,  # noqa: E712
        Trade.archive_id.is_(None),
    )
    if strategy_mode == "balanced":
        dup_q = dup_q.filter(or_(Trade.strategy_mode == "balanced", Trade.strategy_mode.is_(None)))
    else:
        dup_q = dup_q.filter(Trade.strategy_mode == strategy_mode)
    existing_open = dup_q.first()
    if existing_open:
        raise HTTPException(
            status_code=409,
            detail=f"{symbol} 在该策略({strategy_mode})下已有一笔持仓中的模拟订单 (#{existing_open.id})，请先平仓后再开新仓",
        )

    # A3-B1: Prefer /demo paper SymbolConfig (is_paper=True), falling back to live SymbolConfig if absent
    sym_cfg = (
        db.query(SymbolConfig)
        .filter(SymbolConfig.symbol == symbol)
        .order_by(SymbolConfig.is_paper.desc())
        .first()
    )
    rr = sym_cfg.rr_ratio if sym_cfg else 1.5
    risk_pct = sym_cfg.risk_per_trade if sym_cfg else 0.01
    leverage = sym_cfg.leverage if sym_cfg else 5
    timeframe = sym_cfg.timeframe if sym_cfg else "1m"
    htf_timeframe = sym_cfg.htf_timeframe if sym_cfg else "15m"
    confirm_count = sym_cfg.confirm_candles if sym_cfg else 2
    trailing_activate_r = (
        float(sym_cfg.trailing_activate_r)
        if sym_cfg and getattr(sym_cfg, "trailing_activate_r", None) is not None
        else 0.88
    )
    breakeven_buffer = (
        float(sym_cfg.breakeven_buffer)
        if sym_cfg and getattr(sym_cfg, "breakeven_buffer", None) is not None
        else 0.003
    )
    trailing_ma = (
        str(sym_cfg.trailing_ma).lower()
        if sym_cfg and getattr(sym_cfg, "trailing_ma", None)
        else "ma25"
    )

    sl_pct = 0.005
    if direction == "long":
        sl = entry_price * (1 - sl_pct)
        tp = entry_price + (entry_price - sl) * rr
    else:
        sl = entry_price * (1 + sl_pct)
        tp = entry_price - (sl - entry_price) * rr

    price_risk = abs(entry_price - sl)
    balance = get_paper_equity(db, strategy_mode=strategy_mode)
    qty = MAStrategy.calc_position_size(
        capital=balance,
        risk_pct=risk_pct,
        entry_price=entry_price,
        sl_distance=price_risk,
        leverage=leverage,
    )
    if qty <= 0:
        raise HTTPException(status_code=400, detail="计算得到的开仓数量无效")

    now = datetime.now(timezone.utc)
    entry_fee = round(entry_price * qty * DEFAULT_FEE_RATE, 6)
    trade = Trade(
        symbol=symbol,
        direction=direction,
        entry_price=entry_price,
        stop_loss=sl,
        take_profit=tp,
        quantity=qty,
        status="open",
        is_paper=True,
        open_time=now,
        timeframe=timeframe,
        confirm_count=confirm_count,
        best_price=entry_price,
        initial_risk=price_risk,
        trailing_activate_r=trailing_activate_r,
        breakeven_buffer=breakeven_buffer,
        trailing_ma=trailing_ma,
        strategy_mode=strategy_mode,
        fee=entry_fee,
    )
    db.add(trade)
    db.commit()
    db.refresh(trade)

    # Register with the matching strategy paper bot so SL/TP/trailing monitoring covers manual paper trades too
    bots = _get_bots(request)
    paper_bot = bots.get(_paper_slot_key(strategy_mode)) or bots.get("paper")
    if paper_bot is not None and hasattr(paper_bot, "positions"):
        paper_bot.positions[symbol] = {
            "id": trade.id,
            "symbol": trade.symbol,
            "direction": trade.direction,
            "entry_price": trade.entry_price,
            "stop_loss": trade.stop_loss,
            "take_profit": trade.take_profit,
            "quantity": trade.quantity,
            "status": "open",
            "is_paper": True,
            "open_time": trade.open_time,
            "timeframe": trade.timeframe,
            "htf_timeframe": htf_timeframe,
            "exchange_order_id": None,
            "sl_order_id": None,
            "trailing_active": False,
            "trailing_activated_at": None,
            "best_price": trade.entry_price,
            "risk_r": price_risk,
            "trailing_activate_r": trailing_activate_r,
            "breakeven_buffer": breakeven_buffer,
            "trailing_ma": trailing_ma,
            "strategy_mode": strategy_mode,
            "entry_fee": entry_fee,
        }

    dir_label = "做多" if direction == "long" else "做空"
    record_operation_log(
        log_type="open",
        title=f"{symbol} {dir_label}开仓 (手动模拟)",
        message=f"入场价: {entry_price} | 止损: {sl:.4f} | 止盈: {tp:.4f} | 数量: {qty}",
        level="info",
        symbol=symbol,
        mode="paper",
        db=db,
    )
    record_system_log(
        f"[模拟开仓] {direction.upper()} {symbol} 价格:{entry_price} 止损:{sl:.4f} 止盈:{tp:.4f}",
        level="success",
        symbol=symbol,
        mode="paper",
        db=db,
    )

    ws_manager = _get_ws_manager(request)
    if ws_manager is not None:
        await ws_manager.broadcast({
            "type": "trade_opened",
            "is_paper": True,
            "mode": "paper",
            "trade": TradeResponse.model_validate(trade).model_dump(mode="json"),
        })
        await ws_manager.broadcast({"type": "operation_log", "is_paper": True, "mode": "paper"})

    return TradeResponse.model_validate(trade)


async def _resolve_live_price(request: Request, symbol: str, cfg: dict, allow_spot: bool = True) -> Optional[float]:
    """Fetch current market price from shared WS cache first, then shared/ephemeral DataFeed REST."""
    shared_ws = getattr(request.app.state, "ws_streamer", None)
    if shared_ws is not None:
        cached = shared_ws.get_cached_price(symbol, require_futures=not allow_spot)
        if cached and cached > 0:
            return float(cached)
    if allow_spot:
        feed = _get_shared_paper_feed(request.app, cfg, shared_ws=shared_ws)
    else:
        from data_feed import DataFeed
        feed = DataFeed(use_futures=True, proxy=cfg.get("http_proxy"), ws_streamer=shared_ws, allow_spot_fallback=False)
    return await asyncio.to_thread(feed.get_ticker, symbol)


def _find_bot_for_trade(bots: dict, trade: Trade):
    if not trade.is_paper:
        return bots.get("live")
    sm = MAStrategy.normalize_mode(getattr(trade, "strategy_mode", None) or "balanced")
    return bots.get(_paper_slot_key(sm)) or bots.get("paper")


@router.post("/trades/{trade_id}/close")
async def manual_close_trade(
    trade_id: int,
    request: Request,
    body: Optional[ManualCloseRequest] = Body(default=None),
    db: Session = Depends(get_db),
):
    """
    Manually close an open trade (supports both paper and live trades).
    Body is optional: if exit_price is omitted, fetches current market price (or real fill price for live).
    """
    trade = db.query(Trade).filter(Trade.id == trade_id).first()
    if trade is None:
        raise HTTPException(status_code=404, detail="Trade not found")
    if trade.status != "open":
        raise HTTPException(status_code=400, detail="Trade is not open")

    cfg_mgr = _get_config(request)
    cfg = cfg_mgr.get_all_cached() if cfg_mgr else {}
    bots = _get_bots(request)
    target_bot = _find_bot_for_trade(bots, trade)

    requested_price = body.exit_price if body is not None else None
    exit_price: Optional[float] = requested_price

    close_lock = get_trade_close_lock(trade_id)
    async with close_lock:
        db.refresh(trade)
        if trade.status != "open":
            return TradeResponse.model_validate(trade)

        close_fee = float(getattr(trade, "fee", 0.0) or 0.0)
        final_reason = "manual"

        if not trade.is_paper:
            # Live close: execute real reduceOnly market close on Binance Futures
            executor = getattr(target_bot, "executor", None) if target_bot is not None else None
            if executor is None or executor.exchange is None:
                exchange = _build_exchange(cfg, require_auth=True)
                if exchange is None:
                    raise HTTPException(status_code=400, detail="实盘平仓失败：未配置有效的 Binance API 凭证")
                executor = Executor(exchange=exchange, config=cfg, is_paper=False)

            if exit_price is None:
                exit_price = await _resolve_live_price(request, trade.symbol, cfg, allow_spot=False) or trade.entry_price

            try:
                close_res = await asyncio.to_thread(executor.close_trade, trade, exit_price, "manual")
                if isinstance(close_res, dict):
                    if close_res.get("exit_price"):
                        exit_price = float(close_res["exit_price"])
                    if close_res.get("fee") is not None:
                        close_fee = float(close_res["fee"])
                    if close_res.get("already_closed_on_exchange") and close_res.get("close_reason"):
                        final_reason = str(close_res["close_reason"])
            except Exception as exc:
                rearmed_id = getattr(exc, "rearmed_sl_order_id", None)
                if rearmed_id:
                    trade.sl_order_id = rearmed_id
                    db.commit()
                    if target_bot is not None and trade.symbol in getattr(target_bot, "positions", {}):
                        target_bot.positions[trade.symbol]["sl_order_id"] = rearmed_id
                logger.error("Manual live close failed for trade #%s (%s): %s", trade_id, trade.symbol, exc)
                raise HTTPException(status_code=502, detail=f"交易所平仓失败: {exc}")
        else:
            if exit_price is None:
                exit_price = await _resolve_live_price(request, trade.symbol, cfg, allow_spot=True)
                if not exit_price or exit_price <= 0:
                    raise HTTPException(
                        status_code=503,
                        detail=f"无法获取 {trade.symbol} 当前实时市价，请稍后重试或手动传入 exit_price",
                    )
            close_fee = round(close_fee + float(exit_price) * float(trade.quantity) * DEFAULT_FEE_RATE, 6)

        # Re-check open status inside lock before writing final P&L
        db.refresh(trade)
        if trade.status != "open":
            return TradeResponse.model_validate(trade)

        if trade.direction == "long":
            gross_pnl = (exit_price - trade.entry_price) * trade.quantity
        else:
            gross_pnl = (trade.entry_price - exit_price) * trade.quantity
        pnl = gross_pnl - close_fee
        notional = trade.entry_price * trade.quantity
        pnl_pct = (pnl / notional * 100.0) if notional > 0 else 0.0

        trade.exit_price = exit_price
        trade.pnl = round(pnl, 4)
        trade.pnl_pct = round(pnl_pct, 4)
        trade.fee = round(close_fee, 6)
        trade.close_time = datetime.now(timezone.utc)
        trade.close_reason = final_reason
        trade.status = "closed"
        db.commit()
        db.refresh(trade)
    release_trade_close_lock(trade_id)

    pnl_sign = "+" if trade.pnl >= 0 else ""
    record_operation_log(
        log_type="close",
        title=f"{trade.symbol} 平仓 (manual)",
        message=f"入场: {trade.entry_price} | 出场: {exit_price} | 盈亏: {pnl_sign}${trade.pnl:.2f} ({pnl_sign}{trade.pnl_pct:.2f}%)",
        level="success" if trade.pnl >= 0 else "warning",
        symbol=trade.symbol,
        mode="paper" if trade.is_paper else "live",
        db=db,
    )
    record_system_log(
        f"[手动平仓] {trade.symbol} #{trade.id} 出场:{exit_price} 盈亏:{pnl_sign}${trade.pnl:.2f} ({pnl_sign}{trade.pnl_pct:.2f}%)",
        level="success" if trade.pnl >= 0 else "warning",
        symbol=trade.symbol,
        mode="paper" if trade.is_paper else "live",
        db=db,
    )

    if target_bot is not None:
        if hasattr(target_bot, "positions"):
            pos = target_bot.positions.get(trade.symbol)
            pos_id = pos["id"] if isinstance(pos, dict) else getattr(pos, "id", None)
            if pos_id == trade.id or pos_id is None:
                target_bot.positions.pop(trade.symbol, None)
        if hasattr(target_bot, "register_close_cooldown"):
            target_bot.register_close_cooldown(
                trade.symbol, trade.timeframe, close_dt=trade.close_time, direction=trade.direction
            )

    env_mode = "paper" if trade.is_paper else "live"
    ws_manager = _get_ws_manager(request)
    if ws_manager is not None:
        await ws_manager.broadcast({
            "type": "trade_closed",
            "is_paper": trade.is_paper,
            "mode": env_mode,
            "trade": TradeResponse.model_validate(trade).model_dump(mode="json"),
        })
        await ws_manager.broadcast({"type": "operation_log", "is_paper": trade.is_paper, "mode": env_mode})

    try:
        from config import extract_env_settings
        from notifier import _format_neutral_symbol
        env_cfg = extract_env_settings(cfg, env_mode)
        notifier = TelegramNotifier(
            token=env_cfg.get("telegram_token"),
            chat_id=env_cfg.get("telegram_chat_id"),
            proxy=env_cfg.get("http_proxy") or cfg.get("http_proxy") or None,
            pushplus_token="" if trade.is_paper else cfg.get("pushplus_token"),
        )
        mode_tag = "PAPER" if trade.is_paper else "LIVE"
        emoji = "✅" if trade.pnl >= 0 else "❌"
        tg_msg = (
            f"{emoji} {trade.symbol} closed (manual) [{mode_tag}]\n"
            f"Entry: {trade.entry_price}  Exit: {exit_price}\n"
            f"PnL: {pnl_sign}${trade.pnl:.2f} ({pnl_sign}{trade.pnl_pct:.2f}%)"
        )
        wx_title = None
        wx_content = None
        if not trade.is_paper:
            sym_neutral = _format_neutral_symbol(trade.symbol)
            side_code = "L" if trade.direction == "long" else "S"
            wx_title = f"系统状态结算: {sym_neutral} ({pnl_sign}{trade.pnl:.2f})"
            wx_content = (
                f"事件: 实盘手动结算 ({side_code})\n"
                f"标的: {sym_neutral}\n"
                f"参考位: {trade.entry_price} | 结算位: {exit_price}\n"
                f"净变动: {pnl_sign}{trade.pnl:.2f} ({pnl_sign}{trade.pnl_pct:.2f}%)"
            )
        await notifier.send(tg_msg, parse_mode=None, wechat_title=wx_title, wechat_content=wx_content)
    except Exception as exc:
        logger.warning("Manual close Telegram notification failed: %s", exc)

    return TradeResponse.model_validate(trade)


@router.delete("/trades/{trade_id}")
@router.post("/trades/{trade_id}/delete")
def delete_trade(trade_id: int, request: Request, db: Session = Depends(get_db)):
    """Delete a single trade record by ID (refuses to delete an open live position)."""
    trade = db.query(Trade).filter(Trade.id == trade_id).first()
    if trade is None:
        raise HTTPException(status_code=404, detail="Trade not found")

    if trade.status == "open" and not trade.is_paper:
        raise HTTPException(
            status_code=400,
            detail="禁止直接删除持仓中的实盘记录（会导致交易所仓位脱离监控），请先点击平仓！",
        )

    if trade.status == "open":
        bots = _get_bots(request)
        target_bot = _find_bot_for_trade(bots, trade)
        if target_bot is not None and hasattr(target_bot, "positions"):
            pos = target_bot.positions.get(trade.symbol)
            pos_id = pos["id"] if isinstance(pos, dict) else getattr(pos, "id", None)
            if pos_id == trade_id:
                target_bot.positions.pop(trade.symbol, None)

    db.delete(trade)
    db.commit()
    return {"status": "deleted", "id": trade_id}


@router.delete("/trades")
@router.post("/trades/clear")
async def clear_trades(
    request: Request,
    is_paper: Optional[bool] = Query(None),
    db: Session = Depends(get_db),
):
    """Delete active unarchived trade records (scoped to is_paper when given; preserves saved archives)."""
    bot_lock = _get_bot_lock(request)
    async with bot_lock:
        if is_paper is not True:
            open_live = db.query(Trade).filter(
                Trade.status == "open",
                Trade.is_paper == False,  # noqa: E712
                Trade.archive_id.is_(None),
            ).count()
            if open_live > 0:
                raise HTTPException(
                    status_code=400,
                    detail=f"当前仍有 {open_live} 笔持仓中的实盘订单，禁止清空全部记录，请先平仓！",
                )

        del_q = db.query(Trade).filter(Trade.archive_id.is_(None))
        if is_paper is not None:
            del_q = del_q.filter(Trade.is_paper == bool(is_paper))
        deleted_count = del_q.delete()
        db.commit()

        bots = _get_bots(request)
        for bot in bots.values():
            if bot is None or not hasattr(bot, "positions"):
                continue
            if is_paper is None or getattr(bot, "is_paper", True) == bool(is_paper):
                bot.positions.clear()

        return {"status": "cleared", "deleted": deleted_count}


# ---------------------------------------------------------------------------
# K-line data
# ---------------------------------------------------------------------------

@router.get("/klines/{symbol}")
async def get_klines(
    symbol: str,
    request: Request,
    timeframe: str = Query("1m"),
    limit: int = Query(200, ge=10, le=1000),
    endTime: Optional[int] = Query(None, description="毫秒时间戳，获取早于此时间的K线"),
):
    """Return OHLCV + MA7/MA25/MA60 data for charting."""
    try:
        symbol = validate_symbol_str(symbol)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    if timeframe not in VALID_TIMEFRAMES:
        raise HTTPException(status_code=400, detail=f"不支持的时间框架: {timeframe}")

    config_mgr = getattr(request.app.state, "config", None)
    cfg = config_mgr.get_all_cached() if (config_mgr is not None and hasattr(config_mgr, "get_all_cached")) else {}

    exchange = _get_cached_public_exchange(cfg.get("http_proxy"))

    raw = []
    if exchange is not None and not endTime:
        def _fetch_ccxt_locked():
            with _public_exchange_call_lock:
                return exchange.fetch_ohlcv(symbol, timeframe, limit=limit + 60)

        try:
            raw = await asyncio.to_thread(_fetch_ccxt_locked)
        except Exception as exc:
            logger.warning("fetch_ohlcv for %s failed: %s", symbol, exc)

    if not raw:
        clean_symbol = symbol.replace("/", "").replace(":USDT", "").upper()
        fetch_limit = limit if endTime else (limit + 60)
        end_time_param = f"&endTime={endTime}" if endTime else ""
        endpoints = [
            f"https://fapi.binance.com/fapi/v1/klines?symbol={clean_symbol}&interval={timeframe}&limit={fetch_limit}{end_time_param}",
            f"https://data-api.binance.vision/api/v3/klines?symbol={clean_symbol}&interval={timeframe}&limit={fetch_limit}{end_time_param}",
            f"https://api.binance.com/api/v3/klines?symbol={clean_symbol}&interval={timeframe}&limit={fetch_limit}{end_time_param}",
        ]
        proxy = _normalize_httpx_proxy(cfg.get("http_proxy"))

        def _fetch_http():
            client_kwargs = {"timeout": 6.0}
            if proxy:
                client_kwargs["proxy"] = proxy
            with httpx.Client(**client_kwargs) as client:
                for endpoint in endpoints:
                    try:
                        resp = client.get(endpoint)
                        if resp.status_code == 200:
                            items = resp.json()
                            if items and isinstance(items, list):
                                return [
                                    [row[0], float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5])]
                                    for row in items
                                ]
                    except Exception as e:
                        logger.warning("Failed to fetch live candles from %s: %s", endpoint, e)
            return []

        raw = await asyncio.to_thread(_fetch_http)

    if not raw:
        logger.error("Failed to fetch real live candles for %s from all Binance endpoints.", symbol)
        raise HTTPException(
            status_code=503,
            detail=f"无法获取 {symbol} 的实时真实K线数据，请检查网络连接或全局设置中的代理配置。",
        )

    closes = [b[4] for b in raw]
    n = len(closes)

    def _ma(period: int) -> list:
        result = [None] * n
        if n < period:
            return result
        window_sum = sum(closes[:period])
        result[period - 1] = round(window_sum / period, 6)
        for i in range(period, n):
            window_sum += closes[i] - closes[i - period]
            result[i] = round(window_sum / period, 6)
        return result

    ma7 = _ma(7)
    ma25 = _ma(25)
    ma60 = _ma(60)

    data = [
        {
            "time": bar[0],
            "open": bar[1],
            "high": bar[2],
            "low": bar[3],
            "close": bar[4],
            "volume": bar[5],
            "ma7": ma7[i],
            "ma25": ma25[i],
            "ma60": ma60[i],
        }
        for i, bar in enumerate(raw)
    ]

    return {"symbol": symbol, "timeframe": timeframe, "data": data if endTime else data[-limit:]}


@router.get("/klines-range/{symbol}")
async def get_klines_range(
    symbol: str,
    request: Request,
    timeframe: str = Query("1m"),
    start_ms: int = Query(..., description="起始毫秒时间戳"),
    end_ms: int = Query(..., description="结束毫秒时间戳"),
    max_bars: int = Query(6000, ge=200, le=12000),
):
    """
    Return historical OHLCV + MA7/MA25/MA60 over [start_ms, end_ms] backed by SQLite
    cached_klines (instant for already-backtested ranges) + incremental Binance fetch.
    When the requested span exceeds *max_bars*, returns the latest *max_bars* ending at *end_ms*
    with has_more_left=True so the frontend K-line modal can lazy-load older chunks or jump to any trade.
    """
    from backtest_cache import load_ohlcv_with_cache

    try:
        symbol = validate_symbol_str(symbol)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    if timeframe not in VALID_TIMEFRAMES:
        raise HTTPException(status_code=400, detail=f"不支持的时间框架: {timeframe}")

    step_ms = TIMEFRAME_MS.get(timeframe, 60_000)
    now_ms = int(time.time() * 1000)
    eff_end_ms = min(max(int(end_ms), int(start_ms) + step_ms), now_ms + step_ms)
    req_start_ms = max(0, int(start_ms))

    total_est_bars = max(1, (eff_end_ms - req_start_ms) // step_ms)
    if total_est_bars > max_bars:
        eff_start_ms = eff_end_ms - max_bars * step_ms
        has_more_left = True
    else:
        eff_start_ms = req_start_ms
        has_more_left = False

    warmup_start_ms = max(0, eff_start_ms - 65 * step_ms)
    config_mgr = getattr(request.app.state, "config", None)
    cfg = config_mgr.get_all_cached() if (config_mgr is not None and hasattr(config_mgr, "get_all_cached")) else {}
    exchange = _get_cached_public_exchange(cfg.get("http_proxy"))

    try:
        raw = await asyncio.to_thread(
            load_ohlcv_with_cache, exchange, symbol, timeframe, warmup_start_ms, eff_end_ms
        )
    except Exception as exc:
        logger.warning("load_ohlcv_with_cache failed for %s %s: %s", symbol, timeframe, exc)
        raw = []

    # Append currently forming live bar when viewing recent real-time trades
    if eff_end_ms >= now_ms - 2 * step_ms and exchange is not None:
        def _fetch_tail():
            with _public_exchange_call_lock:
                return exchange.fetch_ohlcv(symbol, timeframe, limit=3)

        try:
            tail = await asyncio.to_thread(_fetch_tail)
            if tail:
                last_cached_ts = int(raw[-1][0]) if raw else -1
                for b in tail:
                    bts = int(b[0])
                    if bts > last_cached_ts and bts <= eff_end_ms:
                        raw.append([bts, float(b[1]), float(b[2]), float(b[3]), float(b[4]), float(b[5])])
                        last_cached_ts = bts
        except Exception:
            pass

    if not raw:
        raise HTTPException(
            status_code=503,
            detail=f"未能获取 {symbol} ({timeframe}) 该时间段的K线数据，请检查网络或代理设置。",
        )

    closes = [b[4] for b in raw]
    n = len(closes)

    def _ma(period: int) -> list:
        res = [None] * n
        if n < period:
            return res
        w_sum = sum(closes[:period])
        res[period - 1] = round(w_sum / period, 6)
        for idx in range(period, n):
            w_sum += closes[idx] - closes[idx - period]
            res[idx] = round(w_sum / period, 6)
        return res

    ma7 = _ma(7)
    ma25 = _ma(25)
    ma60 = _ma(60)

    bars_out = [
        [
            int(bar[0]),
            bar[1],
            bar[2],
            bar[3],
            bar[4],
            round(bar[5], 4),
            ma7[i],
            ma25[i],
            ma60[i],
        ]
        for i, bar in enumerate(raw)
        if int(bar[0]) >= eff_start_ms
    ]

    return {
        "symbol": symbol,
        "timeframe": timeframe,
        "start_ms": bars_out[0][0] if bars_out else eff_start_ms,
        "end_ms": bars_out[-1][0] if bars_out else eff_end_ms,
        "requested_start_ms": req_start_ms,
        "has_more_left": has_more_left,
        "bars": bars_out,
    }


# ---------------------------------------------------------------------------
# Operation Logs
# ---------------------------------------------------------------------------

@router.get("/logs", response_model=OperationLogPageResponse)
def list_operation_logs(
    log_type: Optional[str] = Query(None, description="Filter by log_type: open, close, start, stop, archive"),
    mode: Optional[str] = Query(None, pattern="^(paper|live)$"),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    db: Session = Depends(get_db),
):
    """Return paginated persistent operation logs ordered newest first."""
    q = db.query(OperationLog)
    if mode:
        q = q.filter(OperationLog.mode == mode)
    if log_type:
        q = q.filter(OperationLog.log_type == log_type)
    total = q.count()
    total_pages = max(1, (total + page_size - 1) // page_size)
    current_page = min(page, total_pages)
    items = (
        q.order_by(OperationLog.id.desc())
        .offset((current_page - 1) * page_size)
        .limit(page_size)
        .all()
    )
    return OperationLogPageResponse(
        items=items,
        total=total,
        page=current_page,
        page_size=page_size,
        total_pages=total_pages,
    )


@router.delete("/logs")
@router.post("/logs/clear")
def clear_operation_logs(
    mode: Optional[str] = Query(None, pattern="^(paper|live)$"),
    db: Session = Depends(get_db),
):
    """Clear operation logs (optionally scoped to mode=paper|live)."""
    q = db.query(OperationLog)
    if mode:
        q = q.filter(OperationLog.mode == mode)
    deleted = q.delete()
    db.commit()
    return {"status": "cleared", "deleted": deleted}



# ---------------------------------------------------------------------------
# Paper-Only Alpha Strategies (Strategy 1: short_squeeze, Strategy 2: blowoff_short)
# ---------------------------------------------------------------------------

def _validate_alpha_strategy(strategy: str) -> str:
    s = (strategy or "").strip().lower()
    if s not in ("short_squeeze", "blowoff_short"):
        raise HTTPException(status_code=400, detail="不支持的模拟策略类型，仅支持 short_squeeze 或 blowoff_short")
    return s


@router.get("/paper-alpha/{strategy}/trades")
def list_paper_alpha_trades(
    strategy: str,
    request: Request,
    status: str = Query("all", pattern="^(all|active|closed)$"),
    limit: int = Query(100, ge=1, le=500),
):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    return engine.build_snapshot_sync(strat, status=status, limit=limit)


@router.post("/paper-alpha/{strategy}/toggle")
async def toggle_paper_alpha_strategy(
    strategy: str,
    request: Request,
    enabled: bool = Query(...),
):
    strat = _validate_alpha_strategy(strategy)
    cfg_mgr = getattr(request.app.state, "config", None)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if cfg_mgr is None:
        raise HTTPException(status_code=503, detail="配置服务未初始化")
    setting_key = (
        "paper:squeeze_paper_enabled" if strat == "short_squeeze" else "paper:blowoff_paper_enabled"
    )
    cfg_mgr.set(setting_key, "1" if enabled else "0")
    if engine is not None:
        await engine.broadcast_snapshot(strat)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_toggle",
        title=f"{label}模拟盘开关切换",
        message=f"已{'开启' if enabled else '关闭'}{label}模拟自动开仓",
        level="info",
        mode="paper",
    )
    return {"strategy": strat, "enabled": enabled}


@router.post("/paper-alpha/{strategy}/scan")
async def trigger_paper_alpha_scan(strategy: str, request: Request):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    res = await engine.run_scan_cycle(strategy=strat, force_refresh=True)
    return {"status": "ok", "strategy": strat, "evaluated": res.get(strat, 0)}


@router.post("/paper-alpha/{strategy}/trades/{trade_id}/close")
async def manual_close_paper_alpha_trade(
    strategy: str,
    trade_id: int,
    request: Request,
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    target = (
        db.query(PaperAlphaTrade)
        .filter(PaperAlphaTrade.id == trade_id, PaperAlphaTrade.strategy == strat)
        .first()
    )
    if target is None or target.status == "closed":
        raise HTTPException(status_code=404, detail="未找到该模拟持仓或已平仓")
    closed = await engine.close_trade_manually(trade_id)
    if closed is None:
        raise HTTPException(status_code=404, detail="未找到该模拟持仓或已平仓")
    pnl_val = float(closed.get("realized_pnl") or 0.0)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_manual_close",
        title=f"{closed.get('symbol', '')} {label}手动平仓",
        message=(
            f"模拟单 #{trade_id} 手动平仓 | 入场: {closed.get('entry_price')} | "
            f"出场: {closed.get('exit_price')} | 净盈亏: {pnl_val:+.2f} U"
        ),
        level="success" if pnl_val >= 0 else "warning",
        symbol=closed.get("symbol"),
        mode="paper",
    )
    return {"status": "closed", "trade": closed}


@router.post("/paper-alpha/{strategy}/trades/clear")
async def clear_closed_paper_alpha_trades(
    strategy: str,
    request: Request,
    confirm: bool = Query(False),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    if not confirm:
        raise HTTPException(status_code=400, detail="清空模拟交易记录需二次确认（confirm=true）")
    cd_cutoff = datetime.now(timezone.utc) - timedelta(hours=2.0)
    q = db.query(PaperAlphaTrade).filter(
        PaperAlphaTrade.strategy == strat,
        PaperAlphaTrade.status == "closed",
        or_(
            PaperAlphaTrade.close_time.is_(None),
            PaperAlphaTrade.close_time < cd_cutoff,
            PaperAlphaTrade.close_reason != "stop_loss",
        ),
    )
    deleted = q.delete(synchronize_session=False)
    db.commit()
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is not None:
        await engine.broadcast_snapshot(strat)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_clear_trades",
        title=f"清空{label}已平仓记录",
        message=f"已清空 {deleted} 条{label}模拟已平仓记录",
        level="warning",
        mode="paper",
    )
    return {"status": "cleared", "deleted": deleted}


@router.get("/paper-alpha/{strategy}/signals")
def list_paper_alpha_signals(
    strategy: str,
    keyword: Optional[str] = Query(None),
    decision: Optional[str] = Query(None),
    days: int = Query(7, ge=0, le=365),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    q = db.query(PaperAlphaSignal).filter(PaperAlphaSignal.strategy == strat)
    if decision and decision in ("opened", "watching", "filtered"):
        q = q.filter(PaperAlphaSignal.decision == decision)
    if days > 0:
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        q = q.filter(PaperAlphaSignal.created_at >= cutoff)
    kw = (keyword or "").strip()
    if kw:
        like = f"%{kw}%"
        q = q.filter(
            or_(
                PaperAlphaSignal.symbol.ilike(like),
                PaperAlphaSignal.reason.ilike(like),
                PaperAlphaSignal.decision.ilike(like),
            )
        )
    total = q.count()
    rows = (
        q.order_by(PaperAlphaSignal.created_at.desc(), PaperAlphaSignal.id.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
        .all()
    )
    items = []
    for r in rows:
        dt = r.created_at
        if dt is not None and dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        items.append({
            "id": r.id,
            "strategy": r.strategy,
            "symbol": r.symbol,
            "decision": r.decision,
            "price": r.price,
            "funding_pct": r.funding_pct,
            "basis_pct": r.basis_pct,
            "change_24h_pct": r.change_24h_pct,
            "pullback_pct": r.pullback_pct,
            "quote_vol_24h": r.quote_vol_24h,
            "oi_usdt": r.oi_usdt,
            "oi_change_pct": r.oi_change_pct,
            "next_settle_mins": r.next_settle_mins,
            "reason": r.reason or "",
            "created_at": dt.isoformat() if dt else None,
        })
    return {
        "items": items,
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@router.post("/paper-alpha/{strategy}/signals/clear")
def clear_paper_alpha_signals(
    strategy: str,
    confirm: bool = Query(False),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    if not confirm:
        raise HTTPException(status_code=400, detail="清空扫描信号记录需二次确认（confirm=true）")
    deleted = (
        db.query(PaperAlphaSignal)
        .filter(PaperAlphaSignal.strategy == strat)
        .delete(synchronize_session=False)
    )
    db.commit()
    return {"status": "cleared", "deleted": deleted}


# ---------------------------------------------------------------------------
# System Logs (persistent homepage system/signal logs with keyword search)
# ---------------------------------------------------------------------------

@router.get("/system-logs", response_model=SystemLogPageResponse)
def list_system_logs(
    keyword: Optional[str] = Query(None, max_length=100, description="按关键字模糊筛选日志内容或交易对"),
    level: Optional[str] = Query(None, description="按级别筛选: info, success, warning, error"),
    mode: Optional[str] = Query(None, pattern="^(paper|live)$"),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    db: Session = Depends(get_db),
):
    """Return paginated persistent system logs ordered newest first, with keyword, level & mode filters."""
    q = db.query(SystemLog)
    if mode:
        q = q.filter(SystemLog.mode == mode)
    if level and level.strip():
        q = q.filter(SystemLog.level == level.strip().lower())
    if keyword and keyword.strip():
        kw = f"%{keyword.strip()}%"
        q = q.filter(
            or_(
                SystemLog.message.ilike(kw),
                SystemLog.symbol.ilike(kw),
            )
        )
    total = q.count()
    total_pages = max(1, (total + page_size - 1) // page_size)
    current_page = min(page, total_pages)
    items = (
        q.order_by(SystemLog.id.desc())
        .offset((current_page - 1) * page_size)
        .limit(page_size)
        .all()
    )
    return SystemLogPageResponse(
        items=items,
        total=total,
        page=current_page,
        page_size=page_size,
        total_pages=total_pages,
    )


@router.delete("/system-logs")
@router.post("/system-logs/clear")
def clear_system_logs(
    mode: Optional[str] = Query(None, pattern="^(paper|live)$"),
    db: Session = Depends(get_db),
):
    """Clear persistent system logs (optionally scoped to mode=paper|live)."""
    q = db.query(SystemLog)
    if mode:
        q = q.filter(SystemLog.mode == mode)
    deleted = q.delete()
    db.commit()
    return {"status": "cleared", "deleted": deleted}



# ---------------------------------------------------------------------------
# Paper-Only Alpha Strategies (Strategy 1: short_squeeze, Strategy 2: blowoff_short)
# ---------------------------------------------------------------------------

def _validate_alpha_strategy(strategy: str) -> str:
    s = (strategy or "").strip().lower()
    if s not in ("short_squeeze", "blowoff_short"):
        raise HTTPException(status_code=400, detail="不支持的模拟策略类型，仅支持 short_squeeze 或 blowoff_short")
    return s


@router.get("/paper-alpha/{strategy}/trades")
def list_paper_alpha_trades(
    strategy: str,
    request: Request,
    status: str = Query("all", pattern="^(all|active|closed)$"),
    limit: int = Query(100, ge=1, le=500),
):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    return engine.build_snapshot_sync(strat, status=status, limit=limit)


@router.post("/paper-alpha/{strategy}/toggle")
async def toggle_paper_alpha_strategy(
    strategy: str,
    request: Request,
    enabled: bool = Query(...),
):
    strat = _validate_alpha_strategy(strategy)
    cfg_mgr = getattr(request.app.state, "config", None)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if cfg_mgr is None:
        raise HTTPException(status_code=503, detail="配置服务未初始化")
    setting_key = (
        "paper:squeeze_paper_enabled" if strat == "short_squeeze" else "paper:blowoff_paper_enabled"
    )
    cfg_mgr.set(setting_key, "1" if enabled else "0")
    if engine is not None:
        await engine.broadcast_snapshot(strat)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_toggle",
        title=f"{label}模拟盘开关切换",
        message=f"已{'开启' if enabled else '关闭'}{label}模拟自动开仓",
        level="info",
        mode="paper",
    )
    return {"strategy": strat, "enabled": enabled}


@router.post("/paper-alpha/{strategy}/scan")
async def trigger_paper_alpha_scan(strategy: str, request: Request):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    res = await engine.run_scan_cycle(strategy=strat, force_refresh=True)
    return {"status": "ok", "strategy": strat, "evaluated": res.get(strat, 0)}


@router.post("/paper-alpha/{strategy}/trades/{trade_id}/close")
async def manual_close_paper_alpha_trade(
    strategy: str,
    trade_id: int,
    request: Request,
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    target = (
        db.query(PaperAlphaTrade)
        .filter(PaperAlphaTrade.id == trade_id, PaperAlphaTrade.strategy == strat)
        .first()
    )
    if target is None or target.status == "closed":
        raise HTTPException(status_code=404, detail="未找到该模拟持仓或已平仓")
    closed = await engine.close_trade_manually(trade_id)
    if closed is None:
        raise HTTPException(status_code=404, detail="未找到该模拟持仓或已平仓")
    pnl_val = float(closed.get("realized_pnl") or 0.0)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_manual_close",
        title=f"{closed.get('symbol', '')} {label}手动平仓",
        message=(
            f"模拟单 #{trade_id} 手动平仓 | 入场: {closed.get('entry_price')} | "
            f"出场: {closed.get('exit_price')} | 净盈亏: {pnl_val:+.2f} U"
        ),
        level="success" if pnl_val >= 0 else "warning",
        symbol=closed.get("symbol"),
        mode="paper",
    )
    return {"status": "closed", "trade": closed}


@router.post("/paper-alpha/{strategy}/trades/clear")
async def clear_closed_paper_alpha_trades(
    strategy: str,
    request: Request,
    confirm: bool = Query(False),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    if not confirm:
        raise HTTPException(status_code=400, detail="清空模拟交易记录需二次确认（confirm=true）")
    cd_cutoff = datetime.now(timezone.utc) - timedelta(hours=2.0)
    q = db.query(PaperAlphaTrade).filter(
        PaperAlphaTrade.strategy == strat,
        PaperAlphaTrade.status == "closed",
        or_(
            PaperAlphaTrade.close_time.is_(None),
            PaperAlphaTrade.close_time < cd_cutoff,
            PaperAlphaTrade.close_reason != "stop_loss",
        ),
    )
    deleted = q.delete(synchronize_session=False)
    db.commit()
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is not None:
        await engine.broadcast_snapshot(strat)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_clear_trades",
        title=f"清空{label}已平仓记录",
        message=f"已清空 {deleted} 条{label}模拟已平仓记录",
        level="warning",
        mode="paper",
    )
    return {"status": "cleared", "deleted": deleted}


@router.get("/paper-alpha/{strategy}/signals")
def list_paper_alpha_signals(
    strategy: str,
    keyword: Optional[str] = Query(None),
    decision: Optional[str] = Query(None),
    days: int = Query(7, ge=0, le=365),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    q = db.query(PaperAlphaSignal).filter(PaperAlphaSignal.strategy == strat)
    if decision and decision in ("opened", "watching", "filtered"):
        q = q.filter(PaperAlphaSignal.decision == decision)
    if days > 0:
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        q = q.filter(PaperAlphaSignal.created_at >= cutoff)
    kw = (keyword or "").strip()
    if kw:
        like = f"%{kw}%"
        q = q.filter(
            or_(
                PaperAlphaSignal.symbol.ilike(like),
                PaperAlphaSignal.reason.ilike(like),
                PaperAlphaSignal.decision.ilike(like),
            )
        )
    total = q.count()
    rows = (
        q.order_by(PaperAlphaSignal.created_at.desc(), PaperAlphaSignal.id.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
        .all()
    )
    items = []
    for r in rows:
        dt = r.created_at
        if dt is not None and dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        items.append({
            "id": r.id,
            "strategy": r.strategy,
            "symbol": r.symbol,
            "decision": r.decision,
            "price": r.price,
            "funding_pct": r.funding_pct,
            "basis_pct": r.basis_pct,
            "change_24h_pct": r.change_24h_pct,
            "pullback_pct": r.pullback_pct,
            "quote_vol_24h": r.quote_vol_24h,
            "oi_usdt": r.oi_usdt,
            "oi_change_pct": r.oi_change_pct,
            "next_settle_mins": r.next_settle_mins,
            "reason": r.reason or "",
            "created_at": dt.isoformat() if dt else None,
        })
    return {
        "items": items,
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@router.post("/paper-alpha/{strategy}/signals/clear")
def clear_paper_alpha_signals(
    strategy: str,
    confirm: bool = Query(False),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    if not confirm:
        raise HTTPException(status_code=400, detail="清空扫描信号记录需二次确认（confirm=true）")
    deleted = (
        db.query(PaperAlphaSignal)
        .filter(PaperAlphaSignal.strategy == strat)
        .delete(synchronize_session=False)
    )
    db.commit()
    return {"status": "cleared", "deleted": deleted}


@router.get("/market-anomalies")
def get_market_anomalies(request: Request):
    """Return real-time all-market volatility top movers and recent anomaly alerts (A3-B7)."""
    mon = getattr(request.app.state, "anomaly_monitor", None)
    if mon is None:
        return {"ws_connected": False, "top_movers": [], "recent_alerts": []}
    return {
        "ws_connected": bool(getattr(mon, "ws_connected", False)),
        "data_source": getattr(mon, "data_source", "disconnected"),
        "top_movers": list(getattr(mon, "top_movers", []) or []),
        "recent_alerts": list(getattr(mon, "recent_alerts", []) or []),
    }


@router.get("/market-anomalies/history")
def get_market_anomaly_history(
    keyword: Optional[str] = Query(None, max_length=100, description="模糊搜索币种、建议方向或逻辑说明"),
    symbol: Optional[str] = Query(None, description="按币种筛选，如 MAGMAUSDT"),
    direction: Optional[str] = Query(None, pattern="^(up|down)$"),
    mode: Optional[str] = Query(None, pattern="^(paper|live)$", description="页面环境（全市场异动数据全局共享）"),
    days: int = Query(30, ge=0, le=365, description="查询最近天数，0 表示不限"),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    db: Session = Depends(get_db),
):
    """Query paginated persisted all-market anomaly alert history with fuzzy keyword search."""
    q = db.query(MarketAnomalyLog)
    if days > 0:
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        q = q.filter(MarketAnomalyLog.created_at >= cutoff)
    if symbol and symbol.strip():
        q = q.filter(MarketAnomalyLog.symbol.ilike(f"%{symbol.strip()}%"))
    if direction:
        q = q.filter(MarketAnomalyLog.direction == direction)
    if keyword and keyword.strip():
        kw = f"%{keyword.strip()}%"
        q = q.filter(
            or_(
                MarketAnomalyLog.symbol.ilike(kw),
                MarketAnomalyLog.trend_label.ilike(kw),
                MarketAnomalyLog.action.ilike(kw),
                MarketAnomalyLog.reason.ilike(kw),
            )
        )
    total = q.count()
    total_pages = max(1, (total + page_size - 1) // page_size)
    current_page = min(page, total_pages)
    rows = (
        q.order_by(MarketAnomalyLog.created_at.desc(), MarketAnomalyLog.id.desc())
        .offset((current_page - 1) * page_size)
        .limit(page_size)
        .all()
    )
    items = []
    for r in rows:
        dt = r.created_at
        if dt is not None and dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        items.append({
            "id": r.id,
            "symbol": r.symbol,
            "direction": r.direction,
            "trend_label": r.trend_label,
            "window_minutes": r.window_minutes,
            "price": r.price,
            "win_low": r.win_low,
            "win_high": r.win_high,
            "amp_pct": r.amp_pct,
            "net_change_pct": r.net_change_pct,
            "quote_vol_24h": r.quote_vol_24h,
            "basis_pct": r.basis_pct,
            "funding_pct": r.funding_pct,
            "oi_usdt": r.oi_usdt,
            "action": r.action,
            "reason": r.reason,
            "created_at": dt.isoformat() if dt else None,
            "ts": dt.timestamp() if dt else 0.0,
        })
    return {
        "items": items,
        "total": total,
        "page": current_page,
        "page_size": page_size,
        "total_pages": total_pages,
    }


@router.delete("/market-anomalies/history")
@router.post("/market-anomalies/history/clear")
def clear_market_anomaly_history(
    request: Request,
    confirm: bool = Query(False, description="二次确认标记，必须传 true 才执行清空"),
    mode: str = Query("live", pattern="^(paper|live)$"),
    db: Session = Depends(get_db),
):
    """Clear persisted market anomaly alert history (live-only since history is global)."""
    if mode != "live":
        raise HTTPException(status_code=403, detail="全市场异动历史为全局共享数据，请在实盘页面执行清空")
    if not confirm:
        raise HTTPException(status_code=400, detail="清空异动历史需二次确认（confirm=true）")
    deleted = db.query(MarketAnomalyLog).delete()
    db.commit()
    mon = getattr(request.app.state, "anomaly_monitor", None)
    if mon is not None and hasattr(mon, "recent_alerts"):
        mon.recent_alerts.clear()
    client_ip = request.client.host if request.client else "unknown"
    record_operation_log(
        log_type="clear_anomaly_history",
        title="清空全市场异动记录",
        message=f"已清空 {deleted} 条全市场异动历史记录 (来源 IP: {client_ip})",
        level="warning",
        mode="live",
    )
    return {"status": "cleared", "deleted": deleted}



# ---------------------------------------------------------------------------
# Paper-Only Alpha Strategies (Strategy 1: short_squeeze, Strategy 2: blowoff_short)
# ---------------------------------------------------------------------------

def _validate_alpha_strategy(strategy: str) -> str:
    s = (strategy or "").strip().lower()
    if s not in ("short_squeeze", "blowoff_short"):
        raise HTTPException(status_code=400, detail="不支持的模拟策略类型，仅支持 short_squeeze 或 blowoff_short")
    return s


@router.get("/paper-alpha/{strategy}/trades")
def list_paper_alpha_trades(
    strategy: str,
    request: Request,
    status: str = Query("all", pattern="^(all|active|closed)$"),
    limit: int = Query(100, ge=1, le=500),
):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    return engine.build_snapshot_sync(strat, status=status, limit=limit)


@router.post("/paper-alpha/{strategy}/toggle")
async def toggle_paper_alpha_strategy(
    strategy: str,
    request: Request,
    enabled: bool = Query(...),
):
    strat = _validate_alpha_strategy(strategy)
    cfg_mgr = getattr(request.app.state, "config", None)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if cfg_mgr is None:
        raise HTTPException(status_code=503, detail="配置服务未初始化")
    setting_key = (
        "paper:squeeze_paper_enabled" if strat == "short_squeeze" else "paper:blowoff_paper_enabled"
    )
    cfg_mgr.set(setting_key, "1" if enabled else "0")
    if engine is not None:
        await engine.broadcast_snapshot(strat)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_toggle",
        title=f"{label}模拟盘开关切换",
        message=f"已{'开启' if enabled else '关闭'}{label}模拟自动开仓",
        level="info",
        mode="paper",
    )
    return {"strategy": strat, "enabled": enabled}


@router.post("/paper-alpha/{strategy}/scan")
async def trigger_paper_alpha_scan(strategy: str, request: Request):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    res = await engine.run_scan_cycle(strategy=strat, force_refresh=True)
    return {"status": "ok", "strategy": strat, "evaluated": res.get(strat, 0)}


@router.post("/paper-alpha/{strategy}/trades/{trade_id}/close")
async def manual_close_paper_alpha_trade(
    strategy: str,
    trade_id: int,
    request: Request,
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    target = (
        db.query(PaperAlphaTrade)
        .filter(PaperAlphaTrade.id == trade_id, PaperAlphaTrade.strategy == strat)
        .first()
    )
    if target is None or target.status == "closed":
        raise HTTPException(status_code=404, detail="未找到该模拟持仓或已平仓")
    closed = await engine.close_trade_manually(trade_id)
    if closed is None:
        raise HTTPException(status_code=404, detail="未找到该模拟持仓或已平仓")
    pnl_val = float(closed.get("realized_pnl") or 0.0)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_manual_close",
        title=f"{closed.get('symbol', '')} {label}手动平仓",
        message=(
            f"模拟单 #{trade_id} 手动平仓 | 入场: {closed.get('entry_price')} | "
            f"出场: {closed.get('exit_price')} | 净盈亏: {pnl_val:+.2f} U"
        ),
        level="success" if pnl_val >= 0 else "warning",
        symbol=closed.get("symbol"),
        mode="paper",
    )
    return {"status": "closed", "trade": closed}


@router.post("/paper-alpha/{strategy}/trades/clear")
async def clear_closed_paper_alpha_trades(
    strategy: str,
    request: Request,
    confirm: bool = Query(False),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    if not confirm:
        raise HTTPException(status_code=400, detail="清空模拟交易记录需二次确认（confirm=true）")
    cd_cutoff = datetime.now(timezone.utc) - timedelta(hours=2.0)
    q = db.query(PaperAlphaTrade).filter(
        PaperAlphaTrade.strategy == strat,
        PaperAlphaTrade.status == "closed",
        or_(
            PaperAlphaTrade.close_time.is_(None),
            PaperAlphaTrade.close_time < cd_cutoff,
            PaperAlphaTrade.close_reason != "stop_loss",
        ),
    )
    deleted = q.delete(synchronize_session=False)
    db.commit()
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is not None:
        await engine.broadcast_snapshot(strat)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_clear_trades",
        title=f"清空{label}已平仓记录",
        message=f"已清空 {deleted} 条{label}模拟已平仓记录",
        level="warning",
        mode="paper",
    )
    return {"status": "cleared", "deleted": deleted}


@router.get("/paper-alpha/{strategy}/signals")
def list_paper_alpha_signals(
    strategy: str,
    keyword: Optional[str] = Query(None),
    decision: Optional[str] = Query(None),
    days: int = Query(7, ge=0, le=365),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    q = db.query(PaperAlphaSignal).filter(PaperAlphaSignal.strategy == strat)
    if decision and decision in ("opened", "watching", "filtered"):
        q = q.filter(PaperAlphaSignal.decision == decision)
    if days > 0:
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        q = q.filter(PaperAlphaSignal.created_at >= cutoff)
    kw = (keyword or "").strip()
    if kw:
        like = f"%{kw}%"
        q = q.filter(
            or_(
                PaperAlphaSignal.symbol.ilike(like),
                PaperAlphaSignal.reason.ilike(like),
                PaperAlphaSignal.decision.ilike(like),
            )
        )
    total = q.count()
    rows = (
        q.order_by(PaperAlphaSignal.created_at.desc(), PaperAlphaSignal.id.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
        .all()
    )
    items = []
    for r in rows:
        dt = r.created_at
        if dt is not None and dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        items.append({
            "id": r.id,
            "strategy": r.strategy,
            "symbol": r.symbol,
            "decision": r.decision,
            "price": r.price,
            "funding_pct": r.funding_pct,
            "basis_pct": r.basis_pct,
            "change_24h_pct": r.change_24h_pct,
            "pullback_pct": r.pullback_pct,
            "quote_vol_24h": r.quote_vol_24h,
            "oi_usdt": r.oi_usdt,
            "oi_change_pct": r.oi_change_pct,
            "next_settle_mins": r.next_settle_mins,
            "reason": r.reason or "",
            "created_at": dt.isoformat() if dt else None,
        })
    return {
        "items": items,
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@router.post("/paper-alpha/{strategy}/signals/clear")
def clear_paper_alpha_signals(
    strategy: str,
    confirm: bool = Query(False),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    if not confirm:
        raise HTTPException(status_code=400, detail="清空扫描信号记录需二次确认（confirm=true）")
    deleted = (
        db.query(PaperAlphaSignal)
        .filter(PaperAlphaSignal.strategy == strat)
        .delete(synchronize_session=False)
    )
    db.commit()
    return {"status": "cleared", "deleted": deleted}


# ---------------------------------------------------------------------------
# Independent Anomaly Auto-Trader (Paper / Sub-account Live)
# ---------------------------------------------------------------------------

@router.get("/anomaly-trades")
def list_anomaly_trades(
    request: Request,
    status: str = Query("all", pattern="^(all|active|closed)$"),
    mode: Optional[str] = Query(None, pattern="^(all|paper|live)$"),
    limit: int = Query(100, ge=1, le=500),
    db: Session = Depends(get_db),
):
    """Return summary stats and position list for the independent AnomalyAutoTrader."""
    from anomaly_trader import AnomalyAutoTrader

    trader: Optional[AnomalyAutoTrader] = getattr(request.app.state, "anomaly_trader", None)
    filter_mode = mode if mode in ("paper", "live") else "paper"
    cfg = trader._read_settings(filter_mode) if trader is not None else {}

    base_q = db.query(AnomalyTrade)
    if filter_mode in ("paper", "live"):
        base_q = base_q.filter(AnomalyTrade.mode == filter_mode)
    all_rows = base_q.order_by(AnomalyTrade.id.desc()).all()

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

    live_cfg = trader._read_settings("live") if trader is not None else {}
    sub_k = (live_cfg.get("sub_binance_key") or "").strip()
    sub_s = (live_cfg.get("sub_binance_secret") or "").strip()
    main_k = (live_cfg.get("main_binance_key") or "").strip()
    live_ready = bool(sub_k and sub_s and (not main_k or sub_k != main_k))

    return {
        "enabled": bool(cfg.get("enabled", False)),
        "mode": filter_mode,
        "filter_mode": filter_mode,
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
        "unrealized_pnl": round(total_unrealized, 2),
        "total_pnl": round(total_realized + total_unrealized, 2),
        "total_funding_paid": round(total_funding, 2),
        "items": [AnomalyAutoTrader.serialize_trade(r) for r in chosen],
    }


@router.post("/anomaly-trades/{trade_id}/close")
async def manual_close_anomaly_trade(
    trade_id: int,
    request: Request,
    mode: Optional[str] = Query(None, pattern="^(paper|live)$"),
    db: Session = Depends(get_db),
):
    """Manually close an active anomaly auto-trade position (with environment mode guard)."""
    trader = getattr(request.app.state, "anomaly_trader", None)
    if trader is None:
        raise HTTPException(status_code=503, detail="异动自动交易执行器未初始化")
    target = db.query(AnomalyTrade).filter(AnomalyTrade.id == trade_id).first()
    if target is None or target.status == "closed":
        raise HTTPException(status_code=404, detail="未找到该持仓或已平仓")
    if mode is not None and target.mode != mode:
        raise HTTPException(status_code=403, detail="禁止跨环境平仓（模拟盘/实盘模式不匹配）")
    try:
        closed = await trader.close_trade_manually(trade_id)
    except RuntimeError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"交易所实盘平仓失败: {exc}")
    if closed is None:
        raise HTTPException(status_code=404, detail="未找到该持仓或已平仓")
    # Note: live mode already writes OperationLog inside _execute_live_close_and_persist; write for paper here
    if closed.get("mode") != "live":
        pnl_val = float(closed.get("realized_pnl") or 0.0)
        record_operation_log(
            log_type="anomaly_manual_close",
            title=f"{closed.get('symbol', '')} 异动单手动平仓",
            message=(
                f"异动单 #{trade_id} 手动平仓 | 入场: {closed.get('entry_price')} | "
                f"出场: {closed.get('exit_price')} | 累计净盈亏: {pnl_val:+.2f} U"
            ),
            level="success" if pnl_val >= 0 else "warning",
            symbol=closed.get("symbol"),
            mode=closed.get("mode") or "paper",
        )
    return {"status": "closed", "trade": closed}


@router.post("/anomaly-trades/clear")
async def clear_closed_anomaly_trades(
    request: Request,
    mode: str = Query("paper", pattern="^(paper|live)$"),
    confirm: bool = Query(False, description="二次确认标记，必须传 true 才执行清空"),
    db: Session = Depends(get_db),
):
    """Clear closed anomaly trade records (preserves active positions & recent SL cooldown records)."""
    if not confirm:
        raise HTTPException(status_code=400, detail="清空异动交易记录需二次确认（confirm=true）")
    trader = getattr(request.app.state, "anomaly_trader", None)
    sl_cd_hours = float(trader._read_settings(mode).get("sl_cooldown_hours", 2.0)) if trader else 2.0
    q = db.query(AnomalyTrade).filter(AnomalyTrade.mode == mode, AnomalyTrade.status == "closed")
    if sl_cd_hours > 0:
        cd_cutoff = datetime.now(timezone.utc) - timedelta(hours=sl_cd_hours)
        # Preserve closed SL/liquidation records still inside active cooldown window (H-9)
        q = q.filter(
            or_(
                AnomalyTrade.close_time.is_(None),
                AnomalyTrade.close_time < cd_cutoff,
                ~AnomalyTrade.close_reason.in_(["stop_loss", "liquidation", "exchange_closed"]),
            )
        )
    deleted = q.delete(synchronize_session=False)
    db.commit()
    if trader is not None and hasattr(trader, "broadcast_snapshot"):
        await trader.broadcast_snapshot(mode)
    client_ip = request.client.host if request.client else "unknown"
    record_operation_log(
        log_type="clear_anomaly_trades",
        title="清空异动自动交易记录",
        message=f"已清空 {mode} 模式下 {deleted} 条已平仓异动自动交易记录 (来源 IP: {client_ip})",
        level="warning",
        mode=mode,
    )
    return {"status": "cleared", "deleted": deleted}


# ---------------------------------------------------------------------------
# Paper-Only Alpha Strategies (Strategy 1: short_squeeze, Strategy 2: blowoff_short)
# ---------------------------------------------------------------------------

def _validate_alpha_strategy(strategy: str) -> str:
    s = (strategy or "").strip().lower()
    if s not in ("short_squeeze", "blowoff_short"):
        raise HTTPException(status_code=400, detail="不支持的模拟策略类型，仅支持 short_squeeze 或 blowoff_short")
    return s


@router.get("/paper-alpha/{strategy}/trades")
def list_paper_alpha_trades(
    strategy: str,
    request: Request,
    status: str = Query("all", pattern="^(all|active|closed)$"),
    limit: int = Query(100, ge=1, le=500),
):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    return engine.build_snapshot_sync(strat, status=status, limit=limit)


@router.post("/paper-alpha/{strategy}/toggle")
async def toggle_paper_alpha_strategy(
    strategy: str,
    request: Request,
    enabled: bool = Query(...),
):
    strat = _validate_alpha_strategy(strategy)
    cfg_mgr = getattr(request.app.state, "config", None)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if cfg_mgr is None:
        raise HTTPException(status_code=503, detail="配置服务未初始化")
    setting_key = (
        "paper:squeeze_paper_enabled" if strat == "short_squeeze" else "paper:blowoff_paper_enabled"
    )
    cfg_mgr.set(setting_key, "1" if enabled else "0")
    if engine is not None:
        await engine.broadcast_snapshot(strat)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_toggle",
        title=f"{label}模拟盘开关切换",
        message=f"已{'开启' if enabled else '关闭'}{label}模拟自动开仓",
        level="info",
        mode="paper",
    )
    return {"strategy": strat, "enabled": enabled}


@router.post("/paper-alpha/{strategy}/scan")
async def trigger_paper_alpha_scan(strategy: str, request: Request):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    res = await engine.run_scan_cycle(strategy=strat, force_refresh=True)
    return {"status": "ok", "strategy": strat, "evaluated": res.get(strat, 0)}


@router.post("/paper-alpha/{strategy}/trades/{trade_id}/close")
async def manual_close_paper_alpha_trade(
    strategy: str,
    trade_id: int,
    request: Request,
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is None:
        raise HTTPException(status_code=503, detail="模拟策略引擎未初始化")
    target = (
        db.query(PaperAlphaTrade)
        .filter(PaperAlphaTrade.id == trade_id, PaperAlphaTrade.strategy == strat)
        .first()
    )
    if target is None or target.status == "closed":
        raise HTTPException(status_code=404, detail="未找到该模拟持仓或已平仓")
    closed = await engine.close_trade_manually(trade_id)
    if closed is None:
        raise HTTPException(status_code=404, detail="未找到该模拟持仓或已平仓")
    pnl_val = float(closed.get("realized_pnl") or 0.0)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_manual_close",
        title=f"{closed.get('symbol', '')} {label}手动平仓",
        message=(
            f"模拟单 #{trade_id} 手动平仓 | 入场: {closed.get('entry_price')} | "
            f"出场: {closed.get('exit_price')} | 净盈亏: {pnl_val:+.2f} U"
        ),
        level="success" if pnl_val >= 0 else "warning",
        symbol=closed.get("symbol"),
        mode="paper",
    )
    return {"status": "closed", "trade": closed}


@router.post("/paper-alpha/{strategy}/trades/clear")
async def clear_closed_paper_alpha_trades(
    strategy: str,
    request: Request,
    confirm: bool = Query(False),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    if not confirm:
        raise HTTPException(status_code=400, detail="清空模拟交易记录需二次确认（confirm=true）")
    cd_cutoff = datetime.now(timezone.utc) - timedelta(hours=2.0)
    q = db.query(PaperAlphaTrade).filter(
        PaperAlphaTrade.strategy == strat,
        PaperAlphaTrade.status == "closed",
        or_(
            PaperAlphaTrade.close_time.is_(None),
            PaperAlphaTrade.close_time < cd_cutoff,
            PaperAlphaTrade.close_reason != "stop_loss",
        ),
    )
    deleted = q.delete(synchronize_session=False)
    db.commit()
    engine = getattr(request.app.state, "paper_alpha_engine", None)
    if engine is not None:
        await engine.broadcast_snapshot(strat)
    label = "负费率逼空" if strat == "short_squeeze" else "妖币衰竭做空"
    record_operation_log(
        log_type=f"{strat}_clear_trades",
        title=f"清空{label}已平仓记录",
        message=f"已清空 {deleted} 条{label}模拟已平仓记录",
        level="warning",
        mode="paper",
    )
    return {"status": "cleared", "deleted": deleted}


@router.get("/paper-alpha/{strategy}/signals")
def list_paper_alpha_signals(
    strategy: str,
    keyword: Optional[str] = Query(None),
    decision: Optional[str] = Query(None),
    days: int = Query(7, ge=0, le=365),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    q = db.query(PaperAlphaSignal).filter(PaperAlphaSignal.strategy == strat)
    if decision and decision in ("opened", "watching", "filtered"):
        q = q.filter(PaperAlphaSignal.decision == decision)
    if days > 0:
        cutoff = datetime.now(timezone.utc) - timedelta(days=days)
        q = q.filter(PaperAlphaSignal.created_at >= cutoff)
    kw = (keyword or "").strip()
    if kw:
        like = f"%{kw}%"
        q = q.filter(
            or_(
                PaperAlphaSignal.symbol.ilike(like),
                PaperAlphaSignal.reason.ilike(like),
                PaperAlphaSignal.decision.ilike(like),
            )
        )
    total = q.count()
    rows = (
        q.order_by(PaperAlphaSignal.created_at.desc(), PaperAlphaSignal.id.desc())
        .offset((page - 1) * page_size)
        .limit(page_size)
        .all()
    )
    items = []
    for r in rows:
        dt = r.created_at
        if dt is not None and dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        items.append({
            "id": r.id,
            "strategy": r.strategy,
            "symbol": r.symbol,
            "decision": r.decision,
            "price": r.price,
            "funding_pct": r.funding_pct,
            "basis_pct": r.basis_pct,
            "change_24h_pct": r.change_24h_pct,
            "pullback_pct": r.pullback_pct,
            "quote_vol_24h": r.quote_vol_24h,
            "oi_usdt": r.oi_usdt,
            "oi_change_pct": r.oi_change_pct,
            "next_settle_mins": r.next_settle_mins,
            "reason": r.reason or "",
            "created_at": dt.isoformat() if dt else None,
        })
    return {
        "items": items,
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@router.post("/paper-alpha/{strategy}/signals/clear")
def clear_paper_alpha_signals(
    strategy: str,
    confirm: bool = Query(False),
    db: Session = Depends(get_db),
):
    strat = _validate_alpha_strategy(strategy)
    if not confirm:
        raise HTTPException(status_code=400, detail="清空扫描信号记录需二次确认（confirm=true）")
    deleted = (
        db.query(PaperAlphaSignal)
        .filter(PaperAlphaSignal.strategy == strat)
        .delete(synchronize_session=False)
    )
    db.commit()
    return {"status": "cleared", "deleted": deleted}

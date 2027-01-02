"""
SQLAlchemy models and database initialization for MA Auto Trader.
Database: SQLite at data/trading.db
"""

import os
import sys
import hashlib
import hmac
import secrets
from datetime import datetime, timezone
from sqlalchemy import (
    Boolean, Column, DateTime, Float, Integer, String, Index, UniqueConstraint, text,
    create_engine, event
)
from sqlalchemy.orm import declarative_base, sessionmaker

# Prevent dual-module loading ("database" vs "backend.database") from creating two Engines / ORM Bases
sys.modules.setdefault("database", sys.modules[__name__])
sys.modules.setdefault("backend.database", sys.modules[__name__])

# ---------------------------------------------------------------------------
# Engine setup
# ---------------------------------------------------------------------------
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB_PATH = os.path.join(BASE_DIR, "data", "trading.db")
DATABASE_URL = f"sqlite:///{DB_PATH}"

engine = create_engine(
    DATABASE_URL,
    connect_args={
        "check_same_thread": False,  # required for SQLite + FastAPI
        "timeout": 60.0,              # wait up to 60s for lock release
    },
    echo=False,
)

# Enable WAL mode for high concurrency between web server and background tasks
@event.listens_for(engine, "connect")
def set_sqlite_pragma(dbapi_connection, connection_record):
    cursor = dbapi_connection.cursor()
    cursor.execute("PRAGMA journal_mode=WAL;")
    cursor.execute("PRAGMA synchronous=NORMAL;")
    cursor.close()

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


# ---------------------------------------------------------------------------
# ORM Models
# ---------------------------------------------------------------------------

class SettingModel(Base):
    __tablename__ = "settings"

    key = Column(String, primary_key=True)
    value = Column(String)


class UserModel(Base):
    """Web admin user credentials."""
    __tablename__ = "users"

    id = Column(Integer, primary_key=True, autoincrement=True)
    username = Column(String(50), unique=True, nullable=False)
    password_hash = Column(String(255), nullable=False)
    salt = Column(String(64), nullable=False)
    must_change_password = Column(Boolean, default=False, nullable=False)
    updated_at = Column(
        DateTime,
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )


class SymbolConfig(Base):
    __tablename__ = "symbol_configs"
    __table_args__ = (
        UniqueConstraint("symbol", "is_paper", name="uix_symbol_paper"),
    )

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String, nullable=False)                    # e.g. "BTCUSDT"
    is_paper = Column(Boolean, default=False, nullable=False)  # False=实盘, True=模拟盘
    timeframe = Column(String, default="1m")                   # "1m","5m","15m"
    htf_timeframe = Column(String, default="15m")              # 高时间框架
    confirm_candles = Column(Integer, default=2)               # 连续确认K线数
    leverage = Column(Integer, default=5)
    risk_per_trade = Column(Float, default=0.01)               # 1% 账户风险
    rr_ratio = Column(Float, default=1.5)                      # 盈亏比
    trailing_activate_r = Column(Float, default=0.88)          # 浮盈达多少 R 开启保本与均线追踪
    breakeven_buffer = Column(Float, default=0.003)            # 保本缓冲比例（0.003 = 0.3%）
    trailing_ma = Column(String(10), default="ma25")           # 追踪均线轨道（"ma25" | "ma60"）
    enabled = Column(Boolean, default=True)


class Trade(Base):
    __tablename__ = "trades"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String, nullable=False)
    direction = Column(String, nullable=False)                 # "long" or "short"
    entry_price = Column(Float, nullable=False)
    exit_price = Column(Float, nullable=True)
    stop_loss = Column(Float, nullable=False)
    take_profit = Column(Float, nullable=False)
    quantity = Column(Float, nullable=False)
    status = Column(String, default="open")                    # "open","closed","stopped"
    close_reason = Column(String, nullable=True)
    pnl = Column(Float, nullable=True)
    pnl_pct = Column(Float, nullable=True)
    is_paper = Column(Boolean, default=False)
    open_time = Column(DateTime, nullable=False)
    close_time = Column(DateTime, nullable=True)
    timeframe = Column(String, nullable=False)
    confirm_count = Column(Integer, default=0)
    ma7_at_entry = Column(Float, nullable=True)
    ma25_at_entry = Column(Float, nullable=True)
    ma60_at_entry = Column(Float, nullable=True)
    exchange_order_id = Column(String, nullable=True)
    sl_order_id = Column(String, nullable=True)
    trailing_active = Column(Boolean, default=False)
    trailing_activated_at = Column(DateTime, nullable=True)    # 激活移动止盈的时刻，防止读旧 K 线误平仓
    best_price = Column(Float, nullable=True)                  # 持仓期间最优极值价格（重启后恢复 R-Ratchet 阶梯锁盈）
    initial_risk = Column(Float, nullable=True)                # 开仓时 1R 距离（|entry - 初始止损|），重启后用于分档止盈
    trailing_activate_r = Column(Float, nullable=True)         # 开仓时该交易对的追踪触发 R
    breakeven_buffer = Column(Float, nullable=True)            # 开仓时该交易对的保本缓冲比例
    trailing_ma = Column(String(10), nullable=True)            # 开仓时该交易对的追踪均线（"ma25" | "ma60"）
    strategy_mode = Column(String(20), nullable=True)          # 开仓时策略模式（"balanced" | "breakout" | "classic" | "ribbon"）
    fee = Column(Float, default=0.0)                           # 累计手续费（USDT）
    archive_id = Column(Integer, nullable=True, index=True)    # 归属存档批次 ID（NULL 表示当前活动记录）


class TradeArchive(Base):
    """Archived batch of trades created when user archives & resets current session."""
    __tablename__ = "trade_archives"

    id = Column(Integer, primary_key=True, autoincrement=True)
    title = Column(String(120), nullable=False)
    note = Column(String(500), nullable=True)
    is_paper = Column(Boolean, default=False, nullable=False)
    total_trades = Column(Integer, default=0)
    closed_trades = Column(Integer, default=0)
    win_trades = Column(Integer, default=0)
    win_rate = Column(Float, default=0.0)
    total_pnl = Column(Float, default=0.0)
    paper_trades = Column(Integer, default=0)
    live_trades = Column(Integer, default=0)
    start_time = Column(DateTime, nullable=True)
    end_time = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), nullable=False, index=True)


class SessionTokenModel(Base):
    """Persistent login session tokens (survives service restarts)."""
    __tablename__ = "session_tokens"

    token = Column(String(128), primary_key=True)
    user_id = Column(Integer, nullable=False, index=True)
    username = Column(String(50), nullable=False)
    expires_at = Column(Float, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))


class OperationLog(Base):
    """Persistent operation logs (open, close, system start, system stop)."""
    __tablename__ = "operation_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    log_type = Column(String(32), nullable=False, index=True)   # "open" | "close" | "start" | "stop"
    level = Column(String(16), default="info", nullable=False)   # "info" | "success" | "warning" | "error"
    symbol = Column(String(32), nullable=True, index=True)
    mode = Column(String(16), nullable=True)                     # "paper" | "live" | None
    title = Column(String(160), nullable=False)
    message = Column(String, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), nullable=False, index=True)


def record_operation_log(
    log_type: str,
    title: str,
    message: str,
    *,
    level: str = "info",
    symbol: str | None = None,
    mode: str | None = None,
    db=None,
) -> None:
    """Persist an OperationLog entry safely without disrupting trading execution."""
    own_session = db is None
    session = SessionLocal() if own_session else db
    try:
        entry = OperationLog(
            log_type=log_type,
            level=level,
            symbol=symbol,
            mode=mode,
            title=title,
            message=message,
            created_at=datetime.now(timezone.utc),
        )
        session.add(entry)
        session.commit()
        if entry.id and entry.id % 200 == 0:
            session.execute(
                text("DELETE FROM operation_logs WHERE id <= :cutoff"),
                {"cutoff": entry.id - 20_000},
            )
            session.commit()
    except Exception:
        if own_session:
            session.rollback()
    finally:
        if own_session:
            session.close()


class SystemLog(Base):
    """Persistent system / signal / monitor logs (mirrors homepage logBox with full history)."""
    __tablename__ = "system_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    level = Column(String(16), default="info", nullable=False, index=True)  # "info" | "success" | "warning" | "error"
    mode = Column(String(16), nullable=True, index=True)                     # "paper" | "live" | None
    symbol = Column(String(32), nullable=True, index=True)
    message = Column(String, nullable=False)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), nullable=False, index=True)


def record_system_log(
    message: str,
    *,
    level: str = "info",
    symbol: str | None = None,
    mode: str | None = None,
    db=None,
) -> None:
    """Persist a SystemLog entry safely without disrupting trading execution."""
    if not message:
        return
    norm_level = (level or "info").lower()
    if norm_level == "danger":
        norm_level = "error"
    if norm_level not in {"info", "success", "warning", "error"}:
        norm_level = "info"

    own_session = db is None
    session = SessionLocal() if own_session else db
    try:
        entry = SystemLog(
            level=norm_level,
            mode=mode,
            symbol=symbol.upper() if symbol else None,
            message=str(message),
            created_at=datetime.now(timezone.utc),
        )
        session.add(entry)
        session.commit()
        if entry.id and entry.id % 200 == 0:
            session.execute(
                text("DELETE FROM system_logs WHERE id <= :cutoff"),
                {"cutoff": entry.id - 20_000},
            )
            session.commit()
    except Exception:
        if own_session:
            session.rollback()
    finally:
        if own_session:
            session.close()


class MarketAnomalyLog(Base):
    """Persistent all-market volatility anomaly alert logs for history review & backtesting."""
    __tablename__ = "market_anomaly_logs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(32), nullable=False, index=True)
    direction = Column(String(16), nullable=False, index=True)  # "up" | "down"
    trend_label = Column(String(32), nullable=True)
    window_minutes = Column(Integer, default=5, nullable=False)
    price = Column(Float, nullable=False)
    win_low = Column(Float, nullable=False)
    win_high = Column(Float, nullable=False)
    amp_pct = Column(Float, nullable=False)
    net_change_pct = Column(Float, nullable=False)
    quote_vol_24h = Column(Float, nullable=True)
    basis_pct = Column(Float, nullable=True)
    funding_pct = Column(Float, nullable=True)
    oi_usdt = Column(Float, nullable=True)
    action = Column(String(160), nullable=True)
    reason = Column(String, nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), nullable=False, index=True)


class AnomalyTrade(Base):
    """Independent anomaly auto-trader positions (Paper / Sub-account Live), isolated from MA trades."""
    __tablename__ = "anomaly_trades"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(32), nullable=False, index=True)
    direction = Column(String(16), default="long", nullable=False)       # "long" only
    mode = Column(String(16), default="paper", nullable=False, index=True)  # "paper" | "live"
    status = Column(String(20), default="open", nullable=False, index=True) # "open" | "half_closed" | "closed"
    notional_usdt = Column(Float, default=100.0, nullable=False)
    leverage = Column(Integer, default=10, nullable=False)
    entry_price = Column(Float, nullable=False)
    initial_qty = Column(Float, nullable=False)
    remaining_qty = Column(Float, nullable=False)
    stop_loss_price = Column(Float, nullable=False)
    tp_half_price = Column(Float, nullable=False)
    tp_half_done = Column(Boolean, default=False, nullable=False)
    tp_half_time = Column(DateTime, nullable=True)
    tp_half_pnl = Column(Float, default=0.0, nullable=False)
    peak_price = Column(Float, nullable=False)
    peak_time = Column(DateTime, nullable=True)
    breakeven_armed = Column(Boolean, default=False, nullable=False)
    last_price = Column(Float, nullable=False)
    exit_price = Column(Float, nullable=True)
    close_reason = Column(String(64), nullable=True)
    funding_paid = Column(Float, default=0.0, nullable=False)            # positive = paid by long
    high_funding_streak = Column(Integer, default=0, nullable=False)
    last_funding_ts = Column(Float, default=0.0, nullable=False)
    fee_paid = Column(Float, default=0.0, nullable=False)
    realized_pnl = Column(Float, default=0.0, nullable=False)
    unrealized_pnl = Column(Float, default=0.0, nullable=False)
    vol_ratio = Column(Float, nullable=True)
    pre_24h_amp_pct = Column(Float, nullable=True)
    entry_note = Column(String, nullable=True)
    exchange_order_id = Column(String(64), nullable=True)
    sl_order_id = Column(String(64), nullable=True)
    archive_id = Column(Integer, nullable=True, index=True)
    profit_notified_level = Column(Integer, default=0, nullable=False)
    open_time = Column(DateTime, default=lambda: datetime.now(timezone.utc), nullable=False, index=True)
    close_time = Column(DateTime, nullable=True)


class PaperAlphaTrade(Base):
    """Paper-only trade records for Strategy 1 (short_squeeze) and Strategy 2 (blowoff_short)."""
    __tablename__ = "paper_alpha_trades"

    id = Column(Integer, primary_key=True, autoincrement=True)
    strategy = Column(String(32), nullable=False, index=True)            # "short_squeeze" | "blowoff_short"
    mode = Column(String(16), default="paper", nullable=False, index=True)  # "paper" | "live"
    symbol = Column(String(32), nullable=False, index=True)
    direction = Column(String(16), nullable=False)                       # "long" | "short"
    status = Column(String(20), default="open", nullable=False, index=True)  # "open" | "half_closed" | "closed"
    notional_usdt = Column(Float, default=100.0, nullable=False)
    leverage = Column(Integer, default=3, nullable=False)
    entry_price = Column(Float, nullable=False)
    initial_qty = Column(Float, nullable=False)
    remaining_qty = Column(Float, nullable=False)
    stop_loss_price = Column(Float, nullable=False)
    tp_half_price = Column(Float, nullable=False)
    tp_half_done = Column(Boolean, default=False, nullable=False)
    tp_half_time = Column(DateTime, nullable=True)
    tp_half_pnl = Column(Float, default=0.0, nullable=False)
    peak_price = Column(Float, nullable=False)                           # best favorable price (max for long, min for short)
    peak_time = Column(DateTime, nullable=True)
    breakeven_armed = Column(Boolean, default=False, nullable=False)
    last_price = Column(Float, nullable=False)
    exit_price = Column(Float, nullable=True)
    close_reason = Column(String(64), nullable=True)
    funding_paid = Column(Float, default=0.0, nullable=False)            # positive = paid, negative = earned
    last_funding_ts = Column(Float, default=0.0, nullable=False)
    fee_paid = Column(Float, default=0.0, nullable=False)
    realized_pnl = Column(Float, default=0.0, nullable=False)
    unrealized_pnl = Column(Float, default=0.0, nullable=False)
    entry_funding_pct = Column(Float, nullable=True)
    entry_basis_pct = Column(Float, nullable=True)
    entry_oi_usdt = Column(Float, nullable=True)
    entry_change_24h_pct = Column(Float, nullable=True)
    entry_note = Column(String, nullable=True)
    exchange_order_id = Column(String(64), nullable=True)
    sl_order_id = Column(String(64), nullable=True)
    archive_id = Column(Integer, nullable=True, index=True)
    profit_notified_level = Column(Integer, default=0, nullable=False)
    open_time = Column(DateTime, default=lambda: datetime.now(timezone.utc), nullable=False, index=True)
    close_time = Column(DateTime, nullable=True)


class StrategyTradeArchive(Base):
    """Archive batches for AnomalyAutoTrader, ShortSqueeze, and BlowOffShort trade tables."""
    __tablename__ = "strategy_trade_archives"

    id = Column(Integer, primary_key=True, autoincrement=True)
    scope = Column(String(32), nullable=False, index=True)       # "anomaly" | "short_squeeze" | "blowoff_short"
    mode = Column(String(16), default="paper", nullable=False, index=True)  # "paper" | "live"
    title = Column(String(120), nullable=False)
    total_trades = Column(Integer, default=0, nullable=False)
    win_trades = Column(Integer, default=0, nullable=False)
    win_rate = Column(Float, default=0.0, nullable=False)
    total_pnl = Column(Float, default=0.0, nullable=False)
    total_funding = Column(Float, default=0.0, nullable=False)
    start_time = Column(DateTime, nullable=True)
    end_time = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), nullable=False, index=True)


class PaperAlphaSignal(Base):
    """Persisted candidate / signal scan history for Paper-only Strategy 1 & Strategy 2."""
    __tablename__ = "paper_alpha_signals"

    id = Column(Integer, primary_key=True, autoincrement=True)
    strategy = Column(String(32), nullable=False, index=True)            # "short_squeeze" | "blowoff_short"
    mode = Column(String(16), default="paper", nullable=False, index=True)  # "paper" | "live"
    symbol = Column(String(32), nullable=False, index=True)
    decision = Column(String(24), default="watching", nullable=False, index=True)  # "opened" | "watching" | "filtered"
    price = Column(Float, nullable=False)
    funding_pct = Column(Float, nullable=True)
    basis_pct = Column(Float, nullable=True)
    change_24h_pct = Column(Float, nullable=True)
    pullback_pct = Column(Float, nullable=True)
    quote_vol_24h = Column(Float, nullable=True)
    oi_usdt = Column(Float, nullable=True)
    oi_change_pct = Column(Float, nullable=True)
    next_settle_mins = Column(Float, nullable=True)
    reason = Column(String, nullable=True)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), nullable=False, index=True)


def record_market_anomaly_log(
    item: dict,
    *,
    window_minutes: int = 5,
    suggestion: dict | None = None,
    db=None,
) -> None:
    """Persist a MarketAnomalyLog entry safely without disrupting alert dispatch."""
    if not isinstance(item, dict) or not item.get("symbol"):
        return
    sug = suggestion if isinstance(suggestion, dict) else (item.get("suggestion") or {})
    ts_val = item.get("ts")
    if isinstance(ts_val, (int, float)) and ts_val > 0:
        created_at = datetime.fromtimestamp(ts_val, tz=timezone.utc)
    else:
        created_at = datetime.now(timezone.utc)

    direction = str(item.get("direction") or ("up" if float(item.get("net_change_pct") or 0.0) >= 0 else "down"))
    own_session = db is None
    session = SessionLocal() if own_session else db
    try:
        entry = MarketAnomalyLog(
            symbol=str(item["symbol"]).upper(),
            direction=direction,
            trend_label=item.get("trend_label"),
            window_minutes=int(window_minutes or 5),
            price=float(item.get("price") or 0.0),
            win_low=float(item.get("win_low") or 0.0),
            win_high=float(item.get("win_high") or 0.0),
            amp_pct=float(item.get("amp_pct") or 0.0),
            net_change_pct=float(item.get("net_change_pct") or 0.0),
            quote_vol_24h=float(item["quote_vol_24h"]) if item.get("quote_vol_24h") is not None else None,
            basis_pct=float(sug["basis_pct"]) if sug.get("basis_pct") is not None else None,
            funding_pct=float(sug["funding_pct"]) if sug.get("funding_pct") is not None else None,
            oi_usdt=float(sug["oi_usdt"]) if sug.get("oi_usdt") is not None else None,
            action=str(sug["action"])[:160] if sug.get("action") else None,
            reason=str(sug["reason"]) if sug.get("reason") else None,
            created_at=created_at,
        )
        session.add(entry)
        session.commit()
        if entry.id and entry.id % 200 == 0:
            session.execute(
                text("DELETE FROM market_anomaly_logs WHERE id <= :cutoff"),
                {"cutoff": entry.id - 50_000},
            )
            session.commit()
    except Exception:
        if own_session:
            session.rollback()
    finally:
        if own_session:
            session.close()


def load_recent_market_anomalies(limit: int = 50, db=None) -> list[dict]:
    """Load recent persisted anomaly alerts (newest first) to hydrate memory on startup."""
    own_session = db is None
    session = SessionLocal() if own_session else db
    try:
        rows = (
            session.query(MarketAnomalyLog)
            .order_by(MarketAnomalyLog.created_at.desc(), MarketAnomalyLog.id.desc())
            .limit(max(1, min(int(limit or 50), 500)))
            .all()
        )
        out: list[dict] = []
        for r in rows:
            dt = r.created_at
            if dt is not None and dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            out.append({
                "id": r.id,
                "symbol": r.symbol,
                "price": r.price,
                "win_low": r.win_low,
                "win_high": r.win_high,
                "amp_pct": r.amp_pct,
                "net_change_pct": r.net_change_pct,
                "direction": r.direction,
                "trend_label": r.trend_label,
                "window_minutes": r.window_minutes,
                "quote_vol_24h": r.quote_vol_24h,
                "ts": dt.timestamp() if dt is not None else 0.0,
                "suggestion": {
                    "action": r.action,
                    "reason": r.reason,
                    "basis_pct": r.basis_pct,
                    "funding_pct": r.funding_pct,
                    "oi_usdt": r.oi_usdt,
                },
            })
        return out
    except Exception:
        return []
    finally:
        if own_session:
            session.close()


class BacktestRun(Base):
    __tablename__ = "backtest_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    title = Column(String, nullable=True)                      # 用户自定义回测标题/备注
    symbol = Column(String)
    timeframe = Column(String)
    start_date = Column(String)
    end_date = Column(String)
    params = Column(String)                                    # JSON string
    results = Column(String, nullable=True)                    # JSON string
    status = Column(String, default="pending")                 # "pending","running","done","failed"
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    error_msg = Column(String, nullable=True)


class CachedKline(Base):
    """Local SQLite persistent storage for historical OHLCV bars (incremental cache)."""
    __tablename__ = "cached_klines"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(30), nullable=False)
    timeframe = Column(String(10), nullable=False)
    open_time = Column(Integer, nullable=False)  # timestamp in milliseconds
    open = Column(Float, nullable=False)
    high = Column(Float, nullable=False)
    low = Column(Float, nullable=False)
    close = Column(Float, nullable=False)
    volume = Column(Float, nullable=False)

    # The unique constraint already creates an index on (symbol, timeframe, open_time);
    # a second identical index only wastes disk space and slows down inserts.
    __table_args__ = (
        UniqueConstraint("symbol", "timeframe", "open_time", name="uix_kline_sym_tf_ts"),
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

DEFAULT_SETTINGS = {
    "telegram_token": "",
    "telegram_chat_id": "",
    "pushplus_token": "",
    "binance_key": "",
    "binance_secret": "",
    "http_proxy": "",
    "trading_mode": "paper",
    "max_daily_loss": "5",
    "strategy_mode": "balanced",
    "cooldown_bars": "30",
    "anomaly_alert_enabled": "1",
    "anomaly_window_minutes": "5",
    "anomaly_amp_threshold_pct": "8",
    "anomaly_min_quote_vol_usdt": "10000000",
    "anomaly_cooldown_minutes": "15",
    "anomaly_auto_enabled": "0",
    "anomaly_auto_mode": "paper",
    "anomaly_auto_notional_usdt": "100",
    "anomaly_auto_leverage": "2",
    "anomaly_auto_sl_pct": "45",
    "anomaly_auto_tp_half_pct": "100",
    "anomaly_auto_max_concurrent": "8",
    "anomaly_auto_sl_cooldown_hours": "2",
    "anomaly_auto_vol_spike_ratio": "5",
    "anomaly_auto_max_pre_24h_amp_pct": "20",
    "anomaly_auto_require_breakout_24h": "1",
    "anomaly_auto_max_5m_wick_retrace_pct": "30",
    "anomaly_auto_confirm_delay_sec": "45",
    "anomaly_auto_max_5m_gain_pct": "100",
    "anomaly_auto_trail_drawdown_pct": "25",
    "anomaly_auto_high_funding_pct": "0.15",
    "anomaly_auto_high_funding_streak": "3",
    "anomaly_auto_funding_profit_ratio_pct": "15",
    "anomaly_auto_stagnation_be_enabled": "1",
    "anomaly_auto_stagnation_peak_pct": "20",
    "anomaly_auto_stagnation_hours": "2",
    "anomaly_auto_instant_be_peak_pct": "30",
    "anomaly_auto_profit_lock_peak_pct": "50",
    "anomaly_auto_profit_lock_sl_pct": "15",
    "anomaly_auto_blowoff_protect_enabled": "1",
    "anomaly_auto_blowoff_min_gain_pct": "10",
    "anomaly_sub_binance_key": "",
    "anomaly_sub_binance_secret": "",
    # Strategy 1 (Paper-only): Short Squeeze
    "squeeze_paper_enabled": "1",
    "squeeze_paper_notional_usdt": "100",
    "squeeze_paper_leverage": "3",
    "squeeze_paper_sl_pct": "12",
    "squeeze_paper_tp_half_pct": "15",
    "squeeze_paper_trail_dd_pct": "6",
    "squeeze_paper_max_concurrent": "5",
    "squeeze_paper_min_neg_funding_pct": "-0.25",
    "squeeze_paper_max_neg_funding_pct": "-0.80",
    "squeeze_paper_min_vol_usdt": "10000000",
    "squeeze_paper_min_settle_mins": "15",
    # Strategy 2 (Paper + Sub-account Live): Blow-Off Short (live defaults conservative & disabled)
    "blowoff_paper_enabled": "0",
    "blowoff_paper_notional_usdt": "50",
    "blowoff_paper_leverage": "2",
    "blowoff_paper_sl_pct": "12",
    "blowoff_paper_tp_half_pct": "15",
    "blowoff_paper_trail_dd_pct": "6",
    "blowoff_paper_max_concurrent": "3",
    "blowoff_paper_min_24h_gain_pct": "35",
    "blowoff_paper_min_pullback_pct": "5",
    "blowoff_paper_max_pullback_pct": "22",
    "blowoff_paper_funding_guard_pct": "-0.30",
    "blowoff_paper_min_vol_usdt": "20000000",
    "ui_nav_tabs_config": "",
    "ai_enabled": "0",
    "ai_mode": "shadow",
    "ai_api_base": "https://api.sensenova.cn/compatible-mode/v1",
    "ai_api_key": "",
    "ai_model": "SenseNova-V6-Pro",
    "ai_min_confidence": "0.70",
    "ai_timeout_sec": "5",
}


def _get_env_fallback(key: str) -> str:
    """Helper to read setting default from environment variables (.env)."""
    mapping = {
        "telegram_token": "TELEGRAM_TOKEN",
        "telegram_chat_id": "TELEGRAM_CHAT_ID",
        "binance_key": ["BINANCE_API_KEY", "BINANCE_KEY"],
        "binance_secret": "BINANCE_SECRET",
        "http_proxy": ["HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"],
        "trading_mode": "TRADING_MODE",
        "max_daily_loss": "MAX_DAILY_LOSS",
    }
    target = mapping.get(key)
    candidates = target if isinstance(target, list) else ([target] if isinstance(target, str) else [])
    for t in candidates:
        val = _clean_env_value(os.environ.get(t))
        if val:
            return val
    return ""


def _clean_env_value(val) -> str:
    """Normalise an env value: strip inline comments / quotes and ignore template placeholders."""
    if not val:
        return ""
    s = str(val)
    # systemd EnvironmentFile does not strip inline comments ("paper   # paper | live")
    if " #" in s:
        s = s.split(" #", 1)[0]
    s = s.strip().strip('"').strip("'").strip()
    # Ignore placeholders copied verbatim from .env.example (your_key, your_secret, ...)
    if s.lower().startswith("your_") or s.lower() in {"changeme", "xxx", "none", "null"}:
        return ""
    return s


DEFAULT_ADMIN_PASSWORD = "123456"
INITIAL_PASSWORD_FILE = os.path.join(BASE_DIR, "data", "admin_initial_password.txt")


def _pbkdf2(password: str, salt: str) -> str:
    return hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 100000).hex()


def _write_initial_password_file(password: str) -> None:
    """Persist a generated admin password to a 0600 file so the operator can read it once."""
    try:
        fd = os.open(INITIAL_PASSWORD_FILE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(
                "MA Trader 初始管理员账号\n"
                f"username: admin\npassword: {password}\n"
                "首次登录后系统会强制要求修改密码；修改完成后请删除本文件。\n"
            )
    except OSError:
        pass


def init_db() -> None:
    """Create all tables and seed default settings if missing."""
    create_tables()


_TABLES_READY = False


def ensure_tables() -> None:
    """Run create_tables() once per process (cheap guard for hot paths like backtests)."""
    global _TABLES_READY
    if not _TABLES_READY:
        create_tables()


def create_tables() -> None:
    """Create all tables, migrate missing columns, and seed default settings if missing."""
    global _TABLES_READY
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    try:
        os.chmod(os.path.dirname(DB_PATH), 0o700)
    except OSError:
        pass
    Base.metadata.create_all(bind=engine)

    # Lightweight schema migration for existing SQLite databases
    with engine.begin() as conn:
        cols = {row[1] for row in conn.execute(text("PRAGMA table_info(trades)")).fetchall()}
        if "exchange_order_id" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN exchange_order_id VARCHAR"))
        if "sl_order_id" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN sl_order_id VARCHAR"))
        if "trailing_active" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN trailing_active BOOLEAN DEFAULT 0"))
        if "trailing_activated_at" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN trailing_activated_at DATETIME"))
        if "best_price" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN best_price FLOAT"))
        if "initial_risk" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN initial_risk FLOAT"))
        if "trailing_activate_r" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN trailing_activate_r FLOAT"))
        if "breakeven_buffer" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN breakeven_buffer FLOAT"))
        if "trailing_ma" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN trailing_ma VARCHAR(10)"))
        if "strategy_mode" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN strategy_mode VARCHAR(20)"))
        if "fee" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN fee FLOAT DEFAULT 0"))
        if "archive_id" not in cols:
            conn.execute(text("ALTER TABLE trades ADD COLUMN archive_id INTEGER"))

        sym_cols = {row[1] for row in conn.execute(text("PRAGMA table_info(symbol_configs)")).fetchall()}
        if "trailing_activate_r" not in sym_cols:
            conn.execute(text("ALTER TABLE symbol_configs ADD COLUMN trailing_activate_r FLOAT DEFAULT 0.88"))
        if "breakeven_buffer" not in sym_cols:
            conn.execute(text("ALTER TABLE symbol_configs ADD COLUMN breakeven_buffer FLOAT DEFAULT 0.003"))
        if "trailing_ma" not in sym_cols:
            conn.execute(text("ALTER TABLE symbol_configs ADD COLUMN trailing_ma VARCHAR(10) DEFAULT 'ma25'"))
        if "is_paper" not in sym_cols:
            # Rebuild symbol_configs to replace single-column UNIQUE(symbol) with UNIQUE(symbol, is_paper)
            conn.execute(text("ALTER TABLE symbol_configs RENAME TO symbol_configs_old"))
            conn.execute(text("""
                CREATE TABLE symbol_configs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol VARCHAR NOT NULL,
                    is_paper BOOLEAN NOT NULL DEFAULT 0,
                    timeframe VARCHAR DEFAULT '1m',
                    htf_timeframe VARCHAR DEFAULT '15m',
                    confirm_candles INTEGER DEFAULT 2,
                    leverage INTEGER DEFAULT 5,
                    risk_per_trade FLOAT DEFAULT 0.01,
                    rr_ratio FLOAT DEFAULT 1.5,
                    trailing_activate_r FLOAT DEFAULT 0.88,
                    breakeven_buffer FLOAT DEFAULT 0.003,
                    trailing_ma VARCHAR(10) DEFAULT 'ma25',
                    enabled BOOLEAN DEFAULT 1,
                    CONSTRAINT uix_symbol_paper UNIQUE (symbol, is_paper)
                )
            """))
            conn.execute(text("""
                INSERT INTO symbol_configs
                (symbol, is_paper, timeframe, htf_timeframe, confirm_candles, leverage, risk_per_trade, rr_ratio, trailing_activate_r, breakeven_buffer, trailing_ma, enabled)
                SELECT symbol, 0, timeframe, htf_timeframe, confirm_candles, leverage, risk_per_trade, rr_ratio,
                       COALESCE(trailing_activate_r, 0.88), COALESCE(breakeven_buffer, 0.003), COALESCE(trailing_ma, 'ma25'), enabled
                FROM symbol_configs_old
            """))
            conn.execute(text("""
                INSERT INTO symbol_configs
                (symbol, is_paper, timeframe, htf_timeframe, confirm_candles, leverage, risk_per_trade, rr_ratio, trailing_activate_r, breakeven_buffer, trailing_ma, enabled)
                SELECT symbol, 1, timeframe, htf_timeframe, confirm_candles, leverage, risk_per_trade, rr_ratio,
                       COALESCE(trailing_activate_r, 0.88), COALESCE(breakeven_buffer, 0.003), COALESCE(trailing_ma, 'ma25'), enabled
                FROM symbol_configs_old
            """))
            conn.execute(text("DROP TABLE symbol_configs_old"))

        arc_cols = {row[1] for row in conn.execute(text("PRAGMA table_info(trade_archives)")).fetchall()}
        if "is_paper" not in arc_cols:
            conn.execute(text("ALTER TABLE trade_archives ADD COLUMN is_paper BOOLEAN NOT NULL DEFAULT 0"))

        syslog_cols = {row[1] for row in conn.execute(text("PRAGMA table_info(system_logs)")).fetchall()}
        if "mode" not in syslog_cols:
            conn.execute(text("ALTER TABLE system_logs ADD COLUMN mode VARCHAR(16)"))
            conn.execute(text("CREATE INDEX IF NOT EXISTS ix_system_logs_mode ON system_logs (mode)"))

        user_cols = {row[1] for row in conn.execute(text("PRAGMA table_info(users)")).fetchall()}
        if "must_change_password" not in user_cols:
            conn.execute(text("ALTER TABLE users ADD COLUMN must_change_password BOOLEAN NOT NULL DEFAULT 0"))

        anom_trade_cols = {row[1] for row in conn.execute(text("PRAGMA table_info(anomaly_trades)")).fetchall()}
        if anom_trade_cols:
            if "exchange_order_id" not in anom_trade_cols:
                conn.execute(text("ALTER TABLE anomaly_trades ADD COLUMN exchange_order_id VARCHAR(64)"))
            if "sl_order_id" not in anom_trade_cols:
                conn.execute(text("ALTER TABLE anomaly_trades ADD COLUMN sl_order_id VARCHAR(64)"))
            if "peak_time" not in anom_trade_cols:
                conn.execute(text("ALTER TABLE anomaly_trades ADD COLUMN peak_time DATETIME"))
            if "breakeven_armed" not in anom_trade_cols:
                conn.execute(text("ALTER TABLE anomaly_trades ADD COLUMN breakeven_armed BOOLEAN NOT NULL DEFAULT 0"))
            if "archive_id" not in anom_trade_cols:
                conn.execute(text("ALTER TABLE anomaly_trades ADD COLUMN archive_id INTEGER"))
                conn.execute(text("CREATE INDEX IF NOT EXISTS ix_anomaly_trades_archive_id ON anomaly_trades (archive_id)"))
            if "profit_notified_level" not in anom_trade_cols:
                conn.execute(text("ALTER TABLE anomaly_trades ADD COLUMN profit_notified_level INTEGER NOT NULL DEFAULT 0"))

        pa_trade_cols = {row[1] for row in conn.execute(text("PRAGMA table_info(paper_alpha_trades)")).fetchall()}
        if pa_trade_cols:
            if "mode" not in pa_trade_cols:
                conn.execute(text("ALTER TABLE paper_alpha_trades ADD COLUMN mode VARCHAR(16) NOT NULL DEFAULT 'paper'"))
                conn.execute(text("CREATE INDEX IF NOT EXISTS ix_paper_alpha_trades_mode ON paper_alpha_trades (mode)"))
            if "exchange_order_id" not in pa_trade_cols:
                conn.execute(text("ALTER TABLE paper_alpha_trades ADD COLUMN exchange_order_id VARCHAR(64)"))
            if "sl_order_id" not in pa_trade_cols:
                conn.execute(text("ALTER TABLE paper_alpha_trades ADD COLUMN sl_order_id VARCHAR(64)"))
            if "archive_id" not in pa_trade_cols:
                conn.execute(text("ALTER TABLE paper_alpha_trades ADD COLUMN archive_id INTEGER"))
                conn.execute(text("CREATE INDEX IF NOT EXISTS ix_paper_alpha_trades_archive_id ON paper_alpha_trades (archive_id)"))
            if "profit_notified_level" not in pa_trade_cols:
                conn.execute(text("ALTER TABLE paper_alpha_trades ADD COLUMN profit_notified_level INTEGER NOT NULL DEFAULT 0"))

        # Drop the redundant duplicate index (covered by uix_kline_sym_tf_ts)
        conn.execute(text("DROP INDEX IF EXISTS ix_kline_lookup"))
        # Hot query paths: open-position restore, daily-loss check, stats
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_trades_status_paper ON trades (status, is_paper)"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_trades_close_time ON trades (close_time)"))
        conn.execute(text("CREATE INDEX IF NOT EXISTS ix_trades_archive_id ON trades (archive_id)"))

    try:
        os.chmod(DB_PATH, 0o600)
    except OSError:
        pass

    db = SessionLocal()
    try:
        for key, default_val in DEFAULT_SETTINGS.items():
            existing = db.query(SettingModel).filter(SettingModel.key == key).first()
            env_val = _get_env_fallback(key)
            if not existing:
                init_val = env_val if env_val else default_val
                db.add(SettingModel(key=key, value=init_val))
            elif existing.value and existing.value.strip().lower().startswith("your_"):
                # Clean up placeholder values imported from an untouched .env.example
                existing.value = env_val or default_val
            elif not existing.value and env_val:
                # If database setting is empty, populate from .env environment variable
                existing.value = env_val

        # Migrate legacy invalid default pair (10x + 50% SL) to isolated-safe 2x + 45% SL
        lev_row = db.query(SettingModel).filter(SettingModel.key == "anomaly_auto_leverage").first()
        sl_row = db.query(SettingModel).filter(SettingModel.key == "anomaly_auto_sl_pct").first()
        if lev_row and sl_row and (lev_row.value or "").strip() == "10" and (sl_row.value or "").strip() in {"50", "50.0"}:
            lev_row.value = "2"
            sl_row.value = "45"

        # Seed independent paper settings once from existing live/global settings
        for pkey in ("strategy_mode", "cooldown_bars", "max_daily_loss", "telegram_token", "telegram_chat_id"):
            paper_key = f"paper:{pkey}"
            if not db.query(SettingModel).filter(SettingModel.key == paper_key).first():
                base_row = db.query(SettingModel).filter(SettingModel.key == pkey).first()
                base_val = (base_row.value if base_row else DEFAULT_SETTINGS.get(pkey, "")) or ""
                db.add(SettingModel(key=paper_key, value=base_val))

        # One-time safe migration for blowoff_short dual-env (paper vs live):
        # ensure paper keeps its previous enabled/100U/3x/5-slot defaults, while live ALWAYS starts disabled (0).
        db.flush()
        if not db.query(SettingModel).filter(SettingModel.key == "_migrated_blowoff_live_v1").first():
            paper_bo_defaults = {
                "blowoff_paper_enabled": "1",
                "blowoff_paper_notional_usdt": "100",
                "blowoff_paper_leverage": "3",
                "blowoff_paper_max_concurrent": "5",
            }
            for bkey, pdef in paper_bo_defaults.items():
                pk = f"paper:{bkey}"
                if not db.query(SettingModel).filter(SettingModel.key == pk).first():
                    db.add(SettingModel(key=pk, value=pdef))
            live_bo_en = db.query(SettingModel).filter(SettingModel.key == "blowoff_paper_enabled").first()
            if live_bo_en:
                live_bo_en.value = "0"
            else:
                db.add(SettingModel(key="blowoff_paper_enabled", value="0"))
            db.add(SettingModel(key="_migrated_blowoff_live_v1", value="1"))

        # Seed default symbols if empty (for both live and paper)
        if not db.query(SymbolConfig).first():
            for paper_flag in (False, True):
                db.add(SymbolConfig(
                    symbol="BTCUSDT",
                    is_paper=paper_flag,
                    timeframe="1m",
                    htf_timeframe="15m",
                    confirm_candles=2,
                    leverage=5,
                    risk_per_trade=0.01,
                    rr_ratio=1.5,
                    enabled=True
                ))
                db.add(SymbolConfig(
                    symbol="ETHUSDT",
                    is_paper=paper_flag,
                    timeframe="1m",
                    htf_timeframe="15m",
                    confirm_candles=2,
                    leverage=5,
                    risk_per_trade=0.01,
                    rr_ratio=1.5,
                    enabled=True
                ))
        elif not db.query(SettingModel).filter(SettingModel.key == "_paper_symbols_seeded").first():
            has_paper_syms = db.query(SymbolConfig).filter(SymbolConfig.is_paper == True).first()  # noqa: E712
            if not has_paper_syms:
                for row in db.query(SymbolConfig).filter(SymbolConfig.is_paper == False).all():  # noqa: E712
                    db.add(SymbolConfig(
                        symbol=row.symbol,
                        is_paper=True,
                        timeframe=row.timeframe,
                        htf_timeframe=row.htf_timeframe,
                        confirm_candles=row.confirm_candles,
                        leverage=row.leverage,
                        risk_per_trade=row.risk_per_trade,
                        rr_ratio=row.rr_ratio,
                        trailing_activate_r=row.trailing_activate_r,
                        breakeven_buffer=row.breakeven_buffer,
                        trailing_ma=row.trailing_ma,
                        enabled=row.enabled,
                    ))
            db.add(SettingModel(key="_paper_symbols_seeded", value="1"))

        # One-time migration: treat all pre-existing trades, archives, and untagged system logs as paper data.
        # Guarded by _migrated_existing_data_to_paper_v1 so future upgrades/restarts never repeat it.
        if not db.query(SettingModel).filter(SettingModel.key == "_migrated_existing_data_to_paper_v1").first():
            db.execute(text("UPDATE trades SET is_paper = 1 WHERE is_paper = 0 OR is_paper IS NULL"))
            db.execute(text("UPDATE trade_archives SET is_paper = 1 WHERE is_paper = 0 OR is_paper IS NULL"))
            db.execute(text("UPDATE system_logs SET mode = 'paper' WHERE mode IS NULL"))
            db.add(SettingModel(key="_migrated_existing_data_to_paper_v1", value="1"))
        # One-time migration: split legacy shared anomaly_auto_* into independent live & paper:* settings.
        # Safely keeps paper enabled if legacy mode was paper/both, and turns OFF live unless legacy mode was live/both.
        db.flush()
        if not db.query(SettingModel).filter(SettingModel.key == "_migrated_anomaly_auto_per_env_v1").first():
            all_cur = {r.key: (r.value or "") for r in db.query(SettingModel).all()}
            old_en = str(all_cur.get("anomaly_auto_enabled", "0")).strip().lower() in {"1", "true", "yes", "on"}
            old_mode = str(all_cur.get("anomaly_auto_mode", "paper")).strip().lower()
            anom_keys = (
                "anomaly_auto_notional_usdt",
                "anomaly_auto_leverage",
                "anomaly_auto_sl_pct",
                "anomaly_auto_tp_half_pct",
                "anomaly_auto_max_concurrent",
                "anomaly_auto_sl_cooldown_hours",
                "anomaly_auto_vol_spike_ratio",
                "anomaly_auto_max_pre_24h_amp_pct",
                "anomaly_auto_require_breakout_24h",
                "anomaly_auto_max_5m_wick_retrace_pct",
                "anomaly_auto_trail_drawdown_pct",
                "anomaly_auto_high_funding_pct",
                "anomaly_auto_high_funding_streak",
                "anomaly_auto_funding_profit_ratio_pct",
                "anomaly_auto_stagnation_be_enabled",
                "anomaly_auto_stagnation_peak_pct",
                "anomaly_auto_stagnation_hours",
            )
            for k in anom_keys:
                pk = f"paper:{k}"
                if pk not in all_cur and k in all_cur:
                    db.add(SettingModel(key=pk, value=all_cur[k]))
            paper_en_val = "1" if (old_en and old_mode in {"paper", "both"}) else "0"
            live_en_val = "1" if (old_en and old_mode in {"live", "both"}) else "0"
            if "paper:anomaly_auto_enabled" not in all_cur:
                db.add(SettingModel(key="paper:anomaly_auto_enabled", value=paper_en_val))
            live_en_row = db.query(SettingModel).filter(SettingModel.key == "anomaly_auto_enabled").first()
            if live_en_row:
                live_en_row.value = live_en_val
            else:
                db.add(SettingModel(key="anomaly_auto_enabled", value=live_en_val))
            db.add(SettingModel(key="_migrated_anomaly_auto_per_env_v1", value="1"))

        # Seed the admin user. Never ship a well-known default password:
        #   - ADMIN_PASSWORD from env if provided
        #   - otherwise a random password written to data/admin_initial_password.txt (0600)
        # Either way the password must be changed on first login.
        admin_user = db.query(UserModel).filter(UserModel.username == "admin").first()
        if not admin_user:
            env_pwd = _clean_env_value(os.environ.get("ADMIN_PASSWORD"))
            initial_pwd = env_pwd if env_pwd and len(env_pwd) >= 8 else secrets.token_urlsafe(12)
            salt = secrets.token_hex(16)
            db.add(UserModel(
                username="admin",
                password_hash=_pbkdf2(initial_pwd, salt),
                salt=salt,
                must_change_password=True,
            ))
            if not env_pwd:
                _write_initial_password_file(initial_pwd)
                import logging
                logging.getLogger(__name__).warning(
                    "已生成随机初始管理员密码，见 %s（首次登录后需修改）", INITIAL_PASSWORD_FILE
                )
        elif not admin_user.must_change_password:
            # Existing deployments still on the legacy default password are forced to change it
            if hmac.compare_digest(_pbkdf2(DEFAULT_ADMIN_PASSWORD, admin_user.salt), admin_user.password_hash):
                admin_user.must_change_password = True

        db.commit()
    finally:
        db.close()
    _TABLES_READY = True


def get_db():
    """FastAPI dependency — yields a DB session and closes it afterwards."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def get_paper_equity(
    db=None,
    base_capital: float = 10_000.0,
    strategy_mode: str | None = None,
) -> float:
    """Compute paper account equity = base_capital + realized net P&L (optionally scoped to one strategy_mode)."""
    from sqlalchemy import func, or_
    own = db is None
    session = SessionLocal() if own else db
    try:
        q = session.query(func.coalesce(func.sum(Trade.pnl), 0.0)).filter(
            Trade.status == "closed",
            Trade.is_paper == True,  # noqa: E712
            Trade.archive_id.is_(None),
        )
        if strategy_mode:
            norm = str(strategy_mode).strip().lower()
            if norm == "balanced":
                q = q.filter(or_(Trade.strategy_mode == "balanced", Trade.strategy_mode.is_(None)))
            else:
                q = q.filter(Trade.strategy_mode == norm)
        realized = q.scalar()
        return max(100.0, float(base_capital) + float(realized or 0.0))
    except Exception:
        return float(base_capital)
    finally:
        if own:
            session.close()

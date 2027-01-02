"""
Configuration management — read/write the 'settings' table.
"""

from __future__ import annotations

import sys
import threading
import time
from typing import Dict, Optional
from sqlalchemy.orm import Session

sys.modules.setdefault("config", sys.modules[__name__])
sys.modules.setdefault("backend.config", sys.modules[__name__])

from database import SettingModel, DEFAULT_SETTINGS, SessionLocal


class ConfigManager:
    """
    Thin wrapper used by main.py via app.state.config.
    Caches settings in memory with a short TTL and explicit invalidation on write.
    """

    def __init__(self, ttl_seconds: float = 30.0):
        self._ttl = ttl_seconds
        self._cache: Optional[Dict[str, str]] = None
        self._cache_ts: float = 0.0
        self._lock = threading.Lock()

    def invalidate(self) -> None:
        with self._lock:
            self._cache = None
            self._cache_ts = 0.0

    def get(self, key: str, default: Optional[str] = None) -> Optional[str]:
        data = self.get_all_cached()
        val = data.get(key)
        return default if val is None else val

    def set(self, key: str, value: str) -> None:
        db = SessionLocal()
        try:
            set_setting(db, key, value)
        finally:
            db.close()
        self.invalidate()

    def all(self) -> Dict[str, str]:
        db = SessionLocal()
        try:
            data = get_all_settings(db)
        finally:
            db.close()
        with self._lock:
            self._cache = dict(data)
            self._cache_ts = time.monotonic()
        return data

    def get_all(self, db: Optional[Session] = None) -> Dict[str, str]:
        """Return all settings using an injected session if given, else the cached copy."""
        if db is not None:
            data = get_all_settings(db)
            with self._lock:
                self._cache = dict(data)
                self._cache_ts = time.monotonic()
            return data
        return self.get_all_cached()

    def get_all_cached(self) -> Dict[str, str]:
        """Return cached settings dict, refreshing from SQLite when TTL expires."""
        now = time.monotonic()
        with self._lock:
            if self._cache is not None and (now - self._cache_ts) < self._ttl:
                return dict(self._cache)
        return self.all()


# ---------------------------------------------------------------------------
# Public helpers
# ---------------------------------------------------------------------------

def get_all_settings(db: Session) -> Dict[str, str]:
    """Return all settings as a plain dict."""
    rows = db.query(SettingModel).all()
    return {row.key: (row.value or "") for row in rows}


def get_setting(db: Session, key: str, default: Optional[str] = None) -> Optional[str]:
    """Return a single setting value, or *default* if not found."""
    row = db.query(SettingModel).filter(SettingModel.key == key).first()
    if row is None:
        return default
    return row.value


def update_settings(db: Session, updates: Dict[str, str]) -> Dict[str, str]:
    """
    Upsert multiple settings at once.
    Returns the full settings dict after the update.
    """
    for key, value in updates.items():
        row = db.query(SettingModel).filter(SettingModel.key == key).first()
        if row:
            row.value = value
        else:
            db.add(SettingModel(key=key, value=value))
    db.commit()
    return get_all_settings(db)


def set_setting(db: Session, key: str, value: str) -> None:
    """Upsert a single setting."""
    update_settings(db, {key: value})


ANOMALY_AUTO_SCOPED_KEYS = (
    "anomaly_auto_enabled",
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
    "anomaly_auto_confirm_delay_sec",
    "anomaly_auto_max_5m_gain_pct",
    "anomaly_auto_trail_drawdown_pct",
    "anomaly_auto_high_funding_pct",
    "anomaly_auto_high_funding_streak",
    "anomaly_auto_funding_profit_ratio_pct",
    "anomaly_auto_stagnation_be_enabled",
    "anomaly_auto_stagnation_peak_pct",
    "anomaly_auto_stagnation_hours",
    "anomaly_auto_instant_be_peak_pct",
    "anomaly_auto_profit_lock_peak_pct",
    "anomaly_auto_profit_lock_sl_pct",
    "anomaly_auto_blowoff_protect_enabled",
    "anomaly_auto_blowoff_min_gain_pct",
)

PAPER_ALPHA_SCOPED_KEYS = (
    "squeeze_paper_enabled",
    "squeeze_paper_notional_usdt",
    "squeeze_paper_leverage",
    "squeeze_paper_sl_pct",
    "squeeze_paper_tp_half_pct",
    "squeeze_paper_trail_dd_pct",
    "squeeze_paper_max_concurrent",
    "squeeze_paper_min_neg_funding_pct",
    "squeeze_paper_max_neg_funding_pct",
    "squeeze_paper_min_vol_usdt",
    "squeeze_paper_min_settle_mins",
    "blowoff_paper_enabled",
    "blowoff_paper_notional_usdt",
    "blowoff_paper_leverage",
    "blowoff_paper_sl_pct",
    "blowoff_paper_tp_half_pct",
    "blowoff_paper_trail_dd_pct",
    "blowoff_paper_max_concurrent",
    "blowoff_paper_min_24h_gain_pct",
    "blowoff_paper_min_pullback_pct",
    "blowoff_paper_max_pullback_pct",
    "blowoff_paper_funding_guard_pct",
    "blowoff_paper_min_vol_usdt",
)

PAPER_SCOPED_SETTING_KEYS = (
    "strategy_mode",
    "cooldown_bars",
    "max_daily_loss",
    "telegram_token",
    "telegram_chat_id",
    "ui_nav_tabs_config",
    *ANOMALY_AUTO_SCOPED_KEYS,
    *PAPER_ALPHA_SCOPED_KEYS,
)


def extract_env_settings(raw_settings: Dict[str, str], env: str = "live") -> Dict[str, str]:
    """
    Build an environment-scoped settings view ('live' or 'paper').
    - 'live' : returns base keys (strips internal 'paper:*' & '_*' keys).
    - 'paper': overlays 'paper:<key>' onto '<key>' for PAPER_SCOPED_SETTING_KEYS,
               keeps shared 'http_proxy', and isolates live credentials/switches.
    """
    norm_env = "paper" if str(env or "").strip().lower() == "paper" else "live"
    base = {
        k: v for k, v in raw_settings.items()
        if not k.startswith("paper:") and not k.startswith("_")
    }
    if norm_env == "live":
        return base
    paper_view = dict(base)
    paper_view.pop("binance_key", None)
    paper_view.pop("binance_secret", None)
    paper_view.pop("anomaly_sub_binance_key", None)
    paper_view.pop("anomaly_sub_binance_secret", None)
    paper_view.pop("pushplus_token", None)
    paper_view.pop("ai_api_key", None)
    # Isolate paper TG, anomaly_auto, paper_alpha, and nav_tabs settings from live values
    for k in ("telegram_token", "telegram_chat_id", "ui_nav_tabs_config", *ANOMALY_AUTO_SCOPED_KEYS, *PAPER_ALPHA_SCOPED_KEYS):
        paper_view[k] = DEFAULT_SETTINGS.get(k, "")
    for k in PAPER_SCOPED_SETTING_KEYS:
        pk = f"paper:{k}"
        if pk in raw_settings:
            paper_view[k] = raw_settings[pk]
    return paper_view


def reset_to_defaults(db: Session) -> Dict[str, str]:
    """Re-seed all default settings (only fills blanks, does not overwrite)."""
    for key, value in DEFAULT_SETTINGS.items():
        existing = db.query(SettingModel).filter(SettingModel.key == key).first()
        if not existing:
            db.add(SettingModel(key=key, value=value))
    db.commit()
    return get_all_settings(db)


# ---------------------------------------------------------------------------
# Typed accessors for frequently-used settings
# ---------------------------------------------------------------------------

def get_trading_mode(db: Session) -> str:
    return get_setting(db, "trading_mode", "paper") or "paper"


def get_max_daily_loss(db: Session) -> float:
    """Return max daily loss percentage (e.g. 5.0 means 5%)."""
    value = get_setting(db, "max_daily_loss", "5")
    try:
        return float(value)
    except (TypeError, ValueError):
        return 5.0


def get_binance_credentials(db: Session) -> Dict[str, str]:
    return {
        "api_key": get_setting(db, "binance_key", "") or "",
        "secret": get_setting(db, "binance_secret", "") or "",
    }


def get_telegram_config(db: Session) -> Dict[str, str]:
    return {
        "token": get_setting(db, "telegram_token", "") or "",
        "chat_id": get_setting(db, "telegram_chat_id", "") or "",
    }

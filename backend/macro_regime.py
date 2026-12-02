"""
Macro Regime & US Equity Session Engine.

Computes a unified BTC directional regime from free, API-keyless macro factors:
  1. USD Strength (35% weight): Yahoo Finance DX-Y.NYB 1h (fallback: Binance EURUSDT 1h inverse)
  2. US Equity Risk Appetite (40% weight): Yahoo Finance NQ=F 1h (fallback: QQQ 1h)
  3. Crypto Native Sentiment (25% weight): Alternative.me Fear & Greed (prior closed day)
     + Binance BTCUSDT 8h Funding Rate (with extreme-overheat cap)

Also detects US Equity regular open/close high-volatility windows in America/New_York
(automatically handling EDT/EST daylight saving transitions):
  - us_open : Mon-Fri 09:15 - 10:30 ET
  - us_close: Mon-Fri 15:15 - 16:15 ET

All series are persisted in SQLite (`macro_series_cache`) so live trading, paper trading,
and historical backtests share the exact same zero-lookahead logic.
"""
from __future__ import annotations

import asyncio
import logging
import math
import os
import sys
import threading
import time
from datetime import date, datetime, timedelta, timezone
from typing import Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import httpx
import numpy as np
from sqlalchemy import text

sys.modules.setdefault("macro_regime", sys.modules[__name__])
sys.modules.setdefault("backend.macro_regime", sys.modules[__name__])

from database import SessionLocal, ensure_tables

logger = logging.getLogger(__name__)

_ET_TZ = ZoneInfo("America/New_York")
_ONE_HOUR_MS = 3_600_000
_ONE_DAY_MS = 86_400_000
_STALE_GAP_MS = 96 * _ONE_HOUR_MS  # tolerate weekend equity/FX closures (~60h) + buffer

VALID_MACRO_TIERS = (
    "strong_bullish",
    "bullish",
    "neutral",
    "bearish",
    "strong_bearish",
)

MACRO_TIER_LABELS = {
    "strong_bullish": "强利好（禁空）",
    "bullish": "偏利好（空单+1确认/半仓）",
    "neutral": "中性（双向正常）",
    "bearish": "偏利空（多单+1确认/半仓）",
    "strong_bearish": "强利空（禁多）",
}


def _clamp(val: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, val))


def _is_us_market_holiday(d: date) -> bool:
    """Return True for major fixed/observed US equity holidays (New Year, Juneteenth, July 4, Christmas)."""
    fixed = {(1, 1), (6, 19), (7, 4), (12, 25)}
    if (d.month, d.day) in fixed:
        return True
    # Observed Friday for Saturday holiday / Observed Monday for Sunday holiday
    if d.weekday() == 4:  # Friday -> check tomorrow Saturday
        nxt = d + timedelta(days=1)
        if (nxt.month, nxt.day) in fixed:
            return True
    if d.weekday() == 0:  # Monday -> check yesterday Sunday
        prv = d - timedelta(days=1)
        if (prv.month, prv.day) in fixed:
            return True
    return False


def check_us_equity_session(ts_utc: Optional[datetime | int | float] = None) -> Tuple[Optional[str], bool]:
    """
    Determine whether *ts_utc* (datetime, epoch sec, or epoch ms) falls inside a US equity
    open or close high-volatility window in America/New_York (auto EDT/EST).

    Returns (session_name, is_boost_active):
      - ('us_open', True)  for Mon-Fri 09:15 <= ET < 10:30
      - ('us_close', True) for Mon-Fri 15:15 <= ET < 16:15
      - (None, False)      otherwise
    """
    if ts_utc is None:
        dt_utc = datetime.now(timezone.utc)
    elif isinstance(ts_utc, (int, float)):
        sec = float(ts_utc) / 1000.0 if ts_utc > 1e11 else float(ts_utc)
        dt_utc = datetime.fromtimestamp(sec, tz=timezone.utc)
    else:
        dt_utc = ts_utc if ts_utc.tzinfo is not None else ts_utc.replace(tzinfo=timezone.utc)

    dt_et = dt_utc.astimezone(_ET_TZ)
    if dt_et.weekday() >= 5 or _is_us_market_holiday(dt_et.date()):
        return None, False

    hm = dt_et.hour * 60 + dt_et.minute
    if 9 * 60 + 15 <= hm < 10 * 60 + 30:
        return "us_open", True
    if 15 * 60 + 15 <= hm < 16 * 60 + 15:
        return "us_close", True
    return None, False


def classify_macro_score(score: float) -> str:
    if score >= 1.8:
        return "strong_bullish"
    if score >= 0.7:
        return "bullish"
    if score <= -1.8:
        return "strong_bearish"
    if score <= -0.7:
        return "bearish"
    return "neutral"


def _normalize_proxy(proxy: Optional[str]) -> Optional[str]:
    p = (proxy or "").strip() or os.environ.get("HTTP_PROXY") or os.environ.get("HTTPS_PROXY") or ""
    if not p:
        return None
    if p.startswith("socks5h://"):
        return "socks5://" + p[len("socks5h://"):]
    return p


def _ema_series(values: np.ndarray, span: int = 20) -> np.ndarray:
    out = np.full_like(values, np.nan, dtype=float)
    if len(values) == 0:
        return out
    alpha = 2.0 / (span + 1.0)
    ema = float(values[0])
    out[0] = ema
    for i in range(1, len(values)):
        ema = alpha * float(values[i]) + (1.0 - alpha) * ema
        out[i] = ema
    return out


# ---------------------------------------------------------------------------
# SQLite Macro Cache Helpers
# ---------------------------------------------------------------------------

def save_macro_series(series_key: str, rows: List[Tuple[int, Optional[float], Optional[float], Optional[float], float, Optional[float]]]) -> int:
    """Upsert (ts_ms, open, high, low, close, aux_value) rows into macro_series_cache."""
    if not rows:
        return 0
    ensure_tables()
    db = SessionLocal()
    try:
        stmt = text("""
            INSERT OR REPLACE INTO macro_series_cache
                (series_key, timestamp_ms, open, high, low, close, aux_value)
            VALUES
                (:series_key, :ts, :o, :h, :l, :c, :aux)
        """)
        payload = [
            {
                "series_key": series_key,
                "ts": int(r[0]),
                "o": float(r[1]) if r[1] is not None else None,
                "h": float(r[2]) if r[2] is not None else None,
                "l": float(r[3]) if r[3] is not None else None,
                "c": float(r[4]),
                "aux": float(r[5]) if r[5] is not None else None,
            }
            for r in rows
            if r[4] is not None and not math.isnan(float(r[4]))
        ]
        if payload:
            db.execute(stmt, payload)
            db.commit()
        return len(payload)
    except Exception as exc:
        logger.debug("save_macro_series(%s) error: %s", series_key, exc)
        db.rollback()
        return 0
    finally:
        db.close()


def load_macro_series(series_key: str, since_ms: int = 0, until_ms: Optional[int] = None) -> List[Tuple[int, float, Optional[float]]]:
    """Return sorted [(timestamp_ms, close, aux_value)] for *series_key*."""
    ensure_tables()
    db = SessionLocal()
    try:
        if until_ms is not None:
            rows = db.execute(
                text("""
                    SELECT timestamp_ms, close, aux_value
                    FROM macro_series_cache
                    WHERE series_key = :sk AND timestamp_ms >= :s AND timestamp_ms < :u
                    ORDER BY timestamp_ms ASC
                """),
                {"sk": series_key, "s": int(since_ms), "u": int(until_ms)},
            ).fetchall()
        else:
            rows = db.execute(
                text("""
                    SELECT timestamp_ms, close, aux_value
                    FROM macro_series_cache
                    WHERE series_key = :sk AND timestamp_ms >= :s
                    ORDER BY timestamp_ms ASC
                """),
                {"sk": series_key, "s": int(since_ms)},
            ).fetchall()
        return [(int(r[0]), float(r[1]), float(r[2]) if r[2] is not None else None) for r in rows]
    except Exception as exc:
        logger.debug("load_macro_series(%s) error: %s", series_key, exc)
        return []
    finally:
        db.close()


# ---------------------------------------------------------------------------
# External Free Fetchers (Yahoo Finance, Alternative.me, Binance)
# ---------------------------------------------------------------------------

def _fetch_yahoo_1h(ticker: str, since_ms: int, until_ms: int, proxy: Optional[str] = None) -> List[tuple]:
    p1 = max(0, int(since_ms // 1000))
    p2 = int(until_ms // 1000) + 3600
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}?interval=1h&period1={p1}&period2={p2}"
    headers = {"User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36"}
    for cand_proxy in ([proxy, None] if proxy else [None]):
        try:
            kwargs = {"timeout": 10.0, "headers": headers}
            if cand_proxy:
                kwargs["proxy"] = cand_proxy
            with httpx.Client(**kwargs) as client:
                resp = client.get(url)
            if resp.status_code != 200:
                continue
            data = resp.json()
            res = ((data.get("chart") or {}).get("result") or [None])[0]
            if not res:
                continue
            ts_list = res.get("timestamp") or []
            q = ((res.get("indicators") or {}).get("quote") or [{}])[0]
            opens, highs, lows, closes, vols = (
                q.get("open") or [],
                q.get("high") or [],
                q.get("low") or [],
                q.get("close") or [],
                q.get("volume") or [],
            )
            out = []
            for idx, ts_sec in enumerate(ts_list):
                if idx >= len(closes) or closes[idx] is None:
                    continue
                c_val = float(closes[idx])
                o_val = float(opens[idx]) if idx < len(opens) and opens[idx] is not None else c_val
                h_val = float(highs[idx]) if idx < len(highs) and highs[idx] is not None else c_val
                l_val = float(lows[idx]) if idx < len(lows) and lows[idx] is not None else c_val
                v_val = float(vols[idx]) if idx < len(vols) and vols[idx] is not None else 0.0
                out.append((int(ts_sec) * 1000, o_val, h_val, l_val, c_val, v_val))
            if out:
                return out
        except Exception as exc:
            logger.debug("Yahoo fetch %s failed: %s", ticker, exc)
    return []


def _fetch_binance_eur_1h(since_ms: int, until_ms: int, proxy: Optional[str] = None) -> List[tuple]:
    out = []
    cur = int(since_ms)
    urls = [
        "https://fapi.binance.com/fapi/v1/klines",
        "https://data-api.binance.vision/api/v3/klines",
    ]
    for base_url in urls:
        cur = int(since_ms)
        out = []
        ok = True
        while cur < until_ms:
            batch = None
            for cand_proxy in ([proxy, None] if proxy else [None]):
                try:
                    kwargs = {"timeout": 8.0}
                    if cand_proxy:
                        kwargs["proxy"] = cand_proxy
                    with httpx.Client(**kwargs) as client:
                        resp = client.get(
                            base_url,
                            params={"symbol": "EURUSDT", "interval": "1h", "startTime": cur, "endTime": until_ms, "limit": 1000},
                        )
                    if resp.status_code == 200:
                        raw = resp.json()
                        if isinstance(raw, list):
                            batch = raw
                            break
                except Exception:
                    pass
            if batch is None:
                ok = False
                break
            if not batch:
                break
            for row in batch:
                out.append((int(row[0]), float(row[1]), float(row[2]), float(row[3]), float(row[4]), float(row[5])))
            last_ts = int(batch[-1][0])
            if last_ts <= cur or len(batch) < 1000:
                break
            cur = last_ts + _ONE_HOUR_MS
        if ok and out:
            return out
    return out


def _fetch_binance_funding(since_ms: int, until_ms: int, proxy: Optional[str] = None) -> List[tuple]:
    out = []
    cur = int(since_ms)
    while cur < until_ms:
        batch = None
        for cand_proxy in ([proxy, None] if proxy else [None]):
            try:
                kwargs = {"timeout": 8.0}
                if cand_proxy:
                    kwargs["proxy"] = cand_proxy
                with httpx.Client(**kwargs) as client:
                    resp = client.get(
                        "https://fapi.binance.com/fapi/v1/fundingRate",
                        params={"symbol": "BTCUSDT", "startTime": cur, "endTime": until_ms, "limit": 1000},
                    )
                if resp.status_code == 200:
                    raw = resp.json()
                    if isinstance(raw, list):
                        batch = raw
                        break
            except Exception:
                pass
        if not batch:
            break
        for row in batch:
            ts = int(row["fundingTime"])
            rate = float(row["fundingRate"])
            mp = float(row["markPrice"]) if row.get("markPrice") else None
            out.append((ts, None, None, None, rate, mp))
        last_ts = int(batch[-1]["fundingTime"])
        if last_ts <= cur or len(batch) < 1000:
            break
        cur = last_ts + 1
    return out


def _fetch_fear_greed(limit: int = 365, proxy: Optional[str] = None) -> List[tuple]:
    url = f"https://api.alternative.me/fng/?limit={limit}&format=json"
    for cand_proxy in ([proxy, None] if proxy else [None]):
        try:
            kwargs = {"timeout": 8.0}
            if cand_proxy:
                kwargs["proxy"] = cand_proxy
            with httpx.Client(**kwargs) as client:
                resp = client.get(url)
            if resp.status_code == 200:
                raw = resp.json().get("data") or []
                out = []
                for item in raw:
                    ts_ms = int(item["timestamp"]) * 1000
                    val = float(item["value"])
                    out.append((ts_ms, None, None, None, val, None))
                if out:
                    out.sort(key=lambda x: x[0])
                    return out
        except Exception as exc:
            logger.debug("Fear&Greed fetch failed: %s", exc)
    return []


# ---------------------------------------------------------------------------
# MacroRegimeEngine
# ---------------------------------------------------------------------------

class MacroRegimeEngine:
    """
    Fetches, caches, and evaluates BTC macro sentiment & US equity sessions
    for both real-time TradingBot and vectorized Backtester.
    """

    def __init__(self, config_manager=None):
        self.config_manager = config_manager
        self._lock = threading.Lock()
        self._last_sync_ts: float = 0.0
        self._latest_snapshot: Dict[str, object] = self._empty_snapshot()
        self._task: Optional[asyncio.Task] = None
        self._running = False

    def _empty_snapshot(self) -> Dict[str, object]:
        sess_name, sess_boost = check_us_equity_session()
        return {
            "score": 0.0,
            "tier": "neutral",
            "tier_label": MACRO_TIER_LABELS["neutral"],
            "effective_tier": "neutral",
            "effective_label": MACRO_TIER_LABELS["neutral"],
            "override_mode": "auto",
            "override_until": 0,
            "us_session": sess_name,
            "us_session_boost": sess_boost,
            "factors": {
                "dxy": {"available": False, "score": 0.0, "source": "DXY"},
                "nq": {"available": False, "score": 0.0, "source": "NQ=F"},
                "crypto": {"available": False, "score": 0.0, "fng": None, "funding_bps": None},
            },
            "updated_at": None,
        }

    def _get_proxy(self) -> Optional[str]:
        if self.config_manager is not None:
            return _normalize_proxy(self.config_manager.get("http_proxy", ""))
        return _normalize_proxy(None)

    def sync_range(self, since_ms: int, until_ms: Optional[int] = None, force: bool = False) -> None:
        """Incrementally ensure macro_series_cache covers [since_ms, until_ms)."""
        now_ms = int(time.time() * 1000)
        eff_until = int(until_ms) if until_ms is not None else now_ms
        eff_since = max(0, int(since_ms) - 7 * _ONE_DAY_MS)
        proxy = self._get_proxy()

        def _needs_sync(sk: str, tail_tol_ms: int) -> bool:
            if force:
                return True
            existing = load_macro_series(sk, eff_since, eff_until)
            if len(existing) < 25:
                return True
            if existing[0][0] > eff_since + 4 * _ONE_DAY_MS:
                return True
            if existing[-1][0] < min(eff_until, now_ms) - tail_tol_ms:
                return True
            return False

        # 1. DXY (fallback EURUSDT)
        if _needs_sync("DXY_1H", 6 * _ONE_HOUR_MS):
            rows = _fetch_yahoo_1h("DX-Y.NYB", eff_since, eff_until, proxy=proxy)
            if rows:
                save_macro_series("DXY_1H", rows)
        if _needs_sync("EURUSDT_1H", 4 * _ONE_HOUR_MS):
            eur_rows = _fetch_binance_eur_1h(eff_since, eff_until, proxy=proxy)
            if eur_rows:
                save_macro_series("EURUSDT_1H", eur_rows)

        # 2. NQ=F (fallback QQQ)
        if _needs_sync("NQ_1H", 6 * _ONE_HOUR_MS):
            nq_rows = _fetch_yahoo_1h("NQ=F", eff_since, eff_until, proxy=proxy)
            if not nq_rows:
                nq_rows = _fetch_yahoo_1h("QQQ", eff_since, eff_until, proxy=proxy)
            if nq_rows:
                save_macro_series("NQ_1H", nq_rows)

        # 3. BTC Funding Rate (8h)
        if _needs_sync("BTC_FUNDING_8H", 16 * _ONE_HOUR_MS):
            f_rows = _fetch_binance_funding(eff_since, eff_until, proxy=proxy)
            if f_rows:
                save_macro_series("BTC_FUNDING_8H", f_rows)

        # 4. Fear & Greed (1d)
        if _needs_sync("FNG_1D", 36 * _ONE_HOUR_MS):
            days_needed = max(60, min(500, int((eff_until - eff_since) // _ONE_DAY_MS) + 10))
            fng_rows = _fetch_fear_greed(limit=days_needed, proxy=proxy)
            if fng_rows:
                save_macro_series("FNG_1D", fng_rows)

    def _compute_at_timestamp(self, ts_ms: int) -> Dict[str, object]:
        """Compute zero-lookahead macro factor scores using ONLY bars closed by *ts_ms*."""
        lookback_since = ts_ms - 14 * _ONE_DAY_MS

        def _trend_score(rows: List[Tuple[int, float, Optional[float]]], bar_dur_ms: int, ema_scale: float, ret4_scale: float, invert: bool) -> Tuple[bool, float, Optional[float]]:
            closed = [(t, c) for (t, c, _) in rows if t + bar_dur_ms <= ts_ms]
            if len(closed) < 10:
                return False, 0.0, None
            last_t, last_c = closed[-1]
            if ts_ms - (last_t + bar_dur_ms) > _STALE_GAP_MS:
                return False, 0.0, last_c
            vals = np.array([c for _, c in closed[-120:]], dtype=float)
            ema20 = float(_ema_series(vals, span=20)[-1])
            ref_4h = float(vals[-5]) if len(vals) >= 5 else float(vals[0])
            pct_ema = (last_c - ema20) / ema20 if ema20 > 0 else 0.0
            ret_4h = (last_c - ref_4h) / ref_4h if ref_4h > 0 else 0.0
            strength = _clamp((pct_ema / ema_scale) * 0.6 + (ret_4h / ret4_scale) * 0.4, -1.0, 1.0)
            signed = -strength if invert else strength
            return True, signed, last_c

        dxy_rows = load_macro_series("DXY_1H", lookback_since, ts_ms)
        dxy_ok, dxy_norm, dxy_val = _trend_score(dxy_rows, _ONE_HOUR_MS, 0.004, 0.003, invert=True)
        dxy_src = "DXY"
        if not dxy_ok:
            eur_rows = load_macro_series("EURUSDT_1H", lookback_since, ts_ms)
            dxy_ok, dxy_norm, dxy_val = _trend_score(eur_rows, _ONE_HOUR_MS, 0.004, 0.003, invert=False)
            dxy_src = "EURUSDT(代理)"

        nq_rows = load_macro_series("NQ_1H", lookback_since, ts_ms)
        nq_ok, nq_norm, nq_val = _trend_score(nq_rows, _ONE_HOUR_MS, 0.008, 0.006, invert=False)

        # Prior closed F&G day (published at UTC midnight for that day -> visible next day)
        fng_rows = load_macro_series("FNG_1D", lookback_since - 5 * _ONE_DAY_MS, ts_ms)
        fng_closed = [(t, c) for (t, c, _) in fng_rows if t + _ONE_DAY_MS <= ts_ms]
        fng_val = fng_closed[-1][1] if fng_closed else None

        fund_rows = load_macro_series("BTC_FUNDING_8H", lookback_since, ts_ms)
        fund_closed = [(t, c) for (t, c, _) in fund_rows if t <= ts_ms]
        fund_val = fund_closed[-1][1] if fund_closed else None

        dxy_score = 1.05 * dxy_norm if dxy_ok else 0.0
        nq_score = 1.20 * nq_norm if nq_ok else 0.0

        fng_score = 0.0
        if fng_val is not None:
            fng_score = 0.45 * _clamp((fng_val - 50.0) / 30.0, -1.0, 1.0)
        fund_score = 0.0
        if fund_val is not None:
            fund_score = 0.30 * _clamp((fund_val - 0.0001) / 0.0003, -1.0, 1.0)
        crypto_score = fng_score + fund_score
        if fng_val is not None and fund_val is not None and fng_val > 85.0 and fund_val > 0.0006:
            crypto_score = min(crypto_score, 0.0)

        total_score = round(_clamp(dxy_score + nq_score + crypto_score, -3.0, 3.0), 3)
        tier = classify_macro_score(total_score)
        sess_name, sess_boost = check_us_equity_session(ts_ms)
        return {
            "score": total_score,
            "tier": tier,
            "tier_label": MACRO_TIER_LABELS[tier],
            "us_session": sess_name,
            "us_session_boost": sess_boost,
            "factors": {
                "dxy": {"available": dxy_ok, "score": round(dxy_score, 3), "value": dxy_val, "source": dxy_src},
                "nq": {"available": nq_ok, "score": round(nq_score, 3), "value": nq_val, "source": "NQ=F"},
                "crypto": {
                    "available": (fng_val is not None or fund_val is not None),
                    "score": round(crypto_score, 3),
                    "fng": fng_val,
                    "funding_bps": round(fund_val * 10000.0, 3) if fund_val is not None else None,
                },
            },
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }

    def refresh_now(self, force_sync: bool = False) -> Dict[str, object]:
        now_ms = int(time.time() * 1000)
        try:
            self.sync_range(now_ms - 14 * _ONE_DAY_MS, now_ms, force=force_sync)
        except Exception as exc:
            logger.debug("Macro sync_range skipped/error: %s", exc)
        snap = self._compute_at_timestamp(now_ms)
        with self._lock:
            self._latest_snapshot = snap
            self._last_sync_ts = time.time()
        return snap

    def get_effective_regime(self, env: str = "live") -> Dict[str, object]:
        """Return live regime snapshot overlaid with env-scoped settings & manual override."""
        from config import extract_env_settings

        raw = self.config_manager.get_all_cached() if self.config_manager is not None else {}
        env_cfg = extract_env_settings(raw, env)

        macro_enabled = str(env_cfg.get("macro_filter_enabled", "1")).strip() not in {"0", "false", "off"}
        session_enabled = str(env_cfg.get("us_session_boost_enabled", "1")).strip() not in {"0", "false", "off"}
        override_mode = str(env_cfg.get("macro_override_mode", "auto") or "auto").lower()
        try:
            override_until = int(float(env_cfg.get("macro_override_until") or 0))
        except ValueError:
            override_until = 0

        now_sec = int(time.time())
        override_active = (
            override_mode in VALID_MACRO_TIERS
            and (override_until == 0 or override_until > now_sec)
        )
        if override_mode in VALID_MACRO_TIERS and override_until > 0 and override_until <= now_sec:
            override_mode = "auto"

        with self._lock:
            snap = dict(self._latest_snapshot)

        # Refresh session clock dynamically every call so minute boundaries are exact
        sess_name, sess_boost = check_us_equity_session(now_sec)
        snap["us_session"] = sess_name
        snap["us_session_boost"] = bool(sess_boost and session_enabled)
        snap["macro_filter_enabled"] = macro_enabled
        snap["us_session_boost_enabled"] = session_enabled
        snap["override_mode"] = override_mode if override_active else "auto"
        snap["override_until"] = override_until if override_active else 0

        auto_tier = str(snap.get("tier") or "neutral")
        eff_tier = (override_mode if override_active else auto_tier) if macro_enabled else "neutral"
        snap["effective_tier"] = eff_tier
        snap["effective_label"] = MACRO_TIER_LABELS.get(eff_tier, MACRO_TIER_LABELS["neutral"])
        return snap

    def build_historical_arrays(
        self,
        ltf_ts: np.ndarray,
        since_ms: int,
        until_ms: int,
        use_macro_filter: bool = True,
        use_us_session_boost: bool = True,
        sync_remote: bool = True,
    ) -> Tuple[List[str], np.ndarray]:
        """
        Precompute zero-lookahead (macro_tier_list, us_session_boost_arr) aligned 1:1 with *ltf_ts*.
        """
        n = len(ltf_ts)
        tiers = ["neutral"] * n
        sess_arr = np.zeros(n, dtype=bool)
        if n == 0:
            return tiers, sess_arr

        if use_us_session_boost:
            for i in range(n):
                _, sb = check_us_equity_session(int(ltf_ts[i]))
                sess_arr[i] = sb

        if not use_macro_filter:
            return tiers, sess_arr

        if sync_remote:
            try:
                self.sync_range(since_ms, until_ms, force=False)
            except Exception as exc:
                logger.warning("Historical macro sync failed, using cached data if any: %s", exc)

        lookback_ms = since_ms - 14 * _ONE_DAY_MS
        dxy_rows = load_macro_series("DXY_1H", lookback_ms, until_ms)
        eur_rows = load_macro_series("EURUSDT_1H", lookback_ms, until_ms)
        nq_rows = load_macro_series("NQ_1H", lookback_ms, until_ms)
        fng_rows = load_macro_series("FNG_1D", lookback_ms - 5 * _ONE_DAY_MS, until_ms)
        fund_rows = load_macro_series("BTC_FUNDING_8H", lookback_ms, until_ms)

        def _prep_trend(rows: List[Tuple[int, float, Optional[float]]], bar_dur_ms: int, ema_scale: float, ret4_scale: float, invert: bool):
            if len(rows) < 10:
                return np.array([], dtype=np.int64), np.array([], dtype=float)
            ts_vis = np.array([t + bar_dur_ms for (t, _, _) in rows], dtype=np.int64)
            vals = np.array([c for (_, c, _) in rows], dtype=float)
            ema20 = _ema_series(vals, span=20)
            scores = np.zeros(len(vals), dtype=float)
            for k in range(len(vals)):
                ref4 = vals[k - 4] if k >= 4 else vals[0]
                pct_ema = (vals[k] - ema20[k]) / ema20[k] if ema20[k] > 0 else 0.0
                ret4 = (vals[k] - ref4) / ref4 if ref4 > 0 else 0.0
                s = _clamp((pct_ema / ema_scale) * 0.6 + (ret4 / ret4_scale) * 0.4, -1.0, 1.0)
                scores[k] = -s if invert else s
            return ts_vis, scores

        dxy_ts, dxy_sc = _prep_trend(dxy_rows, _ONE_HOUR_MS, 0.004, 0.003, invert=True)
        eur_ts, eur_sc = _prep_trend(eur_rows, _ONE_HOUR_MS, 0.004, 0.003, invert=False)
        nq_ts, nq_sc = _prep_trend(nq_rows, _ONE_HOUR_MS, 0.008, 0.006, invert=False)

        fng_ts = np.array([t + _ONE_DAY_MS for (t, _, _) in fng_rows], dtype=np.int64)
        fng_vals = np.array([c for (_, c, _) in fng_rows], dtype=float)

        fund_ts = np.array([t for (t, _, _) in fund_rows], dtype=np.int64)
        fund_vals = np.array([c for (_, c, _) in fund_rows], dtype=float)

        # Vectorized searchsorted lookup for each LTF bar
        dxy_idx = np.searchsorted(dxy_ts, ltf_ts, side="right") - 1 if len(dxy_ts) else np.full(n, -1)
        eur_idx = np.searchsorted(eur_ts, ltf_ts, side="right") - 1 if len(eur_ts) else np.full(n, -1)
        nq_idx = np.searchsorted(nq_ts, ltf_ts, side="right") - 1 if len(nq_ts) else np.full(n, -1)
        fng_idx = np.searchsorted(fng_ts, ltf_ts, side="right") - 1 if len(fng_ts) else np.full(n, -1)
        fund_idx = np.searchsorted(fund_ts, ltf_ts, side="right") - 1 if len(fund_ts) else np.full(n, -1)

        for i in range(n):
            t_cur = int(ltf_ts[i])
            s_dxy = 0.0
            di = int(dxy_idx[i])
            if di >= 9 and (t_cur - int(dxy_ts[di])) <= _STALE_GAP_MS:
                s_dxy = 1.05 * float(dxy_sc[di])
            else:
                ei = int(eur_idx[i])
                if ei >= 9 and (t_cur - int(eur_ts[ei])) <= _STALE_GAP_MS:
                    s_dxy = 1.05 * float(eur_sc[ei])

            s_nq = 0.0
            ni = int(nq_idx[i])
            if ni >= 9 and (t_cur - int(nq_ts[ni])) <= _STALE_GAP_MS:
                s_nq = 1.20 * float(nq_sc[ni])

            fng_v = float(fng_vals[fng_idx[i]]) if fng_idx[i] >= 0 else None
            fund_v = float(fund_vals[fund_idx[i]]) if fund_idx[i] >= 0 else None
            s_cr = 0.0
            if fng_v is not None:
                s_cr += 0.45 * _clamp((fng_v - 50.0) / 30.0, -1.0, 1.0)
            if fund_v is not None:
                s_cr += 0.30 * _clamp((fund_v - 0.0001) / 0.0003, -1.0, 1.0)
            if fng_v is not None and fund_v is not None and fng_v > 85.0 and fund_v > 0.0006:
                s_cr = min(s_cr, 0.0)

            tiers[i] = classify_macro_score(_clamp(s_dxy + s_nq + s_cr, -3.0, 3.0))

        return tiers, sess_arr

    # ------------------------------------------------------------------
    # Background lifecycle for FastAPI lifespan
    # ------------------------------------------------------------------
    def start(self, broadcast_cb=None) -> None:
        if self._running:
            return
        self._running = True
        try:
            loop = asyncio.get_running_loop()
            self._task = loop.create_task(self._poll_loop(broadcast_cb), name="macro-regime-loop")
        except RuntimeError:
            self._running = False

    async def stop(self) -> None:
        self._running = False
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._task = None

    async def _poll_loop(self, broadcast_cb=None) -> None:
        while self._running:
            try:
                snap = await asyncio.to_thread(self.refresh_now, False)
                if broadcast_cb is not None:
                    res = broadcast_cb({"type": "macro_update", "data": snap})
                    if asyncio.iscoroutine(res):
                        await res
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.debug("MacroRegimeEngine poll error: %s", exc)
            await asyncio.sleep(600.0)

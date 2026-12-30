"""
Comprehensive verification tests covering security hardening, confirmed bug fixes,
live execution safeguards, backtester parity / zero look-ahead, and caching.
Runs entirely against an isolated temporary SQLite database (never touches data/trading.db).
"""
import asyncio
import math
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

# Put backend on sys.path and point DB_PATH at a temp directory BEFORE importing backend modules
ROOT_DIR = Path(__file__).resolve().parent.parent
BACKEND_DIR = ROOT_DIR / "backend"
sys.path.insert(0, str(BACKEND_DIR))
sys.path.insert(0, str(ROOT_DIR))

_TMP_DIR = tempfile.TemporaryDirectory()
_TMP_DB = os.path.join(_TMP_DIR.name, "test_trading.db")

import database as db_mod  # noqa: E402
from sqlalchemy import create_engine  # noqa: E402
from sqlalchemy.orm import sessionmaker  # noqa: E402

# Rebind database module to isolated temporary DB (and alias backend.database so no dual-import can touch data/trading.db)
sys.modules["backend.database"] = db_mod
db_mod.DB_PATH = _TMP_DB
db_mod.DATABASE_URL = f"sqlite:///{_TMP_DB}"
db_mod.INITIAL_PASSWORD_FILE = os.path.join(_TMP_DIR.name, "admin_initial_password.txt")
db_mod.engine = create_engine(db_mod.DATABASE_URL, connect_args={"check_same_thread": False})
db_mod.SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=db_mod.engine)
db_mod._TABLES_READY = False
os.environ["ADMIN_PASSWORD"] = "InitPass123"
db_mod.create_tables()

from fastapi.testclient import TestClient  # noqa: E402
import auth as auth_mod  # noqa: E402
import main as main_mod  # noqa: E402
from executor import Executor  # noqa: E402
from strategy import MAStrategy  # noqa: E402
from backtester import Backtester  # noqa: E402
from backtest_cache import save_klines_to_cache, get_cached_klines  # noqa: E402
from data_feed import DataFeed  # noqa: E402
from binance_ws import BinanceWSStreamer  # noqa: E402
from notifier import TelegramNotifier, _redact  # noqa: E402
from trader import TradingBot  # noqa: E402


class TestSecurityAndAPI(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        db_mod.ensure_tables()
        cls.client_cm = TestClient(main_mod.app)
        cls.client = cls.client_cm.__enter__()

    @classmethod
    def tearDownClass(cls):
        cls.client_cm.__exit__(None, None, None)

    def setUp(self):
        auth_mod._login_fails.clear()

    def _login(self, username: str, password: str):
        return self.client.post("/api/auth/login", json={"username": username, "password": password})

    def test_01_forced_password_change_and_token_rules(self):
        # Legacy default password must NOT work
        r_bad = self._login("admin", "123456")
        self.assertEqual(r_bad.status_code, 401)

        # Login with initial env password succeeds but requires password change
        r_ok = self._login("admin", "InitPass123")
        self.assertEqual(r_ok.status_code, 200)
        data = r_ok.json()
        self.assertTrue(data["must_change_password"])
        token = data["token"]

        # Query-string token must be rejected on REST endpoints
        r_qs = self.client.get(f"/api/auth/me?token={token}")
        self.assertEqual(r_qs.status_code, 401)

        # Header token works on /api/auth/me
        headers = {"Authorization": f"Bearer {token}"}
        r_me = self.client.get("/api/auth/me", headers=headers)
        self.assertEqual(r_me.status_code, 200)
        self.assertTrue(r_me.json()["must_change_password"])

        # Protected non-auth endpoint blocked with 403 until password is changed
        r_blocked = self.client.get("/api/settings", headers=headers)
        self.assertEqual(r_blocked.status_code, 403)
        self.assertEqual(r_blocked.json()["code"], "PASSWORD_CHANGE_REQUIRED")

        # Weak password rejected
        r_weak = self.client.post(
            "/api/auth/change-password",
            headers=headers,
            json={"old_password": "InitPass123", "new_password": "12345678"},
        )
        self.assertEqual(r_weak.status_code, 400)

        # Strong password accepted and unlocks API
        r_chg = self.client.post(
            "/api/auth/change-password",
            headers=headers,
            json={"old_password": "InitPass123", "new_password": "StrongPass99"},
        )
        self.assertEqual(r_chg.status_code, 200)
        new_token = r_chg.json()["token"]
        self.assertFalse(r_chg.json()["must_change_password"])
        self.__class__.auth_headers = {"Authorization": f"Bearer {new_token}"}
        self.__class__.token = new_token

        # Old token was revoked
        self.assertEqual(self.client.get("/api/auth/me", headers=headers).status_code, 401)
        # New token can now access /api/settings
        self.assertEqual(self.client.get("/api/settings", headers=self.auth_headers).status_code, 200)

    def test_02_login_brute_force_rate_limit(self):
        for _ in range(5):
            r = self._login("admin", "wrong_pass")
            self.assertEqual(r.status_code, 401)
        r_limited = self._login("admin", "wrong_pass")
        self.assertEqual(r_limited.status_code, 429)

    def test_03_settings_secret_masking_and_validation(self):
        # Save real secrets
        r_save = self.client.post(
            "/api/settings",
            headers=self.auth_headers,
            json={
                "binance_key": "REAL_BINANCE_KEY_9876",
                "binance_secret": "REAL_BINANCE_SECRET_4321",
                "telegram_token": "123456:ABCDEF_SECRET_TOKEN",
                "max_daily_loss": "5",
            },
        )
        self.assertEqual(r_save.status_code, 200)
        body = r_save.json()
        # Response must mask all secrets
        self.assertEqual(body["binance_key"], "****9876")
        self.assertEqual(body["binance_secret"], "****4321")
        self.assertTrue(body["telegram_token"].startswith("****"))
        self.assertNotIn("REAL_BINANCE", str(body))

        # Re-submitting masked values must NOT overwrite stored DB secrets
        r_resave = self.client.post(
            "/api/settings",
            headers=self.auth_headers,
            json={
                "binance_key": "****9876",
                "binance_secret": "****4321",
                "telegram_token": body["telegram_token"],
                "max_daily_loss": "7",
            },
        )
        self.assertEqual(r_resave.status_code, 200)
        db = db_mod.SessionLocal()
        try:
            from config import get_setting
            self.assertEqual(get_setting(db, "binance_key"), "REAL_BINANCE_KEY_9876")
            self.assertEqual(get_setting(db, "binance_secret"), "REAL_BINANCE_SECRET_4321")
            self.assertEqual(get_setting(db, "max_daily_loss"), "7")
        finally:
            db.close()

        # Invalid proxy scheme rejected
        r_bad_proxy = self.client.post(
            "/api/settings",
            headers=self.auth_headers,
            json={"http_proxy": "file:///etc/passwd"},
        )
        self.assertEqual(r_bad_proxy.status_code, 400)

        # Global strategy_mode (Plan A / Plan B / Classic) & cooldown_bars switching + validation
        r_mode_b = self.client.post(
            "/api/settings",
            headers=self.auth_headers,
            json={"strategy_mode": "breakout", "cooldown_bars": "45"},
        )
        self.assertEqual(r_mode_b.status_code, 200)
        self.assertEqual(r_mode_b.json()["strategy_mode"], "breakout")
        self.assertEqual(r_mode_b.json()["cooldown_bars"], "45")

        r_mode_a = self.client.post(
            "/api/settings",
            headers=self.auth_headers,
            json={"strategy_mode": "balanced", "cooldown_bars": "30"},
        )
        self.assertEqual(r_mode_a.status_code, 200)
        self.assertEqual(r_mode_a.json()["strategy_mode"], "balanced")

        r_bad_mode = self.client.post(
            "/api/settings",
            headers=self.auth_headers,
            json={"strategy_mode": "yolo"},
        )
        self.assertEqual(r_bad_mode.status_code, 400)

    def test_04_symbol_validation(self):
        # Invalid symbol & excessive leverage/risk rejected
        r_bad = self.client.post(
            "/api/symbols",
            headers=self.auth_headers,
            json={"symbol": "BTC;DROP", "leverage": 5, "risk_per_trade": 0.01},
        )
        self.assertEqual(r_bad.status_code, 422)

        r_lev = self.client.post(
            "/api/symbols",
            headers=self.auth_headers,
            json={"symbol": "SOLUSDT", "leverage": 100, "risk_per_trade": 0.01},
        )
        self.assertEqual(r_lev.status_code, 422)

        r_risk = self.client.post(
            "/api/symbols",
            headers=self.auth_headers,
            json={"symbol": "SOLUSDT", "leverage": 5, "risk_per_trade": 0.9},
        )
        self.assertEqual(r_risk.status_code, 422)

        # Valid per-symbol trailing_activate_r & breakeven_buffer CRUD
        r_ok = self.client.post(
            "/api/symbols",
            headers=self.auth_headers,
            json={
                "symbol": "SOLUSDT",
                "timeframe": "15m",
                "htf_timeframe": "1h",
                "leverage": 5,
                "risk_per_trade": 0.01,
                "trailing_activate_r": 1.2,
                "breakeven_buffer": 0.001,
                "trailing_ma": "ma60",
            },
        )
        self.assertEqual(r_ok.status_code, 201)
        created = r_ok.json()
        self.assertAlmostEqual(created["trailing_activate_r"], 1.2)
        self.assertAlmostEqual(created["breakeven_buffer"], 0.001)
        self.assertEqual(created["trailing_ma"], "ma60")

        r_bad_ma = self.client.post(
            f"/api/symbols/{created['id']}",
            headers=self.auth_headers,
            json={"trailing_ma": "ma99"},
        )
        self.assertEqual(r_bad_ma.status_code, 422)

        r_upd = self.client.post(
            f"/api/symbols/{created['id']}",
            headers=self.auth_headers,
            json={"trailing_activate_r": 0.88, "breakeven_buffer": 0.003, "trailing_ma": "ma25"},
        )
        self.assertEqual(r_upd.status_code, 200)
        self.assertAlmostEqual(r_upd.json()["trailing_activate_r"], 0.88)
        self.assertAlmostEqual(r_upd.json()["breakeven_buffer"], 0.003)
        self.assertEqual(r_upd.json()["trailing_ma"], "ma25")

        self.assertEqual(self.client.delete(f"/api/symbols/{created['id']}", headers=self.auth_headers).status_code, 204)

    def test_05_websocket_first_frame_auth(self):
        # Valid first-frame auth succeeds and receives bot_status
        with self.client.websocket_connect("/ws") as ws:
            ws.send_json({"type": "auth", "token": self.token})
            msg = ws.receive_json()
            self.assertEqual(msg["type"], "bot_status")

    def test_06_simulate_close_empty_body_stats_and_clear(self):
        # B2: simulate_trade works without NameError
        r_sim = self.client.post(
            "/api/simulate",
            headers=self.auth_headers,
            json={"symbol": "BTCUSDT", "direction": "long", "entry_price": 50000.0},
        )
        self.assertEqual(r_sim.status_code, 200)
        trade = r_sim.json()
        trade_id = trade["id"]

        # Duplicate open paper trade on same symbol blocked
        r_dup = self.client.post(
            "/api/simulate",
            headers=self.auth_headers,
            json={"symbol": "BTCUSDT", "direction": "long", "entry_price": 50100.0},
        )
        self.assertEqual(r_dup.status_code, 409)

        # B1: close trade with EMPTY body (no 422!) and resolves real price instead of entry_price
        with patch("routers.trading._resolve_live_price", return_value=51000.0):
            r_close = self.client.post(f"/api/trades/{trade_id}/close", headers=self.auth_headers)
        self.assertEqual(r_close.status_code, 200)
        closed = r_close.json()
        self.assertEqual(closed["status"], "closed")
        self.assertEqual(closed["exit_price"], 51000.0)
        self.assertGreater(closed["pnl"], 0)

        # B6: status daily_pnl and stats total_pnl_pct + best_symbol
        r_status = self.client.get("/api/trading/status", headers=self.auth_headers)
        self.assertEqual(r_status.status_code, 200)
        self.assertGreater(r_status.json()["daily_pnl"], 0)

        r_stats = self.client.get("/api/stats", headers=self.auth_headers)
        self.assertEqual(r_stats.status_code, 200)
        stats = r_stats.json()
        self.assertEqual(stats["best_symbol"], "BTCUSDT")
        self.assertAlmostEqual(stats["total_pnl_pct"], stats["total_pnl"] / 10000.0 * 100.0, places=2)

        # T6: cannot delete or clear when an open LIVE trade exists
        db = db_mod.SessionLocal()
        try:
            live_trade = db_mod.Trade(
                symbol="ETHUSDT", direction="long", entry_price=3000.0,
                stop_loss=2950.0, take_profit=3075.0, quantity=1.0,
                status="open", is_paper=False, open_time=datetime.now(timezone.utc),
                timeframe="1m", confirm_count=2, initial_risk=50.0,
            )
            db.add(live_trade)
            db.commit()
            live_id = live_trade.id
        finally:
            db.close()

        self.assertEqual(self.client.delete(f"/api/trades/{live_id}", headers=self.auth_headers).status_code, 400)
        self.assertEqual(self.client.post("/api/trades/clear", headers=self.auth_headers).status_code, 400)

        # Mark live trade closed, then clear_trades succeeds (B3 fixed)
        db = db_mod.SessionLocal()
        try:
            t = db.query(db_mod.Trade).filter_by(id=live_id).first()
            t.status = "closed"
            db.commit()
        finally:
            db.close()
        r_clear = self.client.post("/api/trades/clear", headers=self.auth_headers)
        self.assertEqual(r_clear.status_code, 200)
        self.assertEqual(r_clear.json()["status"], "cleared")

    def test_07_notifier_redacts_secrets(self):
        raw = "Client error for url 'https://api.telegram.org/bot123456:SECRET_ABC/sendMessage' via socks5://user:pass@1.2.3.4:1080"
        cleaned = _redact(raw)
        self.assertNotIn("123456:SECRET_ABC", cleaned)
        self.assertNotIn("user:pass", cleaned)
        self.assertIn("/bot<REDACTED>", cleaned)
        self.assertIn("://***@1.2.3.4:1080", cleaned)

    def test_08_system_logs_pagination_and_keyword_filter(self):
        # Verify TradingBot.broadcast automatically persists signal/log events
        from trader import TradingBot
        bot = TradingBot(
            db_session_factory=db_mod.SessionLocal,
            data_feed=MagicMock(),
            executor=MagicMock(is_paper=True),
            notifier=MagicMock(),
            ws_streamer=MagicMock(),
            is_paper=True,
        )
        bot.broadcast({
            "type": "signal",
            "symbol": "SOLUSDT",
            "direction": "long",
            "confirm": 3,
            "max_confirm": 3,
            "blocked_by_wick": True,
        })

        db_mod.record_system_log("[信号] BTCUSDT LONG 确认 1/3", level="info", symbol="BTCUSDT")
        db_mod.record_system_log("[信号] ETHUSDT SHORT 确认 2/3", level="warning", symbol="ETHUSDT")
        db_mod.record_system_log("止损触发 BTCUSDT", level="error", symbol="BTCUSDT")

        # Broadcasted signal persisted & searchable by keyword
        r_sol = self.client.get("/api/system-logs?keyword=反向长影线", headers=self.auth_headers)
        self.assertEqual(r_sol.status_code, 200)
        self.assertGreaterEqual(r_sol.json()["total"], 1)
        self.assertEqual(r_sol.json()["items"][0]["symbol"], "SOLUSDT")

        # Keyword filter (case-insensitive)
        r_kw = self.client.get("/api/system-logs?keyword=btcusdt&page=1&page_size=20", headers=self.auth_headers)
        self.assertEqual(r_kw.status_code, 200)
        body = r_kw.json()
        self.assertGreaterEqual(body["total"], 2)
        self.assertTrue(all("BTCUSDT" in (it["message"] + (it["symbol"] or "")) for it in body["items"]))

        # Level + keyword filter
        r_lv = self.client.get("/api/system-logs?keyword=止损&level=error", headers=self.auth_headers)
        self.assertEqual(r_lv.status_code, 200)
        self.assertEqual(r_lv.json()["total"], 1)

        # Pagination
        r_pg = self.client.get("/api/system-logs?page=1&page_size=1", headers=self.auth_headers)
        self.assertEqual(r_pg.status_code, 200)
        self.assertEqual(len(r_pg.json()["items"]), 1)
        self.assertGreaterEqual(r_pg.json()["total_pages"], 3)

        # Clear
        r_clr = self.client.post("/api/system-logs/clear", headers=self.auth_headers)
        self.assertEqual(r_clr.status_code, 200)
        r_empty = self.client.get("/api/system-logs", headers=self.auth_headers)
        self.assertEqual(r_empty.json()["total"], 0)

        # V2-B1: /api/backtest inherits symbol's configured leverage & risk_per_trade when omitted
        r_sym = self.client.post(
            "/api/symbols",
            headers=self.auth_headers,
            json={"symbol": "AVAXUSDT", "timeframe": "5m", "htf_timeframe": "1h", "leverage": 12, "risk_per_trade": 0.018},
        )
        self.assertEqual(r_sym.status_code, 201)
        sym_id = r_sym.json()["id"]
        async def _noop_bt(*_args, **_kwargs):
            return None

        with patch("routers.backtest._run_backtest_task", side_effect=_noop_bt):
            r_bt = self.client.post(
                "/api/backtest",
                headers=self.auth_headers,
                json={"symbol": "AVAXUSDT", "timeframe": "5m", "htf_timeframe": "1h", "start_date": "2026-10-01", "end_date": "2026-10-05"},
            )
        self.assertEqual(r_bt.status_code, 202)
        import json as _json
        saved_params = _json.loads(r_bt.json()["params"])
        self.assertEqual(saved_params["leverage"], 12)
        self.assertAlmostEqual(saved_params["risk_per_trade"], 0.018)
        self.client.delete(f"/api/symbols/{sym_id}", headers=self.auth_headers)


class TestLiveExecutionSafeguards(unittest.TestCase):
    def _mock_exchange(self):
        ex = MagicMock()
        ex.markets = {"BTCUSDT": {}}
        ex.amount_to_precision.side_effect = lambda sym, qty: f"{qty:.3f}"
        ex.price_to_precision.side_effect = lambda sym, price: f"{price:.2f}"
        return ex

    def test_t1_sl_failure_triggers_emergency_close(self):
        ex = self._mock_exchange()
        ex.create_market_buy_order.return_value = {"id": "ord1", "average": 50000.0, "filled": 0.1}
        ex.create_order.side_effect = RuntimeError("SL rejected")

        exec_ = Executor(exchange=ex, config={}, is_paper=False)
        with self.assertRaises(RuntimeError):
            exec_.open_long("BTCUSDT", 50000.0, 49500.0, 50750.0, 0.1, is_paper=False)

        # Must have immediately called emergency reduceOnly market sell
        ex.create_market_sell_order.assert_called_once()
        args, kwargs = ex.create_market_sell_order.call_args
        self.assertEqual(args[0], "BTCUSDT")
        self.assertEqual(args[2], {"reduceOnly": True})

    def test_t2_timeout_reconciles_by_client_order_id(self):
        ex = self._mock_exchange()
        ex.create_market_buy_order.side_effect = TimeoutError("read timeout")
        ex.fetch_order.return_value = {"id": "ord_filled", "average": 50010.0, "filled": 0.123}
        ex.create_order.return_value = {"id": "sl_1"}

        exec_ = Executor(exchange=ex, config={}, is_paper=False)
        res = exec_.open_long("BTCUSDT", 50000.0, 49500.0, 50750.0, 0.1234, is_paper=False)
        self.assertEqual(res["exchange_order_id"], "ord_filled")
        self.assertEqual(res["sl_order_id"], "sl_1")
        self.assertEqual(res["quantity"], 0.123)
        self.assertEqual(res["entry_price"], 50010.0)

    def test_t4_update_stop_loss_places_new_before_cancelling_old(self):
        ex = self._mock_exchange()
        call_order = []
        ex.create_order.side_effect = lambda *a, **kw: (call_order.append("create"), {"id": "sl_new"})[1]
        ex.cancel_order.side_effect = lambda *a, **kw: call_order.append("cancel")

        exec_ = Executor(exchange=ex, config={}, is_paper=False)
        res = exec_.update_stop_loss("BTCUSDT", "long", 50050.0, 0.1, old_sl_order_id="sl_old")
        self.assertTrue(res["updated"])
        self.assertEqual(res["sl_order_id"], "sl_new")
        self.assertEqual(call_order, ["create", "cancel"])

        # If placing new SL fails, old SL must NOT be cancelled
        ex2 = self._mock_exchange()
        ex2.create_order.side_effect = RuntimeError("reject")
        exec2 = Executor(exchange=ex2, config={}, is_paper=False)
        res2 = exec2.update_stop_loss("BTCUSDT", "long", 50050.0, 0.1, old_sl_order_id="sl_old")
        self.assertFalse(res2["updated"])
        self.assertEqual(res2["sl_order_id"], "sl_old")
        ex2.cancel_order.assert_not_called()

    def test_t5_close_position_handles_already_closed_on_exchange(self):
        ex = self._mock_exchange()
        ex.fetch_positions.return_value = [{"symbol": "BTCUSDT", "info": {"symbol": "BTCUSDT", "positionAmt": "0"}}]
        ex.fetch_order.return_value = {"id": "sl_1", "status": "closed", "average": 49510.0, "fee": {"cost": 2.0, "currency": "USDT"}}

        exec_ = Executor(exchange=ex, config={}, is_paper=False)
        res = exec_.close_position(
            {"symbol": "BTCUSDT", "direction": "long", "entry_price": 50000.0, "quantity": 0.1, "is_paper": False, "sl_order_id": "sl_1"},
            exit_price=49400.0,
            reason="stop_loss",
        )
        self.assertTrue(res["already_closed_on_exchange"])
        self.assertEqual(res["exit_price"], 49510.0)
        # Must NOT submit a redundant market sell order
        ex.create_market_sell_order.assert_not_called()

    def test_t7_live_datafeed_never_uses_spot_fallback(self):
        ws = BinanceWSStreamer(use_futures=True)
        ws.latest_prices["BTCUSDT"] = 49999.0
        ws.latest_ts["BTCUSDT"] = time.time()
        ws.latest_is_futures["BTCUSDT"] = False  # Spot tick!

        # Live feed (allow_spot_fallback=False) must reject Spot WS price and Spot URLs
        self.assertIsNone(ws.get_cached_price("BTCUSDT", require_futures=True))
        self.assertEqual(ws.get_cached_price("BTCUSDT", require_futures=False), 49999.0)

        feed = DataFeed(use_futures=True, ws_streamer=ws, allow_spot_fallback=False)
        kline_urls = feed._build_kline_urls("BTCUSDT", "1m", 100)
        self.assertTrue(all("fapi.binance.com" in u for u in kline_urls))
        self.assertFalse(any("api/v3" in u for u in kline_urls))


class TestBacktesterParityAndCache(unittest.TestCase):
    def _build_uptrend_df(self, n_bars: int, start_ms: int, step_ms: int, base: float = 100.0, slope: float = 0.05):
        rows = []
        for i in range(n_bars):
            ts = start_ms + i * step_ms
            c = base + i * slope
            o = c - max(slope * 0.6, 0.12)
            h = c + 0.04
            l = o - 0.04
            rows.append([ts, o, h, l, c, 100.0])
        return pd.DataFrame(rows, columns=["ts", "open", "high", "low", "close", "volume"])

    def test_zero_lookahead_htf_and_fees_applied(self):
        # Gentle uptrend (0.015%/min) stays within MA25/MA60 anti-chasing bias guard
        t0 = int(datetime(2025, 1, 2, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        ltf = self._build_uptrend_df(260, t0 - 70 * 60_000, 60_000, base=100.0, slope=0.015)
        # Drop sharply near the end so any open trade exits on SL or MA60
        for i in range(180, 260):
            ltf.loc[i, "open"] = ltf.loc[i - 1, "close"]
            ltf.loc[i, "close"] = ltf.loc[i - 1, "close"] - 0.12
            ltf.loc[i, "high"] = ltf.loc[i, "open"] + 0.01
            ltf.loc[i, "low"] = ltf.loc[i, "close"] - 0.01

        htf = self._build_uptrend_df(100, t0 - 70 * 900_000, 900_000, base=90.0, slope=0.15)

        bt = Backtester()
        res = bt.run(
            symbol="BTCUSDT",
            timeframe="1m",
            htf_timeframe="15m",
            start_date="2025-01-02T00:00:00Z",
            end_date="2025-01-02T03:00:00Z",
            confirm_candles=2,
            rr_ratio=1.5,
            strategy_mode="classic",
            initial_capital=10_000.0,
            risk_per_trade=0.01,
            leverage=5,
            fee_rate=0.0004,
            slippage_rate=0.0001,
            df_ltf_override=ltf,
            df_htf_override=htf,
        )
        self.assertGreaterEqual(res["total_trades"], 1)
        self.assertGreater(res["total_fees"], 0.0)

        # Re-running with zero fees/slippage must yield strictly higher total_pnl
        res_nofee = bt.run(
            symbol="BTCUSDT",
            timeframe="1m",
            htf_timeframe="15m",
            start_date="2025-01-02T00:00:00Z",
            end_date="2025-01-02T03:00:00Z",
            confirm_candles=2,
            rr_ratio=1.5,
            strategy_mode="classic",
            initial_capital=10_000.0,
            risk_per_trade=0.01,
            leverage=5,
            fee_rate=0.0,
            slippage_rate=0.0,
            df_ltf_override=ltf,
            df_htf_override=htf,
        )
        self.assertGreater(res_nofee["total_pnl"], res["total_pnl"])

        # Explicit zero look-ahead check:
        # Make HTF strictly bearish BEFORE t0, and flip bullish ONLY on the HTF bar opening at t0
        # (which doesn't close until t0 + 15m). Any entry MUST NOT happen before t0 + 14m!
        htf_bear_then_bull = self._build_uptrend_df(100, t0 - 70 * 900_000, 900_000, base=200.0, slope=-0.2)
        for idx in range(len(htf_bear_then_bull)):
            if int(htf_bear_then_bull.loc[idx, "ts"]) >= t0:
                htf_bear_then_bull.loc[idx, "close"] = 250.0 + (idx - 70) * 5.0
                htf_bear_then_bull.loc[idx, "high"] = htf_bear_then_bull.loc[idx, "close"] + 1.0
        res_noleak = bt.run(
            symbol="BTCUSDT",
            timeframe="1m",
            htf_timeframe="15m",
            start_date="2025-01-02T00:00:00Z",
            end_date="2025-01-02T03:00:00Z",
            confirm_candles=2,
            rr_ratio=1.5,
            strategy_mode="classic",
            initial_capital=10_000.0,
            risk_per_trade=0.01,
            leverage=5,
            fee_rate=0.0004,
            slippage_rate=0.0001,
            df_ltf_override=ltf,
            df_htf_override=htf_bear_then_bull,
        )
        first_closed_htf_ts = datetime.fromtimestamp((t0 + 14 * 60_000) / 1000, tz=timezone.utc).isoformat()
        for tr in res_noleak["trades"]:
            if tr["direction"] == "long":
                self.assertGreaterEqual(tr["entry_time"], first_closed_htf_ts)

    def test_strategy_live_and_backtest_scalar_parity(self):
        t0 = int(datetime(2025, 1, 2, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        ltf = self._build_uptrend_df(80, t0, 60_000, base=100.0, slope=0.04)
        htf = self._build_uptrend_df(70, t0 - 60 * 900_000, 900_000, base=90.0, slope=0.1)

        s_live = MAStrategy(strategy_mode="classic")
        sig_live = s_live.get_signal(ltf, htf, confirm_candles=2, strategy_mode="classic")

        df_ma = MAStrategy(strategy_mode="classic").calculate_ma(ltf)
        htf_ma = MAStrategy(strategy_mode="classic").calculate_ma(htf)
        htf_dir = MAStrategy.check_htf_scalars(
            float(htf_ma.iloc[-1]["close"]),
            float(htf_ma.iloc[-1]["ma7"]),
            float(htf_ma.iloc[-1]["ma25"]),
            float(htf_ma.iloc[-1]["ma60"]),
        )
        s_bt = MAStrategy(strategy_mode="classic")
        last = df_ma.iloc[-1]
        sig_bt = s_bt.evaluate_bar(
            float(last["open"]), float(last["high"]), float(last["low"]), float(last["close"]),
            (float(df_ma.iloc[-3]["ma7"]), float(df_ma.iloc[-2]["ma7"]), float(last["ma7"])),
            (float(df_ma.iloc[-3]["ma25"]), float(df_ma.iloc[-2]["ma25"]), float(last["ma25"])),
            float(last["ma60"]), float(last["atr14"]), htf_dir, confirm_candles=2, strategy_mode="classic",
        )
        self.assertEqual(sig_live, sig_bt)

    def test_upgraded_strategy_atr_adverse_wick_and_ma25_exit(self):
        # 1. ATR(14) adaptive bias: |close - ma25| <= 2.5 * atr14 passes; > 2.5 * atr14 blocks
        self.assertFalse(MAStrategy.check_overextended_scalars(close=102.0, ma25=100.0, atr14=1.0))
        self.assertTrue(MAStrategy.check_overextended_scalars(close=103.0, ma25=100.0, atr14=1.0))

        # 2. Adverse-wick-only filter: long lower wick on LONG is allowed; long upper wick on LONG is blocked
        self.assertFalse(MAStrategy.check_false_breakout_scalars(o=100.0, h=101.2, l=95.0, c=101.0, direction="long"))
        self.assertTrue(MAStrategy.check_false_breakout_scalars(o=100.0, h=104.0, l=99.8, c=101.0, direction="long"))
        # Symmetric for SHORT: long upper wick allowed; long lower wick blocked
        self.assertFalse(MAStrategy.check_false_breakout_scalars(o=101.0, h=106.0, l=99.8, c=100.0, direction="short"))
        self.assertTrue(MAStrategy.check_false_breakout_scalars(o=101.0, h=101.2, l=97.0, c=100.0, direction="short"))

        # 3. Entry-bar-only wick check does NOT reset confirm_count mid-sequence
        st = MAStrategy(strategy_mode="classic")
        ma7_seq = (100.0, 100.5, 101.0)
        ma25_seq = (99.0, 99.3, 99.6)
        # Bar 1: clean long -> 1/3
        s1 = st.evaluate_bar(101.0, 102.2, 100.9, 102.0, ma7_seq, ma25_seq, 98.0, 1.5, "long", confirm_candles=3)
        self.assertEqual(s1["confirm"], 1)
        self.assertTrue(s1.get("pending"))
        # Bar 2: huge upper wick on intermediate bar -> must still advance to 2/3 (NOT reset!)
        s2 = st.evaluate_bar(101.5, 106.0, 101.4, 102.0, ma7_seq, ma25_seq, 98.0, 1.5, "long", confirm_candles=3)
        self.assertEqual(s2["confirm"], 2)
        self.assertTrue(s2.get("pending"))
        # Bar 3: huge upper wick on entry bar -> blocks entry (pending+blocked_by_wick) WITHOUT resetting count
        s3 = st.evaluate_bar(101.5, 106.0, 101.4, 102.0, ma7_seq, ma25_seq, 98.0, 1.5, "long", confirm_candles=3)
        self.assertEqual(s3["confirm"], 3)
        self.assertTrue(s3.get("pending"))
        self.assertTrue(s3.get("blocked_by_wick"))
        # Bar 4: clean bar immediately opens without re-counting from 1
        s4 = st.evaluate_bar(101.0, 102.2, 100.9, 102.0, ma7_seq, ma25_seq, 98.0, 1.5, "long", confirm_candles=3)
        self.assertEqual(s4["confirm"], 3)
        self.assertNotIn("pending", s4)

        # 4. Exit logic: NO MA exit when not trailing; exits on configured MA25 or MA60 (and HTF prefix) when trailing
        self.assertIsNone(MAStrategy.evaluate_exit_bar("long", close=95.0, ma_val=100.0, trailing_active=False))
        self.assertEqual(MAStrategy.evaluate_exit_bar("long", close=99.0, ma_val=100.0, trailing_active=True, trailing_ma="ma25"), "ma25_trailing")
        self.assertEqual(MAStrategy.evaluate_exit_bar("short", close=101.0, ma_val=100.0, trailing_active=True, trailing_ma="ma25"), "ma25_trailing")
        self.assertEqual(MAStrategy.evaluate_exit_bar("long", close=99.0, ma_val=100.0, trailing_active=True, trailing_ma="ma60"), "ma60_trailing")
        self.assertEqual(MAStrategy.evaluate_exit_bar("long", close=99.0, ma_val=100.0, trailing_active=True, trailing_ma="ma25", is_htf_rail=True), "htf_ma25_trailing")
        self.assertIsNone(MAStrategy.evaluate_exit_bar("long", close=101.0, ma_val=100.0, trailing_active=True, trailing_ma="ma60"))

        # Plan A (balanced) & Plan B (breakout) strictly block htf_dir=None chop and size SL from HTF ATR
        st_a = MAStrategy(strategy_mode="balanced")
        self.assertIsNone(st_a.evaluate_bar(101.0, 102.2, 100.9, 102.0, ma7_seq, ma25_seq, 98.0, 1.5, None, confirm_candles=1))
        sig_a = st_a.evaluate_bar(101.0, 102.2, 100.9, 102.0, ma7_seq, ma25_seq, 98.0, 1.5, "long", confirm_candles=1)
        self.assertIsNotNone(sig_a)
        sl_a, _tp_a, dist_a = MAStrategy.compute_mode_sl_tp("long", 60000.0, 59900.0, 59950.0, 60050.0, strategy_mode="balanced", htf_atr14=350.0)
        self.assertAlmostEqual(dist_a, 700.0, places=4)  # 2.0 * 350 > 0.8% * 60000 (480)

        # 5. HTF trend stays 'long' on healthy pullback (close < ma7 while ma7 > ma25 > ma60)
        self.assertEqual(MAStrategy.check_htf_scalars(close=60093.2, ma7=60184.0, ma25=59657.0, ma60=59059.0), "long")
        self.assertEqual(MAStrategy.check_htf_scalars(close=60300.0, ma7=59000.0, ma25=59500.0, ma60=60000.0), "short")

        # 6. Fee- and slippage-aware position sizing keeps total stop-loss + friction <= risk_pct
        cap = 10_000.0
        risk_pct = 0.012
        entry = 60000.0
        sl_dist = 200.0
        qty = MAStrategy.calc_position_size(cap, risk_pct, entry, sl_dist, leverage=8, fee_rate=0.0004, slippage_rate=0.0001)
        worst_loss = qty * (sl_dist + entry * (2 * 0.0004 + 2 * 0.0001))
        self.assertLessEqual(worst_loss, cap * risk_pct + 0.05)
        self.assertLess(qty, round((cap * risk_pct) / sl_dist, 6))

        # 7. 0.88R -> +0.3% profit lock (and safe cap when initial stop is ultra-tight 0.30%)
        wide_lock = MAStrategy.compute_trailing_lock_sl("long", 60000.0, 600.0, 59400.0)
        self.assertAlmostEqual(wide_lock, 60000.0 * 1.003, places=4)
        tight_lock = MAStrategy.compute_trailing_lock_sl("long", 60000.0, 180.0, 59820.0)
        # 0.88 * 180 = 158.4 -> trigger 60158.4; lock MUST stay below trigger price!
        self.assertLess(tight_lock, 60000.0 + 0.88 * 180.0)
        self.assertGreater(tight_lock, 60000.0)

    def test_cache_rejects_unclosed_forming_candle(self):
        now_ms = int(time.time() * 1000)
        closed_ts = ((now_ms // 60_000) - 5) * 60_000
        forming_ts = (now_ms // 60_000) * 60_000  # open_time + 60s > now_ms
        saved = save_klines_to_cache("TESTCACHE", "1m", [
            [closed_ts, 1.0, 2.0, 0.5, 1.5, 10.0],
            [forming_ts, 1.5, 2.5, 1.0, 2.0, 20.0],
        ])
        self.assertEqual(saved, 1)
        rows = get_cached_klines("TESTCACHE", "1m", closed_ts - 60_000, forming_ts + 60_000)
        self.assertEqual([r[0] for r in rows], [closed_ts])

    def test_end_of_backtest_settles_open_trade_and_marks_to_market(self):
        # N-B1: An open losing trade at end_date must be settled and reflected in total_pnl / max_drawdown
        t0 = int(datetime(2025, 1, 2, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
        ltf = self._build_uptrend_df(120, t0 - 70 * 60_000, 60_000, base=100.0, slope=0.015)
        # Mild dip at the very end that stays ABOVE initial SL so trade remains open until end_date
        for i in range(110, 120):
            ltf.loc[i, "open"] = ltf.loc[i - 1, "close"]
            ltf.loc[i, "close"] = ltf.loc[i - 1, "close"] - 0.01
            ltf.loc[i, "high"] = ltf.loc[i, "open"] + 0.005
            ltf.loc[i, "low"] = ltf.loc[i, "close"] - 0.005
        htf = self._build_uptrend_df(90, t0 - 70 * 900_000, 900_000, base=90.0, slope=0.15)

        bt = Backtester()
        res = bt.run(
            symbol="BTCUSDT",
            timeframe="1m",
            htf_timeframe="15m",
            start_date="2025-01-02T00:00:00Z",
            end_date="2025-01-02T00:50:00Z",
            confirm_candles=2,
            rr_ratio=0.0,
            strategy_mode="classic",
            initial_capital=10_000.0,
            risk_per_trade=0.01,
            leverage=5,
            fee_rate=0.0004,
            slippage_rate=0.0001,
            df_ltf_override=ltf,
            df_htf_override=htf,
        )
        self.assertGreaterEqual(res["total_trades"], 1)
        self.assertEqual(res["trades"][-1]["close_reason"], "end_of_backtest")
        self.assertGreater(res["total_fees"], 0.0)


class TestSecondAuditFixes(unittest.TestCase):
    def _mock_exchange(self):
        ex = MagicMock()
        ex.markets = {"BTCUSDT": {}}
        ex.amount_to_precision.side_effect = lambda sym, qty: f"{qty:.3f}"
        ex.price_to_precision.side_effect = lambda sym, price: f"{price:.2f}"
        ex.fetch_my_trades.return_value = []
        return ex

    def test_nt1_algo_sl_cancel_and_fetch_pass_trigger_true(self):
        ex = self._mock_exchange()
        ex.create_order.return_value = {"id": "algo_new"}

        exec_ = Executor(exchange=ex, config={}, is_paper=False)
        res = exec_.update_stop_loss("BTCUSDT", "long", 50100.0, 0.1, old_sl_order_id="algo_old")
        self.assertTrue(res["updated"])
        ex.cancel_order.assert_called_once_with("algo_old", "BTCUSDT", {"trigger": True})

        # fetch_order_fill with is_stop=True must query Algo Order endpoint via {"trigger": True}
        ex.fetch_order.return_value = {"id": "algo_old", "status": "closed", "average": 50080.0}
        filled = exec_.fetch_order_fill("BTCUSDT", "algo_old", is_stop=True)
        ex.fetch_order.assert_called_with("algo_old", "BTCUSDT", {"trigger": True})
        self.assertEqual(filled["average"], 50080.0)

    def test_nt3_symbol_slash_normalization_and_htf_gt_ltf(self):
        from models import validate_symbol_str, SymbolConfigCreate
        self.assertEqual(validate_symbol_str("btc/usdt"), "BTCUSDT")
        self.assertEqual(validate_symbol_str("ETH/USDT:USDT"), "ETHUSDT")
        with self.assertRaises(ValueError):
            validate_symbol_str("BT")

        # htf_timeframe <= timeframe must be rejected
        with self.assertRaises(Exception):
            SymbolConfigCreate(symbol="BTCUSDT", timeframe="1h", htf_timeframe="15m")
        with self.assertRaises(Exception):
            SymbolConfigCreate(symbol="BTCUSDT", timeframe="15m", htf_timeframe="15m")
        cfg_ok = SymbolConfigCreate(symbol="btc/usdt", timeframe="15m", htf_timeframe="1h", rr_ratio=0.0)
        self.assertEqual(cfg_ok.symbol, "BTCUSDT")
        self.assertEqual(cfg_ok.rr_ratio, 0.0)

    def test_nt4_rearmed_sl_id_propagated_and_partial_size_reconciled(self):
        ex = self._mock_exchange()
        ex.fetch_positions.return_value = [{"symbol": "BTCUSDT", "info": {"symbol": "BTCUSDT", "positionAmt": "0.1"}}]
        ex.create_market_sell_order.side_effect = RuntimeError("exchange busy")
        ex.create_order.return_value = {"id": "algo_rearmed_99"}

        exec_ = Executor(exchange=ex, config={}, is_paper=False)
        trade_dict = {
            "symbol": "BTCUSDT",
            "direction": "long",
            "entry_price": 50000.0,
            "stop_loss": 49500.0,
            "quantity": 0.1,
            "is_paper": False,
            "sl_order_id": "algo_orig_1",
        }
        with self.assertRaises(RuntimeError) as ctx:
            exec_.close_position(trade_dict, exit_price=50100.0, reason="manual")
        self.assertEqual(getattr(ctx.exception, "rearmed_sl_order_id", None), "algo_rearmed_99")
        self.assertEqual(trade_dict["sl_order_id"], "algo_rearmed_99")

        # Partial position reduction reconciliation in TradingBot
        db = db_mod.SessionLocal()
        try:
            tr = db_mod.Trade(
                symbol="BTCUSDT", direction="long", entry_price=50000.0,
                stop_loss=49500.0, take_profit=50750.0, quantity=0.2,
                status="open", is_paper=False, open_time=datetime.now(timezone.utc),
                timeframe="1m", confirm_count=2, initial_risk=500.0, sl_order_id="sl_old",
            )
            db.add(tr)
            db.commit()
            tid = tr.id
        finally:
            db.close()

        ex_partial = self._mock_exchange()
        ex_partial.fetch_positions.return_value = [{"symbol": "BTCUSDT", "info": {"symbol": "BTCUSDT", "positionAmt": "0.1"}}]
        ex_partial.create_order.return_value = {"id": "sl_synced_qty"}
        bot = TradingBot(
            db_session_factory=db_mod.SessionLocal,
            data_feed=MagicMock(),
            executor=Executor(exchange=ex_partial, config={}, is_paper=False),
            notifier=MagicMock(),
            ws_streamer=MagicMock(),
            is_paper=False,
        )
        pos = {
            "id": tid, "symbol": "BTCUSDT", "direction": "long", "entry_price": 50000.0,
            "stop_loss": 49500.0, "take_profit": 50750.0, "quantity": 0.2, "is_paper": False,
            "sl_order_id": "sl_old", "trailing_active": False,
        }
        closed = asyncio.run(bot._reconcile_live_position("BTCUSDT", pos, 50000.0))
        self.assertFalse(closed)
        self.assertAlmostEqual(pos["quantity"], 0.1)
        self.assertEqual(pos["sl_order_id"], "sl_synced_qty")

        db = db_mod.SessionLocal()
        try:
            refreshed = db.query(db_mod.Trade).filter_by(id=tid).first()
            self.assertAlmostEqual(refreshed.quantity, 0.1)
            self.assertEqual(refreshed.sl_order_id, "sl_synced_qty")
            db.delete(refreshed)
            db.commit()
        finally:
            db.close()

    def test_nt5_live_fee_from_my_trades_and_manual_close_deducts_fee(self):
        ex = self._mock_exchange()
        ex.create_market_buy_order.return_value = {"id": "entry_ord_1", "average": 50000.0, "filled": 0.1}
        ex.create_order.return_value = {"id": "sl_ord_1"}
        ex.fetch_my_trades.return_value = [
            {"order": "entry_ord_1", "fee": {"cost": 2.0, "currency": "USDT"}}
        ]
        exec_ = Executor(exchange=ex, config={}, is_paper=False)
        opened = exec_.open_long("BTCUSDT", 50000.0, 49500.0, 50750.0, 0.1, is_paper=False)
        self.assertAlmostEqual(opened["entry_fee"], 2.0)

    def test_na1_and_ns1_single_module_and_per_ip_rate_limit(self):
        import importlib
        d1 = importlib.import_module("database")
        d2 = importlib.import_module("backend.database")
        self.assertIs(d1, d2)
        self.assertIs(d1.engine, d2.engine)

        # Attacker failing 5 times from IP A must NOT lock out admin logging in from IP B
        auth_mod._login_fails.clear()
        for _ in range(5):
            auth_mod.record_login_failure("203.0.113.9", "admin")
        self.assertGreater(auth_mod.login_retry_after("203.0.113.9", "admin"), 0)
        self.assertEqual(auth_mod.login_retry_after("198.51.100.2", "admin"), 0)


class TestThirdAuditFixes(unittest.TestCase):
    """Tests for V2 audit report fixes (V2-T1, V2-T2, V2-B1, V2-B2, V2-B3)."""

    def test_v2_t1_stale_pre_activation_htf_candle_never_closes_winning_trade(self):
        from trader import TradingBot

        db = db_mod.SessionLocal()
        try:
            now_utc = datetime.now(timezone.utc)
            tr = db_mod.Trade(
                symbol="BTCUSDT",
                direction="long",
                entry_price=60000.0,
                stop_loss=59400.0,
                take_profit=60900.0,
                quantity=0.1,
                status="open",
                is_paper=True,
                open_time=now_utc,
                timeframe="1m",
                confirm_count=2,
                initial_risk=600.0,
                trailing_activate_r=1.0,
                breakeven_buffer=0.002,
                trailing_ma="ma25",
                strategy_mode="balanced",
            )
            db.add(tr)
            db.commit()
            tid = tr.id
        finally:
            db.close()

        # Construct 15m klines where the LAST CLOSED 15m bar closed 2 minutes BEFORE open_time
        # AND closed BELOW MA25 (pullback bar), while the current 15m bar is still forming.
        closed_before_open = now_utc - timedelta(minutes=17)  # closes at now_utc - 2m < open_time!
        rows = []
        for k in range(70):
            ts_dt = closed_before_open - timedelta(minutes=15 * (69 - k))
            px = 60500.0 if k < 69 else 59800.0  # last closed bar dipped below MA25 (~60470)!
            rows.append({"timestamp": ts_dt, "open": px, "high": px + 20, "low": px - 20, "close": px, "volume": 10.0})
        # Forming bar (dropped by iloc[:-1])
        rows.append({"timestamp": now_utc - timedelta(minutes=2), "open": 60000.0, "high": 60700.0, "low": 59990.0, "close": 60650.0, "volume": 5.0})
        df_15m = pd.DataFrame(rows)

        feed = MagicMock()
        feed.get_ticker.return_value = 60650.0  # >= 60000 + 1.0 * 600 -> activates trailing!
        feed.get_ohlcv.return_value = df_15m

        bot = TradingBot(
            db_session_factory=db_mod.SessionLocal,
            data_feed=feed,
            executor=MagicMock(is_paper=True),
            notifier=MagicMock(),
            ws_streamer=MagicMock(),
            is_paper=True,
        )
        bot.strategies["BTCUSDT"] = MAStrategy(strategy_mode="balanced")
        bot.positions["BTCUSDT"] = {
            "id": tid,
            "symbol": "BTCUSDT",
            "direction": "long",
            "entry_price": 60000.0,
            "stop_loss": 59400.0,
            "take_profit": 60900.0,
            "quantity": 0.1,
            "status": "open",
            "is_paper": True,
            "open_time": now_utc,
            "timeframe": "1m",
            "htf_timeframe": "15m",
            "trailing_active": False,
            "trailing_activated_at": None,
            "risk_r": 600.0,
            "trailing_activate_r": 1.0,
            "breakeven_buffer": 0.002,
            "trailing_ma": "ma25",
            "strategy_mode": "balanced",
        }

        asyncio.run(bot._check_exits())
        # Trade MUST still be open (NOT falsely closed by the pre-entry 15m candle!), with trailing activated & profit locked
        self.assertIn("BTCUSDT", bot.positions)
        self.assertTrue(bot.positions["BTCUSDT"]["trailing_active"])
        self.assertGreater(bot.positions["BTCUSDT"]["stop_loss"], 60000.0)

        db = db_mod.SessionLocal()
        try:
            db.query(db_mod.Trade).filter_by(id=tid).delete()
            db.commit()
        finally:
            db.close()

    def test_v2_t2_failed_sl_sync_preserves_old_sl_for_retry(self):
        from trader import TradingBot

        ex = MagicMock()
        ex.markets = {"BTCUSDT": {}}
        ex.amount_to_precision.side_effect = lambda sym, qty: f"{qty:.3f}"
        ex.price_to_precision.side_effect = lambda sym, price: f"{price:.2f}"
        ex.create_order.side_effect = RuntimeError("-2021 Order would immediately trigger")

        bot = TradingBot(
            db_session_factory=db_mod.SessionLocal,
            data_feed=MagicMock(),
            executor=Executor(exchange=ex, config={}, is_paper=False),
            notifier=MagicMock(),
            ws_streamer=MagicMock(),
            is_paper=False,
        )
        pos = {
            "id": 99999,
            "symbol": "BTCUSDT",
            "direction": "long",
            "stop_loss": 59500.0,
            "quantity": 0.1,
            "is_paper": False,
            "sl_order_id": "sl_orig",
        }
        resulting_sl = asyncio.run(bot._sync_exchange_sl("BTCUSDT", pos, 60200.0))
        # MUST keep 59500.0 (not overwrite with 60200.0!) so next 15s cycle sees moved_enough=True and retries
        self.assertEqual(resulting_sl, 59500.0)
        self.assertEqual(pos["sl_order_id"], "sl_orig")

    def test_v2_b2_cache_detects_sub_hour_tail_and_single_bar_gap(self):
        from backtest_cache import find_missing_intervals

        now_ms = int(time.time() * 1000)
        step = 60_000  # 1m
        last_closed = (now_ms // step) * step
        # Cached bars stop 20 minutes ago (previously skipped due to 1h blind spot!) and have a 2m single-bar gap
        t0 = last_closed - 25 * step
        cached = [
            [t0, 1, 1, 1, 1, 1],
            [t0 + step, 1, 1, 1, 1, 1],
            # missing t0 + 2*step!
            [t0 + 3 * step, 1, 1, 1, 1, 1],
            [t0 + 4 * step, 1, 1, 1, 1, 1],
        ]
        missing = find_missing_intervals(cached, t0, last_closed, step)
        self.assertIn((t0 + 2 * step, t0 + 3 * step), missing)
        self.assertIn((t0 + 5 * step, last_closed), missing)

    def test_multi_paper_bots_shared_feed_and_strategy_isolation(self):
        # 1. DataFeed short TTL cache avoids duplicate OHLCV fetches across simultaneous paper bots
        feed = DataFeed.__new__(DataFeed)
        feed._ws_streamer = None
        feed._use_futures = True
        feed._allow_spot_fallback = True
        feed._geo_blocked = False
        feed._api_key = ""
        feed._secret = ""
        feed._authenticated = False
        feed._proxy = ""
        feed._call_lock = unittest.mock.MagicMock()
        feed._call_lock.__enter__ = lambda s: None
        feed._call_lock.__exit__ = lambda s, *a: False
        feed._ohlcv_cache = {}
        feed._ticker_cache = {}
        feed._ohlcv_ttl = 2.5
        feed._ticker_ttl = 1.5
        mock_ex = unittest.mock.MagicMock()
        mock_ex.fetch_ohlcv.return_value = [
            [1700000000000, 50000, 50100, 49900, 50050, 10],
            [1700000060000, 50050, 50200, 50000, 50150, 12],
            [1700000120000, 50150, 50300, 50100, 50250, 15],
        ]
        feed._exchange = mock_ex
        df1 = feed.get_ohlcv("BTCUSDT", "1m", 200)
        df2 = feed.get_ohlcv("BTCUSDT", "1m", 200)
        self.assertIsNotNone(df1)
        self.assertIsNotNone(df2)
        self.assertIsNot(df1, df2)
        self.assertEqual(mock_ex.fetch_ohlcv.call_count, 1)

        # 2. Independent start/stop of multiple paper bots via API + shared DataFeed + isolated simulate/stats
        auth_mod._login_fails.clear()
        with TestClient(main_mod.app) as client:
            r_login = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
            if r_login.status_code != 200:
                r_init = client.post("/api/auth/login", json={"username": "admin", "password": "InitPass123"})
                tok = r_init.json()["token"]
                client.post(
                    "/api/auth/change-password",
                    headers={"Authorization": f"Bearer {tok}"},
                    json={"old_password": "InitPass123", "new_password": "StrongPass99"},
                )
                r_login = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
            headers = {"Authorization": f"Bearer {r_login.json()['token']}"}

            with patch("trader.TradingBot._load_symbol_configs", return_value=[]):
                r_s1 = client.post("/api/trading/start?mode=paper&strategy_mode=balanced", headers=headers)
                r_s2 = client.post("/api/trading/start?mode=paper&strategy_mode=breakout", headers=headers)
                self.assertEqual(r_s1.status_code, 200)
                self.assertEqual(r_s2.status_code, 200)

                bots = main_mod.app.state.bots
                self.assertTrue(bots["paper:balanced"].running)
                self.assertTrue(bots["paper:breakout"].running)
                self.assertIs(bots["paper:balanced"].data_feed, bots["paper:breakout"].data_feed)

                st = client.get("/api/trading/status", headers=headers).json()
                self.assertTrue(st["paper_running"])
                self.assertEqual(
                    st["paper_modes"],
                    {"balanced": True, "breakout": True, "classic": False, "ribbon": False},
                )

                # Stopping ONLY balanced keeps breakout running!
                r_stop_a = client.post("/api/trading/stop?mode=paper&strategy_mode=balanced", headers=headers)
                self.assertEqual(r_stop_a.status_code, 200)
                st2 = client.get("/api/trading/status", headers=headers).json()
                self.assertTrue(st2["paper_running"])
                self.assertEqual(
                    st2["paper_modes"],
                    {"balanced": False, "breakout": True, "classic": False, "ribbon": False},
                )

                # Simultaneous open paper trades on BTCUSDT across different strategies succeed
                r_ta = client.post(
                    "/api/simulate",
                    headers=headers,
                    json={"symbol": "BTCUSDT", "direction": "long", "entry_price": 60000.0, "strategy_mode": "balanced"},
                )
                r_tb = client.post(
                    "/api/simulate",
                    headers=headers,
                    json={"symbol": "BTCUSDT", "direction": "short", "entry_price": 60000.0, "strategy_mode": "breakout"},
                )
                self.assertEqual(r_ta.status_code, 200)
                self.assertEqual(r_tb.status_code, 200)
                self.assertEqual(r_ta.json()["strategy_mode"], "balanced")
                self.assertEqual(r_tb.json()["strategy_mode"], "breakout")

                # Filtering /api/trades and /api/stats by strategy_modes isolates selected strategies
                tr_b = client.get("/api/trades?is_paper=true&strategy_mode=breakout", headers=headers).json()
                self.assertTrue(all(t["strategy_mode"] == "breakout" for t in tr_b))
                st_none = client.get("/api/stats?strategy_modes=none", headers=headers).json()
                self.assertEqual(st_none["total_trades"], 0)
                st_multi = client.get("/api/stats?strategy_modes=balanced,breakout", headers=headers).json()
                self.assertIn("total_trades", st_multi)

                # Clean up running bots & test trades
                client.post("/api/trading/stop?mode=paper&strategy_mode=all", headers=headers)
                client.post("/api/trades/clear", headers=headers)

    def test_fast_momentum_and_dynamic_ratchet_sl(self):
        # 1. Dynamic R-ratchet escalates locked profit from +0.35R -> +0.85R -> (peak_r - 0.65R)
        sl_1r, act1 = MAStrategy.compute_dynamic_ratchet_sl(
            "short", 61000.0, 400.0, 61400.0, 60600.0, strategy_mode="balanced"
        )
        self.assertTrue(act1)
        self.assertAlmostEqual(sl_1r, 61000.0 - 0.35 * 400.0, places=2)  # 60860 (+0.35R)

        sl_1_6r, act2 = MAStrategy.compute_dynamic_ratchet_sl(
            "short", 61000.0, 400.0, sl_1r, 60360.0, strategy_mode="balanced"
        )
        self.assertTrue(act2)
        self.assertAlmostEqual(sl_1_6r, 61000.0 - 0.85 * 400.0, places=2)  # 60660 (+0.85R)

        sl_5r, act3 = MAStrategy.compute_dynamic_ratchet_sl(
            "short", 61000.0, 400.0, sl_1_6r, 59000.0, strategy_mode="balanced"
        )
        self.assertTrue(act3)
        expected_gap = max(0.85 * 400.0, 61000.0 * 0.0085)
        self.assertAlmostEqual(sl_5r, 59000.0 + expected_gap, places=2)

        # 2. Fast 1m momentum triggers on high-volume waterfall below HTF MA60 even when HTF gate is None
        fast_dir = MAStrategy.check_fast_momentum_scalars(
            o=61135.0,
            c=61035.0,
            ma7_seq=(61319.0, 61274.0, 61231.0),
            ma25_seq=(61386.0, 61371.0, 61355.0),
            ma60=61408.0,
            atr14=85.0,
            htf_ma60=61412.0,
            recent_opens=(61394.0, 61135.0, 61077.0, 61135.0),
            recent_closes=(61135.0, 61077.0, 61035.0, 61035.0),
            close_prev5=61394.0,
            vol_recent5_avg=350.0,
            vol_ma20=100.0,
            strategy_mode="balanced",
        )
        self.assertEqual(fast_dir, "short")

        # Low volume chop is strictly rejected
        chop_dir = MAStrategy.check_fast_momentum_scalars(
            o=61135.0,
            c=61035.0,
            ma7_seq=(61319.0, 61274.0, 61231.0),
            ma25_seq=(61386.0, 61371.0, 61355.0),
            ma60=61408.0,
            atr14=85.0,
            htf_ma60=61412.0,
            recent_opens=(61394.0, 61135.0, 61077.0, 61135.0),
            recent_closes=(61135.0, 61077.0, 61035.0, 61035.0),
            close_prev5=61394.0,
            vol_recent5_avg=90.0,
            vol_ma20=100.0,
            strategy_mode="balanced",
        )
        self.assertIsNone(chop_dir)

    def test_ribbon_mode_entry_cross_exit_and_cycle_lock(self):
        st = MAStrategy(strategy_mode="ribbon")
        # 1. Mixed/None HTF is strictly rejected (prevents chop/counter-trend whipsaws)
        chop_sig = st.evaluate_bar(
            o=60020.0, h=60090.0, l=59980.0, c=60060.0,
            ma7_seq=(59990.0, 60005.0, 60025.0),
            ma25_seq=(59950.0, 59955.0, 59960.0),
            ma60=59900.0,
            atr14=75.0,
            htf_dir=None,
            confirm_candles=3,
            strategy_mode="ribbon",
        )
        self.assertTrue(chop_sig["pending"])

        st.reset()
        # 2. With aligned HTF ('long') and MA25 > MA60, ribbon respects confirm_candles (e.g. 3 bars -> 1/3, 2/3, 3/3)
        res_p1 = st.evaluate_bar(
            o=60020.0, h=60090.0, l=59980.0, c=60060.0,
            ma7_seq=(59990.0, 60005.0, 60025.0),
            ma25_seq=(59950.0, 59955.0, 59960.0),
            ma60=59900.0,
            atr14=75.0,
            htf_dir="long",
            confirm_candles=3,
            strategy_mode="ribbon",
        )
        self.assertTrue(res_p1["pending"])
        self.assertEqual(res_p1["confirm"], 1)
        self.assertEqual(res_p1["max_confirm"], 3)

        res_p2 = st.evaluate_bar(
            o=60040.0, h=60110.0, l=59995.0, c=60085.0,
            ma7_seq=(59995.0, 60012.0, 60038.0),
            ma25_seq=(59951.0, 59956.0, 59964.0),
            ma60=59900.0,
            atr14=75.0,
            htf_dir="long",
            confirm_candles=3,
            strategy_mode="ribbon",
        )
        self.assertTrue(res_p2["pending"])
        self.assertEqual(res_p2["confirm"], 2)
        self.assertEqual(res_p2["max_confirm"], 3)

        sig = st.evaluate_bar(
            o=60060.0, h=60130.0, l=60010.0, c=60110.0,
            ma7_seq=(60000.0, 60020.0, 60050.0),
            ma25_seq=(59952.0, 59958.0, 59968.0),
            ma60=59900.0,
            atr14=75.0,
            htf_dir="long",
            confirm_candles=3,
            strategy_mode="ribbon",
        )
        self.assertIsNotNone(sig)
        self.assertFalse(sig.get("pending", False))
        self.assertEqual(sig["direction"], "long")
        self.assertEqual(sig["confirm"], 3)
        self.assertEqual(sig["max_confirm"], 3)

        # 3. Once marked traded in this cross cycle, same-side bars stay pending until MA7 crosses below MA25
        st.mark_ribbon_traded("long")
        st.reset()
        for _ in range(3):
            blocked_same_wave = st.evaluate_bar(
                o=60100.0, h=60160.0, l=60030.0, c=60140.0,
                ma7_seq=(60040.0, 60065.0, 60095.0),
                ma25_seq=(59970.0, 59985.0, 60000.0),
                ma60=59900.0,
                atr14=75.0,
                htf_dir="long",
                confirm_candles=3,
                strategy_mode="ribbon",
            )
        self.assertTrue(blocked_same_wave.get("pending", False))

        # 4. Minor pullback cross above MA60 does NOT prematurely cut, while deep breakdown past MA60 does
        self.assertIsNone(
            MAStrategy.evaluate_ribbon_exit("long", 59980.0, 60000.0, close=59950.0, ma60=59900.0, atr14=75.0, trailing_active=False)
        )
        self.assertEqual(
            MAStrategy.evaluate_ribbon_exit("long", 59980.0, 60000.0, close=59500.0, ma60=59900.0, atr14=75.0, trailing_active=False),
            "ma7_ma25_cross",
        )
        self.assertEqual(MAStrategy.evaluate_ribbon_exit("long", 59980.0, 60000.0), "ma7_ma25_cross")
        self.assertIsNone(MAStrategy.evaluate_ribbon_exit("long", 60020.0, 60000.0))

    def test_trade_archive_resets_state_and_preserves_history(self):
        from fastapi.testclient import TestClient
        from unittest.mock import patch
        import main as main_mod

        auth_mod._login_fails.clear()
        fake_klines = [
            [1700000000000 + i * 60000, 60000.0, 60050.0, 59950.0, 60010.0, 10.0]
            for i in range(80)
        ]
        with patch("binance_ws.BinanceWSStreamer.start"), patch("binance_ws.BinanceWSStreamer.stop"):
            with TestClient(main_mod.app) as client:
                login_res = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
                if login_res.status_code != 200:
                    login_res = client.post("/api/auth/login", json={"username": "admin", "password": "InitPass123"})
                    tok = login_res.json()["token"]
                    client.post(
                        "/api/auth/change-password",
                        headers={"Authorization": f"Bearer {tok}"},
                        json={"old_password": "InitPass123", "new_password": "StrongPass99"},
                    )
                    login_res = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
                headers = {"Authorization": f"Bearer {login_res.json()['token']}"}

                client.post("/api/trades/clear", headers=headers)

                # Open 2 paper trades (one balanced closed with profit, one ribbon left open)
                with patch("routers.trading._get_cached_public_exchange") as m_ex, \
                     patch("routers.trading._resolve_live_price", return_value=60310.0):
                    m_ex.return_value.fetch_ohlcv.return_value = fake_klines
                    t1 = client.post(
                        "/api/simulate",
                        json={"symbol": "BTCUSDT", "direction": "long", "entry_price": 60000.0, "strategy_mode": "balanced"},
                        headers=headers,
                    ).json()
                    client.post(f"/api/trades/{t1['id']}/close", json={"exit_price": 60500.0}, headers=headers)

                    t2 = client.post(
                        "/api/simulate",
                        json={"symbol": "BTCUSDT", "direction": "long", "entry_price": 60000.0, "strategy_mode": "ribbon"},
                        headers=headers,
                    ).json()

                    # Equity of balanced before archive should be > 10000
                    self.assertGreater(db_mod.get_paper_equity(strategy_mode="balanced"), 10000.0)

                    # Archive all active trades
                    arc_res = client.post(
                        "/api/trades/archive",
                        json={"title": "升级前测试存档"},
                        headers=headers,
                    )
                    self.assertEqual(arc_res.status_code, 200, arc_res.text)
                    arc = arc_res.json()
                    self.assertEqual(arc["title"], "升级前测试存档")
                    self.assertEqual(arc["total_trades"], 2)
                    self.assertGreater(arc["total_pnl"], 0.0)

                # Active trades, stats, and paper equities must all reset to initial state
                active_trades = client.get("/api/trades", headers=headers).json()
                self.assertEqual(len(active_trades), 0)
                active_stats = client.get("/api/stats", headers=headers).json()
                self.assertEqual(active_stats["total_trades"], 0)
                self.assertAlmostEqual(db_mod.get_paper_equity(strategy_mode="balanced"), 10000.0, places=2)
                self.assertAlmostEqual(db_mod.get_paper_equity(strategy_mode="ribbon"), 10000.0, places=2)

                # Clear active trades must NOT wipe saved archives
                client.post("/api/trades/clear", headers=headers)
                arc_list = client.get("/api/trades/archives", headers=headers).json()
                self.assertGreaterEqual(len(arc_list), 1)

                detail = client.get(f"/api/trades/archives/{arc['id']}", headers=headers).json()
                self.assertEqual(len(detail["trades"]), 2)
                reasons = {t["close_reason"] for t in detail["trades"]}
                self.assertIn("archived", reasons)

                # Clean up test archive
                del_res = client.delete(f"/api/trades/archives/{arc['id']}", headers=headers)
                self.assertEqual(del_res.status_code, 200)

                # Verify /api/klines-range/{symbol} returns cached OHLCV + MA7/MA25/MA60 arrays cleanly
                with patch("backtest_cache.load_ohlcv_with_cache", return_value=fake_klines):
                    kr_res = client.get(
                        f"/api/klines-range/BTCUSDT?timeframe=1m&start_ms={fake_klines[10][0]}&end_ms={fake_klines[-1][0]}",
                        headers=headers,
                    )
                    self.assertEqual(kr_res.status_code, 200, kr_res.text)
                    kr_body = kr_res.json()
                    self.assertEqual(kr_body["symbol"], "BTCUSDT")
                    self.assertGreater(len(kr_body["bars"]), 50)
                    self.assertEqual(len(kr_body["bars"][-1]), 9)  # [ts, o, h, l, c, v, ma7, ma25, ma60]

    def test_live_and_demo_environment_isolation(self):
        from fastapi.testclient import TestClient
        from unittest.mock import patch
        import main as main_mod

        auth_mod._login_fails.clear()
        with patch("binance_ws.BinanceWSStreamer.start"), patch("binance_ws.BinanceWSStreamer.stop"):
            with TestClient(main_mod.app) as client:
                # 1. Both / and /demo serve the frontend page
                r_live = client.get("/")
                r_demo = client.get("/demo")
                self.assertEqual(r_live.status_code, 200)
                self.assertEqual(r_demo.status_code, 200)
                self.assertIn("MA Trader", r_demo.text)

                login_res = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
                if login_res.status_code != 200:
                    login_res = client.post("/api/auth/login", json={"username": "admin", "password": "InitPass123"})
                    tok = login_res.json()["token"]
                    client.post(
                        "/api/auth/change-password",
                        headers={"Authorization": f"Bearer {tok}"},
                        json={"old_password": "InitPass123", "new_password": "StrongPass99"},
                    )
                    login_res = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
                headers = {"Authorization": f"Bearer {login_res.json()['token']}"}

                # 2. Global settings isolation (paper vs live) while sharing http_proxy
                client.put("/api/settings?env=live", json={"cooldown_bars": "15", "max_daily_loss": "4"}, headers=headers)
                client.put("/api/settings?env=paper", json={"cooldown_bars": "45", "max_daily_loss": "9"}, headers=headers)
                live_s = client.get("/api/settings?env=live", headers=headers).json()
                paper_s = client.get("/api/settings?env=paper", headers=headers).json()
                self.assertEqual(live_s["cooldown_bars"], "15")
                self.assertEqual(live_s["max_daily_loss"], "4")
                self.assertEqual(paper_s["cooldown_bars"], "45")
                self.assertEqual(paper_s["max_daily_loss"], "9")
                self.assertNotIn("binance_key", paper_s)

                # 3. SymbolConfig isolation: adding SOLUSDT to paper does not affect live
                r_add = client.post(
                    "/api/symbols",
                    json={"symbol": "SOLUSDT", "is_paper": True, "timeframe": "1m", "htf_timeframe": "15m"},
                    headers=headers,
                )
                self.assertEqual(r_add.status_code, 201, r_add.text)
                sol_id = r_add.json()["id"]
                live_syms = [s["symbol"] for s in client.get("/api/symbols?is_paper=false", headers=headers).json()]
                paper_syms = [s["symbol"] for s in client.get("/api/symbols?is_paper=true", headers=headers).json()]
                self.assertIn("SOLUSDT", paper_syms)
                self.assertNotIn("SOLUSDT", live_syms)
                client.delete(f"/api/symbols/{sol_id}", headers=headers)

                # 4. SystemLog & OperationLog isolation (untagged legacy mode=None must not leak into live)
                db_mod.record_system_log("live-only-msg", level="info", mode="live")
                db_mod.record_system_log("paper-only-msg", level="info", mode="paper")
                db_mod.record_system_log("legacy-untagged-msg", level="info", mode=None)
                live_logs = client.get("/api/system-logs?mode=live", headers=headers).json()["items"]
                paper_logs = client.get("/api/system-logs?mode=paper", headers=headers).json()["items"]
                self.assertTrue(any(x["message"] == "live-only-msg" for x in live_logs))
                self.assertFalse(any(x["message"] == "paper-only-msg" for x in live_logs))
                self.assertFalse(any(x["message"] == "legacy-untagged-msg" for x in live_logs))
                self.assertTrue(any(x["message"] == "paper-only-msg" for x in paper_logs))
                self.assertFalse(any(x["message"] == "live-only-msg" for x in paper_logs))

                client.post("/api/system-logs/clear?mode=paper", headers=headers)
                live_logs_after = client.get("/api/system-logs?mode=live", headers=headers).json()["items"]
                self.assertTrue(any(x["message"] == "live-only-msg" for x in live_logs_after))

                # 5. One-time legacy data -> paper migration runs once and never repeats on future restarts
                now_utc = datetime.now(timezone.utc)
                with db_mod.SessionLocal() as s:
                    s.query(db_mod.SettingModel).filter(
                        db_mod.SettingModel.key == "_migrated_existing_data_to_paper_v1"
                    ).delete()
                    s.add(db_mod.Trade(
                        symbol="BTCUSDT", direction="long", entry_price=60000.0, exit_price=60500.0,
                        quantity=0.1, stop_loss=59500.0, take_profit=61000.0,
                        pnl=50.0, pnl_pct=0.83, status="closed", is_paper=False,
                        open_time=now_utc, timeframe="1m",
                    ))
                    s.add(db_mod.TradeArchive(title="Legacy Archive", total_trades=1, total_pnl=50.0, is_paper=False))
                    s.commit()

                db_mod.create_tables()

                with db_mod.SessionLocal() as s:
                    migrated_trade = s.query(db_mod.Trade).filter(db_mod.Trade.entry_price == 60000.0).first()
                    migrated_arch = s.query(db_mod.TradeArchive).filter(db_mod.TradeArchive.title == "Legacy Archive").first()
                    self.assertTrue(migrated_trade.is_paper)
                    self.assertTrue(migrated_arch.is_paper)
                    # Add a real live trade & archive after migration, then run create_tables() again
                    s.add(db_mod.Trade(
                        symbol="ETHUSDT", direction="short", entry_price=3000.0, exit_price=2900.0,
                        quantity=1.0, stop_loss=3050.0, take_profit=2850.0,
                        pnl=100.0, pnl_pct=3.33, status="closed", is_paper=False,
                        open_time=now_utc, timeframe="1m",
                    ))
                    s.add(db_mod.TradeArchive(title="Post-Upgrade Live Archive", total_trades=1, total_pnl=100.0, is_paper=False))
                    s.commit()

                db_mod.create_tables()

                with db_mod.SessionLocal() as s:
                    live_trade = s.query(db_mod.Trade).filter(db_mod.Trade.entry_price == 3000.0).first()
                    live_arch = s.query(db_mod.TradeArchive).filter(db_mod.TradeArchive.title == "Post-Upgrade Live Archive").first()
                    self.assertFalse(live_trade.is_paper)
                    self.assertFalse(live_arch.is_paper)
                    s.query(db_mod.Trade).filter(db_mod.Trade.entry_price.in_([60000.0, 3000.0])).delete(synchronize_session=False)
                    s.query(db_mod.TradeArchive).filter(db_mod.TradeArchive.title.in_(["Legacy Archive", "Post-Upgrade Live Archive"])).delete(synchronize_session=False)
                    s.commit()

    def test_market_anomaly_monitor_thresholds_and_cooldown(self):
        from market_anomaly import MarketAnomalyMonitor

        cfg = db_mod.SessionLocal()
        cfg.close()
        cfg_mgr = main_mod.ConfigManager(ttl_seconds=0.1)
        cfg_mgr.set("telegram_token", "dummy_token_123")
        cfg_mgr.set("telegram_chat_id", "123456789")
        cfg_mgr.set("anomaly_alert_enabled", "1")
        cfg_mgr.set("anomaly_window_minutes", "5")
        cfg_mgr.set("anomaly_amp_threshold_pct", "20")
        cfg_mgr.set("anomaly_min_quote_vol_usdt", "10000000")
        cfg_mgr.set("anomaly_cooldown_minutes", "15")

        mon = MarketAnomalyMonitor(cfg_mgr)
        base_ts = 1_700_000_000.0

        with patch("market_anomaly.TelegramNotifier.send", new_callable=unittest.mock.AsyncMock, return_value=True) as mock_send:
            # First tick snapshot: 3 coins
            mon._ingest_mini_tickers([
                {"s": "BTCUSDT", "c": "60000", "q": "500000000"},     # liquid, will move +5%
                {"s": "LOWLIQUSDT", "c": "1.0", "q": "500000"},       # illiquid (< 10M), will move +35%
                {"s": "HOTUSDT", "c": "1.0", "q": "25000000"},        # liquid (>= 10M), will move +22%
                {"s": "BTCBUSD", "c": "60000", "q": "50000000"},      # non-USDT ignored
            ], now_ts=base_ts)
            asyncio.run(mon.scan_once(now_ts=base_ts))
            self.assertEqual(mock_send.await_count, 0)

            # Second tick 30s later: HOTUSDT jumps 22%, LOWLIQUSDT jumps 35%, BTCUSDT moves 5%
            t2 = base_ts + 30.0
            mon._ingest_mini_tickers([
                {"s": "BTCUSDT", "c": "63000", "q": "505000000"},
                {"s": "LOWLIQUSDT", "c": "1.35", "q": "600000"},
                {"s": "HOTUSDT", "c": "1.22", "q": "30000000"},
            ], now_ts=t2)
            triggered = asyncio.run(mon.scan_once(now_ts=t2))
            self.assertEqual([x["symbol"] for x in triggered], ["HOTUSDT"])
            self.assertEqual(mock_send.await_count, 1)
            sent_msg = mock_send.await_args.args[0]
            self.assertIn("HOTUSDT", sent_msg)
            self.assertIn("22.00%", sent_msg)

            # Third tick 60s later: HOTUSDT still >= 20% swing, but cooldown blocks duplicate alert
            t3 = base_ts + 60.0
            mon._ingest_mini_tickers([
                {"s": "HOTUSDT", "c": "1.25", "q": "31000000"},
            ], now_ts=t3)
            triggered2 = asyncio.run(mon.scan_once(now_ts=t3))
            self.assertEqual(triggered2, [])
            self.assertEqual(mock_send.await_count, 1)

            # Fourth test: 1-second wick spike inside a 5-second interval (like EVAA) is NOT missed
            t4 = base_ts + 70.0
            mon._ingest_mini_tickers([{"s": "EVAAUSDT", "c": "14.50", "q": "50000000"}], now_ts=t4)
            asyncio.run(mon.scan_once(now_ts=t4))
            mon._ingest_mini_tickers([{"s": "EVAAUSDT", "c": "18.97", "q": "52000000"}], now_ts=t4 + 2.0)  # instant spike
            mon._ingest_mini_tickers([{"s": "EVAAUSDT", "c": "17.15", "q": "53000000"}], now_ts=t4 + 4.5)  # retraces to +18.3% before 5s scan
            triggered3 = asyncio.run(mon.scan_once(now_ts=t4 + 5.0))
            self.assertEqual([x["symbol"] for x in triggered3], ["EVAAUSDT"])
            self.assertGreaterEqual(triggered3[0]["amp_pct"], 30.0)
            self.assertEqual(mock_send.await_count, 2)


class TestZFourthAuditFixes(unittest.TestCase):
    """Comprehensive verification for 2026-12-01 audit fixes (A3-T1~T4, A3-B1~B7, A3-P1~D1)."""

    def test_a3_t1_equity_vs_free_margin_prevents_false_daily_breaker(self):
        # Simulate $10,000 total account equity where open positions occupy $8,800 margin (free=$1,200)
        feed = DataFeed.__new__(DataFeed)
        feed._authenticated = True
        mock_ex = MagicMock()
        mock_ex.fetch_balance.return_value = {
            "USDT": {"free": 1200.0, "used": 8800.0, "total": 10000.0},
            "info": {"assets": [{"asset": "USDT", "availableBalance": "1200.0", "marginBalance": "10000.0"}]},
        }
        feed._exchange = mock_ex
        funds = feed.get_account_funds()
        self.assertAlmostEqual(funds["equity"], 10000.0)
        self.assertAlmostEqual(funds["free"], 1200.0)
        self.assertAlmostEqual(feed.get_account_balance(), 10000.0)

        # Position sizing uses $10,000 for risk_pct, but clamps max notional inside $1,200 * leverage * 0.95
        qty = MAStrategy.calc_position_size(
            capital=10000.0, risk_pct=0.015, entry_price=50000.0, sl_distance=100.0, leverage=5, free_margin=1200.0
        )
        self.assertLessEqual(qty * 50000.0, 1200.0 * 5 * 0.95 + 1.0)
        self.assertEqual(MAStrategy.calc_position_size(10000.0, 0.01, 50000.0, 250.0, leverage=5, free_margin=0.0), 0.0)

    def test_a3_t2_set_leverage_enforced_and_fill_price_sl_recalibrated(self):
        # 1. set_leverage failure MUST block live entry before market order is sent
        ex_fail = MagicMock()
        ex_fail.set_leverage.side_effect = RuntimeError("-4028 Leverage not valid")
        exec_fail = Executor(exchange=ex_fail, config={}, is_paper=False)
        with self.assertRaises(RuntimeError):
            exec_fail.open_trade("BTCUSDT", "long", 60000.0, 59500.0, 60800.0, 0.1, leverage=20, is_paper=False)
        ex_fail.create_market_buy_order.assert_not_called()

        # 2. Favorable wick fill below preset tight SL recalibrates SL safely instead of triggering -2021 emergency close
        ex_ok = MagicMock()
        ex_ok.markets = {"BTCUSDT": {}}
        ex_ok.amount_to_precision.side_effect = lambda sym, qty: f"{qty:.3f}"
        ex_ok.price_to_precision.side_effect = lambda sym, price: f"{price:.2f}"
        # Preset entry=50000, tight SL=49775 (0.45%), but market buy fills on favorable dip at 49760 (< 49775!)
        ex_ok.create_market_buy_order.return_value = {"id": "ord_dip", "average": 49760.0, "filled": 0.1}
        placed_sl_prices = []
        ex_ok.create_order.side_effect = lambda sym, otype, side, qty, price, params: (
            placed_sl_prices.append(float(params["stopPrice"])),
            {"id": "sl_recal"},
        )[1]

        exec_ok = Executor(exchange=ex_ok, config={}, is_paper=False)
        res = exec_ok.open_trade("BTCUSDT", "long", 50000.0, 49775.0, 50450.0, 0.1, leverage=5, is_paper=False)
        self.assertEqual(res["sl_order_id"], "sl_recal")
        self.assertLess(placed_sl_prices[0], 49760.0 * 0.997)
        ex_ok.create_market_sell_order.assert_not_called()
        # Cached leverage avoids duplicate HTTP call on second trade
        exec_ok.open_trade("BTCUSDT", "long", 50000.0, 49500.0, 50750.0, 0.1, leverage=5, is_paper=False)
        self.assertEqual(ex_ok.set_leverage.call_count, 1)

    def test_a3_t3_best_price_persisted_across_bot_restart(self):
        now_utc = datetime.now(timezone.utc) - timedelta(minutes=30)
        db = db_mod.SessionLocal()
        try:
            tr = db_mod.Trade(
                symbol="ETHUSDT",
                direction="long",
                entry_price=3000.0,
                stop_loss=2970.0,
                take_profit=3045.0,
                quantity=1.0,
                status="open",
                is_paper=True,
                open_time=now_utc,
                timeframe="1m",
                confirm_count=2,
                best_price=3000.0,
                initial_risk=30.0,
                strategy_mode="balanced",
            )
            db.add(tr)
            db.commit()
            tid = tr.id
        finally:
            db.close()

        feed = MagicMock()
        feed.get_ticker.return_value = 3066.0  # +2.2R peak!
        feed.get_ohlcv.return_value = pd.DataFrame()

        bot1 = TradingBot(
            db_session_factory=db_mod.SessionLocal,
            data_feed=feed,
            executor=MagicMock(is_paper=True),
            notifier=MagicMock(),
            ws_streamer=MagicMock(),
            is_paper=True,
            fixed_strategy_mode="balanced",
        )
        bot1.positions["ETHUSDT"] = {
            "id": tid,
            "symbol": "ETHUSDT",
            "direction": "long",
            "entry_price": 3000.0,
            "stop_loss": 2970.0,
            "take_profit": 3045.0,
            "quantity": 1.0,
            "status": "open",
            "is_paper": True,
            "open_time": now_utc,
            "timeframe": "1m",
            "htf_timeframe": "15m",
            "trailing_active": False,
            "trailing_activated_at": None,
            "best_price": 3000.0,
            "risk_r": 30.0,
            "strategy_mode": "balanced",
        }
        asyncio.run(bot1._check_exits())

        db = db_mod.SessionLocal()
        try:
            saved = db.query(db_mod.Trade).filter_by(id=tid).first()
            self.assertAlmostEqual(saved.best_price, 3066.0)
        finally:
            db.close()

        # Simulate bot restart when live price pulled back to 3032.0: restored bot MUST remember 3066.0 best_price!
        feed2 = MagicMock()
        feed2.get_ticker.return_value = 3032.0
        feed2.get_ohlcv.return_value = pd.DataFrame()
        bot2 = TradingBot(
            db_session_factory=db_mod.SessionLocal,
            data_feed=feed2,
            executor=MagicMock(is_paper=True),
            notifier=MagicMock(),
            ws_streamer=MagicMock(_running=True),
            is_paper=True,
            fixed_strategy_mode="balanced",
        )
        with patch.object(bot2, "_load_symbol_configs", return_value=[]):
            asyncio.run(bot2.start())
            self.assertAlmostEqual(bot2.positions["ETHUSDT"]["best_price"], 3066.0)
            asyncio.run(bot2.stop())

        db = db_mod.SessionLocal()
        try:
            db.query(db_mod.Trade).filter_by(id=tid).delete()
            db.commit()
        finally:
            db.close()

    def test_a3_t4_fast_momentum_respects_macro_ma200_and_ma99(self):
        # Bullish 1m burst above HTF MA60 (60000), BUT below macro HTF MA200 (62000) -> MUST be rejected!
        blocked_long = MAStrategy.check_fast_momentum_scalars(
            o=60100.0,
            c=60500.0,
            ma7_seq=(60050.0, 60180.0, 60350.0),
            ma25_seq=(59980.0, 60020.0, 60120.0),
            ma60=59950.0,
            atr14=80.0,
            htf_ma60=60000.0,
            recent_opens=(60020.0, 60100.0, 60200.0, 60100.0),
            recent_closes=(60150.0, 60250.0, 60380.0, 60500.0),
            close_prev5=60050.0,
            vol_recent5_avg=300.0,
            vol_ma20=100.0,
            strategy_mode="balanced",
            htf_ma200=62000.0,
        )
        self.assertIsNone(blocked_long)

        # Breakout mode checks htf_ma99 when provided
        blocked_breakout = MAStrategy.check_fast_momentum_scalars(
            o=60100.0,
            c=60500.0,
            ma7_seq=(60050.0, 60180.0, 60350.0),
            ma25_seq=(59980.0, 60020.0, 60120.0),
            ma60=59950.0,
            atr14=80.0,
            htf_ma60=60000.0,
            recent_opens=(60020.0, 60100.0, 60200.0, 60100.0),
            recent_closes=(60150.0, 60250.0, 60380.0, 60500.0),
            close_prev5=60050.0,
            vol_recent5_avg=300.0,
            vol_ma20=100.0,
            strategy_mode="breakout",
            htf_ma200=58000.0,
            htf_ma99=61200.0,
        )
        self.assertIsNone(blocked_breakout)

    def test_a3_b1_b2_b4_b7_and_sri_isolation(self):
        from market_anomaly import MarketAnomalyMonitor

        # 1. Pump-and-retrace (+31% spike then retrace to -0.7%) must be labeled upward spike, NOT crash!
        cfg_mgr = main_mod.ConfigManager(ttl_seconds=0.1)
        cfg_mgr.set("anomaly_alert_enabled", "1")
        cfg_mgr.set("anomaly_amp_threshold_pct", "20")
        cfg_mgr.set("anomaly_min_quote_vol_usdt", "10000000")
        mon = MarketAnomalyMonitor(cfg_mgr)
        t0 = 1_700_500_000.0
        with patch("market_anomaly.TelegramNotifier.send", new_callable=unittest.mock.AsyncMock, return_value=True):
            mon._ingest_mini_tickers([{"s": "SPIKEUSDT", "c": "10.0", "q": "50000000"}], now_ts=t0)
            asyncio.run(mon.scan_once(now_ts=t0))
            mon._ingest_mini_tickers([{"s": "SPIKEUSDT", "c": "13.2", "q": "52000000"}], now_ts=t0 + 1.5)
            mon._ingest_mini_tickers([{"s": "SPIKEUSDT", "c": "9.93", "q": "55000000"}], now_ts=t0 + 4.0)
            trig = asyncio.run(mon.scan_once(now_ts=t0 + 5.0))
            self.assertEqual(len(trig), 1)
            self.assertEqual(trig[0]["direction"], "up")
            self.assertIn("急涨", trig[0]["trend_label"])

        # 2. Verify /demo paper SymbolConfig & paper:cooldown_bars take precedence in backtest & simulate,
        #    paper trades record fees, live cooldown survives archive, and index.html includes SRI hashes
        index_html = (ROOT_DIR / "frontend" / "index.html").read_text(encoding="utf-8")
        self.assertGreaterEqual(index_html.count('integrity="sha384-'), 7)

        auth_mod._login_fails.clear()
        with TestClient(main_mod.app) as client:
            r_login = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
            if r_login.status_code != 200:
                r_init = client.post("/api/auth/login", json={"username": "admin", "password": "InitPass123"})
                tok = r_init.json()["token"]
                client.post(
                    "/api/auth/change-password",
                    headers={"Authorization": f"Bearer {tok}"},
                    json={"old_password": "InitPass123", "new_password": "StrongPass99"},
                )
                r_login = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
            headers = {"Authorization": f"Bearer {r_login.json()['token']}"}

            # Configure different leverage/risk/cooldown between live and paper for BTCUSDT
            syms_live = client.get("/api/symbols?is_paper=false", headers=headers).json()
            syms_paper = client.get("/api/symbols?is_paper=true", headers=headers).json()
            btc_live = next(s for s in syms_live if s["symbol"] == "BTCUSDT")
            btc_paper = next(s for s in syms_paper if s["symbol"] == "BTCUSDT")
            client.put(f"/api/symbols/{btc_live['id']}", json={"leverage": 3, "risk_per_trade": 0.005}, headers=headers)
            client.put(f"/api/symbols/{btc_paper['id']}", json={"leverage": 10, "risk_per_trade": 0.02}, headers=headers)
            client.put("/api/settings?env=live", json={"cooldown_bars": "10"}, headers=headers)
            client.put("/api/settings?env=paper", json={"cooldown_bars": "42"}, headers=headers)

            async def _noop_bt(*_a, **_kw):
                return None

            with patch("routers.backtest._run_backtest_task", side_effect=_noop_bt):
                r_bt = client.post(
                    "/api/backtest",
                    headers=headers,
                    json={"symbol": "BTCUSDT", "timeframe": "1m", "htf_timeframe": "15m", "start_date": "2026-11-01", "end_date": "2026-11-02"},
                )
            self.assertEqual(r_bt.status_code, 202)
            import json as _json
            bt_params = _json.loads(r_bt.json()["params"])
            self.assertEqual(bt_params["leverage"], 10)
            self.assertAlmostEqual(bt_params["risk_per_trade"], 0.02)
            self.assertEqual(bt_params["cooldown_bars"], 42)

            # Paper simulate + manual close deduct realistic trading fees
            client.post("/api/trades/clear?is_paper=true", headers=headers)
            sim_tr = client.post(
                "/api/simulate",
                headers=headers,
                json={"symbol": "BTCUSDT", "direction": "long", "entry_price": 60000.0, "strategy_mode": "balanced"},
            ).json()
            self.assertGreater(sim_tr["fee"], 0.0)
            closed_tr = client.post(
                f"/api/trades/{sim_tr['id']}/close",
                headers=headers,
                json={"exit_price": 60600.0},
            ).json()
            self.assertGreater(closed_tr["fee"], sim_tr["fee"])

            # Market anomalies endpoint accessible
            r_anom = client.get("/api/market-anomalies", headers=headers)
            self.assertEqual(r_anom.status_code, 200)
            self.assertIn("top_movers", r_anom.json())

            client.post("/api/trades/clear", headers=headers)

    def test_squeeze_waterfall_early_htf_reversal_and_signal_log_reason(self):
        # 1. Climax-volume (>=10x) waterfall after tight 1m ATR compression triggers fast short
        climax_short = MAStrategy.check_fast_momentum_scalars(
            o=59845.9,
            c=59776.4,
            ma7_seq=(60111.9, 60060.0, 59997.6),
            ma25_seq=(60214.7, 60197.0, 60177.1),
            ma60=60250.7,
            atr14=68.2,  # raw bias = 400.7 / 68.2 = 5.87x ATR (>5.3x raw, but <=5.3x 0.15% climax floor)
            htf_ma60=60774.0,
            recent_opens=(60139.9, 59834.9, 59918.1, 59845.9),
            recent_closes=(59834.9, 59918.1, 59846.1, 59776.4),
            close_prev5=60218.1,
            vol_recent5_avg=1600.0,
            vol_ma20=100.0,
            strategy_mode="balanced",
            htf_ma200=59942.0,
            htf_ma99=60450.0,
        )
        self.assertEqual(climax_short, "short")

        # Same extreme bias WITHOUT climax volume (<10x) is still blocked as anti-chasing needle
        non_climax = MAStrategy.check_fast_momentum_scalars(
            o=59845.9,
            c=59776.4,
            ma7_seq=(60111.9, 60060.0, 59997.6),
            ma25_seq=(60214.7, 60197.0, 60177.1),
            ma60=60250.7,
            atr14=68.2,
            htf_ma60=60774.0,
            recent_opens=(60139.9, 59834.9, 59918.1, 59845.9),
            recent_closes=(59834.9, 59918.1, 59846.1, 59776.4),
            close_prev5=60218.1,
            vol_recent5_avg=250.0,
            vol_ma20=100.0,
            strategy_mode="balanced",
            htf_ma200=59942.0,
            htf_ma99=60450.0,
        )
        self.assertIsNone(non_climax)

        # 2. Decisive macro reversal before slow HTF MA60 crosses MA200 unlocks balanced/ribbon HTF gate
        early_rev_dir = MAStrategy.check_htf_mode_scalars(
            ltf_close=59650.0,
            htf_close=59650.0,
            htf_ma7=59700.0,
            htf_ma25=60150.0,
            htf_ma25_prev2=60250.0,
            htf_ma60=60550.0,
            htf_ma60_prev2=60600.0,  # falling by 50 >= 0.22 * 180 (39.6)
            htf_ma200=59950.0,       # MA60 still above MA200, but C & MA7 < MA200 and MA25 < MA99
            htf_atr14=180.0,         # |59700 - 60550| = 850 >= 2.0 * 180 (360)
            strategy_mode="balanced",
            htf_ma99=60480.0,
        )
        self.assertEqual(early_rev_dir, "short")

        # Weak/shallow drift where MA25 hasn't crossed MA99 stays None
        weak_drift = MAStrategy.check_htf_mode_scalars(
            ltf_close=59850.0,
            htf_close=59850.0,
            htf_ma7=59900.0,
            htf_ma25=60500.0,
            htf_ma25_prev2=60520.0,
            htf_ma60=60550.0,
            htf_ma60_prev2=60560.0,
            htf_ma200=59950.0,
            htf_atr14=180.0,
            strategy_mode="balanced",
            htf_ma99=60480.0,
        )
        self.assertIsNone(weak_drift)

        # 3. Ribbon 2/2 pending attaches pending_reason='htf_wait' and formats strategy + reason in SystemLog
        st_rib = MAStrategy(strategy_mode="ribbon")
        for _ in range(2):
            rib_sig = st_rib.evaluate_bar(
                o=60500.0, h=60510.0, l=60450.0, c=60460.0,
                ma7_seq=(60520.0, 60505.0, 60490.0),
                ma25_seq=(60560.0, 60550.0, 60540.0),
                ma60=60600.0,
                atr14=80.0,
                htf_dir=None,
                confirm_candles=2,
                strategy_mode="ribbon",
            )
        self.assertTrue(rib_sig.get("pending"))
        self.assertEqual(rib_sig.get("pending_reason"), "htf_wait")

        bot = TradingBot(
            db_session_factory=db_mod.SessionLocal,
            data_feed=MagicMock(),
            executor=MagicMock(),
            notifier=MagicMock(),
            ws_streamer=MagicMock(),
            is_paper=True,
            fixed_strategy_mode="ribbon",
        )
        bot.broadcast({
            "type": "signal",
            "symbol": "BTCUSDT",
            "strategy_mode": "ribbon",
            "is_paper": True,
            "direction": "short",
            "confirm": 2,
            "max_confirm": 2,
            "pending": True,
            "pending_reason": "htf_wait",
        })
        db = db_mod.SessionLocal()
        try:
            latest_log = db.query(db_mod.SystemLog).order_by(db_mod.SystemLog.id.desc()).first()
            self.assertIsNotNone(latest_log)
            self.assertIn("[信号·方案C]", latest_log.message)
            self.assertIn("等待大周期趋势共振", latest_log.message)
        finally:
            db.close()

    def test_market_anomaly_ws_stall_rest_fallback(self):
        from unittest.mock import AsyncMock, patch
        from config import ConfigManager
        from market_anomaly import MarketAnomalyMonitor

        cfg_mgr = ConfigManager(ttl_seconds=0)
        cfg_mgr.set("anomaly_alert_enabled", "1")
        cfg_mgr.set("anomaly_amp_threshold_pct", "8")
        cfg_mgr.set("anomaly_min_quote_vol_usdt", "10000000")

        mon = MarketAnomalyMonitor(cfg_mgr)

        fake_resp = MagicMock()
        fake_resp.status_code = 200
        fake_resp.json.return_value = [
            {"symbol": "BTCUSDT", "lastPrice": "60000.0", "quoteVolume": "500000000"},
            {"symbol": "RIVERUSDT", "lastPrice": "10.0", "quoteVolume": "25000000"},
        ]

        fake_client = MagicMock()
        fake_client.__aenter__ = AsyncMock(return_value=fake_client)
        fake_client.__aexit__ = AsyncMock(return_value=False)
        fake_client.get = AsyncMock(return_value=fake_resp)

        with patch("market_anomaly.httpx.AsyncClient", return_value=fake_client):
            cnt = asyncio.run(mon._poll_futures_rest_once())

        self.assertEqual(cnt, 2)
        self.assertTrue(mon.ws_connected)
        self.assertEqual(mon.data_source, "rest_futures")
        self.assertIn("RIVERUSDT", mon._latest_ticks)

        # Feed a +10% spike via REST fallback and confirm alert triggers at 8% threshold
        fake_resp.json.return_value = [
            {"symbol": "BTCUSDT", "lastPrice": "60050.0", "quoteVolume": "500000000"},
            {"symbol": "RIVERUSDT", "lastPrice": "11.0", "quoteVolume": "26000000"},
        ]
        with patch("market_anomaly.httpx.AsyncClient", return_value=fake_client):
            asyncio.run(mon._poll_futures_rest_once())

        with patch("market_anomaly.TelegramNotifier.send", new_callable=AsyncMock, return_value=True) as mock_send:
            triggered = asyncio.run(mon.scan_once(now_ts=time.time() + 5.0))
        self.assertEqual(len(triggered), 1)
        self.assertEqual(triggered[0]["symbol"], "RIVERUSDT")
        self.assertAlmostEqual(triggered[0]["amp_pct"], 10.0, places=2)
        mock_send.assert_awaited_once()
        sent_msg = mock_send.await_args.args[0]
        self.assertIn("建议方向", sent_msg)
        self.assertIn("逻辑", sent_msg)

        # Microstructure suggestion rule: pump + deep futures discount -> warn against shorting
        from market_anomaly import _build_anomaly_suggestion
        sug_meme = _build_anomaly_suggestion(
            {"direction": "up", "price": 0.0004428, "win_low": 0.000288, "win_high": 0.000487},
            {"spot_price": 0.000596, "funding_rate": -0.005085},
        )
        self.assertIn("严禁摸顶做空", sug_meme["action"])
        self.assertLess(sug_meme["basis_pct"], -20.0)

    def test_pushplus_live_only_dual_channel_and_neutral_sanitization(self):
        from unittest.mock import MagicMock, patch
        from fastapi.testclient import TestClient
        from notifier import TelegramNotifier, PUSHPLUS_API
        from market_anomaly import MarketAnomalyMonitor
        from config import ConfigManager
        import main as main_mod

        sent_calls = []

        class _FakeClient:
            def __init__(self, *args, **kwargs):
                self.kwargs = kwargs

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def post(self, url, json=None):
                sent_calls.append((url, json, self.kwargs))
                resp = MagicMock()
                resp.status_code = 200
                resp.content = b'{"code":200,"msg":"ok"}'
                resp.json.return_value = {"code": 200, "msg": "ok"}
                resp.raise_for_status = MagicMock()
                return resp

        # 1. Dual-channel live open & close send both TG (raw) and PushPlus (neutral, direct without proxy)
        n_dual = TelegramNotifier(
            token="123:abc",
            chat_id="99999",
            proxy="http://127.0.0.1:7890",
            pushplus_token="pp_secret_tok",
        )
        with patch("notifier.httpx.Client", _FakeClient):
            asyncio.run(n_dual.notify_trade_open({
                "symbol": "BTCUSDT", "direction": "long", "entry_price": 60000.0,
                "stop_loss": 59500.0, "take_profit": 60750.0, "timeframe": "1m",
                "confirm_count": 2, "is_paper": False,
            }))
            asyncio.run(n_dual.notify_trade_close({
                "symbol": "BTCUSDT", "direction": "long", "pnl": 25.5,
                "pnl_pct": 1.25, "close_reason": "trailing_stop", "is_paper": False,
            }))
            # Paper trade, signal, error, bot_started must NOT go to PushPlus
            asyncio.run(n_dual.notify_trade_open({
                "symbol": "BTCUSDT", "direction": "short", "entry_price": 60000.0,
                "stop_loss": 60500.0, "take_profit": 59250.0, "timeframe": "1m",
                "confirm_count": 2, "is_paper": True,
            }))
            asyncio.run(n_dual.notify_error("test error"))
            asyncio.run(n_dual.notify_signal("BTCUSDT", "long", 1, 2))
            asyncio.run(n_dual.notify_bot_started())

        pp_calls = [c for c in sent_calls if c[0] == PUSHPLUS_API]
        tg_calls = [c for c in sent_calls if "api.telegram.org" in c[0]]
        self.assertEqual(len(pp_calls), 2)   # ONLY live open + live close
        self.assertEqual(len(tg_calls), 6)   # All 6 events sent to TG
        for _url, payload, kw in pp_calls:
            self.assertNotIn("proxy", kw)  # PushPlus must bypass overseas proxy
            txt = payload["title"] + " " + payload["content"]
            self.assertNotIn("USDT", txt)
            for forbidden in ("做多", "做空", "开仓", "平仓", "止损", "止盈"):
                self.assertNotIn(forbidden, txt)

        # 2. PushPlus-only (no TG) works for live anomaly alert
        sent_calls.clear()
        cfg_mgr = ConfigManager(ttl_seconds=0)
        cfg_mgr.set("pushplus_token", "pp_only_tok")
        cfg_mgr.set("telegram_token", "")
        cfg_mgr.set("telegram_chat_id", "")
        mon = MarketAnomalyMonitor(cfg_mgr)
        with patch("notifier.httpx.Client", _FakeClient), \
             patch.object(mon, "_fetch_symbol_microstructure", return_value={"spot_price": 0.00059, "funding_rate": -0.005}):
            asyncio.run(mon._dispatch_alerts(
                [{
                    "symbol": "MEMEUSDT", "price": 0.00045, "win_low": 0.00029,
                    "win_high": 0.00049, "amp_pct": 68.9, "net_change_pct": 55.2,
                    "direction": "up", "trend_label": "📈 急涨", "quote_vol_24h": 6480000.0,
                }],
                mon._read_settings(),
            ))
        self.assertEqual(len(sent_calls), 1)
        self.assertEqual(sent_calls[0][0], PUSHPLUS_API)
        anom_txt = sent_calls[0][1]["title"] + " " + sent_calls[0][1]["content"]
        self.assertIn("MEME-U", anom_txt)
        self.assertNotIn("USDT", anom_txt)
        self.assertNotIn("做空", anom_txt)

        # 3. Settings masking, /demo exclusion, and POST /api/settings/test-wechat
        with patch("binance_ws.BinanceWSStreamer.start"), patch("binance_ws.BinanceWSStreamer.stop"):
            with TestClient(main_mod.app) as client:
                tok = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"}).json()["token"]
                headers = {"Authorization": f"Bearer {tok}"}
                client.post("/api/settings?env=live", json={"pushplus_token": "pp_real_token_9876"}, headers=headers)
                live_s = client.get("/api/settings?env=live", headers=headers).json()["settings"]
                paper_s = client.get("/api/settings?env=paper", headers=headers).json()["settings"]
                self.assertEqual(live_s["pushplus_token"], "****9876")
                self.assertNotIn("pushplus_token", paper_s)
                with patch("notifier.httpx.Client", _FakeClient):
                    r_wx = client.post("/api/settings/test-wechat", headers=headers)
                self.assertEqual(r_wx.status_code, 200)
                client.post("/api/settings?env=live", json={"pushplus_token": ""}, headers=headers)

    def test_wechat_daily_limit_200_persistence_reset_refund_and_concurrency(self):
        import concurrent.futures
        import httpx
        import notifier as nt
        from notifier import TelegramNotifier, PUSHPLUS_API

        self.assertEqual(nt.PUSHPLUS_DAILY_LIMIT, 200)
        self.addCleanup(nt.reset_wechat_daily_quota_cache, clear_db=True)
        nt.reset_wechat_daily_quota_cache(clear_db=True)

        sent_urls = []
        mode = {"behavior": "ok"}

        class _FakeClient:
            def __init__(self, *a, **k):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def post(self, url, json=None):
                sent_urls.append(url)
                if url == PUSHPLUS_API:
                    if mode["behavior"] == "connect_timeout":
                        raise httpx.ConnectTimeout("connect failed")
                    if mode["behavior"] == "read_timeout":
                        raise httpx.ReadTimeout("read timed out")
                    if mode["behavior"] == "biz_err":
                        r = MagicMock()
                        r.content = b'{"code":903,"msg":"invalid"}'
                        r.json.return_value = {"code": 903, "msg": "invalid"}
                        r.raise_for_status.return_value = None
                        return r
                r = MagicMock()
                r.content = b'{"code":200,"msg":"ok"}'
                r.json.return_value = {"code": 200, "msg": "ok"}
                r.raise_for_status.return_value = None
                return r

        cur_day = {"d": "2026-12-05"}

        with patch("notifier.httpx.Client", _FakeClient), \
             patch.object(nt, "PUSHPLUS_RETRY_BACKOFF_SEC", 0.0), \
             patch.object(nt, "_wechat_today_str", side_effect=lambda: cur_day["d"]):
            # 1. Shared limit across separate notifier instances; Telegram remains unaffected when WeChat hits cap
            n1 = TelegramNotifier(token="123:abc", chat_id="999", pushplus_token="pp_tok", wechat_daily_limit=3)
            n2 = TelegramNotifier(pushplus_token="pp_tok", wechat_daily_limit=3)

            self.assertTrue(n1._send_pushplus_sync("t1", "c1"))
            self.assertTrue(n2._send_pushplus_sync("t2", "c2"))

            # Failed ConnectTimeout & business error must refund slot (do not consume quota)
            mode["behavior"] = "connect_timeout"
            self.assertFalse(n1._send_pushplus_sync("t_fail1", "c"))
            self.assertEqual(nt.get_wechat_daily_quota(limit=3)["sent"], 2)

            mode["behavior"] = "biz_err"
            self.assertFalse(n1._send_pushplus_sync("t_fail2", "c"))
            self.assertEqual(nt.get_wechat_daily_quota(limit=3)["sent"], 2)

            # ReadTimeout may have been accepted by PushPlus -> slot is NOT refunded
            mode["behavior"] = "read_timeout"
            self.assertFalse(n1._send_pushplus_sync("t_rt", "c"))
            self.assertEqual(nt.get_wechat_daily_quota(limit=3)["sent"], 3)

            # 4th message is blocked without calling PushPlus API, while Telegram still sends
            mode["behavior"] = "ok"
            sent_urls.clear()
            self.assertFalse(n2._send_pushplus_sync("t4", "c4"))
            self.assertTrue(n2._last_wechat_rate_limited)
            self.assertIn("3/3", n2.last_wechat_error or "")
            self.assertEqual(sent_urls, [])

            res_dual = asyncio.run(n1.send("tg msg", wechat_title="wx", wechat_content="wx body"))
            self.assertTrue(res_dual)
            self.assertEqual(len([u for u in sent_urls if "api.telegram.org" in u]), 1)
            self.assertEqual(len([u for u in sent_urls if u == PUSHPLUS_API]), 0)

            # 2. Simulate process restart (clear in-memory cache only): DB-persisted count still blocks sends today
            nt.reset_wechat_daily_quota_cache(clear_db=False)
            self.assertEqual(nt.get_wechat_daily_quota(limit=3)["sent"], 3)
            self.assertFalse(n2._send_pushplus_sync("t5", "c5"))

            # 3. Date rollover resets quota automatically
            cur_day["d"] = "2026-12-06"
            self.assertEqual(nt.get_wechat_daily_quota(limit=3)["sent"], 0)
            self.assertTrue(n2._send_pushplus_sync("next_day", "ok"))
            self.assertEqual(nt.get_wechat_daily_quota(limit=3)["sent"], 1)

            # 4. Concurrency test: 12 threads racing against a limit of 5 -> strictly 5 succeed
            nt.reset_wechat_daily_quota_cache(clear_db=True)
            sent_urls.clear()
            n_conc = TelegramNotifier(pushplus_token="pp_tok", wechat_daily_limit=5)
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                futs = [pool.submit(n_conc._send_pushplus_sync, f"c{i}", "body") for i in range(12)]
                results = [f.result() for f in futs]
            self.assertEqual(sum(1 for r in results if r), 5)
            self.assertEqual(len([u for u in sent_urls if u == PUSHPLUS_API]), 5)
            self.assertEqual(nt.get_wechat_daily_quota(limit=5)["sent"], 5)

            # 5. API endpoint: GET /api/settings returns wechat_quota for live only; /test-wechat returns 429 at limit
            nt.reset_wechat_daily_quota_cache(clear_db=True)
            with patch.object(nt, "PUSHPLUS_DAILY_LIMIT", 1), \
                 patch("binance_ws.BinanceWSStreamer.start"), \
                 patch("binance_ws.BinanceWSStreamer.stop"):
                with TestClient(main_mod.app) as client:
                    r_login = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
                    if r_login.status_code != 200:
                        r_init = client.post("/api/auth/login", json={"username": "admin", "password": "InitPass123"})
                        init_tok = r_init.json()["token"]
                        client.post(
                            "/api/auth/change-password",
                            headers={"Authorization": f"Bearer {init_tok}"},
                            json={"old_password": "InitPass123", "new_password": "StrongPass99"},
                        )
                        r_login = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
                    tok = r_login.json()["token"]
                    headers = {"Authorization": f"Bearer {tok}"}
                    client.post("/api/settings?env=live", json={"pushplus_token": "pp_real_token_1111"}, headers=headers)
                    r_live = client.get("/api/settings?env=live", headers=headers).json()
                    r_paper = client.get("/api/settings?env=paper", headers=headers).json()
                    self.assertEqual(r_live["wechat_quota"]["limit"], 1)
                    self.assertEqual(r_live["wechat_quota"]["sent"], 0)
                    self.assertNotIn("wechat_quota", r_paper)

                    r1 = client.post("/api/settings/test-wechat", headers=headers)
                    self.assertEqual(r1.status_code, 200)
                    self.assertEqual(r1.json()["wechat_quota"]["sent"], 1)

                    r2 = client.post("/api/settings/test-wechat", headers=headers)
                    self.assertEqual(r2.status_code, 429)
                    self.assertIn("1/1", r2.json()["detail"])

                    client.post("/api/settings?env=live", json={"pushplus_token": ""}, headers=headers)

    def test_bot_desired_state_persisted_and_auto_resumed_on_restart(self):
        from fastapi.testclient import TestClient
        from unittest.mock import AsyncMock, MagicMock, patch
        import main as main_mod
        import trader as trader_mod
        from routers import trading as trading_router

        async def _fake_start(self):
            self.running = True

        async def _fake_stop(self):
            self.running = False

        with patch("binance_ws.BinanceWSStreamer.start"), \
             patch("binance_ws.BinanceWSStreamer.stop"), \
             patch.object(trader_mod.TradingBot, "start", _fake_start), \
             patch.object(trader_mod.TradingBot, "stop", _fake_stop), \
             patch("routers.trading._build_exchange", return_value=MagicMock()), \
             patch("notifier.TelegramNotifier.notify_bot_started", AsyncMock(return_value=True)):

            # Session 1: start live + paper(balanced, breakout), then stop paper(balanced)
            with TestClient(main_mod.app) as client:
                tok = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"}).json()["token"]
                headers = {"Authorization": f"Bearer {tok}"}
                client.post(
                    "/api/settings?env=live",
                    json={"binance_key": "test_key_1234", "binance_secret": "test_sec_5678"},
                    headers=headers,
                )

                self.assertEqual(client.post("/api/trading/start?mode=live", headers=headers).status_code, 200)
                self.assertEqual(client.post("/api/trading/start?mode=paper&strategy_mode=balanced", headers=headers).status_code, 200)
                self.assertEqual(client.post("/api/trading/start?mode=paper&strategy_mode=breakout", headers=headers).status_code, 200)
                self.assertEqual(client.post("/api/trading/stop?mode=paper&strategy_mode=balanced", headers=headers).status_code, 200)

                db = db_mod.SessionLocal()
                try:
                    saved = trading_router.load_bot_desired_state(db)
                finally:
                    db.close()
                self.assertEqual(saved, {"live": True, "paper_modes": ["breakout"]})

            def _wait_status(client_, hdrs, cond, timeout=5.0):
                t0 = time.time()
                while True:
                    st_ = client_.get("/api/trading/status", headers=hdrs).json()
                    if cond(st_) or time.time() - t0 > timeout:
                        return st_
                    time.sleep(0.05)

            # Session 2: restart with AUTO_RESUME_LIVE unset — paper resumes, LIVE must NOT (N2),
            # and the persisted desired state must survive shutdown (N1)
            with patch.dict(os.environ, {"AUTO_RESUME_LIVE": ""}):
                with TestClient(main_mod.app) as client_off:
                    tok_o = client_off.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"}).json()["token"]
                    headers_o = {"Authorization": f"Bearer {tok_o}"}
                    st_o = _wait_status(client_off, headers_o, lambda s_: s_["paper_running"])
                    self.assertFalse(st_o["live_running"])
                    self.assertTrue(st_o["paper_running"])
            db = db_mod.SessionLocal()
            try:
                self.assertEqual(trading_router.load_bot_desired_state(db), {"live": True, "paper_modes": ["breakout"]})
            finally:
                db.close()

            # Session 3: simulated process restart with AUTO_RESUME_LIVE=1 — live & paper:breakout auto-resume
            with patch.dict(os.environ, {"AUTO_RESUME_LIVE": "1"}), TestClient(main_mod.app) as client2:
                tok2 = client2.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"}).json()["token"]
                headers2 = {"Authorization": f"Bearer {tok2}"}
                st = _wait_status(client2, headers2, lambda s_: s_["live_running"] and s_["paper_running"])
                self.assertTrue(st["live_running"])
                self.assertTrue(st["paper_running"])
                self.assertEqual(
                    st["paper_modes"],
                    {"balanced": False, "breakout": True, "classic": False, "ribbon": False},
                )

                # Clean up desired state and credentials
                self.assertEqual(client2.post("/api/trading/stop", headers=headers2).status_code, 200)
                client2.post(
                    "/api/settings?env=live",
                    json={"binance_key": "", "binance_secret": ""},
                    headers=headers2,
                )


class TestFifthAuditFixes(unittest.TestCase):
    """N1/N2/N4/N6/N7 (2026-12-03 audit)."""

    # ---- N1 / N2: desired-state persistence & auto-resume gating ------------------------------
    def _set_desired(self, state: dict):
        import json as _json
        from config import set_setting
        from routers import trading as tr
        db = db_mod.SessionLocal()
        try:
            set_setting(db, tr.BOT_DESIRED_STATE_KEY, _json.dumps(state))
        finally:
            db.close()

    def _get_desired(self) -> dict:
        from routers import trading as tr
        db = db_mod.SessionLocal()
        try:
            return tr.load_bot_desired_state(db)
        finally:
            db.close()

    def test_n2_restore_skips_live_when_auto_resume_disabled(self):
        from types import SimpleNamespace
        from unittest.mock import AsyncMock
        from config import ConfigManager
        from routers import trading as tr

        self._set_desired({"live": True, "paper_modes": ["balanced"]})
        app = SimpleNamespace(state=SimpleNamespace(
            bot_lock=asyncio.Lock(), config=ConfigManager(ttl_seconds=0), bots={}, ws_manager=None,
        ))
        live_mock = AsyncMock(return_value=(True, None))
        paper_mock = AsyncMock(return_value=(["balanced"], None))
        with patch.object(tr, "_start_live_bot", live_mock), patch.object(tr, "_start_paper_bots", paper_mock):
            res = asyncio.run(tr.restore_desired_bots(app, resume_live=False))
        live_mock.assert_not_awaited()
        paper_mock.assert_awaited_once()
        self.assertFalse(res["live"])
        self.assertEqual(res["paper_modes"], ["balanced"])
        # Persisted desired state is untouched
        self.assertTrue(self._get_desired()["live"])

        with patch.object(tr, "_start_live_bot", live_mock), patch.object(tr, "_start_paper_bots", paper_mock):
            res2 = asyncio.run(tr.restore_desired_bots(app, resume_live=True))
        live_mock.assert_awaited_once()
        self.assertTrue(res2["live"])

    def test_n1_shutdown_does_not_overwrite_desired_state(self):
        import main as main_mod
        self._set_desired({"live": True, "paper_modes": ["ribbon"]})
        with patch.dict(os.environ, {"AUTO_RESUME_LIVE": "0"}):
            with patch("routers.trading._start_paper_bots", side_effect=RuntimeError("exchange down")):
                with TestClient(main_mod.app):
                    pass  # startup (restore fails in background) + shutdown
        state = self._get_desired()
        self.assertTrue(state["live"])
        self.assertEqual(state["paper_modes"], ["ribbon"])

    def test_n2_restore_runs_in_background_and_times_out(self):
        import main as main_mod

        async def _hang(*a, **k):
            await asyncio.sleep(60)

        async def _run():
            app = main_mod.app
            with patch("routers.trading.restore_desired_bots", _hang), patch.object(main_mod, "RESTORE_TIMEOUT_SEC", 0.05):
                t0 = time.time()
                await main_mod._restore_bots_background(app)
                return time.time() - t0

        elapsed = asyncio.run(_run())
        self.assertLess(elapsed, 5.0)

    # ---- N4: REST fallback rate-limit protection ---------------------------------------------
    def test_n4_rest_fallback_backs_off_on_429_and_polls_slowly(self):
        from unittest.mock import AsyncMock
        import market_anomaly as ma
        from config import ConfigManager

        self.assertGreaterEqual(ma._REST_POLL_INTERVAL_SEC, 15.0)
        mon = ma.MarketAnomalyMonitor(ConfigManager(ttl_seconds=0))
        resp = MagicMock()
        resp.status_code = 429
        resp.headers = {"Retry-After": "300"}
        client = MagicMock()
        client.__aenter__ = AsyncMock(return_value=client)
        client.__aexit__ = AsyncMock(return_value=False)
        client.get = AsyncMock(return_value=resp)
        with patch("market_anomaly.httpx.AsyncClient", return_value=client):
            self.assertEqual(asyncio.run(mon._poll_futures_rest_once()), 0)
            self.assertEqual(client.get.await_count, 1)
            # Within back-off window no further request is sent
            self.assertEqual(asyncio.run(mon._poll_futures_rest_once()), 0)
            self.assertEqual(client.get.await_count, 1)
        self.assertGreaterEqual(mon._rest_backoff_until - time.time(), 290)

    # ---- N6: early-reversal & bias-floor boundaries ------------------------------------------
    def _htf(self, **over):
        base = dict(
            ltf_close=59650.0, htf_close=59650.0, htf_ma7=59700.0, htf_ma25=60150.0, htf_ma25_prev2=60250.0,
            htf_ma60=60550.0, htf_ma60_prev2=60600.0, htf_ma200=59950.0, htf_atr14=180.0,
            strategy_mode="balanced", htf_ma99=60480.0,
        )
        base.update(over)
        return MAStrategy.check_htf_mode_scalars(**base)

    def test_range_risk_scale_halves_only_in_choppy_range(self):
        from strategy import range_risk_scale
        # 3.0% range -> choppy -> half risk; 4.0% range -> normal
        self.assertEqual(range_risk_scale(50500.0, 49000.0, 50000.0, bars=288, expected_bars=288), 0.5)
        self.assertEqual(range_risk_scale(51000.0, 49000.0, 50000.0, bars=288, expected_bars=288), 1.0)
        # exactly at the 3.5% boundary is NOT choppy
        self.assertEqual(range_risk_scale(50875.0, 49125.0, 50000.0, bars=288, expected_bars=288), 1.0)
        # fail-open on bad / insufficient data
        self.assertEqual(range_risk_scale(math.nan, 49000.0, 50000.0), 1.0)
        self.assertEqual(range_risk_scale(50500.0, 49000.0, 0.0), 1.0)
        self.assertEqual(range_risk_scale(49000.0, 50500.0, 50000.0), 1.0)
        self.assertEqual(range_risk_scale(50500.0, 49000.0, 50000.0, bars=100, expected_bars=288), 1.0)

    def test_n6_early_reversal_boundaries(self):
        self.assertEqual(self._htf(), "short")
        # Missing MA99 / ATR -> early reversal disabled (MA60 still above MA200)
        self.assertIsNone(self._htf(htf_ma99=math.nan))
        self.assertIsNone(self._htf(htf_atr14=math.nan))
        self.assertIsNone(self._htf(htf_atr14=0.0))
        # Spread below 2.0*ATR (850 < 2.0*430)
        self.assertIsNone(self._htf(htf_atr14=430.0))
        # MA60 slope below 0.22*ATR (39.6)
        self.assertIsNone(self._htf(htf_ma60_prev2=60580.0))
        # MA7 not yet below MA200 / MA25 not below MA99
        self.assertIsNone(self._htf(htf_ma7=60000.0, htf_ma25=60150.0))
        self.assertIsNone(self._htf(htf_ma99=60100.0))
        # Mirror long case
        long_dir = self._htf(
            ltf_close=60350.0, htf_close=60350.0, htf_ma7=60300.0, htf_ma25=59850.0, htf_ma25_prev2=59750.0,
            htf_ma60=59450.0, htf_ma60_prev2=59400.0, htf_ma200=60050.0, htf_ma99=59520.0,
        )
        self.assertEqual(long_dir, "long")
        # Without MA200 the macro gate (and early path) is skipped: plain MA alignment decides
        self.assertEqual(self._htf(htf_ma200=math.nan), "short")

    def test_n6_bias_floor_only_relaxes_with_climax_volume(self):
        common = dict(
            o=59845.9, c=59776.4,
            ma7_seq=(60111.9, 60060.0, 59997.6), ma25_seq=(60214.7, 60197.0, 60177.1),
            ma60=60250.7, htf_ma60=60774.0,
            recent_opens=(60139.9, 59834.9, 59918.1, 59845.9), recent_closes=(59834.9, 59918.1, 59846.1, 59776.4),
            close_prev5=60218.1, vol_ma20=100.0, strategy_mode="balanced", htf_ma200=59942.0, htf_ma99=60450.0,
        )
        # Tiny ATR (squeeze) with ordinary volume: 0.08% floor (47.8) * 5.3 = 253 < bias 400 -> still blocked
        self.assertIsNone(MAStrategy.check_fast_momentum_scalars(atr14=20.0, vol_recent5_avg=300.0, **common))
        # Climax volume: 0.15% floor (89.7) * 5.3 = 475 > bias 400 -> allowed
        self.assertEqual(MAStrategy.check_fast_momentum_scalars(atr14=20.0, vol_recent5_avg=1500.0, **common), "short")
        # Invalid inputs stay None
        self.assertIsNone(MAStrategy.check_fast_momentum_scalars(atr14=0.0, vol_recent5_avg=1500.0, **common))
        self.assertIsNone(MAStrategy.check_fast_momentum_scalars(atr14=math.nan, vol_recent5_avg=1500.0, **common))

    # ---- N7: frontend/back-end anomaly threshold defaults agree -------------------------------
    def test_n7_anomaly_threshold_default_consistent(self):
        import re as _re
        self.assertEqual(db_mod.DEFAULT_SETTINGS["anomaly_amp_threshold_pct"], "8")
        js = (ROOT_DIR / "frontend" / "js" / "settings.js").read_text(encoding="utf-8")
        for m in _re.finditer(r"anomaly_amp_threshold_pct[^\n]*", js):
            self.assertNotIn("'20'", m.group(0))
        self.assertNotIn("anomaly_amp_threshold_pct || '20'", js)

    # ---- Hedge Mode (dualSidePosition=True) support -------------------------------------------
    def test_hedge_mode_open_sl_close_and_reconcile(self):
        from executor import Executor

        ex = MagicMock()
        ex.markets = {"BTCUSDT": {}}
        ex.amount_to_precision.side_effect = lambda sym, qty: f"{qty:.3f}"
        ex.price_to_precision.side_effect = lambda sym, px: f"{px:.2f}"
        ex.fetch_position_mode.return_value = {"hedged": True, "info": {"dualSidePosition": True}}
        ex.create_market_sell_order.return_value = {"id": "ord_s1", "filled": 0.1, "average": 53000.0}
        ex.create_market_buy_order.return_value = {"id": "ord_c1", "filled": 0.1, "average": 52500.0}
        ex.create_order.return_value = {"id": "sl_s1"}
        ex.fetch_my_trades.return_value = []
        # Both a manual LONG and the bot's SHORT exist simultaneously on the same symbol
        ex.fetch_positions.return_value = [
            {"symbol": "BTC/USDT:USDT", "side": "long", "contracts": 0.5, "entryPrice": 51000.0,
             "info": {"symbol": "BTCUSDT", "positionAmt": "0.5", "positionSide": "LONG"}},
            {"symbol": "BTC/USDT:USDT", "side": "short", "contracts": 0.1, "entryPrice": 53000.0,
             "info": {"symbol": "BTCUSDT", "positionAmt": "-0.1", "positionSide": "SHORT"}},
        ]
        ex.fetch_open_orders.return_value = [
            {"id": "long_sl", "side": "sell", "reduceOnly": False,
             "info": {"positionSide": "LONG", "side": "SELL", "reduceOnly": False}},
            {"id": "short_sl_extra", "side": "buy", "reduceOnly": False,
             "info": {"positionSide": "SHORT", "side": "BUY", "reduceOnly": False}},
        ]

        exe = Executor(exchange=ex, config={"trading_mode": "live"}, is_paper=False)
        trade = exe.open_trade("BTCUSDT", "short", 53000.0, 53500.0, 52000.0, 0.1, leverage=5, is_paper=False)

        # Entry params must carry positionSide=SHORT
        _, _, entry_params = ex.create_market_sell_order.call_args[0]
        self.assertEqual(entry_params.get("positionSide"), "SHORT")
        self.assertIn("newClientOrderId", entry_params)

        # SL params must carry positionSide=SHORT and MUST NOT include reduceOnly
        _, sl_type, sl_side, _, _, sl_params = ex.create_order.call_args[0]
        self.assertEqual(sl_type, "stop_market")
        self.assertEqual(sl_side, "buy")
        self.assertEqual(sl_params.get("positionSide"), "SHORT")
        self.assertNotIn("reduceOnly", sl_params)

        # get_position scoped by direction returns the SHORT (0.1), not the concurrent LONG (0.5)
        pos_s = exe.get_position("BTCUSDT", direction="short")
        self.assertEqual(pos_s["side"], "short")
        self.assertAlmostEqual(pos_s["size"], 0.1)

        # Close short: market buy uses positionSide=SHORT without reduceOnly; only SHORT SL orders are cancelled
        closed = exe.close_position(trade, 52500.0, "take_profit")
        self.assertEqual(closed["status"], "closed")
        _, close_qty, close_params = ex.create_market_buy_order.call_args[0]
        self.assertAlmostEqual(close_qty, 0.1)
        self.assertEqual(close_params, {"positionSide": "SHORT"})
        cancelled_ids = [c[0][0] for c in ex.cancel_order.call_args_list]
        self.assertIn("sl_s1", cancelled_ids)
        self.assertIn("short_sl_extra", cancelled_ids)
        self.assertNotIn("long_sl", cancelled_ids)

    def test_hedge_mode_auto_recovers_from_4061(self):
        from executor import Executor

        ex = MagicMock()
        ex.markets = {"BTCUSDT": {}}
        ex.amount_to_precision.side_effect = lambda sym, qty: f"{qty:.3f}"
        ex.price_to_precision.side_effect = lambda sym, px: f"{px:.2f}"
        # Starts as one-way, then switches to hedge mode on refresh after -4061
        ex.fetch_position_mode.side_effect = [
            {"hedged": False},
            {"hedged": True},
        ]
        ex.create_market_sell_order.side_effect = [
            Exception('binance {"code":-4061,"msg":"Order\'s position side does not match user\'s setting."}'),
            {"id": "ord_retry", "filled": 0.1, "average": 53000.0},
        ]
        ex.create_order.return_value = {"id": "sl_retry"}
        ex.fetch_my_trades.return_value = []

        exe = Executor(exchange=ex, config={"trading_mode": "live"}, is_paper=False)
        res = exe.open_short("BTCUSDT", 53000.0, 53500.0, 52000.0, 0.1, is_paper=False)
        self.assertEqual(res["exchange_order_id"], "ord_retry")
        self.assertTrue(exe._hedge_mode)
        self.assertEqual(ex.create_market_sell_order.call_count, 2)
        first_params = ex.create_market_sell_order.call_args_list[0][0][2]
        second_params = ex.create_market_sell_order.call_args_list[1][0][2]
        self.assertNotIn("positionSide", first_params)
        self.assertEqual(second_params.get("positionSide"), "SHORT")


    # ---- Follow-ups from 2026-12-03 v2 audit (H2/H3/H5/S1/S2/S3) -------------------------------
    @staticmethod
    def _mk_exchange():
        ex = MagicMock()
        ex.markets = {"BTCUSDT": {}}
        ex.amount_to_precision.side_effect = lambda sym, qty: f"{qty:.3f}"
        ex.price_to_precision.side_effect = lambda sym, px: f"{px:.2f}"
        ex.fetch_my_trades.return_value = []
        return ex

    def test_h5_one_way_mode_params_unchanged(self):
        from executor import Executor

        ex = self._mk_exchange()
        ex.fetch_position_mode.return_value = {"hedged": False}
        ex.create_market_sell_order.return_value = {"id": "o1", "filled": 0.1, "average": 53000.0}
        ex.create_market_buy_order.return_value = {"id": "o2", "filled": 0.1, "average": 52500.0}
        ex.create_order.return_value = {"id": "sl1"}
        ex.fetch_positions.return_value = [
            {"symbol": "BTC/USDT:USDT", "info": {"symbol": "BTCUSDT", "positionAmt": "-0.1"}, "entryPrice": 53000.0}
        ]
        exe = Executor(exchange=ex, config={}, is_paper=False)
        trade = exe.open_trade("BTCUSDT", "short", 53000.0, 53500.0, 52000.0, 0.1, leverage=5, is_paper=False)
        self.assertNotIn("positionSide", ex.create_market_sell_order.call_args[0][2])
        sl_params = ex.create_order.call_args[0][5]
        self.assertTrue(sl_params.get("reduceOnly"))
        self.assertNotIn("positionSide", sl_params)
        exe.close_position(trade, 52500.0, "take_profit")
        self.assertEqual(ex.create_market_buy_order.call_args[0][2], {"reduceOnly": True})

    def test_h2_retry_failure_raises_retry_error_not_original(self):
        from executor import Executor

        ex = self._mk_exchange()
        ex.fetch_position_mode.side_effect = [{"hedged": False}, {"hedged": True}]
        ex.create_market_sell_order.side_effect = [
            Exception('binance {"code":-4061,"msg":"position side mismatch"}'),
            Exception('binance {"code":-2019,"msg":"Margin is insufficient."}'),
        ]
        exe = Executor(exchange=ex, config={}, is_paper=False)
        with self.assertRaises(Exception) as cm:
            exe.open_short("BTCUSDT", 53000.0, 53500.0, 52000.0, 0.1, is_paper=False)
        self.assertIn("-2019", str(cm.exception))

    def test_h3_close_and_sl_self_heal_on_mode_error_and_detect_failure_cached(self):
        from executor import Executor

        # Detection fails once (defaults to one-way), close gets -1106, refresh finds hedge -> retried OK
        ex = self._mk_exchange()
        ex.fetch_position_mode.side_effect = [Exception("timeout"), {"hedged": True}]
        ex.create_market_buy_order.side_effect = [
            Exception('binance {"code":-1106,"msg":"Parameter reduceonly sent when not required."}'),
            {"id": "c1", "filled": 0.1, "average": 52500.0},
        ]
        ex.create_order.side_effect = [
            Exception('binance {"code":-4061,"msg":"mismatch"}'),
            {"id": "sl_ok"},
        ]
        exe = Executor(exchange=ex, config={}, is_paper=False)
        # Negative cache: repeated calls within 30s do not re-hit the signed endpoint
        self.assertFalse(exe._is_hedge_mode())
        self.assertFalse(exe._is_hedge_mode())
        self.assertEqual(ex.fetch_position_mode.call_count, 1)

        out = exe._submit_close_order("BTCUSDT", "short", 0.1)
        self.assertEqual(out["id"], "c1")
        self.assertEqual(ex.create_market_buy_order.call_args_list[0][0][2], {"reduceOnly": True})
        self.assertEqual(ex.create_market_buy_order.call_args_list[1][0][2], {"positionSide": "SHORT"})

        # SL placement: first attempt -4061 (stale mode) -> mode already refreshed to hedge; subsequent works
        ex.create_order.side_effect = [Exception('binance {"code":-4061,"msg":"mismatch"}'), {"id": "sl_ok"}]
        exe._hedge_mode = False
        ex.fetch_position_mode.side_effect = [{"hedged": True}]
        res = exe._place_sl_order("BTCUSDT", "short", 0.1, 53500.0)
        self.assertEqual(res["id"], "sl_ok")
        self.assertEqual(ex.create_order.call_args_list[-1][0][5].get("positionSide"), "SHORT")
        self.assertNotIn("reduceOnly", ex.create_order.call_args_list[-1][0][5])

    def test_s1_ws_broadcast_threadsafe_from_worker_thread(self):
        import threading
        import main as main_mod

        received = []

        class _FakeWS:
            async def send_text(self, text):
                received.append(text)

        mgr = main_mod.ConnectionManager()
        fake = _FakeWS()
        mgr.active_connections.append(fake)

        async def _run():
            mgr.loop = asyncio.get_running_loop()
            errs = []

            def _worker():
                try:
                    mgr.broadcast_threadsafe({"type": "log", "message": "hi", "mode": "live"})
                except Exception as exc:  # pragma: no cover
                    errs.append(exc)

            t = threading.Thread(target=_worker)
            t.start()
            t.join()
            await asyncio.sleep(0.1)
            return errs

        errs = asyncio.run(_run())
        self.assertEqual(errs, [])
        self.assertEqual(len(received), 1)

    def test_s2_pushplus_retries_network_errors_but_not_business_errors(self):
        import httpx
        import notifier as notifier_mod
        from notifier import TelegramNotifier

        calls = {"n": 0}

        class _FlakyClient:
            def __init__(self, *a, **k):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def post(self, url, json=None):
                calls["n"] += 1
                if calls["n"] < 3:
                    raise httpx.ConnectTimeout("handshake timed out")
                r = MagicMock()
                r.content = b"{}"
                r.json.return_value = {"code": 200, "msg": "ok"}
                r.raise_for_status.return_value = None
                return r

        n = TelegramNotifier(pushplus_token="tok")
        with patch("notifier.httpx.Client", _FlakyClient), patch.object(notifier_mod, "PUSHPLUS_RETRY_BACKOFF_SEC", 0.0):
            self.assertTrue(n._send_pushplus_sync("t", "c"))
        self.assertEqual(calls["n"], 3)
        self.assertEqual(n.wechat_fail_streak, 0)

        # Business error (code != 200) is NOT retried and increments the failure streak
        calls["n"] = 0

        class _BizErrClient(_FlakyClient):
            def post(self, url, json=None):
                calls["n"] += 1
                r = MagicMock()
                r.content = b"{}"
                r.json.return_value = {"code": 903, "msg": "token invalid"}
                r.raise_for_status.return_value = None
                return r

        with patch("notifier.httpx.Client", _BizErrClient):
            self.assertFalse(n._send_pushplus_sync("t", "c"))
        self.assertEqual(calls["n"], 1)
        self.assertEqual(n.wechat_fail_streak, 1)

        # Persistent network failure exhausts attempts
        calls["n"] = 0

        class _DownClient(_FlakyClient):
            def post(self, url, json=None):
                calls["n"] += 1
                raise httpx.ConnectTimeout("down")

        with patch("notifier.httpx.Client", _DownClient), patch.object(notifier_mod, "PUSHPLUS_RETRY_BACKOFF_SEC", 0.0):
            self.assertFalse(n._send_pushplus_sync("t", "c"))
        self.assertEqual(calls["n"], notifier_mod.PUSHPLUS_MAX_ATTEMPTS)
        self.assertEqual(n.wechat_fail_streak, 2)

    def test_s3_datafeed_retry_with_jitter_and_stale_ticker_fallback(self):
        import data_feed as df_mod

        feed = df_mod.DataFeed(use_futures=True, allow_spot_fallback=False)
        ex = MagicMock()
        ex.fetch_ticker.side_effect = [Exception("timeout"), {"last": 53210.5}]
        feed._exchange = ex
        feed._ws_streamer = None
        with patch.object(df_mod.time, "sleep") as slp:
            px = feed.get_ticker("BTCUSDT")
        self.assertEqual(px, 53210.5)
        self.assertEqual(ex.fetch_ticker.call_count, 2)
        slp.assert_called_once()
        self.assertGreaterEqual(slp.call_args[0][0], 0.4)

        # Geo-block errors are never retried
        ex2 = MagicMock()
        ex2.fetch_ohlcv.side_effect = Exception("HTTP 451 restricted location")
        feed2 = df_mod.DataFeed(use_futures=True, allow_spot_fallback=False)
        feed2._exchange = ex2
        with patch.object(df_mod.time, "sleep") as slp2, patch.object(feed2, "_fetch_fallback_ohlcv", return_value=None):
            self.assertIsNone(feed2.get_ohlcv("BTCUSDT", "1m", 10))
        self.assertEqual(ex2.fetch_ohlcv.call_count, 1)
        slp2.assert_not_called()

        # All sources fail but a <=15s-old cached price exists -> reuse it instead of skipping the bar
        feed3 = df_mod.DataFeed(use_futures=True, allow_spot_fallback=False)
        feed3._exchange = None
        feed3._ws_streamer = None
        feed3._ticker_ttl = 0.0
        feed3._ticker_cache["BTCUSDT"] = (time.monotonic() - 5.0, 53000.0)
        with patch.object(feed3, "_fetch_fallback_ticker", return_value=None):
            self.assertEqual(feed3.get_ticker("BTCUSDT"), 53000.0)
        feed3._ticker_cache["BTCUSDT"] = (time.monotonic() - 60.0, 53000.0)
        with patch.object(feed3, "_fetch_fallback_ticker", return_value=None):
            self.assertIsNone(feed3.get_ticker("BTCUSDT"))

    def test_plan_a_htf_ma200_macro_overextension_cap(self):
        # Moderate deviation (~5% below HTF MA200) still allowed for Plan A
        ok_dir = MAStrategy.check_htf_mode_scalars(
            ltf_close=56500.0, htf_close=56500.0,
            htf_ma7=56800.0, htf_ma25=57500.0, htf_ma25_prev2=57800.0,
            htf_ma60=58500.0, htf_ma60_prev2=58700.0,
            htf_ma200=59500.0, htf_atr14=400.0, strategy_mode="balanced",
        )
        self.assertEqual(ok_dir, "short")

        # Extreme crash bottom (>10% below HTF MA200, e.g. 51,668 vs MA200 59,222 = 12.76%) blocked
        blocked_dir = MAStrategy.check_htf_mode_scalars(
            ltf_close=51668.4, htf_close=51834.9,
            htf_ma7=52479.5, htf_ma25=54681.7, htf_ma25_prev2=55200.0,
            htf_ma60=57168.7, htf_ma60_prev2=57500.0,
            htf_ma200=59222.3, htf_atr14=974.4, strategy_mode="balanced",
        )
        self.assertIsNone(blocked_dir)

        # Fast momentum override is also blocked when >10% beyond HTF MA200 in Plan A
        fast_blocked = MAStrategy.check_fast_momentum_scalars(
            o=51600.0, c=51400.0,
            ma7_seq=(51800.0, 51700.0, 51550.0), ma25_seq=(51950.0, 51900.0, 51850.0),
            ma60=52100.0, atr14=150.0, htf_ma60=57000.0,
            recent_opens=(51900.0, 51800.0, 51700.0, 51600.0),
            recent_closes=(51800.0, 51700.0, 51600.0, 51400.0),
            close_prev5=52100.0, vol_recent5_avg=500.0, vol_ma20=100.0,
            strategy_mode="balanced", htf_ma200=59000.0,
        )
        self.assertIsNone(fast_blocked)

    # ---- R1-R5 fixes -------------------------------------------------
    def test_r1_live_open_close_push_wechat_via_nowait_and_paper_does_not(self):
        import notifier as nt

        t, c = nt.build_wechat_open("BTCUSDT", "long", 100.0, "99.0000", "101.0000", "1m", 2)
        self.assertIn("BTC-U", t)
        self.assertNotIn("USDT", c)
        t2, c2 = nt.build_wechat_close("BTCUSDT", "short", 100.0, 99.0, 12.5, 1.2, "stop_loss")
        self.assertIn("+12.50", t2)

        async def run():
            n = nt.TelegramNotifier(token="", chat_id="", pushplus_token="tok")
            with patch.object(n, "_send_pushplus_sync", return_value=True) as pp:
                n.send_nowait("m", parse_mode=None, wechat_title=t, wechat_content=c)
                n.send_nowait("m", parse_mode=None)  # paper: no wechat payload -> nothing sent
                await asyncio.gather(*list(nt._BACKGROUND_TASKS))
                self.assertEqual(pp.call_count, 1)
        asyncio.run(run())

    def test_r2_pushplus_uses_dedicated_pool_and_total_budget(self):
        import notifier as nt
        import httpx

        self.assertTrue(nt._NOTIFY_EXECUTOR._thread_name_prefix.startswith("notify"))
        n = nt.TelegramNotifier(pushplus_token="tok")
        # ReadTimeout must not be retried (R7) 
        with patch.object(nt.httpx, "Client") as cli, patch.object(nt.time, "sleep") as slp:
            cli.return_value.__enter__.return_value.post.side_effect = httpx.ReadTimeout("slow")
            self.assertFalse(n._send_pushplus_sync("t", "c"))
            self.assertEqual(cli.return_value.__enter__.return_value.post.call_count, 1)
            slp.assert_not_called()
        # Connect errors retried but bounded by the total budget
        with patch.object(nt.httpx, "Client") as cli, patch.object(nt.time, "sleep") as slp, \
                patch.object(nt, "PUSHPLUS_TOTAL_BUDGET_SEC", 0.0):
            cli.return_value.__enter__.return_value.post.side_effect = httpx.ConnectTimeout("hs")
            self.assertFalse(n._send_pushplus_sync("t", "c"))
            self.assertEqual(cli.return_value.__enter__.return_value.post.call_count, 1)

    def test_r3_rate_limit_not_retried_and_sleep_outside_lock(self):
        import data_feed as df_mod

        feed = df_mod.DataFeed(use_futures=True, allow_spot_fallback=False)
        ex = MagicMock()
        ex.fetch_ohlcv.side_effect = Exception("binance 429 Too Many Requests")
        feed._exchange = ex
        with patch.object(df_mod.time, "sleep") as slp, patch.object(feed, "_fetch_fallback_ohlcv") as fb:
            self.assertIsNone(feed.get_ohlcv("BTCUSDT", "1m", 10))
        self.assertEqual(ex.fetch_ohlcv.call_count, 1)
        slp.assert_not_called()
        fb.assert_not_called()
        self.assertTrue(feed._rate_limited())
        # while backing off, no further REST calls are made
        self.assertIsNone(feed.get_ohlcv("ETHUSDT", "1m", 10))
        self.assertEqual(ex.fetch_ohlcv.call_count, 1)

        # the retry sleep must not hold the feed lock
        feed2 = df_mod.DataFeed(use_futures=True, allow_spot_fallback=False)
        ex2 = MagicMock()
        ex2.fetch_ticker.side_effect = [Exception("timeout"), {"last": 10.0}]
        feed2._exchange = ex2
        held = []
        def fake_sleep(_):
            held.append(feed2._call_lock.locked())
        with patch.object(df_mod.time, "sleep", side_effect=fake_sleep):
            self.assertEqual(feed2.get_ticker("BTCUSDT"), 10.0)
        self.assertEqual(held, [False])

    def test_r5_paper_env_cannot_write_live_only_settings(self):
        from routers import settings as st

        captured = {}
        def fake_update(db, updates):
            captured.update(updates)
            return dict(updates)
        req = MagicMock()
        req.app.state.config = None
        with patch.object(st, "update_settings", side_effect=fake_update), \
                patch.object(st, "_hot_reload_bot_settings"), \
                patch.object(st, "get_all_settings", return_value={}):
            st.write_settings(
                {"pushplus_token": "evil", "anomaly_alert_enabled": "0", "trading_mode": "live",
                 "binance_key": "k", "http_proxy": "http://127.0.0.1:7890", "strategy_mode": "classic"},
                req, env="paper", db=MagicMock(),
            )
        self.assertEqual(captured, {"http_proxy": "http://127.0.0.1:7890", "paper:strategy_mode": "classic"})

    def test_r4_plan_a_cap_widens_for_volatile_coins_but_floor_is_10pct(self):
        from strategy import plan_a_macro_bias_exceeded as ex
        import math
        # 12% away: blocked with calm ATR (1.6%) or no ATR info
        self.assertTrue(ex(88.0, 100.0, 1.6))
        self.assertTrue(ex(88.0, 100.0, math.nan))
        # volatile altcoin (ATR 3% -> cap 18%): same 12% deviation allowed
        self.assertFalse(ex(88.0, 100.0, 3.0))
        # 18%+ still blocked; NaN MA200 never blocks
        self.assertTrue(ex(80.0, 100.0, 3.0))
        self.assertFalse(ex(80.0, math.nan, 3.0))
        # boundary: exactly 10% is allowed
        self.assertFalse(ex(90.0, 100.0, 0.5))
        # fast-momentum honours htf_atr14 too
        kw = dict(o=51600.0, c=51400.0, ma7_seq=(51800.0, 51700.0, 51550.0), ma25_seq=(51950.0, 51900.0, 51850.0),
                  ma60=52100.0, atr14=150.0, htf_ma60=57000.0,
                  recent_opens=(51900.0, 51800.0, 51700.0, 51600.0),
                  recent_closes=(51800.0, 51700.0, 51600.0, 51400.0),
                  close_prev5=52100.0, vol_recent5_avg=500.0, vol_ma20=100.0, htf_ma200=59000.0)
        self.assertIsNone(MAStrategy.check_fast_momentum_scalars(strategy_mode="balanced", **kw))
        self.assertEqual(MAStrategy.check_fast_momentum_scalars(strategy_mode="balanced", htf_atr14=1500.0, **kw), "short")
        # breakout mode (Plan B) is unaffected by the Plan A cap
        self.assertEqual(MAStrategy.check_fast_momentum_scalars(strategy_mode="breakout", **kw), "short")

    def test_plan_a_ma25_filter_off_by_default_and_blocks_when_enabled(self):
        import strategy as stg
        kw = dict(ltf_close=51668.4, htf_close=51834.9, htf_ma7=52479.5, htf_ma25=54681.7,
                  htf_ma25_prev2=55200.0, htf_ma60=57168.7, htf_ma60_prev2=57500.0,
                  htf_ma200=57400.0, htf_atr14=974.4, strategy_mode="balanced")
        self.assertEqual(stg.PLAN_A_MAX_HTF_MA25_ATR_MULT, 0.0)
        self.assertEqual(MAStrategy.check_htf_mode_scalars(**kw), "short")
        with patch.object(stg, "PLAN_A_MAX_HTF_MA25_ATR_MULT", 2.2):
            self.assertIsNone(MAStrategy.check_htf_mode_scalars(**kw))  # ~3.1 ATR below MA25
            self.assertEqual(MAStrategy.check_htf_mode_scalars(**{**kw, "strategy_mode": "classic"}), "short")

    def test_strategy_guide_modal_and_triggers_present(self):
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        html = open(os.path.join(root, "frontend", "index.html"), encoding="utf-8").read()
        guide_js = open(os.path.join(root, "frontend", "js", "strategy-guide.js"), encoding="utf-8").read()
        self.assertIn('id="strategyDetailModal"', html)
        self.assertIn('js/strategy-guide.js', html)
        for mode in ("balanced", "breakout", "ribbon", "classic"):
            self.assertIn(f'data-strategy-detail="{mode}"', html)
            self.assertIn(f"key: '{mode}'", guide_js)
        self.assertIn("<svg", guide_js)

    def test_plan_a_auto_surge_continuation_and_v_reversal_regime(self):
        # 1. Surge continuation: 13% below MA200, strong spread (>=1.2*ATR) & hugging MA25 (<=1.8*ATR) -> allowed
        surge_ok = MAStrategy.check_htf_mode_scalars(
            ltf_close=51500.0, htf_close=51500.0,
            htf_ma7=51800.0, htf_ma25=52100.0, htf_ma25_prev2=52500.0,
            htf_ma60=53200.0, htf_ma60_prev2=53500.0,
            htf_ma99=55000.0, htf_ma200=59200.0, htf_atr14=700.0, strategy_mode="balanced",
        )
        self.assertEqual(surge_ok, "short")

        # 2. Climax chase far from MA25 (>1.8*ATR) at 13% below MA200 -> still blocked
        climax_blocked = MAStrategy.check_htf_mode_scalars(
            ltf_close=50200.0, htf_close=50200.0,
            htf_ma7=51800.0, htf_ma25=52100.0, htf_ma25_prev2=52500.0,
            htf_ma60=53200.0, htf_ma60_prev2=53500.0,
            htf_ma99=55000.0, htf_ma200=59200.0, htf_atr14=700.0, strategy_mode="balanced",
        )
        self.assertIsNone(climax_blocked)

        # 3. Decisive V-reversal: price, MA7, MA25 all crossed above MA99 with strong spread & MA60 slope,
        # even while lagging MA200 is still overhead -> allowed
        v_rev_long = MAStrategy.check_htf_mode_scalars(
            ltf_close=46500.0, htf_close=46500.0,
            htf_ma7=46200.0, htf_ma25=45800.0, htf_ma25_prev2=45400.0,
            htf_ma60=45200.0, htf_ma60_prev2=44950.0,
            htf_ma99=45500.0, htf_ma200=48200.0, htf_atr14=500.0, strategy_mode="balanced",
        )
        self.assertEqual(v_rev_long, "long")

        # 4. Weak chop above MA99 (MA60 slope < 0.25*ATR) -> NOT treated as V-reversal
        chop_blocked = MAStrategy.check_htf_mode_scalars(
            ltf_close=46500.0, htf_close=46500.0,
            htf_ma7=46200.0, htf_ma25=45800.0, htf_ma25_prev2=45700.0,
            htf_ma60=45200.0, htf_ma60_prev2=45150.0,
            htf_ma99=45500.0, htf_ma200=48200.0, htf_atr14=500.0, strategy_mode="balanced",
        )
        self.assertIsNone(chop_blocked)

    def test_ai_advisor_sensenova_parsing_fallback_failopen_and_security(self):
        from unittest.mock import AsyncMock
        import ai_advisor as ai_mod
        from routers import settings as st_router
        from market_anomaly import MarketAnomalyMonitor

        # 1. Default provider is SenseNova & JSON extraction handles markdown fences
        adv = ai_mod.AIAdvisor(enabled=True, mode="veto_open", api_key="sk-test-secret")
        self.assertIn("sensenova", adv.api_base)
        parsed = ai_mod._parse_json_verdict('```json\n{"decision":"reject","confidence":0.85,"reason":"顶部假突破"}\n```')
        self.assertEqual(parsed["decision"], "reject")

        # 2. HTTP 400 response_format fallback & Fail-Open on timeout
        class _FakeResp:
            def __init__(self, code, data):
                self.status_code = code
                self._data = data
            def raise_for_status(self):
                if self.status_code >= 400:
                    raise RuntimeError(f"HTTP {self.status_code}")
            def json(self):
                return self._data

        calls = []
        class _FakeAsyncClient:
            def __init__(self, **kw): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *a): return False
            async def post(self, url, headers=None, json=None):
                calls.append(dict(json))
                if "response_format" in json:
                    return _FakeResp(400, {"error": "unsupported response_format"})
                return _FakeResp(200, {"choices": [{"message": {"content": '{"decision":"reject","confidence":0.88,"reason":"量价背离"}'}}]})

        with patch.object(ai_mod.httpx, "AsyncClient", _FakeAsyncClient):
            verdict = asyncio.run(adv.review_entry({"symbol": "BTCUSDT", "direction": "long"}))
        self.assertEqual(len(calls), 2)
        self.assertNotIn("response_format", calls[1])
        self.assertEqual(verdict["decision"], "reject")
        self.assertTrue(adv.should_block_entry(verdict))

        # Shadow mode NEVER blocks
        adv_shadow = ai_mod.AIAdvisor(enabled=True, mode="shadow", api_key="sk-test")
        self.assertFalse(adv_shadow.should_block_entry(verdict))

        # 3. Circuit breaker & Fail-Open on errors
        adv_err = ai_mod.AIAdvisor(enabled=True, mode="veto_open", api_key="sk-secret-xyz")
        with patch.object(adv_err, "_call_llm_async", new_callable=AsyncMock, return_value=(None, 5000, "timeout")):
            v_err = asyncio.run(adv_err.review_entry({"symbol": "BTCUSDT"}))
        self.assertEqual(v_err["decision"], "approve")
        self.assertTrue(v_err["skipped"])
        self.assertFalse(adv_err.should_block_entry(v_err))

        # 4. ai_api_key is masked and blocked from paper env writes
        self.assertIn("ai_api_key", st_router.SECRET_KEYS)
        masked = st_router._mask_settings_response({"ai_api_key": "sk-1234567890"})
        self.assertTrue(masked["ai_api_key"].startswith("****"))
        captured = {}
        req = MagicMock()
        req.app.state.config = None
        with patch.object(st_router, "update_settings", side_effect=lambda db, u: (captured.update(u), u)[1]), \
                patch.object(st_router, "_hot_reload_bot_settings"), \
                patch.object(st_router, "get_all_settings", return_value={}):
            st_router.write_settings({"ai_api_key": "evil", "ai_enabled": "1"}, req, env="paper", db=MagicMock())
        self.assertEqual(captured, {})

        # 5. MarketAnomalyMonitor.get_ai_market_context aggregates funding, basis, OI and 15m anomalies
        mon = MarketAnomalyMonitor(config=MagicMock(get=lambda *a, **k: ""))
        mon.recent_alerts.append({"symbol": "ETHUSDT", "direction": "up", "ts": time.time()})
        mon.recent_alerts.append({"symbol": "SOLUSDT", "direction": "down", "ts": time.time()})
        with patch.object(mon, "_fetch_symbol_microstructure", new_callable=AsyncMock, return_value={
            "funding_rate": 0.0001, "spot_price": 50000.0, "oi_usdt": 123456789.0
        }):
            ctx = asyncio.run(mon.get_ai_market_context("BTCUSDT", 50050.0))
        self.assertEqual(ctx["funding_pct"], 0.01)
        self.assertEqual(ctx["basis_pct"], 0.1)
        self.assertEqual(ctx["anomaly_count_15m"], 2)
        self.assertEqual(ctx["anomaly_up_15m"], 1)
        self.assertEqual(ctx["anomaly_down_15m"], 1)

    def test_ai_veto_blocks_open_and_sends_tg_only_no_wechat(self):
        from unittest.mock import AsyncMock
        import ai_advisor as ai_mod
        from trader import TradingBot

        df_ltf = pd.DataFrame({
            "timestamp": pd.date_range("2026-12-07", periods=30, freq="1min", tz="UTC"),
            "open": [50000.0] * 30, "high": [50100.0] * 30, "low": [49900.0] * 30,
            "close": [50050.0] * 30, "volume": [100.0] * 30,
            "ma7": [50020.0] * 30, "ma25": [50000.0] * 30, "ma60": [49900.0] * 30, "atr14": [50.0] * 30,
        })
        adv = ai_mod.AIAdvisor(enabled=True, mode="veto_open", api_key="sk-test", min_confidence=0.70)
        adv.review_entry = AsyncMock(return_value={
            "decision": "reject", "confidence": 0.85, "reason": "上方强阻力假突破", "latency_ms": 320, "skipped": False
        })
        ex = MagicMock()
        notifier = MagicMock()
        feed = MagicMock()
        feed.get_ticker.return_value = 50050.0
        feed.get_account_funds.return_value = {"equity": 1000.0, "free": 1000.0}
        mon = MagicMock()
        mon.get_ai_market_context = AsyncMock(return_value={"funding_pct": 0.01, "basis_pct": 0.05, "anomaly_count_15m": 1})

        bot = TradingBot(
            db_session_factory=lambda: MagicMock(),
            data_feed=feed,
            executor=ex,
            notifier=notifier,
            is_paper=False,
            ai_advisor=adv,
            anomaly_monitor=mon,
        )
        bot._is_daily_loss_exceeded = lambda *a, **k: False
        sym_cfg = MagicMock(symbol="BTCUSDT", timeframe="1m", htf_timeframe="15m", leverage=5, risk_per_trade=0.01,
                            rr_ratio=1.5, trailing_activate_r=0.88, breakeven_buffer=0.003, trailing_ma="ma25")

        asyncio.run(bot._handle_signal("BTCUSDT", {"direction": "long", "confirm": 2}, df_ltf, sym_cfg))
        ex.open_trade.assert_not_called()
        notifier.send_nowait.assert_called_once()
        # MUST NOT pass wechat_title or wechat_content (TG only!)
        _, kw = notifier.send_nowait.call_args
        self.assertNotIn("wechat_title", kw)
        self.assertNotIn("wechat_content", kw)

    def test_live_close_fills_exact_price_and_roundtrip_fee(self):
        """Live Algo SL / close reconciliation must pull actual fill price, realizedPnl & round-trip fees."""
        from datetime import datetime, timezone
        from executor import Executor
        from trader import TradingBot

        open_dt = datetime(2026, 12, 17, 22, 0, 0, tzinfo=timezone.utc)
        open_ms = int(open_dt.timestamp() * 1000)

        ex = MagicMock()
        ex.markets = {"BTCUSDT": {}}
        # 1. _resolve_order_fee prefers info.actualOrderId over algoId
        ex.fetch_my_trades.side_effect = lambda sym, since=None, limit=20, params=None: (
            [{"order": "999001", "fee": {"cost": 0.0812, "currency": "USDT"}}]
            if (params or {}).get("orderId") == "999001"
            else [
                # Opening fill (entry fee = 0.0810)
                {
                    "timestamp": open_ms + 500,
                    "side": "sell",
                    "price": 47600.0,
                    "amount": 0.004,
                    "fee": {"cost": 0.0810, "currency": "USDT"},
                    "info": {"realizedPnl": "0"},
                },
                # Partial close fill 1
                {
                    "timestamp": open_ms + 60_000,
                    "side": "buy",
                    "price": 47820.0,
                    "amount": 0.001,
                    "fee": {"cost": 0.0205, "currency": "USDT"},
                    "info": {"realizedPnl": "-0.2200"},
                },
                # Partial close fill 2
                {
                    "timestamp": open_ms + 60_010,
                    "side": "buy",
                    "price": 47860.0,
                    "amount": 0.003,
                    "fee": {"cost": 0.0615, "currency": "USDT"},
                    "info": {"realizedPnl": "-0.7800"},
                },
            ]
        )

        executor = Executor(config=MagicMock(), is_paper=False, exchange=ex)
        fee_from_actual = executor._resolve_order_fee(
            "BTCUSDT", {"id": "algo_123", "info": {"actualOrderId": "999001"}}
        )
        self.assertAlmostEqual(fee_from_actual, 0.0812, places=6)

        # 2. fetch_position_close_fills computes weighted exit_price, summed realized_pnl, exit_fee & entry_fee
        summary = executor.fetch_position_close_fills("BTCUSDT", "short", open_ms, expected_qty=0.004)
        self.assertIsNotNone(summary)
        self.assertAlmostEqual(summary["exit_price"], 47850.0, places=4)
        self.assertAlmostEqual(summary["realized_pnl"], -1.0, places=4)
        self.assertAlmostEqual(summary["exit_fee"], 0.0820, places=6)
        self.assertAlmostEqual(summary["entry_fee"], 0.0810, places=6)

        # 3. close_position(already_closed_on_exchange) uses fill_summary for exact exit_price, fee & pnl
        ex.fetch_positions.return_value = []
        ex.fetch_order.return_value = {"id": "algo_123", "status": "triggered", "average": None, "price": 47822.0}
        ex.cancel_order.return_value = {}
        ex.fetch_open_orders.return_value = []
        closed = executor.close_position(
            {
                "symbol": "BTCUSDT",
                "direction": "short",
                "entry_price": 47600.0,
                "quantity": 0.004,
                "is_paper": False,
                "sl_order_id": "algo_123",
                "entry_fee": 0.0,  # missed at entry, should be recovered
                "open_time": open_dt,
            },
            exit_price=47822.0,
            reason="stop_loss",
        )
        self.assertAlmostEqual(closed["exit_price"], 47850.0, places=4)
        self.assertAlmostEqual(closed["fee"], 0.1630, places=6)
        self.assertAlmostEqual(closed["pnl"], -1.1630, places=4)
        self.assertAlmostEqual(closed["realized_pnl"], -1.0, places=4)

        # 4. TradingBot._reconcile_live_position persists exact exit_price, round-trip fee, and pnl to DB
        db = db_mod.SessionLocal()
        try:
            row = db_mod.Trade(
                symbol="BTCUSDT",
                direction="short",
                entry_price=47600.0,
                stop_loss=47822.0,
                take_profit=47000.0,
                quantity=0.004,
                status="open",
                is_paper=False,
                timeframe="1m",
                sl_order_id="algo_123",
                fee=0.0,
                open_time=open_dt,
            )
            db.add(row)
            db.commit()
            tid = row.id
        finally:
            db.close()

        feed = MagicMock()
        feed.get_ticker.return_value = 47830.0
        bot = TradingBot(
            db_session_factory=db_mod.SessionLocal,
            data_feed=feed,
            executor=executor,
            notifier=None,
            is_paper=False,
        )
        bot.positions["BTCUSDT"] = {
            "id": tid,
            "symbol": "BTCUSDT",
            "direction": "short",
            "entry_price": 47600.0,
            "stop_loss": 47822.0,
            "quantity": 0.004,
            "is_paper": False,
            "sl_order_id": "algo_123",
            "entry_fee": 0.0,
            "open_time": open_dt,
            "trailing_active": False,
        }
        try:
            asyncio.run(bot._reconcile_live_position("BTCUSDT", bot.positions["BTCUSDT"], 47830.0))

            db = db_mod.SessionLocal()
            try:
                saved = db.query(db_mod.Trade).filter_by(id=tid).first()
                self.assertEqual(saved.status, "closed")
                self.assertAlmostEqual(saved.exit_price, 47850.0, places=4)
                self.assertAlmostEqual(saved.fee, 0.1630, places=6)
                self.assertAlmostEqual(saved.pnl, -1.1630, places=4)
            finally:
                db.close()
        finally:
            db = db_mod.SessionLocal()
            try:
                db.query(db_mod.Trade).filter_by(id=tid).delete()
                db.commit()
            finally:
                db.close()

    def test_n1_zero_realized_pnl_falls_back_to_price_diff(self):
        """N1: When all matched close fills report realizedPnl=0, return realized_pnl=None so callers fall back to price diff."""
        from datetime import datetime, timezone
        from executor import Executor
        from trader import TradingBot

        open_dt = datetime.now(timezone.utc)
        open_ms = int(open_dt.timestamp() * 1000) - 60_000

        ex = MagicMock()
        ex.markets = {"BTCUSDT": {}}
        ex.fetch_positions.return_value = []
        ex.fetch_order.return_value = {"id": "algo_n1", "status": "triggered", "average": None, "price": 50000.0}
        ex.cancel_order.return_value = {}
        ex.fetch_open_orders.return_value = []
        ex.fetch_my_trades.return_value = [
            {
                "id": "1001",
                "timestamp": open_ms + 200,
                "side": "buy",
                "price": 50000.0,
                "amount": 0.01,
                "fee": {"cost": 0.2, "currency": "USDT"},
                "info": {"id": "1001", "realizedPnl": "0"},
            },
            {
                "id": "1002",
                "timestamp": open_ms + 30_000,
                "side": "sell",
                "price": 51000.0,
                "amount": 0.01,
                "fee": {"cost": 0.25, "currency": "USDT"},
                # Missing/zero realizedPnl (e.g. non-closing fill or omitted field)
                "info": {"id": "1002", "realizedPnl": "0"},
            },
        ]

        executor = Executor(config=MagicMock(), is_paper=False, exchange=ex)
        summary = executor.fetch_position_close_fills("BTCUSDT", "long", open_ms, expected_qty=0.01)
        self.assertIsNotNone(summary)
        self.assertIsNone(summary["realized_pnl"])
        self.assertAlmostEqual(summary["exit_price"], 51000.0, places=4)
        self.assertAlmostEqual(summary["exit_fee"], 0.25, places=6)

        # Executor.close_position must fall back to (51000 - 50000) * 0.01 = +10.0 gross, minus 0.45 fee = +9.55
        closed = executor.close_position(
            {
                "symbol": "BTCUSDT",
                "direction": "long",
                "entry_price": 50000.0,
                "quantity": 0.01,
                "is_paper": False,
                "sl_order_id": "algo_n1",
                "entry_fee": 0.0,
                "open_time": open_ms,
            },
            exit_price=50000.0,
            reason="stop_loss",
        )
        self.assertNotIn("realized_pnl", closed)
        self.assertAlmostEqual(closed["pnl"], 9.55, places=4)

        # TradingBot._reconcile_live_position must also fall back to price-diff gross_pnl
        db = db_mod.SessionLocal()
        try:
            row = db_mod.Trade(
                symbol="BTCUSDT",
                direction="long",
                entry_price=50000.0,
                stop_loss=49500.0,
                take_profit=52000.0,
                quantity=0.01,
                status="open",
                is_paper=False,
                timeframe="1m",
                sl_order_id="algo_n1",
                fee=0.0,
                open_time=datetime.fromtimestamp(open_ms / 1000.0, tz=timezone.utc),
            )
            db.add(row)
            db.commit()
            tid = row.id
        finally:
            db.close()

        feed = MagicMock()
        feed.get_ticker.return_value = 51000.0
        bot = TradingBot(
            db_session_factory=db_mod.SessionLocal,
            data_feed=feed,
            executor=executor,
            notifier=None,
            is_paper=False,
        )
        bot.positions["BTCUSDT"] = {
            "id": tid,
            "symbol": "BTCUSDT",
            "direction": "long",
            "entry_price": 50000.0,
            "stop_loss": 49500.0,
            "quantity": 0.01,
            "is_paper": False,
            "sl_order_id": "algo_n1",
            "entry_fee": 0.0,
            "open_time": datetime.fromtimestamp(open_ms / 1000.0, tz=timezone.utc),
            "trailing_active": False,
        }
        try:
            asyncio.run(bot._reconcile_live_position("BTCUSDT", bot.positions["BTCUSDT"], 51000.0))
            db = db_mod.SessionLocal()
            try:
                saved = db.query(db_mod.Trade).filter_by(id=tid).first()
                self.assertEqual(saved.status, "closed")
                self.assertAlmostEqual(saved.exit_price, 51000.0, places=4)
                self.assertAlmostEqual(saved.fee, 0.45, places=6)
                self.assertAlmostEqual(saved.pnl, 9.55, places=4)
            finally:
                db.close()
        finally:
            db = db_mod.SessionLocal()
            try:
                db.query(db_mod.Trade).filter_by(id=tid).delete()
                db.commit()
            finally:
                db.close()

    def test_n2_fetch_position_close_fills_pagination_and_7day_window(self):
        """N2: fetch_position_close_fills paginates past full pages (fromId & tail fallback) and 7-day Binance windows."""
        from executor import Executor

        now_ms = int(time.time() * 1000)

        # 1. Full-page pagination via fromId (> page_limit trades, including same-ms boundary)
        open_ms = now_ms - 3_600_000
        trades = [
            {
                "id": "1000",
                "timestamp": open_ms + 100,
                "side": "buy",
                "price": 100.0,
                "amount": 1.0,
                "fee": {"cost": 0.05, "currency": "USDT"},
                "info": {"id": "1000", "realizedPnl": "0"},
            }
        ]
        # 549 intermediate unrelated trades + final closing trade at id=1550
        for i in range(1, 550):
            trades.append(
                {
                    "id": str(1000 + i),
                    "timestamp": open_ms + 50_000 + (i // 3) * 10,  # multiple trades share same ms
                    "side": "buy",
                    "price": 101.0,
                    "amount": 0.1,
                    "fee": {"cost": 0.01, "currency": "USDT"},
                    "info": {"id": str(1000 + i), "realizedPnl": "0"},
                }
            )
        trades.append(
            {
                "id": "1550",
                "timestamp": open_ms + 120_000,
                "side": "sell",
                "price": 105.0,
                "amount": 1.0,
                "fee": {"cost": 0.06, "currency": "USDT"},
                "info": {"id": "1550", "realizedPnl": "5.0"},
            }
        )

        calls = []

        def fake_fetch_my_trades(symbol, since=None, limit=500, params=None):
            calls.append((since, limit, params))
            p = params or {}
            if "fromId" in p:
                fid = int(p["fromId"])
                matched = [t for t in trades if int(t["id"]) >= fid]
                return matched[:limit]
            if since is not None:
                matched = [t for t in trades if t["timestamp"] >= since]
                return matched[:limit]
            return trades[-limit:]

        ex = MagicMock()
        ex.fetch_my_trades.side_effect = fake_fetch_my_trades
        executor = Executor(config=MagicMock(), is_paper=False, exchange=ex)

        summary = executor.fetch_position_close_fills("SOLUSDT", "long", open_ms, expected_qty=1.0)
        self.assertIsNotNone(summary)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1][2], {"fromId": 1500})
        self.assertAlmostEqual(summary["exit_price"], 105.0, places=4)
        self.assertAlmostEqual(summary["realized_pnl"], 5.0, places=4)
        self.assertAlmostEqual(summary["exit_fee"], 0.06, places=6)
        self.assertAlmostEqual(summary["entry_fee"], 0.05, places=6)

        # 2. Exhausted max_pages triggers tail fetch so latest closing fill is still recovered
        calls.clear()
        fetched = executor._fetch_my_trades_paginated("SOLUSDT", open_ms - 10_000, page_limit=10, max_pages=2)
        ids = {t["id"] for t in fetched}
        self.assertIn("1000", ids)
        self.assertIn("1550", ids)
        # 2 forward pages + 1 tail call (since=None)
        self.assertEqual(len(calls), 3)
        self.assertIsNone(calls[-1][0])

        # 3. Timestamp-cursor fallback when exchange fills omit numeric IDs
        no_id_trades = [
            {"timestamp": open_ms + i * 1000, "side": "buy", "price": 100.0, "amount": 0.1, "info": {"realizedPnl": "0"}}
            for i in range(1, 16)
        ]
        ex_no_id = MagicMock()
        ex_no_id.fetch_my_trades.side_effect = (
            lambda sym, since=None, limit=10, params=None: [t for t in no_id_trades if since is None or t["timestamp"] >= since][:limit]
        )
        fetched_no_id = Executor(config=MagicMock(), is_paper=False, exchange=ex_no_id)._fetch_my_trades_paginated(
            "SOLUSDT", open_ms, page_limit=10, max_pages=5
        )
        self.assertEqual(len(fetched_no_id), 15)

        # 4. Position held > 7 days (Binance startTime window cap): recovers entry on day 1 & close on day 10
        day_ms = 24 * 60 * 60 * 1000
        old_open_ms = now_ms - 10 * day_ms
        long_hold_trades = [
            {
                "id": "2001",
                "timestamp": old_open_ms + 500,
                "side": "buy",
                "price": 200.0,
                "amount": 2.0,
                "fee": {"cost": 0.16, "currency": "USDT"},
                "info": {"id": "2001", "realizedPnl": "0"},
            },
            {
                "id": "2002",
                "timestamp": now_ms - 5_000,
                "side": "sell",
                "price": 215.0,
                "amount": 2.0,
                "fee": {"cost": 0.17, "currency": "USDT"},
                "info": {"id": "2002", "realizedPnl": "30.0"},
            },
        ]

        def fake_binance_7day_fetch(symbol, since=None, limit=500, params=None):
            if since is not None:
                end = since + 7 * day_ms
                return [t for t in long_hold_trades if since <= t["timestamp"] <= end][:limit]
            return long_hold_trades[-limit:]

        ex7 = MagicMock()
        ex7.fetch_my_trades.side_effect = fake_binance_7day_fetch
        executor7 = Executor(config=MagicMock(), is_paper=False, exchange=ex7)
        summary7 = executor7.fetch_position_close_fills("ETHUSDT", "long", old_open_ms, expected_qty=2.0)
        self.assertIsNotNone(summary7)
        self.assertAlmostEqual(summary7["exit_price"], 215.0, places=4)
        self.assertAlmostEqual(summary7["realized_pnl"], 30.0, places=4)
        self.assertAlmostEqual(summary7["exit_fee"], 0.17, places=6)
        self.assertAlmostEqual(summary7["entry_fee"], 0.16, places=6)


class TestZSixthAuditAnomalyFixes(unittest.TestCase):
    """Tests for AnomalyAutoTrader lifecycle and 2026-12-30 audit fixes (N2-N8)."""

    def setUp(self):
        s = db_mod.SessionLocal()
        try:
            s.query(db_mod.AnomalyTrade).delete()
            s.query(db_mod.MarketAnomalyLog).delete()
            s.commit()
        finally:
            s.close()

    def _auth_headers(self, client: TestClient) -> dict:
        auth_mod._login_fails.clear()
        r_login = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
        if r_login.status_code != 200:
            r_init = client.post("/api/auth/login", json={"username": "admin", "password": "InitPass123"})
            tok = r_init.json()["token"]
            client.post(
                "/api/auth/change-password",
                headers={"Authorization": f"Bearer {tok}"},
                json={"old_password": "InitPass123", "new_password": "StrongPass99"},
            )
            r_login = client.post("/api/auth/login", json={"username": "admin", "password": "StrongPass99"})
        return {"Authorization": f"Bearer {r_login.json()['token']}"}

    def _make_cfg_manager(self, overrides: dict | None = None):
        from config import ConfigManager

        base = {
            "anomaly_auto_enabled": "1",
            "anomaly_auto_mode": "paper",
            "anomaly_auto_notional_usdt": "100",
            "anomaly_auto_leverage": "2",
            "anomaly_auto_sl_pct": "45",
            "anomaly_auto_tp_half_pct": "100",
            "anomaly_auto_max_concurrent": "2",
            "anomaly_auto_sl_cooldown_hours": "2",
            "anomaly_auto_vol_spike_ratio": "5",
            "anomaly_auto_max_pre_24h_amp_pct": "35",
            "anomaly_auto_trail_drawdown_pct": "25",
            "anomaly_auto_high_funding_pct": "0.15",
            "anomaly_auto_high_funding_streak": "3",
            "anomaly_auto_funding_profit_ratio_pct": "15",
            "telegram_token": "",
            "telegram_chat_id": "",
            "pushplus_token": "",
        }
        if overrides:
            base.update(overrides)
        cm = MagicMock(spec=ConfigManager)
        cm.get_all_cached.return_value = base
        return cm

    def test_n2_n7_settings_subaccount_guard_and_clear_endpoints_require_confirm_and_audit_log(self):
        with TestClient(main_mod.app) as client:
            headers = self._auth_headers(client)

            # Reset baseline keys first
            client.post(
                "/api/settings?env=live",
                headers=headers,
                json={
                    "binance_key": "mainAccountKey12345",
                    "anomaly_auto_enabled": "0",
                    "anomaly_auto_mode": "paper",
                    "anomaly_sub_binance_key": "",
                    "anomaly_sub_binance_secret": "",
                },
            )

            # N2-a: Enabling live/both mode without sub-account credentials must return 400
            for live_mode in ("live", "both"):
                r_no_key = client.post(
                    "/api/settings?env=live",
                    headers=headers,
                    json={"anomaly_auto_enabled": "1", "anomaly_auto_mode": live_mode},
                )
                self.assertEqual(r_no_key.status_code, 400)

            # N2-b: Using the main account API key as the sub-account API key must return 400
            r_same_key = client.post(
                "/api/settings?env=live",
                headers=headers,
                json={
                    "anomaly_sub_binance_key": "mainAccountKey12345",
                    "anomaly_sub_binance_secret": "subSecret987654321",
                },
            )
            self.assertEqual(r_same_key.status_code, 400)

            # N2-c: Configuring distinct sub-account credentials allows live & both modes
            r_ok = client.post(
                "/api/settings?env=live",
                headers=headers,
                json={
                    "anomaly_auto_enabled": "1",
                    "anomaly_auto_mode": "both",
                    "anomaly_sub_binance_key": "subKey1234567890",
                    "anomaly_sub_binance_secret": "subSecret987654321",
                },
            )
            self.assertEqual(r_ok.status_code, 200)
            self.assertEqual(r_ok.json()["anomaly_auto_mode"], "both")
            self.assertIn("*", r_ok.json()["anomaly_sub_binance_key"])
            self.assertIn("*", r_ok.json()["anomaly_sub_binance_secret"])

            # Restore anomaly_auto_enabled=0 after validation check
            client.post(
                "/api/settings?env=live",
                headers=headers,
                json={"anomaly_auto_enabled": "0", "anomaly_auto_mode": "paper"},
            )

            # Seed one anomaly history row & one closed anomaly trade
            db_mod.record_market_anomaly_log(
                {"symbol": "TESTUSDT", "price": 1.0, "win_low": 0.9, "win_high": 1.05, "amp_pct": 12.0, "net_change_pct": 10.0},
                suggestion={"action": "顺势轻仓偏多", "reason": "突破"},
            )
            s = db_mod.SessionLocal()
            try:
                s.add(
                    db_mod.AnomalyTrade(
                        symbol="TESTUSDT",
                        direction="long",
                        mode="paper",
                        status="closed",
                        notional_usdt=100.0,
                        leverage=10,
                        entry_price=1.0,
                        initial_qty=100.0,
                        remaining_qty=0.0,
                        stop_loss_price=0.5,
                        tp_half_price=2.0,
                        peak_price=1.1,
                        last_price=0.5,
                        exit_price=0.5,
                        close_reason="stop_loss",
                    )
                )
                s.commit()
            finally:
                s.close()

            # N7: Clear endpoints reject missing confirm=true
            self.assertEqual(
                client.post("/api/market-anomalies/history/clear", headers=headers).status_code,
                400,
            )
            self.assertEqual(
                client.post("/api/anomaly-trades/clear?mode=paper", headers=headers).status_code,
                400,
            )

            # With confirm=true, clear succeeds and writes OperationLog audit entries
            r_clr_hist = client.post(
                "/api/market-anomalies/history/clear?mode=paper&confirm=true", headers=headers
            )
            self.assertEqual(r_clr_hist.status_code, 200)
            self.assertEqual(r_clr_hist.json()["deleted"], 1)

            r_clr_tr = client.post(
                "/api/anomaly-trades/clear?mode=paper&confirm=true", headers=headers
            )
            self.assertEqual(r_clr_tr.status_code, 200)
            self.assertEqual(r_clr_tr.json()["deleted"], 1)

            s = db_mod.SessionLocal()
            try:
                log_types = {
                    row.log_type
                    for row in s.query(db_mod.OperationLog)
                    .order_by(db_mod.OperationLog.id.desc())
                    .limit(10)
                    .all()
                }
            finally:
                s.close()
            self.assertIn("clear_anomaly_history", log_types)
            self.assertIn("clear_anomaly_trades", log_types)

    def test_n3_precheck_before_klines_and_kline_cache(self):
        from anomaly_trader import AnomalyAutoTrader

        cm = self._make_cfg_manager({"anomaly_auto_max_concurrent": "2"})
        trader = AnomalyAutoTrader(cm)

        kline_calls = []

        async def fake_http_get(url, params=None, **kwargs):
            kline_calls.append((url, dict(params or {})))
            resp = MagicMock()
            resp.status_code = 200
            if (params or {}).get("interval") == "1h":
                # 24 1h bars: 23 quiet bars (low=100, high=110 -> 10% amp, qvol=1200 -> avg 5m = 100) + 1 breakout bar
                bars = [[0, "100", "110", "100", "105", "10", 0, "1200"] for _ in range(23)]
                bars.append([0, "105", "125", "105", "120", "100", 0, "9000"])
                resp.json.return_value = bars
            else:
                # 5m bar with qvol=800 -> vol_ratio = 8.0x (>= 5.0x)
                resp.json.return_value = [[0, "110", "125", "110", "120", "50", 0, "800"]]
            return resp

        async def _run():
            with patch("anomaly_trader.httpx.AsyncClient.get", side_effect=fake_http_get):
                # 1. Non-bullish suggestion skipped without klines
                res_skip = await trader.on_anomaly_alert(
                    {"symbol": "AAAUSDT", "price": 100.0}, {"action": "高危观望"}
                )
                self.assertIsNone(res_skip)
                self.assertEqual(len(kline_calls), 0)

                # 2. First valid alert opens AAAUSDT (2 HTTP calls: 1h + 5m)
                t1 = await trader.on_anomaly_alert(
                    {"symbol": "AAAUSDT", "price": 100.0, "amp_pct": 12.0, "net_change_pct": 10.0},
                    {"action": "顺势轻仓偏多（真突破）"},
                )
                self.assertIsNotNone(t1)
                self.assertEqual(len(kline_calls), 2)

                # 3. Duplicate alert on open AAAUSDT rejected by local DB pre-check BEFORE kline check
                trader._kline_cache.clear()
                t_dup = await trader.on_anomaly_alert(
                    {"symbol": "AAAUSDT", "price": 102.0},
                    {"action": "顺势轻仓偏多"},
                )
                self.assertIsNone(t_dup)
                self.assertEqual(len(kline_calls), 2)  # zero extra HTTP calls!

                # 4. Open BBBUSDT (reaches max_concurrent = 2)
                t2 = await trader.on_anomaly_alert(
                    {"symbol": "BBBUSDT", "price": 50.0},
                    {"action": "顺势轻仓偏多"},
                )
                self.assertIsNotNone(t2)
                self.assertEqual(len(kline_calls), 4)

                # 5. CCCUSDT rejected by max_concurrent pre-check BEFORE kline check
                t3 = await trader.on_anomaly_alert(
                    {"symbol": "CCCUSDT", "price": 20.0},
                    {"action": "顺势轻仓偏多"},
                )
                self.assertIsNone(t3)
                self.assertEqual(len(kline_calls), 4)

                # 6. Kline cache deduplicates repeated lookups for same symbol within TTL
                v1 = await trader._check_consolidation_and_volume_spike("DDDUSDT")
                v2 = await trader._check_consolidation_and_volume_spike("DDDUSDT")
                self.assertEqual(v1, (8.0, 10.0))
                self.assertEqual(v2, (8.0, 10.0))
                self.assertEqual(len(kline_calls), 6)  # only 1 pair of requests for DDDUSDT

                # 7. Stop-loss cooldown pre-check also skips klines
                s = db_mod.SessionLocal()
                try:
                    s.query(db_mod.AnomalyTrade).delete()
                    s.add(
                        db_mod.AnomalyTrade(
                            symbol="SLCOOLUSDT",
                            direction="long",
                            mode="paper",
                            status="closed",
                            notional_usdt=100.0,
                            leverage=10,
                            entry_price=10.0,
                            initial_qty=10.0,
                            remaining_qty=0.0,
                            stop_loss_price=5.0,
                            tp_half_price=20.0,
                            peak_price=10.0,
                            last_price=5.0,
                            exit_price=5.0,
                            close_reason="stop_loss",
                            close_time=datetime.now(timezone.utc) - timedelta(minutes=30),
                        )
                    )
                    s.commit()
                finally:
                    s.close()

                t_cool = await trader.on_anomaly_alert(
                    {"symbol": "SLCOOLUSDT", "price": 10.0},
                    {"action": "顺势轻仓偏多"},
                )
                self.assertIsNone(t_cool)
                self.assertEqual(len(kline_calls), 6)

        asyncio.run(_run())

    def test_n4_n5_funding_settlement_qty_accounting_streak_and_cleanup(self):
        from anomaly_trader import AnomalyAutoTrader

        cm = self._make_cfg_manager({"anomaly_auto_vol_spike_ratio": "0", "anomaly_auto_max_pre_24h_amp_pct": "0"})
        mon = MagicMock()
        now_ts = time.time()
        mon._latest_ticks = {}
        trader = AnomalyAutoTrader(cm, anomaly_monitor=mon)

        async def _run():
            opened = await trader.on_anomaly_alert(
                {"symbol": "FUNDUSDT", "price": 100.0, "amp_pct": 10.0, "net_change_pct": 9.0},
                {"action": "顺势轻仓偏多"},
            )
            self.assertIsNotNone(opened)
            tid = opened["id"]
            cfg = trader._read_settings()

            t0 = time.time() - 120.0
            s = db_mod.SessionLocal()
            try:
                row = s.query(db_mod.AnomalyTrade).filter(db_mod.AnomalyTrade.id == tid).first()
                row.last_funding_ts = t0
                s.commit()
            finally:
                s.close()

            # 1. High funding settlement while status == "open" increments high_funding_streak (1)
            ev1 = [{"fundingTime": int((t0 + 10.0) * 1000), "fundingRate": "0.0020", "markPrice": "100.0"}]
            trader._update_single_trade_sync(tid, 120.0, ev1, cfg)

            s = db_mod.SessionLocal()
            try:
                row = s.query(db_mod.AnomalyTrade).filter(db_mod.AnomalyTrade.id == tid).first()
                self.assertEqual(row.high_funding_streak, 1)
                self.assertAlmostEqual(row.funding_paid, 1.0 * 100.0 * 0.002, places=6)
            finally:
                s.close()

            # 2. Hit TP_HALF at price=200.0 -> remaining_qty becomes 0.5, tp_half_time ~= now (t0 + 120)
            ev_tp = trader._update_single_trade_sync(tid, 200.0, [], cfg)
            self.assertIsNotNone(ev_tp)
            self.assertEqual(ev_tp["type"], "tp_half")
            self.assertAlmostEqual(ev_tp["trade"]["remaining_qty"], 0.5, places=6)
            self.assertAlmostEqual(ev_tp["trade"]["stop_loss_price"], 100.5, places=4)

            s = db_mod.SessionLocal()
            try:
                row = s.query(db_mod.AnomalyTrade).filter(db_mod.AnomalyTrade.id == tid).first()
                tp_ts = row.tp_half_time.replace(tzinfo=timezone.utc).timestamp()
            finally:
                s.close()

            # 3. Delayed funding fetch brings one event BEFORE tp_half_time (must bill initial_qty=1.0)
            #    and one event AFTER tp_half_time (must bill remaining_qty=0.5). Both >= 0.15% -> streak=3.
            pre_tp_ms = int((tp_ts - 30.0) * 1000)
            post_tp_ms = int((tp_ts + 5.0) * 1000)
            delayed_evs = [
                {"fundingTime": pre_tp_ms, "fundingRate": "0.0020", "markPrice": "150.0"},   # 1.0 * 150 * 0.002 = 0.30
                {"fundingTime": post_tp_ms, "fundingRate": "0.0020", "markPrice": "200.0"},  # 0.5 * 200 * 0.002 = 0.20
            ]
            # Pullback from peak 200 -> 178 (11% >= 10% momentum exhaustion) triggers funding_exhaustion_trailing!
            trader._last_funding_check[tid] = now_ts - 1000.0
            mon._latest_ticks["FUNDUSDT"] = (178.0, 1_000_000.0, time.time())
            with patch.object(trader, "_fetch_new_funding_events", return_value=delayed_evs):
                await trader.evaluate_open_positions()

            # N5: _last_funding_check cleaned up on close
            self.assertNotIn(tid, trader._last_funding_check)

            s = db_mod.SessionLocal()
            try:
                row = s.query(db_mod.AnomalyTrade).filter(db_mod.AnomalyTrade.id == tid).first()
                self.assertEqual(row.status, "closed")
                self.assertEqual(row.close_reason, "funding_exhaustion_trailing")
                self.assertEqual(row.high_funding_streak, 3)
                # Total funding = 0.20 (ev1) + 0.30 (pre-tp @ 1.0 qty) + 0.20 (post-tp @ 0.5 qty) = 0.70
                self.assertAlmostEqual(row.funding_paid, 0.70, places=5)
            finally:
                s.close()

        asyncio.run(_run())

    def test_n6_batch_ticker_evaluation_and_manual_close_audit_log(self):
        from anomaly_trader import AnomalyAutoTrader

        cm = self._make_cfg_manager(
            {
                "anomaly_auto_max_concurrent": "5",
                "anomaly_auto_vol_spike_ratio": "0",
                "anomaly_auto_max_pre_24h_amp_pct": "0",
            }
        )
        # anomaly_monitor=None forces REST fallback so batch ticker endpoint is exercised
        trader = AnomalyAutoTrader(cm, anomaly_monitor=None)
        price_http_calls = []

        async def fake_bulk_http_get(url, params=None, **kwargs):
            resp = MagicMock()
            resp.status_code = 200
            if "ticker/price" in url:
                price_http_calls.append(params)
                if not params:
                    resp.json.return_value = [
                        {"symbol": "SYM1USDT", "price": "45.0"},   # triggers stop_loss (<= 50)
                        {"symbol": "SYM2USDT", "price": "220.0"},  # triggers tp_half (>= 200)
                        {"symbol": "SYM3USDT", "price": "110.0"},  # stays open
                    ]
                else:
                    resp.json.return_value = {"symbol": params["symbol"], "price": "112.0"}
            else:
                resp.json.return_value = []
            return resp

        async def _run():
            for sym in ("SYM1USDT", "SYM2USDT", "SYM3USDT"):
                created = await trader.on_anomaly_alert(
                    {"symbol": sym, "price": 100.0},
                    {"action": "顺势轻仓偏多"},
                )
                self.assertIsNotNone(created)
                if sym == "SYM3USDT":
                    sym3_id = created["id"]

            with patch("anomaly_trader.httpx.AsyncClient.get", side_effect=fake_bulk_http_get):
                await trader.evaluate_open_positions()

            # N6: 3 missing symbols resolved via a SINGLE bulk ticker/price HTTP call (params=None)
            self.assertEqual(price_http_calls, [None])

            s = db_mod.SessionLocal()
            try:
                by_sym = {r.symbol: r for r in s.query(db_mod.AnomalyTrade).all()}
                self.assertEqual(by_sym["SYM1USDT"].status, "closed")
                self.assertEqual(by_sym["SYM1USDT"].close_reason, "stop_loss")
                self.assertEqual(by_sym["SYM2USDT"].status, "half_closed")
                self.assertEqual(by_sym["SYM3USDT"].status, "open")
            finally:
                s.close()

            return sym3_id

        sym3_id = asyncio.run(_run())

        # Exercise manual close API endpoint -> verifies close + OperationLog recording
        with TestClient(main_mod.app) as client:
            headers = self._auth_headers(client)
            main_mod.app.state.anomaly_trader = trader
            with patch("anomaly_trader.httpx.AsyncClient.get", side_effect=fake_bulk_http_get):
                r_close = client.post(f"/api/anomaly-trades/{sym3_id}/close", headers=headers)
            self.assertEqual(r_close.status_code, 200)
            self.assertEqual(r_close.json()["trade"]["close_reason"], "manual")
            self.assertNotIn(sym3_id, trader._last_funding_check)

            s = db_mod.SessionLocal()
            try:
                op = (
                    s.query(db_mod.OperationLog)
                    .filter(db_mod.OperationLog.log_type == "anomaly_manual_close")
                    .order_by(db_mod.OperationLog.id.desc())
                    .first()
                )
                self.assertIsNotNone(op)
                self.assertEqual(op.symbol, "SYM3USDT")
            finally:
                s.close()

    def test_n2_subaccount_live_open_tp_half_trailing_and_exchange_sl_reconcile(self):
        from anomaly_trader import AnomalyAutoTrader

        cm = self._make_cfg_manager(
            {
                "anomaly_auto_mode": "both",
                "anomaly_auto_max_concurrent": "5",
                "anomaly_auto_vol_spike_ratio": "0",
                "anomaly_auto_max_pre_24h_amp_pct": "0",
                "anomaly_sub_binance_key": "sub_key_isolated",
                "anomaly_sub_binance_secret": "sub_secret_isolated",
                "binance_key": "main_key_primary",
            }
        )

        # Simulated sub-account Binance Futures exchange state
        ex = MagicMock()
        ex.markets = {"LIVESYM1USDT": {}, "LIVESYM2USDT": {}}
        ex.amount_to_precision.side_effect = lambda sym, q: f"{float(q):.4f}"
        ex.price_to_precision.side_effect = lambda sym, p: f"{float(p):.4f}"
        ex.fetch_position_mode.return_value = {"hedged": False}
        ex.set_margin_mode.return_value = {"code": 200}
        ex.set_leverage.return_value = {"leverage": 2}

        pos_qty = {"LIVESYM1USDT": 0.0, "LIVESYM2USDT": 0.0}
        entry_px = {"LIVESYM1USDT": 100.0, "LIVESYM2USDT": 50.0}
        sl_orders = {}
        order_seq = [100]
        my_trades = {"LIVESYM1USDT": [], "LIVESYM2USDT": []}

        def _next_oid(prefix: str) -> str:
            order_seq[0] += 1
            return f"{prefix}_{order_seq[0]}"

        def fake_fetch_positions(symbols=None):
            syms = symbols or list(pos_qty.keys())
            return [
                {
                    "symbol": s,
                    "contracts": pos_qty.get(s, 0.0),
                    "side": "long" if pos_qty.get(s, 0.0) > 0 else None,
                    "entryPrice": entry_px.get(s, 0.0),
                    "info": {"symbol": s, "positionAmt": str(pos_qty.get(s, 0.0)), "entryPrice": str(entry_px.get(s, 0.0))},
                }
                for s in syms
            ]

        def fake_market_buy(symbol, qty, params=None):
            oid = _next_oid("buy")
            px = entry_px[symbol]
            pos_qty[symbol] = round(pos_qty.get(symbol, 0.0) + float(qty), 6)
            fee = round(float(qty) * px * 0.0005, 6)
            return {
                "id": oid,
                "filled": float(qty),
                "average": px,
                "price": px,
                "fee": {"cost": fee, "currency": "USDT"},
                "info": {"orderId": oid},
            }

        sell_fill_price = {"LIVESYM1USDT": 200.0, "LIVESYM2USDT": 25.0}

        def fake_market_sell(symbol, qty, params=None):
            oid = _next_oid("sell")
            px = sell_fill_price[symbol]
            pos_qty[symbol] = round(max(0.0, pos_qty.get(symbol, 0.0) - float(qty)), 6)
            fee = round(float(qty) * px * 0.0005, 6)
            return {
                "id": oid,
                "filled": float(qty),
                "average": px,
                "price": px,
                "fee": {"cost": fee, "currency": "USDT"},
                "info": {"orderId": oid},
            }

        def fake_create_order(symbol, order_type, side, qty, price=None, params=None):
            oid = _next_oid("sl")
            sl_orders[oid] = {
                "id": oid,
                "symbol": symbol,
                "qty": float(qty),
                "stopPrice": float((params or {}).get("stopPrice") or 0.0),
                "status": "open",
            }
            return {"id": oid, "status": "open"}

        def fake_cancel_order(order_id, symbol=None, params=None):
            if order_id in sl_orders:
                sl_orders[order_id]["status"] = "canceled"
            return {"id": order_id, "status": "canceled"}

        def fake_fetch_order(order_id, symbol=None, params=None):
            return sl_orders.get(order_id, {"id": order_id, "status": "open"})

        def fake_fetch_open_orders(symbol=None, params=None):
            return [
                {"id": oid, "side": "sell", "reduceOnly": True, "info": {"reduceOnly": "true"}}
                for oid, od in sl_orders.items()
                if od["symbol"] == symbol and od["status"] == "open"
            ]

        def fake_fetch_my_trades(symbol, since=None, limit=500, params=None):
            rows = my_trades.get(symbol, [])
            if since is not None:
                return [r for r in rows if r["timestamp"] >= since][:limit]
            return rows[-limit:]

        ex.fetch_positions.side_effect = fake_fetch_positions
        ex.create_market_buy_order.side_effect = fake_market_buy
        ex.create_market_sell_order.side_effect = fake_market_sell
        ex.create_order.side_effect = fake_create_order
        ex.cancel_order.side_effect = fake_cancel_order
        ex.fetch_order.side_effect = fake_fetch_order
        ex.fetch_open_orders.side_effect = fake_fetch_open_orders
        ex.fetch_my_trades.side_effect = fake_fetch_my_trades

        sub_exec = Executor(exchange=ex, config={"trading_mode": "live"}, is_paper=False)
        mon = MagicMock()
        mon._latest_ticks = {}
        trader = AnomalyAutoTrader(cm, anomaly_monitor=mon, sub_executor=sub_exec)

        async def _run():
            # 1. mode='both' opens BOTH an isolated paper trade AND a live sub-account trade
            await trader.on_anomaly_alert(
                {"symbol": "LIVESYM1USDT", "price": 100.0, "amp_pct": 14.0, "net_change_pct": 12.0},
                {"action": "顺势轻仓偏多"},
            )
            s = db_mod.SessionLocal()
            try:
                rows = s.query(db_mod.AnomalyTrade).filter_by(symbol="LIVESYM1USDT").all()
                self.assertEqual({r.mode for r in rows}, {"paper", "live"})
                live1 = next(r for r in rows if r.mode == "live")
                live1_id = live1.id
                orig_sl_oid = live1.sl_order_id
                self.assertIsNotNone(live1.exchange_order_id)
                self.assertIsNotNone(orig_sl_oid)
                self.assertEqual(sl_orders[orig_sl_oid]["status"], "open")
                self.assertAlmostEqual(pos_qty["LIVESYM1USDT"], 1.0, places=4)
                ex.set_margin_mode.assert_any_call("isolated", "LIVESYM1USDT")
            finally:
                s.close()

            # 2. Price doubles to 200 -> partial sell 0.5 on sub-account + breakeven SL (100.5) replaces old SL
            sell_fill_price["LIVESYM1USDT"] = 200.0
            mon._latest_ticks["LIVESYM1USDT"] = (200.0, 5_000_000.0, time.time())
            await trader.evaluate_open_positions()

            s = db_mod.SessionLocal()
            try:
                live1 = s.query(db_mod.AnomalyTrade).filter_by(id=live1_id).first()
                self.assertEqual(live1.status, "half_closed")
                self.assertAlmostEqual(live1.remaining_qty, 0.5, places=4)
                self.assertAlmostEqual(pos_qty["LIVESYM1USDT"], 0.5, places=4)
                self.assertAlmostEqual(live1.stop_loss_price, 100.5, places=4)
                new_sl_oid = live1.sl_order_id
                self.assertNotEqual(new_sl_oid, orig_sl_oid)
                self.assertEqual(sl_orders[orig_sl_oid]["status"], "canceled")
                self.assertEqual(sl_orders[new_sl_oid]["status"], "open")
                self.assertAlmostEqual(sl_orders[new_sl_oid]["qty"], 0.5, places=4)
            finally:
                s.close()

            # 3. Pullback 28% from peak 200 -> 144 (>= 25% trail_drawdown_pct) -> live trailing_stop closes remaining 0.5
            sell_fill_price["LIVESYM1USDT"] = 144.0
            mon._latest_ticks["LIVESYM1USDT"] = (144.0, 5_000_000.0, time.time())
            await trader.evaluate_open_positions()

            s = db_mod.SessionLocal()
            try:
                live1 = s.query(db_mod.AnomalyTrade).filter_by(id=live1_id).first()
                self.assertEqual(live1.status, "closed")
                self.assertEqual(live1.close_reason, "trailing_stop")
                self.assertAlmostEqual(pos_qty["LIVESYM1USDT"], 0.0, places=4)
                # Gross PnL = 0.5*(200-100) + 0.5*(144-100) = 50 + 22 = 72.0; Fees = 0.05 + 0.05 + 0.036 = 0.136 -> Net = 71.864
                self.assertAlmostEqual(live1.realized_pnl, 71.864, places=3)
                self.assertEqual(sl_orders[new_sl_oid]["status"], "canceled")
            finally:
                s.close()

            # 4. Exchange-side STOP_MARKET trigger reconciliation on LIVESYM2USDT (wicked to SL between ticks)
            await trader.on_anomaly_alert(
                {"symbol": "LIVESYM2USDT", "price": 50.0},
                {"action": "顺势轻仓偏多"},
            )
            s = db_mod.SessionLocal()
            try:
                live2 = s.query(db_mod.AnomalyTrade).filter_by(symbol="LIVESYM2USDT", mode="live").first()
                live2_id = live2.id
                live2_sl_oid = live2.sl_order_id
                open2_ms = int(live2.open_time.replace(tzinfo=timezone.utc).timestamp() * 1000)
            finally:
                s.close()

            # Simulate Binance triggering the STOP_MARKET order at 24.80 before our next tick (price bounced to 26.0)
            pos_qty["LIVESYM2USDT"] = 0.0
            sl_orders[live2_sl_oid]["status"] = "closed"
            sl_orders[live2_sl_oid]["average"] = 24.80
            my_trades["LIVESYM2USDT"].append(
                {
                    "id": "9001",
                    "timestamp": open2_ms + 5000,
                    "side": "sell",
                    "price": 24.80,
                    "amount": 2.0,
                    "fee": {"cost": 0.0248, "currency": "USDT"},
                    "info": {"id": "9001", "realizedPnl": "-50.40"},
                }
            )
            mon._latest_ticks["LIVESYM2USDT"] = (26.0, 2_000_000.0, time.time())
            trader._last_live_pos_sync = 0.0  # force exchange position sync
            await trader.evaluate_open_positions()

            s = db_mod.SessionLocal()
            try:
                live2 = s.query(db_mod.AnomalyTrade).filter_by(id=live2_id).first()
                self.assertEqual(live2.status, "closed")
                self.assertEqual(live2.close_reason, "stop_loss")
                self.assertAlmostEqual(live2.exit_price, 24.80, places=4)
                # Gross = -50.40, open_fee = 0.05, exit_fee = 0.0248 -> Net = -50.4748
                self.assertAlmostEqual(live2.realized_pnl, -50.4748, places=3)
            finally:
                s.close()

        asyncio.run(_run())

    def test_v2_h1_m1_m2_m3_isolated_sl_cap_key_lock_orphan_adopt_and_sl_repair(self):
        from anomaly_trader import AnomalyAutoTrader

        # --- H1 & M1 Settings API guards ---
        with TestClient(main_mod.app) as client:
            headers = self._auth_headers(client)
            client.post(
                "/api/settings?env=live",
                headers=headers,
                json={
                    "binance_key": "mainAccKey001",
                    "anomaly_sub_binance_key": "subAccKey001",
                    "anomaly_sub_binance_secret": "subAccSec001",
                    "anomaly_auto_leverage": "2",
                    "anomaly_auto_sl_pct": "45",
                    "anomaly_auto_enabled": "0",
                },
            )

            # H1: 2x isolated max SL is 45%; 50% must be rejected (400), 44% and 45% accepted (200)
            r_bad_2x = client.post(
                "/api/settings?env=live",
                headers=headers,
                json={"anomaly_auto_leverage": "2", "anomaly_auto_sl_pct": "50"},
            )
            self.assertEqual(r_bad_2x.status_code, 400)

            r_bad_10x = client.post(
                "/api/settings?env=live",
                headers=headers,
                json={"anomaly_auto_leverage": "10", "anomaly_auto_sl_pct": "12"},
            )
            self.assertEqual(r_bad_10x.status_code, 400)

            r_ok_44 = client.post(
                "/api/settings?env=live",
                headers=headers,
                json={"anomaly_auto_leverage": "2", "anomaly_auto_sl_pct": "44"},
            )
            self.assertEqual(r_ok_44.status_code, 200)
            self.assertEqual(float(r_ok_44.json()["anomaly_auto_sl_pct"]), 44.0)

            # M1-a: Seed an open live AnomalyTrade -> changing sub-account key/secret must be blocked (400)
            s = db_mod.SessionLocal()
            try:
                live_open_row = db_mod.AnomalyTrade(
                    symbol="LOCKKEYUSDT",
                    direction="long",
                    mode="live",
                    status="open",
                    notional_usdt=100.0,
                    leverage=2,
                    entry_price=10.0,
                    initial_qty=10.0,
                    remaining_qty=10.0,
                    stop_loss_price=5.5,
                    tp_half_price=20.0,
                    peak_price=10.0,
                    last_price=10.0,
                )
                s.add(live_open_row)
                s.commit()
                lock_row_id = live_open_row.id
            finally:
                s.close()

            r_chg_key = client.post(
                "/api/settings?env=live",
                headers=headers,
                json={"anomaly_sub_binance_key": "anotherSubKey999"},
            )
            self.assertEqual(r_chg_key.status_code, 400)

            s = db_mod.SessionLocal()
            try:
                s.query(db_mod.AnomalyTrade).filter_by(id=lock_row_id).delete()
                s.commit()
            finally:
                s.close()

        # --- Shared mock sub-account exchange for M1-b, H1-liquidation, M2, M3 ---
        cm = self._make_cfg_manager(
            {
                "anomaly_auto_mode": "live",
                "anomaly_auto_leverage": "2",
                "anomaly_auto_sl_pct": "45",
                "anomaly_auto_max_concurrent": "6",
                "anomaly_auto_vol_spike_ratio": "0",
                "anomaly_auto_max_pre_24h_amp_pct": "0",
                "anomaly_sub_binance_key": "subAccKey001",
                "anomaly_sub_binance_secret": "subAccSec001",
                "binance_key": "mainAccKey001",
            }
        )

        ex = MagicMock()
        ex.markets = {"M1USDT": {}, "LIQUSDT": {}, "ORPH1USDT": {}, "ORPH2USDT": {}, "M3AUSDT": {}, "M3BUSDT": {}}
        ex.amount_to_precision.side_effect = lambda sym, q: f"{float(q):.4f}"
        ex.price_to_precision.side_effect = lambda sym, p: f"{float(p):.4f}"
        ex.fetch_position_mode.return_value = {"hedged": False}
        ex.set_margin_mode.return_value = {"code": 200}
        ex.set_leverage.return_value = {"leverage": 2}

        pos_qty = {k: 0.0 for k in ex.markets}
        entry_px = {k: 100.0 for k in ex.markets}
        sell_px = {k: 200.0 for k in ex.markets}
        sl_orders = {}
        my_trades = {k: [] for k in ex.markets}
        seq = [500]
        fail_sl_create_for = set()
        pos_fetch_Down_for = set()

        def _oid(p):
            seq[0] += 1
            return f"{p}_{seq[0]}"

        def fake_fetch_positions(symbols=None):
            syms = symbols or list(pos_qty.keys())
            for s in syms:
                if s in pos_fetch_Down_for:
                    raise RuntimeError("network unreachable")
            return [
                {
                    "symbol": s,
                    "contracts": pos_qty.get(s, 0.0),
                    "side": "long" if pos_qty.get(s, 0.0) > 0 else None,
                    "entryPrice": entry_px.get(s, 0.0),
                    "info": {"symbol": s, "positionAmt": str(pos_qty.get(s, 0.0)), "entryPrice": str(entry_px.get(s, 0.0))},
                }
                for s in syms
            ]

        timeout_after_fill_syms = set()

        def fake_market_buy(symbol, qty, params=None):
            pos_qty[symbol] = round(pos_qty.get(symbol, 0.0) + float(qty), 6)
            if symbol in timeout_after_fill_syms:
                raise TimeoutError("request timed out after matching engine fill")
            oid = _oid("buy")
            px = entry_px[symbol]
            return {
                "id": oid,
                "filled": float(qty),
                "average": px,
                "price": px,
                "fee": {"cost": round(float(qty) * px * 0.0005, 6), "currency": "USDT"},
                "info": {"orderId": oid},
            }

        def fake_market_sell(symbol, qty, params=None):
            oid = _oid("sell")
            px = sell_px[symbol]
            pos_qty[symbol] = round(max(0.0, pos_qty.get(symbol, 0.0) - float(qty)), 6)
            return {
                "id": oid,
                "filled": float(qty),
                "average": px,
                "price": px,
                "fee": {"cost": round(float(qty) * px * 0.0005, 6), "currency": "USDT"},
                "info": {"orderId": oid},
            }

        def fake_create_order(symbol, order_type, side, qty, price=None, params=None):
            if symbol in fail_sl_create_for:
                raise RuntimeError("-2021 Order would immediately trigger")
            oid = _oid("sl")
            sl_orders[oid] = {
                "id": oid,
                "symbol": symbol,
                "qty": float(qty),
                "stopPrice": float((params or {}).get("stopPrice") or 0.0),
                "status": "open",
            }
            return {"id": oid, "status": "open"}

        def fake_cancel_order(order_id, symbol=None, params=None):
            if order_id in sl_orders:
                sl_orders[order_id]["status"] = "canceled"
            return {"id": order_id, "status": "canceled"}

        def fake_fetch_order(order_id, symbol=None, params=None):
            if order_id is None:
                raise TimeoutError("origClientOrderId lookup timed out")
            return sl_orders.get(order_id, {"id": order_id, "status": "open"})

        def fake_fetch_my_trades(symbol, since=None, limit=500, params=None):
            rows = my_trades.get(symbol, [])
            if since is not None:
                return [r for r in rows if r["timestamp"] >= since][:limit]
            return rows[-limit:]

        ex.fetch_positions.side_effect = fake_fetch_positions
        ex.create_market_buy_order.side_effect = fake_market_buy
        ex.create_market_sell_order.side_effect = fake_market_sell
        ex.create_order.side_effect = fake_create_order
        ex.cancel_order.side_effect = fake_cancel_order
        ex.fetch_order.side_effect = fake_fetch_order
        ex.fetch_open_orders.return_value = []
        ex.fetch_my_trades.side_effect = fake_fetch_my_trades

        sub_exec = Executor(exchange=ex, config={"trading_mode": "live"}, is_paper=False)
        mon = MagicMock()
        mon._latest_ticks = {}
        trader = AnomalyAutoTrader(cm, anomaly_monitor=mon, sub_executor=sub_exec)

        async def _run():
            # --- M1-b: Unverified position=0 (no SL fill & no closing trade) MUST NOT close DB trade ---
            m1_tr = await trader.on_anomaly_alert({"symbol": "M1USDT", "price": 100.0}, {"action": "顺势轻仓偏多"})
            self.assertIsNotNone(m1_tr)
            m1_id = m1_tr["id"]
            pos_qty["M1USDT"] = 0.0  # vanishes without SL trigger or closing fill
            mon._latest_ticks["M1USDT"] = (98.0, 1_000_000.0, time.time())
            trader._last_live_pos_sync = 0.0
            await trader.evaluate_open_positions()

            s = db_mod.SessionLocal()
            try:
                m1_row = s.query(db_mod.AnomalyTrade).filter_by(id=m1_id).first()
                self.assertEqual(m1_row.status, "open")  # refused unverified close!
                unv_log = (
                    s.query(db_mod.OperationLog)
                    .filter_by(log_type="anomaly_live_reconcile_unverified", symbol="M1USDT")
                    .first()
                )
                self.assertIsNotNone(unv_log)
                # Clean up M1USDT for remaining sub-tests
                s.delete(m1_row)
                s.commit()
            finally:
                s.close()

            # --- H1-3: Liquidation fill ("autoclose-...") reconciles as 'liquidation' and enforces cooldown ---
            liq_tr = await trader.on_anomaly_alert({"symbol": "LIQUSDT", "price": 100.0}, {"action": "顺势轻仓偏多"})
            self.assertIsNotNone(liq_tr)
            liq_id = liq_tr["id"]
            s = db_mod.SessionLocal()
            try:
                liq_row = s.query(db_mod.AnomalyTrade).filter_by(id=liq_id).first()
                liq_open_ms = int(liq_row.open_time.replace(tzinfo=timezone.utc).timestamp() * 1000)
                sl_orders[liq_row.sl_order_id]["status"] = "expired"
            finally:
                s.close()

            pos_qty["LIQUSDT"] = 0.0
            my_trades["LIQUSDT"].append(
                {
                    "id": "9901",
                    "timestamp": liq_open_ms + 4000,
                    "side": "sell",
                    "price": 51.5,
                    "amount": 1.0,
                    "clientOrderId": "autoclose-1700000000",
                    "fee": {"cost": 0.65, "currency": "USDT"},
                    "info": {"id": "9901", "realizedPnl": "-48.5", "clientOrderId": "autoclose-1700000000"},
                }
            )
            mon._latest_ticks["LIQUSDT"] = (52.0, 1_000_000.0, time.time())
            trader._last_live_pos_sync = 0.0
            await trader.evaluate_open_positions()

            s = db_mod.SessionLocal()
            try:
                liq_row = s.query(db_mod.AnomalyTrade).filter_by(id=liq_id).first()
                self.assertEqual(liq_row.status, "closed")
                self.assertEqual(liq_row.close_reason, "liquidation")
            finally:
                s.close()

            # Immediate re-entry on LIQUSDT must be blocked by stop-loss/liquidation cooldown
            re_liq = await trader.on_anomaly_alert({"symbol": "LIQUSDT", "price": 52.0}, {"action": "顺势轻仓偏多"})
            self.assertIsNone(re_liq)

            # --- M2-a: Entry timeout where order actually filled -> adopted with protective SL ---
            timeout_after_fill_syms.add("ORPH1USDT")
            adopted = await trader.on_anomaly_alert({"symbol": "ORPH1USDT", "price": 100.0}, {"action": "顺势轻仓偏多"})
            timeout_after_fill_syms.discard("ORPH1USDT")
            self.assertIsNotNone(adopted)
            self.assertEqual(adopted["status"], "open")
            self.assertIsNotNone(adopted["sl_order_id"])
            self.assertAlmostEqual(adopted["stop_loss_price"], 55.0, places=4)

            # --- M2-b: Entry timeout + complete network outage -> queued & emergency-closed on recovery ---
            def buy_and_blackout(symbol, qty, params=None):
                res = fake_market_buy(symbol, qty, params)
                return res

            timeout_after_fill_syms.add("ORPH2USDT")

            orig_get_pos = sub_exec.get_position
            call_cnt = [0]

            def blackout_after_first_get_pos(sym, direction=None):
                if sym == "ORPH2USDT":
                    call_cnt[0] += 1
                    # First call (pre-open check) succeeds (size=0); post-timeout checks fail (None)
                    if call_cnt[0] >= 2:
                        return None
                return orig_get_pos(sym, direction=direction)

            with patch.object(sub_exec, "get_position", side_effect=blackout_after_first_get_pos):
                res_blackout = await trader.on_anomaly_alert(
                    {"symbol": "ORPH2USDT", "price": 100.0}, {"action": "顺势轻仓偏多"}
                )
            timeout_after_fill_syms.discard("ORPH2USDT")
            self.assertIsNone(res_blackout)
            self.assertIn("ORPH2USDT", trader._pending_orphan_symbols)
            self.assertAlmostEqual(pos_qty["ORPH2USDT"], 1.0, places=4)

            # Next monitor tick when network is back -> pending orphan is automatically emergency-closed!
            mon._latest_ticks["ORPH1USDT"] = (102.0, 1_000_000.0, time.time())
            await trader.evaluate_open_positions()
            self.assertNotIn("ORPH2USDT", trader._pending_orphan_symbols)
            self.assertAlmostEqual(pos_qty["ORPH2USDT"], 0.0, places=4)

            # --- M3-a: Breakeven SL fails during tp_half -> DB still arms 100.5 & next tick auto-repairs SL ---
            m3a = await trader.on_anomaly_alert({"symbol": "M3AUSDT", "price": 100.0}, {"action": "顺势轻仓偏多"})
            self.assertIsNotNone(m3a)
            m3a_id = m3a["id"]
            old_m3a_sl = m3a["sl_order_id"]

            fail_sl_create_for.add("M3AUSDT")
            sell_px["M3AUSDT"] = 200.0
            mon._latest_ticks["M3AUSDT"] = (200.0, 3_000_000.0, time.time())
            await trader.evaluate_open_positions()

            s = db_mod.SessionLocal()
            try:
                r3a = s.query(db_mod.AnomalyTrade).filter_by(id=m3a_id).first()
                self.assertEqual(r3a.status, "half_closed")
                # Local breakeven SL is immediately armed at 100.5 despite exchange SL placement failure!
                self.assertAlmostEqual(r3a.stop_loss_price, 100.5, places=4)
                self.assertIn(m3a_id, trader._sl_repair_failures)
            finally:
                s.close()

            # Allow SL placement again -> next tick repairs exchange SL to qty=0.5 @ 100.5 and cancels old 1.0 SL
            fail_sl_create_for.discard("M3AUSDT")
            mon._latest_ticks["M3AUSDT"] = (195.0, 3_000_000.0, time.time())
            await trader.evaluate_open_positions()

            s = db_mod.SessionLocal()
            try:
                r3a = s.query(db_mod.AnomalyTrade).filter_by(id=m3a_id).first()
                self.assertNotIn(m3a_id, trader._sl_repair_failures)
                self.assertNotEqual(r3a.sl_order_id, old_m3a_sl)
                self.assertEqual(sl_orders[old_m3a_sl]["status"], "canceled")
                self.assertEqual(sl_orders[r3a.sl_order_id]["status"], "open")
                self.assertAlmostEqual(sl_orders[r3a.sl_order_id]["qty"], 0.5, places=4)
                self.assertAlmostEqual(sl_orders[r3a.sl_order_id]["stopPrice"], 100.5, places=4)
            finally:
                s.close()

            # --- M3-b: 3 consecutive SL repair failures -> auto-closes remaining position safely ---
            m3b = await trader.on_anomaly_alert({"symbol": "M3BUSDT", "price": 100.0}, {"action": "顺势轻仓偏多"})
            self.assertIsNotNone(m3b)
            m3b_id = m3b["id"]
            fail_sl_create_for.add("M3BUSDT")
            sell_px["M3BUSDT"] = 200.0
            mon._latest_ticks["M3BUSDT"] = (200.0, 3_000_000.0, time.time())
            # Tick 1: tp_half succeeds, breakeven SL fails (failure count = 1)
            await trader.evaluate_open_positions()
            self.assertEqual(trader._sl_repair_failures.get(m3b_id), 1)
            # Tick 2: repair fails again (failure count = 2)
            sell_px["M3BUSDT"] = 192.0
            mon._latest_ticks["M3BUSDT"] = (192.0, 3_000_000.0, time.time())
            await trader.evaluate_open_positions()
            self.assertEqual(trader._sl_repair_failures.get(m3b_id), 2)
            # Tick 3: 3rd failure triggers emergency market close of remaining 0.5 qty!
            await trader.evaluate_open_positions()
            self.assertNotIn(m3b_id, trader._sl_repair_failures)
            self.assertAlmostEqual(pos_qty["M3BUSDT"], 0.0, places=4)

            s = db_mod.SessionLocal()
            try:
                r3b = s.query(db_mod.AnomalyTrade).filter_by(id=m3b_id).first()
                self.assertEqual(r3b.status, "closed")
                self.assertEqual(r3b.close_reason, "sl_repair_failed_close")
            finally:
                s.close()

        asyncio.run(_run())


def tearDownModule():
    db_mod.engine.dispose()
    _TMP_DIR.cleanup()


if __name__ == "__main__":
    unittest.main(verbosity=2)

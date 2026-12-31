"""
MA Trader - Order Execution Layer
Supports both live (ccxt/Binance Futures) and paper trading modes.

Safety guarantees for live mode:
  1. Idempotent entry orders via newClientOrderId + post-timeout reconciliation.
  2. Stop-loss order placed immediately after fill (with retry); if SL placement
     still fails, the position is immediately market-closed to avoid unprotected exposure.
  3. Trailing / tiered SL updates place the NEW stop-loss order BEFORE cancelling
     the old one so there is never an unprotected gap.
  4. Close orders verify live position existence first and fall back to reading the
     SL fill if the exchange already closed the position.
"""
import functools
import logging
import secrets
import threading
import time
from datetime import datetime, timezone
from typing import Dict, Optional, Tuple

try:
    from backend.strategy import DEFAULT_FEE_RATE, DEFAULT_SLIPPAGE_RATE
except ImportError:
    from strategy import DEFAULT_FEE_RATE, DEFAULT_SLIPPAGE_RATE

logger = logging.getLogger(__name__)

_CLOSE_FILLS_PAGE_LIMIT = 500
_CLOSE_FILLS_MAX_PAGES = 10
_BINANCE_TRADES_WINDOW_MS = 7 * 24 * 60 * 60 * 1000  # Binance Futures userTrades max startTime span


def _clean_symbol(symbol: str) -> str:
    return (symbol or "").replace("/", "").replace(":USDT", "").upper()


def _make_client_order_id(prefix: str, symbol: str) -> str:
    """Build a Binance-compatible clientOrderId (<= 32 chars, alphanumeric + _)."""
    sym = _clean_symbol(symbol)[:10]
    ts = int(time.time() * 1000) % 10_000_000_000
    rand = secrets.token_hex(3)
    return f"ma_{prefix}_{sym}_{ts}_{rand}"[:32]


def _extract_usdt_fee(order: Optional[dict]) -> float:
    """Extract total fee in USDT from a ccxt order response if present."""
    if not isinstance(order, dict):
        return 0.0
    total = 0.0
    fee = order.get("fee")
    if isinstance(fee, dict) and fee.get("cost"):
        if str(fee.get("currency") or "").upper() in {"USDT", "USDC", "BUSD", ""}:
            try:
                total += float(fee["cost"])
            except (TypeError, ValueError):
                pass
    fees = order.get("fees")
    if total == 0.0 and isinstance(fees, list):
        for f in fees:
            if isinstance(f, dict) and f.get("cost"):
                if str(f.get("currency") or "").upper() in {"USDT", "USDC", "BUSD", ""}:
                    try:
                        total += float(f["cost"])
                    except (TypeError, ValueError):
                        pass
    return max(0.0, total)


def _exchange_locked(fn):
    """Serialize synchronous ccxt exchange calls on a shared Executor instance via RLock."""
    @functools.wraps(fn)
    def _wrapper(self, *args, **kwargs):
        lock = getattr(self, "_exchange_lock", None)
        if lock is None:
            return fn(self, *args, **kwargs)
        with lock:
            return fn(self, *args, **kwargs)
    return _wrapper


class Executor:
    """
    Handles order placement, stop-loss synchronization, and position reconciliation
    for both live and paper trading.
    """

    def __init__(self, exchange, config: dict, is_paper: Optional[bool] = None):
        self.exchange = exchange
        self.config = config
        self._exchange_lock = threading.RLock()
        self._applied_leverage: Dict[str, int] = {}
        self._applied_margin_mode: Dict[str, str] = {}
        self._hedge_mode: Optional[bool] = None
        self._hedge_detect_fail_until: float = 0.0
        if is_paper is not None:
            self.is_paper = bool(is_paper)
        else:
            self.is_paper = config.get("trading_mode", "paper") == "paper"

    def _ensure_markets(self) -> None:
        """Load exchange markets once so ccxt precision helpers work."""
        if self.exchange is not None and not getattr(self.exchange, "markets", None):
            try:
                self.exchange.load_markets()
            except Exception as exc:
                logger.warning("load_markets failed: %s", exc)

    def _is_hedge_mode(self, refresh: bool = False) -> bool:
        """
        Detect whether the Binance Futures account uses Hedge Mode (dualSidePosition=True)
        or One-way Mode (False). Result is cached per Executor instance and refreshed on -4061.
        """
        if self._hedge_mode is not None and not refresh:
            return self._hedge_mode
        if self.exchange is None or self.is_paper:
            return False
        # H3: after a failed detection don't hammer the signed endpoint on every order step (30s negative cache)
        if not refresh and self._hedge_mode is None and time.time() < self._hedge_detect_fail_until:
            return False
        fetch_fn = getattr(self.exchange, "fetch_position_mode", None)
        if not callable(fetch_fn):
            return False
        try:
            res = fetch_fn()
            if isinstance(res, dict):
                hedged = res.get("hedged")
                if not isinstance(hedged, bool):
                    info = res.get("info")
                    if isinstance(info, dict) and isinstance(info.get("dualSidePosition"), bool):
                        hedged = info["dualSidePosition"]
                if isinstance(hedged, bool):
                    prev = self._hedge_mode
                    self._hedge_mode = hedged
                    if prev != hedged:
                        logger.info(
                            "[LIVE] Binance Futures position mode: %s",
                            "HEDGE (dual-side)" if hedged else "ONE-WAY",
                        )
                    return hedged
        except Exception as exc:
            self._hedge_detect_fail_until = time.time() + 30.0
            logger.warning("fetch_position_mode failed (defaulting to %s): %s", bool(self._hedge_mode), exc)
        return bool(self._hedge_mode)

    @staticmethod
    def _is_position_mode_error(exc: Exception) -> bool:
        """-4061: positionSide mismatch (one-way account but positionSide sent / hedge account but omitted);
        -1106: reduceOnly sent in Hedge Mode."""
        msg = str(exc)
        return "-4061" in msg or "-1106" in msg

    def _submit_close_order(self, symbol: str, direction: str, close_qty: float) -> dict:
        """Market-close *close_qty* of *direction*; on a position-mode error refresh the mode and retry once."""
        for attempt in range(2):
            mode_used = self._is_hedge_mode()
            params = self._close_params(direction)
            try:
                if direction == "long":
                    return self.exchange.create_market_sell_order(symbol, close_qty, params)
                return self.exchange.create_market_buy_order(symbol, close_qty, params)
            except Exception as exc:
                if attempt == 0 and self._is_position_mode_error(exc) and self._is_hedge_mode(refresh=True) != mode_used:
                    logger.warning("[LIVE] Position mode changed during close of %s; retrying with refreshed mode", symbol)
                    continue
                raise
        raise RuntimeError("unreachable")

    @staticmethod
    def _position_side_param(direction: str) -> str:
        return "LONG" if str(direction or "").lower() == "long" else "SHORT"

    def _entry_params(self, direction: str, client_oid: str) -> dict:
        params: dict = {"newClientOrderId": client_oid}
        if self._is_hedge_mode():
            params["positionSide"] = self._position_side_param(direction)
        return params

    def _close_params(self, direction: str) -> dict:
        # In Hedge Mode Binance forbids reduceOnly (-1106); positionSide + opposite side is strictly reduce-only.
        if self._is_hedge_mode():
            return {"positionSide": self._position_side_param(direction)}
        return {"reduceOnly": True}

    def _sl_params(self, direction: str, sl_price: float) -> dict:
        params: dict = {"stopPrice": sl_price, "workingType": "CONTRACT_PRICE"}
        if self._is_hedge_mode():
            params["positionSide"] = self._position_side_param(direction)
        else:
            params["reduceOnly"] = True
        return params

    def _get_market_limits(self, symbol: str) -> Tuple[float, float]:
        """Return (min_qty, min_notional) from exchange market metadata if available."""
        min_qty = 0.0
        min_notional = 0.0
        if self.exchange is not None:
            try:
                self._ensure_markets()
                markets = getattr(self.exchange, "markets", None) or {}
                m = markets.get(symbol)
                if not m:
                    clean = _clean_symbol(symbol)
                    for k, v in markets.items():
                        if _clean_symbol(k) == clean:
                            m = v
                            break
                if isinstance(m, dict):
                    limits = m.get("limits") or {}
                    amt_min = (limits.get("amount") or {}).get("min")
                    cost_min = (limits.get("cost") or {}).get("min")
                    if amt_min is not None:
                        min_qty = float(amt_min)
                    if cost_min is not None:
                        min_notional = float(cost_min)
            except Exception:
                pass
        return min_qty, min_notional

    def _fmt_qty(self, symbol: str, qty: float) -> float:
        """Format order quantity according to exchange stepSize & minQty precision (returns 0.0 if below min)."""
        if qty is None or qty <= 0:
            return 0.0
        if self.exchange is not None:
            try:
                self._ensure_markets()
                min_qty, _ = self._get_market_limits(symbol)
                if min_qty > 0 and qty < min_qty:
                    return 0.0
                formatted = float(self.exchange.amount_to_precision(symbol, qty))
                if min_qty > 0 and formatted < min_qty:
                    return 0.0
                return formatted
            except Exception as exc:
                msg = str(exc).lower()
                if "invalid" in msg or "amount" in msg or "precision" in msg or "greater than" in msg:
                    logger.debug("amount_to_precision rejected sub-lot qty=%s for %s: %s", qty, symbol, exc)
                    return 0.0
                logger.warning("amount_to_precision failed for %s: %s", symbol, exc)
        return round(qty, 4)

    def _fmt_price(self, symbol: str, price: float) -> float:
        """Format order/trigger price according to exchange tickSize precision."""
        if self.exchange is not None:
            try:
                self._ensure_markets()
                return float(self.exchange.price_to_precision(symbol, price))
            except Exception as exc:
                logger.warning("price_to_precision failed for %s: %s", symbol, exc)
        return round(price, 4)

    # ------------------------------------------------------------------
    # Position sizing
    # ------------------------------------------------------------------

    def calc_position_size(
        self,
        entry: float,
        stop_loss: float,
        balance: float,
        risk_pct: float,
    ) -> float:
        risk_amount = balance * risk_pct
        price_risk = abs(entry - stop_loss)
        if price_risk == 0:
            return 0.0
        qty = risk_amount / price_risk
        return round(qty, 4)

    # ------------------------------------------------------------------
    # Exchange position & order reconciliation helpers
    # ------------------------------------------------------------------

    @_exchange_locked
    def get_position(self, symbol: str, direction: Optional[str] = None) -> Optional[dict]:
        """
        Query the current live Futures position on the exchange for *symbol*.
        When *direction* ('long'|'short') is given, matches only that side (essential in Hedge Mode).
        Returns:
            {"size": float (abs qty), "side": "long"|"short"|None, "entry_price": float}
            or None if exchange is unavailable / query failed.
        """
        if self.exchange is None or self.is_paper:
            return None
        try:
            self._ensure_markets()
            positions = self.exchange.fetch_positions([symbol])
            target_clean = _clean_symbol(symbol)
            want_side = str(direction).lower() if direction else None
            for p in positions or []:
                p_sym = _clean_symbol(p.get("symbol") or p.get("info", {}).get("symbol", ""))
                if p_sym != target_clean:
                    continue
                raw_amt = p.get("info", {}).get("positionAmt")
                if raw_amt is not None:
                    amt = float(raw_amt)
                else:
                    contracts = float(p.get("contracts") or 0.0)
                    side_s = str(p.get("side") or "").lower()
                    amt = -contracts if side_s == "short" else contracts
                if abs(amt) > 0:
                    pos_side = "long" if amt > 0 else "short"
                    if want_side and pos_side != want_side:
                        continue
                    return {
                        "size": abs(amt),
                        "side": pos_side,
                        "entry_price": float(p.get("entryPrice") or p.get("info", {}).get("entryPrice") or 0.0),
                    }
            return {"size": 0.0, "side": None, "entry_price": 0.0}
        except Exception as exc:
            logger.warning("get_position(%s) failed: %s", symbol, exc)
            return None

    def fetch_order_fill(self, symbol: str, order_id: Optional[str], is_stop: bool = False) -> Optional[dict]:
        """
        Fetch an order by exchange order_id to inspect fill status & average price.
        When *is_stop* is True, queries Binance Futures Algo Order API first ({"trigger": True}),
        falling back to regular order query for backward compatibility.
        """
        if self.exchange is None or not order_id:
            return None
        if is_stop:
            try:
                return self.exchange.fetch_order(order_id, symbol, {"trigger": True})
            except Exception as algo_exc:
                logger.debug("fetch_order(trigger=True, %s, %s) failed: %s", symbol, order_id, algo_exc)
        try:
            return self.exchange.fetch_order(order_id, symbol)
        except Exception as exc:
            logger.debug("fetch_order(%s, %s) failed: %s", symbol, order_id, exc)
            return None

    def _cancel_sl_order(self, symbol: str, sl_order_id: Optional[str]) -> bool:
        """
        Cancel a conditional STOP_MARKET order on Binance USD-M Futures.
        ccxt >= 4.5 routes STOP_MARKET orders through fapiPrivatePostAlgoOrder (returning algoId),
        so cancel_order MUST pass {"trigger": True} to hit fapiPrivateDeleteAlgoOrder.
        Falls back to standard cancel_order if needed.
        """
        if self.exchange is None or not sl_order_id:
            return False
        try:
            self.exchange.cancel_order(sl_order_id, symbol, {"trigger": True})
            return True
        except Exception as algo_exc:
            err_msg = str(algo_exc).lower()
            # If order was already filled/cancelled, treat as benign
            if "unknown order" in err_msg or "-2011" in err_msg:
                try:
                    self.exchange.cancel_order(sl_order_id, symbol)
                    return True
                except Exception:
                    pass
            logger.debug("_cancel_sl_order(%s, %s) failed: %s", symbol, sl_order_id, algo_exc)
            return False

    def _resolve_order_fee(self, symbol: str, order: Optional[dict]) -> float:
        """
        Extract USDT fee from order response, or query fetch_my_trades when Binance Futures
        RESULT response omits commission details.
        """
        direct_fee = _extract_usdt_fee(order)
        if direct_fee > 0 or self.exchange is None or not isinstance(order, dict):
            return direct_fee
        info = order.get("info") if isinstance(order.get("info"), dict) else {}
        order_id = info.get("actualOrderId") or order.get("id")
        if not order_id or not hasattr(self.exchange, "fetch_my_trades"):
            return 0.0
        try:
            trades = self.exchange.fetch_my_trades(symbol, limit=20, params={"orderId": order_id})
            if not isinstance(trades, list):
                return 0.0
            total = 0.0
            for t in trades:
                if not isinstance(t, dict):
                    continue
                if str(t.get("order") or "") and str(t.get("order")) != str(order_id):
                    continue
                total += _extract_usdt_fee(t)
            return max(0.0, total)
        except Exception as exc:
            logger.debug("fetch_my_trades fee lookup failed for %s (%s): %s", symbol, order_id, exc)
            return 0.0

    def _fetch_my_trades_paginated(
        self,
        symbol: str,
        since_ms: int,
        page_limit: int = _CLOSE_FILLS_PAGE_LIMIT,
        max_pages: int = _CLOSE_FILLS_MAX_PAGES,
    ) -> list:
        """
        Query Binance userTrades from *since_ms* up to now, paginating across both:
          - full pages (len(batch) >= page_limit) via fromId or timestamp cursor
          - Binance's 7-day startTime window cap when a position was held > 7 days
        If *max_pages* is exhausted before reaching recent trades, performs one final
        tail query (latest *page_limit* fills) so closing fills are not missed.
        """
        now_ms = int(time.time() * 1000)
        start_ms = max(0, int(since_ms))
        cursor_ms = start_ms
        from_id: Optional[int] = None
        all_fills: list = []
        seen_ids: set = set()
        highest_ts = -1
        truncated = False
        pages_limit = max(1, int(max_pages))
        limit = max(1, int(page_limit))

        def _append_batch(batch: list, min_ts: Optional[int]) -> tuple:
            added = 0
            batch_last_ts = -1
            batch_last_int_id: Optional[int] = None
            for t in batch:
                if not isinstance(t, dict):
                    continue
                info = t.get("info") if isinstance(t.get("info"), dict) else {}
                ts = int(t.get("timestamp") or info.get("time") or 0)
                if min_ts is not None and ts > 0 and ts < min_ts:
                    continue
                raw_id = t.get("id") if t.get("id") is not None else info.get("id")
                if raw_id is not None and str(raw_id) != "":
                    sid = str(raw_id)
                    if sid in seen_ids:
                        continue
                    seen_ids.add(sid)
                    try:
                        int_id = int(sid)
                        if batch_last_int_id is None or int_id > batch_last_int_id:
                            batch_last_int_id = int_id
                    except (TypeError, ValueError):
                        pass
                if ts > batch_last_ts:
                    batch_last_ts = ts
                all_fills.append(t)
                added += 1
            return added, batch_last_ts, batch_last_int_id

        for page_idx in range(pages_limit):
            try:
                if from_id is not None:
                    try:
                        batch = self.exchange.fetch_my_trades(
                            symbol, since=None, limit=limit, params={"fromId": from_id}
                        )
                    except TypeError:
                        # Fallback for simplified exchange wrappers/mocks without a params argument
                        from_id = None
                        if highest_ts >= cursor_ms:
                            cursor_ms = highest_ts + 1
                        batch = self.exchange.fetch_my_trades(
                            symbol, since=cursor_ms, limit=limit
                        )
                else:
                    batch = self.exchange.fetch_my_trades(
                        symbol, since=cursor_ms, limit=limit
                    )
            except Exception as exc:
                if all_fills:
                    logger.debug("fetch_position_close_fills(%s) pagination stopped on error: %s", symbol, exc)
                    break
                logger.debug("fetch_position_close_fills(%s) failed: %s", symbol, exc)
                return []

            if not isinstance(batch, list):
                break

            min_ts = cursor_ms if from_id is None else None
            added, batch_last_ts, batch_last_int_id = _append_batch(batch, min_ts)
            if batch_last_ts > highest_ts:
                highest_ts = batch_last_ts

            # Case 1: Full page — more trades may follow immediately
            if len(batch) >= limit:
                if added == 0:
                    break
                if page_idx == pages_limit - 1:
                    truncated = True
                    break
                if batch_last_int_id is not None and (from_id is None or batch_last_int_id >= from_id):
                    from_id = batch_last_int_id + 1
                    continue
                if batch_last_ts >= cursor_ms:
                    cursor_ms = batch_last_ts + 1
                    from_id = None
                    continue
                break

            # Case 2: Partial/empty page under fromId -> reached the end
            if from_id is not None:
                break

            # Case 3: Partial/empty page under startTime — if caller ignored since (stale repeat), stop
            if batch and added == 0:
                break

            # Binance Futures caps startTime queries to 7 days; advance window if open_time was > 7 days ago
            if now_ms - cursor_ms >= _BINANCE_TRADES_WINDOW_MS:
                next_cursor = cursor_ms + _BINANCE_TRADES_WINDOW_MS
                if next_cursor > now_ms:
                    break
                if page_idx == pages_limit - 1:
                    truncated = True
                    break
                cursor_ms = next_cursor
                continue

            break

        # If max_pages was exhausted before reaching present time, pull the latest tail so closing fills aren't missed
        if truncated:
            try:
                tail = self.exchange.fetch_my_trades(symbol, since=None, limit=limit)
                if isinstance(tail, list) and tail:
                    tail_min_ts = start_ms if seen_ids else max(start_ms, highest_ts + 1)
                    _append_batch(tail, tail_min_ts)
            except Exception as exc:
                logger.debug("fetch_position_close_fills(%s) tail fetch failed: %s", symbol, exc)

        return all_fills

    def fetch_position_close_fills(
        self,
        symbol: str,
        direction: str,
        open_time_ms: int,
        expected_qty: float = 0.0,
        *,
        strict_since: bool = False,
        skip_entry_fee: bool = False,
    ) -> Optional[dict]:
        """
        Query Binance userTrades since *open_time_ms* to obtain the exact closing fill(s):
          - weighted average exit_price
          - exact sum of realizedPnl (gross PnL reported by Binance; None if all matched fills report 0)
          - exact exit_fee (USDT commission on closing fills)
          - recovered entry_fee (USDT commission on opening fills near open_time_ms, if missed at entry)
        When *strict_since* is True (e.g. second-leg close after tp_half), only fills strictly
        after *open_time_ms* are matched so the earlier partial-close fill is never double-counted.
        """
        if self.exchange is None or self.is_paper or not hasattr(self.exchange, "fetch_my_trades"):
            return None
        close_side = "sell" if str(direction or "").lower() == "long" else "buy"
        open_side = "buy" if close_side == "sell" else "sell"
        since_ms = max(0, int(open_time_ms) + 1) if strict_since else max(0, int(open_time_ms) - 10_000)
        fills = self._fetch_my_trades_paginated(symbol, since_ms)
        if not fills:
            return None

        close_qty_sum = 0.0
        close_notional_sum = 0.0
        close_realized_sum = 0.0
        has_nonzero_realized_pnl = False
        close_fee_sum = 0.0
        entry_fee_sum = 0.0

        # Collect matching fills from newest to oldest so we match the closing leg of THIS trade
        close_fills = []
        for t in fills:
            if not isinstance(t, dict):
                continue
            ts = int(t.get("timestamp") or (t.get("info") or {}).get("time") or 0)
            side = str(t.get("side") or (t.get("info") or {}).get("side") or "").lower()
            info = t.get("info") if isinstance(t.get("info"), dict) else {}
            rpnl = float(info.get("realizedPnl") or 0.0)
            if not skip_entry_fee and side == open_side and abs(ts - int(open_time_ms)) <= 45_000 and rpnl == 0.0:
                entry_fee_sum += _extract_usdt_fee(t)
            elif side == close_side:
                if strict_since:
                    if ts > int(open_time_ms):
                        close_fills.append(t)
                elif ts >= int(open_time_ms) - 5_000 and (rpnl != 0.0 or ts > int(open_time_ms) + 1_000):
                    close_fills.append(t)

        if not close_fills:
            return None

        # Walk from latest close fill backwards up to expected_qty (if provided) so earlier unrelated trades aren't mixed
        def _fill_sort_key(x: dict) -> tuple:
            info_x = x.get("info") if isinstance(x.get("info"), dict) else {}
            ts_x = int(x.get("timestamp") or info_x.get("time") or 0)
            raw_id_x = x.get("id") if x.get("id") is not None else info_x.get("id")
            id_x = int(raw_id_x) if str(raw_id_x or "").isdigit() else 0
            return (ts_x, id_x)

        close_fills.sort(key=_fill_sort_key, reverse=True)
        is_liquidation = False
        for t in close_fills:
            qty = float(t.get("amount") or (t.get("info") or {}).get("qty") or 0.0)
            px = float(t.get("price") or (t.get("info") or {}).get("price") or 0.0)
            info = t.get("info") if isinstance(t.get("info"), dict) else {}
            rpnl = float(info.get("realizedPnl") or 0.0)
            if qty <= 0 or px <= 0:
                continue
            coid = str(t.get("clientOrderId") or info.get("clientOrderId") or "").lower()
            otype = str(t.get("type") or info.get("type") or "").lower()
            if coid.startswith("autoclose-") or "liquidation" in otype or bool(info.get("isLiquidation")):
                is_liquidation = True
            close_qty_sum += qty
            close_notional_sum += qty * px
            close_realized_sum += rpnl
            if rpnl != 0.0:
                has_nonzero_realized_pnl = True
            close_fee_sum += _extract_usdt_fee(t)
            if expected_qty > 0 and close_qty_sum >= expected_qty * 0.999:
                break

        if close_qty_sum <= 0:
            return None
        return {
            "exit_price": round(close_notional_sum / close_qty_sum, 6),
            "realized_pnl": round(close_realized_sum, 6) if has_nonzero_realized_pnl else None,
            "exit_fee": round(close_fee_sum, 6),
            "entry_fee": round(entry_fee_sum, 6),
            "filled_qty": round(close_qty_sum, 6),
            "is_liquidation": is_liquidation,
        }

    def _reconcile_order_by_client_id(self, symbol: str, client_order_id: str) -> Optional[dict]:
        """Check whether a timed-out entry order actually reached & filled on Binance."""
        if self.exchange is None:
            return None
        try:
            order = self.exchange.fetch_order(None, symbol, {"origClientOrderId": client_order_id})
            if isinstance(order, dict) and float(order.get("filled") or 0.0) > 0:
                return order
        except Exception as exc:
            logger.debug("Reconcile by origClientOrderId=%s failed: %s", client_order_id, exc)
        return None

    def _cancel_all_open_sl_orders(self, symbol: str, direction: Optional[str] = None) -> None:
        """Best-effort cleanup of any residual closing/reduceOnly trigger orders for *symbol* after position close."""
        if self.exchange is None or not hasattr(self.exchange, "fetch_open_orders"):
            return
        try:
            open_trig = self.exchange.fetch_open_orders(symbol, params={"trigger": True})
            if not isinstance(open_trig, list):
                return
            want_pos_side = self._position_side_param(direction) if direction else None
            for od in open_trig:
                if not isinstance(od, dict):
                    continue
                oid = od.get("id")
                info = od.get("info") if isinstance(od.get("info"), dict) else {}
                pos_side = str(info.get("positionSide") or "").upper()
                ord_side = str(od.get("side") or info.get("side") or "").lower()
                if want_pos_side and pos_side in ("LONG", "SHORT") and pos_side != want_pos_side:
                    continue
                is_reduce = bool(od.get("reduceOnly") or str(info.get("reduceOnly", "")).lower() == "true")
                is_hedge_close = (pos_side == "LONG" and ord_side == "sell") or (
                    pos_side == "SHORT" and ord_side == "buy"
                )
                if oid and (is_reduce or is_hedge_close):
                    self._cancel_sl_order(symbol, str(oid))
        except Exception as exc:
            logger.debug("_cancel_all_open_sl_orders(%s) skipped: %s", symbol, exc)

    def _place_sl_order(self, symbol: str, direction: str, qty: float, stop_loss: float) -> Optional[dict]:
        """Place a protective STOP_MARKET order (supports both One-way and Hedge Mode) with one retry."""
        sl_side = "sell" if direction == "long" else "buy"
        sl_price = self._fmt_price(symbol, stop_loss)
        sl_qty = self._fmt_qty(symbol, qty)
        last_exc = None
        for attempt in range(2):
            mode_used = self._is_hedge_mode()
            sl_params = self._sl_params(direction, sl_price)
            try:
                return self.exchange.create_order(symbol, "stop_market", sl_side, sl_qty, None, sl_params)
            except Exception as exc:
                last_exc = exc
                if self._is_position_mode_error(exc) and self._is_hedge_mode(refresh=True) != mode_used:
                    logger.warning("[LIVE] Position mode changed while placing SL for %s; retrying with refreshed mode", symbol)
                    continue
                logger.warning(
                    "SL order attempt %d/2 failed for %s (stopPrice=%s): %s",
                    attempt + 1, symbol, sl_price, exc,
                )
                if attempt == 0:
                    time.sleep(0.5)
        if last_exc:
            raise last_exc
        return None

    def _emergency_close(self, symbol: str, direction: str, qty: float) -> None:
        """Immediately market-close a position when protective SL placement fails."""
        with self._exchange_lock:
            close_qty = self._fmt_qty(symbol, qty)
            if close_qty <= 0:
                close_qty = round(qty, 4)
            try:
                self._submit_close_order(symbol, direction, close_qty)
                logger.warning("[LIVE] Emergency market-closed %s %s qty=%s after SL failure", direction, symbol, close_qty)
            except Exception as exc:
                logger.critical(
                    "[LIVE] CRITICAL: Emergency close FAILED for %s %s qty=%s! Manual intervention required! Error: %s",
                    direction, symbol, close_qty, exc,
                )

    def update_stop_loss(
        self,
        symbol: str,
        direction: str,
        new_sl: float,
        qty: float,
        old_sl_order_id: Optional[str] = None,
    ) -> dict:
        """
        Safely move the exchange stop-loss order (live mode).
        Places the NEW stop-loss order FIRST, and only cancels the old order after
        the new one is confirmed on the exchange (zero unprotected window).
        """
        if self.is_paper or self.exchange is None:
            return {"updated": True, "sl_order_id": old_sl_order_id, "stop_loss": new_sl}

        with self._exchange_lock:
            formatted_sl = self._fmt_price(symbol, new_sl)
            try:
                new_order = self._place_sl_order(symbol, direction, qty, formatted_sl)
                new_id = new_order.get("id") if isinstance(new_order, dict) else None
            except Exception as exc:
                logger.warning("update_stop_loss: failed to place new SL %s for %s (keeping old SL %s): %s",
                               formatted_sl, symbol, old_sl_order_id, exc)
                return {"updated": False, "sl_order_id": old_sl_order_id, "stop_loss": formatted_sl, "error": str(exc)}

            if old_sl_order_id and old_sl_order_id != new_id:
                if not self._cancel_sl_order(symbol, old_sl_order_id):
                    logger.warning(
                        "update_stop_loss: new SL %s placed, failed to cancel old SL %s",
                        new_id, old_sl_order_id,
                    )

            logger.info("[LIVE] Updated SL for %s (%s) -> %s (order_id=%s)", symbol, direction, formatted_sl, new_id)
            return {"updated": True, "sl_order_id": new_id, "stop_loss": formatted_sl}

    # ------------------------------------------------------------------
    # Open positions
    # ------------------------------------------------------------------

    def _open_live_position(
        self,
        symbol: str,
        direction: str,
        entry: float,
        stop_loss: float,
        take_profit: float,
        qty: float,
    ) -> dict:
        if self.exchange is None:
            raise RuntimeError("Live exchange instance is not initialized")

        with self._exchange_lock:
            formatted_qty = self._fmt_qty(symbol, qty)
            formatted_sl = self._fmt_price(symbol, stop_loss)
            if formatted_qty <= 0:
                raise ValueError(f"Formatted quantity for {symbol} is <= 0 (raw={qty})")

            _, min_notional = self._get_market_limits(symbol)
            est_notional = formatted_qty * float(entry or 0.0)
            if min_notional > 0 and est_notional > 0 and est_notional < min_notional:
                raise ValueError(
                    f"Order notional {est_notional:.2f} USDT for {symbol} is below exchange min_notional {min_notional:.2f} USDT"
                )

            client_oid = _make_client_order_id("op", symbol)
            mode_used = self._is_hedge_mode()
            entry_params = self._entry_params(direction, client_oid)
            order = None
            try:
                if direction == "long":
                    order = self.exchange.create_market_buy_order(symbol, formatted_qty, entry_params)
                else:
                    order = self.exchange.create_market_sell_order(symbol, formatted_qty, entry_params)
            except Exception as exc:
                if self._is_position_mode_error(exc):
                    new_mode = self._is_hedge_mode(refresh=True)
                    if new_mode != mode_used:
                        logger.warning(
                            "[LIVE] Position mode mismatch (-4061) for %s; refreshed hedge_mode=%s, retrying entry...",
                            symbol, new_mode,
                        )
                        client_oid = _make_client_order_id("op", symbol)
                        entry_params = self._entry_params(direction, client_oid)
                        try:
                            if direction == "long":
                                order = self.exchange.create_market_buy_order(symbol, formatted_qty, entry_params)
                            else:
                                order = self.exchange.create_market_sell_order(symbol, formatted_qty, entry_params)
                        except Exception as retry_exc:
                            exc = retry_exc
                if order is None:
                    err_s = str(exc)
                    deterministic_reject = any(code in err_s for code in ("-4164", "-2019", "-1111", "-4003", "-2021"))
                    if deterministic_reject:
                        logger.warning("Entry order deterministically rejected for %s: %s", symbol, exc)
                        raise exc
                    logger.warning("Entry order error for %s (cid=%s): %s. Reconciling...", symbol, client_oid, exc)
                    order = self._reconcile_order_by_client_id(symbol, client_oid)
                    if order is None:
                        logger.error("open_%s confirmed not filled for %s: %s", direction, symbol, exc)
                        raise exc

        filled_qty = float(order.get("filled") or formatted_qty)
        if filled_qty <= 0:
            raise RuntimeError(f"Entry order for {symbol} returned filled=0")
        fill_price = float(order.get("average") or order.get("price") or entry)
        entry_fee = self._resolve_order_fee(symbol, order)

        # A3-T2: Recalibrate formatted_sl against actual fill_price so favorable wicks never trigger
        # Binance -2021 immediate-trigger rejection and adverse slippage never blows past risk tolerance.
        orig_dist_pct = (abs(entry - stop_loss) / entry) if entry > 0 else 0.0045
        safe_dist_pct = max(0.003, orig_dist_pct)
        max_allow_dist_pct = max(orig_dist_pct * 1.35, orig_dist_pct + 0.002)
        if direction == "long":
            cur_dist_pct = (fill_price - formatted_sl) / fill_price if fill_price > 0 else 0.0
            if formatted_sl >= fill_price * 0.9975 or cur_dist_pct > max_allow_dist_pct:
                recal = self._fmt_price(symbol, fill_price * (1.0 - safe_dist_pct))
                logger.info(
                    "[LIVE] Recalibrated long SL for %s from %s -> %s based on fill_price=%s",
                    symbol, formatted_sl, recal, fill_price,
                )
                formatted_sl = recal
        else:
            cur_dist_pct = (formatted_sl - fill_price) / fill_price if fill_price > 0 else 0.0
            if formatted_sl <= fill_price * 1.0025 or cur_dist_pct > max_allow_dist_pct:
                recal = self._fmt_price(symbol, fill_price * (1.0 + safe_dist_pct))
                logger.info(
                    "[LIVE] Recalibrated short SL for %s from %s -> %s based on fill_price=%s",
                    symbol, formatted_sl, recal, fill_price,
                )
                formatted_sl = recal

        # Place protective SL order; if it fails, immediately close the position!
        try:
            sl_order = self._place_sl_order(symbol, direction, filled_qty, formatted_sl)
            sl_order_id = sl_order.get("id") if isinstance(sl_order, dict) else None
        except Exception as sl_exc:
            logger.error(
                "[LIVE] Protective SL placement failed for %s after fill (qty=%s @ %s): %s. "
                "Triggering emergency market close!",
                symbol, filled_qty, fill_price, sl_exc,
            )
            self._emergency_close(symbol, direction, filled_qty)
            raise RuntimeError(f"保护性止损单挂单失败，已自动紧急平仓 {symbol}: {sl_exc}") from sl_exc

        logger.info(
            "[LIVE] Opened %s %s qty=%s @ %s SL=%s (oid=%s sl_oid=%s)",
            direction, symbol, filled_qty, fill_price, formatted_sl, order.get("id"), sl_order_id,
        )
        return {
            "symbol": symbol,
            "direction": direction,
            "entry_price": fill_price,
            "stop_loss": formatted_sl,
            "take_profit": take_profit,
            "quantity": filled_qty,
            "status": "open",
            "is_paper": False,
            "open_time": datetime.now(timezone.utc),
            "exchange_order_id": order.get("id"),
            "sl_order_id": sl_order_id,
            "entry_fee": entry_fee,
        }

    def open_long(
        self,
        symbol: str,
        entry: float,
        stop_loss: float,
        take_profit: float,
        qty: float,
        is_paper: bool = False,
    ) -> dict:
        if is_paper:
            fill_price = round(entry * (1.0 + DEFAULT_SLIPPAGE_RATE), 6)
            entry_fee = round(fill_price * qty * DEFAULT_FEE_RATE, 6)
            logger.info("[PAPER] Open long %s qty=%s @ %s SL=%s TP=%s fee=%.4f", symbol, qty, fill_price, stop_loss, take_profit, entry_fee)
            return {
                "symbol": symbol,
                "direction": "long",
                "entry_price": fill_price,
                "stop_loss": stop_loss,
                "take_profit": take_profit,
                "quantity": qty,
                "status": "open",
                "is_paper": True,
                "open_time": datetime.now(timezone.utc),
                "entry_fee": entry_fee,
            }
        return self._open_live_position(symbol, "long", entry, stop_loss, take_profit, qty)

    def open_short(
        self,
        symbol: str,
        entry: float,
        stop_loss: float,
        take_profit: float,
        qty: float,
        is_paper: bool = False,
    ) -> dict:
        if is_paper:
            fill_price = round(entry * (1.0 - DEFAULT_SLIPPAGE_RATE), 6)
            entry_fee = round(fill_price * qty * DEFAULT_FEE_RATE, 6)
            logger.info("[PAPER] Open short %s qty=%s @ %s SL=%s TP=%s fee=%.4f", symbol, qty, fill_price, stop_loss, take_profit, entry_fee)
            return {
                "symbol": symbol,
                "direction": "short",
                "entry_price": fill_price,
                "stop_loss": stop_loss,
                "take_profit": take_profit,
                "quantity": qty,
                "status": "open",
                "is_paper": True,
                "open_time": datetime.now(timezone.utc),
                "entry_fee": entry_fee,
            }
        return self._open_live_position(symbol, "short", entry, stop_loss, take_profit, qty)

    # ------------------------------------------------------------------
    # Close positions
    # ------------------------------------------------------------------

    @_exchange_locked
    def close_position(self, trade: dict, exit_price: float, reason: str) -> dict:
        """
        Close an open position and calculate realized P&L.
        In live mode:
          - Checks exchange position first; if already closed (e.g. SL filled on exchange),
            records actual SL fill price instead of looping on reduceOnly rejections.
          - Otherwise submits reduceOnly market close BEFORE cancelling SL (with fallback
            to cancel+close+re-arm SL on failure) and uses actual average fill price.
        """
        entry = float(trade["entry_price"])
        qty = float(trade["quantity"])
        direction = trade["direction"]
        symbol = trade["symbol"]
        actual_exit_price = float(exit_price)
        exit_fee = 0.0
        entry_fee = float(trade.get("entry_fee") or 0.0)
        exact_realized_pnl: Optional[float] = None
        already_closed_on_exchange = False
        sl_triggered = False
        has_close_evidence = True
        is_liquidation = False

        open_time_raw = trade.get("open_time")
        open_time_ms = 0
        if isinstance(open_time_raw, datetime):
            ot = open_time_raw if open_time_raw.tzinfo is not None else open_time_raw.replace(tzinfo=timezone.utc)
            open_time_ms = int(ot.timestamp() * 1000)
        elif isinstance(open_time_raw, (int, float)) and open_time_raw > 0:
            open_time_ms = int(open_time_raw if open_time_raw > 1e12 else open_time_raw * 1000)

        if trade.get("is_paper"):
            if reason != "manual":
                actual_exit_price = (
                    round(actual_exit_price * (1.0 - DEFAULT_SLIPPAGE_RATE), 6)
                    if direction == "long"
                    else round(actual_exit_price * (1.0 + DEFAULT_SLIPPAGE_RATE), 6)
                )
            exit_fee = round(actual_exit_price * qty * DEFAULT_FEE_RATE, 6)
        elif self.exchange is not None:
            sl_order_id = trade.get("sl_order_id")

            # 1. Check whether exchange already closed the position (e.g. SL triggered)
            pos_info = self.get_position(symbol, direction=direction)
            if pos_info is not None and pos_info["size"] == 0.0:
                already_closed_on_exchange = True
                has_close_evidence = False
                logger.info("[LIVE] Position %s already closed on exchange; syncing locally.", symbol)
                sl_order = self.fetch_order_fill(symbol, sl_order_id, is_stop=True)
                if isinstance(sl_order, dict):
                    status_s = str(sl_order.get("status") or "").lower()
                    if status_s in {"closed", "filled", "triggered"}:
                        sl_triggered = True
                        has_close_evidence = True
                    avg = float(sl_order.get("average") or sl_order.get("price") or 0.0)
                    if avg > 0:
                        actual_exit_price = avg
                    exit_fee = self._resolve_order_fee(symbol, sl_order)
                if open_time_ms > 0:
                    fill_summary = self.fetch_position_close_fills(
                        symbol,
                        direction,
                        open_time_ms,
                        expected_qty=qty,
                        strict_since=bool(trade.get("strict_close_since")),
                        skip_entry_fee=bool(trade.get("skip_entry_fee_recovery")),
                    )
                    if fill_summary:
                        if float(fill_summary.get("filled_qty") or 0.0) > 0:
                            has_close_evidence = True
                        if fill_summary.get("is_liquidation"):
                            is_liquidation = True
                        if fill_summary.get("exit_price", 0.0) > 0:
                            actual_exit_price = float(fill_summary["exit_price"])
                        if fill_summary.get("exit_fee", 0.0) > 0:
                            exit_fee = float(fill_summary["exit_fee"])
                        if entry_fee <= 0 and fill_summary.get("entry_fee", 0.0) > 0:
                            entry_fee = float(fill_summary["entry_fee"])
                        if fill_summary.get("realized_pnl") is not None:
                            exact_realized_pnl = float(fill_summary["realized_pnl"])
            else:
                if pos_info and pos_info["size"] > 0:
                    qty = float(pos_info["size"])
                close_qty = self._fmt_qty(symbol, qty)
                close_order = None
                try:
                    # Submit closing market order while SL is still active (no unprotected gap)
                    close_order = self._submit_close_order(symbol, direction, close_qty)
                except Exception as first_exc:
                    # Some account modes reject reduceOnly market when a reduceOnly SL occupies full qty.
                    # Cancel SL, retry close, and RE-ARM SL immediately if close still fails!
                    if sl_order_id:
                        logger.warning(
                            "Direct close failed for %s (%s); cancelling SL %s and retrying...",
                            symbol, first_exc, sl_order_id,
                        )
                        self._cancel_sl_order(symbol, sl_order_id)
                        try:
                            close_order = self._submit_close_order(symbol, direction, close_qty)
                        except Exception as second_exc:
                            # Re-arm stop loss so the position is never left unprotected & propagate new sl_order_id
                            if trade.get("stop_loss"):
                                try:
                                    rearmed = self._place_sl_order(
                                        symbol, direction, close_qty, float(trade["stop_loss"])
                                    )
                                    rearmed_id = rearmed.get("id") if isinstance(rearmed, dict) else None
                                    if rearmed_id:
                                        trade["sl_order_id"] = rearmed_id
                                        setattr(second_exc, "rearmed_sl_order_id", rearmed_id)
                                    logger.warning("Re-armed SL (%s) for %s after close failure", rearmed_id, symbol)
                                except Exception as rearm_exc:
                                    logger.critical("Failed to re-arm SL for %s: %s", symbol, rearm_exc)
                            raise second_exc
                    else:
                        raise first_exc

                if isinstance(close_order, dict):
                    avg = float(close_order.get("average") or close_order.get("price") or 0.0)
                    if avg > 0:
                        actual_exit_price = avg
                    exit_fee = self._resolve_order_fee(symbol, close_order)
                if open_time_ms > 0 and (exit_fee <= 0 or (entry_fee <= 0 and not trade.get("skip_entry_fee_recovery"))):
                    fill_summary = self.fetch_position_close_fills(
                        symbol,
                        direction,
                        open_time_ms,
                        expected_qty=qty,
                        strict_since=bool(trade.get("strict_close_since")),
                        skip_entry_fee=bool(trade.get("skip_entry_fee_recovery")),
                    )
                    if fill_summary:
                        if fill_summary.get("exit_price", 0.0) > 0:
                            actual_exit_price = float(fill_summary["exit_price"])
                        if exit_fee <= 0 and fill_summary.get("exit_fee", 0.0) > 0:
                            exit_fee = float(fill_summary["exit_fee"])
                        if entry_fee <= 0 and fill_summary.get("entry_fee", 0.0) > 0:
                            entry_fee = float(fill_summary["entry_fee"])
                        if fill_summary.get("realized_pnl") is not None:
                            exact_realized_pnl = float(fill_summary["realized_pnl"])

            # 2. Clean up resting SL order(s) after position is closed (prevents -4045 stop order accumulation)
            if sl_order_id:
                self._cancel_sl_order(symbol, sl_order_id)
            self._cancel_all_open_sl_orders(symbol, direction=direction)

        if exact_realized_pnl is not None:
            gross_pnl = exact_realized_pnl
        elif direction == "long":
            gross_pnl = (actual_exit_price - entry) * qty
        else:
            gross_pnl = (entry - actual_exit_price) * qty

        pnl = gross_pnl - entry_fee - exit_fee
        notional = entry * qty
        pnl_pct = (pnl / notional * 100.0) if notional > 0 else 0.0

        if already_closed_on_exchange:
            if sl_triggered and reason in {"stop_loss", "trailing_stop", "profit_lock_stop", "breakeven_stop"}:
                final_close_reason = reason
            elif sl_triggered:
                final_close_reason = "trailing_stop" if trade.get("trailing_active") else "stop_loss"
            elif is_liquidation:
                final_close_reason = "liquidation"
            else:
                final_close_reason = "exchange_closed"
        else:
            final_close_reason = reason

        trade["exit_price"] = actual_exit_price
        trade["pnl"] = round(pnl, 4)
        trade["pnl_pct"] = round(pnl_pct, 4)
        trade["fee"] = round(entry_fee + exit_fee, 6)
        if exact_realized_pnl is not None:
            trade["realized_pnl"] = round(exact_realized_pnl, 6)
        trade["close_time"] = datetime.now(timezone.utc)
        trade["close_reason"] = final_close_reason
        trade["status"] = "closed"
        trade["already_closed_on_exchange"] = already_closed_on_exchange
        trade["has_close_evidence"] = has_close_evidence
        trade["is_liquidation"] = is_liquidation

        logger.info(
            "[%s] Closed %s %s @ %s PNL=%.4f (%.2f%%) reason=%s",
            "PAPER" if trade.get("is_paper") else "LIVE",
            direction, symbol, actual_exit_price, pnl, pnl_pct, trade["close_reason"],
        )
        return trade

    @_exchange_locked
    def partial_close_position(
        self,
        trade: dict,
        close_ratio: float,
        new_sl: Optional[float],
        fallback_price: float,
    ) -> dict:
        """
        Partially market-close *close_ratio* (e.g. 0.5) of an open live position and move
        the protective STOP_MARKET order for the remaining quantity to *new_sl* (e.g. breakeven).
        Never leaves the remaining contracts without a protective SL on the exchange.
        """
        symbol = trade["symbol"]
        direction = trade.get("direction", "long")
        orig_sl = float(trade["stop_loss"])
        target_sl = float(new_sl) if (new_sl is not None and new_sl > 0) else orig_sl
        sl_order_id = trade.get("sl_order_id")

        if trade.get("is_paper") or self.is_paper or self.exchange is None:
            live_qty = float(trade["quantity"])
            closed_qty = live_qty * float(close_ratio)
            rem_qty = max(0.0, live_qty - closed_qty)
            fee = round(fallback_price * closed_qty * DEFAULT_FEE_RATE, 6)
            return {
                "already_closed_on_exchange": False,
                "closed_qty": closed_qty,
                "remaining_qty": rem_qty,
                "fill_price": float(fallback_price),
                "fee": fee,
                "sl_order_id": sl_order_id,
                "stop_loss": target_sl,
                "sl_updated": True,
            }

        with self._exchange_lock:
            pos_info = self.get_position(symbol, direction=direction)
            if pos_info is not None and pos_info["size"] == 0.0:
                return {"already_closed_on_exchange": True}

            live_qty = float(pos_info["size"]) if (pos_info and pos_info["size"] > 0) else float(trade["quantity"])
            part_qty = self._fmt_qty(symbol, live_qty * float(close_ratio))
            rem_qty = self._fmt_qty(symbol, max(0.0, live_qty - part_qty))

            # Edge case: position is a single minimum lot and cannot be split in half -> still move SL to breakeven
            if part_qty <= 0 or rem_qty <= 0:
                sl_res = self.update_stop_loss(
                    symbol, direction, target_sl, live_qty, old_sl_order_id=sl_order_id
                )
                return {
                    "already_closed_on_exchange": False,
                    "unsplittable": True,
                    "closed_qty": 0.0,
                    "remaining_qty": live_qty,
                    "fill_price": float(fallback_price),
                    "fee": 0.0,
                    "sl_order_id": sl_res.get("sl_order_id", sl_order_id),
                    "stop_loss": float(sl_res.get("stop_loss") or (target_sl if sl_res.get("updated") else orig_sl)),
                    "sl_updated": bool(sl_res.get("updated")),
                }

        part_order = None
        sl_cancelled_for_retry = False
        try:
            part_order = self._submit_close_order(symbol, direction, part_qty)
        except Exception as first_exc:
            if sl_order_id:
                logger.warning(
                    "Partial close failed for %s (%s); cancelling SL %s and retrying...",
                    symbol, first_exc, sl_order_id,
                )
                self._cancel_sl_order(symbol, sl_order_id)
                sl_cancelled_for_retry = True
                try:
                    part_order = self._submit_close_order(symbol, direction, part_qty)
                except Exception as second_exc:
                    try:
                        rearmed = self._place_sl_order(symbol, direction, live_qty, orig_sl)
                        rearmed_id = rearmed.get("id") if isinstance(rearmed, dict) else None
                        if rearmed_id:
                            setattr(second_exc, "rearmed_sl_order_id", rearmed_id)
                    except Exception as rearm_exc:
                        logger.critical("Failed to re-arm SL for %s after partial close failure: %s", symbol, rearm_exc)
                    raise second_exc
            else:
                raise first_exc

        filled_part = float(part_order.get("filled") or part_qty) if isinstance(part_order, dict) else part_qty
        if filled_part <= 0:
            filled_part = part_qty
        rem_qty = self._fmt_qty(symbol, max(0.0, live_qty - filled_part))
        fill_price = (
            float(part_order.get("average") or part_order.get("price") or fallback_price)
            if isinstance(part_order, dict)
            else float(fallback_price)
        )
        if fill_price <= 0:
            fill_price = float(fallback_price)
        part_fee = self._resolve_order_fee(symbol, part_order)

        active_old_sl_id = None if sl_cancelled_for_retry else sl_order_id
        final_sl = orig_sl
        final_sl_id = active_old_sl_id
        sl_updated = False

        if rem_qty > 0:
            sl_res = self.update_stop_loss(
                symbol, direction, target_sl, rem_qty, old_sl_order_id=active_old_sl_id
            )
            if sl_res.get("updated"):
                final_sl = float(sl_res.get("stop_loss") or target_sl)
                final_sl_id = sl_res.get("sl_order_id")
                sl_updated = True
            elif sl_cancelled_for_retry:
                # Old SL was cancelled during retry and breakeven SL failed -> restore original SL or emergency close
                try:
                    fallback_sl_order = self._place_sl_order(symbol, direction, rem_qty, orig_sl)
                    final_sl_id = fallback_sl_order.get("id") if isinstance(fallback_sl_order, dict) else None
                    final_sl = orig_sl
                except Exception as sl_exc:
                    logger.error(
                        "[LIVE] Failed to restore SL after partial close for %s (%s); emergency closing remaining %s!",
                        symbol, sl_exc, rem_qty,
                    )
                    self._emergency_close(symbol, direction, rem_qty)
                    rem_qty = 0.0
                    final_sl_id = None
        else:
            if active_old_sl_id:
                self._cancel_sl_order(symbol, active_old_sl_id)
            self._cancel_all_open_sl_orders(symbol, direction=direction)
            final_sl_id = None
            sl_updated = True

        logger.info(
            "[LIVE] Partial closed %s %s closed_qty=%s @ %s rem_qty=%s new_SL=%s (sl_oid=%s sl_updated=%s)",
            direction, symbol, filled_part, fill_price, rem_qty, final_sl, final_sl_id, sl_updated,
        )
        return {
            "already_closed_on_exchange": False,
            "closed_qty": filled_part,
            "remaining_qty": rem_qty,
            "fill_price": fill_price,
            "fee": round(part_fee, 6),
            "sl_order_id": final_sl_id,
            "stop_loss": final_sl,
            "sl_updated": sl_updated,
        }

    @_exchange_locked
    def verify_or_repair_sl_order(
        self,
        symbol: str,
        direction: str,
        expected_qty: float,
        expected_sl: float,
        sl_order_id: Optional[str],
    ) -> dict:
        """
        Inspect the exchange STOP_MARKET order and re-place it if missing, not open,
        or mismatched in quantity / trigger price (e.g. after a partial close where SL update failed).
        """
        if self.is_paper or self.exchange is None:
            return {"healthy": True, "repaired": False, "sl_order_id": sl_order_id, "stop_loss": expected_sl}

        fmt_qty = self._fmt_qty(symbol, expected_qty)
        fmt_sl = self._fmt_price(symbol, expected_sl)
        if fmt_qty <= 0 or fmt_sl <= 0:
            return {"healthy": True, "repaired": False, "sl_order_id": sl_order_id, "stop_loss": expected_sl}

        if sl_order_id:
            od = self.fetch_order_fill(symbol, sl_order_id, is_stop=True)
            if isinstance(od, dict):
                info = od.get("info") if isinstance(od.get("info"), dict) else {}
                status_s = str(od.get("status") or info.get("algoStatus") or info.get("status") or "").lower()
                raw_q = od.get("amount") or od.get("qty") or info.get("origQty") or info.get("quantity") or 0.0
                raw_p = od.get("stopPrice") or info.get("triggerPrice") or info.get("stopPrice") or 0.0
                try:
                    od_qty = float(raw_q)
                    od_sl = float(raw_p)
                except (TypeError, ValueError):
                    od_qty, od_sl = 0.0, 0.0

                status_ok = status_s in {"open", "new", "untouched", "working"}
                qty_ok = od_qty > 0 and abs(od_qty - fmt_qty) <= max(1e-8, fmt_qty * 0.02)
                sl_ok = od_sl > 0 and abs(od_sl - fmt_sl) <= max(1e-8, fmt_sl * 0.003)
                if status_ok and qty_ok and sl_ok:
                    return {"healthy": True, "repaired": False, "sl_order_id": sl_order_id, "stop_loss": fmt_sl}

        upd = self.update_stop_loss(symbol, direction, fmt_sl, fmt_qty, old_sl_order_id=sl_order_id)
        if upd.get("updated"):
            return {
                "healthy": True,
                "repaired": True,
                "sl_order_id": upd.get("sl_order_id"),
                "stop_loss": float(upd.get("stop_loss") or fmt_sl),
            }
        return {
            "healthy": False,
            "repaired": False,
            "sl_order_id": sl_order_id,
            "stop_loss": fmt_sl,
            "error": upd.get("error"),
        }

    # ------------------------------------------------------------------
    # Leverage & Account helpers
    # ------------------------------------------------------------------

    def set_margin_mode(self, symbol: str, margin_mode: str = "isolated") -> bool:
        if self.exchange is None:
            return False
        sym_key = _clean_symbol(symbol)
        mode_norm = str(margin_mode or "isolated").strip().lower()
        if self._applied_margin_mode.get(sym_key) == mode_norm:
            return True
        fn = getattr(self.exchange, "set_margin_mode", None)
        if not callable(fn):
            return False
        try:
            fn(mode_norm, symbol)
            self._applied_margin_mode[sym_key] = mode_norm
            logger.info("Margin mode set to %s for %s", mode_norm.upper(), symbol)
            return True
        except Exception as exc:
            err_l = str(exc).lower()
            if "no need to change" in err_l or "-4046" in err_l:
                self._applied_margin_mode[sym_key] = mode_norm
                return True
            logger.warning("set_margin_mode(%s) failed for %s: %s", mode_norm, symbol, exc)
            return False

    def set_leverage(self, symbol: str, leverage: int) -> bool:
        if self.exchange is None:
            return False
        sym_key = _clean_symbol(symbol)
        lev_int = int(leverage)
        if self._applied_leverage.get(sym_key) == lev_int:
            return True
        try:
            self.exchange.set_leverage(lev_int, symbol)
            self._applied_leverage[sym_key] = lev_int
            logger.info("Leverage set to %dx for %s", lev_int, symbol)
            return True
        except Exception as exc:
            err_l = str(exc).lower()
            if "no need to change leverage" in err_l or "-4046" in err_l:
                self._applied_leverage[sym_key] = lev_int
                return True
            logger.warning("set_leverage failed for %s: %s", symbol, exc)
            return False

    def get_balance(self) -> Optional[float]:
        if self.exchange is None:
            return None
        try:
            balance = self.exchange.fetch_balance()
            usdt = balance.get("USDT") if isinstance(balance, dict) else None
            if isinstance(usdt, dict):
                return float(usdt.get("total") if usdt.get("total") is not None else usdt.get("free", 0.0))
            return float(balance["USDT"]["free"])
        except Exception as exc:
            logger.warning("get_balance failed: %s", exc)
            return None

    @_exchange_locked
    def open_trade(
        self,
        symbol: str,
        direction: str,
        entry_price: float,
        stop_loss: float,
        take_profit: float,
        quantity: float,
        leverage: int = 5,
        is_paper: Optional[bool] = None,
        margin_mode: Optional[str] = None,
    ) -> dict:
        if is_paper is None:
            is_paper = self.is_paper
        if not is_paper and self.exchange is not None:
            if margin_mode:
                if not self.set_margin_mode(symbol, margin_mode):
                    raise RuntimeError(f"设置交易所保证金模式 ({margin_mode}) 失败，已安全中止 {symbol} 实盘开仓")
            if not self.set_leverage(symbol, leverage):
                raise RuntimeError(f"设置交易所杠杆 ({leverage}x) 失败，已安全中止 {symbol} 实盘开仓")

        if direction.lower() == "long":
            return self.open_long(symbol, entry_price, stop_loss, take_profit, quantity, is_paper=is_paper)
        return self.open_short(symbol, entry_price, stop_loss, take_profit, quantity, is_paper=is_paper)

    def close_trade(self, trade, exit_price: float, reason: str = "exit_signal") -> dict:
        if hasattr(trade, "__dict__") and not isinstance(trade, dict):
            t_dict = {
                "id": getattr(trade, "id", None),
                "symbol": getattr(trade, "symbol", ""),
                "direction": getattr(trade, "direction", "long"),
                "entry_price": getattr(trade, "entry_price", exit_price),
                "stop_loss": getattr(trade, "stop_loss", None),
                "quantity": getattr(trade, "quantity", 0.0),
                "is_paper": getattr(trade, "is_paper", True),
                "sl_order_id": getattr(trade, "sl_order_id", None),
                "entry_fee": float(getattr(trade, "fee", 0.0) or 0.0),
                "open_time": getattr(trade, "open_time", None),
            }
        else:
            t_dict = dict(trade)
        return self.close_position(t_dict, exit_price, reason)

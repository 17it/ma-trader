"""
MA Trader - Telegram Notification Module
Sends trade alerts via the Telegram Bot API using httpx (unified HTTP client).
Silently fails when token / chat_id are not configured, and redacts secrets from logs.
"""
import asyncio
import logging
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Optional

import httpx

logger = logging.getLogger(__name__)

TELEGRAM_API = "https://api.telegram.org/bot{token}/sendMessage"
PUSHPLUS_API = "https://www.pushplus.plus/send"
PUSHPLUS_MAX_ATTEMPTS = 3
PUSHPLUS_CONNECT_TIMEOUT = 10.0
PUSHPLUS_READ_TIMEOUT = 12.0
PUSHPLUS_RETRY_BACKOFF_SEC = 1.0
PUSHPLUS_TOTAL_BUDGET_SEC = 25.0  # R2: hard cap on one PushPlus send (all retries included)

# R2: notifications run on their own small pool so slow PushPlus/Telegram calls can never starve the
# default asyncio thread pool used by market data, order placement and stop-loss updates.
_NOTIFY_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="notify")
_BACKGROUND_TASKS: set = set()
_TOKEN_RE = re.compile(r"/bot[^/\s]+")
_PROXY_CRED_RE = re.compile(r"://[^/@\s]+@")
_WECHAT_SYM_RE = re.compile(r"USDT\b", re.IGNORECASE)


def _format_neutral_symbol(symbol: str) -> str:
    """Convert 'BTCUSDT' -> 'BTC-U' to avoid crypto stablecoin keywords in WeChat templates."""
    return _WECHAT_SYM_RE.sub("-U", str(symbol or "?").upper())


def sanitize_wechat_text(text: str) -> str:
    """Strip sensitive crypto/trading terms for WeChat public-account channels (PushPlus)."""
    if not text:
        return ""
    replacements = (
        ("USDT", "U"),
        ("比特币", "BTC"),
        ("以太坊", "ETH"),
        ("做多", "正向"),
        ("做空", "反向"),
        ("开多仓", "状态建立(L)"),
        ("开空仓", "状态建立(S)"),
        ("开多", "正向建立"),
        ("开空", "反向建立"),
        ("开仓", "状态建立"),
        ("平仓", "状态结算"),
        ("止损", "保护位"),
        ("止盈", "目标位"),
        ("合约", "衍生"),
        ("交易所", "远端"),
        ("逼空", "挤压"),
        ("急涨", "上行波动"),
        ("急跌", "下行波动"),
        ("插针", "快刺"),
        ("抄底", "低接"),
        ("摸顶", "高试"),
        ("爆仓", "强平"),
    )
    out = str(text)
    for src, dst in replacements:
        out = out.replace(src, dst)
    return out


def build_wechat_open(symbol: str, direction: str, entry, sl, tp, tf="?", confirms="?") -> tuple:
    """Neutral WeChat title/content for a LIVE position opening."""
    side_code = "L" if direction == "long" else "S"
    sym = _format_neutral_symbol(symbol)
    title = f"系统状态建立: {sym} ({side_code})"
    content = (
        f"事件: 实盘状态建立 ({side_code})\n"
        f"标的: {sym}\n"
        f"参考位: {entry} | 保护位: {sl} | 目标位: {tp}\n"
        f"周期: {tf} | 确认: {confirms}"
    )
    return title, content


def build_wechat_close(symbol: str, direction: str, entry, exit_price, pnl: float, pnl_pct: float, reason="?") -> tuple:
    """Neutral WeChat title/content for a LIVE position closing."""
    side_code = "L" if direction == "long" else "S"
    sym = _format_neutral_symbol(symbol)
    sign = "+" if pnl >= 0 else ""
    title = f"系统状态结算: {sym} ({sign}{pnl:.2f})"
    content = (
        f"事件: 实盘状态结算 ({side_code})\n"
        f"标的: {sym}\n"
        f"参考位: {entry} | 结算位: {exit_price}\n"
        f"原因: {reason}\n"
        f"净变动: {sign}{pnl:.2f} ({sign}{pnl_pct:.2f}%)"
    )
    return title, content


def _redact(text: str) -> str:
    """Strip Telegram bot tokens and proxy credentials from error/log strings."""
    if not text:
        return ""
    text = _TOKEN_RE.sub("/bot<REDACTED>", str(text))
    text = _PROXY_CRED_RE.sub("://***@", text)
    return text


def _get_configured_proxy() -> Optional[str]:
    """Retrieve user-configured proxy from database settings or environment."""
    proxy = ""
    try:
        from database import SessionLocal, SettingModel
        db = SessionLocal()
        try:
            setting = db.query(SettingModel).filter(SettingModel.key == "http_proxy").first()
            if setting and setting.value and setting.value.strip():
                proxy = setting.value.strip()
        finally:
            db.close()
    except Exception:
        pass

    if not proxy:
        proxy = (
            os.environ.get("HTTPS_PROXY")
            or os.environ.get("HTTP_PROXY")
            or os.environ.get("ALL_PROXY")
            or ""
        ).strip()

    return proxy or None


def _normalize_httpx_proxy(proxy: Optional[str]) -> Optional[str]:
    if not proxy:
        return None
    p = proxy.strip()
    if p.startswith("socks5h://"):
        return "socks5://" + p[len("socks5h://"):]
    return p


class TelegramNotifier:
    """
    Async Telegram notifier with proxy support from global settings.

    All public methods silently swallow errors when the bot is not
    configured, so callers never need to guard against missing credentials.
    """

    def __init__(
        self,
        token: Optional[str] = None,
        chat_id: Optional[str] = None,
        proxy: Optional[str] = None,
        pushplus_token: Optional[str] = None,
    ):
        self.token = (token or "").strip()
        self.chat_id = (chat_id or "").strip()
        self.pushplus_token = (pushplus_token or "").strip()
        self.proxy = _normalize_httpx_proxy(proxy if proxy is not None else _get_configured_proxy())
        self.last_error: Optional[str] = None
        self.last_wechat_error: Optional[str] = None
        self.wechat_fail_streak: int = 0
        self._tg_enabled = bool(self.token and self.chat_id)
        self._wechat_enabled = bool(self.pushplus_token)
        self._enabled = self._tg_enabled or self._wechat_enabled
        if not self._enabled:
            logger.info("TelegramNotifier: token/chat_id and pushplus_token not configured — notifications disabled.")

    # ------------------------------------------------------------------
    # Core send
    # ------------------------------------------------------------------

    async def send(
        self,
        message: str,
        parse_mode: Optional[str] = "Markdown",
        *,
        wechat_title: Optional[str] = None,
        wechat_content: Optional[str] = None,
    ) -> bool:
        """
        Send a message to Telegram (and concurrently to PushPlus WeChat when
        *wechat_content* is provided and PushPlus is configured).
        """
        want_tg = self._tg_enabled
        want_wx = self._wechat_enabled and bool(wechat_content)
        if not want_tg and not want_wx:
            return False

        loop = asyncio.get_running_loop()
        tasks = []
        if want_tg:
            tasks.append(loop.run_in_executor(_NOTIFY_EXECUTOR, self._send_sync, message, parse_mode))
        if want_wx:
            tasks.append(
                loop.run_in_executor(
                    _NOTIFY_EXECUTOR,
                    self._send_pushplus_sync,
                    wechat_title or "系统指标提醒",
                    wechat_content or "",
                )
            )
        results = await asyncio.gather(*tasks, return_exceptions=True)
        return any(r is True for r in results)

    def send_nowait(
        self,
        message: str,
        parse_mode: Optional[str] = "Markdown",
        *,
        wechat_title: Optional[str] = None,
        wechat_content: Optional[str] = None,
    ) -> None:
        """Fire-and-forget send: never blocks the caller (e.g. while holding a trade close lock)."""
        try:
            task = asyncio.get_running_loop().create_task(
                self.send(message, parse_mode, wechat_title=wechat_title, wechat_content=wechat_content)
            )
        except RuntimeError:
            return
        _BACKGROUND_TASKS.add(task)
        task.add_done_callback(_BACKGROUND_TASKS.discard)

    async def send_wechat_only(self, title: str, content: str) -> bool:
        """Send a direct PushPlus WeChat notification without dispatching to Telegram."""
        if not self._wechat_enabled:
            return False
        return await asyncio.get_running_loop().run_in_executor(
            _NOTIFY_EXECUTOR, self._send_pushplus_sync, title, content
        )

    def _send_pushplus_sync(self, title: str, content: str) -> bool:
        """Send a neutral monitoring alert via PushPlus directly (bypasses overseas proxy)."""
        safe_title = sanitize_wechat_text(title)[:80]
        safe_content = sanitize_wechat_text(content)
        payload = {
            "token": self.pushplus_token,
            "title": safe_title,
            "content": safe_content.replace("\n", "<br/>"),
            "template": "html",
        }
        try:
            body = None
            last_net_exc: Optional[Exception] = None
            # Overseas servers often hit TLS handshake timeouts to pushplus.plus: retry network-level failures only
            deadline = time.monotonic() + PUSHPLUS_TOTAL_BUDGET_SEC
            for attempt in range(PUSHPLUS_MAX_ATTEMPTS):
                try:
                    with httpx.Client(timeout=httpx.Timeout(PUSHPLUS_READ_TIMEOUT, connect=PUSHPLUS_CONNECT_TIMEOUT)) as client:
                        resp = client.post(PUSHPLUS_API, json=payload)
                        resp.raise_for_status()
                        body = resp.json() if resp.content else {}
                    last_net_exc = None
                    break
                except (httpx.TransportError, OSError) as net_exc:
                    last_net_exc = net_exc
                    # R7: a ReadTimeout may mean PushPlus already accepted the message -> do not resend (duplicates)
                    if isinstance(net_exc, httpx.ReadTimeout):
                        break
                    backoff = PUSHPLUS_RETRY_BACKOFF_SEC * (attempt + 1)
                    if attempt + 1 >= PUSHPLUS_MAX_ATTEMPTS or time.monotonic() + backoff >= deadline:
                        break
                    time.sleep(backoff)
            if last_net_exc is not None:
                raise last_net_exc
            if isinstance(body, dict) and body.get("code") not in (None, 200):
                err_msg = str(body.get("msg") or f"code={body.get('code')}")
                err_data = body.get("data")
                if isinstance(err_data, str) and err_data and err_data != err_msg:
                    err_msg = f"{err_msg}: {err_data}"
                raise RuntimeError(err_msg)
            self.last_wechat_error = None
            self.wechat_fail_streak = 0
            return True
        except Exception as exc:
            safe_err = _redact(str(exc))
            self.last_wechat_error = safe_err
            self.wechat_fail_streak += 1
            logger.warning("PushPlus WeChat send failed (streak=%d): %s", self.wechat_fail_streak, safe_err)
            return False

    def _send_sync(self, message: str, parse_mode: Optional[str] = "Markdown") -> bool:
        url = TELEGRAM_API.format(token=self.token)
        payload = {
            "chat_id": self.chat_id,
            "text": message,
            "disable_web_page_preview": True,
        }
        if parse_mode:
            payload["parse_mode"] = parse_mode

        client_kwargs = {"timeout": 12.0}
        if self.proxy:
            client_kwargs["proxy"] = self.proxy

        try:
            with httpx.Client(**client_kwargs) as client:
                resp = client.post(url, json=payload)
                if resp.status_code == 400 and parse_mode:
                    # Retry without Markdown formatting if message contains special chars
                    payload.pop("parse_mode", None)
                    resp = client.post(url, json=payload)
                resp.raise_for_status()
            self.last_error = None
            return True
        except Exception as exc:
            safe_err = _redact(str(exc))
            self.last_error = safe_err
            logger.warning("Telegram send failed (proxy=%s): %s", _redact(self.proxy or "direct"), safe_err)
            return False

    async def get_latest_chat_id(self) -> Optional[dict]:
        """Fetch the most recent incoming message from getUpdates to discover chat_id."""
        if not self.token:
            return None
        return await asyncio.to_thread(self._get_latest_chat_id_sync)

    def _get_latest_chat_id_sync(self) -> Optional[dict]:
        url = f"https://api.telegram.org/bot{self.token}/getUpdates"
        client_kwargs = {"timeout": 10.0}
        if self.proxy:
            client_kwargs["proxy"] = self.proxy
        try:
            with httpx.Client(**client_kwargs) as client:
                r = client.get(url)
            if r.status_code == 200:
                data = r.json()
                updates = data.get("result", [])
                if updates:
                    last = updates[-1]
                    msg = last.get("message") or last.get("channel_post") or {}
                    chat = msg.get("chat") or {}
                    user = msg.get("from") or {}
                    if chat.get("id") is not None:
                        return {
                            "chat_id": str(chat.get("id")),
                            "username": user.get("username") or chat.get("username"),
                            "first_name": user.get("first_name") or chat.get("title"),
                            "text": msg.get("text"),
                        }
        except Exception as exc:
            safe_err = _redact(str(exc))
            self.last_error = safe_err
            logger.warning("Telegram getUpdates failed (proxy=%s): %s", _redact(self.proxy or "direct"), safe_err)
        return None

    # ------------------------------------------------------------------
    # Trade notifications
    # ------------------------------------------------------------------

    async def notify_trade_open(self, trade: dict) -> None:
        symbol = trade.get("symbol", "?")
        direction = trade.get("direction", "?")
        entry = trade.get("entry_price", 0)
        sl = trade.get("stop_loss", 0)
        tp = trade.get("take_profit", 0)
        tf = trade.get("timeframe", "?")
        confirms = trade.get("confirm_count", 0)
        is_paper = trade.get("is_paper", False)

        emoji = "🟢" if direction == "long" else "🔴"
        dir_cn = "开多仓" if direction == "long" else "开空仓"
        paper_tag = " `[模拟]`" if is_paper else " `[实盘]`"

        msg = (
            f"{emoji} *{dir_cn} {symbol}*{paper_tag}\n"
            f"入场: `{entry:,.4f}` | 止损: `{sl:,.4f}` | 止盈: `{tp:,.4f}`\n"
            f"时间框架: `{tf}` | 确认: `{confirms}次`"
        )
        wx_title = None
        wx_content = None
        if not is_paper:
            wx_title, wx_content = build_wechat_open(
                symbol, direction, f"{entry:,.4f}", f"{sl:,.4f}", f"{tp:,.4f}", tf, confirms
            )
        await self.send(msg, wechat_title=wx_title, wechat_content=wx_content)

    async def notify_trade_close(self, trade: dict) -> None:
        symbol = trade.get("symbol", "?")
        direction = trade.get("direction", "?")
        pnl = trade.get("pnl", 0) or 0
        pnl_pct = trade.get("pnl_pct", 0) or 0
        reason_map = {
            "take_profit": "止盈",
            "stop_loss": "初始止损",
            "profit_lock_stop": "阶梯锁盈",
            "trailing_stop": "移动止损",
            "ma7_trailing": "MA7 止盈",
            "ma25_trailing": "MA25 止盈",
            "ma60_cross": "MA60 穿线",
            "exchange_closed": "交易所已平仓",
            "manual": "手动平仓",
            "signal": "信号反转",
        }
        reason = reason_map.get(trade.get("close_reason", ""), trade.get("close_reason", "?"))
        is_paper = trade.get("is_paper", False)

        emoji = "🟩" if pnl >= 0 else "🟥"
        pnl_sign = "+" if pnl >= 0 else ""
        paper_tag = " `[模拟]`" if is_paper else " `[实盘]`"

        msg = (
            f"{emoji} *平仓 {symbol}* ({reason}){paper_tag}\n"
            f"方向: `{direction}` | "
            f"盈亏: `{pnl_sign}${pnl:.2f}` (`{pnl_sign}{pnl_pct:.2f}%`)"
        )
        wx_title = None
        wx_content = None
        if not is_paper:
            wx_title, wx_content = build_wechat_close(
                symbol, direction, trade.get("entry_price", "?"), trade.get("exit_price", "?"),
                pnl, pnl_pct, trade.get("close_reason", "?"),
            )
        await self.send(msg, wechat_title=wx_title, wechat_content=wx_content)

    async def notify_signal(self, symbol: str, direction: str, confirm: int, max_confirm: int) -> None:
        dir_cn = "多头" if direction == "long" else "空头"
        bar = "▓" * confirm + "░" * max(0, max_confirm - confirm)
        msg = f"⚠️ *信号确认 {symbol} {dir_cn}* `{confirm}/{max_confirm}`\n`[{bar}]`"
        await self.send(msg)

    async def notify_error(self, error_msg: str, wechat: bool = False) -> None:
        """Telegram error alert; set wechat=True for LIVE-trading failures so they also reach PushPlus."""
        safe = _redact(error_msg)
        msg = f"🚨 *系统错误*\n`{safe}`"
        if wechat:
            await self.send(
                msg,
                wechat_title="系统异常提醒",
                wechat_content=f"事件: 系统异常\n详情: {safe[:300]}",
            )
        else:
            await self.send(msg)

    async def notify_bot_started(self) -> None:
        await self.send("🤖 *MA Trader 已启动*")

    async def notify_bot_stopped(self) -> None:
        await self.send("⏹ *MA Trader 已停止*")

    # ------------------------------------------------------------------
    # Configuration update
    # ------------------------------------------------------------------

    def update_config(
        self,
        token: Optional[str],
        chat_id: Optional[str],
        proxy: Optional[str] = None,
        pushplus_token: Optional[str] = None,
    ) -> None:
        """Hot-reload credentials and proxy without restarting."""
        self.token = (token or "").strip()
        self.chat_id = (chat_id or "").strip()
        if pushplus_token is not None:
            self.pushplus_token = pushplus_token.strip()
        if proxy is not None:
            self.proxy = _normalize_httpx_proxy(proxy.strip() or None)
        self._tg_enabled = bool(self.token and self.chat_id)
        self._wechat_enabled = bool(self.pushplus_token)
        self._enabled = self._tg_enabled or self._wechat_enabled
        logger.info("TelegramNotifier config updated. TG=%s WeChat=%s", self._tg_enabled, self._wechat_enabled)

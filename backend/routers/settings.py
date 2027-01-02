"""
API routes for settings and symbol configuration.

Endpoints:
    GET    /api/settings           — return all settings (secrets masked)
    PUT    /api/settings           — bulk update settings (skips unchanged masked values)
    GET    /api/symbols            — list all symbol configs
    POST   /api/symbols            — create a symbol config
    PUT    /api/symbols/{id}       — update a symbol config
    DELETE /api/symbols/{id}       — delete a symbol config
"""

from __future__ import annotations

import os
import re
import shutil
import sys
import threading
import time
from collections import deque
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from urllib.parse import urlparse

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from sqlalchemy.orm import Session

from database import SymbolConfig, get_db
from config import PAPER_SCOPED_SETTING_KEYS, extract_env_settings, get_all_settings, update_settings
from models import (
    SymbolConfigCreate,
    SymbolConfigResponse,
    SymbolConfigUpdate,
    validate_htf_gt_ltf,
)

router = APIRouter()

SECRET_KEYS = {
    "binance_key",
    "binance_secret",
    "telegram_token",
    "pushplus_token",
    "ai_api_key",
    "anomaly_sub_binance_key",
    "anomaly_sub_binance_secret",
}
ALLOWED_SETTING_KEYS = {
    "binance_key",
    "binance_secret",
    "telegram_token",
    "telegram_chat_id",
    "pushplus_token",
    "http_proxy",
    "trading_mode",
    "max_daily_loss",
    "strategy_mode",
    "cooldown_bars",
    "anomaly_alert_enabled",
    "anomaly_window_minutes",
    "anomaly_amp_threshold_pct",
    "anomaly_min_quote_vol_usdt",
    "anomaly_cooldown_minutes",
    "anomaly_auto_enabled",
    "anomaly_auto_mode",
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
    "anomaly_sub_binance_key",
    "anomaly_sub_binance_secret",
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
    "ui_nav_tabs_config",
    "ai_enabled",
    "ai_mode",
    "ai_api_base",
    "ai_api_key",
    "ai_model",
    "ai_min_confidence",
    "ai_timeout_sec",
}
PAPER_SHARED_WRITABLE_KEYS = {"http_proxy"}
ALLOWED_PROXY_SCHEMES = {"http", "https", "socks5", "socks5h"}
_MASK_PREFIX = "****"


def _mask_secret(value: str) -> str:
    """Return a masked representation that never reveals the raw secret."""
    if not value:
        return ""
    if len(value) <= 6:
        return _MASK_PREFIX
    return f"{_MASK_PREFIX}{value[-4:]}"


def _is_masked_placeholder(value: str) -> bool:
    """True when the client echoed back our masked placeholder unchanged."""
    s = value.strip()
    return s.startswith(_MASK_PREFIX) or s.startswith("••••")


def _sanitize_proxy_for_display(proxy: str) -> str:
    """Strip credentials from a proxy URL before showing it in UI/error messages."""
    if not proxy:
        return ""
    return re.sub(r"://[^/@\s]+@", "://***@", proxy)


def _mask_settings_response(raw: Dict[str, str]) -> Dict[str, str]:
    masked = dict(raw)
    for k in SECRET_KEYS:
        if k in masked:
            masked[k] = _mask_secret(masked[k])
    if masked.get("http_proxy"):
        masked["http_proxy"] = _sanitize_proxy_for_display(masked["http_proxy"])
    return masked


def _is_forbidden_ai_host(hostname: str) -> bool:
    """Block loopback, private, link-local, and cloud metadata addresses to prevent SSRF."""
    import ipaddress
    h = (hostname or "").strip().lower().rstrip(".")
    if not h or h in {"localhost", "localhost.localdomain", "metadata.google.internal"}:
        return True
    try:
        ip = ipaddress.ip_address(h)
        return bool(ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_multicast or ip.is_reserved or ip.is_unspecified)
    except ValueError:
        return False


def _validate_settings_updates(updates: Dict[str, str]) -> Dict[str, str]:
    cleaned: Dict[str, str] = {}
    for k, v in updates.items():
        if k not in ALLOWED_SETTING_KEYS:
            continue
        val = str(v).strip()
        if k in SECRET_KEYS and _is_masked_placeholder(val):
            # Client did not edit this secret field; keep the stored DB value.
            continue
        if k == "http_proxy" and val:
            if "://***@" in val:
                # Client echoed back sanitized proxy placeholder; preserve existing DB credentials
                continue
            parsed = urlparse(val)
            if parsed.scheme.lower() not in ALLOWED_PROXY_SCHEMES or not parsed.hostname:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="代理地址格式无效，仅支持 http/https/socks5/socks5h://host:port",
                )
        if k == "max_daily_loss" and val:
            try:
                num = float(val)
                if num < 0 or num > 100:
                    raise ValueError()
            except ValueError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="每日最大亏损比例必须在 0 到 100 之间",
                )
        if k == "trading_mode" and val and val not in {"paper", "live"}:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="trading_mode 仅支持 paper 或 live",
            )
        if k == "strategy_mode" and val:
            val = val.lower()
            if val not in {"balanced", "breakout", "classic", "ribbon"}:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="strategy_mode 仅支持 balanced（方案A）、breakout（方案B）、ribbon（方案C）或 classic（经典）",
                )
        if k == "cooldown_bars" and val != "":
            try:
                cd_num = int(float(val))
                if cd_num < 0 or cd_num > 500:
                    raise ValueError()
                val = str(cd_num)
            except ValueError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="平仓冷却 K 线数必须在 0 到 500 之间",
                )
        if k == "anomaly_alert_enabled":
            val = "0" if val.lower() in {"0", "false", "no", "off"} else "1"
        if k == "anomaly_auto_enabled":
            val = "1" if val.lower() in {"1", "true", "yes", "on"} else "0"
        if k == "anomaly_auto_mode" and val != "":
            val = val.lower()
            if val not in {"paper", "live", "both"}:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="anomaly_auto_mode 仅支持 paper、live 或 both",
                )
        if k == "anomaly_auto_notional_usdt" and val != "":
            try:
                v_num = float(val)
                if v_num < 10 or v_num > 100000:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="异动单笔名义仓位必须在 10 到 100000 USDT 之间")
        if k == "anomaly_auto_leverage" and val != "":
            try:
                v_num = int(float(val))
                if v_num < 1 or v_num > 50:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="异动杠杆倍数必须在 1 到 50 之间")
        if k == "anomaly_auto_sl_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 1 or v_num > 95:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="异动止损跌幅必须在 1% 到 95% 之间")
        if k == "anomaly_auto_tp_half_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 5 or v_num > 2000:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="异动翻倍出半涨幅必须在 5% 到 2000% 之间")
        if k == "anomaly_auto_max_concurrent" and val != "":
            try:
                v_num = int(float(val))
                if v_num < 1 or v_num > 50:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="同时最大持仓异动单数必须在 1 到 50 之间")
        if k == "anomaly_auto_sl_cooldown_hours" and val != "":
            try:
                v_num = float(val)
                if v_num < 0 or v_num > 168:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="单币种止损冷却期必须在 0 到 168 小时之间")
        if k == "anomaly_auto_vol_spike_ratio" and val != "":
            try:
                v_num = float(val)
                if v_num < 0 or v_num > 500:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="放量倍数门槛必须在 0 到 500 之间")
        if k == "anomaly_auto_max_pre_24h_amp_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 0 or v_num > 500:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="横盘前24h最大振幅必须在 0 到 500% 之间")
        if k == "anomaly_auto_require_breakout_24h":
            val = "1" if val.lower() in {"1", "true", "yes", "on"} else "0"
        if k == "anomaly_auto_max_5m_wick_retrace_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 0 or v_num > 95:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="5m上影线最大回吐比例必须在 0% 到 95% 之间")
        if k == "anomaly_auto_confirm_delay_sec" and val != "":
            try:
                v_num = int(float(val))
                if v_num < 0 or v_num > 300:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="防脉冲针二次确认延迟必须在 0 到 300 秒之间")
        if k == "anomaly_auto_max_5m_gain_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 0 or v_num > 500:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="当前5m最大涨幅上限必须在 0% 到 500% 之间")
        if k == "ui_nav_tabs_config" and val != "":
            import json as _json
            if len(val) > 4096:
                raise HTTPException(status_code=400, detail="菜单配置过长")
            try:
                parsed_nav = _json.loads(val)
                if not isinstance(parsed_nav, list):
                    raise ValueError()
                cleaned_nav = []
                for item in parsed_nav:
                    if isinstance(item, dict) and isinstance(item.get("id"), str):
                        tid = item["id"].strip()
                        vis = True if tid == "tabSettings" else bool(item.get("visible", True))
                        cleaned_nav.append({"id": tid, "visible": vis})
                val = _json.dumps(cleaned_nav, ensure_ascii=False)
            except ValueError:
                raise HTTPException(status_code=400, detail="头部菜单配置格式无效")
        if k == "anomaly_auto_trail_drawdown_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 3 or v_num > 80:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="长拿追踪回撤必须在 3% 到 80% 之间")
        if k == "anomaly_auto_high_funding_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 0.01 or v_num > 10:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="高资金费率阈值必须在 0.01% 到 10% 之间")
        if k == "anomaly_auto_high_funding_streak" and val != "":
            try:
                v_num = int(float(val))
                if v_num < 1 or v_num > 20:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="连续高费率次数必须在 1 到 20 之间")
        if k == "anomaly_auto_funding_profit_ratio_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 1 or v_num > 90:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="费率吞噬利润阈值必须在 1% 到 90% 之间")
        if k == "anomaly_auto_stagnation_be_enabled":
            val = "1" if val.lower() in {"1", "true", "yes", "on"} else "0"
        if k in {"squeeze_paper_enabled", "blowoff_paper_enabled"}:
            val = "1" if val.lower() in {"1", "true", "yes", "on"} else "0"
        if k in {"squeeze_paper_notional_usdt", "blowoff_paper_notional_usdt"} and val != "":
            try:
                v_num = float(val)
                if v_num < 10 or v_num > 100000:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="模拟盘单笔名义仓位必须在 10 到 100000 USDT 之间")
        if k in {"squeeze_paper_leverage", "blowoff_paper_leverage"} and val != "":
            try:
                v_num = int(float(val))
                if v_num < 1 or v_num > 20:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="模拟盘杠杆倍数必须在 1 到 20 之间")
        if k in {"squeeze_paper_sl_pct", "blowoff_paper_sl_pct"} and val != "":
            try:
                v_num = float(val)
                if v_num < 1 or v_num > 50:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="模拟盘止损幅度必须在 1% 到 50% 之间")
        if k in {"squeeze_paper_tp_half_pct", "blowoff_paper_tp_half_pct"} and val != "":
            try:
                v_num = float(val)
                if v_num < 3 or v_num > 200:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="模拟盘出半目标幅度必须在 3% 到 200% 之间")
        if k in {"squeeze_paper_trail_dd_pct", "blowoff_paper_trail_dd_pct"} and val != "":
            try:
                v_num = float(val)
                if v_num < 1 or v_num > 40:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="模拟盘追踪回撤必须在 1% 到 40% 之间")
        if k in {"squeeze_paper_max_concurrent", "blowoff_paper_max_concurrent"} and val != "":
            try:
                v_num = int(float(val))
                if v_num < 1 or v_num > 30:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="模拟盘最大并发持仓数必须在 1 到 30 之间")
        if k in {"squeeze_paper_min_neg_funding_pct", "squeeze_paper_max_neg_funding_pct", "blowoff_paper_funding_guard_pct"} and val != "":
            try:
                v_num = float(val)
                if v_num < -5.0 or v_num > 1.0:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="资金费率阈值必须在 -5% 到 1% 之间")
        if k in {"squeeze_paper_min_vol_usdt", "blowoff_paper_min_vol_usdt"} and val != "":
            try:
                v_num = float(val)
                if v_num < 0 or v_num > 1e11:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="最小 24h 成交额无效")
        if k == "squeeze_paper_min_settle_mins" and val != "":
            try:
                v_num = float(val)
                if v_num < 0 or v_num > 240:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="距结算最小缓冲分钟数必须在 0 到 240 之间")
        if k == "blowoff_paper_min_24h_gain_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 5 or v_num > 500:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="暴拉最小 24h 涨幅必须在 5% 到 500% 之间")
        if k in {"blowoff_paper_min_pullback_pct", "blowoff_paper_max_pullback_pct"} and val != "":
            try:
                v_num = float(val)
                if v_num < 1 or v_num > 80:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="距峰值回撤区间必须在 1% 到 80% 之间")
        if k == "anomaly_auto_stagnation_peak_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 5 or v_num > 200:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="滞涨保本峰值涨幅门槛必须在 5% 到 200% 之间")
        if k == "anomaly_auto_stagnation_hours" and val != "":
            try:
                v_num = float(val)
                if v_num < 0.25 or v_num > 72:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="滞涨保本未创新高时长必须在 0.25 到 72 小时之间")
        if k in {"anomaly_auto_instant_be_peak_pct", "anomaly_auto_profit_lock_peak_pct"} and val != "":
            try:
                v_num = float(val)
                if v_num < 0 or v_num > 500:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="即时保本/锁利峰值触发阈值必须在 0% 到 500% 之间")
        if k == "anomaly_auto_profit_lock_sl_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 1 or v_num > 200:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="锁利止损位涨幅必须在 1% 到 200% 之间")
        if k == "anomaly_auto_blowoff_protect_enabled":
            val = "1" if val.lower() in {"1", "true", "yes", "on"} else "0"
        if k == "anomaly_auto_blowoff_min_gain_pct" and val != "":
            try:
                v_num = float(val)
                if v_num < 1 or v_num > 200:
                    raise ValueError()
                val = str(v_num)
            except ValueError:
                raise HTTPException(status_code=400, detail="衰竭联动出半最小浮盈必须在 1% 到 200% 之间")
        if k == "anomaly_window_minutes" and val != "":
            try:
                w_num = int(float(val))
                if w_num < 1 or w_num > 60:
                    raise ValueError()
                val = str(w_num)
            except ValueError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="异动时间窗口必须在 1 到 60 分钟之间",
                )
        if k == "anomaly_amp_threshold_pct" and val != "":
            try:
                amp_num = float(val)
                if amp_num < 0.5 or amp_num > 500:
                    raise ValueError()
                val = str(amp_num)
            except ValueError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="振幅阈值必须在 0.5% 到 500% 之间",
                )
        if k == "anomaly_min_quote_vol_usdt" and val != "":
            try:
                vol_num = float(val)
                if vol_num < 0 or vol_num > 1e11:
                    raise ValueError()
                val = str(int(vol_num))
            except ValueError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="24h 成交额门槛格式无效",
                )
        if k == "anomaly_cooldown_minutes" and val != "":
            try:
                ac_num = int(float(val))
                if ac_num < 1 or ac_num > 1440:
                    raise ValueError()
                val = str(ac_num)
            except ValueError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="异动推送冷却时间必须在 1 到 1440 分钟之间",
                )
        if k == "ai_enabled":
            val = "1" if val.lower() in {"1", "true", "yes", "on"} else "0"
        if k == "ai_mode" and val != "":
            val = val.lower()
            if val not in {"shadow", "veto_open", "open_and_exit"}:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="ai_mode 仅支持 shadow / veto_open / open_and_exit",
                )
        if k == "ai_api_base" and val != "":
            parsed_ai = urlparse(val)
            if parsed_ai.scheme.lower() not in {"http", "https"} or not parsed_ai.hostname:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="AI API Base URL 必须为有效的 http(s):// 地址",
                )
            if _is_forbidden_ai_host(parsed_ai.hostname):
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="AI API Base URL 禁止指向本地回环、内网或元数据地址",
                )
            val = val.rstrip("/")
        if k == "ai_min_confidence" and val != "":
            try:
                conf = float(val)
                if conf < 0.5 or conf > 0.99:
                    raise ValueError()
                val = f"{conf:.2f}"
            except ValueError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="AI 置信度阈值必须在 0.50 到 0.99 之间",
                )
        if k == "ai_timeout_sec" and val != "":
            try:
                ts = float(val)
                if ts < 1.5 or ts > 20.0:
                    raise ValueError()
                val = f"{ts:.1f}"
            except ValueError:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="AI 超时时间必须在 1.5 到 20 秒之间",
                )
        cleaned[k] = val
    return cleaned


def _hot_reload_bot_settings(request: Request, full_settings: Dict[str, str], env: str = "live") -> None:
    """Propagate updated notifier / proxy / API credentials to matching bots & shared WS."""
    bots = getattr(request.app.state, "bots", {}) or {}
    live_cfg = extract_env_settings(full_settings, "live")
    paper_cfg = extract_env_settings(full_settings, "paper")
    proxy = full_settings.get("http_proxy", "")

    shared_ws = getattr(request.app.state, "ws_streamer", None)
    if shared_ws is not None and hasattr(shared_ws, "update_proxy"):
        shared_ws.update_proxy(proxy)

    anomaly_mon = getattr(request.app.state, "anomaly_monitor", None)
    if anomaly_mon is not None and hasattr(anomaly_mon, "update_proxy"):
        anomaly_mon.update_proxy(proxy)

    for mode_key, bot in bots.items():
        if bot is None:
            continue
        is_paper_bot = mode_key != "live"
        target_cfg = paper_cfg if is_paper_bot else live_cfg
        if hasattr(bot, "update_strategy_settings"):
            bot.update_strategy_settings(
                target_cfg.get("strategy_mode", "balanced"),
                target_cfg.get("cooldown_bars", "30"),
            )
        notifier = getattr(bot, "notifier", None)
        if notifier is not None and hasattr(notifier, "update_config"):
            notifier.update_config(
                target_cfg.get("telegram_token", ""),
                target_cfg.get("telegram_chat_id", ""),
                proxy=proxy,
                pushplus_token="" if is_paper_bot else live_cfg.get("pushplus_token", ""),
            )
        ai_adv = getattr(bot, "ai_advisor", None)
        if ai_adv is not None and hasattr(ai_adv, "update_config"):
            try:
                min_conf = float(live_cfg.get("ai_min_confidence", 0.70))
            except (TypeError, ValueError):
                min_conf = 0.70
            try:
                timeout_s = float(live_cfg.get("ai_timeout_sec", 5.0))
            except (TypeError, ValueError):
                timeout_s = 5.0
            ai_adv.update_config(
                enabled=str(live_cfg.get("ai_enabled", "0")).strip().lower() in {"1", "true", "yes", "on"},
                mode=live_cfg.get("ai_mode", "shadow"),
                api_base=live_cfg.get("ai_api_base", ""),
                api_key=live_cfg.get("ai_api_key", ""),
                model=live_cfg.get("ai_model", ""),
                min_confidence=min_conf,
                timeout_sec=timeout_s,
                proxy=proxy,
            )
        data_feed = getattr(bot, "data_feed", None)
        if data_feed is not None:
            if hasattr(data_feed, "update_credentials") and mode_key == "live":
                data_feed.update_credentials(
                    live_cfg.get("binance_key", ""),
                    live_cfg.get("binance_secret", ""),
                    proxy=proxy,
                )
            elif hasattr(data_feed, "update_proxy"):
                data_feed.update_proxy(proxy)
        if (
            mode_key == "live"
            and getattr(bot, "executor", None) is not None
            and live_cfg.get("binance_key")
            and live_cfg.get("binance_secret")
        ):
            try:
                from routers.trading import _build_exchange
                new_ex = _build_exchange(live_cfg, require_auth=True)
                if new_ex is not None:
                    bot.executor.exchange = new_ex
                    bot.executor.config = live_cfg
                    if hasattr(bot.executor, "_hedge_mode"):
                        bot.executor._hedge_mode = None
                    if hasattr(bot.executor, "_applied_leverage"):
                        bot.executor._applied_leverage.clear()
            except Exception:
                pass

    # Also update shared paper DataFeed if initialized
    shared_feed = getattr(request.app.state, "shared_paper_feed", None)
    if shared_feed is not None and hasattr(shared_feed, "update_proxy"):
        shared_feed.update_proxy(proxy)

    # Invalidate cached public kline exchange so new proxy takes effect immediately
    try:
        from routers.trading import invalidate_public_exchange_cache
        invalidate_public_exchange_cache()
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Settings routes
# ---------------------------------------------------------------------------

@router.get("/settings", summary="Get all settings (secrets masked)")
def read_settings(
    env: str = Query("live", pattern="^(live|paper)$"),
    db: Session = Depends(get_db),
):
    all_settings = get_all_settings(db)
    env_settings = extract_env_settings(all_settings, env)
    masked = _mask_settings_response(env_settings)
    resp = dict(masked)
    resp["settings"] = masked
    if env == "live":
        from notifier import get_wechat_daily_quota
        resp["wechat_quota"] = get_wechat_daily_quota()
    return resp


@router.put("/settings", summary="Bulk update settings")
@router.post("/settings", summary="Bulk update settings (POST fallback for Nginx/CDN)")
def write_settings(
    body: dict,
    request: Request,
    env: str = Query("live", pattern="^(live|paper)$"),
    db: Session = Depends(get_db),
):
    if "settings" in body and isinstance(body["settings"], dict):
        raw_updates = {str(k): str(v) for k, v in body["settings"].items()}
    else:
        raw_updates = {str(k): str(v) for k, v in body.items() if k != "settings"}

    updates = _validate_settings_updates(raw_updates)
    existing_settings = get_all_settings(db)

    if env == "paper":
        paper_updates: Dict[str, str] = {}
        for k, v in updates.items():
            if k in PAPER_SCOPED_SETTING_KEYS:
                paper_updates[f"paper:{k}"] = v
            elif k in PAPER_SHARED_WRITABLE_KEYS:
                paper_updates[k] = v
        updates = paper_updates
    else:
        # H-9: Prevent ai_api_key exfiltration by clearing stored key if ai_api_base host changed without a new key
        if "ai_api_base" in updates and "ai_api_key" not in updates:
            old_host = (urlparse(existing_settings.get("ai_api_base") or "").hostname or "").lower()
            new_host = (urlparse(updates.get("ai_api_base") or "").hostname or "").lower()
            if old_host and new_host and old_host != new_host:
                updates["ai_api_key"] = ""

        # M1: Block modifying or clearing sub-account API credentials while live anomaly positions are open
        sub_cred_changed = any(
            k in updates and updates[k] != (existing_settings.get(k) or "").strip()
            for k in ("anomaly_sub_binance_key", "anomaly_sub_binance_secret")
        )
        if sub_cred_changed:
            from database import AnomalyTrade, PaperAlphaTrade
            open_live_anom = (
                db.query(AnomalyTrade)
                .filter(
                    AnomalyTrade.mode == "live",
                    AnomalyTrade.status.in_(["open", "half_closed"]),
                )
                .count()
            )
            open_live_bo = (
                db.query(PaperAlphaTrade)
                .filter(
                    PaperAlphaTrade.strategy == "blowoff_short",
                    PaperAlphaTrade.mode == "live",
                    PaperAlphaTrade.status.in_(["open", "half_closed"]),
                )
                .count()
            )
            total_sub_open = open_live_anom + open_live_bo
            if total_sub_open > 0:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=f"当前仍有 {total_sub_open} 笔持仓中的子账户实盘订单（异动 {open_live_anom} / 衰竭做空 {open_live_bo}），请先平仓后再修改或清空子账户 API Key/Secret",
                )

    # Validate anomaly leverage/SL & (for live) sub-account keys in the current environment's scope
    prefix = "paper:" if env == "paper" else ""
    touching_anomaly_cfg = any(
        k in updates
        for k in (
            f"{prefix}anomaly_auto_enabled",
            f"{prefix}anomaly_auto_leverage",
            f"{prefix}anomaly_auto_sl_pct",
            "anomaly_sub_binance_key",
            "anomaly_sub_binance_secret",
            "binance_key",
        )
    )
    if touching_anomaly_cfg:
        from anomaly_trader import max_anomaly_sl_pct_for_leverage
        merged_full = {**existing_settings, **updates}
        env_merged = extract_env_settings(merged_full, env)

        if env == "live":
            sub_k = (env_merged.get("anomaly_sub_binance_key") or "").strip()
            sub_s = (env_merged.get("anomaly_sub_binance_secret") or "").strip()
            main_k = (env_merged.get("binance_key") or "").strip()
            if sub_k and main_k and sub_k == main_k:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="异动子账户 API Key 不能与主账户 API Key 相同，请使用独立子账户",
                )
            aa_en = str(env_merged.get("anomaly_auto_enabled", "0")).strip().lower() in {"1", "true", "yes", "on"}
            if aa_en and (not sub_k or not sub_s):
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="开启异动子账户实盘交易前，请先填写独立的子账户 API Key 和 Secret",
                )

        if (
            f"{prefix}anomaly_auto_leverage" in updates
            or f"{prefix}anomaly_auto_sl_pct" in updates
            or (env == "live" and str(env_merged.get("anomaly_auto_enabled", "0")).strip().lower() in {"1", "true", "yes", "on"})
        ):
            try:
                eff_lev = max(1, min(50, int(float(env_merged.get("anomaly_auto_leverage") or 2))))
            except (TypeError, ValueError):
                eff_lev = 2
            try:
                eff_sl = float(env_merged.get("anomaly_auto_sl_pct") or 40.0)
            except (TypeError, ValueError):
                eff_sl = 40.0
            max_sl_pct = max_anomaly_sl_pct_for_leverage(eff_lev)
            if eff_sl > max_sl_pct + 1e-6:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=(
                        f"逐仓 {eff_lev}x 杠杆计入维持保证金率后安全止损上限为 {max_sl_pct:g}%"
                        f"（当前 {eff_sl:g}%），请调小止损跌幅或降低杠杆倍数"
                    ),
                )

    updated = update_settings(db, updates) if updates else get_all_settings(db)

    cfg_mgr = getattr(request.app.state, "config", None)
    if cfg_mgr is not None and hasattr(cfg_mgr, "invalidate"):
        cfg_mgr.invalidate()

    _hot_reload_bot_settings(request, updated, env=env)

    env_view = extract_env_settings(updated, env)
    masked = _mask_settings_response(env_view)
    resp = dict(masked)
    resp["settings"] = masked
    if env == "live":
        from notifier import get_wechat_daily_quota
        resp["wechat_quota"] = get_wechat_daily_quota()
    return resp


# ---------------------------------------------------------------------------
# Symbol config routes
# ---------------------------------------------------------------------------

@router.get("/symbols", response_model=List[SymbolConfigResponse], summary="List symbol configs")
def list_symbols(
    is_paper: Optional[bool] = Query(None),
    db: Session = Depends(get_db),
):
    target_paper = False if is_paper is None else bool(is_paper)
    return db.query(SymbolConfig).filter(SymbolConfig.is_paper == target_paper).all()


async def _reload_running_bots(request: Request, db: Optional[Session] = None) -> None:
    bots = getattr(request.app.state, "bots", {}) or {}
    for bot in bots.values():
        if bot is not None and getattr(bot, "running", False) and hasattr(bot, "reload_symbols"):
            await bot.reload_symbols()
    shared_ws = getattr(request.app.state, "ws_streamer", None)
    if shared_ws is not None and getattr(shared_ws, "_running", False) and db is not None:
        rows = db.query(SymbolConfig.symbol).filter_by(enabled=True).distinct().all()
        shared_ws.update_symbols(sorted({r[0] for r in rows if r and r[0]}))


@router.post(
    "/symbols",
    response_model=SymbolConfigResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create symbol config",
)
async def create_symbol(body: SymbolConfigCreate, request: Request, db: Session = Depends(get_db)):
    existing = (
        db.query(SymbolConfig)
        .filter(SymbolConfig.symbol == body.symbol.upper(), SymbolConfig.is_paper == body.is_paper)
        .first()
    )
    if existing:
        env_label = "模拟盘" if body.is_paper else "实盘"
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"{env_label}已存在交易对 '{body.symbol}'",
        )
    obj = SymbolConfig(
        symbol=body.symbol.upper(),
        is_paper=body.is_paper,
        timeframe=body.timeframe,
        htf_timeframe=body.htf_timeframe,
        confirm_candles=body.confirm_candles,
        leverage=body.leverage,
        risk_per_trade=body.risk_per_trade,
        rr_ratio=body.rr_ratio,
        trailing_activate_r=body.trailing_activate_r,
        breakeven_buffer=body.breakeven_buffer,
        trailing_ma=body.trailing_ma,
        enabled=body.enabled,
    )
    db.add(obj)
    db.commit()
    db.refresh(obj)

    await _reload_running_bots(request, db=db)
    return obj


@router.put("/symbols/{symbol_id}", response_model=SymbolConfigResponse, summary="Update symbol config")
@router.post("/symbols/{symbol_id}", response_model=SymbolConfigResponse, summary="Update symbol config (POST fallback)")
async def update_symbol(symbol_id: int, body: SymbolConfigUpdate, request: Request, db: Session = Depends(get_db)):
    obj = db.query(SymbolConfig).filter(SymbolConfig.id == symbol_id).first()
    if not obj:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Symbol config not found.")

    update_data = body.model_dump(exclude_unset=True)
    effective_tf = update_data.get("timeframe", obj.timeframe)
    effective_htf = update_data.get("htf_timeframe", obj.htf_timeframe)
    try:
        validate_htf_gt_ltf(effective_tf, effective_htf)
    except ValueError as exc:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc))

    for field, value in update_data.items():
        setattr(obj, field, value)

    db.commit()
    db.refresh(obj)

    await _reload_running_bots(request, db=db)
    return obj


@router.delete(
    "/symbols/{symbol_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Delete symbol config",
)
async def delete_symbol(symbol_id: int, request: Request, db: Session = Depends(get_db)):
    obj = db.query(SymbolConfig).filter(SymbolConfig.id == symbol_id).first()
    if not obj:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Symbol config not found.")
    db.delete(obj)
    db.commit()

    await _reload_running_bots(request, db=db)


# ---------------------------------------------------------------------------
# Telegram Test Route
# ---------------------------------------------------------------------------

@router.post("/settings/test-telegram", summary="Test Telegram notification")
async def test_telegram_notification(
    request: Request,
    env: str = Query("live", pattern="^(live|paper)$"),
    db: Session = Depends(get_db),
):
    from notifier import TelegramNotifier
    from config import get_setting, set_setting

    token_key = "paper:telegram_token" if env == "paper" else "telegram_token"
    chat_key = "paper:telegram_chat_id" if env == "paper" else "telegram_chat_id"
    token = (get_setting(db, token_key, "") or "").strip()
    chat_id = (get_setting(db, chat_key, "") or "").strip()
    proxy = (get_setting(db, "http_proxy", "") or "").strip()

    if not token:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="请先在全局设置中填写 Telegram Token！",
        )

    notifier = TelegramNotifier(token=token, chat_id=chat_id, proxy=proxy or None)

    is_numeric_chat_id = chat_id and (chat_id.isdigit() or (chat_id.startswith("-") and chat_id[1:].isdigit()))
    if not is_numeric_chat_id:
        discovered = await notifier.get_latest_chat_id()
        if discovered and discovered.get("chat_id"):
            chat_id = discovered["chat_id"]
            set_setting(db, chat_key, chat_id)
            cfg_mgr = getattr(request.app.state, "config", None)
            if cfg_mgr is not None and hasattr(cfg_mgr, "invalidate"):
                cfg_mgr.invalidate()
            notifier.chat_id = chat_id
            notifier._enabled = True
        else:
            err_suffix = f" (网络/代理响应: {notifier.last_error})" if notifier.last_error else ""
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=f"未检测到有效的数字 Chat ID！请在 Telegram 中打开您的机器人并发送 /start 或任意消息，然后再次点击测试。{err_suffix}",
            )

    msg = (
        "🚀 *MA Trader 通知系统测试*\n\n"
        "✅ 恭喜！Telegram 交易机器人已成功连接！\n"
        "📈 后续实盘/模拟交易的开仓、平仓、移动追踪止盈止损均会实时推送到此。"
    )
    ok = await notifier.send(msg)
    if not ok:
        err_detail = notifier.last_error or "连接超时或拒绝"
        safe_proxy = _sanitize_proxy_for_display(notifier.proxy or "")
        proxy_info = f"\n[使用的代理]: {safe_proxy}" if safe_proxy else "\n[使用的代理]: 直连 (未配置代理)"
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=(
                f"{err_detail}{proxy_info}\n\n"
                "💡 原因提示: 无法连通 api.telegram.org:443，请检查网络或代理端口是否正确。"
            ),
        )

    return {
        "status": "success",
        "chat_id": chat_id,
        "message": f"测试消息发送成功！(目标 Chat ID: {chat_id})",
    }


@router.post("/settings/test-wechat", summary="Test PushPlus WeChat notification")
async def test_wechat_notification(
    db: Session = Depends(get_db),
):
    from notifier import TelegramNotifier
    from config import get_setting

    pp_token = (get_setting(db, "pushplus_token", "") or "").strip()
    if not pp_token:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="请先在全局设置中填写 PushPlus Token 并保存！",
        )

    from datetime import datetime
    notifier = TelegramNotifier(pushplus_token=pp_token)
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    ok = await notifier.send_wechat_only(
        title="系统监控连通性测试",
        content=(
            "状态: 监控通道已连通\n"
            "范围: 实盘状态提醒与全市场波动率告警\n"
            "说明: 当前采用中性监控文案直连下发\n"
            f"时间: {now_str}"
        ),
    )
    if not ok:
        if getattr(notifier, "_last_wechat_rate_limited", False):
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=notifier.last_wechat_error or "今日微信发送已达上限",
            )
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"PushPlus 推送失败: {notifier.last_wechat_error or '请检查 Token 是否有效'}",
        )
    from notifier import get_wechat_daily_quota
    quota = get_wechat_daily_quota()
    return {
        "status": "success",
        "message": f"PushPlus 微信测试消息发送成功！(今日已发 {quota['sent']}/{quota['limit']} 条)",
        "wechat_quota": quota,
    }


@router.post("/settings/sub-account/hedge-mode", summary="Check or enable Hedge Mode on sub-account")
async def enable_sub_account_hedge_mode(
    request: Request,
    enable: bool = Query(True),
    db: Session = Depends(get_db),
):
    """Query or switch the dedicated Binance Futures sub-account to Hedge Mode (dualSidePosition=true)."""
    import asyncio as _asyncio
    from executor import Executor
    from data_feed import _normalize_httpx_proxy
    from database import record_operation_log

    cfg = get_all_settings(db)
    sub_k = (cfg.get("anomaly_sub_binance_key") or "").strip()
    sub_s = (cfg.get("anomaly_sub_binance_secret") or "").strip()
    main_k = (cfg.get("binance_key") or "").strip()
    proxy = _normalize_httpx_proxy(cfg.get("http_proxy"))

    if not sub_k or not sub_s:
        raise HTTPException(status_code=400, detail="请先填写并保存「子账户 API Key」和「子账户 API Secret」")
    if main_k and sub_k == main_k:
        raise HTTPException(status_code=400, detail="子账户 API Key 不能与主账户相同")

    def _run_hedge_sync():
        import ccxt
        ccxt_cfg = {
            "apiKey": sub_k,
            "secret": sub_s,
            "options": {"defaultType": "future"},
            "enableRateLimit": True,
            "timeout": 10000,
        }
        if proxy:
            ccxt_cfg["proxies"] = {"http": proxy, "https": proxy}
        raw_ex = ccxt.binance(ccxt_cfg)

        def _query_dual() -> bool:
            res = raw_ex.fetch_position_mode()
            if isinstance(res, dict):
                if isinstance(res.get("hedged"), bool):
                    return res["hedged"]
                info = res.get("info")
                if isinstance(info, dict) and isinstance(info.get("dualSidePosition"), bool):
                    return info["dualSidePosition"]
            raise RuntimeError(f"无法解析持仓模式返回: {res}")

        cur = _query_dual()
        if cur:
            return True, False
        if not enable:
            return False, False
        try:
            raw_ex.set_position_mode(True)
        except Exception as e1:
            msg1 = str(e1)
            if "-4059" in msg1 or "No need to change position side" in msg1:
                return True, False
            if "-4068" in msg1 or "exists position" in msg1.lower() or "open order" in msg1.lower():
                raise ValueError("切换失败：子账户当前存在持仓或未成交挂单，请先全部平仓并撤单后再试")
            try:
                raw_ex.fapiPrivatePostPositionSideDual({"dualSidePosition": "true"})
            except Exception as e2:
                msg2 = str(e2)
                if "-4059" in msg2 or "No need to change position side" in msg2:
                    return True, False
                if "-4068" in msg2 or "exists position" in msg2.lower() or "open order" in msg2.lower():
                    raise ValueError("切换失败：子账户当前存在持仓或未成交挂单，请先全部平仓并撤单后再试")
                raise RuntimeError(msg2)
        after = _query_dual()
        return bool(after), True

    try:
        is_hedged, changed = await _asyncio.to_thread(_run_hedge_sync)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"币安接口调用失败：{exc}")

    # Refresh cached _hedge_mode on live engines so they pick up the new mode immediately
    for attr in ("anomaly_trader", "paper_alpha_engine"):
        eng = getattr(request.app.state, attr, None)
        sub_ex = getattr(eng, "_sub_executor", None) if eng is not None else None
        if sub_ex is not None:
            sub_ex._hedge_mode = is_hedged

    if changed:
        record_operation_log(
            log_type="sub_hedge_mode",
            title="子账户已切换为双向持仓模式",
            message="已通过币安 API 将虚拟子账户 U 本位合约切换为双向持仓模式（Hedge Mode）",
            level="success",
            mode="live",
        )

    return {
        "hedge_mode": is_hedged,
        "changed": changed,
        "message": (
            "子账户已成功切换为「双向持仓模式（Hedge Mode）」！"
            if changed
            else ("子账户当前已是「双向持仓模式（Hedge Mode）」！" if is_hedged else "子账户当前仍为「单向持仓模式」")
        ),
    }


@router.post("/settings/test-ai", summary="Test AI LLM advisor connection")
async def test_ai_connection(
    db: Session = Depends(get_db),
):
    from ai_advisor import AIAdvisor
    cfg = get_all_settings(db)
    advisor = AIAdvisor.from_settings({**cfg, "ai_enabled": "1"})
    res = await advisor.test_connection()
    if not res.get("ok"):
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail=f"AI 连接测试失败 ({res.get('latency_ms', 0)}ms): {res.get('error', '请检查 Base URL / Key / 模型名')}",
        )
    return {
        "status": "success",
        "latency_ms": res["latency_ms"],
        "model": res.get("model", ""),
        "message": f"AI 连接成功！模型: {res.get('model', '')}，耗时: {res['latency_ms']}ms",
    }


# ─── Lightweight Server Resource Monitor (/proc + shutil) ─────────────────────

_PROCESS_START_TS = time.time()
_METRICS_LOCK = threading.Lock()
_METRICS_HISTORY: deque = deque(maxlen=60)
_PREV_CPU_TIMES: Optional[Tuple[int, int]] = None
_LAST_SAMPLE_TS: float = 0.0
_LATEST_SNAPSHOT: Optional[dict] = None


def _read_linux_cpu_times() -> Optional[Tuple[int, int]]:
    try:
        with open("/proc/stat", "r", encoding="utf-8") as f:
            first = f.readline().strip()
        if not first.startswith("cpu "):
            return None
        parts = [int(x) for x in first.split()[1:]]
        idle = parts[3] + (parts[4] if len(parts) > 4 else 0)
        total = sum(parts)
        return total, idle
    except Exception:
        return None


def _read_linux_cpu_ghz() -> Optional[float]:
    try:
        with open("/proc/cpuinfo", "r", encoding="utf-8") as f:
            for line in f:
                if line.lower().startswith("cpu mhz"):
                    _, val = line.split(":", 1)
                    return round(float(val.strip()) / 1000.0, 2)
    except Exception:
        pass
    return None


def _read_linux_meminfo() -> Dict[str, int]:
    info: Dict[str, int] = {}
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            for line in f:
                if ":" not in line:
                    continue
                k, rest = line.split(":", 1)
                num_str = rest.strip().split()[0]
                if num_str.isdigit():
                    info[k] = int(num_str)
    except Exception:
        pass
    return info


def _read_linux_proc_status() -> Tuple[float, int]:
    rss_mb = 0.0
    threads = threading.active_count()
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss_mb = round(int(line.split()[1]) / 1024.0, 2)
                elif line.startswith("Threads:"):
                    threads = int(line.split()[1])
    except Exception:
        pass
    return rss_mb, threads


def _read_linux_uptime() -> Optional[float]:
    try:
        with open("/proc/uptime", "r", encoding="utf-8") as f:
            return float(f.read().split()[0])
    except Exception:
        return None


def _collect_system_metrics_locked() -> dict:
    global _PREV_CPU_TIMES, _LAST_SAMPLE_TS, _LATEST_SNAPSHOT

    now = time.time()
    if _LATEST_SNAPSHOT is not None and (now - _LAST_SAMPLE_TS) < 2.0:
        return _LATEST_SNAPSHOT

    cores = os.cpu_count() or 1
    cpu_ghz = _read_linux_cpu_ghz()

    # CPU %
    cpu_pct = 0.0
    cur_cpu = _read_linux_cpu_times()
    if cur_cpu is not None:
        if _PREV_CPU_TIMES is None:
            _PREV_CPU_TIMES = cur_cpu
            time.sleep(0.05)
            cur_cpu = _read_linux_cpu_times() or cur_cpu
        d_total = cur_cpu[0] - _PREV_CPU_TIMES[0]
        d_idle = cur_cpu[1] - _PREV_CPU_TIMES[1]
        if d_total > 0:
            cpu_pct = max(0.0, min(100.0, (1.0 - d_idle / d_total) * 100.0))
        _PREV_CPU_TIMES = cur_cpu
    else:
        try:
            load1 = os.getloadavg()[0]
            cpu_pct = max(0.0, min(100.0, (load1 / cores) * 100.0))
        except Exception:
            cpu_pct = 0.0

    # Memory & Swap
    meminfo = _read_linux_meminfo()
    if meminfo.get("MemTotal"):
        mem_total_kb = meminfo["MemTotal"]
        mem_avail_kb = meminfo.get(
            "MemAvailable",
            meminfo.get("MemFree", 0) + meminfo.get("Buffers", 0) + meminfo.get("Cached", 0),
        )
        mem_used_kb = max(0, mem_total_kb - mem_avail_kb)
        mem_total_mb = round(mem_total_kb / 1024.0, 2)
        mem_used_mb = round(mem_used_kb / 1024.0, 2)
        mem_pct = round((mem_used_kb / mem_total_kb) * 100.0, 1)

        swap_total_kb = meminfo.get("SwapTotal", 0)
        swap_free_kb = meminfo.get("SwapFree", 0)
        swap_used_kb = max(0, swap_total_kb - swap_free_kb)
        swap_total_gb = round(swap_total_kb / (1024.0 * 1024.0), 2)
        swap_used_gb = round(swap_used_kb / (1024.0 * 1024.0), 2)
        swap_pct = round((swap_used_kb / swap_total_kb) * 100.0, 1) if swap_total_kb > 0 else 0.0
    else:
        mem_total_mb = 0.0
        mem_used_mb = 0.0
        mem_pct = 0.0
        swap_total_gb = 0.0
        swap_used_gb = 0.0
        swap_pct = 0.0

    # Disk
    disk_usage = shutil.disk_usage(Path("/"))
    disk_total_gb = round(disk_usage.total / (1024.0 ** 3), 2)
    disk_used_gb = round(disk_usage.used / (1024.0 ** 3), 2)
    disk_free_gb = round(disk_usage.free / (1024.0 ** 3), 2)
    disk_pct = round((disk_usage.used / disk_usage.total) * 100.0, 1) if disk_usage.total > 0 else 0.0

    # Uptime & Process info
    app_uptime_sec = max(0, int(now - _PROCESS_START_TS))
    os_uptime_raw = _read_linux_uptime()
    os_uptime_sec = int(os_uptime_raw) if os_uptime_raw is not None else app_uptime_sec

    proc_rss_mb, proc_threads = _read_linux_proc_status()
    if proc_rss_mb <= 0:
        try:
            import resource
            ru = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            divisor = (1024.0 * 1024.0) if sys.platform == "darwin" else 1024.0
            proc_rss_mb = round(ru / divisor, 2)
        except Exception:
            proc_rss_mb = 0.0

    point = {
        "t": int(now),
        "cpu": round(cpu_pct, 1),
        "mem": mem_pct,
        "swap": swap_pct,
        "disk": disk_pct,
    }
    _METRICS_HISTORY.append(point)
    _LAST_SAMPLE_TS = now

    hist = list(_METRICS_HISTORY)

    def _agg(key: str) -> dict:
        vals = [p[key] for p in hist]
        return {
            "avg": round(sum(vals) / len(vals), 1) if vals else 0.0,
            "peak": round(max(vals), 1) if vals else 0.0,
        }

    _LATEST_SNAPSHOT = {
        "cpu": {
            "pct": point["cpu"],
            "cores": cores,
            "ghz": cpu_ghz,
            **_agg("cpu"),
        },
        "memory": {
            "pct": mem_pct,
            "used_mb": mem_used_mb,
            "total_mb": mem_total_mb,
            **_agg("mem"),
        },
        "swap": {
            "pct": swap_pct,
            "used_gb": swap_used_gb,
            "total_gb": swap_total_gb,
            **_agg("swap"),
        },
        "disk": {
            "pct": disk_pct,
            "used_gb": disk_used_gb,
            "total_gb": disk_total_gb,
            "free_gb": disk_free_gb,
            **_agg("disk"),
        },
        "runtime": {
            "app_uptime_sec": app_uptime_sec,
            "os_uptime_sec": os_uptime_sec,
            "proc_mem_mb": proc_rss_mb,
            "proc_threads": proc_threads,
        },
        "history": hist,
    }
    return _LATEST_SNAPSHOT


@router.get("/system/metrics", summary="Get lightweight server resource metrics")
def get_system_metrics():
    """Return CPU, memory, swap, disk, uptime, and process metrics from /proc."""
    with _METRICS_LOCK:
        return _collect_system_metrics_locked()

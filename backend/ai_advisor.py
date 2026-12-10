"""
AI Trading Advisor Module — OpenAI-compatible LLM reviewer for entry & 15m position exits.
Default configured for SenseNova (商汤日日新), and compatible with any OpenAI /v1/chat/completions provider.

Safety guarantees:
  - Fail-Open: network timeout, HTTP error, or malformed JSON never blocks live trading or stalls SL/trailing.
  - Circuit Breaker: 3 consecutive transport/API errors pause AI calls for 5 minutes.
  - Strict JSON extraction with automatic HTTP-400 fallback when a model does not support response_format.
  - API key is never logged.
"""

from __future__ import annotations

import json
import logging
import re
import sys
import time
from typing import Any, Dict, Optional

import httpx

sys.modules.setdefault("ai_advisor", sys.modules[__name__])
sys.modules.setdefault("backend.ai_advisor", sys.modules[__name__])

logger = logging.getLogger(__name__)

DEFAULT_AI_API_BASE = "https://api.sensenova.cn/compatible-mode/v1"
DEFAULT_AI_MODEL = "SenseNova-V6-Pro"
VALID_AI_MODES = {"shadow", "veto_open", "open_and_exit"}
_JSON_OBJ_RE = re.compile(r"\{[\s\S]*\}")
_CIRCUIT_BREAKER_THRESHOLD = 3
_CIRCUIT_BREAKER_COOLDOWN_SEC = 300.0


def _normalize_httpx_proxy(proxy: Optional[str]) -> Optional[str]:
    if not proxy:
        return None
    p = proxy.strip()
    if p.startswith("socks5h://"):
        return "socks5://" + p[len("socks5h://"):]
    return p or None


def _parse_json_verdict(raw_text: str) -> Optional[dict]:
    """Extract a JSON object from LLM output (supports raw JSON or markdown code fences)."""
    if not raw_text:
        return None
    txt = str(raw_text).strip()
    try:
        parsed = json.loads(txt)
        if isinstance(parsed, dict):
            return parsed
    except Exception:
        pass
    m = _JSON_OBJ_RE.search(txt)
    if m:
        try:
            parsed = json.loads(m.group(0))
            if isinstance(parsed, dict):
                return parsed
        except Exception:
            pass
    return None


def _build_entry_messages(snapshot: Dict[str, Any]) -> list[dict]:
    system_prompt = (
        "你是一位严谨的加密货币永续合约风控审核员。量化策略已生成开仓信号，你需要结合多周期K线、均线、"
        "ATR波动、成交量以及盘口微结构（资金费率、期现基差、全市场15分钟异动币数）判断当前是否存在明显陷阱"
        "（如假突破、极端插针、趋势末端背离衰竭、严重逆势接刀）。"
        "仅返回严格 JSON，不要输出其他任何文字："
        '{"decision":"approve"或"reject","confidence":0.0到1.0之间小数,"reason":"不超过40字的中文简评"}'
    )
    user_payload = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"))
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": f"请审核以下开仓信号快照:\n{user_payload}"},
    ]


def _build_exit_messages(snapshot: Dict[str, Any]) -> list[dict]:
    system_prompt = (
        "你是一位严谨的加密货币永续合约持仓风控审核员。当前系统已持有仓位且有交易所硬止损与阶梯锁盈保护，"
        "你仅在15分钟K线刚收盘时评估：当前持仓趋势是否已明显衰竭或反转需要提前市价平仓，还是继续持有让利润奔跑。"
        "若趋势未破坏请优先返回 hold；仅当结构明显反转或动能严重背离时返回 close。"
        "仅返回严格 JSON，不要输出其他任何文字："
        '{"decision":"hold"或"close","confidence":0.0到1.0之间小数,"reason":"不超过40字的中文简评"}'
    )
    user_payload = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"))
    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": f"请评估以下持仓状态快照:\n{user_payload}"},
    ]


class AIAdvisor:
    """OpenAI-compatible LLM advisor for entry review & 15m position evaluation."""

    def __init__(
        self,
        enabled: bool = False,
        mode: str = "shadow",
        api_base: str = DEFAULT_AI_API_BASE,
        api_key: str = "",
        model: str = DEFAULT_AI_MODEL,
        min_confidence: float = 0.70,
        timeout_sec: float = 5.0,
        proxy: Optional[str] = None,
    ):
        self.enabled: bool = False
        self.mode: str = "shadow"
        self.api_base: str = DEFAULT_AI_API_BASE
        self.api_key: str = ""
        self.model: str = DEFAULT_AI_MODEL
        self.min_confidence: float = 0.70
        self.timeout_sec: float = 5.0
        self.proxy: Optional[str] = None
        self._fail_streak: int = 0
        self._circuit_open_until: float = 0.0
        self.last_error: Optional[str] = None
        self.update_config(
            enabled=enabled,
            mode=mode,
            api_base=api_base,
            api_key=api_key,
            model=model,
            min_confidence=min_confidence,
            timeout_sec=timeout_sec,
            proxy=proxy,
        )

    @classmethod
    def from_settings(cls, cfg: Dict[str, Any]) -> "AIAdvisor":
        raw_enabled = str(cfg.get("ai_enabled", "0")).strip().lower() in {"1", "true", "yes", "on"}
        mode = str(cfg.get("ai_mode") or "shadow").strip().lower()
        api_base = str(cfg.get("ai_api_base") or DEFAULT_AI_API_BASE).strip()
        api_key = str(cfg.get("ai_api_key") or "").strip()
        model = str(cfg.get("ai_model") or DEFAULT_AI_MODEL).strip()
        try:
            min_conf = float(cfg.get("ai_min_confidence", 0.70))
        except (TypeError, ValueError):
            min_conf = 0.70
        try:
            timeout_s = float(cfg.get("ai_timeout_sec", 5.0))
        except (TypeError, ValueError):
            timeout_s = 5.0
        proxy = str(cfg.get("http_proxy") or "").strip() or None
        return cls(
            enabled=raw_enabled,
            mode=mode,
            api_base=api_base,
            api_key=api_key,
            model=model,
            min_confidence=min_conf,
            timeout_sec=timeout_s,
            proxy=proxy,
        )

    def update_config(
        self,
        *,
        enabled: Optional[bool] = None,
        mode: Optional[str] = None,
        api_base: Optional[str] = None,
        api_key: Optional[str] = None,
        model: Optional[str] = None,
        min_confidence: Optional[float] = None,
        timeout_sec: Optional[float] = None,
        proxy: Optional[str] = None,
    ) -> None:
        if enabled is not None:
            self.enabled = bool(enabled)
        if mode is not None:
            m = str(mode).strip().lower()
            self.mode = m if m in VALID_AI_MODES else "shadow"
        if api_base is not None:
            self.api_base = (str(api_base).strip() or DEFAULT_AI_API_BASE).rstrip("/")
        if api_key is not None:
            self.api_key = str(api_key).strip()
        if model is not None:
            self.model = str(model).strip() or DEFAULT_AI_MODEL
        if min_confidence is not None:
            self.min_confidence = max(0.5, min(0.99, float(min_confidence)))
        if timeout_sec is not None:
            self.timeout_sec = max(1.5, min(20.0, float(timeout_sec)))
        if proxy is not None:
            self.proxy = _normalize_httpx_proxy(proxy)
        # Reset circuit breaker on config reload
        self._fail_streak = 0
        self._circuit_open_until = 0.0

    def is_ready(self) -> bool:
        return bool(self.enabled and self.api_key and self.api_base and self.model)

    def _endpoint_url(self) -> str:
        base = self.api_base.rstrip("/")
        if base.endswith("/chat/completions"):
            return base
        return f"{base}/chat/completions"

    def _client_kwargs(self) -> dict:
        kw: dict = {"timeout": httpx.Timeout(self.timeout_sec, connect=min(self.timeout_sec, 4.0))}
        if self.proxy:
            kw["proxy"] = self.proxy
        return kw

    def _headers(self) -> dict:
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }

    def _note_failure(self, err: str) -> None:
        self.last_error = err[:200]
        self._fail_streak += 1
        if self._fail_streak >= _CIRCUIT_BREAKER_THRESHOLD:
            self._circuit_open_until = time.monotonic() + _CIRCUIT_BREAKER_COOLDOWN_SEC
            logger.warning(
                "AIAdvisor circuit breaker tripped after %d failures (cooldown %.0fs): %s",
                self._fail_streak, _CIRCUIT_BREAKER_COOLDOWN_SEC, self.last_error,
            )

    def _note_success(self) -> None:
        self._fail_streak = 0
        self._circuit_open_until = 0.0
        self.last_error = None

    def _is_circuit_open(self) -> bool:
        return time.monotonic() < self._circuit_open_until

    def _extract_content(self, body: dict) -> str:
        choices = body.get("choices") or []
        if not choices or not isinstance(choices[0], dict):
            return ""
        msg = choices[0].get("message") or {}
        return str(msg.get("content") or "")

    def _format_exc_error(self, exc: Exception) -> str:
        msg = str(exc).strip()
        raw = f"{type(exc).__name__}: {msg}" if msg else type(exc).__name__
        return raw.replace(self.api_key, "***") if self.api_key else raw

    async def _call_llm_async(self, messages: list[dict], max_tokens: int = 320) -> tuple[Optional[str], int, Optional[str]]:
        t0 = time.monotonic()
        url = self._endpoint_url()
        payload: dict = {
            "model": self.model,
            "messages": messages,
            "temperature": 0.1,
            "max_tokens": max_tokens,
            "response_format": {"type": "json_object"},
        }
        try:
            async with httpx.AsyncClient(**self._client_kwargs()) as client:
                resp = await client.post(url, headers=self._headers(), json=payload)
                if resp.status_code == 400:
                    # Fallback for models/endpoints (e.g., some SenseNova models) that reject response_format
                    payload.pop("response_format", None)
                    resp = await client.post(url, headers=self._headers(), json=payload)
                if resp.status_code >= 400:
                    detail = (resp.text or "").strip().replace("\n", " ")[:220]
                    raise RuntimeError(f"HTTP {resp.status_code}: {detail or resp.reason_phrase}")
                body = resp.json()
            ms = int((time.monotonic() - t0) * 1000)
            self._note_success()
            return self._extract_content(body), ms, None
        except Exception as exc:
            ms = int((time.monotonic() - t0) * 1000)
            err_s = self._format_exc_error(exc)
            self._note_failure(err_s)
            return None, ms, err_s

    def _call_llm_sync(self, messages: list[dict], max_tokens: int = 320) -> tuple[Optional[str], int, Optional[str]]:
        t0 = time.monotonic()
        url = self._endpoint_url()
        payload: dict = {
            "model": self.model,
            "messages": messages,
            "temperature": 0.1,
            "max_tokens": max_tokens,
            "response_format": {"type": "json_object"},
        }
        try:
            with httpx.Client(**self._client_kwargs()) as client:
                resp = client.post(url, headers=self._headers(), json=payload)
                if resp.status_code == 400:
                    payload.pop("response_format", None)
                    resp = client.post(url, headers=self._headers(), json=payload)
                if resp.status_code >= 400:
                    detail = (resp.text or "").strip().replace("\n", " ")[:220]
                    raise RuntimeError(f"HTTP {resp.status_code}: {detail or resp.reason_phrase}")
                body = resp.json()
            ms = int((time.monotonic() - t0) * 1000)
            self._note_success()
            return self._extract_content(body), ms, None
        except Exception as exc:
            ms = int((time.monotonic() - t0) * 1000)
            err_s = self._format_exc_error(exc)
            self._note_failure(err_s)
            return None, ms, err_s

    def _normalize_entry_result(self, raw_text: Optional[str], ms: int, err: Optional[str]) -> dict:
        if err or not raw_text:
            return {"decision": "approve", "confidence": 0.0, "reason": f"AI跳过({err or '空响应'})", "latency_ms": ms, "skipped": True}
        parsed = _parse_json_verdict(raw_text)
        if not parsed:
            return {"decision": "approve", "confidence": 0.0, "reason": "AI返回非JSON已自动放行", "latency_ms": ms, "skipped": True}
        dec = str(parsed.get("decision") or "approve").strip().lower()
        if dec not in ("approve", "reject"):
            dec = "approve"
        try:
            conf = max(0.0, min(1.0, float(parsed.get("confidence", 0.0))))
        except (TypeError, ValueError):
            conf = 0.0
        reason = str(parsed.get("reason") or "")[:120]
        return {"decision": dec, "confidence": conf, "reason": reason, "latency_ms": ms, "skipped": False}

    def _normalize_exit_result(self, raw_text: Optional[str], ms: int, err: Optional[str]) -> dict:
        if err or not raw_text:
            return {"decision": "hold", "confidence": 0.0, "reason": f"AI跳过({err or '空响应'})", "latency_ms": ms, "skipped": True}
        parsed = _parse_json_verdict(raw_text)
        if not parsed:
            return {"decision": "hold", "confidence": 0.0, "reason": "AI返回非JSON维持持有", "latency_ms": ms, "skipped": True}
        dec = str(parsed.get("decision") or "hold").strip().lower()
        if dec not in ("hold", "close"):
            dec = "hold"
        try:
            conf = max(0.0, min(1.0, float(parsed.get("confidence", 0.0))))
        except (TypeError, ValueError):
            conf = 0.0
        reason = str(parsed.get("reason") or "")[:120]
        return {"decision": dec, "confidence": conf, "reason": reason, "latency_ms": ms, "skipped": False}

    async def review_entry(self, snapshot: Dict[str, Any]) -> dict:
        if not self.is_ready() or self._is_circuit_open():
            return {"decision": "approve", "confidence": 0.0, "reason": "AI未启用或熔断中", "latency_ms": 0, "skipped": True}
        raw, ms, err = await self._call_llm_async(_build_entry_messages(snapshot))
        return self._normalize_entry_result(raw, ms, err)

    async def review_position(self, snapshot: Dict[str, Any]) -> dict:
        if not self.is_ready() or self._is_circuit_open():
            return {"decision": "hold", "confidence": 0.0, "reason": "AI未启用或熔断中", "latency_ms": 0, "skipped": True}
        raw, ms, err = await self._call_llm_async(_build_exit_messages(snapshot))
        return self._normalize_exit_result(raw, ms, err)

    def review_entry_sync(self, snapshot: Dict[str, Any]) -> dict:
        """Synchronous entry review for Backtester (when use_ai=True)."""
        if not (self.api_key and self.api_base and self.model) or self._is_circuit_open():
            return {"decision": "approve", "confidence": 0.0, "reason": "AI未配置或熔断中", "latency_ms": 0, "skipped": True}
        raw, ms, err = self._call_llm_sync(_build_entry_messages(snapshot))
        return self._normalize_entry_result(raw, ms, err)

    def review_position_sync(self, snapshot: Dict[str, Any]) -> dict:
        """Synchronous 15m position review for Backtester (when use_ai=True and mode=open_and_exit)."""
        if not (self.api_key and self.api_base and self.model) or self._is_circuit_open():
            return {"decision": "hold", "confidence": 0.0, "reason": "AI未配置或熔断中", "latency_ms": 0, "skipped": True}
        raw, ms, err = self._call_llm_sync(_build_exit_messages(snapshot))
        return self._normalize_exit_result(raw, ms, err)

    def should_block_entry(self, verdict: dict) -> bool:
        return (
            not verdict.get("skipped")
            and self.mode in ("veto_open", "open_and_exit")
            and verdict.get("decision") == "reject"
            and float(verdict.get("confidence") or 0.0) >= self.min_confidence
        )

    def should_exit_position(self, verdict: dict) -> bool:
        return (
            not verdict.get("skipped")
            and self.mode == "open_and_exit"
            and verdict.get("decision") == "close"
            and float(verdict.get("confidence") or 0.0) >= self.min_confidence
        )

    async def test_connection(self) -> dict:
        """Ping the configured LLM endpoint and verify valid JSON response."""
        if not self.api_key:
            return {"ok": False, "error": "请先填写 AI API Key", "latency_ms": 0}
        msgs = [
            {"role": "system", "content": '仅返回严格JSON：{"ok":true,"msg":"connected"}'},
            {"role": "user", "content": "ping"},
        ]
        raw, ms, err = await self._call_llm_async(msgs, max_tokens=120)
        if err:
            return {"ok": False, "error": err, "latency_ms": ms}
        return {"ok": True, "reply": (raw or "")[:120], "latency_ms": ms, "model": self.model}

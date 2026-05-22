"""Rokid RCS / OpenClaw Gateway-compatible platform adapter.

This adapter speaks the Rokid RCS WebSocket bridge protocol used by
``rokid-openclaw-gateway-compatible`` and maps inbound Rokid requests into
Hermes gateway ``MessageEvent`` objects.

Secrets are intentionally read from config/env and redacted in logs.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

try:  # aiohttp ships with websocket client support and is already used by gateway.
    import aiohttp
    AIOHTTP_AVAILABLE = True
except ImportError:  # pragma: no cover - exercised by requirement check
    aiohttp = None  # type: ignore[assignment]
    AIOHTTP_AVAILABLE = False

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import BasePlatformAdapter, MessageEvent, MessageType, SendResult, proxy_kwargs_for_aiohttp

logger = logging.getLogger(__name__)

DEFAULT_WS_URL = "wss://rcs.rokid.com/claw/ws/link"
DEFAULT_RECONNECT_MAX_RETRIES = 0  # 0/negative means retry forever.
DEFAULT_RECONNECT_BASE_DELAY_MS = 1000
DEFAULT_RECONNECT_MAX_DELAY_MS = 30000


def _env_or_value(value: Any) -> str:
    """Resolve ``${VAR}`` or ``env:VAR`` config placeholders."""
    if value is None:
        return ""
    text = str(value).strip()
    if text.startswith("${") and text.endswith("}"):
        return os.getenv(text[2:-1], "")
    if text.startswith("env:"):
        return os.getenv(text[4:], "")
    return text


def redact_secret(value: str | None, *, keep: int = 4) -> str:
    """Return a log-safe secret representation."""
    if not value:
        return ""
    value = str(value)
    if len(value) <= keep * 2:
        return "*" * len(value)
    return f"{value[:keep]}...{value[-keep:]}"


def build_ws_url(ws_url: str, link_code: str, link_secret: str) -> str:
    """Build the authenticated Rokid RCS websocket URL."""
    parts = urlsplit(ws_url)
    query = dict(parse_qsl(parts.query, keep_blank_values=True))
    query["linkCode"] = link_code
    query["linkSecret"] = link_secret
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


def redact_ws_url(url: str) -> str:
    """Redact linkSecret in a websocket URL for logs/tests."""
    parts = urlsplit(url)
    query = []
    for key, value in parse_qsl(parts.query, keep_blank_values=True):
        if key.lower() in {"linksecret", "secret", "token", "apikey", "api_key"}:
            value = redact_secret(value)
        query.append((key, value))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))


def _first_text(messages: list[dict[str, Any]]) -> str:
    chunks: list[str] = []
    for msg in messages:
        if msg.get("type") == "text" and msg.get("text"):
            chunks.append(str(msg["text"]))
    return "\n".join(chunks).strip()


def _image_urls(messages: list[dict[str, Any]]) -> list[str]:
    return [str(m["image_url"]) for m in messages if m.get("type") == "image" and m.get("image_url")]


@dataclass
class RokidRequest:
    request_id: str
    messages: list[dict[str, Any]]
    session_key: Optional[str] = None
    history: list[dict[str, Any]] = field(default_factory=list)
    raw: dict[str, Any] = field(default_factory=dict)

    @property
    def text(self) -> str:
        return _first_text(self.messages)

    @property
    def images(self) -> list[str]:
        return _image_urls(self.messages)


def parse_inbound_frame(raw: str | bytes | dict[str, Any]) -> RokidRequest | dict[str, str] | None:
    """Parse an inbound Rokid frame.

    Returns ``RokidRequest`` for chat requests, ``{"type": "cancel", ...}`` for
    cancellations, or ``None`` for unrecognized frames.
    """
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        data = json.loads(raw)
    else:
        data = raw
    if not isinstance(data, dict):
        return None

    if data.get("type") == "cancel" and data.get("requestId"):
        return {"type": "cancel", "requestId": str(data["requestId"])}

    messages = data.get("messages", data.get("message"))
    request_id = data.get("requestId", data.get("message_id"))
    if not isinstance(messages, list) or not request_id:
        return None
    normalized = [m for m in messages if isinstance(m, dict)]
    return RokidRequest(
        request_id=str(request_id),
        messages=normalized,
        session_key=str(data["sessionKey"]) if data.get("sessionKey") else None,
        history=data.get("history") if isinstance(data.get("history"), list) else [],
        raw=data,
    )


def make_answer_frame(request_id: str, agent_id: str, text: str, *, done: bool = False) -> dict[str, Any]:
    return {
        "event": "done" if done else "message",
        "data": {
            "role": "agent",
            "message_id": request_id,
            "agent_id": agent_id,
            "answer_stream": "" if done else text,
            "is_finish": bool(done),
            "type": "answer",
        },
    }


def make_error_frame(request_id: str, code: str, message: str) -> dict[str, Any]:
    return {"type": "error", "requestId": request_id, "code": code, "message": message}


def make_tool_call_frame(request_id: str, agent_id: str, tool_call: dict[str, Any]) -> dict[str, Any]:
    return {
        "event": "done",
        "data": {
            "role": "agent",
            "message_id": request_id,
            "agent_id": agent_id,
            "is_finish": True,
            "type": "tool_call",
            "tool_call": tool_call,
        },
    }


def backoff_delay(attempt: int, base_ms: int, max_ms: int = DEFAULT_RECONNECT_MAX_DELAY_MS) -> float:
    delay = base_ms * (2 ** max(attempt, 0))
    jitter = random.random() * max(base_ms, 1)
    return min(delay + jitter, max_ms) / 1000.0


def check_rokid_requirements() -> bool:
    return AIOHTTP_AVAILABLE


class RokidAdapter(BasePlatformAdapter):
    """Hermes gateway adapter for Rokid RCS websocket bridge."""

    def __init__(self, config: PlatformConfig):
        super().__init__(config, Platform.ROKID)
        extra = config.extra or {}
        self.ws_url = str(extra.get("ws_url") or extra.get("wsUrl") or DEFAULT_WS_URL)
        self.link_code = _env_or_value(extra.get("link_code") or extra.get("linkCode") or os.getenv("ROKID_LINK_CODE"))
        self.link_secret = _env_or_value(extra.get("link_secret") or extra.get("linkSecret") or os.getenv("ROKID_LINK_SECRET"))
        self.agent_id = str(extra.get("agent_id") or extra.get("agentId") or "hermes")
        self.reconnect_max_retries = int(extra.get("reconnect_max_retries", extra.get("reconnectMaxRetries", DEFAULT_RECONNECT_MAX_RETRIES)))
        self.reconnect_base_delay_ms = int(extra.get("reconnect_base_delay_ms", extra.get("reconnectBaseDelayMs", DEFAULT_RECONNECT_BASE_DELAY_MS)))
        self.reconnect_max_delay_ms = int(extra.get("reconnect_max_delay_ms", extra.get("reconnectMaxDelayMs", DEFAULT_RECONNECT_MAX_DELAY_MS)))
        self.proxy_url = extra.get("proxy") or os.getenv("ROKID_PROXY")
        self._session: Optional[aiohttp.ClientSession] = None  # type: ignore[name-defined]
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None  # type: ignore[name-defined]
        self._listen_task: Optional[asyncio.Task] = None
        self._stop_event = asyncio.Event()
        self._active_request_to_chat: dict[str, str] = {}

    @property
    def full_ws_url(self) -> str:
        return build_ws_url(self.ws_url, self.link_code, self.link_secret)

    def safe_config_for_log(self) -> dict[str, Any]:
        return {
            "ws_url": self.ws_url,
            "link_code": self.link_code,
            "link_secret": redact_secret(self.link_secret),
            "reconnect_max_retries": self.reconnect_max_retries,
            "reconnect_base_delay_ms": self.reconnect_base_delay_ms,
        }

    async def connect(self) -> bool:
        if not self.link_code or not self.link_secret:
            logger.error("[rokid] Missing linkCode/linkSecret. Set platforms.rokid.extra or ROKID_LINK_CODE/ROKID_LINK_SECRET.")
            return False
        self._stop_event.clear()
        self._listen_task = asyncio.create_task(self._run_forever())
        self._mark_connected()
        logger.info("[rokid] Adapter started: %s", self.safe_config_for_log())
        return True

    async def disconnect(self) -> None:
        self._stop_event.set()
        if self._listen_task:
            self._listen_task.cancel()
            await asyncio.gather(self._listen_task, return_exceptions=True)
            self._listen_task = None
        if self._ws and not self._ws.closed:
            await self._ws.close(code=1000, message=b"Hermes gateway stopping")
        self._ws = None
        if self._session:
            await self._session.close()
        self._session = None
        self._mark_disconnected()
        logger.info("[rokid] Disconnected")

    async def _run_forever(self) -> None:
        attempt = 0
        session_kwargs, request_kwargs = proxy_kwargs_for_aiohttp(self.proxy_url)
        self._session = aiohttp.ClientSession(**session_kwargs)  # type: ignore[union-attr]
        while not self._stop_event.is_set():
            try:
                url = self.full_ws_url
                logger.info("[rokid] Connecting to %s (attempt=%d)", redact_ws_url(url), attempt + 1)
                async with self._session.ws_connect(url, heartbeat=30, **request_kwargs) as ws:
                    self._ws = ws
                    attempt = 0
                    logger.info("[rokid] Connected to %s", self.ws_url)
                    await self._send_frame({"type": "status", "connected": True})
                    async for msg in ws:
                        if msg.type == aiohttp.WSMsgType.TEXT:
                            await self._handle_raw_message(msg.data)
                        elif msg.type == aiohttp.WSMsgType.BINARY:
                            await self._handle_raw_message(msg.data)
                        elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if not self._stop_event.is_set():
                    logger.warning("[rokid] WebSocket loop error: %s", exc)
            finally:
                self._ws = None

            if self._stop_event.is_set():
                break
            if self.reconnect_max_retries > 0 and attempt >= self.reconnect_max_retries:
                logger.error("[rokid] Reconnect retries exhausted (%d)", self.reconnect_max_retries)
                break
            delay = backoff_delay(attempt, self.reconnect_base_delay_ms, self.reconnect_max_delay_ms)
            attempt += 1
            logger.info("[rokid] Reconnecting in %.1fs", delay)
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
            except asyncio.TimeoutError:
                pass

    async def _handle_raw_message(self, raw: str | bytes) -> None:
        try:
            frame = parse_inbound_frame(raw)
        except Exception as exc:
            logger.warning("[rokid] Invalid inbound JSON: %s", exc)
            return
        if frame is None:
            logger.debug("[rokid] Ignoring unrecognized frame")
            return
        if isinstance(frame, dict) and frame.get("type") == "cancel":
            await self._handle_cancel(str(frame["requestId"]))
            return
        assert isinstance(frame, RokidRequest)
        await self._handle_request(frame)

    async def _handle_request(self, req: RokidRequest) -> None:
        chat_id = req.session_key or req.request_id or self.link_code
        self._active_request_to_chat[req.request_id] = chat_id
        source = self.build_source(
            chat_id=chat_id,
            chat_name=f"Rokid {self.link_code}",
            chat_type="dm",
            user_id=self.link_code,
            user_name="Rokid User",
        )
        text = req.text or "[Rokid image message]"
        event = MessageEvent(
            text=text,
            message_type=MessageType.PHOTO if req.images else MessageType.TEXT,
            source=source,
            raw_message=req.raw,
            message_id=req.request_id,
            media_urls=req.images,
            media_types=["image"] * len(req.images),
        )
        await self.handle_message(event)

    async def _handle_cancel(self, request_id: str) -> None:
        chat_id = self._active_request_to_chat.get(request_id)
        if not chat_id:
            return
        source = self.build_source(chat_id=chat_id, chat_type="dm", user_id=self.link_code)
        session_key = source.chat_id
        # BasePlatformAdapter keys can include more than chat_id depending config;
        # use a /stop command as the least-invasive integration path.
        event = MessageEvent(text="/stop", message_type=MessageType.COMMAND, source=source, message_id=f"{request_id}:cancel")
        await self.handle_message(event)

    async def _send_frame(self, frame: dict[str, Any]) -> SendResult:
        if not self._ws or self._ws.closed:
            return SendResult(success=False, error="Rokid websocket is not connected", retryable=True)
        raw = json.dumps(frame, ensure_ascii=False)
        await self._ws.send_str(raw)
        return SendResult(success=True, message_id=frame.get("data", {}).get("message_id") if isinstance(frame.get("data"), dict) else None)

    async def send(self, chat_id: str, content: str, reply_to: Optional[str] = None, metadata: Optional[Dict[str, Any]] = None) -> SendResult:
        request_id = reply_to or chat_id or str(uuid.uuid4())
        result = await self._send_frame(make_answer_frame(request_id, self.agent_id, content, done=False))
        if not result.success:
            return result
        return await self._send_frame(make_answer_frame(request_id, self.agent_id, "", done=True))

    async def send_typing(self, chat_id: str) -> None:
        # Rokid bridge protocol has no typing frame.
        return None

    async def send_image(self, chat_id: str, image_url: str, caption: Optional[str] = None, metadata: Optional[Dict[str, Any]] = None) -> SendResult:
        text = f"{caption or ''}\n{image_url}".strip()
        return await self.send(chat_id, text)

    async def get_chat_info(self, chat_id: str) -> Dict[str, Any]:
        return {"name": f"Rokid {self.link_code}", "type": "dm", "chat_id": chat_id}

    async def send_device_tool_call(self, request_id: str, tool_call: dict[str, Any]) -> SendResult:
        """Send a Rokid device command frame.

        Tool registration is intentionally left as an extension hook because Hermes
        tools are global, while device commands need the active Rokid request/ws.
        """
        return await self._send_frame(make_tool_call_frame(request_id, self.agent_id, tool_call))

# -*- coding: utf-8 -*-
"""MCP server exposing Bilibili live stream perception (ASR + danmaku + frames + history)."""

from __future__ import annotations

import asyncio
import base64
import hmac
import json
import math
import os
import tempfile
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence
from urllib.parse import urlparse

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ImageContent, TextContent
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp, Receive, Scope, Send

from . import __version__
from .bili.api import BiliAPIError
from .config import Config, is_loopback_host
from .core.manager import ASRUnavailableError, RoomLimitError, RoomManager
from .util.log import get_logger
from .util.timezone import format_timestamp

logger = get_logger("bili.mcp")

# Strict parameter ceilings at the MCP boundary (F-06)
MAX_CHARS_CEILING = 50_000
MAX_DANMAKU_CEILING = 500
MAX_LIMIT_CEILING = 100
MAX_WINDOW_SEC = 86_400.0
MAX_DURATION_MIN = 1_440.0
MAX_START_MIN = 1_440.0
MAX_DAYS = 3_650

SERVER_INSTRUCTIONS = (
    "Bilibili live stream perception and danmaku interaction server. "
    "For LIVE / FOLLOWED rooms: use get_room_info to check status without following; "
    "follow_room to add a room to this MCP server's local observation list (polls while offline and automatically starts "
    "ASR + danmaku collection as soon as it goes live; does NOT modify your Bilibili account's follow list); "
    "list_followed_rooms to inspect all followed rooms; get_live_snapshot to fetch merged speech/danmaku timeline "
    "(includes your account uname/uid and viewer uids; pass since_ts for incremental polling); "
    "get_live_frame to grab a frame on demand; send_danmaku to send normal or reply_mid danmaku; "
    "search_live_history to search/list the current live session; and unfollow_room when done. "
    "For PAST / OFFLINE sessions: use list_sessions, get_session_timeline, and search_sessions. "
    "All tool error responses share the unified shape {ok: false, error_code, error, retryable}."
)


def _json_text(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False, indent=2)


def _log_tool_done(tool: str, started: float, *, ok: bool = True, **fields: Any) -> None:
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    extra = " ".join(f"{k}={v}" for k, v in fields.items() if v is not None and v != "")
    if extra:
        logger.info("MCP tool=%s ok=%s elapsed_ms=%.1f %s", tool, ok, elapsed_ms, extra)
    else:
        logger.info("MCP tool=%s ok=%s elapsed_ms=%.1f", tool, ok, elapsed_ms)


# ---------------------------------------------------------------- Parameter Validation (F-06)


def _check_finite(name: str, value: float) -> float:
    val = float(value)
    if not math.isfinite(val):
        raise ValueError(f"{name} must be a finite number")
    return val


def _validate_room_id(room_id: int, *, required: bool = True) -> int:
    rid = int(room_id)
    if required and rid <= 0:
        raise ValueError("room_id must be a positive integer")
    if not required and rid < 0:
        raise ValueError("room_id must be >= 0")
    return rid


def _validate_bounded_int(name: str, value: int, *, min_val: int, max_val: int) -> int:
    ival = int(value)
    if ival < min_val:
        raise ValueError(f"{name} must be >= {min_val}")
    return min(ival, max_val)


def _validate_bounded_float(name: str, value: float, *, min_val: float, max_val: float) -> float:
    fval = _check_finite(name, value)
    if fval < min_val:
        raise ValueError(f"{name} must be >= {min_val}")
    return min(fval, max_val)


def _validate_non_negative_ts(name: str, value: float) -> float:
    fval = _check_finite(name, value)
    if fval < 0:
        raise ValueError(f"{name} must be >= 0")
    return fval


# ---------------------------------------------------------------- Sanitized Error Boundary (F-03)


def _error_payload(tool_name: str, exc: Exception, **context: Any) -> Dict[str, Any]:
    """Convert exceptions into unified {ok: false, error_code, error, retryable} dicts without leaking internals."""
    base: Dict[str, Any] = {"ok": False, **{k: v for k, v in context.items() if v is not None}}

    if isinstance(exc, ValueError):
        return {**base, "error_code": "invalid_argument", "error": str(exc), "retryable": False}
    if isinstance(exc, KeyError):
        rid = context.get("room_id")
        msg = (
            f"room {rid} is not being followed. Call follow_room({rid}) first."
            if rid is not None
            else "requested room is not being followed"
        )
        return {**base, "error_code": "room_not_followed", "error": msg, "retryable": False}
    if isinstance(exc, FileNotFoundError):
        return {**base, "error_code": "not_found", "error": "requested resource was not found", "retryable": False}
    if isinstance(exc, RoomLimitError):
        return {
            **base,
            "error_code": "room_limit_reached",
            "error": f"max concurrent followed rooms limit ({exc.limit}) reached; call unfollow_room first",
            "retryable": False,
            "max_concurrent_rooms": exc.limit,
            "active_rooms": exc.active_rooms,
        }
    if isinstance(exc, ASRUnavailableError):
        return {
            **base,
            "error_code": "asr_unavailable",
            "error": "speech recognition model is not ready on the server",
            "retryable": False,
        }
    if isinstance(exc, BiliAPIError):
        logger.warning("MCP tool %s upstream Bilibili API error: %s", tool_name, exc)
        return {
            **base,
            "error_code": "upstream_api_error",
            "upstream_code": exc.code,
            "error": "bilibili upstream API request failed",
            "retryable": not exc.is_risk and not exc.is_auth,
        }

    logger.exception("MCP tool %s unexpected error", tool_name)
    return {**base, "error_code": "internal_error", "error": "internal server error", "retryable": False}


# ---------------------------------------------------------------- Security Guards (F-01 / F-02)


def _expand_allowed_hosts(raw_hosts: Sequence[str]) -> List[str]:
    out: List[str] = []
    seen: set[str] = set()
    for item in raw_hosts:
        h = (item or "").strip()
        if not h:
            continue
        candidates = [h]
        # Allow both bare host (e.g. "bili.example.com") and explicit port ("bili.example.com:*")
        if ":" not in h:
            candidates.append(f"{h}:*")
        for c in candidates:
            if c not in seen:
                seen.add(c)
                out.append(c)
    return out


def _derive_allowed_origins(allowed_hosts: Sequence[str], explicit_origins: Sequence[str]) -> List[str]:
    if explicit_origins:
        return [o.strip() for o in explicit_origins if (o or "").strip()]
    origins: List[str] = []
    seen: set[str] = set()
    for h in allowed_hosts:
        for scheme in ("http", "https"):
            origin = f"{scheme}://{h}"
            if origin not in seen:
                seen.add(origin)
                origins.append(origin)
    return origins


def build_transport_security(cfg: Config) -> TransportSecuritySettings:
    """Build DNS rebinding / Host header protection settings (F-02).

    - Explicit `mcp.allowed_hosts`: enable strict Host/Origin protection with configured allowlist.
    - Loopback bind (`127.0.0.1` / `localhost` / `::1`): enable strict loopback Host/Origin protection.
    - Non-loopback bind without `allowed_hosts`: Bearer auth is already enforced (F-01); allow
      reverse-proxy Host headers while advising `BILI_MCP_ALLOWED_HOSTS` for extra hardening.
    """
    if cfg.mcp.allowed_hosts:
        hosts = _expand_allowed_hosts(cfg.mcp.allowed_hosts)
        origins = _derive_allowed_origins(hosts, cfg.mcp.allowed_origins)
        return TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=hosts,
            allowed_origins=origins,
        )

    if is_loopback_host(cfg.mcp.host):
        loopback_hosts = [
            "127.0.0.1",
            "127.0.0.1:*",
            "localhost",
            "localhost:*",
            "[::1]",
            "[::1]:*",
        ]
        loopback_origins = [f"http://{h}" for h in loopback_hosts]
        return TransportSecuritySettings(
            enable_dns_rebinding_protection=True,
            allowed_hosts=loopback_hosts,
            allowed_origins=loopback_origins,
        )

    logger.info(
        "Non-loopback bind (%s) without BILI_MCP_ALLOWED_HOSTS: Host allowlist disabled for reverse-proxy compatibility "
        "(cross-origin browser requests are still rejected by OriginGuardMiddleware); "
        "set BILI_MCP_ALLOWED_HOSTS=your.domain.com for strict Host/Origin allowlist enforcement.",
        cfg.mcp.host,
    )
    return TransportSecuritySettings(enable_dns_rebinding_protection=False)


def _normalize_host_port(host_port: str, scheme: str = "") -> str:
    val = (host_port or "").strip().lower()
    if scheme == "http" and val.endswith(":80"):
        return val[:-3]
    if scheme == "https" and val.endswith(":443"):
        return val[:-4]
    return val


class OriginGuardMiddleware:
    """Reject cross-origin browser requests when Host allowlist is not explicitly configured."""

    def __init__(self, app: ASGIApp, skip_paths: Sequence[str] = ("/healthz",)):
        self._app = app
        self._skip = set(skip_paths)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        path = scope.get("path", "")
        if path in self._skip:
            await self._app(scope, receive, send)
            return

        origin = ""
        host = ""
        for key, value in scope.get("headers") or ():
            low = key.lower()
            if low == b"origin":
                origin = value.decode("latin-1").strip()
            elif low == b"host":
                host = value.decode("latin-1").strip()

        if origin:
            parsed = urlparse(origin)
            origin_scheme = (parsed.scheme or "").lower()
            origin_netloc = _normalize_host_port(parsed.netloc, origin_scheme)
            req_host = _normalize_host_port(host, origin_scheme)
            if not origin_netloc or not req_host or origin_netloc != req_host:
                logger.warning("HTTP 403 cross-origin request rejected origin=%s host=%s", origin, host)
                resp = JSONResponse(
                    {
                        "ok": False,
                        "error_code": "forbidden_origin",
                        "error": "Cross-origin request rejected; configure BILI_MCP_ALLOWED_HOSTS if browser access is intended",
                        "retryable": False,
                    },
                    status_code=403,
                )
                await resp(scope, receive, send)
                return

        await self._app(scope, receive, send)


def _write_bytes_atomic(out_path: Path, data: bytes) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path: Optional[str] = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="wb",
            dir=str(out_path.parent),
            prefix=f".{out_path.stem}.",
            suffix=".tmp",
            delete=False,
        ) as f:
            tmp_path = f.name
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, out_path)
        tmp_path = None
    finally:
        if tmp_path:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


class RequestLogMiddleware:
    """Pure ASGI request/response timing logger for MCP HTTP traffic (streaming-safe, skips /healthz)."""

    def __init__(self, app: ASGIApp, skip_paths: Sequence[str] = ("/healthz",)):
        self._app = app
        self._skip = set(skip_paths)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        path = scope.get("path", "")
        if path in self._skip:
            await self._app(scope, receive, send)
            return

        method = scope.get("method", "?")
        sid = ""
        for key, value in scope.get("headers") or ():
            if key.lower() == b"mcp-session-id":
                raw_sid = value.decode("latin-1").strip()
                sid = raw_sid[:8]
                break
        sid_tag = f" sid={sid}" if sid else ""

        t0 = time.perf_counter()
        status_code: Optional[int] = None
        logger.info("HTTP -> %s %s%s", method, path, sid_tag)

        async def _send_wrapper(message: Dict[str, Any]) -> None:
            nonlocal status_code
            if message.get("type") == "http.response.start":
                status_code = int(message.get("status", 0))
            await send(message)

        try:
            await self._app(scope, receive, _send_wrapper)
        finally:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            logger.info(
                "HTTP <- %s %s status=%s elapsed_ms=%.1f%s",
                method,
                path,
                status_code if status_code is not None else "disconnected",
                elapsed_ms,
                sid_tag,
            )


class BearerAuthMiddleware:
    """Pure ASGI Bearer token guard (streaming-safe, never buffers SSE/chunked responses)."""

    def __init__(self, app: ASGIApp, token: str, exempt_paths: Sequence[str] = ("/healthz",)):
        self._app = app
        self._expected = f"Bearer {token}"
        self._exempt = set(exempt_paths)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        path = scope.get("path", "")
        if path in self._exempt:
            await self._app(scope, receive, send)
            return

        auth_header = ""
        for key, value in scope.get("headers") or ():
            if key.lower() == b"authorization":
                auth_header = value.decode("latin-1").strip()
                break

        if not auth_header or not hmac.compare_digest(auth_header, self._expected):
            logger.warning("HTTP 401 unauthorized %s %s", scope.get("method", "?"), path)
            resp = JSONResponse(
                {"error_code": "unauthorized", "error": "Missing or invalid Bearer token"},
                status_code=401,
                headers={"WWW-Authenticate": "Bearer"},
            )
            await resp(scope, receive, send)
            return

        await self._app(scope, receive, send)


def create_mcp_server(manager: RoomManager, cfg: Config) -> FastMCP:
    """Create and configure the FastMCP instance bound to a shared RoomManager."""
    transport_security = build_transport_security(cfg)

    mcp = FastMCP(
        name="bili-live-mcp",
        instructions=SERVER_INSTRUCTIONS,
        host=cfg.mcp.host,
        port=cfg.mcp.port,
        streamable_http_path=cfg.mcp.path,
        stateless_http=cfg.mcp.stateless_http,
        transport_security=transport_security,
    )

    # ---------------------------------------------------------------- Custom HTTP Routes

    @mcp.custom_route("/healthz", methods=["GET"])
    async def healthz(_request: Request) -> Response:
        return JSONResponse(
            {
                "service": "bili-live-mcp",
                "version": __version__,
                **manager.health(),
            }
        )

    # ---------------------------------------------------------------- Live Tools

    @mcp.tool(
        name="get_room_info",
        description=(
            "Query Bilibili live room metadata (online status, title, streamer, area, "
            "online count, live_time) without following or starting streams. Supports short and real room IDs. "
            "Note: live_time is null when offline; title/streamer may also be empty strings when offline (normal Bilibili API behavior)."
        ),
    )
    async def get_room_info(room_id: int) -> str:
        t0 = time.perf_counter()
        try:
            rid = _validate_room_id(room_id, required=True)
            info = await manager.get_room_info(rid)
            _log_tool_done("get_room_info", t0, ok=True, room_id=info.get("room_id"), live=info.get("is_live"))
            return _json_text(info)
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("get_room_info", exc, room_id=room_id)
            _log_tool_done("get_room_info", t0, ok=False, room_id=room_id, error=err.get("error_code"))
            return _json_text(err)

    @mcp.tool(
        name="follow_room",
        description=(
            "Add a Bilibili live room to this MCP server's local observation list (does NOT modify your Bilibili account's follow list; "
            "persisted across server restarts in data/followed_rooms.json). "
            "While offline, the server polls periodically and automatically starts audio X-ASR speech-to-text + danmaku/SC recording "
            "as soon as the streamer goes live. Safe to call repeatedly (idempotent). "
            "Note: when offline, title/streamer may be empty strings and live_time is null. "
            "asr_mode: '' (server default), 'segment' (VAD, filters pure BGM), or 'stream' (lower latency). "
            "Set enable_periodic_frame=true only if you need cached sub-second frames; otherwise frames are grabbed on demand."
        ),
    )
    async def follow_room(
        room_id: int,
        alias: str = "",
        asr_mode: str = "",
        enable_periodic_frame: Optional[bool] = None,
    ) -> str:
        t0 = time.perf_counter()
        try:
            rid = _validate_room_id(room_id, required=True)
            clean_alias = (alias or "").strip()[:64]
            mode = (asr_mode or "").strip() or None
            result = await manager.follow_room(
                rid,
                alias=clean_alias,
                asr_mode=mode,
                enable_periodic_frame=enable_periodic_frame,
            )
            _log_tool_done("follow_room", t0, ok=True, room_id=result["room"].get("room_id"), state=result["room"].get("state"))
            return _json_text(result)
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("follow_room", exc, room_id=room_id)
            _log_tool_done("follow_room", t0, ok=False, room_id=room_id, error=err.get("error_code"))
            return _json_text(err)

    @mcp.tool(
        name="unfollow_room",
        description=(
            "Remove a room from this MCP server's local observation list (does NOT modify your Bilibili account's follow list), "
            "close its ffmpeg audio pipeline and danmaku WebSocket, save the session archive, and free a concurrency slot."
        ),
    )
    async def unfollow_room(room_id: int) -> str:
        t0 = time.perf_counter()
        try:
            rid = _validate_room_id(room_id, required=True)
            result = await manager.unfollow_room(rid)
            _log_tool_done("unfollow_room", t0, ok=True, room_id=rid, stopped=result.get("stopped"))
            return _json_text(result)
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("unfollow_room", exc, room_id=room_id)
            _log_tool_done("unfollow_room", t0, ok=False, room_id=room_id, error=err.get("error_code"))
            return _json_text(err)

    @mcp.tool(
        name="list_followed_rooms",
        description=(
            "List all rooms currently followed in this MCP server's local observation list, with live/offline status, "
            "streamer/title, audio/danmaku health, buffered counts, resource limits, and the current Bilibili account (uname/uid)."
        ),
    )
    async def list_followed_rooms() -> str:
        t0 = time.perf_counter()
        rooms = manager.list_rooms()
        _log_tool_done("list_followed_rooms", t0, ok=True, count=len(rooms))
        return _json_text(
            {
                "account": manager.account_info(),
                "max_concurrent_rooms": cfg.app.max_concurrent_rooms,
                "rooms": rooms,
            }
        )

    @mcp.tool(
        name="get_live_snapshot",
        description=(
            "Get the latest live context for a followed room: room metadata plus a chronological "
            "timeline merging streamer speech transcripts and audience danmaku/SuperChat, plus your account (uname/uid). "
            "Pass since_seq from the previous response's latest_seq (lossless, immune to same-millisecond collisions) "
            "or since_ts from latest_ts for incremental polling (saves tokens). "
            "format: 'text' (default, compact timeline_text with viewer uids), 'json' (structured items only), or 'both'. "
            "Defaults include_frame=false for text-only agents; set include_frame=true to also attach a JPEG frame."
        ),
    )
    async def get_live_snapshot(
        room_id: int,
        window_sec: float = 300.0,
        since_ts: float = 0.0,
        since_seq: int = 0,
        max_danmaku: int = 50,
        max_chars: int = 6000,
        include_frame: bool = False,
        fresh_frame: bool = False,
        format: str = "text",
    ) -> List[TextContent | ImageContent]:
        t0 = time.perf_counter()
        try:
            rid = _validate_room_id(room_id, required=True)
            w_sec = _validate_bounded_float("window_sec", window_sec, min_val=0.0, max_val=MAX_WINDOW_SEC)
            s_ts = _validate_non_negative_ts("since_ts", since_ts)
            s_seq = int(since_seq)
            if s_seq < 0:
                raise ValueError("since_seq must be >= 0")
            m_dm = _validate_bounded_int("max_danmaku", max_danmaku, min_val=0, max_val=MAX_DANMAKU_CEILING)
            m_ch = _validate_bounded_int("max_chars", max_chars, min_val=1, max_val=MAX_CHARS_CEILING)
            fmt = (format or "text").strip().lower()
            if fmt not in {"text", "json", "both"}:
                raise ValueError(f"invalid format: {format} (expected text|json|both)")
            snapshot = manager.get_snapshot(
                rid,
                window_sec=w_sec,
                since_ts=s_ts if s_ts > 0 else None,
                since_seq=s_seq if s_seq > 0 else None,
                max_danmaku=m_dm,
                max_chars=m_ch,
                output_format=fmt,
            )
            snapshot["account"] = manager.account_info()
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("get_live_snapshot", exc, room_id=room_id)
            _log_tool_done("get_live_snapshot", t0, ok=False, room_id=room_id, error=err.get("error_code"))
            return [TextContent(type="text", text=_json_text(err))]

        contents: List[TextContent | ImageContent] = []
        if include_frame:
            try:
                frame, meta = await asyncio.wait_for(
                    manager.get_frame(rid, fresh=fresh_frame, timeout=10.0),
                    timeout=12.0,
                )
            except asyncio.TimeoutError:
                logger.warning("get_live_snapshot(%s) frame capture timed out (12s)", rid)
                frame, meta = None, {"error": "frame capture timed out"}
            except Exception as exc:  # noqa: BLE001
                logger.warning("get_live_snapshot(%s) frame capture failed: %s", rid, exc)
                frame, meta = None, {"error": "frame capture failed"}
            if frame is not None:
                snapshot["frame"] = {
                    "captured_at": format_timestamp(frame.ts, "%H:%M:%S"),
                    "age_sec": round(max(0.0, time.time() - frame.ts), 1),
                    "width": frame.width,
                    "height": frame.height,
                    "bytes": len(frame.jpeg),
                }
                contents.append(
                    ImageContent(
                        type="image",
                        data=base64.b64encode(frame.jpeg).decode("ascii"),
                        mimeType="image/jpeg",
                    )
                )
            else:
                snapshot["frame"] = {"available": False, "reason": meta.get("error", "unavailable")}

        contents.insert(0, TextContent(type="text", text=_json_text(snapshot)))
        _log_tool_done(
            "get_live_snapshot",
            t0,
            ok=True,
            room_id=snapshot["room"]["room_id"],
            state=snapshot["room"]["state"],
            returned=snapshot["counts"]["returned"],
            frame=include_frame,
        )
        return contents

    @mcp.tool(
        name="get_live_frame",
        description=(
            "Capture a single JPEG frame from a live Bilibili room (works for both followed and unfollowed live rooms). "
            "return_format: 'image' (MCP ImageContent, default), 'file' (save under data/frames and return path), "
            "or 'base64' (JSON with base64 JPEG string for text-only harnesses). "
            "On failure returns unified {ok: false, error_code, error, retryable} (e.g. room_offline, frame_capture_timeout)."
        ),
    )
    async def get_live_frame(
        room_id: int,
        fresh: bool = True,
        return_format: str = "image",
    ) -> List[TextContent | ImageContent]:
        t0 = time.perf_counter()
        try:
            rid = _validate_room_id(room_id, required=True)
            fmt = (return_format or "image").strip().lower()
            if fmt not in {"image", "file", "base64"}:
                raise ValueError(f"invalid return_format: {return_format} (expected image|file|base64)")
            try:
                frame, meta = await asyncio.wait_for(
                    manager.get_frame(rid, fresh=fresh, timeout=10.0),
                    timeout=12.0,
                )
            except asyncio.TimeoutError:
                frame = None
                meta = {
                    "ok": False,
                    "room_id": rid,
                    "error_code": "frame_capture_timeout",
                    "error": "frame capture timed out",
                    "retryable": True,
                }
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("get_live_frame", exc, room_id=room_id)
            _log_tool_done("get_live_frame", t0, ok=False, room_id=room_id, error=err.get("error_code"))
            return [TextContent(type="text", text=_json_text(err))]

        if frame is None:
            _log_tool_done("get_live_frame", t0, ok=False, room_id=meta.get("room_id", rid), error=meta.get("error_code"))
            return [TextContent(type="text", text=_json_text(meta))]

        meta["captured_at"] = format_timestamp(frame.ts, "%Y-%m-%d %H:%M:%S")
        if fmt == "file":
            try:
                out_dir = cfg.data_path / "frames"
                out_path = out_dir / f"{meta['room_id']}-latest.jpg"
                await asyncio.to_thread(_write_bytes_atomic, out_path, frame.jpeg)
                meta["file_path"] = str(out_path)
            except Exception as exc:  # noqa: BLE001
                err = _error_payload("get_live_frame", exc, room_id=meta.get("room_id", rid))
                _log_tool_done("get_live_frame", t0, ok=False, room_id=meta.get("room_id", rid), error=err.get("error_code"))
                return [TextContent(type="text", text=_json_text(err))]
            _log_tool_done("get_live_frame", t0, ok=True, room_id=meta["room_id"], fmt="file", bytes=len(frame.jpeg))
            return [TextContent(type="text", text=_json_text(meta))]

        b64 = base64.b64encode(frame.jpeg).decode("ascii")
        if fmt == "base64":
            meta["mime_type"] = "image/jpeg"
            meta["jpeg_base64"] = b64
            _log_tool_done("get_live_frame", t0, ok=True, room_id=meta["room_id"], fmt="base64", bytes=len(frame.jpeg))
            return [TextContent(type="text", text=_json_text(meta))]

        _log_tool_done("get_live_frame", t0, ok=True, room_id=meta["room_id"], fmt="image", bytes=len(frame.jpeg))
        return [
            TextContent(type="text", text=_json_text(meta)),
            ImageContent(type="image", data=b64, mimeType="image/jpeg"),
        ]

    @mcp.tool(
        name="send_danmaku",
        description=(
            "Send a danmaku message to a Bilibili live room (requires server login via data/cookies.json). "
            "Supports normal danmaku (reply_mid=0) or replying to a specific viewer by passing their uid as reply_mid "
            "(available in get_live_snapshot items). Note: Bilibili's normal danmaku length limit is typically ~30 characters "
            "(varies by account/medal), and single-line text is recommended. "
            "Always inspect 'ok', 'error_code', and 'retryable' in the response; do NOT blindly retry when retryable is false "
            "(e.g. room_muted, word_blocked_anchor, word_blocked_platform, message_too_long, not_logged_in, risk_control, "
            "or delivery_unknown where a network timeout occurred and Bilibili may have already received the message)."
        ),
    )
    async def send_danmaku(
        room_id: int,
        message: str,
        reply_mid: int = 0,
    ) -> str:
        t0 = time.perf_counter()
        try:
            rid = _validate_room_id(room_id, required=True)
            rmid = int(reply_mid)
            if rmid < 0:
                raise ValueError("reply_mid must be >= 0")
            res = await manager.send_danmaku(rid, message, reply_mid=rmid)
            _log_tool_done("send_danmaku", t0, ok=bool(res.get("ok")), room_id=res.get("room_id"), error=res.get("error_code"))
            return _json_text(res)
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("send_danmaku", exc, room_id=room_id)
            _log_tool_done("send_danmaku", t0, ok=False, room_id=room_id, error=err.get("error_code"))
            return _json_text(err)

    @mcp.tool(
        name="search_live_history",
        description=(
            "Search or list earlier speech transcripts, regular danmaku, or SuperChats in a followed room's current live session. "
            "query uses case-insensitive substring matching (NOT regex/wildcards). "
            "Pass query='' (empty string) to list entries of the given kind (e.g. kind='super_chat' to list all SCs). "
            "order: 'desc' (default, newest first, returns the latest N entries) or 'asc' (oldest first, returns earliest N). "
            "kind: 'all' | 'speech' | 'danmaku' | 'super_chat'."
        ),
    )
    async def search_live_history(
        room_id: int,
        query: str = "",
        kind: str = "all",
        limit: int = 20,
        order: str = "desc",
    ) -> str:
        t0 = time.perf_counter()
        try:
            rid = _validate_room_id(room_id, required=True)
            lim = _validate_bounded_int("limit", limit, min_val=1, max_val=MAX_LIMIT_CEILING)
            if kind not in {"all", "speech", "danmaku", "super_chat"}:
                raise ValueError(f"invalid kind: {kind} (expected all|speech|danmaku|super_chat)")
            ord_val = (order or "desc").strip().lower()
            if ord_val not in {"desc", "asc"}:
                raise ValueError(f"invalid order: {order} (expected desc|asc)")
            res = manager.search_history(rid, query, kind=kind, limit=lim, order=ord_val)
            _log_tool_done("search_live_history", t0, ok=True, room_id=res.get("room_id"), count=res.get("count"))
            return _json_text(res)
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("search_live_history", exc, room_id=room_id)
            _log_tool_done("search_live_history", t0, ok=False, room_id=room_id, error=err.get("error_code"))
            return _json_text(err)

    # ---------------------------------------------------------------- Archived Session History Tools

    @mcp.tool(
        name="list_sessions",
        description=(
            "List observation sessions stored on disk (pure local read, does not query Bilibili live status). "
            "Each session includes session_state ('observing' = currently being recorded by this server | "
            "'archived' = observation session ended/archived; does NOT necessarily mean the streamer went offline — use get_room_info for live status), "
            "live_time (when the streamer started broadcasting), and observed_* fields (the span actually observed). "
            "Filter optionally by room_id, query (matches streamer/alias/title/area), and trailing days (0 = all)."
        ),
    )
    async def list_sessions(
        room_id: int = 0,
        query: str = "",
        days: int = 7,
        limit: int = 20,
    ) -> str:
        t0 = time.perf_counter()
        try:
            rid = _validate_room_id(room_id, required=False)
            d = _validate_bounded_int("days", days, min_val=0, max_val=MAX_DAYS)
            lim = _validate_bounded_int("limit", limit, min_val=1, max_val=MAX_LIMIT_CEILING)
            active_ids = manager.active_session_ids()
            sessions = await asyncio.to_thread(
                manager.sessions.list_sessions,
                room_id=rid if rid > 0 else None,
                query=query,
                days=d,
                limit=lim,
                active_session_ids=active_ids,
            )
            _log_tool_done("list_sessions", t0, ok=True, count=len(sessions))
            return _json_text({"count": len(sessions), "sessions": sessions})
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("list_sessions", exc)
            _log_tool_done("list_sessions", t0, ok=False, error=err.get("error_code"))
            return _json_text(err)

    @mcp.tool(
        name="get_session_timeline",
        description=(
            "Read a chronological time slice of a session by session_id (from list_sessions or search_sessions). "
            "start_min is measured relative to that session's observed_started_at (NOT wall clock), so always pair "
            "offset_min from search_sessions with its exact session_id. "
            "format: 'text' (default, compact timeline_text only to save tokens), 'json' (structured items; sender_uid is included on non-anonymous danmaku/super_chat items), or 'both'. "
            "Defaults to speech + SuperChats (include_danmaku=false); max_danmaku caps regular danmaku shown per slice "
            "(omitted count is reported in counts.omitted_danmaku without dropping speech/SC). "
            "When has_more=true, prefer passing cursor=next_cursor (lossless across identical timestamps) or next_after_ts / next_start_min."
        ),
    )
    async def get_session_timeline(
        session_id: str,
        start_min: float = 0.0,
        duration_min: float = 30.0,
        after_ts: float = 0.0,
        cursor: str = "",
        include_danmaku: bool = False,
        include_super_chats: bool = True,
        max_chars: int = 8000,
        max_danmaku: int = 80,
        format: str = "text",
    ) -> str:
        t0 = time.perf_counter()
        try:
            s_min = _validate_bounded_float("start_min", start_min, min_val=0.0, max_val=MAX_START_MIN)
            d_min = _validate_bounded_float("duration_min", duration_min, min_val=0.0, max_val=MAX_DURATION_MIN)
            a_ts = _validate_non_negative_ts("after_ts", after_ts)
            m_ch = _validate_bounded_int("max_chars", max_chars, min_val=1, max_val=MAX_CHARS_CEILING)
            m_dm = _validate_bounded_int("max_danmaku", max_danmaku, min_val=0, max_val=MAX_DANMAKU_CEILING)
            fmt = (format or "text").strip().lower()
            if fmt not in {"text", "json", "both"}:
                raise ValueError(f"invalid format: {format} (expected text|json|both)")
            active_ids = manager.active_session_ids()
            res = await asyncio.to_thread(
                manager.sessions.get_session_timeline,
                session_id,
                start_min=s_min,
                duration_min=d_min,
                after_ts=a_ts,
                cursor=cursor,
                include_danmaku=include_danmaku,
                include_super_chats=include_super_chats,
                max_chars=m_ch,
                max_danmaku=m_dm,
                output_format=fmt,
                active_session_ids=active_ids,
            )
            _log_tool_done("get_session_timeline", t0, ok=True, session_id=session_id, returned=res["counts"]["returned"])
            return _json_text(res)
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("get_session_timeline", exc, session_id=session_id)
            _log_tool_done("get_session_timeline", t0, ok=False, session_id=session_id, error=err.get("error_code"))
            return _json_text(err)

    @mcp.tool(
        name="search_sessions",
        description=(
            "Search or list entries across one session_id or recent archived sessions. "
            "query uses case-insensitive substring matching (NOT regex/wildcards); pass query='' to list entries of the given kind. "
            "order: 'desc' (default, newest first, returns the latest N hits) or 'asc' (oldest first, returns earliest N). "
            "Each hit returns session_id and offset_min (minutes since that session's observed_started_at): "
            "always pass BOTH session_id and start_min=max(0, offset_min-2) into get_session_timeline to expand context. "
            "kind: 'all' | 'speech' | 'danmaku' | 'super_chat'."
        ),
    )
    async def search_sessions(
        query: str = "",
        room_id: int = 0,
        session_id: str = "",
        kind: str = "all",
        days: int = 7,
        limit: int = 30,
        order: str = "desc",
    ) -> str:
        t0 = time.perf_counter()
        try:
            rid = _validate_room_id(room_id, required=False)
            d = _validate_bounded_int("days", days, min_val=0, max_val=MAX_DAYS)
            lim = _validate_bounded_int("limit", limit, min_val=1, max_val=MAX_LIMIT_CEILING)
            ord_val = (order or "desc").strip().lower()
            if ord_val not in {"desc", "asc"}:
                raise ValueError(f"invalid order: {order} (expected desc|asc)")
            active_ids = manager.active_session_ids()
            res = await asyncio.to_thread(
                manager.sessions.search_sessions,
                query,
                room_id=rid if rid > 0 else None,
                session_id=session_id.strip() or None,
                kind=kind,
                days=d,
                limit=lim,
                order=ord_val,
                active_session_ids=active_ids,
            )
            _log_tool_done("search_sessions", t0, ok=True, count=res.get("count"))
            return _json_text(res)
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("search_sessions", exc, query=query)
            _log_tool_done("search_sessions", t0, ok=False, error=err.get("error_code"))
            return _json_text(err)

    # ---------------------------------------------------------------- Resources

    @mcp.resource(
        "bili://rooms",
        name="followed_rooms",
        description="JSON status list of all rooms currently followed in this MCP server's local observation list.",
        mime_type="application/json",
    )
    async def resource_followed_rooms() -> str:
        return _json_text({"rooms": manager.list_rooms()})

    @mcp.resource(
        "bili://sessions",
        name="archived_sessions",
        description="JSON summary list of recent archived live stream sessions.",
        mime_type="application/json",
    )
    async def resource_archived_sessions() -> str:
        active_ids = manager.active_session_ids()
        sessions = await asyncio.to_thread(
            manager.sessions.list_sessions, days=7, limit=20, active_session_ids=active_ids
        )
        return _json_text({"count": len(sessions), "sessions": sessions})

    @mcp.resource(
        "bili://room/{room_id}/timeline",
        name="room_timeline",
        description="Recent speech + danmaku timeline text for a followed Bilibili live room.",
        mime_type="text/plain",
    )
    async def resource_room_timeline(room_id: str) -> str:
        try:
            rid = _validate_room_id(int(room_id), required=True)
            snap = manager.get_snapshot(rid, window_sec=600.0, output_format="text")
        except Exception as exc:  # noqa: BLE001
            err = _error_payload("resource_room_timeline", exc, room_id=room_id)
            return f"Error ({err['error_code']}): {err['error']}"
        room = snap["room"]
        streamer = room.get("streamer") or room.get("uname") or ""
        header = (
            f"# Room {room['room_id']} | {streamer} - {room['title']} "
            f"[{room['state']}, online={room['online']}, clock={room['clock']}]\n"
        )
        return header + (snap.get("timeline_text") or "(no speech or danmaku captured yet)")

    return mcp


def build_http_app(manager: RoomManager, cfg: Config, *, warmup_asr: bool = True) -> ASGIApp:
    """Build the Starlette ASGI app for Streamable HTTP with shared RoomManager lifespan + Bearer auth."""
    if (
        not is_loopback_host(cfg.mcp.host)
        and not cfg.mcp.auth_token
        and not cfg.mcp.allow_insecure_no_auth
    ):
        raise ValueError(
            f"Refusing to bind streamable-http to non-loopback host '{cfg.mcp.host}' without auth_token. "
            "Set MCP_AUTH_TOKEN, bind to 127.0.0.1, or explicitly set allow_insecure_no_auth=True."
        )

    mcp = create_mcp_server(manager, cfg)
    inner_app: Starlette = mcp.streamable_http_app()
    if not is_loopback_host(cfg.mcp.host) and not cfg.mcp.allowed_hosts:
        inner_app.add_middleware(OriginGuardMiddleware)
    inner_app.add_middleware(RequestLogMiddleware)

    @asynccontextmanager
    async def combined_lifespan(app: Starlette):
        await manager.start(warmup_asr=warmup_asr)
        try:
            async with mcp.session_manager.run():
                yield
        finally:
            await manager.close()

    inner_app.router.lifespan_context = combined_lifespan

    if cfg.mcp.auth_token:
        return BearerAuthMiddleware(inner_app, cfg.mcp.auth_token, exempt_paths=("/healthz",))

    if not is_loopback_host(cfg.mcp.host):
        logger.warning(
            "Starting WITHOUT Bearer auth on non-loopback host %s because allow_insecure_no_auth=true!",
            cfg.mcp.host,
        )
    return inner_app


async def run_server_async(cfg: Config) -> int:
    """Start the MCP server using configured transport (streamable-http or stdio)."""
    manager = RoomManager(cfg)

    if cfg.mcp.transport == "stdio":
        mcp = create_mcp_server(manager, cfg)
        await manager.start(warmup_asr=True)
        try:
            logger.info("bili-live-mcp %s running over stdio", __version__)
            await mcp.run_stdio_async()
            return 0
        finally:
            await manager.close()

    import uvicorn

    app = build_http_app(manager, cfg, warmup_asr=True)
    logger.info(
        "bili-live-mcp %s starting Streamable HTTP on http://%s:%d%s (health: /healthz, auth=%s)",
        __version__,
        cfg.mcp.host,
        cfg.mcp.port,
        cfg.mcp.path,
        "bearer" if cfg.mcp.auth_token else "disabled",
    )
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host=cfg.mcp.host,
            port=cfg.mcp.port,
            log_config=None,
            access_log=False,
        )
    )
    await server.serve()
    return 0

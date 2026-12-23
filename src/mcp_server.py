# -*- coding: utf-8 -*-
"""MCP server exposing Bilibili live stream perception (ASR + danmaku + frames)."""

from __future__ import annotations

import asyncio
import base64
import hmac
import json
import time
from contextlib import asynccontextmanager
from typing import Any, List, Optional, Sequence

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ImageContent, TextContent
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.types import ASGIApp, Receive, Scope, Send

from . import __version__
from .config import Config
from .core.manager import RoomManager
from .util.log import get_logger
from .util.timezone import format_timestamp

logger = get_logger("mcp")

SERVER_INSTRUCTIONS = (
    "Read-only Bilibili live stream perception server. "
    "For LIVE streams: use get_room_info to check status, watch_room to begin background ASR + danmaku collection, "
    "get_live_snapshot to fetch merged speech/danmaku timeline (pass since_ts for incremental polling; "
    "set include_frame=true only if you support image inputs), get_live_frame to grab a frame on demand, "
    "search_live_history to search the current live session, and unwatch_room when done. "
    "For PAST / OFFLINE streams (e.g. 'what happened last night?'): use list_sessions to find archived session_ids, "
    "get_session_timeline to read chronological time slices (default speech + SuperChats, pass next_start_min/next_after_ts to page), "
    "and search_sessions to jump directly to matching moments across past sessions."
)


def _json_text(payload: Any) -> str:
    return json.dumps(payload, ensure_ascii=False, indent=2)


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
            resp = JSONResponse(
                {"error": "unauthorized", "detail": "Missing or invalid Bearer token"},
                status_code=401,
                headers={"WWW-Authenticate": "Bearer"},
            )
            await resp(scope, receive, send)
            return

        await self._app(scope, receive, send)


def create_mcp_server(manager: RoomManager, cfg: Config) -> FastMCP:
    """Create and configure the FastMCP instance bound to a shared RoomManager."""
    # Behind cloud reverse proxies (Nginx/Caddy/Cloudflare Tunnel/Fly.io), Host headers
    # carry the public domain rather than 127.0.0.1; allow proxy hosts cleanly.
    transport_security = TransportSecuritySettings(enable_dns_rebinding_protection=False)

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

    # ---------------------------------------------------------------- Tools

    @mcp.tool(
        name="get_room_info",
        description=(
            "Query Bilibili live room metadata (online status, title, streamer name, area, "
            "online count, live_time) without starting audio/danmaku collection. "
            "Supports both short room IDs and real room IDs."
        ),
    )
    async def get_room_info(room_id: int) -> str:
        try:
            info = await manager.get_room_info(room_id)
            return _json_text(info)
        except Exception as exc:  # noqa: BLE001
            return _json_text({"error": str(exc), "room_id": room_id})

    @mcp.tool(
        name="watch_room",
        description=(
            "Start background observation (live audio -> X-ASR speech-to-text + danmaku/SC WebSocket) "
            "for a Bilibili live room. Safe to call repeatedly (idempotent). "
            "asr_mode: '' (use server default), 'segment' (VAD, filters pure BGM), or 'stream' (lower latency). "
            "Set enable_periodic_frame=true only if you need cached sub-second frames; otherwise frames are grabbed on demand."
        ),
    )
    async def watch_room(
        room_id: int,
        alias: str = "",
        asr_mode: str = "",
        enable_periodic_frame: Optional[bool] = None,
    ) -> str:
        try:
            mode = asr_mode.strip() or None
            result = await manager.watch_room(
                room_id,
                alias=alias,
                asr_mode=mode,
                enable_periodic_frame=enable_periodic_frame,
            )
            return _json_text(result)
        except Exception as exc:  # noqa: BLE001
            return _json_text({"error": str(exc), "room_id": room_id})

    @mcp.tool(
        name="unwatch_room",
        description=(
            "Stop watching a Bilibili live room, close its ffmpeg audio pipeline and danmaku WebSocket, "
            "save the session archive, and free a concurrency slot."
        ),
    )
    async def unwatch_room(room_id: int) -> str:
        try:
            result = await manager.unwatch_room(room_id)
            return _json_text(result)
        except Exception as exc:  # noqa: BLE001
            return _json_text({"error": str(exc), "room_id": room_id})

    @mcp.tool(
        name="list_watched_rooms",
        description=(
            "List all currently watched Bilibili live rooms with live status, streamer/title, "
            "audio/danmaku health, buffered counts, and resource limits."
        ),
    )
    async def list_watched_rooms() -> str:
        return _json_text(
            {
                "max_concurrent_rooms": cfg.app.max_concurrent_rooms,
                "rooms": manager.list_rooms(),
            }
        )

    @mcp.tool(
        name="get_live_snapshot",
        description=(
            "Get the latest live context for a watched room: room metadata plus a chronological "
            "timeline merging streamer speech transcripts and audience danmaku/SuperChat. "
            "Pass since_ts from the previous response's latest_ts for incremental polling (saves tokens). "
            "Defaults include_frame=false for text-only agents; set include_frame=true to also attach a JPEG frame."
        ),
    )
    async def get_live_snapshot(
        room_id: int,
        window_sec: float = 300.0,
        since_ts: float = 0.0,
        max_danmaku: int = 50,
        max_chars: int = 6000,
        include_frame: bool = False,
        fresh_frame: bool = False,
    ) -> List[TextContent | ImageContent]:
        try:
            snapshot = manager.get_snapshot(
                room_id,
                window_sec=window_sec,
                since_ts=since_ts if since_ts > 0 else None,
                max_danmaku=max_danmaku,
                max_chars=max_chars,
            )
        except Exception as exc:  # noqa: BLE001
            return [TextContent(type="text", text=_json_text({"error": str(exc), "room_id": room_id}))]

        contents: List[TextContent | ImageContent] = []
        frame_meta: Optional[dict] = None
        if include_frame:
            frame, meta = await manager.get_frame(room_id, fresh=fresh_frame)
            if frame is not None:
                frame_meta = {
                    "captured_at": format_timestamp(frame.ts, "%H:%M:%S"),
                    "age_sec": round(max(0.0, time.time() - frame.ts), 1),
                    "width": frame.width,
                    "height": frame.height,
                    "bytes": len(frame.jpeg),
                }
                snapshot["frame"] = frame_meta
                contents.append(
                    ImageContent(
                        type="image",
                        data=base64.b64encode(frame.jpeg).decode("ascii"),
                        mimeType="image/jpeg",
                    )
                )
            else:
                snapshot["frame"] = {"available": False, "reason": meta.get("error", "unavailable")}

        # Put text first so all clients see structured context before optional image
        contents.insert(0, TextContent(type="text", text=_json_text(snapshot)))
        return contents

    @mcp.tool(
        name="get_live_frame",
        description=(
            "Capture a single JPEG frame from a live Bilibili room (works for both watched and unwatched live rooms). "
            "return_format: 'image' (MCP ImageContent, default), 'file' (save under data/frames and return path), "
            "or 'base64' (JSON with base64 JPEG string for text-only harnesses)."
        ),
    )
    async def get_live_frame(
        room_id: int,
        fresh: bool = True,
        return_format: str = "image",
    ) -> List[TextContent | ImageContent]:
        fmt = (return_format or "image").strip().lower()
        if fmt not in {"image", "file", "base64"}:
            return [
                TextContent(
                    type="text",
                    text=_json_text({"error": f"invalid return_format: {return_format} (expected image|file|base64)"}),
                )
            ]

        try:
            frame, meta = await manager.get_frame(room_id, fresh=fresh)
        except Exception as exc:  # noqa: BLE001
            return [TextContent(type="text", text=_json_text({"error": str(exc), "room_id": room_id}))]

        if frame is None:
            return [TextContent(type="text", text=_json_text(meta))]

        meta["captured_at"] = format_timestamp(frame.ts, "%Y-%m-%d %H:%M:%S")
        if fmt == "file":
            out_dir = cfg.data_path / "frames"
            out_dir.mkdir(parents=True, exist_ok=True)
            out_path = out_dir / f"{meta['room_id']}-latest.jpg"
            await asyncio.to_thread(out_path.write_bytes, frame.jpeg)
            meta["file_path"] = str(out_path)
            return [TextContent(type="text", text=_json_text(meta))]

        b64 = base64.b64encode(frame.jpeg).decode("ascii")
        if fmt == "base64":
            meta["mime_type"] = "image/jpeg"
            meta["jpeg_base64"] = b64
            return [TextContent(type="text", text=_json_text(meta))]

        return [
            TextContent(type="text", text=_json_text(meta)),
            ImageContent(type="image", data=b64, mimeType="image/jpeg"),
        ]

    @mcp.tool(
        name="search_live_history",
        description=(
            "Search earlier speech transcripts and/or danmaku in a watched room's current live session "
            "using case-insensitive substring matching. kind: 'all' | 'speech' | 'danmaku' | 'super_chat'."
        ),
    )
    async def search_live_history(
        room_id: int,
        query: str,
        kind: str = "all",
        limit: int = 20,
    ) -> str:
        if kind not in {"all", "speech", "danmaku", "super_chat"}:
            return _json_text(
                {"error": f"invalid kind: {kind} (expected all|speech|danmaku|super_chat)"}
            )
        try:
            res = manager.search_history(room_id, query, kind=kind, limit=limit)
            return _json_text(res)
        except Exception as exc:  # noqa: BLE001
            return _json_text({"error": str(exc), "room_id": room_id})

    # ---------------------------------------------------------------- Archived Session History Tools

    @mcp.tool(
        name="list_sessions",
        description=(
            "List archived past (and checkpointed) live stream sessions stored on disk. "
            "Use this to answer questions about previous/offline streams (e.g. 'what did streamer A talk about last night?'). "
            "Filter optionally by room_id, query (matches streamer name/alias/title/area), and trailing days (0 = all)."
        ),
    )
    async def list_sessions(
        room_id: int = 0,
        query: str = "",
        days: int = 7,
        limit: int = 20,
    ) -> str:
        try:
            rid = room_id if room_id > 0 else None
            sessions = await asyncio.to_thread(
                manager.sessions.list_sessions,
                room_id=rid,
                query=query,
                days=days,
                limit=limit,
            )
            return _json_text({"count": len(sessions), "sessions": sessions})
        except Exception as exc:  # noqa: BLE001
            return _json_text({"error": str(exc)})

    @mcp.tool(
        name="get_session_timeline",
        description=(
            "Read a chronological time slice of an archived live session by session_id (from list_sessions). "
            "Defaults to speech + SuperChats only (include_danmaku=false) so you can summarize long streams with low tokens; "
            "set include_danmaku=true to include regular audience danmaku. "
            "Use start_min + duration_min (0 = until end) and follow next_after_ts / next_start_min when has_more=true."
        ),
    )
    async def get_session_timeline(
        session_id: str,
        start_min: float = 0.0,
        duration_min: float = 30.0,
        after_ts: float = 0.0,
        include_danmaku: bool = False,
        include_super_chats: bool = True,
        max_chars: int = 8000,
        max_danmaku: int = 80,
    ) -> str:
        try:
            res = await asyncio.to_thread(
                manager.sessions.get_session_timeline,
                session_id,
                start_min=start_min,
                duration_min=duration_min,
                after_ts=after_ts,
                include_danmaku=include_danmaku,
                include_super_chats=include_super_chats,
                max_chars=max_chars,
                max_danmaku=max_danmaku,
            )
            return _json_text(res)
        except Exception as exc:  # noqa: BLE001
            return _json_text({"error": str(exc), "session_id": session_id})

    @mcp.tool(
        name="search_sessions",
        description=(
            "Search archived live sessions for a keyword/phrase across one session_id or all recent sessions. "
            "Returns matching lines with session_id and offset_min so you can expand surrounding context via get_session_timeline. "
            "kind: 'all' | 'speech' | 'danmaku' | 'super_chat'."
        ),
    )
    async def search_sessions(
        query: str,
        room_id: int = 0,
        session_id: str = "",
        kind: str = "all",
        days: int = 7,
        limit: int = 30,
    ) -> str:
        try:
            res = await asyncio.to_thread(
                manager.sessions.search_sessions,
                query,
                room_id=room_id if room_id > 0 else None,
                session_id=session_id.strip() or None,
                kind=kind,
                days=days,
                limit=limit,
            )
            return _json_text(res)
        except Exception as exc:  # noqa: BLE001
            return _json_text({"error": str(exc), "query": query})

    # ---------------------------------------------------------------- Resources

    @mcp.resource(
        "bili://rooms",
        name="watched_rooms",
        description="JSON status list of all currently watched Bilibili live rooms.",
        mime_type="application/json",
    )
    async def resource_watched_rooms() -> str:
        return _json_text({"rooms": manager.list_rooms()})

    @mcp.resource(
        "bili://sessions",
        name="archived_sessions",
        description="JSON summary list of recent archived live stream sessions.",
        mime_type="application/json",
    )
    async def resource_archived_sessions() -> str:
        sessions = await asyncio.to_thread(manager.sessions.list_sessions, days=7, limit=20)
        return _json_text({"count": len(sessions), "sessions": sessions})

    @mcp.resource(
        "bili://room/{room_id}/timeline",
        name="room_timeline",
        description="Recent speech + danmaku timeline text for a watched Bilibili live room.",
        mime_type="text/plain",
    )
    async def resource_room_timeline(room_id: str) -> str:
        try:
            snap = manager.get_snapshot(int(room_id), window_sec=600.0)
        except Exception as exc:  # noqa: BLE001
            return f"Error: {exc}"
        room = snap["room"]
        header = (
            f"# Room {room['room_id']} | {room['uname']} - {room['title']} "
            f"[{room['state']}, online={room['online']}, clock={room['clock']}]\n"
        )
        return header + (snap["timeline_text"] or "(no speech or danmaku captured yet)")

    return mcp


def build_http_app(manager: RoomManager, cfg: Config, *, warmup_asr: bool = True) -> ASGIApp:
    """Build the Starlette ASGI app for Streamable HTTP with shared RoomManager lifespan + Bearer auth."""
    mcp = create_mcp_server(manager, cfg)
    inner_app: Starlette = mcp.streamable_http_app()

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

    if cfg.mcp.host not in ("127.0.0.1", "localhost", "::1"):
        logger.warning(
            "MCP_AUTH_TOKEN is empty while binding to %s! Set MCP_AUTH_TOKEN before exposing to public networks.",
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

# -*- coding: utf-8 -*-
"""Tests for RoomManager and MCP HTTP Server (Bearer auth, /healthz, and MCP tools)."""

from __future__ import annotations

import json
import time
from typing import Optional

import httpx
import pytest

from src.bili.api import RoomInfo, normalize_live_time
from src.config import Config
from src.core.context import RoomContext
from src.core.manager import RoomManager
from src.live.video import Frame
from src.mcp_server import build_http_app, create_mcp_server


class _FakeASR:
    def __init__(self):
        self._model = object()

    def check_assets(self):
        return []

    async def load(self):
        return None

    async def warmup(self):
        return None

    def close(self):
        return None


class _FakeObserver:
    def __init__(self, cfg: Config, room_id: int, input_room_id: int, alias: str = ""):
        self.room_id = room_id
        self.input_room_id = input_room_id
        self.alias = alias
        self.state = "live"
        self.title = f"Live Room {room_id}"
        self.uname = f"Streamer_{room_id}"
        self.area_name = "游戏"
        self.online = 1234
        self.last_access_ts = time.time()
        self.ctx = RoomContext(cfg)
        self.ctx.add_transcript("大家好，测试语音识别", ts=5000.0)
        self.ctx.add_danmaku("观众1", "666", ts=5005.0, uid=99)
        self.stopped = False

    @property
    def is_live(self) -> bool:
        return self.state == "live"

    def touch(self) -> None:
        self.last_access_ts = time.time()

    def start(self) -> None:
        pass

    async def wait_initial_state(self, timeout: float = 3.0) -> None:
        pass

    async def stop(self) -> None:
        self.stopped = True
        self.state = "stopped"

    def status(self):
        return {
            "room_id": self.room_id,
            "input_room_id": self.input_room_id,
            "alias": self.alias,
            "state": self.state,
            "is_live": self.is_live,
            "title": self.title,
            "streamer": self.uname,
            "area_name": self.area_name,
            "online": self.online,
            "transcript_count": self.ctx.transcript_count,
            "danmaku_count": self.ctx.danmaku_count,
        }

    def get_snapshot(self, **kwargs):
        self.touch()
        tl = self.ctx.query_timeline(streamer=self.uname, **kwargs)
        return {
            "room": {
                "room_id": self.room_id,
                "alias": self.alias,
                "state": self.state,
                "is_live": self.is_live,
                "title": self.title,
                "streamer": self.uname,
                "area_name": self.area_name,
                "online": self.online,
                "live_time": "2026-12-23 20:00:00",
                "clock": "2026-12-23 21:00:00",
            },
            **tl,
        }

    async def grab_frame(self, *, fresh: bool = False, timeout: float = 25.0) -> Optional[Frame]:
        self.touch()
        return Frame(jpeg=b"\xff\xd8\xff\xe0FAKEJPEG\xff\xd9", ts=5010.0, width=640, height=360)

    def search_history(self, query: str = "", *, kind: str = "all", limit: int = 20, order: str = "desc"):
        self.touch()
        return self.ctx.search(query, kind=kind, limit=limit, order=order, streamer=self.uname)


class _StubBiliAPI:
    def __init__(self):
        self.uid = 0
        self.uname = ""

    async def room_init(self, room_id_or_short: int) -> RoomInfo:
        # Map short id 777 -> canonical 777000
        canonical = 777000 if room_id_or_short == 777 else room_id_or_short
        live_status = 0 if canonical == 999 else 1
        return RoomInfo(room_id=canonical, uid=100, live_status=live_status)

    async def room_info(self, room_id: int) -> RoomInfo:
        if room_id == 999:
            return RoomInfo(
                room_id=999,
                uid=100,
                live_status=0,
                title="",
                uname="",
                online=0,
                area_name="游戏",
                live_time=normalize_live_time("0000-00-00 00:00:00"),
            )
        return RoomInfo(
            room_id=room_id,
            uid=100,
            live_status=1,
            title=f"Live Room {room_id}",
            uname=f"Streamer_{room_id}",
            online=1234,
            area_name="游戏",
            live_time=normalize_live_time("2026-12-23 20:00:00"),
        )


class _StubSession:
    async def close(self):
        pass


def _make_stub_manager(tmp_path, *, max_rooms: int = 2, token: str = ""):
    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    cfg.app.log_dir = str(tmp_path / "logs")
    cfg.app.max_concurrent_rooms = max_rooms
    cfg.mcp.auth_token = token
    mgr = RoomManager(cfg, asr=_FakeASR())
    mgr._api = _StubBiliAPI()
    mgr._session = _StubSession()  # type: ignore[assignment]
    mgr._started = True
    return cfg, mgr


@pytest.mark.asyncio
async def test_manager_follow_alias_limit_and_unfollow(tmp_path, monkeypatch):
    cfg, mgr = _make_stub_manager(tmp_path, max_rooms=1)

    def _fake_obs_ctor(c, spec, *, api, session, asr):
        return _FakeObserver(c, spec.room_id, spec.room_id, alias=spec.alias)

    monkeypatch.setattr("src.core.manager.RoomObserver", _fake_obs_ctor)

    res1 = await mgr.follow_room(777, alias="Test")
    assert res1["already_following"] is False
    assert res1["room"]["room_id"] == 777000

    # Calling with short id OR canonical id is idempotent
    res_dup = await mgr.follow_room(777000)
    assert res_dup["already_following"] is True

    # Max concurrent rooms guardrail
    with pytest.raises(RuntimeError, match="最大并发关注房间数上限"):
        await mgr.follow_room(888)

    # Snapshot & search work via short room ID alias
    snap = mgr.get_snapshot(777, window_sec=0.0)
    assert snap["room"]["room_id"] == 777000
    assert "测试语音识别" in snap["timeline_text"]

    hits = mgr.search_history(777, "测试")
    assert hits["count"] == 1

    # Frame grab works on live followed room
    frame, meta = await mgr.get_frame(777, fresh=True)
    assert frame is not None
    assert meta["ok"] is True
    assert meta["source"] == "followed_observer"
    assert meta["width"] == 640

    # Frame grab on offline room returns unified error shape
    off_frame, off_meta = await mgr.get_frame(999, fresh=True)
    assert off_frame is None
    assert off_meta["ok"] is False
    assert off_meta["error_code"] == "room_offline"
    assert off_meta["retryable"] is False
    assert off_meta["error"]

    # Unfollow frees slot and updates followed_rooms.json
    stopped = await mgr.unfollow_room(777)
    assert stopped["stopped"] is True
    assert mgr.list_rooms() == []
    saved_after_unfollow = json.loads(cfg.followed_rooms_path.read_text(encoding="utf-8"))
    assert saved_after_unfollow["rooms"] == []


@pytest.mark.asyncio
async def test_followed_rooms_persist_across_restart(tmp_path, monkeypatch):
    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    cfg.app.log_dir = str(tmp_path / "logs")
    cfg.app.max_concurrent_rooms = 2

    monkeypatch.setattr(
        "src.core.manager.RoomObserver",
        lambda c, spec, *, api, session, asr: _FakeObserver(c, spec.room_id, spec.room_id, alias=spec.alias),
    )

    async def _fake_create_session(_cfg, _cookies):
        return _StubSession()

    async def _fake_ensure_login(_session, _cfg, interactive=False):
        return False, "", 0

    monkeypatch.setattr("src.core.manager.create_session", _fake_create_session)
    monkeypatch.setattr("src.core.manager.ensure_login", _fake_ensure_login)
    monkeypatch.setattr("src.core.manager.BiliAPI", lambda _session, _cfg: _StubBiliAPI())

    # First run: follow short room ID 777 (canonical 777000) and 888, then close cleanly
    mgr1 = RoomManager(cfg, asr=_FakeASR())
    await mgr1.start(warmup_asr=False)
    await mgr1.follow_room(777, alias="主播A", asr_mode="stream")
    await mgr1.follow_room(888, alias="主播B")
    assert cfg.followed_rooms_path.is_file()
    saved = json.loads(cfg.followed_rooms_path.read_text(encoding="utf-8"))
    assert [r["room_id"] for r in saved["rooms"]] == [777000, 888]
    assert saved["rooms"][0]["input_room_id"] == 777
    assert saved["rooms"][0]["asr_mode"] == "stream"

    # Graceful close must NOT wipe followed_rooms.json
    await mgr1.close()
    assert json.loads(cfg.followed_rooms_path.read_text(encoding="utf-8"))["rooms"] == saved["rooms"]

    # Second run (simulated restart): both rooms auto-restored, short ID 777 works immediately
    mgr2 = RoomManager(cfg, asr=_FakeASR())
    await mgr2.start(warmup_asr=False)
    try:
        rooms = {r["room_id"]: r for r in mgr2.list_rooms()}
        assert set(rooms.keys()) == {777000, 888}
        assert rooms[777000]["alias"] == "主播A"
        assert rooms[888]["alias"] == "主播B"
        # Short room ID alias works right after restart
        snap = mgr2.get_snapshot(777, window_sec=0.0)
        assert snap["room"]["room_id"] == 777000

        # Unfollowing 888 persists removal so third restart only restores 777000
        await mgr2.unfollow_room(888)
    finally:
        await mgr2.close()

    mgr3 = RoomManager(cfg, asr=_FakeASR())
    await mgr3.start(warmup_asr=False)
    try:
        assert [r["room_id"] for r in mgr3.list_rooms()] == [777000]
    finally:
        await mgr3.close()

    # Corrupt followed_rooms.json must not crash startup
    cfg.followed_rooms_path.write_text("{broken json", encoding="utf-8")
    mgr4 = RoomManager(cfg, asr=_FakeASR())
    await mgr4.start(warmup_asr=False)
    try:
        assert mgr4.list_rooms() == []
    finally:
        await mgr4.close()


def _blocks(result):
    """FastMCP.call_tool returns either (blocks, structured) or blocks directly."""
    if isinstance(result, tuple):
        return result[0]
    return result


@pytest.mark.asyncio
async def test_mcp_tools_direct_invocation(tmp_path, monkeypatch):
    cfg, mgr = _make_stub_manager(tmp_path, max_rooms=2)
    monkeypatch.setattr(
        "src.core.manager.RoomObserver",
        lambda c, spec, *, api, session, asr: _FakeObserver(c, spec.room_id, spec.room_id, alias=spec.alias),
    )

    mcp = create_mcp_server(mgr, cfg)
    tools = await mcp.list_tools()
    names = {t.name for t in tools}
    assert {
        "get_room_info",
        "follow_room",
        "unfollow_room",
        "list_followed_rooms",
        "get_live_snapshot",
        "get_live_frame",
        "search_live_history",
        "list_sessions",
        "get_session_timeline",
        "search_sessions",
    } <= names

    # Call get_room_info -> uses `streamer`, `streamer_uid`, `is_followed`, and normalized `live_time`
    info_res = json.loads(_blocks(await mcp.call_tool("get_room_info", {"room_id": 777}))[0].text)
    assert info_res["streamer"] == "Streamer_777000"
    assert info_res["streamer_uid"] == 100
    assert info_res["is_followed"] is False
    assert info_res["live_time"] == "2026-12-23 20:00:00"
    assert "uname" not in info_res

    # Offline room normalizes "0000-00-00 00:00:00" live_time to None
    off_info = json.loads(_blocks(await mcp.call_tool("get_room_info", {"room_id": 999}))[0].text)
    assert off_info["is_live"] is False
    assert off_info["live_time"] is None

    # Unfollowed room snapshot returns unified room_not_followed error
    unfollowed_snap = json.loads(
        _blocks(await mcp.call_tool("get_live_snapshot", {"room_id": 888}))[0].text
    )
    assert unfollowed_snap["ok"] is False
    assert unfollowed_snap["error_code"] == "room_not_followed"
    assert unfollowed_snap["retryable"] is False
    assert unfollowed_snap["error"]

    # Offline room frame returns unified room_offline error
    off_frame = json.loads(
        _blocks(await mcp.call_tool("get_live_frame", {"room_id": 999}))[0].text
    )
    assert off_frame["ok"] is False
    assert off_frame["error_code"] == "room_offline"
    assert off_frame["retryable"] is False
    assert off_frame["error"]

    # Call follow_room
    follow_blocks = _blocks(await mcp.call_tool("follow_room", {"room_id": 777, "alias": "Demo"}))
    follow_payload = json.loads(follow_blocks[0].text)
    assert follow_payload["room"]["room_id"] == 777000
    assert follow_payload["room"]["streamer"] == "Streamer_777000"
    assert follow_payload["already_following"] is False

    info_after = json.loads(_blocks(await mcp.call_tool("get_room_info", {"room_id": 777}))[0].text)
    assert info_after["is_followed"] is True

    # Call get_live_snapshot (default format="text", include_frame=False -> compact text only, no duplicate items)
    snap_blocks = _blocks(await mcp.call_tool("get_live_snapshot", {"room_id": 777, "window_sec": 0}))
    assert len(snap_blocks) == 1
    assert snap_blocks[0].type == "text"
    snap_payload = json.loads(snap_blocks[0].text)
    assert "测试语音识别" in snap_payload["timeline_text"]
    assert "items" not in snap_payload

    # Call get_live_snapshot with format="json" -> structured items only
    snap_json_blocks = _blocks(
        await mcp.call_tool("get_live_snapshot", {"room_id": 777, "window_sec": 0, "format": "json"})
    )
    snap_json = json.loads(snap_json_blocks[0].text)
    assert "items" in snap_json
    assert "timeline_text" not in snap_json
    assert snap_json["items"][1]["sender"] == "观众1"
    assert snap_json["items"][1]["sender_uid"] == 99

    # Call search_live_history with empty query to list all danmaku
    all_dm = json.loads(
        _blocks(await mcp.call_tool("search_live_history", {"room_id": 777, "query": "", "kind": "danmaku"}))[0].text
    )
    assert all_dm["count"] == 1
    assert all_dm["hits"][0]["sender"] == "观众1"

    # Call get_live_snapshot with include_frame=True -> text + image
    snap_img = _blocks(
        await mcp.call_tool(
            "get_live_snapshot", {"room_id": 777, "window_sec": 0, "include_frame": True}
        )
    )
    assert len(snap_img) == 2
    assert snap_img[0].type == "text"
    assert snap_img[1].type == "image"
    assert snap_img[1].mimeType == "image/jpeg"

    # Call get_live_frame with return_format="file"
    frame_file = _blocks(
        await mcp.call_tool("get_live_frame", {"room_id": 777, "return_format": "file"})
    )
    file_meta = json.loads(frame_file[0].text)
    assert file_meta["file_path"].endswith("777000-latest.jpg")

    # Call get_live_frame with return_format="base64"
    frame_b64 = _blocks(
        await mcp.call_tool("get_live_frame", {"room_id": 777, "return_format": "base64"})
    )
    b64_meta = json.loads(frame_b64[0].text)
    assert "jpeg_base64" in b64_meta

    # Write an archived session and verify history MCP tools
    sessions_dir = cfg.data_path / "sessions"
    sessions_dir.mkdir(parents=True, exist_ok=True)
    now_ts = time.time()
    (sessions_dir / "777000-20261222-210000.json").write_text(
        json.dumps(
            {
                "room_id": 777000,
                "uname": "Streamer_777000",
                "alias": "Demo",
                "title": "昨晚回顾测试",
                "started_at": now_ts - 3600,
                "ended_at": now_ts - 1800,
                "duration_sec": 1800,
                "transcript": [
                    {"ts": now_ts - 3500, "text": "昨晚聊了MCP架构", "duration": 2.0, "skipped": False}
                ],
                "danmaku": [],
                "super_chats": [],
                "counts": {"transcript": 1, "danmaku": 0, "super_chat": 0},
            },
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )

    listed = json.loads(_blocks(await mcp.call_tool("list_sessions", {"query": "Demo"}))[0].text)
    assert listed["count"] == 1
    sid = listed["sessions"][0]["session_id"]

    tl = json.loads(_blocks(await mcp.call_tool("get_session_timeline", {"session_id": sid}))[0].text)
    assert "昨晚聊了MCP架构" in tl["timeline_text"]

    searched = json.loads(_blocks(await mcp.call_tool("search_sessions", {"query": "MCP架构"}))[0].text)
    assert searched["count"] == 1
    assert searched["hits"][0]["session_id"] == sid


@pytest.mark.asyncio
async def test_http_bearer_auth_and_healthz(tmp_path):
    cfg, mgr = _make_stub_manager(tmp_path, token="top-secret-token")
    app = build_http_app(mgr, cfg, warmup_asr=False)

    # Enter Starlette lifespan so StreamableHTTPSessionManager is running
    async with app._app.router.lifespan_context(app._app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8766") as client:
            # /healthz is exempt from Bearer auth
            r_health = await client.get("/healthz")
            assert r_health.status_code == 200
            body = r_health.json()
            assert body["service"] == "bili-live-mcp"
            assert body["status"] == "ok"
            assert body["followed_rooms"] == 0

            # /mcp without token -> 401
            r_unauth = await client.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"})
            assert r_unauth.status_code == 401

            # /mcp with wrong token -> 401
            r_wrong = await client.post(
                "/mcp",
                headers={"Authorization": "Bearer wrong"},
                json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
            )
            assert r_wrong.status_code == 401

            # /mcp with valid Bearer token -> MCP initialize succeeds!
            r_init = await client.post(
                "/mcp",
                headers={
                    "Authorization": "Bearer top-secret-token",
                    "Accept": "application/json, text/event-stream",
                    "Content-Type": "application/json",
                },
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "pytest-client", "version": "0.1"},
                    },
                },
            )
            assert r_init.status_code == 200
            assert "bili-live-mcp" in r_init.text

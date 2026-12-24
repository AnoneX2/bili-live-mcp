# -*- coding: utf-8 -*-
"""Regression tests covering code review findings F-01 through F-08."""

from __future__ import annotations

import asyncio
import json
import threading
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest

from src.bili.api import BiliAPIError
from src.bili.auth import load_cookies, save_cookies
from src.config import Config, RoomSpec
from src.core.context import RoomContext
from src.core.manager import RoomManager
from src.core.observer import RoomObserver
from src.core.sessions import SessionStore
from src.live.video import FrameGrabber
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


class _StubSession:
    async def close(self):
        pass


class _StubAPI:
    def __init__(self, *, fail_with: Exception | None = None):
        self.fail_with = fail_with
        self.uid = 0
        self.uname = ""

    async def room_init(self, room_id: int):
        if self.fail_with:
            raise self.fail_with
        raise AssertionError("not expected")

    async def room_info(self, room_id: int):
        if self.fail_with:
            raise self.fail_with
        raise AssertionError("not expected")


def _blocks(result):
    return result[0] if isinstance(result, tuple) else result


def _init_body():
    return {
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "pytest", "version": "0.1"},
        },
    }


def _make_mgr(tmp_path, *, host="127.0.0.1", token="", allow_insecure=False, allowed_hosts=None, api=None):
    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    cfg.app.log_dir = str(tmp_path / "logs")
    cfg.mcp.host = host
    cfg.mcp.auth_token = token
    cfg.mcp.allow_insecure_no_auth = allow_insecure
    cfg.mcp.allowed_hosts = list(allowed_hosts or [])
    mgr = RoomManager(cfg, asr=_FakeASR())
    mgr._api = api or _StubAPI()
    mgr._session = _StubSession()  # type: ignore[assignment]
    mgr._started = True
    return cfg, mgr


# ---------------------------------------------------------------- F-01: Auth defaults


def test_f01_non_loopback_without_token_rejected():
    cfg = Config()
    cfg.mcp.host = "0.0.0.0"
    cfg.mcp.auth_token = ""
    errors = cfg.validate()
    assert any("MCP_AUTH_TOKEN" in e for e in errors)

    # Explicit opt-in passes
    cfg.mcp.allow_insecure_no_auth = True
    assert cfg.validate() == []

    # Loopback without token passes
    cfg_local = Config()
    assert cfg_local.mcp.host == "127.0.0.1"
    assert cfg_local.validate() == []


def test_f01_build_http_app_refuses_non_loopback_without_token(tmp_path):
    cfg, mgr = _make_mgr(tmp_path, host="0.0.0.0", token="")
    with pytest.raises(ValueError, match="non-loopback"):
        build_http_app(mgr, cfg, warmup_asr=False)


# ---------------------------------------------------------------- F-02: DNS rebinding protection


@pytest.mark.asyncio
async def test_f02_loopback_blocks_malicious_host(tmp_path):
    cfg, mgr = _make_mgr(tmp_path, host="127.0.0.1", token="")
    app = build_http_app(mgr, cfg, warmup_asr=False)

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8766") as client:
            headers = {
                "Accept": "application/json, text/event-stream",
                "Content-Type": "application/json",
            }
            # Malicious Host -> 421
            r_evil = await client.post(
                "/mcp",
                headers={**headers, "Host": "evil.attacker.example"},
                json=_init_body(),
            )
            assert r_evil.status_code == 421

            # Legitimate loopback Host -> 200
            r_ok = await client.post("/mcp", headers=headers, json=_init_body())
            assert r_ok.status_code == 200


@pytest.mark.asyncio
async def test_f02_allowed_hosts_enforces_proxy_allowlist(tmp_path):
    cfg, mgr = _make_mgr(
        tmp_path,
        host="0.0.0.0",
        token="secret-tok",
        allowed_hosts=["bili-mcp.example.com"],
    )
    app = build_http_app(mgr, cfg, warmup_asr=False)

    async with app._app.router.lifespan_context(app._app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="https://bili-mcp.example.com") as client:
            base_headers = {
                "Authorization": "Bearer secret-tok",
                "Accept": "application/json, text/event-stream",
                "Content-Type": "application/json",
            }
            # Malicious Host -> 421
            r_evil_host = await client.post(
                "/mcp",
                headers={**base_headers, "Host": "attacker.invalid"},
                json=_init_body(),
            )
            assert r_evil_host.status_code == 421

            # Malicious Origin -> 403
            r_evil_origin = await client.post(
                "/mcp",
                headers={**base_headers, "Origin": "https://attacker.invalid"},
                json=_init_body(),
            )
            assert r_evil_origin.status_code == 403

            # Legitimate proxy Host + Origin -> 200
            r_ok = await client.post(
                "/mcp",
                headers={**base_headers, "Origin": "https://bili-mcp.example.com"},
                json=_init_body(),
            )
            assert r_ok.status_code == 200


# ---------------------------------------------------------------- F-03: Sanitized error boundaries


@pytest.mark.asyncio
async def test_f03_internal_and_upstream_errors_do_not_leak_internals(tmp_path):
    # Unexpected internal exception with a secret local path
    cfg, mgr = _make_mgr(
        tmp_path,
        api=_StubAPI(fail_with=RuntimeError("boom at /etc/secret/internal.py")),
    )
    mcp = create_mcp_server(mgr, cfg)
    res = json.loads(_blocks(await mcp.call_tool("get_room_info", {"room_id": 12345}))[0].text)
    assert res["ok"] is False
    assert res["error_code"] == "internal_error"
    assert res["retryable"] is False
    assert "/etc/secret" not in res["error"]

    # Upstream BiliAPIError should not leak full URL
    cfg2, mgr2 = _make_mgr(
        tmp_path,
        api=_StubAPI(fail_with=BiliAPIError(-352, "风控", "https://api.live.bilibili.com/secret?token=abc")),
    )
    mcp2 = create_mcp_server(mgr2, cfg2)
    res2 = json.loads(_blocks(await mcp2.call_tool("get_room_info", {"room_id": 12345}))[0].text)
    assert res2["ok"] is False
    assert res2["error_code"] == "upstream_api_error"
    assert res2["retryable"] is False
    assert res2["upstream_code"] == -352
    assert "token=abc" not in res2["error"]

    # Missing session file should not leak host path
    res3 = json.loads(
        _blocks(await mcp.call_tool("get_session_timeline", {"session_id": "12345-20260101-000000"}))[0].text
    )
    assert res3["ok"] is False
    assert res3["error_code"] == "not_found"
    assert res3["retryable"] is False
    assert str(tmp_path) not in res3["error"]


# ---------------------------------------------------------------- F-04: ffmpeg cleanup on cancel/error/timeout


class _FakeSubprocess:
    def __init__(self, *, hang=False, fail_communicate: Exception | None = None, ignore_terminate=False):
        self.returncode = None
        self.terminated = False
        self.killed = False
        self.waited = False
        self._hang = hang
        self._fail_communicate = fail_communicate
        self._ignore_terminate = ignore_terminate
        self._done = asyncio.Event()

    async def communicate(self):
        if self._fail_communicate is not None:
            raise self._fail_communicate
        if self._hang:
            await self._done.wait()
        return b"", b""

    def terminate(self):
        self.terminated = True
        if not self._ignore_terminate:
            self.returncode = -15
            self._done.set()

    def kill(self):
        self.killed = True
        self.returncode = -9
        self._done.set()

    async def wait(self):
        self.waited = True
        if self.returncode is None:
            await self._done.wait()
        return self.returncode


@pytest.mark.asyncio
async def test_f04_frame_grabber_cleans_up_ffmpeg_on_cancel_timeout_and_error(monkeypatch):
    cfg = Config()

    async def _url():
        return "https://cdn.example/live.flv"

    # 1. Cancelled during communicate -> subprocess terminated & waited
    proc_cancel = _FakeSubprocess(hang=True)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=proc_cancel))
    grabber = FrameGrabber(cfg, 1001, _url)
    task = asyncio.create_task(grabber.grab(timeout=10.0))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert proc_cancel.terminated is True
    assert proc_cancel.waited is True
    assert proc_cancel.returncode is not None

    # 2. Timeout -> subprocess terminated & waited
    proc_timeout = _FakeSubprocess(hang=True)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=proc_timeout))
    assert await grabber.grab(timeout=0.05) is None
    assert proc_timeout.terminated is True
    assert proc_timeout.returncode is not None

    # 3. Unexpected exception during communicate -> subprocess still cleaned up
    proc_err = _FakeSubprocess(fail_communicate=OSError("broken pipe"))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=proc_err))
    assert await grabber.grab(timeout=5.0) is None
    assert proc_err.terminated is True
    assert proc_err.returncode is not None

    # 4. Spawn failure -> returns None cleanly without crashing
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(side_effect=FileNotFoundError("no ffmpeg")))
    assert await grabber.grab(timeout=5.0) is None

    # 5. Verify -rw_timeout is passed to ffmpeg
    captured_args = []

    async def _capture_exec(*args, **kwargs):
        captured_args.extend(args)
        return _FakeSubprocess(hang=False)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", _capture_exec)
    await grabber.grab(timeout=10.0)
    assert "-rw_timeout" in captured_args
    assert captured_args[captured_args.index("-rw_timeout") + 1] == "10000000"


# ---------------------------------------------------------------- F-05: Strict kind="danmaku" filtering


def test_f05_kind_danmaku_excludes_super_chat(tmp_path):
    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    ctx = RoomContext(cfg)
    ctx.add_transcript("关键词测试-语音", ts=100.0)
    ctx.add_danmaku("观众A", "关键词测试-普通弹幕", ts=101.0, uid=1, kind="danmaku")
    ctx.add_danmaku("老板B", "关键词测试-SC", ts=102.0, uid=2, kind="super_chat")

    # Live context search
    assert [h["kind"] for h in ctx.search("关键词测试", kind="danmaku")] == ["danmaku"]
    assert [h["kind"] for h in ctx.search("关键词测试", kind="super_chat")] == ["super_chat"]
    assert [h["kind"] for h in ctx.search("关键词测试", kind="speech")] == ["speech"]
    assert {h["kind"] for h in ctx.search("关键词测试", kind="all")} == {"speech", "danmaku", "super_chat"}

    # Archived session search
    sessions_dir = cfg.data_path / "sessions"
    sessions_dir.mkdir(parents=True, exist_ok=True)
    dump = ctx.export_session(1001, "测试", "2026-12-23 20:00:00")
    (sessions_dir / "1001-20261223-200000.json").write_text(
        json.dumps(dump, ensure_ascii=False), encoding="utf-8"
    )
    store = SessionStore(cfg)
    assert [h["kind"] for h in store.search_sessions("关键词测试", kind="danmaku", days=0)["hits"]] == ["danmaku"]
    assert [h["kind"] for h in store.search_sessions("关键词测试", kind="super_chat", days=0)["hits"]] == ["super_chat"]
    assert [h["kind"] for h in store.search_sessions("关键词测试", kind="speech", days=0)["hits"]] == ["speech"]
    assert {h["kind"] for h in store.search_sessions("关键词测试", kind="all", days=0)["hits"]} == {
        "speech",
        "danmaku",
        "super_chat",
    }


# ---------------------------------------------------------------- F-06: Parameter bounds & no negative bypass


@pytest.mark.asyncio
async def test_f06_negative_budgets_rejected_at_mcp_and_core(tmp_path):
    cfg, mgr = _make_mgr(tmp_path)
    mcp = create_mcp_server(mgr, cfg)

    # Negative max_chars / max_danmaku / window_sec / limit / days / duration_min all rejected
    for tool_name, args in [
        ("get_live_snapshot", {"room_id": 1001, "max_chars": -1}),
        ("get_live_snapshot", {"room_id": 1001, "max_chars": 0}),
        ("get_live_snapshot", {"room_id": 1001, "max_danmaku": -5}),
        ("get_live_snapshot", {"room_id": 1001, "window_sec": -10}),
        ("search_live_history", {"room_id": 1001, "query": "hi", "limit": -1}),
        ("list_sessions", {"days": -1}),
        ("list_sessions", {"limit": 0}),
        ("get_session_timeline", {"session_id": "1001-20261223-200000", "max_chars": -1}),
        ("get_session_timeline", {"session_id": "1001-20261223-200000", "duration_min": -5}),
        ("search_sessions", {"query": "hi", "days": -3}),
    ]:
        out = json.loads(_blocks(await mcp.call_tool(tool_name, args))[0].text)
        assert out["ok"] is False, f"{tool_name}({args}) -> {out}"
        assert out["error_code"] == "invalid_argument", f"{tool_name}({args}) -> {out}"
        assert out["retryable"] is False, f"{tool_name}({args}) -> {out}"

    # Direct core budget bypass prevented
    ctx = RoomContext(cfg)
    with pytest.raises(ValueError):
        ctx.query_timeline(max_chars=-1)
    with pytest.raises(ValueError):
        ctx.query_timeline(max_danmaku=-1)


# ---------------------------------------------------------------- F-07: Concurrent archive writes


def test_f07_concurrent_checkpoint_and_final_archive_write(tmp_path):
    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    obs = RoomObserver(cfg, RoomSpec(room_id=1001), api=_StubAPI(), session=_StubSession(), asr=_FakeASR())
    obs.room_id = 1001
    obs.title = "并发写入测试"

    base_ts = 1_760_000_000.0
    errors: list[Exception] = []

    def _worker(i: int):
        try:
            dump = {
                "room_id": 1001,
                "title": f"write-{i}",
                "started_at": base_ts,
                "ended_at": base_ts + i,
                "transcript": [{"ts": base_ts + i, "text": f"line-{i}", "duration": 1.0, "skipped": False}],
                "danmaku": [],
                "super_chats": [],
                "counts": {"transcript": 1, "danmaku": 0, "super_chat": 0},
            }
            assert obs._write_dump(dump, final=(i == 19)) is True
        except Exception as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(20)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []
    sessions_dir = cfg.data_path / "sessions"
    json_files = list(sessions_dir.glob("1001-*.json"))
    tmp_files = list(sessions_dir.glob("*.tmp"))
    assert len(json_files) == 1
    assert tmp_files == []
    parsed = json.loads(json_files[0].read_text(encoding="utf-8"))
    assert parsed["room_id"] == 1001


# ---------------------------------------------------------------- F-08: Secure atomic cookie save


def test_f08_save_cookies_atomic_and_no_tmp_leftover(tmp_path):
    cookie_path = tmp_path / "data" / "cookies.json"
    save_cookies(cookie_path, {"SESSDATA": "abc", "bili_jct": "def", "DedeUserID": "123"})
    assert cookie_path.is_file()
    assert load_cookies(cookie_path) == {"SESSDATA": "abc", "bili_jct": "def", "DedeUserID": "123"}
    assert list(cookie_path.parent.glob("*.tmp")) == []


# ---------------------------------------------------------------- F-10 / F-11 / F-12 / F-03 (Review Round 3)


@pytest.mark.asyncio
async def test_f10_non_loopback_without_allowlist_blocks_cross_origin(tmp_path):
    cfg, mgr = _make_mgr(tmp_path, host="0.0.0.0", token="secret-tok", allowed_hosts=[])
    app = build_http_app(mgr, cfg, warmup_asr=False)

    async with app._app.router.lifespan_context(app._app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8766") as client:
            base_headers = {
                "Authorization": "Bearer secret-tok",
                "Accept": "application/json, text/event-stream",
                "Content-Type": "application/json",
            }
            # Normal MCP client without Origin header succeeds
            r_no_origin = await client.post("/mcp", headers=base_headers, json=_init_body())
            assert r_no_origin.status_code == 200

            # Cross-origin browser request rejected with 403
            r_evil = await client.post(
                "/mcp",
                headers={**base_headers, "Origin": "https://evil.attacker.example"},
                json=_init_body(),
            )
            assert r_evil.status_code == 403
            body = r_evil.json()
            assert body["ok"] is False
            assert body["error_code"] == "forbidden_origin"

            # Same-origin request succeeds
            r_same = await client.post(
                "/mcp",
                headers={**base_headers, "Origin": "http://127.0.0.1:8766"},
                json=_init_body(),
            )
            assert r_same.status_code == 200


@pytest.mark.asyncio
async def test_f11_frame_file_write_error_returns_sanitized_payload(tmp_path, monkeypatch):
    from src.live.video import Frame

    cfg, mgr = _make_mgr(tmp_path)

    async def _fake_get_frame(_rid, *, fresh=True, timeout=10.0):
        return Frame(jpeg=b"\xff\xd8FAKE\xff\xd9", ts=1000.0, width=320, height=180), {
            "ok": True,
            "room_id": 777,
            "width": 320,
            "height": 180,
            "bytes": 10,
        }

    def _boom(_path, _data):
        raise OSError("disk full at /var/secret/frames")

    monkeypatch.setattr(mgr, "get_frame", _fake_get_frame)
    monkeypatch.setattr("src.mcp_server._write_bytes_atomic", _boom)

    mcp = create_mcp_server(mgr, cfg)
    out = json.loads(
        _blocks(await mcp.call_tool("get_live_frame", {"room_id": 777, "return_format": "file"}))[0].text
    )
    assert out["ok"] is False
    assert out["error_code"] == "internal_error"
    assert out["retryable"] is False
    assert "/var/secret" not in out["error"]


@pytest.mark.asyncio
async def test_f03_persistence_failure_reports_persisted_false_and_warning(tmp_path, monkeypatch):
    from src.bili.api import RoomInfo

    class _OkAPI:
        uid = 0
        uname = ""

        async def room_init(self, rid):
            return RoomInfo(room_id=rid, uid=1, live_status=0)

    class _StubObs:
        def __init__(self, c, spec, **_kw):
            self.room_id = spec.room_id
            self.input_room_id = spec.room_id
            self.state = "offline"

        def start(self):
            pass

        async def wait_initial_state(self, timeout=2.5):
            pass

        async def stop(self):
            self.state = "stopped"

        def status(self):
            return {"room_id": self.room_id, "state": self.state}

    cfg, mgr = _make_mgr(tmp_path, api=_OkAPI())
    monkeypatch.setattr("src.core.manager.RoomObserver", _StubObs)
    monkeypatch.setattr(mgr, "_save_followed_rooms_sync", lambda _records: False)

    res_follow = await mgr.follow_room(12345, wait_sec=0.0)
    assert res_follow["persisted"] is False
    assert "warning" in res_follow

    res_unfollow = await mgr.unfollow_room(12345)
    assert res_unfollow["stopped"] is True
    assert res_unfollow["persisted"] is False
    assert "warning" in res_unfollow


def test_f12_config_type_validation_reports_clean_errors():
    cfg = Config()
    cfg.mcp.port = True  # type: ignore[assignment]
    cfg.mcp.allowed_hosts = [123, ""]  # type: ignore[list-item]
    cfg.app.max_concurrent_rooms = "three"  # type: ignore[assignment]
    errors = cfg.validate()
    assert any("mcp.port" in e for e in errors)
    assert any("mcp.allowed_hosts" in e for e in errors)
    assert any("app.max_concurrent_rooms" in e for e in errors)

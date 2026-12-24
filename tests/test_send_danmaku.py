# -*- coding: utf-8 -*-
"""Tests for send_danmaku tool, error classification, account identity, and viewer uid/reply_mid."""

from __future__ import annotations

import json

import pytest

from src.bili.api import RoomInfo, SendResult, classify_send_error
from src.config import Config
from src.core.context import RoomContext
from src.core.manager import RoomManager
from src.mcp_server import create_mcp_server


class _FakeASR:
    def __init__(self):
        self._model = object()

    def check_assets(self):
        return []

    def close(self):
        return None


class _StubSession:
    async def close(self):
        pass


class _StubSendAPI:
    def __init__(self, next_result: SendResult | None = None):
        self.next_result = next_result or SendResult(ok=True)
        self.sent_calls: list[tuple[int, str, int | None]] = []
        self.uid = 123456
        self.uname = "我的小号"

    async def room_init(self, room_id_or_short: int) -> RoomInfo:
        canonical = 777000 if room_id_or_short == 777 else room_id_or_short
        return RoomInfo(room_id=canonical, uid=999, live_status=1)

    async def send_danmaku(self, room_id: int, message: str, reply_mid=None) -> SendResult:
        self.sent_calls.append((room_id, message, reply_mid))
        return self.next_result


def _blocks(res):
    return res[0] if isinstance(res, tuple) else res


def _make_mgr(tmp_path, api: _StubSendAPI):
    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    cfg.app.log_dir = str(tmp_path / "logs")
    mgr = RoomManager(cfg, asr=_FakeASR())
    mgr._api = api
    mgr._session = _StubSession()  # type: ignore[assignment]
    mgr._started = True
    mgr.logged_in = True
    mgr.account_uid = 123456
    mgr.account_uname = "我的小号"
    return cfg, mgr


def test_classify_send_error_cases():
    assert classify_send_error(-101, "账号未登录") == ("not_logged_in", False)
    assert classify_send_error(1003, "你已被禁言") == ("room_muted", False)
    assert classify_send_error(0, "房间全员禁言中") == ("room_muted", False)
    assert classify_send_error(0, "k") == ("word_blocked_anchor", False)
    assert classify_send_error(0, "f") == ("word_blocked_platform", False)
    assert classify_send_error(0, "超出限制长度") == ("message_too_long", False)
    assert classify_send_error(10030, "msg in 1s") == ("rate_limited", True)
    assert classify_send_error(0, "msg repeat") == ("rate_limited", True)
    assert classify_send_error(-352, "风控拦截") == ("risk_control", False)
    assert classify_send_error(-1, "timeout") == ("delivery_unknown", False)
    assert classify_send_error(19999, "其他错误") == ("send_rejected", False)


@pytest.mark.asyncio
async def test_send_danmaku_normal_and_reply_mid_and_raw_message(tmp_path):
    api = _StubSendAPI(SendResult(ok=True))
    cfg, mgr = _make_mgr(tmp_path, api)
    mcp = create_mcp_server(mgr, cfg)

    tools = {t.name for t in await mcp.list_tools()}
    assert "send_danmaku" in tools

    # Normal send with short room ID -> resolves to canonical 777000, message passed raw without stripping/truncation
    long_msg = "第一行\n" + "字" * 40
    res1 = json.loads(
        _blocks(await mcp.call_tool("send_danmaku", {"room_id": 777, "message": long_msg}))[0].text
    )
    assert res1["ok"] is True
    assert res1["room_id"] == 777000
    assert res1["account"] == {"logged_in": True, "uid": 123456, "uname": "我的小号"}
    assert api.sent_calls[-1] == (777000, long_msg, None)

    # Reply to a specific viewer UID
    res2 = json.loads(
        _blocks(
            await mcp.call_tool(
                "send_danmaku", {"room_id": 777, "message": "赞同你", "reply_mid": 98765}
            )
        )[0].text
    )
    assert res2["ok"] is True
    assert res2["reply_mid"] == 98765
    assert api.sent_calls[-1] == (777000, "赞同你", 98765)


@pytest.mark.asyncio
async def test_send_danmaku_structured_errors_and_newline_diagnostic(tmp_path):
    api = _StubSendAPI(
        SendResult(
            ok=False,
            error_code="room_muted",
            retryable=False,
            bili_code=1003,
            bili_message="你已被禁言",
        )
    )
    cfg, mgr = _make_mgr(tmp_path, api)
    mcp = create_mcp_server(mgr, cfg)

    muted = json.loads(
        _blocks(await mcp.call_tool("send_danmaku", {"room_id": 777, "message": "hello"}))[0].text
    )
    assert muted["ok"] is False
    assert muted["error_code"] == "room_muted"
    assert muted["error"] == "你已被禁言"
    assert muted["retryable"] is False
    assert muted["bili_code"] == 1003
    assert muted["bili_message"] == "你已被禁言"
    assert "contains_newline" not in muted

    # Failure when message contains newline attaches factual contains_newline flag
    api.next_result = SendResult(
        ok=False,
        error_code="send_rejected",
        retryable=False,
        bili_code=-400,
        bili_message="参数错误",
    )
    nl_fail = json.loads(
        _blocks(await mcp.call_tool("send_danmaku", {"room_id": 777, "message": "a\nb"}))[0].text
    )
    assert nl_fail["ok"] is False
    assert nl_fail["error"] == "参数错误"
    assert nl_fail["contains_newline"] is True
    assert nl_fail["bili_code"] == -400

    # Empty message rejected cleanly
    empty = json.loads(
        _blocks(await mcp.call_tool("send_danmaku", {"room_id": 777, "message": ""}))[0].text
    )
    assert empty["ok"] is False
    assert empty["error_code"] == "empty_message"
    assert empty["error"]
    assert empty["retryable"] is False

    # Negative reply_mid rejected
    bad_reply = json.loads(
        _blocks(
            await mcp.call_tool("send_danmaku", {"room_id": 777, "message": "hi", "reply_mid": -1})
        )[0].text
    )
    assert bad_reply["ok"] is False
    assert bad_reply["error_code"] == "invalid_argument"
    assert bad_reply["retryable"] is False
    assert bad_reply["error"]


@pytest.mark.asyncio
async def test_account_identity_and_viewer_uid_exposed(tmp_path):
    api = _StubSendAPI()
    cfg, mgr = _make_mgr(tmp_path, api)
    mcp = create_mcp_server(mgr, cfg)

    listed = json.loads(_blocks(await mcp.call_tool("list_followed_rooms", {}))[0].text)
    assert listed["account"] == {"logged_in": True, "uid": 123456, "uname": "我的小号"}

    ctx = RoomContext(cfg)
    ctx.add_danmaku("观众甲", "你好", ts=1000.0, uid=55555, reply_mid=123456)
    tl_text = ctx.query_timeline(window_sec=0.0, now=1010.0)
    assert "观众甲(uid:55555)" in tl_text["timeline_text"]
    assert "items" not in tl_text

    tl_json = ctx.query_timeline(window_sec=0.0, now=1010.0, output_format="json")
    assert tl_json["items"][0]["sender"] == "观众甲"
    assert tl_json["items"][0]["sender_uid"] == 55555
    assert tl_json["items"][0]["reply_mid"] == 123456


@pytest.mark.asyncio
async def test_send_danmaku_delivery_unknown_and_no_plaintext_in_info_logs(tmp_path, caplog):
    import logging

    secret_msg = "私密测试弹幕_DO_NOT_LOG_AT_INFO"
    api = _StubSendAPI(SendResult(ok=True))
    cfg, mgr = _make_mgr(tmp_path, api)
    mcp = create_mcp_server(mgr, cfg)

    with caplog.at_level(logging.INFO, logger="core.manager"):
        ok_res = json.loads(
            _blocks(await mcp.call_tool("send_danmaku", {"room_id": 777, "message": secret_msg}))[0].text
        )
    assert ok_res["ok"] is True
    info_logs = "\n".join(r.getMessage() for r in caplog.records if r.levelno >= logging.INFO)
    assert secret_msg not in info_logs

    # Simulated post-send timeout -> delivery_unknown, retryable=False
    api.next_result = SendResult(
        ok=False,
        error_code="delivery_unknown",
        retryable=False,
        bili_code=-1,
        bili_message="network/timeout error; delivery outcome unknown — check live timeline before resending",
    )
    caplog.clear()
    with caplog.at_level(logging.INFO, logger="core.manager"):
        unk = json.loads(
            _blocks(await mcp.call_tool("send_danmaku", {"room_id": 777, "message": secret_msg}))[0].text
        )
    assert unk["ok"] is False
    assert unk["error_code"] == "delivery_unknown"
    assert unk["retryable"] is False
    assert unk["delivery_unknown"] is True
    fail_logs = "\n".join(r.getMessage() for r in caplog.records if r.levelno >= logging.INFO)
    assert secret_msg not in fail_logs

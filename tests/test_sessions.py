# -*- coding: utf-8 -*-
"""Tests for SC eviction protection, SessionStore listing/slicing/search, and path safety."""

from __future__ import annotations

import json
import time

import pytest

from src.config import Config
from src.core.context import RoomContext
from src.core.sessions import SessionStore


def _write_archive(cfg: Config, filename: str, dump: dict) -> None:
    d = cfg.data_path / "sessions"
    d.mkdir(parents=True, exist_ok=True)
    (d / filename).write_text(json.dumps(dump, ensure_ascii=False), encoding="utf-8")


def test_super_chats_are_never_evicted_by_danmaku_flood(tmp_path):
    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    cfg.context.session_danmaku_limit = 500
    ctx = RoomContext(cfg)

    ctx.add_danmaku("金主", "这条SC不能被顶掉", ts=1000.0, uid=88, kind="super_chat")
    for i in range(600):
        ctx.add_danmaku(f"路人{i}", f"刷屏弹幕{i}", ts=1001.0 + i, uid=1000 + i)

    assert ctx.regular_danmaku_count == 500
    assert ctx.super_chat_count == 1
    dump = ctx.export_session(
        1001, "测试直播", "2026-12-23 20:00:00", uname="主播A", alias="A哥", area_name="聊天"
    )
    assert dump["uname"] == "主播A"
    assert dump["alias"] == "A哥"
    assert dump["area_name"] == "聊天"
    assert len(dump["super_chats"]) == 1
    assert dump["super_chats"][0]["text"] == "这条SC不能被顶掉"

    restored = RoomContext(cfg)
    assert restored.restore(dump) is True
    assert restored.super_chat_count == 1
    assert restored.regular_danmaku_count == 500


def test_session_store_list_slice_paginate_and_search(tmp_path):
    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    now = 1_760_000_000.0

    # Recent session (2 hours ago, 90 min long)
    s1_start = now - 7200.0
    s1_dump = {
        "room_id": 22637261,
        "uname": "主播A",
        "alias": "A哥",
        "title": "昨晚深聊新游戏",
        "area_name": "主机游戏",
        "live_time": "2026-12-22 20:00:00",
        "started_at": s1_start,
        "ended_at": s1_start + 5400.0,
        "duration_sec": 5400.0,
        "transcript": [
            {"ts": s1_start + 60, "text": "开播啦大家好", "duration": 2.0, "skipped": False},
            {"ts": s1_start + 300, "text": "今天聊聊黑神话DLC的传闻", "duration": 3.0, "skipped": False},
            {"ts": s1_start + 600, "text": "这段是跳过的幻觉", "duration": 1.0, "skipped": True},
            {"ts": s1_start + 2400, "text": "四十分钟后我们开始打BOSS", "duration": 3.0, "skipped": False},
        ],
        "danmaku": [
            {"ts": s1_start + 310, "uname": "水友1", "text": "真的有DLC吗", "uid": 1, "kind": "danmaku"},
        ],
        "super_chats": [
            {"ts": s1_start + 320, "uname": "老板", "text": "主播辛苦了，想看打BOSS", "uid": 2, "kind": "super_chat"},
        ],
        "counts": {"transcript": 3, "danmaku": 1, "super_chat": 1},
    }
    _write_archive(cfg, "22637261-20261222-200000.json", s1_dump)

    # Older session (10 days ago, legacy format without super_chats key or uname)
    s2_start = now - 10 * 86400.0
    s2_dump = {
        "room_id": 99999,
        "title": "旧版存档杂谈",
        "live_time": "2026-12-12 20:00:00",
        "started_at": s2_start,
        "ended_at": s2_start + 1800.0,
        "duration_sec": 1800.0,
        "transcript": [
            {"ts": s2_start + 120, "text": "十天前聊了旧游戏", "duration": 2.0, "skipped": False},
        ],
        "danmaku": [
            {"ts": s2_start + 180, "uname": "老观众", "text": "旧版SC测试", "uid": 3, "kind": "super_chat"},
        ],
    }
    _write_archive(cfg, "99999-20261212-200000.json", s2_dump)

    store = SessionStore(cfg)

    # 1. list_sessions with days=7 returns only s1
    recent = store.list_sessions(days=7, now=now)
    assert len(recent) == 1
    assert recent[0]["session_id"] == "22637261-20261222-200000"
    assert recent[0]["uname"] == "主播A"
    assert recent[0]["alias"] == "A哥"
    assert recent[0]["counts"] == {"transcript": 3, "danmaku": 1, "super_chat": 1}

    # 2. list_sessions with days=0 & query="A哥" filters by alias
    by_alias = store.list_sessions(days=0, query="A哥", now=now)
    assert len(by_alias) == 1
    assert by_alias[0]["room_id"] == 22637261

    # 3. list_sessions with days=0 sees legacy session too
    all_sessions = store.list_sessions(days=0, now=now)
    assert len(all_sessions) == 2
    assert all_sessions[1]["counts"]["super_chat"] == 1

    # 4. get_session_timeline: first 30 min, speech + SC only (default include_danmaku=False)
    slice1 = store.get_session_timeline(
        "22637261-20261222-200000", start_min=0, duration_min=30
    )
    assert "开播啦大家好" in slice1["timeline_text"]
    assert "黑神话DLC" in slice1["timeline_text"]
    assert "主播辛苦了" in slice1["timeline_text"]  # SC included
    assert "真的有DLC吗" not in slice1["timeline_text"]  # regular danmaku excluded
    assert "跳过的幻觉" not in slice1["timeline_text"]
    assert slice1["has_more"] is True
    assert slice1["next_start_min"] == 30.0

    # 5. Next 30 min slice gets the 40-min speech
    slice2 = store.get_session_timeline(
        "22637261-20261222-200000", start_min=slice1["next_start_min"], duration_min=30
    )
    assert "开始打BOSS" in slice2["timeline_text"]
    assert slice2["has_more"] is False
    assert slice2["next_start_min"] is None

    # 6. Budget truncation provides exact next_after_ts cursor for lossless pagination
    tiny1 = store.get_session_timeline(
        "22637261-20261222-200000",
        start_min=0,
        duration_min=0,
        include_danmaku=True,
        max_chars=50,
    )
    assert tiny1["truncated"] is True
    assert tiny1["next_after_ts"] is not None
    tiny2 = store.get_session_timeline(
        "22637261-20261222-200000",
        start_min=0,
        duration_min=0,
        after_ts=tiny1["next_after_ts"],
        include_danmaku=True,
        max_chars=8000,
    )
    assert tiny1["items"][0]["ts"] < tiny2["items"][0]["ts"]
    assert len(tiny1["items"]) + len(tiny2["items"]) == 5  # 3 speech + 1 dm + 1 sc

    # 7. search_sessions across sessions with offset_min
    hits = store.search_sessions("BOSS", days=7, now=now)
    assert hits["count"] == 2  # 1 SC + 1 speech
    assert hits["hits"][0]["kind"] == "super_chat"
    assert hits["hits"][1]["kind"] == "speech"
    assert hits["hits"][1]["offset_min"] == 40.0

    # 8. Path traversal rejected
    with pytest.raises(ValueError, match="invalid session_id"):
        store.get_session_timeline("../cookies")
    with pytest.raises(FileNotFoundError):
        store.get_session_timeline("22637261-20990101-000000")

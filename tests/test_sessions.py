# -*- coding: utf-8 -*-
"""Tests for SC eviction protection, SessionStore live/ended state, observed_min, format modes, and search."""

from __future__ import annotations

import json

import pytest

from src.bili.api import normalize_live_time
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
        1001, "测试直播", "2026-12-23 20:00:00", uname="主播A", alias="A哥", area_name="聊天", final=False
    )
    assert dump["session_state"] == "observing"
    assert dump["ended_at"] is None
    assert dump["streamer"] == "主播A"
    assert dump["alias"] == "A哥"
    assert dump["area_name"] == "聊天"
    assert len(dump["super_chats"]) == 1
    assert dump["super_chats"][0]["text"] == "这条SC不能被顶掉"

    restored = RoomContext(cfg)
    assert restored.restore(dump) is True
    assert restored.super_chat_count == 1
    assert restored.regular_danmaku_count == 500


def test_session_store_live_state_format_and_empty_query(tmp_path):
    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    now = 1_760_000_000.0

    # Active/recent session (2 hours ago, 90 min observed)
    s1_start = now - 7200.0
    s1_id = "22637261-20261222-200000"
    s1_dump = {
        "room_id": 22637261,
        "uname": "主播A",
        "alias": "A哥",
        "title": "昨晚深聊新游戏",
        "area_name": "主机游戏",
        "live_time": "2026-12-22 18:00:00",
        "started_at": s1_start,
        "updated_at": s1_start + 5400.0,
        "ended_at": s1_start + 5400.0,
        "observed_sec": 5400.0,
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
    _write_archive(cfg, f"{s1_id}.json", s1_dump)

    # Older session (10 days ago, legacy format)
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

    # 1. list_sessions reports session_state="observing" & ended_at=None when session_id is active
    live_list = store.list_sessions(days=7, now=now, active_session_ids={s1_id})
    assert len(live_list) == 1
    assert live_list[0]["session_state"] == "observing"
    assert live_list[0]["ended_at"] is None
    assert live_list[0]["ended_time"] is None
    assert live_list[0]["streamer"] == "主播A"
    assert live_list[0]["observed_min"] == 90.0

    # Without active_session_ids, it is reported as session_state="archived" with ended_at populated
    ended_list = store.list_sessions(days=7, now=now)
    assert ended_list[0]["session_state"] == "archived"
    assert ended_list[0]["ended_at"] is not None

    # 2. list_sessions filters by alias
    by_alias = store.list_sessions(days=0, query="A哥", now=now)
    assert len(by_alias) == 1
    assert by_alias[0]["room_id"] == 22637261

    # 3. Default format="text" returns timeline_text only (no duplicate items)
    slice1 = store.get_session_timeline(s1_id, start_min=0, duration_min=30)
    assert "timeline_text" in slice1
    assert "items" not in slice1
    assert "开播啦大家好" in slice1["timeline_text"]
    assert "黑神话DLC" in slice1["timeline_text"]
    assert "主播辛苦了" in slice1["timeline_text"]
    assert "真的有DLC吗" not in slice1["timeline_text"]
    assert "跳过的幻觉" not in slice1["timeline_text"]
    assert slice1["has_more"] is True
    assert slice1["next_start_min"] == 30.0

    # 4. format="json" returns unified items only (using `sender` and `sender_uid`)
    slice1_json = store.get_session_timeline(s1_id, start_min=0, duration_min=30, output_format="json")
    assert "items" in slice1_json
    assert "timeline_text" not in slice1_json
    assert slice1_json["items"][0]["sender"] == "主播A"
    sc_item = next(i for i in slice1_json["items"] if i["kind"] == "super_chat")
    assert sc_item["sender"] == "老板"
    assert sc_item["sender_uid"] == 2

    # 5. Next 30 min slice gets the 40-min speech
    slice2 = store.get_session_timeline(s1_id, start_min=slice1["next_start_min"], duration_min=30)
    assert "开始打BOSS" in slice2["timeline_text"]
    assert slice2["has_more"] is False
    assert slice2["next_start_min"] is None

    # 6. Budget truncation provides exact next_after_ts cursor for lossless pagination
    tiny1 = store.get_session_timeline(
        s1_id, start_min=0, duration_min=0, include_danmaku=True, max_chars=50, output_format="json"
    )
    assert tiny1["truncated"] is True
    assert tiny1["next_after_ts"] is not None
    tiny2 = store.get_session_timeline(
        s1_id,
        start_min=0,
        duration_min=0,
        after_ts=tiny1["next_after_ts"],
        include_danmaku=True,
        max_chars=8000,
        output_format="json",
    )
    assert tiny1["items"][0]["ts"] < tiny2["items"][0]["ts"]
    assert len(tiny1["items"]) + len(tiny2["items"]) == 5

    # 7. search_sessions with default order="desc" returns newest hit first, order="asc" oldest first
    hits_desc = store.search_sessions("BOSS", days=7, now=now)
    assert hits_desc["count"] == 2
    assert hits_desc["order"] == "desc"
    assert hits_desc["hits"][0]["kind"] == "speech"
    assert hits_desc["hits"][0]["sender"] == "主播A"
    assert hits_desc["hits"][0]["offset_min"] == 40.0
    assert hits_desc["hits"][1]["kind"] == "super_chat"
    assert hits_desc["hits"][1]["sender"] == "老板"
    assert hits_desc["hits"][1]["streamer"] == "主播A"

    hits_asc = store.search_sessions("BOSS", days=7, order="asc", now=now)
    assert hits_asc["hits"][0]["kind"] == "super_chat"
    assert hits_asc["hits"][1]["kind"] == "speech"

    # 8. search_sessions with empty query lists all matching entries of `kind`
    all_sc_hits = store.search_sessions("", kind="super_chat", days=0, now=now)
    assert all_sc_hits["count"] == 2
    assert all(h["kind"] == "super_chat" for h in all_sc_hits["hits"])
    assert all_sc_hits["hits"][0]["ts"] > all_sc_hits["hits"][1]["ts"]

    # 9. Path traversal rejected
    with pytest.raises(ValueError, match="invalid session_id"):
        store.get_session_timeline("../cookies")
    with pytest.raises(FileNotFoundError):
        store.get_session_timeline("22637261-20990101-000000")


def test_normalize_live_time_and_session_summary_nulls(tmp_path):
    assert normalize_live_time(None) is None
    assert normalize_live_time("") is None
    assert normalize_live_time("   ") is None
    assert normalize_live_time("0000-00-00 00:00:00") is None
    assert normalize_live_time("2026-12-24 10:00:00") == "2026-12-24 10:00:00"

    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    now = 1_760_000_000.0
    _write_archive(
        cfg,
        "1001-20261224-010000.json",
        {
            "room_id": 1001,
            "title": "",
            "live_time": "0000-00-00 00:00:00",
            "started_at": now - 600,
            "ended_at": now - 300,
            "transcript": [],
            "danmaku": [],
        },
    )
    store = SessionStore(cfg)
    listed = store.list_sessions(days=0, now=now)
    assert len(listed) == 1
    assert listed[0]["live_time"] is None


def test_session_timeline_same_timestamp_cursor_and_omitted_danmaku(tmp_path):
    cfg = Config()
    cfg.app.data_dir = str(tmp_path / "data")
    same_ts = 1_760_000_123.456
    sid = "1001-20261224-020000"
    _write_archive(
        cfg,
        f"{sid}.json",
        {
            "room_id": 1001,
            "streamer": "主播A",
            "title": "同毫秒分页与弹幕上限测试",
            "started_at": same_ts - 60,
            "ended_at": same_ts + 60,
            "transcript": [
                {"ts": same_ts, "text": "第一句语音内容较长用于触发分页", "duration": 1.0, "skipped": False},
                {"ts": same_ts, "text": "第二句语音同毫秒到达不能跳过", "duration": 1.0, "skipped": False},
                {"ts": same_ts, "text": "第三句语音同毫秒到达也要完整返回", "duration": 1.0, "skipped": False},
            ],
            "danmaku": [
                {"ts": same_ts, "uname": f"水友{i}", "text": f"同毫秒弹幕{i}", "uid": 10 + i, "kind": "danmaku"}
                for i in range(6)
            ],
            "super_chats": [
                {"ts": same_ts, "uname": "金主", "text": "同毫秒SC不能被弹幕顶掉", "uid": 99, "kind": "super_chat"}
            ],
        },
    )

    store = SessionStore(cfg)
    # 1. Paginate all 10 same-timestamp entries with tight max_chars using next_cursor -> zero drops, zero duplicates
    collected: list[str] = []
    cursor = ""
    for _ in range(20):
        page = store.get_session_timeline(
            sid,
            start_min=0,
            duration_min=0,
            cursor=cursor,
            include_danmaku=True,
            max_danmaku=50,
            max_chars=45,
            output_format="json",
        )
        collected.extend(item["text"] for item in page["items"])
        if not page["has_more"]:
            break
        assert page["next_cursor"]
        cursor = page["next_cursor"]

    assert len(collected) == 10
    assert len(set(collected)) == 10
    assert "第二句语音同毫秒到达不能跳过" in collected
    assert "同毫秒SC不能被弹幕顶掉" in collected

    # 2. Capping max_danmaku reports omitted_danmaku count and notice without dropping speech/SC
    capped = store.get_session_timeline(
        sid,
        start_min=0,
        duration_min=0,
        include_danmaku=True,
        max_danmaku=2,
        max_chars=8000,
        output_format="both",
    )
    assert capped["counts"]["omitted_danmaku"] == 4
    assert "另有 4 条普通弹幕" in capped["timeline_text"]
    assert sum(1 for i in capped["items"] if i["kind"] == "speech") == 3
    assert sum(1 for i in capped["items"] if i["kind"] == "super_chat") == 1
    assert sum(1 for i in capped["items"] if i["kind"] == "danmaku") == 2

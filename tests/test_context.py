# -*- coding: utf-8 -*-
"""Tests for RoomContext timeline merging, incremental since_ts polling, search, and restore."""

from __future__ import annotations

from src.config import Config
from src.core.context import RoomContext


def test_timeline_merge_and_incremental_since_ts():
    cfg = Config()
    ctx = RoomContext(cfg)

    ctx.add_transcript("欢迎来到直播间", ts=1000.0)
    ctx.add_danmaku("观众甲", "晚上好", ts=1005.0, uid=11)
    ctx.add_danmaku("土豪乙", "支持一下", ts=1010.0, uid=22, kind="super_chat")
    ctx.add_transcript("今天我们打排位", ts=1020.0)

    full = ctx.query_timeline(window_sec=300.0, now=1030.0)
    assert full["counts"]["returned"] == 4
    assert full["omitted"] == 0
    assert full["latest_ts"] == 1020.0
    assert "[主播] 欢迎来到直播间" in full["timeline_text"]
    assert "[弹幕] 观众甲: 晚上好" in full["timeline_text"]
    assert "[SC] 土豪乙: 支持一下" in full["timeline_text"]

    # Incremental poll with no new items returns empty list and preserves cursor
    empty = ctx.query_timeline(since_ts=full["latest_ts"], now=1035.0)
    assert empty["items"] == []
    assert empty["latest_ts"] == 1020.0

    # Add new speech and poll incrementally
    ctx.add_transcript("这波直接推塔", ts=1040.0)
    delta = ctx.query_timeline(since_ts=full["latest_ts"], now=1045.0)
    assert len(delta["items"]) == 1
    assert delta["items"][0]["text"] == "这波直接推塔"
    assert delta["latest_ts"] == 1040.0


def test_timeline_respects_danmaku_and_char_budgets():
    cfg = Config()
    ctx = RoomContext(cfg)
    for i in range(10):
        ctx.add_danmaku(f"user{i}", f"message-{i}-" + "x" * 20, ts=2000.0 + i)

    res = ctx.query_timeline(window_sec=0.0, max_danmaku=3, max_chars=5000)
    assert len(res["items"]) == 3
    assert res["omitted"] == 7
    assert "user9" in res["timeline_text"]
    assert "已省略较早的 7 条记录" in res["timeline_text"]


def test_search_history_and_export_restore():
    cfg = Config()
    ctx = RoomContext(cfg)
    ctx.add_transcript("这把选亚索走中路", ts=100.0)
    ctx.add_danmaku("粉丝A", "亚索快乐风男", ts=105.0, uid=1)
    ctx.add_transcript("准备开团了", ts=110.0)

    all_hits = ctx.search("亚索", kind="all")
    assert len(all_hits) == 2
    speech_hits = ctx.search("亚索", kind="speech")
    assert len(speech_hits) == 1
    assert speech_hits[0]["kind"] == "speech"
    dm_hits = ctx.search("亚索", kind="danmaku")
    assert len(dm_hits) == 1
    assert dm_hits[0]["uname"] == "粉丝A"

    dump = ctx.export_session(room_id=12345, title="排位冲分", live_time="2026-12-23 20:00:00")
    restored = RoomContext(cfg)
    assert restored.restore(dump) is True
    assert restored.transcript_count == 2
    assert restored.danmaku_count == 1
    assert restored.last_transcript_ts == 110.0

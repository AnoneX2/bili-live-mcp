# -*- coding: utf-8 -*-
"""Tests for RoomContext timeline merging, format modes, incremental polling, search, and restore."""

from __future__ import annotations

from src.config import Config
from src.core.context import RoomContext


def test_timeline_merge_format_modes_and_incremental_since_ts():
    cfg = Config()
    ctx = RoomContext(cfg)

    ctx.add_transcript("欢迎来到直播间", ts=1000.0)
    ctx.add_danmaku("观众甲", "晚上好", ts=1005.0, uid=11)
    ctx.add_danmaku("土豪乙", "支持一下", ts=1010.0, uid=22, kind="super_chat")
    ctx.add_transcript("今天我们打排位", ts=1020.0)

    # Default format="text" returns timeline_text only (no duplicate items) and embeds uid
    full = ctx.query_timeline(window_sec=300.0, now=1030.0, streamer="主播A")
    assert full["counts"]["returned"] == 4
    assert full["omitted"] == 0
    assert full["latest_ts"] == 1020.0
    assert "timeline_text" in full
    assert "items" not in full
    assert "[主播] 欢迎来到直播间" in full["timeline_text"]
    assert "[弹幕] 观众甲(uid:11): 晚上好" in full["timeline_text"]
    assert "[SC] 土豪乙(uid:22): 支持一下" in full["timeline_text"]

    # format="json" returns unified items only (no timeline_text)
    full_json = ctx.query_timeline(window_sec=300.0, now=1030.0, output_format="json", streamer="主播A")
    assert "items" in full_json
    assert "timeline_text" not in full_json
    assert full_json["items"][0]["sender"] == "主播A"
    assert full_json["items"][1]["sender"] == "观众甲"
    assert full_json["items"][1]["sender_uid"] == 11

    # Incremental poll with no new items returns empty list and preserves cursor
    empty = ctx.query_timeline(since_ts=full["latest_ts"], now=1035.0, output_format="json")
    assert empty["items"] == []
    assert empty["latest_ts"] == 1020.0

    # Add new speech and poll incrementally
    ctx.add_transcript("这波直接推塔", ts=1040.0)
    delta = ctx.query_timeline(since_ts=full["latest_ts"], now=1045.0, output_format="json")
    assert len(delta["items"]) == 1
    assert delta["items"][0]["text"] == "这波直接推塔"
    assert delta["latest_ts"] == 1040.0


def test_timeline_respects_danmaku_and_char_budgets():
    cfg = Config()
    ctx = RoomContext(cfg)
    for i in range(10):
        ctx.add_danmaku(f"user{i}", f"message-{i}-" + "x" * 20, ts=2000.0 + i)

    res = ctx.query_timeline(window_sec=0.0, max_danmaku=3, max_chars=5000, output_format="both")
    assert len(res["items"]) == 3
    assert res["omitted"] == 7
    assert "user9" in res["timeline_text"]
    assert "已省略较早的 7 条记录" in res["timeline_text"]


def test_search_history_empty_query_list_all_and_export_restore():
    cfg = Config()
    ctx = RoomContext(cfg)
    ctx.add_transcript("这把选亚索走中路", ts=100.0)
    ctx.add_danmaku("粉丝A", "亚索快乐风男", ts=105.0, uid=1)
    ctx.add_danmaku("老板B", "加油打野", ts=108.0, uid=2, kind="super_chat")
    ctx.add_transcript("准备开团了", ts=110.0)

    all_hits = ctx.search("亚索", kind="all")
    assert len(all_hits) == 2
    speech_hits = ctx.search("亚索", kind="speech")
    assert len(speech_hits) == 1
    assert speech_hits[0]["kind"] == "speech"
    dm_hits = ctx.search("亚索", kind="danmaku")
    assert len(dm_hits) == 1
    assert dm_hits[0]["sender"] == "粉丝A"
    assert dm_hits[0]["sender_uid"] == 1

    # Empty query lists all entries of the requested kind; order="desc" returns newest first, "asc" oldest first
    all_scs = ctx.search("", kind="super_chat")
    assert len(all_scs) == 1
    assert all_scs[0]["sender"] == "老板B"
    assert all_scs[0]["text"] == "加油打野"

    speech_desc = ctx.search("", kind="speech", limit=1, order="desc")
    assert speech_desc[0]["text"] == "准备开团了"
    speech_asc = ctx.search("", kind="speech", limit=1, order="asc")
    assert speech_asc[0]["text"] == "这把选亚索走中路"

    dump = ctx.export_session(room_id=12345, title="排位冲分", live_time="2026-12-23 20:00:00", final=True)
    assert dump["session_state"] == "archived"
    assert dump["ended_at"] is not None
    restored = RoomContext(cfg)
    assert restored.restore(dump) is True
    assert restored.transcript_count == 2
    assert restored.regular_danmaku_count == 1
    assert restored.super_chat_count == 1
    assert restored.last_transcript_ts == 110.0


def test_timeline_same_timestamp_lossless_since_seq():
    cfg = Config()
    ctx = RoomContext(cfg)
    ts = 3000.123
    ctx.add_danmaku("观众1", "同毫秒第一条", ts=ts, uid=1)
    page1 = ctx.query_timeline(window_sec=0.0, output_format="json")
    assert len(page1["items"]) == 1
    seq1 = page1["latest_seq"]

    # Two more entries arrive at the exact same millisecond timestamp
    ctx.add_danmaku("观众2", "同毫秒第二条", ts=ts, uid=2)
    ctx.add_transcript("同毫秒语音", ts=ts)

    page2 = ctx.query_timeline(window_sec=0.0, since_seq=seq1, output_format="json")
    assert [i["text"] for i in page2["items"]] == ["同毫秒第二条", "同毫秒语音"]
    assert page2["latest_seq"] > seq1

    page3 = ctx.query_timeline(window_sec=0.0, since_seq=page2["latest_seq"], output_format="json")
    assert page3["items"] == []

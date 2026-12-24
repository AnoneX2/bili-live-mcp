# -*- coding: utf-8 -*-
"""Live room context buffer: speech transcripts, danmaku, protected SCs, timeline & search."""

from __future__ import annotations

import re
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, List, Optional

from ..bili.api import normalize_live_time
from ..config import Config
from ..util.timezone import format_timestamp


@dataclass
class TranscriptLine:
    ts: float
    text: str
    duration: float = 0.0
    skipped: bool = False
    seq: int = 0


@dataclass
class DanmakuLine:
    ts: float
    uname: str
    text: str
    uid: int = 0
    kind: str = "danmaku"  # danmaku | super_chat
    reply_mid: int = 0
    seq: int = 0


_ONE_LINE_WS = re.compile(r"\s+")


def _one_line(text: str) -> str:
    return _ONE_LINE_WS.sub(" ", (text or "").replace("\u3000", " ")).strip()


class RoomContext:
    """In-memory ring buffer for a single live stream session."""

    def __init__(self, cfg: Config):
        self._cfg = cfg
        t_lim = max(500, int(getattr(cfg.context, "session_transcript_limit", 6000)))
        d_lim = max(500, int(getattr(cfg.context, "session_danmaku_limit", 5000)))
        sc_lim = max(100, int(getattr(cfg.context, "session_super_chat_limit", 1000)))
        self.transcript: Deque[TranscriptLine] = deque(maxlen=t_lim)
        self.danmaku: Deque[DanmakuLine] = deque(maxlen=d_lim)
        # SuperChats are stored separately so high-volume danmaku never evicts them.
        self.super_chats: Deque[DanmakuLine] = deque(maxlen=sc_lim)
        self.started_at: float = time.time()
        self.last_transcript_ts: float = 0.0
        self.last_danmaku_ts: float = 0.0
        self._next_seq: int = 0

    def _alloc_seq(self) -> int:
        self._next_seq += 1
        return self._next_seq

    # ---------------------------------------------------------- Write

    def add_transcript(
        self,
        text: str,
        ts: Optional[float] = None,
        duration: float = 0.0,
        skipped: bool = False,
    ) -> None:
        ts = ts or time.time()
        self.transcript.append(
            TranscriptLine(ts=ts, text=text, duration=duration, skipped=skipped, seq=self._alloc_seq())
        )
        if not skipped and text:
            self.last_transcript_ts = max(self.last_transcript_ts, ts)

    def add_danmaku(
        self,
        uname: str,
        text: str,
        ts: Optional[float] = None,
        uid: int = 0,
        kind: str = "danmaku",
        reply_mid: int = 0,
    ) -> None:
        ts = ts or time.time()
        line = DanmakuLine(
            ts=ts,
            uname=uname,
            text=text,
            uid=uid,
            kind=kind,
            reply_mid=int(reply_mid or 0),
            seq=self._alloc_seq(),
        )
        if kind == "super_chat":
            self.super_chats.append(line)
        else:
            self.danmaku.append(line)
        self.last_danmaku_ts = max(self.last_danmaku_ts, ts)

    # ---------------------------------------------------------- Query

    @property
    def transcript_count(self) -> int:
        return sum(1 for item in self.transcript if not item.skipped and item.text)

    @property
    def regular_danmaku_count(self) -> int:
        return len(self.danmaku)

    @property
    def super_chat_count(self) -> int:
        return len(self.super_chats)

    @property
    def danmaku_count(self) -> int:
        return len(self.danmaku) + len(self.super_chats)

    def _collect_entries(
        self,
        *,
        window_sec: float = 300.0,
        since_ts: Optional[float] = None,
        since_seq: Optional[int] = None,
        now: Optional[float] = None,
        streamer: str = "",
    ) -> List[Dict[str, Any]]:
        now = now if now is not None else time.time()
        use_seq = since_seq is not None and int(since_seq) > 0
        seq_cut = int(since_seq) if use_seq else 0
        cutoff = 0.0
        if not use_seq:
            if since_ts is not None and since_ts > 0:
                cutoff = float(since_ts)
            elif window_sec > 0:
                cutoff = now - float(window_sec)

        strict = (not use_seq) and since_ts is not None and since_ts > 0
        speech_sender = _one_line(streamer) or "主播"
        entries: List[Dict[str, Any]] = []

        for line in self.transcript:
            if line.skipped or not line.text:
                continue
            if use_seq:
                if line.seq <= seq_cut:
                    continue
            elif strict:
                if line.ts <= cutoff:
                    continue
            elif line.ts < cutoff:
                continue
            clean = _one_line(line.text)
            if not clean:
                continue
            entries.append(
                {
                    "seq": line.seq,
                    "ts": round(line.ts, 3),
                    "time": format_timestamp(line.ts, "%H:%M:%S"),
                    "kind": "speech",
                    "sender": speech_sender,
                    "text": clean,
                }
            )

        for dm in (*self.danmaku, *self.super_chats):
            if use_seq:
                if dm.seq <= seq_cut:
                    continue
            elif strict:
                if dm.ts <= cutoff:
                    continue
            elif dm.ts < cutoff:
                continue
            clean_text = _one_line(dm.text)
            if not clean_text:
                continue
            kind = "super_chat" if dm.kind == "super_chat" else "danmaku"
            item: Dict[str, Any] = {
                "seq": dm.seq,
                "ts": round(dm.ts, 3),
                "time": format_timestamp(dm.ts, "%H:%M:%S"),
                "kind": kind,
                "sender": _one_line(dm.uname),
                "text": clean_text,
            }
            if dm.uid:
                item["sender_uid"] = dm.uid
            if dm.reply_mid:
                item["reply_mid"] = dm.reply_mid
            entries.append(item)

        entries.sort(key=lambda item: (item["ts"], item["seq"]))
        return entries

    @staticmethod
    def format_entry(entry: Dict[str, Any], *, include_uid: bool = True) -> str:
        t = entry["time"]
        kind = entry["kind"]
        if kind == "speech":
            return f"- [{t}][主播] {entry['text']}"
        sender = entry.get("sender", "")
        uid = entry.get("sender_uid")
        who = f"{sender}(uid:{uid})" if (include_uid and uid) else sender
        if kind == "super_chat":
            return f"- [{t}][SC] {who}: {entry['text']}"
        return f"- [{t}][弹幕] {who}: {entry['text']}"

    def query_timeline(
        self,
        *,
        window_sec: float = 300.0,
        since_ts: Optional[float] = None,
        since_seq: Optional[int] = None,
        max_danmaku: int = 50,
        max_chars: int = 6000,
        output_format: str = "text",  # text | json | both
        streamer: str = "",
        now: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Return merged speech + danmaku timeline with incremental cursor & budget trimming."""
        if output_format not in {"text", "json", "both"}:
            raise ValueError(f"invalid format: {output_format} (expected text|json|both)")
        if max_chars <= 0:
            raise ValueError("max_chars must be >= 1")
        if max_danmaku < 0:
            raise ValueError("max_danmaku must be >= 0")
        if window_sec < 0:
            raise ValueError("window_sec must be >= 0")
        if since_seq is not None and int(since_seq) < 0:
            raise ValueError("since_seq must be >= 0")

        max_chars = min(int(max_chars), 50000)
        max_danmaku = min(int(max_danmaku), 500)

        all_entries = self._collect_entries(
            window_sec=window_sec,
            since_ts=since_ts,
            since_seq=since_seq,
            now=now,
            streamer=streamer,
        )
        total_matched = len(all_entries)

        kept_rev: List[Dict[str, Any]] = []
        chars = 0
        dm_count = 0
        for entry in reversed(all_entries):
            is_dm = entry["kind"] in ("danmaku", "super_chat")
            if is_dm and dm_count >= max_danmaku:
                continue
            rendered_line = self.format_entry(entry)
            line_cost = len(rendered_line) + 1
            if kept_rev and chars + line_cost > max_chars:
                break
            kept_rev.append(entry)
            chars += line_cost
            if is_dm:
                dm_count += 1

        picked = list(reversed(kept_rev))
        omitted = max(0, total_matched - len(picked))
        latest_ts = max(
            (e["ts"] for e in picked),
            default=float(since_ts or max(self.last_transcript_ts, self.last_danmaku_ts, 0.0)),
        )
        latest_seq = max(
            (e["seq"] for e in picked),
            default=int(since_seq if (since_seq is not None and int(since_seq) > 0) else self._next_seq),
        )

        out: Dict[str, Any] = {
            "format": output_format,
            "omitted": omitted,
            "latest_ts": latest_ts,
            "latest_seq": latest_seq,
            "counts": {
                "returned": len(picked),
                "matched": total_matched,
                "session_transcript": self.transcript_count,
                "session_danmaku": self.regular_danmaku_count,
                "session_super_chat": self.super_chat_count,
            },
        }
        if output_format in {"text", "both"}:
            lines: List[str] = []
            if omitted:
                lines.append(f"...（已省略较早的 {omitted} 条记录）")
            lines.extend(self.format_entry(e) for e in picked)
            out["timeline_text"] = "\n".join(lines)
        if output_format in {"json", "both"}:
            out["items"] = picked
        return out

    def search(
        self,
        query: str = "",
        *,
        kind: str = "all",  # all | speech | danmaku | super_chat
        limit: int = 20,
        order: str = "desc",  # desc (newest first) | asc (oldest first)
        streamer: str = "",
    ) -> List[Dict[str, Any]]:
        """Case-insensitive substring search (empty query lists all matching entries of `kind`)."""
        if kind not in {"all", "speech", "danmaku", "super_chat"}:
            raise ValueError(f"invalid kind: {kind} (expected all|speech|danmaku|super_chat)")
        if order not in {"desc", "asc"}:
            raise ValueError(f"invalid order: {order} (expected desc|asc)")
        if limit < 1:
            raise ValueError("limit must be >= 1")
        limit = min(int(limit), 100)
        needle = (query or "").strip().lower()
        all_entries = self._collect_entries(window_sec=0.0, streamer=streamer)
        hits: List[Dict[str, Any]] = []
        for entry in all_entries:
            if kind == "speech" and entry["kind"] != "speech":
                continue
            if kind == "danmaku" and entry["kind"] != "danmaku":
                continue
            if kind == "super_chat" and entry["kind"] != "super_chat":
                continue
            if needle:
                haystack = f"{entry.get('sender', '')} {entry['text']}".lower()
                if needle not in haystack:
                    continue
            hits.append(entry)
        if order == "desc":
            return list(reversed(hits))[:limit]
        return hits[:limit]

    # ---------------------------------------------------------- Persistence

    def export_session(
        self,
        room_id: int,
        title: str = "",
        live_time: Optional[str] = None,
        *,
        uname: str = "",
        alias: str = "",
        area_name: str = "",
        final: bool = True,
    ) -> dict:
        now = time.time()
        observed_sec = round(max(0.0, now - self.started_at), 1)
        return {
            "room_id": room_id,
            "session_state": "archived" if final else "observing",
            "final": bool(final),
            "streamer": uname,
            "uname": uname,
            "alias": alias,
            "title": title,
            "area_name": area_name,
            "live_time": normalize_live_time(live_time),
            "started_at": self.started_at,
            "updated_at": now,
            "ended_at": now if final else None,
            "observed_sec": observed_sec,
            "duration_sec": observed_sec,
            "transcript": [
                {"ts": l.ts, "text": l.text, "duration": l.duration, "skipped": l.skipped}
                for l in self.transcript
            ],
            "danmaku": [
                {
                    "ts": l.ts,
                    "uname": l.uname,
                    "text": l.text,
                    "uid": l.uid,
                    "kind": l.kind,
                    **({"reply_mid": l.reply_mid} if l.reply_mid else {}),
                }
                for l in self.danmaku
            ],
            "super_chats": [
                {"ts": l.ts, "uname": l.uname, "text": l.text, "uid": l.uid, "kind": "super_chat"}
                for l in self.super_chats
            ],
            "counts": {
                "transcript": self.transcript_count,
                "danmaku": self.regular_danmaku_count,
                "super_chat": self.super_chat_count,
            },
        }

    def restore(self, dump: dict) -> bool:
        if not isinstance(dump, dict):
            return False
        transcript = dump.get("transcript") or []
        danmaku = dump.get("danmaku") or []
        super_chats = dump.get("super_chats") or []
        restored = 0
        for item in transcript:
            try:
                self.transcript.append(
                    TranscriptLine(
                        ts=float(item["ts"]),
                        text=str(item["text"]),
                        duration=float(item.get("duration") or 0.0),
                        skipped=bool(item.get("skipped")),
                        seq=self._alloc_seq(),
                    )
                )
                restored += 1
            except (KeyError, TypeError, ValueError):
                continue
        for item in danmaku:
            try:
                kind = str(item.get("kind") or "danmaku")
                line = DanmakuLine(
                    ts=float(item["ts"]),
                    uname=str(item.get("uname") or item.get("sender") or ""),
                    text=str(item["text"]),
                    uid=int(item.get("uid") or item.get("sender_uid") or 0),
                    kind=kind,
                    reply_mid=int(item.get("reply_mid") or 0),
                    seq=self._alloc_seq(),
                )
                if kind == "super_chat":
                    self.super_chats.append(line)
                else:
                    self.danmaku.append(line)
                restored += 1
            except (KeyError, TypeError, ValueError):
                continue
        for item in super_chats:
            try:
                self.super_chats.append(
                    DanmakuLine(
                        ts=float(item["ts"]),
                        uname=str(item.get("uname") or item.get("sender") or ""),
                        text=str(item["text"]),
                        uid=int(item.get("uid") or item.get("sender_uid") or 0),
                        kind="super_chat",
                        seq=self._alloc_seq(),
                    )
                )
                restored += 1
            except (KeyError, TypeError, ValueError):
                continue
        if not restored:
            return False
        try:
            self.started_at = float(dump.get("started_at") or self.started_at)
        except (TypeError, ValueError):
            pass
        self.last_transcript_ts = max(
            (l.ts for l in self.transcript if not l.skipped and l.text), default=0.0
        )
        self.last_danmaku_ts = max(
            (l.ts for l in (*self.danmaku, *self.super_chats)), default=0.0
        )
        return True

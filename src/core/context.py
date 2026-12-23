# -*- coding: utf-8 -*-
"""Live room context buffer: speech transcripts, danmaku/SC, timeline & search."""

from __future__ import annotations

import re
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Deque, Dict, List, Optional, Tuple

from ..config import Config
from ..util.timezone import format_timestamp


@dataclass
class TranscriptLine:
    ts: float
    text: str
    duration: float = 0.0
    skipped: bool = False


@dataclass
class DanmakuLine:
    ts: float
    uname: str
    text: str
    uid: int = 0
    kind: str = "danmaku"  # danmaku | super_chat


_ONE_LINE_WS = re.compile(r"\s+")


def _one_line(text: str) -> str:
    return _ONE_LINE_WS.sub(" ", (text or "").replace("\u3000", " ")).strip()


class RoomContext:
    """In-memory ring buffer for a single live stream session."""

    def __init__(self, cfg: Config):
        self._cfg = cfg
        self.transcript: Deque[TranscriptLine] = deque(maxlen=4000)
        self.danmaku: Deque[DanmakuLine] = deque(maxlen=1500)
        self.started_at: float = time.time()
        self.last_transcript_ts: float = 0.0
        self.last_danmaku_ts: float = 0.0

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
            TranscriptLine(ts=ts, text=text, duration=duration, skipped=skipped)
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
    ) -> None:
        ts = ts or time.time()
        self.danmaku.append(
            DanmakuLine(ts=ts, uname=uname, text=text, uid=uid, kind=kind)
        )
        self.last_danmaku_ts = max(self.last_danmaku_ts, ts)

    # ---------------------------------------------------------- Query

    @property
    def transcript_count(self) -> int:
        return sum(1 for item in self.transcript if not item.skipped and item.text)

    @property
    def danmaku_count(self) -> int:
        return len(self.danmaku)

    def _collect_entries(
        self,
        *,
        window_sec: float = 300.0,
        since_ts: Optional[float] = None,
        now: Optional[float] = None,
    ) -> List[Dict[str, Any]]:
        now = now if now is not None else time.time()
        cutoff = 0.0
        if since_ts is not None and since_ts > 0:
            cutoff = float(since_ts)
        elif window_sec > 0:
            cutoff = now - float(window_sec)

        strict = since_ts is not None and since_ts > 0
        entries: List[Dict[str, Any]] = []

        for line in self.transcript:
            if line.skipped or not line.text:
                continue
            if strict:
                if line.ts <= cutoff:
                    continue
            elif line.ts < cutoff:
                continue
            clean = _one_line(line.text)
            if not clean:
                continue
            entries.append(
                {
                    "ts": round(line.ts, 3),
                    "time": format_timestamp(line.ts, "%H:%M:%S"),
                    "kind": "speech",
                    "uname": "",
                    "text": clean,
                }
            )

        for dm in self.danmaku:
            if strict:
                if dm.ts <= cutoff:
                    continue
            elif dm.ts < cutoff:
                continue
            clean_text = _one_line(dm.text)
            if not clean_text:
                continue
            kind = "super_chat" if dm.kind == "super_chat" else "danmaku"
            entries.append(
                {
                    "ts": round(dm.ts, 3),
                    "time": format_timestamp(dm.ts, "%H:%M:%S"),
                    "kind": kind,
                    "uname": _one_line(dm.uname),
                    "text": clean_text,
                }
            )

        entries.sort(key=lambda item: item["ts"])
        return entries

    @staticmethod
    def format_entry(entry: Dict[str, Any]) -> str:
        t = entry["time"]
        kind = entry["kind"]
        if kind == "speech":
            return f"- [{t}][主播] {entry['text']}"
        if kind == "super_chat":
            return f"- [{t}][SC] {entry['uname']}: {entry['text']}"
        return f"- [{t}][弹幕] {entry['uname']}: {entry['text']}"

    def query_timeline(
        self,
        *,
        window_sec: float = 300.0,
        since_ts: Optional[float] = None,
        max_danmaku: int = 50,
        max_chars: int = 6000,
        now: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Return merged speech + danmaku timeline with incremental cursor & budget trimming."""
        all_entries = self._collect_entries(window_sec=window_sec, since_ts=since_ts, now=now)
        total_matched = len(all_entries)

        # Keep the newest entries within max_danmaku and max_chars budgets.
        kept_rev: List[Dict[str, Any]] = []
        chars = 0
        dm_count = 0
        for entry in reversed(all_entries):
            is_dm = entry["kind"] in ("danmaku", "super_chat")
            if is_dm and max_danmaku >= 0 and dm_count >= max_danmaku:
                continue
            rendered_line = self.format_entry(entry)
            line_cost = len(rendered_line) + 1
            if max_chars > 0 and kept_rev and chars + line_cost > max_chars:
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

        lines: List[str] = []
        if omitted:
            lines.append(f"...（已省略较早的 {omitted} 条记录）")
        lines.extend(self.format_entry(e) for e in picked)

        return {
            "items": picked,
            "timeline_text": "\n".join(lines),
            "omitted": omitted,
            "latest_ts": latest_ts,
            "counts": {
                "returned": len(picked),
                "matched": total_matched,
                "session_transcript": self.transcript_count,
                "session_danmaku": self.danmaku_count,
            },
        }

    def search(
        self,
        query: str,
        *,
        kind: str = "all",  # all | speech | danmaku
        limit: int = 20,
    ) -> List[Dict[str, Any]]:
        """Case-insensitive substring search across the entire buffered session."""
        needle = (query or "").strip().lower()
        if not needle:
            return []
        limit = max(1, min(int(limit), 200))
        all_entries = self._collect_entries(window_sec=0.0)
        hits: List[Dict[str, Any]] = []
        for entry in all_entries:
            if kind == "speech" and entry["kind"] != "speech":
                continue
            if kind == "danmaku" and entry["kind"] == "speech":
                continue
            haystack = f"{entry['uname']} {entry['text']}".lower()
            if needle in haystack:
                hits.append(entry)
        return hits[-limit:]

    # ---------------------------------------------------------- Persistence

    def export_session(self, room_id: int, title: str = "", live_time: str = "") -> dict:
        now = time.time()
        return {
            "room_id": room_id,
            "title": title,
            "live_time": live_time,
            "started_at": self.started_at,
            "ended_at": now,
            "duration_sec": round(now - self.started_at, 1),
            "transcript": [
                {"ts": l.ts, "text": l.text, "duration": l.duration, "skipped": l.skipped}
                for l in self.transcript
            ],
            "danmaku": [
                {"ts": l.ts, "uname": l.uname, "text": l.text, "uid": l.uid, "kind": l.kind}
                for l in self.danmaku
            ],
            "counts": {
                "transcript": self.transcript_count,
                "danmaku": self.danmaku_count,
            },
        }

    def restore(self, dump: dict) -> bool:
        if not isinstance(dump, dict):
            return False
        transcript = dump.get("transcript") or []
        danmaku = dump.get("danmaku") or []
        restored = 0
        for item in transcript:
            try:
                self.transcript.append(
                    TranscriptLine(
                        ts=float(item["ts"]),
                        text=str(item["text"]),
                        duration=float(item.get("duration") or 0.0),
                        skipped=bool(item.get("skipped")),
                    )
                )
                restored += 1
            except (KeyError, TypeError, ValueError):
                continue
        for item in danmaku:
            try:
                self.danmaku.append(
                    DanmakuLine(
                        ts=float(item["ts"]),
                        uname=str(item.get("uname") or ""),
                        text=str(item["text"]),
                        uid=int(item.get("uid") or 0),
                        kind=str(item.get("kind") or "danmaku"),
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
        self.last_danmaku_ts = max((l.ts for l in self.danmaku), default=0.0)
        return True

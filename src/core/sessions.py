# -*- coding: utf-8 -*-
"""Read-only query store for archived live stream sessions (`data/sessions/*.json`)."""

from __future__ import annotations

import json
import re
import time
from pathlib import Path
from typing import AbstractSet, Any, Dict, List, Optional, Tuple

from ..bili.api import normalize_live_time
from ..config import Config
from ..util.timezone import format_timestamp
from .context import _one_line

_SAFE_SESSION_ID_RE = re.compile(r"^[0-9]+-[0-9]{8}-[0-9]{6}$|^[A-Za-z0-9][A-Za-z0-9._-]{0,80}$")


def _extract_entries(
    dump: Dict[str, Any],
    *,
    include_speech: bool = True,
    include_danmaku: bool = True,
    include_super_chats: bool = True,
) -> List[Dict[str, Any]]:
    """Extract normalized chronological entries from a session dump (supports legacy & new schema)."""
    entries: List[Dict[str, Any]] = []
    speech_sender = _one_line(str(dump.get("uname") or dump.get("streamer") or "")) or "主播"

    if include_speech:
        for item in dump.get("transcript") or []:
            if not isinstance(item, dict) or item.get("skipped"):
                continue
            text = _one_line(str(item.get("text") or ""))
            if not text:
                continue
            try:
                ts = float(item["ts"])
            except (KeyError, TypeError, ValueError):
                continue
            entries.append(
                {
                    "ts": round(ts, 3),
                    "time": format_timestamp(ts, "%H:%M:%S"),
                    "kind": "speech",
                    "sender": speech_sender,
                    "text": text,
                }
            )

    seen_sc: set[Tuple[float, str, str]] = set()
    if include_super_chats:
        for item in dump.get("super_chats") or []:
            if not isinstance(item, dict):
                continue
            text = _one_line(str(item.get("text") or ""))
            if not text:
                continue
            try:
                ts = float(item["ts"])
            except (KeyError, TypeError, ValueError):
                continue
            sender = _one_line(str(item.get("sender") or item.get("uname") or ""))
            key = (round(ts, 3), sender, text)
            if key in seen_sc:
                continue
            seen_sc.add(key)
            entry: Dict[str, Any] = {
                "ts": round(ts, 3),
                "time": format_timestamp(ts, "%H:%M:%S"),
                "kind": "super_chat",
                "sender": sender,
                "text": text,
            }
            uid = int(item.get("sender_uid") or item.get("uid") or 0)
            if uid:
                entry["sender_uid"] = uid
            entries.append(entry)

    for item in dump.get("danmaku") or []:
        if not isinstance(item, dict):
            continue
        raw_kind = str(item.get("kind") or "danmaku")
        is_sc = raw_kind == "super_chat"
        if is_sc and not include_super_chats:
            continue
        if not is_sc and not include_danmaku:
            continue
        text = _one_line(str(item.get("text") or ""))
        if not text:
            continue
        try:
            ts = float(item["ts"])
        except (KeyError, TypeError, ValueError):
            continue
        sender = _one_line(str(item.get("sender") or item.get("uname") or ""))
        if is_sc:
            key = (round(ts, 3), sender, text)
            if key in seen_sc:
                continue
            seen_sc.add(key)
        entry = {
            "ts": round(ts, 3),
            "time": format_timestamp(ts, "%H:%M:%S"),
            "kind": "super_chat" if is_sc else "danmaku",
            "sender": sender,
            "text": text,
        }
        uid = int(item.get("sender_uid") or item.get("uid") or 0)
        if uid:
            entry["sender_uid"] = uid
        reply_mid = int(item.get("reply_mid") or 0)
        if reply_mid:
            entry["reply_mid"] = reply_mid
        entries.append(entry)

    entries.sort(key=lambda e: e["ts"])
    return entries


def _session_base_ts(dump: Dict[str, Any], entries: Optional[List[Dict[str, Any]]] = None) -> float:
    try:
        started = float(dump.get("started_at") or 0.0)
        if started > 0:
            return started
    except (TypeError, ValueError):
        pass
    if entries:
        return float(entries[0]["ts"])
    return 0.0


def _session_summary(
    session_id: str,
    dump: Dict[str, Any],
    *,
    active_session_ids: Optional[AbstractSet[str]] = None,
) -> Dict[str, Any]:
    try:
        started_at = float(dump.get("started_at") or 0.0)
    except (TypeError, ValueError):
        started_at = 0.0

    is_live = bool(active_session_ids and session_id in active_session_ids)
    raw_ended = dump.get("ended_at")
    raw_updated = dump.get("updated_at")

    try:
        updated_at = float(raw_updated or raw_ended or started_at)
    except (TypeError, ValueError):
        updated_at = started_at

    ended_at: Optional[float]
    if is_live:
        ended_at = None
    else:
        try:
            ended_at = float(raw_ended) if raw_ended is not None else updated_at
        except (TypeError, ValueError):
            ended_at = updated_at

    end_ref = updated_at if is_live else (ended_at or updated_at)
    try:
        observed_sec = float(
            dump.get("observed_sec")
            or dump.get("duration_sec")
            or max(0.0, end_ref - started_at)
        )
    except (TypeError, ValueError):
        observed_sec = max(0.0, end_ref - started_at)

    counts = dump.get("counts") or {}
    t_count = int(
        counts.get("transcript")
        if "transcript" in counts
        else sum(1 for x in (dump.get("transcript") or []) if not x.get("skipped") and x.get("text"))
    )
    sc_list = dump.get("super_chats") or []
    dm_list = dump.get("danmaku") or []
    sc_in_dm = sum(1 for x in dm_list if isinstance(x, dict) and x.get("kind") == "super_chat")
    sc_count = int(counts.get("super_chat") if "super_chat" in counts else (len(sc_list) + sc_in_dm))
    dm_count = int(counts.get("danmaku") if "danmaku" in counts else max(0, len(dm_list) - sc_in_dm))

    return {
        "session_id": session_id,
        "session_state": "observing" if is_live else "archived",
        "room_id": int(dump.get("room_id") or 0),
        "streamer": str(dump.get("streamer") or dump.get("uname") or ""),
        "alias": str(dump.get("alias") or ""),
        "title": str(dump.get("title") or ""),
        "area_name": str(dump.get("area_name") or ""),
        "live_time": normalize_live_time(dump.get("live_time")),
        "observed_started_at": round(started_at, 1),
        "observed_start_time": format_timestamp(started_at, "%Y-%m-%d %H:%M:%S") if started_at > 0 else "",
        "observed_updated_at": round(updated_at, 1),
        "observed_updated_time": format_timestamp(updated_at, "%Y-%m-%d %H:%M:%S") if updated_at > 0 else "",
        "ended_at": round(ended_at, 1) if ended_at else None,
        "ended_time": format_timestamp(ended_at, "%Y-%m-%d %H:%M:%S") if ended_at else None,
        "observed_sec": round(observed_sec, 1),
        "observed_min": round(observed_sec / 60.0, 1),
        "counts": {
            "transcript": t_count,
            "danmaku": dm_count,
            "super_chat": sc_count,
        },
    }


class SessionStore:
    """Reads and searches archived live sessions stored under `data/sessions/`."""

    def __init__(self, cfg: Config):
        self._cfg = cfg

    @property
    def directory(self) -> Path:
        return self._cfg.data_path / "sessions"

    def _resolve_path(self, session_id: str) -> Path:
        sid = (session_id or "").strip()
        if sid.endswith(".json"):
            sid = sid[:-5]
        if not sid or not _SAFE_SESSION_ID_RE.match(sid) or ".." in sid:
            raise ValueError(f"invalid session_id: {session_id}")
        base = self.directory.resolve()
        candidate = (base / f"{sid}.json").resolve()
        if candidate.parent != base:
            raise ValueError(f"invalid session_id: {session_id}")
        if not candidate.is_file():
            raise FileNotFoundError(f"session archive not found: {sid}")
        return candidate

    def _load_file(self, path: Path) -> Optional[Dict[str, Any]]:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
        return data if isinstance(data, dict) else None

    def _iter_session_files(self, room_id: Optional[int] = None) -> List[Path]:
        if not self.directory.is_dir():
            return []
        pattern = f"{int(room_id)}-*.json" if room_id is not None and int(room_id) > 0 else "*.json"
        try:
            files = list(self.directory.glob(pattern))
        except OSError:
            return []
        files.sort(key=lambda p: p.stat().st_mtime, reverse=True)
        return files

    # ---------------------------------------------------------------- Public Queries

    def list_sessions(
        self,
        *,
        room_id: Optional[int] = None,
        query: str = "",
        days: int = 7,
        limit: int = 20,
        now: Optional[float] = None,
        active_session_ids: Optional[AbstractSet[str]] = None,
    ) -> List[Dict[str, Any]]:
        if days < 0:
            raise ValueError("days must be >= 0")
        if limit < 1:
            raise ValueError("limit must be >= 1")
        days = min(int(days), 3650)
        now = now if now is not None else time.time()
        cutoff = (now - days * 86400.0) if days > 0 else 0.0
        needle = (query or "").strip().lower()
        limit = min(int(limit), 100)

        results: List[Dict[str, Any]] = []
        for file in self._iter_session_files(room_id=room_id):
            dump = self._load_file(file)
            if dump is None:
                continue
            summary = _session_summary(file.stem, dump, active_session_ids=active_session_ids)
            if room_id is not None and int(room_id) > 0 and summary["room_id"] != int(room_id):
                continue
            ref_ts = max(summary["observed_updated_at"], summary["observed_started_at"])
            if cutoff > 0 and ref_ts > 0 and ref_ts < cutoff:
                continue
            if needle:
                haystack = " ".join(
                    [
                        summary["session_id"],
                        str(summary["room_id"]),
                        summary["streamer"],
                        summary["alias"],
                        summary["title"],
                        summary["area_name"],
                        summary["live_time"] or "",
                    ]
                ).lower()
                if needle not in haystack:
                    continue
            results.append(summary)

        results.sort(key=lambda item: item["observed_started_at"], reverse=True)
        return results[:limit]

    def get_session_timeline(
        self,
        session_id: str,
        *,
        start_min: float = 0.0,
        duration_min: float = 30.0,
        after_ts: float = 0.0,
        cursor: str = "",
        include_danmaku: bool = False,
        include_super_chats: bool = True,
        max_chars: int = 8000,
        max_danmaku: int = 80,
        output_format: str = "text",  # text | json | both
        active_session_ids: Optional[AbstractSet[str]] = None,
    ) -> Dict[str, Any]:
        if output_format not in {"text", "json", "both"}:
            raise ValueError(f"invalid format: {output_format} (expected text|json|both)")
        if start_min < 0:
            raise ValueError("start_min must be >= 0")
        if duration_min < 0:
            raise ValueError("duration_min must be >= 0")
        if after_ts < 0:
            raise ValueError("after_ts must be >= 0")
        if max_chars < 1:
            raise ValueError("max_chars must be >= 1")
        if max_danmaku < 0:
            raise ValueError("max_danmaku must be >= 0")

        cursor_key: Optional[tuple[float, int]] = None
        clean_cursor = (cursor or "").strip()
        if clean_cursor:
            parts = clean_cursor.split(":")
            if len(parts) != 2:
                raise ValueError("invalid cursor format (expected '<ts>:<seq>')")
            try:
                c_ts = float(parts[0])
                c_seq = int(parts[1])
            except ValueError as exc:
                raise ValueError("invalid cursor format (expected '<ts>:<seq>')") from exc
            if c_ts < 0 or c_seq < 0:
                raise ValueError("cursor values must be non-negative")
            cursor_key = (c_ts, c_seq)

        start_min = min(float(start_min), 1440.0)
        duration_min = min(float(duration_min), 1440.0)
        max_chars = min(int(max_chars), 50000)
        max_danmaku = min(int(max_danmaku), 500)

        path = self._resolve_path(session_id)
        dump = self._load_file(path)
        if dump is None:
            raise ValueError(f"failed to parse session archive: {session_id}")

        summary = _session_summary(path.stem, dump, active_session_ids=active_session_ids)
        entries = _extract_entries(
            dump,
            include_speech=True,
            include_danmaku=include_danmaku,
            include_super_chats=include_super_chats,
        )
        base_ts = _session_base_ts(dump, entries)

        win_start = base_ts + start_min * 60.0 if base_ts > 0 else 0.0
        win_end = (win_start + duration_min * 60.0) if (base_ts > 0 and duration_min > 0) else 0.0

        in_window: List[tuple[int, Dict[str, Any]]] = []
        has_later_entries = False
        for seq, entry in enumerate(entries):
            ts = entry["ts"]
            if cursor_key is not None:
                if (ts, seq) <= cursor_key:
                    continue
            elif after_ts > 0 and ts <= after_ts:
                continue
            if win_start > 0 and ts < win_start:
                continue
            if win_end > 0 and ts >= win_end:
                has_later_entries = True
                continue
            in_window.append((seq, entry))

        picked: List[Dict[str, Any]] = []
        lines: List[str] = []
        chars = 0
        dm_count = 0
        omitted_danmaku = 0
        truncated = False
        first_dropped_ts: Optional[float] = None
        last_picked_seq: Optional[int] = None

        for seq, entry in in_window:
            is_dm = entry["kind"] == "danmaku"
            if is_dm and dm_count >= max_danmaku:
                omitted_danmaku += 1
                continue
            offset_min = max(0.0, (entry["ts"] - base_ts) / 60.0) if base_ts > 0 else 0.0
            tag_offset = f"+{int(offset_min)}m"
            if entry["kind"] == "speech":
                line = f"- [{entry['time']} {tag_offset}][主播] {entry['text']}"
            elif entry["kind"] == "super_chat":
                line = f"- [{entry['time']} {tag_offset}][SC] {entry['sender']}: {entry['text']}"
            else:
                line = f"- [{entry['time']} {tag_offset}][弹幕] {entry['sender']}: {entry['text']}"

            cost = len(line) + 1
            if picked and chars + cost > max_chars:
                truncated = True
                first_dropped_ts = entry["ts"]
                break

            picked.append({**entry, "offset_min": round(offset_min, 2)})
            lines.append(line)
            chars += cost
            last_picked_seq = seq
            if is_dm:
                dm_count += 1

        next_start_min: Optional[float] = None
        next_after_ts: Optional[float] = None
        next_cursor: Optional[str] = None
        if truncated and picked:
            next_after_ts = picked[-1]["ts"]
            if last_picked_seq is not None:
                next_cursor = f"{picked[-1]['ts']}:{last_picked_seq}"
            if first_dropped_ts is not None and base_ts > 0:
                next_start_min = round(max(start_min, (first_dropped_ts - base_ts) / 60.0), 2)
        elif has_later_entries and duration_min > 0:
            next_start_min = round(start_min + duration_min, 2)

        if omitted_danmaku > 0:
            lines.append(
                f"...（本时间片另有 {omitted_danmaku} 条普通弹幕因 max_danmaku={max_danmaku} 上限未展示，可调大 max_danmaku 或缩小 duration_min 查看）"
            )
        if truncated:
            lines.append("...（本时间片因字数预算截断，请优先传入 next_cursor 或 next_after_ts / next_start_min 继续向后读取）")

        out: Dict[str, Any] = {
            "session": summary,
            "format": output_format,
            "window": {
                "start_min": start_min,
                "duration_min": duration_min,
                "after_ts": after_ts or None,
                "cursor": clean_cursor or None,
                "include_danmaku": include_danmaku,
                "include_super_chats": include_super_chats,
            },
            "truncated": truncated,
            "has_more": bool(truncated or has_later_entries),
            "next_start_min": next_start_min,
            "next_after_ts": next_after_ts,
            "next_cursor": next_cursor,
            "counts": {
                "returned": len(picked),
                "matched_in_window": len(in_window),
                "omitted_danmaku": omitted_danmaku,
                "total_filtered_entries": len(entries),
            },
        }
        if output_format in {"text", "both"}:
            out["timeline_text"] = "\n".join(lines)
        if output_format in {"json", "both"}:
            out["items"] = picked
        return out

    def search_sessions(
        self,
        query: str = "",
        *,
        room_id: Optional[int] = None,
        session_id: Optional[str] = None,
        kind: str = "all",  # all | speech | danmaku | super_chat
        days: int = 7,
        limit: int = 30,
        order: str = "desc",  # desc (newest first) | asc (oldest first)
        now: Optional[float] = None,
        active_session_ids: Optional[AbstractSet[str]] = None,
    ) -> Dict[str, Any]:
        """Case-insensitive substring search across archived sessions (empty query lists all matching `kind`)."""
        if kind not in {"all", "speech", "danmaku", "super_chat"}:
            raise ValueError(f"invalid kind: {kind} (expected all|speech|danmaku|super_chat)")
        if order not in {"desc", "asc"}:
            raise ValueError(f"invalid order: {order} (expected desc|asc)")
        if days < 0:
            raise ValueError("days must be >= 0")
        if limit < 1:
            raise ValueError("limit must be >= 1")

        needle = (query or "").strip().lower()
        days = min(int(days), 3650)
        now = now if now is not None else time.time()
        cutoff = (now - days * 86400.0) if days > 0 else 0.0
        limit = min(int(limit), 100)

        if session_id:
            files = [self._resolve_path(session_id)]
        else:
            files = self._iter_session_files(room_id=room_id)

        include_speech = kind in {"all", "speech"}
        include_danmaku = kind in {"all", "danmaku"}
        include_sc = kind in {"all", "super_chat"}

        loaded_sessions: List[Tuple[Dict[str, Any], Dict[str, Any]]] = []
        for file in files:
            dump = self._load_file(file)
            if dump is None:
                continue
            summary = _session_summary(file.stem, dump, active_session_ids=active_session_ids)
            if not session_id:
                if room_id is not None and int(room_id) > 0 and summary["room_id"] != int(room_id):
                    continue
                ref_ts = max(summary["observed_updated_at"], summary["observed_started_at"])
                if cutoff > 0 and ref_ts > 0 and ref_ts < cutoff:
                    continue
            loaded_sessions.append((summary, dump))

        loaded_sessions.sort(
            key=lambda pair: pair[0]["observed_started_at"],
            reverse=(order == "desc"),
        )

        hits: List[Dict[str, Any]] = []
        searched_sessions = 0
        for summary, dump in loaded_sessions:
            searched_sessions += 1
            entries = _extract_entries(
                dump,
                include_speech=include_speech,
                include_danmaku=include_danmaku,
                include_super_chats=include_sc,
            )
            base_ts = _session_base_ts(dump, entries)
            iter_entries = reversed(entries) if order == "desc" else entries

            for entry in iter_entries:
                if needle:
                    haystack = f"{entry.get('sender', '')} {entry['text']}".lower()
                    if needle not in haystack:
                        continue
                offset_min = round(max(0.0, (entry["ts"] - base_ts) / 60.0), 2) if base_ts > 0 else 0.0
                hit: Dict[str, Any] = {
                    "session_id": summary["session_id"],
                    "offset_min": offset_min,
                    "session_state": summary["session_state"],
                    "room_id": summary["room_id"],
                    "streamer": summary["streamer"],
                    "alias": summary["alias"],
                    "title": summary["title"],
                    "observed_start_time": summary["observed_start_time"],
                    "ts": entry["ts"],
                    "time": entry["time"],
                    "kind": entry["kind"],
                    "sender": entry.get("sender", ""),
                    "text": entry["text"],
                }
                if entry.get("sender_uid"):
                    hit["sender_uid"] = entry["sender_uid"]
                if entry.get("reply_mid"):
                    hit["reply_mid"] = entry["reply_mid"]
                hits.append(hit)
                if len(hits) >= limit:
                    break
            if len(hits) >= limit:
                break

        return {
            "query": query,
            "kind": kind,
            "order": order,
            "searched_sessions": searched_sessions,
            "count": len(hits),
            "hits": hits,
        }

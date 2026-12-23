# -*- coding: utf-8 -*-
"""Retention pruning for transcript jsonl and session archive files."""

from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path
from typing import Dict, Optional

from .config import Config
from .util.log import get_logger

log = get_logger("retention")

ACTIVE_WRITE_GUARD_SEC = 60.0
PRUNE_INTERVAL_SEC = 6 * 3600
JSONL_KINDS = ("transcript",)
_SESSION_NAME_RE = re.compile(r"-(\d{8})-(\d{6})\.json$")


def cutoff_ts(days: int, now: Optional[float] = None) -> float:
    return (now or time.time()) - max(0, int(days)) * 86400.0


def _record_ts(record: object) -> float:
    if not isinstance(record, dict):
        return 0.0
    try:
        return float(record.get("ts") or 0)
    except (TypeError, ValueError):
        return 0.0


def trim_jsonl(path: Path, cutoff: float, guard: float = ACTIVE_WRITE_GUARD_SEC) -> int:
    try:
        if guard > 0 and time.time() - path.stat().st_mtime < guard:
            return -1
        text = path.read_text(encoding="utf-8")
    except OSError:
        return 0

    kept = []
    removed = 0
    for line in text.splitlines():
        if not line.strip():
            continue
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            kept.append(line)
            continue
        ts = _record_ts(record)
        if ts and ts < cutoff:
            removed += 1
        else:
            kept.append(line)

    if not removed:
        return 0

    tmp = path.with_suffix(path.suffix + ".trim")
    try:
        tmp.write_text("\n".join(kept) + ("\n" if kept else ""), encoding="utf-8")
        os.replace(tmp, path)
    except OSError as exc:
        log.warning("清理 %s 失败: %s", path, exc)
        tmp.unlink(missing_ok=True)
        return 0

    if not kept:
        path.unlink(missing_ok=True)
    return removed


def session_file_start(name: str) -> Optional[float]:
    match = _SESSION_NAME_RE.search(name)
    if not match:
        return None
    try:
        return time.mktime(time.strptime(match.group(1) + match.group(2), "%Y%m%d%H%M%S"))
    except (ValueError, OverflowError):
        return None


def prune_sessions(cfg: Config, cutoff: float) -> int:
    removed = 0
    directory = cfg.data_path / "sessions"
    try:
        files = list(directory.glob("*.json"))
    except OSError:
        return 0
    for file in files:
        started = session_file_start(file.name)
        if started is None:
            try:
                data = json.loads(file.read_text(encoding="utf-8"))
                started = float((data or {}).get("started_at") or 0) or None
            except (OSError, ValueError, TypeError):
                started = None
        if started is None or started >= cutoff:
            continue
        try:
            file.unlink()
            removed += 1
        except OSError:
            pass
    return removed


def prune(cfg: Config, now: Optional[float] = None, force: bool = False) -> Dict[str, int]:
    days = int(getattr(cfg.app, "retention_days", 0) or 0)
    if days <= 0:
        return {}
    cutoff = cutoff_ts(days, now)
    guard = 0.0 if force else ACTIVE_WRITE_GUARD_SEC

    stats: Dict[str, int] = {kind: 0 for kind in JSONL_KINDS}
    for kind in JSONL_KINDS:
        directory = cfg.data_path / kind
        try:
            files = list(directory.glob("*.jsonl"))
        except OSError:
            continue
        for file in files:
            count = trim_jsonl(file, cutoff, guard)
            if count > 0:
                stats[kind] += count
    stats["sessions"] = prune_sessions(cfg, cutoff)

    total = sum(stats.values())
    if total:
        log.info(
            "已清理 %d 天前记录：转写 %d 条、场次存档 %d 个",
            days, stats["transcript"], stats["sessions"],
        )
    return stats

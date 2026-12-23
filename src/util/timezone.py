"""Fixed UTC+8 display helpers; independent of the host's configured timezone."""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Optional

UTC8 = timezone(timedelta(hours=8), name="UTC+08:00")
_OFFSET_SECONDS = 8 * 60 * 60


def format_timestamp(timestamp: float, fmt: str) -> str:
    """Format a Unix timestamp as UTC+8 wall time."""
    return datetime.fromtimestamp(timestamp, UTC8).strftime(fmt)


def format_now(fmt: str) -> str:
    """Format the current wall time as UTC+8."""
    return datetime.now(UTC8).strftime(fmt)


def localtime(timestamp: Optional[float] = None) -> time.struct_time:
    """Return a struct_time in fixed UTC+8 for quiet-hour/date calculations."""
    if timestamp is None:
        timestamp = time.time()
    return datetime.fromtimestamp(timestamp, UTC8).timetuple()


def logging_converter(timestamp: float) -> time.struct_time:
    """logging.Formatter converter hook for fixed UTC+8 timestamps."""
    return time.gmtime(timestamp + _OFFSET_SECONDS)

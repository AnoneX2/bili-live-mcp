# -*- coding: utf-8 -*-
"""MCP-safe logging: console output ALWAYS goes to stderr, never stdout."""

from __future__ import annotations

import logging
import sys
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Optional

from .timezone import logging_converter

_CONFIGURED = False


class _UTC8Formatter(logging.Formatter):
    converter = staticmethod(logging_converter)


def setup_logging(
    level: str = "INFO",
    log_dir: Optional[Path] = None,
    filename: str = "bili-live-mcp.log",
) -> None:
    """Configure root logger writing strictly to stderr + optional rotating file.

    Never writes to sys.stdout and never wraps sys.stdout/sys.stderr so that
    stdio MCP JSON-RPC framing stays completely clean.
    """
    global _CONFIGURED
    root = logging.getLogger()
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    if _CONFIGURED:
        root.setLevel(numeric_level)
        return

    root.setLevel(numeric_level)
    fmt = "%(asctime)s %(levelname)-7s %(name)-18s %(message)s"
    datefmt = "%H:%M:%S"

    console = logging.StreamHandler(stream=sys.stderr)
    console.setFormatter(_UTC8Formatter(fmt, datefmt=datefmt))
    root.addHandler(console)

    if log_dir:
        log_dir.mkdir(parents=True, exist_ok=True)
        fh = RotatingFileHandler(
            log_dir / filename, maxBytes=8 * 1024 * 1024, backupCount=5, encoding="utf-8"
        )
        fh.setFormatter(_UTC8Formatter(fmt, datefmt="%Y-%m-%d %H:%M:%S"))
        root.addHandler(fh)

    for noisy in ("aiohttp", "blivedm", "httpx", "httpcore", "uvicorn.access", "mcp"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    _CONFIGURED = True


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)

# -*- coding: utf-8 -*-
"""Tests for lean config loading, env overrides, validation, and stderr-safe logging."""

from __future__ import annotations

import logging
import sys

import pytest

from src.config import Config, build_config, load_config
from src.util import log as log_mod


def test_default_config_validates_with_empty_rooms():
    cfg = Config()
    assert cfg.app.rooms == []
    assert cfg.validate() == []
    assert cfg.mcp.transport == "streamable-http"
    assert cfg.stream.enable_periodic_frame is False
    assert cfg.stream.image_max_side == 768


def test_env_overrides(monkeypatch, tmp_path):
    cfg_file = tmp_path / "config.yaml"
    cfg_file.write_text("app:\n  max_concurrent_rooms: 2\n", encoding="utf-8")

    monkeypatch.setenv("MCP_AUTH_TOKEN", "secret-token-123")
    monkeypatch.setenv("PORT", "9988")
    monkeypatch.setenv("BILI_MCP_ROOMS", "1001, 2002")
    monkeypatch.setenv("BILI_MCP_MAX_ROOMS", "4")
    monkeypatch.setenv("XASR_THREADS", "3")
    monkeypatch.setenv("ASR_MODE", "stream")

    cfg = load_config(str(cfg_file))
    assert cfg.mcp.auth_token == "secret-token-123"
    assert cfg.mcp.port == 9988
    assert [r.room_id for r in cfg.app.rooms] == [1001, 2002]
    assert cfg.app.max_concurrent_rooms == 4
    assert cfg.asr.xasr_threads == 3
    assert cfg.asr.mode == "stream"


def test_idle_unfollow_backward_compat_aliases(monkeypatch, tmp_path):
    # Legacy YAML key `idle_unwatch_sec` maps cleanly to `idle_unfollow_sec`
    cfg_yaml = build_config({"app": {"idle_unwatch_sec": 900}})
    assert cfg_yaml.app.idle_unfollow_sec == 900.0

    # Legacy env var `BILI_MCP_IDLE_UNWATCH_SEC` works when new var is unset
    monkeypatch.delenv("BILI_MCP_IDLE_UNFOLLOW_SEC", raising=False)
    monkeypatch.setenv("BILI_MCP_IDLE_UNWATCH_SEC", "600")
    cfg_env_old = load_config(None)
    assert cfg_env_old.app.idle_unfollow_sec == 600.0

    # New env var `BILI_MCP_IDLE_UNFOLLOW_SEC` takes precedence
    monkeypatch.setenv("BILI_MCP_IDLE_UNFOLLOW_SEC", "1200")
    cfg_env_new = load_config(None)
    assert cfg_env_new.app.idle_unfollow_sec == 1200.0


def test_unknown_section_rejected():
    with pytest.raises(ValueError, match="unknown config sections"):
        build_config({"llm": {"model": "foo"}})


def test_logging_never_targets_stdout(tmp_path):
    root = logging.getLogger()
    old_handlers = list(root.handlers)
    old_configured = log_mod._CONFIGURED
    try:
        root.handlers.clear()
        log_mod._CONFIGURED = False
        orig_stdout = sys.stdout
        log_mod.setup_logging("INFO", tmp_path)
        assert sys.stdout is orig_stdout
        stream_handlers = [
            h for h in root.handlers if type(h) is logging.StreamHandler
        ]
        assert len(stream_handlers) == 1
        assert stream_handlers[0].stream is sys.stderr
    finally:
        root.handlers.clear()
        root.handlers.extend(old_handlers)
        log_mod._CONFIGURED = old_configured

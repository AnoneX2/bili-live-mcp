# -*- coding: utf-8 -*-
"""Tests for StreamResolver pure-audio fallback and CDN avoidance."""

from __future__ import annotations

import pytest

from src.bili.api import BiliAPIError, StreamCandidate
from src.config import Config
from src.live.stream import StreamResolver


class _FakeAPI:
    def __init__(self, *, audio_candidates=None, web_candidates=None, audio_error=None):
        self.audio_candidates = audio_candidates or []
        self.web_candidates = web_candidates or []
        self.audio_error = audio_error
        self.calls = []

    async def playurl(self, room_id: int, qn: int = 250, *, audio_only: bool = False):
        self.calls.append((room_id, qn, audio_only))
        if audio_only:
            if self.audio_error:
                raise self.audio_error
            return list(self.audio_candidates)
        return list(self.web_candidates)


@pytest.mark.asyncio
async def test_audio_resolver_falls_back_to_web_stream_when_enabled():
    cfg = Config()
    web = StreamCandidate("http_hls", "fmp4", "avc", "https://cdn1.example/live.m3u8", qn=80)
    api = _FakeAPI(audio_candidates=[], web_candidates=[web])
    resolver = StreamResolver(api, cfg, 1001, qn=80, audio_only=True, allow_fallback=True)

    picked = await resolver.get()
    assert picked.url == web.url
    assert api.calls == [(1001, 80, True), (1001, 80, False)]


@pytest.mark.asyncio
async def test_audio_resolver_raises_without_fallback():
    cfg = Config()
    api = _FakeAPI(audio_candidates=[], web_candidates=[])
    resolver = StreamResolver(api, cfg, 1001, qn=80, audio_only=True, allow_fallback=False)

    with pytest.raises(BiliAPIError):
        await resolver.get()


@pytest.mark.asyncio
async def test_audio_resolver_code_minus_2_fires_offline_hint_without_fallback():
    cfg = Config()
    hints = []
    web = StreamCandidate("http_hls", "fmp4", "avc", "https://cdn1.example/live.m3u8", qn=80)
    api = _FakeAPI(
        audio_error=BiliAPIError(-2, "未开播或没有可用的播放地址"),
        web_candidates=[web],
    )
    resolver = StreamResolver(
        api,
        cfg,
        1001,
        qn=80,
        audio_only=True,
        allow_fallback=True,
        on_offline_hint=lambda: hints.append(True),
    )

    with pytest.raises(BiliAPIError) as exc_info:
        await resolver.get()
    assert exc_info.value.code == -2
    assert hints == [True]
    # Must NOT wastefully call web stream when Bilibili explicitly returned offline (-2)
    assert api.calls == [(1001, 80, True)]

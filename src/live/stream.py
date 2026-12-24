# -*- coding: utf-8 -*-
"""播放地址解析与缓存。

优先级：HLS-fmp4(avc) > HLS-ts(avc) > HLS-fmp4(hevc) > HLS-ts(hevc) > FLV。
HLS 的分片更小、起播更快，适合「持续听 + 偶尔抓帧」；FLV 作为兜底。
"""

from __future__ import annotations

import time
from typing import Callable, Dict, Iterable, List, Optional
from urllib.parse import urlparse

from ..bili.api import BiliAPI, BiliAPIError, StreamCandidate
from ..config import Config
from ..util.log import get_logger
from ..util.timezone import format_timestamp

logger = get_logger("live.stream")

# (protocol, format, codec) 优先级
_PREFERENCE = [
    ("http_hls", "fmp4", "avc"),
    ("http_hls", "ts", "avc"),
    ("http_hls", "fmp4", "hevc"),
    ("http_hls", "ts", "hevc"),
    ("http_stream", "flv", "avc"),
    ("http_stream", "flv", "hevc"),
]


def host_of(url: str) -> str:
    try:
        return urlparse(url).hostname or url
    except ValueError:
        return url


def _pick_preferred(pool: List[StreamCandidate]) -> Optional[StreamCandidate]:
    """在候选列表中保持原始顺序挑选媒体格式优先级最高的地址。"""
    if not pool:
        return None
    for key in _PREFERENCE:
        candidate = next(
            (c for c in pool if (c.protocol, c.format, c.codec) == key), None
        )
        if candidate is not None:
            return candidate
    # 没有完全匹配的就按 HLS 优先
    return next((c for c in pool if c.is_hls), pool[0])


def pick_best(
    candidates: List[StreamCandidate],
    avoid: Optional[Iterable[str]] = None,
    last_bad_host: str = "",
    fallback_cursor: int = 0,
) -> Optional[StreamCandidate]:
    """优先选择未避开的 CDN；所有主机都在避让时，轮换而非总选同一节点。"""
    if not candidates:
        return None
    avoid_hosts = {h for h in (avoid or ()) if h}
    available = [c for c in candidates if host_of(c.url) not in avoid_hosts]
    if available:
        return _pick_preferred(available)

    # API 仍返回被标记 host 时不反复拿同一候选。按完整 host 列表轮换，
    # 并跳过最近失败的 host；避免过滤后再取模导致轮换周期和列表长度不匹配。
    by_host: Dict[str, List[StreamCandidate]] = {}
    for candidate in candidates:
        by_host.setdefault(host_of(candidate.url), []).append(candidate)
    hosts = list(by_host)
    start = fallback_cursor % len(hosts)
    selected_host = hosts[start]
    for offset in range(len(hosts)):
        host = hosts[(start + offset) % len(hosts)]
        if host != last_bad_host:
            selected_host = host
            break
    return _pick_preferred(by_host[selected_host])


class StreamResolver:
    def __init__(
        self, api: BiliAPI, cfg: Config, room_id: int, *, qn: Optional[int] = None,
        role: str = "stream", audio_only: bool = False, allow_fallback: bool = False,
        on_offline_hint: Optional[Callable[[], None]] = None,
    ):
        self._api = api
        self._cfg = cfg
        self._room_id = room_id
        self._role = role
        self._qn = int(qn if qn is not None else cfg.stream.qn)
        self._audio_only = bool(audio_only)
        self._allow_fallback = bool(allow_fallback)
        self._on_offline_hint = on_offline_hint
        self._using_fallback = False
        self._current: Optional[StreamCandidate] = None
        self._resolved_at: float = 0.0
        # 拉不到数据的 CDN 主机 → 避开的截止时间
        self._avoid: Dict[str, float] = {}
        self._last_bad_host = ""
        self._fallback_cursor = 0

    @property
    def current(self) -> Optional[StreamCandidate]:
        return self._current

    @property
    def status(self) -> str:
        """Compact diagnostic identifying the requested and selected stream."""
        if self._current is None:
            return f"{self._role}:未解析(request_qn={self._qn})"
        item = self._current
        marker = " ptype=1" if self._audio_only else ""
        return (
            f"{self._role}:请求{self._qn}/实际{item.qn}{marker} "
            f"{item.protocol}/{item.format}/{item.codec}@{host_of(item.url)}"
        )

    def is_stale(self, now: Optional[float] = None) -> bool:
        if self._current is None:
            return True
        now = now or time.time()
        max_age = self._cfg.stream.refresh_sec
        if self._current.expires_at:
            # 过期前 5 分钟就刷新
            remaining = self._current.expires_at - now - 300
            max_age = min(max_age, max(60, remaining))
        return (now - self._resolved_at) > max_age

    def _live_avoid(self) -> set:
        now = time.time()
        self._avoid = {h: exp for h, exp in self._avoid.items() if exp > now}
        return set(self._avoid)

    def mark_bad(self, url: str, ttl: float = 900.0) -> None:
        """某个地址一直拉不到数据：记住它的主机，换一个 CDN 重来。

        B 站播放地址会分配不同 CDN 节点，偶尔会碰到连得上但一直不回数据的节点；
        以前这种情况会一直重试同一个地址，直到手动重启 BOT。
        """
        host = host_of(url)
        if not host:
            return
        self._avoid[host] = time.time() + ttl
        self._last_bad_host = host
        logger.warning("room=%s 这个 CDN 拉不到数据，%d 分钟内避开：%s",
                       self._room_id, int(ttl // 60), host)
        self.invalidate()

    def _notify_offline_hint(self) -> None:
        if self._on_offline_hint is None:
            return
        try:
            self._on_offline_hint()
        except Exception:  # noqa: BLE001
            pass

    async def get(self, force: bool = False) -> StreamCandidate:
        if not force and not self.is_stale():
            return self._current  # type: ignore[return-value]

        if self._audio_only:
            try:
                candidates = await self._api.playurl(
                    self._room_id, qn=self._qn, audio_only=True
                )
            except BiliAPIError as exc:
                if exc.code == -2:
                    self._notify_offline_hint()
                    raise
                if not self._allow_fallback:
                    raise
                logger.warning(
                    "room=%s 纯音频地址获取失败(%s)，回退到普通直播流(ffmpeg -vn)",
                    self._room_id, exc,
                )
                candidates = []
            if not candidates and self._allow_fallback:
                logger.warning(
                    "room=%s 未拿到纯音频 ptype=1 候选，回退到普通直播流(ffmpeg -vn)",
                    self._room_id,
                )
                try:
                    candidates = await self._api.playurl(self._room_id, qn=self._qn, audio_only=False)
                except BiliAPIError as exc:
                    if exc.code == -2:
                        self._notify_offline_hint()
                    raise
                self._using_fallback = True
            else:
                self._using_fallback = False
        else:
            try:
                candidates = await self._api.playurl(self._room_id, qn=self._qn)
            except BiliAPIError as exc:
                if exc.code == -2:
                    self._notify_offline_hint()
                raise
        avoid = self._live_avoid()
        all_hosts_avoided = bool(candidates) and all(host_of(c.url) in avoid for c in candidates)
        best = pick_best(
            candidates, avoid, self._last_bad_host,
            self._fallback_cursor if all_hosts_avoided else 0,
        )
        if all_hosts_avoided:
            # Continue from the selected host on the next refresh, so if every
            # currently returned CDN fails we don't repeatedly pick the same one.
            self._fallback_cursor += 1
        if best is None:
            self._notify_offline_hint()
            raise BiliAPIError(-2, "没有可用的播放地址")
        self._current = best
        self._resolved_at = time.time()
        expires = (
            format_timestamp(best.expires_at, "%H:%M:%S")
            if best.expires_at
            else "未知"
        )
        logger.info(
            "room=%s %s播放地址: 请求qn=%s 实际qn=%s %s/%s/%s 过期=%s 主机=%s",
            self._room_id, self._role, self._qn, best.qn,
            best.protocol, best.format, best.codec, expires, host_of(best.url),
        )
        return best

    def invalidate(self) -> None:
        self._resolved_at = 0.0

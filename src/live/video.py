# -*- coding: utf-8 -*-
"""画面抓帧：周期性从直播流取一帧 JPEG，作为多模态输入。

抓帧和音频管道分离：音频进程只需 `-vn`，抓帧按需拉起、用完即退，
即使抓帧失败也不影响「听」。
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from io import BytesIO
from typing import Awaitable, Callable, Optional
from urllib.parse import urlparse

from ..config import Config
from ..util.log import get_logger

logger = get_logger("live.video")


@dataclass
class Frame:
    jpeg: bytes
    ts: float
    width: int = 0
    height: int = 0

    def is_fresh(self, ttl: float) -> bool:
        return (time.time() - self.ts) <= ttl


def _downscale(jpeg: bytes, max_side: int) -> tuple[bytes, int, int]:
    """按最长边缩放并重新编码；Pillow 不可用时原样返回。"""
    try:
        from PIL import Image
    except ImportError:
        return jpeg, 0, 0

    try:
        img = Image.open(BytesIO(jpeg))
        width, height = img.size
    except Exception:  # noqa: BLE001
        return jpeg, 0, 0

    if max(width, height) > max_side:
        ratio = max_side / float(max(width, height))
        img = img.convert("RGB").resize((max(1, int(width * ratio)), max(1, int(height * ratio))))
        width, height = img.size
        buf = BytesIO()
        img.save(buf, format="JPEG", quality=80)
        return buf.getvalue(), width, height
    return jpeg, width, height


class FrameGrabber:
    def __init__(
        self,
        cfg: Config,
        room_id: int,
        url_provider: Callable[[], Awaitable[str]],
        on_dead_url: Optional[Callable[[str], None]] = None,
    ):
        self._cfg = cfg
        self._room_id = room_id
        self._url_provider = url_provider
        self._on_dead_url = on_dead_url
        self.latest: Optional[Frame] = None
        self.failures = 0
        self.successes = 0

    async def grab(self, timeout: float = 10.0) -> Optional[Frame]:
        try:
            url = await self._url_provider()
        except Exception as exc:  # noqa: BLE001
            self.failures += 1
            logger.warning("room=%s 抓帧取流失败: %s", self._room_id, exc)
            return None

        rw_timeout_us = str(int(max(3.0, float(timeout)) * 1_000_000))
        args = [
            "ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin",
            "-rw_timeout", rw_timeout_us,
            "-user_agent", self._cfg.bili.user_agent,
            "-headers", "Referer: https://live.bilibili.com/\r\n",
            "-i", url,
            "-frames:v", "1",
            "-f", "mjpeg",
            "-q:v", "5",
            "pipe:1",
        ]
        proc = None
        stdout = b""
        stderr = b""
        try:
            proc = await asyncio.create_subprocess_exec(
                *args,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except asyncio.TimeoutError:
            host = urlparse(url).hostname or "未知主机"
            logger.warning(
                "room=%s 抓帧超时(%gs)，请求流主机=%s；标记该地址并在下次抓帧时轮换",
                self._room_id, timeout, host,
            )
            self._mark_dead_url(url)
            self.failures += 1
            return None
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.warning("room=%s 抓帧异常: %s", self._room_id, exc)
            self.failures += 1
            return None
        finally:
            await self._cleanup_proc(proc)

        if not stdout:
            self.failures += 1
            host = urlparse(url).hostname or "未知主机"
            detail = stderr.decode("utf-8", "replace")[-300:].replace("\n", " | ")
            logger.warning("room=%s 抓帧无输出，主机=%s ffmpeg=%s", self._room_id, host, detail)
            self._mark_dead_url(url)
            return None

        jpeg, width, height = await asyncio.get_running_loop().run_in_executor(
            None, _downscale, stdout, self._cfg.stream.image_max_side
        )
        frame = Frame(jpeg=jpeg, ts=time.time(), width=width, height=height)
        self.latest = frame
        self.successes += 1
        logger.debug("room=%s 抓帧成功 %sx%s %d bytes", self._room_id, width, height, len(jpeg))
        return frame

    @staticmethod
    async def _cleanup_proc(proc: Optional[asyncio.subprocess.Process]) -> None:
        if proc is None or proc.returncode is not None:
            return
        try:
            proc.terminate()
        except ProcessLookupError:
            return
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
            return
        except (asyncio.TimeoutError, asyncio.CancelledError):
            pass
        try:
            proc.kill()
        except ProcessLookupError:
            return
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        except Exception:  # noqa: BLE001
            pass

    def _mark_dead_url(self, url: str) -> None:
        if self._on_dead_url is None:
            return
        try:
            self._on_dead_url(url)
        except Exception:  # noqa: BLE001 - diagnostics must not break frame loop
            logger.exception("room=%s 标记抓帧失败地址时出错", self._room_id)

    def latest_fresh(self) -> Optional[Frame]:
        if self.latest and self.latest.is_fresh(self._cfg.stream.frame_ttl_sec):
            return self.latest
        return None

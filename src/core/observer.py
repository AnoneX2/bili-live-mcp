# -*- coding: utf-8 -*-
"""Headless single-room observer: audio ASR + danmaku WS + optional/on-demand frame grabber."""

from __future__ import annotations

import asyncio
import json
import os
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import aiohttp

from ..asr.types import ASRResult
from ..asr.xasr_engine import XASREngine
from ..bili.api import BiliAPI, BiliAPIError, RoomInfo, normalize_live_time
from ..bili.danmaku import DanmakuHub
from ..config import Config, RoomSpec
from ..core.context import RoomContext
from ..live.audio import (
    BYTES_PER_SEC,
    SAMPLE_RATE,
    AudioPuller,
    Utterance,
    VadSegmenter,
    merge_utterances,
)
from ..live.stream import StreamResolver
from ..live.video import Frame, FrameGrabber
from ..util.log import get_logger
from ..util.timezone import format_timestamp

logger = get_logger("core.observer")

OFFLINE_POLL_SEC = 60.0
STATUS_LOG_SEC = 300.0
CHECKPOINT_SEC = 180.0
LIVE_CHECK_SEC = 120.0
OFFLINE_STATUSES = (0, 2)
OFFLINE_CONFIRM_SEC = 5.0


class RoomObserver:
    """Self-healing read-only observer for one Bilibili live room."""

    def __init__(
        self,
        cfg: Config,
        spec: RoomSpec,
        *,
        api: BiliAPI,
        session: aiohttp.ClientSession,
        asr: XASREngine,
    ):
        self._cfg = cfg
        self._spec = spec
        self._api = api
        self._session = session
        self._asr = asr

        self._stop = asyncio.Event()
        self._ready = asyncio.Event()
        self._task: Optional[asyncio.Task] = None

        self.input_room_id: int = int(spec.room_id)
        self.room_id: int = int(spec.room_id)
        self.alias: str = spec.alias or ""
        self.asr_mode: str = spec.asr_mode or cfg.asr.mode
        self.periodic_frame: bool = (
            spec.enable_periodic_frame
            if spec.enable_periodic_frame is not None
            else cfg.stream.enable_periodic_frame
        )

        self.state: str = "starting"  # starting | offline | live | stopping | stopped
        self.title: str = ""
        self.uname: str = ""
        self.area_name: str = ""
        self.online: int = 0
        self._live_time: Optional[str] = None
        self.last_error: str = ""

        self._ctx: RoomContext = RoomContext(cfg)
        self._puller: Optional[AudioPuller] = None
        self._hub: Optional[DanmakuHub] = None
        self._grabber: Optional[FrameGrabber] = None
        self._frame_lock = asyncio.Lock()
        self._dump_lock = threading.Lock()
        self._utt_queue: Optional[asyncio.Queue] = None
        self._asr_task: Optional[asyncio.Task] = None
        self._last_asr_ts: float = 0.0
        self._pcm_dropped_sec: float = 0.0
        self._last_status_log: float = 0.0
        self.started_at: float = time.time()
        self.last_access_ts: float = time.time()

    @property
    def label(self) -> str:
        return self.alias or str(self.room_id)

    @property
    def is_live(self) -> bool:
        return self.state == "live"

    @property
    def current_session_id(self) -> Optional[str]:
        if not self.is_live or not self.room_id:
            return None
        stamp = format_timestamp(self._ctx.started_at, "%Y%m%d-%H%M%S")
        return f"{self.room_id}-{stamp}"

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    def touch(self) -> None:
        self.last_access_ts = time.time()

    # ---------------------------------------------------------------- Lifecycle

    def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop.clear()
        self._ready.clear()
        self.state = "starting"
        self._task = asyncio.create_task(self._run(), name=f"observer-{self.label}")

    async def wait_initial_state(self, timeout: float = 3.0) -> None:
        """Wait briefly for the initial room_init / live check to complete."""
        try:
            await asyncio.wait_for(self._ready.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            pass

    async def stop(self) -> None:
        self.state = "stopping"
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            except Exception:  # noqa: BLE001
                logger.exception("[%s] observer task error during stop", self.label)
            self._task = None
        self.state = "stopped"

    # ---------------------------------------------------------------- Public Queries

    def status(self) -> Dict[str, Any]:
        now = time.time()
        frame = self._grabber.latest if self._grabber else None
        return {
            "room_id": self.room_id,
            "input_room_id": self.input_room_id,
            "alias": self.alias,
            "state": self.state,
            "is_live": self.is_live,
            "title": self.title,
            "streamer": self.uname,
            "area_name": self.area_name,
            "online": self.online,
            "live_time": self._live_time,
            "asr_mode": self.asr_mode,
            "periodic_frame": self.periodic_frame,
            "audio_bytes": self._puller.bytes_total if self._puller else 0,
            "audio_restarts": self._puller.restarts if self._puller else 0,
            "danmaku_connected": bool(self._hub and self._hub.is_running),
            "transcript_count": self._ctx.transcript_count,
            "danmaku_count": self._ctx.danmaku_count,
            "last_asr_ts": self._last_asr_ts or None,
            "last_danmaku_ts": self._ctx.last_danmaku_ts or None,
            "last_frame_ts": frame.ts if frame else None,
            "frame_age_sec": round(now - frame.ts, 1) if frame else None,
            "asr_queue_size": self._utt_queue.qsize() if self._utt_queue else 0,
            "started_at": self.started_at,
            "last_access_ts": self.last_access_ts,
            "last_error": self.last_error,
        }

    def get_snapshot(
        self,
        *,
        window_sec: float = 300.0,
        since_ts: Optional[float] = None,
        since_seq: Optional[int] = None,
        max_danmaku: int = 50,
        max_chars: int = 6000,
        output_format: str = "text",
    ) -> Dict[str, Any]:
        self.touch()
        timeline = self._ctx.query_timeline(
            window_sec=window_sec,
            since_ts=since_ts,
            since_seq=since_seq,
            max_danmaku=max_danmaku,
            max_chars=max_chars,
            output_format=output_format,
            streamer=self.uname,
        )
        return {
            "room": {
                "room_id": self.room_id,
                "session_id": self.current_session_id,
                "alias": self.alias,
                "state": self.state,
                "is_live": self.is_live,
                "title": self.title,
                "streamer": self.uname,
                "area_name": self.area_name,
                "online": self.online,
                "live_time": self._live_time,
                "clock": format_timestamp(time.time(), "%Y-%m-%d %H:%M:%S"),
            },
            **timeline,
        }

    async def grab_frame(self, *, fresh: bool = False, timeout: float = 10.0) -> Optional[Frame]:
        self.touch()
        grabber = self._grabber
        if grabber is None:
            return None
        if not fresh:
            cached = grabber.latest_fresh()
            if cached is not None:
                return cached
        deadline = time.monotonic() + max(1.0, float(timeout))
        try:
            await asyncio.wait_for(self._frame_lock.acquire(), timeout=max(1.0, float(timeout)))
        except asyncio.TimeoutError:
            logger.warning("[%s] 抓帧等待锁超时(%.1fs)", self.label, timeout)
            return None
        try:
            if not fresh:
                cached = grabber.latest_fresh()
                if cached is not None:
                    return cached
            remaining = deadline - time.monotonic()
            if remaining <= 0.5:
                logger.warning("[%s] 抓帧剩余超时不足，放弃本次抓帧", self.label)
                return None
            return await grabber.grab(timeout=remaining)
        finally:
            self._frame_lock.release()

    def search_history(
        self,
        query: str = "",
        *,
        kind: str = "all",
        limit: int = 20,
        order: str = "desc",
    ) -> List[Dict[str, Any]]:
        self.touch()
        return self._ctx.search(query, kind=kind, limit=limit, order=order, streamer=self.uname)

    # ---------------------------------------------------------------- Main Loop

    async def _run(self) -> None:
        backoff = 5.0
        while not self._stop.is_set():
            try:
                init = await self._api.room_init(self.input_room_id)
            except BiliAPIError as exc:
                self.last_error = str(exc)
                self._ready.set()
                logger.warning("[%s] 房间初始化失败: %s（%.0fs 后重试）", self.label, exc, backoff)
                await self._sleep(backoff)
                backoff = min(backoff * 2, 120.0)
                continue

            self.room_id = init.room_id
            self.last_error = ""
            if not init.is_live:
                self.state = "offline"
                self._ready.set()
                logger.info("[%s] room=%s 未开播，%.0fs 后重试", self.label, self.room_id, OFFLINE_POLL_SEC)
                await self._sleep(OFFLINE_POLL_SEC)
                continue

            backoff = 5.0
            try:
                await self._run_live(init)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                self.last_error = str(exc)
                self._ready.set()
                logger.exception("[%s] 直播会话异常退出", self.label)
            await self._sleep(5.0)

    async def _sleep(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass

    # ---------------------------------------------------------------- Live Session

    async def _run_live(self, init: RoomInfo) -> None:
        try:
            info = await self._api.room_info(self.room_id)
        except BiliAPIError as exc:
            logger.warning("[%s] 房间详情获取失败（%s），按开播状态继续", self.label, exc)
            info = RoomInfo(room_id=self.room_id, uid=init.uid, live_status=1)

        self.title = info.title or info.uname or str(self.room_id)
        self.uname = info.uname or ""
        self.area_name = info.area_name or ""
        self.online = int(info.online or 0)
        self._live_time = normalize_live_time(info.live_time)
        self.state = "live"
        logger.info(
            "[%s] 开播中 room=%s 主播=%s 标题=%s 在线≈%s 分区=%s",
            self.label, self.room_id, self.uname, self.title, self.online, self.area_name,
        )

        ctx = self._restore_context(info)
        if ctx is None:
            ctx = RoomContext(self._cfg)
            logger.info("[%s] 本场直播开始，上下文已初始化", self.label)
        self._ctx = ctx

        # Ensure ASR model is ready before starting stream loop
        await self._asr.load()

        offline_hint = asyncio.Event()
        audio_resolver = StreamResolver(
            self._api,
            self._cfg,
            self.room_id,
            qn=self._cfg.stream.audio_qn,
            role="纯音频",
            audio_only=True,
            allow_fallback=self._cfg.stream.audio_only_fallback,
            on_offline_hint=offline_hint.set,
        )
        frame_resolver = StreamResolver(
            self._api,
            self._cfg,
            self.room_id,
            qn=self._cfg.stream.qn,
            role="抓帧",
            on_offline_hint=offline_hint.set,
        )
        grabber = FrameGrabber(
            self._cfg,
            self.room_id,
            self._url_provider(frame_resolver),
            on_dead_url=frame_resolver.mark_bad,
        )
        self._grabber = grabber

        utterance_queue: asyncio.Queue = asyncio.Queue(maxsize=20)
        self._utt_queue = utterance_queue
        internal_stop = asyncio.Event()
        stream_mode = self.asr_mode == "stream"

        if stream_mode:
            puller = AudioPuller(
                self._cfg,
                self.room_id,
                self._url_provider(audio_resolver),
                on_pcm=lambda chunk, ts: self._enqueue_pcm(utterance_queue, chunk),
                on_dead_url=audio_resolver.mark_bad,
            )
        else:
            vad = VadSegmenter(self._cfg, lambda u: self._enqueue(utterance_queue, u))
            puller = AudioPuller(
                self._cfg,
                self.room_id,
                self._url_provider(audio_resolver),
                on_pcm=lambda chunk, ts: vad.feed(chunk, ts),
                on_dead_url=audio_resolver.mark_bad,
            )
        hub = DanmakuHub(self._cfg, self._session)
        self._puller, self._hub = puller, hub

        await audio_resolver.get()

        if stream_mode:
            asr_task = asyncio.create_task(
                self._asr_stream_loop(utterance_queue, ctx, internal_stop), name="asr"
            )
        else:
            asr_task = asyncio.create_task(
                self._asr_loop(utterance_queue, ctx, internal_stop), name="asr"
            )
        self._asr_task = asr_task

        tasks: List[asyncio.Task] = [asr_task]
        if self.periodic_frame:
            tasks.append(asyncio.create_task(self._frame_loop(grabber, internal_stop), name="frame"))
        tasks += [
            asyncio.create_task(self._danmaku_loop(hub, ctx, internal_stop), name="danmaku"),
            asyncio.create_task(
                self._monitor(
                    audio_resolver, frame_resolver, grabber, puller, hub, internal_stop, offline_hint
                ),
                name="monitor",
            ),
            asyncio.create_task(self._checkpoint_loop(ctx, internal_stop), name="checkpoint"),
        ]

        stop_bridge = asyncio.create_task(self._bridge_stop(internal_stop), name="stop-bridge")
        tasks.append(stop_bridge)

        try:
            await puller.start()
            await hub.start(self.room_id)
            await self._load_history(ctx)
            self._ready.set()
            logger.info(
                "[%s] 直播观测已就绪（asr=%s, periodic_frame=%s）",
                self.label, self.asr_mode, self.periodic_frame,
            )
            await internal_stop.wait()
        finally:
            internal_stop.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await puller.stop()
            await hub.stop()
            self._puller = None
            self._hub = None
            self._grabber = None
            self._asr_task = None
            self._write_session(ctx, final=True)
            if not self._stop.is_set():
                self.state = "offline"
                self._live_time = None
            logger.info("[%s] 直播观测会话已结束", self.label)

    async def _bridge_stop(self, internal_stop: asyncio.Event) -> None:
        await self._stop.wait()
        internal_stop.set()

    # ---------------------------------------------------------------- History / Persistence

    async def _load_history(self, ctx: RoomContext) -> None:
        limit = int(self._cfg.context.history_danmaku)
        if limit <= 0:
            return
        history = await self._api.danmaku_history(self.room_id)
        if not history:
            return
        now = time.time()
        for item in history[-limit:]:
            ctx.add_danmaku(item.uname, item.text, ts=now, uid=item.uid)
        logger.info("[%s] 载入历史弹幕 %d 条", self.label, len(history))

    def _write_dump(self, dump: dict, final: bool) -> bool:
        tmp_path: Optional[Path] = None
        try:
            counts = dump.get("counts") or {}
            if (
                not counts.get("transcript")
                and not counts.get("danmaku")
                and not counts.get("super_chat")
            ):
                return False
            stamp = format_timestamp(
                float(dump.get("started_at") or time.time()), "%Y%m%d-%H%M%S"
            )
            path = self._cfg.data_path / "sessions" / f"{self.room_id}-{stamp}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            payload = json.dumps(dump, ensure_ascii=False)
            with self._dump_lock:
                fd, raw_tmp = tempfile.mkstemp(
                    dir=str(path.parent),
                    prefix=f".{path.stem}.",
                    suffix=".tmp",
                )
                tmp_path = Path(raw_tmp)
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    f.write(payload)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_path, path)
                tmp_path = None
            if final:
                logger.info(
                    "[%s] 本场结束：语音 %d 句 / 弹幕 %d 条 / SC %d 条，存档 %s",
                    self.label,
                    counts.get("transcript", 0),
                    counts.get("danmaku", 0),
                    counts.get("super_chat", 0),
                    path,
                )
            return True
        except OSError as exc:
            logger.warning("[%s] 本场上下文存档失败: %s", self.label, exc)
            return False
        finally:
            if tmp_path is not None:
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass

    def _export_dump(self, ctx: RoomContext, *, final: bool) -> dict:
        return ctx.export_session(
            self.room_id,
            self.title,
            live_time=self._live_time,
            uname=self.uname,
            alias=self.alias,
            area_name=self.area_name,
            final=final,
        )

    def _write_session(self, ctx: RoomContext, final: bool) -> bool:
        return self._write_dump(self._export_dump(ctx, final=final), final)

    def _restore_context(self, info: RoomInfo) -> Optional[RoomContext]:
        if not info.live_time:
            return None
        directory = self._cfg.data_path / "sessions"
        try:
            files = sorted(
                directory.glob(f"{self.room_id}-*.json"),
                key=lambda p: p.stat().st_mtime,
                reverse=True,
            )[:12]
        except OSError:
            return None
        for file in files:
            try:
                dump = json.loads(file.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if not isinstance(dump, dict) or dump.get("live_time") != info.live_time:
                continue
            ctx = RoomContext(self._cfg)
            if not ctx.restore(dump):
                continue
            counts = dump.get("counts") or {}
            logger.info(
                "[%s] 同一场直播（开播于 %s），已恢复上下文：语音 %d 句 / 弹幕 %d 条",
                self.label, info.live_time,
                counts.get("transcript", 0), counts.get("danmaku", 0),
            )
            return ctx
        return None

    async def _checkpoint_loop(self, ctx: RoomContext, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=CHECKPOINT_SEC)
                return
            except asyncio.TimeoutError:
                pass
            try:
                dump = self._export_dump(ctx, final=False)
                await asyncio.to_thread(self._write_dump, dump, False)
            except Exception as exc:  # noqa: BLE001
                logger.debug("[%s] 定期存档失败: %s", self.label, exc)

    # ---------------------------------------------------------------- Sub-tasks

    async def _asr_loop(self, queue: asyncio.Queue, ctx: RoomContext, stop: asyncio.Event) -> None:
        transcript_log = self._cfg.data_path / "transcript" / f"{self.room_id}.jsonl"
        transcript_log.parent.mkdir(parents=True, exist_ok=True)
        pending: List[Utterance] = []
        last_add_ts = 0.0
        merge_wait = max(0.4, self._cfg.asr.merge_wait_sec)
        merge_gap_max = max(0.5, self._cfg.asr.merge_gap_max_sec)
        while not stop.is_set():
            try:
                utterance = await asyncio.wait_for(queue.get(), timeout=0.3)
            except asyncio.TimeoutError:
                utterance = None

            if utterance is not None:
                pending.append(utterance)
                last_add_ts = time.monotonic()
            if not pending:
                continue

            total_sec = sum(len(u.audio) for u in pending) / SAMPLE_RATE
            gap = pending[-1].start_ts - pending[-2].end_ts if len(pending) >= 2 else 0.0
            quiet = (time.monotonic() - last_add_ts) >= merge_wait
            should_flush = (
                total_sec >= self._cfg.asr.max_audio_sec * 0.9
                or (len(pending) >= 2 and gap > merge_gap_max)
                or (utterance is None and quiet)
                or (quiet and total_sec >= 4.0)
            )
            if not should_flush:
                continue

            merged = merge_utterances(pending) if len(pending) > 1 else pending[0]
            pending = []
            try:
                result = await asyncio.wait_for(
                    self._asr.transcribe(merged), timeout=self._cfg.asr.max_audio_sec + 30
                )
            except asyncio.TimeoutError:
                logger.error("[%s] 整句转写超时，丢弃这句", self.label)
                continue
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                logger.exception("[%s] 整句转写异常", self.label)
                continue
            self._handle_asr_result(result, ctx, transcript_log)

    async def _asr_stream_loop(
        self, queue: asyncio.Queue, ctx: RoomContext, stop: asyncio.Event
    ) -> None:
        transcript_log = self._cfg.data_path / "transcript" / f"{self.room_id}.jsonl"
        transcript_log.parent.mkdir(parents=True, exist_ok=True)
        session = self._asr.open_stream()
        logger.info("[%s] ASR 流式模式已启动", self.label)
        last_chunk = time.monotonic()
        try:
            while not stop.is_set():
                try:
                    chunk = await asyncio.wait_for(queue.get(), timeout=0.5)
                except asyncio.TimeoutError:
                    if time.monotonic() - last_chunk > 2.0:
                        try:
                            for result in await session.flush():
                                self._handle_asr_result(result, ctx, transcript_log)
                        except Exception:  # noqa: BLE001
                            logger.exception("[%s] 流式 flush 异常，重建识别流", self.label)
                            session = self._asr.open_stream()
                        last_chunk = time.monotonic()
                    continue
                last_chunk = time.monotonic()
                try:
                    results = await asyncio.wait_for(session.feed(chunk), timeout=30)
                except asyncio.TimeoutError:
                    logger.error("[%s] 流式识别 30s 无响应，重建识别流", self.label)
                    session = self._asr.open_stream()
                    continue
                except asyncio.CancelledError:
                    raise
                except Exception:  # noqa: BLE001
                    logger.exception("[%s] 流式识别异常，重建识别流", self.label)
                    session = self._asr.open_stream()
                    continue
                for result in results:
                    self._handle_asr_result(result, ctx, transcript_log)
        finally:
            try:
                for result in await session.flush():
                    self._handle_asr_result(result, ctx, transcript_log)
            except Exception:  # noqa: BLE001
                logger.exception("[%s] 退出时 flush 异常", self.label)

    def _handle_asr_result(
        self, result: ASRResult, ctx: RoomContext, transcript_log: Path
    ) -> None:
        now = time.time()
        self._last_asr_ts = now
        record = {
            "ts": now,
            "duration": round(result.duration, 2),
            "elapsed": round(result.elapsed, 2),
            "text": result.text,
            "skipped": result.skipped,
            "skip_reason": result.reason,
        }
        try:
            with open(transcript_log, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
        except OSError:
            pass
        if result.skipped:
            return
        ctx.add_transcript(result.text, ts=now, duration=result.duration)

    async def _frame_loop(self, grabber: FrameGrabber, stop: asyncio.Event) -> None:
        interval = self._cfg.stream.frame_interval_sec
        while not stop.is_set():
            try:
                async with self._frame_lock:
                    await grabber.grab()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                logger.exception("[%s] 抓帧异常", self.label)
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass

    async def _danmaku_loop(
        self, hub: DanmakuHub, ctx: RoomContext, stop: asyncio.Event
    ) -> None:
        while not stop.is_set():
            event = await hub.next_event(timeout=2.0)
            if event is None:
                continue
            ctx.add_danmaku(
                event.uname,
                event.text,
                ts=event.ts,
                uid=event.uid,
                kind=event.kind,
                reply_mid=event.reply_mid,
            )

    async def _monitor(
        self,
        audio_resolver: StreamResolver,
        frame_resolver: StreamResolver,
        grabber: FrameGrabber,
        puller: AudioPuller,
        hub: DanmakuHub,
        stop: asyncio.Event,
        offline_hint: Optional[asyncio.Event] = None,
    ) -> None:
        last_live_check = 0.0
        last_audio_recovery = 0.0
        while not stop.is_set():
            hint_fired = False
            if offline_hint is not None:
                stop_wait = asyncio.create_task(stop.wait())
                hint_wait = asyncio.create_task(offline_hint.wait())
                done, pending = await asyncio.wait(
                    {stop_wait, hint_wait},
                    timeout=30.0,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                if stop.is_set():
                    break
                if hint_wait in done and offline_hint.is_set():
                    offline_hint.clear()
                    hint_fired = True
            else:
                try:
                    await asyncio.wait_for(stop.wait(), timeout=30.0)
                    break
                except asyncio.TimeoutError:
                    pass

            now = time.time()
            # Fast-path offline check when playurl returned code=-2 ("未开播")
            should_check_live = (
                (hint_fired and (now - last_live_check >= 10.0))
                or (now - last_live_check > LIVE_CHECK_SEC)
            )
            if should_check_live:
                last_live_check = now
                try:
                    info = await self._api.room_info(self.room_id)
                except BiliAPIError as exc:
                    logger.warning("[%s] 状态检查失败（保留本场上下文）: %s", self.label, exc)
                else:
                    self.title = info.title or self.title
                    self.online = int(info.online or self.online)
                    self.area_name = info.area_name or self.area_name
                    if info.live_status in OFFLINE_STATUSES:
                        if await self._confirm_offline():
                            logger.info("[%s] 主播已下播（live_status=%s）", self.label, info.live_status)
                            stop.set()
                            break
                    elif self._live_time and info.live_time and info.live_time != self._live_time:
                        logger.info(
                            "[%s] 检测到新的一场直播（%s -> %s），结束本场以重置上下文",
                            self.label, self._live_time, info.live_time,
                        )
                        stop.set()
                        break

            stall = self._cfg.stream.stall_timeout_sec
            silence_sec = now - puller.last_data_ts if puller.last_data_ts else 0.0
            never_connected = not puller.last_data_ts and puller.restarts >= 3
            stalled_too_long = bool(puller.last_data_ts) and silence_sec > stall * 3
            recovery_cooldown = max(30.0, stall * 2)
            if (stalled_too_long or never_connected) and now - last_audio_recovery >= recovery_cooldown:
                last_audio_recovery = now
                logger.warning("[%s] 音频长期无数据，强制刷新地址并重建拉流", self.label)
                current = audio_resolver.current
                if current is not None:
                    audio_resolver.mark_bad(current.url)
                else:
                    audio_resolver.invalidate()
                await puller.restart()
            else:
                await puller.ensure_running()

            asr_task = self._asr_task
            if asr_task is not None and asr_task.done() and not asr_task.cancelled():
                exc = asr_task.exception()
                logger.error("[%s] ASR 任务已退出（%s），重启直播会话", self.label, exc)
                stop.set()
                break

            if not hub.is_running:
                logger.warning("[%s] 弹幕连接已停止，尝试重启", self.label)
                try:
                    await hub.stop()
                    await hub.start(self.room_id)
                except Exception as exc:  # noqa: BLE001
                    logger.warning("[%s] 重启弹幕失败: %s", self.label, exc)

            if now - self._last_status_log > STATUS_LOG_SEC:
                self._last_status_log = now
                logger.info(
                    "[%s] 状态: 音频%.1fMB 重启%d 音频流[%s] 抓帧成功%d失败%d 弹幕%s 语音=%d 弹幕=%d",
                    self.label,
                    puller.bytes_total / 1024 / 1024,
                    puller.restarts,
                    audio_resolver.status,
                    grabber.successes,
                    grabber.failures,
                    "在线" if hub.is_running else "离线",
                    self._ctx.transcript_count,
                    self._ctx.danmaku_count,
                )

    async def _confirm_offline(self) -> bool:
        await asyncio.sleep(OFFLINE_CONFIRM_SEC)
        try:
            info = await self._api.room_info(self.room_id)
        except BiliAPIError as exc:
            logger.warning("[%s] 下播复检失败（按仍在播处理）: %s", self.label, exc)
            return False
        return info.live_status in OFFLINE_STATUSES

    # ---------------------------------------------------------------- Helpers

    def _url_provider(self, resolver: StreamResolver):
        async def provider() -> str:
            candidate = await resolver.get()
            return candidate.url

        return provider

    @staticmethod
    def _enqueue(queue: asyncio.Queue, utterance: Utterance) -> None:
        try:
            queue.put_nowait(utterance)
        except asyncio.QueueFull:
            logger.warning("ASR 队列已满，丢弃一句")

    def _enqueue_pcm(self, queue: asyncio.Queue, chunk: bytes) -> None:
        try:
            queue.put_nowait(chunk)
        except asyncio.QueueFull:
            try:
                queue.get_nowait()
                queue.put_nowait(chunk)
            except (asyncio.QueueEmpty, asyncio.QueueFull):
                pass
            self._pcm_dropped_sec += len(chunk) / BYTES_PER_SEC
            if self._pcm_dropped_sec >= 1.0:
                logger.warning(
                    "[%s] 识别跟不上直播，累计丢弃约 %.1f 秒音频",
                    self.label, self._pcm_dropped_sec,
                )
                self._pcm_dropped_sec = 0.0

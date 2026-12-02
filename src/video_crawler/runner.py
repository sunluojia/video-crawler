"""按空闲的执行名额和身份向调度中心领任务，内存只保留正在执行的尝试。"""

import asyncio
import contextlib
import logging
import random
import time
from collections import Counter
from collections.abc import Awaitable, Callable, Iterable
from datetime import UTC, datetime
from functools import partial
from uuid import uuid4

import httpx
from redis.exceptions import RedisError

from video_crawler.download import (
    CachedMedia,
    CacheLookup,
    CacheState,
    DownloadedVideo,
    Downloader,
    PreparedTar,
)
from video_crawler.errors import CRAWL_WAIT_CODES, Gone, Retry, Wait, crawl_identity_hold
from video_crawler.scheduler import (
    DOWNLOAD,
    STATIC_BACKOFF,
    STATIC_IDENTITY_WAIT,
    ClaimedTask,
    Scheduler,
)
from video_crawler.settings import Settings

log = logging.getLogger(__name__)

CRAWL_CREATOR, DOWNLOAD_VIDEO = "crawl_creator", "download_video"
MAX_ATTEMPTS = 3
BACKOFF = (60, 300)
LIMITS = {CRAWL_CREATOR: 120, DOWNLOAD_VIDEO: 600}
PAUSE_AFTER, MAX_PAUSE = 5, 600
CLAIM_RETRY_DELAY, MAX_CLAIM_PAUSE = 5, 15
MAX_ACTIVE_ATTEMPTS = 400  # Keep headroom below the scheduler's 500-attempt heartbeat limit.
SHUTDOWN_CANCEL_SECONDS = 2.0
type Jobs = dict[str, tuple[ClaimedTask, asyncio.Task[None]]]


class Runner:
    def __init__(
        self,
        scheduler: Scheduler,
        attempts: dict[str, Callable[[ClaimedTask], Awaitable[dict | None]]],
        slots: dict[str, int],
        *,
        available_identities: Callable[[], int],
        publish: Callable[[dict], Awaitable[None]],
        pause_static_warm: Callable[[float], None] | None = None,
        available_crawl_identities: Callable[[], int] | None = None,
        settings: Settings | None = None,
        downloader: Downloader | None = None,
    ) -> None:
        self._scheduler, self._attempts, self._publish = scheduler, attempts, publish
        self._available_identities = available_identities
        self._available_crawl_identities = available_crawl_identities
        self._crawl_policy = bool(settings and settings.crawl_policy_enabled)
        self._static_crawl_allowed = bool(settings and not settings.crawl_require_dynamic_proxy)
        self._crawl_defer_max = settings.crawl_defer_max_seconds if settings else 30
        self._crawl_dynamic_backoff = (
            settings.crawl_dynamic_retry_seconds
            if settings and settings.crawl_dynamic_fast_mode
            else BACKOFF
        )
        self._crawl_pause = (0.0, "", False)
        self._pause_static_warm = pause_static_warm
        self.slots = slots.copy()
        """每类并发由心跳下发，调小时进行中的做完为止。"""
        self.running: Jobs = {}
        self._processing: Jobs = {}
        self._downloader = downloader
        self._preextract_slots = None
        self._processing_deadlines: dict[asyncio.Task, asyncio.Timeout] = {}
        self._preextract_queue_size = 0
        self._preextract_pending = self._preextract_running = 0
        self._deliver_slots = self._deliver_capacity = None
        self._deliver_reserved = 0
        if downloader is not None and settings and settings.preextract_media:
            self._preextract_slots = asyncio.Semaphore(settings.preextract_concurrency)
            self._preextract_queue_size = settings.preextract_queue_size or max(
                8, settings.preextract_concurrency * 4
            )
            self._deliver_slots = asyncio.Semaphore(settings.deliver_concurrency)
            self._deliver_capacity = asyncio.Semaphore(
                settings.deliver_concurrency + settings.deliver_queue_size
            )
        self._claiming = True
        self._returning: Jobs = {}
        self._stopping: set[asyncio.Task] = set()
        self.paused_batches: set[str] = set()
        self._claim_controls: set[tuple[str, str]] | None = None
        self._claim_pause_until: dict[str, float] = {}
        self._preferred = CRAWL_CREATOR
        self._streak = 0
        self.paused_until = 0.0
        self._wake = asyncio.Event()

    def wake(self) -> None:
        self._wake.set()

    async def run(self) -> None:
        while self._claiming:
            self._wake.clear()
            try:
                await self._fill()
            except httpx.HTTPError as error:
                self._pause_claims(CLAIM_RETRY_DELAY)
                log.warning("认领任务失败，稍后重试：%s", error)
            if self._claiming:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._wake.wait(), 1)

    def busy(self, kind: str) -> int:
        return sum(task.kind == kind for task, _ in self.running.values())

    def attempt_ids(self) -> set[str]:
        return {
            attempt_id
            for jobs in (self.running, self._processing, self._returning)
            for attempt_id, (_, job) in jobs.items()
            if not job.done() and job not in self._stopping
        }

    def jobs(self) -> list[asyncio.Task[None]]:
        return [
            job
            for jobs in (self.running, self._processing, self._returning)
            for _, job in jobs.values()
        ]

    def stop(self) -> list[asyncio.Task[None]]:
        jobs = self.jobs()
        for job in jobs:
            self._stop(job)
        return jobs

    def stop_claiming(self) -> None:
        self._claiming = False
        self.wake()

    async def shutdown(self, claim_loop: asyncio.Task[None], timeout: float) -> None:
        self.stop_claiming()
        for task, job in self.running.values():
            if task.kind == CRAWL_CREATOR:
                self._stop(job)
        try:
            async with asyncio.timeout(timeout):
                # Allow the active claim response to arrive so we can return late claims.
                await asyncio.gather(asyncio.shield(claim_loop), return_exceptions=True)
                # Already-claimed downloads use the same task across handoff and reporting.
                if jobs := self.jobs():
                    await asyncio.wait(jobs)
        except TimeoutError:
            log.warning("等待下载、预抽取和投递排空超时，取消剩余尝试")
        finally:
            claim_loop.cancel()
            _, pending = await asyncio.wait(
                [claim_loop, *self.stop()], timeout=SHUTDOWN_CANCEL_SECONDS
            )
            if pending:
                log.warning("取消后仍有 %s 个任务未完成清理，继续退出", len(pending))

    def preextract_status(self) -> dict[str, int] | None:
        if self._preextract_slots is None:
            return None
        return {"pending": self._preextract_pending, "running": self._preextract_running}

    def _capacity(self) -> dict[str, int]:
        downloads = self.busy(DOWNLOAD_VIDEO)
        download_slots = self.slots.get(DOWNLOAD_VIDEO, 0) - downloads
        if self._preextract_slots is not None:
            # Reserve a preextract queue place before claim. Separate worker/delivery slots
            # free those places; attempts reporting failures still occupy one until finished.
            waiting_or_reporting = (
                len(self._processing) - self._preextract_running - self._deliver_reserved
            )
            download_slots = min(
                download_slots, self._preextract_queue_size - downloads - waiting_or_reporting
            )
        if self.paused_until > time.time():
            download_slots = 0
        elif self._streak >= PAUSE_AFTER:
            download_slots = min(download_slots, 1 - downloads)
        return {
            CRAWL_CREATOR: max(self.slots.get(CRAWL_CREATOR, 0) - self.busy(CRAWL_CREATOR), 0),
            DOWNLOAD_VIDEO: max(download_slots, 0),
        }

    def _active_budget(self) -> int:
        active = len(self.running) + len(self._processing) + len(self._returning)
        return max(MAX_ACTIVE_ATTEMPTS - active, 0)

    def _claim_capacity(self) -> dict[str, int]:
        budget = self._active_budget()
        capacity = {kind: min(slots, budget) for kind, slots in self._capacity().items()}
        now = time.monotonic()
        for kind, until in self._claim_pause_until.items():
            if until > now:
                capacity[kind] = 0
        if self._crawl_pause[0] > now:
            capacity[CRAWL_CREATOR] = 0
        return capacity

    def _pause_claims(self, retry_after: float, use: str | None = None) -> None:
        until = time.monotonic() + min(retry_after, MAX_CLAIM_PAUSE)
        # 下载取链也用采集线路，身份池和调度中心则由两类任务共用。
        kinds = (DOWNLOAD_VIDEO,) if use == DOWNLOAD else (CRAWL_CREATOR, DOWNLOAD_VIDEO)
        for kind in kinds:
            self._claim_pause_until[kind] = max(until, self._claim_pause_until.get(kind, until))

    def _pause_crawl(self, wait: Wait) -> float:
        seconds = max(wait.seconds, 1)
        until = time.monotonic() + seconds
        full_defer = wait.code == STATIC_BACKOFF
        if full_defer and self._pause_static_warm is not None:
            self._pause_static_warm(seconds)
        if until > self._crawl_pause[0]:
            self._crawl_pause = until, wait.reason, full_defer
            log.info("采集认领暂停 %.1f 秒 [%s]：%s", seconds, wait.code, wait.reason)
        return seconds if full_defer else min(seconds, self._crawl_defer_max)

    def _crawl_available(self, available: int) -> int:
        if self._crawl_policy and self._available_crawl_identities is not None:
            return min(available, self._available_crawl_identities())
        return available

    async def _ready_capacity(self, available: int) -> dict[str, int]:
        capacity = self._claim_capacity()
        crawl_ready = self._crawl_available(available)
        if crawl_ready or not self._static_crawl_allowed:
            capacity[CRAWL_CREATOR] = min(capacity[CRAWL_CREATOR], crawl_ready)
        if (
            capacity[DOWNLOAD_VIDEO]
            and not self._static_crawl_allowed
            and not available
            and not (self._downloader and await self._downloader.has_any_cached_media())
        ):
            capacity[DOWNLOAD_VIDEO] = 0
        return capacity

    async def _fill(self) -> None:
        available = self._available_identities()
        capacity = await self._ready_capacity(available)
        if not any(capacity.values()):
            return
        if available == 1 and all(capacity.values()):
            # 单身份轮转取链和采集。轮到下载时可以领满下载槽，缺少直链的短暂等身份。
            preferred = self._preferred
            other = DOWNLOAD_VIDEO if preferred == CRAWL_CREATOR else CRAWL_CREATOR
            self._preferred = other
            if (await self._claim({preferred: capacity[preferred]}))[preferred]:
                return
            if slots := (await self._ready_capacity(self._available_identities()))[other]:
                await self._claim({other: slots})
            return

        # 同轮认领两类时留出至少一个身份取链。下载队列为空便把这个身份交给采集。
        reserved = capacity[DOWNLOAD_VIDEO] > 0 and capacity[CRAWL_CREATOR] == available > 1
        if reserved:
            capacity[CRAWL_CREATOR] -= 1
        claimed = await self._claim({kind: slots for kind, slots in capacity.items() if slots})
        if reserved and not claimed[DOWNLOAD_VIDEO] and claimed[CRAWL_CREATOR] == available - 1:
            spare = min(available - claimed[CRAWL_CREATOR], self._available_identities())
            if slots := (await self._ready_capacity(spare))[CRAWL_CREATOR]:
                await self._claim({CRAWL_CREATOR: slots})

    async def _claim(self, kinds: dict[str, int]) -> Counter[str]:
        if kinds.get(DOWNLOAD_VIDEO) and self._downloader is not None:
            material_ready = await self._downloader.material_capacity_available()
            capacity = self._claim_capacity()
            if not material_ready:
                capacity[DOWNLOAD_VIDEO] = 0
            kinds = {
                kind: min(slots, capacity[kind]) for kind, slots in kinds.items() if capacity[kind]
            }
        remaining = self._active_budget()
        request = {}
        for kind, slots in kinds.items():
            if grant := min(slots, remaining):
                request[kind] = grant
                remaining -= grant
        if not self._claiming or not request:
            return Counter()
        kinds = request
        controls: set[tuple[str, str]] = set()
        self._claim_controls = controls
        cache: dict[str, CachedMedia | None] = {}
        try:
            if (self._crawl_policy or self._static_crawl_allowed) and kinds.get(CRAWL_CREATOR):
                claimed, wait = await self._scheduler.claim_with_wait(kinds)
                if wait and (
                    wait.code == STATIC_BACKOFF
                    or (self._crawl_policy and wait.code in CRAWL_WAIT_CODES)
                ):
                    self._pause_crawl(wait)
            else:
                claimed = await self._scheduler.claim(kinds)
            if (
                self._downloader
                and not self._static_crawl_allowed
                and not self._available_identities()
            ):
                for task in claimed:
                    if task.kind != DOWNLOAD_VIDEO:
                        continue
                    work_id = task.body.get("work", {}).get("work_id")
                    if work_id is not None and work_id not in cache:
                        cache[work_id] = await self._downloader.cached_media(work_id)
        finally:
            self._claim_controls = None
        capacity, available = self._capacity(), self._available_identities()
        crawl_ready = self._crawl_available(available)
        counts = Counter(task.kind for task in claimed)
        for task in claimed:
            if any(
                task.attempt_id in jobs
                for jobs in (self.running, self._processing, self._returning)
            ):
                continue
            if ("batch", task.batch_id) in controls or ("task", task.task_id) in controls:
                continue
            if not self._claiming:
                self._return(task, "本机正在退出")
                continue
            cached: CacheLookup = CacheState.UNCHECKED
            if task.kind == CRAWL_CREATOR:
                if ("pause", task.batch_id) in controls:
                    self._return(task, "批次已暂停")
                    continue
                # 调度中心允许新认领时，以其批次状态为准，补上可能漏收的恢复通知。
                self.paused_batches.discard(task.batch_id)
                until, reason, full_defer = self._crawl_pause
                paused_for = until - time.monotonic()
                if paused_for > 0:
                    seconds = paused_for if full_defer else min(paused_for, self._crawl_defer_max)
                    self._return(task, reason, seconds=seconds)
                    counts[CRAWL_CREATOR] -= 1
                    continue
                if not self._static_crawl_allowed and not crawl_ready and available > 0:
                    wait = crawl_identity_hold()
                    self._return(task, wait.reason, seconds=self._pause_crawl(wait))
                    counts[CRAWL_CREATOR] -= 1
                    continue
                has_identity = self._static_crawl_allowed or crawl_ready > 0
            else:
                work_id = task.body.get("work", {}).get("work_id")
                cached = cache.get(work_id, CacheState.UNCHECKED)
                has_identity = (
                    self._static_crawl_allowed or available > 0 or isinstance(cached, tuple)
                )
            if not capacity.get(task.kind, 0) or not has_identity:
                if not has_identity:
                    self._pause_claims(CLAIM_RETRY_DELAY)
                self._return(task, "本机身份或执行名额已变更")
                continue
            for jobs in (self.running, self._processing):
                for previous, job in jobs.values():
                    if previous.task_id == task.task_id:
                        self._stop(job)
            job = asyncio.create_task(self.attempt(task, cached))
            self.running[task.attempt_id] = task, job
            job.add_done_callback(partial(self._finished, self.running, task))
            capacity[task.kind] -= 1
            if task.kind == CRAWL_CREATOR and crawl_ready > 0:
                available -= 1
                crawl_ready -= 1
        return counts

    def _return(self, task: ClaimedTask, reason: str, *, seconds: float = 1) -> None:
        job = asyncio.create_task(self._defer(task, seconds, reason))
        self._returning[task.attempt_id] = task, job
        job.add_done_callback(partial(self._finished, self._returning, task))

    def _finished(self, jobs: Jobs, task: ClaimedTask, job: asyncio.Task[None]) -> None:
        jobs.pop(task.attempt_id, None)
        if jobs is self.running:
            self._processing.pop(task.attempt_id, None)
        self._stopping.discard(job)
        self.wake()
        if not job.cancelled() and (error := job.exception()):
            log.error("尝试 %s 收尾失败，等待调度中心回收", task.attempt_id, exc_info=error)

    def _stop(self, job: asyncio.Task[None]) -> bool:
        if job.done() or job in self._stopping:
            return False
        self._stopping.add(job)
        # 超时清理或另一条撤销已在进行时，避免第二次取消打断资源清理。
        if not job.cancelling():
            if deadline := self._processing_deadlines.get(job):
                deadline.reschedule(None)
            job.cancel()
        return True

    def revoke(self, attempt_ids: Iterable[str]) -> None:
        for attempt_id in attempt_ids:
            if self._scheduler.is_finalizing(attempt_id):
                continue
            for jobs in (self.running, self._processing, self._returning):
                if attempt_id in jobs:
                    self._stop(jobs[attempt_id][1])

    def pause(self, batch_id: str) -> None:
        self.paused_batches.add(batch_id)
        if self._claim_controls is not None:
            self._claim_controls.add(("pause", batch_id))
        for task, job in self.running.values():
            if task.batch_id == batch_id and task.kind == CRAWL_CREATOR and self._stop(job):
                self._return(task, "批次已暂停")

    def resume(self, batch_id: str) -> None:
        self.paused_batches.discard(batch_id)
        if self._claim_controls is not None:
            self._claim_controls.discard(("pause", batch_id))
        self.wake()

    def cancel(self, *, batch_id: str | None = None, task_id: str | None = None) -> None:
        if batch_id is not None:
            self.paused_batches.discard(batch_id)
        if self._claim_controls is not None:
            if batch_id is not None:
                self._claim_controls.add(("batch", batch_id))
            if task_id is not None:
                self._claim_controls.add(("task", task_id))
        for jobs in (self.running, self._processing, self._returning):
            for task, job in jobs.values():
                if task.batch_id == batch_id or task.task_id == task_id:
                    self._stop(job)

    async def attempt(self, task: ClaimedTask, cached: CacheLookup = CacheState.UNCHECKED) -> None:
        async with asyncio.TaskGroup() as group:
            group.create_task(self._accept(task))
            result = await self._execute(task, cached)
        if result is not None:
            await self._publish_result(result)

    async def _execute(self, task: ClaimedTask, cached: CacheLookup) -> dict | None:
        try:
            async with asyncio.timeout(LIMITS[task.kind]):
                if self._downloader is not None and task.kind == DOWNLOAD_VIDEO:
                    video = await self._downloader.download(task, cached=cached)
                    fields = None
                else:
                    video = None
                    fields = await self._attempts[task.kind](task)
            if video is not None:
                await self._process_download(task, video)
        except Exception as error:
            if asyncio.current_task() in self._stopping:
                raise asyncio.CancelledError from error
            if isinstance(error, Wait):
                retry_after = max(error.seconds, 1)
                if task.kind == CRAWL_CREATOR and (
                    error.code == STATIC_BACKOFF
                    or (self._crawl_policy and error.code in CRAWL_WAIT_CODES)
                ):
                    retry_after = self._pause_crawl(error)
                elif error.code == STATIC_BACKOFF:
                    retry_after = min(retry_after, self._crawl_defer_max)
                elif error.code != STATIC_IDENTITY_WAIT:
                    self._pause_claims(retry_after, error.use)
                await self._defer(task, retry_after, error.reason)
                return None
            if isinstance(error, Gone):
                log.info("%s %s 结束：%s", task.kind, task.task_id, error)
                return self._failure_event(task, str(error), error_code=error.code)
            return await self._retry(task, error)
        if asyncio.current_task() in self._stopping:
            raise asyncio.CancelledError
        log.info("%s %s 完成", task.kind, task.task_id)
        self._count(task, ok=True)
        return self._event(task, "crawled", **fields) if fields is not None else None

    async def _process_download(self, task: ClaimedTask, video: DownloadedVideo) -> None:
        assert self._preextract_slots is not None and self._downloader is not None
        assert self._deliver_capacity is not None and self._deliver_slots is not None
        # Keep the same attempt alive in heartbeats while queued, working, or reporting a failure.
        _, job = self._processing[task.attempt_id] = self.running.pop(task.attempt_id)
        deadline = self._processing_deadlines[job] = asyncio.timeout(None)
        loop = asyncio.get_running_loop()
        self._preextract_pending += 1
        self.wake()
        pending, reserved = True, False
        bundle: PreparedTar | None = None
        try:
            async with deadline:
                async with self._preextract_slots:
                    pending = False
                    self._preextract_pending -= 1
                    self._preextract_running += 1
                    self.wake()
                    try:
                        deadline.reschedule(loop.time() + LIMITS[DOWNLOAD_VIDEO])
                        bundle = await self._downloader.preextract(task, video)
                    finally:
                        self._preextract_running -= 1
                        self.wake()
                deadline.reschedule(None)
                await self._deliver_capacity.acquire()
                reserved = True
                self._deliver_reserved += 1
                self.wake()
                async with self._deliver_slots:
                    deadline.reschedule(loop.time() + LIMITS[DOWNLOAD_VIDEO])
                    await self._downloader.deliver(task, bundle)
        finally:
            del self._processing_deadlines[job]
            if pending:
                self._preextract_pending -= 1
            if reserved:
                self._deliver_reserved -= 1
                self._deliver_capacity.release()
            if bundle is not None:
                bundle.cleanup()
            video.cleanup()
            self.wake()

    async def _retry(self, task: ClaimedTask, error: Exception) -> dict | None:
        line = None
        if isinstance(error, Retry):
            reason, line = error.reason, error.line
        elif isinstance(error, TimeoutError):
            reason = f"一次尝试超过 {LIMITS[task.kind]} 秒"
        else:
            log.exception("任务 %s 出错", task.task_id)
            reason = f"程序出错：{error!r}"
        attempts = task.attempts + 1
        log.warning("%s %s 第 %s 次没成：%s", task.kind, task.task_id, attempts, reason)
        self._count(task, ok=False)
        if attempts >= MAX_ATTEMPTS:
            profile = error.profile if isinstance(error, Retry) else None
            summary = "；".join([*task.history, f"第 {attempts} 次：{reason}"])
            return self._failure_event(task, summary, profile)
        backoff = (
            self._crawl_dynamic_backoff
            if task.kind == CRAWL_CREATOR and isinstance(error, Retry) and error.fast_dynamic_retry
            else BACKOFF
        )
        delay = backoff[attempts - 1] * random.uniform(0.8, 1.2)
        await self._defer(task, delay, reason, consume_attempt=True, avoid_line=line)
        return None

    async def _defer(
        self,
        task: ClaimedTask,
        seconds: float,
        reason: str,
        *,
        consume_attempt: bool = False,
        avoid_line: str | None = None,
    ) -> None:
        delay = 1
        while True:
            try:
                await self._scheduler.defer(
                    task.attempt_id, seconds, reason, consume_attempt, avoid_line
                )
            except httpx.HTTPError as error:
                if isinstance(error, httpx.HTTPStatusError) and error.response.status_code == 409:
                    # 已退回、撤销或到期。
                    return
                log.warning("尝试 %s 退回失败，稍后重试：%s", task.attempt_id, error)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 15)
            else:
                return

    async def _accept(self, task: ClaimedTask) -> None:
        # 调度中心认领时已记录接单，这条事件保留给旧的事件消费者。
        try:
            await self._publish(self._event(task, "accepted"))
        except RedisError as error:
            log.warning("尝试 %s 的 accepted 事件未能投递：%s", task.attempt_id, error)

    async def _publish_result(self, item: dict) -> None:
        # Redis 确认入队前继续为尝试续租，重发使用同一个事件 ID。
        delay = 1
        while True:
            try:
                await self._publish(item)
            except RedisError as error:
                log.warning("尝试 %s 的结果投递失败，稍后重试：%s", item["attempt_id"], error)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 15)
            else:
                return

    def _event(self, task: ClaimedTask, type_: str, **fields) -> dict:
        return {
            "event_id": str(uuid4()),
            "task_id": task.task_id,
            "run": task.run,
            "type": type_,
            "occurred_at": datetime.now(UTC).isoformat(),
            "executor_id": self._scheduler.instance,
            "executor_session_id": str(self._scheduler.session_id),
            "attempt_id": task.attempt_id,
            **fields,
        }

    def _failure_event(
        self,
        task: ClaimedTask,
        reason: str,
        profile: dict | None = None,
        *,
        error_code: str | None = None,
    ) -> dict:
        if task.kind == CRAWL_CREATOR:
            return self._event(task, "crawled", conclusion="failed", reason=reason, profile=profile)
        return self._event(task, "download_failed", reason=reason, error_code=error_code)

    def _count(self, task: ClaimedTask, ok: bool) -> None:
        if task.kind != DOWNLOAD_VIDEO:
            return
        if ok:
            self._streak = 0
            self.paused_until = 0.0
            return
        now = time.time()
        if self.paused_until > now:
            # 同一波在途并发失败不再把本次暂停从 60 秒瞬间指数叠到 8–10 分钟。
            return
        self._streak += 1
        if self._streak >= PAUSE_AFTER:
            self.paused_until = now + min(60 * 2 ** (self._streak - PAUSE_AFTER), MAX_PAUSE)
            log.warning(
                "下载连续 %s 次没成，设备暂停到 %s", self._streak, time.ctime(self.paused_until)
            )

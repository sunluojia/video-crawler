"""从中心按需认领、归还重试、续租和撤销尝试。"""

import asyncio
import hashlib
import json
import shutil
import signal
import sys
import tarfile
import time
from dataclasses import replace
from functools import partial
from threading import Event, current_thread
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid4

import httpx
import pytest
import uvicorn
from redis.exceptions import ConnectionError as RedisConnectionError

from video_crawler import download, materials, preextract, tiktok
from video_crawler import runner as runner_module
from video_crawler.api import control_api
from video_crawler.browser import Browsers, Session
from video_crawler.download import CacheState, Downloader
from video_crawler.errors import Gone, Retry, Wait
from video_crawler.identities import Identity, IdentityPool
from video_crawler.main import CrawlerServer, heartbeat, publish_event
from video_crawler.materials import SharedMaterials
from video_crawler.preextract import Bundle
from video_crawler.runner import CRAWL_CREATOR, DOWNLOAD_VIDEO, Runner
from video_crawler.scheduler import (
    CRAWL,
    DOWNLOAD,
    STATIC_BACKOFF,
    ClaimedTask,
    Lease,
    Scheduler,
)
from video_crawler.settings import Settings

SLOTS = {CRAWL_CREATOR: 2, DOWNLOAD_VIDEO: 4}
TOKEN = "t" * 16


def task(kind=DOWNLOAD_VIDEO, task_id="t1", batch_id="b1", **fields) -> ClaimedTask:
    return ClaimedTask(
        task_id,
        1,
        kind,
        str(uuid4()),
        {
            "batch_id": batch_id,
            "work": {"work_id": "7", "url": "https://www.tiktok.com/@a/video/7"},
        },
        **fields,
    )


def server(*tasks) -> SimpleNamespace:
    pending = list(tasks)

    async def claim(kinds):
        result = []
        for kind, count in kinds.items():
            for found in [entry for entry in pending if entry.kind == kind][:count]:
                pending.remove(found)
                result.append(found)
        return result

    return SimpleNamespace(
        instance="crawler-1",
        session_id=uuid4(),
        claim=AsyncMock(side_effect=claim),
        defer=AsyncMock(),
        is_finalizing=lambda _: False,
        leases=set(),
    )


def run_with(
    scheduler, handler, *, slots=SLOTS, available=lambda: 1, publish=None, downloader=None
) -> Runner:
    return Runner(
        scheduler,
        {CRAWL_CREATOR: handler, DOWNLOAD_VIDEO: handler},
        slots,
        available_identities=available,
        publish=publish or AsyncMock(),
        downloader=downloader,
    )


async def cancel_jobs(runner, *others):
    jobs = [*others, *runner.jobs()]
    for job in jobs:
        if not job.cancelling():
            job.cancel()
    await asyncio.gather(*jobs, return_exceptions=True)


@pytest.mark.parametrize("outcome", ["transient", "rate_limited"])
async def test_scheduler_releases_registered_static_lease_with_reported_outcome(outcome):
    async def release(request):
        assert request.url.path == "/api/proxy-leases/lease/release"
        assert json.loads(request.content) == {
            "outcome": outcome, "detail": "test response", "retry_after": 12,
        }
        return httpx.Response(204)

    scheduler = Scheduler(Settings(service_token=TOKEN))
    await scheduler._http.aclose()
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(release), base_url="http://scheduler.test"
    ) as client:
        scheduler._http = client
        lease = Lease("lease", "line", {"kind": "proxy", "dynamic": False})
        assert lease.static_proxy
        scheduler.leases.add(lease.id)
        await scheduler.release(lease, outcome, "test response", 12)
        assert not scheduler.leases


async def test_crawl_policy_claim_wait_does_not_block_download_claims(claim_clock):
    download = task(DOWNLOAD_VIDEO, task_id="download-1")
    wait = Wait(180, "采集线路正在冷却", CRAWL, code="crawl_empty_cooldown")
    scheduler = server(download)
    scheduler.claim_with_wait = AsyncMock(side_effect=[([], wait), ([], None)])
    handler = AsyncMock(return_value=None)
    runner = Runner(
        scheduler,
        {CRAWL_CREATOR: handler, DOWNLOAD_VIDEO: handler},
        SLOTS,
        available_identities=lambda: 1,
        publish=AsyncMock(),
        settings=Settings(service_token=TOKEN, crawl_policy_enabled=True),
    )

    await runner._fill()  # 采集预判等待，同一轮继续下载。
    scheduler.claim_with_wait.assert_awaited_once_with({CRAWL_CREATOR: 1})
    scheduler.claim.assert_awaited_once_with({DOWNLOAD_VIDEO: 4})
    assert list(runner.running) == [download.attempt_id]
    await asyncio.gather(*runner.jobs())
    handler.assert_awaited_once_with(download)
    scheduler.defer.assert_not_awaited()

    claim_clock.return_value = 279.99
    await runner._fill()
    scheduler.claim_with_wait.assert_awaited_once()
    scheduler.claim.assert_awaited_with({DOWNLOAD_VIDEO: 4})
    claim_clock.return_value = 280
    await runner._fill()
    assert scheduler.claim_with_wait.await_count == 2
    scheduler.defer.assert_not_awaited()


async def test_crawl_policy_backoff_during_claim_returns_late_crawl_and_starts_download(
    claim_clock,
):
    crawl = task(CRAWL_CREATOR, task_id="crawl-1")
    download = task(DOWNLOAD_VIDEO, task_id="download-1")
    scheduler = server()
    entered, finish_claim = asyncio.Event(), asyncio.Event()

    async def claim(_):
        entered.set()
        await finish_claim.wait()
        return [crawl, download], None

    scheduler.claim_with_wait = AsyncMock(side_effect=claim)
    handler = AsyncMock(return_value=None)
    runner = Runner(
        scheduler,
        {CRAWL_CREATOR: handler, DOWNLOAD_VIDEO: handler},
        SLOTS,
        available_identities=lambda: 2,
        publish=AsyncMock(),
        settings=Settings(service_token=TOKEN, crawl_policy_enabled=True),
    )

    filling = asyncio.create_task(runner._fill())
    try:
        await asyncio.wait_for(entered.wait(), 1)
        wait = Wait(360, "采集线路正在冷却", CRAWL, code="crawl_empty_cooldown")
        runner._pause_crawl(wait)
    finally:
        finish_claim.set()
        await filling
    await asyncio.gather(*runner.jobs())
    handler.assert_awaited_once_with(download)
    scheduler.defer.assert_awaited_once_with(
        crawl.attempt_id,
        30,
        wait.reason,
        False,
        None,
    )


@pytest.mark.parametrize("enabled", [True, False])
async def test_crawl_claim_race_uses_configured_policy_or_legacy_wait(claim_clock, enabled):
    crawl = task(CRAWL_CREATOR, task_id="crawl-1")
    wait = Wait(181, "采集线路正在冷却", CRAWL, code="crawl_empty_cooldown")
    scheduler = server()
    scheduler.claim_with_wait = AsyncMock(return_value=([crawl], None))
    scheduler.claim = AsyncMock(return_value=[crawl])
    handler = AsyncMock(side_effect=wait)
    runner = Runner(
        scheduler,
        {CRAWL_CREATOR: handler},
        SLOTS,
        available_identities=lambda: 2,
        publish=AsyncMock(),
        settings=Settings(
            service_token=TOKEN, crawl_policy_enabled=enabled, crawl_require_dynamic_proxy=True
        ),
    )

    await runner._claim({CRAWL_CREATOR: 1})
    await asyncio.gather(*runner.jobs())
    if enabled:
        scheduler.claim_with_wait.assert_awaited_once()
        scheduler.claim.assert_not_awaited()
        assert runner._claim_capacity() == {CRAWL_CREATOR: 0, DOWNLOAD_VIDEO: 4}
        delay = 30
    else:
        scheduler.claim.assert_awaited_once()
        scheduler.claim_with_wait.assert_not_awaited()
        assert runner._claim_capacity() == {CRAWL_CREATOR: 0, DOWNLOAD_VIDEO: 0}
        delay = 181
    scheduler.defer.assert_awaited_once_with(
        crawl.attempt_id,
        delay,
        wait.reason,
        False,
        None,
    )


def events(publish):
    return [entry.args[0] for entry in publish.await_args_list]


@pytest.fixture
def claim_clock(monkeypatch):
    clock = Mock(return_value=100.0)
    monkeypatch.setattr(runner_module, "time", SimpleNamespace(monotonic=clock, time=time.time))
    return clock


async def test_business_retries_use_server_history_and_avoid_failed_lines():
    scheduler, publish = server(), AsyncMock()
    reason = "视频服务器拒绝（403）"
    runner = run_with(scheduler, AsyncMock(side_effect=Retry(reason, "hk")), publish=publish)
    first = task()

    await runner.attempt(first)
    attempt_id, delay, detail, consume, avoid = scheduler.defer.await_args.args
    assert (attempt_id, detail, consume, avoid) == (first.attempt_id, reason, True, "hk")
    assert 48 <= delay <= 72

    second = replace(first, attempt_id=str(uuid4()), attempts=1, history=[f"第 1 次：{reason}"])
    await runner.attempt(second)
    assert 240 <= scheduler.defer.await_args.args[1] <= 360

    third = task(attempts=2, history=[f"第 {i} 次：{reason}" for i in (1, 2)])
    await runner.attempt(third)
    assert scheduler.defer.await_count == 2
    accepted, final = events(publish)[-2:]
    assert accepted["type"] == "accepted" and final["type"] == "download_failed"
    assert final["reason"].count(reason) == 3
    for item in (accepted, final):
        assert item["executor_id"] == scheduler.instance
        assert item["executor_session_id"] == str(scheduler.session_id)
        assert item["attempt_id"] == third.attempt_id


async def test_a_failed_crawl_reports_the_profile_it_read():
    publish = AsyncMock()
    error = Retry("作品列表等待响应超时", "us")
    error.profile = {"handle": "bob"}
    runner = run_with(server(), AsyncMock(side_effect=error), publish=publish)
    await runner.attempt(task(CRAWL_CREATOR, attempts=2))
    final = events(publish)[-1]
    assert (final["conclusion"], final["profile"]) == ("failed", {"handle": "bob"})


@pytest.mark.parametrize(
    ("kind", "wait", "pause"),
    [
        (CRAWL_CREATOR, Wait(30, "没有采集线路：并发已满", CRAWL), 15),
        (DOWNLOAD_VIDEO, Wait(30, "没有采集线路：线路都在冷却或限流", CRAWL), 15),
        (CRAWL_CREATOR, Wait(10, "没有可用身份"), 10),
        (DOWNLOAD_VIDEO, Wait(30, "调度中心连不上"), 15),
    ],
    ids=["crawl-capacity", "crawl-cooldown", "no-identity", "scheduler-unreachable"],
)
async def test_shared_wait_pauses_both_claims_until_deadline(claim_clock, kind, wait, pause):
    blocked = task(kind, "blocked")
    crawl = task(CRAWL_CREATOR, "crawl", "other-batch")
    download = task(DOWNLOAD_VIDEO, "download", "other-batch")
    returning, may_return = asyncio.Event(), asyncio.Event()

    async def defer(*_):
        returning.set()
        await may_return.wait()

    scheduler = server(blocked, crawl, download)
    scheduler.defer.side_effect = defer
    handler = AsyncMock(side_effect=[wait, None, None])
    runner = run_with(scheduler, handler, slots={kind: 1}, available=lambda: 2)
    await runner._fill()
    try:
        [job] = runner.jobs()
        await asyncio.wait_for(returning.wait(), 1)
        runner.slots.update(SLOTS)
        await runner._fill()
        scheduler.claim.assert_awaited_once_with({kind: 1})

        may_return.set()
        await job
        scheduler.defer.assert_awaited_once_with(
            blocked.attempt_id, wait.seconds, wait.reason, False, None
        )
        for _ in range(1, pause):
            claim_clock.return_value += 1
            await runner._fill()
        scheduler.claim.assert_awaited_once()

        claim_clock.return_value += 1
        await runner._fill()
        await asyncio.gather(*runner.jobs())
        assert scheduler.claim.await_args.args == ({CRAWL_CREATOR: 1, DOWNLOAD_VIDEO: 4},)
        assert handler.await_args_list == [call(blocked), call(crawl), call(download)]
    finally:
        await cancel_jobs(runner)


@pytest.mark.parametrize(
    ("seconds", "reason", "pause"),
    [
        (30, "没有下载线路：并发已满", 15),
        (60, "磁盘空间不足", 15),
        (0, "没有下载线路：线路都在冷却或限流", 1),
    ],
    ids=["download-line", "disk-full", "zero-retry-after"],
)
async def test_download_wait_pauses_only_download_claims(claim_clock, seconds, reason, pause):
    blocked = task(task_id="blocked")
    download = task(task_id="download")
    crawl = task(CRAWL_CREATOR, "crawl")
    scheduler = server(blocked, download, crawl)
    handler = AsyncMock(side_effect=[Wait(seconds, reason, DOWNLOAD), None, None])
    runner = run_with(scheduler, handler, slots={DOWNLOAD_VIDEO: 1})
    await runner._fill()
    await asyncio.gather(*runner.jobs())
    scheduler.defer.assert_awaited_once_with(
        blocked.attempt_id, max(seconds, 1), reason, False, None
    )

    runner.slots[CRAWL_CREATOR] = 1
    deadline = claim_clock.return_value + pause
    claim_clock.return_value = deadline - 0.1
    await runner._fill()
    await asyncio.gather(*runner.jobs())
    assert scheduler.claim.await_args_list == [call({DOWNLOAD_VIDEO: 1}), call({CRAWL_CREATOR: 1})]
    assert handler.await_args_list == [call(blocked), call(crawl)]

    claim_clock.return_value = deadline
    await runner._fill()
    await asyncio.gather(*runner.jobs())
    assert scheduler.claim.await_args.args == ({DOWNLOAD_VIDEO: 1},)
    assert handler.await_args_list == [call(blocked), call(crawl), call(download)]


async def test_wait_during_claim_blocks_the_fallback_claim(claim_clock):
    blocked = task()
    wait_now, claiming, may_reply = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def handler(_):
        await wait_now.wait()
        raise Wait(30, "没有下载线路：并发已满", DOWNLOAD)

    async def claim(_):
        claiming.set()
        await may_reply.wait()
        return []

    scheduler = server(blocked)
    runner = run_with(scheduler, handler, slots={DOWNLOAD_VIDEO: 2})
    await runner._fill()
    [job] = runner.jobs()
    runner.slots[CRAWL_CREATOR] = 1
    scheduler.claim.side_effect = claim
    in_transit = asyncio.create_task(runner._fill())
    try:
        await asyncio.wait_for(claiming.wait(), 1)
        wait_now.set()
        await job
        may_reply.set()
        await asyncio.wait_for(in_transit, 1)
        assert scheduler.claim.await_args_list == [
            call({DOWNLOAD_VIDEO: 2}),
            call({CRAWL_CREATOR: 1}),
        ]
    finally:
        await cancel_jobs(runner, in_transit)


async def test_claim_backs_off_when_the_last_idle_identity_is_lost_in_transit(claim_clock):
    active = task()
    available = 1

    async def claim(_):
        nonlocal available
        available = 0
        return [active]

    scheduler, handler = server(), AsyncMock()
    scheduler.claim.side_effect = claim
    runner = run_with(scheduler, handler, slots={DOWNLOAD_VIDEO: 1}, available=lambda: available)
    await runner._fill()
    await asyncio.gather(*runner.jobs())
    handler.assert_not_awaited()
    scheduler.defer.assert_awaited_once_with(
        active.attempt_id, 1, "本机身份或执行名额已变更", False, None
    )

    available = 1
    await runner._fill()
    scheduler.claim.assert_awaited_once()
    claim_clock.return_value += 5
    scheduler.claim.side_effect = None
    scheduler.claim.return_value = []
    await runner._fill()
    assert scheduler.claim.await_count == 2


async def test_claim_loop_backs_off_after_a_connection_failure(claim_clock):
    polled = asyncio.Queue()
    recovered = asyncio.Event()

    def available():
        polled.put_nowait(None)
        return 1

    async def claim(_):
        if scheduler.claim.await_count == 1:
            raise httpx.ConnectError("unavailable")
        recovered.set()
        return []

    scheduler = server()
    scheduler.claim.side_effect = claim
    runner = run_with(scheduler, AsyncMock(), available=available)
    loop = asyncio.create_task(runner.run())
    try:
        await asyncio.wait_for(polled.get(), 1)
        runner.wake()
        await asyncio.wait_for(polled.get(), 1)
        scheduler.claim.assert_awaited_once()

        claim_clock.return_value += 5
        runner.wake()
        await asyncio.wait_for(recovered.wait(), 1)
    finally:
        await cancel_jobs(runner, loop)


async def test_a_deleted_video_ends_at_once():
    scheduler, publish = server(), AsyncMock()
    runner = run_with(scheduler, AsyncMock(side_effect=Gone("视频已删除或不存在")), publish=publish)
    await runner.attempt(task())
    assert events(publish)[-1]["reason"] == "视频已删除或不存在"
    scheduler.defer.assert_not_awaited()


async def test_five_failed_downloads_pause_the_device():
    scheduler = server()
    runner = run_with(scheduler, AsyncMock(side_effect=Retry("连不上视频服务器")))
    for number in range(5):
        await runner.attempt(task(task_id=f"download-{number}"))
    first_pause = runner.paused_until
    assert first_pause > time.time() + 50
    await runner._fill()
    assert DOWNLOAD_VIDEO not in scheduler.claim.await_args.args[0]

    # 暂停期间同波在途失败不再把暂停时间指数叠高；一旦有任意成功则立刻解冻。
    for number in range(5, 8):
        await runner.attempt(task(task_id=f"download-{number}"))
    assert runner.paused_until == first_pause
    runner._attempts[DOWNLOAD_VIDEO] = AsyncMock(return_value=None)
    await runner.attempt(task(task_id="download-ok"))
    assert runner.paused_until == 0.0 and runner._streak == 0


async def test_one_idle_identity_alternates_between_crawl_and_download():
    scheduler = server(
        *(task(CRAWL_CREATOR, f"crawl-{i}") for i in range(4)),
        *(task(DOWNLOAD_VIDEO, f"download-{i}") for i in range(16)),
    )
    handler = AsyncMock(return_value=None)
    runner = run_with(scheduler, handler)

    for count in (1, 4) * 4:
        await runner._fill()
        assert len(runner.jobs()) == count
        await asyncio.gather(*runner.jobs())
    assert [entry.args[0].kind for entry in handler.await_args_list] == [
        CRAWL_CREATOR,
        DOWNLOAD_VIDEO,
        DOWNLOAD_VIDEO,
        DOWNLOAD_VIDEO,
        DOWNLOAD_VIDEO,
    ] * 4
    assert (
        scheduler.claim.await_args_list == [call({CRAWL_CREATOR: 1}), call({DOWNLOAD_VIDEO: 4})] * 4
    )


async def test_one_identity_claims_from_the_other_kind_when_preferred_kind_is_empty():
    scheduler = server(task())
    runner = run_with(scheduler, AsyncMock(return_value=None))
    await runner._fill()
    await asyncio.gather(*runner.jobs())
    assert [entry.args[0] for entry in scheduler.claim.await_args_list] == [
        {CRAWL_CREATOR: 1},
        {DOWNLOAD_VIDEO: 4},
    ]


async def test_runner_pipelines_more_transfers_than_identities_and_allows_crawl(
    tmp_path, monkeypatch
):
    scheduler = server(
        *(task(CRAWL_CREATOR, f"crawl-{i}") for i in range(2)),
        *(task(DOWNLOAD_VIDEO, f"download-{i}") for i in range(4)),
    )
    scheduler.lease = AsyncMock(
        return_value=Lease("lease", "route", {"kind": "direct", "dynamic": False})
    )
    scheduler.release = AsyncMock()
    scheduler.upload = AsyncMock(return_value=204)
    browsers = Browsers("chrome")
    pool = IdentityPool(
        Settings(service_token=TOKEN, profile_root=tmp_path), Mock(), scheduler, browsers
    )
    identity = Identity(
        "ready",
        browser="157",
        warmed_at=time.time(),
        session=Session({"tt_chain_token": "test-token"}, "ua", "157"),
    )
    pool.browser = identity.browser
    pool.identities[identity.id] = identity
    downloader = Downloader(pool, scheduler, browsers, tmp_path / "videos")
    lookup, transfer, crawl = asyncio.Queue(), asyncio.Queue(), asyncio.Event()
    may_resolve, may_finish = asyncio.Event(), asyncio.Event()

    async def address(_, current, borrowed, session):
        assert borrowed is identity and identity.busy and session is identity.session
        lookup.put_nowait(current.task_id)
        await may_resolve.wait()
        return ["https://v16.tiktokcdn.com/video"], None

    async def fetch(_, credentials, referer, candidates, path, progress):
        assert credentials == ("ua", "test-token")
        transfer.put_nowait(progress.task_id)
        await may_finish.wait()
        return "digest"

    async def collect(_):
        assert pool.take() is identity
        try:
            crawl.set()
            await may_finish.wait()
        finally:
            pool.give_back(identity)

    monkeypatch.setattr("video_crawler.download.MIN_FREE", 0)
    monkeypatch.setattr(downloader, "_address", address)
    monkeypatch.setattr(downloader, "_fetch", fetch)
    runner = Runner(
        scheduler,
        {DOWNLOAD_VIDEO: downloader, CRAWL_CREATOR: collect},
        {DOWNLOAD_VIDEO: 3},
        available_identities=lambda: len(pool.available()),
        publish=AsyncMock(),
    )

    await runner._fill()
    try:
        assert await asyncio.wait_for(lookup.get(), 1) == "download-0"
        assert lookup.empty() and identity.busy
        scheduler.claim.assert_awaited_once_with({DOWNLOAD_VIDEO: 3})
        assert runner.busy(DOWNLOAD_VIDEO) == 3
        may_resolve.set()
        transferring = {await asyncio.wait_for(transfer.get(), 1) for _ in range(3)}
        assert transferring == {"download-0", "download-1", "download-2"}
        assert pool.available() == [identity]

        runner.slots[CRAWL_CREATOR] = 2
        await runner._fill()
        await asyncio.wait_for(crawl.wait(), 1)
        assert runner.busy(DOWNLOAD_VIDEO) == 3 and runner.busy(CRAWL_CREATOR) == 1
        assert identity.busy
        assert scheduler.claim.await_args_list == [
            call({DOWNLOAD_VIDEO: 3}),
            call({CRAWL_CREATOR: 1}),
        ]
        may_finish.set()
        await asyncio.gather(*runner.jobs())
        scheduler.defer.assert_not_awaited()
        assert scheduler.upload.await_count == 3
    finally:
        await cancel_jobs(runner)


async def test_available_cache_lets_runner_claim_with_no_idle_identity():
    cached = task(task_id="cached")
    uncached = task(task_id="uncached")
    uncached.body["work"]["work_id"] = "8"
    scheduler = server(task(CRAWL_CREATOR, "crawl"), cached, uncached)
    handler = AsyncMock(return_value=None)
    cache = tiktok.MediaCache()
    cache.remember("busy-profile", "7", ["https://v16.tiktokcdn.com/video"])

    entry = cache.get("7"), ("UA", "token")
    downloader = SimpleNamespace(
        has_any_cached_media=AsyncMock(return_value=True),
        material_capacity_available=AsyncMock(return_value=True),
        cached_media=AsyncMock(side_effect=lambda work_id: entry if work_id == "7" else None),
        download=handler,
    )
    runner = run_with(scheduler, handler, available=lambda: 0, downloader=downloader)
    await runner._fill()
    await asyncio.gather(*runner.jobs())

    scheduler.claim.assert_awaited_once_with({DOWNLOAD_VIDEO: 4})
    handler.assert_awaited_once_with(cached, cached=entry)
    scheduler.defer.assert_awaited_once_with(
        uncached.attempt_id, 1, "本机身份或执行名额已变更", False, None
    )


async def test_static_mode_runs_uncached_download_without_pooled_identities():
    download_task = task()
    scheduler = server(download_task)
    handler = AsyncMock(return_value=None)
    cached = AsyncMock(return_value=False)
    runner = Runner(
        scheduler,
        {DOWNLOAD_VIDEO: handler},
        {DOWNLOAD_VIDEO: 1},
        available_identities=lambda: 0,
        downloader=SimpleNamespace(
            has_any_cached_media=cached,
            material_capacity_available=AsyncMock(return_value=True),
            download=handler,
        ),
        settings=Settings(service_token=TOKEN, crawl_require_dynamic_proxy=False),
        publish=AsyncMock(),
    )

    await runner._fill()
    await asyncio.gather(*runner.jobs())

    scheduler.claim.assert_awaited_once_with({DOWNLOAD_VIDEO: 1})
    handler.assert_awaited_once_with(download_task, cached=CacheState.UNCHECKED)
    cached.assert_not_awaited()
    scheduler.defer.assert_not_awaited()

@pytest.mark.parametrize("before_attempt", [True, False], ids=["claim", "attempt"])
async def test_static_backoff_pauses_only_crawl_at_zero_pooled_capacity(before_attempt):
    waiting = Wait(180, "静态线路退避", CRAWL, code=STATIC_BACKOFF)
    crawl, download = task(CRAWL_CREATOR), task(DOWNLOAD_VIDEO, task_id="download")
    scheduler = server()
    scheduler.claim_with_wait = AsyncMock(
        return_value=([download], waiting) if before_attempt else ([crawl, download], None)
    )
    crawl_handler = AsyncMock(side_effect=waiting)
    download_handler = AsyncMock(return_value=None)
    pause_warm = Mock()
    runner = Runner(
        scheduler,
        {CRAWL_CREATOR: crawl_handler, DOWNLOAD_VIDEO: download_handler},
        SLOTS,
        available_identities=lambda: 0,
        settings=Settings(service_token=TOKEN, crawl_require_dynamic_proxy=False),
        pause_static_warm=pause_warm,
        publish=AsyncMock(),
    )

    await runner._fill()
    await asyncio.gather(*runner.jobs())
    scheduler.claim_with_wait.assert_awaited_once_with(SLOTS)
    download_handler.assert_awaited_once_with(download)
    pause_warm.assert_called_once_with(180)
    assert runner._claim_capacity() == {CRAWL_CREATOR: 0, DOWNLOAD_VIDEO: 4}
    if before_attempt:
        crawl_handler.assert_not_awaited()
        scheduler.defer.assert_not_awaited()
    else:
        crawl_handler.assert_awaited_once_with(crawl)
        scheduler.defer.assert_awaited_once_with(crawl.attempt_id, 180, waiting.reason, False, None)



@pytest.mark.parametrize("terminal", ["video", "video-ready", "defer"])
async def test_heartbeat_revocation_does_not_interrupt_an_in_flight_final_request(
    tmp_path, terminal
):
    active = task()
    settings = Settings(service_token=TOKEN)
    scheduler = Scheduler(settings)
    await scheduler._http.aclose()
    committed, respond = asyncio.Event(), asyncio.Event()
    path = tmp_path / "video.mp4"
    path.write_bytes(b"video")

    async def wire(request):
        if request.url.path.startswith("/api/crawler-services/"):
            assert committed.is_set() and not respond.is_set()
            return httpx.Response(200, json={"revoked_attempts": [active.attempt_id]})
        assert request.url.path.endswith(f"/{terminal}")
        committed.set()
        await respond.wait()
        return httpx.Response(204)

    async def handler(entry):
        if terminal == "defer":
            raise Wait(30, "稍后重试", DOWNLOAD)
        if terminal == "video-ready":
            assert await scheduler.video_ready(entry, 5, "digest") == 204
        else:
            assert await scheduler.upload(entry, path, "digest") == 204

    async with httpx.AsyncClient(
        base_url=settings.scheduler_url, transport=httpx.MockTransport(wire)
    ) as client:
        scheduler._http = client
        runner = run_with(scheduler, handler)
        runner._streak = 1
        job = asyncio.create_task(runner.attempt(active))
        runner.running[active.attempt_id] = active, job
        try:
            async with asyncio.timeout(3):
                await committed.wait()
                reply = await scheduler.register("http://crawler", "test", {}, runner.attempt_ids())
                runner.revoke(reply["revoked_attempts"])
                assert not job.cancelling()
                respond.set()
                await job
        finally:
            await cancel_jobs(runner)
    assert not scheduler.is_finalizing(active.attempt_id)
    assert runner._streak == (1 if terminal == "defer" else 0)


async def test_heartbeat_changes_slots_and_cancels_the_revoked_attempt():
    active = task()
    started, cleaned = asyncio.Event(), asyncio.Event()

    async def handler(current):
        assert current is active
        started.set()
        try:
            await asyncio.Future()
        finally:
            cleaned.set()

    scheduler, publish = server(active), AsyncMock()
    scheduler.register = AsyncMock(
        return_value={
            "crawl_slots": 3,
            "download_slots": 4,
            "warm_slots": 1,
            "identity_target": 6,
            "revoked_attempts": [active.attempt_id, "unknown-attempt"],
        }
    )
    pool = SimpleNamespace(snapshot=Mock(return_value={"ready": 1}), configure=Mock(), warm_slots=0)
    browsers = Browsers("chrome")
    runner = run_with(scheduler, handler, publish=publish)
    await runner._fill()
    await asyncio.wait_for(started.wait(), 1)
    beat = asyncio.create_task(heartbeat(scheduler, "http://crawler", runner, pool, browsers))
    try:
        await asyncio.wait_for(cleaned.wait(), 1)
        await asyncio.gather(*runner.jobs(), return_exceptions=True)
        assert scheduler.register.await_args.args[-1] == {active.attempt_id}
        assert scheduler.register.await_args.args[-2] == {"ready": 1}
        assert runner.attempt_ids() == set()
        assert runner.slots[CRAWL_CREATOR] == 3 and browsers.limit == 4
        pool.configure.assert_called_once_with(6, 1)
        assert [event["type"] for event in events(publish)] == ["accepted"]
        scheduler.defer.assert_not_awaited()
    finally:
        await cancel_jobs(runner, beat)


@pytest.mark.parametrize(
    ("download_slots", "reported_warm_slots", "warm_slots"), [(0, 0, 0), (3, 0, 0), (0, None, 1)]
)
async def test_heartbeat_preserves_zero_slots(download_slots, reported_warm_slots, warm_slots):
    scheduler = server()
    scheduler.register = AsyncMock(
        return_value={
            "crawl_slots": 0,
            "download_slots": download_slots,
            "warm_slots": reported_warm_slots,
            "identity_target": 6,
        }
    )
    configured = asyncio.Event()
    pool = SimpleNamespace(
        snapshot=Mock(), configure=Mock(side_effect=lambda *_: configured.set()), warm_slots=2
    )
    browsers = Browsers("chrome")
    runner = run_with(scheduler, AsyncMock())
    beat = asyncio.create_task(heartbeat(scheduler, "http://crawler", runner, pool, browsers))
    try:
        await asyncio.wait_for(configured.wait(), 1)
        pool.configure.assert_called_once_with(6, warm_slots)
        assert runner.slots == {CRAWL_CREATOR: 0, DOWNLOAD_VIDEO: download_slots}
        assert browsers.limit == warm_slots
        await runner._fill()
        if download_slots:
            scheduler.claim.assert_awaited_once_with({DOWNLOAD_VIDEO: download_slots})
        else:
            scheduler.claim.assert_not_awaited()
    finally:
        await cancel_jobs(runner, beat)


async def test_control_api_pauses_crawl_and_cancels_download_for_the_same_batch():
    crawl, download = task(CRAWL_CREATOR, "t2"), task()
    started, cleaned = asyncio.Queue(), asyncio.Queue()
    returned = asyncio.Event()

    async def handler(current):
        started.put_nowait(current)
        try:
            await asyncio.Future()
        finally:
            cleaned.put_nowait(current)

    async def defer(*_):
        returned.set()

    scheduler = server(crawl, download)
    scheduler.defer.side_effect = defer
    runner = run_with(scheduler, handler, available=lambda: 2)
    pool = SimpleNamespace(summary=Mock(return_value={"ready": 2}))
    app = control_api(TOKEN, runner, pool, scheduler)
    await runner._fill()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://crawler"
    ) as api:
        try:
            assert [await asyncio.wait_for(started.get(), 1) for _ in range(2)] == [crawl, download]
            assert (await api.get("/health")).status_code == 401
            api.headers["Authorization"] = f"Bearer {TOKEN}"
            assert (await api.get("/api/health")).json() == {"status": "ok"}
            assert (await api.get("/progress")).json() == {"crawls": [], "downloads": []}
            assert (await api.post("/api/batches/b1/pause")).status_code == 204
            assert await asyncio.wait_for(cleaned.get(), 1) is crawl
            await asyncio.wait_for(returned.wait(), 1)
            scheduler.defer.assert_awaited_once_with(crawl.attempt_id, 1, "批次已暂停", False, None)
            status = (await api.get("/api/status")).json()
            assert status["paused_batches"] == ["b1"]
            assert status["download"] == {"running": 1, "queued": 0}
            assert (await api.post("/batches/b1/resume")).status_code == 204
            assert not runner.paused_batches
            assert (await api.post("/api/batches/b1/cancel")).status_code == 204
            assert await asyncio.wait_for(cleaned.get(), 1) is download
        finally:
            await cancel_jobs(runner)


async def test_batch_cancel_ignores_a_claim_reply_already_in_transit():
    active = task()
    sent, response = asyncio.Event(), asyncio.Event()

    async def claim(_):
        sent.set()
        await response.wait()
        return [active]

    scheduler, handler = server(), AsyncMock()
    scheduler.claim.side_effect = claim
    runner = run_with(scheduler, handler, slots={DOWNLOAD_VIDEO: 1})
    in_transit = asyncio.create_task(runner._fill())
    try:
        await asyncio.wait_for(sent.wait(), 1)
        runner.cancel(batch_id=active.batch_id)
        response.set()
        await asyncio.wait_for(in_transit, 1)
        assert not runner.running
        handler.assert_not_awaited()
    finally:
        await cancel_jobs(runner, in_transit)


async def test_new_claim_uses_server_batch_state_when_resume_notice_was_missed():
    crawl = task(CRAWL_CREATOR)
    handler = AsyncMock(return_value={"conclusion": "ok"})
    runner = run_with(server(crawl), handler)
    runner.pause(crawl.batch_id)

    await runner._fill()
    await asyncio.gather(*runner.jobs())
    handler.assert_awaited_once_with(crawl)
    assert not runner.paused_batches


async def test_revocation_during_timeout_cleanup_lets_cleanup_finish_without_retrying(monkeypatch):
    monkeypatch.setitem(runner_module.LIMITS, DOWNLOAD_VIDEO, 0.01)
    active = task()
    closing, may_close = asyncio.Event(), asyncio.Event()

    async def handler(_):
        try:
            await asyncio.Future()
        finally:
            closing.set()
            await may_close.wait()

    scheduler, publish = server(active), AsyncMock()
    runner = run_with(scheduler, handler, publish=publish)
    await runner._fill()
    try:
        [job] = runner.jobs()
        await asyncio.wait_for(closing.wait(), 1)
        assert runner.attempt_ids() == {active.attempt_id}
        runner.revoke([active.attempt_id])
        assert job.cancelling() == 1
        may_close.set()
        await asyncio.wait_for(asyncio.gather(job, return_exceptions=True), 1)
        assert job.cancelled()
        assert [event["type"] for event in events(publish)] == ["accepted"]
        scheduler.defer.assert_not_awaited()
    finally:
        may_close.set()
        await cancel_jobs(runner)


async def test_redis_retry_preserves_the_result_id_and_keeps_the_attempt_in_heartbeat():
    active = task(CRAWL_CREATOR)
    sent = []
    failed = asyncio.Event()
    loop = asyncio.get_running_loop()

    def enqueue(message):
        assert (message.queue_name, message.actor_name) == ("crawler.events", "crawler_event")
        [item] = message.args
        sent.append(item)
        if item["type"] == "crawled" and not failed.is_set():
            loop.call_soon_threadsafe(failed.set)
            raise RedisConnectionError("unavailable")

    broker = SimpleNamespace(enqueue=enqueue)
    runner = run_with(
        server(active),
        AsyncMock(return_value={"conclusion": "private"}),
        publish=partial(publish_event, broker),
    )
    await runner._fill()
    try:
        [job] = runner.jobs()
        await asyncio.wait_for(failed.wait(), 1)
        assert runner.attempt_ids() == {active.attempt_id}
        await asyncio.wait_for(job, 3)
        assert [item["type"] for item in sent] == ["accepted", "crawled", "crawled"]
        assert sent[-2] == sent[-1]
    finally:
        await cancel_jobs(runner)


async def test_download_progress_and_identity_are_released_when_control_cancels(
    tmp_path, monkeypatch
):
    monkeypatch.setattr("video_crawler.download.MIN_FREE", 0)
    started = asyncio.Event()

    async def wait_for_line(*args, **kwargs):
        started.set()
        await asyncio.Future()

    active = task()
    settings = Settings(
        service_token=TOKEN, profile_root=tmp_path, crawl_require_dynamic_proxy=True
    )
    scheduler = server(active)
    scheduler.lease = wait_for_line
    browsers = Browsers("chrome")
    pool = IdentityPool(settings, Mock(), scheduler, browsers)
    identity = Identity(
        "ready",
        browser="157",
        warmed_at=time.time(),
        session=Session({"tt_chain_token": "test-token"}, "ua", "157"),
    )
    pool.browser = identity.browser
    pool.identities[identity.id] = identity
    downloader = Downloader(pool, scheduler, browsers, tmp_path / "videos")
    runner = run_with(scheduler, downloader)
    app = control_api(
        TOKEN,
        runner,
        pool,
        scheduler,
        downloads=downloader.progress,
        download_speed=downloader.download_speed,
    )
    await runner._fill()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://crawler"
    ) as api:
        try:
            await asyncio.wait_for(started.wait(), 1)
            [job] = runner.jobs()
            assert identity.busy
            assert (await api.get("/api/download-progress")).status_code == 401
            api.headers["Authorization"] = f"Bearer {TOKEN}"
            response = await api.get("/api/download-progress")
            assert response.headers["X-Download-Bytes-Per-Second"] == "0"
            assert response.json() == [
                {
                    "task_id": "t1",
                    "work_id": "7",
                    "stage": "preparing",
                    "received_bytes": 0,
                    "total_bytes": None,
                }
            ]
            assert (await api.post("/api/tasks/t1/cancel")).status_code == 204
            await asyncio.gather(job, return_exceptions=True)
            assert (await api.get("/api/download-progress")).json() == []
            assert pool.available() == [identity]
        finally:
            await cancel_jobs(runner)


async def test_the_chrome_limit_can_grow_while_running():
    browsers = Browsers("chrome")
    await browsers.resize(1)

    async def another():
        async with browsers._slot():
            pass

    async with browsers._slot():
        waiting = asyncio.create_task(another())
        await asyncio.sleep(0.05)
        assert not waiting.done()
        await browsers.resize(2)
        await asyncio.wait_for(waiting, 1)


@pytest.fixture
def pipeline(tmp_path, monkeypatch):
    def make(tasks, *, slots=2, queue_size=2, concurrency=1, remote=False):
        scheduler = server(*tasks)
        scheduler.video_ready = AsyncMock(return_value=204)
        scheduler.upload = AsyncMock(return_value=204)
        publish = AsyncMock()
        incoming, extracting = asyncio.Queue(), asyncio.Queue()
        downloaded = asyncio.Event()
        source = tmp_path / "downloads"
        shared = (
            None
            if remote
            else SharedMaterials(tmp_path / "materials", max_waiting=20, max_age_seconds=3600)
        )

        async def download(task, progress, path, *, cached):
            assert cached is CacheState.UNCHECKED
            path.write_bytes(b"validated mp4")
            progress.stage = "downloading"
            progress.received_bytes = progress.total_bytes = path.stat().st_size
            incoming.put_nowait(task)
            await downloaded.wait()
            return "raw-sha256"

        async def make_bundle(source, target, original_digest):
            target.write_bytes(b"tar")
            released = asyncio.Event()
            extracting.put_nowait((source, released))
            await released.wait()
            return Bundle(target.stat().st_size, source.stem, 0)

        extractor = SimpleNamespace(create=make_bundle)
        downloader = Downloader(
            Mock(), scheduler, Mock(), source, preextractor=extractor, materials=shared, min_free=0
        )
        monkeypatch.setattr(downloader, "_download", download)
        runner = Runner(
            scheduler,
            {DOWNLOAD_VIDEO: downloader},
            {DOWNLOAD_VIDEO: slots},
            available_identities=lambda: 1,
            publish=publish,
            downloader=downloader,
            settings=Settings(
                service_token=TOKEN,
                preextract_media=True,
                preextract_queue_size=queue_size,
                preextract_concurrency=concurrency,
                deliver_concurrency=1,
                deliver_queue_size=1,
            ),
        )
        return SimpleNamespace(
            runner=runner,
            scheduler=scheduler,
            downloader=downloader,
            extractor=extractor,
            incoming=incoming,
            extracting=extracting,
            downloaded=downloaded,
            source=source,
            shared=shared,
            publish=publish,
        )

    return make


@pytest.mark.skipif(
    not (shutil.which("ffmpeg") and shutil.which("ffprobe")), reason="FFmpeg required"
)
async def test_real_ffmpeg_extracts_next_tar_while_previous_upload_is_blocked(
    pipeline, tmp_path, monkeypatch, caplog
):
    tasks = [task(task_id=f"transfer-{index}") for index in range(2)]
    p = pipeline(tasks, remote=True)
    raw = tmp_path / "input.mp4"
    await preextract._run(
        "ffmpeg",
        "-v",
        "error",
        "-f",
        "lavfi",
        "-i",
        "color=c=blue:s=128x96:r=24:d=3",
        "-f",
        "lavfi",
        "-i",
        "sine=f=700:r=16000",
        "-c:v",
        "libx264",
        "-c:a",
        "aac",
        "-shortest",
        str(raw),
    )
    real = preextract.Preextractor(Settings(service_token=TOKEN))
    built = asyncio.Queue()
    uploading, finish_upload = asyncio.Event(), asyncio.Event()
    caplog.set_level("INFO", logger=preextract.upload_metrics.name)

    async def download_video(task, progress, path):
        shutil.copyfile(raw, path)
        return hashlib.sha256(path.read_bytes()).hexdigest()

    async def make_bundle(source, target, digest):
        bundle = await real.create(source, target, digest)
        built.put_nowait((source, target))
        return bundle

    async def upload(task, path, sha256, *, timeout):
        assert hashlib.sha256(path.read_bytes()).hexdigest() == sha256
        uploading.set()
        await finish_upload.wait()
        return 204

    monkeypatch.setattr(p.downloader, "_download", download_video)
    p.extractor.create = make_bundle
    p.scheduler.upload.side_effect = upload
    claim_loop = asyncio.create_task(p.runner.run())
    try:
        async with asyncio.timeout(15):
            await uploading.wait()
            for _ in tasks:
                source, target = await built.get()
                assert not source.exists()
                with tarfile.open(target) as bundle:
                    assert {"manifest.json", "frames/000.jpg", "audio/000.mp3"} <= set(
                        bundle.getnames()
                    )
            assert p.runner.preextract_status() == {"pending": 0, "running": 0}
            p.scheduler.upload.assert_awaited_once()
            assert p.runner.attempt_ids() == {entry.attempt_id for entry in tasks}
            finish_upload.set()
            await p.runner.shutdown(claim_loop, 5)
    finally:
        if not claim_loop.done():
            await p.runner.shutdown(claim_loop, 0)
    assert p.scheduler.upload.await_count == 2
    assert not list(p.source.iterdir())
    assert sum("preextract_queue_wait_ms=" in message for message in caplog.messages) == 2
    assert sum("deliver_queue_wait_ms=" in message for message in caplog.messages) == 2


@pytest.mark.parametrize("outcome", ["success", "exhausted", "forbidden"])
async def test_pipeline_reuses_the_tar_for_transient_put_failures(pipeline, monkeypatch, outcome):
    entry = task()
    p = pipeline([entry], remote=True)
    delays = AsyncMock()
    monkeypatch.setattr(download.asyncio, "sleep", delays)
    uploads = []

    async def upload(task, path, sha256, *, timeout):
        uploads.append((task.attempt_id, path, sha256, path.read_bytes()))
        assert task.attempt_id in p.runner.attempt_ids()
        if outcome == "forbidden":
            return 403
        if outcome == "exhausted" or len(uploads) < 3:
            raise httpx.ConnectError("connection interrupted")
        return 204

    async def defer(attempt_id, *_):
        assert attempt_id in p.runner.attempt_ids()
        assert not list(p.source.iterdir())

    p.scheduler.upload.side_effect = upload
    p.scheduler.defer.side_effect = defer
    p.downloaded.set()
    claim_loop = asyncio.create_task(p.runner.run())
    try:
        async with asyncio.timeout(4):
            source, finish = await p.extracting.get()
            finish.set()
            await asyncio.gather(*p.runner.jobs())
    finally:
        await p.runner.shutdown(claim_loop, 0)
    assert uploads == [(entry.attempt_id, source.with_suffix(".tar"), source.stem, b"tar")] * (
        1 if outcome == "forbidden" else 3
    )
    assert delays.await_args_list == ([] if outcome == "forbidden" else [call(1), call(3)])
    assert p.scheduler.defer.await_count == (0 if outcome == "success" else 1)
    assert p.extracting.empty()
    assert not list(p.source.iterdir())


async def test_hung_material_put_attempts_retry_the_same_tar_before_deferring(
    pipeline, monkeypatch
):
    entry = task()
    p = pipeline([entry], remote=True)
    settings = Settings(service_token=TOKEN)
    scheduler = Scheduler(settings)
    await scheduler._http.aclose()
    payloads = []
    timeout = 0.02
    delays = AsyncMock()
    monkeypatch.setattr(download, "MATERIAL_PUT_TIMEOUT_SECONDS", timeout)
    monkeypatch.setattr(download.asyncio, "sleep", delays)

    async def hung_put(request):
        assert request.method == "PUT"
        assert request.headers["X-Attempt-ID"] == entry.attempt_id
        assert set(request.extensions["timeout"].values()) == {timeout}
        payloads.append(request.content)
        await asyncio.Future()

    async def defer(*_):
        assert len(payloads) == 3
        assert not list(p.source.iterdir())

    async with httpx.AsyncClient(
        base_url=settings.scheduler_url, transport=httpx.MockTransport(hung_put)
    ) as client:
        scheduler._http = client
        p.scheduler.upload.side_effect = scheduler.upload
        p.scheduler.defer.side_effect = defer
        p.downloaded.set()
        claim_loop = asyncio.create_task(p.runner.run())
        try:
            async with asyncio.timeout(4):
                source, finish = await p.extracting.get()
                finish.set()
                await asyncio.gather(*p.runner.jobs())
        finally:
            await p.runner.shutdown(claim_loop, 0)

    assert payloads == [b"tar"] * 3
    assert delays.await_args_list == [call(1), call(3)]
    assert p.scheduler.upload.await_args_list == [
        call(entry, source.with_suffix(".tar"), source.stem, timeout=timeout)
    ] * 3
    p.scheduler.defer.assert_awaited_once()


async def test_pipeline_releases_extractor_under_delivery_backpressure_and_cleans_on_shutdown(
    pipeline,
):
    tasks = [task(task_id=f"transfer-{index}") for index in range(6)]
    p = pipeline(tasks, slots=10, queue_size=1, remote=True)
    upload_started = asyncio.Event()
    upload_cancelled = asyncio.Event()

    async def upload(*_, timeout):
        upload_started.set()
        try:
            await asyncio.Future()
        finally:
            upload_cancelled.set()

    p.scheduler.upload.side_effect = upload
    p.downloaded.set()
    claim_loop = asyncio.create_task(p.runner.run())
    try:
        async with asyncio.timeout(4):
            for _ in range(3):
                _, finish = await p.extracting.get()
                finish.set()
            await upload_started.wait()
            source, _ = await p.extracting.get()
            assert source.name == f"{tasks[3].task_id}-{tasks[3].run}-{tasks[3].attempt_id}.mp4"
            assert list(p.source.glob("*.mp4")) == [source]
            assert p.runner.preextract_status() == {"pending": 0, "running": 1}
            assert p.runner._deliver_reserved == 2
            assert p.runner._capacity()[DOWNLOAD_VIDEO] == 0
            assert p.runner.attempt_ids() == {entry.attempt_id for entry in tasks[:4]}
            p.scheduler.upload.assert_awaited_once()
            await p.runner.shutdown(claim_loop, 0.01)
    finally:
        if not claim_loop.done():
            await p.runner.shutdown(claim_loop, 0)
    assert upload_cancelled.is_set()
    p.scheduler.upload.assert_awaited_once()
    assert not list(p.source.iterdir())
    assert not p.runner.attempt_ids()


@pytest.mark.parametrize(
    ("dynamic", "enabled", "attempts", "delay"),
    [
        (True, True, 0, 7),
        (True, True, 1, 19),
        (False, True, 1, 300),
        (True, False, 0, 60),
        (True, True, 2, None),
    ],
)
async def test_dynamic_crawl_fast_retry_preserves_avoid_and_attempt_limit(
    monkeypatch, dynamic, enabled, attempts, delay
):
    monkeypatch.setenv("VC_CRAWL_DYNAMIC_RETRY_SECONDS", "[7,19]")
    monkeypatch.setattr(runner_module.random, "uniform", lambda *_: 1)
    entry = task(CRAWL_CREATOR, attempts=attempts)
    scheduler = server(entry)
    publish = AsyncMock()
    handler = AsyncMock(
        side_effect=Retry("browser context closed", "proxy:1", fast_dynamic_retry=dynamic)
    )
    runner = Runner(
        scheduler,
        {CRAWL_CREATOR: handler},
        {CRAWL_CREATOR: 1},
        available_identities=lambda: 1,
        publish=publish,
        settings=Settings(
            service_token=TOKEN, crawl_dynamic_fast_mode=enabled, crawl_require_dynamic_proxy=True
        ),
    )
    await runner._fill()
    await asyncio.gather(*runner.jobs())
    if delay is None:
        scheduler.defer.assert_not_awaited()
        assert publish.await_args.args[0]["conclusion"] == "failed"
    else:
        scheduler.defer.assert_awaited_once_with(
            entry.attempt_id, delay, "browser context closed", True, "proxy:1"
        )


@pytest.mark.parametrize(("slots", "capacity", "next_claim"), [(2, 3, 2), (4, 2, 1)])
async def test_pipeline_reserves_capacity_and_refills_while_extraction_is_busy(
    pipeline, slots, capacity, next_claim
):
    tasks = [task(task_id=f"transfer-{index}") for index in range(6)]
    p = pipeline(tasks, slots=slots, queue_size=capacity)
    runner = p.runner
    claim_loop = asyncio.create_task(runner.run())
    try:
        async with asyncio.timeout(5):
            assert {(await p.incoming.get()).attempt_id for _ in range(2)} == {
                entry.attempt_id for entry in tasks[:2]
            }
            assert runner.busy(DOWNLOAD_VIDEO) == 2
            assert runner._capacity()[DOWNLOAD_VIDEO] == 0
            p.downloaded.set()  # Both transfers complete in the same event loop turn.
            first_source, first_release = await p.extracting.get()
            assert first_source.exists()
            count = 2 + next_claim
            assert {(await p.incoming.get()).attempt_id for _ in range(next_claim)} == {
                entry.attempt_id for entry in tasks[2:count]
            }
            assert p.scheduler.claim.await_args_list == [
                call({DOWNLOAD_VIDEO: 2}),
                call({DOWNLOAD_VIDEO: next_claim}),
            ]
            assert runner.busy(DOWNLOAD_VIDEO) == 0
            assert runner.preextract_status() == {"pending": capacity, "running": 1}
            assert runner._capacity()[DOWNLOAD_VIDEO] == 0
            assert runner.attempt_ids() == {entry.attempt_id for entry in tasks[:count]}
            assert p.extracting.empty()
            assert p.incoming.empty()

            first_release.set()
            _, second_release = await p.extracting.get()
            assert second_release is not first_release
            assert await p.incoming.get() == tasks[count]
    finally:
        await runner.shutdown(claim_loop, 0)
    assert list(p.source.iterdir()) == []


async def test_pipeline_removes_progress_but_renews_original_attempt_through_ready(pipeline):
    first, second = task(task_id="first"), task(task_id="second")
    p = pipeline([first, second])
    ready = asyncio.get_running_loop().create_future()
    finish_ready = asyncio.Event()

    async def video_ready(task, size, sha256):
        assert (p.shared.root / sha256).read_bytes() == b"tar"
        assert size == 3
        if not ready.done():
            ready.set_result(task.attempt_id)
            await finish_ready.wait()
        return 204

    p.scheduler.video_ready.side_effect = video_ready
    app = control_api(TOKEN, p.runner, Mock(), p.scheduler, p.downloader.progress)
    client = httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://crawler",
        headers={"Authorization": f"Bearer {TOKEN}"},
    )
    claim_loop = asyncio.create_task(p.runner.run())
    try:
        async with client, asyncio.timeout(5):
            for _ in range(2):
                await p.incoming.get()
            progress = (await client.get("/api/download-progress")).json()
            assert [entry["stage"] for entry in progress] == ["downloading", "downloading"]
            assert all(entry["received_bytes"] == entry["total_bytes"] for entry in progress)

            p.downloaded.set()
            source, release = await p.extracting.get()
            assert (await client.get("/api/download-progress")).json() == []
            assert p.runner.busy(DOWNLOAD_VIDEO) == 0
            assert p.runner.attempt_ids() == {first.attempt_id, second.attempt_id}
            release.set()
            completed_id = await ready
            _, release = await p.extracting.get()
            assert not source.exists()
            ids = {first.attempt_id, second.attempt_id}
            assert p.runner.attempt_ids() == ids
            assert p.runner.preextract_status() == {"pending": 0, "running": 1}
            _, first_job = p.runner._processing[completed_id]
            finish_ready.set()
            await first_job
            assert p.runner.attempt_ids() == ids - {completed_id}
            release.set()
            await asyncio.gather(*p.runner.jobs())
            assert p.runner.attempt_ids() == set()
    finally:
        await p.runner.shutdown(claim_loop, 0)
    assert list(p.source.iterdir()) == []
    assert p.scheduler.video_ready.await_count == 2


@pytest.mark.parametrize("failure", ["extract", "delivery", "terminal"])
async def test_pipeline_failure_cleans_artifacts_before_reporting(pipeline, failure):
    claimed = task(attempts=2 if failure == "terminal" else 0)
    p = pipeline([claimed])
    reporting, finish_report = asyncio.Event(), asyncio.Event()

    async def create(source, target, _digest):
        target.write_bytes(b"partial tar")
        if failure != "delivery":
            raise RuntimeError("extraction failed")
        return Bundle(target.stat().st_size, "tar-digest", 0)

    async def report(*args):
        if args[0] == claimed.attempt_id or args[0]["type"] == "download_failed":
            assert list(p.source.iterdir()) == []
            reporting.set()
            await finish_report.wait()

    p.extractor.create = create
    p.scheduler.video_ready.return_value = 422
    p.scheduler.defer.side_effect = report
    p.publish.side_effect = report
    p.downloaded.set()
    claim_loop = asyncio.create_task(p.runner.run())
    try:
        await asyncio.wait_for(reporting.wait(), 5)
        assert p.runner.attempt_ids() == {claimed.attempt_id}
        assert p.runner.busy(DOWNLOAD_VIDEO) == 0
        assert p.runner.preextract_status() == {"pending": 0, "running": 0}
        finish_report.set()
        await asyncio.wait_for(asyncio.gather(*p.runner.jobs()), 5)
        assert p.runner.attempt_ids() == set()
    finally:
        await p.runner.shutdown(claim_loop, 0)
    if failure == "terminal":
        result = p.publish.await_args.args[0]
        assert result["type"] == "download_failed"
        assert result["attempt_id"] == claimed.attempt_id
        assert "extraction failed" in result["reason"]
        p.scheduler.defer.assert_not_awaited()
    else:
        attempt_id, _, reason, consume, _ = p.scheduler.defer.await_args.args
        assert (attempt_id, consume) == (claimed.attempt_id, True)
        assert ("extraction failed" if failure == "extract" else "SHA-256") in reason


async def test_pipeline_shutdown_drains_queued_and_running_attempts(pipeline):
    first, second, unclaimed = [task(task_id=f"task-{index}") for index in range(3)]
    p = pipeline([first, second, unclaimed])
    claim_loop = asyncio.create_task(p.runner.run())
    try:
        async with asyncio.timeout(5):
            for _ in range(2):
                await p.incoming.get()
            shutdown = asyncio.create_task(p.runner.shutdown(claim_loop, 4))
            await asyncio.shield(claim_loop)
            p.downloaded.set()
            _, release = await p.extracting.get()
            assert p.runner.preextract_status() == {"pending": 1, "running": 1}
            assert p.runner.attempt_ids() == {first.attempt_id, second.attempt_id}
            assert not shutdown.done()
            release.set()
            _, release = await p.extracting.get()
            release.set()
            await shutdown
    finally:
        if not claim_loop.done() or p.runner.jobs():
            await p.runner.shutdown(claim_loop, 0)
    p.scheduler.claim.assert_awaited_once_with({DOWNLOAD_VIDEO: 2})
    assert {entry.args[0].attempt_id for entry in p.scheduler.video_ready.await_args_list} == {
        first.attempt_id,
        second.attempt_id,
    }
    assert p.runner.attempt_ids() == set()
    assert p.runner.preextract_status() == {"pending": 0, "running": 0}
    assert list(p.source.iterdir()) == []


async def test_pipeline_shutdown_timeout_cleans_queued_files_and_kills_child(pipeline, monkeypatch):
    p = pipeline([task(task_id="running"), task(task_id="queued")])
    spawned = asyncio.Queue()
    spawn = asyncio.create_subprocess_exec

    async def capture_process(*args, **kwargs):
        process = await spawn(*args, **kwargs)
        spawned.put_nowait(process)
        return process

    async def create(source, target, _digest):
        target.write_bytes(b"partial tar")
        await preextract._run(sys.executable, "-c", "import time; time.sleep(60)")

    p.extractor.create = create
    monkeypatch.setattr(asyncio, "create_subprocess_exec", capture_process)
    p.downloaded.set()
    claim_loop = asyncio.create_task(p.runner.run())
    try:
        async with asyncio.timeout(5):
            process = await spawned.get()
            assert p.runner.preextract_status() == {"pending": 1, "running": 1}
            [deadline] = [
                deadline
                for deadline in p.runner._processing_deadlines.values()
                if deadline.when() is not None
            ]
            await p.runner.shutdown(claim_loop, 0.01)
            assert deadline.when() is None  # The old timeout cannot interrupt subprocess cleanup.
            assert process.returncode is not None
    finally:
        if not claim_loop.done() or p.runner.jobs():
            await p.runner.shutdown(claim_loop, 0)
    assert spawned.empty()
    assert p.runner.jobs() == []
    assert p.runner.attempt_ids() == set()
    assert p.runner.preextract_status() == {"pending": 0, "running": 0}
    assert list(p.source.iterdir()) == []
    p.scheduler.video_ready.assert_not_awaited()


@pytest.mark.parametrize("delivery", ["defer", "result"])
async def test_pipeline_backpressure_counts_persistently_failing_reports(pipeline, delivery):
    tasks = [
        task(task_id=f"transfer-{index}", attempts=2 if delivery == "result" else 0)
        for index in range(20)
    ]
    p = pipeline(tasks, slots=10, queue_size=2)
    reports = asyncio.Queue()

    async def extract(*args):
        raise Retry("extraction failed")

    async def defer(attempt_id, *args):
        reports.put_nowait(attempt_id)
        raise httpx.ConnectError("scheduler unavailable")

    async def publish(event):
        if event["type"] == "download_failed":
            reports.put_nowait(event["attempt_id"])
            raise RedisConnectionError("broker unavailable")

    p.extractor.create = extract
    p.scheduler.defer.side_effect = defer
    p.publish.side_effect = publish
    p.downloaded.set()
    claim_loop = asyncio.create_task(p.runner.run())
    try:
        async with asyncio.timeout(5):
            assert {await reports.get(), await reports.get()} == {
                entry.attempt_id for entry in tasks[:2]
            }
            assert p.runner.preextract_status() == {"pending": 0, "running": 0}
            assert p.runner.attempt_ids() == {entry.attempt_id for entry in tasks[:2]}
            for _ in range(5):
                await p.runner._fill()
            p.scheduler.claim.assert_awaited_once_with({DOWNLOAD_VIDEO: 2})

            p.runner.revoke([tasks[0].attempt_id])
            assert await reports.get() == tasks[2].attempt_id
            assert p.runner.attempt_ids() == {entry.attempt_id for entry in tasks[1:3]}
            assert p.scheduler.claim.await_args_list == [
                call({DOWNLOAD_VIDEO: 2}),
                call({DOWNLOAD_VIDEO: 1}),
            ]
    finally:
        await p.runner.shutdown(claim_loop, 0)
    assert p.runner.jobs() == []


async def test_active_attempt_budget_is_shared_across_kinds_and_returns(monkeypatch):
    monkeypatch.setattr(runner_module, "MAX_ACTIVE_ATTEMPTS", 4)
    returned = task(task_id="returning")
    crawls = [task(CRAWL_CREATOR, task_id=f"crawl-{index}") for index in range(4)]
    downloads = [task(task_id=f"download-{index}") for index in range(4)]
    scheduler = server(*crawls, *downloads)
    hold = asyncio.Event()

    async def defer(*args):
        await hold.wait()

    async def execute(*args):
        await hold.wait()

    scheduler.defer.side_effect = defer
    runner = run_with(
        scheduler, execute, slots={CRAWL_CREATOR: 2, DOWNLOAD_VIDEO: 10}, available=lambda: 10
    )
    runner._return(returned, "try later")
    try:
        await runner._fill()
        await runner._fill()
        scheduler.claim.assert_awaited_once_with({CRAWL_CREATOR: 2, DOWNLOAD_VIDEO: 1})
        assert runner.attempt_ids() == {
            returned.attempt_id,
            crawls[0].attempt_id,
            crawls[1].attempt_id,
            downloads[0].attempt_id,
        }
    finally:
        await cancel_jobs(runner)


@pytest.mark.parametrize("http_finishes_first", [False, True])
async def test_uvicorn_signal_starts_shutdown_during_http_drain(
    pipeline, monkeypatch, http_finishes_first
):
    first, second = task(task_id="in-flight"), task(task_id="unclaimed")
    p = pipeline([first, second], slots=1)
    claim_loop = asyncio.create_task(p.runner.run())
    started, http_shutdown, cleanup_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
    release_http, http_finished, cleaned = asyncio.Event(), asyncio.Event(), asyncio.Event()
    events = []

    async def cleanup():
        events.append("cleanup started")
        cleanup_started.set()
        await p.runner.shutdown(claim_loop, 4)
        events.append("resources closed")
        cleaned.set()

    async def startup(server, sockets=None):
        server.started = True
        started.set()

    async def shutdown(server, sockets=None):
        http_shutdown.set()
        await release_http.wait()
        http_finished.set()

    def raise_signal(sig):
        assert sig == signal.SIGTERM
        assert cleaned.is_set()
        events.append("signal reraised")

    monkeypatch.setattr(uvicorn.Server, "startup", startup)
    monkeypatch.setattr(uvicorn.Server, "shutdown", shutdown)
    monkeypatch.setattr(signal, "raise_signal", raise_signal)
    server = CrawlerServer(uvicorn.Config(Mock(), lifespan="off"), p.runner.stop_claiming, cleanup)
    serving = asyncio.create_task(server.serve())
    try:
        async with asyncio.timeout(5):
            await started.wait()
            assert await p.incoming.get() == first
            server.handle_exit(signal.SIGTERM, None)
            assert not p.runner._claiming  # Synchronous with the exit request.
            await cleanup_started.wait()
            await http_shutdown.wait()
            assert p.runner.attempt_ids() == {first.attempt_id}
            assert not cleaned.is_set()
            if http_finishes_first:
                release_http.set()
                await http_finished.wait()
                assert not serving.done()
            p.downloaded.set()
            _, release = await p.extracting.get()
            release.set()
            await cleaned.wait()
            if not http_finishes_first:
                assert not serving.done()
            p.scheduler.video_ready.assert_awaited_once()
            release_http.set()
            await asyncio.shield(serving)
            await server.finish_cleanup()  # Same fallback called in the outer finally.
            assert events == ["cleanup started", "resources closed", "signal reraised"]
            p.scheduler.claim.assert_awaited_once_with({DOWNLOAD_VIDEO: 1})
    finally:
        release_http.set()
        if not serving.done():
            serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await server.finish_cleanup()


async def test_shutdown_is_bounded_when_material_move_is_blocked(pipeline, monkeypatch, caplog):
    p = pipeline([task()], slots=1)
    loop = asyncio.get_running_loop()
    move_started, move_finished = asyncio.Event(), asyncio.Event()
    release_move = Event()
    worker = []
    original_place = SharedMaterials.place

    def blocked_move(_source, target):
        worker.append(current_thread())
        target.write_bytes(b"partial tar")
        loop.call_soon_threadsafe(move_started.set)
        release_move.wait(5)
        target.write_bytes(b"complete tar")

    def place(*args, **kwargs):
        try:
            return original_place(*args, **kwargs)
        finally:
            loop.call_soon_threadsafe(move_finished.set)

    monkeypatch.setattr(materials.shutil, "move", blocked_move)
    monkeypatch.setattr(SharedMaterials, "place", place)
    monkeypatch.setattr(download, "MATERIAL_CANCEL_SECONDS", 0.02)
    monkeypatch.setattr(runner_module, "SHUTDOWN_CANCEL_SECONDS", 0.1)
    p.downloaded.set()
    claim_loop = asyncio.create_task(p.runner.run())
    try:
        async with asyncio.timeout(3):
            _, release_bundle = await p.extracting.get()
            release_bundle.set()
            await move_started.wait()
        async with asyncio.timeout(1):
            await p.runner.shutdown(claim_loop, 0)
        assert worker[0].daemon and not move_finished.is_set()
        assert "等待素材移动停止超时" in caplog.text
        assert p.runner.jobs() == []
        assert list(p.source.iterdir()) == []
        p.scheduler.video_ready.assert_not_awaited()

        next_source = p.source / "next.tar"
        next_source.write_bytes(b"tar")
        queued_move = asyncio.create_task(p.downloader._deliver(task(), next_source, "next"))
        try:
            done, _ = await asyncio.wait([queued_move], timeout=0.05)
            assert not done and len(worker) == 1
            assert next_source.read_bytes() == b"tar"
        finally:
            queued_move.cancel()
            await asyncio.gather(queued_move, return_exceptions=True)
    finally:
        release_move.set()
        if worker:
            await asyncio.wait_for(move_finished.wait(), 2)
        if not claim_loop.done() or p.runner.jobs():
            await p.runner.shutdown(claim_loop, 0)
    assert list(p.shared.root.iterdir()) == []


async def test_shutdown_cancel_wait_is_bounded_if_attempt_cleanup_stalls(monkeypatch, caplog):
    attempt_started, release_cleanup = asyncio.Event(), asyncio.Event()

    async def execute(_task):
        attempt_started.set()
        try:
            await asyncio.Future()
        finally:
            await release_cleanup.wait()

    scheduler = server(task())
    runner = run_with(scheduler, execute)
    monkeypatch.setattr(runner_module, "SHUTDOWN_CANCEL_SECONDS", 0.02)
    claim_loop = asyncio.create_task(runner.run())
    try:
        async with asyncio.timeout(1):
            await attempt_started.wait()
            await runner.shutdown(claim_loop, 0)
        assert "取消后仍有 1 个任务未完成清理" in caplog.text
        [pending] = runner.jobs()
        assert not pending.done()
    finally:
        release_cleanup.set()
        await asyncio.gather(claim_loop, *runner.jobs(), return_exceptions=True)

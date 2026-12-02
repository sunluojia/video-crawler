"""身份池的快照和账号池页面的操作，见爬取方案第 6.3 节。"""

import asyncio
import json
import time
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr

from video_crawler import crawl, identities
from video_crawler.api import control_api
from video_crawler.browser import Browsers, Session, _HotContext
from video_crawler.errors import Retry, Wait
from video_crawler.identities import Identity, IdentityPool
from video_crawler.runner import CRAWL_CREATOR, Runner
from video_crawler.scheduler import CRAWL, STATIC_BACKOFF, ClaimedTask, Lease, Scheduler
from video_crawler.settings import Settings
from video_crawler.store import IdentityStore

TOKEN = "t" * 16


@pytest.fixture
def store() -> Mock:
    return Mock(spec=IdentityStore)


@pytest.fixture
def pool(tmp_path: Path, store: Mock) -> IdentityPool:
    """调度中心分给本机 3 个。"""
    settings = Settings(service_token=SecretStr(TOKEN), profile_root=tmp_path)
    pool = IdentityPool(settings, store, Scheduler(settings), Browsers("chrome"))
    pool.target = 3
    pool.browser = "146"
    return pool


def control(pool: IdentityPool) -> TestClient:
    runner = Runner(pool._scheduler, {}, {}, available_identities=lambda: 0, publish=AsyncMock())
    app = control_api(TOKEN, runner, pool, pool._scheduler)
    return TestClient(app, headers={"Authorization": f"Bearer {TOKEN}"})


def add(pool: IdentityPool, name: str, *, warmed: bool = True, **fields: Any) -> Identity:
    """放进池里一个身份；warmed 为真时带着刚预热好的 token。"""
    identity = Identity(name, browser="146", **fields)
    if warmed:
        cookies = {"tt_chain_token": "TOKEN-VALUE", "sessionid": "COOKIE-VALUE"}
        identity.session = Session(cookies, "ua", "146")
        identity.warmed_at = time.time()
    (pool.profile(identity)).mkdir()
    pool.identities[name] = identity
    return identity


def test_snapshot_shows_states_and_recent_rates_without_cookies(pool: IdentityPool) -> None:
    add(pool, "ready")
    add(pool, "busy", busy=True)
    add(pool, "cooling", fails=1, cooldown_until=time.time() + 60, warmed=False)
    add(pool, "stale", warmed=False)
    pool.retire(add(pool, "old"), "下载连续 6 次被拒")
    for name, ok in [("warm", True), ("warm", False), ("list", False), ("download", True)]:
        pool.note(name, ok)

    snapshot = pool.snapshot()

    assert {key: snapshot[key] for key in ("target", "ready", "in_use", "cooling", "total")} == {
        "target": 3,
        "ready": 2,
        "in_use": 1,
        "cooling": 1,
        "total": 4,
    }
    assert (snapshot["warm_total"], snapshot["warm_failed"]) == (2, 1)
    assert (snapshot["list_total"], snapshot["list_empty"]) == (1, 1)
    assert (snapshot["download_total"], snapshot["download_blocked"]) == (1, 0)
    states = {item["id"]: item["state"] for item in snapshot["items"]}
    assert states == {
        "ready": "ready",
        "busy": "in_use",
        "cooling": "cooling",
        "stale": "stale",
        "old": "retired",
    }
    stale = next(item for item in snapshot["items"] if item["id"] == "stale")
    assert stale["warmed_at"] is None and stale["token_expires_at"] is None
    assert "VALUE" not in str(snapshot)  # Cookie 和 token 不出设备

    since = snapshot["short_since"]  # 可用 2 个，少于目标 3 个
    assert since and pool.snapshot()["short_since"] == since  # 一直不够就一直是开始的时间
    pool.identities["stale"].session = pool.identities["ready"].session
    pool.identities["stale"].warmed_at = time.time()
    assert pool.snapshot()["short_since"] is None  # 补够了马上清掉


def test_the_pool_tops_up_to_what_the_scheduler_assigns(pool: IdentityPool) -> None:
    pool.target = 0
    assert pool._next() is None  # 第一次心跳拿到数量之前不新建
    pool.target = 2
    blocked = add(pool, "a", fails=3)
    assert pool._next() is not None  # 连续失败的不计入，补新的
    for name in "bcd":
        add(pool, name, fails=3)
    assert pool._next() is None  # 最多保留目标的两倍
    blocked.warmed_at = 0
    blocked.cooldown_until = time.time() + 60
    assert pool._next() is None
    blocked.cooldown_until = 0
    assert pool._next() is blocked  # 无法新建时，冷却结束的资料仍能恢复


def test_take_prefers_the_exact_cached_identity_only_if_it_is_available(pool: IdentityPool) -> None:
    first = add(pool, "first")
    preferred = add(pool, "second", fails=1)
    assert pool.take(preferred_id=preferred.id) is preferred
    assert pool.take(preferred_id=preferred.id) is first


async def test_identity_metadata_is_restored_without_a_session_and_persisted_without_cookies(
    pool: IdentityPool, store: Mock
) -> None:
    existing = Identity("a123456789ab", fails=2)
    orphan = "b123456789ab"
    pool._root.joinpath(existing.id).mkdir()
    pool._root.joinpath(orphan).mkdir()
    previous_record = existing.record()
    del previous_record["listing_fails"]
    store.records.return_value = [previous_record, Identity("../unsafe").record()]

    await pool.restore()
    assert set(pool.identities) == {existing.id, orphan}
    ready = pool.identities[existing.id]
    assert ready.fails == 2 and ready.listing_fails == 0 and ready.session is None
    pool.refreshed(ready, Session({"tt_chain_token": "test-token"}, "ua", "146"))
    pool.give_back(ready)
    await pool.persist()

    [saved] = store.save.call_args.args[0]
    assert saved == ready.record()
    assert {"session", "token", "cookies"}.isdisjoint(saved)
    assert pool._dirty == {}


def test_refill_recovers_expired_profiles_before_refreshing_live_sessions(
    pool: IdentityPool,
) -> None:
    expiring = add(pool, "expiring")
    expiring.warmed_at -= identities.REFRESH_AFTER
    expired = add(pool, "expired")
    expired.warmed_at -= identities.TOKEN_TTL
    busy = add(pool, "busy", busy=True)
    busy.warmed_at -= identities.TOKEN_TTL
    add(pool, "cooling", warmed=False, fails=1, cooldown_until=time.time() + 60)

    assert pool._next() is expired
    session = expiring.session
    assert session is not None
    pool.refreshed(expired, session)

    created = pool._next()
    assert created is not None and created.id not in pool.identities
    created.browser = pool.browser
    pool.refreshed(created, session)
    pool.identities[created.id] = created
    assert pool._next() is expiring


async def test_success_and_blocked_return_refill_without_waiting_for_poll(
    pool: IdentityPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(identities, "CHECK_EVERY", 60)
    completed: asyncio.Queue[Identity] = asyncio.Queue()

    async def warm(identity: Identity) -> bool:
        identity.browser = pool.browser
        pool.refreshed(identity, Session({"tt_chain_token": "test"}, "ua", "146"))
        pool.identities[identity.id] = identity
        completed.put_nowait(identity)
        return True

    monkeypatch.setattr(pool, "_warm", warm)
    pool.configure(3, 1)
    loop = asyncio.create_task(pool.run())
    try:
        first = await asyncio.wait_for(completed.get(), 1)
        await asyncio.wait_for(completed.get(), 1)
        await asyncio.wait_for(completed.get(), 1)
        assert pool.summary()["ready"] == 3

        assert pool.take() is first
        pool.give_back(first, "blocked")
        replacement = await asyncio.wait_for(completed.get(), 1)
        assert replacement.id != first.id
        assert first.cooldown_until > time.time()
        assert pool.summary()["ready"] == 3
    finally:
        loop.cancel()
        with pytest.raises(asyncio.CancelledError):
            await loop


def test_repeated_empty_listings_cool_only_the_affected_identity(
    pool: IdentityPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool.target = 2
    invalidate = Mock()
    monkeypatch.setattr(pool._browsers, "invalidate", invalidate)
    affected = add(pool, "affected")
    healthy = add(pool, "healthy")
    session = affected.session
    for count in range(1, identities.COUNTED_FAILS):
        assert pool.take(for_listing=True, preferred_id=affected.id) is affected
        pool.give_back(affected, "empty_response")
        assert affected.listing_fails == count and affected.listing_refresh_at is None
        assert pool.summary()["ready"] == 2

    invalidate.assert_not_called()
    assert pool.take(for_listing=True) is healthy
    pool.give_back(healthy)
    assert pool.take(for_listing=True, preferred_id=affected.id) is affected
    pool.give_back(affected, "empty_response")
    invalidate.assert_called_once_with(pool.profile(affected))
    state = next(item for item in pool.snapshot()["items"] if item["id"] == affected.id)
    assert state["state"] == "cooling" and state["fails"] == identities.COUNTED_FAILS
    assert affected.session is session and affected.cooldown_until == 0
    assert affected.listing_refresh_at is not None
    assert pool.available_for_crawl() == [healthy]
    assert pool.download_credentials(affected.id) == ("ua", "TOKEN-VALUE")
    assert pool.profile(affected).is_dir()
    replacement = pool._next()
    assert replacement is not None and replacement.id not in pool.identities


def test_listing_results_are_independent_of_download_feedback(pool: IdentityPool) -> None:
    identity = add(pool, "shared", fails=1)
    assert identity.session is not None
    token = identity.session.token
    pool.take(for_listing=True)
    pool.give_back(identity, "empty_response")
    pool.record_download(identity.id, blocked=False, succeeded=True, token=token)
    assert identity.fails == 0 and identity.listing_fails == 1

    pool.take()
    pool.give_back(identity, "neutral")
    pool.take()
    pool.give_back(identity, "ok")
    assert identity.listing_fails == 1

    pool.take(for_listing=True)
    pool.give_back(identity, "listing_ok")
    assert identity.listing_fails == 0


def test_empty_listings_never_advance_the_download_retirement_counter(pool: IdentityPool) -> None:
    identity = add(pool, "shared", fails=identities.RETIRE_FAILS - 1)
    for _ in range(identities.COUNTED_FAILS):
        pool.take(for_listing=True)
        pool.give_back(identity, "empty_response")

    assert identity.fails == identities.RETIRE_FAILS - 1
    assert pool.identities[identity.id] is identity
    assert pool.profile(identity).is_dir()


def test_delayed_download_feedback_preserves_the_current_borrow_and_retirement(
    pool: IdentityPool,
) -> None:
    identity = add(pool, "shared", fails=identities.RETIRE_FAILS - 2)
    assert identity.session is not None
    token = identity.session.token
    assert pool.take() is identity

    pool.record_download(identity.id, blocked=True, token=token)
    first_cooldown = identity.cooldown_until
    pool.record_download(identity.id, blocked=True, token=token)
    pool.record_download(identity.id, blocked=False, succeeded=True, token=token)

    assert identity.busy and identity.session is None
    assert identity.fails == identities.RETIRE_FAILS
    assert identity.cooldown_until > first_cooldown
    assert pool.profile(identity).is_dir()
    pool.give_back(identity, "ok")
    assert identity.id not in pool.identities and not pool.profile(identity).exists()

    pool.record_download(identity.id, blocked=True, token=token)
    snapshot = pool.snapshot()
    assert (snapshot["download_total"], snapshot["download_blocked"]) == (4, 3)


async def test_a_download_waiting_for_an_identity_times_out_as_a_resource_wait(
    pool: IdentityPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(identities, "DOWNLOAD_IDENTITY_WAIT", 0)
    identity = add(pool, "busy")
    assert pool.take() is identity
    with pytest.raises(Wait, match="等待身份取链超时") as error:
        await pool.take_for_download()
    assert error.value.seconds == 10 and identity.busy


async def test_failed_warm_gives_another_profile_a_chance(
    pool: IdentityPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(identities, "CHECK_EVERY", 0)
    failing = add(pool, "failing", warmed=False, busy=True)
    other = add(pool, "other", warmed=False)
    pool._warming[failing.id] = failing
    monkeypatch.setattr(pool, "_warm", AsyncMock(return_value=False))

    await pool._attempt(failing)

    assert failing.warm_retry_at > time.time()
    assert pool._next() is other
    failing.warm_retry_at = 0
    assert pool._next() is failing


async def test_warming_can_resize_and_reserves_each_profile_and_target_slot(
    pool: IdentityPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(identities, "CHECK_EVERY", 0.01)
    stale = add(pool, "stale", warmed=False)
    started: asyncio.Queue[Identity] = asyncio.Queue()
    gates: dict[str, asyncio.Event] = {}

    async def warm(identity: Identity) -> bool:
        gates[identity.id] = asyncio.Event()
        started.put_nowait(identity)
        await gates[identity.id].wait()
        identity.browser = pool.browser
        pool.refreshed(identity, Session({"tt_chain_token": "test"}, "ua", "146"))
        pool.identities[identity.id] = identity
        return True

    monkeypatch.setattr(pool, "_warm", warm)
    loop = asyncio.create_task(pool.run())
    try:
        pool.configure(3, 1)
        assert (await asyncio.wait_for(started.get(), 1)) is stale
        assert pool.snapshot()["warming"] == 1

        pool.configure(3, 4)
        second = await asyncio.wait_for(started.get(), 1)
        third = await asyncio.wait_for(started.get(), 1)
        snapshot = pool.snapshot()
        assert snapshot["warming"] == 3
        assert {item["id"] for item in snapshot["items"] if item["state"] == "warming"} == {
            stale.id,
            second.id,
            third.id,
        }
        assert len({stale.id, second.id, third.id}) == 3
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(started.get(), 0.05)

        pool.configure(4, 1)
        gates[stale.id].set()
        gates[second.id].set()
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(started.get(), 0.05)
        assert third.busy and pool.snapshot()["warming"] == 1

        gates[third.id].set()
        fourth = await asyncio.wait_for(started.get(), 1)
        assert fourth.id not in {stale.id, second.id, third.id}
        assert pool.snapshot()["warming"] == 1
    finally:
        loop.cancel()
        with pytest.raises(asyncio.CancelledError):
            await loop
    assert pool.snapshot()["warming"] == 0


async def test_stopping_parallel_warmers_returns_leases_and_removes_unfinished_profiles(
    pool: IdentityPool, monkeypatch: pytest.MonkeyPatch
) -> None:
    leases = [
        Lease(f"lease-{i}", "203.0.113.1", {"kind": "direct", "dynamic": False}) for i in range(2)
    ]
    monkeypatch.setattr(pool._scheduler, "lease", AsyncMock(side_effect=leases))
    release = AsyncMock()
    monkeypatch.setattr(pool._scheduler, "release", release)
    opened: asyncio.Queue[Path] = asyncio.Queue()

    @asynccontextmanager
    async def open_profile(
        profile: Path, route: dict[str, Any], *, warming: bool
    ) -> AsyncIterator[SimpleNamespace]:
        profile.mkdir(exist_ok=True)

        async def goto(*args: object, **kwargs: object) -> None:
            opened.put_nowait(profile)
            await asyncio.Future()

        yield SimpleNamespace(goto=goto)

    monkeypatch.setattr(pool._browsers, "open", open_profile)
    pool.configure(2, 2)
    loop = asyncio.create_task(pool.run())
    try:
        paths = [await asyncio.wait_for(opened.get(), 1) for _ in leases]
        assert len(set(paths)) == 2
        assert all(path.is_dir() for path in paths)
    finally:
        loop.cancel()
        with pytest.raises(asyncio.CancelledError):
            await loop
    assert {call.args[0].id for call in release.await_args_list} == {lease.id for lease in leases}
    assert all(not path.exists() for path in paths)
    assert pool.snapshot()["warming"] == 0


def test_refresh_and_retire_from_the_page(pool: IdentityPool) -> None:
    pool.target = 1
    ready, busy = add(pool, "ready"), add(pool, "busy", busy=True)
    client = control(pool)

    assert client.post("/api/identities/ready/refresh").status_code == 204
    assert not ready.fresh(time.time())
    assert pool._next() is ready  # 已达到目标时仍能手动刷新
    assert client.post("/api/identities/busy/retire").status_code == 409
    assert client.post("/api/identities/nobody/retire").status_code == 404
    assert client.post("/api/identities/ready/retire").status_code == 204
    assert "ready" not in pool.identities and not pool.profile(ready).exists()
    assert busy.id in pool.identities


type PressurePool = tuple[IdentityPool, list[float]]


@pytest.fixture
def pressure_settings(tmp_path: Path) -> Settings:
    return Settings(
        service_token=SecretStr(TOKEN), profile_root=tmp_path, crawl_policy_enabled=True
    )


@pytest.fixture
def pressure_pool(
    pressure_settings: Settings, store: Mock, monkeypatch: pytest.MonkeyPatch
) -> PressurePool:
    pool = IdentityPool(pressure_settings, store, Scheduler(pressure_settings), Browsers("chrome"))
    pool.target, pool.browser = 3, "146"
    now = [100.0]
    monkeypatch.setattr(
        identities, "time", SimpleNamespace(monotonic=lambda: now[0], time=time.time)
    )
    return pool, now


@pytest.fixture
def warm_session(pressure_pool: PressurePool, monkeypatch: pytest.MonkeyPatch) -> Session:
    pool, _ = pressure_pool
    lease = Lease("warm", "203.0.113.1", {"kind": "direct", "dynamic": False})
    monkeypatch.setattr(pool._scheduler, "lease", AsyncMock(return_value=lease))
    monkeypatch.setattr(pool._scheduler, "release", AsyncMock())

    @asynccontextmanager
    async def open_browser(
        profile: Path, route: dict[str, Any], *, warming: bool
    ) -> AsyncIterator[SimpleNamespace]:
        yield SimpleNamespace(goto=AsyncMock(), wait_for_selector=AsyncMock())

    monkeypatch.setattr(pool._browsers, "open", open_browser)
    session = Session({"tt_chain_token": "renewed"}, "ua", "146")
    monkeypatch.setattr(identities, "session_of", AsyncMock(return_value=session))
    return session


async def test_warm_logs_lease_and_previous_retries_without_session_data(
    pressure_pool, warm_session, monkeypatch, caplog
):
    pool, now = pressure_pool
    identity = add(pool, "retry", warmed=False)
    monkeypatch.setattr(identities, "session_of", AsyncMock(side_effect=[None, warm_session]))
    caplog.set_level("INFO", logger=identities.__name__)

    assert not await pool._warm(identity)
    now[0] += 90
    assert await pool._warm(identity)

    failed, recovered = [
        json.loads(message.removeprefix("identity_warm "))
        for message in caplog.messages
        if message.startswith("identity_warm ")
    ]
    assert [failed["outcome"], recovered["outcome"]] == ["failed", "ok"]
    assert [failed["retry_count"], recovered["retry_count"]] == [0, 1]
    assert recovered["task_id"] is None
    assert recovered["lease_id"] == "warm"
    assert recovered["proxy_line"] == "203.0.113.1"
    assert recovered["warm_elapsed_ms"] >= 0
    assert "renewed" not in caplog.text


async def test_four_healthy_profiles_warm_before_a_new_identity_and_five_probes(
    pressure_pool: PressurePool, warm_session: Session
) -> None:
    pool, now = pressure_pool
    pool.target = 5
    anomalous = [
        add(pool, f"old-{i}", warmed=False, listing_fails=6 + i, listing_refresh_at=now[0])
        for i in range(5)
    ]
    healthy = [add(pool, f"healthy-{i}", warmed=False) for i in range(4)]

    for identity in healthy:
        assert pool._next() is identity
        assert await pool._warm(identity)
        now[0] += 90

    created = pool._next()
    assert created is not None and created.id not in pool.identities
    assert await pool._warm(created)
    pool.record_download(created.id, blocked=True, token=warm_session.token)
    assert len(pool.identities) == pool.target * identities.MAX_FACTOR
    assert pool.summary()["ready"] == 4
    assert pool._next() is anomalous[0]


@pytest.mark.parametrize("unconfirmed", ["neutral", "ok"])
async def test_probe_is_single_use_and_only_listing_success_restores_health(
    pressure_pool: PressurePool, warm_session: Session, unconfirmed: Literal["neutral", "ok"]
) -> None:
    pool, now = pressure_pool
    probe = add(pool, "probe", listing_fails=identities.COUNTED_FAILS, listing_refresh_at=now[0])
    healthy = add(pool, "healthy")
    assert await pool._warm(probe)
    assert probe.session is warm_session and probe.listing_fails == identities.COUNTED_FAILS
    assert probe.listing_refresh_at is None
    assert pool.available_for_crawl() == [healthy]
    assert pool.take(for_listing=True, preferred_id=probe.id, preferred_ids={probe.id}) is healthy

    assert await pool.take_for_download() is probe
    pool.give_back(probe)  # 下载取链的归还不消耗列表复验
    assert pool.available_for_crawl() == [probe]
    assert pool.take(for_listing=True) is probe
    with pytest.raises(Wait):
        pool.take(for_listing=True)
    snapshot = pool.snapshot()
    assert snapshot["ready"] == 1
    assert next(item for item in snapshot["items"] if item["id"] == probe.id)["state"] == "cooling"

    pool.give_back(probe, unconfirmed)
    assert probe.listing_fails == identities.COUNTED_FAILS
    assert probe.listing_refresh_at == now[0] + pool._listing_hold
    with pytest.raises(Wait) as held:
        pool.take(for_listing=True)
    assert held.value.code == "crawl_identity_hold"
    assert pool.download_credentials(probe.id) == ("ua", "renewed")

    now[0] += pool._listing_hold
    assert await pool._warm(probe)
    assert pool.take(for_listing=True) is probe
    pool.give_back(probe, "empty_response")
    assert probe.listing_fails == identities.COUNTED_FAILS + 1
    assert probe.listing_refresh_at == now[0] + pool._listing_hold
    assert pool.available_for_crawl() == []

    now[0] += pool._listing_hold
    assert await pool._warm(probe)
    assert pool.take(for_listing=True) is probe
    pool.give_back(probe, "listing_ok")
    pool.give_back(healthy)
    assert probe.listing_fails == 0 and probe.listing_refresh_at is None
    assert pool.summary()["ready"] == 2 and pool.available_for_crawl() == [probe, healthy]


async def test_runner_can_offer_the_only_probe_and_crawler_returns_it_after_an_error(
    pressure_pool: PressurePool,
    pressure_settings: Settings,
    warm_session: Session,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool, now = pressure_pool
    probe = add(pool, "probe", listing_fails=identities.COUNTED_FAILS, listing_refresh_at=now[0])
    assert await pool._warm(probe)
    runner = Runner(
        pool._scheduler,
        {},
        {CRAWL_CREATOR: 2},
        available_identities=lambda: len(pool.available()),
        available_crawl_identities=lambda: len(pool.available_for_crawl()),
        settings=pressure_settings.model_copy(update={"crawl_require_dynamic_proxy": True}),
        publish=AsyncMock(),
    )
    assert (await runner._ready_capacity(len(pool.available())))[CRAWL_CREATOR] == 1

    monkeypatch.setattr(
        crawl.tiktok_client.ProfileClient, "fetch", AsyncMock(side_effect=Retry("列表读取中止"))
    )
    crawler = crawl.Crawler(pool, pool._scheduler, pool._browsers)
    task = ClaimedTask(
        "task", 1, CRAWL_CREATOR, "attempt", {"creator": {"handle": "a"}, "max_works": 5}
    )
    with pytest.raises(Retry, match="列表读取中止"):
        await crawler(task)

    assert probe.session is warm_session and not probe.busy
    assert probe.listing_fails == identities.COUNTED_FAILS
    assert probe.listing_refresh_at == now[0] + pool._listing_hold
    assert (await runner._ready_capacity(len(pool.available())))[CRAWL_CREATOR] == 0


@pytest.mark.parametrize(
    ("evidence", "failures", "retires"),
    [
        ("none", 6, False),
        ("self", 6, False),
        ("stale_other", 6, False),
        ("recent_other", 6, True),
        ("none", 7, False),
        ("recent_other", 7, True),
    ],
)
async def test_listing_retirement_requires_a_recent_success_from_another_identity(
    pressure_pool: PressurePool, warm_session: Session, evidence: str, failures: int, retires: bool
) -> None:
    pool, now = pressure_pool
    affected, other = add(pool, "affected"), add(pool, "other")
    if evidence in ("recent_other", "stale_other"):
        assert pool.take(for_listing=True, preferred_id=other.id) is other
        pool.give_back(other, "listing_ok")
    if evidence in ("self", "recent_other"):
        now[0] += 1
        assert pool.take(for_listing=True, preferred_id=affected.id) is affected
        pool.give_back(affected, "listing_ok")  # 该身份是最近成功者，仍可用前一个身份作对照
    if evidence == "recent_other":
        now[0] += 598  # 对照成功至今 599 秒
    if evidence == "stale_other":
        now[0] += 601
    pool.record_download(other.id, blocked=False, succeeded=True, token="TOKEN-VALUE")

    assert pool.take(for_listing=True, preferred_id=other.id) is other
    affected.listing_fails = failures - 1
    affected.listing_refresh_at = now[0]
    assert await pool._warm(affected) and affected.session is warm_session
    assert pool.take(for_listing=True) is affected
    pool.give_back(affected, "empty_response")

    assert affected.listing_fails == failures
    assert (affected.id not in pool.identities) == retires
    if retires:
        assert affected.retire_reason == f"作品列表连续 {failures} 次空正文"
        assert pool._dirty[affected.id]["listing_fails"] == failures
    else:
        assert affected.listing_refresh_at == now[0] + pool._listing_hold
        assert affected.retired_at is None
        assert pool.download_credentials(affected.id) == ("ua", "renewed")


async def test_restore_rebuilds_listing_cooldown_even_for_a_previously_warmed_probe(
    pressure_pool: PressurePool, pressure_settings: Settings, store: Mock, warm_session: Session
) -> None:
    pool, now = pressure_pool
    affected = add(pool, "001122334455")
    for _ in range(identities.COUNTED_FAILS):
        assert pool.take(for_listing=True) is affected
        pool.give_back(affected, "empty_response")
    now[0] += pool._listing_hold
    assert await pool._warm(affected) and affected.session is warm_session
    assert affected.listing_refresh_at is None
    await pool.persist()
    [record] = store.save.call_args.args[0]
    assert record["listing_fails"] == identities.COUNTED_FAILS
    assert {"session", "listing_refresh_at", "listing_probe"}.isdisjoint(record)
    store.records.return_value = [record]

    restarted = IdentityPool(pressure_settings, store, pool._scheduler, pool._browsers)
    restarted.target, restarted.browser = 1, pool.browser
    add(restarted, "healthy")
    now[0] += 1
    await restarted.restore()
    restored = restarted.identities[affected.id]
    assert restored.listing_fails == identities.COUNTED_FAILS and restored.session is None
    assert restored.listing_refresh_at == now[0] + restarted._listing_hold
    assert restarted._next() is None and restarted.summary()["ready"] == 1
    now[0] += restarted._listing_hold
    assert restarted._next() is restored


async def test_empty_list_session_hold_keeps_download_and_respects_manual_refresh(
    pressure_pool: PressurePool,
) -> None:
    pool, now = pressure_pool
    pool.target = 1
    identity = add(pool, "shared", fails=1)
    for _ in range(identities.COUNTED_FAILS):
        assert pool.take(for_listing=True) is identity
        pool.give_back(identity, "empty_response")
    assert identity.listing_refresh_at == 280
    pool.record_download(identity.id, blocked=False, succeeded=True, token="TOKEN-VALUE")
    assert identity.fails == 0 and identity.listing_fails == identities.COUNTED_FAILS
    assert identity.session is not None and identity in pool.available()
    assert pool.available_for_crawl() == []
    with pytest.raises(Wait) as blocked:
        pool.take(for_listing=True)
    assert blocked.value.code == "crawl_identity_hold"
    assert await pool.take_for_download() is identity
    pool.give_back(identity, "ok")
    assert pool.download_credentials(identity.id) == ("ua", "TOKEN-VALUE")
    pool.refresh(identity)
    assert pool.download_credentials(identity.id) == ("ua", "TOKEN-VALUE")
    add(pool, "held", warmed=False, cooldown_until=time.time() + 60)
    assert pool._next() is None
    now[0] = 280
    assert pool._next() is identity and pool.available_for_crawl() == []
    pool.record_download(identity.id, blocked=True, token="TOKEN-VALUE")
    assert pool.download_credentials(identity.id) is None
    assert identity.listing_fails == identities.COUNTED_FAILS and identity.listing_refresh_at == 280


async def test_pressure_warm_starts_remain_ninety_seconds_apart_despite_wakes(
    pressure_pool: PressurePool, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool, now = pressure_pool
    stale = [add(pool, name, warmed=False) for name in ("first", "second", "third")]
    for identity in stale:
        identity.listing_fails = identities.COUNTED_FAILS
        identity.listing_refresh_at = now[0]
    grants = AsyncMock(
        return_value=Lease("warm-lease", "203.0.113.1", {"kind": "direct", "dynamic": False})
    )
    release = AsyncMock()
    monkeypatch.setattr(pool._scheduler, "lease", grants)
    monkeypatch.setattr(pool._scheduler, "release", release)
    starts: asyncio.Queue[tuple[str, float]] = asyncio.Queue()
    finish_first = asyncio.Event()

    @asynccontextmanager
    async def open_profile(
        profile: Path, route: dict[str, Any], *, warming: bool
    ) -> AsyncIterator[SimpleNamespace]:
        async def goto(*args: object, **kwargs: object) -> None:
            starts.put_nowait((profile.name, now[0]))
            if profile.name == "first":
                await finish_first.wait()

        yield SimpleNamespace(goto=goto, wait_for_selector=AsyncMock())

    monkeypatch.setattr(pool._browsers, "open", open_profile)
    monkeypatch.setattr(
        identities,
        "session_of",
        AsyncMock(side_effect=lambda _: Session({"tt_chain_token": "new"}, "ua", "146")),
    )
    pool.configure(1, 3)
    loop = asyncio.create_task(pool.run())
    try:
        assert await asyncio.wait_for(starts.get(), 1) == ("first", 100.0)
        assert grants.await_args is not None and grants.await_args.kwargs["warm_bootstrap"] is True
        pool.refresh(stale[1])
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(starts.get(), 0.03)
        finish_first.set()
        now[0] = 189.9
        pool.refresh(stale[1])
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(starts.get(), 0.03)
        grants.assert_awaited_once()
        assert stale[0].listing_refresh_at is None and pool.available_for_crawl() == [stale[0]]
        assert pool.summary()["ready"] == 0
        now[0] = 190
        pool.refresh(stale[1])
        assert await asyncio.wait_for(starts.get(), 1) == ("second", 190.0)
        assert grants.await_args is not None and grants.await_args.kwargs["warm_bootstrap"] is False
    finally:
        loop.cancel()
        with pytest.raises(asyncio.CancelledError):
            await loop
    assert release.await_count == 2


async def test_scheduler_warm_wait_gates_wakes_and_releases_the_identity(
    pressure_pool: PressurePool, monkeypatch: pytest.MonkeyPatch
) -> None:
    pool, now = pressure_pool
    identity = add(pool, "shared", warmed=False, busy=True)
    pool._warming[identity.id] = identity
    wait = Wait(180, "冷却期间等线路", code="warm_empty_wait")
    lease = AsyncMock(side_effect=wait)
    monkeypatch.setattr(pool._scheduler, "lease", lease)
    await pool._attempt(identity)
    assert not identity.busy and pool._warming == {} and identity.warm_retry_at == 0
    pool.configure(3, 3)
    loop = asyncio.create_task(pool.run())
    try:
        now[0] = 279.9
        pool.refresh(identity)
        await asyncio.sleep(0.03)
        lease.assert_awaited_once()
    finally:
        loop.cancel()
        with pytest.raises(asyncio.CancelledError):
            await loop


async def test_profile_protection_keeps_retired_directories_across_restore(
    pressure_pool: PressurePool, store: Mock
) -> None:
    pool, _ = pressure_pool
    identity = add(pool, "001122334455")
    pool.retire(identity, "策略测试")
    await pool.persist()
    [retired] = list(store.save.call_args.args[0])
    store.records.return_value = [retired]
    await pool.restore()
    assert identity.id not in pool.identities
    assert pool.profile(identity).is_dir()


async def test_static_profiles_bind_by_line_across_restart_without_entering_pooled_paths(
    pool: IdentityPool, store: Mock
) -> None:
    pooled = add(pool, "123456abcdef")
    us, de = pool.take_static("static:us"), pool.take_static("static:de")
    assert pool.profile(us) != pool.profile(de)
    assert pool.profile(us).parent != pool.profile(pooled).parent
    with pytest.raises(Wait, match="正在使用"):
        pool.take_static("static:us")
    pool.give_back_static(us, "normal", pooled.session, None)
    pool.give_back_static(de, "unused", None, None)
    assert pool.take(for_listing=True, preferred_id=us.id) is pooled
    assert pool.download_credentials(us.id) is not None
    us.static_ready_at = 0
    assert pool.take_static("static:us") is us
    pool.give_back_static(us, "suspect", None, None)
    pool.profile(us).mkdir(parents=True)
    await pool.persist()
    store.records.return_value = [pooled.record(), *store.save.call_args.args[0]]
    settings = Settings(service_token=SecretStr(TOKEN), profile_root=pool._root)
    restored = IdentityPool(settings, store, pool._scheduler, pool._browsers)
    await restored.restore()
    assert restored.take_static("static:de").id == de.id
    with pytest.raises(Wait, match="冷却"):
        restored.take_static("static:us")
    assert restored.identities[us.id].static_risk == "suspect"


@pytest.mark.parametrize("legacy", [False, True], ids=["timestamped", "legacy"])
async def test_restore_preserves_newer_redis_failures_and_cooldown(
    pool: IdentityPool, store: Mock, legacy: bool,
) -> None:
    identity = pool.take_static("US")
    local = identity.record()
    if legacy:
        local.pop("static_updated_at")
        pool._save_static_binding("US", local)
    newer = local | {
        "fails": 2, "listing_fails": 3, "cooldown_until": time.time() + 300,
        "last_used_at": time.time() + 1,
    }
    if not legacy:
        newer["static_updated_at"] = time.time() + 1
    store.records.return_value = [newer]
    restored = IdentityPool(
        Settings(service_token=SecretStr(TOKEN), profile_root=pool._root),
        store, pool._scheduler, pool._browsers,
    )

    await restored.restore()
    await restored.persist()

    active = restored.identities[identity.id]
    assert (active.fails, active.listing_fails) == (2, 3)
    assert active.cooldown_until == newer["cooldown_until"]
    assert active.listing_refresh_at is not None
    store.save.assert_not_called()


async def test_static_download_feedback_is_committed_before_exposing_cooldown(
    pool: IdentityPool, store: Mock, monkeypatch: pytest.MonkeyPatch,
) -> None:
    identity = pool.take_static("US")
    session = Session({"tt_chain_token": "token"}, "ua", "1")
    pool.give_back_static(identity, "normal", session, None)
    await pool.persist()
    [old] = list(store.save.call_args.args[0])
    store.records.return_value = [old]
    save = pool._save_static_binding
    with monkeypatch.context() as patch:
        patch.setattr(pool, "_save_static_binding", Mock(side_effect=OSError("disk write failed")))
        with pytest.raises(OSError, match="disk write failed"):
            pool.record_download(identity.id, blocked=True, token="token")
    assert not pool._dirty
    assert identity.fails == 0 and identity.cooldown_until == 0 and identity.session is not None

    spy = Mock(wraps=save)
    monkeypatch.setattr(pool, "_save_static_binding", spy)
    pool.record_download(identity.id, blocked=True, token="token")
    spy.assert_called_once()
    assert identity.fails == 1 and identity.session is None
    restored = IdentityPool(
        Settings(service_token=SecretStr(TOKEN), profile_root=pool._root),
        store, pool._scheduler, pool._browsers,
    )
    await restored.restore()
    assert restored.identities[identity.id].cooldown_until == identity.cooldown_until
    assert restored.identities[identity.id].fails == 1


@pytest.mark.parametrize("scheduler_backoff", [False, True], ids=["static-only", "backoff"])
async def test_static_warm_loop_backs_off_across_all_slots_and_wakes(
    pool: IdentityPool, monkeypatch: pytest.MonkeyPatch, scheduler_backoff: bool
) -> None:
    static = Lease("warm", "line", {"kind": "proxy", "dynamic": False})
    response_seen = asyncio.Event()

    async def grant(*_args, **_kwargs):
        await asyncio.sleep(0)
        response_seen.set()
        if scheduler_backoff:
            raise Wait(600, "静态线路退避", CRAWL, code=STATIC_BACKOFF)
        return static

    lease, release = AsyncMock(side_effect=grant), AsyncMock()
    monkeypatch.setattr(pool._scheduler, "lease", lease)
    monkeypatch.setattr(pool._scheduler, "release", release)
    monkeypatch.setattr(pool._browsers, "open", Mock())
    pool.configure(14, 14)
    job = asyncio.create_task(pool.run())
    try:
        async with asyncio.timeout(1):
            await response_seen.wait()
            while len(pool._warming) > 1:
                await asyncio.sleep(0)
            before = time.monotonic()
            for _ in range(5):
                pool.configure(pool.target + 1, pool.warm_slots)
                await asyncio.sleep(0)
        lease.assert_awaited_once()
        if scheduler_backoff:
            assert pool._static_warm_until - before > 590
            release.assert_not_awaited()
        else:
            assert pool._static_warm_until - before > identities.STATIC_WARM_RECHECK - 1
            release.assert_awaited_once_with(static, "unused")
        assert pool.summary()["ready"] == 0
    finally:
        job.cancel()
        with suppress(asyncio.CancelledError):
            await job


async def test_local_port_stays_in_the_pooled_warm_path(pool, monkeypatch):
    local = Lease("warm", "line", {"kind": "local_port", "dynamic": False})
    release = AsyncMock()
    monkeypatch.setattr(pool._scheduler, "lease", AsyncMock(return_value=local))
    monkeypatch.setattr(pool._scheduler, "release", release)

    assert await pool._warm_lease(bootstrap=False) is local
    assert pool._static_warm_until == 0
    release.assert_not_awaited()


@pytest.mark.parametrize("risk", ["suspect", "rate_limited"])
async def test_static_binding_survives_unflushed_redis_and_cleans_retired_profile(
    tmp_path: Path, store: Mock, risk: str,
) -> None:
    settings = Settings(
        service_token=SecretStr(TOKEN), profile_root=tmp_path, keep_profile_dirs=True
    )
    scheduler, browsers = Scheduler(settings), Browsers("chrome")
    pool = IdentityPool(settings, store, scheduler, browsers)
    line = "proxy:a/b"  # 线路标识不直接用作目录名。
    first = pool.take_static(line)
    first_profile = pool.profile(first)
    first_profile.mkdir()
    (first_profile / "Default").touch()
    store.records.return_value = []
    store.save.assert_not_called()

    restarted = IdentityPool(settings, store, scheduler, browsers)
    await restarted.restore()
    current = restarted.take_static(line)
    assert current.id == first.id and restarted.profile(current).joinpath("Default").is_file()
    restarted.give_back_static(current, risk, None, None)

    # Redis 仍留着旧的活跃身份，即使风控状态只写到了磁盘也必须恢复。
    store.records.return_value = [first.record()]
    after_risk = IdentityPool(settings, store, scheduler, browsers)
    await after_risk.restore()
    with pytest.raises(Wait, match="冷却"):
        after_risk.take_static(line)
    after_risk.identities[first.id].cooldown_until = 0
    after_risk.identities[first.id].static_ready_at = 0
    replacement = after_risk.take_static(line)
    assert replacement.id != first.id
    replacement_profile = after_risk.profile(replacement)
    replacement_profile.mkdir()
    assert first_profile.is_dir()  # 模拟在后台清理和 Redis 写入前中断。
    store.save.assert_not_called()

    restored = IdentityPool(settings, store, scheduler, browsers)
    await restored.restore()
    assert restored.take_static(line).id == replacement.id
    assert replacement_profile.is_dir() and not first_profile.exists()
    assert list(restored.identities) == [replacement.id]
    await scheduler._http.aclose()


async def test_static_retirement_waits_for_browser_teardown_before_removing_profile(
    pool: IdentityPool,
) -> None:
    line = "proxy:old"
    old = pool.take_static(line)
    old_profile = pool.profile(old).resolve()
    old_profile.mkdir()
    closing, finish = asyncio.Event(), asyncio.Event()

    async def close_browser():
        closing.set()
        await finish.wait()

    stack = AsyncExitStack()
    stack.push_async_callback(close_browser)
    pool._browsers._hot[old_profile] = _HotContext(
        Mock(), Mock(), stack, (line, b""), {}, idle_timer=Mock()
    )
    pool.give_back_static(old, "suspect", None, None)
    old.static_ready_at = old.cooldown_until = 0
    replacement = pool.take_static(line)
    cleanup = asyncio.create_task(pool.persist())
    try:
        await asyncio.wait_for(closing.wait(), 1)
        assert old_profile.is_dir()
        assert not cleanup.done()
    finally:
        finish.set()
        await cleanup

    assert not old_profile.exists()
    assert list(pool.identities) == [replacement.id]


def test_static_pacing_jitters_only_the_identity_on_the_released_line(pool, monkeypatch):
    monkeypatch.setattr("video_crawler.identities.time.time", lambda: 100)
    sample = Mock(side_effect=[2.5, 3.5])
    monkeypatch.setattr("video_crawler.identities.random.uniform", sample)
    first = pool.take_static("first")
    second = pool.take_static("second")
    pool.give_back_static(first, "normal", None, None)
    pool.give_back_static(second, "transient", None, None)
    for line, delay in [("first", 2.5), ("second", 3.5)]:
        with pytest.raises(Wait) as caught:
            pool.take_static(line)
        assert caught.value.seconds == delay
    assert sample.call_args_list == [((2, 4), {}), ((2, 4), {})]
    assert pool.take_static("third").static_line == "third"

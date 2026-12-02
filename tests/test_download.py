import asyncio
import json
import os
import time
from contextlib import asynccontextmanager
from errno import ENOSPC
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from urllib.parse import urlsplit

import pytest
from curl_cffi import AsyncSession
from curl_cffi.requests.exceptions import ConnectionError as CurlConnectionError
from httpx import RemoteProtocolError

from video_crawler import download, materials, tiktok
from video_crawler.browser import Session
from video_crawler.errors import Gone, Retry, Wait
from video_crawler.identities import Identity, IdentityPool
from video_crawler.materials import SharedMaterials
from video_crawler.preextract import Bundle
from video_crawler.runner import DOWNLOAD_VIDEO, Runner
from video_crawler.scheduler import CRAWL, DOWNLOAD, ClaimedTask, Lease
from video_crawler.settings import Settings

WORK = "https://www.tiktok.com/@example/video/7"
CACHED = "https://v16.tiktokcdn.com/cached"
FRESH = "https://v16.tiktokcdn.com/fresh"
RESIDENTIAL = {
    "kind": "proxy",
    "dynamic": False,
    "protocol": "http",
    "host": "192.0.2.1",
    "port": 25300,
}
DIRECT = {"kind": "direct", "dynamic": False}


def page_data(video: dict) -> dict:
    return {
        "webapp.video-detail": {
            "statusCode": 0,
            "itemInfo": {"itemStruct": {"id": "7", "video": video}},
        }
    }


def html(data: dict) -> str:
    body = json.dumps({"__DEFAULT_SCOPE__": data})
    return f'<script id="{tiktok.DATA_ID}">{body}</script>'


@pytest.fixture
def attempt(tmp_path, monkeypatch):
    task = ClaimedTask(
        "task",
        1,
        DOWNLOAD_VIDEO,
        "attempt",
        {"batch_id": "b1", "work": {"work_id": "7", "url": WORK}},
    )
    identity = Identity("visitor", session=Session({"tt_chain_token": "test"}, "UA", "1"))
    pool = SimpleNamespace(
        take_for_download=AsyncMock(return_value=identity),
        download_credentials=Mock(
            side_effect=lambda key: ("UA", "test") if key == identity.id else None
        ),
        give_back=Mock(),
        note=Mock(),
        record_download=Mock(),
        profile=Mock(return_value=tmp_path / identity.id),
        refreshed=Mock(),
    )
    trace, leases, outcomes = [], [], {}
    routes = {CRAWL: RESIDENTIAL, DOWNLOAD: DIRECT}

    async def grant(use, task_id, avoid, *, attempt_id, purpose):
        assert use in {CRAWL, DOWNLOAD}
        assert purpose == DOWNLOAD_VIDEO
        assert (task_id, attempt_id, avoid) == (task.task_id, task.attempt_id, task.avoid)
        name = "US" if use == CRAWL else "HK"
        trace.append(("lease", name))
        lease = Lease(f"lease-{len(leases)}", name, routes[use])
        leases.append(lease)
        return lease

    async def release(lease, outcome, _detail, _retry_after):
        trace.append(("release", lease.line, outcome))

    async def upload(claimed, path, sha256):
        assert claimed == task
        assert path.name == "task-1-attempt.mp4" and sha256 == "digest"
        trace.append(("upload",))
        return 204

    scheduler = SimpleNamespace(
        instance="crawler-1",
        session_id="session-1",
        defer=AsyncMock(),
        lease=AsyncMock(side_effect=grant),
        release=AsyncMock(side_effect=release),
        upload=AsyncMock(side_effect=upload),
    )
    curl_response = SimpleNamespace(
        status_code=200, text=html(page_data({"playAddr": FRESH})), headers={}
    )

    async def get_page(url, *, headers, cookies, allow_redirects):
        assert allow_redirects is (not routes[CRAWL]["dynamic"])
        assert (url, headers, cookies) == (WORK, {"User-Agent": "UA"}, identity.session.cookies)
        trace.append(("page", "curl"))
        return curl_response

    curl_get = AsyncMock(side_effect=get_page)

    class CurlSession:
        def __init__(self, *, proxy, trust_env, impersonate, timeout):
            assert proxy == "http://192.0.2.1:25300" and trust_env is False
            assert impersonate == "chrome" and timeout == 30

        async def __aenter__(self):
            return SimpleNamespace(get=curl_get)

        async def __aexit__(self, *args):
            pass

    page = SimpleNamespace(goto=AsyncMock(return_value=None), evaluate=AsyncMock(return_value=""))

    @asynccontextmanager
    async def open_browser(profile, route):
        assert profile == tmp_path / identity.id and route == routes[CRAWL]
        trace.append(("page", "chrome"))
        yield page

    browser_data = AsyncMock(return_value=page_data({"playAddr": FRESH}))

    async def transfer(client, url, _path, _progress, **options):
        assert client.headers["Referer"] == task.body["work"]["url"]
        assert client.headers["User-Agent"] == "UA"
        assert client.headers["Cookie"] == "tt_chain_token=test"
        assert client.timeout.read == options["slow_window"] == 45
        assert options["slow_bytes"] == 20 * 1024
        assert (options["range_parts"], options["range_min_bytes"]) == (4, 1024 * 1024)
        trace.append(("fetch", url))
        if url in outcomes:
            raise outcomes[url]
        return "digest"

    monkeypatch.setattr(download, "MIN_FREE", 0)
    monkeypatch.setattr(download, "AsyncSession", CurlSession)
    monkeypatch.setattr(download, "transfer", transfer)
    monkeypatch.setattr(download, "page_data", browser_data)
    monkeypatch.setattr(download, "session_of", AsyncMock(return_value=identity.session))
    browsers = SimpleNamespace(open=open_browser)
    cache = tiktok.MediaCache()
    downloader = download.Downloader(pool, scheduler, browsers, tmp_path, media_cache=cache)
    return SimpleNamespace(
        run=downloader,
        task=task,
        pool=pool,
        scheduler=scheduler,
        identity=identity,
        trace=trace,
        outcomes=outcomes,
        cache=cache,
        browsers=browsers,
        leases=leases,
        routes=routes,
        curl_response=curl_response,
        curl_get=curl_get,
        browser_data=browser_data,
        page=page,
    )


@pytest.fixture
def run_attempt(attempt):
    publish = AsyncMock()
    runner = Runner(
        attempt.scheduler,
        {DOWNLOAD_VIDEO: attempt.run},
        {DOWNLOAD_VIDEO: 1},
        available_identities=lambda: 1,
        publish=publish,
    )

    async def run():
        await runner.attempt(attempt.task)
        return [call.args[0] for call in publish.await_args_list]

    return run


@pytest.mark.parametrize(
    ("content_type", "redirect", "error"),
    [
        ("video/mp4", None, "动态代理不读取媒体响应"),
        ("Audio/MPEG; charset=binary", None, "动态代理不读取媒体响应"),
        ("application/octet-stream", None, "动态代理不读取媒体响应"),
        (None, "/@canonical/video/7", None),
        (None, "/video.mp4", "动态代理不读取媒体地址"),
        (None, "?redirect-loop", "动态代理上的作品页返回重定向"),
    ],
    ids=["video", "audio", "octet-stream", "canonical-page", "media-target", "redirect-limit"],
)
def test_dynamic_work_page_checks_proxy_headers_before_reading(
    attempt, monkeypatch, content_type, redirect, error
):
    seen = []
    work_url = WORK.replace("https://", "http://")
    canonical_path = "/@canonical/video/7"
    closed_before_body = asyncio.Event()

    async def serve(reader, writer):
        try:
            request = await reader.readuntil(b"\r\n\r\n")
            url = request.split(b" ", 2)[1].decode()
            seen.append(url)
            if content_type:
                writer.write(
                    f"HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\n"
                    "Content-Length: 1000000\r\nConnection: close\r\n\r\n".encode()
                )
                await writer.drain()
                # Leave the body unsent until the client disconnects.
                assert await reader.read() == b""
                closed_before_body.set()
                return
            if urlsplit(url).path == canonical_path:
                body = html(page_data({"playAddr": FRESH})).encode()
                response = (
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\n"
                    f"Content-Length: {len(body)}\r\n".encode()
                )
            else:
                body = b""
                response = (
                    f"HTTP/1.1 302 Found\r\nLocation: {redirect}\r\nContent-Length: 0\r\n".encode()
                )
            writer.write(response + b"Connection: close\r\n\r\n" + body)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    monkeypatch.setattr(download, "AsyncSession", AsyncSession)
    attempt.task.body["work"]["url"] = work_url

    async def fetch_through_proxy():
        async with await asyncio.start_server(serve, "127.0.0.1", 0) as proxy:
            port = proxy.sockets[0].getsockname()[1]
            attempt.routes[CRAWL] = RESIDENTIAL | {
                "host": "127.0.0.1", "port": port, "dynamic": True
            }
            async with asyncio.timeout(5):
                if error:
                    with pytest.raises(Retry, match=error):
                        await attempt.run(attempt.task)
                else:
                    await attempt.run(attempt.task)
                if content_type:
                    await closed_before_body.wait()

    # curl_cffi needs an event loop with socket readiness callbacks on Windows.
    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(fetch_through_proxy())

    assert seen[0] == work_url
    if error is None:
        assert [urlsplit(url).path for url in seen[1:]] == [canonical_path]
        attempt.scheduler.upload.assert_awaited_once()
    elif redirect == "?redirect-loop":
        assert seen[1:] == [work_url + redirect] * 3
        attempt.scheduler.upload.assert_not_awaited()
    else:
        assert seen == [work_url]
        attempt.scheduler.upload.assert_not_awaited()
    attempt.page.goto.assert_not_awaited()


async def test_download_does_not_request_a_line_without_an_identity(attempt):
    attempt.pool.take_for_download.side_effect = Wait(10, "没有可用身份")
    with pytest.raises(Wait, match="没有可用身份"):
        await attempt.run(attempt.task)
    attempt.scheduler.lease.assert_not_awaited()
    assert not attempt.run.progress()


@pytest.mark.parametrize("write_failed", [False, True], ids=["pre-check", "write-failed"])
async def test_disk_full_wait_is_scoped_to_downloads(attempt, monkeypatch, write_failed):
    if write_failed:
        attempt.outcomes[FRESH] = OSError(ENOSPC, "disk full")
    else:
        monkeypatch.setattr(download, "MIN_FREE", 1)
        monkeypatch.setattr(download.shutil, "disk_usage", lambda _: SimpleNamespace(free=0))

    with pytest.raises(Wait, match="磁盘空间不足") as failure:
        await attempt.run(attempt.task)
    assert (failure.value.use, failure.value.seconds) == (DOWNLOAD, 60)
    attempt.scheduler.upload.assert_not_awaited()
    assert not attempt.run.progress()


@pytest.mark.parametrize("http_page_available", [True, False], ids=["http", "chrome"])
async def test_download_fetches_the_preferred_quality_from_either_page_source(
    attempt, http_page_available
):
    hd = "https://v16.tiktokcdn.com/hd"
    video = {
        "playAddr": hd,
        "bitrateInfo": [
            {"GearName": "normal_1080_0", "PlayAddr": {"UrlList": [hd]}},
            {"GearName": "normal_720_0", "PlayAddr": {"UrlList": [FRESH]}},
        ],
    }
    attempt.curl_response.text = html(page_data(video)) if http_page_available else "challenge"
    attempt.browser_data.return_value = page_data(video)
    await attempt.run(attempt.task)
    assert [entry for entry in attempt.trace if entry[0] == "fetch"] == [("fetch", FRESH)]
    attempt.scheduler.upload.assert_awaited_once()


async def test_us_page_lease_is_released_before_hk_media_is_requested(attempt):
    await attempt.run(attempt.task)
    assert attempt.trace == [
        ("lease", "US"),
        ("page", "curl"),
        ("release", "US", "normal"),
        ("lease", "HK"),
        ("fetch", FRESH),
        ("release", "HK", "normal"),
        ("upload",),
    ]
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral")
    attempt.pool.record_download.assert_called_once_with(
        attempt.identity.id, blocked=False, succeeded=True, token="test"
    )


@pytest.mark.parametrize(
    "curl_body",
    ["", "challenge", html({}), html(page_data({"playAddr": "invalid"}))],
    ids=["empty", "challenge", "no-work", "invalid-media"],
)
async def test_chrome_falls_back_with_the_same_identity_and_us_lease(attempt, curl_body):
    attempt.curl_response.text = curl_body
    await attempt.run(attempt.task)
    assert attempt.trace[:5] == [
        ("lease", "US"),
        ("page", "curl"),
        ("page", "chrome"),
        ("release", "US", "normal"),
        ("lease", "HK"),
    ]
    attempt.pool.profile.assert_called_once_with(attempt.identity)
    attempt.pool.refreshed.assert_called_once_with(attempt.identity, attempt.identity.session)


async def test_a_page_failure_does_not_request_or_penalize_the_download_line(attempt):
    attempt.curl_response.text = "challenge"
    attempt.browser_data.return_value = None
    with pytest.raises(Retry, match="挑战页") as failure:
        await attempt.run(attempt.task)
    assert failure.value.line == "US"
    assert attempt.trace[-1] == ("release", "US", "suspect")
    assert [lease.line for lease in attempt.leases] == ["US"]
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral")
    attempt.scheduler.upload.assert_not_awaited()


@pytest.mark.parametrize(
    ("detail", "reason"),
    [
        ({"statusCode": 10204}, "视频已删除或不存在"),
        ({"statusCode": 10216}, "视频需关注或为私密视频"),
        ({"statusCode": 10222}, "视频需关注或为私密视频"),
        ({"statusCode": 1, "statusMsg": "This post is private"}, "视频需关注或为私密视频"),
        ({"statusCode": 1, "statusMsg": "login required"}, "视频需登录查看"),
        ({"statusCode": 1, "statusMsg": "This content is age-restricted"}, "视频需登录查看"),
        (
            {"statusCode": 0, "itemInfo": {"itemStruct": {"id": "7", "privateItem": True}}},
            "视频需关注或为私密视频",
        ),
        (
            {"statusCode": 0, "itemInfo": {"itemStruct": {"id": "7", "anchors": [{}]}}},
            "挂车/受限视频（服务端未返回播放地址）",
        ),
        (
            {"statusCode": 0, "itemInfo": {"itemStruct": {"id": "7", "AnchorTypes": [1]}}},
            "挂车/受限视频（服务端未返回播放地址）",
        ),
        (
            page_data({"playAddr": "", "downloadAddr": "", "bitrateInfo": []})[
                "webapp.video-detail"
            ],
            "受限视频（服务端未返回播放地址）",
        ),
    ],
    ids=[
        "deleted",
        "private-post",
        "private-account",
        "private-notice",
        "login",
        "age",
        "private-flag",
        "anchors",
        "anchor-types",
        "no-address",
    ],
)
async def test_curl_content_failure_is_terminal_without_chrome(
    attempt, run_attempt, detail, reason
):
    attempt.curl_response.text = html({"webapp.video-detail": detail})

    events = await run_attempt()

    assert [event["type"] for event in events] == ["accepted", "download_failed"]
    assert events[-1]["reason"] == reason
    expected_code = "restricted_no_play_url" if "服务端未返回播放地址" in reason else None
    assert events[-1]["error_code"] == expected_code
    assert attempt.trace == [("lease", "US"), ("page", "curl"), ("release", "US", "normal")]
    attempt.scheduler.defer.assert_not_awaited()
    attempt.scheduler.upload.assert_not_awaited()
    attempt.page.goto.assert_not_awaited()


async def test_chrome_restricted_video_reports_code_even_with_a_visible_gate(attempt, run_attempt):
    attempt.curl_response.text = ""
    attempt.browser_data.return_value = page_data(
        {"playAddr": "", "downloadAddr": "", "bitrateInfo": []}
    )
    attempt.page.evaluate.return_value = "Log in to watch this video"
    events = await run_attempt()
    assert events[-1]["type"] == "download_failed"
    assert events[-1]["error_code"] == "restricted_no_play_url"
    assert events[-1]["reason"] == "视频需登录查看"
    attempt.scheduler.defer.assert_not_awaited()


@pytest.mark.parametrize(
    ("data", "notice", "reason"),
    [
        (None, "Log in to watch this video", "视频需登录查看"),
        (page_data({}), "This content is age-restricted.", "视频需登录查看"),
        (None, "Follow this creator to watch this video", "视频需关注或为私密视频"),
    ],
)
async def test_chrome_can_read_a_visible_video_gate(attempt, data, notice, reason):
    attempt.curl_response.text = ""
    attempt.browser_data.return_value = data
    attempt.page.evaluate.return_value = notice

    with pytest.raises(Gone) as failure:
        await attempt.run(attempt.task)

    assert str(failure.value) == reason
    assert attempt.trace[-1] == ("release", "US", "normal")
    attempt.scheduler.upload.assert_not_awaited()


@pytest.mark.parametrize(
    "problem", ["empty", "challenge", "parse", 403, 503, "proxy-down", "blocked-status"]
)
async def test_inconclusive_pages_and_network_failures_are_deferred(
    attempt, run_attempt, monkeypatch, problem
):
    if problem == "proxy-down":
        attempt.curl_get.side_effect = CurlConnectionError("connection closed")
        monkeypatch.setattr(download, "proxy_reachable", AsyncMock(return_value=False))
    elif problem == "blocked-status":
        data = {
            "webapp.video-detail": {
                "statusCode": 10204,
                "statusMsg": "Your IP address is blocked from accessing this post",
            }
        }
        attempt.curl_response.text = html(data)
        attempt.browser_data.return_value = data
        attempt.page.evaluate.return_value = "Log in to watch this video"
    elif isinstance(problem, int):
        attempt.curl_response.status_code = problem
        attempt.page.goto.return_value = SimpleNamespace(status=problem, headers={})
        # 风控页或服务端错误的 HTTP 状态优先于正文里的内容提示。
        attempt.browser_data.return_value = page_data({})
        attempt.page.evaluate.return_value = "Log in to watch this video"
    else:
        attempt.curl_response.text = {
            "empty": "",
            "challenge": "Verify to continue",
            "parse": f'<script id="{tiktok.DATA_ID}">{{invalid</script>',
        }[problem]
        attempt.browser_data.return_value = None
        attempt.page.evaluate.return_value = (
            "Verify to continue\nLog in to watch this video" if problem == "challenge" else ""
        )

    events = await run_attempt()

    assert [event["type"] for event in events] == ["accepted"]
    attempt.scheduler.defer.assert_awaited_once()
    if problem == "proxy-down":
        assert attempt.scheduler.defer.await_args.args[3:] == (False, None)
        assert attempt.trace[-1] == ("release", "US", "proxy_down")
    else:
        assert attempt.scheduler.defer.await_args.args[3:] == (True, "US")
        assert ("page", "chrome") in attempt.trace
        assert attempt.trace[-1] == ("release", "US", "suspect")
    attempt.scheduler.upload.assert_not_awaited()


@pytest.mark.parametrize("status", [407, 429, None], ids=["http-407", "http-429", "connect-407"])
async def test_proxy_auth_and_throttling_wait_without_downloading(attempt, status):
    if status is None:
        attempt.curl_get.side_effect = CurlConnectionError("CONNECT tunnel failed, response 407")
    else:
        attempt.curl_response.status_code = status
        attempt.curl_response.headers = {"Retry-After": "30"}
    with pytest.raises(Wait, match=str(status or 407)) as result:
        await attempt.run(attempt.task)
    assert result.value.use == CRAWL
    assert result.value.seconds == (30 if status == 429 else 60)
    assert [lease.line for lease in attempt.leases] == ["US"]
    assert attempt.trace[-1] == ("release", "US", "throttled" if status == 429 else "auth_failed")
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral")


async def test_cache_hit_only_requests_the_download_lease(attempt):
    attempt.cache.remember(attempt.identity.id, "7", [CACHED])
    await attempt.run(attempt.task)
    assert attempt.trace == [
        ("lease", "HK"),
        ("fetch", CACHED),
        ("release", "HK", "normal"),
        ("upload",),
    ]
    attempt.pool.take_for_download.assert_not_awaited()
    attempt.pool.give_back.assert_not_called()


async def test_cache_is_ignored_when_its_original_identity_is_unavailable(attempt):
    attempt.cache.remember("busy", "7", [CACHED])
    await attempt.run(attempt.task)
    assert [lease.line for lease in attempt.leases] == ["US", "HK"]
    assert ("fetch", CACHED) not in attempt.trace


@pytest.mark.parametrize("failure", ["403", "skip"])
async def test_stale_cached_links_retry_via_us_without_penalizing_the_identity(attempt, failure):
    second = f"{CACHED}-2"
    attempt.cache.remember(attempt.identity.id, "7", [CACHED, second])
    if failure == "403":
        attempt.outcomes[CACHED] = download.Stop("403", blocked=True, stale=True)
    else:
        attempt.outcomes.update({url: download.Skip("404") for url in (CACHED, second)})

    await attempt.run(attempt.task)
    assert [lease.line for lease in attempt.leases] == ["HK", "US", "HK"]
    assert [entry for entry in attempt.trace if entry[0] == "release"] == [
        ("release", "HK", "normal"),
        ("release", "US", "normal"),
        ("release", "HK", "normal"),
    ]
    assert (("fetch", second) in attempt.trace) == (failure == "skip")
    assert attempt.cache.get("7") is None
    attempt.pool.note.assert_called_once_with("download", failure != "403")
    attempt.pool.record_download.assert_called_once_with(
        attempt.identity.id, blocked=False, succeeded=True, token="test"
    )
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral")


async def test_a_fresh_403_only_penalizes_the_download_line(attempt):
    attempt.outcomes[FRESH] = download.Stop("403", blocked=True, stale=True)
    with pytest.raises(Retry, match="403") as failure:
        await attempt.run(attempt.task)
    assert failure.value.line == "HK"
    assert ("release", "US", "normal") in attempt.trace
    assert attempt.trace[-1] == ("release", "HK", "suspect")
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral")
    attempt.pool.record_download.assert_called_once_with(
        attempt.identity.id, blocked=True, succeeded=False, token="test"
    )


@pytest.fixture
def live_pool(attempt, tmp_path):
    identity = attempt.identity
    identity.browser, identity.warmed_at = identity.session.browser, time.time()
    pool = IdentityPool(
        Settings(service_token="test", profile_root=tmp_path),
        Mock(),
        attempt.scheduler,
        attempt.run._browsers,
    )
    pool.browser = identity.browser
    pool.identities[identity.id] = identity
    attempt.run._pool = pool
    return pool


@pytest.mark.parametrize("cache_hit", [False, True], ids=["fresh-link", "cached-while-busy"])
async def test_download_uses_a_snapshot_while_another_task_holds_the_identity(
    attempt, live_pool, cache_hit
):
    got_credentials, may_fetch = asyncio.Event(), asyncio.Event()
    grant = attempt.scheduler.lease.side_effect
    release = attempt.scheduler.release.side_effect

    async def lease(use, *args, **kwargs):
        if use == DOWNLOAD and cache_hit:
            got_credentials.set()
            await may_fetch.wait()
        return await grant(use, *args, **kwargs)

    async def release_line(line, *args, **kwargs):
        if line.line == "US":
            got_credentials.set()
            await may_fetch.wait()
        return await release(line, *args, **kwargs)

    attempt.scheduler.lease.side_effect = lease
    attempt.scheduler.release.side_effect = release_line
    if cache_hit:
        attempt.cache.remember(attempt.identity.id, "7", [CACHED])
        borrowed = live_pool.take()
        assert attempt.run.has_cached_media() and attempt.run.has_cached_media("7")

    work = asyncio.create_task(attempt.run(attempt.task))
    try:
        await asyncio.wait_for(got_credentials.wait(), 1)
        if not cache_hit:
            borrowed = live_pool.take()
        assert borrowed is attempt.identity and borrowed.busy
        live_pool.refreshed(borrowed, Session({"tt_chain_token": "new"}, "new-UA", "1"))
        # The transfer fixture checks that the headers still use the original credentials.
        may_fetch.set()
        await asyncio.wait_for(work, 1)
        assert borrowed.busy
        assert live_pool.download_credentials(borrowed.id) == ("new-UA", "new")
        assert [lease.line for lease in attempt.leases] == (["HK"] if cache_hit else ["US", "HK"])
    finally:
        work.cancel()
        await asyncio.gather(work, return_exceptions=True)
        live_pool.give_back(attempt.identity)


async def test_fresh_403_cools_the_original_identity_during_concurrent_crawl(
    attempt, live_pool, monkeypatch
):
    transfer = download.transfer

    async def refused(*args, **kwargs):
        assert live_pool.take(preferred_id=attempt.identity.id) is attempt.identity
        return await transfer(*args, **kwargs)

    original_session = attempt.identity.session
    other = Identity("other", browser="1", warmed_at=time.time(), last_used_at=time.time())
    other.session = Session({"tt_chain_token": "other"}, "other-UA", "1")
    live_pool.identities[other.id] = other
    monkeypatch.setattr(download, "transfer", refused)
    attempt.outcomes[FRESH] = download.Stop("403", blocked=True, stale=True)

    try:
        with pytest.raises(Retry, match="403"):
            await attempt.run(attempt.task)
        assert attempt.identity.busy
        assert attempt.identity.fails == 1 and attempt.identity.session is None
        assert attempt.identity.cooldown_until > time.time()
        assert live_pool.available() == [other]
        snapshot = live_pool.snapshot()
        assert (snapshot["download_total"], snapshot["download_blocked"]) == (1, 1)
        live_pool.refreshed(attempt.identity, original_session)
    finally:
        live_pool.give_back(attempt.identity, "ok")
    assert attempt.identity.fails == 1 and attempt.identity.session is None


async def test_windows_cleanup_error_keeps_the_original_failure(attempt, caplog, monkeypatch):
    attempt.curl_response.status_code = 407

    def locked_file(self, *, missing_ok):
        assert missing_ok and self.name == "task-1-attempt.mp4"
        raise PermissionError("file is in use")

    monkeypatch.setattr(Path, "unlink", locked_file)
    with pytest.raises(Wait, match="407"):
        await attempt.run(attempt.task)
    assert "无法清理下载文件" in caplog.text
    assert not attempt.run.progress()


async def test_download_uses_shared_redis_media_cache_and_falls_back_on_403(attempt):
    store: dict[str, str] = {}

    class FakeRedis:
        def setex(self, key, ttl, value):
            assert ttl > 0
            store[key] = value

        def get(self, key):
            return store.get(key)

        def delete(self, key):
            store.pop(key, None)

    redis = FakeRedis()
    writer = tiktok.MediaCache(redis=redis)
    reader = tiktok.MediaCache(redis=redis)
    cached_url = "https://v16.tiktokcdn.com/shared-direct"
    writer.share("7", [cached_url], ("UA", "test"))
    attempt.run._media = reader

    # 跨机命中共享缓存：直接下载，不申请采集线路也不调作品页。
    await attempt.run(attempt.task)
    assert attempt.trace == [
        ("lease", "HK"),
        ("fetch", cached_url),
        ("release", "HK", "normal"),
        ("upload",),
    ]
    attempt.curl_get.assert_not_awaited()

    # 若共享直链返回 403，自动删除共享键并无感回退到 _prepare 重新取链，不扣本机身份。
    attempt.trace.clear()
    writer.share("7", [cached_url], ("UA", "test"))
    attempt.outcomes[cached_url] = download.Stop("视频服务器拒绝（403）", blocked=True, stale=True)
    await attempt.run(attempt.task)
    assert "video-crawler:media:7" not in store
    assert ("fetch", cached_url) in attempt.trace
    assert ("fetch", FRESH) in attempt.trace
    attempt.pool.record_download.assert_called_once()


@pytest.mark.parametrize("outcome", ["uploaded", "extraction_failed", "upload_failed", "cancelled"])
async def test_preextract_upload_and_cancellation_clean_up(attempt, monkeypatch, outcome):
    transfer = download.transfer
    upload_started = asyncio.Event()
    raw_dir = attempt.run._folder

    async def save_original(client, url, path, progress, **options):
        digest = await transfer(client, url, path, progress, **options)
        path.write_bytes(b"original MP4")
        return digest

    async def create_bundle(path, target, original_sha256):
        assert original_sha256 == "digest"
        assert path.read_bytes() == b"original MP4"
        with TemporaryDirectory(dir=raw_dir) as scratch:
            (Path(scratch) / "frame.jpg").write_bytes(b"frame")
            target.write_bytes(b"tar")
            if outcome == "extraction_failed":
                raise RuntimeError("FFmpeg failed")
        return Bundle(3, "tar-hash", 0.05)

    async def upload(task, path, sha256, *, timeout):
        assert task == attempt.task
        assert path.name == "task-1-attempt.tar" and sha256 == "tar-hash"
        assert timeout == 120
        assert list(raw_dir.iterdir()) == [path]
        assert path.read_bytes() == b"tar"
        upload_started.set()
        if outcome == "upload_failed":
            raise RemoteProtocolError("disconnected")
        if outcome == "cancelled":
            await asyncio.Future()
        return 204

    monkeypatch.setattr(download, "transfer", save_original)
    attempt.run._preextractor = SimpleNamespace(create=create_bundle)
    attempt.scheduler.upload.side_effect = upload
    if outcome == "extraction_failed":
        with pytest.raises(RuntimeError, match="FFmpeg failed"):
            await attempt.run(attempt.task)
        attempt.scheduler.upload.assert_not_awaited()
    elif outcome == "upload_failed":
        with pytest.raises(Wait, match="上传时调度中心连不上"):
            await attempt.run(attempt.task)
    elif outcome == "cancelled":
        job = asyncio.create_task(attempt.run(attempt.task))
        await asyncio.wait_for(upload_started.wait(), timeout=5)
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job
    else:
        await attempt.run(attempt.task)
        attempt.scheduler.upload.assert_awaited_once()
    assert not list(raw_dir.iterdir())


async def test_shared_directory_receives_the_video_instead_of_an_upload(
    attempt, monkeypatch, tmp_path
):
    """与分析服务同机：视频放进共用素材目录，只向调度中心报告大小和 SHA-256。"""
    transfer = download.transfer

    async def save(client, url, path, progress, **options):
        digest = await transfer(client, url, path, progress, **options)
        path.write_bytes(b"video bytes")
        return digest

    monkeypatch.setattr(download, "transfer", save)
    shared = SharedMaterials(tmp_path / "materials", max_waiting=10, max_age_seconds=3600)
    attempt.run._materials = shared
    attempt.scheduler.video_ready = AsyncMock(return_value=204)

    await attempt.run(attempt.task)

    attempt.scheduler.upload.assert_not_awaited()
    attempt.scheduler.video_ready.assert_awaited_once_with(attempt.task, 11, "digest")
    assert (shared.root / "digest").read_bytes() == b"video bytes"
    assert [path.name for path in shared.root.iterdir()] == ["digest"]


async def test_downloads_pause_while_too_many_videos_wait_for_analysis(attempt, tmp_path):
    shared = SharedMaterials(tmp_path / "materials", max_waiting=2, max_age_seconds=3600)
    shared.root.mkdir()
    for name in ("a", "b"):
        (shared.root / name).write_bytes(b"video")
    attempt.run._materials = shared

    with pytest.raises(Wait, match="待分析的视频太多") as waiting:
        await attempt.run(attempt.task)

    assert (waiting.value.use, waiting.value.seconds) == (DOWNLOAD, 60)
    attempt.scheduler.lease.assert_not_awaited()


def test_videos_nobody_took_in_time_are_removed(tmp_path):
    shared = SharedMaterials(tmp_path, max_waiting=10, max_age_seconds=3600)
    stale, fresh, moving = tmp_path / "stale", tmp_path / "fresh", tmp_path / ".x.moving"
    for path in (stale, fresh, moving):
        path.write_bytes(b"video")
    old = time.time() - 7200
    os.utime(stale, (old, old))

    assert shared.waiting() == 1
    assert sorted(path.name for path in tmp_path.iterdir()) == [".x.moving", "fresh"]


def test_material_placement_cleans_interrupted_copy(tmp_path, monkeypatch):
    source = tmp_path / "video.tar"
    source.write_bytes(b"tar")
    shared = SharedMaterials(tmp_path / "shared", max_waiting=10, max_age_seconds=3600)

    def failed_move(_source, target):
        target.write_bytes(b"partial")
        raise OSError("copy interrupted")

    monkeypatch.setattr(materials.shutil, "move", failed_move)
    with pytest.raises(OSError, match="copy interrupted"):
        shared.place(source, "digest", cancelled=Event())
    assert list(shared.root.iterdir()) == []
    assert source.read_bytes() == b"tar"

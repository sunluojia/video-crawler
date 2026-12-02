import asyncio
import json
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from patchright.async_api import Error as BrowserError
from patchright.async_api import Page, Response
from pydantic import SecretStr

from video_crawler import crawl, tiktok, tiktok_client
from video_crawler.api import control_api
from video_crawler.browser import BrowserLaunchError, Browsers, Session
from video_crawler.crawl import CrawlWait
from video_crawler.errors import Retry, Wait
from video_crawler.identities import Identity, IdentityPool
from video_crawler.routes import RelayTraffic, proxy_traffic
from video_crawler.runner import CRAWL_CREATOR, Runner
from video_crawler.scheduler import CRAWL, ClaimedTask, Lease, Scheduler
from video_crawler.settings import Settings
from video_crawler.tiktok_client import (
    CreatorListingClient,
    ListingTemplate,
    SigningParams,
    browser_listing,
    creator_listing,
    post_listing,
    signing,
    transport,
)
from video_crawler.tiktok_client.transport import HttpResponse, HttpStatusError

PROFILE_URL = "https://www.tiktok.com/@alice"
PROFILE = {
    "handle": "alice",
    "url": PROFILE_URL,
    "nickname": "Alice",
    "platform_user_id": "42",
}
CUTOFF = datetime(2026, 11, 20, tzinfo=UTC)
MEDIA_URL = "https://v16.tiktokcdn.com/540?signature=test"
PROXY_URL = "http://127.0.0.1:8080"


def task(limit: int = 5, attempt_id: str = "attempt", *, handle: str = "alice") -> ClaimedTask:
    return ClaimedTask(
        "task",
        1,
        CRAWL_CREATOR,
        attempt_id,
        {"creator": {"handle": handle}, "cutoff": CUTOFF.isoformat(), "max_works": limit},
    )


def profile_response(
    *,
    status_code: int = 0,
    private: bool = False,
    sec_uid: str | None = "alice-uid",
    handle: str | None = "alice",
) -> HttpResponse:
    detail: dict[str, object] = {"statusCode": status_code, "userInfo": {}}
    if handle is not None:
        detail["userInfo"] = {
            "user": {
                "uniqueId": handle,
                "id": "42",
                "nickname": "Alice",
                "privateAccount": private,
                "secUid": sec_uid,
            }
        }
    data = json.dumps({"__DEFAULT_SCOPE__": {"webapp.user-detail": detail}})
    html = f'<script id="{tiktok.DATA_ID}" type="application/json">{data}</script>'
    return HttpResponse(200, html.encode(), {})


def item(work_id: int, seconds: int, **fields: object) -> dict:
    return {
        "id": str(work_id),
        "createTime": int(CUTOFF.timestamp()) + seconds,
        "author": {"uniqueId": "alice"},
        **fields,
    }


def listing_response(items: list[dict], *, next_cursor: str | None = None) -> HttpResponse:
    payload = {"statusCode": 0, "hasMore": next_cursor is not None, "itemList": items}
    if next_cursor is not None:
        payload["cursor"] = next_cursor
    return HttpResponse(200, json.dumps(payload).encode(), {})


@dataclass
class CrawlAttempt:
    crawler: crawl.Crawler
    identity: Identity
    lease: Lease
    pool: Mock
    scheduler: Mock
    browsers: Mock
    page: Mock
    http: AsyncMock
    media: tiktok.MediaCache
    redis: Mock

    def paths(self) -> list[str]:
        return [urlsplit(request.args[0]).path for request in self.http.await_args_list]


@pytest.fixture
def attempt(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> CrawlAttempt:
    http = AsyncMock(side_effect=AssertionError("Unexpected HTTP request"))
    monkeypatch.setattr(transport, "async_get", http)
    monkeypatch.setattr(creator_listing, "async_get", http)
    monkeypatch.setattr(post_listing, "async_get", http)

    session = Session({"tt_chain_token": "visitor"}, "test-agent", "146")
    identity = Identity("visitor", session=session)
    pool = Mock(spec=IdentityPool)
    pool.take.return_value = identity
    pool.take_static.return_value = identity
    pool.profile.return_value = tmp_path / identity.id

    def refresh(identity: Identity, session: Session) -> None:
        identity.session = session

    pool.refreshed.side_effect = refresh
    lease = Lease(
        "lease", "proxy:test", {"kind": "proxy", "protocol": "http", "port": 8080, "dynamic": True}
    )
    scheduler = Mock(spec=Scheduler)
    scheduler.lease.return_value = lease
    page = Mock(spec=Page)

    @asynccontextmanager
    async def open_crawl(*_args: object, **_kwargs: object) -> AsyncIterator[object]:
        yield page

    browsers = Mock(spec=Browsers)
    browsers.open_crawl.side_effect = open_crawl
    redis = Mock()
    media = tiktok.MediaCache(redis=redis)
    crawler = crawl.Crawler(pool, scheduler, browsers, media_cache=media, max_video_height=540)
    return CrawlAttempt(
        crawler, identity, lease, pool, scheduler, browsers, page, http, media, redis
    )


@pytest.fixture
def capture(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    session = Session({"tt_chain_token": "captured"}, "browser-agent", "146")
    template = ListingTemplate(
        "count=15&cursor=0&secUid=template-uid&device_id=123",
        session.user_agent,
        session.cookies,
        SigningParams(),
    )
    capture = AsyncMock(return_value=(template, session))
    monkeypatch.setattr(tiktok_client, "capture_listing_template", capture)
    return capture


async def test_routine_crawl_uses_two_http_requests_and_reports_live_progress(
    attempt: CrawlAttempt, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO", logger=crawl.__name__)
    sign = Mock(wraps=signing.sign_query)
    monkeypatch.setattr(signing, "sign_query", sign)
    video = {
        "playAddr": "https://v16.tiktokcdn.com/720",
        "bitrateInfo": [
            {
                "GearName": "normal_720_0",
                "PlayAddr": {"UrlList": ["https://v16.tiktokcdn.com/720"]},
            },
            {"GearName": "normal_540_0", "PlayAddr": {"UrlList": [MEDIA_URL]}},
        ],
    }
    response = listing_response(
        [item(8, 1), item(7, -1, video=video), item(6, -2, imagePost={"images": []})]
    )
    profile_started, listing_started = asyncio.Event(), asyncio.Event()
    finish_profile, finish_listing = asyncio.Event(), asyncio.Event()

    async def get(url: str, **kwargs: object) -> HttpResponse:
        if url == PROFILE_URL:
            profile_started.set()
            await finish_profile.wait()
            return profile_response()
        listing_started.set()
        await finish_listing.wait()
        return response

    attempt.http.side_effect = get
    request = task()
    token = "t" * 16
    runner = Runner(attempt.scheduler, {}, {}, available_identities=lambda: 0, publish=AsyncMock())
    app = control_api(
        token, runner, attempt.pool, attempt.scheduler, crawls=attempt.crawler.progress
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app),
        base_url="http://crawler",
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        job = asyncio.create_task(attempt.crawler(request))
        try:
            await asyncio.wait_for(profile_started.wait(), 2)
            [progress] = attempt.crawler.progress()
            assert (await client.get("/api/crawl-progress")).json() == [
                {
                    "task_id": request.task_id,
                    "handle": "alice",
                    "max_works": 5,
                    "stage": "profile",
                    "pages_read": 0,
                    "works_found": 0,
                }
            ]
            finish_profile.set()
            await asyncio.wait_for(listing_started.wait(), 2)
            [snapshot] = (await client.get("/api/crawl-progress")).json()
            assert (snapshot["stage"], snapshot["pages_read"], snapshot["works_found"]) == (
                "listing",
                0,
                0,
            )
            finish_listing.set()
            result = await asyncio.wait_for(job, 2)
            assert (progress.pages_read, progress.works_found) == (1, 2)
            assert (await client.get("/api/crawl-progress")).json() == []
        finally:
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)

    assert attempt.paths() == ["/@alice", "/api/creator/item_list/"]
    for http_call in attempt.http.await_args_list:
        assert http_call.kwargs["proxy"] == PROXY_URL
        assert http_call.kwargs["headers"]["user-agent"] == "test-agent"
        assert http_call.kwargs["headers"]["cookie"] == "tt_chain_token=visitor"
    query = parse_qs(urlsplit(attempt.http.await_args.args[0]).query)
    assert query["secUid"] == ["alice-uid"] and query["count"] == ["15"]
    assert result["conclusion"] == "ok" and result["profile"] == PROFILE
    assert [work["work_id"] for work in result["works"]] == ["7", "6"]
    assert MEDIA_URL not in json.dumps(result)
    cached = attempt.media.get("7")
    assert cached is not None and (cached.identity_id, cached.urls) == (
        attempt.identity.id,
        (MEDIA_URL,),
    )
    key, seconds, payload = attempt.redis.setex.call_args.args
    assert (key, seconds) == ("video-crawler:media:7", 480)
    assert json.loads(payload) == {
        "urls": [MEDIA_URL],
        "user_agent": "test-agent",
        "token": "visitor",
    }
    attempt.pool.note.assert_called_once_with("list", True)
    [message] = caplog.messages
    assert json.loads(message.removeprefix("listing_response ")) == {
        "identity_id": attempt.identity.id,
        "task_id": request.task_id,
        "line": attempt.lease.line,
        "proxy_line": attempt.lease.line,
        "status": 200,
        "content_bytes": len(response.body),
    }
    sign.assert_not_called()
    attempt.browsers.open_crawl.assert_not_called()
    attempt.pool.take.assert_called_once_with(for_listing=True)
    attempt.scheduler.lease.assert_awaited_once_with(
        CRAWL,
        request.task_id,
        request.avoid,
        attempt_id=request.attempt_id,
        purpose="crawl_creator",
    )
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "normal", None, None, listing_result="complete"
    )
    attempt.pool.refreshed.assert_not_called()
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "listing_ok")


@pytest.mark.parametrize(
    ("status_code", "private", "conclusion"),
    [(10221, False, "not_found"), (10222, False, "private"), (0, True, "private")],
)
async def test_business_conclusions_finish_with_only_the_profile(
    attempt: CrawlAttempt, status_code: int, private: bool, conclusion: str
) -> None:
    gone = conclusion == "not_found"
    if gone:
        attempt.identity.session = None
    attempt.http.side_effect = [
        profile_response(status_code=status_code, private=private, handle=None if gone else "alice")
    ]
    assert await attempt.crawler(task()) == {
        "conclusion": conclusion,
        "profile": None if gone else PROFILE,
    }
    assert attempt.paths() == ["/@alice"]
    if gone:
        headers = attempt.http.await_args.kwargs["headers"]
        assert headers["user-agent"] == crawl.DEFAULT_USER_AGENT
        assert "cookie" not in headers
    attempt.browsers.open_crawl.assert_not_called()
    attempt.pool.note.assert_not_called()
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "normal", None, None, listing_result=None
    )
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral" if gone else "ok")


@pytest.mark.parametrize(
    ("handle", "reason"),
    [(None, "主页没有账号资料（0）"), ("bob", "主页账号是 bob，不是 alice")],
)
async def test_missing_or_mismatched_profile_is_retried(
    attempt: CrawlAttempt, handle: str | None, reason: str
) -> None:
    attempt.http.side_effect = [profile_response(handle=handle)]
    with pytest.raises(Retry) as caught:
        await attempt.crawler(task())
    assert (caught.value.reason, caught.value.line, caught.value.profile) == (
        reason,
        attempt.lease.line,
        None,
    )
    assert attempt.paths() == ["/@alice"]
    attempt.browsers.open_crawl.assert_not_called()
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "suspect", reason, None, listing_result=None
    )
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral")


@pytest.mark.parametrize("limit", [5, 16])
async def test_deep_crawl_paginates_and_reuses_the_template_until_the_token_changes(
    attempt: CrawlAttempt, capture: AsyncMock, limit: int
) -> None:
    unsigned_first = limit == 5
    responses = [profile_response()]
    if unsigned_first:
        responses.append(
            listing_response(
                [item(work_id, work_id, video={"playAddr": MEDIA_URL}) for work_id in range(1, 16)],
                next_cursor="older-unsigned-page",
            )
        )
    responses.extend(
        [
            listing_response([item(31, -1, video={"playAddr": MEDIA_URL})], next_cursor="12"),
            listing_response([item(30, -2)]),
        ]
    )
    attempt.http.side_effect = responses * 3

    result = await attempt.crawler(task(limit))
    capture.assert_awaited_once_with(attempt.page, "alice", line=attempt.lease.line)
    assert result["conclusion"] == "ok" and result["profile"] == PROFILE
    assert [work["work_id"] for work in result["works"]] == ["31", "30"]
    assert await attempt.crawler(task(limit, "second")) == result
    attempt.browsers.open_crawl.assert_called_once_with(
        attempt.pool.profile.return_value, attempt.lease.route, line=attempt.lease.line
    )
    attempt.pool.refreshed.assert_called_once_with(attempt.identity, capture.return_value[1])

    attempt.identity.session = Session({"tt_chain_token": "rotated"}, "other-agent", "146")
    assert await attempt.crawler(task(limit, "third")) == result
    assert attempt.browsers.open_crawl.call_count == capture.await_count == 2

    paths = ["/@alice"]
    if unsigned_first:
        paths.append("/api/creator/item_list/")
    paths.extend(["/api/post/item_list/"] * 2)
    assert attempt.paths() == paths * 3
    signed = [
        request
        for request in attempt.http.await_args_list
        if "/api/post/item_list/" in request.args[0]
    ]
    queries = [parse_qs(urlsplit(request.args[0]).query) for request in signed]
    assert [query["cursor"] for query in queries] == [["0"], ["12"]] * 3
    assert all(query["secUid"] == ["alice-uid"] for query in queries)
    assert all("X-Gnarly" in query for query in queries)
    assert all(request.kwargs["proxy"] == PROXY_URL for request in signed)
    assert all(request.kwargs["headers"]["referer"] == PROFILE_URL for request in signed)
    assert [write.args[0] for write in attempt.redis.setex.call_args_list] == [
        "video-crawler:media:31"
    ] * 3
    assert attempt.media.get("1") is None
    assert json.loads(attempt.redis.setex.call_args.args[2])["token"] == "captured"
    assert (
        attempt.scheduler.release.await_args_list
        == [call(attempt.lease, "normal", None, None, listing_result="complete")] * 3
    )
    assert attempt.pool.give_back.call_args_list == [call(attempt.identity, "listing_ok")] * 3


async def test_profile_without_sec_uid_captures_the_current_creators_template(
    attempt: CrawlAttempt, capture: AsyncMock
) -> None:
    template, session = capture.return_value
    bob_template = ListingTemplate(
        template.raw_query.replace("template-uid", "bob-uid"),
        template.user_agent,
        template.cookies,
        template.signing_params,
    )
    capture.side_effect = [(template, session), (bob_template, session)]
    attempt.http.side_effect = [
        profile_response(),
        listing_response([]),
        profile_response(handle="bob", sec_uid=None),
        listing_response([item(29, -1, author={"uniqueId": "bob"})]),
    ]

    await attempt.crawler(task(16))
    result = await attempt.crawler(task(5, "second", handle="bob"))
    assert result["conclusion"] == "ok"
    assert result["works"][0]["url"] == "https://www.tiktok.com/@bob/video/29"
    assert attempt.paths() == ["/@alice", "/api/post/item_list/", "/@bob", "/api/post/item_list/"]
    assert capture.await_args_list == [
        call(attempt.page, handle, line=attempt.lease.line) for handle in ("alice", "bob")
    ]
    query = parse_qs(urlsplit(attempt.http.await_args.args[0]).query)
    assert query["secUid"] == ["bob-uid"]


@pytest.mark.parametrize("conclusion", [None, "login_required"])
async def test_signed_failure_discards_partial_results_and_falls_back_to_the_browser(
    attempt: CrawlAttempt,
    capture: AsyncMock,
    monkeypatch: pytest.MonkeyPatch,
    conclusion: str | None,
) -> None:
    fallback_session = Session({"tt_chain_token": "fallback"}, "fallback-agent", "146")
    attempt.http.side_effect = [
        profile_response(),
        listing_response([item(10, -1, video={"playAddr": MEDIA_URL})], next_cursor="12"),
        HttpResponse(403, b"denied", {}),
        HttpResponse(403, b"denied", {}),
    ]

    async def read_browser(
        page: object,
        handle: str,
        listing: tiktok.Listing,
        *,
        line: str,
        on_response: Callable[[int, int | None], None],
        on_page: Callable[[int, int], None],
    ) -> tuple[str | None, list[dict], Session]:
        assert (page, handle, line) == (attempt.page, "alice", attempt.lease.line)
        assert not listing.started
        [progress] = attempt.crawler.progress()
        assert (progress.pages_read, progress.works_found) == (0, 0)
        on_response(200, None)
        if conclusion is None:
            on_response(200, 17)
            listing.add(
                "0", {"hasMore": False, "itemList": [item(9, -2, video={"playAddr": MEDIA_URL})]}
            )
            on_page(1, listing.candidate_count)
        return conclusion, listing.works() if conclusion is None else [], fallback_session

    browser = AsyncMock(side_effect=read_browser)
    monkeypatch.setattr(tiktok_client, "read_listing_via_browser", browser)
    result = await attempt.crawler(task(16))
    assert attempt.paths() == ["/@alice"] + ["/api/post/item_list/"] * 3
    browser.assert_awaited_once()
    capture.assert_awaited_once()
    assert (
        attempt.browsers.open_crawl.call_args_list
        == [call(attempt.pool.profile.return_value, attempt.lease.route, line=attempt.lease.line)]
        * 2
    )
    assert (attempt.identity.id, attempt.lease.line) not in attempt.crawler._templates
    assert attempt.media.get("10") is None
    assert result["profile"] == PROFILE
    if conclusion == "login_required":
        assert result == {"conclusion": "login_required", "profile": PROFILE}
        attempt.redis.setex.assert_not_called()
        listing_result, identity_result = "read_failed", "neutral"
        attempt.pool.note.assert_called_once_with("list", True)
    else:
        assert result["conclusion"] == "ok"
        assert [work["work_id"] for work in result["works"]] == ["9"]
        attempt.redis.setex.assert_called_once()
        assert json.loads(attempt.redis.setex.call_args.args[2])["token"] == "fallback"
        listing_result, identity_result = "complete", "listing_ok"
        assert attempt.pool.note.call_args_list == [call("list", True)] * 2
    outcome = "suspect" if conclusion == "login_required" else "normal"
    detail = "作品列表需要登录" if conclusion == "login_required" else None
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, outcome, detail, None, listing_result=listing_result
    )
    attempt.pool.refreshed.assert_called_once_with(attempt.identity, fallback_session)
    attempt.pool.give_back.assert_called_once_with(attempt.identity, identity_result)


@pytest.mark.parametrize(
    ("response", "classification", "returned_as", "reason", "requests"),
    [
        (HttpResponse(200, b"", {}), "empty_response", "empty_response", "连续返回空正文", 3),
        (HttpResponse(503, b"", {}), "read_failed", "neutral", "HTTP 503", 1),
        (listing_response([{}]), "read_failed", "neutral", "作品列表格式不对", 1),
    ],
)
async def test_listing_failures_keep_the_profile_and_report_the_classification(
    attempt: CrawlAttempt,
    monkeypatch: pytest.MonkeyPatch,
    response: HttpResponse,
    classification: str,
    returned_as: str,
    reason: str,
    requests: int,
) -> None:
    monkeypatch.setattr(
        tiktok_client, "CreatorListingClient", partial(CreatorListingClient, empty_delays=(0, 0))
    )
    attempt.http.side_effect = [profile_response(), *([response] * requests)]
    with pytest.raises(crawl.ListingFailure, match=reason) as caught:
        await attempt.crawler(task())
    assert (caught.value.profile, caught.value.line, caught.value.result) == (
        PROFILE,
        attempt.lease.line,
        classification,
    )
    assert attempt.paths() == ["/@alice"] + ["/api/creator/item_list/"] * requests
    attempt.browsers.open_crawl.assert_not_called()
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "suspect", caught.value.reason, None, listing_result=classification
    )
    attempt.pool.give_back.assert_called_once_with(attempt.identity, returned_as)
    if classification == "empty_response":
        assert attempt.pool.note.call_args_list == [call("list", False)] * requests


async def test_empty_complete_listing_is_a_success(attempt: CrawlAttempt) -> None:
    attempt.http.side_effect = [profile_response(), listing_response([])]
    assert await attempt.crawler(task()) == {"conclusion": "ok", "profile": PROFILE, "works": []}
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "normal", "作品列表完整，无符合条件的作品", None, listing_result="complete"
    )
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "listing_ok")


@pytest.mark.parametrize("during_listing", [False, True])
@pytest.mark.parametrize(
    ("status", "outcome", "seconds", "retry_after"),
    [(429, "throttled", 120, 120), (407, "auth_failed", 60, None)],
)
async def test_http_waits_release_the_lease_with_the_http_outcome(
    attempt: CrawlAttempt,
    during_listing: bool,
    status: int,
    outcome: str,
    seconds: int,
    retry_after: int | None,
) -> None:
    responses = [profile_response()] if during_listing else []
    responses.append(HttpResponse(status, b"", {"retry-after": "120"}))
    attempt.http.side_effect = responses
    with pytest.raises(CrawlWait) as caught:
        await attempt.crawler(task())
    assert (caught.value.outcome, caught.value.seconds, caught.value.use) == (
        outcome,
        seconds,
        CRAWL,
    )
    assert attempt.http.await_count == len(responses)
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, outcome, caught.value.reason, retry_after, listing_result=None
    )
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral")
    attempt.pool.note.assert_not_called()
    attempt.browsers.open_crawl.assert_not_called()


@pytest.mark.parametrize("reachable", [True, False])
async def test_proxy_error_is_a_wait_only_if_the_proxy_port_is_unreachable(
    attempt: CrawlAttempt, monkeypatch: pytest.MonkeyPatch, reachable: bool
) -> None:
    error = Retry("作品列表：net::ERR_TUNNEL_CONNECTION_FAILED", attempt.lease.line)
    attempt.http.side_effect = [profile_response(), error]
    probe = AsyncMock(return_value=reachable)
    monkeypatch.setattr(crawl, "proxy_reachable", probe)

    if reachable:
        with pytest.raises(Retry) as caught:
            await attempt.crawler(task())
        assert caught.value is error and error.profile == PROFILE
        outcome, detail, classification = "suspect", error.reason, "read_failed"
    else:
        with pytest.raises(Wait) as caught:
            await attempt.crawler(task())
        detail = "连接代理失败，复查代理端口无响应"
        assert (caught.value.seconds, caught.value.reason, caught.value.use) == (60, detail, CRAWL)
        outcome, classification = "proxy_down", None
    probe.assert_awaited_once_with(attempt.lease.route)
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, outcome, detail, None, listing_result=classification
    )
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral")
    attempt.browsers.open_crawl.assert_not_called()


async def test_browser_error_during_template_capture_keeps_the_profile(
    attempt: CrawlAttempt, capture: AsyncMock
) -> None:
    attempt.http.side_effect = [profile_response()]
    capture.side_effect = BrowserError("closed page")
    with pytest.raises(Retry, match="浏览器出错：closed page") as caught:
        await attempt.crawler(task(16))
    assert (caught.value.profile, caught.value.line) == (PROFILE, attempt.lease.line)
    attempt.browsers.open_crawl.assert_called_once()
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "suspect", caught.value.reason, None, listing_result="read_failed"
    )
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral")


@pytest.mark.parametrize("cancel_after_lease", [True, False])
async def test_cancellation_returns_the_identity_and_any_acquired_lease(
    attempt: CrawlAttempt, cancel_after_lease: bool
) -> None:
    if cancel_after_lease:
        attempt.http.side_effect = [profile_response(), asyncio.CancelledError()]
    else:
        attempt.scheduler.lease.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await attempt.crawler(task())
    assert attempt.crawler.progress() == []
    if cancel_after_lease:
        attempt.scheduler.release.assert_awaited_once_with(
            attempt.lease, "unused", None, None, listing_result=None
        )
        attempt.pool.give_back.assert_called_once_with(attempt.identity, "neutral")
    else:
        attempt.scheduler.release.assert_not_awaited()
        attempt.pool.take.assert_not_called()
        attempt.pool.give_back.assert_not_called()


@pytest.mark.parametrize("dynamic", [False, True], ids=["static", "dynamic"])
async def test_http_only_crawl_records_exact_lease_bytes_in_status(
    attempt: CrawlAttempt, caplog: pytest.LogCaptureFixture, dynamic: bool
) -> None:
    caplog.set_level("INFO", logger=crawl.__name__)
    route = attempt.lease.route | {"dynamic": dynamic, "username": None}
    releases = []

    def schedule(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/proxy-leases":
            return httpx.Response(
                200,
                json={
                    "lease": {
                        "lease_id": attempt.lease.id,
                        "line": attempt.lease.line,
                        "route": route,
                    }
                },
            )
        assert request.url.path == f"/api/proxy-leases/{attempt.lease.id}/release"
        releases.append(json.loads(request.content))
        return httpx.Response(200)

    responses = iter([(profile_response(), 7, 101), (listing_response([]), 11, 202)])

    async def get(_url: str, *, on_bytes: Callable[[int, int], None], **_kwargs: object):
        response, tx, rx = next(responses)
        on_bytes(tx, rx)
        return response

    attempt.http.side_effect = get
    scheduler = Scheduler(Settings(service_token=SecretStr("test")))
    await scheduler._http.aclose()
    mode = "dynamic" if dynamic else "static"
    key = f"crawl_creator.{mode}"
    expected = {"tx_bytes": 18, "rx_bytes": 303, "total_bytes": 321, "leases": 1}
    before = proxy_traffic().get(key, dict.fromkeys(expected, 0))
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(schedule), base_url="http://scheduler"
    ) as scheduler_client:
        scheduler._http = scheduler_client
        crawler = crawl.Crawler(attempt.pool, scheduler, attempt.browsers)
        runner = Runner(scheduler, {}, {}, available_identities=lambda: 0, publish=AsyncMock())
        token = "t" * 16
        attempt.pool.summary.return_value = {}
        app = control_api(token, runner, attempt.pool, scheduler)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app),
            base_url="http://crawler",
            headers={"Authorization": f"Bearer {token}"},
        ) as client:
            assert (await crawler(task(15)))["works"] == []
            status = (await client.get("/api/status")).json()
        await crawler.close()

    totals = status["proxy_traffic"][key]
    assert {field: totals[field] - before[field] for field in expected} == expected
    assert status["leases"] == 0
    assert [release["outcome"] for release in releases] == ["normal"]
    assert attempt.paths() == ["/@alice", "/api/creator/item_list/"]
    assert all(
        request.kwargs["headers"]["cookie"] == "tt_chain_token=visitor"
        for request in attempt.http.await_args_list
    )
    attempt.browsers.open_crawl.assert_not_called()
    attempt.pool.warm_static.assert_not_awaited()
    if dynamic:
        attempt.pool.take.assert_called_once_with(for_listing=True)
        attempt.pool.give_back.assert_called_once_with(attempt.identity, "listing_ok")
        attempt.pool.take_static.assert_not_called()
    else:
        attempt.pool.take_static.assert_called_once_with(attempt.lease.line)
        attempt.pool.give_back_static.assert_called_once_with(
            attempt.identity, "normal", None, None
        )
        attempt.pool.take.assert_not_called()
        assert [
            record.getMessage() for record in caplog.records if "static_crawl" in record.msg
        ] == [f"static_crawl line={attempt.lease.line} tier=unsigned outcome=normal bytes=321"]


async def test_template_and_http_sessions_are_scoped_by_line(
    attempt: CrawlAttempt, capture: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    lease_list = [
        Lease(f"lease-{index}", line, attempt.lease.route.copy())
        for index, line in enumerate((attempt.lease.line, "proxy:other", attempt.lease.line))
    ]
    meters = [RelayTraffic(lease.line, "crawl_creator", dynamic=True) for lease in lease_list]
    for lease, meter in zip(lease_list, meters, strict=True):
        lease.route["_traffic"] = meter
    first, other, last = lease_list
    attempt.scheduler.lease.side_effect = lease_list
    denied = HttpResponse(400, b"invalid", {})
    template, session = capture.return_value
    fallback = AsyncMock(return_value=(None, [], session))
    monkeypatch.setattr(tiktok_client, "read_listing_via_browser", fallback)
    responses = iter(
        [
            profile_response(),
            listing_response([]),
            profile_response(),
            denied,
            denied,
            profile_response(),
            listing_response([]),
        ]
    )

    async def get(_url: str, *, on_bytes: Callable[[int, int], None], **_kwargs: object):
        response = next(responses)
        on_bytes(8, 34)
        return response

    attempt.http.side_effect = get
    for index in range(3):
        assert (await attempt.crawler(task(16, f"attempt-{index}")))["works"] == []
    assert capture.await_args_list == [
        call(attempt.page, "alice", line=attempt.lease.line),
        call(attempt.page, "alice", line=other.line),
    ]
    fallback.assert_awaited_once()
    assert attempt.crawler._templates == {
        (attempt.identity.id, attempt.lease.line): (session.token, template)
    }
    sessions = [request.kwargs["session"] for request in attempt.http.await_args_list]
    assert sessions[0] is sessions[1] is sessions[5] is sessions[6]
    assert sessions[2] is sessions[3] is sessions[4] and sessions[2] is not sessions[0]
    assert [release.args[0] for release in attempt.scheduler.release.await_args_list] == [
        first,
        other,
        last,
    ]
    assert [(meter.tx_bytes, meter.rx_bytes) for meter in meters] == [(16, 68), (24, 102), (16, 68)]
    await attempt.crawler.close()
    assert not attempt.crawler._templates


@pytest.mark.parametrize("tier", ["ssr", "unsigned", "signed", "browser"])
async def test_static_429_stops_at_the_current_tier_once(
    attempt: CrawlAttempt, capture: AsyncMock, monkeypatch: pytest.MonkeyPatch, tier: str
) -> None:
    attempt.lease.route["dynamic"] = False
    template, session = capture.return_value
    attempt.identity.session = session
    attempt.identity.warmed = True
    attempt.crawler._templates[attempt.identity.id, attempt.lease.line] = (session.token, template)
    limited = HttpResponse(429, b"", {"retry-after": "120"})
    responses = [] if tier == "ssr" else [profile_response()]
    if tier == "browser":
        denied = HttpResponse(400, b"invalid", {})
        responses.extend([denied, denied])
        fallback = AsyncMock(side_effect=HttpStatusError(429, "120", "浏览器限流（429）"))
        monkeypatch.setattr(tiktok_client, "read_listing_via_browser", fallback)
    else:
        responses.append(limited)
    attempt.http.side_effect = responses
    limit = 16 if tier in {"signed", "browser"} else 5
    with pytest.raises(CrawlWait) as caught:
        await attempt.crawler(task(limit))
    assert attempt.http.await_count == len(responses)
    assert attempt.browsers.open_crawl.call_count == (1 if tier == "browser" else 0)
    assert not attempt.crawler._templates
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "rate_limited", caught.value.reason, 120, listing_result=None
    )
    attempt.pool.give_back_static.assert_called_once_with(
        attempt.identity, "rate_limited", None, 120
    )


@pytest.fixture
def pinned(attempt: CrawlAttempt, tmp_path: Path) -> tuple[IdentityPool, Identity]:
    attempt.lease.route["dynamic"] = False
    settings = Settings(service_token=SecretStr("test"), profile_root=tmp_path)
    pool = IdentityPool(settings, Mock(), attempt.scheduler, attempt.browsers)
    identity = pool.take_static(attempt.lease.line)
    pool.give_back_static(identity, "normal", attempt.identity.session, None)
    identity.static_ready_at = 0
    attempt.crawler._pool = pool
    return pool, identity


async def test_static_unavailable_creator_preserves_pinned_identity(
    attempt: CrawlAttempt, pinned: tuple[IdentityPool, Identity]
) -> None:
    pool, identity = pinned
    session = identity.session
    attempt.http.side_effect = [profile_response(status_code=209002, handle=None)]

    assert await attempt.crawler(task()) == {"conclusion": "not_found", "profile": None}
    assert attempt.paths() == ["/@alice"]
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "normal", None, None, listing_result=None
    )
    attempt.browsers.open_crawl.assert_not_called()
    attempt.browsers.invalidate.assert_not_called()
    assert identity.session is session and not identity.busy
    assert identity.static_risk is None and identity.cooldown_until == 0
    identity.static_ready_at = 0
    assert pool.take_static(attempt.lease.line) is identity


@pytest.mark.parametrize(
    "responses",
    [
        [Retry("达人主页超时")],
        [Retry("达人主页失败：connection reset by peer")],
        [HttpResponse(503, b"upstream", {})] * 2,
    ],
    ids=["timeout", "reset", "upstream-503"],
)
async def test_static_network_failure_preserves_pinned_identity(
    attempt: CrawlAttempt,
    pinned: tuple[IdentityPool, Identity],
    responses: list[HttpResponse | Retry],
) -> None:
    pool, identity = pinned
    session = identity.session
    attempt.http.side_effect = responses
    with pytest.raises(Retry) as caught:
        await attempt.crawler(task())
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "transient", caught.value.reason, None, listing_result=None
    )
    assert identity.session is session and identity.static_risk is None and not identity.busy
    identity.static_ready_at = 0
    assert pool.take_static(attempt.lease.line) is identity
    attempt.browsers.open_crawl.assert_not_called()


async def test_static_unsigned_empty_200_cools_then_retires_pinned_identity(
    attempt: CrawlAttempt, pinned: tuple[IdentityPool, Identity], monkeypatch: pytest.MonkeyPatch
) -> None:
    pool, identity = pinned
    monkeypatch.setattr(
        tiktok_client, "CreatorListingClient", partial(CreatorListingClient, empty_delays=(0, 0))
    )
    attempt.http.side_effect = [profile_response(), *([HttpResponse(200, b"", {})] * 3)]
    with pytest.raises(crawl.ListingFailure) as caught:
        await attempt.crawler(task())
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "suspect", caught.value.reason, None, listing_result="empty_response"
    )
    attempt.browsers.open_crawl.assert_not_called()
    attempt.browsers.invalidate.assert_called_once_with(pool.profile(identity))
    assert identity.session is None and identity.static_risk == "suspect" and not identity.busy
    assert identity.cooldown_until > time.time()
    with pytest.raises(Wait, match="冷却"):
        pool.take_static(attempt.lease.line)
    identity.cooldown_until = identity.static_ready_at = 0
    replacement = pool.take_static(attempt.lease.line)
    assert identity.retired_at is not None and replacement.id != identity.id
    assert replacement.static_line == attempt.lease.line


async def test_static_cancel_releases_unused_without_changing_the_pinned_session(
    attempt: CrawlAttempt, pinned: tuple[IdentityPool, Identity]
) -> None:
    _, identity = pinned
    session = identity.session
    started = asyncio.Event()

    async def get(*_args: object, **_kwargs: object) -> HttpResponse:
        started.set()
        await asyncio.Future()
        raise AssertionError("request should be cancelled")

    attempt.http.side_effect = get
    job = asyncio.create_task(attempt.crawler(task()))
    try:
        await asyncio.wait_for(started.wait(), 2)
    finally:
        job.cancel()
        with pytest.raises(asyncio.CancelledError):
            await job
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "unused", None, None, listing_result=None
    )
    assert identity.session is session and identity.static_risk is None and not identity.busy
    assert identity.static_ready_at == 0


async def test_static_warms_only_once_when_capture_and_fallback_both_open_chrome(
    attempt: CrawlAttempt, capture: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempt.lease.route["dynamic"] = False
    denied = HttpResponse(400, b"invalid", {})
    attempt.http.side_effect = [profile_response(), denied, denied]

    async def warm(identity: Identity, page: object) -> bool:
        assert page is attempt.page
        identity.warmed = True
        return True

    attempt.pool.warm_static.side_effect = warm
    fallback = AsyncMock(return_value=(None, [], capture.return_value[1]))
    monkeypatch.setattr(tiktok_client, "read_listing_via_browser", fallback)
    assert (await attempt.crawler(task(16)))["works"] == []
    assert attempt.browsers.open_crawl.call_count == 2
    attempt.pool.warm_static.assert_awaited_once_with(attempt.identity, attempt.page)
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "normal", "作品列表完整，无符合条件的作品", None, listing_result="complete"
    )


async def test_local_chrome_launch_error_releases_unused(attempt: CrawlAttempt) -> None:
    attempt.lease.route["dynamic"] = False
    attempt.http.side_effect = [profile_response()]
    attempt.browsers.open_crawl.side_effect = BrowserLaunchError("Chrome executable missing")
    with pytest.raises(Retry, match="Chrome executable missing") as caught:
        await attempt.crawler(task(16))
    assert caught.value.line is None
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "unused", caught.value.reason, None, listing_result=None
    )


@pytest.mark.parametrize(
    ("status", "body", "headers", "outcome"),
    [
        (200, b"<h1>Verify to continue</h1>", {}, "suspect"),
        (200, b'<div id="captcha-verify-container"></div>', {}, "rate_limited"),
        (403, b"", {"cf-mitigated": "challenge"}, "rate_limited"),
    ],
)
async def test_static_challenges_distinguish_soft_and_hard_blocks(
    attempt: CrawlAttempt, status: int, body: bytes, headers: dict[str, str], outcome: str
) -> None:
    attempt.lease.route["dynamic"] = False
    attempt.http.side_effect = [HttpResponse(status, body, headers)]
    error_type = Retry if outcome == "suspect" else CrawlWait
    with pytest.raises(error_type):
        await attempt.crawler(task())
    assert attempt.scheduler.release.await_args_list[0].args[1] == outcome
    assert attempt.http.await_count == attempt.scheduler.release.await_count == 1
    attempt.browsers.open_crawl.assert_not_called()


@pytest.mark.parametrize(("status", "outcome"), [(403, "rate_limited"), (502, "transient")])
async def test_static_browser_navigation_classifies_http_failures(
    attempt: CrawlAttempt, capture: AsyncMock, status: int, outcome: str
) -> None:
    attempt.lease.route["dynamic"] = False
    attempt.identity.warmed = True
    attempt.http.side_effect = [profile_response()]
    response = Mock(spec=Response, status=status, headers={}, url=PROFILE_URL)
    response.request.is_navigation_request.return_value = True
    response.frame = attempt.page.main_frame

    async def navigate(*_args: object, **_kwargs: object) -> None:
        [event] = attempt.page.on.call_args_list
        event.args[1](response)
        raise Retry("未能拦截到作品列表参数模板")

    capture.side_effect = navigate
    error_type = CrawlWait if status == 403 else Retry
    with pytest.raises(error_type, match=f"HTTP {status}"):
        await attempt.crawler(task(16))
    assert attempt.scheduler.release.await_args_list[0].args[1] == outcome
    assert attempt.scheduler.release.await_count == 1


async def test_static_proxy_connect_407_discards_only_the_lease_line(attempt: CrawlAttempt) -> None:
    attempt.lease.route["dynamic"] = False
    other = await attempt.crawler._http.get(PROXY_URL, line="proxy:other")
    original = await attempt.crawler._http.get(PROXY_URL, line=attempt.lease.line)
    attempt.http.side_effect = Retry("达人主页失败：CurlError: CONNECT tunnel failed, response 407")
    with pytest.raises(CrawlWait) as caught:
        await attempt.crawler(task())
    assert caught.value.outcome == "auth_failed"
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "auth_failed", caught.value.reason, None, listing_result=None
    )
    assert await attempt.crawler._http.get(PROXY_URL, line="proxy:other") is other
    assert await attempt.crawler._http.get(PROXY_URL, line=attempt.lease.line) is not original
    await attempt.crawler.close()


def test_retry_after_accepts_seconds_http_dates_and_missing_headers() -> None:
    assert crawl.retry_after_seconds("7200") == 7200
    date = format_datetime(datetime.now(UTC) + timedelta(seconds=120), usegmt=True)
    assert 118 <= crawl.retry_after_seconds(date) <= 120
    assert crawl.retry_after_seconds("later") == 60
    assert crawl.retry_after_seconds(None) == 60


async def test_full_unsigned_terminal_page_never_launches_chrome(attempt: CrawlAttempt) -> None:
    attempt.http.side_effect = [
        profile_response(), listing_response([item(work_id, -1) for work_id in range(1, 16)])
    ]
    result = await attempt.crawler(task(15))

    assert [work["work_id"] for work in result["works"]] == list(map(str, range(15, 0, -1)))
    assert attempt.paths() == ["/@alice", "/api/creator/item_list/"]
    attempt.browsers.open_crawl.assert_not_called()
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, "normal", None, None, listing_result="complete"
    )


@pytest.mark.parametrize(("dynamic", "outcome"), [(False, "rate_limited"), (True, "throttled")])
async def test_browser_fallback_reports_observed_429_after_a_terminal_page(
    attempt: CrawlAttempt, capture: AsyncMock, monkeypatch: pytest.MonkeyPatch,
    dynamic: bool, outcome: str,
) -> None:
    attempt.lease.route["dynamic"] = dynamic
    attempt.identity.warmed = True
    denied = HttpResponse(400, b"invalid", {})
    attempt.http.side_effect = [profile_response(), denied, denied]
    terminal = listing_response([item(1, -1)]).body
    url = f"https://www.tiktok.com{tiktok.ITEM_LIST}?cursor=0"
    success = SimpleNamespace(
        url=url, status=200, headers={}, body=AsyncMock(return_value=terminal)
    )
    limited = SimpleNamespace(url=url, status=429, headers={"retry-after": "73"})

    async def navigate(*_args: object, **_kwargs: object) -> None:
        listeners = {
            call.args[1] for call in attempt.page.on.call_args_list if call.args[0] == "response"
        } - {call.args[1] for call in attempt.page.remove_listener.call_args_list}
        for response in (success, limited, success):
            for listener in listeners:
                listener(response)

    attempt.page.goto = AsyncMock(side_effect=navigate)
    session = capture.return_value[1]
    monkeypatch.setattr(browser_listing, "session_of", AsyncMock(return_value=session))
    probe = AsyncMock(return_value=False)
    monkeypatch.setattr(crawl, "proxy_reachable", probe)

    with pytest.raises(CrawlWait, match="429") as caught:
        await attempt.crawler(task(16))

    success.body.assert_awaited_once()
    probe.assert_not_awaited()
    assert caught.value.seconds == 73
    attempt.scheduler.release.assert_awaited_once_with(
        attempt.lease, outcome, caught.value.reason, 73, listing_result=None
    )


async def test_cancelled_crawl_waits_for_the_single_inflight_lease_release(
    attempt: CrawlAttempt,
) -> None:
    started, received = asyncio.Event(), asyncio.Event()
    allow_response = asyncio.Event()

    async def release_endpoint(request: httpx.Request) -> httpx.Response:
        assert request.url.path == f"/api/proxy-leases/{attempt.lease.id}/release"
        assert json.loads(request.content) == {
            "outcome": "normal", "detail": None, "retry_after": None, "listing_result": "complete"
        }
        started.set()
        await allow_response.wait()
        received.set()
        return httpx.Response(204)

    attempt.http.side_effect = [profile_response(), listing_response([item(1, -1)])]
    async with httpx.AsyncClient(
        base_url="http://scheduler.test", transport=httpx.MockTransport(release_endpoint)
    ) as client:
        attempt.scheduler._http = client
        attempt.scheduler.leases = {attempt.lease.id}
        attempt.scheduler.release.side_effect = partial(Scheduler.release, attempt.scheduler)
        running = asyncio.create_task(attempt.crawler(task()))
        await asyncio.wait_for(started.wait(), 1)
        running.cancel()
        await asyncio.sleep(0)
        allow_response.set()
        with pytest.raises(asyncio.CancelledError):
            await running

    assert received.is_set()
    attempt.scheduler.release.assert_awaited_once()
    attempt.pool.give_back.assert_called_once_with(attempt.identity, "listing_ok")


async def test_cancelled_crawl_bounds_a_stalled_lease_release(
    attempt: CrawlAttempt, monkeypatch: pytest.MonkeyPatch
) -> None:
    started, stopped = asyncio.Event(), asyncio.Event()

    async def stalled_release(*_args: object, **_kwargs: object) -> None:
        started.set()
        try:
            await asyncio.Future()
        finally:
            stopped.set()

    monkeypatch.setattr(crawl, "_LEASE_RELEASE_TIMEOUT", 0.05)
    attempt.http.side_effect = [profile_response(), listing_response([])]
    attempt.scheduler.release.side_effect = stalled_release
    running = asyncio.create_task(attempt.crawler(task()))
    await asyncio.wait_for(started.wait(), 1)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running

    assert stopped.is_set()
    attempt.scheduler.release.assert_awaited_once()

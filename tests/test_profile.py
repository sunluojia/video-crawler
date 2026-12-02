"""Creator profiles and HTTP retry behavior."""

import json
from unittest.mock import AsyncMock

import pytest

from video_crawler.errors import Retry
from video_crawler.scheduler import CRAWL
from video_crawler.tiktok_client import (
    CrawlWait,
    CreatorProfile,
    HttpResponse,
    ProfileClient,
    parse_profile,
    transport,
)

CHALLENGE_PAGE = "<html>Verify to continue</html>"


def _html(scope: dict[str, object]) -> str:
    data = json.dumps({"__DEFAULT_SCOPE__": scope})
    return f'<script id="__UNIVERSAL_DATA_FOR_REHYDRATION__">{data}</script>'


def _profile_html(*, private: bool = False, nickname: str = "Alice") -> str:
    return _html(
        {
            "webapp.user-detail": {
                "statusCode": 0,
                "userInfo": {
                    "user": {
                        "uniqueId": "alice",
                        "nickname": nickname,
                        "secUid": "creator-sec-uid",
                        "id": "1234",
                        "signature": "Hello",
                        "privateAccount": private,
                    },
                    "stats": {"followerCount": 200, "heartCount": 75, "videoCount": 0},
                },
            }
        }
    )


@pytest.fixture(name="get")
def _get(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    request = AsyncMock(spec=transport.async_get)
    monkeypatch.setattr(transport, "async_get", request)
    return request


def test_parse_normal_profile() -> None:
    profile = parse_profile(_profile_html())
    assert profile is not None
    assert profile == CreatorProfile(
        unique_id="alice",
        nickname="Alice",
        sec_uid="creator-sec-uid",
        user_id="1234",
        signature="Hello",
        private=False,
        follower_count=200,
        heart_count=75,
        video_count=0,
        status_code=0,
    )
    assert not profile.is_gone
    assert not profile.is_private
    assert profile.to_crawled_profile() == {
        "handle": "alice",
        "url": "https://www.tiktok.com/@alice",
        "nickname": "Alice",
        "platform_user_id": "1234",
    }


@pytest.mark.parametrize(
    ("status", "gone", "private"), [(10221, True, False), (10222, False, True)]
)
def test_parse_account_status(status: int, gone: bool, private: bool) -> None:
    profile = parse_profile(_html({"webapp.user-detail": {"statusCode": status}}))
    assert profile is not None
    assert profile.status_code == status
    assert profile.is_gone is gone
    assert profile.is_private is private
    assert profile.to_crawled_profile() is None


def test_parse_private_account_with_empty_nickname() -> None:
    profile = parse_profile(_profile_html(private=True, nickname=""))
    assert profile is not None
    assert profile.private and profile.is_private
    assert profile.status_code == 0
    crawled = profile.to_crawled_profile()
    assert crawled is not None
    assert crawled["nickname"] is None


@pytest.mark.parametrize(
    "html",
    [
        CHALLENGE_PAGE,
        _html({"webapp.app-context": {}}),
        _html({"webapp.user-detail": {}}),
        _html({"webapp.user-detail": []}),
    ],
)
def test_parse_missing_data(html: str) -> None:
    assert parse_profile(html) is None


@pytest.mark.parametrize("cookies", [None, {}, {"sid": "abc", "msToken": "def"}])
async def test_fetch_profile(get: AsyncMock, cookies: dict[str, str] | None) -> None:
    get.return_value = HttpResponse(200, _profile_html().encode(), {})
    client = ProfileClient(
        "test-agent", cookies=cookies, proxy="socks5h://proxy:1080", timeout=5, language="es-ES"
    )
    assert (await client.fetch("alice", line="line-a")).unique_id == "alice"

    headers = {
        "user-agent": "test-agent",
        "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "accept-language": "es-ES,en;q=0.8",
    }
    if cookies:
        headers["cookie"] = "sid=abc; msToken=def"
    get.assert_awaited_once_with(
        "https://www.tiktok.com/@alice",
        headers=headers,
        proxy="socks5h://proxy:1080",
        timeout=5,
        line="line-a",
        step="达人主页",
    )


@pytest.mark.parametrize("status", [10221, 10222])
async def test_fetch_returns_account_status(get: AsyncMock, status: int) -> None:
    html = _html({"webapp.user-detail": {"statusCode": status}})
    get.return_value = HttpResponse(200, html.encode(), {})
    profile = await ProfileClient("test-agent").fetch("alice")
    assert profile.status_code == status
    assert get.await_count == 1


async def test_fetch_retries_http_failure_once_then_succeeds(get: AsyncMock) -> None:
    get.side_effect = [HttpResponse(503, b"", {}), HttpResponse(200, _profile_html().encode(), {})]
    assert (await ProfileClient("test-agent").fetch("alice")).unique_id == "alice"
    assert get.await_count == 2
    assert get.await_args_list[0] == get.await_args_list[1]


async def test_fetch_retries_http_failure_once_then_raises(get: AsyncMock) -> None:
    get.side_effect = [HttpResponse(503, b"", {}), HttpResponse(502, b"", {})]
    with pytest.raises(Retry, match="达人主页 HTTP 502") as failure:
        await ProfileClient("test-agent").fetch("alice", line="line-a")
    assert failure.value.line == "line-a"
    assert get.await_count == 2


@pytest.mark.parametrize(
    ("status", "seconds", "outcome"), [(429, 17, "throttled"), (407, 60, "auth_failed")]
)
@pytest.mark.parametrize("first_attempt_fails", [False, True])
async def test_fetch_waits_on_http_status(
    get: AsyncMock, status: int, seconds: int, outcome: str, first_attempt_fails: bool
) -> None:
    wait_response = HttpResponse(status, b"", {"retry-after": "17"})
    responses = [HttpResponse(503, b"", {})] if first_attempt_fails else []
    get.side_effect = [*responses, wait_response]
    with pytest.raises(CrawlWait) as failure:
        await ProfileClient("test-agent").fetch("alice")
    assert failure.value.use == CRAWL
    assert failure.value.seconds == seconds
    assert failure.value.outcome == outcome
    assert get.await_count == (2 if first_attempt_fails else 1)


async def test_fetch_retries_challenge_through_scheduler(get: AsyncMock) -> None:
    get.return_value = HttpResponse(200, CHALLENGE_PAGE.encode(), {})
    with pytest.raises(Retry, match="达人主页没有页面数据") as failure:
        await ProfileClient("test-agent").fetch("alice", line="line-a")
    assert failure.value.line == "line-a"
    assert get.await_count == 1

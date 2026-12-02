from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock, call
from urllib.parse import parse_qs, urlsplit

import pytest

from video_crawler.tiktok_client import CreatorListingClient, HttpStatusError, ListingFailure
from video_crawler.tiktok_client import creator_listing as creator
from video_crawler.tiktok_client.transport import HttpResponse


def test_unsigned_url_uses_web_params_and_a_19_digit_device_id():
    client = CreatorListingClient("test-UA", {}, region="GB", language="en-GB")
    url = urlsplit(client.build_url("uid+/=", count=20, cursor_ms=0))
    query = parse_qs(url.query)
    (device_id,) = query.pop("device_id")
    assert len(device_id) == 19 and device_id.isdecimal()
    assert f"{url.scheme}://{url.netloc}{url.path}" == creator.CREATOR_ITEM_LIST
    assert query == {
        "aid": ["1988"],
        "app_name": ["tiktok_web"],
        "channel": ["tiktok_web"],
        "app_language": ["en"],
        "language": ["en"],
        "webcast_language": ["en"],
        "browser_language": ["en-GB"],
        "browser_name": ["Mozilla"],
        "browser_online": ["true"],
        "cookie_enabled": ["true"],
        "browser_platform": ["Win32"],
        "browser_version": ["5.0 (Windows)"],
        "os": ["windows"],
        "count": ["15"],
        "cursor": ["0"],
        "device_platform": ["web_pc"],
        "focus_state": ["true"],
        "is_page_visible": ["true"],
        "from_page": ["user"],
        "history_len": ["2"],
        "is_fullscreen": ["false"],
        "region": ["GB"],
        "screen_height": ["1080"],
        "screen_width": ["1920"],
        "secUid": ["uid+/="],
        "type": ["1"],
        "tz_name": ["UTC"],
    }


def test_creator_batch_uses_shared_work_selection():
    def item(work_id: int, created: int, **fields: object) -> dict:
        return {"id": work_id, "createTime": created, "author": {"uniqueId": "alice"}, **fields}

    photo = item(11, 8, imagePost={"images": []})
    items = [item(30, 11), item(10, 8), photo, photo, item(9, 7)]
    args = {"cutoff": datetime.fromtimestamp(10, UTC)}
    result = creator.select_creator_works(items, limit=2, **args)
    assert result.settled
    assert result.item_count == 5
    assert [(work["work_id"], work["type"]) for work in result.works] == [
        ("11", "photo"),
        ("10", "video"),
    ]
    assert creator.select_creator_works(items, limit=16, **args) == creator.CreatorListingResult(
        False, [], 5
    )
    full_batch = [item(work_id, 8) for work_id in range(15)]
    assert creator.select_creator_works(
        full_batch, limit=2, **args
    ) == creator.CreatorListingResult(False, [], 15)


async def test_creator_retries_500_and_empty_responses_with_the_same_url(monkeypatch):
    body = b'{"statusCode":"0","itemList":[{"id":"1"}]}'
    get = AsyncMock(
        side_effect=[
            HttpResponse(500, b"", {}),
            HttpResponse(200, b"", {}),
            HttpResponse(200, body, {}),
        ]
    )
    monkeypatch.setattr(creator, "async_get", get)
    observed = Mock()
    client = CreatorListingClient("test-UA", {"a": "1", "b": "2"}, empty_delays=(0.0, 0.0))

    assert await client.fetch_page("alice", "uid", on_response=observed) == ([{"id": "1"}], None)
    assert observed.call_args_list == [call(500, 0), call(200, 0), call(200, len(body))]
    assert len({attempt.args[0] for attempt in get.await_args_list}) == 1
    assert get.await_args.kwargs["headers"] == {
        "user-agent": "test-UA",
        "referer": "https://www.tiktok.com/@alice",
        "accept": "application/json",
        "cookie": "a=1; b=2",
    }


@pytest.mark.parametrize(
    ("status", "body", "result", "attempts"),
    [
        (500, b"", "read_failed", 2),
        (200, b"", "empty_response", 3),
        (403, b"", "read_failed", 1),
        (200, b"<html>", "read_failed", 1),
        (200, b"[]", "read_failed", 1),
        (200, b'{"statusCode":42}', "read_failed", 1),
        (200, b'{"itemList":{}}', "read_failed", 1),
    ],
)
async def test_creator_classifies_failure(monkeypatch, status, body, result, attempts):
    get = AsyncMock(return_value=HttpResponse(status, body, {}))
    monkeypatch.setattr(creator, "async_get", get)
    client = CreatorListingClient("test-UA", {}, empty_delays=(0.0, 0.0))
    with pytest.raises(ListingFailure) as error:
        await client.fetch_page("alice", "uid", line="line-a")
    assert (error.value.result, error.value.line) == (result, "line-a")
    assert get.await_count == attempts
    assert "cookie" not in get.await_args.kwargs["headers"]


async def test_creator_accepts_missing_item_list_and_honors_retry_after(monkeypatch):
    get = AsyncMock(
        side_effect=[HttpResponse(200, b"{}", {}), HttpResponse(429, b"", {"retry-after": "12"})]
    )
    monkeypatch.setattr(creator, "async_get", get)
    client = CreatorListingClient("test-UA", {}, empty_delays=(0.0, 0.0))
    assert await client.fetch_page("alice", "uid") == ([], None)
    with pytest.raises(HttpStatusError) as error:
        await client.fetch_page("alice", "uid")
    assert (error.value.status, error.value.retry_after) == (429, "12")
    assert get.await_count == 2

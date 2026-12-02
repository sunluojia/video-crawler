from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock, call

import pytest

from video_crawler.tiktok import Listing
from video_crawler.tiktok_client import (
    BrowserFallbackNeeded,
    CrawlWait,
    ListingFailure,
    ListingTemplate,
    PostListingClient,
    SigningParams,
    read_post_listing,
)
from video_crawler.tiktok_client import post_listing as post
from video_crawler.tiktok_client.signing import query_param, raw_query, signing_text
from video_crawler.tiktok_client.transport import HttpResponse


@pytest.fixture
def client() -> PostListingClient:
    template = ListingTemplate(
        "count=15&cursor=17&browser_version=5.0%20(Windows)&secUid=old"
        "&X-Dynosaur=dino&msToken=token&device_id=&X-Bogus=old&X-Gnarly=old",
        "test-UA",
        {"token": "visitor"},
        SigningParams(),
    )
    return PostListingClient(template, "https://www.tiktok.com/@alice", empty_delays=(0.0, 0.0))


def test_post_query_replaces_values_in_place_and_signs_the_original_encoding(client):
    query = client.build_query("0", count=40, sec_uid="new+/=", device_id="123")
    assert query == (
        "count=35&cursor=0&browser_version=5.0%20(Windows)&secUid=new%2B%2F%3D"
        "&X-Dynosaur=dino&msToken=token&device_id=123&X-Bogus=old&X-Gnarly=old"
    )
    url = client.build_url("0", count=40, sec_uid="new+/=", device_id="123")
    assert url.startswith(f"{post.POST_ITEM_LIST}?")
    assert signing_text(raw_query(url)) == signing_text(query)
    assert query_param(raw_query(url), "X-Bogus") == "1"
    assert query_param(raw_query(url), "X-Gnarly") not in (None, "old")


async def test_post_injects_a_device_id_and_resigns_each_retry(client, monkeypatch):
    ok = b'{"statusCode":0,"hasMore":false,"itemList":[]}'
    get = AsyncMock(
        side_effect=[
            HttpResponse(200, b"", {}),
            HttpResponse(200, b"", {}),
            HttpResponse(403, b"denied", {}),
            HttpResponse(200, ok, {}),
        ]
    )
    monkeypatch.setattr(post, "async_get", get)
    device_id = Mock(return_value="1234567890123456789")
    monkeypatch.setattr(post, "generate_device_id", device_id)
    sign = Mock(wraps=post.signing.sign_query)
    monkeypatch.setattr(post.signing, "sign_query", sign)
    observed = Mock()

    assert (await client.fetch_page("0", on_response=observed))["itemList"] == []
    device_id.assert_called_once_with()
    assert observed.call_args_list == [call(200, 0), call(200, 0), call(403, 6), call(200, len(ok))]
    urls = [attempt.args[0] for attempt in get.await_args_list]
    assert len(set(urls)) == 4
    assert [query_param(raw_query(url), "device_id") for url in urls] == [
        "",
        device_id.return_value,
        device_id.return_value,
        device_id.return_value,
    ]
    assert all(args.args[1] == client.template.user_agent for args in sign.call_args_list)
    assert get.await_args.kwargs["headers"] == {
        "user-agent": client.template.user_agent,
        "cookie": "token=visitor",
        "referer": client.referer,
        "accept": "application/json, text/plain, */*",
    }


@pytest.mark.parametrize(
    ("status", "body", "error_type", "attempts"),
    [
        (407, b"", CrawlWait, 1),
        (429, b"", CrawlWait, 1),
        (400, b'{"statusCode":10201}', ListingFailure, 1),
        (400, b"invalid", BrowserFallbackNeeded, 2),
        (403, b"", BrowserFallbackNeeded, 2),
        (200, b"invalid", BrowserFallbackNeeded, 2),
        (200, b'{"statusCode":42}', BrowserFallbackNeeded, 2),
        (200, b"", ListingFailure, 4),
    ],
)
async def test_post_classifies_failure(client, monkeypatch, status, body, error_type, attempts):
    get = AsyncMock(return_value=HttpResponse(status, body, {"retry-after": "12"}))
    monkeypatch.setattr(post, "async_get", get)
    with pytest.raises(error_type) as error:
        await client.fetch_page("0", line="line-a")
    assert get.await_count == attempts
    if isinstance(error.value, CrawlWait):
        assert error.value.outcome == ("throttled" if status == 429 else "auth_failed")
        assert error.value.seconds == (12 if status == 429 else 60)
    else:
        assert error.value.line == "line-a"
        if isinstance(error.value, ListingFailure):
            assert error.value.result == ("empty_response" if status == 200 else "read_failed")


def _item(work_id: str, created: int) -> dict:
    return {"id": work_id, "createTime": created, "author": {"uniqueId": "alice"}}


async def test_post_retries_a_malformed_page_without_retaining_its_items(client, monkeypatch):
    first = {"hasMore": True, "cursor": 12, "itemList": [_item("10", 8)]}
    broken = {"hasMore": False, "itemList": [_item("90", 9), {}]}
    last = {"hasMore": False, "itemList": [_item("9", 7)]}
    fetch = AsyncMock(side_effect=[first, broken, last])
    monkeypatch.setattr(client, "fetch_page", fetch)
    listing = Listing(datetime.fromtimestamp(10, UTC), 3)
    report = Mock()

    pages, works = await read_post_listing(client, listing, on_page=report)
    assert pages == 2
    assert [work["work_id"] for work in works] == ["10", "9"]
    assert [attempt.args[0] for attempt in fetch.await_args_list] == ["0", "12", "12"]
    assert report.call_args_list == [call(1, 1), call(2, 2)]


@pytest.mark.parametrize("cursor", [None, "0"])
async def test_post_requests_browser_fallback_after_retrying_broken_cursor(
    client, monkeypatch, cursor
):
    fetch = AsyncMock(return_value={"hasMore": True, "cursor": cursor, "itemList": [_item("9", 7)]})
    monkeypatch.setattr(client, "fetch_page", fetch)
    listing = Listing(datetime.fromtimestamp(10, UTC), 3)
    with pytest.raises(BrowserFallbackNeeded, match="游标"):
        await read_post_listing(client, listing)
    assert fetch.await_count == 2
    assert not listing.started
    assert not listing.items


@pytest.mark.parametrize(("limits", "attempts"), [({"max_pages": 1}, 1), ({"budget": 0.0}, 0)])
async def test_post_pagination_obeys_limits(client, monkeypatch, limits, attempts):
    fetch = AsyncMock(return_value={"hasMore": True, "cursor": "12", "itemList": []})
    monkeypatch.setattr(client, "fetch_page", fetch)
    listing = Listing(datetime.fromtimestamp(10, UTC), 3)
    with pytest.raises(ListingFailure) as error:
        await read_post_listing(client, listing, **limits)
    assert error.value.result == "read_failed"
    assert fetch.await_count == attempts

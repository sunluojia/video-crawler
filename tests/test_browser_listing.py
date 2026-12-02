import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest

from video_crawler.browser import Session
from video_crawler.errors import Retry
from video_crawler.tiktok import ITEM_LIST, Listing
from video_crawler.tiktok_client import (
    HttpStatusError,
    ListingFailure,
    capture_listing_template,
    read_listing_via_browser,
)
from video_crawler.tiktok_client import browser_listing as browser
from video_crawler.tiktok_client.signing import SigningParams, raw_query, sign_query

PROFILE = "https://www.tiktok.com/@alice"
LISTING = f"https://www.tiktok.com{ITEM_LIST}"
ROUTE = f"**{ITEM_LIST}**"


@pytest.fixture
def session(monkeypatch) -> Session:
    session = Session({"token": "visitor"}, "test-UA", "1")
    monkeypatch.setattr(browser, "session_of", AsyncMock(return_value=session))
    return session


@pytest.fixture
def page() -> Mock:
    return Mock(
        route=AsyncMock(),
        unroute=AsyncMock(),
        goto=AsyncMock(return_value=None),
        reload=AsyncMock(return_value=None),
        mouse=Mock(wheel=AsyncMock()),
        evaluate=AsyncMock(return_value="Public profile"),
    )


@pytest.mark.parametrize("after_scroll", [False, True])
async def test_template_capture_aborts_requests_and_keeps_the_first_raw_query(
    page, session, after_scroll
):
    params = SigningParams(ubcode=9)
    query = sign_query(
        "cursor=0&browser_version=5.0%20(Windows)&X-Dynosaur=a/b",
        session.user_agent,
        params=params,
    )
    first = SimpleNamespace(request=SimpleNamespace(url=f"{LISTING}?{query}"), abort=AsyncMock())
    second = SimpleNamespace(
        request=SimpleNamespace(url=f"{LISTING}?cursor=123"), abort=AsyncMock()
    )

    async def intercept(*_, **__):
        handler = page.route.await_args.args[1]
        await handler(first)
        await handler(second)

    if after_scroll:
        page.mouse.wheel.side_effect = intercept
    else:
        page.goto.side_effect = intercept

    template, captured_session = await capture_listing_template(page, "alice", timeout=0.1)
    assert template.raw_query == raw_query(first.request.url)
    assert template.signing_params == params
    assert (template.user_agent, template.cookies) == (session.user_agent, session.cookies)
    assert captured_session is session
    page.goto.assert_awaited_once_with(PROFILE, wait_until="domcontentloaded")
    assert page.route.await_args.args[0] == ROUTE
    page.unroute.assert_awaited_once_with(*page.route.await_args.args)
    assert page.mouse.wheel.await_count == int(after_scroll)
    first.abort.assert_awaited_once()
    second.abort.assert_awaited_once()


async def test_template_capture_unroutes_on_timeout_or_throttle(page):
    with pytest.raises(Retry, match="未能拦截到") as error:
        await capture_listing_template(page, "alice", line="line-a", timeout=0.02)
    assert error.value.line == "line-a"
    page.unroute.assert_awaited_once_with(*page.route.await_args.args)

    page.goto.return_value = SimpleNamespace(status=429, headers={"retry-after": "12"})
    with pytest.raises(HttpStatusError) as wait:
        await capture_listing_template(page, "alice")
    assert (wait.value.status, wait.value.retry_after) == (429, "12")
    assert page.unroute.await_count == 2
    assert page.unroute.await_args.args == page.route.await_args.args


def _emit(page: Mock, event: str, arg: object) -> None:
    handler = next(
        handler
        for name, handler in (entry.args for entry in page.on.call_args_list)
        if name == event
    )
    handler(arg)


def _response(cursor: str, content: bytes, status: int = 200) -> SimpleNamespace:
    return SimpleNamespace(
        url=f"{LISTING}?cursor={cursor}",
        status=status,
        headers={},
        body=AsyncMock(return_value=content),
    )


def _page_body(work_id: str, created: int, next_cursor: str | None = None) -> bytes:
    return json.dumps(
        {
            "hasMore": next_cursor is not None,
            "cursor": next_cursor,
            "itemList": [{"id": work_id, "createTime": created, "author": {"uniqueId": "alice"}}],
        }
    ).encode()


async def test_browser_recovers_the_first_empty_response_then_scrolls(page, session):
    first, second = _page_body("10", 8, "12"), _page_body("9", 7)
    page.goto.side_effect = lambda *_, **__: _emit(page, "response", _response("0", b""))
    page.reload.side_effect = lambda **_: _emit(page, "response", _response("0", first))
    page.mouse.wheel.side_effect = lambda *_: _emit(page, "response", _response("12", second))
    listing = Listing(datetime.fromtimestamp(10, UTC), 3)
    observed, accepted = Mock(), Mock()

    conclusion, works, refreshed = await read_listing_via_browser(
        page, "alice", listing, line="line-a", on_response=observed, on_page=accepted
    )
    assert conclusion is None and refreshed is session
    assert [work["work_id"] for work in works] == ["10", "9"]
    assert observed.call_args_list == [call(200, 0), call(200, len(first)), call(200, len(second))]
    assert accepted.call_args_list == [call(1, 1), call(2, 2)]
    page.reload.assert_awaited_once_with(wait_until="domcontentloaded")
    page.mouse.wheel.assert_awaited_once_with(0, 2400)
    assert page.remove_listener.call_args_list == page.on.call_args_list


@pytest.mark.parametrize("needs_login", [False, True])
async def test_browser_checks_login_prompt_after_the_second_empty_response(
    page, session, needs_login
):
    page.goto.side_effect = page.reload.side_effect = lambda *_, **__: _emit(
        page, "response", _response("0", b"")
    )
    listing = Listing(datetime.fromtimestamp(10, UTC), 3)
    if needs_login:
        page.evaluate.return_value = "This creator turned on audience controls"
        result = await read_listing_via_browser(page, "alice", listing, line="line-a")
        assert result == ("login_required", [], session)
    else:
        with pytest.raises(ListingFailure) as error:
            await read_listing_via_browser(page, "alice", listing, line="line-a")
        assert error.value.result == "empty_response"
    page.evaluate.assert_awaited_once_with("document.body.innerText")
    assert page.reload.await_count == 1
    assert page.remove_listener.call_args_list == page.on.call_args_list


async def test_browser_surfaces_listing_request_failure(page):
    request = SimpleNamespace(url=LISTING, failure="net::ERR_TUNNEL_CONNECTION_FAILED")
    page.goto.side_effect = lambda *_, **__: _emit(page, "requestfailed", request)
    listing = Listing(datetime.fromtimestamp(10, UTC), 3)
    with pytest.raises(ListingFailure, match=request.failure) as error:
        await read_listing_via_browser(page, "alice", listing, line="line-a")
    assert error.value.result == "read_failed"
    assert page.remove_listener.call_args_list == page.on.call_args_list


async def test_browser_reports_proxy_auth_without_reading_the_listing_body(page):
    response = _response("0", b"", status=407)
    page.goto.side_effect = lambda *_, **__: _emit(page, "response", response)
    listing = Listing(datetime.fromtimestamp(10, UTC), 3)
    observed = Mock()
    with pytest.raises(HttpStatusError) as error:
        await read_listing_via_browser(page, "alice", listing, line="line-a", on_response=observed)
    assert error.value.status == 407
    observed.assert_called_once_with(407, None)
    response.body.assert_not_awaited()
    page.evaluate.assert_not_awaited()
    assert page.remove_listener.call_args_list == page.on.call_args_list

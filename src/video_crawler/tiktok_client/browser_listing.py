"""Capture a signing template or read the post listing through the browser."""

import asyncio
import json
from collections.abc import Callable
from contextlib import suppress

from patchright.async_api import Error as BrowserError
from patchright.async_api import Page, Request, Response, Route

from video_crawler import tiktok
from video_crawler.browser import Session, session_of
from video_crawler.errors import Retry
from video_crawler.tiktok_client.post_listing import (
    LIST_BUDGET_SECONDS,
    MAX_PAGES,
    ListingTemplate,
)
from video_crawler.tiktok_client.signing import extract_signing_params, raw_query
from video_crawler.tiktok_client.transport import (
    HttpStatusError,
    ListingFailure,
    http_status_error,
    proxy_connection_error,
)

# The query can contain literal slashes in the signature.
_LISTING_ROUTE = f"**{tiktok.ITEM_LIST}**"
_SCROLL = 2400


def _check_navigation(response: Response | None) -> None:
    if response is not None and (
        error := http_status_error(response.status, response.headers.get("retry-after"), "达人主页")
    ):
        raise error


async def capture_listing_template(
    page: Page, handle: str, *, line: str | None = None, timeout: float = 15.0
) -> tuple[ListingTemplate, Session]:
    captured: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    async def interceptor(route: Route) -> None:
        if not captured.done():
            captured.set_result(route.request.url)
        await route.abort()

    await page.route(_LISTING_ROUTE, interceptor)
    try:
        response = await page.goto(
            f"https://www.tiktok.com/@{handle}", wait_until="domcontentloaded"
        )
        _check_navigation(response)
        try:
            async with asyncio.timeout(timeout):
                done, _ = await asyncio.wait({captured}, timeout=min(5.0, timeout / 2))
                if not done:
                    await page.mouse.wheel(0, _SCROLL)
                url = await captured
        except TimeoutError:
            raise Retry("未能拦截到作品列表参数模板", line) from None
    finally:
        with suppress(BrowserError):
            await page.unroute(_LISTING_ROUTE, interceptor)

    query = raw_query(url)
    params = extract_signing_params(query)
    session = await session_of(page)
    return ListingTemplate(query, session.user_agent, session.cookies, params), session


async def _response_body(
    response: Response,
    line: str,
    wait_page: float,
    on_response: Callable[[int, int | None], None] | None,
) -> bytes:
    content = None
    try:
        if error := http_status_error(
            response.status, response.headers.get("retry-after"), "作品列表"
        ):
            raise error
        if response.status != 200:
            raise ListingFailure(f"作品列表 HTTP {response.status}", line)
        try:
            async with asyncio.timeout(wait_page):
                content = await response.body()
        except BrowserError as error:
            raise ListingFailure("作品列表正文读取失败", line) from error
        except TimeoutError:
            raise ListingFailure("作品列表正文读取超时", line) from None
        return content
    finally:
        if on_response is not None:
            on_response(response.status, None if content is None else len(content))


async def _read_browser_pages(
    page: Page,
    replies: asyncio.Queue[Response | ListingFailure],
    listing: tiktok.Listing,
    *,
    line: str,
    max_pages: int,
    wait_page: float,
    on_response: Callable[[int, int | None], None] | None,
    on_page: Callable[[int, int], None] | None,
) -> list[dict]:
    if listing.settled:
        return listing.works()
    empty_seen = idle = False
    read = accepted = 0
    while read < max_pages:
        try:
            reply = await asyncio.wait_for(replies.get(), wait_page)
        except TimeoutError:
            if idle:
                raise ListingFailure("作品列表等待响应超时", line) from None
            idle = True
            await page.mouse.wheel(0, _SCROLL)
            continue
        idle = False
        if isinstance(reply, ListingFailure):
            raise reply

        content = await _response_body(reply, line, wait_page, on_response)
        if not content:
            if empty_seen:
                raise ListingFailure("作品列表两次返回空正文（HTTP 200）", line, "empty_response")
            empty_seen = True
            if listing.started:
                await page.mouse.wheel(0, _SCROLL)
            else:
                _check_navigation(await page.reload(wait_until="domcontentloaded"))
            continue

        read += 1
        try:
            added = listing.add(tiktok.request_cursor(reply.url), json.loads(content))
            works = listing.works() if listing.settled else None
            candidates = listing.candidate_count if added and on_page is not None else 0
        except (ValueError, KeyError, TypeError, OverflowError, OSError) as error:
            raise ListingFailure(f"作品列表格式不对：{error!r}", line) from error
        if added:
            accepted += 1
            if on_page is not None:
                on_page(accepted, candidates)
        if works is not None:
            return works
        if read < max_pages:
            await page.mouse.wheel(0, _SCROLL)

    raise ListingFailure(f"读了 {max_pages} 页还不能确定前 {listing.limit} 条", line)


async def read_listing_via_browser(
    page: Page,
    handle: str,
    listing: tiktok.Listing,
    *,
    line: str,
    max_pages: int = MAX_PAGES,
    budget: float = LIST_BUDGET_SECONDS,
    wait_page: float = 5.0,
    on_response: Callable[[int, int | None], None] | None = None,
    on_page: Callable[[int, int], None] | None = None,
) -> tuple[str | None, list[dict], Session]:
    replies: asyncio.Queue[Response | ListingFailure] = asyncio.Queue()
    rate_limit: HttpStatusError | None = None

    def enqueue_response(response: Response) -> None:
        nonlocal rate_limit
        if tiktok.ITEM_LIST in response.url:
            if response.status == 429 and rate_limit is None:
                rate_limit = HttpStatusError(
                    429, response.headers.get("retry-after"), "作品列表限流（429）"
                )
            replies.put_nowait(response)

    def enqueue_failure(request: Request) -> None:
        failure = request.failure or ""
        if tiktok.ITEM_LIST in request.url and proxy_connection_error(failure):
            replies.put_nowait(ListingFailure(f"作品列表请求失败：{failure}", line))

    page.on("response", enqueue_response)
    page.on("requestfailed", enqueue_failure)
    conclusion = None
    try:
        try:
            async with asyncio.timeout(budget):
                response = await page.goto(
                    f"https://www.tiktok.com/@{handle}", wait_until="domcontentloaded"
                )
                _check_navigation(response)
                works = await _read_browser_pages(
                    page,
                    replies,
                    listing,
                    line=line,
                    max_pages=max_pages,
                    wait_page=wait_page,
                    on_response=on_response,
                    on_page=on_page,
                )
        except (ListingFailure, TimeoutError) as error:
            if rate_limit is not None:
                raise rate_limit from error
            login_required = False
            with suppress(BrowserError):
                login_required = tiktok.needs_login(await page.evaluate("document.body.innerText"))
            if not login_required:
                if isinstance(error, TimeoutError):
                    raise ListingFailure(
                        f"{budget:g} 秒内没能确定前 {listing.limit} 条", line
                    ) from None
                raise
            conclusion, works = "login_required", []
        if rate_limit is not None:
            raise rate_limit
        session = await session_of(page)
    except (ListingFailure, HttpStatusError, BrowserError) as error:
        if rate_limit is not None and rate_limit is not error:
            raise rate_limit from error
        raise
    finally:
        page.remove_listener("response", enqueue_response)
        page.remove_listener("requestfailed", enqueue_failure)

    if rate_limit is not None:
        raise rate_limit
    return conclusion, works, session

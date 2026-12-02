"""获取达人资料和最新作品（crawl_creator），见爬取方案第 4 节。

用身份的浏览器打开达人主页：资料从页面数据里读，作品列表抓页面自己发出的请求，
要下一页就滚动，让页面自己去加载。
"""

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from math import ceil
from time import perf_counter
from typing import Literal

from patchright.async_api import Error as BrowserError
from patchright.async_api import Page, Request, Response

from video_crawler import tiktok
from video_crawler.browser import BrowserLaunchError, Browsers, page_data, session_of
from video_crawler.errors import Retry, Wait
from video_crawler.identities import IdentityPool
from video_crawler.routes import proxy_reachable
from video_crawler.scheduler import CRAWL, MAX_RETRY_AFTER, ClaimedTask, ListingResult, Scheduler
from video_crawler.settings import MAX_VIDEO_HEIGHT

log = logging.getLogger(__name__)

LIST_SECONDS = 30
MAX_PAGES = 10
WAIT_PAGE = 5
SCROLL = 2400


@dataclass
class CrawlProgress:
    task_id: str
    handle: str
    max_works: int
    stage: Literal["waiting_line", "profile", "listing"] = "waiting_line"
    pages_read: int = 0
    works_found: int = 0


class ListingFailure(Retry):
    def __init__(
        self,
        reason: str,
        line: str,
        result: Literal["empty_response", "read_failed"] = "read_failed",
        *,
        fast_retry: bool = False,
    ) -> None:
        super().__init__(reason, line)
        self.result = result
        self.fast_retry = fast_retry or result == "empty_response"


class _CrawlWait(Wait):
    def __init__(self, seconds: int, reason: str, outcome: Literal["throttled", "auth_failed"]):
        super().__init__(seconds, reason, CRAWL)
        self.outcome = outcome


@dataclass(frozen=True)
class ListingResponse:
    cursor: str
    content: bytes
    received_at: float


@dataclass
class ListingMetrics:
    started_at: float
    first_valid_list_wait_ms: int | None = None
    empty_200_count: int = 0
    retry_count: int = 0


type ListingPage = ListingResponse | ListingFailure | _CrawlWait


class Crawler:
    def __init__(
        self,
        pool: IdentityPool,
        scheduler: Scheduler,
        browsers: Browsers,
        *,
        media_cache: tiktok.MediaCache | None = None,
        max_video_height: int = MAX_VIDEO_HEIGHT,
    ) -> None:
        self._pool, self._scheduler, self._browsers = pool, scheduler, browsers
        self._media = media_cache or tiktok.MediaCache()
        self._max_video_height = max_video_height
        self._active: dict[str, CrawlProgress] = {}

    def progress(self) -> list[CrawlProgress]:
        return list(self._active.values())

    def _share_media(
        self, items: list[tuple[str, list[str]]], credentials: tuple[str, str]
    ) -> None:
        for work_id, urls in items:
            self._media.share(work_id, urls, credentials)

    async def __call__(self, task: ClaimedTask) -> dict:
        """一次尝试，返回 crawled 事件的内容。"""
        progress = CrawlProgress(
            task.task_id, task.body["creator"]["handle"], task.body["max_works"]
        )
        self._active[task.attempt_id] = progress
        try:
            return await self._collect(task, progress)
        finally:
            self._active.pop(task.attempt_id, None)

    async def _collect(self, task: ClaimedTask, progress: CrawlProgress) -> dict:
        if not self._pool.available_for_crawl():
            self._pool.take(for_listing=True)
        lease = await self._scheduler.lease(
            CRAWL, task.task_id, task.avoid, attempt_id=task.attempt_id, purpose="crawl_creator"
        )
        hot_paths = self._browsers.hot_profiles_for(lease.route, line=lease.line)
        preferred = (
            {
                item.id
                for item in self._pool.available_for_crawl()
                if self._pool.profile(item).resolve() in hot_paths
            }
            if hot_paths
            else ()
        )
        try:
            identity = self._pool.take(for_listing=True, preferred_ids=preferred)
        except BaseException:
            await self._scheduler.release(lease, "normal")
            raise
        progress.stage = "profile"
        outcome, detail, session = "suspect", None, None
        page_acquired = False
        listing_result: ListingResult | None = None
        retry_after = None
        captured_media: list[tuple[str, list[str]]] = []

        def remember_media(work_id: str, urls: list[str]) -> None:
            self._media.remember(identity.id, work_id, urls)
            captured_media.append((work_id, urls))

        try:
            async with self._browsers.open_crawl(
                self._pool.profile(identity), lease.route, line=lease.line
            ) as page:
                page_acquired = True
                result = await _read(
                    page,
                    task.body,
                    lease.line,
                    self._pool.note,
                    progress,
                    identity_id=identity.id,
                    task_retry_count=task.attempts,
                    on_media=remember_media,
                    max_video_height=self._max_video_height,
                )
                session = await session_of(page)
            if session and session.token and captured_media:
                await asyncio.to_thread(
                    self._share_media, captured_media, (session.user_agent, session.token)
                )
            outcome = "normal"
            if result["conclusion"] == "ok":
                listing_result = "complete"
                if not result["works"]:
                    detail = "作品列表完整，无符合条件的作品"
            return result
        except asyncio.CancelledError:
            outcome = "normal"
            raise
        except _CrawlWait as wait:
            outcome, detail = wait.outcome, wait.reason
            if outcome == "throttled":
                retry_after = int(wait.seconds)
            raise
        except (Retry, BrowserError) as error:
            if lease.auth_failed:
                outcome, detail = "auth_failed", "代理认证失败（407）"
                raise _CrawlWait(60, detail, "auth_failed") from error
            detail = error.reason if isinstance(error, Retry) else f"浏览器出错：{error}"
            traffic = lease.route.get("_traffic")
            if _proxy_connection_error(detail):
                try:
                    reachable = await proxy_reachable(lease.route)
                except asyncio.CancelledError:
                    if traffic is not None and (traffic.tx_bytes or traffic.rx_bytes):
                        outcome = "normal"
                    raise
                if not reachable:
                    outcome, detail = "proxy_down", "连接代理失败，复查代理端口无响应"
                    raise Wait(60, detail, CRAWL) from error
            elif (
                not page_acquired
                and isinstance(error, BrowserLaunchError)
                and not error.proxy_probed
                and (traffic is None or not (traffic.tx_bytes or traffic.rx_bytes))
            ):
                outcome = "unused"
                raise Retry(detail) from error
            if isinstance(error, ListingFailure):
                listing_result = error.result
                error.fast_dynamic_retry = lease.dynamic and error.fast_retry
            if isinstance(error, Retry):
                raise
            raise Retry(detail, lease.line, fast_dynamic_retry=lease.dynamic) from error
        finally:
            if outcome == "suspect" and progress.stage == "listing" and listing_result is None:
                listing_result = "read_failed"
                detail = detail or "作品列表读取中止"
            try:
                await self._scheduler.release(
                    lease, outcome, detail, retry_after, listing_result=listing_result
                )
            finally:
                if session:
                    self._pool.refreshed(identity, session)
                if listing_result == "empty_response":
                    identity_result = "empty_response"
                elif listing_result == "complete":
                    identity_result = "listing_ok"
                else:
                    identity_result = "ok" if session and outcome == "normal" else "neutral"
                self._pool.give_back(identity, identity_result)


async def _read(
    page: Page,
    body: dict,
    line: str,
    note: Callable[[str, bool], None],
    progress: CrawlProgress,
    *,
    identity_id: str,
    task_retry_count: int,
    on_media: Callable[[str, list[str]], None] | None = None,
    max_video_height: int = MAX_VIDEO_HEIGHT,
) -> dict:
    pages: asyncio.Queue[ListingPage] = asyncio.Queue()
    pending: set[asyncio.Task] = set()
    observing = True
    metrics = ListingMetrics(perf_counter())

    async def on_response(response: Response) -> None:
        if not observing or tiktok.ITEM_LIST not in response.url:
            return
        job = asyncio.current_task()
        assert job is not None
        pending.add(job)
        try:
            reply = await _listing_page(response, line)
            content_bytes = None
            if isinstance(reply, ListingResponse):
                content_bytes = len(reply.content)
                if not content_bytes:
                    metrics.empty_200_count += 1
                note("list", content_bytes > 0)
            log.info(
                "listing_response %s",
                json.dumps(
                    {
                        "identity_id": identity_id,
                        "task_id": progress.task_id,
                        "line": line,
                        "proxy_line": line,
                        "status": response.status,
                        "content_bytes": content_bytes,
                    }
                ),
            )
            pages.put_nowait(reply)
        finally:
            pending.discard(job)

    def on_request_failed(request: Request) -> None:
        failure = request.failure or ""
        if tiktok.ITEM_LIST in request.url and _proxy_connection_error(failure):
            pages.put_nowait(ListingFailure(f"作品列表请求失败：{failure}", line))

    page.on("response", on_response)  # 先开始监听，再打开主页
    page.on("requestfailed", on_request_failed)
    try:
        conclusion, profile = await _read_profile(page, progress.handle, line)
        if conclusion:
            return {"conclusion": conclusion, "profile": profile}

        listing = tiktok.Listing(
            datetime.fromisoformat(body["cutoff"]),
            progress.max_works,
            on_media=on_media,
            max_video_height=max_video_height,
        )
        try:
            works = await _read_listing(page, pages, listing, line, progress, metrics)
        except ListingFailure as failure:
            if await _needs_login(page):
                return {"conclusion": "login_required", "profile": profile}
            failure.profile = profile
            raise
        return {"conclusion": "ok", "profile": profile, "works": works}
    finally:
        observing = False
        page.remove_listener("response", on_response)
        page.remove_listener("requestfailed", on_request_failed)
        if pending:
            for job in pending:
                job.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        log.info(
            "listing_attempt %s",
            json.dumps(
                {
                    "identity_id": identity_id,
                    "task_id": progress.task_id,
                    "proxy_line": line,
                    "stage": progress.stage,
                    "first_valid_list_wait_ms": metrics.first_valid_list_wait_ms,
                    "empty_200_count": metrics.empty_200_count,
                    "retry_count": metrics.retry_count,
                    "task_retry_count": task_retry_count,
                }
            ),
        )


async def _listing_page(response: Response, line: str) -> ListingPage:
    if wait := _http_wait(response, "作品列表"):
        return wait
    if response.status != 200:
        return ListingFailure(f"作品列表 HTTP {response.status}", line)
    try:
        async with asyncio.timeout(WAIT_PAGE):
            content = await response.body()
    except BrowserError as error:
        detail = str(error).lower()
        closed = any(
            message in detail
            for message in (
                "context closed",
                "context has been closed",
                "context was destroyed",
                "context or browser has been closed",
            )
        )
        return ListingFailure("作品列表正文读取失败", line, fast_retry=closed)
    except TimeoutError:
        return ListingFailure("作品列表正文读取超时", line, fast_retry=True)
    return ListingResponse(tiktok.request_cursor(response.url), content, perf_counter())


async def _needs_login(page: Page) -> bool:
    """读不到作品列表时看一眼页面：达人开了受众控制的，访客怎么重试都看不到。"""
    try:
        return tiktok.needs_login(await page.evaluate("document.body.innerText"))
    except BrowserError:
        return False


async def _read_profile(page: Page, handle: str, line: str) -> tuple[str | None, dict | None]:
    response = await page.goto(f"https://www.tiktok.com/@{handle}", wait_until="domcontentloaded")
    if response is not None and (wait := _http_wait(response, "达人主页")):
        raise wait
    data = await page_data(page)
    if data is None:
        raise Retry("主页没有页面数据，可能停在了挑战页", line)
    try:
        return tiktok.profile_of(data, handle)
    except ValueError as error:
        raise Retry(str(error), line) from error


async def _read_listing(
    page: Page,
    pages: asyncio.Queue[ListingPage],
    listing: tiktok.Listing,
    line: str,
    progress: CrawlProgress,
    metrics: ListingMetrics,
) -> list[dict]:
    progress.stage = "listing"
    empty_seen = idle = False
    read = 0
    try:
        async with asyncio.timeout(LIST_SECONDS):
            while not listing.settled:
                try:
                    reply = await asyncio.wait_for(pages.get(), WAIT_PAGE)
                except TimeoutError:
                    if idle:
                        raise ListingFailure(
                            "作品列表等待响应超时", line, fast_retry=True
                        ) from None
                    idle = True
                    metrics.retry_count += 1
                    await page.mouse.wheel(0, SCROLL)
                    continue
                idle = False
                if isinstance(reply, (ListingFailure, _CrawlWait)):
                    raise reply
                if not reply.content:
                    if empty_seen:
                        raise ListingFailure(
                            "作品列表两次返回空正文（HTTP 200）", line, "empty_response"
                        )
                    empty_seen = True
                    metrics.retry_count += 1
                    if listing.started:
                        await page.mouse.wheel(0, SCROLL)
                    else:
                        response = await page.reload(wait_until="domcontentloaded")
                        if response is not None and (wait := _http_wait(response, "达人主页")):
                            raise wait
                    continue
                if listing.add(reply.cursor, json.loads(reply.content)):
                    if metrics.first_valid_list_wait_ms is None:
                        metrics.first_valid_list_wait_ms = round(
                            (reply.received_at - metrics.started_at) * 1000
                        )
                    progress.pages_read += 1
                    progress.works_found = listing.candidate_count
                read += 1
                if not listing.settled:
                    if read >= MAX_PAGES:
                        raise ListingFailure(
                            f"读了 {MAX_PAGES} 页还不能确定前 {listing.limit} 条", line
                        )
                    await page.mouse.wheel(0, SCROLL)
        return listing.works()
    except TimeoutError:
        raise ListingFailure(
            f"{LIST_SECONDS} 秒内没能确定前 {listing.limit} 条", line, fast_retry=True
        ) from None
    except (ValueError, KeyError, TypeError, OverflowError, OSError) as error:
        raise ListingFailure(f"作品列表格式不对：{error!r}", line) from error


def _http_wait(response: Response, step: str) -> _CrawlWait | None:
    if response.status == 429:
        return _CrawlWait(
            retry_after_seconds(response.headers.get("retry-after")),
            f"{step}限流（429）",
            "throttled",
        )
    if response.status == 407:
        return _CrawlWait(60, f"{step}代理认证失败（407）", "auth_failed")
    return None


def retry_after_seconds(value: str | None) -> int:
    """Retry-After 的秒数：可以是秒数或 HTTP 日期；没有或看不懂时按 60 秒。"""
    if value is None:
        return 60
    try:
        seconds = int(value)
    except ValueError:
        try:
            date = parsedate_to_datetime(value)
        except (ValueError, TypeError, OverflowError):
            return 60
        seconds = ceil(
            (
                (date if date.tzinfo else date.replace(tzinfo=UTC)) - datetime.now(UTC)
            ).total_seconds()
        )
    return min(max(seconds, 1), MAX_RETRY_AFTER)


def _proxy_connection_error(message: str) -> bool:
    return any(
        code in message
        for code in (
            "net::ERR_PROXY_CONNECTION_FAILED",
            "net::ERR_TUNNEL_CONNECTION_FAILED",
            "net::ERR_SOCKS_CONNECTION_FAILED",
        )
    )

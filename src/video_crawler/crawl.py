"""获取达人资料和最新作品，按需从 HTTP 列表降级到浏览器。"""

import asyncio
import json
import logging
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from curl_cffi import CurlECode, CurlError
from patchright.async_api import Error as BrowserError
from patchright.async_api import Page, Response

from video_crawler import tiktok, tiktok_client
from video_crawler.browser import BrowserLaunchError, Browsers, Session
from video_crawler.errors import Retry, Wait
from video_crawler.identities import Identity, IdentityPool
from video_crawler.routes import RelayTraffic, proxy_reachable, proxy_url
from video_crawler.scheduler import (
    CRAWL,
    ClaimedTask,
    Lease,
    ListingResult,
    Scheduler,
    retry_after_seconds,
)
from video_crawler.settings import MAX_VIDEO_HEIGHT
from video_crawler.tiktok_client.creator_listing import CREATOR_BATCH_LIMIT
from video_crawler.tiktok_client.profile import response_block
from video_crawler.tiktok_client.transport import (
    HttpStatusError,
    ListingFailure,
    proxy_connection_error,
)

log = logging.getLogger(__name__)
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"
)


_LEASE_RELEASE_TIMEOUT = 3
_TRANSIENT_CURL = {
    CurlECode.COULDNT_CONNECT,
    CurlECode.OPERATION_TIMEDOUT,
    CurlECode.GOT_NOTHING,
    CurlECode.RECV_ERROR,
    CurlECode.SEND_ERROR,
}


class CrawlWait(Wait):
    """Delay crawl work and record the outcome for the identity."""

    def __init__(
        self, seconds: int, reason: str, outcome: Literal["throttled", "auth_failed"]
    ) -> None:
        super().__init__(seconds, reason, CRAWL)
        self.outcome = outcome


def _classify_failure(
    lease: Lease, error: HttpStatusError | Retry | BrowserError, *, proxy_error: bool
) -> tuple[str, Retry | Wait]:
    reason = str(error)
    cause = error.__cause__
    if isinstance(error, HttpStatusError) and error.status != 407:
        outcome = "rate_limited" if lease.static_proxy else "throttled"
        return outcome, CrawlWait(retry_after_seconds(error.retry_after), reason, "throttled")
    if (
        isinstance(error, HttpStatusError)
        or lease.auth_failed
        or re.search(r"(?:http |response |\()407\b", reason.casefold())
    ):
        return "auth_failed", CrawlWait(60, "代理认证失败（407）", "auth_failed")
    if re.search(r"\bHTTP (403|429)\b", reason):
        outcome = "rate_limited" if lease.static_proxy else "throttled"
        return outcome, CrawlWait(60, reason, "throttled")
    if isinstance(error, BrowserLaunchError) and not error.proxy_probed and not proxy_error:
        return "unused", Retry(f"浏览器出错：{reason}")
    failure = (
        error
        if isinstance(error, Retry)
        else Retry(f"浏览器出错：{reason}", lease.line, fast_dynamic_retry=lease.dynamic)
    )
    if lease.static_proxy and (
        proxy_error
        or isinstance(cause, (ConnectionError, TimeoutError))
        or (isinstance(cause, CurlError) and cause.code in _TRANSIENT_CURL)
        or re.search(
            r"\bHTTP 5\d\d\b|timeout|timed[_ ]out|connection[_ ]reset|超时|秒内没能确定",
            reason,
            re.I,
        )
    ):
        return "transient", failure
    return "suspect", failure


@dataclass
class CrawlProgress:
    task_id: str
    handle: str
    max_works: int
    stage: Literal["waiting_line", "profile", "listing"] = "waiting_line"
    pages_read: int = 0
    works_found: int = 0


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
        self._media = media_cache if media_cache is not None else tiktok.MediaCache()
        self._max_video_height = max_video_height
        self._active: dict[str, CrawlProgress] = {}
        self._templates: dict[
            tuple[str, str], tuple[str | None, tiktok_client.ListingTemplate]
        ] = {}
        self._http = tiktok_client.HttpSessionPool()

    async def close(self) -> None:
        self._templates.clear()
        await self._http.close()

    def progress(self) -> list[CrawlProgress]:
        return list(self._active.values())

    def _share_media(
        self, items: list[tuple[str, list[str]]], credentials: tuple[str, str]
    ) -> None:
        for work_id, urls in items:
            self._media.share(work_id, urls, credentials)

    async def __call__(self, task: ClaimedTask) -> dict:
        """一次尝试，返回 crawled 事件的内容。"""
        handle, limit = task.body["creator"]["handle"], task.body["max_works"]
        progress = CrawlProgress(task.task_id, handle, limit)
        self._active[task.attempt_id] = progress
        try:
            return await self._collect(task, progress)
        finally:
            self._active.pop(task.attempt_id, None)

    @asynccontextmanager
    async def _listing_page(self, identity: Identity, lease: Lease) -> AsyncIterator[Page]:
        async with self._browsers.open_crawl(
            self._pool.profile(identity), lease.route, line=lease.line
        ) as page:
            navigation: Response | None = None
            listing: Response | None = None

            def track_response(response: Response) -> None:
                nonlocal navigation, listing
                if tiktok.ITEM_LIST in response.url:
                    listing = response
                elif response.request.is_navigation_request() and response.frame == page.main_frame:
                    navigation = response

            async def check_responses(*, inspect_body: bool = False) -> None:
                responses = [(navigation, "达人主页")]
                if inspect_body:
                    responses.append((listing, "作品列表"))
                for response, step in responses:
                    if response is None:
                        continue
                    status, headers = response.status, response.headers
                    body = b""
                    if (
                        inspect_body
                        and status == 200
                        and headers.get("content-type", "").startswith("text/html")
                    ):
                        with suppress(BrowserError, TimeoutError):
                            async with asyncio.timeout(1):
                                body = await response.body()
                    if error := response_block(status, headers, step, body):
                        raise error
                    if status == 403 or 500 <= status < 600:
                        raise Retry(f"{step} HTTP {status}", lease.line)

            page.on("response", track_response)
            try:
                if (
                    lease.static_proxy
                    and not identity.warmed
                    and not await self._pool.warm_static(identity, page)
                ):
                    raise Retry("静态身份预热未取得 ttwid", lease.line)
                yield page
            except (Retry, BrowserError):
                await check_responses(inspect_body=True)
                raise
            else:
                await check_responses()
            finally:
                page.remove_listener("response", track_response)

    async def _collect(self, task: ClaimedTask, progress: CrawlProgress) -> dict:
        lease = await self._scheduler.lease(
            CRAWL, task.task_id, task.avoid, attempt_id=task.attempt_id, purpose="crawl_creator"
        )
        outcome, detail, retry_after = "unused", None, None
        identity: Identity | None = None
        listing_result: ListingResult | None = None
        crawled_profile: dict[str, str | None] | None = None
        refreshed_session: Session | None = None
        captured_media: list[tuple[str, list[str]]] = []
        handle, limit, line = progress.handle, progress.max_works, lease.line
        proxy: str | None = None
        traffic: RelayTraffic | None = lease.route.get("_traffic")
        tier = "lease"

        def count_bytes(tx: int, rx: int) -> None:
            if traffic is not None:
                traffic.start()
                traffic.forwarded(tx, outgoing=True)
                traffic.forwarded(rx, outgoing=False)

        def remember_media(work_id: str, urls: list[str]) -> None:
            captured_media.append((work_id, urls))

        def update_progress(pages: int, works: int) -> None:
            progress.pages_read, progress.works_found = pages, works

        async def read_crawl(identity: Identity) -> dict:
            nonlocal crawled_profile, refreshed_session, proxy, tier

            def note_response(status: int, content_bytes: int | None) -> None:
                if status == 200 and content_bytes is not None:
                    self._pool.note("list", content_bytes > 0)
                response = {
                    "identity_id": identity.id,
                    "task_id": progress.task_id,
                    "line": line,
                    "proxy_line": line,
                    "status": status,
                    "content_bytes": content_bytes,
                }
                log.info("listing_response %s", json.dumps(response))

            proxy = await proxy_url(lease.route)
            http_session = await self._http.get(proxy, line=line)
            on_bytes = count_bytes if traffic is not None else None
            session = identity.session
            user_agent = session.user_agent if session else DEFAULT_USER_AGENT
            cookies = session.cookies if session else {}
            progress.stage, tier = "profile", "ssr"
            profile = tiktok_client.ProfileClient(
                user_agent, cookies=cookies, proxy=proxy, session=http_session
            )
            creator = await profile.fetch(handle, line=line, on_bytes=on_bytes)
            if creator.is_gone:
                return {"conclusion": "not_found", "profile": None}
            if creator.unique_id is not None and creator.unique_id.casefold() != handle.casefold():
                raise Retry(f"主页账号是 {creator.unique_id}，不是 {handle}", line)
            crawled_profile = creator.to_crawled_profile()
            if creator.is_private:
                return {"conclusion": "private", "profile": crawled_profile}
            if crawled_profile is None:
                raise Retry(f"主页没有账号资料（{creator.status_code}）", line)

            progress.stage = "listing"
            cutoff = datetime.fromisoformat(task.body["cutoff"])

            if limit <= CREATOR_BATCH_LIMIT and creator.sec_uid:
                tier = "unsigned"
                primary = tiktok_client.CreatorListingClient(
                    user_agent,
                    cookies=cookies,
                    proxy=proxy,
                    session=http_session,
                )
                items, has_more = await primary.fetch_page(
                    handle,
                    creator.sec_uid,
                    line=line,
                    on_response=note_response,
                    on_bytes=on_bytes,
                )
                try:
                    selection = tiktok_client.select_creator_works(
                        items,
                        cutoff=cutoff,
                        limit=limit,
                        has_more=has_more,
                        on_media=remember_media,
                        max_video_height=self._max_video_height,
                    )
                except (ValueError, KeyError, TypeError) as error:
                    raise ListingFailure(f"作品列表格式不对：{error!r}", line) from error
                if selection.settled:
                    works = selection.works
                    update_progress(1, len(works))
                    return {"conclusion": "ok", "profile": crawled_profile, "works": works}

            def start_listing() -> tiktok.Listing:
                captured_media.clear()
                update_progress(0, 0)
                return tiktok.Listing(
                    cutoff, limit, on_media=remember_media, max_video_height=self._max_video_height
                )

            listing = start_listing()
            key = (identity.id, line)
            tier = "signed"
            try:
                cached_token, template = self._templates.get(key, (None, None))
                token = session.token if session else None
                # Without a secUid to substitute, capture the current creator's template.
                if template is None or cached_token != token or creator.sec_uid is None:
                    tier = "template"
                    async with self._listing_page(identity, lease) as page:
                        template, refreshed_session = await tiktok_client.capture_listing_template(
                            page, handle, line=line
                        )
                    self._templates[key] = (refreshed_session.token, template)
                tier = "signed"
                client = tiktok_client.PostListingClient(
                    template,
                    referer=f"https://www.tiktok.com/@{handle}",
                    proxy=proxy,
                    session=http_session,
                )
                _, works = await tiktok_client.read_post_listing(
                    client,
                    listing,
                    sec_uid=creator.sec_uid,
                    line=line,
                    on_page=update_progress,
                    on_response=note_response,
                    on_bytes=on_bytes,
                )
            except tiktok_client.BrowserFallbackNeeded:
                tier = "browser"
                self._templates.pop(key, None)
                listing = start_listing()
                async with self._listing_page(identity, lease) as page:
                    fallback = await tiktok_client.read_listing_via_browser(
                        page,
                        handle,
                        listing,
                        line=line,
                        on_page=update_progress,
                        on_response=note_response,
                    )
                    conclusion, works, refreshed_session = fallback
                if conclusion == "login_required":
                    return {"conclusion": conclusion, "profile": crawled_profile}
            return {"conclusion": "ok", "profile": crawled_profile, "works": works}

        try:
            identity = (
                self._pool.take_static(line)
                if lease.static_proxy
                else self._pool.take(for_listing=True)
            )
            result = await read_crawl(identity)
            for work_id, urls in captured_media:
                self._media.remember(identity.id, work_id, urls)
            active_session = refreshed_session or identity.session
            token = active_session.token if active_session else None
            if active_session and token and captured_media:
                await asyncio.to_thread(
                    self._share_media, captured_media, (active_session.user_agent, token)
                )

            if result["conclusion"] == "login_required":
                outcome, detail = "suspect", "作品列表需要登录"
                return result
            outcome = "normal"
            if result["conclusion"] == "ok":
                listing_result = "complete"
                detail = None if result["works"] else "作品列表完整，无符合条件的作品"
            return result
        except (HttpStatusError, Retry, BrowserError) as error:
            cause = error.__cause__
            proxy_error = proxy_connection_error(str(error)) or (
                isinstance(cause, CurlError)
                and cause.code
                in {CurlECode.COULDNT_CONNECT, CurlECode.COULDNT_RESOLVE_PROXY, CurlECode.PROXY}
            )
            outcome, failure = _classify_failure(lease, error, proxy_error=proxy_error)
            if (
                outcome in {"suspect", "transient"}
                and proxy_error
                and not await proxy_reachable(lease.route)
            ):
                outcome = "proxy_down"
                failure = Wait(60, "连接代理失败，复查代理端口无响应", CRAWL)
            detail = failure.reason
            if isinstance(failure, CrawlWait) and failure.outcome == "throttled":
                retry_after = int(failure.seconds)
            if (
                outcome in {"auth_failed", "proxy_down", "transient"}
                or proxy_connection_error(detail)
                or isinstance(cause, OSError)
            ):
                await self._http.discard(proxy, line=line)
            if isinstance(failure, Retry) and progress.stage == "listing":
                failure.profile = crawled_profile
            if isinstance(failure, ListingFailure):
                if outcome == "suspect":
                    listing_result = failure.result
                failure.fast_dynamic_retry = lease.dynamic and failure.fast_retry
            if failure is error:
                raise
            raise failure from error
        finally:
            if outcome == "suspect" and progress.stage == "listing" and listing_result is None:
                listing_result = "read_failed"
                detail = detail or "作品列表读取中止"
            if lease.static_proxy:
                log.info(
                    "static_crawl line=%s tier=%s outcome=%s bytes=%s",
                    line,
                    tier,
                    outcome,
                    traffic.tx_bytes + traffic.rx_bytes if traffic else 0,
                )
            try:
                release = asyncio.create_task(
                    asyncio.wait_for(
                        self._scheduler.release(
                            lease, outcome, detail, retry_after, listing_result=listing_result
                        ),
                        timeout=_LEASE_RELEASE_TIMEOUT,
                    )
                )
                try:
                    await asyncio.shield(release)
                except asyncio.CancelledError:
                    await asyncio.gather(asyncio.shield(release), return_exceptions=True)
                    raise
                except TimeoutError:
                    log.warning("归还线路超时：%s", lease.id)
            finally:
                if identity is not None and lease.static_proxy:
                    if outcome in {"suspect", "rate_limited"}:
                        self._templates.pop((identity.id, line), None)
                    self._pool.give_back_static(identity, outcome, refreshed_session, retry_after)
                elif identity is not None:
                    if refreshed_session and outcome != "unused":
                        self._pool.refreshed(identity, refreshed_session)
                    identity_result: Literal["empty_response", "listing_ok", "ok", "neutral"]
                    identity_result = "neutral"
                    if listing_result == "empty_response":
                        identity_result = "empty_response"
                    elif listing_result == "complete":
                        identity_result = "listing_ok"
                    elif outcome == "normal" and (refreshed_session or identity.session):
                        identity_result = "ok"
                    self._pool.give_back(identity, identity_result)

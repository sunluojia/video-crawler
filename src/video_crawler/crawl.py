"""获取达人资料和最新作品，按需从 HTTP 列表降级到浏览器。"""

import asyncio
import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

from patchright.async_api import Error as BrowserError

from video_crawler import tiktok, tiktok_client
from video_crawler.browser import BrowserLaunchError, Browsers, Session
from video_crawler.errors import Retry, Wait
from video_crawler.identities import IdentityPool
from video_crawler.routes import proxy_reachable, proxy_url
from video_crawler.scheduler import CRAWL, ClaimedTask, ListingResult, Scheduler
from video_crawler.settings import MAX_VIDEO_HEIGHT
from video_crawler.tiktok_client.creator_listing import CREATOR_BATCH_LIMIT
from video_crawler.tiktok_client.transport import (
    CrawlWait,
    ListingFailure,
    proxy_connection_error,
    retry_after_seconds,
)

__all__ = ["CrawlProgress", "Crawler", "ListingFailure", "retry_after_seconds"]

log = logging.getLogger(__name__)
DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"
)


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
        self._templates: dict[str, tuple[str | None, tiktok_client.ListingTemplate]] = {}
        self._http = tiktok_client.HttpSessionPool()

    async def close(self) -> None:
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

    async def _collect(self, task: ClaimedTask, progress: CrawlProgress) -> dict:
        identity = self._pool.take(for_listing=True)
        try:
            lease = await self._scheduler.lease(
                CRAWL,
                task.task_id,
                task.avoid,
                attempt_id=task.attempt_id,
                purpose="crawl_creator",
            )
        except BaseException:
            self._pool.give_back(identity)
            raise

        outcome, detail, retry_after = "suspect", None, None
        listing_result: ListingResult | None = None
        crawled_profile: dict[str, str | None] | None = None
        refreshed_session: Session | None = None
        captured_media: list[tuple[str, list[str]]] = []
        handle, limit, line = progress.handle, progress.max_works, lease.line
        proxy: str | None = None
        page_acquired = False
        network_used = False

        def remember_media(work_id: str, urls: list[str]) -> None:
            captured_media.append((work_id, urls))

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

        def update_progress(pages: int, works: int) -> None:
            progress.pages_read, progress.works_found = pages, works

        async def read_crawl() -> dict:
            nonlocal crawled_profile, refreshed_session, proxy, page_acquired, network_used
            proxy = await proxy_url(lease.route)
            http_session = await self._http.get(proxy)
            session = identity.session
            user_agent = session.user_agent if session else DEFAULT_USER_AGENT
            cookies = session.cookies if session else {}
            progress.stage = "profile"
            network_used = True
            profile = tiktok_client.ProfileClient(
                user_agent, cookies=cookies, proxy=proxy, session=http_session
            )
            creator = await profile.fetch(handle, line=line)
            if creator.is_gone:
                return {"conclusion": "not_found", "profile": None}
            if creator.unique_id is None:
                raise Retry(f"主页没有账号资料（{creator.status_code}）", line)
            if creator.unique_id.casefold() != handle.casefold():
                raise Retry(f"主页账号是 {creator.unique_id}，不是 {handle}", line)
            crawled_profile = creator.to_crawled_profile()
            if creator.is_private:
                return {"conclusion": "private", "profile": crawled_profile}

            progress.stage = "listing"
            cutoff = datetime.fromisoformat(task.body["cutoff"])

            if limit <= CREATOR_BATCH_LIMIT and creator.sec_uid:
                primary = tiktok_client.CreatorListingClient(
                    user_agent, cookies=cookies, proxy=proxy, session=http_session
                )
                items = await primary.fetch_items(
                    handle, creator.sec_uid, line=line, on_response=note_response
                )
                try:
                    selection = tiktok_client.select_creator_works(
                        items,
                        cutoff=cutoff,
                        limit=limit,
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
            path, session = self._pool.profile(identity), identity.session
            try:
                cached_token, template = self._templates.get(identity.id, (None, None))
                token = session.token if session else None
                # Without a secUid to substitute, capture the current creator's template.
                if template is None or cached_token != token or creator.sec_uid is None:
                    async with self._browsers.open_crawl(path, lease.route, line=line) as page:
                        page_acquired = True
                        template, refreshed_session = await tiktok_client.capture_listing_template(
                            page, handle, line=line
                        )
                    self._templates[identity.id] = (refreshed_session.token, template)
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
                )
            except tiktok_client.BrowserFallbackNeeded:
                self._templates.pop(identity.id, None)
                listing = start_listing()
                async with self._browsers.open_crawl(path, lease.route, line=line) as page:
                    page_acquired = True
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
            result = await read_crawl()
            for work_id, urls in captured_media:
                self._media.remember(identity.id, work_id, urls)
            active_session = refreshed_session or identity.session
            token = active_session.token if active_session else None
            if active_session and token and captured_media and hasattr(self._media, "share"):
                await asyncio.to_thread(
                    self._share_media, captured_media, (active_session.user_agent, token)
                )

            outcome = "normal"
            if result["conclusion"] == "ok":
                listing_result = "complete"
                detail = None if result["works"] else "作品列表完整，无符合条件的作品"
            return result
        except asyncio.CancelledError:
            outcome = "normal"
            raise
        except CrawlWait as wait:
            outcome, detail = wait.outcome, wait.reason
            if outcome == "throttled":
                retry_after = int(wait.seconds)
            raise
        except (Retry, BrowserError) as error:
            if getattr(lease, "auth_failed", False):
                outcome, detail = "auth_failed", "代理认证失败（407）"
                raise CrawlWait(60, detail, "auth_failed") from error
            dynamic = bool(lease.route.get("dynamic"))
            failure = (
                error
                if isinstance(error, Retry)
                else Retry(f"浏览器出错：{error}", line, fast_dynamic_retry=dynamic)
            )
            if progress.stage == "listing":
                failure.profile = crawled_profile
            detail = failure.reason
            if proxy_connection_error(detail) or isinstance(error.__cause__, OSError):
                await self._http.discard(proxy)
            traffic = lease.route.get("_traffic")
            if proxy_connection_error(detail):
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
                and not network_used
                and isinstance(error, BrowserLaunchError)
                and not error.proxy_probed
                and (traffic is None or not (traffic.tx_bytes or traffic.rx_bytes))
            ):
                outcome = "unused"
                raise Retry(detail) from error
            if isinstance(error, ListingFailure):
                listing_result = error.result
                error.fast_dynamic_retry = dynamic and error.fast_retry
            if failure is error:
                raise
            raise failure from error
        finally:
            if outcome == "suspect" and progress.stage == "listing" and listing_result is None:
                listing_result = "read_failed"
                detail = detail or "作品列表读取中止"
            try:
                await self._scheduler.release(
                    lease, outcome, detail, retry_after, listing_result=listing_result
                )
            finally:
                if refreshed_session:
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

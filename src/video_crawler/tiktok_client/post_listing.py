"""Sign and paginate TikTok's web post listing."""

import asyncio
import json
import time
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, replace
from urllib.parse import quote

from video_crawler import tiktok
from video_crawler.tiktok_client import signing
from video_crawler.tiktok_client.creator_listing import generate_device_id
from video_crawler.tiktok_client.profile import response_block
from video_crawler.tiktok_client.signing import SigningParams
from video_crawler.tiktok_client.transport import (
    BrowserFallbackNeeded,
    HttpSession,
    ListingFailure,
    async_get,
    cookie_header,
)

POST_ITEM_LIST = "https://www.tiktok.com/api/post/item_list/"
DEFAULT_COUNT = 30
MAX_COUNT = 35
MAX_PAGES = 10
LIST_BUDGET_SECONDS = 30.0
BAD_PARAM_STATUS_CODE = 10201


@dataclass(frozen=True)
class ListingTemplate:
    raw_query: str
    user_agent: str
    cookies: dict[str, str]
    signing_params: SigningParams


@dataclass
class PostListingClient:
    template: ListingTemplate
    referer: str
    proxy: str | None = None
    timeout: float = 30.0
    empty_delays: tuple[float, ...] = (3.0, 6.0)
    session: HttpSession | None = None

    def build_query(
        self,
        cursor: str,
        *,
        count: int = DEFAULT_COUNT,
        sec_uid: str | None = None,
        device_id: str | None = None,
    ) -> str:
        query = signing.replace_param(self.template.raw_query, "count", str(min(count, MAX_COUNT)))
        query = signing.replace_param(query, "cursor", quote(cursor, safe=""))
        if sec_uid is not None:
            query = signing.replace_param(query, "secUid", quote(sec_uid, safe=""))
        if device_id is not None:
            query = signing.replace_param(query, "device_id", quote(device_id, safe=""))
        return query

    def build_url(
        self,
        cursor: str,
        *,
        count: int = DEFAULT_COUNT,
        sec_uid: str | None = None,
        device_id: str | None = None,
    ) -> str:
        query = self.build_query(cursor, count=count, sec_uid=sec_uid, device_id=device_id)
        signed = signing.sign_query(
            query, self.template.user_agent, params=self.template.signing_params
        )
        return f"{POST_ITEM_LIST}?{signed}"

    async def fetch_page(
        self,
        cursor: str,
        *,
        sec_uid: str | None = None,
        count: int = DEFAULT_COUNT,
        line: str | None = None,
        on_response: Callable[[int, int], None] | None = None,
        on_bytes: Callable[[int, int], None] | None = None,
    ) -> dict:
        headers = {
            "user-agent": self.template.user_agent,
            "cookie": cookie_header(self.template.cookies),
            "referer": self.referer,
            "accept": "application/json, text/plain, */*",
        }
        has_device_id = bool(signing.query_param(self.template.raw_query, "device_id"))
        device_id = None
        empty_delays = iter(self.empty_delays)
        retried = False
        while True:
            url = self.build_url(cursor, count=count, sec_uid=sec_uid, device_id=device_id)
            response = await async_get(
                url,
                headers=headers,
                proxy=self.proxy,
                timeout=self.timeout,
                line=line,
                step="作品列表",
                session=self.session,
                on_bytes=on_bytes,
            )
            if on_response is not None:
                on_response(response.status, len(response.body))
            if error := response_block(
                response.status, response.headers, "作品列表", response.body
            ):
                raise error
            if response.is_empty_ok:
                if not has_device_id and device_id is None:
                    device_id = generate_device_id()
                    continue
                delay = next(empty_delays, None)
                if delay is None:
                    raise ListingFailure(
                        "签名作品列表连续返回空正文（HTTP 200）", line, "empty_response"
                    )
                await asyncio.sleep(delay)
                continue

            payload = None
            if response.status in (200, 400):
                with suppress(ValueError):
                    payload = json.loads(response.body)
            if (
                response.status == 400
                and isinstance(payload, dict)
                and payload.get("statusCode") == BAD_PARAM_STATUS_CODE
            ):
                raise ListingFailure("签名作品列表参数错误（statusCode=10201）", line)

            if response.status != 200:
                reason = f"签名作品列表 HTTP {response.status}"
            elif not isinstance(payload, dict) or payload.get("statusCode", 0) not in (0, "0"):
                reason = "签名作品列表返回非 JSON 对象或失败状态"
            else:
                return payload
            if retried:
                raise BrowserFallbackNeeded(reason, line)
            retried = True


async def _fetch_valid_page(
    client: PostListingClient,
    listing: tiktok.Listing,
    cursor: str,
    *,
    sec_uid: str | None,
    count: int,
    deadline: float,
    budget_error: str,
    line: str | None,
    on_response: Callable[[int, int], None] | None,
    on_bytes: Callable[[int, int], None] | None,
) -> tuple[tiktok.Listing, list[tuple[str, list[str]]], list[dict] | None, str | None]:
    media: list[tuple[str, list[str]]] = []

    def record_media(work_id: str, urls: list[str]) -> None:
        media.append((work_id, urls))

    for attempt in range(2):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ListingFailure(budget_error, line)
        try:
            async with asyncio.timeout(remaining):
                payload = await client.fetch_page(
                    cursor,
                    sec_uid=sec_uid,
                    count=count,
                    line=line,
                    on_response=on_response,
                    on_bytes=on_bytes,
                )
        except TimeoutError as error:
            raise ListingFailure(budget_error, line) from error

        # Clone state so a malformed attempt cannot partially mutate the caller's listing.
        media.clear()
        candidate = replace(
            listing,
            items=listing.items.copy(),
            cursors=listing.cursors.copy(),
            on_media=record_media if listing.on_media is not None else None,
        )
        try:
            if not candidate.add(cursor, payload):
                raise ValueError("作品列表游标无法接续")
            works = candidate.works() if candidate.settled else None
            raw_next = payload.get("cursor")
            next_cursor: str | None = None
            if works is None:
                if (
                    type(raw_next) not in (int, str)
                    or str(raw_next) in ("", "0")
                    or str(raw_next) in listing.cursors
                ):
                    raise ValueError("作品列表缺少可继续分页的游标")
                next_cursor = str(raw_next)
        except (ValueError, KeyError, TypeError) as error:
            if attempt == 1:
                raise BrowserFallbackNeeded(f"签名作品列表格式不对：{error}", line) from error
            continue
        return candidate, list(media), works, next_cursor

    raise AssertionError("unreachable")


async def read_post_listing(
    client: PostListingClient,
    listing: tiktok.Listing,
    *,
    sec_uid: str | None = None,
    count: int = DEFAULT_COUNT,
    max_pages: int = MAX_PAGES,
    budget: float = LIST_BUDGET_SECONDS,
    line: str | None = None,
    on_page: Callable[[int, int], None] | None = None,
    on_response: Callable[[int, int], None] | None = None,
    on_bytes: Callable[[int, int], None] | None = None,
) -> tuple[int, list[dict]]:
    deadline = time.monotonic() + budget
    budget_error = f"{budget:g} 秒内没能确定前 {listing.limit} 条"
    pages, cursor = 0, "0"
    if listing.settled:
        return pages, listing.works()

    while pages < max_pages:
        candidate, media, works, next_cursor = await _fetch_valid_page(
            client,
            listing,
            cursor,
            sec_uid=sec_uid,
            count=count,
            deadline=deadline,
            budget_error=budget_error,
            line=line,
            on_response=on_response,
            on_bytes=on_bytes,
        )
        listing.items.update(candidate.items)
        listing.cursors.update(candidate.cursors)
        listing.oldest, listing.ended = candidate.oldest, candidate.ended
        if listing.on_media is not None:
            for work_id, urls in media:
                listing.on_media(work_id, urls)
        pages += 1
        if on_page is not None:
            on_page(pages, listing.candidate_count)
        if works is not None:
            return pages, works
        assert next_cursor is not None
        cursor = next_cursor

    raise ListingFailure(f"读了 {max_pages} 页还不能确定前 {listing.limit} 条", line)

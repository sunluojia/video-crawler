"""Read the unsigned first batch of a creator's works."""

import asyncio
import json
import random
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from urllib.parse import urlencode

from video_crawler import tiktok
from video_crawler.settings import MAX_VIDEO_HEIGHT
from video_crawler.tiktok_client.profile import response_block
from video_crawler.tiktok_client.transport import (
    HttpSession,
    ListingFailure,
    async_get,
    cookie_header,
)

CREATOR_ITEM_LIST = "https://www.tiktok.com/api/creator/item_list/"
CREATOR_BATCH_LIMIT = 15


@dataclass(frozen=True)
class CreatorListingResult:
    settled: bool
    works: list[dict]
    item_count: int


def generate_device_id() -> str:
    return str(random.randint(10**18, 10**19 - 1))


def select_creator_works(
    items: Sequence[dict],
    *,
    cutoff: datetime,
    limit: int,
    has_more: bool | None = None,
    on_media: Callable[[str, list[str]], None] | None = None,
    max_video_height: int = MAX_VIDEO_HEIGHT,
) -> CreatorListingResult:
    if limit > CREATOR_BATCH_LIMIT:
        return CreatorListingResult(settled=False, works=[], item_count=len(items))

    listing = tiktok.Listing(cutoff, limit, on_media=on_media, max_video_height=max_video_height)
    if has_more is None:
        has_more = len(items) >= CREATOR_BATCH_LIMIT
    listing.add(
        "0",
        {
            "statusCode": 0,
            "hasMore": has_more,
            "cursor": "more" if has_more else "0",
            "itemList": list(items),
        },
    )
    settled = listing.settled
    return CreatorListingResult(settled, listing.works() if settled else [], len(items))


@dataclass
class CreatorListingClient:
    user_agent: str
    cookies: Mapping[str, str]
    proxy: str | None = None
    timeout: float = 25.0
    region: str = "US"
    language: str = "en-US"
    empty_delays: tuple[float, ...] = (2.0, 4.0)
    session: HttpSession | None = None

    def build_url(
        self,
        sec_uid: str,
        *,
        count: int = CREATOR_BATCH_LIMIT,
        cursor_ms: int | None = None,
        device_id: str | None = None,
    ) -> str:
        query = urlencode(
            {
                "aid": "1988",
                "app_name": "tiktok_web",
                "channel": "tiktok_web",
                "app_language": "en",
                "language": "en",
                "webcast_language": "en",
                "browser_language": self.language,
                "browser_name": "Mozilla",
                "browser_online": "true",
                "cookie_enabled": "true",
                "browser_platform": "Win32",
                "browser_version": "5.0 (Windows)",
                "os": "windows",
                "count": str(min(count, CREATOR_BATCH_LIMIT)),
                "cursor": str(cursor_ms if cursor_ms is not None else int(time.time() * 1000)),
                "device_id": device_id or generate_device_id(),
                "device_platform": "web_pc",
                "focus_state": "true",
                "is_page_visible": "true",
                "from_page": "user",
                "history_len": "2",
                "is_fullscreen": "false",
                "region": self.region,
                "screen_height": "1080",
                "screen_width": "1920",
                "secUid": sec_uid,
                "type": "1",
                "tz_name": "UTC",
            }
        )
        return f"{CREATOR_ITEM_LIST}?{query}"

    async def fetch_page(
        self,
        handle: str,
        sec_uid: str,
        *,
        line: str | None = None,
        on_response: Callable[[int, int], None] | None = None,
        on_bytes: Callable[[int, int], None] | None = None,
    ) -> tuple[list[dict], bool | None]:
        url = self.build_url(sec_uid)
        headers = {
            "user-agent": self.user_agent,
            "referer": f"https://www.tiktok.com/@{handle}",
            "accept": "application/json",
        }
        if cookies := cookie_header(self.cookies):
            headers["cookie"] = cookies

        empty_delays = iter(self.empty_delays)
        retried_500 = False
        while True:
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
            if response.status == 500 and not retried_500:
                retried_500 = True
                continue
            if response.is_empty_ok:
                delay = next(empty_delays, None)
                if delay is None:
                    raise ListingFailure(
                        "免签名作品列表连续返回空正文（HTTP 200）", line, "empty_response"
                    )
                await asyncio.sleep(delay)
                continue
            if response.status != 200:
                raise ListingFailure(f"免签名作品列表 HTTP {response.status}", line)
            break

        try:
            payload = json.loads(response.body)
        except ValueError as error:
            raise ListingFailure("免签名作品列表返回非 JSON 正文", line) from error
        if not isinstance(payload, dict) or payload.get("statusCode", 0) not in (0, "0"):
            raise ListingFailure("免签名作品列表返回失败状态或非对象", line)
        items = payload.get("itemList")
        if items is None:
            items = []
        if not isinstance(items, list):
            raise ListingFailure("免签名作品列表缺少有效的 itemList", line)
        more = payload.get("hasMore")
        return items, bool(more) if isinstance(more, int) and more in (0, 1) else None

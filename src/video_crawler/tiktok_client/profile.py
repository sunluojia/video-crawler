"""Read creator profiles from TikTok's server-rendered page data."""

from collections.abc import Mapping
from dataclasses import dataclass
from functools import partial

from video_crawler.errors import Retry
from video_crawler.tiktok import scope_in_html

from . import transport

PROFILE_URL = "https://www.tiktok.com/@{handle}"
USER_GONE = 10221
USER_PRIVATE = 10222


@dataclass(frozen=True)
class CreatorProfile:
    unique_id: str | None
    nickname: str | None
    sec_uid: str | None
    user_id: str | None
    signature: str | None
    private: bool
    follower_count: int | None
    heart_count: int | None
    video_count: int | None
    status_code: int | None

    @property
    def is_gone(self) -> bool:
        return self.status_code == USER_GONE

    @property
    def is_private(self) -> bool:
        return self.status_code == USER_PRIVATE or self.private

    def to_crawled_profile(self) -> dict[str, str | None] | None:
        if self.unique_id is None:
            return None
        return {
            "handle": self.unique_id,
            "url": PROFILE_URL.format(handle=self.unique_id),
            "nickname": self.nickname or None,
            "platform_user_id": self.user_id,
        }


def _json_object(value: object) -> dict[str, object]:
    return value if isinstance(value, dict) else {}


def _text(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _integer(value: object) -> int | None:
    return value if type(value) is int else None


def parse_profile(html: str) -> CreatorProfile | None:
    """Extract profile data or an account status from the SSR script."""
    scope = scope_in_html(html)
    if scope is None:
        return None
    detail = _json_object(scope.get("webapp.user-detail"))
    if not detail:
        return None
    info = _json_object(detail.get("userInfo"))
    user = _json_object(info.get("user"))
    stats = _json_object(info.get("stats"))
    user_id = user.get("id")
    return CreatorProfile(
        unique_id=_text(user.get("uniqueId")),
        nickname=_text(user.get("nickname")),
        sec_uid=_text(user.get("secUid")),
        user_id=str(user_id) if type(user_id) is int else (_text(user_id) or None),
        signature=_text(user.get("signature")),
        private=user.get("privateAccount") is True,
        follower_count=_integer(stats.get("followerCount")),
        heart_count=_integer(stats.get("heartCount")),
        video_count=_integer(stats.get("videoCount")),
        status_code=_integer(detail.get("statusCode")),
    )


@dataclass
class ProfileClient:
    user_agent: str
    cookies: Mapping[str, str] | None = None
    proxy: str | None = None
    timeout: float = 25.0
    language: str = "en-US"
    session: transport.HttpSession | None = None

    async def fetch(self, handle: str, *, line: str | None = None) -> CreatorProfile:
        """Fetch a creator page and retry an ordinary HTTP failure once."""
        step = "达人主页"
        headers = {
            "user-agent": self.user_agent,
            "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "accept-language": f"{self.language},en;q=0.8",
        }
        if cookie := transport.cookie_header(self.cookies):
            headers["cookie"] = cookie

        extra: dict[str, object] = {"session": self.session} if self.session is not None else {}
        request = partial(
            transport.async_get,
            PROFILE_URL.format(handle=handle),
            headers=headers,
            proxy=self.proxy,
            timeout=self.timeout,
            line=line,
            step=step,
            **extra,
        )
        response = await request()
        if wait := transport.http_wait_for_status(
            response.status, response.headers.get("retry-after"), step
        ):
            raise wait
        if response.status != 200:
            response = await request()
            if wait := transport.http_wait_for_status(
                response.status, response.headers.get("retry-after"), step
            ):
                raise wait
            if response.status != 200:
                raise Retry(f"达人主页 HTTP {response.status}", line)

        profile = parse_profile(response.text)
        if profile is None:
            raise Retry("达人主页没有页面数据（可能停在挑战页或改版）", line)
        return profile

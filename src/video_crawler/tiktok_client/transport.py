"""TikTok HTTP transport and scheduler-facing failure handling."""

import asyncio
import time
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from math import ceil
from typing import Literal

from curl_cffi import CurlError, requests
from curl_cffi.requests import AsyncSession

from video_crawler.errors import Retry, Wait
from video_crawler.scheduler import CRAWL, MAX_RETRY_AFTER


class CrawlWait(Wait):
    """Delay crawl work and record the outcome for the identity."""

    def __init__(
        self, seconds: int, reason: str, outcome: Literal["throttled", "auth_failed"]
    ) -> None:
        super().__init__(seconds, reason, CRAWL)
        self.outcome: Literal["throttled", "auth_failed"] = outcome


class ListingFailure(Retry):
    def __init__(
        self,
        reason: str,
        line: str | None = None,
        result: Literal["empty_response", "read_failed"] = "read_failed",
        *,
        fast_retry: bool = False,
    ) -> None:
        super().__init__(reason, line)
        self.result = result
        self.fast_retry = fast_retry or result == "empty_response"


class BrowserFallbackNeeded(Retry):
    """The signed listing still failed after a retry."""


@dataclass(frozen=True)
class HttpResponse:
    status: int
    body: bytes
    headers: dict[str, str]

    @property
    def is_empty_ok(self) -> bool:
        return self.status == 200 and not self.body

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")


def cookie_header(cookies: Mapping[str, str] | None) -> str:
    return "; ".join(f"{name}={value}" for name, value in cookies.items()) if cookies else ""


def retry_after_seconds(value: str | None) -> int:
    """Read a Retry-After delay in seconds, including HTTP dates."""
    if value is None:
        return 60
    try:
        seconds = int(value)
    except ValueError:
        try:
            date = parsedate_to_datetime(value)
        except (ValueError, TypeError, OverflowError):
            return 60
        if date.tzinfo is None:
            date = date.replace(tzinfo=UTC)
        seconds = ceil((date - datetime.now(UTC)).total_seconds())
    return min(max(seconds, 1), MAX_RETRY_AFTER)


def http_wait_for_status(status: int, retry_after: str | None, step: str) -> CrawlWait | None:
    if status == 429:
        return CrawlWait(retry_after_seconds(retry_after), f"{step}限流（429）", "throttled")
    if status == 407:
        return CrawlWait(60, f"{step}代理认证失败（407）", "auth_failed")
    return None


def proxy_connection_error(message: str) -> bool:
    """Recognize proxy failures reported by Chrome and curl."""
    lowered = message.casefold()
    return any(
        marker in lowered
        for marker in (
            "net::err_proxy_connection_failed",
            "net::err_tunnel_connection_failed",
            "net::err_socks_connection_failed",
            "proxyerror:",
            "curl: (5)",
            "curl: (97)",
            "connect tunnel failed",
            "cannot complete socks",
        )
    )


class HttpSession:
    """Reusable Chrome TLS HTTP/2 session bound to one proxy (never persists cookies)."""

    def __init__(self, proxy: str | None = None) -> None:
        self.proxy = proxy
        self._session: AsyncSession | None = None

    def _client(self) -> AsyncSession:
        if self._session is None:
            self._session = AsyncSession(
                impersonate="chrome",
                proxy=self.proxy,
                trust_env=False,
                discard_cookies=True,
            )
        return self._session

    async def get(
        self,
        url: str,
        *,
        headers: Mapping[str, str],
        timeout: float = 25.0,
        allow_redirects: bool = True,
        line: str | None = None,
        step: str = "请求",
    ) -> HttpResponse:
        try:
            response = await self._client().get(
                url,
                headers=dict(headers),
                timeout=timeout,
                allow_redirects=allow_redirects,
                quote=False,
            )
        except (CurlError, OSError) as error:
            raise Retry(f"{step}失败：{type(error).__name__}: {error}", line) from error
        return HttpResponse(
            response.status_code,
            response.content,
            {name.lower(): value for name, value in response.headers.items() if value is not None},
        )

    async def close(self) -> None:
        if self._session is not None:
            session, self._session = self._session, None
            await session.close()

    async def __aenter__(self) -> "HttpSession":
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()


class HttpSessionPool:
    """Keep-alive pool of proxy-bound Chrome TLS sessions with LRU and idle eviction."""

    def __init__(self, *, max_size: int = 16, idle_ttl: float = 120.0) -> None:
        self._max_size = max_size
        self._idle_ttl = idle_ttl
        self._sessions: OrderedDict[str | None, tuple[HttpSession, float]] = OrderedDict()

    async def get(self, proxy: str | None) -> HttpSession:
        now = time.monotonic()
        expired = [
            key for key, (_, used_at) in self._sessions.items() if now - used_at > self._idle_ttl
        ]
        for key in expired:
            session, _ = self._sessions.pop(key)
            await session.close()

        entry = self._sessions.get(proxy)
        if entry is not None:
            session, _ = entry
            self._sessions.move_to_end(proxy)
            self._sessions[proxy] = (session, now)
            return session

        while len(self._sessions) >= self._max_size:
            _, (evicted, _) = self._sessions.popitem(last=False)
            await evicted.close()

        session = HttpSession(proxy=proxy)
        self._sessions[proxy] = (session, now)
        return session

    async def discard(self, proxy: str | None) -> None:
        entry = self._sessions.pop(proxy, None)
        if entry is not None:
            await entry[0].close()

    async def close(self) -> None:
        sessions = list(self._sessions.values())
        self._sessions.clear()
        for session, _ in sessions:
            await session.close()


async def async_get(
    url: str,
    *,
    headers: Mapping[str, str],
    proxy: str | None = None,
    timeout: float = 25.0,
    allow_redirects: bool = True,
    line: str | None = None,
    step: str = "请求",
    session: HttpSession | None = None,
) -> HttpResponse:
    """Run a Chrome TLS GET, reusing a keep-alive session when supplied."""
    if session is not None:
        return await session.get(
            url,
            headers=headers,
            timeout=timeout,
            allow_redirects=allow_redirects,
            line=line,
            step=step,
        )
    try:
        response = await asyncio.to_thread(
            requests.get,
            url,
            headers=dict(headers),
            proxy=proxy,
            timeout=timeout,
            allow_redirects=allow_redirects,
            impersonate="chrome",
            quote=False,
        )
    except (CurlError, OSError) as error:
        raise Retry(f"{step}失败：{type(error).__name__}: {error}", line) from error
    return HttpResponse(
        response.status_code,
        response.content,
        {name.lower(): value for name, value in response.headers.items() if value is not None},
    )

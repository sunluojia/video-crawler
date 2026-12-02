"""TikTok HTTP transport and HTTP failure handling."""

import asyncio
import re
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping
from contextlib import nullcontext
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial
from typing import Literal
from urllib.parse import urljoin, urlsplit

from curl_cffi import AsyncCurl, AsyncSession, Curl, CurlECode, CurlError, CurlInfo, CurlOpt
from curl_cffi.curl import (
    CURL_WRITEFUNC_ERROR,
    CURLINFO_DATA_IN,
    CURLINFO_DATA_OUT,
    CURLINFO_HEADER_IN,
    CURLINFO_HEADER_OUT,
)
from curl_cffi.requests import Headers

from video_crawler import tiktok
from video_crawler.errors import Retry


class HttpStatusError(Exception):
    """An HTTP block that should be handled by the caller."""

    def __init__(self, status: int, retry_after: str | None, reason: str) -> None:
        super().__init__(reason)
        self.status, self.retry_after = status, retry_after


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


class MediaRejected(Retry):
    """An HTTP metadata request tried to reach a media URL or response."""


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


def http_status_error(status: int, retry_after: str | None, step: str) -> HttpStatusError | None:
    if status == 429:
        return HttpStatusError(status, retry_after, f"{step}限流（429）")
    if status == 407:
        return HttpStatusError(status, retry_after, f"{step}代理认证失败（407）")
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


_MAX_REDIRECTS = 3
_REDIRECT_STATUSES = {301, 302, 303, 307, 308}
_ORIGIN_HEADERS = {"authorization", "cookie", "host", "proxy-authorization"}


class _Transfer:
    def __init__(self, follow: bool, count: bool, body_status: int | None) -> None:
        self.follow = follow
        self.count = count
        self.body_status = body_status
        self.status = 0
        self.fields: list[bytes] = []
        self.media = False
        self.location: str | None = None
        self.tx = self.rx = 0

    def inspect_header(self, curl: Curl, line: bytes) -> int:
        if line.startswith(b"HTTP/"):
            self.status = int(line.split()[1])
            self.fields.clear()
            self.media, self.location = False, None
        elif b":" in line:
            self.fields.append(line)
        elif line in (b"\r\n", b"\n") and self.status >= 200:
            if curl.getinfo(CurlInfo.HTTP_CONNECTCODE) and not curl.getinfo(CurlInfo.RESPONSE_CODE):
                return len(line)  # Capture CONNECT headers without applying origin response policy.
            headers = Headers(self.fields)
            self.media = any(
                tiktok.is_media_content_type(value)
                for value in headers.get_list("content-type")
                if value is not None
            )
            if self.follow and self.status in _REDIRECT_STATUSES:
                self.location = headers.get("location")
            if self.media or self.location is not None or self.skip_body:
                return CURL_WRITEFUNC_ERROR
        return len(line)

    @property
    def skip_body(self) -> bool:
        return self.body_status is not None and self.status != self.body_status

    def response(self, body: bytes = b"") -> HttpResponse:
        headers = {key: value for key, value in Headers(self.fields).items() if value is not None}
        return HttpResponse(self.status, body, headers)

    def count_bytes(self, kind: int, data: bytes) -> None:
        if kind in (CURLINFO_HEADER_OUT, CURLINFO_DATA_OUT):
            self.tx += len(data)
        elif kind in (CURLINFO_HEADER_IN, CURLINFO_DATA_IN):
            self.rx += len(data)


_current_transfer: ContextVar[_Transfer] = ContextVar("http_transfer")


class _HttpCurl(AsyncCurl):
    def add_handle(self, curl: Curl) -> asyncio.Future[None]:
        # Attach callbacks to this handle before the shared multi loop starts I/O.
        transfer = _current_transfer.get()
        curl.setopt(CurlOpt.HEADERFUNCTION, partial(transfer.inspect_header, curl))
        if transfer.count:
            curl.setopt(CurlOpt.DEBUGFUNCTION, transfer.count_bytes)
            curl.setopt(CurlOpt.VERBOSE, 1)
        return super().add_handle(curl)


def _origin(url: str) -> tuple[str, str, int]:
    address = urlsplit(url)
    host, port = address.hostname, address.port
    suffix = address.netloc.partition("]")[2]
    if (
        address.scheme not in {"http", "https"}
        or not host
        or port == 0
        or address.netloc.endswith(":")
        or (suffix and not suffix.startswith(":"))
        or address.username is not None
        or any(char.isspace() or char in "\\%" or ord(char) < 32 for char in host)
    ):
        raise ValueError("invalid HTTP origin")
    return address.scheme, host, port or (443 if address.scheme == "https" else 80)


class HttpSession:
    """Reusable Chrome TLS HTTP/2 session bound to one proxy (never persists cookies)."""

    def __init__(self, proxy: str | None = None) -> None:
        self.proxy = proxy
        self._session: AsyncSession | None = None
        self._active = 0
        self._closed = False

    def _client(self) -> AsyncSession:
        if self._session is None:
            self._session = AsyncSession(
                impersonate="chrome",
                proxy=self.proxy,
                trust_env=False,
                discard_cookies=True,
                async_curl=_HttpCurl(),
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
        on_bytes: Callable[[int, int], None] | None = None,
        body_status: int | None = None,
    ) -> HttpResponse:
        """Guard all hops and report total byte counts as (tx, rx)."""
        try:
            origin = _origin(url)
        except ValueError as error:
            raise Retry(f"{step}地址无效", line) from error
        # A caller may still hold a pooled session between consecutive requests after eviction.
        owner = HttpSession(self.proxy) if self._closed else self
        owner._active += 1
        request_headers = dict(headers)
        deadline = time.monotonic() + timeout
        transfer = _Transfer(allow_redirects, on_bytes is not None, body_status)
        token = _current_transfer.set(transfer)
        try:
            for hop in range(_MAX_REDIRECTS + 1):
                if tiktok.is_media_url(url):
                    raise MediaRejected(f"{step}不读取媒体地址", line)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise Retry(f"{step}超时", line)
                try:
                    response = await owner._client().get(
                        url, headers=request_headers, timeout=remaining,
                        allow_redirects=False, quote=False,
                    )
                except (CurlError, OSError) as error:
                    if transfer.status == 429 or (
                        isinstance(error, CurlError)
                        and re.search(r"CONNECT tunnel failed, response 429\b", str(error))
                    ):
                        retry_after = (
                            Headers(transfer.fields).get("retry-after")
                            if transfer.status == 429 else None
                        )
                        raise HttpStatusError(429, retry_after, f"{step}限流（429）") from error
                    if not isinstance(error, CurlError) or error.code != CurlECode.WRITE_ERROR:
                        raise Retry(f"{step}失败：{type(error).__name__}: {error}", line) from error
                    if transfer.media:
                        raise MediaRejected(f"{step}不读取媒体响应", line) from None
                    if transfer.location is None:
                        if transfer.skip_body:
                            return transfer.response()
                        raise Retry(f"{step}失败：{type(error).__name__}: {error}", line) from error
                else:
                    return transfer.response(response.content)

                if hop == _MAX_REDIRECTS:
                    break
                try:
                    location = urlsplit(transfer.location)
                    if not transfer.location or (
                        (location.scheme or transfer.location.startswith("//"))
                        and not location.netloc
                    ):
                        raise ValueError("missing redirect host")
                    url = urljoin(url, transfer.location)
                    target_origin = _origin(url)
                except ValueError as error:
                    raise Retry(f"{step}重定向地址无效", line) from error
                if target_origin != origin:
                    request_headers = {
                        name: value for name, value in request_headers.items()
                        if name.lower() not in _ORIGIN_HEADERS
                    }
                origin = target_origin
            raise Retry(f"{step}重定向超过 {_MAX_REDIRECTS} 次", line)
        finally:
            _current_transfer.reset(token)
            owner._active -= 1
            try:
                if on_bytes is not None:
                    on_bytes(transfer.tx, transfer.rx)
            finally:
                if owner is not self or self._closed:
                    await owner.close()

    async def close(self) -> None:
        self._closed = True
        if not self._active and self._session is not None:
            session, self._session = self._session, None
            await asyncio.shield(self._close_client(session))

    @staticmethod
    async def _close_client(session: AsyncSession) -> None:
        try:
            await session.close()
        finally:
            # AsyncSession does not own the custom multi handle passed to its constructor.
            await session.acurl.close()

    async def __aenter__(self) -> "HttpSession":
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()


class HttpSessionPool:
    """Keep-alive pool of proxy-bound Chrome TLS sessions with LRU and idle eviction."""

    def __init__(self, *, max_size: int = 16, idle_ttl: float = 120.0) -> None:
        self._max_size = max_size
        self._idle_ttl = idle_ttl
        self._sessions: OrderedDict[tuple[str | None, str | None], tuple[HttpSession, float]] = (
            OrderedDict()
        )

    async def get(self, proxy: str | None, line: str | None = None) -> HttpSession:
        now = time.monotonic()
        expired = [
            key for key, (_, used_at) in self._sessions.items() if now - used_at > self._idle_ttl
        ]
        evicted = [self._sessions.pop(key)[0] for key in expired]
        key = proxy, line
        entry = self._sessions.pop(key, None)
        if entry is None:
            if len(self._sessions) >= self._max_size:
                evicted.append(self._sessions.popitem(last=False)[1][0])
            session = HttpSession(proxy)
        else:
            session, _ = entry
        self._sessions[key] = (session, now)
        if evicted:
            closing = asyncio.gather(*(session.close() for session in evicted))
            try:
                await asyncio.shield(closing)
            except asyncio.CancelledError:
                await asyncio.gather(asyncio.shield(closing), return_exceptions=True)
                raise
        return session

    async def discard(self, proxy: str | None, line: str | None = None) -> None:
        entry = self._sessions.pop((proxy, line), None)
        if entry is not None:
            await entry[0].close()

    async def close(self) -> None:
        sessions = list(self._sessions.values())
        self._sessions.clear()
        await asyncio.gather(*(session.close() for session, _ in sessions))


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
    on_bytes: Callable[[int, int], None] | None = None,
) -> HttpResponse:
    """Run a guarded Chrome TLS GET with an optional (tx, rx) callback."""
    async with nullcontext(session) if session is not None else HttpSession(proxy) as client:
        return await client.get(
            url,
            headers=headers,
            timeout=timeout,
            allow_redirects=allow_redirects,
            line=line,
            step=step,
            on_bytes=on_bytes,
        )

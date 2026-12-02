"""Unit tests for reusable Chrome TLS HTTP sessions and session pooling."""

import asyncio
import subprocess
import sys
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from urllib.parse import urlsplit

import pytest
from curl_cffi import CurlECode, CurlError

from video_crawler import tiktok
from video_crawler.errors import Retry
from video_crawler.tiktok_client import transport


async def test_http_session_reuses_async_session_and_wraps_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    created: list[dict[str, object]] = []
    curl, closed = Mock(close=AsyncMock()), AsyncMock()

    class FakeAsyncSession:
        def __init__(self, **kwargs: object) -> None:
            created.append(kwargs)
            self.acurl = kwargs["async_curl"]

            async def get_reply(*_args, **_kwargs) -> SimpleNamespace:
                if self.get.await_count > 1:
                    raise CurlError("reset")
                inspect = transport._current_transfer.get().inspect_header
                handle = Mock(getinfo=Mock(return_value=0))
                inspect(handle, b"HTTP/1.1 200 OK\r\n")
                inspect(handle, b"Content-Type: application/json\r\n")
                inspect(handle, b"\r\n")
                return SimpleNamespace(status_code=200, content=b"ok")

            self.get = AsyncMock(side_effect=get_reply)
            self.close = closed

    monkeypatch.setattr(transport, "AsyncSession", FakeAsyncSession)
    monkeypatch.setattr(transport, "_HttpCurl", lambda: curl)

    async with transport.HttpSession(proxy="socks5h://proxy:1080") as session:
        reply = await transport.async_get(
            "https://www.tiktok.com/@tiktok",
            headers={"user-agent": "Chrome"},
            session=session,
        )
        assert reply == transport.HttpResponse(200, b"ok", {"content-type": "application/json"})
        with pytest.raises(Retry, match="达人主页失败：CurlError"):
            await transport.async_get(
                "https://www.tiktok.com/@tiktok",
                headers={"user-agent": "Chrome"},
                line="line-a",
                step="达人主页",
                session=session,
            )

    assert created == [
        {
            "impersonate": "chrome",
            "proxy": "socks5h://proxy:1080",
            "trust_env": False,
            "discard_cookies": True,
            "async_curl": curl,
        }
    ]
    closed.assert_awaited_once()
    curl.close.assert_awaited_once()


async def test_http_session_pool_reuses_evicts_and_discards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = [100.0]
    monkeypatch.setattr(transport.time, "monotonic", lambda: now[0])

    closed: list[str | None] = []

    class FakeSession:
        def __init__(self, proxy: str | None = None) -> None:
            self.proxy = proxy

        async def close(self) -> None:
            closed.append(self.proxy)

    monkeypatch.setattr(transport, "HttpSession", FakeSession)
    pool = transport.HttpSessionPool(max_size=2, idle_ttl=10.0)

    s1 = await pool.get("p1")
    assert await pool.get("p1") is s1

    s2 = await pool.get("p2")
    assert s2 is not s1
    # Touch p1 so p2 becomes least-recently-used before inserting p3.
    assert await pool.get("p1") is s1
    s3 = await pool.get("p3")
    assert s3.proxy == "p3"
    assert closed == ["p2"]

    await pool.discard("p1")
    assert closed == ["p2", "p1"]

    now[0] += 11.0
    s3_new = await pool.get("p3")
    assert s3_new is not s3
    assert closed == ["p2", "p1", "p3"]

    await pool.close()
    assert closed == ["p2", "p1", "p3", "p3"]


@pytest.mark.parametrize(
    ("content_type", "newline"),
    [("video/mp4", "\r\n"), ("video/mp4", "\n"), ("Audio/MPEG", "\r\n"),
     ("application/octet-stream", "\r\n")],
)
def test_media_is_rejected_in_redirects_and_before_body(content_type: str, newline: str) -> None:
    async def scenario() -> None:
        seen: list[str] = []
        media_closed = asyncio.Event()

        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                request = await reader.readuntil(b"\r\n\r\n")
                url = request.split(b" ", 2)[1].decode()
                path = urlsplit(url).path
                seen.append(path)
                if path == "/media":
                    writer.write(
                        f"HTTP/1.1 200 OK{newline}Content-Type: {content_type}; x=1{newline}"
                        f"Content-Length: 1000000{newline}{newline}".encode()
                    )
                    await writer.drain()
                    assert await reader.read() == b""
                    media_closed.set()
                else:
                    target = {"/to-mp4": "/video.mp4", "/to-media": "/media"}.get(path, path)
                    writer.write(
                        f"HTTP/1.1 302 Found\r\nLocation: {target}\r\nContent-Length: 0\r\n"
                        "Connection: close\r\n\r\n".encode()
                    )
                    await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
            base = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            async with asyncio.timeout(3), transport.HttpSession() as session:
                with pytest.raises(Retry, match="不读取媒体地址"):
                    await session.get(f"{base}/video.mp4", headers={})
                with pytest.raises(Retry, match="不读取媒体地址"):
                    await session.get(f"{base}/to-mp4", headers={})
                with pytest.raises(Retry, match="不读取媒体响应"):
                    await transport.async_get(f"{base}/to-media", headers={})
                await media_closed.wait()
                with pytest.raises(Retry, match="重定向超过 3 次"):
                    await session.get(f"{base}/loop", headers={})
                response = await session.get(f"{base}/to-mp4", headers={}, allow_redirects=False)
                assert response.status == 302 and response.headers["location"] == "/video.mp4"
        assert seen == ["/to-mp4", "/to-media", "/media", *["/loop"] * 4, "/to-mp4"]

    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(scenario())


def test_http_bytes_are_attributed_to_each_concurrent_lease() -> None:
    async def scenario() -> None:
        actual: dict[str, tuple[int, int]] = {}
        first_started = asyncio.Event()
        second_started = asyncio.Event()

        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                request = await reader.readuntil(b"\r\n\r\n")
                path = urlsplit(request.split(b" ", 2)[1].decode()).path
                if path == "/a":
                    first_started.set()
                    await second_started.wait()
                else:
                    second_started.set()
                body = b"abc" if path == "/a" else b"12345678"
                response = (
                    f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n"
                    "Connection: close\r\n\r\n".encode()
                    + body
                )
                actual[path] = (len(request), len(response))
                writer.write(response)
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
            proxy = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            a_bytes, b_bytes = Mock(), Mock()
            async with asyncio.timeout(3), transport.HttpSession(proxy) as session:
                first = asyncio.create_task(
                    session.get(
                        "http://www.tiktok.com/a",
                        headers={},
                        line="same-line",
                        on_bytes=a_bytes,
                    )
                )
                await first_started.wait()
                second = await transport.async_get(
                    "http://www.tiktok.com/b",
                    headers={"x-test": "second"},
                    session=session,
                    line="same-line",
                    on_bytes=b_bytes,
                )
                assert (await first).body == b"abc" and second.body == b"12345678"
            a_bytes.assert_called_once_with(*actual["/a"])
            b_bytes.assert_called_once_with(*actual["/b"])

    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(scenario())


async def test_http_pool_scopes_sessions_and_discard_by_line() -> None:
    pool = transport.HttpSessionPool()
    try:
        implicit = await pool.get("same-proxy")
        first = await pool.get("same-proxy", line="line-a")
        second = await pool.get("same-proxy", line="line-b")
        assert len({implicit, first, second}) == 3
        assert await pool.get("same-proxy", line="line-a") is first

        await pool.discard("same-proxy", line="line-a")
        assert await pool.get("same-proxy", line="line-a") is not first
        assert await pool.get("same-proxy", line="line-b") is second
        assert await pool.get("same-proxy") is implicit
    finally:
        await pool.close()


def test_pool_finishes_active_requests_before_closing_owned_handles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def scenario() -> None:
        now = 100.0
        monkeypatch.setattr(transport, "time", SimpleNamespace(monotonic=lambda: now))
        started, send = asyncio.Event(), asyncio.Event()

        async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                await reader.readuntil(b"\r\n\r\n")
                started.set()
                await send.wait()
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
            url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/profile"
            pool = transport.HttpSessionPool(max_size=2, idle_ttl=10)
            active = await pool.get(None, "active")
            idle = await pool.get(None, "idle")
            active_curl, idle_curl = active._client().acurl, idle._client().acurl
            try:
                async with asyncio.timeout(5):
                    request = asyncio.create_task(active.get(url, headers={}))
                    await started.wait()
                    # The active entry is LRU. Eviction cannot close or cancel its request.
                    new = await pool.get(None, "new")
                    new_curl = new._client().acurl
                    assert active_curl._curlm is not None
                    now += 11
                    # Two expired entries are selected while discard and another get interleave.
                    await asyncio.gather(
                        pool.get(None, "next"), pool.discard(None, "new"), pool.get(None, "other")
                    )
                    assert idle_curl._curlm is None and new_curl._curlm is None
                    fresh = await pool.get(None, "other")
                    fresh_curl = fresh._client().acurl
                    await pool.discard(None, "other")
                    assert fresh_curl._curlm is None
                    assert active_curl._curlm is not None
                    send.set()
                    assert (await request).body == b"ok"
                    assert active_curl._curlm is None
                    assert all(
                        curl._timeout_checker.done()
                        for curl in (active_curl, idle_curl, new_curl, fresh_curl)
                    )
            finally:
                send.set()
                await pool.close()

    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(scenario())


def test_redirect_strips_sensitive_headers_when_port_changes() -> None:
    async def scenario() -> None:
        received: list[bytes] = []

        async def reply(
            reader: asyncio.StreamReader, writer: asyncio.StreamWriter, response: bytes
        ) -> None:
            try:
                received.append((await reader.readuntil(b"\r\n\r\n")).lower())
                writer.write(response)
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()

        async def destination(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await reply(reader, writer, b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")

        async with await asyncio.start_server(destination, "127.0.0.1", 0) as target:
            target_host = f"127.0.0.1:{target.sockets[0].getsockname()[1]}".encode()
            redirect = (
                b"HTTP/1.1 302 Found\r\nLocation: http://" + target_host
                + b"/profile\r\nSet-Cookie: session=redirect\r\nContent-Length: 0\r\n\r\n"
            )

            async def source(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
                await reply(reader, writer, redirect)

            async with await asyncio.start_server(source, "127.0.0.1", 0) as server:
                url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/profile"
                response = await transport.async_get(url, timeout=3, headers={
                    "Authorization": "test", "Cookie": "session=source", "Host": "example.test",
                    "Proxy-Authorization": "test", "X-Test": "kept",
                })
                assert response.status == 200
        first, second = received
        assert b"\r\ncookie: session=source" in first and b"\r\nauthorization: test" in first
        assert b"\r\nhost: " + target_host in second and b"\r\nx-test: kept" in second
        assert not any(
            name in second for name in (b"\r\ncookie:", b"-authorization:", b"\r\nauthorization:")
        )

    with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
        runner.run(scenario())


def test_listing_accepts_empty_terminal_payload_without_status_code() -> None:
    listing = tiktok.Listing(datetime.now(UTC), limit=3)

    assert listing.add("0", {"hasMore": False, "cursor": "0"})
    assert listing.settled and listing.candidate_count == 0


@pytest.mark.parametrize("connect", [False, True], ids=["truncated-body", "https-connect"])
async def test_incomplete_rate_limited_transfer_keeps_status_and_retry_after(connect: bool) -> None:
    request_lines = []

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        request = await reader.readuntil(b"\r\n\r\n")
        request_lines.append(request.split(b"\r\n", 1)[0])
        writer.write(
            b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 73\r\nContent-Length: 100\r\n\r\n"
            b"x"
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    async with await asyncio.start_server(serve, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        endpoint = f"http://127.0.0.1:{port}"
        url = "https://www.tiktok.com/@alice" if connect else f"{endpoint}/listing"
        async with transport.HttpSession(endpoint if connect else None) as session:
            with pytest.raises(transport.HttpStatusError, match="429") as caught:
                await session.get(url, headers={}, timeout=2, step="作品列表")

    assert request_lines == [
        b"CONNECT www.tiktok.com:443 HTTP/1.1" if connect else b"GET /listing HTTP/1.1"
    ]
    assert (caught.value.status, caught.value.retry_after) == (429, "73")
    cause = caught.value.__cause__
    assert isinstance(cause, CurlError)
    assert cause.code == (CurlECode.COULDNT_CONNECT if connect else CurlECode.PARTIAL_FILE)


async def test_curl_connect_429_is_classified_even_without_a_header_callback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    get = AsyncMock(
        side_effect=CurlError("CONNECT tunnel failed, response 429", CurlECode.COULDNT_CONNECT)
    )
    monkeypatch.setattr(transport.HttpSession, "_client", lambda _: SimpleNamespace(get=get))
    async with transport.HttpSession() as session:
        with pytest.raises(transport.HttpStatusError) as caught:
            await session.get("https://www.tiktok.com/", headers={})
    assert (caught.value.status, caught.value.retry_after) == (429, None)


@pytest.mark.parametrize("before_close", [False, True], ids=["during-close", "before-close-starts"])
async def test_cancelled_pool_eviction_finishes_closing_owned_multi_handles(
    monkeypatch: pytest.MonkeyPatch, before_close: bool
) -> None:
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(transport, "time", SimpleNamespace(monotonic=lambda: clock.now))
    pool = transport.HttpSessionPool(idle_ttl=1)
    evicted = await pool.get(None)
    multi = evicted._client().acurl
    scheduled = asyncio.get_running_loop().call_later(60, lambda: None)
    multi._timer = scheduled
    close = multi.close
    closing, allow_close = asyncio.Event(), asyncio.Event()

    async def delayed_close() -> None:
        closing.set()
        await allow_close.wait()
        await close()

    monkeypatch.setattr(multi, "close", delayed_close)
    clock.now = 2
    eviction = asyncio.create_task(pool.get("http://127.0.0.1:8080"))
    try:
        if before_close:
            asyncio.get_running_loop().call_soon(eviction.cancel)
        await asyncio.wait_for(closing.wait(), 1)
        if not before_close:
            eviction.cancel()
        await asyncio.sleep(0)
    finally:
        allow_close.set()
        with pytest.raises(asyncio.CancelledError):
            await eviction
        await pool.close()

    assert multi._curlm is None
    assert multi._timeout_checker.done()
    assert scheduled.cancelled()


def test_tiktok_client_imports_without_scheduler_or_identities() -> None:
    subprocess.run(
        [sys.executable, "-c", """
import sys
import video_crawler.tiktok_client
assert 'video_crawler.scheduler' not in sys.modules
assert 'video_crawler.identities' not in sys.modules
"""],
        check=True,
        capture_output=True,
    )

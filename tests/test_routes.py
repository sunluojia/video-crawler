import asyncio
from base64 import b64encode
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from urllib.parse import urlsplit

import httpx
import pytest

from video_crawler import routes
from video_crawler.api import control_api
from video_crawler.scheduler import CRAWL, Scheduler
from video_crawler.settings import Settings


async def test_proxy_traffic_counts_only_relay_payload_per_released_lease(monkeypatch, caplog):
    monkeypatch.setattr(routes, "_proxy_traffic", {})
    caplog.set_level("INFO", logger=routes.__name__)
    sent = b"\x00client\xff" * 20000
    received = b"\x01upstream\x00" * 8000
    connected = []
    finished = asyncio.Queue()
    user, password = "relay-user", "relay-password"
    auth = b64encode(f"{user}:{password}".encode())

    async def upstream(reader, writer):
        try:
            connected.append(await reader.readuntil(b"\r\n\r\n"))
            writer.write(b"HTTP/1.1 200 OK\r\n\r\n")
            assert await reader.readexactly(len(sent)) == sent
            writer.write(received)
            await writer.drain()
            if extra := await reader.read(1):
                writer.write(extra)
                await writer.drain()
                assert await reader.read() == b""
        finally:
            writer.close()
            await writer.wait_closed()
            finished.put_nowait(None)

    token = "t" * 16
    settings = Settings(service_token=token)
    scheduler = Scheduler(settings)
    await scheduler._http.aclose()
    sequence = iter(("first", "second", "third"))
    server = await asyncio.start_server(upstream, "127.0.0.1", 0)

    def grant(request):
        if request.url.path.endswith("/release"):
            return httpx.Response(204)
        lease_id = next(sequence)
        return httpx.Response(
            200,
            json={
                "lease": {
                    "lease_id": lease_id,
                    "line": "proxy:5",
                    "route": {
                        "kind": "proxy",
                        "protocol": "http",
                        "dynamic": lease_id == "first",
                        "host": "127.0.0.1",
                        "port": server.sockets[0].getsockname()[1],
                        "username": user,
                        "password": password,
                    },
                }
            },
        )

    async def exchange(proxy):
        address = urlsplit(proxy["server"])
        reader, writer = await asyncio.open_connection(address.hostname, address.port)
        writer.write(b"CONNECT example.test:443 HTTP/1.1\r\n\r\n")
        assert b"200" in await reader.readuntil(b"\r\n\r\n")
        writer.write(sent)
        await writer.drain()
        assert await reader.readexactly(len(received)) == received
        return reader, writer

    async with (
        server,
        asyncio.timeout(6),
        httpx.AsyncClient(
            base_url=settings.scheduler_url, transport=httpx.MockTransport(grant)
        ) as scheduler_http,
    ):
        scheduler._http = scheduler_http
        first = await scheduler.lease(CRAWL, "crawl-task", purpose="crawl_creator")
        assert first.dynamic is True
        relay_route = first.route.copy()
        async with routes.browser_proxy(relay_route) as proxy:
            clients = [await exchange(proxy) for _ in range(2)]
            assert routes.proxy_traffic()["crawl_creator.dynamic"] == {
                "tx_bytes": len(sent) * 2,
                "rx_bytes": len(received) * 2,
                "total_bytes": (len(sent) + len(received)) * 2,
                "leases": 1,
            }
            # The same listener can already have a tunnel owned by the next lease.
            second = await scheduler.lease(CRAWL, "another-crawl-task", purpose="crawl_creator")
            relay_route["_traffic"] = second.route["_traffic"]
            reader, writer = await exchange(proxy)
            await scheduler.release(first, "normal")
            for first_reader, first_writer in clients:
                assert await first_reader.read() == b""
                first_writer.close()
                await first_writer.wait_closed()
            writer.write(b"?")
            await writer.drain()
            assert await reader.readexactly(1) == b"?"

            warm = await scheduler.lease(CRAWL, purpose="warm")
            async with routes.browser_proxy(warm.route) as warm_proxy:
                warm_reader, warm_writer = await exchange(warm_proxy)
                await scheduler.release(second, "normal")
                await scheduler.release(second, "normal")
                assert await reader.read() == b""
                writer.close()
                await writer.wait_closed()
                warm_writer.write(b"!")
                await warm_writer.drain()
                assert await warm_reader.readexactly(1) == b"!"
                await scheduler.release(warm, "normal")
                assert await warm_reader.read() == b""
                warm_writer.close()
                await warm_writer.wait_closed()

        for _ in range(4):
            await finished.get()

    runner = SimpleNamespace(busy=Mock(return_value=0), paused_until=0, paused_batches=set())
    pool = SimpleNamespace(summary=Mock(return_value={}))
    async with httpx.AsyncClient(
        base_url="http://test",
        transport=httpx.ASGITransport(control_api(token, runner, pool, scheduler)),
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        status = (await client.get("/api/status")).json()

    assert len(connected) == 4
    assert all(b"Proxy-Authorization: Basic " + auth in request for request in connected)
    def totals(tx, rx):
        return {"tx_bytes": tx, "rx_bytes": rx, "total_bytes": tx + rx, "leases": 1}

    assert status["proxy_traffic"] == {
        "crawl_creator.dynamic": totals(len(sent) * 2, len(received) * 2),
        "crawl_creator.static": totals(len(sent) + 1, len(received) + 1),
        "warm.static": totals(len(sent) + 1, len(received) + 1),
    }
    messages = [record.message for record in caplog.records if record.name == routes.__name__]
    assert messages == [
        "proxy_traffic line_id=proxy:5 purpose=crawl_creator dynamic=True "
        f"tx_bytes={len(sent) * 2} rx_bytes={len(received) * 2} "
        f"total_bytes={(len(sent) + len(received)) * 2}",
        "proxy_traffic line_id=proxy:5 purpose=crawl_creator dynamic=False "
        f"tx_bytes={len(sent) + 1} rx_bytes={len(received) + 1} "
        f"total_bytes={len(sent) + len(received) + 2}",
        f"proxy_traffic line_id=proxy:5 purpose=warm dynamic=False tx_bytes={len(sent) + 1} "
        f"rx_bytes={len(received) + 1} total_bytes={len(sent) + len(received) + 2}",
    ]
    assert user not in caplog.text and password not in caplog.text


@pytest.mark.parametrize("protocol", ["http", "socks5"])
async def test_plain_http_proxy_forwards_and_counts_request_and_response(monkeypatch, protocol):
    monkeypatch.setattr(routes, "_proxy_traffic", {})
    response = (
        b"HTTP/1.1 100 Continue\r\n\r\n"
        b"HTTP/1.1 201 Created\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
    )
    upstream_request = asyncio.Queue()

    async def upstream(reader, writer):
        try:
            if protocol == "socks5":
                assert await reader.readexactly(3) == b"\x05\x01\x02"
                writer.write(b"\x05\x02")
                assert await reader.readexactly(7) == b"\x01\x02me\x02pw"
                writer.write(b"\x01\x00")
                assert await reader.readexactly(5) == b"\x05\x01\x00\x03\x0c"
                assert await reader.readexactly(14) == b"example.test\x00\x50"
                writer.write(b"\x05\x00\x00\x01\x7f\x00\x00\x01\x00\x50")
                await writer.drain()
            headers = await reader.readuntil(b"\r\n\r\n")
            interim, _, final = response.partition(b"\r\n\r\n")
            writer.write(interim + b"\r\n\r\n")
            await writer.drain()
            upstream_request.put_nowait(headers + await reader.readexactly(4))
            writer.write(final)
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    server = await asyncio.start_server(upstream, "127.0.0.1", 0)
    traffic = routes.RelayTraffic("proxy:test", "crawl", dynamic=True)
    config = {
        "kind": "proxy",
        "protocol": protocol,
        "host": "127.0.0.1",
        "port": server.sockets[0].getsockname()[1],
        "username": "me",
        "password": "pw",
        "_traffic": traffic,
    }
    async with server, asyncio.timeout(4), routes.browser_proxy(config) as proxy:
        relay = urlsplit(proxy["server"])
        reader, writer = await asyncio.open_connection(relay.hostname, relay.port)
        try:
            writer.write(
                b"POST http://example.test/path?q=1 HTTP/1.1\r\nHost: example.test\r\n"
                b"Proxy-Authorization: Basic client-supplied\r\n"
                b"Proxy-Connection: keep-alive\r\nExpect: 100-continue\r\nContent-Length: 4\r\n\r\n"
            )
            await writer.drain()
            interim = await reader.readuntil(b"\r\n\r\n")
            assert interim == b"HTTP/1.1 100 Continue\r\n\r\n"
            writer.write(b"data")
            await writer.drain()
            assert interim + await reader.read() == response
        finally:
            writer.close()
            await writer.wait_closed()

    observed = upstream_request.get_nowait()
    if protocol == "socks5":
        assert observed.startswith(b"POST /path?q=1 HTTP/1.1\r\n")
        assert b"Proxy-Authorization:" not in observed
    else:
        assert observed.startswith(b"POST http://example.test/path?q=1 HTTP/1.1\r\n")
        assert b"Proxy-Authorization: Basic " + b64encode(b"me:pw") in observed
    assert b"client-supplied" not in observed and b"Proxy-Connection:" not in observed
    assert b"\r\nConnection: close\r\n" in observed
    assert observed.endswith(b"\r\n\r\ndata")
    assert (traffic.tx_bytes, traffic.rx_bytes) == (len(observed), len(response))


@pytest.mark.parametrize("outgoing", [True, False])
async def test_proxy_does_not_count_bytes_when_drain_fails(monkeypatch, outgoing):
    monkeypatch.setattr(routes, "_proxy_traffic", {})
    traffic = routes.RelayTraffic("proxy:test", "crawl", dynamic=False)
    traffic.start()
    reader = Mock(read=AsyncMock(side_effect=[b"ok", b"lost"]))
    writer = Mock(
        is_closing=Mock(return_value=False),
        drain=AsyncMock(side_effect=[None, ConnectionResetError()]),
    )
    await routes._pipe(reader, writer, traffic, outgoing=outgoing)
    writer.write.assert_called_with(b"lost")
    assert (traffic.tx_bytes, traffic.rx_bytes) == ((2, 0) if outgoing else (0, 2))

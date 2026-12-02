"""调度中心给的线路怎么连。

HTTP 请求（curl_cffi、httpx）直接连代理，域名交给代理解析（socks5h）。浏览器不能直接用带口令的代理：
带口令的 HTTP 代理报 ERR_INVALID_AUTH_CREDENTIALS，带口令的 SOCKS5 报 ERR_NO_SUPPORTED_PROXIES。
所以浏览器每次启动时在本机开一个无口令的转发口，端口由系统分配，浏览器关了就关掉。
"""

import asyncio
import contextlib
import logging
from base64 import b64encode
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from urllib.parse import SplitResult, quote, unquote, urlsplit

from video_crawler.errors import Retry

log = logging.getLogger(__name__)
_proxy_traffic: dict[str, dict[str, int]] = {}


def proxy_traffic() -> dict[str, dict[str, int]]:
    return {purpose: totals.copy() for purpose, totals in _proxy_traffic.items()}


@dataclass
class RelayTraffic:
    line: str
    purpose: str
    dynamic: bool
    closed: bool = False
    auth_failed: bool = False
    tx_bytes: int = 0
    rx_bytes: int = 0
    connections: set[asyncio.Task] = field(default_factory=set)
    _totals: dict[str, int] | None = field(default=None, init=False, repr=False)

    def start(self) -> None:
        if self._totals is None:
            mode = "dynamic" if self.dynamic else "static"
            self._totals = _proxy_traffic.setdefault(
                f"{self.purpose}.{mode}",
                {"tx_bytes": 0, "rx_bytes": 0, "total_bytes": 0, "leases": 0},
            )
            self._totals["leases"] += 1

    def forwarded(self, size: int, *, outgoing: bool) -> None:
        assert self._totals is not None
        if outgoing:
            self.tx_bytes += size
            self._totals["tx_bytes"] += size
        else:
            self.rx_bytes += size
            self._totals["rx_bytes"] += size
        self._totals["total_bytes"] += size

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        for task in self.connections:
            task.cancel()
        if self._totals is None:
            return
        log.info(
            "proxy_traffic line_id=%s purpose=%s dynamic=%s tx_bytes=%s rx_bytes=%s total_bytes=%s",
            self.line,
            self.purpose,
            self.dynamic,
            self.tx_bytes,
            self.rx_bytes,
            self.tx_bytes + self.rx_bytes,
        )


async def proxy_url(route: dict) -> str | None:
    """HTTP 客户端用的代理地址；直连返回 None。"""
    if route["kind"] == "direct":
        return None
    host = route.get("host") or "127.0.0.1"  # 本机端口没有主机
    protocol = route.get("protocol") or "auto"
    if protocol == "ssh":
        raise Retry("爬取程序暂不支持 SSH 代理")
    if protocol == "auto":  # 本机端口不写协议：先问一句 SOCKS5，不回应就按 HTTP
        protocol = "socks5" if await socks5_answers(host, route["port"]) else "http"
    scheme = "socks5h" if protocol == "socks5" else protocol
    auth = (
        f"{quote(route['username'], safe='')}:{quote(route['password'], safe='')}@"
        if route.get("username")
        else ""
    )
    netloc = f"[{host}]" if ":" in host else host
    return f"{scheme}://{auth}{netloc}:{route['port']}"


async def socks5_answers(host: str, port: int) -> bool:
    """发 SOCKS5 问候，几秒内按 SOCKS5 回应才算。"""
    try:
        async with asyncio.timeout(5):
            reader, writer = await asyncio.open_connection(host, port)
            writer.write(b"\x05\x02\x00\x02")
            answer = await reader.read(2)
            writer.close()
    except (OSError, TimeoutError):
        return False
    return answer[:1] == b"\x05"


async def proxy_reachable(route: dict) -> bool:
    """复查代理端口能否连接。直连没有代理端口。"""
    if route["kind"] == "direct":
        return True
    try:
        async with asyncio.timeout(5):
            _, writer = await asyncio.open_connection(
                route.get("host") or "127.0.0.1", route["port"]
            )
            writer.close()
    except (OSError, TimeoutError):
        return False
    return True


@asynccontextmanager
async def browser_proxy(route: dict) -> AsyncIterator[dict | None]:
    """浏览器用的代理设置；带口令的代理先在本机开一个无口令的转发口。"""
    url = await proxy_url(route)
    upstream = urlsplit(url or "")
    if not url or not upstream.username:
        yield url and {"server": url.replace("socks5h://", "socks5://", 1)}
        return
    # 每条连接的任务自己存着：浏览器先断开后 asyncio 就不再引用它，还在等上游的会被当垃圾回收
    connections: set[asyncio.Task] = set()

    def accept(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        # A hot Chrome can reuse the listener, but each tunnel belongs to its current lease.
        traffic: RelayTraffic | None = route.get("_traffic")
        if traffic is not None and traffic.closed:
            writer.close()
            return
        task = asyncio.create_task(_forward(upstream, reader, writer, traffic))
        connections.add(task)
        if traffic is not None:
            traffic.start()
            traffic.connections.add(task)

        def finished(job: asyncio.Task) -> None:
            connections.discard(job)
            if traffic is not None:
                traffic.connections.discard(job)
            writer.close()

        task.add_done_callback(finished)

    server = await asyncio.start_server(accept, "127.0.0.1", 0)
    if (traffic := route.get("_traffic")) is not None:
        traffic.start()
    try:
        yield {"server": f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"}
    finally:
        server.close()
        for task in connections:
            task.cancel()
        await asyncio.gather(*connections, return_exceptions=True)


class _ProxyAuthFailed(ConnectionError):
    pass


async def _forward(
    upstream: SplitResult,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    traffic: RelayTraffic | None,
) -> None:
    """Relay CONNECT tunnels and single plain HTTP proxy exchanges."""
    socks = upstream.scheme.startswith("socks5")
    with contextlib.closing(writer), contextlib.suppress(OSError):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            request_line, *headers = head[:-4].split(b"\r\n")
            method, target, version = request_line.split(b" ", 2)
            if method == b"CONNECT":
                host, _, port = target.decode().rpartition(":")
                remote_reader, remote_writer = await _dial(upstream, host.strip("[]"), int(port))
                request = None
            else:
                url = urlsplit(target)
                if url.scheme != b"http" or url.hostname is None:
                    raise ValueError("Expected an absolute HTTP proxy request target")
                if socks:
                    target = url.path or b"/"
                    if url.query:
                        target += b"?" + url.query
                headers = [
                    header
                    for header in headers
                    if header.partition(b":")[0].strip().lower()
                    not in (b"proxy-authorization", b"proxy-connection", b"connection")
                ]
                headers.append(b"Connection: close")
                if not socks:
                    headers.append(_proxy_authorization(upstream))
                request = b"\r\n".join([b" ".join((method, target, version)), *headers, b"", b""])
                if socks:
                    remote_reader, remote_writer = await _dial(
                        upstream, url.hostname.decode(), url.port or 80
                    )
                else:
                    remote_reader, remote_writer = await _open_upstream(upstream)
        except _ProxyAuthFailed:
            if traffic is not None:
                traffic.auth_failed = True
            writer.write(b"HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
            return
        except (OSError, ValueError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            writer.write(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
            return
        with contextlib.closing(remote_writer):
            if request is None:
                writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                await writer.drain()
                response = _pipe(remote_reader, writer, traffic, outgoing=False)
            else:
                await _write(remote_writer, request, traffic, outgoing=True)
                response = _http_response(remote_reader, writer, traffic, proxy=not socks)
            await asyncio.gather(_pipe(reader, remote_writer, traffic, outgoing=True), response)


async def _open_upstream(
    upstream: SplitResult,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    return await asyncio.open_connection(
        upstream.hostname, upstream.port, ssl=upstream.scheme == "https" or None
    )


async def _dial(upstream: SplitResult, host: str, port: int):
    """经带口令的上游代理连到目标；握手没成（包括被取消）就关掉这条上游连接。"""
    reader, writer = await _open_upstream(upstream)
    try:
        await _handshake(upstream, host, port, reader, writer)
    except BaseException:
        writer.close()
        raise
    return reader, writer


async def _handshake(
    upstream: SplitResult,
    host: str,
    port: int,
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
) -> None:
    if upstream.scheme.startswith("socks5"):
        user, password = unquote(upstream.username or ""), unquote(upstream.password or "")
        writer.write(b"\x05\x01\x02")
        if (await reader.readexactly(2))[1] != 2:
            raise ConnectionError("SOCKS5 代理不接受口令认证")
        name, secret = user.encode(), password.encode()
        writer.write(bytes([1, len(name)]) + name + bytes([len(secret)]) + secret)
        if (await reader.readexactly(2))[1] != 0:
            raise ConnectionError("SOCKS5 认证失败")
        target = host.encode()
        writer.write(b"\x05\x01\x00\x03" + bytes([len(target)]) + target + port.to_bytes(2, "big"))
        reply = await reader.readexactly(4)
        if reply[1] != 0:
            raise ConnectionError(f"SOCKS5 连接目标失败（{reply[1]}）")
        length = {1: 4, 4: 16}.get(reply[3]) or (await reader.readexactly(1))[0]
        await reader.readexactly(length + 2)
        return
    authority = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"
    writer.write(
        f"CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n".encode()
        + _proxy_authorization(upstream)
        + b"\r\n\r\n"
    )
    await writer.drain()
    head = await reader.readuntil(b"\r\n\r\n")
    status = _http_status(head)
    if status == 407:
        raise _ProxyAuthFailed
    if status != 200:
        raise ConnectionError(head.split(b"\r\n", 1)[0].decode(errors="replace"))


def _proxy_authorization(upstream: SplitResult) -> bytes:
    user, password = unquote(upstream.username or ""), unquote(upstream.password or "")
    token = b64encode(f"{user}:{password}".encode())
    return b"Proxy-Authorization: Basic " + token


def _http_status(head: bytes) -> int:
    _, status, *_ = head.split(b"\r\n", 1)[0].split(maxsplit=2)
    return int(status)


async def _http_response(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    traffic: RelayTraffic | None,
    *,
    proxy: bool,
) -> None:
    with contextlib.closing(writer), contextlib.suppress(
        OSError, ValueError, asyncio.IncompleteReadError, asyncio.LimitOverrunError
    ):
        while True:
            head = await reader.readuntil(b"\r\n\r\n")
            status = _http_status(head)
            if status == 407 and proxy and traffic is not None:
                traffic.auth_failed = True
            await _write(writer, head, traffic, outgoing=False)
            if status >= 200 or status == 101:
                break
        await _pipe(reader, writer, traffic, outgoing=False)


async def _write(
    writer: asyncio.StreamWriter,
    chunk: bytes,
    traffic: RelayTraffic | None,
    *,
    outgoing: bool,
) -> None:
    writer.write(chunk)
    await writer.drain()
    if traffic is not None:
        traffic.forwarded(len(chunk), outgoing=outgoing)


async def _pipe(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    traffic: RelayTraffic | None,
    *,
    outgoing: bool,
) -> None:
    with contextlib.closing(writer), contextlib.suppress(OSError):
        while chunk := await reader.read(65536):
            if writer.is_closing() or (traffic is not None and traffic.closed):
                break
            await _write(writer, chunk, traffic, outgoing=outgoing)

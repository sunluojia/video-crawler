"""按需启动本机 Chrome：达人采集可复用同一身份和线路的上下文。

用 patchright（去掉自动化痕迹的 Playwright），按它推荐的方式启动：本机 Chrome、有界面、
不改窗口大小。patchright 出问题时可以换回原版 Playwright，接口相同。
"""

import asyncio
import json
import logging
import os
import re
import select
import shutil
import signal
import socket
import sys
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, ExitStack, asynccontextmanager, suppress
from dataclasses import dataclass
from hashlib import sha256
from math import ceil
from operator import itemgetter
from pathlib import Path
from time import monotonic
from typing import Literal
from urllib.parse import urljoin

from patchright._impl._errors import TargetClosedError
from patchright.async_api import BrowserContext, Page, Playwright, Route, async_playwright
from patchright.async_api import Error as BrowserError

from video_crawler import tiktok
from video_crawler.routes import browser_proxy
from video_crawler.settings import (
    BLOCKED_RESOURCE_TYPES,
    BROWSER_CONTEXT_IDLE_TTL_SECONDS,
    BROWSER_CONTEXT_MAX_USES,
    BlockableResource,
)

log = logging.getLogger(__name__)
BLANK = "about:blank"
_PROC = Path("/proc")
_PROFILE_EXIT_TIMEOUT = 2.0


class BrowserLaunchError(BrowserError):
    """Chrome failed locally before handing off a page."""

    proxy_probed = False


def _profile_lock(profile: Path) -> str | None:
    with suppress(FileNotFoundError):
        return os.readlink(profile / "SingletonLock")
    return None


def _uses_chrome_profile(process: Path, profile: bytes) -> bool:
    with suppress(FileNotFoundError, ProcessLookupError):
        args = (process / "cmdline").read_bytes().split(b"\0")[1:]
        if b"--user-data-dir=" + profile in args:
            executable = Path(os.readlink(process / "exe")).name.removesuffix(" (deleted)")
            return executable in {"chrome", "chromium", "chromium-browser"}
    return False


def _process_stat(process: Path) -> list[bytes]:
    # comm is parenthesized and can contain spaces or a closing parenthesis.
    return (process / "stat").read_bytes().rpartition(b") ")[2].split()


def _profile_processes(profile: bytes, owner: str) -> dict[str, bytes]:
    matching = {}
    for stat in _PROC.glob("[0-9]*/stat"):
        process = stat.parent
        try:
            fields = _process_stat(process)
            if _uses_chrome_profile(process, profile):
                matching[process.name] = fields[19]  # starttime, to detect PID reuse
        except (FileNotFoundError, ProcessLookupError):
            continue
        except PermissionError:
            if process.name == owner:
                raise
    return matching


def _terminate_profile_processes(pids: dict[str, bytes], profile: bytes) -> None:
    poll = select.poll()
    with ExitStack() as handles:
        remaining = set()
        for pid, started in pids.items():
            with suppress(FileNotFoundError, ProcessLookupError):
                fd = os.pidfd_open(int(pid))
                handles.callback(os.close, fd)
                process = _PROC / pid
                if _process_stat(process)[19] == started and _uses_chrome_profile(process, profile):
                    poll.register(fd, select.POLLIN)
                    remaining.add(fd)
        for signum in (signal.SIGTERM, signal.SIGKILL):
            for fd in remaining:
                with suppress(ProcessLookupError):
                    signal.pidfd_send_signal(fd, signum)
            deadline = monotonic() + _PROFILE_EXIT_TIMEOUT
            while remaining:
                for fd, _ in poll.poll(max(0, ceil((deadline - monotonic()) * 1000))):
                    poll.unregister(fd)
                    remaining.remove(fd)
                if monotonic() >= deadline:
                    break
        if remaining:
            raise OSError("Chrome did not exit after SIGKILL")


def _clean_profile(profile: Path, *, mode: Literal["launch", "close", "verify"]) -> None:
    lock = _profile_lock(profile)
    host, _, pid = (lock or "").rpartition("-")
    owner = pid if host == socket.gethostname() else ""
    profile_arg = os.fsencode(profile)
    for sweep in range(3):  # At most two termination passes, then verify again.
        matching = _profile_processes(profile_arg, owner)
        if _profile_lock(profile) not in (None, lock):
            raise OSError("Chrome profile lock changed during cleanup")
        if not matching:
            break
        if sweep == 2 or (mode != "close" and owner in matching):
            raise OSError("Chrome profile is still in use")
        _terminate_profile_processes(matching, profile_arg)
    for name in ("SingletonCookie", "SingletonSocket", "SingletonLock"):
        (profile / name).unlink(missing_ok=True)


def _route_retired(error: BrowserError) -> bool:
    message = error.message
    return (
        isinstance(error, TargetClosedError)
        or "Route is already handled!" in message
        or "Target page, context or browser has been closed" in message
    )


async def _finish_route(route: Route, *, blocked: bool) -> None:
    try:
        await (route.abort() if blocked else route.continue_())
        return
    except BrowserError as error:
        if not _route_retired(error):
            raise
    # Unrouting can settle the driver route first. Finish the Python callback's handling future.
    try:
        await route.fallback()
    except BrowserError as error:
        if not _route_retired(error):
            raise


def _route_key(route: dict, line: str) -> tuple[str, bytes]:
    config = {key: value for key, value in route.items() if key != "_traffic"}
    return line, sha256(json.dumps(config, sort_keys=True).encode()).digest()


@dataclass
class Session:
    """浏览器会话里取出来的东西，只放在内存里。"""

    cookies: dict[str, str]
    user_agent: str
    browser: str
    """Chrome 主版本。token 只对签发它的浏览器有效，版本变了身份要重建。"""

    @property
    def token(self) -> str | None:
        return self.cookies.get("tt_chain_token")


@dataclass
class _HotContext:
    context: BrowserContext
    blank: Page
    resources: AsyncExitStack
    route_key: tuple[str, bytes]
    relay_route: dict
    uses: int = 0
    failed: bool = False
    idle_timer: asyncio.TimerHandle | None = None
    closing: asyncio.Task[None] | None = None

    def cancel_idle_timer(self) -> None:
        if self.idle_timer is not None:
            self.idle_timer.cancel()
            self.idle_timer = None

    @property
    def healthy(self) -> bool:
        return (
            not self.failed
            and self.closing is None
            and not self.context.is_closed()
            and not self.blank.is_closed()
            and self.blank.url == BLANK
        )


class Browsers:
    def __init__(
        self,
        channel: str,
        warm_headless: bool = False,
        *,
        block_nonessential_resources: bool = True,
        blocked_resource_types: tuple[BlockableResource, ...] = BLOCKED_RESOURCE_TYPES,
        reuse_browser_context: bool = True,
        browser_context_max_uses: int = BROWSER_CONTEXT_MAX_USES,
        browser_context_idle_ttl_seconds: float = BROWSER_CONTEXT_IDLE_TTL_SECONDS,
    ) -> None:
        self._channel = channel
        self._blocked_resource_types = frozenset(
            blocked_resource_types if block_nonessential_resources else ()
        )
        self.limit = 0
        """采集并发加预热并发，随心跳调整；为 0 时关闭空闲 Chrome。"""
        self._open = 0
        self._changed = asyncio.Event()
        self._stopping = False
        self._reuse_context = reuse_browser_context
        self._max_uses = browser_context_max_uses
        self._idle_ttl = browser_context_idle_ttl_seconds
        # 资料目录对应身份。采集、预热和取链都按目录互斥，切换代理时也一样。
        self._borrowed: set[Path] = set()
        self._unreleased: set[Path] = set()
        self._recheck_lock = asyncio.Lock()
        self._hot: dict[Path, _HotContext] = {}
        self._crawl_blocked: dict[Page, int] = {}
        self._warm_headless = warm_headless
        """预热（只拿 Cookie）可以用无头：实测 5.6–7.9 秒就能拿到 tt_chain_token。
        采集作品必须保留有界面：同一个资料目录、同一条线路，无头拿作品接口返回 403，
        有界面返回 200（可能空正文）。两者不能混用。"""
        self._playwright: Playwright | None = None

    async def start(self) -> None:
        self._playwright = await async_playwright().start()
        self._stopping = False

    async def stop(self) -> None:
        self._stopping = True
        self._changed.set()
        try:
            await asyncio.gather(*(self._close_hot(key, hot) for key, hot in self._hot.items()))
        finally:
            if self._playwright is not None:
                await self._playwright.stop()
                self._playwright = None

    async def resize(self, limit: int) -> None:
        self.limit = limit
        excess = self._occupied - self._closing_count() - limit
        if excess > 0:
            for key, hot in self._oldest_idle()[:excess]:
                self._close_hot(key, hot)
        self._changed.set()

    async def _wait_for_change(self) -> None:
        # 池状态只在事件循环线程修改。清除通知前的状态检查与下面等待之间没有挂起点。
        if self._stopping:
            raise BrowserError("浏览器正在停止")
        self._changed.clear()
        await self._changed.wait()

    def _oldest_idle(self) -> list[tuple[Path, _HotContext]]:
        idle = [
            (timer.when(), key, hot)
            for key, hot in self._hot.items()
            if (timer := hot.idle_timer) is not None
        ]
        return [(key, hot) for _, key, hot in sorted(idle, key=itemgetter(0))]

    def _closing_count(self) -> int:
        return sum(hot.closing is not None for hot in self._hot.values())

    @property
    def _occupied(self) -> int:
        return self._open + len(self._unreleased)

    @asynccontextmanager
    async def _slot(self) -> AsyncIterator[None]:
        """空闲 Chrome 也占槽；有新的使用者时，先腾出最久未用的槽位。"""
        # 即使停了采集和预热，已领任务仍需要一个槽完成下载取链等操作。
        while not self._stopping and self._occupied >= (limit := max(1, self.limit)):
            if self._unreleased:
                await self._recheck_profiles()
                if self._stopping or self._occupied < (limit := max(1, self.limit)):
                    continue
            if self._occupied - self._closing_count() >= limit and (idle := self._oldest_idle()):
                self._close_hot(*idle[0])
            with suppress(TimeoutError):
                async with asyncio.timeout(_PROFILE_EXIT_TIMEOUT if self._unreleased else None):
                    await self._wait_for_change()
        if self._stopping:
            raise BrowserError("浏览器正在停止")
        self._open += 1
        try:
            yield
        finally:
            self._open -= 1
            self._changed.set()

    @asynccontextmanager
    async def _reserve(self, profile: Path) -> AsyncIterator[tuple[Path, _HotContext | None]]:
        key = profile.resolve()
        hot = self._hot.get(key)
        while key in self._borrowed or (hot is not None and hot.closing is not None):
            await self._wait_for_change()
            hot = self._hot.get(key)
        if self._stopping:
            raise BrowserError("浏览器正在停止")
        self._borrowed.add(key)
        if hot is not None and (timer := hot.idle_timer) is not None:
            if timer.when() <= asyncio.get_running_loop().time():
                hot.failed = True
            hot.cancel_idle_timer()
        try:
            yield key, hot
        finally:
            self._borrowed.remove(key)
            self._changed.set()

    def invalidate(self, profile: Path) -> None:
        """会话要重新预热时淘汰采集 Chrome；正在使用的等归还再关。"""
        if self._hot and (hot := self._hot.get(key := profile.resolve())) is not None:
            hot.failed = True
            if hot.idle_timer is not None:
                self._close_hot(key, hot)

    def hot_profiles_for(self, route: dict, *, line: str) -> set[Path]:
        """返回当前空闲、健康且已绑定到同一线路和代理配置的热上下文资料目录。"""
        if not self._reuse_context or not self._hot:
            return set()
        route_key = _route_key(route, line)
        now = asyncio.get_running_loop().time()
        return {
            key
            for key, hot in self._hot.items()
            if key not in self._borrowed
            and hot.healthy
            and hot.route_key == route_key
            and (hot.idle_timer is None or hot.idle_timer.when() > now)
        }

    def _close_hot(self, key: Path, hot: _HotContext) -> asyncio.Task[None]:
        if hot.closing is None:
            hot.cancel_idle_timer()
            hot.closing = asyncio.create_task(self._dispose_hot(key, hot))
        return hot.closing

    async def _dispose_hot(self, key: Path, hot: _HotContext) -> None:
        try:
            await hot.resources.aclose()
        except (BrowserError, OSError) as error:
            log.warning("crawl_context_close_failed error=%s", error)
        finally:
            del self._hot[key]
            self._changed.set()

    async def _headless_agent(self) -> str:
        """无头时 Chrome 的 UA 带 HeadlessChrome，换成正常写法；版本和系统取本机 Chrome 的，
        这样预热和有界面采集时的 UA 一致，Chrome 升级后也跟着变。"""
        browser = await self._playwright.chromium.launch(channel=self._channel, headless=True)
        try:
            page = await browser.new_page()
            return (await page.evaluate("navigator.userAgent")).replace("HeadlessChrome", "Chrome")
        finally:
            await browser.close()

    async def _recheck_profiles(self) -> None:
        async with self._recheck_lock:
            for profile in tuple(self._unreleased):
                with suppress(OSError):
                    await self._check_profile(profile, mode="verify")
                    self._unreleased.remove(profile)
                    self._changed.set()

    async def _check_profile(
        self, profile: Path, *, mode: Literal["launch", "close", "verify"]
    ) -> None:
        # Finish any in-flight singleton cleanup before the caller releases the profile.
        check = asyncio.create_task(asyncio.to_thread(_clean_profile, profile, mode=mode))
        try:
            await asyncio.shield(check)
        except asyncio.CancelledError:
            await asyncio.gather(check, return_exceptions=True)
            raise

    async def _launch_context(self, profile: Path, **options) -> BrowserContext:
        if sys.platform == "linux":
            try:
                await self._check_profile(profile, mode="launch")
            except OSError as error:
                raise BrowserLaunchError(f"无法准备 Chrome 资料目录 {profile}：{error}") from error
        try:
            return await self._playwright.chromium.launch_persistent_context(
                str(profile), **options
            )
        except BrowserError as error:
            message = error.message.lower()
            if "net::err_" not in message and any(
                marker in message
                for marker in (
                    "profile is already in use",
                    "executable doesn't exist",
                    f"chromium distribution '{self._channel.lower()}' is not found",
                    "failed to launch:",
                    "failed to launch the browser process",
                )
            ):
                raise BrowserLaunchError(error.message) from error
            raise

    @asynccontextmanager
    async def _persistent_context(
        self, profile: Path, route: dict, *, headless: bool = False
    ) -> AsyncIterator[BrowserContext]:
        if profile in self._unreleased:
            await self._recheck_profiles()
            if profile in self._unreleased:
                raise BrowserLaunchError(f"无法确认 Chrome 已退出：{profile}")
        async with self._slot(), browser_proxy(route) as proxy:
            options: dict = {}
            dynamic = route.get("dynamic") is True
            if dynamic:
                options["service_workers"] = "block"
            if proxy is None:
                options["args"] = ["--no-proxy-server"]  # 直连线路也忽略系统代理和 PAC
            if headless:
                options["user_agent"] = await self._headless_agent()
            launch = asyncio.create_task(
                self._launch_context(
                    profile,
                    channel=self._channel,
                    headless=headless,
                    no_viewport=True,
                    proxy=proxy,
                    **options,
                )
            )
            try:
                context = await asyncio.shield(launch)
            except BrowserLaunchError as error:
                error.proxy_probed = (
                    route["kind"] != "direct" and (route.get("protocol") or "auto") == "auto"
                )
                raise
            except asyncio.CancelledError:
                # 启动命令已经交给驱动，先收回 Chrome 才能再借同一个资料目录。
                with suppress(BrowserError, OSError):
                    await self._close_context(await launch, profile, dynamic=dynamic)
                raise
            try:
                if dynamic:
                    await context.route("**/*", self._filter_media)
                yield context
            finally:
                await self._close_context(context, profile, dynamic=dynamic)

    async def _close_context(
        self, context: BrowserContext, profile: Path, *, dynamic: bool
    ) -> None:
        closing = asyncio.create_task(self._dispose_context(context, profile, dynamic=dynamic))
        try:
            await asyncio.shield(closing)
        except asyncio.CancelledError:
            await asyncio.gather(closing, return_exceptions=True)
            raise

    async def _dispose_context(
        self, context: BrowserContext, profile: Path, *, dynamic: bool
    ) -> None:
        async with AsyncExitStack() as stack:
            if sys.platform == "linux":
                stack.push_async_callback(self._release_profile, profile)
            stack.push_async_callback(context.close)
            if dynamic:
                with suppress(TargetClosedError):
                    await context.unroute_all(behavior="ignoreErrors")

    async def _release_profile(self, profile: Path) -> None:
        try:
            await self._check_profile(profile, mode="close")
        except OSError:
            self._unreleased.add(profile)
            raise

    async def remove_profile(self, profile: Path) -> None:
        """Close Chrome and remove a retired profile while holding its reservation."""
        self.invalidate(profile)
        async with self._reserve(profile) as (key, hot):
            if hot is not None:
                await asyncio.shield(self._close_hot(key, hot))
            if sys.platform == "linux" and key.is_dir():
                await self._check_profile(key, mode="close")
            await asyncio.to_thread(shutil.rmtree, key)

    @asynccontextmanager
    async def open(
        self, profile: Path, route: dict, *, warming: bool = False
    ) -> AsyncIterator[Page]:
        """首页预热和下载回退取链使用独立的 Chrome，退出即关浏览器和转发口。"""
        async with self._reserve(profile) as (key, hot):
            if hot is not None:
                await asyncio.shield(self._close_hot(key, hot))
            async with self._persistent_context(
                key, route, headless=self._warm_headless and warming
            ) as context:
                page = context.pages[0] if context.pages else await context.new_page()
                await self._guard_media_responses(page, dynamic=route.get("dynamic") is True)
                yield page

    @asynccontextmanager
    async def open_crawl(self, profile: Path, route: dict, *, line: str) -> AsyncIterator[Page]:
        """达人采集的导航入口。预热和下载回退取链使用 open。"""
        acquire = (
            self._open_hot(profile, route, line)
            if self._reuse_context
            else self.open(profile, route)
        )
        dynamic = route.get("dynamic") is True
        async with acquire as page, self._crawl_resources(page, dynamic=dynamic):
            yield page

    async def _new_hot(
        self, key: Path, route: dict, route_key: tuple[str, bytes]
    ) -> _HotContext:
        async with AsyncExitStack() as resources:
            relay_route = route.copy()
            context = await resources.enter_async_context(
                self._persistent_context(key, relay_route)
            )
            blank = next((page for page in context.pages if page.url == BLANK), None)
            if blank is None:
                blank = await context.new_page()
            await self._close_other_tabs(context, blank)
            if self._stopping:
                raise BrowserError("浏览器正在停止")
            hot = _HotContext(context, blank, resources.pop_all(), route_key, relay_route)
            self._hot[key] = hot

        def disconnected(_: BrowserContext) -> None:
            self._close_hot(key, hot)

        context.on("close", disconnected)
        hot.resources.callback(context.remove_listener, "close", disconnected)
        return hot

    @asynccontextmanager
    async def _open_hot(self, profile: Path, route: dict, line: str) -> AsyncIterator[Page]:
        route_key = _route_key(route, line)
        async with self._reserve(profile) as (key, hot):
            if hot is not None and (not hot.healthy or hot.route_key != route_key):
                await asyncio.shield(self._close_hot(key, hot))
                hot = None
            if hot is None:
                hot = await self._new_hot(key, route, route_key)
            else:
                traffic = hot.relay_route["_traffic"] = route.get("_traffic")
                if traffic is not None:
                    traffic.start()
            hot.uses += 1

            def crashed(_: Page) -> None:
                hot.failed = True

            try:
                page = await hot.context.new_page()
                page.on("crash", crashed)
                try:
                    await self._guard_media_responses(page, dynamic=route.get("dynamic") is True)
                    yield page
                finally:
                    page.remove_listener("crash", crashed)
                    if page.is_closed():
                        hot.failed = True
            except (BrowserError, asyncio.CancelledError):
                hot.failed = True
                raise
            finally:
                await self._return_hot(key, hot)

    async def _return_hot(self, key: Path, hot: _HotContext) -> None:
        keep = False
        try:
            if not self._stopping and hot.healthy and hot.uses < self._max_uses:
                await self._close_other_tabs(hot.context, hot.blank)
                keep = (
                    hot.healthy
                    and self._occupied <= self.limit
                    and hot.context.pages == [hot.blank]
                )
        except BrowserError:
            pass  # 标签页关闭失败时直接回收整个 Chrome。
        finally:
            if keep:
                hot.idle_timer = asyncio.get_running_loop().call_later(
                    self._idle_ttl, self._close_hot, key, hot
                )
            else:
                await asyncio.shield(self._close_hot(key, hot))

    @staticmethod
    async def _close_other_tabs(context: BrowserContext, blank: Page) -> None:
        for page in list(context.pages):
            if page is not blank:
                await page.close()

    @staticmethod
    async def _guard_media_responses(page: Page, *, dynamic: bool) -> None:
        if not dynamic:
            return
        # 路由只拦截初始请求。响应头拦截也能阻止浏览器跟随到媒体地址。
        cdp = await page.context.new_cdp_session(page)

        async def check_headers(event: dict) -> None:
            request_id = event["requestId"]
            status = event.get("responseStatusCode", 0)
            headers = {
                header["name"].lower(): header["value"]
                for header in event.get("responseHeaders", [])
            }
            kind = headers.get("content-type", "").partition(";")[0].strip().lower()
            url = event["request"]["url"]
            blocked = kind.startswith(("video/", "audio/")) or tiktok.is_media_url(url)
            if not blocked and 300 <= status < 400 and (location := headers.get("location")):
                with suppress(ValueError):
                    blocked = tiktok.is_media_url(urljoin(url, location))
            with suppress(BrowserError):  # 标签页关闭时，已拦截的请求也会被关闭。
                if blocked:
                    await cdp.send(
                        "Fetch.failRequest",
                        {"requestId": request_id, "errorReason": "BlockedByClient"},
                    )
                else:
                    await cdp.send("Fetch.continueResponse", {"requestId": request_id})

        async def detach(_: Page) -> None:
            cdp.remove_listener("Fetch.requestPaused", check_headers)
            with suppress(BrowserError):  # Chrome 可能已经随标签页关闭分离会话。
                await cdp.detach()

        cdp.on("Fetch.requestPaused", check_headers)
        page.once("close", detach)
        await cdp.send(
            "Fetch.enable",
            {
                "patterns": [
                    {"resourceType": kind, "requestStage": "Response"}
                    for kind in ("Document", "Fetch", "XHR", "Media", "Other")
                ]
            },
        )

    async def _filter_media(self, route: Route) -> None:
        request = route.request
        resource_type = request.resource_type
        page = None
        if self._crawl_blocked and resource_type in self._blocked_resource_types:
            # A popup's first navigation can be routed before it has a Page/Frame.
            with suppress(BrowserError):
                page = request.frame.page
        if page is not None and page in self._crawl_blocked:
            self._crawl_blocked[page] += 1
            blocked = True
        else:
            blocked = resource_type == "media" or (
                resource_type in {"document", "fetch", "xhr"} and tiktok.is_media_url(request.url)
            )
        await _finish_route(route, blocked=blocked)

    @asynccontextmanager
    async def _crawl_resources(self, page: Page, *, dynamic: bool) -> AsyncIterator[None]:
        enabled = bool(self._blocked_resource_types)
        blocked = 0

        async def filter_resource(route: Route) -> None:
            nonlocal blocked
            block = route.request.resource_type in self._blocked_resource_types
            blocked += block
            await _finish_route(route, blocked=block)

        try:
            if enabled and dynamic:
                self._crawl_blocked[page] = 0
            elif enabled:
                await page.route("**/*", filter_resource)
            yield
        finally:
            if enabled and dynamic:
                blocked = self._crawl_blocked.pop(page)
            elif enabled:
                with suppress(TargetClosedError):
                    await page.unroute_all(behavior="ignoreErrors")
            log.info("crawl_resources enabled=%s blocked=%d", enabled, blocked)


async def session_of(page: Page) -> Session:
    cookies = await page.context.cookies(tiktok.HOME)
    agent = await page.evaluate("navigator.userAgent")
    version = re.search(r"Chrome/(\d+)", agent)
    return Session(
        {cookie["name"]: cookie["value"] for cookie in cookies},
        agent,
        (version and version[1]) or "",
    )


async def page_data(page: Page) -> dict | None:
    return tiktok.scope(await page.evaluate(tiktok.DATA_SCRIPT))

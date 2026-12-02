import asyncio
import json
import os
import socket
import time
from contextlib import asynccontextmanager, nullcontext
from inspect import isawaitable
from threading import get_ident
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest
from patchright._impl._errors import TargetClosedError
from patchright.async_api import Error as BrowserError
from pydantic import ValidationError

from video_crawler import browser, crawl, identities, tiktok, tiktok_client
from video_crawler.browser import Browsers, Session
from video_crawler.errors import Wait
from video_crawler.identities import Identity, IdentityPool
from video_crawler.scheduler import CRAWL, ClaimedTask, Lease, Scheduler
from video_crawler.settings import Settings

DIRECT = {"kind": "direct", "dynamic": False}
PROXY = {
    "kind": "proxy",
    "dynamic": False,
    "host": "private-proxy.test",
    "port": 12345,
    "protocol": "http",
    "username": "proxy-user",
    "password": "proxy-password",
}


class Events:
    def __init__(self):
        self.listeners = {}

    def on(self, event, callback):
        self.listeners.setdefault(event, []).append(callback)

    def once(self, event, callback):
        def listener(emitter):
            self.remove_listener(event, listener)
            return callback(emitter)

        self.on(event, listener)

    def remove_listener(self, event, callback):
        self.listeners[event].remove(callback)
        if not self.listeners[event]:
            del self.listeners[event]

    def emit(self, event):
        tasks = []
        for callback in tuple(self.listeners.get(event, ())):
            if isawaitable(result := callback(self)):
                tasks.append(asyncio.create_task(result))
        return tasks


class Tab(Events):
    def __init__(self, context):
        super().__init__()
        self.context = context
        self.url = "about:blank"
        self.closed = False
        self.routes = {}
        self.goto = AsyncMock()
        self.wait_for_selector = AsyncMock()

    async def route(self, glob, callback):
        self.routes[glob] = callback

    async def unroute_all(self, *, behavior):
        assert behavior == "ignoreErrors"
        self.routes.clear()

    def is_closed(self):
        return self.closed

    async def close(self):
        self.closed = True
        self.context.pages.remove(self)
        await asyncio.gather(*self.emit("close"))


class Context(Events):
    def __init__(self):
        super().__init__()
        self.pages = [Tab(self)]
        self.routes = {}
        self.cdp = None
        self.new_cdp_session = AsyncMock(side_effect=self._new_cdp_session)
        self.close_calls = 0
        self.closing = asyncio.Event()
        self.closed = asyncio.Event()
        self.may_close = asyncio.Event()
        self.may_close.set()

    def _new_cdp_session(self, _page):
        self.cdp = SimpleNamespace(
            on=Mock(), remove_listener=Mock(), send=AsyncMock(), detach=AsyncMock()
        )
        return self.cdp

    async def route(self, glob, callback):
        self.routes[glob] = callback

    async def unroute_all(self, *, behavior):
        assert behavior == "ignoreErrors"
        self.routes.clear()

    async def new_page(self):
        page = Tab(self)
        self.pages.append(page)
        return page

    def is_closed(self):
        return self.closed.is_set()

    async def close(self):
        self.close_calls += 1
        self.closing.set()
        await self.may_close.wait()
        for page in list(self.pages):
            await page.close()
        self.closed.set()
        self.emit("close")


@pytest.fixture
async def make_browser(monkeypatch):
    managers = []

    async def make(*, limit=2, **options):
        contexts, forwarders = [], []

        @asynccontextmanager
        async def proxy(route):
            closed = asyncio.Event()
            forwarders.append(closed)
            try:
                yield None if route == DIRECT else {"server": "http://127.0.0.1:1234"}
            finally:
                closed.set()

        async def launch(*_args, **_kwargs):
            context = Context()
            contexts.append(context)
            return context

        async def stop():
            assert all(context.closed.is_set() for context in contexts)
            assert all(forwarder.is_set() for forwarder in forwarders)

        monkeypatch.setattr(browser, "browser_proxy", proxy)
        manager = Browsers("chrome", **options)
        runtime = SimpleNamespace(
            contexts=contexts,
            forwarders=forwarders,
            chromium=SimpleNamespace(launch_persistent_context=AsyncMock(side_effect=launch)),
            stop=AsyncMock(side_effect=stop),
        )
        manager._playwright = runtime
        await manager.resize(limit)
        managers.append(manager)
        return manager, runtime

    yield make
    for manager in managers:
        await manager.stop()


@pytest.fixture
def existing_profile(tmp_path):
    profile = tmp_path / "abcdef123456"
    profile.mkdir()
    (profile / "profile-marker").write_text("existing Chrome profile", encoding="utf-8")
    yield profile
    assert (profile / "profile-marker").read_text(encoding="utf-8") == "existing Chrome profile"


@pytest.mark.parametrize(
    ("options", "blocked", "dynamic"),
    [
        ({}, {"image", "media", "font"}, False),
        ({"block_nonessential_resources": False}, set(), False),
        ({"blocked_resource_types": ("font",)}, {"font"}, False),
        ({"blocked_resource_types": ("font",)}, {"font"}, True),
    ],
    ids=["default", "off", "custom", "rola-media-required"],
)
async def test_crawl_intercepts_only_the_configured_nonessential_resources(
    make_browser, existing_profile, caplog, options, blocked, dynamic
):
    manager, runtime = await make_browser(**options)
    caplog.set_level("INFO", logger=browser.__name__)
    proxy = PROXY | {"dynamic": dynamic}
    async with manager.open_crawl(existing_profile, proxy, line="private-line") as page:
        launch_options = runtime.chromium.launch_persistent_context.await_args.kwargs
        assert launch_options.get("service_workers") == ("block" if dynamic else None)
        assert bool(page.context.routes) is dynamic
        assert page.context.new_cdp_session.await_count == dynamic
        if dynamic or blocked:
            assert bool(page.routes) is (bool(blocked) and not dynamic)
            handler = (page.context.routes if dynamic else page.routes)["**/*"]
            for resource_type in (
                "image",
                "media",
                "font",
                "document",
                "script",
                "xhr",
                "fetch",
                "stylesheet",
                "websocket",
                "other",
                "manifest",
                "texttrack",
                "eventsource",
            ):
                request = SimpleNamespace(
                    resource_type=resource_type,
                    url="https://example.test/?secret=tracking-value",
                    frame=SimpleNamespace(page=page),
                )
                route = SimpleNamespace(request=request, abort=AsyncMock(), continue_=AsyncMock())
                await handler(route)
                if resource_type in blocked or (dynamic and resource_type == "media"):
                    route.abort.assert_awaited_once_with()
                    route.continue_.assert_not_awaited()
                else:
                    route.continue_.assert_awaited_once_with()
                    route.abort.assert_not_awaited()
            if dynamic:
                route.request.resource_type = "fetch"
                route.request.url = "https://x.test/v.mp4"
                await handler(route)
                route.abort.assert_awaited_once_with()
        else:
            assert not page.routes
    assert not page.routes
    assert caplog.messages == [f"crawl_resources enabled={bool(blocked)} blocked={len(blocked)}"]


@pytest.mark.parametrize(
    "route_error",
    [BrowserError("Route.continue_: Route is already handled!"), TargetClosedError()],
    ids=["already-handled", "target-closed"],
)
async def test_unrouting_an_in_flight_request_does_not_break_context_close(
    make_browser, existing_profile, route_error
):
    manager, runtime = await make_browser()
    ready, unrouted = asyncio.Event(), asyncio.Event()

    async def continue_request():
        ready.set()
        await unrouted.wait()
        raise route_error

    async with asyncio.timeout(1):
        async with manager.open(existing_profile, PROXY | {"dynamic": True}) as page:
            context = page.context
            clear = context.unroute_all
            route = SimpleNamespace(
                request=SimpleNamespace(resource_type="document", url="https://example.test/"),
                continue_=continue_request,
                fallback=AsyncMock(),
            )
            pending = asyncio.create_task(context.routes["**/*"](route))
            await ready.wait()

            async def unroute(*, behavior):
                assert not context.closing.is_set()
                await clear(behavior=behavior)
                unrouted.set()
                await pending

            context.unroute_all = unroute
    route.fallback.assert_awaited_once_with()
    assert context.closed.is_set() and not context.routes and runtime.forwarders[0].is_set()


@pytest.mark.parametrize("dynamic", [False, True], ids=["static", "dynamic"])
async def test_same_profile_and_line_reuse_chrome_but_close_each_creator_tab(
    make_browser, existing_profile, dynamic
):
    manager, runtime = await make_browser(limit=1)
    proxy = PROXY | {"dynamic": dynamic}
    async with manager.open_crawl(existing_profile, proxy, line="line") as first:
        context = first.context
        first_cdp = context.cdp
        popup = await context.new_page()
        first.url = "https://example.test/first"
        popup.url = "https://example.test/popup"
        assert "crash" in first.listeners
        assert bool(first.routes) is not dynamic and bool(context.routes) is dynamic
    assert first.closed and popup.closed and not first.listeners and not first.routes
    assert [page.url for page in context.pages] == ["about:blank"]
    assert not runtime.forwarders[0].is_set()

    if dynamic:
        first_cdp.detach.assert_awaited_once()
        first_cdp.remove_listener.assert_called_once_with(*first_cdp.on.call_args.args)

    reordered = dict(reversed(list(proxy.items())))
    async with manager.open_crawl(existing_profile, reordered, line="line") as second:
        assert second is not first and second.context is context
        assert second.url == "about:blank"
        if dynamic:
            assert context.cdp is not first_cdp
            context.cdp.detach.assert_not_awaited()
    assert second.closed and not second.listeners and not second.routes
    if dynamic:
        context.cdp.detach.assert_awaited_once()
        context.cdp.remove_listener.assert_called_once_with(*context.cdp.on.call_args.args)
    runtime.chromium.launch_persistent_context.assert_awaited_once()
    assert context.close_calls == 0
    assert len(runtime.forwarders) == 1


@pytest.mark.parametrize(
    ("new_line", "route_overrides"),
    [("other", {}), ("line", {"port": 321}), ("line", {"password": "rotated"})],
    ids=["line", "endpoint", "credentials"],
)
async def test_line_or_proxy_change_closes_chrome_and_its_forwarder_before_launching(
    make_browser, existing_profile, new_line, route_overrides
):
    manager, runtime = await make_browser(limit=1)
    async with manager.open_crawl(existing_profile, PROXY, line="line") as page:
        previous = page.context
    async with manager.open_crawl(existing_profile, PROXY | route_overrides, line=new_line) as page:
        assert page.context is not previous
        assert previous.closed.is_set() and runtime.forwarders[0].is_set()
    assert len(runtime.contexts) == 2


async def test_same_identity_has_only_one_borrower_even_with_different_proxies(
    make_browser, existing_profile
):
    manager, runtime = await make_browser(limit=2)
    second_requested = asyncio.Event()
    second_entered = asyncio.Event()

    async def second_task():
        second_requested.set()
        alias = existing_profile / ".." / existing_profile.name
        async with manager.open_crawl(alias, PROXY, line="other") as page:
            second_entered.set()
            assert page.context is not first.context
            assert first.context.closed.is_set()

    async with manager.open_crawl(existing_profile, DIRECT, line="direct") as first:
        waiting = asyncio.create_task(second_task())
        await asyncio.wait_for(second_requested.wait(), 1)
        assert not second_entered.is_set()
        runtime.chromium.launch_persistent_context.assert_awaited_once()
    await asyncio.wait_for(waiting, 1)
    assert second_entered.is_set()


@pytest.mark.parametrize("warming", [False, True], ids=["download-address", "warm"])
async def test_cold_navigation_waits_for_the_same_profile_and_blocks_media(
    make_browser, existing_profile, monkeypatch, warming
):
    manager, runtime = await make_browser(warm_headless=True, block_nonessential_resources=False)
    monkeypatch.setattr(manager, "_headless_agent", AsyncMock(return_value="Chrome/146"))
    requested = asyncio.Event()

    async def open_cold():
        requested.set()
        proxy = PROXY | {"dynamic": True}
        async with manager.open(existing_profile, proxy, warming=warming) as page:
            assert creator.context.closed.is_set() and runtime.forwarders[0].is_set()
            assert not page.routes
            assert page.context.pages == [page]
            handler = page.context.routes["**/*"]
            for resource_type, url, blocked in (
                ("media", "https://example.test/opaque", True),
                ("document", "https://www.tiktok.com/@example/video/7", False),
                ("document", "https://example.test/clip.mp4", True),
                ("xhr", "https://v16.tiktokcdn.com/opaque", True),
                ("xhr", "https://www.tiktok.com/api/post/item_list/", False),
                ("fetch", "https://example.test/clip%2EMP4?token=1", True),
                ("fetch", "https://www.tiktok.com/video/tos/id/", True),
                ("fetch", "https://tiktokcdn.com.example.test/api", False),
            ):
                request = SimpleNamespace(resource_type=resource_type, url=url)
                route = SimpleNamespace(request=request, abort=AsyncMock(), continue_=AsyncMock())
                await handler(route)
                assert route.abort.await_count == blocked
                assert route.continue_.await_count == (not blocked)
            cdp = page.context.cdp
            page.context.new_cdp_session.assert_awaited_once_with(page)
            [event_name, on_response] = cdp.on.call_args.args
            assert event_name == "Fetch.requestPaused"
            command, options = cdp.send.await_args.args
            assert command == "Fetch.enable"
            assert {rule["resourceType"] for rule in options["patterns"]} == {
                "Document",
                "Fetch",
                "XHR",
                "Media",
                "Other",
            }
            assert all(rule["requestStage"] == "Response" for rule in options["patterns"])
            root = "https://www.tiktok.com/"
            cdn = "https://v16.tiktokcdn.com/opaque"
            for resource, url, status, name, value, blocked in (
                ("Document", root, 302, "Location", "/redirected.mp4", True),
                ("Other", root, 302, "LOCATION", cdn, True),
                ("Document", root, 302, "Location", "/@example/video/7", False),
                ("Media", root, 200, "Content-Type", "video/mp4; charset=binary", True),
                ("Media", root, 200, "Content-Type", "audio/mpeg", True),
                ("Other", cdn, 200, "Content-Type", "application/octet-stream", True),
                ("Other", root, 200, "Content-Type", "application/octet-stream", False),
                ("Fetch", root, 200, "Content-Type", "application/json", False),
            ):
                cdp.send.reset_mock()
                await on_response(
                    {
                        "requestId": "request",
                        "request": {"url": url},
                        "resourceType": resource,
                        "responseStatusCode": status,
                        "responseHeaders": [{"name": name, "value": value}],
                    }
                )
                if blocked:
                    cdp.send.assert_awaited_once_with(
                        "Fetch.failRequest",
                        {"requestId": "request", "errorReason": "BlockedByClient"},
                    )
                else:
                    cdp.send.assert_awaited_once_with(
                        "Fetch.continueResponse", {"requestId": "request"}
                    )
            context = page.context
        cdp.remove_listener.assert_called_once_with("Fetch.requestPaused", on_response)
        cdp.detach.assert_awaited_once()
        assert not page.listeners
        return context

    async with manager.open_crawl(existing_profile, DIRECT, line="direct") as creator:
        waiting = asyncio.create_task(open_cold())
        await asyncio.wait_for(requested.wait(), 1)
        runtime.chromium.launch_persistent_context.assert_awaited_once()

    context = await asyncio.wait_for(waiting, 1)
    assert context.closed.is_set() and runtime.forwarders[1].is_set()
    launch_options = runtime.chromium.launch_persistent_context.await_args.kwargs
    assert launch_options["service_workers"] == "block"
    assert launch_options["headless"] is warming
    assert launch_options.get("user_agent") == ("Chrome/146" if warming else None)


async def test_user_agent_probe_keeps_default_service_worker_behavior(make_browser):
    manager, runtime = await make_browser()
    page = SimpleNamespace(evaluate=AsyncMock(return_value="HeadlessChrome/146"))
    probe = SimpleNamespace(new_page=AsyncMock(return_value=page), close=AsyncMock())
    runtime.chromium.launch = AsyncMock(return_value=probe)

    assert await manager._headless_agent() == "Chrome/146"
    probe.new_page.assert_awaited_once_with()
    probe.close.assert_awaited_once_with()


@pytest.mark.parametrize("failure", ["crash-event", "tab-closed", "target-closed"])
async def test_unhealthy_page_evicts_the_context_and_the_next_crawl_rebuilds_it(
    make_browser, existing_profile, failure
):
    manager, runtime = await make_browser()
    expected = pytest.raises(TargetClosedError) if failure == "target-closed" else nullcontext()
    with expected:
        async with manager.open_crawl(existing_profile, DIRECT, line="line") as page:
            if failure == "crash-event":
                page.emit("crash")
            elif failure == "tab-closed":
                await page.close()
            else:
                raise TargetClosedError()
    assert page.context.closed.is_set() and not page.listeners
    async with manager.open_crawl(existing_profile, DIRECT, line="line") as rebuilt:
        assert rebuilt.context is not page.context
    assert len(runtime.contexts) == 2


async def test_an_idle_browser_disconnect_evicts_its_forwarder(make_browser, existing_profile):
    manager, runtime = await make_browser()
    async with manager.open_crawl(existing_profile, PROXY, line="line") as page:
        original = page.context
    original.emit("close")
    await asyncio.wait_for(runtime.forwarders[0].wait(), 1)
    assert original.closed.is_set()
    async with manager.open_crawl(existing_profile, PROXY, line="line") as page:
        assert page.context is not original


async def test_context_is_closed_on_its_last_allowed_use(make_browser, existing_profile):
    manager, runtime = await make_browser(browser_context_max_uses=2)
    async with manager.open_crawl(existing_profile, DIRECT, line="line") as first:
        original = first.context
    async with manager.open_crawl(existing_profile, DIRECT, line="line") as second:
        assert second.context is original
    assert original.closed.is_set()
    async with manager.open_crawl(existing_profile, DIRECT, line="line") as third:
        assert third.context is not original
    assert len(runtime.contexts) == 2


async def test_idle_expiration_closes_before_rebuilding_the_same_profile(
    make_browser, existing_profile
):
    manager, runtime = await make_browser(browser_context_idle_ttl_seconds=0.02)
    async with manager.open_crawl(existing_profile, DIRECT, line="line") as first:
        original = first.context
    original.may_close.clear()
    try:
        await asyncio.wait_for(original.closing.wait(), 1)
        requested = asyncio.Event()

        async def replacement():
            requested.set()
            async with manager.open_crawl(existing_profile, DIRECT, line="line") as page:
                assert original.closed.is_set() and page.context is not original

        job = asyncio.create_task(replacement())
        await asyncio.wait_for(requested.wait(), 1)
        runtime.chromium.launch_persistent_context.assert_awaited_once()
    finally:
        original.may_close.set()
    await asyncio.wait_for(job, 1)
    assert original.close_calls == 1


async def test_idle_contexts_make_room_for_other_profiles_and_limit_changes(
    make_browser, existing_profile, tmp_path
):
    manager, _ = await make_browser(limit=2)
    async with manager.open_crawl(existing_profile, DIRECT, line="line") as first:
        pass
    async with manager.open_crawl(tmp_path / "second", DIRECT, line="line") as second:
        pass
    async with asyncio.timeout(1), manager.open(tmp_path / "download", DIRECT) as download:
        assert first.context.closed.is_set()
        assert not second.context.closed.is_set()
        await manager.resize(0)
        await second.context.closed.wait()
    assert download.context.closed.is_set()
    async with asyncio.timeout(1), manager.open(tmp_path / "next-download", DIRECT) as next_page:
        assert not next_page.context.closed.is_set()
    assert next_page.context.closed.is_set()


async def test_shutdown_closes_idle_and_borrowed_contexts_before_stopping_the_driver(
    make_browser, existing_profile, tmp_path
):
    manager, runtime = await make_browser()
    async with manager.open_crawl(tmp_path / "idle", PROXY, line="line"):
        pass
    async with manager.open_crawl(existing_profile, DIRECT, line="direct"):
        requested = asyncio.Event()

        async def wait_for_profile():
            requested.set()
            async with manager.open_crawl(existing_profile, DIRECT, line="direct"):
                pytest.fail("borrow during shutdown")

        waiting = asyncio.create_task(wait_for_profile())
        await asyncio.wait_for(requested.wait(), 1)
        await asyncio.wait_for(manager.stop(), 1)
        with pytest.raises(BrowserError, match="正在停止"):
            await asyncio.wait_for(waiting, 1)
    assert all(context.close_calls == 1 and not context.listeners for context in runtime.contexts)
    runtime.stop.assert_awaited_once()


@pytest.mark.parametrize("block_resources", [True, False])
async def test_reuse_off_starts_and_closes_a_context_for_every_task(
    make_browser, existing_profile, block_resources
):
    manager, runtime = await make_browser(
        reuse_browser_context=False, block_nonessential_resources=block_resources
    )
    async with manager.open_crawl(existing_profile, PROXY, line="line") as first:
        assert first.context.pages == [first] and bool(first.routes) is block_resources
    assert first.closed and first.context.closed.is_set() and runtime.forwarders[0].is_set()
    async with manager.open_crawl(existing_profile, PROXY, line="line") as second:
        assert second.context.pages == [second] and second.context is not first.context
    assert second.closed and second.context.closed.is_set() and runtime.forwarders[1].is_set()
    assert len(runtime.contexts) == 2


async def test_cancelled_launch_closes_chrome_before_the_profile_can_be_borrowed_again(
    make_browser, existing_profile
):
    manager, runtime = await make_browser()
    started, may_finish, second_requested = asyncio.Event(), asyncio.Event(), asyncio.Event()
    launch = runtime.chromium.launch_persistent_context
    original_launch = launch.side_effect

    async def deferred_launch(*args, **kwargs):
        started.set()
        await may_finish.wait()
        return await original_launch(*args, **kwargs)

    async def cancelled_crawl():
        async with manager.open_crawl(existing_profile, DIRECT, line="line"):
            pytest.fail("expected cancellation before the tab was created")

    async def next_crawl():
        second_requested.set()
        async with manager.open_crawl(existing_profile, DIRECT, line="line") as page:
            assert runtime.contexts[0].closed.is_set() and runtime.forwarders[0].is_set()
            assert page.context is runtime.contexts[1]

    launch.side_effect = deferred_launch
    first = asyncio.create_task(cancelled_crawl())
    try:
        await asyncio.wait_for(started.wait(), 1)
        first.cancel()
        second = asyncio.create_task(next_crawl())
        await asyncio.wait_for(second_requested.wait(), 1)
        launch.assert_awaited_once()
    finally:
        may_finish.set()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(first, 1)
    await asyncio.wait_for(second, 1)


@pytest.fixture
def chrome_processes(tmp_path, monkeypatch):
    proc = tmp_path / "proc"
    loop_thread = get_ident()
    live, watched = set(), set()
    ignore_term, ignore_kill = set(), set()
    sent = []

    def add(pid, profile, *, parent=1):
        process = proc / str(pid)
        process.mkdir(parents=True)
        (process / "stat").write_text(f"{pid} (chrome) S {parent} " + "0 " * 17 + str(pid))
        args = b"chrome\0--user-data-dir=" + os.fsencode(profile) + b"\0"
        (process / "cmdline").write_bytes(args)
        live.add(pid)

    def exit_process(pid):
        live.remove(pid)
        (proc / str(pid) / "cmdline").unlink()
        (proc / str(pid) / "stat").unlink()

    def readlink(path):
        assert get_ident() != loop_thread
        return path.read_text() if path.name == "SingletonLock" else "/opt/chrome/chrome"

    def kill(pid, signum):
        sent.append((pid, signum))
        if pid not in (ignore_term if signum == 15 else ignore_kill):
            exit_process(pid)

    def poll_ready(timeout_ms):
        ready = watched - live
        if not ready:
            time.sleep(timeout_ms / 1000)
        return [(pid, 1) for pid in ready]

    poll = SimpleNamespace(
        register=lambda pid, _events: watched.add(pid),
        unregister=watched.remove,
        poll=poll_ready,
    )
    monkeypatch.setattr(browser, "sys", SimpleNamespace(platform="linux"))
    monkeypatch.setattr(browser, "_PROC", proc)
    monkeypatch.setattr(browser, "_PROFILE_EXIT_TIMEOUT", 0.01)
    monkeypatch.setattr(
        browser,
        "os",
        SimpleNamespace(readlink=readlink, fsencode=os.fsencode, pidfd_open=int, close=Mock()),
    )
    monkeypatch.setattr(browser, "select", SimpleNamespace(poll=lambda: poll, POLLIN=1))
    monkeypatch.setattr(
        browser, "signal", SimpleNamespace(pidfd_send_signal=kill, SIGTERM=15, SIGKILL=9)
    )
    return SimpleNamespace(
        add=add, exit=exit_process, live=live, sent=sent,
        ignore_term=ignore_term, ignore_kill=ignore_kill,
    )


def _write_singletons(profile, lock):
    paths = [profile / f"Singleton{name}" for name in ("Lock", "Cookie", "Socket")]
    paths[0].write_text(lock)
    for path in paths[1:]:
        path.touch()
    return paths


@pytest.mark.parametrize("pid_reused", [False, True], ids=["dead-pid", "unrelated-local-pid"])
async def test_old_hostname_lock_is_cleared_on_launch_and_close(
    make_browser, existing_profile, chrome_processes, pid_reused
):
    manager, runtime = await make_browser(limit=1, browser_context_max_uses=1)
    profile = existing_profile.resolve()
    if pid_reused:
        chrome_processes.add(41, profile.with_name(profile.name + "2"))
    stale_lock = f"old-{socket.gethostname()}-41"
    singletons = _write_singletons(profile, stale_lock)

    async with manager.open_crawl(profile, DIRECT, line="direct"):
        assert not any(path.exists() for path in singletons)
        _write_singletons(profile, stale_lock)

    assert not any(path.exists() for path in singletons)
    assert chrome_processes.sent == []
    assert manager._occupied == 0
    async with asyncio.timeout(1), manager.open_crawl(profile, DIRECT, line="direct") as page:
        assert page.context is runtime.contexts[1]


async def test_launch_preserves_a_live_local_profile_owner(
    make_browser, existing_profile, chrome_processes
):
    manager, runtime = await make_browser(limit=1)
    profile = existing_profile.resolve()
    singletons = _write_singletons(profile, f"{socket.gethostname()}-41")
    chrome_processes.add(41, profile)

    with pytest.raises(browser.BrowserLaunchError, match="Chrome profile is still in use"):
        async with manager.open_crawl(profile, DIRECT, line="direct"):
            pytest.fail("opened a profile that still has a local owner")

    runtime.chromium.launch_persistent_context.assert_not_awaited()
    assert chrome_processes.sent == []
    assert all(path.exists() for path in singletons)
    assert manager._occupied == 0


@pytest.mark.parametrize("lock_present", [True, False], ids=["dead-owner-lock", "no-lock"])
async def test_reaps_reparented_chrome_processes_before_releasing_the_profile(
    make_browser, existing_profile, chrome_processes, lock_present
):
    manager, _ = await make_browser(limit=1, browser_context_max_uses=1)
    profile = existing_profile.resolve()
    owner, child, other_child, wrong_profile = 41, 42, 43, 44
    async with manager.open_crawl(profile, DIRECT, line="direct") as page:
        singletons = _write_singletons(profile, f"{socket.gethostname()}-{owner}")
        chrome_processes.add(owner, profile)
        chrome_processes.add(child, profile)
        chrome_processes.add(other_child, profile, parent=owner)
        chrome_processes.add(wrong_profile, profile.with_name(profile.name + "2"), parent=owner)
        chrome_processes.ignore_term.add(child)
        chrome_processes.exit(owner)
        if not lock_present:
            singletons[0].unlink()
            page.context.close = AsyncMock(side_effect=BrowserError("driver close failed"))
            page.context.closed.set()

    assert set(chrome_processes.sent[:-1]) == {(child, 15), (other_child, 15)}
    assert chrome_processes.sent[-1] == (child, 9)
    assert chrome_processes.live == {wrong_profile}
    assert not any(path.exists() for path in singletons)
    assert manager._occupied == 0 and profile not in manager._borrowed


@pytest.mark.parametrize("mode", ["close", "verify"])
async def test_profile_cleanup_reaps_child_discovered_after_first_sweep(
    make_browser, existing_profile, chrome_processes, monkeypatch, mode
):
    manager, _ = await make_browser(limit=1)
    profile = existing_profile.resolve()
    singletons = _write_singletons(profile, f"{socket.gethostname()}-40")
    chrome_processes.add(41, profile)
    chrome_processes.ignore_term.add(42)
    send = browser.signal.pidfd_send_signal

    def send_and_spawn(pid, signum):
        send(pid, signum)
        if pid == 41:
            chrome_processes.add(42, profile)

    monkeypatch.setattr(browser.signal, "pidfd_send_signal", send_and_spawn)
    if mode == "verify":
        manager._unreleased.add(profile)
        await manager._recheck_profiles()
    else:
        await manager._release_profile(profile)

    assert chrome_processes.sent == [(41, 15), (42, 15), (42, 9)]
    assert not chrome_processes.live
    assert profile not in manager._unreleased
    assert not any(path.exists() for path in singletons)


async def test_profile_and_slot_are_released_after_a_failed_kill_is_reverified(
    make_browser, existing_profile, chrome_processes
):
    manager, runtime = await make_browser(limit=1, browser_context_max_uses=1)
    profile = existing_profile.resolve()
    async with manager.open_crawl(profile, DIRECT, line="direct"):
        singletons = _write_singletons(profile, f"{socket.gethostname()}-41")
        chrome_processes.add(41, profile)
        chrome_processes.ignore_term.add(41)
        chrome_processes.ignore_kill.add(41)

    assert chrome_processes.sent == [(41, 15), (41, 9)]
    assert manager._occupied == 1 and profile in manager._unreleased
    async with asyncio.timeout(1):
        with pytest.raises(BrowserError, match="无法确认 Chrome 已退出"):
            async with manager.open_crawl(profile, DIRECT, line="direct"):
                pytest.fail("reopened a profile with a live owner")
        runtime.chromium.launch_persistent_context.assert_awaited_once()
        other_profile = profile.with_name("unblocked")

        async def borrow_other_profile():
            async with manager.open_crawl(other_profile, DIRECT, line="direct"):
                assert profile not in manager._unreleased

        async with asyncio.TaskGroup() as tasks:
            waiting = tasks.create_task(borrow_other_profile())
            await asyncio.sleep(0.03)
            assert not waiting.done()
            chrome_processes.exit(41)

    assert manager._occupied == 0
    assert not any(path.exists() for path in singletons)


async def test_empty_listing_recovery_rebuilds_chrome_and_keeps_the_download_session(
    make_browser, existing_profile, monkeypatch
):
    manager, runtime = await make_browser(limit=1)
    settings = Settings(
        _env_file=None,
        service_token="test",
        profile_root=existing_profile.parent,
        crawl_policy_enabled=True,
        keep_profile_dirs=True,
    )
    lease = Lease("lease", "line", {"kind": "local_port", "port": 8080, "dynamic": False})
    scheduler = SimpleNamespace(lease=AsyncMock(return_value=lease), release=AsyncMock())
    pool = IdentityPool(settings, Mock(), scheduler, manager)
    pool.target, pool.browser = 1, "146"
    original_session = Session(
        {"tt_chain_token": "original", "msToken": "original-ms"}, "ua", "146"
    )
    identity = Identity(
        existing_profile.name, browser="146", warmed_at=time.time(), session=original_session
    )
    pool.identities[identity.id] = identity
    now = 100.0
    monkeypatch.setattr(identities, "time", SimpleNamespace(time=time.time, monotonic=lambda: now))
    creator = ClaimedTask(
        "task",
        1,
        "crawl_creator",
        "attempt",
        {
            "creator": {"handle": "test"},
            "cutoff": "2026-12-02T00:00:00+00:00",
            "max_works": 5,
        },
    )
    profile = tiktok_client.CreatorProfile(
        unique_id="test",
        nickname="Test",
        sec_uid="sec-test",
        user_id="100",
        signature=None,
        private=False,
        follower_count=10,
        heart_count=20,
        video_count=5,
        status_code=0,
    )
    monkeypatch.setattr(
        tiktok_client.ProfileClient, "fetch", AsyncMock(return_value=profile)
    )
    monkeypatch.setattr(
        tiktok_client.CreatorListingClient,
        "fetch_page",
        AsyncMock(side_effect=crawl.ListingFailure("empty", "line", "empty_response")),
    )
    crawler = crawl.Crawler(pool, scheduler, manager)
    for _ in range(identities.COUNTED_FAILS):
        with pytest.raises(crawl.ListingFailure):
            await crawler(creator)
        assert scheduler.release.await_args.kwargs["listing_result"] == "empty_response"

    assert runtime.contexts == []
    assert identity.session is original_session
    assert pool.download_credentials(identity.id) == ("ua", "original")
    with pytest.raises(Wait) as held:
        pool.take(for_listing=True)
    assert held.value.code == "crawl_identity_hold"
    replacement = pool._next()
    assert replacement is not None and replacement.id != identity.id

    now += settings.crawl_empty_session_hold_seconds
    replacement.browser, replacement.warmed_at, replacement.session = (
        "146",
        time.time(),
        original_session,
    )
    pool.identities[replacement.id] = replacement
    assert pool._next() is identity
    renewed = Session({"tt_chain_token": "renewed", "msToken": "renewed-ms"}, "ua", "146")
    session_of = AsyncMock(return_value=renewed)
    monkeypatch.setattr(identities, "session_of", session_of)
    assert await pool._warm(identity)
    [warm_page] = session_of.await_args.args
    warm_page.goto.assert_awaited_once_with(
        tiktok.HOME, wait_until="domcontentloaded", timeout=identities.WARM_TIMEOUT
    )
    assert not warm_page.routes and warm_page.context.closed.is_set()
    assert identity.session is renewed and identity.listing_fails == identities.COUNTED_FAILS
    assert identity.listing_refresh_at is None and pool.available_for_crawl() == [replacement]
    pool.identities.pop(replacement.id)
    assert pool.available_for_crawl() == [identity]

    async with manager.open_crawl(existing_profile, PROXY, line="line") as rebuilt:
        assert rebuilt.context is runtime.contexts[1]


@pytest.mark.parametrize(
    ("route", "allowed"),
    [(DIRECT, False), (PROXY, False), (PROXY | {"dynamic": True}, True)],
    ids=["direct", "static", "rola"],
)
async def test_strict_crawl_and_warm_require_a_dynamic_proxy_before_chrome(
    make_browser, existing_profile, monkeypatch, route, allowed
):
    manager, runtime = await make_browser()
    monkeypatch.setenv("VC_CRAWL_REQUIRE_DYNAMIC_PROXY", "true")
    settings = Settings(_env_file=None, service_token="test", profile_root=existing_profile.parent)
    scheduler = Scheduler(settings)
    await scheduler._http.aclose()
    outcomes = []

    def respond(request):
        if request.url.path == "/api/proxy-leases":
            assert json.loads(request.content)["use"] == CRAWL
            return httpx.Response(
                200,
                json={"lease": {"lease_id": "lease", "line": "line", "route": route}},
            )
        assert request.url.path == "/api/proxy-leases/lease/release"
        outcomes.append(json.loads(request.content)["outcome"])
        return httpx.Response(204)

    pool = IdentityPool(settings, Mock(), scheduler, manager)
    session = Session({"tt_chain_token": "token"}, "ua", "146")
    identity = Identity(
        existing_profile.name, browser="146", warmed_at=time.time(), session=session
    )
    pool.browser = identity.browser
    pool.identities[identity.id] = identity
    profile = tiktok_client.CreatorProfile(
        unique_id="test",
        nickname="Test",
        sec_uid="sec-test",
        user_id="1",
        signature=None,
        private=False,
        follower_count=10,
        heart_count=20,
        video_count=0,
        status_code=0,
    )
    profile_fetch = AsyncMock(return_value=profile)
    creator_fetch = AsyncMock(return_value=([], None))
    monkeypatch.setattr(tiktok_client.ProfileClient, "fetch", profile_fetch)
    monkeypatch.setattr(tiktok_client.CreatorListingClient, "fetch_page", creator_fetch)
    monkeypatch.setattr(identities, "session_of", AsyncMock(return_value=session))
    crawler = crawl.Crawler(pool, scheduler, manager)
    body = {
        "creator": {"handle": "test"},
        "cutoff": "2026-12-02T00:00:00+00:00",
        "max_works": 5,
    }
    task = ClaimedTask("task", 1, "crawl_creator", "attempt", body)

    async with httpx.AsyncClient(
        base_url=settings.scheduler_url, transport=httpx.MockTransport(respond)
    ) as client:
        scheduler._http = client
        if allowed:
            assert (await crawler(task))["conclusion"] == "ok"
            assert await pool._warm(identity)
            profile_fetch.assert_awaited_once()
            creator_fetch.assert_awaited_once()
            [warm_page] = identities.session_of.await_args.args
            warm_page.wait_for_selector.assert_awaited_once_with(
                f"#{tiktok.DATA_ID}", state="attached", timeout=identities.WARM_TIMEOUT
            )
            assert runtime.chromium.launch_persistent_context.await_count == 1
        else:
            for operation in (lambda: crawler(task), lambda: pool._warm(identity)):
                with pytest.raises(Wait, match="VC_CRAWL_REQUIRE_DYNAMIC_PROXY") as wait:
                    await operation()
                assert wait.value.use == CRAWL
            runtime.chromium.launch_persistent_context.assert_not_awaited()
            assert not runtime.forwarders and not identity.busy
            profile_fetch.assert_not_awaited()
            assert outcomes == ["unused", "unused"]


def test_browser_settings_read_env_and_reject_blocking_core_resources(monkeypatch):
    monkeypatch.setenv("VC_BLOCK_NONESSENTIAL_RESOURCES", "false")
    monkeypatch.setenv("VC_BLOCKED_RESOURCE_TYPES", '["font"]')
    monkeypatch.setenv("VC_REUSE_BROWSER_CONTEXT", "false")
    monkeypatch.setenv("VC_BROWSER_CONTEXT_MAX_USES", "50")
    monkeypatch.setenv("VC_BROWSER_CONTEXT_IDLE_TTL_SECONDS", "150")
    options = Settings(_env_file=None, service_token="test")
    assert options.block_nonessential_resources is False
    assert options.blocked_resource_types == ("font",)
    assert options.reuse_browser_context is False
    assert options.browser_context_max_uses == 50
    assert options.browser_context_idle_ttl_seconds == 150

    monkeypatch.setenv("VC_BLOCKED_RESOURCE_TYPES", '["media", "script"]')
    with pytest.raises(ValidationError, match="blocked_resource_types"):
        Settings(_env_file=None, service_token="test")


def test_warm_recovery_interval_compatibility_alias(monkeypatch):
    monkeypatch.delenv("VC_CRAWL_WARM_RECOVERY_MIN_SECONDS", raising=False)
    monkeypatch.setenv("VC_WARM_MIN_INTERVAL_SECONDS", "147")
    assert Settings(_env_file=None, service_token="test").crawl_warm_recovery_min_seconds == 147
    monkeypatch.setenv("VC_CRAWL_WARM_RECOVERY_MIN_SECONDS", "175")
    assert Settings(_env_file=None, service_token="test").crawl_warm_recovery_min_seconds == 175


async def test_routine_http_crawl_does_not_launch_chrome(
    make_browser, tmp_path, monkeypatch
):
    manager, runtime = await make_browser(limit=6)
    settings = Settings(_env_file=None, service_token="test", profile_root=tmp_path)
    store = SimpleNamespace(records=Mock(return_value=[]), save=Mock())
    scheduler = SimpleNamespace(lease=AsyncMock(), release=AsyncMock())
    pool = IdentityPool(settings, store, scheduler, manager)
    pool.browser = "146"
    now = time.time()
    identity = Identity("111111111111", browser="146", warmed_at=now, last_used_at=now - 10)
    identity.session = Session({"tt_chain_token": "tok-1"}, "UA", "146")
    pool.identities[identity.id] = identity

    scheduler.lease.return_value = Lease("l1", "line-a", PROXY)
    profile = tiktok_client.CreatorProfile(
        unique_id="alice",
        nickname="Alice",
        sec_uid="sec-alice",
        user_id="1",
        signature=None,
        private=False,
        follower_count=100,
        heart_count=200,
        video_count=1,
        status_code=0,
    )
    monkeypatch.setattr(
        tiktok_client.ProfileClient, "fetch", AsyncMock(return_value=profile)
    )
    monkeypatch.setattr(
        tiktok_client.CreatorListingClient, "fetch_page", AsyncMock(return_value=([], None))
    )
    crawler = crawl.Crawler(pool, scheduler, manager)
    task = ClaimedTask(
        "t1",
        1,
        "crawl_creator",
        "a1",
        {
            "creator": {"handle": "alice"},
            "cutoff": "2026-12-02T00:00:00+00:00",
            "max_works": 5,
        },
    )
    result = await crawler(task)
    assert result["conclusion"] == "ok"
    assert runtime.chromium.launch_persistent_context.await_count == 0

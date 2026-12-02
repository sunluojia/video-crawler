"""Unit tests for reusable Chrome TLS HTTP sessions and session pooling."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from curl_cffi import CurlError

from video_crawler.errors import Retry
from video_crawler.tiktok_client import transport


async def test_http_session_reuses_async_session_and_wraps_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    created: list[dict[str, object]] = []

    class FakeAsyncSession:
        def __init__(self, **kwargs: object) -> None:
            created.append(kwargs)
            self.get = AsyncMock(
                side_effect=[
                    SimpleNamespace(
                        status_code=200,
                        content=b"ok",
                        headers={"Content-Type": "application/json"},
                    ),
                    CurlError("reset"),
                ]
            )
            self.close = AsyncMock()

    monkeypatch.setattr(transport, "AsyncSession", FakeAsyncSession)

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
        underlying = session._session

    assert created == [
        {
            "impersonate": "chrome",
            "proxy": "socks5h://proxy:1080",
            "trust_env": False,
            "discard_cookies": True,
        }
    ]
    assert underlying is not None
    underlying.close.assert_awaited_once()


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

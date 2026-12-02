"""Check TikTok signing offline or probe a live profile and listing route."""

import argparse
import asyncio
import hashlib
import json
from collections.abc import Mapping, Sequence
from contextlib import nullcontext, suppress
from dataclasses import asdict, dataclass, replace
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from typing import Literal
from urllib.parse import unquote, urlsplit

from patchright.async_api import Error as BrowserError

from video_crawler import tiktok_client
from video_crawler.browser import Browsers
from video_crawler.crawl import DEFAULT_USER_AGENT
from video_crawler.errors import Retry, Wait
from video_crawler.tiktok_client import CreatorListingClient, ProfileClient, signing


@dataclass(frozen=True)
class ProbeRound:
    round_no: int
    handle: str
    profile_ok: bool = False
    status_code: int | None = None
    sec_uid: str | None = None
    follower_count: int | None = None
    video_count: int | None = None
    creator_items: int | None = None
    api_items: int | None = None
    error: str | None = None
    elapsed_seconds: float = 0.0

    @property
    def ok(self) -> bool:
        has_listing = self.creator_items is not None or self.api_items is not None
        return self.error is None and self.profile_ok and has_listing

    def to_dict(self) -> dict[str, object]:
        return asdict(self) | {"ok": self.ok}


def run_signature_check(
    handle: str, *, template_url: str | None = None, user_agent: str = DEFAULT_USER_AGENT
) -> dict[str, object]:
    if template_url is None:
        query = (
            "aid=1988&app_name=tiktok_web&channel=tiktok_web&device_id=7714134513244227086"
            "&count=30&cursor=0&secUid=MS4wLjABAAAA&X-Dynosaur=probe&msToken=probe"
        )
        params = signing.SigningParams()
    else:
        query = signing.raw_query(template_url)
        params = signing.extract_signing_params(query)
    signed = signing.sign_query(query, user_agent, params=params)
    token = signing.query_param(signed, "X-Gnarly") or ""
    magic_ok = False
    fields: dict[int, int | str] = {}
    with suppress(ValueError, IndexError):
        magic_ok = signing.raw_bytes(token)[0] == 0x4B
        if magic_ok:
            fields = signing.decode_gnarly(token)
    query_hash = hashlib.md5(signing.signing_text(query).encode()).hexdigest()
    query_md5_matches = fields.get(3) == query_hash
    return {
        "ok": magic_ok and query_md5_matches,
        "handle": handle,
        "magic_ok": magic_ok,
        "query_md5_matches": query_md5_matches,
        "version": fields.get(9),
        "ubcode": fields.get(2),
        "sdk": fields.get(10),
    }


def _route_for_proxy(proxy: str | None) -> dict[str, object]:
    if proxy is None:
        return {"kind": "direct"}
    url = urlsplit(proxy)
    if not url.scheme or not url.hostname or url.port is None:
        raise ValueError(f"代理地址缺少协议、主机或端口：{proxy}")
    return {
        "kind": "proxy",
        "protocol": url.scheme,
        "host": url.hostname,
        "port": url.port,
        "username": unquote(url.username) if url.username else None,
        "password": unquote(url.password) if url.password else None,
    }


async def run_probe_round(
    round_no: int,
    *,
    handle: str,
    listing: Literal["creator", "api", "both"],
    proxy: str | None,
    user_agent: str,
    cookies: Mapping[str, str] | None = None,
    template: tiktok_client.ListingTemplate | None = None,
    session: tiktok_client.HttpSession | None = None,
) -> ProbeRound:
    started = monotonic()
    result = ProbeRound(round_no, handle)
    session_kw: dict[str, object] = {"session": session} if session is not None else {}
    try:
        creator = await ProfileClient(user_agent, cookies=cookies, proxy=proxy, **session_kw).fetch(
            handle
        )
        result = replace(
            result,
            profile_ok=True,
            status_code=creator.status_code,
            sec_uid=creator.sec_uid,
            follower_count=creator.follower_count,
            video_count=creator.video_count,
        )
        if creator.is_gone or creator.is_private:
            raise Retry(f"账号状态不可采集（statusCode={creator.status_code}）")
        if listing in ("creator", "both"):
            if not creator.sec_uid:
                raise Retry("达人主页缺少 secUid")
            client = CreatorListingClient(
                user_agent, cookies=cookies or {}, proxy=proxy, **session_kw
            )
            items, _ = await client.fetch_page(handle, creator.sec_uid)
            result = replace(result, creator_items=len(items))
        if listing in ("api", "both"):
            if template is None:
                raise Retry("缺少签名作品列表参数模板")
            referer = tiktok_client.PROFILE_URL.format(handle=handle)
            post = tiktok_client.PostListingClient(
                template, referer=referer, proxy=proxy, **session_kw
            )
            payload = await post.fetch_page("0", sec_uid=creator.sec_uid)
            api_items: object = payload.get("itemList")
            if api_items is None and payload.get("hasMore") == 0:
                api_items = []
            if not isinstance(api_items, list):
                raise Retry("签名作品列表缺少有效的 itemList")
            result = replace(result, api_items=len(api_items))
    except (Retry, Wait, tiktok_client.HttpStatusError) as error:
        result = replace(result, error=str(error))
    return replace(result, elapsed_seconds=monotonic() - started)


async def run_probe(
    *,
    handle: str,
    listing: Literal["creator", "api", "both"] = "creator",
    proxy: str | None = None,
    rounds: int = 1,
    round_delay: float = 0.0,
    profile_dir: Path | None = None,
    chrome_channel: str = "chrome",
    user_agent: str = DEFAULT_USER_AGENT,
) -> list[ProbeRound]:
    template: tiktok_client.ListingTemplate | None = None
    cookies: Mapping[str, str] | None = None
    if listing in ("api", "both"):
        route = _route_for_proxy(proxy)
        with nullcontext(profile_dir) if profile_dir else TemporaryDirectory() as profile:
            browsers = Browsers(chrome_channel)
            try:
                await browsers.start()
                await browsers.resize(1)
                async with browsers.open_crawl(Path(profile), route, line="probe") as page:
                    template, session = await tiktok_client.capture_listing_template(page, handle)
                    user_agent, cookies = session.user_agent, session.cookies
            finally:
                await browsers.stop()

    results: list[ProbeRound] = []
    async with tiktok_client.HttpSession(proxy) as http_session:
        for round_no in range(1, rounds + 1):
            if round_no > 1 and round_delay > 0:
                await asyncio.sleep(round_delay)
            result = await run_probe_round(
                round_no,
                handle=handle,
                listing=listing,
                proxy=proxy,
                user_agent=user_agent,
                cookies=cookies,
                template=template,
                session=http_session,
            )
            results.append(result)
    return results


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Probe TikTok profiles and listings.")
    parser.add_argument("--handle", default="tiktok")
    parser.add_argument("--proxy")
    parser.add_argument("--listing", choices=("creator", "api", "both"), default="creator")
    parser.add_argument("--rounds", type=int, default=1)
    parser.add_argument("--round-delay", type=float, default=0.0)
    parser.add_argument("--signature-check", action="store_true", help="Check signing offline")
    parser.add_argument("--template-url", help="Use this listing URL for the offline check")
    parser.add_argument("--profile-dir", type=Path)
    parser.add_argument("--chrome-channel", default="chrome")
    parser.add_argument("--json", action="store_true")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.rounds < 1:
        parser.error("--rounds must be at least 1")
    if args.round_delay < 0 or not isfinite(args.round_delay):
        parser.error("--round-delay must be finite and nonnegative")

    try:
        if args.signature_check:
            result = run_signature_check(args.handle, template_url=args.template_url)
            summary = " ".join(f"{key}={value}" for key, value in result.items())
            print(json.dumps(result, ensure_ascii=False) if args.json else summary)
            return 0 if result["ok"] else 1
        results = asyncio.run(
            run_probe(
                handle=args.handle,
                listing=args.listing,
                proxy=args.proxy,
                rounds=args.rounds,
                round_delay=args.round_delay,
                profile_dir=args.profile_dir,
                chrome_channel=args.chrome_channel,
            )
        )
    except (BrowserError, Retry, Wait, OSError, ValueError, tiktok_client.HttpStatusError) as error:
        failure = {"ok": False, "error": str(error)}
        print(json.dumps(failure, ensure_ascii=False) if args.json else f"Probe failed: {error}")
        return 1
    if args.json:
        print(json.dumps([result.to_dict() for result in results], ensure_ascii=False))
    else:
        for result in results:
            status = "ok" if result.ok else result.error or "failed"
            print(
                f"#{result.round_no} @{result.handle} {status} ({result.elapsed_seconds:.2f}s) "
                f"profile={result.profile_ok} creator={result.creator_items} api={result.api_items}"
            )
    return 0 if all(result.ok for result in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())

"""Cover offline signing and live probe orchestration without network access."""

import json
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, Mock, call

import pytest

from video_crawler import probe
from video_crawler.browser import Session
from video_crawler.errors import Retry, Wait
from video_crawler.tiktok_client import CreatorProfile, ListingTemplate, SigningParams, sign_query

HANDLE = "tiktok"
AGENT = "probe-browser"
PROXY = "socks5h://probe%40user:p%3Ass@[::1]:1080"
COOKIES = {"msToken": "browser-session"}
PROFILE = CreatorProfile(HANDLE, None, "sec-id", None, None, False, 42, None, 3, 0)
TEMPLATE = ListingTemplate("aid=1988&count=30&cursor=0", AGENT, COOKIES, SigningParams())


def test_offline_signature_check(capsys: pytest.CaptureFixture[str]) -> None:
    assert probe.main(["--signature-check", "--json"]) == 0
    params = SigningParams()
    assert json.loads(capsys.readouterr().out) == {
        "ok": True,
        "handle": HANDLE,
        "magic_ok": True,
        "query_md5_matches": True,
        "version": params.version,
        "ubcode": params.ubcode,
        "sdk": params.sdk,
    }


def test_signature_check_uses_captured_parameters() -> None:
    params = SigningParams(version="5.4.0", ubcode=7, sdk="2.1.0")
    query = sign_query("aid=1988&msToken=a%2Bb==", AGENT, params=params)
    url = f"https://www.tiktok.com/api/post/item_list/?{query}#fragment"
    result = probe.run_signature_check(HANDLE, template_url=url, user_agent=AGENT)
    assert result["ok"] is True
    assert (result["version"], result["ubcode"], result["sdk"]) == (
        params.version,
        params.ubcode,
        params.sdk,
    )


def test_signature_check_fails_for_a_signature_of_another_query(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    signed = sign_query("aid=1", AGENT)
    monkeypatch.setattr(probe.signing, "sign_query", Mock(return_value=signed))

    assert probe.main(["--signature-check", "--json"]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["magic_ok"] is True
    assert result["query_md5_matches"] is False
    assert result["ok"] is False


@pytest.mark.parametrize("option", [["--rounds", "0"], ["--round-delay", "nan"]])
def test_cli_rejects_invalid_round_options(option: list[str]) -> None:
    with pytest.raises(SystemExit) as raised:
        probe.main(option)
    assert raised.value.code == 2


async def test_creator_probe_uses_http_without_opening_chrome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    profile_client = Mock(return_value=Mock(fetch=AsyncMock(return_value=PROFILE)))
    creator_client = Mock(return_value=Mock(fetch_page=AsyncMock(return_value=([], None))))
    browsers = Mock()
    monkeypatch.setattr(probe, "ProfileClient", profile_client)
    monkeypatch.setattr(probe, "CreatorListingClient", creator_client)
    monkeypatch.setattr(probe, "Browsers", browsers)

    (result,) = await probe.run_probe(handle=HANDLE, proxy=PROXY, user_agent=AGENT)

    browsers.assert_not_called()
    shared_session = profile_client.call_args.kwargs["session"]
    assert isinstance(shared_session, probe.tiktok_client.HttpSession)
    profile_client.assert_called_once_with(AGENT, cookies=None, proxy=PROXY, session=shared_session)
    profile_client.return_value.fetch.assert_awaited_once_with(HANDLE)
    creator_client.assert_called_once_with(AGENT, cookies={}, proxy=PROXY, session=shared_session)
    creator_client.return_value.fetch_page.assert_awaited_once_with(HANDLE, PROFILE.sec_uid)
    assert result.ok and result.creator_items == 0 and result.api_items is None
    assert (result.sec_uid, result.follower_count, result.video_count) == ("sec-id", 42, 3)


@pytest.mark.parametrize(
    "profile", [replace(PROFILE, status_code=10221), replace(PROFILE, private=True)]
)
async def test_probe_stops_for_unavailable_profiles(
    monkeypatch: pytest.MonkeyPatch, profile: CreatorProfile
) -> None:
    monkeypatch.setattr(
        probe,
        "ProfileClient",
        Mock(
            return_value=Mock(
                fetch=AsyncMock(return_value=profile),
            )
        ),
    )
    listing_client = Mock()
    monkeypatch.setattr(probe, "CreatorListingClient", listing_client)

    result = await probe.run_probe_round(
        1, handle=HANDLE, listing="creator", proxy=None, user_agent=AGENT
    )

    listing_client.assert_not_called()
    assert result.profile_ok and not result.ok
    assert result.status_code == profile.status_code
    assert result.error == f"账号状态不可采集（statusCode={profile.status_code}）"


@pytest.mark.parametrize("api_error", [None, Wait(60, "rate limited")])
async def test_both_round_records_counts_and_keeps_partial_results(
    monkeypatch: pytest.MonkeyPatch, api_error: Wait | None
) -> None:
    profile_fetch = AsyncMock(return_value=PROFILE)
    creator_fetch = AsyncMock(return_value=([{"id": "1"}], None))
    post_fetch = AsyncMock(return_value={"itemList": []}, side_effect=api_error)
    post_client = Mock(return_value=Mock(fetch_page=post_fetch))
    monkeypatch.setattr(probe, "ProfileClient", Mock(return_value=Mock(fetch=profile_fetch)))
    monkeypatch.setattr(
        probe, "CreatorListingClient", Mock(return_value=Mock(fetch_page=creator_fetch))
    )
    monkeypatch.setattr(probe.tiktok_client, "PostListingClient", post_client)

    result = await probe.run_probe_round(
        1,
        handle=HANDLE,
        listing="both",
        proxy=PROXY,
        user_agent=AGENT,
        cookies=COOKIES,
        template=TEMPLATE,
    )

    post_client.assert_called_once_with(
        TEMPLATE, referer=f"https://www.tiktok.com/@{HANDLE}", proxy=PROXY
    )
    post_fetch.assert_awaited_once_with("0", sec_uid=PROFILE.sec_uid)
    assert result.profile_ok and result.creator_items == 1
    assert result.api_items == (0 if api_error is None else None)
    assert result.error == (None if api_error is None else str(api_error))
    assert result.ok == (api_error is None)


async def test_api_probe_captures_once_and_reuses_the_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    browser = MagicMock(start=AsyncMock(), resize=AsyncMock(), stop=AsyncMock())
    browsers = Mock(return_value=browser)
    capture = AsyncMock(return_value=(TEMPLATE, Session(COOKIES, AGENT, "146")))
    sleep = AsyncMock()
    rounds = [probe.ProbeRound(i, HANDLE, profile_ok=True, api_items=0) for i in (1, 2, 3)]
    run_round = AsyncMock(side_effect=rounds)
    monkeypatch.setattr(probe, "Browsers", browsers)
    monkeypatch.setattr(probe.tiktok_client, "capture_listing_template", capture)
    monkeypatch.setattr(probe, "run_probe_round", run_round)
    monkeypatch.setattr(probe, "asyncio", Mock(sleep=sleep))

    results = await probe.run_probe(
        handle=HANDLE,
        listing="api",
        proxy=PROXY,
        rounds=3,
        round_delay=0.1,
        chrome_channel="chromium",
    )

    assert results == rounds
    browsers.assert_called_once_with("chromium")
    browser.start.assert_awaited_once()
    browser.resize.assert_awaited_once_with(1)
    page = browser.open_crawl.return_value.__aenter__.return_value
    capture.assert_awaited_once_with(page, HANDLE)
    profile = browser.open_crawl.call_args.args[0]
    assert isinstance(profile, Path) and not profile.exists()
    browser.open_crawl.assert_called_once_with(
        profile,
        {
            "kind": "proxy",
            "protocol": "socks5h",
            "host": "::1",
            "port": 1080,
            "username": "probe@user",
            "password": "p:ss",
        },
        line="probe",
    )
    browser.stop.assert_awaited_once()
    shared_session = run_round.await_args_list[0].kwargs["session"]
    assert isinstance(shared_session, probe.tiktok_client.HttpSession)
    assert run_round.await_args_list == [
        call(
            i,
            handle=HANDLE,
            listing="api",
            proxy=PROXY,
            user_agent=AGENT,
            cookies=COOKIES,
            template=TEMPLATE,
            session=shared_session,
        )
        for i in (1, 2, 3)
    ]
    assert sleep.await_args_list == [call(0.1), call(0.1)]


async def test_capture_failure_stops_browser_and_keeps_specified_profile(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    browser = MagicMock(start=AsyncMock(), resize=AsyncMock(), stop=AsyncMock())
    monkeypatch.setattr(probe, "Browsers", Mock(return_value=browser))
    monkeypatch.setattr(
        probe.tiktok_client, "capture_listing_template", AsyncMock(side_effect=Retry("no template"))
    )

    with pytest.raises(Retry, match="no template"):
        await probe.run_probe(handle=HANDLE, listing="both", profile_dir=tmp_path)

    browser.open_crawl.assert_called_once_with(tmp_path, {"kind": "direct"}, line="probe")
    browser.stop.assert_awaited_once()
    assert tmp_path.is_dir()


def test_live_cli_reports_failed_rounds_as_json(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    results = [
        probe.ProbeRound(1, HANDLE, profile_ok=True, creator_items=0),
        probe.ProbeRound(2, HANDLE, error="request failed"),
    ]
    monkeypatch.setattr(probe, "run_probe", AsyncMock(return_value=results))

    assert probe.main(["--rounds", "2", "--json"]) == 1
    assert json.loads(capsys.readouterr().out) == [result.to_dict() for result in results]

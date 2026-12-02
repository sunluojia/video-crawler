"""X-Gnarly vectors and raw query contracts."""

import hashlib
from itertools import cycle
from urllib.parse import quote

import pytest

from video_crawler.tiktok_client import (
    SigningParams,
    decode_gnarly,
    extract_signing_params,
    gnarly,
    query_param,
    raw_bytes,
    raw_query,
    replace_param,
    sign_query,
    signing_text,
)

QUERY = (
    "aid=1988&app_language=en&app_name=tiktok_web&browser_language=en-US"
    "&browser_name=Mozilla&browser_online=true&browser_platform=Linux x86_64"
    "&channel=tiktok_web&cookie_enabled=true&count=16&coverFormat=2&cursor=0"
    "&device_platform=web_pc&focus_state=true&from_page=user&history_len=2"
    "&is_fullscreen=false&is_page_visible=true&language=en&os=linux&region=US"
    "&screen_height=1080&screen_width=1920&tz_name=Etc/UTC&video_encoding=dash&webcast_language=en"
)
AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/150.0.0.0 Safari/537.36"
)
NOW_MS = 1735689600000
RANDOM = [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.11, 0.22, 0.33]
GOLDEN = (
    "MxxwuuJdKyKE7W-GAGn0TPkK2FoEFNY84dnH7tNf5iXHdHWOfPGePa2IKna/ZSHAsogor3UgLj6crgBT"
    "Md99J8bQD0TwSCbsuVxPX1khq2KTpQrn/VF2GxXI8l-D2/-/YlMXZLGESq2ywdJnrwhoGhaDVSqV1Sk"
    "K81KLMhmTuE-St/Z1ZoGeKwtUDW6lXSxLBykXsaExgI-4lB2U/NxfBxcGLG1OtbjAIg1IOu5rSse0NR"
    "K-FckgGn0Z9fPqQIfT/BOpZAAGOUuP"
)


def test_golden_vector_and_determinism() -> None:
    value = gnarly(QUERY, "", AGENT, now_ms=NOW_MS, random_source=cycle(RANDOM).__next__)
    assert value == GOLDEN
    assert gnarly(QUERY, "", AGENT, now_ms=NOW_MS, random_source=cycle(RANDOM).__next__) == value
    assert raw_bytes(value)[0] == 0x4B

    timestamp_seconds = NOW_MS // 1000
    timestamp_field = (NOW_MS * 1000) % 2147483648
    assert decode_gnarly(value) == {
        0: timestamp_seconds ^ 1245783967 ^ timestamp_field ^ 1,
        1: 1,
        2: 0,
        3: hashlib.md5(QUERY.encode()).hexdigest(),
        4: "d41d8cd98f00b204e9800998ecf8427e",
        5: hashlib.md5(AGENT.encode()).hexdigest(),
        6: timestamp_seconds,
        7: 1245783967,
        8: timestamp_field,
        9: "5.1.0",
    }


def test_site_version_and_counters_round_trip() -> None:
    value = gnarly(
        QUERY,
        "body",
        AGENT,
        version="5.3.3",
        ubcode=14,
        counters=(3, 2),
        extra={10: "2.0.0.569", 11: 1, 14: 65025, 15: 65024, 16: 0xFFFFFFFF},
        now_ms=NOW_MS,
        random_source=cycle(RANDOM).__next__,
    )
    fields = decode_gnarly(value)
    assert not value.endswith("=")
    assert raw_bytes(value)[0] == 0x4B
    assert fields[2] == 14
    assert fields[4] == hashlib.md5(b"body").hexdigest()
    assert fields[9] == "5.3.3"
    assert fields[10] == "2.0.0.569"
    assert fields[11] == 1
    assert (fields[12], fields[13]) == (3, 2)
    assert fields[14] == 65025
    assert fields[15] == 65024
    assert 16 in fields


def test_raw_query_and_signing_text_preserve_encoded_values_and_order() -> None:
    query = "browser_platform=Linux%20x86_64&X-Bogus=old&cursor=0&X-Dynosaur=a/b&msToken=a%2Bb=="
    url = f"https://www.tiktok.com/api/post/item_list/?{query}&X-Gnarly=old#fragment"
    assert raw_query(url) == f"{query}&X-Gnarly=old"
    assert signing_text(raw_query(url)) == (
        "browser_platform=Linux%20x86_64&cursor=0&X-Dynosaur=a/b&msToken=a%2Bb=="
    )


def test_query_param_reads_raw_value_and_replace_param_preserves_position() -> None:
    query = "name=Linux%20x86_64&cursor=0&msToken=a%2Bb==&blank="
    assert query_param(query, "msToken") == "a%2Bb=="
    assert query_param(query, "blank") == ""
    assert query_param(query, "missing") is None
    assert replace_param(query, "cursor", "16") == (
        "name=Linux%20x86_64&cursor=16&msToken=a%2Bb==&blank="
    )
    assert replace_param(query, "count", "16") == f"{query}&count=16"
    assert replace_param("", "count", "16") == "count=16"


def test_sign_query_appends_fresh_signatures_after_original_fields() -> None:
    tail = "browser_language=en%20US&X-Dynosaur=keep&msToken=abc=="
    query = f"aid=1988&X-Bogus=old&{tail}&X-Gnarly=old"
    text = f"aid=1988&{tail}"
    params = SigningParams(version="5.4.0", ubcode=7, sdk="2.1.0", counters=(6, 4))
    result = sign_query(query, AGENT, params=params)

    prefix, value = result.rsplit("&X-Gnarly=", 1)
    assert prefix == f"{text}&X-Bogus=1"
    fields = decode_gnarly(value)
    assert fields[3] == hashlib.md5(text.encode()).hexdigest()
    assert (fields[2], fields[9], fields[10]) == (7, "5.4.0", "2.1.0")
    assert (fields[12], fields[13]) == (6, 4)
    assert fields[11] == 1
    marker = fields[14]
    assert isinstance(marker, int) and marker >> 16 == 1
    assert {15, 16} <= fields.keys()


def test_extract_signing_params_reads_encoded_signature_and_uses_missing_sdk_default() -> None:
    params = SigningParams(version="5.4.0", ubcode=7, sdk="2.1.0")
    assert extract_signing_params(sign_query("aid=1988", AGENT, params=params)) == params
    assert extract_signing_params(f"aid=1988&X-Gnarly={quote(GOLDEN, safe='')}") == SigningParams(
        version="5.1.0", ubcode=0
    )


@pytest.mark.parametrize("query", ["aid=1988", "X-Gnarly=", "X-Gnarly=bad%21", "X-Gnarly=uuuu"])
def test_extract_signing_params_uses_defaults_without_valid_signature(query: str) -> None:
    assert extract_signing_params(query) == SigningParams()

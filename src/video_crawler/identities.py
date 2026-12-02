"""身份池，见爬取方案第 3 节。

一个身份就是一个真 Chrome 的资料目录。静态采集身份按线路独立保存，由采集任务打开。
其余身份共用原有预热池。Cookie 和 token 只放内存，重启后从已有资料目录恢复。
"""

import asyncio
import json
import logging
import os
import random
import re
import shutil
import time
from collections import Counter, OrderedDict, deque
from collections.abc import Collection
from contextlib import nullcontext, suppress
from dataclasses import dataclass, replace
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, Literal
from uuid import uuid4

from patchright.async_api import Error as BrowserError
from patchright.async_api import Page, Response
from redis.exceptions import RedisError

from video_crawler import tiktok
from video_crawler.browser import Browsers, Session, session_of
from video_crawler.errors import WARM_EMPTY_WAIT, Retry, Wait, crawl_identity_hold
from video_crawler.scheduler import CRAWL, STATIC_BACKOFF, STATIC_IDENTITY_WAIT, Lease, Scheduler
from video_crawler.settings import Settings
from video_crawler.store import RETIRED_SHOWN, RETIRED_SINCE, IdentityStore

log = logging.getLogger(__name__)

TOKEN_TTL = 30 * 60
"""token 按 30 分钟过期算，实际寿命待实测。"""
REFRESH_AFTER = 25 * 60
CHECK_EVERY = 12
WARM_TIMEOUT = 45_000
STATIC_WARM_TIMEOUT = 10
STATIC_WARM_RECHECK = 60
WARM_RETRY_AFTER = 60
WARM_LOCAL_WAIT = "warm_local_wait"
"""同一资料预热失败后稍后再试，让其他资料先用预热名额。"""
DOWNLOAD_IDENTITY_WAIT = 60
"""待取链的下载等身份的上限，超时退回时不扣尝试。"""
COUNTED_FAILS = 3
"""连续失败到这个数就不计入可用身份，后台先补一个新的。"""
MAX_FACTOR = 2
"""新身份最多补到目标的两倍，处于冷却的身份仍占位置。"""
RETIRE_FAILS = 6
LISTING_OK_WINDOW = 10 * 60
COOLDOWN, MAX_COOLDOWN = 60, 30 * 60
RECENT = 3600
"""账号池页面的比率按最近一小时算。"""
IDENTITY_ID = re.compile(r"[0-9a-f]{12}")
type DownloadCredentials = tuple[str, str]  # User-Agent, tt_chain_token
type IdentityRecord = dict[str, str | int | float | bool | None]


async def _warm_home(page: Page, timeout: int = WARM_TIMEOUT) -> Response | None:
    return await page.goto(tiktok.HOME, wait_until="domcontentloaded", timeout=timeout)


async def has_ttwid(page: Page) -> bool:
    cookies = await page.context.cookies(tiktok.HOME)
    return any(cookie["name"] == "ttwid" and cookie["value"] for cookie in cookies)


@dataclass
class Identity:
    id: str
    fails: int = 0
    """连续失败次数，只有下载被拒（403）才算身份的失败。"""
    cooldown_until: float = 0
    last_used_at: float = 0
    warmed_at: float = 0
    browser: str | None = None
    retired_at: float | None = None
    retire_reason: str | None = None
    session: Session | None = None
    busy: bool = False
    warm_retry_at: float = 0
    listing_fails: int = 0
    """连续空正文次数，拿到真实作品列表后清零。"""
    listing_refresh_at: float | None = None
    """列表冷却的单调时钟截止。高失败身份预热成功后清掉截止，等待一次复验。"""
    listing_probe: bool = False
    """本次借用用于列表复验。"""
    warm_retry_count: int = 0
    static_line: str | None = None
    static_risk: str | None = None
    static_ready_at: float = 0
    static_updated_at: float = 0
    warmed: bool = False

    @property
    def listing_healthy(self) -> bool:
        return self.listing_fails < COUNTED_FAILS

    @property
    def consecutive_failures(self) -> int:
        return max(self.fails, self.listing_fails)

    def record(self) -> IdentityRecord:
        return {
            "id": self.id,
            "fails": self.fails,
            "listing_fails": self.listing_fails,
            "cooldown_until": self.cooldown_until,
            "last_used_at": self.last_used_at,
            "warmed_at": self.warmed_at,
            "browser": self.browser,
            "retired_at": self.retired_at,
            "retire_reason": self.retire_reason,
            **(
                {
                    "static_line": self.static_line,
                    "static_risk": self.static_risk,
                    "static_ready_at": self.static_ready_at,
                    "static_updated_at": self.static_updated_at,
                    "warmed": self.warmed,
                }
                if self.static_line is not None
                else {}
            ),
        }

    def fresh(self, now: float, seconds: float = TOKEN_TTL) -> bool:
        return bool(self.session and self.session.token) and now - self.warmed_at < seconds


class IdentityPool:
    def __init__(
        self, settings: Settings, store: IdentityStore, scheduler: Scheduler, browsers: Browsers
    ) -> None:
        self._root = settings.profile_root
        self._store, self._scheduler, self._browsers = store, scheduler, browsers
        self._keep_profile_dirs = settings.preserve_profiles
        self._crawl_policy = settings.crawl_policy_enabled
        self.static_crawl_allowed = not settings.crawl_require_dynamic_proxy
        self._static_warm_until = 0.0
        self._warm_lease_lock = asyncio.Lock()
        self._listing_hold = (
            settings.crawl_empty_session_hold_seconds if self._crawl_policy else COOLDOWN
        )
        self._listing_ok_at: OrderedDict[str, float] = OrderedDict()
        """最近两个成功身份，足以判断是否有另一个身份近期拿到了列表。"""
        self._warm_recovery = settings.crawl_warm_recovery_min_seconds if self._crawl_policy else 0
        self._last_warm_started: float | None = None
        self._warm_wait_until = self._warm_pressure_until = 0.0
        self._active_warms = 0
        self.target = 0
        """要保持的可用身份数，账号池页面设置，调度中心随心跳按设备分摊下发；拿到之前不新建。"""
        self.warm_slots = 0
        """预热并发随心跳下发，第一次心跳之前暂不开始。"""
        self.browser: str | None = None
        """本机 Chrome 主版本，第一次预热后得知。"""
        self.identities: dict[str, Identity] = {}
        self._warming: dict[str, Identity] = {}
        self._wake = asyncio.Event()
        self._available_changed = asyncio.Event()
        self._avoid: list[str] = []
        """上次预热失败的线路，下次避开。"""
        self._recent: deque[tuple[float, str, bool]] = deque()
        self._short_since: float | None = None
        """可用身份从什么时候开始少于目标，每次心跳取快照时更新。"""
        self._dirty: dict[str, IdentityRecord] = {}
        self._retired: deque[Identity] = deque(maxlen=RETIRED_SHOWN)
        self._retired_static_dirs: set[Path] = set()

    async def restore(self) -> None:
        """加载本机元数据并重新预热已有的 Chrome 资料目录。"""
        records = {record["id"]: record for record in await asyncio.to_thread(self._store.records)}
        bindings = self._restore_static_bindings(records)
        known = self._restore_records(records, bindings)
        self._restore_pooled_profiles(known)
        self._collect_retired_static_profiles()
        await self._clean_retired_static_profiles()

    @staticmethod
    def _static_record_updated_at(record: dict) -> float:
        # Legacy bindings predate the timestamp for same-generation updates.
        return max(record.get("static_updated_at", 0), record.get("last_used_at", 0))

    def _restore_static_bindings(self, records: dict[str, dict]) -> dict[str, str]:
        bindings = {}
        for path in (self._root / "static" / ".bindings").glob("*.json"):
            local = json.loads(path.read_text(encoding="utf-8"))
            line, identity_id = local["static_line"], local["id"]
            if not IDENTITY_ID.fullmatch(identity_id):
                continue
            bindings[line] = identity_id
            remote = records.get(identity_id, {})
            if self._static_record_updated_at(remote) >= self._static_record_updated_at(local):
                merged = {**local, **remote, "static_line": line}
            else:
                merged = {**remote, **local}
            merged["warmed"] = bool(local.get("warmed") or remote.get("warmed"))
            retired = local if local.get("retired_at") is not None else remote
            if retired.get("retired_at") is not None:
                merged.update(
                    retired_at=retired["retired_at"], retire_reason=retired.get("retire_reason")
                )
            records[identity_id] = merged
            if merged != remote:
                self._dirty[identity_id] = merged
        return bindings

    def _restore_records(self, records: dict[str, dict], bindings: dict[str, str]) -> set[str]:
        listing_refresh_at = time.monotonic() + self._listing_hold
        known = set()
        for identity_id, record in records.items():
            if not IDENTITY_ID.fullmatch(identity_id):
                continue
            identity = Identity(**record)
            known.add(identity_id)
            if identity.retired_at is not None:
                self.identities.pop(identity_id, None)
                self._retired.append(identity)
            elif (
                identity.static_line is not None
                and bindings.get(identity.static_line) != identity_id
            ):
                # Redis may still hold the active record of a superseded generation.
                self._mark_retired(identity, "静态线路已更换身份", time.time())
            elif identity.static_line is None and not self.profile(identity).is_dir():
                self.retire(identity, "资料目录不见了")
            else:
                if not identity.listing_healthy:
                    identity.listing_refresh_at = listing_refresh_at
                self.identities[identity_id] = identity
        return known

    def _restore_pooled_profiles(self, known: set[str]) -> None:
        if self._root.is_dir():
            for path in self._root.iterdir():
                if path.name not in known and IDENTITY_ID.fullmatch(path.name) and path.is_dir():
                    self.identities[path.name] = Identity(path.name)

    def _collect_retired_static_profiles(self) -> None:
        static_root = self._root / "static"
        if static_root.is_dir():
            active = {item.id for item in self.identities.values() if item.static_line is not None}
            self._retired_static_dirs.update(
                path for path in static_root.iterdir()
                if IDENTITY_ID.fullmatch(path.name) and path.name not in active and path.is_dir()
            )

    def _commit_static(self, identity: Identity, updated: Identity) -> None:
        line = updated.static_line
        assert line is not None
        previous_update = max(identity.static_updated_at, identity.last_used_at)
        updated.static_updated_at = max(time.time(), previous_update + 0.000001)
        record = updated.record()
        self._save_static_binding(line, record)
        vars(identity).update(vars(updated))
        self._dirty[identity.id] = record

    def _save_static_binding(self, line: str, record: IdentityRecord) -> None:
        directory = self._root / "static" / ".bindings"
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"{sha256(line.encode()).hexdigest()}.json"
        with NamedTemporaryFile(mode="w", dir=directory, encoding="utf-8", delete=False) as stream:
            temporary = Path(stream.name)
            try:
                json.dump(record, stream)
                stream.flush()
                os.fsync(stream.fileno())
                stream.close()
                temporary.replace(path)
            finally:
                temporary.unlink(missing_ok=True)

    async def _clean_retired_static_profiles(self) -> None:
        static_root = self._root.resolve() / "static"
        for profile in tuple(self._retired_static_dirs):
            if profile.resolve() != static_root / profile.name:
                log.warning("跳过静态资料目录清理：%s 指向资料根目录之外", profile)
                self._retired_static_dirs.discard(profile)
                continue
            try:
                await self._browsers.remove_profile(profile)
            except FileNotFoundError:
                pass
            except (BrowserError, OSError) as error:
                log.warning("退休的静态资料目录暂未清理：%s：%s", profile, error)
                continue
            self._retired_static_dirs.discard(profile)

    async def persist(self) -> None:
        await self._clean_retired_static_profiles()
        pending = self._dirty.copy()
        if not pending:
            return
        write = asyncio.create_task(asyncio.to_thread(self._store.save, pending.values()))
        try:
            await asyncio.shield(write)
        except asyncio.CancelledError:
            # 退出会再刷一次最新状态，先等旧的 Redis 写入完成。
            await asyncio.gather(write, return_exceptions=True)
            raise
        for key, record in pending.items():
            if self._dirty.get(key) is record:
                del self._dirty[key]

    async def persist_loop(self) -> None:
        while True:
            try:
                await self.persist()
            except RedisError as error:
                log.warning("身份元数据写入 Redis 失败，稍后重试：%s", error)
            await asyncio.sleep(1)

    def profile(self, identity: Identity) -> Path:
        root = self._root / "static" if identity.static_line is not None else self._root
        return root / identity.id

    def summary(self) -> dict[str, int]:
        """采集可用数含正在使用的健康身份。"""
        now = time.time()
        states = Counter(
            self._state(identity, now)
            for identity in self.identities.values()
            if identity.static_line is None
        )
        return {
            "target": self.target,
            "ready": states["ready"] + states["in_use"],
            "in_use": states["in_use"],
            "warming": len(self._warming),
            "cooling": states["cooling"],
            "total": states.total(),
        }

    def snapshot(self) -> dict[str, Any]:
        """随心跳报给调度中心，供账号池页面显示；不含 Cookie 和 token。见爬取方案第 6.3 节。"""
        now = time.time()
        while self._recent and self._recent[0][0] < now - RECENT:
            self._recent.popleft()
        summary = self.summary()
        short = summary["ready"] < self.target
        self._short_since = (self._short_since or now) if short else None
        total = Counter(name for _, name, _ in self._recent)
        failed = Counter(name for _, name, ok in self._recent if not ok)
        shown = list(self.identities.values())
        shown.extend(
            identity for key, identity in self._warming.items() if key not in self.identities
        )
        shown += [
            item
            for item in reversed(self._retired)
            if item.retired_at is not None and item.retired_at >= now - RETIRED_SINCE
        ]
        return {
            **summary,
            "short_since": self._short_since,
            "warm_total": total["warm"],
            "warm_failed": failed["warm"],
            "list_total": total["list"],
            "list_empty": failed["list"],
            "download_total": total["download"],
            "download_blocked": failed["download"],
            "items": [self._item(identity, now) for identity in shown],
        }

    def note(self, name: str, ok: bool) -> None:
        """记一次结果：warm 预热、list 作品列表请求（空内容算失败）、download 下载（403 算失败）"""
        self._recent.append((time.time(), name, ok))

    def _state(self, identity: Identity, now: float) -> str:
        if identity.retired_at:
            return "retired"
        if identity.id in self._warming:
            return "warming"
        if not identity.listing_healthy or identity.cooldown_until > now:
            return "cooling"
        if not self._usable_session(identity, now):
            return "stale"
        return "in_use" if identity.busy else "ready"

    def _item(self, identity: Identity, now: float) -> IdentityRecord:
        record = identity.record()
        return {
            **record,
            **{key: record[key] or None for key in ("cooldown_until", "last_used_at", "warmed_at")},
            "fails": identity.consecutive_failures,
            "state": self._state(identity, now),
            "token_expires_at": identity.warmed_at + TOKEN_TTL if identity.fresh(now) else None,
        }

    # ---- 用身份 ----

    def _usable_session(self, identity: Identity, now: float) -> bool:
        return (
            identity.cooldown_until <= now
            and (identity.static_line is not None or identity.browser == self.browser)
            and identity.fresh(now)
        )

    def available(self) -> list[Identity]:
        now = time.time()
        return [
            identity
            for identity in self.identities.values()
            if identity.static_line is None
            and not identity.busy
            and self._usable_session(identity, now)
        ]

    def available_for_crawl(self) -> list[Identity]:
        """可领采集的空闲身份，健康身份用尽时才返回待复验身份。"""
        ready = [identity for identity in self.available() if identity.listing_refresh_at is None]
        return [identity for identity in ready if identity.listing_healthy] or ready

    def take(
        self,
        *,
        preferred_id: str | None = None,
        preferred_ids: Collection[str] = (),
        for_listing: bool = False,
    ) -> Identity:
        """优先用指定的空闲身份（含同线路热上下文身份），其次按连续失败次数和上次使用时间排序。"""
        ready = self.available_for_crawl() if for_listing else self.available()
        if not ready:
            if for_listing and self.available():
                raise crawl_identity_hold()
            raise Wait(10, "没有可用身份")
        identity = min(
            ready,
            key=lambda item: (
                item.id != preferred_id,
                item.id not in preferred_ids,
                item.consecutive_failures,
                item.last_used_at,
            ),
        )
        identity.busy = True
        identity.listing_probe = for_listing and not identity.listing_healthy
        return identity

    def take_static(self, line: str) -> Identity:
        """只借同一条静态线路的资料，新线路直接从独立的空资料启动。"""
        identity = next(
            (item for item in self.identities.values() if item.static_line == line), None
        )
        now = time.time()
        if identity is not None:
            remaining = max(identity.cooldown_until, identity.static_ready_at) - now
            if identity.busy or remaining > 0:
                raise Wait(
                    max(1, remaining),
                    "静态线路的身份正在使用或冷却",
                    CRAWL,
                    code=STATIC_IDENTITY_WAIT,
                )
            if identity.static_risk is not None:
                self.retire(identity, identity.static_risk)
                identity = None
        if identity is None:
            identity = Identity(uuid4().hex[:12], static_line=line)
            self._commit_static(identity, identity)
            self.identities[identity.id] = identity
        identity.busy = True
        return identity

    async def warm_static(self, identity: Identity, page: Page) -> bool:
        try:
            async with asyncio.timeout(STATIC_WARM_TIMEOUT):
                response = await _warm_home(page, STATIC_WARM_TIMEOUT * 1000)
                if response is not None and response.status >= 400:
                    return False
                while not await has_ttwid(page):
                    await asyncio.sleep(0.25)
        except (TimeoutError, BrowserError):
            return False
        self._commit_static(identity, replace(identity, warmed=True))
        return True

    def give_back_static(
        self, identity: Identity, outcome: str, session: Session | None, retry_after: int | None
    ) -> None:
        now = time.time()
        updated = replace(identity, busy=False, last_used_at=now)
        risky = outcome in {"suspect", "rate_limited", "throttled"}
        if outcome != "unused":
            updated.static_ready_at = now + random.uniform(2, 4)
        if risky:
            updated.static_risk = outcome
            updated.cooldown_until = max(
                updated.cooldown_until, now + max(self._listing_hold, COOLDOWN, retry_after or 0)
            )
            updated.session, updated.warmed_at = None, 0
        elif session is not None and outcome == "normal":
            self._refresh_session(updated, session)
        try:
            self._commit_static(identity, updated)
        finally:
            identity.busy = False
        if risky:
            self._browsers.invalidate(self.profile(identity))

    def has_pooled_download_session(self) -> bool:
        now = time.time()
        return any(
            item.static_line is None and self._usable_session(item, now)
            for item in self.identities.values()
        )

    async def take_for_download(self) -> Identity:
        """等正在取链或采集的身份释放。没有有效会话时，交回调度中心稍后重试。"""
        try:
            async with asyncio.timeout(DOWNLOAD_IDENTITY_WAIT):
                while True:
                    self._available_changed.clear()
                    try:
                        return self.take()
                    except Wait:
                        if not self.has_pooled_download_session():
                            raise
                    await self._available_changed.wait()
        except TimeoutError:
            raise Wait(10, "等待身份取链超时") from None

    def download_credentials(self, identity_id: str) -> DownloadCredentials | None:
        """读取可用会话，不占用资料目录。采集在进行时也可以复用同身份的缓存。"""
        identity = self.identities.get(identity_id)
        if identity is None or not self._usable_session(identity, time.time()):
            return None
        session = identity.session
        assert session is not None and session.token
        return session.user_agent, session.token

    def give_back(
        self,
        identity: Identity,
        result: Literal["neutral", "ok", "blocked", "listing_ok", "empty_response"] = "neutral",
    ) -> None:
        """归还身份，并根据下载或作品列表的结果更新对应的失败计数。"""
        now = time.time()
        identity.busy, identity.last_used_at = False, now
        probe, identity.listing_probe = identity.listing_probe, False
        self._available_changed.set()
        if result == "blocked":
            self._block(identity, now)
        elif result in ("ok", "listing_ok") and identity.cooldown_until <= now:
            identity.fails = 0

        if result == "listing_ok":
            identity.listing_fails, identity.listing_refresh_at = 0, None
            self._listing_ok_at[identity.id] = time.monotonic()
            self._listing_ok_at.move_to_end(identity.id)
            if len(self._listing_ok_at) > 2:
                self._listing_ok_at.popitem(last=False)
        elif result == "empty_response" or probe:
            self._listing_failed(identity, empty=result == "empty_response")
        if identity.retired_at is None:
            self._save_use(identity, now)

    def _listing_failed(self, identity: Identity, *, empty: bool) -> None:
        if empty:
            identity.listing_fails += 1
        if identity.listing_healthy:
            return
        self._browsers.invalidate(self.profile(identity))
        now = time.monotonic()
        if (
            empty
            and identity.listing_fails >= RETIRE_FAILS
            and any(
                key != identity.id and now - ok_at <= LISTING_OK_WINDOW
                for key, ok_at in self._listing_ok_at.items()
            )
        ):
            self.retire(identity, f"作品列表连续 {identity.listing_fails} 次空正文")
            return
        identity.listing_refresh_at = now + self._listing_hold
        self._wake.set()

    def record_download(
        self, identity_id: str, *, blocked: bool, succeeded: bool = False, token: str | None = None
    ) -> None:
        """回记下载结果，保留该身份当前的借用状态。"""
        self.note("download", not blocked)
        identity = self.identities.get(identity_id)
        if identity is None or identity.static_risk is not None:
            return
        now = time.time()
        updated = replace(identity) if identity.static_line is not None else identity
        if blocked:
            self._block(updated, now, token)
        elif (
            succeeded
            and identity.cooldown_until <= now
            and identity.session is not None
            and (token is None or identity.session.token == token)
        ):
            # 并发下载中的旧会话成功不能清掉新会话的失败次数。
            updated.fails = 0
        else:
            return
        if updated is not identity:
            self._commit_static(identity, updated)
        self._save_use(identity, now)

    def _block(self, identity: Identity, now: float, token: str | None = None) -> None:
        identity.fails += 1
        identity.cooldown_until = now + min(COOLDOWN * 2 ** (identity.fails - 1), MAX_COOLDOWN)
        if token is None or (identity.session is not None and identity.session.token == token):
            identity.session = None
        self._wake.set()
        self._available_changed.set()

    def _save_use(self, identity: Identity, now: float) -> None:
        if identity.fails >= RETIRE_FAILS and not identity.busy:
            return self.retire(identity, f"下载连续 {identity.fails} 次被拒")
        if identity.static_line is None:
            self._dirty[identity.id] = identity.record()
        if not identity.fresh(now, REFRESH_AFTER):
            self._wake.set()

    def refreshed(self, identity: Identity, session: Session) -> None:
        """用浏览器时顺带拿到了新的 Cookie。"""
        if identity.static_line is None:
            self._refresh_session(identity, session)
        else:
            updated = replace(identity)
            if self._refresh_session(updated, session):
                self._commit_static(identity, updated)

    @staticmethod
    def _refresh_session(identity: Identity, session: Session) -> bool:
        now = time.time()
        if session.token and identity.cooldown_until <= now:
            if identity.static_line is not None:
                identity.browser = session.browser
            identity.session, identity.warmed_at = session, now
            identity.warm_retry_at = 0
            return True
        return False

    def refresh(self, identity: Identity) -> None:
        """账号池页面要求立即刷新：当作过期，后台循环下一个就预热它。"""
        self._browsers.invalidate(self.profile(identity))
        updated = replace(identity) if identity.static_line is not None else identity
        if updated.listing_healthy:
            updated.warmed_at = 0
        updated.warm_retry_at = 0
        if updated is not identity:
            self._commit_static(identity, updated)
        self._wake.set()
        self._available_changed.set()

    # ---- 后台补充和刷新 ----

    def configure(self, target: int, warm_slots: int) -> None:
        if (target, warm_slots) != (self.target, self.warm_slots):
            self.target, self.warm_slots = target, warm_slots
            self._wake.set()

    def _under_pressure(self, now: float) -> bool:
        return self._crawl_policy and (
            now < self._warm_pressure_until
            or any(identity.listing_fails >= COUNTED_FAILS for identity in self.identities.values())
        )

    def _warm_delay(self, now: float) -> float:
        until = self._warm_wait_until
        if (
            self._warm_recovery
            and self._last_warm_started is not None
            and self._under_pressure(now)
        ):
            until = max(until, self._last_warm_started + self._warm_recovery)
        return max(0, until - now)

    def pause_static_warm(self, seconds: float) -> None:
        if self.static_crawl_allowed:
            self._static_warm_until = max(self._static_warm_until, time.monotonic() + seconds)
            self._wake.set()

    async def run(self) -> None:
        jobs: set[asyncio.Task[None]] = set()

        def finished(job: asyncio.Task[None]) -> None:
            jobs.discard(job)
            self._wake.set()

        try:
            async with asyncio.TaskGroup() as group:
                while True:
                    self._wake.clear()
                    now = time.monotonic()
                    delay = max(self._warm_delay(now), self._static_warm_until - now)
                    slots = self.warm_slots - len(jobs)
                    if self._warm_recovery and self._under_pressure(now):
                        slots = min(slots, 1 - len(jobs))
                    for _ in range(0 if delay else slots):
                        identity = self._next()
                        if identity is None:
                            break
                        identity.busy = True
                        self._warming[identity.id] = identity
                        job = group.create_task(self._attempt(identity))
                        jobs.add(job)
                        job.add_done_callback(finished)
                    with suppress(TimeoutError):
                        await asyncio.wait_for(self._wake.wait(), delay or CHECK_EVERY)
        finally:
            # 关闭时也释放已预留但还未来得及启动的身份。
            for identity in self._warming.values():
                identity.busy = False
            self._warming.clear()

    async def _attempt(self, identity: Identity) -> None:
        retry_delay: float = CHECK_EVERY
        retry_profile = True
        profile = self.profile(identity)
        created_here = False
        try:
            if self._keep_profile_dirs and identity.id not in self.identities:
                with suppress(FileExistsError):
                    profile.mkdir(parents=True)
                    created_here = True
            if await self._warm(identity):
                return
        except Wait as wait:
            if wait.code == WARM_LOCAL_WAIT:
                return
            log.info("预热等线路：%s", wait.reason)
            if self._crawl_policy and wait.code == WARM_EMPTY_WAIT:
                until = time.monotonic() + max(1, wait.seconds)
                self._warm_wait_until = max(self._warm_wait_until, until)
                self._warm_pressure_until = max(
                    self._warm_pressure_until, until + self._warm_recovery
                )
                self._wake.set()
                return
            retry_delay = max(retry_delay, wait.seconds)
            retry_profile = False
        except Exception:
            log.exception("身份 %s 预热异常", identity.id)
        finally:
            identity.busy = False
            self._warming.pop(identity.id)
            self._available_changed.set()
            if identity.id in self.identities and identity.fails >= RETIRE_FAILS:
                self._save_use(identity, time.time())
            elif identity.id not in self.identities and (
                not self._keep_profile_dirs or (created_here and identity.retired_at is None)
            ):
                shutil.rmtree(profile, ignore_errors=True)
        if retry_profile:
            identity.warm_retry_at = time.time() + WARM_RETRY_AFTER
        await asyncio.sleep(retry_delay)

    def _next(self) -> Identity | None:
        """先恢复缺少的可用身份，再提前刷新还有效的会话。"""
        if not self.target:
            return None
        now, monotonic_now = time.time(), time.monotonic()

        def ready(identity: Identity) -> bool:
            return identity.consecutive_failures < COUNTED_FAILS and self._usable_session(
                identity, now
            )

        pooled = [item for item in self.identities.values() if item.static_line is None]
        available = sum(ready(identity) for identity in pooled)
        candidates = [
            identity
            for identity in pooled
            if not identity.busy
            and identity.cooldown_until <= now
            and identity.warm_retry_at <= now
            and (
                identity.listing_refresh_at is None or identity.listing_refresh_at <= monotonic_now
            )
        ]
        if available >= self.target:
            return min(
                (
                    identity
                    for identity in candidates
                    if identity.listing_refresh_at is not None
                    or not identity.fresh(now, REFRESH_AFTER)
                ),
                key=lambda identity: (not identity.listing_healthy, identity.warmed_at),
                default=None,
            )
        # 正在刷新但仍有有效会话的身份已计在 available 里。
        pending = sum(
            identity.consecutive_failures < COUNTED_FAILS and not ready(identity)
            for identity in self._warming.values()
        )
        if available + pending >= self.target:
            return None
        stale = min(
            (
                identity
                for identity in candidates
                if identity.listing_refresh_at is not None
                or not self._usable_session(identity, now)
            ),
            key=lambda identity: (
                identity.consecutive_failures,
                identity.warm_retry_at,
                identity.warmed_at,
            ),
            default=None,
        )
        if stale is not None and stale.consecutive_failures < COUNTED_FAILS:
            return stale
        pending_new = sum(key not in self.identities for key in self._warming)
        if len(pooled) + pending_new < self.target * MAX_FACTOR:
            return Identity(uuid4().hex[:12])
        return stale

    async def _warm_lease(self, bootstrap: bool) -> Lease:
        async with self._warm_lease_lock if self.static_crawl_allowed else nullcontext():
            if self._static_warm_until > time.monotonic():
                raise Wait(1, "静态线路预热等待", code=WARM_LOCAL_WAIT)
            try:
                lease = await self._scheduler.lease(
                    CRAWL, avoid=self._avoid, purpose="warm", warm_bootstrap=bootstrap
                )
            except Wait as wait:
                if wait.code == STATIC_BACKOFF:
                    self.pause_static_warm(max(1, wait.seconds))
                raise
            if lease.static_proxy:
                self.pause_static_warm(STATIC_WARM_RECHECK)
                await self._scheduler.release(lease, "unused")
                raise Wait(STATIC_WARM_RECHECK, "静态线路由采集任务启动独立身份")
            return lease

    async def _warm(self, identity: Identity) -> bool:
        """预热：打开首页等页面数据出现，拿到 tt_chain_token 才算成功。新建的成功后才加入身份池。"""
        session_now = time.time()
        bootstrap = self._crawl_policy and not any(
            item.static_line is None
            and item.listing_refresh_at is None
            and self._usable_session(item, session_now)
            for item in self.identities.values()
        )
        lease = await self._warm_lease(bootstrap)
        warm_started_at = time.monotonic()
        session, detail = None, "预热没拿到 tt_chain_token"
        started = skipped = False
        try:
            self._check_warm_start()
            async with self._browsers.open(
                self.profile(identity), lease.route, warming=True
            ) as page:
                # 等 Chrome 槽位期间可能进入压力期。首页发出前再次确认，按实际发出计时。
                now = self._check_warm_start()
                if self._crawl_policy:
                    self._record_warm_start(now)
                self._active_warms += 1
                started = True
                await _warm_home(page)
                await page.wait_for_selector(
                    f"#{tiktok.DATA_ID}", state="attached", timeout=WARM_TIMEOUT
                )
                session = await session_of(page)
        except Wait as wait:
            skipped = wait.code == WARM_LOCAL_WAIT
            raise
        except (BrowserError, Retry) as error:
            detail = f"预热失败：{error}"
        finally:
            if started:
                self._active_warms -= 1
            ok = bool(session and session.token)
            log.info(
                "identity_warm %s",
                json.dumps(
                    {
                        "identity_id": identity.id,
                        "task_id": None,  # 后台预热只绑定线路租约，不属于采集任务。
                        "lease_id": lease.id,
                        "proxy_line": lease.line,
                        "warm_elapsed_ms": round((time.monotonic() - warm_started_at) * 1000),
                        "retry_count": identity.warm_retry_count,
                        "outcome": "skipped" if skipped else "ok" if ok else "failed",
                    }
                ),
            )
            if not skipped:
                identity.warm_retry_count = 0 if ok else identity.warm_retry_count + 1
                self.note("warm", ok)
            await self._scheduler.release(
                lease, "normal" if ok or skipped else "suspect", None if ok or skipped else detail
            )
        if session is None or not ok:
            self._avoid = [lease.line]
            log.info("身份 %s %s", identity.id, detail)
            return False
        self._avoid = []
        log.info("身份 %s 预热好了", identity.id)
        self.browser = identity.browser = session.browser
        self.refreshed(identity, session)
        if identity.session is session:
            identity.listing_refresh_at = None
        self._dirty[identity.id] = identity.record()
        self.identities[identity.id] = identity
        for other in list(self.identities.values()):
            if other.static_line is None and other.browser != self.browser and not other.busy:
                self.retire(other, f"Chrome 从 {other.browser} 换成了 {self.browser}")
        return True

    def _check_warm_start(self) -> float:
        now = time.monotonic()
        if self._warm_delay(now) or (
            self._warm_recovery and self._active_warms and self._under_pressure(now)
        ):
            raise Wait(1, "本机预热等待，首页请求尚未发出", code=WARM_LOCAL_WAIT)
        return now

    def _record_warm_start(self, now: float) -> None:
        self._last_warm_started = now
        if self._under_pressure(now):
            self._warm_pressure_until = max(self._warm_pressure_until, now + self._warm_recovery)

    def retire(self, identity: Identity, reason: str) -> None:
        """退休身份，后台会补一个新的。"""
        retired_at = time.time()
        if identity.static_line is not None:
            self._commit_static(
                identity, replace(identity, retired_at=retired_at, retire_reason=reason)
            )
        self._mark_retired(identity, reason, retired_at)

    def _mark_retired(self, identity: Identity, reason: str, retired_at: float) -> None:
        if identity.retired_at is None:
            identity.retired_at, identity.retire_reason = retired_at, reason
            self._dirty[identity.id] = identity.record()
        self.identities.pop(identity.id, None)
        if identity.static_line is not None:
            self._retired_static_dirs.add(self.profile(identity))
        elif not self._keep_profile_dirs:
            shutil.rmtree(self.profile(identity), ignore_errors=True)
        self._retired.append(identity)
        log.info("身份 %s 退休：%s", identity.id, reason)
        self._wake.set()
        self._available_changed.set()

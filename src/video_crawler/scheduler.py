"""向调度中心认领任务、申请线路、上传视频和续租。"""

import logging
from collections.abc import AsyncIterator, Collection, Sequence
from dataclasses import dataclass, field
from math import ceil
from pathlib import Path
from typing import BinaryIO, Literal
from uuid import uuid4

import httpx

from video_crawler.errors import Wait
from video_crawler.settings import Settings

log = logging.getLogger(__name__)

CRAWL, DOWNLOAD = "crawler.crawl_creator", "crawler.download_video"
"""申请线路的用途：获取信息、下载视频。"""
USE_NAMES = {CRAWL: "采集", DOWNLOAD: "下载"}
type ListingResult = Literal["complete", "empty_response", "read_failed"]
MAX_RETRY_AFTER = 2_147_483_647


@dataclass(frozen=True)
class ClaimedTask:
    task_id: str
    run: int
    kind: str
    attempt_id: str
    body: dict
    attempts: int = 0
    avoid: list[str] = field(default_factory=list)
    history: list[str] = field(default_factory=list)
    attempt_no: int = 1
    lease_expires_at: str | None = None

    @property
    def batch_id(self) -> str:
        return self.body["batch_id"]


@dataclass
class Lease:
    id: str
    line: str
    """线路标识；失败后放进 avoid，重试时避开。"""
    route: dict
    """怎么连：kind 为 proxy、direct 或 local_port，代理时带协议、地址和凭据。"""


class Scheduler:
    def __init__(self, settings: Settings) -> None:
        self.instance = settings.instance_id
        self.session_id = uuid4()
        self._http = httpx.AsyncClient(
            base_url=settings.scheduler_url,
            headers={"Authorization": f"Bearer {settings.service_token.get_secret_value()}"},
            trust_env=False,
            timeout=60,
        )
        self.leases: set[str] = set()
        """正在用的线路，随心跳续期。"""

    async def claim(self, kinds: dict[str, int]) -> list[ClaimedTask]:
        reply = await self._claim_reply(kinds)
        return [ClaimedTask(**task) for task in reply["tasks"]]

    async def claim_with_wait(self, kinds: dict[str, int]) -> tuple[list[ClaimedTask], Wait | None]:
        reply = await self._claim_reply(kinds)
        hint = reply.get("crawl_wait")
        wait = None
        if hint:
            wait = Wait(hint["retry_after"], hint["reason"], CRAWL, code=hint.get("reason_code"))
        return [ClaimedTask(**task) for task in reply["tasks"]], wait

    async def _claim_reply(self, kinds: dict[str, int]) -> dict:
        body = {"executor_id": self.instance, "executor_session_id": str(self.session_id)}
        response = await self._http.post("/api/crawler-tasks/claim", json={**body, "kinds": kinds})
        return response.raise_for_status().json()

    async def defer(
        self,
        attempt_id: str,
        retry_after: float,
        reason: str,
        consume_attempt: bool = False,
        avoid_line: str | None = None,
    ) -> None:
        body = {
            "executor_id": self.instance,
            "executor_session_id": str(self.session_id),
            "retry_after": min(max(ceil(retry_after), 0), MAX_RETRY_AFTER),
            "reason": reason,
            "consume_attempt": consume_attempt,
            "avoid_line": avoid_line,
        }
        response = await self._http.post(
            f"/api/crawler-tasks/attempts/{attempt_id}/defer", json=body, timeout=10
        )
        response.raise_for_status()

    async def lease(
        self,
        use: str,
        task_id: str | None = None,
        avoid: Sequence[str] = (),
        *,
        attempt_id: str | None = None,
        warm_bootstrap: bool = False,
    ) -> Lease:
        """申请一条线路；分不到时抛 Wait，按调度中心给的时间再来。"""
        body = {"device": self.instance, "use": use, "task_id": task_id, "avoid": list(avoid)}
        if attempt_id is not None:
            body["attempt_id"] = attempt_id
        if warm_bootstrap:
            body["warm_bootstrap"] = True
        try:
            response = await self._http.post("/api/proxy-leases", json=body)
            reply = response.raise_for_status().json()
        except httpx.HTTPError as error:
            raise Wait(30, f"调度中心连不上：{error}") from error
        if not (grant := reply["lease"]):
            raise Wait(
                reply["retry_after"] or 30,
                f"没有{USE_NAMES[use]}线路：{reply['reason']}",
                use,
                code=reply.get("reason_code"),
            )
        self.leases.add(grant["lease_id"])
        return Lease(grant["lease_id"], grant["line"], grant["route"])

    async def release(
        self,
        lease: Lease,
        outcome: str,
        detail: str | None = None,
        retry_after: int | None = None,
        *,
        listing_result: ListingResult | None = None,
    ) -> None:
        """归还线路并报告表现：normal、suspect、proxy_down、auth_failed、throttled。"""
        self.leases.discard(lease.id)
        body = {"outcome": outcome, "detail": detail and detail[:500], "retry_after": retry_after}
        if listing_result is not None:
            body["listing_result"] = listing_result
        try:
            response = await self._http.post(f"/api/proxy-leases/{lease.id}/release", json=body)
            response.raise_for_status()
        except httpx.HTTPError as error:
            log.warning("归还线路失败，调度中心 60 秒后自动收回：%s", error)

    async def upload(self, task: ClaimedTask, path: Path, sha256: str) -> int:
        """上传一条视频，返回状态码：204 已登记，404、409 不要了，422 内容对不上。"""

        async def chunks(file: BinaryIO) -> AsyncIterator[bytes]:
            while chunk := file.read(1 << 20):
                yield chunk

        # 请求提前结束时，先关闭文件，Windows 上才能立即删除临时视频。
        with path.open("rb") as file:
            response = await self._http.put(
                f"/api/download-tasks/{task.task_id}/runs/{task.run}/video",
                content=chunks(file),
                headers={
                    "Content-Length": str(path.stat().st_size),
                    "X-Content-SHA256": sha256,
                    "X-Attempt-ID": task.attempt_id,
                    "X-Executor-ID": self.instance,
                    "X-Executor-Session-ID": str(self.session_id),
                },
                timeout=600,
            )
        return response.status_code

    async def video_ready(self, task: ClaimedTask, size: int, sha256: str) -> int:
        """视频已放进与分析服务共用的素材目录，只报告大小和 SHA-256；状态码含义与上传相同。"""
        response = await self._http.post(
            f"/api/download-tasks/{task.task_id}/runs/{task.run}/video-ready",
            json={"size": size, "sha256": sha256},
            headers={
                "X-Attempt-ID": task.attempt_id,
                "X-Executor-ID": self.instance,
                "X-Executor-Session-ID": str(self.session_id),
            },
        )
        return response.status_code

    async def register(
        self, url: str, version: str, identities: dict, task_attempts: Collection[str] = ()
    ) -> dict:
        """续租正在用的线路和任务，返回撤销的尝试及本机并发设置。"""
        body = {
            "url": url,
            "version": version,
            "leases": sorted(self.leases),
            "identities": identities,
            "executor_session_id": str(self.session_id),
            "task_attempts": sorted(task_attempts),
        }
        response = await self._http.put(f"/api/crawler-services/{self.instance}", json=body)
        return response.raise_for_status().json()

    async def withdraw(self) -> None:
        try:
            await self._http.delete(f"/api/crawler-services/{self.instance}")
        finally:
            await self._http.aclose()

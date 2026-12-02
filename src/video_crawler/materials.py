"""与分析服务同机部署时共用的素材目录。

下载好的视频（或预抽取包）放进这里，文件名是 SHA-256，只向调度中心报告大小和 SHA-256；
分析服务开始处理时按 SHA-256 取走。视频不经调度中心中转，不占内网穿透的流量。
"""

import shutil
import stat
import time
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from uuid import uuid4


@dataclass(frozen=True)
class SharedMaterials:
    root: Path
    max_waiting: int
    """待分析的文件达到这个数就暂停下载，等分析服务取走一些。"""
    max_age_seconds: float
    """超过这么久没人取走的文件删掉；真用到时调度中心会自动重新下载。"""

    def waiting(self) -> int:
        """待分析的文件数；顺手删掉过期没人取走的文件。"""
        self.root.mkdir(parents=True, exist_ok=True)
        deadline = time.time() - self.max_age_seconds
        count = 0
        for path in self.root.iterdir():
            try:
                info = path.stat()
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(info.st_mode):
                continue
            if info.st_mtime < deadline:
                path.unlink(missing_ok=True)
            elif not path.name.startswith("."):
                count += 1
        return count

    def place(self, source: Path, sha256: str, *, cancelled: Event) -> None:
        """先移到同目录的临时名再改名，分析服务看到的文件一定是完整的。"""
        self.root.mkdir(parents=True, exist_ok=True)
        moving = self.root / f".{sha256}.{uuid4().hex}.moving"
        try:
            shutil.move(source, moving)
            if not cancelled.is_set():
                moving.replace(self.root / sha256)
        finally:
            moving.unlink(missing_ok=True)

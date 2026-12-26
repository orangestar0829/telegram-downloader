"""Shared, asynchronous SSD staging reservations for chunked media.

Reservations are per process and per physical volume. Disk free space is
checked again whenever a waiter wakes; no download is redirected to the HDD
on cache pressure.
"""
from __future__ import annotations

import asyncio
import os
import shutil
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path, PureWindowsPath

from tgdl.disk_probe import read_ssd
from tgdl.errors import TGDLInputError
from tgdl.temp_cleanup import (
    UnsafeStagingRoot, check_private_cache, is_link_or_reparse_point, staging_orphan_bytes,
    staging_root_includes_legacy, temporary_root,
)
from tgdl.windows_volume import windows_volume_guid

GIB = 1024 ** 3
MAX_CACHE_BYTES = 20 * GIB
MIN_FREE_BYTES = 10 * GIB
SPACE_POLL_SECONDS = 2.0
_VOLUME_RETRY_DELAYS = (0.05, 0.2)


class CacheFileTooLarge(ValueError):
    """An individual file cannot ever fit within the staging allowance."""


class CacheBusy(TGDLInputError):
    """A best-effort caller cannot wait ahead of existing media transfers."""


class CacheProbeBusy(CacheBusy):
    """Capacity has not yet been measured; this is not an out-of-space result."""


class CacheVolumeUnknown(OSError):
    """Windows could not identify the volume of a configured local SSD cache."""


class _CacheBudget:
    def __init__(self, *, capacity: int = MAX_CACHE_BYTES, reserve: int = MIN_FREE_BYTES):
        self.capacity = capacity
        self.reserve = reserve
        self.active_bytes = 0
        self._condition = asyncio.Condition()
        self._waiters: deque[object] = deque()
        self._scan_roots: set[Path] = set()
        self._owned_directories: set[Path] = set()
        self._revision = 0

    @staticmethod
    def _orphan_bytes(roots, owned) -> int:
        """Count leftovers against an immutable snapshot of active staging paths."""
        total = 0
        for root in roots:
            try:
                if is_link_or_reparse_point(root):
                    continue
                candidates = list(root.glob("tgdl-*"))
            except OSError:
                continue
            for folder in candidates:
                try:
                    if folder not in owned:
                        total += staging_orphan_bytes(folder)
                except OSError:
                    # External cleanup might race with scanning these entries.
                    continue
        return total

    @staticmethod
    def _measure(directory, roots, owned):
        return shutil.disk_usage(directory).free, _CacheBudget._orphan_bytes(roots, owned)

    async def acquire(self, directory: Path, size: int, *, wait: bool = True) -> None:
        """Reserve against the already canonical staging root, in FIFO order."""
        if size > self.capacity:
            raise CacheFileTooLarge(
                f"文件大小 {size / GIB:.2f} GiB 超过 SSD 缓存上限 {self.capacity / GIB:.0f} GiB"
            )
        ticket = object()
        announced = granted = False
        # Unmanaged legacy files still reduce actual free space, but
        # must not exhaust the app quota for the private cache directory.
        scan_root = temporary_root(directory)
        async with self._condition:
            if not wait and self._waiters:
                raise CacheProbeBusy("SSD 缓存正在排队，请稍后重新确认下载。")
            if scan_root not in self._scan_roots:
                self._scan_roots.add(scan_root)
                self._revision += 1
            self._waiters.append(ticket)
        try:
            while True:
                async with self._condition:
                    await self._condition.wait_for(lambda: self._waiters[0] is ticket)
                    roots = frozenset(self._scan_roots)
                    owned = frozenset(self._owned_directories)
                    revision = self._revision
                # No locks or live sets go to the disk worker. A stuck share
                # cannot block cancellation, releases, or a different volume.
                free, orphan = await read_ssd(
                    self._measure, directory, roots, owned,
                    dedupe=("cache-space", self, directory, revision),
                )
                async with self._condition:
                    # New staging roots or released leases can change the orphan
                    # total mid-scan; never grant capacity from a stale exclusion.
                    if revision != self._revision:
                        if not wait:
                            raise CacheProbeBusy("SSD 缓存占用发生变化，请稍后重新确认下载。")
                        continue
                    if (
                        self._waiters[0] is ticket
                        and self.active_bytes + orphan + size <= self.capacity
                        and free >= self.reserve + self.active_bytes + size
                    ):
                        self.active_bytes += size
                        granted = True
                        self._waiters.popleft()
                        self._condition.notify_all()
                        if announced:
                            print(f"[SSD缓存] 空间已释放，开始下载 {size / GIB:.2f} GiB 文件")
                        return
                    if not wait:
                        raise CacheBusy("SSD 缓存空间不足，已暂停，请稍后重新确认下载。")
                    if not announced:
                        print(
                            f"[SSD缓存] 等待缓存空间（最大{self.capacity // GIB} GiB，"
                            f"保留{self.reserve // GIB} GiB磁盘可用空间），"
                            f"文件大小{size / GIB:.2f} GiB"
                        )
                        announced = True
                    try:
                        await asyncio.wait_for(self._condition.wait(), SPACE_POLL_SECONDS)
                    except asyncio.TimeoutError:
                        pass  # Disk space may be freed outside the application.
        finally:
            if not granted:
                async with self._condition:
                    if ticket in self._waiters:
                        self._waiters.remove(ticket)
                        self._condition.notify_all()

    async def release(self, size: int) -> None:
        async with self._condition:
            self.active_bytes -= size
            self._condition.notify_all()


_budgets: dict[str, _CacheBudget] = {}


class _Reservation:
    """Track only this file's staging directory, not other active files."""

    def __init__(self, budget: _CacheBudget, root: Path, canonical: Path, key: str):
        self.budget = budget
        self.root = root
        self.identity = canonical, key
        self.owned: set[Path] = set()

    def prepare_cache(self) -> Path:
        # A FIFO wait may outlive a mount change. Don't charge one volume
        # while creating another volume's cache, or follow a replacement link.
        staging_root_includes_legacy(self.root)
        current = self.root.resolve(strict=True)
        if (current, _volume_key(current)) != self.identity:
            raise UnsafeStagingRoot(f"SSD 分块临时目录已变更：{self.root}。请检查目录设置后重试。")
        check_private_cache(temporary_root(current))
        return temporary_root(current, create=True)

    def track(self, path: Path) -> None:
        # prepare_cache creates the stage below its canonical root.
        self.owned.add(path)
        self.budget._owned_directories.add(path)
        self.budget._revision += 1

    def untrack(self) -> None:
        if self.owned:
            self.budget._owned_directories.difference_update(self.owned)
            self.budget._revision += 1


def _volume_key(directory: Path) -> str:
    if os.name == "nt":
        # A directory mount may share its parent's letter; a volume may also
        # own multiple letters. A successful GUID identifies the actual disk.
        guid = windows_volume_guid(directory)
        if guid is not None:
            return "win-local:" + guid
        # Mapped shares normally resolve to UNC above this point. Their native
        # local-volume GUID is unsupported; keep one budget per canonical share.
        name = directory.as_posix().casefold()
        if name.startswith(("//?/unc/", "//./unc/")):
            name = "//" + name[len("//?/unc/"):]
        if name.startswith("//") and not name.startswith(("//?/", "//./")):
            share = PureWindowsPath(name).drive
            if share:
                return share
        # A second budget could miss both active reservations and retained
        # stages previously recorded under this very disk's native GUID.
        raise CacheVolumeUnknown(
            f"无法确认 SSD 缓存目录所在的 Windows 卷：{directory}。"
            "请检查磁盘已挂载且可访问，或在下载设置中更换或清空分块临时目录。"
        )
    return f"device:{directory.stat().st_dev}"


def _staging_identity(directory: Path) -> tuple[Path, str]:
    # Check the configured spelling before resolving or creating directories.
    staging_root_includes_legacy(directory)
    directory.mkdir(parents=True, exist_ok=True)
    canonical = directory.resolve(strict=True)
    check_private_cache(temporary_root(canonical))
    return canonical, _volume_key(canonical)


async def _read_staging_identity(directory: Path) -> tuple[Path, str]:
    for delay in _VOLUME_RETRY_DELAYS:
        try:
            return await read_ssd(_staging_identity, directory)
        except CacheVolumeUnknown:
            await asyncio.sleep(delay)
    return await read_ssd(_staging_identity, directory)


@asynccontextmanager
async def staging_reservation(directory: Path, size: int, *, wait=True):
    directory = Path(os.path.abspath(directory))
    canonical, key = await _read_staging_identity(directory)
    budget = _budgets.setdefault(key, _CacheBudget())
    await budget.acquire(canonical, size, wait=wait)
    lease = _Reservation(budget, directory, canonical, key)
    try:
        yield lease
    finally:
        lease.untrack()
        await budget.release(size)


@asynccontextmanager
async def optional_staging_reservation(directory: Path | None, size: int, *, wait=True):
    """No-op for legacy downloads without SSD staging."""
    if directory is None:
        yield None
    else:
        async with staging_reservation(directory, size, wait=wait) as budget:
            yield budget

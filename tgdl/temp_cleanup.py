"""Conservative temporary media cleanup with cross-process file ownership locks."""
from __future__ import annotations

import asyncio
import json
import os
import re
import stat
import shutil
import time
import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from pathlib import Path
from threading import Condition, Event, Lock, Thread

from tgdl.disk_probe import _volume as disk_volume_key, disk_volume_view, finish_file_write, prime_disk_volume
from tgdl.windows_volume import is_registered_windows_mount

MARKER = ".tgdl-owner.lock"
SIGNATURE = "tgdl-owned-v1"
CANDIDATE_PREFIXES = ("tgdl-", "tgdl-publish-")
PEER_DOWNLOADS_DIR = "tgdl-by-peer"
CACHE_DIR = ".tgdl-cache"

# Keep staging cleanup independent of a saturated default publication pool.
_STAGING_WORKERS = 8
_STAGING_EXECUTOR = ThreadPoolExecutor(max_workers=_STAGING_WORKERS, thread_name_prefix="tgdl-staging")
_STAGING_LOCK = Lock()
_STAGING_ACTIVE = {}
_STAGING_PER_VOLUME = 2
# Preserve two foreground seats even if SSD staging stalls on several volumes.
_SSD_STAGING_LIMIT = _STAGING_WORKERS - _STAGING_PER_VOLUME
_SSD_STAGE = ContextVar("tgdl_ssd_stage", default=None)


@contextmanager
def ssd_staging_scope(path: Path):
    """Label chunk/stream writes to this owned stage, not its target-side copy."""
    token = _SSD_STAGE.set(path.absolute())
    try:
        yield
    finally:
        _SSD_STAGE.reset(token)


async def run_staging_write(write, *args, path: Path, must_run=False, ssd_stage=False, **kwargs):
    """Limit work per volume before it can occupy a staging worker."""
    path = path.absolute()
    stage = _SSD_STAGE.get()
    ssd_stage = ssd_stage or (stage is not None and path.is_relative_to(stage))
    interrupted = None
    try:
        await prime_disk_volume(path)
    except asyncio.CancelledError as exc:
        if not must_run:
            raise
        interrupted = exc
    ticket = object()
    while True:
        # Count already admitted paths under the current mount map, including
        # writes that started under a cold drive-letter fallback. Retirement
        # uses the immutable ticket, not a potentially changed volume key.
        with disk_volume_view(path), _STAGING_LOCK:
            volume = disk_volume_key(path)
            active = sum(
                is_ssd == ssd_stage and disk_volume_key(active_path) == volume
                for is_ssd, active_path in _STAGING_ACTIVE.values()
            )
            has_capacity = (not ssd_stage or sum(
                is_ssd for is_ssd, _ in _STAGING_ACTIVE.values()
            ) < _SSD_STAGING_LIMIT)
            if has_capacity and active < _STAGING_PER_VOLUME:
                _STAGING_ACTIVE[ticket] = ssd_stage, path
                break
        try:
            await asyncio.sleep(0.05)
        except asyncio.CancelledError as exc:
            if not must_run:
                raise
            interrupted = interrupted or exc
    try:
        return await finish_file_write(
            write, *args, executor=_STAGING_EXECUTOR, must_run=must_run, **kwargs,
        )
    finally:
        with _STAGING_LOCK:
            del _STAGING_ACTIVE[ticket]
        if interrupted is not None:
            raise interrupted


def prepare_staging_file(output: Path, size: int) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("wb") as handle:
        handle.truncate(size)

# A completed, unreserved stage is safe to reclaim after releasing its owner
# handle. Keep slow recursive removal out of both the slot and staging pool.
_RECLAIM_LOCK = Lock()
_RECLAIM_WAKE = Condition(_RECLAIM_LOCK)
_RECLAIM_QUEUES = {}
_RECLAIM_VOLUMES = 4
_RECLAIM_PENDING_PER_VOLUME = 16
# One hint covers all missed stages below that exact cache root, not an
# unbounded list of transferred files. Never climb to a volume-wide scan.
_RECLAIM_ROOT_LIMIT = 128
_RECLAIM_DIRTY = {}
_RECLAIM_OVERFLOW = Event()
_RECLAIM_SCAN_BATCH = 8
_RECLAIM_PROCESS = uuid.uuid4().hex
_RECLAIM_RETRY_DELAYS = (0.05, 0.2, 0.8)


@dataclass
class _RootHint:
    key: object
    generation: object = field(default_factory=object)
    failures: int = 0
    due: float = 0.0


def remove_staging_tree(path: Path) -> None:
    try:
        if is_link_or_reparse_point(path):
            raise OSError(f"Refusing to remove a linked staging directory: {path}")
        # Python 3.10+ does not traverse directory junctions on Windows.
        shutil.rmtree(path)
    except FileNotFoundError:
        # A cache scan may already have removed this released stage.
        pass


def _replay_root(root):
    """Scan only this process's explicitly reclaimable stages in this exact cache."""
    changed = failed = False
    if root.name != CACHE_DIR:
        return changed, failed
    info = root.lstat()  # ENOENT on a temporarily unavailable mount is retryable.
    if (stat.S_ISDIR(info.st_mode)
            and not getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        with os.scandir(root) as entries:
            for entry in entries:
                if entry.name.startswith(CANDIDATE_PREFIXES):
                    try:
                        # Creation writes the replay permission under the OS
                        # ownership lock. Never adopt another process's stage,
                        # an SSD reservation, or an incomplete marker.
                        if _remove_released_stage(root / entry.name, replay=True):
                            changed = True
                    except OSError as exc:
                        failed = True
                        print(f"[缓存清理] 暂存目录清理失败：{exc}")
                yield  # Bound entries examined between exact-path jobs.
    return changed, failed


def _start_reclaimer_locked(key, queue):
    _RECLAIM_QUEUES[key] = queue
    try:
        Thread(target=_reclaim_stages, args=(key, queue), name="tgdl-stage-reclaim",
               daemon=True).start()
        return True
    except RuntimeError:
        del _RECLAIM_QUEUES[key]
        return False


def _retire_reclaimer_locked(key, queue):
    if _RECLAIM_QUEUES.get(key) is not queue:
        return
    del _RECLAIM_QUEUES[key]
    # A fifth volume may have queued only a root hint while all four worker
    # slots were occupied. Start it without relying on any later download.
    for hint in _RECLAIM_DIRTY.values():
        if hint.key not in _RECLAIM_QUEUES:
            _start_reclaimer_locked(hint.key, deque())
            break


def _reclaim_stages(key, queue):
    scan = scan_root = None
    try:
        while True:
            with _RECLAIM_WAKE:
                path = queue.popleft() if queue else None
                if scan is None:
                    now = time.monotonic()
                    scan_root = next((r for r, h in _RECLAIM_DIRTY.items()
                                      if h.key == key and h.due <= now), None)
                    if scan_root is not None:
                        generation = _RECLAIM_DIRTY[scan_root].generation
                        exact_mutation = False
                        scan = _replay_root(scan_root)  # Lazy: FS runs outside lock.
                if path is None and scan is None:
                    due = min((h.due for h in _RECLAIM_DIRTY.values() if h.key == key), default=None)
                    if due is not None:
                        _RECLAIM_WAKE.wait(max(0., due - now))
                        continue  # Fresh paths and other roots can wake a retrying worker.
                    _retire_reclaimer_locked(key, queue)
                    return
            if _RECLAIM_OVERFLOW.is_set():
                _RECLAIM_OVERFLOW.clear()
                print("[缓存清理] 待补扫缓存目录超出上限；未登记的目录保留到下次启动或手动清理。")
            if path is not None:
                try:
                    if _remove_released_stage(path) and path.parent == scan_root:
                        exact_mutation = True
                except OSError as exc:
                    print(f"[缓存清理] 暂存目录清理失败：{exc}")
                    with _RECLAIM_LOCK:
                        _mark_replay_locked(path, key)
            if scan is not None:
                try:
                    for _ in range(_RECLAIM_SCAN_BATCH):
                        next(scan)
                    continue
                except StopIteration as stop:
                    changed, failed = stop.value
                except OSError as exc:
                    print(f"[缓存清理] 补扫缓存目录失败：{exc}")
                    changed, failed = False, True
                with _RECLAIM_LOCK:
                    hint = _RECLAIM_DIRTY.pop(scan_root)
                    # Mutating a directory during enumeration can skip entries.
                    # Re-run after a deletion, an overlapping overflow, or a
                    # transient read/unlink error, behind other ready roots.
                    if failed and hint.generation is not generation:
                        # Don't charge a failure from the old scan to work
                        # that arrived while that scan was already in flight.
                        hint.failures = 0
                        hint.due = time.monotonic() + (_RECLAIM_RETRY_DELAYS[0]
                                                      if _RECLAIM_RETRY_DELAYS else 0.)
                        _RECLAIM_DIRTY[scan_root] = hint
                    elif failed and hint.failures < len(_RECLAIM_RETRY_DELAYS):
                        hint.due = time.monotonic() + _RECLAIM_RETRY_DELAYS[hint.failures]
                        hint.failures += 1
                        _RECLAIM_DIRTY[scan_root] = hint
                    elif changed or exact_mutation or hint.generation is not generation:
                        # One permanently unremovable file doesn't invalidate
                        # fresh work admitted after the directory cursor passed.
                        hint.due = (time.monotonic() + _RECLAIM_RETRY_DELAYS[-1]
                                    if failed and _RECLAIM_RETRY_DELAYS else 0.)
                        if not failed:
                            hint.failures = 0
                        _RECLAIM_DIRTY[scan_root] = hint
                scan = scan_root = None
    finally:
        if scan is not None:
            scan.close()
        with _RECLAIM_LOCK:
            if scan_root is not None:
                _RECLAIM_DIRTY.pop(scan_root, None)
            _retire_reclaimer_locked(key, queue)


def enqueue_staging_reclamation(path: Path) -> bool:
    """Schedule an exact removal or coalesce overflow by trusted cache root."""
    path = path.absolute()
    key = disk_volume_key(path)
    with _RECLAIM_LOCK:
        # A mount-map refresh may give this same cache a new scheduler key.
        # Keep an outstanding overflow scan and subsequent exact jobs in the
        # same lane until that scan retires, rather than start two for one root.
        hint = _RECLAIM_DIRTY.get(path.parent)
        if hint is not None:
            key = hint.key
        queue = _RECLAIM_QUEUES.get(key)
        if queue is not None and len(queue) < _RECLAIM_PENDING_PER_VOLUME:
            queue.append(path)
            _RECLAIM_WAKE.notify_all()
            return True
        if queue is None and len(_RECLAIM_QUEUES) < _RECLAIM_VOLUMES:
            return _start_reclaimer_locked(key, deque([path]))
        return _mark_replay_locked(path, key)


def _mark_replay_locked(path, key):
    root = path.parent
    if root.name != CACHE_DIR or not path.name.startswith(CANDIDATE_PREFIXES):
        return False
    if root not in _RECLAIM_DIRTY and len(_RECLAIM_DIRTY) >= _RECLAIM_ROOT_LIMIT:
        _RECLAIM_OVERFLOW.set()
        return False
    if root not in _RECLAIM_DIRTY:
        _RECLAIM_DIRTY[root] = _RootHint(key)
    else:
        hint = _RECLAIM_DIRTY[root]
        hint.generation = object()
        hint.failures = 0  # Preserve any delay; new work gets its own retry budget.
    _RECLAIM_WAKE.notify_all()
    return True


# The historical unmarked names were generated by TemporaryDirectory and
# time.time_ns(); an app prefix alone is not evidence a file is disposable.
_LEGACY_CACHE = re.compile(r"tgdl-[a-z0-9_]{8}")
_LEGACY_PUBLISH = re.compile(r"\.tgdl-publishing-\d{8}_\d+-\d{16,}\.[a-zA-Z0-9]{1,10}")
_LEGACY_PART = re.compile(r"(?:data|normal)\.[a-zA-Z0-9]{1,10}")


def _lock(file, *, nonblocking=True):
    file.seek(0)
    if os.name == "nt":
        import msvcrt
        try:
            msvcrt.locking(file.fileno(), msvcrt.LK_NBLCK if nonblocking else msvcrt.LK_LOCK, 1)
        except OSError:
            return False
    else:
        import fcntl
        try:
            fcntl.flock(file.fileno(), fcntl.LOCK_EX | (fcntl.LOCK_NB if nonblocking else 0))
        except BlockingIOError:
            return False
    return True


def _unlock(file):
    file.seek(0)
    if os.name == "nt":
        import msvcrt
        msvcrt.locking(file.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl
        fcntl.flock(file.fileno(), fcntl.LOCK_UN)


@contextmanager
def own_temporary(directory: Path, *, reclaimable: bool = False):
    """Hold an OS lock for the entire lifetime of a temporary directory."""
    directory = Path(directory)
    marker = directory / MARKER
    with marker.open("x+b") as handle:
        handle.write(bytes([0]))
        handle.flush()
        if not _lock(handle):
            raise RuntimeError("Unable to lock new download temporary directory")
        handle.seek(1)
        owner = {
            "signature": SIGNATURE,
            "pid": os.getpid(),
            "created": time.time(),
            "nonce": uuid.uuid4().hex,
        }
        if reclaimable:
            owner["reclaim_process"] = _RECLAIM_PROCESS
        handle.write(json.dumps(owner).encode("utf-8"))
        handle.flush()
        try:
            yield
        finally:
            _unlock(handle)


def _valid_marker(handle, *, replay=False):
    try:
        handle.seek(1)
        entry = json.loads(handle.read().decode("utf-8"))
        return (entry.get("signature") == SIGNATURE and bool(entry.get("nonce"))
                and (not replay or (entry.get("reclaim_process") == _RECLAIM_PROCESS
                                    and entry.get("pid") == os.getpid())))
    except OSError:
        if replay:
            raise  # A transient marker read failure isn't proof of invalid ownership.
        return False
    except (UnicodeError, ValueError, AttributeError):
        return False


def _size(directory: Path):
    total = 0
    for root, dirs, files in os.walk(directory, followlinks=False):
        # On Windows a directory junction is not reported as a symlink.
        # Sizing an owned cache must not walk a different tree or volume.
        parent = Path(root)
        dirs[:] = [d for d in dirs if not is_link_or_reparse_point(parent / d)]
        for name in files:
            try:
                info = (parent / name).lstat()
                if (stat.S_ISREG(info.st_mode)
                        and not getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
                    total += info.st_size
            except OSError:
                continue
    return total


@dataclass
class CleanupResult:
    deleted: int = 0
    bytes_freed: int = 0
    active: int = 0
    legacy: list[Path] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)

    def summary(self) -> str:
        return (
            f"[缓存清理] 清理 {self.deleted} 项，释放 {self.bytes_freed / 1024**3:.2f} GiB；"
            f"正在使用 {self.active} 项，未识别旧临时文件 {len(self.legacy)} 项，"
            f"失败 {len(self.failed)} 项"
        )


def is_link_or_reparse_point(path: Path) -> bool:
    """Check Windows junctions on all supported Python versions without following."""
    try:
        entry = path.lstat()
    except (FileNotFoundError, NotADirectoryError):
        return False
    return stat.S_ISLNK(entry.st_mode) or bool(
        getattr(entry, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


class UnsafeStagingRoot(OSError):
    """A configured SSD path cannot be used by both staging and cleanup."""


def staging_root_includes_legacy(path: Path) -> bool:
    """Admit the configured spelling, before resolve/mkdir can hide a junction.

    On Windows a missing child of a junction must not be created through it
    either. Registered volume mounts may be ancestors, but a mount used as
    the root itself owns only its private .tgdl-cache, not legacy siblings.
    """
    components = (*reversed(path.parents), path) if os.name == "nt" else (path,)
    for component in components:
        if is_link_or_reparse_point(component):
            if not is_registered_windows_mount(component):
                raise UnsafeStagingRoot(
                    f"SSD 分块临时目录 {path} 包含未确认的目录联接或链接：{component}。"
                    "请在账号设置中改用真实目录，或选择已注册的卷挂载点。"
                )
            if component == path:
                return False
    return True


def check_private_cache(root: Path) -> None:
    """Admit an absent or plain app-managed cache directory without following links."""
    try:
        info = root.lstat()
    except FileNotFoundError:
        return
    # Don't wait for capacity when the managed cache cannot be opened safely.
    if not stat.S_ISDIR(info.st_mode) or (
        getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    ):
        raise UnsafeStagingRoot(
            f"SSD 专用缓存目录不可用：{root}。请改用真实目录作为分块临时目录，"
            "不要让程序管理的 .tgdl-cache 指向链接或普通文件。"
        )


def _plain_directory(path: Path) -> bool:
    return not is_link_or_reparse_point(path) and path.is_dir()


def temporary_root(parent: Path, *, create: bool = False) -> Path:
    """Keep staging on the parent's volume without mixing it with finished files."""
    root = Path(parent) / CACHE_DIR
    if create:
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        if not _plain_directory(root):
            raise OSError(f"Unsafe download cache directory: {root}")
    return root


@contextmanager
def _scan_at(path, errors):
    """One unreadable subtree must not discard candidates from another volume."""
    try:
        yield
    except OSError as exc:
        errors.append(f"扫描目录失败 {path}: {exc}")


def _temporary_parents(base: Path | None, errors) -> set[Path]:
    """Enumerate strictly non-reparse descendants of the admitted download root."""
    parents = set()
    if base is not None:
        # Never treat the downloads root as a staging directory. Its immediate
        # children are channel folders, whose names come from Telegram.
        channels = list(base.iterdir())
        namespace = base / PEER_DOWNLOADS_DIR
        if _plain_directory(namespace):
            channels.extend(namespace.iterdir())
        for channel in channels:
            if _plain_directory(channel):
                comments = channel / "评论"
                with _scan_at(comments, errors):
                    if _plain_directory(comments):
                        for group in comments.iterdir():
                            with _scan_at(group, errors):
                                if group.name.isascii() and group.name.isdecimal() and _plain_directory(group):
                                    for leaf in ("photos", "videos"):
                                        if _plain_directory(group / leaf):
                                            parents.add((group / leaf).resolve())
                for media in ("photos", "videos", "parsed/direct", "parsed/torrents"):
                    folder = channel
                    for component in media.split("/"):
                        folder = folder / component
                        if not _plain_directory(folder):
                            break
                    else:
                        parents.add(folder.resolve())
    return parents


def _candidates(ssd_dir: Path | None, download_dir: Path | None, *, include_old_layout: bool, errors):
    base = Path(download_dir) if download_dir is not None else None
    if base is not None and not (_plain_directory(base) or is_registered_windows_mount(base)):
        base = None
    parents = _temporary_parents(base, errors)
    roots = {temporary_root(parent) for parent in parents}
    # Admission of a configured mount never extends to its managed children.
    if base is not None:
        roots.add(temporary_root(base.resolve()))
    if ssd_dir is not None:
        configured = Path(os.path.abspath(ssd_dir))
        try:
            plain = staging_root_includes_legacy(configured)
        except OSError as exc:
            # Still scan the independent download directory.
            errors.append(str(exc))
            plain = None
        if plain is not None and configured.is_dir():
            staging = configured.resolve()
            roots.add(temporary_root(staging))
            # A mounted volume is not a legacy staging area: inspect only its
            # private cache. A shared download root also contains channel names.
            if (plain and include_old_layout and
                    (download_dir is None or staging != Path(download_dir).resolve())):
                parents.add(staging)
    if include_old_layout:
        roots.update(parents)
    for root in sorted(roots):
        with _scan_at(root, errors):
            if not _plain_directory(root):
                continue
            for child in root.iterdir():
                # Legacy scans may encounter many finished files. Filter by
                # name before asking the filesystem about an entry's attributes.
                directory_name = child.name.startswith(CANDIDATE_PREFIXES)
                legacy_file = include_old_layout and _LEGACY_PUBLISH.fullmatch(child.name)
                if not (directory_name or legacy_file) or is_link_or_reparse_point(child):
                    continue
                if (directory_name and child.is_dir()) or (legacy_file and child.is_file()):
                    yield child


def _legacy_parts(candidate: Path) -> tuple[Path, ...]:
    if is_link_or_reparse_point(candidate):
        return ()
    if candidate.is_file():
        info = candidate.stat(follow_symlinks=False)
        return (candidate,) if _LEGACY_PUBLISH.fullmatch(candidate.name) and info.st_nlink == 1 else ()
    if not _plain_directory(candidate) or not _LEGACY_CACHE.fullmatch(candidate.name):
        return ()
    # Never recursively remove an unmarked directory. Old staged downloads
    # may have left data and/or a normal fallback, but no evidence of
    # ownership exists for directories, links or other filenames inside it.
    entries = tuple(candidate.iterdir())
    for part in entries:
        if not _LEGACY_PART.fullmatch(part.name) or is_link_or_reparse_point(part):
            return ()
        info = part.stat(follow_symlinks=False)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            return ()
    return entries


def staging_orphan_bytes(folder: Path) -> int:
    """Count staging data, not completed download directories with similar names."""
    if not _plain_directory(folder) or folder.name == PEER_DOWNLOADS_DIR:
        return 0
    marker = folder / MARKER
    if is_link_or_reparse_point(marker):
        return 0
    if marker.is_file():
        with marker.open("rb") as handle:
            return _size(folder) if _valid_marker(handle) else 0
    return sum(part.stat(follow_symlinks=False).st_size for part in _legacy_parts(folder))


def _remove_staging_contents(candidate: Path, marker: Path) -> None:
    for child in candidate.iterdir():
        if child == marker:
            continue
        info = child.lstat()
        if stat.S_ISLNK(info.st_mode) or stat.S_ISREG(info.st_mode):
            child.unlink()
        elif stat.S_ISDIR(info.st_mode):
            if getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
                child.rmdir()  # Remove the junction, not the directory it points to.
            else:
                shutil.rmtree(child)
        else:
            raise OSError(f"Unexpected entry in staging directory: {child}")


def _remove_released_stage(candidate: Path, *, replay=False) -> bool:
    """Revalidate and re-lock released ownership; keep the marker until data is gone."""
    marker = candidate / MARKER
    if (not _plain_directory(candidate) or is_link_or_reparse_point(marker)
            or not marker.is_file()):
        return False
    try:
        with marker.open("r+b") as handle:
            if not _valid_marker(handle, replay=replay) or not _lock(handle):
                return False
            try:
                _remove_staging_contents(candidate, marker)
            finally:
                _unlock(handle)
        marker.unlink()
        candidate.rmdir()
        return True
    except FileNotFoundError:
        # Another cache cleanup may remove the same released directory.
        return False


def _bot_stages(download_dir, errors):
    """Only native stages in the Bot layout, never legacy files or media roots."""
    if download_dir is None:
        return
    base = Path(download_dir)
    with _scan_at(base, errors):
        if not (_plain_directory(base) or is_registered_windows_mount(base)):
            return
        yield from _bot_stages_in(base / "Bot", errors)
        # Compatibility only: never migrate or rename previously saved media.
        namespace = base / "妙妙屋"
        yield from _bot_stages_in(namespace, errors)


def _bot_stages_in(namespace, errors):
    with _scan_at(namespace, errors):
        if not _plain_directory(namespace):
            return
        for bot in namespace.iterdir():
            with _scan_at(bot, errors):
                if not re.fullmatch(r"[1-9][0-9]{0,18}", bot.name) or not _plain_directory(bot):
                    continue
                for folder in bot.iterdir():
                    with _scan_at(folder, errors):
                        if not (re.fullmatch(r"[1-9][0-9]{0,18}-[1-9][0-9]{0,18}", folder.name)
                                and _plain_directory(folder)):
                            continue
                        for kind in ("photos", "videos", "archives"):
                            leaf = folder / kind
                            cache = temporary_root(leaf)
                            if _plain_directory(leaf) and _plain_directory(cache):
                                for stage in cache.iterdir():
                                    if stage.name.startswith(CANDIDATE_PREFIXES) and _plain_directory(stage):
                                        yield stage


def inspect_cleanup(ssd_dir: Path | None, download_dir: Path | None, *,
                    approved_legacy: set[Path] | None = None,
                    include_old_layout: bool = True) -> CleanupResult:
    """Remove abandoned owned work and only explicitly approved legacy paths."""
    result = CleanupResult()
    try:
        candidates = list(_candidates(ssd_dir, download_dir, include_old_layout=include_old_layout,
                                      errors=result.failed))
        bot_stages = set(_bot_stages(download_dir, result.failed))
        candidates.extend(bot_stages.difference(candidates))
    except OSError as exc:
        result.failed.append(f"扫描目录失败: {exc}")
        return result
    for candidate in candidates:
        if candidate in bot_stages:
            # Recheck from the namespace down before reading even the marker.
            try:
                if not all(_plain_directory(p) for p in (*reversed(candidate.parents[:5]), candidate)):
                    continue
            except OSError as exc:
                result.failed.append(f"扫描目录失败 {candidate}: {exc}")
                continue
        marker = candidate / MARKER if candidate.is_dir() else None
        if is_link_or_reparse_point(candidate):
            continue
        if marker is not None and (is_link_or_reparse_point(marker) or
                                   (marker.exists() and not marker.is_file())):
            continue
        if marker is None or not marker.is_file():
            if candidate in bot_stages or not include_old_layout:
                continue
            try:
                parts = _legacy_parts(candidate)
                if not parts:
                    continue
                if approved_legacy is None or candidate not in approved_legacy:
                    result.legacy.append(candidate)
                    continue
                length = sum(part.stat(follow_symlinks=False).st_size for part in parts)
                for part in parts:
                    part.unlink()
                if parts != (candidate,):
                    candidate.rmdir()
                result.deleted += 1
                result.bytes_freed += length
            except OSError as exc:
                result.failed.append(f"{candidate}: {exc}")
            continue
        try:
            with marker.open("r+b") as lock_handle:
                if not _valid_marker(lock_handle):
                    continue
                if not _lock(lock_handle):
                    result.active += 1
                    continue
                try:
                    length = _size(candidate)
                    # Keep the locked marker open while removing the files.
                    # Windows refuses removal of opened files; explicitly
                    # delete other contents, then release marker before rmdir.
                    _remove_staging_contents(candidate, marker)
                    result.bytes_freed += length
                    result.deleted += 1
                finally:
                    _unlock(lock_handle)
            marker.unlink()
            candidate.rmdir()
        except OSError as exc:
            result.failed.append(f"{candidate}: {exc}")
    return result

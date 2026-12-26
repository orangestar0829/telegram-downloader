"""Opt-in external tdln process for scheduled media; never owns final publication."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys
import time
from urllib.parse import quote

from telethon.errors import FloodPremiumWaitError, FloodWaitError
from telethon.tl.types import (
    Document, MessageMediaDocument, MessageMediaPhoto, MessageMediaWebPage,
    PeerChannel, PeerChat, Photo, PhotoSize, PhotoSizeProgressive,
)

from tgdl.monitor_rpc import MediaTransferFailure
from tgdl.chunked import document_suffix

from tgdl.disk_probe import read_disk, read_tdln_progress
from tgdl.tdln_progress import _SCHEMA, _key, read_sample, watch_transfer
from tgdl.temp_cleanup import is_link_or_reparse_point, run_staging_write

VERBATIM = chr(92) * 2 + "?" + chr(92)
_STATUS_LIMIT = 64 * 1024


class TdlnError(RuntimeError):
    """Safe to report without exposing child output, credentials or arguments."""


class TdlnCommandError(TdlnError):
    """The CLI timed out or returned a non-setup error (command context matters)."""


class TdlnTransferFailure(TdlnError, MediaTransferFailure):
    """A confirmed dl command failed to transfer this member."""


class TdlnUnconfirmed(TdlnError):
    """The process failed, but there is no proof it attempted this member."""


class TdlnSetupError(TdlnError):
    """A launcher, CLI configuration or login error that cannot heal in seconds."""


class TdlnStorageError(TdlnSetupError):
    """The local tdln store or destination failed, not the requested media."""


class TdlnUnsupportedMedia(TdlnError):
    """The installed CLI cannot safely retrieve this message's media."""


class TdlnControlsChanged(TdlnError):
    """The running account requires the native speed controller."""


def _proxy(settings) -> str:
    host = settings.proxy_host
    if not host:
        return "direct"
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    auth = ""
    if settings.proxy_username is not None or settings.proxy_password is not None:
        auth = f"{quote(settings.proxy_username or '', safe='')}:{quote(settings.proxy_password or '', safe='')}@"
    return f"socks5://{auth}{host}:{settings.proxy_port}"


def _environment(settings, state: Path) -> dict[str, str]:
    env = {key: value for key, value in os.environ.items()
           if not key.upper().startswith("TDLN_") and key.upper() not in {
               "ALL_PROXY", "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
           }}
    if getattr(sys, "frozen", False) and os.name != "nt":
        original = env.pop("LD_LIBRARY_PATH_ORIG", None)
        if original is None:
            env.pop("LD_LIBRARY_PATH", None)
        else:
            env["LD_LIBRARY_PATH"] = original
    env.update(TDLN_DATA_DIR=str(state), TDLN_PROXY=_proxy(settings),
               TDLN_NO_SYSTEM_PROXY="1", NO_COLOR="1")
    return env


def _state_directory(settings) -> Path:
    return settings.tdln_data_dir or settings.session_path.parent / "tdln"


async def session_key(settings) -> tuple[object | None, str] | None:
    """Identify the physical store without stalling the real-time dispatcher."""
    if not getattr(settings, "tdln_executable", None):
        return None
    path = _state_directory(settings)
    try:
        info = await asyncio.wait_for(asyncio.to_thread(path.stat), 0.25)
        if info.st_ino:
            return (info.st_dev, info.st_ino), settings.tdln_namespace
    except (OSError, TimeoutError):
        pass
    # A missing or temporarily inaccessible store has no reliable identity.
    # Be conservative until the next monitor start, rather than using its alias.
    return None, settings.tdln_namespace


def scheduled_session(session, history, key, *, item=None):
    # A comment must be fetched through its authorized source post, never
    # submitted to tdln as an independent discussion-group message.
    if item is not None and "comment_parent" in item:
        return None
    if session is not None and not (
        history.is_media_alternate(*key) and history.is_realtime_media(*key)
    ):
        return session
    return None

def _check_dir(path: Path) -> None:
    if not path.is_dir() or is_link_or_reparse_point(path):
        raise TdlnError("tdln 暂存或会话目录不能是链接")


def _plain_stamp(path: Path, size: int | None) -> list[int] | None:
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if (not stat.S_ISREG(info.st_mode) or info.st_size <= 0 or (size is not None and info.st_size != size)
            or getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT):
        return None
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns]


async def _drain(task: asyncio.Task) -> bool:
    # Reap a child before the queue releases its claim, even on repeated cancel.
    interrupted = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            interrupted = True
    return interrupted


async def _run(exe: Path, args: tuple[str, ...], env: dict[str, str], *,
               timeout: float, stop=None, allow_partial=False) -> tuple[bool, object]:
    spawn = asyncio.create_task(asyncio.create_subprocess_exec(
        str(exe), *args, stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL, env=env,
        **({"creationflags": 0x08000000} if os.name == "nt" else {}),
    ))
    try:
        proc = await asyncio.shield(spawn)
    except asyncio.CancelledError:
        await _drain(spawn)
        if not spawn.cancelled() and spawn.exception() is None:
            proc = spawn.result()

            async def reap_spawned():
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
                await proc.communicate()

            reap_task = asyncio.create_task(reap_spawned())
            await _drain(reap_task)
            # Preserve cancellation rather than a teardown error.
            if not reap_task.cancelled():
                reap_task.exception()
        raise
    except OSError:
        raise TdlnSetupError("无法启动配置的 tdln 可执行文件") from None

    async def collect():
        assert proc.stdout is not None
        output = bytearray()
        while block := await proc.stdout.read(8192):
            output.extend(block)
            if len(output) > _STATUS_LIMIT:
                raise TdlnError("tdln 状态输出超过限制")
        return await proc.wait(), output

    reader = asyncio.create_task(collect())
    deadline = asyncio.get_running_loop().time() + timeout
    try:
        while not reader.done():
            if stop is not None and stop():
                return False, None
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise TdlnCommandError("tdln 执行超时")
            await asyncio.wait({reader}, timeout=min(remaining, 0.1))
        returncode, output = reader.result()
        if returncode == 2:
            raise TdlnSetupError("tdln 拒绝命令或配置，请确认使用兼容的 tdln 版本（退出码 2）")
        if returncode == 3:
            raise TdlnSetupError("tdln 登录已失效，请重新登录对应账号（退出码 3）")
        if returncode == 5:
            raise TdlnStorageError("tdln 本地存储或目录不可用（退出码 5）")
        if returncode in (4, 6):
            raise TdlnCommandError(f"tdln 命令未完成（退出码 {returncode}）")
        if returncode and not (allow_partial and returncode == 1 and output):
            # A general CLI failure, signal, or unknown exit code is not proof
            # of a media error. Do not spend a file's shared retry budget.
            raise TdlnError(f"tdln 命令未完成（退出码 {returncode}）")
        try:
            return True, json.loads(output)
        except (ValueError, UnicodeError, RecursionError):
            raise TdlnError("tdln 没有返回有效的 JSON 结果") from None
    finally:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
        # If collect failed before EOF, drain the pipe as well as waiting on exit.
        async def reap():
            if not reader.done():
                await asyncio.gather(reader, return_exceptions=True)
            assert proc.stdout is not None
            while await proc.stdout.read(8192):
                pass
            await proc.wait()

        reap_task = asyncio.create_task(reap())
        interrupted = await _drain(reap_task)
        reap_task.result()
        if interrupted:
            raise asyncio.CancelledError


async def run_media_command(*args, **kwargs):
    # The same exit code from account ls is NOT evidence against a file.
    try:
        return await _run(*args, **kwargs)
    except TdlnCommandError as exc:
        raise TdlnTransferFailure(str(exc)) from exc


def _same_output(path: object, expected: Path) -> bool:
    if not isinstance(path, str) or not Path(path).is_absolute():
        return False
    reported = Path(path)
    # Check identity when Rust reports a Windows verbatim / mounted-volume
    # alias. Path.resolve() can preserve a verbatim prefix on only one side.
    # The published source is always our original exact staging path.
    if reported == expected:
        return True
    try:
        return reported.name == expected.name and reported.samefile(expected)
    except (OSError, ValueError):
        return False


def _failed_summary(result: object) -> bool:
    return isinstance(result, dict) and any(result.get(k) for k in (
        "failed", "skipped_existing", "skipped_filtered", "skipped_deleted", "deleted_ids",
    ))


def _result_path(result: object, expected: Path, size: int, *, partial=False) -> int:
    if not isinstance(result, dict):
        raise TdlnError("tdln 没有返回完成记录")
    if not partial and _failed_summary(result):
        raise TdlnTransferFailure("tdln 未完成指定的媒体")
    items = result.get("completed")
    if partial and isinstance(items, list):
        items = [item for item in items if isinstance(item, dict)
                 and _same_output(item.get("destination"), expected)]
    if not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict):
        raise TdlnError("tdln 没有返回唯一的完成记录")
    item = items[0]
    path = item.get("destination")
    resumed = item.get("resumed_bytes")
    if (not _same_output(path, expected)
            or type(item.get("total_bytes")) is not int or item["total_bytes"] != size
            or type(resumed) is not int or not 0 <= resumed <= size):
        raise TdlnError("tdln 完成记录与预期文件不符")
    return resumed


@dataclass(frozen=True)
class MediaVariant:
    identity: tuple
    size: int | None
    suffix: str
    mime: str


def _variant(message) -> MediaVariant | None:
    media = getattr(message, "media", None)
    if isinstance(media, MessageMediaDocument) and isinstance(doc := media.document, Document):
        size = doc.size if doc.size > 0 else None
        # Keep the original video cache key so existing partials can resume.
        return MediaVariant((doc.id, doc.dc_id, doc.size, doc.mime_type),
                            size, document_suffix(doc), doc.mime_type)
    if isinstance(media, MessageMediaPhoto) and isinstance(photo := media.photo, Photo):
        if photo.video_sizes:
            # tdln v0.1.6 reads only the JPEG; do not substitute it for a photo video.
            return None
        thumb, size = "w", None
        for item in reversed(photo.sizes):
            if isinstance(item, PhotoSize):
                thumb, size = item.type, item.size
                break
            if isinstance(item, PhotoSizeProgressive):
                thumb, size = item.type, item.sizes[-1] if item.sizes else None
                break
        if size is not None and size <= 0:
            size = None
        return MediaVariant(("photo", photo.id, photo.dc_id, thumb, size), size, ".jpg", "image/jpeg")
    return None


@dataclass(frozen=True)
class TdlnMedia:
    settings: object
    peer: int
    mid: int
    variant: MediaVariant
    dest: Path
    account: str

    @property
    def suffix(self) -> str:
        return self.variant.suffix

    @property
    def size(self) -> int | None:
        return self.variant.size

    @property
    def directory(self) -> Path:
        key = (self.account, self.peer, self.mid, self.variant.identity, self.suffix)
        return self.dest / ".tgdl-tdln" / sha256(repr(key).encode()).hexdigest()[:32]

    @property
    def payload(self) -> Path:
        return self.directory / ("payload" + self.suffix)

    @property
    def receipt(self) -> Path:
        return self.directory / "complete.json"

    def _prepare(self) -> None:
        _check_dir(self.dest.parent)
        _check_dir(self.dest)
        for directory in (self.directory.parent, self.directory):
            directory.mkdir(mode=0o700, exist_ok=True)
            _check_dir(directory)
        if not self.state.exists():
            raise TdlnSetupError("tdln 数据目录不存在，请选择已有会话目录或先登录 tdln")
        _check_dir(self.state.parent)
        _check_dir(self.state)
        # Never let tdln attach to replacement files inside our managed stage.
        for file in self.directory.iterdir():
            if is_link_or_reparse_point(file) or not stat.S_ISREG(file.lstat().st_mode):
                raise TdlnError("tdln 暂存目录含链接或非普通文件")

    @property
    def state(self) -> Path:
        return _state_directory(self.settings)

    def _read_receipt(self) -> int | None:
        if not self.receipt.exists():
            return None
        try:
            with self.receipt.open("rb") as stream:
                stamp = json.loads(stream.read(1024))
        except (ValueError, UnicodeError, RecursionError):
            return None
        current = _plain_stamp(self.payload, self.size)
        return current[2] if current is not None and stamp == current else None

    def _write_receipt(self, stamp: list[int]) -> None:
        if _plain_stamp(self.payload, stamp[2]) != stamp:
            raise TdlnError("tdln 暂存文件不是预期大小的普通文件")
        temp = self.receipt.with_suffix(".tmp")
        temp.unlink(missing_ok=True)
        with temp.open("x", encoding="ascii") as stream:
            json.dump(stamp, stream)
            stream.flush()
            os.fsync(stream.fileno())
        temp.replace(self.receipt)

    @property
    def source(self) -> Path:
        return self.directory / "source.json"

    def _write_group_source(self):
        self.source.unlink(missing_ok=True)
        with self.source.open("x", encoding="ascii") as stream:
            json.dump({"id": self.peer, "messages": [
                {"id": self.mid, "type": "message", "file": self.payload.name},
            ]}, stream)

    def _tdln_rows(self, threshold, *, causes=False):
        database = self.state / "tdln.sqlite"
        if not database.is_file() or is_link_or_reparse_point(database):
            return []
        windows = os.name == "nt"
        raw_paths = {str(self.payload), str(self.directory.resolve() / self.payload.name)}
        if windows:
            slash = chr(92)
            for path in tuple(raw_paths):
                if path.startswith(VERBATIM + "UNC" + slash):
                    raw_paths.add(slash * 2 + path[len(VERBATIM) + 4:])
                elif path.startswith(VERBATIM):
                    raw_paths.add(path[len(VERBATIM):])
                elif path.startswith(slash * 2):
                    raw_paths.add(VERBATIM + "UNC" + slash + path[2:])
                else:
                    raw_paths.add(VERBATIM + path)
        expected = {_key(path, windows=windows) for path in raw_paths}
        bind = ",".join("?" for _ in raw_paths)
        collation = " COLLATE NOCASE" if windows else ""
        with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=.08)) as db:
            if db.execute("PRAGMA user_version").fetchone() != (_SCHEMA,):
                return []
            # Read the original typed display only when adjudicating a
            # failure. Do not print it: it can contain paths and identifiers.
            extra = ""
            if causes:
                columns = {column[1] for column in db.execute("PRAGMA table_info(tasks)")}
                extra = (",last_error,updated_at_ms" if "last_error" in columns
                         else ",NULL,updated_at_ms")
            rows = db.execute(f"""
                SELECT destination,total_size,state,media_json,rate_limit_until_ms{extra} FROM tasks
                WHERE namespace=? AND kind='download' AND updated_at_ms>=?
                  AND destination{collation} IN ({bind})
            """, (self.settings.tdln_namespace, threshold, *raw_paths))
            return [row[1:] for row in rows
                    if isinstance(row[0], str) and _key(row[0], windows=windows) in expected]

    def _matches_media(self, raw):
        # tdln updates its task metadata when resuming, so check the identity
        # both before handing it a partial and after it reports success.
        try:
            data = json.loads(raw)
            origin = data["origin"]["Message"]
            peer = origin["peer"]
            if (origin["message_id"] != self.mid or peer["id"] != abs(self.peer)
                    or peer["kind"] != ("Channel" if self.peer > 0 else "Chat")):
                return False
            loc = data["location"]
            photo = len(self.variant.identity) == 5
            media = loc.get("Photo" if photo else "Document")
            return (media["id"] == self.variant.identity[1 if photo else 0]
                    and (not photo or media["thumb_size"] == self.variant.identity[3]))
        except (AttributeError, ValueError, TypeError, KeyError):
            return False

    async def deferral_bytes(self) -> int | None:
        """Best-effort final evidence, not the size of a preallocated .part."""
        database = self.state / "tdln.sqlite"

        def verified_sample():
            partial = self.payload.with_name(self.payload.name + ".part")
            if (is_link_or_reparse_point(database) or is_link_or_reparse_point(partial)
                    or not partial.is_file()):
                return None
            return read_sample(database, self.payload, self.settings.tdln_namespace, 0,
                               self.size, self._matches_media)

        try:
            # A slow state disk should not keep this file's slot after FloodWait.
            sample = await asyncio.wait_for(read_tdln_progress(
                verified_sample, path=database,
                dedupe=("tdln-deferral-bytes", self.settings.tdln_namespace, self.payload, self.variant),
            ), 0.2)
        except (OSError, sqlite3.Error, asyncio.TimeoutError):
            return None
        return sample.written if sample is not None else None

    def confirmed_failure(self, summary, since, *, known_wait=0):
        """Raise a known wait/local error; otherwise charge only proven media failure.

        tdln v0.1.6 emits EngineError's Display (not a machine error code) in
        failed[].error and tasks.last_error. Only recognize exact known forms;
        never include the engine's raw detail in user-visible output.
        """
        now = time.time_ns() // 1_000_000
        # Labels use raw positive peer IDs; a manifest contains one typed peer.
        source = f"{abs(self.peer)}/{self.mid}"
        media_failed = False
        causes = {}
        if isinstance(summary, dict):
            deleted = summary.get("deleted_ids")
            media_failed = isinstance(deleted, list) and source in deleted
            failed = summary.get("failed")
            if isinstance(failed, list):
                causes.update((entry["error"], now) for entry in failed
                              if isinstance(entry, dict) and entry.get("source") == source
                              and isinstance(entry.get("error"), str))
        try:
            rows = self._tdln_rows(since, causes=True)
        except (OSError, sqlite3.Error):
            rows = []  # Missing evidence cannot turn a backend error into a file failure.
        # Keep the event timestamp, not just the error text: a persisted rate
        # limit describes the wait from the failure, not from this later read.
        for _, state, raw, _, err, stamp in rows:
            if (state == "failed" and self._matches_media(raw)
                    and isinstance(err, str) and type(stamp) is int):
                causes[err] = min(now, stamp)
        # A persisted deadline remains binding even if it came from an
        # earlier launch, but only this launch's exact record can be counted.
        fresh_wait = max(((deadline - now + 999) // 1000 for _, _, raw, deadline, _, _ in rows
                          if type(deadline) is int and deadline > now and self._matches_media(raw)),
                         default=0)
        wait = max(known_wait, fresh_wait)
        confirmed = bool(fresh_wait)
        premium = False
        waiting = bool(wait)
        storage = False
        for cause, stamp in causes.items():
            if match := re.fullmatch(r"rate limited for ([0-9]{1,10})s \(premium=(true|false)\)", cause):
                seconds = int(match.group(1))
                if seconds <= 0xffff_ffff:
                    waiting = confirmed = True
                    wait = max(wait, (stamp + 1000 * seconds - now + 999) // 1000)
                    premium |= match.group(2) == "true"
            elif cause.startswith(("storage error: ", "disk full or insufficient space at '",
                                   "disk I/O error: ", "permission denied: ", "path safety violation: ")):
                storage = True
            elif cause.startswith("checksum or integrity verification failed: "):
                media_failed = True
        if waiting:
            error = FloodPremiumWaitError if premium else FloodWaitError
            exc = error(request=None, capture=max(0, wait))
            exc.tgdl_confirmed_tdln_wait = confirmed
            raise exc
        if storage:
            raise TdlnStorageError("tdln 报告本地存储或目录错误")
        return media_failed

    def _retry_after(self, threshold):
        try:
            rows = self._tdln_rows(threshold) if threshold is not None else []
        except (OSError, sqlite3.Error):
            return 0
        now = time.time_ns() // 1_000_000
        return max(((deadline - now + 999) // 1000 for _, _, raw, deadline in rows
                    if type(deadline) is int and deadline > now and self._matches_media(raw)), default=0)

    def _check_completed(self, summary):
        if _failed_summary(summary):
            raise TdlnTransferFailure("tdln 未完成指定的媒体")
        stamp = _plain_stamp(self.payload, self.size)
        if stamp is None:
            raise TdlnError("tdln 暂存文件不是预期大小的普通文件")
        size = stamp[2]
        return stamp, _result_path(summary, self.payload, size)

    @asynccontextmanager
    async def staging(self, committed):
        await run_staging_write(self._prepare, path=self.dest)
        try:
            yield self.directory
        finally:
            if committed():
                def cleanup():
                    for path in (self.directory.parent, self.directory):
                        _check_dir(path)
                    self.receipt.unlink(missing_ok=True)
                    self.payload.unlink(missing_ok=True)
                    self.source.unlink(missing_ok=True)
                    self.directory.rmdir()

                try:
                    await run_staging_write(cleanup, path=self.dest, must_run=True)
                except (OSError, TdlnError):
                    print("[tdln] 成品已保存，暂存清理留待手动处理")

    async def download(self, client, message, flow, before_request, progress, *, live_progress=None) -> tuple[Path, int]:
        exe = self.settings.tdln_executable
        env = _environment(self.settings, self.state)
        pause = flow.pause
        namespace = self.settings.tdln_namespace

        def controlled():
            return flow.limiter.bytes_per_second > 0 or bool(
                flow.limiter.auto_throttle and flow.limiter.auto_throttle.enabled
            )

        pause.register()
        try:
            await pause.checkpoint()
            if controlled():
                raise TdlnControlsChanged("账号启用了原生限速")
            # Use the Telethon account's numeric identity, not an editable alias.
            me = await client.get_me()
            _, accounts = await _run(exe, ("--json", "account", "ls"), env, timeout=20)
            if not getattr(me, "id", None) or not isinstance(accounts, list) or not any(
                isinstance(item, dict) and item.get("namespace") == namespace
                and item.get("user_id") == me.id for item in accounts
            ):
                raise TdlnSetupError("所选 tdln 账号未登记，或与桌面版当前 Telegram 账号不一致")
            await pause.checkpoint()
            if controlled():
                raise TdlnControlsChanged("账号启用了原生限速")
            if size := await read_disk(self._read_receipt, path=self.directory):
                await pause.checkpoint()
                progress(size, size)
                return self.payload, size

            workers = str(max(1, min(8, int(getattr(flow, "external_chunks", flow.chunks)()))))
            if self.peer < 0:
                # Bot-API-style signed Chat ID. A t.me/c link is channel-only.
                await run_staging_write(self._write_group_source, path=self.directory)
                source = ("-f", str(self.source))
            else:
                source = ("-u", f"https://t.me/c/{self.peer}/{self.mid}")
            args = ("--json", "-n", namespace, "-t", workers, "--pool", workers, "-l", "1",
                    "dl", *source, "-d", str(self.directory), "--template", self.payload.name,
                    "--continue", "--overwrite")
            if self.size is not None:
                args += ("--min-size", str(self.size), "--max-size", str(self.size))
            if self.variant.mime:
                args += ("--mime", self.variant.mime)
            while True:
                await pause.checkpoint()
                if controlled():
                    raise TdlnControlsChanged("账号启用了原生限速")
                # Legacy/private single-file stages have a variant-specific
                # path. Only a matching row with a still-future deadline counts.
                if wait := await read_disk(self._retry_after, 0, path=self.state):
                    raise FloodWaitError(request=None, capture=wait)
                before_request()
                observer = None
                if live_progress is not None:
                    observer = asyncio.create_task(watch_transfer(
                        self.state / "tdln.sqlite", self.payload, namespace,
                        time.time_ns() // 1_000_000, self.size, live_progress,
                    ))
                since = time.time_ns() // 1_000_000
                summary = None
                try:
                    done, summary = await run_media_command(
                        exe, args, env, timeout=6 * 3600, allow_partial=True,
                        stop=lambda: pause.requested or controlled(),
                    )
                    if done:
                        stamp, resumed = await read_disk(lambda: self._check_completed(summary), path=self.directory)
                except TdlnTransferFailure as exc:
                    if await read_disk(lambda: self.confirmed_failure(
                        summary, since, known_wait=self._retry_after(0),
                    ), path=self.state):
                        raise
                    raise TdlnUnconfirmed(f"{exc}；未确认该文件下载失败") from None
                finally:
                    if observer is not None:
                        observer.cancel()
                        await asyncio.gather(observer, return_exceptions=True)
                if not done:
                    continue
                # CLI resolves the message itself. If media was edited meanwhile,
                # do not accept an equally sized replacement as this attempt.
                latest = await client.get_messages(message.peer_id, ids=self.mid)
                if (getattr(latest, "id", None) != self.mid
                        or getattr(latest, "peer_id", None) != message.peer_id
                        or _variant(latest) != self.variant):
                    raise TdlnError("消息或媒体已经变化，暂存文件不发布")
                await run_staging_write(self._write_receipt, stamp, path=self.directory)
                print(f"[tdln] 传输完成，续传复用 {resumed} 字节")
                progress(stamp[2], stamp[2])
                return self.payload, resumed
        finally:
            pause.unregister()


def select_tdln_media(settings, message, peer, account, dest, flow):
    if not getattr(settings, "tdln_executable", None):
        return None
    if not getattr(settings, "session_path", None) or flow is None:
        raise TdlnSetupError("定时任务缺少 tdln 所需的账号或监控设置")
    if (settings.temp_download_dir is not None or flow.limiter.bytes_per_second > 0
            or (flow.limiter.auto_throttle and flow.limiter.auto_throttle.enabled)):
        raise TdlnControlsChanged("tdln 与当前账号的限速、自动降速或 SSD 缓存冲突；请重新保存内核设置")
    chat = getattr(message, "peer_id", None)
    valid_peer = (
        isinstance(chat, PeerChannel) and 0 < peer == chat.channel_id
        or isinstance(chat, PeerChat) and -1_000_000_000_000 <= peer == -chat.chat_id < 0
    )
    if not valid_peer or not 0 < message.id < 2**31:
        raise TdlnUnsupportedMedia("tdln 无法定位这条定时消息")
    variant = _variant(message)
    if variant is None:
        if isinstance(getattr(message, "media", None), MessageMediaWebPage):
            raise TdlnUnsupportedMedia("tdln v0.1.6 不支持读取网页预览里的附件")
        raise TdlnUnsupportedMedia("tdln v0.1.6 不支持这条消息的媒体格式")
    return TdlnMedia(settings, peer, message.id, variant, dest.absolute(), account)

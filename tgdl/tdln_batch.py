"""Small batches behind one tdln process per desktop authorization.

Each file retains its own desktop claim, progress and publication. The batch
only owns the subprocess; it must finish reaping before any member releases
its file slot on cancellation.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
from hashlib import sha256
import json
import os
import sqlite3
import time
from uuid import uuid4

from telethon.errors import FloodWaitError

from tgdl import tdln_backend as backend
from tgdl.disk_probe import read_disk
from tgdl.publication_marker import defer_marker_removal, marker_identity
from tgdl.tdln_progress import _SCHEMA, _key, watch_transfer
from tgdl.temp_cleanup import is_link_or_reparse_point, run_staging_write

BATCH_SIZE = 4
_BATCH_WINDOW = .18
_FILE_LIMIT = 2
VERBATIM = chr(92) * 2 + "?" + chr(92)


class _DifferentVariant(backend.TdlnError):
    pass


def _read_json(path):
    if is_link_or_reparse_point(path):
        raise backend.TdlnError("tdln 暂存记录不能是链接")
    try:
        with path.open("r", encoding="utf-8") as source:
            return json.loads(source.read(4096))
    except (ValueError, UnicodeError) as exc:
        raise backend.TdlnError("tdln 暂存记录无效") from exc


@dataclass(frozen=True)
class BatchMedia(backend.TdlnMedia):
    @property
    def base_dir(self):
        key = self.account, self.settings.tdln_namespace, self.peer, self.suffix
        return self.dest / ".tgdl-tdln" / ("batch-" + sha256(repr(key).encode()).hexdigest()[:24])

    @property
    def directory(self):
        return self.base_dir / str(self.mid)

    @property
    def binding(self):
        return self.directory / "variant.json"

    @property
    def attempt(self):
        return self.directory / "attempt.json"

    def _prepare(self):
        backend._check_dir(self.dest.parent)
        backend._check_dir(self.dest)
        for directory in (self.base_dir.parent, self.base_dir, self.directory):
            directory.mkdir(mode=0o700, exist_ok=True)
            backend._check_dir(directory)
        backend._check_dir(self.state.parent)
        backend._check_dir(self.state)
        files = list(self.directory.iterdir())
        if any(is_link_or_reparse_point(file) or not file.is_file() for file in files):
            raise backend.TdlnError("tdln 暂存含链接或非普通文件")
        identity = sha256(repr(self.variant.identity).encode()).hexdigest()
        if self.binding in files:
            if _read_json(self.binding) != identity:
                raise _DifferentVariant("该消息媒体变更")
        elif files:
            raise _DifferentVariant("未绑定的旧暂存")
        else:
            with self.binding.open("x", encoding="ascii") as f:
                json.dump(identity, f)
                f.flush()
                os.fsync(f.fileno())

    @asynccontextmanager
    async def staging(self, committed):
        # Admission already validated the directory. Keep the small variant
        # binding even after publishing: tdln's task-ID includes its path.
        try:
            yield self.directory
        finally:
            if committed():
                def cleanup():
                    self._prepare()
                    self.receipt.unlink(missing_ok=True)
                    self.payload.unlink(missing_ok=True)
                    self.attempt.unlink(missing_ok=True)
                try:
                    await run_staging_write(cleanup, path=self.dest, must_run=True)
                except (OSError, backend.TdlnError):
                    print("[tdln] 成品已保存，暂存清理留待手动处理")

    def set_attempt(self, timestamp):
        if self._attempt_since() is not None:
            # Keep proof for a resumed invocation if this launch is canceled
            # before upstream touches the existing task row.
            return
        tmp = self.attempt.with_suffix(".tmp")
        tmp.unlink(missing_ok=True)
        with tmp.open("x", encoding="ascii") as f:
            json.dump(timestamp, f)
            f.flush()
            os.fsync(f.fileno())
        tmp.replace(self.attempt)

    def _tdln_rows(self, threshold):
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
            rows = db.execute(f"""
                SELECT destination, total_size, state, media_json, rate_limit_until_ms FROM tasks
                WHERE namespace=? AND kind='download' AND updated_at_ms>=?
                  AND destination{collation} IN ({bind})
            """, (self.settings.tdln_namespace, threshold, *raw_paths))
            return [(total, state, data, deadline) for target, total, state, data, deadline in rows
                    if isinstance(target, str) and _key(target, windows=windows) in expected]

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

    def _attempt_since(self):
        if not self.attempt.exists():
            return None
        value = _read_json(self.attempt)
        return value if type(value) is int and value > 0 else None

    def verify_partial(self):
        if not self.payload.with_name(self.payload.name + ".part").exists():
            return
        threshold = self._attempt_since()
        rows = self._tdln_rows(threshold) if threshold is not None else []
        pending = [raw for _, state, raw, _ in rows if state not in ("completed", "canceled")]
        if len(pending) != 1 or not self._matches_media(pending[0]):
            raise _DifferentVariant("无法核对上一批的暂存身份")

    def retry_after(self):
        try:
            threshold = self._attempt_since()
            rows = self._tdln_rows(threshold) if threshold is not None else []
        except (OSError, sqlite3.Error):
            return 0
        now = time.time_ns() // 1_000_000
        return max(((deadline - now + 999) // 1000 for _, _, raw, deadline in rows
                    if type(deadline) is int and deadline > now and self._matches_media(raw)), default=0)

    def verified_completed(self):
        """Recover only an engine-confirmed exact file, never a preallocated .part."""
        stamp = backend._plain_stamp(self.payload, self.size)
        threshold = self._attempt_since()
        if stamp is None or threshold is None:
            return None
        rows = [(size, raw) for size, state, raw, _ in self._tdln_rows(threshold) if state == "completed"]
        if len(rows) != 1 or rows[0][0] != stamp[2] or not self._matches_media(rows[0][1]):
            return None
        return stamp


@dataclass(eq=False)
class _Item:
    media: BatchMedia
    flow: object
    before: object
    live: object
    result: asyncio.Future
    done: asyncio.Event
    cancelled: bool = False

    def stopped(self):
        limiter = self.flow.limiter
        return self.cancelled or self.flow.pause.requested or limiter.bytes_per_second > 0 or bool(
            limiter.auto_throttle and limiter.auto_throttle.enabled
        )


class TdlnBatches:
    """Account/worker-local; SlotCoordinator fences other workers using the same login."""
    def __init__(self, *, window=_BATCH_WINDOW):
        self._window = window
        self._wire = asyncio.Lock()
        self._queue = []
        self._pump = None

    async def select(self, media):
        def legacy_has_bytes():
            try:
                backend._check_dir(media.directory.parent)
                backend._check_dir(media.directory)
            except backend.TdlnError:
                if media.directory.exists() or is_link_or_reparse_point(media.directory):
                    raise
                return False
            return next(media.directory.iterdir(), None) is not None

        if await read_disk(legacy_has_bytes, path=media.dest):
            return media
        selected = BatchMedia(**vars(media))

        def prepare():
            selected._prepare()
            selected.verify_partial()

        try:
            await run_staging_write(prepare, path=media.dest)
        except _DifferentVariant:
            # Never resume old bytes at the same tdln destination after edit.
            return media
        return selected

    async def download(self, media, client, message, flow, before, progress, *, live_progress=None):
        if not isinstance(media, BatchMedia):
            # Preserve pre-upgrade partials in their original layout.
            pause = flow.pause
            pause.register()
            try:
                while True:
                    await pause.checkpoint()
                    try:
                        async with asyncio.timeout(.1):
                            await self._wire.acquire()
                    except TimeoutError:
                        continue
                    break
            finally:
                pause.unregister()
            try:
                return await media.download(client, message, flow, before, progress, live_progress=live_progress)
            finally:
                self._wire.release()
        pause = flow.pause
        pause.register()
        try:
            await pause.checkpoint()
            if size := await read_disk(media._read_receipt, path=media.dest):
                await pause.checkpoint()
                progress(size, size)
                return media.payload, size
            me = await client.get_me()
            uid = getattr(me, "id", None)
            if type(uid) is not int or uid <= 0:
                raise backend.TdlnSetupError("无法核对当前 Telegram 账号")
            while True:
                await pause.checkpoint()
                if flow.limiter.bytes_per_second > 0 or (
                    flow.limiter.auto_throttle and flow.limiter.auto_throttle.enabled
                ):
                    raise backend.TdlnControlsChanged("账号启用了原生限速")
                # A canceled child may have completed one member before it
                # could emit the summary. Check its own completion record.
                def recovered():
                    wait = media.retry_after()
                    if wait:
                        raise FloodWaitError(request=None, capture=wait)
                    try:
                        media.verify_partial()
                        return media.verified_completed()
                    except (OSError, sqlite3.Error):
                        return None
                stamp = await read_disk(recovered, path=media.dest)
                if stamp is None:
                    stamp, resumed = await self._submit(media, uid, flow, before, live_progress)
                    if stamp is None:
                        continue
                else:
                    resumed = stamp[2]
                latest = await client.get_messages(message.peer_id, ids=media.mid)
                if (getattr(latest, "id", None) != media.mid
                        or getattr(latest, "peer_id", None) != message.peer_id
                        or backend._variant(latest) != media.variant):
                    raise backend.TdlnError("消息或媒体已经变化，暂存文件不发布")
                await run_staging_write(media._write_receipt, stamp, path=media.dest)
                progress(stamp[2], stamp[2])
                return media.payload, resumed
        finally:
            pause.unregister()

    async def _submit(self, media, uid, flow, before, live):
        entry = _Item(media, flow, before, live, asyncio.get_running_loop().create_future(), asyncio.Event())
        self._queue.append((entry, uid))
        if self._pump is None:
            self._pump = asyncio.create_task(self._run_queue())
        try:
            return await asyncio.shield(entry.result)
        except asyncio.CancelledError:
            entry.cancelled = True
            if not entry.done.is_set():
                # Cancellation of one asyncio file does not free its slot
                # until the old CLI is gone. Do not cancel the coordinator.
                if any(item is entry for item, _ in self._queue):
                    self._queue = [(item, user) for item, user in self._queue if item is not entry]
                else:
                    await backend._drain(asyncio.create_task(entry.done.wait()))
            if entry.result.done() and not entry.result.cancelled():
                entry.result.exception()
            else:
                entry.result.cancel()
            raise

    async def _run_queue(self):
        try:
            while self._queue:
                await asyncio.sleep(self._window)
                async with self._wire:
                    if not self._queue:
                        break
                    lead, uid = self._queue[0]
                    key = lead.media.base_dir, lead.media.state, uid
                    selected = [item for item, user in self._queue
                                if (item.media.base_dir, item.media.state, user) == key][:BATCH_SIZE]
                    self._queue = [(item, user) for item, user in self._queue if item not in selected]
                    try:
                        await self._transfer(selected, uid)
                    except Exception as exc:
                        for item in selected:
                            if not item.result.done():
                                item.result.set_exception(exc)
                    finally:
                        for item in selected:
                            item.done.set()
        finally:
            self._pump = None

    async def _transfer(self, selected, uid):
        media = selected[0].media
        exe = media.settings.tdln_executable
        ns = media.settings.tdln_namespace
        env = backend._environment(media.settings, media.state)
        items = [item for item in selected if not item.stopped()]
        for item in selected:
            if item not in items:
                item.result.set_result((None, 0))
        if not items:
            return
        done, accounts = await backend._run(exe, ("--json", "account", "ls"), env, timeout=20,
                                             stop=lambda: any(item.stopped() for item in items))
        if not done:
            for item in items:
                item.result.set_result((None, 0))
            return
        if not isinstance(accounts, list) or not any(
            isinstance(row, dict) and row.get("namespace") == ns and row.get("user_id") == uid
            for row in accounts
        ):
            raise backend.TdlnSetupError("所选 tdln 登录与桌面版当前账号不一致")

        # Build the manifest on the destination volume, using only exact
        # message IDs and a controlled template, never channel-wide expansion.
        manifest = media.base_dir / ("batch-" + uuid4().hex + ".json")
        since = time.time_ns() // 1_000_000

        def prepare():
            backend._check_dir(media.base_dir)
            ready, failed = [], []
            for item in items:
                try:
                    item.media._prepare()
                    item.media.verify_partial()
                    item.media.set_attempt(since)
                except (OSError, sqlite3.Error, backend.TdlnError) as exc:
                    failed.append((item, exc))
                else:
                    ready.append(item)
            file_identity = None
            if ready:
                with manifest.open("x", encoding="ascii") as f:
                    json.dump({"id": media.peer, "messages": [
                        {"id": item.media.mid, "type": "message", "file": media.payload.name}
                        for item in ready
                    ]}, f)
                    file_identity = marker_identity(os.fstat(f.fileno()))
            return ready, failed, file_identity

        observers = []
        identity = None
        try:
            items, errors, identity = await run_staging_write(prepare, path=media.dest)
            for item, exc in errors:
                item.result.set_exception(exc)
            if not items:
                return
            workers = str(max(1, min(8, int(items[0].flow.chunks()))))
            args = ("--json", "-n", ns, "-t", workers, "--pool", workers,
                    "-l", str(min(len(items), _FILE_LIMIT)), "dl", "-f", str(manifest),
                    "-d", str(media.base_dir), "--template", "{{ .MessageID }}/" + media.payload.name,
                    "--continue", "--overwrite")
            for item in items:
                if item.live is not None:
                    observers.append(asyncio.create_task(watch_transfer(
                        media.state / "tdln.sqlite", item.media.payload, ns, since, item.media.size, item.live,
                    )))
            obsolete = False
            for item in items:
                if item.stopped():
                    obsolete = True
                    continue
                try:
                    item.before()
                except Exception as exc:
                    obsolete = True
                    item.result.set_exception(exc)
            if obsolete:
                done, summary = False, None
            else:
                done, summary = await backend._run(exe, args, env, timeout=6 * 3600,
                                                    stop=lambda: any(item.stopped() for item in items),
                                                    allow_partial=True)
            for item in items:
                if item.result.done():
                    continue
                if not done:
                    item.result.set_result((None, 0))
                    continue

                def match():
                    stamp = item.media.verified_completed()
                    if stamp is None:
                        raise backend.TdlnError("tdln 本批未完成该文件")
                    resumed = backend._result_path(summary, item.media.payload, stamp[2], partial=True)
                    return stamp, resumed
                try:
                    result = await read_disk(match, path=item.media.dest)
                except (OSError, sqlite3.Error, backend.TdlnError) as exc:
                    item.result.set_exception(exc)
                else:
                    item.result.set_result(result)
        finally:
            for observer in observers:
                observer.cancel()
            if observers:
                await asyncio.gather(*observers, return_exceptions=True)
            defer_marker_removal(manifest, identity)

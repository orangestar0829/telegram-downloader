"""Exercise batch inputs, stop/reap, completion proof, and stable paths offline."""
import asyncio
from contextlib import closing
from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import time

import pytest

from tgdl import tdln_backend as backend
from tgdl.monitor_flow import MonitorPause
from tgdl.tdln_batch import BatchMedia, TdlnBatches
from tests.test_tdln_backend import DATA, PEER, USER, Client, fixture


def task_row(state_dir, destination, *, peer, mid, identity, size, state="completed", thumb=None,
             deadline=None, error=None):
    with closing(sqlite3.connect(state_dir / "tdln.sqlite")) as db, db:
        db.execute("PRAGMA user_version=3")
        db.execute("""CREATE TABLE IF NOT EXISTS tasks (
            id TEXT PRIMARY KEY, destination TEXT, total_size INTEGER, state TEXT,
            media_json TEXT, rate_limit_until_ms INTEGER, namespace TEXT, kind TEXT, updated_at_ms INTEGER, last_error TEXT
        )""")
        where = {"peer": {"id": abs(peer), "kind": "Channel" if peer > 0 else "Chat"}, "message_id": mid}
        loc = {"id": identity}
        if thumb is not None:
            loc["thumb_size"] = thumb
        media = {"origin": {"Message": where}, "location": {"Photo" if thumb is not None else "Document": loc}}
        db.execute("INSERT OR REPLACE INTO tasks VALUES (?,?,?,?,?,?,?,?,?,?)",
                   (str(destination), str(destination.resolve()), size, state, json.dumps(media),
                    deadline, "default", "download", time.time_ns() // 1_000_000, error))


def batch_paths(args):
    manifest = Path(args[args.index("-f") + 1])
    data = json.loads(manifest.read_text(encoding="ascii"))
    dest = Path(args[args.index("-d") + 1])
    template = args[args.index("--template") + 1]
    return data["id"], {m["id"]: dest / template.replace("{{ .MessageID }}", str(m["id"]))
                        for m in data["messages"]}


class BatchClient(Client):
    def __init__(self, messages):
        self.messages = messages

    async def get_messages(self, peer, *, ids):
        return self.messages[ids]


def jobs(root, count):
    _, flow, msg, example = fixture(root)
    messages = {}
    media = []
    for i in range(1, count + 1):
        from copy import copy
        m = copy(msg)
        m.id = i
        messages[i] = m
        media.append((replace(example, mid=i), m, replace(flow, pause=MonitorPause())))
    return BatchClient(messages), media


class _ReadyBatch(TdlnBatches):
    """Test a single batch without assuming how fast the OS prepares its files."""

    def __init__(self, expected):
        super().__init__(window=0)
        self._expected = expected
        self._ready = asyncio.Event()

    async def _submit(self, media, uid, flow, before, live):
        # Super appends the item synchronously before yielding to the pump.
        if len(self._queue) + 1 == self._expected:
            self._ready.set()
        return await super()._submit(media, uid, flow, before, live)

    async def _run_queue(self):
        await self._ready.wait()  # The caller's watchdog bounds the whole scenario.
        await super()._run_queue()


async def start(batch, client, jobs):
    async def one(media, message, flow):
        selected = await batch.select(media)
        return await batch.download(selected, client, message, flow, lambda: None, lambda *_: None)
    return [asyncio.create_task(one(*item)) for item in jobs]


def success(path, *, mid, peer, state_dir, media_id=41):
    path.write_bytes(DATA)
    task_row(state_dir, path, peer=peer, mid=mid, identity=media_id, size=len(DATA))
    return {"destination": str(path), "total_bytes": len(DATA), "resumed_bytes": 3}


def test_one_child_handles_four_exact_messages_with_limit_two_and_partial_success(tmp_path, monkeypatch):
    client, items = jobs(tmp_path, 4)
    items = [(media, msg, replace(flow, chunks=lambda: 16, tdln_chunks=lambda: 4))
             for media, msg, flow in items]
    launched = []

    async def run(exe, args, env, **kw):
        if "account" in args:
            return True, [{"namespace": "default", "user_id": USER}]
        peer, paths = batch_paths(args)
        launched.append((paths.keys(), args[args.index("-l") + 1]))
        assert args[args.index("-t")+1] == args[args.index("--pool")+1] == "4"
        assert peer == PEER and not "--group" in args and kw["allow_partial"]
        completed = [success(p, mid=i, peer=peer, state_dir=Path(env["TDLN_DATA_DIR"]))
                     for i, p in paths.items() if i != 2]
        return True, {"completed": completed, "failed": [{"source": f"{peer}/2"}]}

    monkeypatch.setattr(backend, "_run", run)

    async def scenario():
        tasks = await start(_ReadyBatch(len(items)), client, items)
        results = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 5)
        assert [(i, x[1]) for i, x in enumerate(results, 1) if isinstance(x, tuple)] == [(1, 3), (3, 3), (4, 3)]
        assert isinstance(results[1], backend.TdlnError)
        assert len(launched) == 1 and set(launched[0][0]) == {1, 2, 3, 4} and launched[0][1] == "2"
    asyncio.run(scenario())


def test_cancel_one_stops_and_reaps_old_child_then_recovers_finished_and_resumes_others(tmp_path, monkeypatch):
    client, items = jobs(tmp_path, 3)
    invocations = []
    child_running = False

    async def scenario():
        entered = asyncio.Event()
        reaping = asyncio.Event()
        release = asyncio.Event()

        async def run(exe, args, env, **kw):
            nonlocal child_running
            if "account" in args:
                return True, [{"namespace": "default", "user_id": USER}]
            assert not child_running
            child_running = True
            peer, paths = batch_paths(args)
            invocations.append(set(paths))
            try:
                dir = Path(env["TDLN_DATA_DIR"])
                if len(invocations) == 1:
                    success(paths[2], mid=2, peer=peer, state_dir=dir)
                    partial = paths[3].with_name(paths[3].name + ".part")
                    partial.write_bytes(DATA[:3])
                    task_row(dir, paths[3], peer=peer, mid=3, identity=41, size=len(DATA), state="running")
                    entered.set()
                    while not kw["stop"]():
                        await asyncio.sleep(.01)
                    reaping.set()
                    await release.wait()
                    return False, None
                assert invocations[-1] == {3}
                assert paths[3].with_name(paths[3].name + ".part").read_bytes() == DATA[:3]
                return True, {"completed": [success(paths[3], mid=3, peer=peer, state_dir=dir)]}
            finally:
                child_running = False

        monkeypatch.setattr(backend, "_run", run)
        tasks = await start(_ReadyBatch(len(items)), client, items)
        try:
            await asyncio.wait_for(entered.wait(), 4)
            tasks[0].cancel()
            await asyncio.wait_for(reaping.wait(), 2)
            assert not tasks[0].done() and len(invocations) == 1
            release.set()
            result = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 6)
            assert isinstance(result[0], asyncio.CancelledError)
            assert result[1][0].read_bytes() == result[2][0].read_bytes() == DATA
            assert invocations == [{1, 2, 3}, {3}]
        finally:
            release.set()
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
    asyncio.run(scenario())


def test_wrong_media_never_confirms_equal_size_file_or_reuses_wrong_partial(tmp_path):
    _, items = jobs(tmp_path, 1)
    original, _, _ = items[0]

    async def scenario():
        runner = TdlnBatches()
        selected = await runner.select(original)
        assert isinstance(selected, BatchMedia)
        selected.set_attempt(time.time_ns() // 1_000_000)
        success(selected.payload, mid=selected.mid, peer=selected.peer, state_dir=selected.state, media_id=999)
        assert selected.verified_completed() is None
        selected.payload.replace(selected.payload.with_name(selected.payload.name + ".part"))
        task_row(selected.state, selected.payload, peer=selected.peer, mid=selected.mid,
                 identity=999, size=len(DATA), state="running")
        assert type(await runner.select(original)) is backend.TdlnMedia
    asyncio.run(scenario())


def test_upgrade_reuses_legacy_stage_and_never_mixes_an_edited_variant(tmp_path):
    _, items = jobs(tmp_path, 1)
    original, _, _ = items[0]

    async def scenario():
        runner = TdlnBatches()
        original._prepare()
        original.payload.with_name(original.payload.name + ".part").write_bytes(DATA[:4])
        assert type(await runner.select(original)) is backend.TdlnMedia
        original.payload.with_name(original.payload.name + ".part").unlink()
        assert isinstance(await runner.select(original), BatchMedia)
        changed = replace(original, variant=replace(original.variant, identity=(444, 4, len(DATA), "video/mp4")))
        assert type(await runner.select(changed)) is backend.TdlnMedia
    asyncio.run(scenario())


def test_partial_exit_retains_completed_summary_from_real_subprocess():
    import sys

    async def scenario():
        args = ("-c", "import sys; print('{\"completed\": [1], \"failed\": [2]}'); sys.exit(1)")
        with pytest.raises(backend.TdlnError):
            await backend._run(Path(sys.executable), args, None, timeout=5)
        assert await backend._run(Path(sys.executable), args, None, timeout=5, allow_partial=True) == (
            True, {"completed": [1], "failed": [2]}
        )
    asyncio.run(scenario())


def test_recorded_service_wait_still_applies_after_restart(tmp_path):
    client, items = jobs(tmp_path, 1)
    original, msg, flow = items[0]

    async def scenario():
        from telethon.errors import FloodWaitError
        runner = TdlnBatches()
        selected = await runner.select(original)
        stamp = time.time_ns() // 1_000_000
        selected.set_attempt(stamp)
        task_row(selected.state, selected.payload, peer=selected.peer, mid=selected.mid,
                 identity=41, size=len(DATA), state="waiting_rate_limit", deadline=stamp + 30_000)
        with pytest.raises(FloodWaitError) as info:
            await TdlnBatches().download(selected, client, msg, flow, lambda: None, lambda *_: None)
        assert info.value.seconds >= 20
    asyncio.run(scenario())


def test_dl_exit_is_settled_per_member_not_per_process(tmp_path, monkeypatch):
    from telethon.errors import FloodWaitError

    client, items = jobs(tmp_path, 4)

    async def run(exe, args, env, **kw):
        if "account" in args:
            return True, [{"namespace": "default", "user_id": USER}]
        peer, paths = batch_paths(args)
        state = Path(env["TDLN_DATA_DIR"])
        success(paths[1], mid=1, peer=peer, state_dir=state)
        task_row(state, paths[2], peer=peer, mid=2, identity=41, size=len(DATA),
                 state="waiting_rate_limit", deadline=time.time_ns() // 1_000_000 + 120_000)
        # A different message's deadline at this path must not get attributed.
        task_row(state, paths[3], peer=peer, mid=42, identity=41, size=len(DATA),
                 state="waiting_rate_limit", deadline=time.time_ns() // 1_000_000 + 120_000)
        task_row(state, paths[4], peer=peer, mid=4, identity=41, size=len(DATA), state="failed",
                 error="checksum or integrity verification failed: size mismatch")
        raise backend.TdlnCommandError("退出码 4")

    monkeypatch.setattr(backend, "_run", run)

    async def scenario():
        tasks = await start(_ReadyBatch(len(items)), client, items)
        good, waiting, unknown, failed = await asyncio.wait_for(
            asyncio.gather(*tasks, return_exceptions=True), 6,
        )
        assert good[0].read_bytes() == DATA
        assert isinstance(waiting, FloodWaitError) and 115 <= waiting.seconds <= 120
        assert isinstance(unknown, backend.TdlnUnconfirmed)
        assert isinstance(failed, backend.TdlnTransferFailure)

    asyncio.run(scenario())


@pytest.mark.parametrize("key,peer", [("failed", PEER), ("failed", -PEER), ("deleted_ids", -PEER)])
def test_summary_uses_raw_peer_id_within_one_typed_manifest(tmp_path, key, peer):
    _, items = jobs(tmp_path, 1)
    media = replace(items[0][0], peer=peer)
    source = f"{abs(peer)}/{media.mid}"
    reason = ({"source": source, "error": "checksum or integrity verification failed: size"}
              if key == "failed" else source)
    assert media.confirmed_failure({key: [reason]}, 0)
    assert not media.confirmed_failure({key: [source + "0"]}, 0)
    assert not media.confirmed_failure({"skipped_deleted": 1}, 0)


@pytest.mark.parametrize("cause", [
    "disk full or insufficient space at '/example': no space",
    "storage error: offline", "disk I/O error: write failed",
])
def test_partial_summary_excludes_local_storage_without_exposing_path(tmp_path, cause):
    _, items = jobs(tmp_path, 1)
    media = items[0][0]
    summary = {"failed": [{"source": f"{abs(media.peer)}/{media.mid}", "error": cause}]}
    with pytest.raises(backend.TdlnStorageError) as caught:
        media.confirmed_failure(summary, 0)
    assert cause not in str(caught.value)


@pytest.mark.parametrize("premium", [False, True])
@pytest.mark.parametrize("persisted", [0, 90])
def test_typed_wait_uses_remaining_or_longer_explicit_deadline(tmp_path, monkeypatch, premium, persisted):
    from telethon.errors import FloodPremiumWaitError, FloodWaitError

    _, items = jobs(tmp_path, 1)
    media = items[0][0]
    now = 1230000000
    monkeypatch.setattr(backend.time, "time_ns", lambda: now * 1_000_000)
    cause = f"rate limited for 75s (premium={str(premium).lower()})"
    task_row(media.state, media.payload, peer=media.peer, mid=media.mid, identity=41,
             size=len(DATA), state="failed", error=cause)
    with closing(sqlite3.connect(media.state / "tdln.sqlite")) as db, db:
        db.execute("UPDATE tasks SET updated_at_ms=?", (now - 5000,))
    summary = {"failed": [{"source": f"{abs(media.peer)}/{media.mid}", "error": cause}]}
    with pytest.raises(FloodPremiumWaitError if premium else FloodWaitError) as wait:
        media.confirmed_failure(summary, now - 10000, known_wait=persisted)
    assert wait.value.seconds == max(70, persisted)


@pytest.mark.parametrize("cause", [None, "network/protocol error: disconnected", "unrecognized"])
def test_exact_member_with_ambiguous_cause_is_not_spent(tmp_path, cause):
    _, items = jobs(tmp_path, 1)
    media = items[0][0]
    task_row(media.state, media.payload, peer=media.peer, mid=media.mid, identity=41,
             size=len(DATA), state="failed", error=cause)
    assert not media.confirmed_failure(
        {"failed": [{"source": f"{abs(media.peer)}/{media.mid}", "error": cause}]}, 0,
    )

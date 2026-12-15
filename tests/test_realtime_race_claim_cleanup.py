"""A speculative scheduler probe must neither park live work nor strand an acquired lease."""
import asyncio
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from types import SimpleNamespace

import pytest

from tests.test_realtime_lifecycle import ACCOUNT, GROUP, PEER, OfflineTelegram, make_app, post
from tests.test_realtime_push_dispatch import LIVE, job
from tgdl import gui, multi_runtime
from tgdl.accounts import Account
from tgdl.history import DownloadHistory
from tgdl.slots import make_plan


@pytest.mark.parametrize("account", [ACCOUNT, "secondary"])
@pytest.mark.parametrize("stop_after_claim", [False, True], ids=["busy-probe", "busy-abort"])
def test_writer_at_race_claim_boundary(tmp_path, monkeypatch, account, stop_after_claim):
    path = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(path))

    async def run(history, writer, pool):
        started = asyncio.Queue()

        class Held(OfflineTelegram):
            async def download_media(self, message, **kwargs):
                started.put_nowait(message.id)
                await asyncio.Future()

        client = Held({1: post(1), 2: post(2)})
        app = make_app(tmp_path, client, [LIVE])
        slots = app._slots
        slots.configure(make_plan([(a, 1, [LIVE]) for a in ("sibling", account)], extras={account: 0}))
        other = slots.acquire("sibling", 1, PEER, file_key=(PEER, 1), realtime_item=LIVE)
        assert other is not None

        if account == ACCOUNT:
            worker = app._monitor_download_dispatch(1, 0, 1)
            ready = app._realtime_ready
            stop = app._monitor_download_stop.set
        else:
            aux = multi_runtime.AccountMonitorRuntime(
                Account(account, account), app._account_registry, slots=slots, ask=None,
                on_log=lambda *_: None, on_saved=lambda *_: None, on_progress=lambda *_: None,
            )
            aux.client = client
            assert aux.start_monitoring()
            monkeypatch.setattr(aux, "_channels", lambda: [LIVE])
            settings = SimpleNamespace(download_dir=app.settings.download_dir, temp_download_dir=None,
                                       media_concurrency=1, media_retries=0, media_speed_kib=0,
                                       chunk_concurrency=1)
            monkeypatch.setattr(multi_runtime, "read_env_values", lambda _: vars(settings))
            worker = aux._download_loop(settings)
            ready = aux._realtime_ready
            stop = aux.stop

        history.start_realtime(account, PEER, "live", 0)
        history.commit_realtime(account, PEER, "live", 2, [job(1), job(2)])
        ready.service = SimpleNamespace(ready_peers={PEER}, valid_push=lambda *_: True)
        committed = asyncio.Event()
        committed.set()
        ready.push(LIVE, job(1), client.server[1], GROUP, 1, committed)

        select = DownloadHistory.pending_for_peer
        claim = DownloadHistory.try_claim
        attempted = asyncio.Event()
        release = None
        checked_read = False

        def probe(ledger, peer, **kwargs):
            nonlocal checked_read
            if kwargs["account_id"] == account and not attempted.is_set():
                # A different account must be free to inspect the coordinator during SQL work.
                assert pool.submit(slots.file_available, (peer, 2)).result(timeout=2)
                checked_read = True
            return select(ledger, peer, **kwargs)

        def contend(ledger, owner, peer, mid, **kwargs):
            nonlocal release
            assert (owner, peer, mid) == (account, PEER, 2)
            # A different thread can inspect the already-reserved permit during SQLite work.
            assert not pool.submit(slots.file_available, (peer, mid)).result(timeout=2)
            if stop_after_claim:
                token = claim(ledger, owner, peer, mid, **kwargs)
                assert token
                stop()  # Stop after COMMIT, before the dispatcher's admission check.
            writer.execute("BEGIN IMMEDIATE")
            attempted.set()
            # An independent writer must be able to finish even if the loop is waiting in SQLite.
            release = threading.Timer(0.12 if stop_after_claim else 3, writer.rollback)
            release.start()
            if stop_after_claim:
                return token
            return claim(ledger, owner, peer, mid, **kwargs)

        monkeypatch.setattr(DownloadHistory, "pending_for_peer", probe)
        monkeypatch.setattr(DownloadHistory, "try_claim", contend)
        task = asyncio.create_task(worker)
        try:
            await asyncio.wait_for(attempted.wait(), 5)
            assert checked_read
            if stop_after_claim:
                await asyncio.wait_for(task, 5)
                assert started.empty()
            else:
                assert await asyncio.wait_for(started.get(), 5) == 1
                assert writer.in_transaction, "A busy probe stalled the fresh path until the writer finished"
        finally:
            if release is not None:
                release.cancel()
                release.join()
            writer.rollback()
            slots.release(other)
            if not task.done():
                task.cancel()
                await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), 5)
        assert not history.active_claims(), "Aborted dispatch left a live lease"
        assert slots.base_in_use(account) == 0 and slots.file_available((PEER, 2))
        assert [p.message_id for p in history.pending_for_peer(PEER, account_id=account)] == [1, 2]

    with (closing(DownloadHistory(path)) as history,
          closing(sqlite3.connect(path, check_same_thread=False)) as writer,
          ThreadPoolExecutor(max_workers=1) as pool):
        asyncio.run(run(history, writer, pool))

"""A completed realtime file should wake its competing transport, not its renewal timer."""
import asyncio
from contextlib import closing
from types import SimpleNamespace

import pytest

from tests.test_realtime_lifecycle import (
    ACCOUNT, GROUP, PEER, TARGET, OfflineTelegram, eventually, make_app, payload, post,
    published_photos,
)
from tgdl import gui, multi_runtime, realtime_runtime
from tgdl.accounts import Account
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.slots import make_plan


@pytest.mark.parametrize(("fresh", "winner", "commit_fails"), [
    ("both", ACCOUNT, False),
    ("both", ACCOUNT, True),
    (ACCOUNT, ACCOUNT, False),        # Default fresh push beats secondary durable realtime download.
    (ACCOUNT, "secondary", False),   # Secondary durable download beats default fresh push.
    ("secondary", ACCOUNT, False),   # Default durable download beats secondary fresh push.
    ("secondary", "secondary", False),
])
def test_committed_save_wakes_blocked_peer_transport(tmp_path, monkeypatch, fresh, winner, commit_fails):
    """Two real dispatchers and SQLite; losers never get another byte or a progress callback."""
    monkeypatch.setenv("TGDL_DATA_DIR", str(tmp_path))
    path = tmp_path / "tgdl_download_history.sqlite3"
    monkeypatch.setattr(gui, "DownloadHistory", lambda: DownloadHistory(path))
    accounts = (ACCOUNT, "secondary")
    loser = next(a for a in accounts if a != winner)
    row = dict(target=TARGET, peer_id=PEER, mode="realtime", enabled=True,
               types="photo", realtime_epoch="race", minutes=5)
    mid = 99
    job = PendingMedia(PEER, mid, TARGET, GROUP.title, "photo", "winner-99")

    async def run(history):
        started = {a: asyncio.Event() for a in accounts}
        release = {a: asyncio.Event() for a in accounts}
        cancelled = {a: asyncio.Event() for a in accounts}
        entering_publication = asyncio.Event()
        finish_publication = asyncio.Event()

        class Held(OfflineTelegram):
            def __init__(self, account):
                super().__init__({mid: post(mid)})
                self.account = account

            async def download_media(self, message, **kwargs):
                started[self.account].set()
                try:
                    await release[self.account].wait()
                except asyncio.CancelledError:
                    cancelled[self.account].set()
                    raise
                return await super().download_media(message, **kwargs)

        commit_failed = asyncio.Event()
        real_publish = realtime_runtime.publish_staged

        async def gated_publish(ledger, pending, account, *args, **kwargs):
            if account == winner and pending.message_id == mid:
                entering_publication.set()
                await finish_publication.wait()
                if commit_fails:
                    commit_failed.set()
                    raise OSError("offline simulated publication failure")
            return await real_publish(ledger, pending, account, *args, **kwargs)

        monkeypatch.setattr(realtime_runtime, "publish_staged", gated_publish)
        clients = {a: Held(a) for a in accounts}
        app = make_app(tmp_path, clients[ACCOUNT], [row])
        settings = SimpleNamespace(download_dir=app.settings.download_dir, temp_download_dir=None,
                                   media_concurrency=1, media_retries=0, chunk_concurrency=1,
                                   media_speed_kib=0)
        app.settings = settings
        aux = multi_runtime.AccountMonitorRuntime(
            Account("secondary", "secondary"), app._account_registry, slots=app._slots,
            ask=None, on_log=lambda *_: None, on_saved=lambda *_: None, on_progress=lambda *_: None,
        )
        aux.client = clients["secondary"]
        assert aux.start_monitoring()
        monkeypatch.setattr(aux, "_channels", lambda: [row])
        app._slots.configure(make_plan([(a, 1, [row]) for a in accounts]))
        for a, ready in ((ACCOUNT, app._realtime_ready), ("secondary", aux._realtime_ready)):
            history.start_realtime(a, PEER, "race", mid - 1)
            history.commit_realtime(a, PEER, "race", mid, [job])
            ready.service = SimpleNamespace(ready_peers={PEER}, valid_push=lambda *_: True)
            if fresh in ("both", a):
                durable = asyncio.Event()
                durable.set()
                ready.push(row, job, clients[a].server[mid], GROUP, 1, durable)

        workers = [asyncio.create_task(app._monitor_download_dispatch(1, 0, 1)),
                   asyncio.create_task(aux._download_loop(settings))]
        try:
            await asyncio.wait_for(asyncio.gather(*(e.wait() for e in started.values())), 3)
            # The two admitted transports really took the paths claimed by this case.
            assert {a: c.lookups for a, c in clients.items()} == {
                a: ([] if fresh in ("both", a) else [mid]) for a in accounts
            }
            release[winner].set()
            await asyncio.wait_for(entering_publication.wait(), 3)
            assert not history.contains(PEER, mid)
            assert not cancelled[loser].is_set(), "100% transfer is not a published file"
            finish_publication.set()
            if commit_fails:
                await asyncio.wait_for(commit_failed.wait(), 2)
                assert not history.contains(PEER, mid)
                assert not cancelled[loser].is_set()
                release[loser].set()  # The surviving transport can still save.
            await eventually(lambda: history.contains(PEER, mid))
            # No new inbound data, abort request, or 30-second renewal timer.
            if commit_fails:
                assert not cancelled[loser].is_set()
            else:
                await asyncio.wait_for(cancelled[loser].wait(), 2)
                assert not cancelled[winner].is_set()
            assert [p.read_bytes() for p in published_photos(settings.download_dir)] == [payload(mid)]
            assert not history.active_claims()
            assert history.pending_count() == 0
        finally:
            finish_publication.set()
            for gate in release.values():
                gate.set()
            app._monitor_download_stop.set()
            aux.stop()
            await asyncio.wait_for(asyncio.gather(*workers), 5)

    with closing(DownloadHistory(path)) as ledger:
        asyncio.run(run(ledger))


def test_peer_signal_is_scoped_across_event_loops():
    """Account runtimes own separate event loops; wake only the competitor for this file."""
    from threading import Thread
    from tgdl.realtime_race import RealtimeRaces, RealtimeSiblingSaved

    races = RealtimeRaces()
    key = (PEER, 99)
    active = {
        # label: (peer/key, account, still transferring?)
        "loser": (key, "secondary", True),
        "same_account": (key, "default", True),
        "other_post": ((PEER, 100), "secondary", True),
        "other_peer": ((PEER + 1, 99), "secondary", True),
        "already_finalizing": (key, "third", False),
    }
    result = {}

    async def run():
        main = asyncio.get_running_loop()
        all_armed = asyncio.Event()
        saw_stop = asyncio.Event()
        worker_loop = asyncio.new_event_loop()
        release = asyncio.Event()

        async def competitor(name, job_key, account, still_transferring):
            with races.entry(job_key, account) as ticket:
                try:
                    with ticket.transport():
                        if still_transferring:
                            await release.wait()
                    if not still_transferring:
                        await release.wait()  # Finished transport: publication/cleanup may be waiting.
                except RealtimeSiblingSaved:
                    result[name] = "peer won"
                    main.call_soon_threadsafe(saw_stop.set)
                else:
                    result[name] = "finished"

        async def background():
            tasks = [asyncio.create_task(competitor(label, *params)) for label, params in active.items()]
            await asyncio.sleep(0)  # all five coroutines reached their gates on this loop
            main.call_soon_threadsafe(all_armed.set)
            await asyncio.gather(*tasks)

        def run_background():
            try:
                worker_loop.run_until_complete(background())
            finally:
                worker_loop.close()

        thread = Thread(target=run_background, daemon=True)
        thread.start()
        try:
            await asyncio.wait_for(all_armed.wait(), 3)
            with races.entry(key, "default") as winner:
                winner.committed()
                await asyncio.wait_for(saw_stop.wait(), 2)
        finally:
            worker_loop.call_soon_threadsafe(release.set)
            await asyncio.to_thread(thread.join, 4)
        assert not thread.is_alive()
        assert result == {name: ("peer won" if name == "loser" else "finished") for name in active}
        # No tombstone for an old run: a later attempt may start normally.
        with races.entry(key, "secondary") as later, later.transport():
            await asyncio.sleep(0)

    asyncio.run(run())

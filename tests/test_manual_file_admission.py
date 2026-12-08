"""A graceful drain refuses only a file that has not started its network work."""
import asyncio
from contextlib import closing
from types import SimpleNamespace
from threading import Event

from tgdl import downloader
from tgdl.history import DownloadHistory
from tgdl.slots import SlotCoordinator


def test_manual_drain_during_setup_keeps_other_transfer_alive(monkeypatch, tmp_path):
    stop = Event()
    async def run(history):
        sending, prepared, proceed, declined = (asyncio.Event() for _ in range(4))
        async def transfer(client, message, dest, base, stats, *, manual_link, **opts):
            if message.id == 1:
                manual_link()
                sending.set()
                await proceed.wait()
                return tmp_path / base
            await sending.wait()
            prepared.set()
            while not stop.is_set():
                await asyncio.sleep(.001)
            try:
                manual_link()
            finally:
                declined.set()
            raise AssertionError("new media request made while draining")

        async def jobs():
            for mid in (1, 2):
                yield SimpleNamespace(id=mid), tmp_path, str(mid)
        monkeypatch.setattr(downloader, "_download_with_retry", transfer)
        done = asyncio.create_task(downloader.download_many(
            None, jobs(), stats=downloader.DownloadStats(), concurrency=2,
            gui_slots=SlotCoordinator(), peer_id=33, account_id="B", stop_event=stop, history=history,
        ))
        try:
            await asyncio.wait_for(prepared.wait(), 2)
            stop.set()
            await asyncio.wait_for(declined.wait(), 2)
            await asyncio.sleep(.02)
            assert not done.done()
        finally:
            proceed.set()
        assert await asyncio.wait_for(done, 2) == [tmp_path / "1"]
        assert history.active_claims() == []
    with closing(DownloadHistory(tmp_path / "history.sqlite")) as history:
        asyncio.run(run(history))


def test_waiting_file_cannot_clear_another_waiters_turn():
    slots = SlotCoordinator()
    slots.wait_manual("B", True)
    slots.wait_manual("B", True)
    slots.wait_manual("B", False)
    assert slots.acquire("B", 1, file_key=(10, 2), scheduled_monitor=True) is None
    slots.wait_manual("B", False)
    assert slots.acquire("B", 1, file_key=(10, 2), scheduled_monitor=True) is not None


def test_manual_history_cancel_during_open_closes_late_handle_off_loop():
    import threading
    entered, release, closed = (Event() for _ in range(3))
    ui = threading.get_ident()
    class SlowHistory:
        def __init__(self):
            assert threading.get_ident() != ui
            entered.set()
            assert release.wait(2)
        def close(self):
            assert threading.get_ident() != ui
            closed.set()
    async def use():
        async with downloader.manual_history_scope(SlowHistory, offload=True):
            raise AssertionError("cancelled open was consumed")
    async def run():
        job = asyncio.create_task(use())
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            job.cancel()
        finally:
            release.set()
        try:
            await job
        except asyncio.CancelledError:
            pass
        assert closed.is_set()
    asyncio.run(run())


def test_manual_parser_binding_and_catalog_writes_stay_off_shared_loop(monkeypatch, tmp_path):
    import threading
    from tgdl import parser
    ui = threading.get_ident()
    seen = set()
    def offthread(original, what):
        def check(*args, **kwargs):
            assert threading.get_ident() != ui
            seen.add(what)
            return original(*args, **kwargs)
        return check
    monkeypatch.setattr(downloader, "peer_download_folder", offthread(downloader.peer_download_folder, "binding"))
    monkeypatch.setattr(parser, "write_catalog", offthread(parser.write_catalog, "catalog"))
    class Empty:
        async def get_entity(self, _):
            return SimpleNamespace(id=88, title="channel")
        async def iter_messages(self, *args, **kwargs):
            return
            yield
    for dry in (True, False):
        asyncio.run(parser.parse_channel(Empty(), target="@chan", download_dir=tmp_path, account_id="B",
                    limit=1, since=None, until=None, catalog_only=True, dry_run=dry))
        assert seen == ({"binding"} if dry else {"binding", "catalog"})

from unittest.mock import AsyncMock
import asyncio
import sqlite3
import threading
import time

import pytest
from contextlib import closing
from types import SimpleNamespace

from tgdl import downloader
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
from tgdl.realtime_runtime import FreshPush, transfer_push
from tgdl.slots import SlotCoordinator, make_plan
from tests.test_download_lease_fence import (
    work,
    FakeClient,
    PEER,
    MESSAGE,
    BASE,
    PAYLOAD,
    _downloaded_by,
)
from tests.test_realtime_lifecycle import (
    PEER as LIVE_PEER,
    TARGET,
    GROUP,
    post,
    OfflineTelegram,
    published_photos,
)
from tests.test_realtime_release_regressions import row


def test_fresh_publish_cancel_discards_slow_read_probe(tmp_path, monkeypatch):
    db = tmp_path / "ledger"
    root = tmp_path / "media"
    item = row()
    slots = SlotCoordinator()
    slots.configure(make_plan([("a", 1, [item])]))
    job = PendingMedia(LIVE_PEER, 99, TARGET, "test", "photo", "img")
    entered, release = threading.Event(), threading.Event()
    actual_folder = downloader.peer_download_folder

    def slow_folder(*args, **kwargs):
        entered.set()
        assert release.wait(3)
        return actual_folder(*args, **kwargs)

    monkeypatch.setattr(downloader, "peer_download_folder", slow_folder)

    async def scenario():
        durable = asyncio.Event()
        durable.set()
        push = FreshPush(item, job, post(99), GROUP, 0, time.monotonic(), durable)
        task = asyncio.create_task(
            transfer_push(
                push,
                ready=SimpleNamespace(valid=lambda _: True),
                slots=slots,
                client=OfflineTelegram({}),
                account="a",
                path=db,
                root=root,
                flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                on_saved=lambda *_: None,
                on_progress=lambda *_: None,
                log=lambda *_: None,
            )
        )
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(task, 1)
            assert not release.is_set()
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
        with closing(DownloadHistory(db)) as c:
            assert not c.contains(LIVE_PEER, 99)
            assert c.publication_intent(LIVE_PEER, 99) is None
            assert c._connection.execute("SELECT COUNT(*) FROM download_completion_events").fetchone() == (0,)

    with closing(DownloadHistory(db)) as h:
        h.start_realtime("a", LIVE_PEER, "epoch", 98)
        h.commit_realtime("a", LIVE_PEER, "epoch", 99, [job])
        asyncio.run(scenario())


def test_adoption_prefers_newer_valid_intent(work, monkeypatch):
    history, other, folder, clock, token, db = work
    candidate = folder / f"{BASE}.mp4"
    candidate.write_bytes(b"?" * len(PAYLOAD))  # Same size alone isn't identity.
    staged = folder / "staged"
    staged.write_bytes(PAYLOAD)
    final_b = folder / f"{BASE}_1.mp4"
    inserted = False
    actual = downloader._regular_media_size

    def crash_publish(source, path):
        downloader._publish_noclobber(source, path)
        raise sqlite3.OperationalError("injected last transaction failure")

    def with_competitor(path):
        nonlocal inserted
        if path == candidate and not inserted:
            inserted = True
            other.start_realtime("B", PEER, "epoch", MESSAGE - 1)
            job = PendingMedia(PEER, MESSAGE, "@target", "target", "video", BASE)
            try:
                other.publish_realtime_media(
                    job,
                    "B",
                    "epoch",
                    "videos",
                    len(PAYLOAD),
                    staged,
                    lambda: final_b,
                    crash_publish,
                )
            except sqlite3.OperationalError:
                pass
            assert (
                other.publication_intent(PEER, MESSAGE) is not None
                and final_b.read_bytes() == PAYLOAD
            )
        return actual(path)

    monkeypatch.setattr(downloader, "_regular_media_size", with_competitor)
    client = FakeClient()
    msg = SimpleNamespace(
        id=MESSAGE,
        media=SimpleNamespace(
            document=SimpleNamespace(size=len(PAYLOAD), mime_type="video/mp4")
        ),
    )

    async def scenario():
        await downloader._download_with_retry(
            client,
            msg,
            folder,
            BASE,
            downloader.DownloadStats(),
            skip_existing=True,
            retries=0,
            history=history,
            peer_id=PEER,
            account_id="A",
            claim_token=token,
        )

    asyncio.run(scenario())
    assert other.publication_intent(PEER, MESSAGE) is None
    assert _downloaded_by(db) == ("B", str(final_b))


def test_read_only_probe_releases_global_crossvolume_copy_lock(tmp_path, monkeypatch):
    db = tmp_path / "ledger"
    path_a, path_b = tmp_path / "drive-a" / "a", tmp_path / "drive-b" / "b"
    path_a.mkdir(parents=True)
    path_b.mkdir(parents=True)
    entered, release, b_transferred = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )
    real_existing = downloader._existing_media
    probe_a = 0

    def slow_if_done(folder, *args):
        nonlocal probe_a
        if folder == path_a:
            probe_a += 1
            if probe_a == 2:
                entered.set()
                assert release.wait(3)
        return real_existing(folder, *args)

    monkeypatch.setattr(downloader, "same_volume", AsyncMock(return_value=False))
    monkeypatch.setattr(downloader, "_existing_media", slow_if_done)

    async def run():
        with closing(DownloadHistory(db)) as history:
            entries = [
                PendingMedia(201, 1, "@a", "a", "video", "one"),
                PendingMedia(202, 2, "@b", "b", "video", "two"),
            ]
            history.enqueue_media(entries)

            async def download(entry, dest, client):
                t = history.try_claim("a", entry.peer_id, entry.message_id)
                assert t
                msg = SimpleNamespace(
                    id=entry.message_id,
                    media=SimpleNamespace(
                        document=SimpleNamespace(
                            size=len(PAYLOAD), mime_type="video/mp4"
                        )
                    ),
                )
                return await downloader._download_with_retry(
                    client,
                    msg,
                    dest,
                    entry.base,
                    downloader.DownloadStats(),
                    skip_existing=True,
                    retries=0,
                    history=history,
                    peer_id=entry.peer_id,
                    account_id="a",
                    claim_token=t,
                )

            a = asyncio.create_task(download(entries[0], path_a, FakeClient()))
            try:
                assert await asyncio.to_thread(entered.wait, 2)
                b = asyncio.create_task(
                    download(entries[1], path_b, FakeClient(b_transferred.set))
                )
                assert await asyncio.to_thread(b_transferred.wait, 2)
                await asyncio.wait_for(b, 1)
                assert not a.done()
                assert history.contains(202, 2)
                assert history._connection.execute(
                    "SELECT peer_id, saved_bytes FROM download_completion_events"
                ).fetchall() == [(202, len(PAYLOAD))]
            finally:
                release.set()
                await asyncio.gather(a, b)
            assert history.contains(202, 2)
            assert history._connection.execute(
                "SELECT peer_id, saved_bytes FROM download_completion_events ORDER BY peer_id"
            ).fetchall() == [(201, len(PAYLOAD)), (202, len(PAYLOAD))]

    asyncio.run(run())


def test_chunk_preallocation_failure_does_not_spend_backup(tmp_path, monkeypatch):
    from pathlib import Path

    db = tmp_path / "history"
    folder = tmp_path / "media"
    job = PendingMedia(214, 1, "@a", "a", "video", "test")
    opened = Path.open

    def broken_disk(path, mode="r", *args, **kwargs):
        if path.name == "data.mp4" and mode == "wb":
            raise OSError("injected unavailable staging disk")
        return opened(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", broken_disk)

    class Client:
        did_use_network = False

        async def iter_download(self, *args, **kwargs):
            self.did_use_network = True
            yield b"foo"

    client = Client()
    message = SimpleNamespace(
        id=1,
        media=SimpleNamespace(
            document=SimpleNamespace(size=32 * 1024**2, mime_type="video/mp4")
        ),
    )

    async def run():
        with closing(DownloadHistory(db)) as h:
            h.start_realtime("A", 214, "epoch", 0)
            h.commit_realtime("A", 214, "epoch", 1, [job])
            assert h.record_realtime_failure(
                "A", 214, 1, epoch="epoch", started=time.time()
            ).alternate_window
            token = h.try_claim("B", 214, 1)
            assert token
            res = await downloader._download_with_retry(
                client,
                message,
                folder,
                "test",
                downloader.DownloadStats(),
                skip_existing=True,
                retries=0,
                history=h,
                peer_id=214,
                account_id="B",
                claim_token=token,
                monitor_flow=MonitorFlow(
                    MonitorPause(), SharedSpeedLimiter(), lambda: 2
                ),
            )
            assert res is None and not client.did_use_network
            assert h.release_claim("B", 214, 1, token=token)
            assert h.try_claim("C", 214, 1) is not None

    asyncio.run(run())


def test_canceled_competitor_keeps_other_staged_transfer(tmp_path, monkeypatch):
    path = tmp_path / "ledger"
    root = tmp_path / "media"
    enters_a = threading.Event()
    release_a = threading.Event()
    prepared_b = threading.Event()
    transferred_b = asyncio.Event()
    release_b = threading.Event()
    actual = DownloadHistory.finish_realtime_publication_step

    def order(self, job, account, *args, **kwargs):
        if account == "a" and kwargs["pending_path"] is not None:
            enters_a.set()
            assert release_a.wait(3)
        result = actual(self, job, account, *args, **kwargs)
        if account == "b" and result[0] == "prepared":
            prepared_b.set()
            assert release_b.wait(3)
        return result

    monkeypatch.setattr(DownloadHistory, "finish_realtime_publication_step", order)

    async def scenario():
        slots = SlotCoordinator()
        item = row()
        slots.configure(make_plan([("a", 1, [item]), ("b", 1, [item])]))
        job = PendingMedia(LIVE_PEER, 99, TARGET, "title", "photo", "shot")
        dur = asyncio.Event()
        dur.set()
        push = FreshPush(item, job, post(99), GROUP, 0, time.monotonic(), dur)
        logs = []

        class Client(OfflineTelegram):
            def __init__(self, account):
                super().__init__({})
                self.account = account

            async def download_media(self, message, **kwargs):
                result = await super().download_media(message, **kwargs)
                if self.account == "b":
                    transferred_b.set()
                return result

        def transfer(account):
            return transfer_push(
                push,
                ready=SimpleNamespace(valid=lambda _: True),
                slots=slots,
                client=Client(account),
                account=account,
                path=path,
                root=root,
                flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                on_saved=logs.append,
                on_progress=lambda *_: None,
                log=logs.append,
            )

        with closing(DownloadHistory(path)) as h:
            for a in ("a", "b"):
                h.start_realtime(a, LIVE_PEER, "epoch", 98)
                h.commit_realtime(a, LIVE_PEER, "epoch", 99, [job])
            a = asyncio.create_task(transfer("a"))
            b = None
            try:
                assert await asyncio.to_thread(enters_a.wait, 2)
                b = asyncio.create_task(transfer("b"))
                await asyncio.wait_for(transferred_b.wait(), 2)
                assert not await asyncio.to_thread(prepared_b.wait, 0.2)
                b.cancel()
                release_b.set()
                await asyncio.gather(b, return_exceptions=True)
                release_a.set()
                await asyncio.wait_for(a, 2)
                assert h.publication_intent(LIVE_PEER, 99) is None
                assert h.contains(LIVE_PEER, 99)
                files = published_photos(root)
                assert len(files) == 1
                from tests.test_realtime_lifecycle import payload

                assert files[0].read_bytes() == payload(99)
                with closing(sqlite3.connect(path)) as conn:
                    assert conn.execute(
                        "SELECT account_id FROM downloaded_media WHERE peer_id=? AND message_id=99",
                        (LIVE_PEER,),
                    ).fetchone() == ("a",)
            finally:
                release_a.set()
                release_b.set()
                await asyncio.gather(*(t for t in (a, b) if t), return_exceptions=True)

    asyncio.run(scenario())

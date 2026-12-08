"""Whole-file service deferrals are durable, distinct from failed media."""
import asyncio
from contextlib import closing
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace

import pytest
from telethon.errors import FileReferenceExpiredError, FloodPremiumWaitError, FloodWaitError
from telethon.tl.functions.messages import GetMessagesRequest
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.functions.users import GetUsersRequest
from telethon.tl.types import InputDocumentFileLocation

from tgdl import downloader, history as ledger_module
from tgdl.history import DownloadHistory, PendingMedia, ServerDeferral
from tgdl.tdln_batch import TdlnBatches
from tests.test_throttle_workers import ORDINARY_JOB, setup_workers


def key(job=ORDINARY_JOB):
    return job.peer_id, job.message_id


def defer(ledger, account, now, written=0, *, variant="video-a", cooldown=60, send=True):
    token = ledger.try_claim(account, *key(), now=now)
    assert token
    if send:
        assert ledger.begin_media_transfer(account, *key(), token=token, now=now)
    result = ledger.finish_server_deferral(
        account, *key(), token=token, cooldown=cooldown, downloaded=written, variant=variant, now=now,
    )
    assert ledger.finish_server_deferral(
        account, *key(), token=token, cooldown=cooldown, downloaded=written, variant=variant, now=now,
    ) is None, "the same completed attempt cannot count twice"
    return result


def test_wait_streak_uses_shared_high_water_and_survives_restart(tmp_path, monkeypatch):
    db = tmp_path / "history.sqlite3"
    clock = SimpleNamespace(now=0)
    monkeypatch.setattr(ledger_module, "time", SimpleNamespace(time=lambda: clock.now))
    other = PendingMedia(101, 1, "elsewhere", "Other", "video", "1")
    with closing(DownloadHistory(db)) as ledger:
        ledger.enqueue_media([ORDINARY_JOB, other])
        assert defer(ledger, "a", 10, 20) == ServerDeferral(0, False)
        assert defer(ledger, "b", 11, 20) == ServerDeferral(1, False)
        assert defer(ledger, "a", 70, 15) == ServerDeferral(2, False)

    clock.now = 71
    with closing(DownloadHistory(db)) as ledger:
        assert defer(ledger, "b", clock.now, 30) == ServerDeferral(0, False)
        assert defer(ledger, "a", 130, 30) == ServerDeferral(1, False)
        assert defer(ledger, "b", 131, 1) == ServerDeferral(2, False)
        assert defer(ledger, "a", 190, cooldown=180) == ServerDeferral(3, True)
        clock.now = 191
        assert ledger.stopped_media_downloads() == [ORDINARY_JOB]
        assert ledger.server_deferral_stops([key(), key(other)]) == {key()}
        assert not ledger.pending_for_target(ORDINARY_JOB.target, account_id="free")
        assert not ledger.pending_for_peer(ORDINARY_JOB.peer_id, account_id="free")
        assert ledger.pending_for_peer(other.peer_id, account_id="free") == [other]
        assert ledger.try_claim("free", *key(), now=clock.now) is None
        # Switching modes must not turn an old automatic hold into a fresh push.
        ledger.start_realtime("free", ORDINARY_JOB.peer_id, "new", 0)
        assert ledger.commit_realtime("free", ORDINARY_JOB.peer_id, "new", 1, [ORDINARY_JOB]) == (1, 1)
        assert not ledger.pending_for_peer(ORDINARY_JOB.peer_id, account_id="free", realtime=True)
        assert not ledger.realtime_push_status(db, "free", *key())[0]
        # A push admitted before the scheduled stop may still finish publishing.
        assert ledger.realtime_push_current(db, *key(), 0)
        # A stopped task stays in the retry list even if a scanner marks it missing.
        ledger.remove_pending(*key())
        ledger.mark_failure(*key())
        assert ledger.stopped_media_downloads() == [ORDINARY_JOB]

    with closing(DownloadHistory(db)) as ledger:
        assert ledger.hold_monitor_file(*key(), "paused") == "paused"
        assert ledger.retry_stopped_media(*key())
        assert not ledger.stopped_media_downloads()
        assert not ledger.monitor_file_hold(*key())
        assert ledger.try_claim("a", *key(), now=369) is None
        assert not ledger.realtime_push_status(db, "a", *key())[0]
        assert ledger.try_claim("a", *key(), now=370)


def test_new_media_and_preexisting_engine_wait_do_not_reuse_a_streak(tmp_path):
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        history.enqueue_media([ORDINARY_JOB])
        assert defer(history, "a", 1) == ServerDeferral(1, False)
        assert defer(history, "a", 61, send=False) is None
        assert defer(history, "a", 121) == ServerDeferral(2, False)
        assert defer(history, "a", 181, variant="edited") == ServerDeferral(1, False)
        assert not history.stopped_media_downloads()


def test_proven_non_rate_failure_breaks_streak_but_keeps_high_water(tmp_path):
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        history.enqueue_media([ORDINARY_JOB])
        assert defer(history, "a", 1, 20) == ServerDeferral(0, False)
        assert defer(history, "a", 61, 20) == ServerDeferral(1, False)
        assert defer(history, "a", 121, 20) == ServerDeferral(2, False)
        token = history.try_claim("a", *key(), now=181)
        assert token and history.begin_media_transfer("a", *key(), token=token, now=181)
        result = history.finish_media_timeout("a", *key(), token=token, now=181,
                                              downloaded=30, variant="video-a")
        assert result is not None and result.rounds == 1
        assert defer(history, "a", 3781, 25) == ServerDeferral(1, False)
        assert not history.stopped_media_downloads()


def test_expired_claim_does_not_charge_or_replace_newer_lease(tmp_path):
    db = tmp_path / "history.sqlite3"
    with closing(DownloadHistory(db)) as a, closing(DownloadHistory(db)) as b:
        a.enqueue_media([ORDINARY_JOB])
        stale = a.try_claim("a", *key(), now=1, ttl=1)
        assert stale and a.begin_media_transfer("a", *key(), token=stale, now=1)
        recent = b.try_claim("b", *key(), now=2)
        assert recent and b.begin_media_transfer("b", *key(), token=recent, now=2)
        assert a.finish_server_deferral("a", *key(), token=stale, cooldown=999, now=2,
                                        downloaded=999, variant="old") is None
        assert b.finish_server_deferral("b", *key(), token=recent, cooldown=100, now=2,
                                        downloaded=0, variant="new") == ServerDeferral(1, False)
        assert defer(a, "a", 3, variant="new") == ServerDeferral(2, False)


def test_manual_retry_clears_terminal_states_not_deadline(tmp_path):
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        history.enqueue_media([ORDINARY_JOB])
        for now in (0, 60, 120):
            defer(history, "a", now)
        # An admitted realtime attempt can still record its own terminal timeout.
        with history._connection:
            history._connection.execute(
                "INSERT INTO media_timeout_retry(peer_id,message_id,rounds) VALUES(?,?,4)", key())
        assert history.retry_stopped_media(*key(), now=121)
        assert not history.stopped_media_downloads()
        assert history.try_claim("a", *key(), now=179) is None
        assert history.try_claim("a", *key(), now=180)


def test_explicit_manual_transfer_can_complete_an_auto_held_file(tmp_path):
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        history.enqueue_media([ORDINARY_JOB])
        for now in (1, 61, 121):
            defer(history, "a", now)
        assert history.try_claim("a", *key(), now=130, manual_link=True) is None
        token = history.try_claim("explicit", *key(), now=130, manual_link=True)
        assert token
        assert history.mark_claim_saved("explicit", *key(), "video", tmp_path / "media", token=token, now=130)
        assert not history.stopped_media_downloads()
        assert not history.server_deferral_stops([key()])




def native_request():
    return GetFileRequest(InputDocumentFileLocation(1, 1, b"ref", ""), 0, 4096)


@pytest.mark.parametrize("account_id", ["default", "secondary"])
def test_both_monitor_workers_stop_on_third_actual_wait(tmp_path, monkeypatch, account_id):
    _, _, db, _, launch, stop, _ = setup_workers(account_id, tmp_path, monkeypatch)
    clock = SimpleNamespace(now=1000.)
    monkeypatch.setattr(ledger_module, "time", SimpleNamespace(time=lambda: clock.now))
    entered = 0

    async def wait_on_media(_client, message, _folder, _base, *, stats, history, peer_id,
                            claim_token, **_):
        nonlocal entered
        assert history.begin_media_transfer(account_id, peer_id, message.id, token=claim_token)
        entered += 1
        stop()
        cls = FloodPremiumWaitError if entered % 2 else FloodWaitError
        raise cls(request=native_request(), capture=60)

    monkeypatch.setattr(downloader, "_download_one", wait_on_media)
    with closing(DownloadHistory(db)) as history:
        history.enqueue_media([ORDINARY_JOB])

        async def run():
            for n in range(3):
                await asyncio.wait_for(launch(), 5)
                assert not history.active_claims()
                expected = [] if n < 2 else [ORDINARY_JOB]
                assert history.stopped_media_downloads() == expected
                assert not history.pending_for_peer(ORDINARY_JOB.peer_id, account_id=account_id)
                clock.now += 60

        asyncio.run(run())
        assert entered == 3 and history.server_deferral_stops([key()]) == {key()}
        assert not history._connection.execute("SELECT 1 FROM media_timeout_retry").fetchone()


def test_comment_file_reference_refresh_wait_is_not_a_media_deferral(tmp_path, monkeypatch):
    async def expired(*args, **kwargs):
        raise FileReferenceExpiredError(request=None)

    async def refresh():
        raise FloodWaitError(request=None, capture=60)

    monkeypatch.setattr(downloader, "_download_one", expired)
    stats = downloader.DownloadStats()
    with pytest.raises(FloodWaitError):
        asyncio.run(downloader._download_with_retry(
            None, None, tmp_path, "test", stats, skip_existing=False, retries=0, refresh_message=refresh,
        ))
    assert not stats.media_server_wait and stats.attempt_bytes == 0


@pytest.mark.parametrize("request_maker,file_wait", [
    (native_request, True), (lambda: GetMessagesRequest([1]), False), (lambda: None, False),
], ids=["media", "telethon-internal-refresh", "unknown-origin"])
def test_native_media_wait_only_observes_written_bytes(tmp_path, request_maker, file_wait):
    from tests.test_download_integrity import BASE, Client, message
    from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter

    class Partial(Client):
        async def download_media(self, target, *, file, progress_callback):
            Path(file).write_bytes(b"abc")
            await progress_callback(3, 100)
            raise FloodPremiumWaitError(request=request_maker(), capture=60)

    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        history.enqueue_media([ORDINARY_JOB])
        token = history.try_claim("a", *key())
        stats = downloader.DownloadStats()
        msg = message(size=100)
        msg.id = key()[1]
        with pytest.raises(FloodPremiumWaitError):
            asyncio.run(downloader._download_with_retry(
                Partial(), msg, tmp_path / "file", BASE, stats, skip_existing=False, retries=0,
                history=history, peer_id=key()[0], account_id="a", claim_token=token,
                monitor_flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
            ))
        assert stats.media_server_wait is file_wait
        assert stats.attempt_bytes == 3
        assert stats.media_variant_key is not None


@pytest.mark.parametrize("batched", [False, True])
@pytest.mark.parametrize("file_wait", [False, True], ids=["metadata-recheck", "media"])
def test_tdln_deferral_uses_bitmap_not_file_length(tmp_path, monkeypatch, batched, file_wait):
    from tgdl import tdln_backend
    from tests.test_tdln_backend import DATA, MID, PEER, USER, Client, fixture
    from tests.test_tdln_batch import batch_paths, task_row

    settings, flow, msg, selected = fixture(tmp_path)
    class MetadataFlood(Client):
        async def get_messages(self, peer, *, ids):
            raise FloodWaitError(request=GetMessagesRequest([MID]), capture=60)

    async def fake_run(exe, args, env, **kwargs):
        if "account" in args:
            return True, [{"namespace": "default", "user_id": USER}]
        state = Path(env["TDLN_DATA_DIR"])
        if batched:
            _, files = batch_paths(args)
            payload = files[MID]
        else:
            payload = selected.payload
        if not file_wait:
            payload.write_bytes(DATA)
            task_row(state, payload, peer=PEER, mid=MID, identity=41, size=len(DATA))
            return True, {"completed": [{"destination": str(payload), "total_bytes": len(DATA), "resumed_bytes": 0}]}
        payload.with_name(payload.name + ".part").write_bytes(b"\x00" * len(DATA))
        task_row(state, payload, peer=PEER, mid=MID, identity=41, size=len(DATA),
                 state="waiting_rate_limit", deadline=time.time_ns() // 1_000_000 + 60_000)
        with closing(sqlite3.connect(state / "tdln.sqlite")) as db, db:
            db.execute("CREATE TABLE chunk_bitmaps(task_id TEXT, total_size INTEGER, completed_bytes INTEGER)")
            db.execute("INSERT INTO chunk_bitmaps VALUES(?,?,?)", (str(payload), len(DATA), 8))
        raise tdln_backend.TdlnCommandError("offline transfer returned a typed wait")

    monkeypatch.setattr(tdln_backend, "_run", fake_run)
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        history.enqueue_media([PendingMedia(PEER, MID, "source", "source", "video", "test")])
        token = history.try_claim("default", PEER, MID)
        stats = downloader.DownloadStats()

        async def run():
            await downloader._download_with_retry(
                Client() if file_wait else MetadataFlood(), msg, selected.dest, "test", stats,
                skip_existing=False, retries=0, history=history, peer_id=PEER, account_id="default",
                claim_token=token, monitor_flow=flow, scheduled_tdln_settings=settings,
                tdln_batches=TdlnBatches(window=0) if batched else None,
            )

        with pytest.raises(FloodWaitError):
            asyncio.run(run())
        assert stats.media_server_wait is file_wait
        assert stats.attempt_bytes == (8 if file_wait else 0)


def test_tdln_old_deadline_keeps_cooldown_but_is_not_new_deferral(tmp_path):
    from tests.test_tdln_backend import DATA, MID, PEER, fixture
    from tests.test_tdln_batch import task_row

    _, _, _, media = fixture(tmp_path)
    task_row(media.state, media.payload, peer=PEER, mid=MID, identity=41,
             size=len(DATA), state="waiting_rate_limit", deadline=time.time_ns() // 1_000_000 + 80_000)
    started = time.time_ns() // 1_000_000 + 1
    with pytest.raises(FloodWaitError) as caught:
        media.confirmed_failure(None, started, known_wait=80)
    assert caught.value.seconds == 80
    assert not downloader._is_media_server_wait(caught.value)


@pytest.mark.parametrize("batched", [False, True])
def test_later_tdln_identity_wait_is_metadata_even_with_started_lease(tmp_path, monkeypatch, batched):
    from tgdl import tdln_backend
    from tests.test_tdln_backend import MID, PEER, USER, Client, fixture

    settings, flow, msg, selected = fixture(tmp_path)
    identity_reads, media_runs = [], []

    class WaitOnSecondIdentity(Client):
        async def get_me(self):
            identity_reads.append(True)
            if len(identity_reads) == 2:
                raise FloodWaitError(request=GetUsersRequest([]), capture=75)
            return SimpleNamespace(id=USER)

    async def child(exe, args, env, **kwargs):
        if "account" in args:
            return True, [{"namespace": "default", "user_id": USER}]
        media_runs.append(True)
        raise OSError("transient I/O after starting first media attempt")

    monkeypatch.setattr(tdln_backend, "_run", child)

    async def run():
        with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
            history.enqueue_media([PendingMedia(PEER, MID, "@source", "Source", "video", "file")])
            token = history.try_claim("default", PEER, MID)
            stats = downloader.DownloadStats()
            with pytest.raises(FloodWaitError):
                await downloader._download_with_retry(
                    WaitOnSecondIdentity(), msg, selected.dest, "file", stats, skip_existing=False,
                    retries=1, history=history, peer_id=PEER, account_id="default", claim_token=token,
                    monitor_flow=flow, scheduled_tdln_settings=settings,
                    tdln_batches=TdlnBatches(window=0) if batched else None,
                )
            assert len(identity_reads) == 2 and len(media_runs) == 1
            assert not stats.media_server_wait

    asyncio.run(run())

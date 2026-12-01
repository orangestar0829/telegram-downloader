"""A lease resolving metadata must not spend the one readable backup attempt."""
import asyncio
import sqlite3
import time
from contextlib import closing
from types import SimpleNamespace

import pytest

from tgdl import history as history_module
from tgdl.history import DownloadHistory, PendingMedia


PEER, MID = 200, 10
JOB = PendingMedia(PEER, MID, "@group", "group", "photo", "10")


@pytest.fixture
def ledgers(tmp_path, monkeypatch):
    # Push accounting and regular account workers use separate connections.
    now = [1000.0]
    monkeypatch.setattr(history_module.time, "time", lambda: now[0])
    path = tmp_path / "history.db"
    with closing(DownloadHistory(path)) as push, closing(DownloadHistory(path)) as worker:
        push.start_realtime("a", PEER, "epoch", MID - 1)
        push.commit_realtime("a", PEER, "epoch", MID, [JOB])
        yield now, push, worker


def push_timeout(push):
    return push.record_realtime_failure("a", PEER, MID, epoch="epoch", started=1000.0)


@pytest.mark.parametrize("unreadable", [True, False])
def test_b_only_resolving_metadata_leaves_c_a_backup(ledgers, unreadable):
    now, push, worker = ledgers
    token = worker.try_claim("b", PEER, MID)
    assert token
    now[0] += 1
    assert push_timeout(push).alternate_window

    # B returns MessageEmpty, or rejects the media type before a transfer.
    if unreadable:
        assert worker.finish_unreadable_claim("b", PEER, MID, token=token)
    else:
        assert worker.release_claim("b", PEER, MID, token=token, cooldown=60)
    assert worker.try_claim("a", PEER, MID) is None
    backup = worker.try_claim("c", PEER, MID)
    assert backup and worker.begin_media_transfer("c", PEER, MID, token=backup)
    assert worker.release_claim("c", PEER, MID, token=backup)
    assert worker.try_claim("d", PEER, MID) is None


@pytest.mark.parametrize("push_first", [True, False])
@pytest.mark.parametrize("outcome", ["timeout", "ordinary_error", "saved"])
def test_b_enters_transfer_before_or_after_push_timeout(ledgers, push_first, outcome, tmp_path):
    now, push, worker = ledgers
    token = worker.try_claim("b", PEER, MID)
    if push_first:
        assert push_timeout(push).alternate_window
    now[0] += 1
    assert worker.begin_media_transfer("b", PEER, MID, token=token)
    if not push_first:
        assert not push_timeout(push).alternate_window
    # Retrying the transport under the same lease is not another alternate.
    assert worker.begin_media_transfer("b", PEER, MID, token=token)
    if outcome == "timeout":
        r = worker.finish_media_timeout("b", PEER, MID, token=token)
        assert (r.rounds, r.delay_seconds, r.alternate_window) == (1, 3600, False)
    elif outcome == "saved":
        assert worker.mark_claim_saved("b", PEER, MID, "photos", tmp_path / "saved.jpg", token=token)
        assert worker.contains(PEER, MID)
    else:
        assert worker.release_claim("b", PEER, MID, token=token)
    assert worker.try_claim("c", PEER, MID) is None
    now[0] += 3601
    assert bool(worker.try_claim("c", PEER, MID)) == (outcome != "saved")


def test_expired_claim_reacquisition_is_metadata_only(ledgers):
    now, push, worker = ledgers
    stale = worker.try_claim("old-worker", PEER, MID, ttl=5)
    assert worker.begin_media_transfer("old-worker", PEER, MID, token=stale)
    now[0] += 6
    token = worker.try_claim("b", PEER, MID)
    assert token and not worker.begin_media_transfer("old-worker", PEER, MID, token=stale)
    assert push_timeout(push).alternate_window
    assert worker.finish_unreadable_claim("b", PEER, MID, token=token)
    assert worker.try_claim("c", PEER, MID)


def test_worker_in_metadata_cannot_start_after_backup_window(ledgers):
    now, push, worker = ledgers
    token = worker.try_claim("b", PEER, MID)
    assert push_timeout(push).alternate_window
    now[0] += 100
    assert not worker.begin_media_transfer("b", PEER, MID, token=token)
    assert worker.release_claim("b", PEER, MID, token=token)
    assert worker.try_claim("c", PEER, MID) is None


def test_upgrade_keeps_old_lease_reserved_without_assuming_transfer(tmp_path):
    path = tmp_path / "history.db"
    now = time.time()
    with closing(sqlite3.connect(path)) as old, old:
        old.execute("""CREATE TABLE download_claims (
            peer_id INTEGER NOT NULL, message_id INTEGER NOT NULL, account_id TEXT NOT NULL,
            expires_at REAL NOT NULL, claim_token TEXT, PRIMARY KEY(peer_id,message_id))""")
        old.execute("INSERT INTO download_claims VALUES (?,?,?,?,?)", (PEER, MID, "b", now + 600, "old"))
    with closing(DownloadHistory(path)) as h:
        h.start_realtime("a", PEER, "epoch", MID - 1)
        h.commit_realtime("a", PEER, "epoch", MID, [JOB])
        assert h.try_claim("c", PEER, MID) is None
        assert h.record_realtime_failure("a", PEER, MID, epoch="epoch", started=now).alternate_window
        assert h.finish_unreadable_claim("b", PEER, MID, token="old")
        token = h.try_claim("c", PEER, MID)
        assert token and h.begin_media_transfer("c", PEER, MID, token=token)


@pytest.mark.parametrize("where", ["old_file_probe", "network"])
def test_transfer_gate_is_at_network_handoff(ledgers, tmp_path, monkeypatch, where):
    from tgdl import downloader
    now, push, worker = ledgers
    attempts = []

    def unexpected_disk_error(*_):
        attempts.append(("old_file_probe", push_timeout(push).alternate_window))
        raise OSError("disk offline")

    class Client:
        async def download_media(self, target, **kwargs):
            attempts.append(("network", push_timeout(push).alternate_window))
            raise OSError("offline transfer failure")

    folder = tmp_path / "media"
    folder.mkdir()
    if where == "old_file_probe":
        monkeypatch.setattr(downloader, "_existing_media", unexpected_disk_error)
    token = worker.try_claim("b", PEER, MID)
    message = SimpleNamespace(id=MID, media=SimpleNamespace(
        document=SimpleNamespace(size=5, mime_type="video/mp4"),
    ))
    stats = downloader.DownloadStats()
    asyncio.run(downloader._download_with_retry(
        Client(), message, folder, "file", stats, skip_existing=True, retries=0,
        history=worker, peer_id=PEER, account_id="b", claim_token=token,
    ))
    assert stats.failed == 1
    still_available = where == "old_file_probe"
    assert attempts == [(where, still_available)]
    assert worker.release_claim("b", PEER, MID, token=token)
    assert bool(worker.try_claim("c", PEER, MID)) == still_available

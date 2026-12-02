"""Regression coverage for non-blocking recovery of already-published media."""
import asyncio
import sqlite3
import threading
from contextlib import closing
from pathlib import Path

import pytest

from tgdl import disk_probe, realtime_runtime
from tgdl.history import DownloadHistory
from tgdl.realtime_runtime import LocalPublicationRecovery, recover_claimed


async def wait_until(predicate):
    while not predicate():
        await asyncio.sleep(0.005)


def pending(history, peer, path, token=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"complete expected media")
    token = token or f"{peer:032x}"
    identity = DownloadHistory._file_identity(path)
    with history._connection:
        history._connection.execute(
            "INSERT OR REPLACE INTO realtime_publication VALUES (?, ?, ?, ?, ?, ?, ?)",
            (peer, 1, token, "test", "videos", str(path), identity),
        )
    return history.publication_intent(peer, 1)


@pytest.mark.parametrize("blocked", ["volume", "owner-marker"])
def test_stalled_recovery_cannot_block_other_or_new_items(tmp_path, monkeypatch, blocked):
    path = tmp_path / "history.sqlite"
    outside = tmp_path / "slow" / "stalled.mp4"
    release, entered, returned = threading.Event(), threading.Event(), threading.Event()

    async def run():
        with closing(DownloadHistory(path)) as history:
            pending(history, 1, outside)
            # An unrelated item on the same lexical volume can use the other lane.
            pending(history, 2, outside.with_name("healthy.mp4"))
            pending(history, 3, tmp_path / "other" / "first.mp4")
            original_verify = history._verify_local_intent
            original_active = history.publication_active
            blocked_checks = 0

            def block():
                nonlocal blocked_checks
                blocked_checks += 1
                entered.set()
                try:
                    assert release.wait(5)
                finally:
                    returned.set()

            def verify(intent):
                if blocked == "volume" and Path(intent[1]) == outside:
                    block()
                return original_verify(intent)

            def active(intent, *args, **kwargs):
                if blocked == "owner-marker" and Path(intent[1]) == outside:
                    block()
                return original_active(intent, *args, **kwargs)

            monkeypatch.setattr(history, "_verify_local_intent", verify)
            monkeypatch.setattr(history, "publication_active", active)
            recovery = LocalPublicationRecovery()
            try:
                recovery.kick(history, lambda line: None)
                await asyncio.wait_for(wait_until(entered.is_set), 2)
                await asyncio.wait_for(wait_until(lambda: history.contains(2, 1)
                                                  and history.contains(3, 1)), 2)
                assert not returned.is_set() and not history.contains(1, 1)

                pending(history, 4, tmp_path / "other" / "new.mp4")
                recovery._next_check = 0  # Next normal sweep.
                recovery.kick(history, lambda line: None)
                await asyncio.wait_for(wait_until(lambda: history.contains(4, 1)), 2)
                assert not returned.is_set() and blocked_checks == 1
            finally:
                recovery.stop()
        # Production closes the ledger immediately after stop(). An old
        # filesystem result must never touch that connection or mark success.
        release.set()
        await asyncio.wait_for(wait_until(returned.is_set), 2)
        await asyncio.sleep(0.02)

    try:
        asyncio.run(run())
    finally:
        release.set()
    with closing(DownloadHistory(path)) as history:
        assert history.publication_intent(1, 1) is not None
        assert not history.contains(1, 1)


def test_saturated_volume_does_not_queue_healthy_volume_behind_it(tmp_path, monkeypatch):
    slow = tmp_path / "slow"
    entered, release = threading.Event(), threading.Event()
    mutex = threading.Lock()
    starts = 0

    # Model separate volumes while keeping the test portable, including in
    # Windows CI. Both the dispatcher and real read_disk admission see them.
    volume = lambda path: Path(path).parent
    monkeypatch.setattr(realtime_runtime, "disk_volume_key", volume)
    monkeypatch.setattr(disk_probe, "_volume", volume)

    with closing(DownloadHistory(tmp_path / "history.sqlite")) as history:
        for peer in range(1, 9):
            pending(history, peer, slow / f"stalled-{peer}.mp4")
        pending(history, 9, tmp_path / "healthy" / "file.mp4")
        original = history._verify_local_intent

        def verify(intent):
            nonlocal starts
            if Path(intent[1]).parent == slow:
                with mutex:
                    starts += 1
                    if starts == 2:
                        entered.set()
                assert release.wait(5)
            return original(intent)

        monkeypatch.setattr(history, "_verify_local_intent", verify)

        async def run():
            recovery = LocalPublicationRecovery()
            try:
                recovery.kick(history, lambda line: None)
                await asyncio.wait_for(wait_until(entered.is_set), 2)
                await asyncio.wait_for(wait_until(lambda: history.contains(9, 1)), 2)
                assert starts == 2 and not release.is_set()
            finally:
                recovery.stop()
                release.set()

        asyncio.run(run())
        assert len(history.publication_intents()) == 8


@pytest.mark.parametrize("failure", [OSError, sqlite3.OperationalError])
def test_single_failed_recovery_preserves_intent_and_continues(tmp_path, monkeypatch, failure):
    with closing(DownloadHistory(tmp_path / "history.sqlite")) as history:
        bad = pending(history, 1, tmp_path / "bad.mp4")
        pending(history, 2, tmp_path / "good.mp4")
        recovery = LocalPublicationRecovery()
        logs = []
        original = history._commit_inactive_verified_intent

        def commit(peer, *args, **kwargs):
            if peer == 1:
                raise failure("injected single-intent failure")
            return original(peer, *args, **kwargs)

        monkeypatch.setattr(history, "_commit_inactive_verified_intent", commit)

        async def run():
            try:
                recovery.kick(history, logs.append)
                await asyncio.wait_for(wait_until(lambda: history.contains(2, 1) and any(
                    "injected single-intent failure" in line for line in logs
                )), 2)
            finally:
                recovery.stop()

        asyncio.run(run())
        assert history.publication_intent(1, 1) == bad
        assert not history.contains(1, 1)


def test_replaced_intent_is_fenced_after_worker_verification(tmp_path, monkeypatch):
    with closing(DownloadHistory(tmp_path / "history.sqlite")) as history:
        original_entry = pending(history, 1, tmp_path / "old.mp4")
        release, entered = threading.Event(), threading.Event()
        verified = history._probe_inactive_publication
        attempted = asyncio.Event()
        commit = history._commit_inactive_verified_intent

        def before_result(intent):
            result = verified(intent)
            if intent == original_entry:
                entered.set()
                assert release.wait(5)
            return result

        def record_attempt(*args, **kwargs):
            result = commit(*args, **kwargs)
            attempted.set()
            return result

        monkeypatch.setattr(history, "_probe_inactive_publication", before_result)
        monkeypatch.setattr(history, "_commit_inactive_verified_intent", record_attempt)

        async def run():
            recovery = LocalPublicationRecovery()
            try:
                recovery.kick(history, lambda line: None)
                await asyncio.wait_for(wait_until(entered.is_set), 2)
                latest = pending(history, 1, tmp_path / "new.mp4", token="f" * 32)
                release.set()
                await asyncio.wait_for(attempted.wait(), 2)
                assert not history.contains(1, 1)
                assert history.publication_intent(1, 1) == latest
            finally:
                release.set()
                recovery.stop()

        asyncio.run(run())


def test_live_publisher_marker_cannot_be_adopted(tmp_path):
    with closing(DownloadHistory(tmp_path / "history.sqlite")) as history:
        token = "f" * 32

        async def run():
            recovery = LocalPublicationRecovery()
            try:
                with history.publication_owner(token):
                    entry = pending(history, 1, tmp_path / "file.mp4", token=token)
                    recovery.kick(history, lambda line: None)
                    await recovery._task
                    tasks = [task for state in recovery._volumes.values() for task in state.workers]
                    await asyncio.wait_for(asyncio.gather(*tasks), 2)
                    assert not history.contains(1, 1)
                    assert history.publication_intent(1, 1) == entry
                recovery._next_check = 0
                recovery.kick(history, lambda line: None)
                await asyncio.wait_for(wait_until(lambda: history.contains(1, 1)), 2)
                assert history.publication_intent(1, 1) is None
            finally:
                recovery.stop()

        asyncio.run(run())


def test_claimed_recovery_marker_error_preserves_intent_and_claim(tmp_path, monkeypatch):
    from tgdl.history import PendingMedia

    with closing(DownloadHistory(tmp_path / "history.sqlite")) as history:
        history.enqueue_media([PendingMedia(1, 1, "@test", "test", "videos", "file")])
        claim = history.try_claim("owner", 1, 1)
        assert claim
        entry = pending(history, 1, tmp_path / "file.mp4")
        marker = history._publisher_marker(entry[0])
        original_open = Path.open

        def open_denied(path, *args, **kwargs):
            if path == marker:
                raise OSError("injected locked directory")
            return original_open(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", open_denied)
        with pytest.raises(OSError, match="injected locked directory"):
            asyncio.run(recover_claimed(history, "owner", 1, 1, token=claim))
        assert history.publication_intent(1, 1) == entry
        assert history.owns_claim("owner", 1, 1, token=claim)
        assert not history.contains(1, 1)


@pytest.mark.parametrize("unlink_fails", [False, True])
def test_recovery_reaps_inactive_marker_without_requiring_unlink(tmp_path, monkeypatch, unlink_fails):
    with closing(DownloadHistory(tmp_path / "history.sqlite")) as history:
        entry = pending(history, 1, tmp_path / "file.mp4")
        marker = history._publisher_marker(entry[0])
        marker.parent.mkdir()
        marker.write_bytes(b"0")  # A crashed publisher no longer holds its lock.
        attempts = []
        attempted = threading.Event()
        original = Path.unlink

        def unlink(path, *args, **kwargs):
            if path == marker:
                attempts.append(threading.get_ident())
                try:
                    if unlink_fails:
                        raise OSError("injected cleanup failure")
                    return original(path, *args, **kwargs)
                finally:
                    attempted.set()
            return original(path, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", unlink)

        async def run():
            recovery = LocalPublicationRecovery()
            try:
                recovery.kick(history, lambda line: None)
                await asyncio.wait_for(wait_until(lambda: history.contains(1, 1)), 2)
                await asyncio.wait_for(wait_until(attempted.is_set), 2)
            finally:
                recovery.stop()

        asyncio.run(run())
        assert len(attempts) == 1 and attempts[0] != threading.get_ident()
        assert marker.exists() == unlink_fails
        assert history.publication_intent(1, 1) is None


def test_claimed_adoption_rejects_owner_proof_for_replaced_intent(tmp_path):
    from tgdl.history import PendingMedia

    with closing(DownloadHistory(tmp_path / "history.sqlite")) as history:
        history.enqueue_media([PendingMedia(1, 1, "@test", "test", "videos", "file")])
        claim = history.try_claim("owner", 1, 1)
        old = pending(history, 1, tmp_path / "old.mp4")

        def publish():
            pytest.fail("stale owner proof cannot allow publication")

        token = "f" * 32
        with history.publication_owner(token):
            latest = pending(history, 1, tmp_path / "new.mp4", token)
            assert history.finish_claimed_publication(
                1, 1, "owner", claim, "videos", publish,
                intent=latest, recovered=Path(latest[1]), inactive_intent=old,
            ) == (True, None)
            assert history.finish_claimed_publication(
                1, 1, "owner", claim, "videos", publish,
                intent=old, recovered=Path(old[1]), inactive_intent=old,
            ) == (False, None)
            assert history.publication_intent(1, 1) == latest
            assert not history.contains(1, 1)

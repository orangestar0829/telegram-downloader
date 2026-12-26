"""Bound the optional second-channel scan, not a real claim or its cleanup."""
import threading
from contextlib import closing

from tests.test_realtime_lifecycle import ACCOUNT, PEER
from tests.test_realtime_push_dispatch import LIVE, job
from tgdl.history import DownloadHistory
from tgdl.realtime_burst import realtime_candidates
from tgdl.slots import SlotCoordinator, make_plan


def test_second_channel_probe_must_not_wait_on_a_busy_history_lock(monkeypatch):
    other = dict(LIVE, peer_id=PEER + 1, target="@another_joined_group")
    channels = [LIVE, other]
    slots = SlotCoordinator()
    slots.configure(make_plan([("leader", 1, [LIVE]), (ACCOUNT, 2, channels)]))
    # A fresh transfer on the other account occupies 1 but does not hold its lease.
    permit = slots.acquire("leader", 1, PEER, file_key=(PEER, 1), realtime_item=LIVE)
    assert permit is not None
    held, release, stalled = threading.Event(), threading.Event(), threading.Event()

    with closing(DownloadHistory(":memory:")) as history:
        history.start_realtime(ACCOUNT, PEER, "live", 0)
        history.commit_realtime(ACCOUNT, PEER, "live", 1, [job(1)])
        history.start_realtime(ACCOUNT, other["peer_id"], "live", 0)
        pending = history.pending_for_peer

        def unrelated_writer():
            with history._lock:
                held.set()
                # A watchdog prevents a broken candidate from hanging the test.
                if not release.wait(3):
                    stalled.set()

        writer = threading.Thread(target=unrelated_writer, daemon=True)

        def race_after_first_read(peer, **kwargs):
            result = pending(peer, **kwargs)
            if peer == PEER and not held.is_set():
                assert result == [job(1)]
                writer.start()
                assert held.wait(3)
            return result

        monkeypatch.setattr(history, "pending_for_peer", race_after_first_read)
        try:
            # Throttled to one worker. Once channel one supplies a legal fallback,
            # the optional search on channel two must not park the account loop.
            waiting = realtime_candidates(channels, {PEER, PEER + 1}, slots, history, ACCOUNT, 1, {})
            candidate = next(waiting)
            assert held.is_set() and not stalled.is_set(), "the optional scan blocked on history._lock"
            assert job(1) in candidate
        finally:
            release.set()
            if writer.ident is not None:
                writer.join(3)
            slots.release(permit)
        assert not writer.is_alive()
        assert history.pending_count() == 1 and not history.active_claims()
        assert history._connection.execute("PRAGMA busy_timeout").fetchone()[0] == history._busy_timeout_ms


def test_covered_first_page_keeps_the_extra_claim_opportunistic():
    from tgdl.realtime_burst import RealtimeBurst, RealtimeTurn, launch_realtime

    slots = SlotCoordinator()
    slots.configure(make_plan([("leader", 8, [LIVE]), (ACCOUNT, 1, [LIVE])],
                              extras={"leader": 8, ACCOUNT: 0}))
    # 1 dedicated + 7 borrowed + 8 extra. None of these push permits is a claim.
    permits = []
    try:
        for mid in range(1, 17):
            permit = slots.acquire("leader", 8, PEER, file_key=(PEER, mid), realtime_item=LIVE,
                                   borrow=1 < mid <= 8, extra=mid > 8)
            assert permit is not None
            permits.append(permit)
        with closing(DownloadHistory(":memory:")) as history:
            history.start_realtime(ACCOUNT, PEER, "live", 0)
            history.commit_realtime(ACCOUNT, PEER, "live", 17, [job(i) for i in range(1, 18)])
            seen = []

            def launch(item, media, borrow, turn):
                seen.append((media, borrow, turn))
                return True

            assert launch_realtime([LIVE], {PEER}, slots, history, ACCOUNT, 1, {},
                                   RealtimeBurst(), launch)
            assert seen == [(job(17), False, RealtimeTurn.PROBE)]
            assert not history.active_claims()
    finally:
        for permit in permits:
            slots.release(permit)


def test_nonbusy_interrupted_query_is_not_silently_treated_as_contention():
    import sqlite3

    import pytest

    with closing(DownloadHistory(":memory:")) as history:
        connection = history._connection
        interrupted = False
        reading = False

        def trace(sql):
            nonlocal reading
            reading = sql.lstrip().upper().startswith("SELECT")

        def progress():
            nonlocal interrupted
            if reading and not interrupted:
                interrupted = True
                return 1
            return 0

        connection.set_trace_callback(trace)
        connection.set_progress_handler(progress, 1)
        try:
            with pytest.raises(sqlite3.OperationalError) as raised:
                history.pending_for_peer(PEER, account_id=ACCOUNT, realtime=True, before_race=True)
            assert interrupted and "interrupted" in str(raised.value).lower()
            if hasattr(raised.value, "sqlite_errorcode"):  # Python 3.11+
                assert raised.value.sqlite_errorcode == sqlite3.SQLITE_INTERRUPT
        finally:
            connection.set_progress_handler(None, 0)
            connection.set_trace_callback(None)
        assert connection.execute("PRAGMA busy_timeout").fetchone()[0] == history._busy_timeout_ms

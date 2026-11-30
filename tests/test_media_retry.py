import time
from contextlib import closing
from pathlib import Path

from tgdl.history import DownloadHistory, PendingMedia

PEER, MID = 123, 500414
ITEM = PendingMedia(PEER, MID, "group", "Group", "video", "file")


def test_single_account_stops_after_four_rounds_persistently(tmp_path, monkeypatch):
    database = tmp_path / "history.sqlite3"
    now = 100000.0
    monkeypatch.setattr(time, "time", lambda: now)
    history = DownloadHistory(database)
    history.enqueue_media([ITEM])
    try:
        for count, delay in enumerate((3600, 21600, 86400, None), 1):
            assert history.pending_for_target("group", account_id="A") == [ITEM]
            assert history.pending_for_peer(PEER, account_id="A") == [ITEM]
            token = history.try_claim("A", PEER, MID)
            assert token
            history.record_readable_message("A", PEER, MID, token=token)
            result = history.finish_media_timeout("A", PEER, MID, token=token)
            assert (result.rounds, result.delay_seconds) == (count, delay)
            assert not history.has_live_claim(PEER, MID)
            assert history.pending_for_target("group", account_id="A") == []
            assert history.pending_for_peer(PEER, account_id="A") == []
            assert history.try_claim("A", PEER, MID) is None
            if delay is not None:
                now += delay
        history.close()
        history = DownloadHistory(database)
        now += 10 * 86400
        history.enqueue_media([ITEM])
        assert history.stopped_media_downloads() == [ITEM]
        assert history.try_claim("B", PEER, MID) is None
        assert history.retry_stopped_media(PEER, MID)
        token = history.try_claim("A", PEER, MID)
        assert history.finish_media_timeout("A", PEER, MID, token=token).rounds == 1
    finally:
        history.close()


def test_first_round_allows_one_readable_alternate_and_stale_claim_cannot_count(tmp_path):
    history = DownloadHistory(tmp_path / "h.db")
    try:
        history.enqueue_media([ITEM])
        token = history.try_claim("A", PEER, MID, now=100, ttl=10)
        assert history.finish_media_timeout("A", PEER, MID, token=token, now=101).alternate_window

        unreadable = history.try_claim("B", PEER, MID, now=102)
        assert unreadable
        assert history.finish_unreadable_claim("B", PEER, MID, token=unreadable, now=104)
        assert history.try_claim("A", PEER, MID, now=105) is None

        eligible = history.try_claim("C", PEER, MID, now=105)
        assert eligible and history.is_media_alternate(PEER, MID, now=106)
        assert history.begin_media_alternate("C", PEER, MID, token=eligible, now=106)
        assert history.finish_media_timeout("A", PEER, MID, token=token, now=108) is None
        result = history.finish_media_timeout("C", PEER, MID, token=eligible, now=109)
        assert (result.rounds, result.delay_seconds, result.alternate_window) == (1, 3600, False)
        assert history.try_claim("D", PEER, MID, now=110) is None
        next_round = history.try_claim("A", PEER, MID, now=3710)
        assert next_round
        assert history.mark_claim_saved("A", PEER, MID, "video", Path("saved.mp4"),
                                        token=next_round, now=3711)
        assert history.pending_count() == 0
        assert not history.stopped_media_downloads()
    finally:
        history.close()


def test_alternate_window_ends_when_no_monitor_can_claim(tmp_path):
    history = DownloadHistory(tmp_path / "h.db")
    try:
        history.enqueue_media([ITEM])
        token = history.try_claim("A", PEER, MID, now=100)
        history.finish_media_timeout("A", PEER, MID, token=token, now=101)
        assert history.try_claim("B", PEER, MID, now=192) is None
        assert history.try_claim("A", PEER, MID, now=3701)
    finally:
        history.close()


def test_timeout_server_wait_is_account_private_and_survives_alternate_and_restart(tmp_path):
    database = tmp_path / "history.sqlite3"
    with closing(DownloadHistory(database)) as history:
        history.enqueue_media([ITEM])
        token = history.try_claim("A", PEER, MID, now=100)
        result = history.finish_media_timeout(
            "A", PEER, MID, token=token, cooldown=100000, now=101,
        )
        assert (result.rounds, result.delay_seconds, result.alternate_window) == (1, 3600, True)
        other = history.try_claim("B", PEER, MID, now=102)
        assert other  # A's server wait must not block B's existing alternate window.
        assert history.begin_media_alternate("B", PEER, MID, token=other, now=102)
        assert history.finish_media_timeout(
            "B", PEER, MID, token=other, now=103,
        ).rounds == 1
        assert history.finish_media_timeout(
            "A", PEER, MID, token=token, cooldown=200000, now=104,
        ) is None  # A stale owner must not extend the wait or count another round.

    with closing(DownloadHistory(database)) as history:
        assert history.pending_for_peer(PEER, account_id="B", now=3704) == [ITEM]
        assert history.pending_for_peer(PEER, account_id="A", now=100100) == []
        assert history.try_claim("A", PEER, MID, now=100100) is None
        assert history.pending_for_peer(PEER, account_id="A", now=100101) == [ITEM]
        assert history.try_claim("A", PEER, MID, now=100101)

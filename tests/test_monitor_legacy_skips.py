"""PR #7 manually skipped files must not restart in the tdln preview."""
from contextlib import closing
import sqlite3

from tgdl.history import DownloadHistory, PendingMedia


def legacy_skips(path, pairs):
    # The deployed PR #7 ledger schema uses this exact two-column key.
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS monitor_skipped_media (
            peer_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
            PRIMARY KEY(peer_id,message_id))""")
        db.executemany("INSERT INTO monitor_skipped_media VALUES (?,?)", pairs)


def job(peer, mid, target="@sample"):
    return PendingMedia(peer, mid, target, "sample", "video", str(mid))


def test_legacy_skip_blocks_both_accounts_and_continue_survives_reopen(tmp_path):
    path = tmp_path / "history.sqlite3"
    peer, skipped, other = 123456, 469214, 469215
    with closing(DownloadHistory(path)) as db:
        db.enqueue_media([job(peer, skipped), job(peer, other)])
        prior_claim = db.try_claim("default", peer, skipped)
        assert prior_claim
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("INSERT INTO realtime_publication VALUES (?,?,?,?,?,?,?)",
                   (peer, skipped, "intent", "default", "video", "candidate.mp4", "proof"))
        db.execute("""CREATE TABLE account_media_exhaustion (
            account_id TEXT, peer_id INTEGER, message_id INTEGER, rounds INTEGER, retry_after REAL)""")
        db.execute("INSERT INTO account_media_exhaustion VALUES ('default',?,?,3,NULL)", (peer, other))
    legacy_skips(path, [(peer, skipped)])

    with closing(DownloadHistory(path)) as db:
        assert db.monitor_file_holds() == {(peer, skipped): "cancelled"}
        assert [row.message_id for row in db.stopped_media_downloads()] == [skipped]
        assert not db.owns_claim("default", peer, skipped, token=prior_claim)
        assert db.publication_intent(peer, skipped) == ("intent", "candidate.mp4", "proof", "video", "default")
        for account in ("default", "secondary"):
            assert not db.try_claim(account, peer, skipped)
            assert [row.message_id for row in db.pending_for_peer(peer, account_id=account)] == [other]
            assert not db.realtime_push_admission(path, account, peer, skipped)[0]
        assert db.retry_stopped_media(peer, skipped)

    with closing(DownloadHistory(path)) as db:
        assert not db.stopped_media_downloads()
        assert db.realtime_push_admission(path, "default", peer, skipped) == (True, None, 1)
        assert db.try_claim("secondary", peer, skipped)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT * FROM monitor_skipped_media").fetchall() == [(peer, skipped)]


def test_legacy_import_keeps_explicit_pr5_states_and_ignores_finished_or_ambiguous_rows(tmp_path):
    path = tmp_path / "history.sqlite3"
    peer = 26
    with closing(DownloadHistory(path)) as db:
        db.enqueue_media([job(peer, 1), job(peer, 2), job(peer, 3),
                          job(peer, 4, target=f"-{peer}"), job(-30, 5, target="-30")])
        assert db.hold_monitor_file(peer, 1, "paused") == "paused"
        assert db.hold_monitor_file(peer, 2) == "cancelled"
        assert db.resume_monitor_file(peer, 2)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("INSERT INTO downloaded_media VALUES (?,?,?,?,?,?)",
                   (peer, 3, "video", "saved.mp4", "2026-12-04", "default"))
    legacy_skips(path, [(peer, 1), (peer, 2), (peer, 3), (peer, 4), (-30, 5), (peer, 99)])

    with closing(DownloadHistory(path)) as db:
        assert db.monitor_file_holds() == {(peer, 1): "paused", (-30, 5): "cancelled"}
        assert db.contains(peer, 3)
        assert db.try_claim("default", peer, 2)
        assert db.try_claim("secondary", -30, 5) is None
        assert {(row.peer_id, row.message_id) for row in db.stopped_media_downloads()} == {(peer, 1), (-30, 5)}

import os
import sqlite3
import tempfile
import time
import unittest
import uuid
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from tgdl.download_ledger import DownloadLedger
from tgdl.history import DownloadHistory, PendingMedia


class DownloadLedgerTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.path = self.root / "history.sqlite3"
        self.source = self.root / "staged"
        self.source.write_bytes(b"x" * 117_801)
        self.target = self.root / "landed"
        self.size = self.source.stat().st_size
        self.job = PendingMedia(42, 1, "", "", "media", "landed")
        self.ledger = DownloadLedger(self.path)

    def step(self, history, claim, token, *, link=False, **kwargs):
        return history.finish_realtime_publication_step(
            self.job, "main", None, "media", token, self.source,
            history.publication_source_identity(self.source, self.size),
            history.realtime_publication_state(42, 1),
            pending_path=self.target if link else None,
            candidate=None if link else self.target, recovered=None, existing=None,
            publish=lambda source, target: os.replace(source, target),
            claim_token=claim, verified_size=self.size, **kwargs,
        )

    def rows(self, table="download_completion_events"):
        with closing(sqlite3.connect(self.path)) as conn:
            return conn.execute(f"SELECT * FROM {table}").fetchall()

    def test_success_counts_once_without_restating_file_after_publication(self):
        midnight_ms = 1_798_035_200_000
        with closing(DownloadHistory(self.path)) as history:
            claim = history.try_claim("main", 42, 1, manual_link=True)
            token = uuid.uuid4().hex
            with history.publication_owner(token):
                self.assertEqual(self.step(history, claim, token)[0], "prepared")
                self.assertEqual(self.rows(), [])
                self.assertEqual(self.step(history, claim, token, link=True, defer_commit=True)[0], "linked")
                snapshot = history.realtime_publication_state(42, 1)
                self.target.unlink()  # A completion receipt must not depend on CD2 retaining the file.
                with patch("tgdl.download_ledger.time.time_ns", return_value=(midnight_ms - 1)*1_000_000):
                    result = history.commit_published(self.job, "main", None, "media", snapshot, self.target, claim)
                self.assertEqual(result, ("finished", (self.target, True)))
                self.assertEqual(history.commit_published(
                    self.job, "main", None, "media", snapshot, self.target, claim), ("finished", None))
                self.assertTrue(history.contains(42, 1))
            [(recorded_token, _, run, *_)] = self.rows()
            self.assertEqual(recorded_token, token)
            [total] = self.ledger.summarize(midnight_ms-3_600_000, midnight_ms, run_id=run)
            self.assertEqual((total.files, total.saved_bytes, total.source_id), (1, self.size, "42"))
            self.assertEqual(self.ledger.summarize(midnight_ms, midnight_ms+3_600_000), [])
            self.assertEqual(self.ledger.summarize(midnight_ms-3_600_000, midnight_ms, run_id="other"), [])
            self.assertEqual(self.rows("download_event_intent"), [])

    def test_reopened_after_interruption_reconciles_once_without_guessed_time(self):
        with closing(DownloadHistory(self.path)) as history:
            # The bot journal is a DownloadHistory subclass that uses this tag.
            history.completion_source_kind = "bot"
            claim = history.try_claim("main", 42, 1, manual_link=True)
            token = uuid.uuid4().hex
            with history.publication_owner(token):
                self.step(history, claim, token)
                self.step(history, claim, token, link=True, defer_commit=True)
            self.assertEqual(self.rows(), [])
            history.release_claim("main", 42, 1, token=claim)
        with closing(DownloadHistory(self.path)) as history:
            self.assertEqual(history.recover_local_realtime_publications(), [(42, 1)])
            self.assertEqual(history.recover_local_realtime_publications(), [])
            self.assertTrue(history.contains(42, 1))
        [(event, stamp, _, account, scope, peer, mid, size)] = self.rows()
        self.assertEqual((event, stamp, account, scope, peer, mid, size),
                         (token, None, "main", "bot", 42, 1, self.size))
        self.assertEqual(self.ledger.summarize(0, time.time_ns()//1_000_000 + 1000), [])

    def test_transaction_rolls_back_event_when_history_finalization_fails(self):
        with closing(DownloadHistory(self.path)) as history:
            claim = history.try_claim("main", 42, 1, manual_link=True)
            token = uuid.uuid4().hex
            with history.publication_owner(token):
                self.step(history, claim, token)
                with patch.object(history, "_record_saved_locked", side_effect=sqlite3.OperationalError("test")):
                    with self.assertRaises(sqlite3.OperationalError):
                        self.step(history, claim, token, link=True)
            self.assertEqual(self.rows(), [])
            self.assertFalse(history.contains(42, 1))
            self.assertEqual(history.recover_claimed_realtime_media("main", 42, 1, token=claim), self.target)
            self.assertEqual(len(self.rows()), 1)
            self.assertTrue(history.contains(42, 1))

    def test_statistics_only_write_failure_does_not_fail_publication(self):
        with closing(DownloadHistory(self.path)) as history:
            claim = history.try_claim("main", 42, 1, manual_link=True)
            token = uuid.uuid4().hex
            with history.publication_owner(token):
                self.step(history, claim, token)
                with patch("tgdl.history.finish_publication_event",
                           side_effect=sqlite3.OperationalError("statistics only")):
                    with self.assertLogs("tgdl.download_ledger", level="WARNING"):
                        self.assertEqual(self.step(history, claim, token, link=True),
                                         ("finished", (self.target, True)))
            self.assertTrue(history.contains(42, 1))
            self.assertTrue(self.target.is_file())
            self.assertEqual(self.rows(), [])

    def test_legacy_and_never_linked_intents_do_not_count(self):
        with closing(DownloadHistory(self.path)) as history:
            history.mark_saved(10, 1, "media", self.target)
            claim = history.try_claim("main", 42, 1, manual_link=True)
            self.step(history, claim, uuid.uuid4().hex)
            history.release_claim("main", 42, 1, token=claim)
            self.assertEqual(history.recover_local_realtime_publications(), [])
            self.assertEqual(self.rows(), [])
            self.assertTrue(history.contains(10, 1))

    def test_missing_journal_or_missing_schema_does_not_report_zero(self):
        with self.assertRaises(sqlite3.OperationalError):
            self.ledger.summarize(1000, 1001)
        self.assertFalse(self.path.exists())
        with closing(sqlite3.connect(self.path)):
            pass
        with self.assertRaises(sqlite3.OperationalError):
            self.ledger.summarize(1000, 1001)


if __name__ == "__main__":
    unittest.main()

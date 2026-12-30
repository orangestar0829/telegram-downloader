"""Exact completion evidence at the real SQLite and publisher boundaries."""
import asyncio
import os
import sqlite3
import uuid
from contextlib import closing
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from tgdl import download_ledger as ledger, downloader
from tgdl.history import DownloadHistory, PendingMedia
from tests.test_download_lease_fence import FakeClient, PAYLOAD


class Publication:
    def __init__(self, root):
        self.db = root / "history.sqlite3"
        self.source = root / "staged"
        self.source.write_bytes(b"x" * 117_801)
        self.target = root / "published.mp4"
        self.size = self.source.stat().st_size
        self.job = PendingMedia(42, 1, "", "", "video", "published")
        self.token = uuid.uuid4().hex
        self.receipt = ledger.CompletionReceipt(
            ledger.completion_source("main", "comment", 999, "频道"), "native_chunked", self.size)

    def rows(self, table="download_completion_events"):
        with closing(sqlite3.connect(self.db)) as db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute(f"SELECT * FROM {table}")]

    def claim(self, h):
        claim = h.try_claim("main", 42, 1, manual_link=True)
        assert claim
        return claim

    def step(self, h, claim, *, link=False, completion=True, token=None, **kwargs):
        return h.finish_realtime_publication_step(
            self.job, "main", None, "video", token or self.token, self.source,
            h.publication_source_identity(self.source, self.size), h.realtime_publication_state(42, 1),
            pending_path=self.target if link else None, candidate=None if link else self.target,
            recovered=None, existing=None, publish=os.link, claim_token=claim,
            completion=self.receipt if completion else None, **kwargs,
        )


@pytest.fixture
def p(tmp_path):
    return Publication(tmp_path)


def test_exact_completion_transaction_survives_cd2_removal_and_replay(p, monkeypatch):
    end_of_hour = 1_798_035_200_000
    monkeypatch.setattr(ledger, "_now_ms", lambda: end_of_hour - 1)
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            assert p.step(h, claim)[0] == "prepared"
            [prepared] = p.rows("download_event_intent")
            assert prepared["saved_bytes"] == p.size and not p.rows()
            assert p.step(h, claim, link=True, defer_commit=True)[0] == "linked"
            snapshot = h.realtime_publication_state(42, 1)
            p.target.unlink()  # publication already succeeded, no re-stat of CD2's file
            assert h.commit_published(p.job, "main", None, "video", snapshot, p.target, claim) == (
                "finished", (p.target, True))
            assert h.commit_published(p.job, "main", None, "video", snapshot, p.target, claim) == ("finished", None)
        assert h.contains(42, 1) and not h.owns_claim("main", 42, 1, token=claim)
        [event] = p.rows()
        assert event["publication_id"] == p.token and event["run_id"] == prepared["run_id"]
        assert (event["source_kind"], event["source_id"], event["peer_id"], event["message_id"]) == ("comment", 999, 42, 1)
        assert event["saved_bytes"] == p.size and type(event["saved_bytes"]) is int
        assert event["occurred_ms"] == event["recorded_ms"] == end_of_hour - 1
        assert event["account_id"] == "main" and event["engine"] == "native_chunked"
        assert not p.rows("download_event_intent") and not p.rows("download_completion_gaps")


def test_recovered_stable_identity_retains_original_metadata_unknown_time(p, monkeypatch):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        assert not h.publication_source_identity(p.source, p.size).startswith("sha256:")
        with h.publication_owner(p.token):
            p.step(h, claim)
            [prepared] = p.rows("download_event_intent")
            p.step(h, claim, link=True, defer_commit=True)
        h.release_claim("main", 42, 1, token=claim)
    monkeypatch.setattr(ledger, "_RUN_ID", "new-process")
    with closing(DownloadHistory(p.db)) as h:
        # A different account takes the new lease, but did not download the bytes.
        new = h.try_claim("other", 42, 1, manual_link=True)
        assert h.recover_claimed_realtime_media("other", 42, 1, token=new) == p.target
        assert h.recover_local_realtime_publications() == []
        assert h.contains(42, 1)
    [event] = p.rows()
    assert (event["run_id"], event["recorded_run_id"], event["occurred_ms"], event["account_id"],
            event["source_id"], event["saved_bytes"]) == (prepared["run_id"], "new-process", None, "main", 999, p.size)
    assert not p.rows("download_event_intent")


def test_digest_only_recovery_keeps_business_but_does_not_count_an_existing_identical_file(p, monkeypatch):
    original = DownloadHistory._file_identity
    monkeypatch.setattr(DownloadHistory, "_file_identity", staticmethod(lambda path, **_: original(path, use_digest=True)))
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            # No link ever issued. An independent file with identical payload is present.
            p.target.write_bytes(p.source.read_bytes())
            assert not os.path.samefile(p.source, p.target)
        h.release_claim("main", 42, 1, token=claim)
    with closing(DownloadHistory(p.db)) as h:
        assert h.recover_local_realtime_publications() == [(42, 1)]
        assert h.contains(42, 1) and not p.rows()
        assert h.recover_local_realtime_publications() == []
    [gap] = p.rows("download_completion_gaps")
    assert (gap["reason"], gap["publication_id"], gap["source_id"]) == ("ambiguous_recovery", p.token, 999)
    assert not p.rows("download_event_intent")


def test_normal_digest_identity_is_counted_after_actual_link(p, monkeypatch):
    original = DownloadHistory._file_identity
    monkeypatch.setattr(DownloadHistory, "_file_identity", staticmethod(lambda path, **_: original(path, use_digest=True)))
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            assert p.step(h, claim, link=True) == ("finished", (p.target, True))
    [event] = p.rows()
    assert event["occurred_ms"] is not None and event["saved_bytes"] == p.size


def test_real_business_failure_rolls_back_event_but_retains_side_intent(p, monkeypatch):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            with monkeypatch.context() as m:
                def failed(*_):
                    raise sqlite3.OperationalError("business failure")
                m.setattr(h, "_record_saved_locked", failed)
                with pytest.raises(sqlite3.OperationalError):
                    p.step(h, claim, link=True)
            assert not h.contains(42, 1) and not p.rows()
            assert len(p.rows("download_event_intent")) == 1
        assert h.recover_claimed_realtime_media("main", 42, 1, token=claim) == p.target
    assert len(p.rows()) == 1


@pytest.mark.parametrize("phase", ["prepare", "finish"])
def test_statistics_trigger_abort_keeps_real_business_and_durable_gap(p, phase):
    table = "download_event_intent" if phase == "prepare" else "download_completion_events"
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h._connection:
            h._connection.execute(f"CREATE TRIGGER stat_abort BEFORE INSERT ON {table} "
                                  "BEGIN SELECT RAISE(ABORT, 'test'); END")
        with h.publication_owner(p.token):
            p.step(h, claim)
            assert p.step(h, claim, link=True) == ("finished", (p.target, True))
        assert h.contains(42, 1) and p.target.read_bytes() == p.source.read_bytes()
    assert not p.rows() and not p.rows("download_event_intent")
    [gap] = p.rows("download_completion_gaps")
    assert gap["reason"] == phase.replace("finish", "completion") + "_write_failed"
    assert (gap["run_id"], gap["source_kind"], gap["source_id"]) == (ledger._RUN_ID, "comment", 999)


def test_statistics_trigger_rollback_is_not_fake_business_success(p):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            with h._connection:
                h._connection.execute("CREATE TRIGGER fatal_stats BEFORE INSERT ON download_completion_events "
                                      "BEGIN SELECT RAISE(ROLLBACK, 'fatal'); END")
            with pytest.raises(sqlite3.IntegrityError, match="fatal"):
                p.step(h, claim, link=True)
            assert p.target.is_file() and not h.contains(42, 1) and not p.rows()
            assert len(p.rows("download_event_intent")) == 1 and not p.rows("download_completion_gaps")
            with h._connection:
                h._connection.execute("DROP TRIGGER fatal_stats")
        assert h.recover_claimed_realtime_media("main", 42, 1, token=claim) == p.target
    assert len(p.rows()) == 1 and not p.rows("download_event_intent")


def test_unknown_side_schema_disables_only_accounting_without_claiming_complete_coverage(p, caplog):
    with closing(sqlite3.connect(p.db)) as db, db:
        db.execute("CREATE TABLE download_event_intent (junk TEXT)")
    with closing(DownloadHistory(p.db)) as h:
        assert not h._completion_accounting
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            assert p.step(h, claim, link=True) == ("finished", (p.target, True))
        assert h.contains(42, 1) and not h.active_claims()
    with closing(sqlite3.connect(p.db)) as db:
        assert db.execute("PRAGMA table_info(download_event_intent)").fetchone()[1] == "junk"
        assert db.execute("SELECT name FROM sqlite_master WHERE name IN "
                          "('download_ledger_schema','download_completion_events','download_completion_gaps')").fetchall() == []
    assert sum("phase=schema_init" in r.message for r in caplog.records) == 1
    assert not any("phase=prepare" in r.message or "phase=completion" in r.message for r in caplog.records)


def test_replacing_unconfirmed_prior_token_keeps_gap_same_token_reselection_is_not_a_gap(p):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
        new = uuid.uuid4().hex
        with h.publication_owner(new):
            p.step(h, claim, token=new)
            p.step(h, claim, token=new)  # same physical publication's candidate re-selection
            assert [x["reason"] for x in p.rows("download_completion_gaps")] == ["unconfirmed_prior_publication"]
            assert p.step(h, claim, token=new, link=True)[0] == "finished"
    [event] = p.rows()
    assert event["publication_id"] == new
    assert p.rows("download_completion_gaps")[0]["publication_id"] == p.token
    assert not p.rows("download_event_intent")


def test_metadata_conflict_and_legacy_intent_never_invent_success(p):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            p.receipt = replace(p.receipt, source=replace(p.receipt.source, source_id=1000))
            p.step(h, claim)
            assert p.step(h, claim, link=True)[0] == "finished"
        assert h.contains(42, 1)
    assert not p.rows() and [g["reason"] for g in p.rows("download_completion_gaps")] == ["metadata_conflict"]


def test_preledger_intent_and_reuse_are_not_new_completions(p):
    with closing(DownloadHistory(p.db)) as h:
        h.mark_saved(10, 1, "video", p.source)
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim, completion=False)
            p.step(h, claim, link=True, completion=False, defer_commit=True)
        h.release_claim("main", 42, 1, token=claim)
        assert h.recover_local_realtime_publications() == [(42, 1)]
        assert h.contains(10, 1) and h.contains(42, 1) and not p.rows()
        c = h.try_claim("main", 11, 1, manual_link=True)
        assert h.mark_claim_saved("main", 11, 1, "video", p.source, token=c)
    assert [g["reason"] for g in p.rows("download_completion_gaps")] == ["missing_publication_metadata"]


@pytest.mark.parametrize("size", [True, 0, -1, 2**63, 117801.0])
def test_invalid_integer_statistics_do_not_abort_valid_publication(p, size):
    p.receipt = replace(p.receipt, saved_bytes=size)
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            assert p.step(h, claim, link=True)[0] == "finished"
        assert h.contains(42, 1)
    assert not p.rows() and p.rows("download_completion_gaps")


@pytest.mark.parametrize("same_volume", [True, False])
@pytest.mark.parametrize("existing", [True, False])
def test_actual_download_and_destination_publication_only_count_new_verified_file(tmp_path, monkeypatch, same_volume, existing):
    db = tmp_path / "history.sqlite3"
    folder = tmp_path / "media"
    folder.mkdir()
    target = folder / "video.mp4"
    if existing:
        target.write_bytes(PAYLOAD)
    async def volume(*args, **kwargs):
        return same_volume
    monkeypatch.setattr(downloader, "same_volume", volume)
    client = FakeClient()
    with closing(DownloadHistory(db)) as h:
        claim = h.try_claim("main", 42, 1, manual_link=True)
        message = SimpleNamespace(id=1, media=SimpleNamespace(
            document=SimpleNamespace(size=len(PAYLOAD), mime_type="video/mp4")))
        path = asyncio.run(downloader._download_one(
            client, message, folder, "video", skip_existing=True, stats=downloader.DownloadStats(),
            history=h, peer_id=42, account_id="main", claim_token=claim,
            completion_context=ledger.completion_source("main", "link", 999, "parent")))
        assert h.contains(42, 1) and target.read_bytes() == PAYLOAD
        assert (path is not None) is not existing
        assert client.calls == (0 if existing else 1)
        rows = h._connection.execute("SELECT source_kind,source_id,peer_id,engine,saved_bytes FROM download_completion_events").fetchall()
        assert rows == ([] if existing else [("link", 999, 42, "native_direct", len(PAYLOAD))])


def test_future_schema_is_never_written_by_this_version(p):
    with closing(DownloadHistory(p.db)) as h:
        with h._connection:
            h._connection.execute("UPDATE download_ledger_schema SET version=99")
    with closing(DownloadHistory(p.db)) as h:
        assert not h._completion_accounting
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            assert p.step(h, claim, link=True)[0] == "finished"
        assert h.contains(42, 1)
    assert not p.rows() and not p.rows("download_event_intent") and not p.rows("download_completion_gaps")
    assert p.rows("download_ledger_schema")[0]["version"] == 99


def test_legacy_callback_created_file_only_records_uncovered_not_success(p):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        def publish():
            os.link(p.source, p.target)
            return p.target, True
        assert h.publish_claimed_media(42, 1, "main", claim, "video", publish) == (p.target, True)
        assert h.contains(42, 1)
    assert not p.rows() and p.rows("download_completion_gaps")[0]["reason"] == "uncovered_compat_publication"


def test_source_labels_are_optional_snapshots_and_not_read_again_at_recovery(p, monkeypatch):
    source = ledger.completion_source("main", "scheduled", 42, "password=secret\nhttps://host/token")
    assert "secret" not in source.source_label and "https://" not in source.source_label
    assert ledger.completion_source("main", "scheduled", 42, None).source_label is None
    assert ledger.completion_source("main", "scheduled", 42, object()).source_label is None
    p.receipt = replace(p.receipt, source=source)
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            p.step(h, claim, link=True, defer_commit=True)
        h.release_claim("main", 42, 1, token=claim)
    with closing(DownloadHistory(p.db)) as h:
        monkeypatch.setattr(ledger.account_identity, "label", lambda *_: "CHANGED")
        assert h.recover_local_realtime_publications() == [(42, 1)]
    assert p.rows()[0]["source_label"] == source.source_label


def test_same_message_real_redownload_has_another_publication_id(p):
    with closing(DownloadHistory(p.db)) as h:
        h.start_realtime("main", 42, "epoch", 0)
        second = p.target.with_name("published_2.mp4")
        assert h.publish_realtime_media(p.job, "main", "epoch", "video", p.size, p.source,
                                        lambda: p.target, os.link, completion=p.receipt) == (p.target, True)
        # Archived/missing is still saved per the existing contract. A real,
        # present, corrupt size permits the publisher to produce a new file.
        p.target.unlink()
        p.target.write_bytes(b"corrupt")
        assert h.publish_realtime_media(p.job, "main", "epoch", "video", p.size, p.source,
                                        lambda: second, os.link, completion=p.receipt) == (second, True)
        assert h.contains(42, 1)
    events = p.rows()
    assert len(events) == len({event["publication_id"] for event in events}) == 2
    assert sum(event["saved_bytes"] for event in events) == p.size * 2


def test_actual_crossvolume_cancel_before_copy_finishes_no_completion(tmp_path, monkeypatch):
    import threading
    db = tmp_path / "history.sqlite3"
    folder = tmp_path / "media"
    folder.mkdir()
    entered, released = threading.Event(), threading.Event()
    real_copy = downloader._copy_staged_media

    async def different_volume(*args, **kwargs):
        return False

    def held_copy(source, target, stop):
        entered.set()
        assert released.wait(3)
        real_copy(source, target, stop)

    monkeypatch.setattr(downloader, "same_volume", different_volume)
    monkeypatch.setattr(downloader, "_copy_staged_media", held_copy)
    with closing(DownloadHistory(db)) as h:
        claim = h.try_claim("main", 42, 1, manual_link=True)
        msg = SimpleNamespace(id=1, media=SimpleNamespace(
            document=SimpleNamespace(size=len(PAYLOAD), mime_type="video/mp4")))
        async def run():
            task = asyncio.create_task(downloader._download_one(
                FakeClient(), msg, folder, "video", skip_existing=False, stats=downloader.DownloadStats(),
                history=h, peer_id=42, account_id="main", claim_token=claim,
                completion_context=ledger.completion_source("main", "scheduled", 42)))
            try:
                assert await asyncio.to_thread(entered.wait, 3)
                task.cancel()
                await asyncio.sleep(0)
            finally:
                released.set()
            with pytest.raises(asyncio.CancelledError):
                await task
        asyncio.run(run())
        assert not h.contains(42, 1) and not (folder / "video.mp4").exists()
        assert not h._connection.execute("SELECT 1 FROM download_completion_events").fetchall()
        assert not h._connection.execute("SELECT 1 FROM download_event_intent").fetchall()


@pytest.mark.parametrize("phase", ["before_prepare", "before_finish"])
def test_live_connection_rechecks_schema_version_under_actual_publication_transaction(p, phase):
    with closing(DownloadHistory(p.db)) as h, closing(sqlite3.connect(p.db)) as other:
        assert h._completion_accounting
        claim = p.claim(h)
        with h.publication_owner(p.token):
            if phase == "before_finish":
                p.step(h, claim)
                [original] = p.rows("download_event_intent")
            with other:
                other.execute("UPDATE download_ledger_schema SET version=99")
            if phase == "before_prepare":
                p.step(h, claim)
            assert p.step(h, claim, link=True) == ("finished", (p.target, True))
        assert not h._completion_accounting and h.contains(42, 1)
    assert p.rows("download_ledger_schema")[0]["version"] == 99
    assert not p.rows() and not p.rows("download_completion_gaps")
    if phase == "before_finish":
        assert p.rows("download_event_intent") == [original]
    else:
        assert not p.rows("download_event_intent")


@pytest.mark.parametrize("action", ["ABORT", "IGNORE"])
def test_completion_and_gap_failures_preserve_original_side_evidence(p, action):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            [original] = p.rows("download_event_intent")
            with h._connection:
                for n, table in enumerate(("download_completion_events", "download_completion_gaps")):
                    error = f"{action}, 'test'" if action == "ABORT" else action
                    h._connection.execute(f"CREATE TRIGGER fail_{n} BEFORE INSERT ON {table} "
                                          f"BEGIN SELECT RAISE({error}); END")
            assert p.step(h, claim, link=True) == ("finished", (p.target, True))
        assert h.contains(42, 1) and h.publication_intent(42, 1) is None
    assert p.rows("download_event_intent") == [original]
    assert not p.rows() and not p.rows("download_completion_gaps")


@pytest.mark.parametrize("invalidate_fails", [False, True])
def test_same_token_conflict_cannot_count_even_when_gap_insertion_aborts(p, invalidate_fails):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            [initial] = p.rows("download_event_intent")
            with h._connection:
                h._connection.execute("CREATE TRIGGER reject_gap BEFORE INSERT ON download_completion_gaps "
                                      "BEGIN SELECT RAISE(ABORT, 'gap failed'); END")
                if invalidate_fails:
                    h._connection.execute("CREATE TRIGGER reject_invalidate BEFORE UPDATE OF invalid ON download_event_intent "
                                          "BEGIN SELECT RAISE(ABORT, 'status failed'); END")
            p.receipt = replace(p.receipt, source=replace(p.receipt.source, source_id=1000))
            p.step(h, claim)
            assert p.token in h._completion_veto
            assert p.step(h, claim, link=True) == ("finished", (p.target, True))
        assert h.contains(42, 1) and h.publication_intent(42, 1) is None and not h._completion_veto
    assert p.rows("download_event_intent") == [{**initial, "invalid": 0 if invalidate_fails else 1}]
    assert not p.rows() and not p.rows("download_completion_gaps")


def test_durable_invalidation_survives_new_handle_stable_identity_recovery(p):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            with h._connection:
                h._connection.execute("CREATE TRIGGER reject_gap BEFORE INSERT ON download_completion_gaps "
                                      "BEGIN SELECT RAISE(ABORT, 'gap failed'); END")
            p.receipt = replace(p.receipt, source=replace(p.receipt.source, source_id=1000))
            p.step(h, claim)
            assert p.rows("download_event_intent")[0]["invalid"] == 1
            assert p.step(h, claim, link=True, defer_commit=True)[0] == "linked"
        h.release_claim("main", 42, 1, token=claim)
    with closing(DownloadHistory(p.db)) as h:
        with h._connection:
            h._connection.execute("DROP TRIGGER reject_gap")
        assert h.recover_local_realtime_publications() == [(42, 1)]
        assert h.contains(42, 1)
    assert not p.rows() and not p.rows("download_event_intent")
    assert [g["reason"] for g in p.rows("download_completion_gaps")] == ["invalid_publication_metadata"]


def test_both_persistent_veto_writes_fail_and_real_business_rollback_keeps_local_veto(p, monkeypatch):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            with h._connection:
                h._connection.execute("CREATE TRIGGER reject_gap BEFORE INSERT ON download_completion_gaps "
                                      "BEGIN SELECT RAISE(ABORT, 'gap failed'); END")
                h._connection.execute("CREATE TRIGGER reject_invalidate BEFORE UPDATE OF invalid ON download_event_intent "
                                      "BEGIN SELECT RAISE(ABORT, 'status failed'); END")
            p.receipt = replace(p.receipt, source=replace(p.receipt.source, source_id=1000))
            p.step(h, claim)
            with monkeypatch.context() as m:
                def fail_business(*_):
                    raise sqlite3.OperationalError("business failed")
                m.setattr(h, "_record_saved_locked", fail_business)
                with pytest.raises(sqlite3.OperationalError, match="business failed"):
                    p.step(h, claim, link=True)
            assert p.token in h._completion_veto and h.publication_intent(42, 1)
        h.release_claim("main", 42, 1, token=claim)
        with h._connection:
            h._connection.execute("DROP TRIGGER reject_gap")
        # Still the real owning handle. Recovery is business-as-usual but must
        # not resurrect the old side row whose metadata was vetoed earlier.
        assert h.recover_local_realtime_publications() == [(42, 1)]
        assert not h._completion_veto
    assert not p.rows() and not p.rows("download_event_intent")
    assert [g["reason"] for g in p.rows("download_completion_gaps")] == ["invalid_publication_metadata"]


@pytest.mark.parametrize("replacement", ["new-token", "compat"])
def test_old_token_remains_as_uncertain_evidence_if_retirement_gap_fails(p, replacement):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
        [original] = p.rows("download_event_intent")
        with h._connection:
            h._connection.execute("CREATE TRIGGER reject_gap BEFORE INSERT ON download_completion_gaps "
                                  "BEGIN SELECT RAISE(ABORT, 'gap failed'); END")
        if replacement == "new-token":
            new = uuid.uuid4().hex
            with h.publication_owner(new):
                p.step(h, claim, token=new)
                assert p.step(h, claim, token=new, link=True)[0] == "finished"
        else:
            p.target.write_bytes(p.source.read_bytes())
            assert h.mark_claim_saved("main", 42, 1, "video", p.target, token=claim)
        assert h.contains(42, 1) and h.publication_intent(42, 1) is None
    assert p.rows("download_event_intent") == [original]
    assert len(p.rows()) == (1 if replacement == "new-token" else 0)


def test_local_uncertain_token_tracking_is_bounded_and_fails_closed(p, monkeypatch):
    monkeypatch.setattr(ledger, "_UNRESOLVED_VETOES", set())
    monkeypatch.setattr(ledger, "_VETO_OVERFLOW", False)
    with closing(DownloadHistory(p.db)) as h:
        with h._lock:
            for mid in range(65):
                h._veto_completion_locked(uuid.uuid4().hex, 42, mid+1)
            assert not h._completion_accounting and not h._completion_veto
    assert not ledger.accounting_process_available() and not ledger._UNRESOLVED_VETOES
    with closing(DownloadHistory(p.db)) as another:
        assert not another._completion_accounting


def test_failed_persistent_veto_survives_new_history_handle_in_same_process(p, monkeypatch):
    with closing(DownloadHistory(p.db)) as h:
        claim = p.claim(h)
        with h.publication_owner(p.token):
            p.step(h, claim)
            with h._connection:
                h._connection.execute("CREATE TRIGGER reject_gap BEFORE INSERT ON download_completion_gaps "
                                      "BEGIN SELECT RAISE(ABORT, 'gap failed'); END")
                h._connection.execute("CREATE TRIGGER reject_invalidate BEFORE UPDATE OF invalid ON download_event_intent "
                                      "BEGIN SELECT RAISE(ABORT, 'status failed'); END")
            p.receipt = replace(p.receipt, source=replace(p.receipt.source, source_id=1000))
            p.step(h, claim)
            assert p.rows("download_event_intent")[0]["invalid"] == 0 and not p.rows("download_completion_gaps")
            with monkeypatch.context() as m:
                def fail_business(*_):
                    raise sqlite3.OperationalError("business failed")
                m.setattr(h, "_record_saved_locked", fail_business)
                with pytest.raises(sqlite3.OperationalError, match="business failed"):
                    p.step(h, claim, link=True)
            assert not h.contains(42, 1) and p.target.is_file()
        h.release_claim("main", 42, 1, token=claim)
    assert ledger.publication_vetoed(p.token)
    with closing(DownloadHistory(p.db)) as h:
        with h._connection:
            h._connection.execute("DROP TRIGGER reject_gap")
        assert h.recover_local_realtime_publications() == [(42, 1)] and h.contains(42, 1)
    assert not p.rows() and not p.rows("download_event_intent")
    assert [g["reason"] for g in p.rows("download_completion_gaps")] == ["invalid_publication_metadata"]
    assert not ledger.publication_vetoed(p.token)

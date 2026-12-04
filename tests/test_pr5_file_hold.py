import asyncio
from contextlib import closing
from dataclasses import replace
from types import SimpleNamespace

import pytest

from tgdl import downloader
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.realtime_runtime import FreshPush, transfer_push
from tgdl.slots import SlotCoordinator, make_plan

JOB = PendingMedia(42, 9, "@channel", "channel", "photo", "pic")
KEY = JOB.peer_id, JOB.message_id
OTHER = replace(JOB, message_id=8, base="other")
OTHER_KEY = OTHER.peer_id, OTHER.message_id


def test_cross_account_hold_revokes_only_this_key_and_survives_restart(tmp_path):
    db = tmp_path / "history.sqlite3"
    with closing(DownloadHistory(db)) as a, closing(DownloadHistory(db)) as b:
        a.enqueue_media([OTHER, JOB])
        old = a.try_claim("a", *KEY)
        unrelated = b.try_claim("b", *OTHER_KEY)
        assert old and unrelated
        assert a.begin_media_transfer("a", *KEY, token=old)
        assert b.hold_monitor_file(*KEY, "paused") == "paused"
        assert a.monitor_file_hold(*KEY) == "paused"
        assert b.monitor_file_holds([KEY, OTHER_KEY]) == {KEY: "paused"}
        assert a.pending_count() == 2
        assert not a.owns_claim("a", *KEY, token=old)
        assert not a.renew_claim("a", *KEY, token=old)
        assert not a.release_claim("a", *KEY, token=old)
        assert b.owns_claim("b", *OTHER_KEY, token=unrelated)
        assert a.pending_for_peer(KEY[0], account_id="a") == []
        assert b.pending_for_target(JOB.target, account_id="b") == []
        assert b.try_claim("b", *KEY) is None
        assert a.stopped_media_downloads() == [JOB]

    with closing(DownloadHistory(db)) as reopened:
        assert reopened.monitor_file_holds() == {KEY: "paused"}
        assert not reopened.resume_monitor_file(*KEY, reason="cancelled")
        assert reopened.resume_monitor_file(*KEY, reason="paused")
        assert not reopened.resume_monitor_file(*KEY, reason="paused")
        replacement = reopened.try_claim("b", *KEY)
        assert replacement and replacement != old
        assert not reopened.begin_media_transfer("a", *KEY, token=old)
        assert reopened.begin_media_transfer("b", *KEY, token=replacement)


def test_cancel_manual_retry_preserves_backoff_and_timeout_round(tmp_path):
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as ledger:
        ledger.enqueue_media([JOB])
        token = ledger.try_claim("a", *KEY, now=100)
        first_timeout = ledger.finish_media_timeout("a", *KEY, token=token, cooldown=7100, now=101)
        assert first_timeout and first_timeout.rounds == 1
        assert ledger.hold_monitor_file(*KEY, "paused") == "paused"
        assert ledger.skip_monitor_file(*KEY) == "skipped"
        assert ledger.hold_monitor_file(*KEY, "paused") == "cancelled"
        # Stale paused UI must not clear a cancellation.
        assert not ledger.resume_monitor_file(*KEY, reason="paused")
        assert ledger.retry_stopped_media(*KEY, now=102)
        assert ledger.monitor_file_hold(*KEY) is None
        assert ledger.try_claim("a", *KEY, now=3702) is None  # Original server wait.
        assert ledger.try_claim("b", *KEY, now=300) is None  # Original shared cooldown.
        token_b = ledger.try_claim("b", *KEY, now=3702)
        timeout_b = ledger.finish_media_timeout("b", *KEY, token=token_b, now=3703)
        assert timeout_b and timeout_b.rounds == 2


def test_hold_refuses_publishing_or_saved_file_without_releasing_claim(tmp_path):
    db = tmp_path / "history.sqlite3"
    source = tmp_path / "media.part"
    dest = tmp_path / "media.jpg"
    source.write_bytes(b"frame")
    with closing(DownloadHistory(db)) as worker, closing(DownloadHistory(db)) as gui:
        worker.enqueue_media([JOB])
        claim = worker.try_claim("a", *KEY)
        assert claim
        assert gui.hold_monitor_file(*OTHER_KEY) == "not_pending"
        identity = worker.publication_source_identity(source, 5)
        publication = "1" * 32
        with worker.publication_owner(publication):
            phase, _ = worker.finish_realtime_publication_step(
                JOB, "a", None, "photos", publication, source, identity,
                worker.realtime_publication_state(*KEY), pending_path=None, candidate=dest,
                recovered=None, existing=None, publish=lambda *_: pytest.fail("wrote before preparing"),
                claim_token=claim,
            )
            assert phase == "prepared"
            assert gui.hold_monitor_file(*KEY, "paused") == "publishing"
            assert gui.owns_claim("a", *KEY, token=claim)

            def publish(path, output):
                assert gui.hold_monitor_file(*KEY, "cancelled") == "publishing"
                path.rename(output)

            phase, outcome = worker.finish_realtime_publication_step(
                JOB, "a", None, "photos", publication, source, identity,
                worker.realtime_publication_state(*KEY), pending_path=dest, candidate=None,
                recovered=None, existing=None, publish=publish, claim_token=claim,
            )
            assert (phase, outcome) == ("finished", (dest, True))
        assert gui.hold_monitor_file(*KEY, "paused") == "finished"
        assert gui.monitor_file_holds() == {}
        assert dest.read_bytes() == b"frame"


def test_fresh_push_hold_can_precede_queue_and_continues_checkpointing(tmp_path):
    db = tmp_path / "history.sqlite3"
    with closing(DownloadHistory(db)) as ledger:
        ledger.start_realtime("a", KEY[0], "epoch", 8)
        admitted, _, before = ledger.realtime_push_admission(db, "a", *KEY)
        assert admitted
        assert ledger.hold_monitor_file(*KEY, "cancelled", allow_unqueued=True) == "cancelled"
        assert ledger.realtime_push_status(db, "a", *KEY) == (False, None)
        assert not ledger.realtime_push_current(db, *KEY, before)
        assert ledger.commit_realtime("a", KEY[0], "epoch", 9, [JOB]) == (1, 9)
        assert ledger.stopped_media_downloads() == [JOB]
        assert ledger.pending_for_peer(KEY[0], account_id="b", realtime=True) == []
        assert ledger.resume_monitor_file(*KEY, reason="cancelled")
        admitted, _, after = ledger.realtime_push_admission(db, "a", *KEY)
        assert admitted and after != before
        assert ledger.realtime_push_current(db, *KEY, after)
        assert ledger.pending_for_peer(KEY[0], account_id="b", realtime=True) == [JOB]


def test_fresh_transport_rechecks_local_hold_at_actual_dispatch(tmp_path, monkeypatch):
    db = tmp_path / "history.sqlite3"
    item = dict(peer_id=KEY[0], target=JOB.target, enabled=True, minutes=5, types="photo",
                mode="realtime", realtime_epoch="epoch")
    slots = SlotCoordinator()
    slots.configure(make_plan([("a", 1, [item])]))
    attempted = False

    async def install_hold(*_args, realtime_begin, **_kwargs):
        nonlocal attempted
        attempted = True
        with closing(DownloadHistory(db)) as ledger:
            assert ledger.hold_monitor_file(*KEY, "paused") == "paused"
            slots.file_tasks.hold(KEY)
            assert not realtime_begin()

    monkeypatch.setattr(downloader, "_download_with_retry", install_hold)
    monkeypatch.setattr(downloader, "download_target", lambda message: message)
    monkeypatch.setattr(downloader, "_media_variant", lambda _: (5, ".jpg"))
    with closing(DownloadHistory(db)) as ledger:
        ledger.start_realtime("a", KEY[0], "epoch", 8)
        ledger.commit_realtime("a", KEY[0], "epoch", 9, [JOB])

    async def scenario():
        await transfer_push(
            FreshPush(item, JOB, object(), object(), 0, 0, asyncio.Event()),
            ready=SimpleNamespace(valid=lambda _: True), slots=slots, client=None, account="a",
            path=db, root=tmp_path, flow=None, on_saved=lambda *_: None,
            on_progress=lambda *_: None, log=lambda *_: None,
        )

    asyncio.run(scenario())
    assert attempted


def test_stale_push_cannot_publish_or_record_a_retry_after_resume(tmp_path):
    db = tmp_path / "history.sqlite3"
    source = tmp_path / "data.part"
    source.write_bytes(b"frame")
    with closing(DownloadHistory(db)) as origin, closing(DownloadHistory(db)) as controls:
        origin.start_realtime("a", KEY[0], "epoch", 8)
        origin.commit_realtime("a", KEY[0], "epoch", 9, [JOB])
        _, _, before = origin.realtime_push_admission(db, "a", *KEY)
        assert controls.hold_monitor_file(*KEY, "paused") == "paused"
        assert controls.resume_monitor_file(*KEY, reason="paused")
        after = origin.realtime_push_admission(db, "a", *KEY)[2]

        def prepare(revision):
            return origin.finish_realtime_publication_step(
                JOB, "a", "epoch", "photos", "test", source,
                origin.publication_source_identity(source, 5),
                origin.realtime_publication_state(*KEY), pending_path=None,
                candidate=tmp_path / "output.jpg", recovered=None, existing=None,
                publish=lambda *_: pytest.fail("wrote before preparing"), hold_revision=revision,
            )

        assert prepare(before) == ("finished", None)
        assert origin.publication_intent(*KEY) is None
        assert origin.record_realtime_failure(
            "a", *KEY, epoch="epoch", started=0, hold_revision=before,
        ) is None
        origin.defer_realtime_push("a", *KEY, 60, hold_revision=before)
        assert origin.realtime_push_status(db, "a", *KEY)[0]
        origin.defer_realtime_push("a", *KEY, 60)  # A genuine server wait is independent.
        assert not origin.realtime_push_status(db, "a", *KEY)[0]
        assert prepare(after) == ("prepared", None)


def test_registered_fresh_hold_keeps_queue_metadata_if_listener_cannot_flush(tmp_path):
    db = tmp_path / "history.sqlite3"
    with closing(DownloadHistory(db)) as ledger:
        ledger.start_realtime("a", KEY[0], "epoch", 7)
        with pytest.raises(ValueError, match="metadata"):
            ledger.hold_monitor_file(*KEY, allow_unqueued=True, unqueued_job=OTHER)
        assert ledger.hold_monitor_file(
            *KEY, "paused", allow_unqueued=True, unqueued_job=JOB,
        ) == "paused"
        assert ledger.realtime_cursor("a", KEY[0], "epoch") == 7

    with closing(DownloadHistory(db)) as reopened:
        assert reopened.stopped_media_downloads() == [JOB]
        assert reopened.pending_for_peer(KEY[0], account_id="b", realtime=True) == []
        assert reopened.resume_monitor_file(*KEY, reason="paused")
        assert reopened.pending_for_peer(KEY[0], account_id="b", realtime=True) == [JOB]

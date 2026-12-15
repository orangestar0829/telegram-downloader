"""Offline catch-up when the highest pushed message disappears from history."""
import asyncio
import sqlite3
from contextlib import closing

from tgdl import realtime
from tgdl.history import DownloadHistory
from tests.test_realtime_ingest import FakeTelegram, PEER, item, pending, photo, wait_for


async def _emit_and_wait_for_repair(rt, window_ends, logs, monkeypatch):
    loop = asyncio.get_running_loop()
    commits = asyncio.Queue()
    commit = rt._commit

    async def track(sub, completed, items, *, observed=None):
        ok = await commit(sub, completed, items, observed=observed)
        if ok and sub.config.peer == PEER and (observed is None or observed == {52}):
            commits.put_nowait((loop.time(), completed, observed, sub.cursor))
        return ok

    def cursor():
        return rt.history.realtime_cursor("default", PEER, "subscription")

    monkeypatch.setattr(rt, "_commit", track)
    started = previous = loop.time()
    try:
        await rt.client.emit(photo(52), remember=False)
        # The pushed ID is saved without crossing the hole. Only exhausted
        # history windows can then advance this cursor. Bound each real
        # transition, not the sum of several synchronous SQLite commits.
        expected = [(52, {52}, 50)] + [(end, None, end) for end in window_ends]
        for stage in expected:
            at, end, observed, checkpoint = await asyncio.wait_for(commits.get(), timeout=2)
            assert (end, observed, checkpoint) == stage
            assert at - previous <= 2, (stage, at - previous)
            previous = at
        assert cursor() == window_ends[-1]
    except (asyncio.TimeoutError, AssertionError):
        sub = rt._peers.get(PEER)
        print("repair targets:", window_ends, "elapsed:", loop.time() - started,
              "windows:", [(q["min_id"], q["max_id"]) for q in rt.client.calls if q.get("reverse")],
              "logs:", logs[-5:])
        if sub is not None:
            print("ready:", sub.ready, "cursor:", sub.cursor, "highest:", sub.highest_event,
                  "buffered:", sorted(sub.pushes))
        try:
            print("durable cursor:", cursor(), "pending:", pending(rt.history))
        except sqlite3.Error as exc:
            print("ledger snapshot unavailable:", exc)
        raise


def test_deleted_highest_push_repairs_once_then_stops(tmp_path, monkeypatch):
    async def run(history):
        client = FakeTelegram([photo(50)])
        rt = realtime.RealtimeMonitor(client, history, "default", log=lambda _: None)
        monkeypatch.setattr(realtime, "_GAP_SETTLE_SECONDS", 0.02)
        rt.update([item()])
        try:
            await wait_for(lambda: PEER in rt.ready_peers)
            await client.emit(photo(52), remember=False)
            await wait_for(lambda: pending(history) == [52])
            await wait_for(lambda: history.realtime_cursor("default", PEER, "subscription") == 52)
            assert [q for q in client.calls if q.get("reverse")] == [
                dict(reverse=True, min_id=50, max_id=53),
            ]
            reads = len(client.calls)
            await asyncio.sleep(0.08)
            assert len(client.calls) == reads
        finally:
            await rt.close()

    with closing(DownloadHistory(tmp_path / "state.db")) as history:
        asyncio.run(run(history))


def test_newer_push_in_flight_requires_its_own_covered_window(tmp_path, monkeypatch):
    async def run(history):
        client = FakeTelegram([photo(50)])
        logs = []
        rt = realtime.RealtimeMonitor(client, history, "default", log=logs.append)
        monkeypatch.setattr(realtime, "_GAP_SETTLE_SECONDS", 0.01)
        rt.update([item()])
        try:
            await wait_for(lambda: PEER in rt.ready_peers)

            async def during_range(kwargs):
                if kwargs["max_id"] == 53:
                    client.posts[53] = photo(53)
                    await client.emit(photo(54), remember=False)

            client.before_window = during_range
            await _emit_and_wait_for_repair(rt, (52, 54), logs, monkeypatch)
            assert pending(history) == [52, 53, 54]
            assert [(q["min_id"], q["max_id"]) for q in client.calls if q.get("reverse")] == [
                (50, 53), (52, 55),
            ]
        finally:
            await rt.close()

    with closing(DownloadHistory(tmp_path / "state.db")) as history:
        asyncio.run(run(history))


def test_failed_repair_leaves_unproven_tail_uncommitted(tmp_path, monkeypatch):
    async def run(history):
        fail = False

        class BrokenPage(FakeTelegram):
            async def iter_messages(self, entity, **kwargs):
                async for msg in super().iter_messages(entity, **kwargs):
                    yield msg
                if fail and kwargs.get("reverse"):
                    raise OSError("incomplete page")

        client = BrokenPage([photo(50)])
        logs = []
        rt = realtime.RealtimeMonitor(client, history, "default", log=logs.append)
        monkeypatch.setattr(realtime, "_GAP_SETTLE_SECONDS", 0.01)
        rt.update([item()])
        try:
            await wait_for(lambda: PEER in rt.ready_peers)
            await client.emit(photo(53), remember=False)
            client.posts[51] = photo(51)
            fail = True
            await wait_for(lambda: any("OSError" in s for s in logs))
            assert history.realtime_cursor("default", PEER, "subscription") == 50
            assert pending(history) == [53]
        finally:
            await rt.close()

    with closing(DownloadHistory(tmp_path / "state.db")) as history:
        asyncio.run(run(history))


def test_late_push_inside_repair_enqueued_even_if_missing_from_history(tmp_path, monkeypatch):
    async def run(history):
        client = FakeTelegram([photo(50)])
        logs = []
        rt = realtime.RealtimeMonitor(client, history, "default", log=logs.append)
        monkeypatch.setattr(realtime, "_GAP_SETTLE_SECONDS", 0.01)
        rt.update([item()])
        try:
            await wait_for(lambda: PEER in rt.ready_peers)

            async def during_range(_kwargs):
                await client.emit(photo(51), remember=False)

            client.before_window = during_range
            await _emit_and_wait_for_repair(rt, (52,), logs, monkeypatch)
            assert pending(history) == [51, 52]
            assert [(q["min_id"], q["max_id"]) for q in client.calls if q.get("reverse")] == [
                (50, 53),
            ]
        finally:
            await rt.close()

    with closing(DownloadHistory(tmp_path / "state.db")) as history:
        asyncio.run(run(history))


def test_push_buffered_while_repair_commit_waits_is_not_erased(tmp_path, monkeypatch):
    from threading import Event

    async def run(history):
        client = FakeTelegram([photo(50)])
        begun, allow_checkpoint, checkpoint_done = Event(), Event(), Event()
        commit = history.commit_realtime

        def order_writes(*args, **kwargs):
            end, observed = args[3], kwargs["observed"]
            if end == 52 and observed is None:
                begun.set()
                assert allow_checkpoint.wait(4)
                try:
                    return commit(*args, **kwargs)
                finally:
                    checkpoint_done.set()
            if end == 51 and observed == {51}:
                assert checkpoint_done.wait(4)
            return commit(*args, **kwargs)

        monkeypatch.setattr(history, "commit_realtime", order_writes)
        monkeypatch.setattr(realtime, "_GAP_SETTLE_SECONDS", 0.01)
        # Enabling the push callback moves the SQLite commit onto a worker,
        # as in the production speculative realtime transfer path.
        rt = realtime.RealtimeMonitor(
            client, history, "default", log=lambda _: None, on_push=lambda *_: None,
        )
        rt.update([item()])
        try:
            await wait_for(lambda: PEER in rt.ready_peers)
            await client.emit(photo(52), remember=False)
            await wait_for(begun.is_set)
            assert pending(history) == [52]
            await client.emit(photo(51), remember=False)
            allow_checkpoint.set()
            await wait_for(lambda: rt._peers[PEER].cursor == 52 and not rt._peers[PEER].pushes)
            assert pending(history) == [51, 52]
            await client.emit(photo(51), remember=False)
            assert not rt._peers[PEER].pushes  # Reject stale repeats at ingress.
        finally:
            allow_checkpoint.set()
            checkpoint_done.set()
            await rt.close()

    with closing(DownloadHistory(tmp_path / "state.db")) as history:
        asyncio.run(run(history))


def test_late_observed_backfill_never_requeues_success_or_resets_cooldown(tmp_path):
    from tgdl.history import PendingMedia

    with closing(DownloadHistory(tmp_path / "state.db")) as history:
        history.start_realtime("default", PEER, "subscription", 52)
        history.mark_saved(PEER, 51, "photo", tmp_path / "saved.jpg")
        history.defer_realtime_push("default", PEER, 50, 60)
        items = [PendingMedia(PEER, mid, "@photos", "Photos", "photo", str(mid)) for mid in (50, 51)]
        assert history.commit_realtime("default", PEER, "old", 51, items, observed={50, 51}) == (0, None)
        assert history.commit_realtime("default", PEER, "subscription", 51, items, observed={50, 51}) == (1, 52)
        assert history.commit_realtime("default", PEER, "subscription", 51, items, observed={50, 51}) == (0, 52)
        assert history.contains(PEER, 51) and not pending(history)
        assert pending(history, account="another-account") == [50]


def test_buffered_initial_pushes_respect_enrollment_boundary(tmp_path, monkeypatch):
    async def run(history):
        class PushDuringEnrollment(FakeTelegram):
            async def iter_messages(self, entity, **kwargs):
                if "offset_date" in kwargs:
                    await self.emit(photo(49), remember=False)
                    await self.emit(photo(52), remember=False)
                async for message in super().iter_messages(entity, **kwargs):
                    yield message

        client = PushDuringEnrollment([photo(50)])
        monitor = realtime.RealtimeMonitor(client, history, "default", log=lambda _: None)
        monkeypatch.setattr(realtime, "_GAP_SETTLE_SECONDS", 0.01)
        monitor.update([item()])
        try:
            await wait_for(lambda: history.realtime_cursor("default", PEER, "subscription") == 52)
            assert pending(history) == [52]
        finally:
            await monitor.close()

    with closing(DownloadHistory(tmp_path / "state.db")) as history:
        asyncio.run(run(history))

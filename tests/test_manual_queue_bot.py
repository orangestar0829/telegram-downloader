"""Offline checks of the app-owned Bot handoff and bounded downloads."""
import asyncio
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.test_bot_queue import Session, _msg
from tgdl import bot_queue
from tgdl.bot_session import run_queued_batch
from tgdl.manual_queue import DestinationBudget, DestinationSpaceBusy, ManualQueue, OrdinaryPaused
from tgdl.slots import make_plan


def _accepted(store, ticket):
    return store.accept(bot_queue.SOURCE_KEY, ticket.account_id, "[自定义]\nBot",
                        bot_queue.pack_ticket(ticket), len(ticket.selected_items),
                        hints=bot_queue.naming_hints(ticket))


_DURABLE_IDLE_SECONDS = 8


class _DurableDrain:
    """Expire after the last real checkpoint, even if callback delivery lags."""

    def __init__(self, count):
        self.count = count
        self.positions = []
        self.seen = set()
        self.timeout = None

    def record(self, position, committed_at, delivered_at):
        self.positions.append(position)  # Preserve repeats/invalid positions for the final assertion.
        if type(position) is not int or not 0 <= position < self.count or position in self.seen:
            return
        self.seen.add(position)
        if self.timeout is None or self.timeout.expired():
            return
        deadline = self.timeout.when()
        renewed = committed_at + _DURABLE_IDLE_SECONDS
        if committed_at < deadline and renewed > max(deadline, delivered_at):
            self.timeout.reschedule(renewed)


def test_durable_drain_extends_only_for_new_in_time_commits():
    drain = _DurableDrain(7)
    state = SimpleNamespace(deadline=8, expired=False)
    drain.timeout = SimpleNamespace(
        when=lambda: state.deadline, expired=lambda: state.expired,
        reschedule=lambda deadline: setattr(state, "deadline", deadline),
    )
    drain.record(0, 8, 8)  # The deadline passed, but the timer's callback has not run.
    assert state.deadline == 8
    drain.record(1, 3, 8.1)  # Commit was on time; callback delivery was late.
    assert state.deadline == 11
    drain.record(1, 9, 9)
    drain.record(-1, 9, 9)
    drain.record(7, 9, 9)
    drain.record(2, 2, 9)  # Out-of-order delivery must not shorten the wait.
    assert state.deadline == 11
    drain.record(3, 10, 19)  # Even the refreshed deadline is already past.
    assert state.deadline == 11
    drain.record(4, 10, 10.1)
    assert state.deadline == 18
    state.expired = True
    drain.record(5, 17, 17)
    assert state.deadline == 18


def test_durable_handoff_17_items_uses_3_actual_ordinary_slots(tmp_path, monkeypatch):
    session = Session(tmp_path)
    session.account = "a"
    # Three real ordinary slots: the fourth is held for a realtime channel.
    session.slots.configure(make_plan((("a", 4, ({"peer_id": 9001, "mode": "realtime"},)),)))
    reserved = session.slots.acquire("a", 4, 9001, file_key=(9001, 2))
    assert reserved is not None
    monkeypatch.setattr(bot_queue, "data_dir", lambda: tmp_path / "bot")
    monkeypatch.setattr(bot_queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=2**40))
    store = ManualQueue(tmp_path / "queue" / "test.sqlite3")
    ticket = session.ticket(*(_msg(i, 1000 + i) for i in range(40, 57)))
    batch = _accepted(store, ticket)
    # Fresh core instance finds the complete consent without contacting Telegram.
    second = ManualQueue(store.path)
    assert second.pending("a") == ((batch.key, "自定义 Bot", 17, 17),)
    assert not second.pending("another")
    assert not session.fetches and not session.transfers
    assert b"unsafe-name" not in store.path.read_bytes() and b"private-caption" not in store.path.read_bytes()

    async def scenario():
        entered = asyncio.Event()
        release = asyncio.Event()
        active = set()
        max_active = 0
        completions = []
        durable = _DurableDrain(len(ticket.selected_items))
        loop = asyncio.get_running_loop()
        complete = second.completed

        def durable_progress(position, committed_at):
            durable.record(position, committed_at, loop.time())

        def record_completion(job, position):
            assert (job.key, job.account) == (batch.key, batch.account)
            complete(job, position)
            loop.call_soon_threadsafe(durable_progress, position, loop.time())

        monkeypatch.setattr(second, "completed", record_completion)

        async def native(media, *, file, progress_callback):
            nonlocal max_active
            active.add(media.document.id)
            max_active = max(max_active, len(active))
            session.transfers.append(media.document.id)
            try:
                if len(active) == 3:
                    entered.set()
                assert session.slots.base_in_use("a") <= 4
                await release.wait()
                Path(file).write_bytes(b"data")
                progress_callback(4, 4)
                return file
            finally:
                active.discard(media.document.id)

        session.download_media = native
        recovered = second.get(batch.key, "a")
        task = asyncio.create_task(run_queued_batch(
            recovered, second, session, session.settings, slots=session.slots, on_saved=completions.append,
        ))
        try:
            await asyncio.wait_for(entered.wait(), 4)
            assert len(active) == 3 and session.slots.base_in_use("a") == 4
            release.set()
            # This is a concurrency/durability check, not a throughput
            # benchmark. Guard a stuck drain, not the aggregate cost of
            # publishing and durably recording 17 files on a shared runner.
            async with asyncio.timeout(_DURABLE_IDLE_SECONDS) as durable.timeout:
                report = await task
        except TimeoutError:
            if durable.timeout is None or not durable.timeout.expired():
                raise
            pytest.fail(
                f"No durable queue progress for {_DURABLE_IDLE_SECONDS}s: {len(durable.positions)}/17 committed, "
                f"{len(session.transfers)}/17 started, {len(active)} transferring.",
                pytrace=False,
            )
        finally:
            durable.timeout = None
            release.set()
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        assert (report.downloaded, report.remaining, max_active) == (17, 0, 3)
        assert sorted(durable.positions) == list(range(17))
        assert len(completions) == 17 and all("[下载完成]" in line for line in completions)
        assert len(set(session.transfers)) == 17

    asyncio.run(scenario())
    assert not second.pending("a")
    session.slots.release(reserved)


def test_legacy_date_is_read_then_frozen_resend_cannot_rename(tmp_path, monkeypatch):
    session = Session(tmp_path)
    session.account = "a"
    monkeypatch.setattr(bot_queue, "data_dir", lambda: tmp_path / "bot")
    monkeypatch.setattr(bot_queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=2**40))
    store = ManualQueue(tmp_path / "tasks.sqlite3")
    fixture_media_id = 7171717171717171717
    first = _msg(8149, fixture_media_id)
    first.date = datetime(2026, 12, 15, 23, 59, 59, tzinfo=timezone.utc)
    payload = bot_queue.pack_ticket(session.ticket(first))
    payload["items"][0][-2] = ""  # A restored old scan never stored message dates.
    hint, = bot_queue.naming_hints(session.ticket(first))
    batch = store.accept(bot_queue.SOURCE_KEY, "a", "Bot", payload, 1, hints=((hint[0], None),))
    assert asyncio.run(run_queued_batch(batch, store, session, session.settings,
                                       slots=session.slots)).downloaded == 1
    expected = session.settings.download_dir / "Bot/777/3-2/videos" / f"20261215_{fixture_media_id}.mp4"
    assert expected.read_bytes() == b"data"
    assert store.pending("a") == ()
    newer = _msg(8181, fixture_media_id)
    newer.date = datetime(2026, 12, 16, 0, 0, 1, tzinfo=timezone.utc)
    # Neither a new display name nor a newer rules file may change the identity.
    resent = session.ticket(newer)
    new_batch = store.accept(bot_queue.SOURCE_KEY, "a", "Renamed",
                             bot_queue.pack_ticket(resent), 1, hints=bot_queue.naming_hints(resent))
    assert new_batch.display == "Renamed"
    assert store.freeze_name(new_batch, 0, f"20261216_{fixture_media_id}") == expected.stem
    report = asyncio.run(run_queued_batch(new_batch, store, session, session.settings, slots=session.slots))
    assert report.skipped == 1 and len(session.transfers) == 1
    assert tuple(expected.parent.glob("*.mp4")) == (expected,)
    assert expected.read_bytes() == b"data" and session.fetches == [first.id]


def test_physical_volume_aliases_share_free_bytes_and_release_on_unwind(tmp_path, monkeypatch):
    from tgdl import manual_queue

    a, alias, other = (tmp_path / name for name in ("a", "alias-a", "other"))
    monkeypatch.setattr(manual_queue, "_volume_free", lambda d: (
        "other" if d == other else "volume-a", manual_queue.MIN_FREE_BYTES + 100))

    async def exercise():
        budget = DestinationBudget()
        async with budget.reserve(a, 60):
            with pytest.raises(DestinationSpaceBusy):
                async with budget.reserve(alias, 41):
                    pass
            async with budget.reserve(other, 100):
                pass
        with pytest.raises(DestinationSpaceBusy):
            async with budget.reserve(a, 51, cache=SimpleNamespace(root=alias)):
                pass
        with pytest.raises(RuntimeError):
            async with budget.reserve(alias, 100):
                raise RuntimeError
        async with budget.reserve(a, 100):
            pass

    asyncio.run(exercise())


def test_zero_ordinary_slots_does_not_touch_realtime_lane(tmp_path, monkeypatch):
    session = Session(tmp_path)
    session.account = "a"
    session.slots.configure(make_plan((("a", 1, ({"peer_id": 9001, "mode": "realtime"},)),)))
    monkeypatch.setattr(bot_queue, "data_dir", lambda: tmp_path / "bot")
    monkeypatch.setattr(bot_queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=2**40))
    store = ManualQueue(tmp_path / "tasks.sqlite3")
    batch = _accepted(store, session.ticket(_msg(100, 700000)))
    report = asyncio.run(run_queued_batch(batch, store, session, session.settings, slots=session.slots))
    assert report.remaining == 1 and "普通下载名额" in report.error and not session.transfers
    assert store.remaining(batch) == (0,)


def test_distinct_source_names_cannot_override_the_first_consent(tmp_path):
    store = ManualQueue(tmp_path / "tasks.sqlite3")
    a = store.accept("bot", "a", "Bot", {}, 1, hints=(("a" * 64, "20261215_11"),))
    # Processing a later, separately approved batch first must not change its name.
    b = store.accept("bot", "a", "Updated alias", {}, 1, hints=(("a" * 64, "20261216_11"),))
    other = store.accept("channel", "a", "Channel", {}, 1, hints=(("a" * 64, "20261216_11"),))
    assert store.freeze_name(b, 0, "20261216_11") == "20261215_11"
    assert store.freeze_name(a, 0, "20261215_11") == "20261215_11"
    assert store.freeze_name(other, 0, "20261216_11") == "20261216_11"


def test_no_guessed_date_for_legacy_first_consent(tmp_path):
    store = ManualQueue(tmp_path / "tasks.sqlite3")
    first = store.accept("bot", "a", "Bot", {}, 1, hints=(("d" * 64, None),))
    later = store.accept("bot", "a", "Bot", {}, 1, hints=(("d" * 64, "20261216_11"),))
    with pytest.raises(OrdinaryPaused, match="旧待办"):
        store.freeze_name(later, 0, "20261216_11")
    assert store.freeze_name(first, 0, "20261215_11") == "20261215_11"
    assert store.freeze_name(later, 0, "20261216_11") == "20261215_11"


def test_durable_concurrent_ssd_measurement_requeues_without_holding_ordinary_slot(tmp_path, monkeypatch):
    from dataclasses import replace
    from threading import Event
    from tgdl import cache_budget, downloader

    session = Session(tmp_path)
    session.account = "a"
    session.settings = replace(session.settings, temp_download_dir=tmp_path / "ssd", chunk_concurrency=2)
    session.slots.configure(make_plan((("a", 4, ({"peer_id": 9001, "mode": "realtime"},)),)))
    realtime = session.slots.acquire("a", 4, 9001, file_key=(9001, 2))
    assert realtime is not None
    monkeypatch.setattr(cache_budget, "_budgets", {})
    monkeypatch.setattr(bot_queue, "data_dir", lambda: tmp_path / "bot")
    monkeypatch.setattr(cache_budget.shutil, "disk_usage", lambda _: SimpleNamespace(free=2**40))
    first_probe, allow_measure = Event(), Event()
    payload = b"x" * (17 * 2**20)
    measure_count = 0
    observed_contention = []
    original = cache_budget._CacheBudget.acquire

    def measure(directory, roots, owned):
        nonlocal measure_count
        measure_count += 1
        first_probe.set()
        assert allow_measure.wait(5)
        return 2**40, 0

    async def acquire(budget, *args, **kwargs):
        try:
            await original(budget, *args, **kwargs)
        except cache_budget.CacheProbeBusy:
            observed_contention.append(budget.active_bytes)
            raise

    monkeypatch.setattr(cache_budget._CacheBudget, "_measure", staticmethod(measure))
    monkeypatch.setattr(cache_budget._CacheBudget, "acquire", acquire)
    async def unexpected_chunks(*args, **kwargs):
        raise AssertionError("the fake chunk transport should handle the bytes")
        yield b""  # Expose Telethon's iter_download capability for native chunk selection.
    session.iter_download = unexpected_chunks
    ticket = session.ticket(*(_msg(i, 1000 + i, size=len(payload)) for i in range(40, 43)))
    store = ManualQueue(tmp_path / "tasks.sqlite3")
    batch = _accepted(store, ticket)
    assert not session.transfers

    async def exercise():
        release_chunks, overlap = asyncio.Event(), asyncio.Event()
        active = set()

        async def chunks(client, document, path, *, before_request, **controls):
            before_request()
            active.add(document.id)
            session.transfers.append(document.id)
            try:
                if len(active) == 3:
                    overlap.set()
                assert path.parent.parent.parent.resolve() == session.settings.temp_download_dir.resolve()
                await release_chunks.wait()
                path.write_bytes(payload)
                return path
            finally:
                active.remove(document.id)

        monkeypatch.setattr(downloader, "download_chunked", chunks)
        task = asyncio.create_task(run_queued_batch(batch, store, session, session.settings, slots=session.slots))
        try:
            assert await asyncio.to_thread(first_probe.wait, 3)
            async def wait_for_probe_contention():
                while not observed_contention:
                    await asyncio.sleep(.01)
            await asyncio.wait_for(wait_for_probe_contention(), 3)
            assert 0 in observed_contention and session.slots.base_in_use("a") == 1 and not session.transfers
            allow_measure.set()
            await asyncio.wait_for(overlap.wait(), 5)
            assert session.slots.base_in_use("a") == 4  # The realtime lane remains separate.
            assert sum(budget.active_bytes for budget in cache_budget._budgets.values()) == 3 * len(payload)
            release_chunks.set()
            report = await asyncio.wait_for(task, 10)
            assert report.downloaded == 3 and report.remaining == 0 and not report.failed
        finally:
            allow_measure.set()
            release_chunks.set()
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(exercise())
    session.slots.release(realtime)
    assert measure_count >= 3 and not store.pending("a")
    assert all(budget.active_bytes == 0 and not budget._waiters for budget in cache_budget._budgets.values())


def test_same_client_identity_change_between_refetch_and_first_request_fails_closed(tmp_path, monkeypatch):
    from contextlib import asynccontextmanager
    from tgdl import downloader

    session = Session(tmp_path)
    session.account = "a"
    session._self_id = session.me
    monkeypatch.setattr(bot_queue, "data_dir", lambda: tmp_path / "bot")
    monkeypatch.setattr(bot_queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=2**40))
    ticket = session.ticket(_msg(801))
    store = ManualQueue(tmp_path / "tasks.sqlite3")
    batch = _accepted(store, ticket)
    original = downloader._owned_staging

    @asynccontextmanager
    async def changed_after_refetch(*args, **kwargs):
        async with original(*args, **kwargs) as staging:
            assert session.fetches
            session._self_id += 1
            yield staging

    monkeypatch.setattr(downloader, "_owned_staging", changed_after_refetch)
    report = asyncio.run(run_queued_batch(batch, store, session, session.settings, slots=session.slots))
    assert not session.transfers and report.remaining == 1 and "身份已变化" in report.error
    assert store.remaining(batch) == (0,) and session.slots.base_in_use("a") == 0
    assert not list(session.settings.download_dir.rglob("*.mp4"))


def test_completion_label_is_frozen_durable_batch_name(tmp_path, monkeypatch):
    import sqlite3
    from contextlib import closing
    session = Session(tmp_path)
    session.account = "a"
    monkeypatch.setattr(bot_queue, "data_dir", lambda: tmp_path / "bot")
    monkeypatch.setattr(bot_queue.shutil, "disk_usage", lambda _: SimpleNamespace(free=2**40))
    store = ManualQueue(tmp_path / "tasks.sqlite3")
    batch = _accepted(store, session.ticket(_msg(81)))
    assert asyncio.run(run_queued_batch(batch, store, session, session.settings,
                                       slots=session.slots)).downloaded == 1
    path, = (tmp_path / "bot/bots/history").glob("downloads-*.sqlite3")
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT source_kind,source_id,source_label FROM download_completion_events").fetchall() == [
            ("bot", session.bot.id, " ".join(batch.display.splitlines()).strip())]

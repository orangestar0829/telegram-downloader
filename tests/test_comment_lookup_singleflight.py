"""Only concurrent initial discussion-group metadata lookups may be shared."""
import asyncio
import threading
from contextlib import closing
from types import SimpleNamespace as NS

import pytest
from telethon.errors import FloodPremiumWaitError, FloodWaitError
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.messages import GetDiscussionMessageRequest, GetRepliesRequest
from telethon.tl.types import PeerChannel

from tests.test_comment_media import GROUP, SOURCE, Server, message, source_row
from tests.test_media_transport import eventually
from tgdl import comment_media as cm
from tgdl.errors import ChannelAccessError
from tgdl.history import DownloadHistory, PendingMedia


class CountingServer(Server):
    """Real TL method objects and resolver validation, controllable offline replies."""

    def __init__(self):
        super().__init__()
        self.entity_calls = []
        self.full_calls = []
        self.release = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.finish_cancel = asyncio.Event()
        self.error = None

    async def get_entity(self, target):
        self.entity_calls.append(target)
        # Return the source even for a wrong canonical ID, so the real
        # resolver itself must reject the mismatch.
        return self.src

    async def __call__(self, request):
        if isinstance(request, GetFullChannelRequest):
            self.full_calls.append(request)
            gate = self.release
            try:
                await gate.wait()
            except asyncio.CancelledError:
                self.cancelled.set()
                await self.finish_cancel.wait()
                raise
            if self.error is not None:
                raise self.error
        return await super().__call__(request)


class Owner:
    def __init__(self, client, account="default"):
        self.client = client
        self._monitor_scan_stop = threading.Event()
        if account == "default":
            self._monitor_active = True
            self.loop = NS(loop=asyncio.get_running_loop())
        else:
            self.account = NS(id=account)
            self.monitoring = True
            self._run_task = asyncio.current_task()

    def scope(self, account="default"):
        return cm.discussion_lookup_scope(self, self.client, account, self._monitor_scan_stop)


def lane(**overrides):
    return {**cm.monitor_rows([source_row()])[1], "source_peer": SOURCE, "peer_id": GROUP, **overrides}


def waiters(scope):
    return sum(flight.waiters for flight in scope.flights.values())


async def lookup(server, item, scope, account="default"):
    return await cm.discussion_group(server, item, lookup_scope=scope, account_id=account)


def test_four_overlapping_real_two_step_metadata_lookups_share_one_and_serial_are_fresh():
    async def run():
        server = CountingServer()
        owner = Owner(server)
        scope = owner.scope()
        assert scope is not None and owner.scope() is scope
        item = lane()
        tasks = [asyncio.create_task(lookup(server, item, scope)) for _ in range(4)]
        await eventually(lambda: waiters(scope) == 4 and len(server.full_calls) == 1)
        assert len(server.entity_calls) == 1
        server.release.set()
        assert await asyncio.gather(*tasks) == [(server.src, GROUP)] * 4
        assert not scope.flights
        for i in range(4):
            server.link = GROUP + i + 1
            assert await lookup(server, item, scope) == (server.src, GROUP + i + 1)
            assert not scope.flights
        assert len(server.entity_calls) == len(server.full_calls) == 5
    asyncio.run(run())


def test_done_before_cleanup_is_fresh_and_old_callback_cannot_remove_new_flight(monkeypatch):
    async def run():
        server = CountingServer()
        owner = Owner(server)
        scope = owner.scope()
        callbacks = []
        forget = scope._finished
        monkeypatch.setattr(scope, "_finished", lambda *args: callbacks.append(args))
        item = lane()
        first = asyncio.create_task(lookup(server, item, scope))
        await eventually(lambda: len(server.full_calls) == 1)
        server.release.set()
        assert await first == (server.src, GROUP)
        key, old = next(iter(scope.flights.items()))
        assert old.task.done() and callbacks == [(key, old)]
        server.release = asyncio.Event()
        server.link = GROUP + 1
        second = asyncio.create_task(lookup(server, item, scope))
        await eventually(lambda: len(server.full_calls) == 2)
        new = scope.flights[key]
        assert new is not old and server.entity_calls == [PeerChannel(SOURCE)] * 2
        forget(*callbacks.pop())
        assert scope.flights[key] is new
        server.release.set()
        assert await second == (server.src, GROUP + 1)
        forget(*callbacks.pop())
        assert not scope.flights
    asyncio.run(run())


def test_scope_key_and_owner_client_account_generation_are_distinct():
    async def run():
        server = CountingServer()
        owner = Owner(server)
        scope = owner.scope()
        other = Owner(server, "other")
        other_scope = other.scope("other")
        item = lane()
        tasks = [asyncio.create_task(lookup(server, item, scope)),
                 asyncio.create_task(lookup(server, lane(comment_parent="@other"), scope)),
                 asyncio.create_task(lookup(server, lane(comments_epoch="new"), scope)),
                 asyncio.create_task(lookup(server, item, other_scope, "other"))]
        await eventually(lambda: len(server.full_calls) == 4)
        # A canonical source mismatch must perform its own resolver and reject.
        with pytest.raises(ChannelAccessError):
            await lookup(server, lane(expected_source=SOURCE+1), scope)
        assert len(server.entity_calls) == 5
        old_generation = owner._monitor_scan_stop
        old_generation.set()
        owner._monitor_scan_stop = threading.Event()
        next_scope = owner.scope()
        assert next_scope is not scope
        next_task = asyncio.create_task(lookup(server, item, next_scope))
        await eventually(lambda: len(server.full_calls) == 5)
        second = CountingServer()
        owner.client = second
        next_client = owner.scope()
        client_task = asyncio.create_task(lookup(second, item, next_client))
        await eventually(lambda: len(second.full_calls) == 1)
        assert next_client is not next_scope
        # An old scope cannot silently join the current client, even with
        # identical item and account. Both go through their real lookups.
        wrong_scope = asyncio.create_task(lookup(second, item, next_scope))
        await eventually(lambda: len(second.full_calls) == 2)
        server.release.set()
        second.release.set()
        assert await asyncio.gather(*tasks, next_task, client_task, wrong_scope) == [(server.src, GROUP)]*5 + [(second.src, GROUP)]*2
        assert not scope.flights and not other_scope.flights and not next_scope.flights and not next_client.flights
    asyncio.run(run())


@pytest.mark.parametrize("item", [lane(expected_source=None), lane(comments_epoch="initial"),
                                  lane(comments_epoch=""), lane(comments_epoch=" initial ")])
def test_unknown_canonical_or_enrollment_always_does_original_lookup(item):
    async def run():
        server = CountingServer()
        owner = Owner(server)
        scope = owner.scope()
        tasks = [asyncio.create_task(lookup(server, item, scope)) for _ in range(4)]
        await eventually(lambda: len(server.full_calls) == 4)
        assert len(server.entity_calls) == 4 and not scope.flights
        server.release.set()
        assert await asyncio.gather(*tasks) == [(server.src, GROUP)]*4
    asyncio.run(run())


def test_distinct_owners_never_share_even_when_all_values_except_owner_match():
    async def run():
        server = CountingServer()
        first, second = Owner(server), Owner(server)
        second._monitor_scan_stop = first._monitor_scan_stop
        a, b = first.scope(), second.scope()
        assert a is not b
        calls = [asyncio.create_task(lookup(server, lane(), scope)) for scope in (a, b)]
        await eventually(lambda: len(server.full_calls) == 2)
        assert waiters(a) == waiters(b) == 1
        server.release.set()
        assert await asyncio.gather(*calls) == [(server.src, GROUP)]*2
    asyncio.run(run())


def test_other_loop_cannot_join_even_with_same_client_account_and_generation():
    async def run():
        # Both loops overlap. Thread-safe events are only synthetic transport
        # barriers; no real Telegram session is used from another loop.
        release = threading.Event()
        second_entered = threading.Event()
        class AcrossLoops(Server):
            def __init__(self):
                super().__init__()
                self.full = 0
            async def __call__(self, req):
                if isinstance(req, GetFullChannelRequest):
                    self.full += 1
                    if self.full == 2:
                        second_entered.set()
                    while not release.is_set():
                        await asyncio.sleep(.001)
                return await super().__call__(req)
        server = AcrossLoops()
        owner = Owner(server)
        scope = owner.scope()
        item = lane()
        first = asyncio.create_task(lookup(server, item, scope))
        await eventually(lambda: server.full == 1)
        def other_loop():
            async def call():
                assert owner.scope() is None  # Actual primary loop differs.
                return await lookup(server, item, scope)
            return asyncio.run(call())
        second = asyncio.create_task(asyncio.to_thread(other_loop))
        try:
            assert await asyncio.to_thread(second_entered.wait, 3)
            assert waiters(scope) == 1
        finally:
            release.set()
        assert await asyncio.gather(first, second) == [(server.src, GROUP)]*2
        assert server.full == 2
    asyncio.run(run())


def test_lookup_input_is_immutable_before_producer_starts():
    async def run():
        server = CountingServer()
        owner = Owner(server)
        scope = owner.scope()
        item = lane()
        task = asyncio.create_task(lookup(server, item, scope))
        # The caller enqueues the shared producer, and this coroutine resumes
        # before it first runs. Mutating the original dict cannot alter it.
        await asyncio.sleep(0)
        assert waiters(scope) == 1 and not server.entity_calls
        item.update(comment_parent="@edited", expected_source=SOURCE+1, comments_epoch="new")
        server.release.set()
        assert await task == (server.src, GROUP)
        assert server.entity_calls == [PeerChannel(SOURCE)]
    asyncio.run(run())


def test_cancel_one_waiter_preserves_other_real_lookup():
    async def run():
        server = CountingServer()
        owner = Owner(server)
        scope = owner.scope()
        tasks = [asyncio.create_task(lookup(server, lane(), scope)) for _ in range(3)]
        await eventually(lambda: waiters(scope) == 3 and len(server.full_calls) == 1)
        tasks[0].cancel()
        with pytest.raises(asyncio.CancelledError):
            await tasks[0]
        assert waiters(scope) == 2 and not server.cancelled.is_set()
        server.release.set()
        assert await asyncio.gather(*tasks[1:]) == [(server.src, GROUP)]*2
        assert len(server.full_calls) == 1 and not scope.flights
    asyncio.run(run())


def test_last_cancel_joins_real_cleanup_and_new_same_key_does_not_reuse_cancelled_result():
    async def run():
        server = CountingServer()
        owner = Owner(server)
        scope = owner.scope()
        a, b = [asyncio.create_task(lookup(server, lane(), scope)) for _ in range(2)]
        await eventually(lambda: waiters(scope) == 2 and len(server.full_calls) == 1)
        a.cancel()
        with pytest.raises(asyncio.CancelledError):
            await a
        b.cancel()
        await asyncio.wait_for(server.cancelled.wait(), 2)
        old, = scope.flights.values()
        assert old.waiters == 0 and old.closing and not old.task.done() and not b.done()
        abandoned = asyncio.create_task(lookup(server, lane(), scope))
        await asyncio.sleep(0)
        abandoned.cancel()
        with pytest.raises(asyncio.CancelledError):
            await abandoned
        c = asyncio.create_task(lookup(server, lane(), scope))
        await asyncio.sleep(0)
        assert len(server.full_calls) == 1 and not c.done()
        b.cancel()  # Repeated cancellation cannot interrupt the producer's actual cleanup.
        await asyncio.sleep(0)
        assert not b.done() and not old.task.done()
        server.finish_cancel.set()
        with pytest.raises(asyncio.CancelledError):
            await b
        await eventually(lambda: len(server.full_calls) == 2)
        assert old.task.done() and old.task.cancelled()
        server.release.set()
        assert await c == (server.src, GROUP)
        assert len(server.entity_calls) == 2 and not scope.flights
    asyncio.run(run())


@pytest.mark.parametrize("kind", [FloodWaitError, FloodPremiumWaitError, ValueError])
def test_real_wait_error_is_shared_as_the_original_object_and_later_lookup_is_fresh(kind):
    async def run():
        server = CountingServer()
        owner = Owner(server)
        scope = owner.scope()
        server.error = error = (kind("original ordinary error") if kind is ValueError
                                else kind(request=None, capture=121))
        tasks = [asyncio.create_task(lookup(server, lane(), scope)) for _ in range(4)]
        await eventually(lambda: waiters(scope) == 4 and len(server.full_calls) == 1)
        server.release.set()
        result = await asyncio.gather(*tasks, return_exceptions=True)
        delay = 60 if kind is ValueError else 121
        assert all(exc is error and cm.scan_retry_delay(exc) == delay for exc in result)
        assert not scope.flights
        server.error = None
        assert await lookup(server, lane(), scope) == (server.src, GROUP)
        assert len(server.entity_calls) == len(server.full_calls) == 2
    asyncio.run(run())


def seed_comment(history, item, account, mid, post):
    route = cm.route_key(item, account, SOURCE)
    state = f"{route}/group/{GROUP}"
    history.commit_comment_page(
        route, post, [PendingMedia(GROUP, mid, "@discussion", "Source", "photo", str(mid))],
        state=state, completed=0, upper=0, offset=0, due=0,
    )


def test_each_waiter_still_reads_its_own_thread_and_reply_and_serial_fails_fresh(tmp_path):
    async def run():
        server = CountingServer()
        server.msgs[30] = message(30, reply=3)
        owner = Owner(server)
        scope = owner.scope()
        item = lane()
        with closing(DownloadHistory(tmp_path / "history.sqlite3")) as db:
            seed_comment(db, item, "default", 6, 888)
            seed_comment(db, item, "default", 30, 889)
            # A mismatching source binding and a changed group still fail
            # independently, even as valid work shares the same lookup.
            tasks = [asyncio.create_task(cm.transfer_comment(server, db, item, "default", GROUP, mid,
                                                              lookup_scope=scope)) for mid in (6, 30)]
            wrong = asyncio.create_task(cm.transfer_comment(server, db, {**item, "source_peer": SOURCE+1},
                                                             "default", GROUP, 6, lookup_scope=scope))
            wrong_group = asyncio.create_task(cm.transfer_comment(server, db, item, "default", GROUP+1, 6,
                                                                   lookup_scope=scope))
            await eventually(lambda: waiters(scope) == 4 and len(server.full_calls) == 1)
            server.release.set()
            result = await asyncio.gather(*tasks, wrong, wrong_group, return_exceptions=True)
            assert [r[1].id for r in result[:2]] == [6, 30]
            assert all(isinstance(r, ValueError) for r in result[2:])
            assert sorted(r.msg_id for r in server.calls if isinstance(r, GetDiscussionMessageRequest)) == [888,889]
            assert sorted(r.msg_id for r in server.calls if isinstance(r, GetRepliesRequest)) == [2,3]
            server.link = GROUP + 1
            with pytest.raises(ValueError, match="关联讨论组已变动"):
                await cm.transfer_comment(server, db, item, "default", GROUP, 6, lookup_scope=scope)
            server.link = None
            with pytest.raises(ValueError, match="没有关联"):
                await cm.transfer_comment(server, db, item, "default", GROUP, 6, lookup_scope=scope)
            for attr in ("left", "min"):
                setattr(server.src, attr, True)
                with pytest.raises(ChannelAccessError):
                    await cm.transfer_comment(server, db, item, "default", GROUP, 6, lookup_scope=scope)
                setattr(server.src, attr, False)
            server.link = GROUP
            server.src.noforwards = True
            assert (await cm.transfer_comment(server, db, item, "default", GROUP, 6, lookup_scope=scope))[1] is None
            assert not scope.flights and len(server.entity_calls) == 6 and len(server.full_calls) == 4
            assert db.pending_count() == 2
    asyncio.run(run())


def test_stop_interrupts_scan_binding_but_not_already_admitted_file(tmp_path, monkeypatch):
    async def run():
        server = CountingServer()
        owner = Owner(server)
        scope = owner.scope()
        item = lane()
        path = tmp_path / "history.sqlite3"
        monkeypatch.setattr(cm, "DownloadHistory", lambda: DownloadHistory(path))
        bound = []
        with closing(DownloadHistory(path)) as db:
            seed_comment(db, item, "default", 6, 888)
            scanner = asyncio.create_task(cm.scan_comments(
                server, item=item, bind=lambda *pair: bound.append(pair), types={"photo"},
                stop_event=owner._monitor_scan_stop, lookup_scope=scope,
            ))
            file = asyncio.create_task(cm.transfer_comment(
                server, db, item, "default", GROUP, 6, lookup_scope=scope,
            ))
            await eventually(lambda: waiters(scope) == 2 and len(server.full_calls) == 1)
            owner._monitor_scan_stop.set()
            assert owner.scope() is None
            server.release.set()
            assert (await scanner).scan_paused and not bound and not server.windows
            assert (await file)[1] is server.msgs[6]
            assert not server.cancelled.is_set() and not scope.flights
            # While the stopped owner drains an admitted file, refresh/
            # rechecking still uses the original full lookup.
            assert (await cm.transfer_comment(server, db, item, "default", GROUP, 6,
                                              lookup_scope=scope))[1] is server.msgs[6]
            assert len(server.full_calls) == 2 and not scope.flights
    asyncio.run(run())


@pytest.mark.parametrize("account_id", ["default", "secondary"])
@pytest.mark.parametrize("recheck", [False, True, None],
                         ids=["reference-refresh", "timeout-recheck", "initial-flood"])
def test_actual_primary_and_secondary_initial_scan_worker_share_but_refresh_is_fresh(
        tmp_path, monkeypatch, account_id, recheck):
    """Real GUI tick/scanner and durable workers; only media bytes are stubbed."""
    from pathlib import Path
    import time
    from tests.test_monitor_worker import create_app
    from tests.test_multi_runtime import create_runtime
    from tgdl import downloader, gui, monitor, multi_runtime
    from tgdl.accounts import AccountRegistry
    from tgdl.config import update_env
    from tgdl.slots import SlotCoordinator
    from telethon.tl.types import Message

    row = source_row(mode="scheduled", types="photo")
    item = lane(types="photo")
    if account_id == "default":
        owner, dbpath = create_app(tmp_path, monkeypatch)
        owner._slots = SlotCoordinator()
        owner._monitored = [row]
        owner._monitor_active = True
        owner._monitor_scan_stop = threading.Event()
        owner._monitor_scan_inflight = False
        owner._monitor_scan_future = None
        owner._monitor_download_future = None
        owner._monitor_worker_retry_at = 0
        owner._monitor_slice_cursor = 0
        owner._monitor_batch_used = {}
        owner._monitor_totals = {}
        owner._monitor_next = {row["target"]: time.time()+3600}
        owner._scheduled_scan_gate = monitor.ScheduledScanGate()
        owner._log = lambda *args: None
        owner._monitor_refresh = lambda: None
    else:
        registry = AccountRegistry(tmp_path)
        owner = create_runtime(registry, account_id, row["target"], True)
        monitor.save_channels([row], registry.monitor_path(account_id))
        update_env({"media_concurrency": "2"}, registry.env_path(account_id))
        owner._next_at[row["target"]] = time.time()+3600
        dbpath = registry.root / "tgdl_download_history.sqlite3"

    monkeypatch.setattr(cm, "DownloadHistory", lambda: DownloadHistory(dbpath))
    monkeypatch.setattr(downloader, "Message", Message)
    monkeypatch.setattr(downloader, "classify_message", lambda _message: "photo")
    monkeypatch.setattr(multi_runtime, "classify_message", lambda _message: "photo")

    async def session(_settings):
        return None
    monkeypatch.setattr(gui, "session_key", session)
    monkeypatch.setattr(multi_runtime, "session_key", session)

    async def scenario(db):
        loop = asyncio.get_running_loop()
        server = CountingServer()
        server.posts.clear()  # One real empty discovery slice; routed pending file is already durable.
        owner.client = server
        owner._comment_bindings = {item["target"]: (SOURCE, GROUP)}
        reference_allowed = asyncio.Event()
        actual_download_started = asyncio.Event()
        media_attempts = []

        async def fake_download(client, msg, folder, base, stats, *, history, peer_id, **kw):
            assert client is server and peer_id == GROUP and msg.id == 6
            assert callable(kw["refresh_message"]) and kw["account_id"] == account_id
            media_attempts.append(msg.id)
            actual_download_started.set()
            await reference_allowed.wait()
            if recheck:
                stats.media_timeout = True
                stats.failed = 1
                return None  # Actual worker performs its original optional fresh lookup.
            refreshed = await kw["refresh_message"]()
            assert refreshed is server.msgs[6]
            path = Path(folder) / "synthetic.jpg"
            assert history.mark_claim_saved(account_id, GROUP, 6, "photo", path, token=kw["claim_token"])
            kw["on_claim_committed"]()
            return path

        monkeypatch.setattr(downloader, "_download_with_retry", fake_download)
        monkeypatch.setattr(multi_runtime, "_download_with_retry", fake_download)
        if account_id == "default":
            # The real GUI tick submits its real scanner to this same loop.
            # Use a headless Tk callback/submit shim; do not launch UI/login or
            # the unrelated always-on realtime supervisor.
            owner.loop = NS(loop=loop, submit=lambda coro: loop.create_task(coro))
            def after(delay, callback):
                if delay == 0:
                    loop.call_soon(callback)
            owner.root = NS(after=after)
            worker = asyncio.create_task(owner._monitor_download_dispatch(2, 0, 1))
            owner._monitor_download_future = worker
            owner._monitor_tick()
            scanner = owner._monitor_scan_future
        else:
            owner._run_task = asyncio.current_task()
            settings = NS(download_dir=tmp_path, temp_download_dir=None, media_speed_kib=0,
                          media_concurrency=2, media_retries=0, chunk_concurrency=1)
            scanner = asyncio.create_task(owner._scan_loop())
            worker = asyncio.create_task(owner._download_loop(settings))

        extra = None
        try:
            def overlap():
                scope = getattr(owner, "_discussion_lookup_scope", None)
                return scope is not None and waiters(scope) == 2 and len(server.full_calls) == 1
            await eventually(overlap, timeout=5)
            scope = owner._discussion_lookup_scope
            assert len(server.entity_calls) == 1
            if recheck is None:
                server.error = error = FloodWaitError(request=None, capture=121)
                started = time.time()
                server.release.set()
                if account_id == "default":
                    with pytest.raises(FloodWaitError) as reported:
                        await asyncio.wait_for(scanner, 5)
                    assert reported.value is error
                def deadline():
                    found = db._connection.execute(
                        "SELECT retry_after FROM account_attempt_backoff "
                        "WHERE account_id=? AND peer_id=? AND message_id=?", (account_id, GROUP, 6)
                    ).fetchone()
                    return found[0] if found else None
                scan_due = owner._monitor_next if account_id == "default" else owner._next_at
                await eventually(lambda: deadline() is not None
                                 and scan_due.get(item["target"], 0) > started+100, timeout=5)
                finished = time.time()
                assert started+121 <= deadline() <= finished+121
                assert started+121 <= scan_due[item["target"]] <= finished+121
                assert not db.contains(GROUP, 6) and db.pending_count() == 1
                assert not media_attempts and not scope.flights
                assert len(server.full_calls) == len(server.entity_calls) == 1
                assert not any(isinstance(r, (GetDiscussionMessageRequest, GetRepliesRequest)) for r in server.calls)
            else:
                server.release.set()
                await asyncio.wait_for(actual_download_started.wait(), 5)
                if account_id == "default":
                    await asyncio.wait_for(scanner, 5)
                else:
                    await eventually(lambda: owner._next_at.get(item["target"], 0)>time.time()+30, timeout=5)
                assert not scope.flights
                assert len(server.full_calls) == 1

                # Start an eligible initial lookup while the real worker is
                # about to perform reference refresh or timeout recheck.
                server.release = asyncio.Event()
                extra = asyncio.create_task(lookup(server, item, scope, account_id))
                await eventually(lambda: len(server.full_calls) == 2 and waiters(scope) == 1, timeout=5)
                reference_allowed.set()
                await eventually(lambda: len(server.full_calls) == 3, timeout=5)
                # The fresh operation did not join the existing one-flight task.
                assert waiters(scope) == 1 and len(server.entity_calls) == 3
                server.release.set()
                assert await extra == (server.src, GROUP)
                if recheck:
                    await eventually(lambda: bool(db._connection.execute(
                        "SELECT rounds FROM media_timeout_retry WHERE peer_id=? AND message_id=?", (GROUP, 6)
                    ).fetchone()), timeout=5)
                    assert db._connection.execute(
                        "SELECT rounds FROM media_timeout_retry WHERE peer_id=? AND message_id=?", (GROUP, 6)
                    ).fetchone() == (1,)
                    assert not db.contains(GROUP, 6) and db.pending_count() == 1
                else:
                    await eventually(lambda: db.contains(GROUP, 6), timeout=5)
                    assert db.pending_count() == 0
                assert media_attempts == [6] and not scope.flights
                assert [r.msg_id for r in server.calls if isinstance(r, GetDiscussionMessageRequest)] == [888, 888]
                assert [r.msg_id for r in server.calls if isinstance(r, GetRepliesRequest)] == [2, 2]
        finally:
            reference_allowed.set()
            server.release.set()
            server.finish_cancel.set()
            if account_id == "default":
                owner._monitor_download_stop.set()
                owner._monitor_scan_stop.set()
            else:
                owner.stop_monitoring()
                owner.stop_event.set()
            pending = [task for task in (scanner, worker, extra) if task is not None]
            try:
                await asyncio.wait_for(asyncio.gather(*pending, return_exceptions=True), 5)
            finally:
                for task in pending:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
        assert not db.active_claims()
        assert owner._slots.base_in_use(account_id) == 0

    with closing(DownloadHistory(dbpath)) as db:
        seed_comment(db, item, account_id, 6, 888)
        asyncio.run(scenario(db))

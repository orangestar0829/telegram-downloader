"""Offline retention regressions: real workers and SQLite, synthetic push age and wire."""
import asyncio
import sqlite3
import threading
import time
from contextlib import asynccontextmanager, closing
from types import SimpleNamespace

import pytest
from telethon import TelegramClient
from telethon import types
from telethon.errors import (
    FileReferenceEmptyError, FileReferenceExpiredError, FileReferenceInvalidError,
    FilerefUpgradeNeededError, FloodWaitError,
)
from telethon.network import MTProtoSender
from telethon.sessions import MemorySession
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.types import Document, DocumentAttributeVideo, MessageMediaDocument, MessageMediaWebPage, PhotoCachedSize, WebPage

from tests.test_realtime_cursor_replay import worker
from tests.test_realtime_lifecycle import (
    ACCOUNT, GROUP, PEER, OfflineTelegram, eventually, payload, post, published_photos,
)
from tests.test_realtime_push_dispatch import LIVE, job
from tests.test_realtime_reconnect_dispatch import coordinator, deliver, listening, reconnect
from tests.test_realtime_terminal_recovery import OfflineAccount
from tgdl import chunked, downloader, multi_runtime, preview_policy, realtime, realtime_runtime as runtime
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.slots import SlotCoordinator, make_plan
from tgdl.temp_cleanup import CACHE_DIR


@pytest.fixture
def history(tmp_path):
    # Use the same ledger the real secondary worker discovers in its account root.
    with closing(DownloadHistory(tmp_path / "tgdl_download_history.sqlite3")) as db:
        yield db


@pytest.fixture
def age(monkeypatch):
    # Do not patch asyncio deadlines, SQLite's clock or cross-test scheduler state.
    frozen = [time.monotonic()]
    clock = SimpleNamespace(monotonic=lambda: frozen[0], time=time.time)
    monkeypatch.setattr(realtime, "time", clock)
    monkeypatch.setattr(runtime, "time", clock)

    def advance(seconds):
        frozen[0] += seconds

    return advance


def media(mid, ref=b"push"):
    entry = post(mid)
    entry.media.photo.file_reference = ref
    return entry


def reference(entry):
    return entry.media.photo.file_reference


class Transport(OfflineTelegram):
    """Only the wire is simulated; bytes use the ordinary on-disk publication path."""
    def __init__(self, error=None):
        super().__init__({})
        self.refs = []
        self.on_wire = lambda: None
        self.session = SimpleNamespace(dc_id=1)
        self._flood_waited_requests = {}
        self._sender = SimpleNamespace(
            _reconnecting=False, _connection=SimpleNamespace(_connected=True),
            _send_loop_handle=object(), _recv_loop_handle=object(),
        )
        self.error = error

    async def download_media(self, message, **kwargs):
        self.on_wire()
        self.refs.append(reference(message))
        if self.error and reference(message) == b"push":
            if self.error is FloodWaitError:
                raise self.error(request=None, capture=600)
            raise self.error(request=None)
        return await super().download_media(message, **kwargs)


def failures(history, owner, mid=5):
    """Read only the state that distinguishes neutral release from failure accounting."""
    key = owner, PEER, mid
    with history._lock:
        db = history._connection
        return (
            db.execute(
                "SELECT misses FROM account_unreadable_media WHERE account_id=? AND peer_id=? AND message_id=?",
                key,
            ).fetchone(),
            db.execute(
                "SELECT retry_after FROM account_attempt_backoff WHERE account_id=? AND peer_id=? AND message_id=?",
                key,
            ).fetchone(),
            db.execute(
                "SELECT rounds FROM media_timeout_retry WHERE peer_id=? AND message_id=?",
                key[1:],
            ).fetchone(),
        )


@asynccontextmanager
async def waiting_worker(tmp_path, monkeypatch, history, client, owner):
    slots = SlotCoordinator()
    slots.configure(make_plan([(owner, 1, [LIVE])], extras={owner: 0}))
    permit = slots.acquire(owner, 1, PEER, file_key=(PEER, 99), realtime_item=LIVE)
    assert permit is not None
    async with worker(tmp_path, monkeypatch, history, client, owner, slots) as ready:
        def release():
            nonlocal permit
            if permit is not None:
                slots.release(permit)
                permit = None
            ready.queued.set()

        try:
            await eventually(lambda: PEER in ready, seconds=8)
            yield ready, release, slots
        finally:
            release()


def block_folder_preparation(monkeypatch, owner):
    """The GUI binds its local import at startup; the secondary uses its alias."""
    entered, resume = asyncio.Event(), asyncio.Event()
    module = downloader if owner == ACCOUNT else multi_runtime
    original = module.monitor_download_folder

    async def paused(*args, **kwargs):
        if not entered.is_set():
            entered.set()
            await resume.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(module, "monitor_download_folder", paused)
    return entered, resume


async def queued(client, ready, mid=5, entry=None):
    await deliver(client, media(mid) if entry is None else entry)
    original = ready.fresh[PEER, mid]
    await asyncio.wait_for(original.durable.wait(), 5)


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize(("seconds", "available"), [(31, False), (299, False), (301, True), (301, False)])
def test_only_a_live_ordinary_claim_can_reuse_a_waiting_same_account_push(
    tmp_path, monkeypatch, history, age, owner, seconds, available,
):
    async def run():
        client = Transport()
        wire_leases = []
        client.on_wire = lambda: wire_leases.append([row[:3] for row in history.active_claims()])
        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, _):
            await queued(client, ready)
            assert history.realtime_cursor(owner, PEER, "live") == 5 and history.pending_count() == 1
            age(seconds)
            assert not ready.candidates() and not history.active_claims() and not client.refs
            if available:
                client.server[5] = media(5, b"lookup")
            release()
            await eventually(
                lambda: history.contains(PEER, 5) or bool(failures(history, owner)[0]),
                seconds=8,
            )
            assert not history.active_claims()
            if seconds < 300:
                assert client.refs == [b"push"] and not client.lookups
            elif not available:
                assert client.lookups == [5] and not client.refs
                assert failures(history, owner) == ((1,), None, None)
                assert [p.message_id for p in history.pending_for_peer(
                    PEER, account_id=owner, realtime=True, now=time.time() + 3700,
                )] == [5]
                assert not published_photos(tmp_path)
                return
            else:
                assert client.refs == [b"lookup"] and client.lookups == [5]
            assert failures(history, owner) == (None, None, None)
            assert wire_leases == [[(PEER, 5, owner)]]
            assert not history.pending_count()
            assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]

    asyncio.run(run())


def admission_for(ready, history, account, peer, mid, token):
    # Also execute this behavioral harness against the pre-feature baseline.
    build = getattr(runtime.ClaimedPushAdmission, "for_claim", None)
    if build is None:
        return runtime.ClaimedPushAdmission(ready)
    return build(ready, history.path, account, (peer, mid), token)


async def lookup_with_claim(client, history, ready, token, *, account=ACCOUNT, mid=5, slots=None):
    return await runtime.resolve_realtime_message(
        client, LIVE, job(mid), ready, slots or coordinator(account), account,
        admission=admission_for(ready, history, account, PEER, mid, token) if token else None,
    )


@pytest.mark.parametrize("case", ["not-durable", "during-revalidate", "old-redelivery", "duplicate-expiry",
                                 "inline-photo", "preview", "capacity", "no-admission",
                                 "different-dc", "unknown-dc", "known-wire-wait", "protected",
                                 "expired-unreadable"])
def test_noneligible_delivery_stays_on_original_metadata_path(history, age, monkeypatch, case):
    async def run():
        client = Transport()
        mid = 6 if case == "duplicate-expiry" else 5
        async with listening(client, history) as ready:
            release = threading.Event()
            entered = asyncio.Event()
            loop = asyncio.get_running_loop()

            def hold(*args, **kwargs):
                loop.call_soon_threadsafe(entered.set)
                assert release.wait(10)
                return commit(*args, **kwargs)

            commit = history.commit_realtime
            try:
                if case == "not-durable":
                    history.start_realtime("other", PEER, "live", 4)
                    history.commit_realtime("other", PEER, "live", 5, [job(5)])
                    monkeypatch.setattr(history, "commit_realtime", hold)
                    await deliver(client, media(5))
                    await asyncio.wait_for(entered.wait(), 5)
                    assert not ready.fresh[PEER, 5].durable.is_set()
                elif case in {"inline-photo", "preview", "different-dc", "protected"}:
                    entry = media(5)
                    if case == "inline-photo":
                        entry.media.photo.sizes = [PhotoCachedSize("x", 10, 10, b"inline")]
                    elif case == "different-dc":
                        entry.media.photo.dc_id = 2
                    elif case == "protected":
                        entry.noforwards = True
                    else:
                        monkeypatch.setattr(preview_policy, "enabled", lambda: False)
                        entry.media = MessageMediaWebPage(
                            WebPage(5, "https://example.invalid", "example.invalid", 0, photo=entry.media.photo),
                        )
                    await deliver(client, entry)
                    await eventually(lambda: history.realtime_cursor(ACCOUNT, PEER, "live") == 5)
                elif case == "during-revalidate":
                    reconnect(client)
                    await deliver(client, media(5))
                    await eventually(lambda: PEER in ready and history.realtime_cursor(ACCOUNT, PEER, "live") == 5)
                else:
                    await queued(client, ready, mid)
                    if case == "old-redelivery":
                        reconnect(client)
                        await deliver(client, media(5, b"redelivery"))
                        await eventually(lambda: PEER in ready)
                    if case == "capacity":
                        for j in range(6, 70):
                            await deliver(client, media(j))
                        await eventually(lambda: history.realtime_cursor(ACCOUNT, PEER, "live") == 69)
                        assert len(ready.fresh) <= 64 and (PEER, 5) not in ready.fresh
                    if case == "duplicate-expiry":
                        # Leave ID 5 missing so a second delivery of ID 6 is not
                        # rejected merely because the SQLite cursor passed it.
                        assert history.realtime_cursor(ACCOUNT, PEER, "live") == 4
                        age(290)
                        await deliver(client, media(6, b"duplicate"))
                age(31)
                if case == "expired-unreadable":
                    # A prior miss that no longer blocks the ordinary queue
                    # still cannot be reset by old cached metadata.
                    past = time.time() - 4000
                    previous = history.try_claim(ACCOUNT, PEER, mid, now=past)
                    assert previous
                    assert history.finish_unreadable_claim(
                        ACCOUNT, PEER, mid, token=previous, now=past,
                    ).misses == 1
                if case == "unknown-dc":
                    client.session.dc_id = 0
                elif case == "known-wire-wait":
                    client._flood_waited_requests[GetFileRequest.CONSTRUCTOR_ID] = time.time() + 600
                client.server[mid] = expected = media(mid, b"lookup")
                token = history.try_claim(ACCOUNT, PEER, mid)
                assert token
                _, message = await lookup_with_claim(
                    client, history, ready, token if case != "no-admission" else None, mid=mid,
                )
                assert message is expected and client.lookups == [mid]
                assert history.release_claim(ACCOUNT, PEER, mid, token=token)
                old_miss = (1,) if case == "expired-unreadable" else None
                assert failures(history, ACCOUNT, mid) == (old_miss, None, None)
            finally:
                release.set()

    asyncio.run(run())


@pytest.mark.parametrize("lock", ["application", "reserved", "exclusive", "exclusive-empty"])
def test_retained_proof_is_read_only_and_a_busy_database_uses_normal_lookup(history, age, lock):
    async def run():
        client = Transport()
        async with listening(client, history) as ready:
            await queued(client, ready)
            age(31)
            if lock != "exclusive-empty":
                client.server[5] = media(5, b"lookup")
            token = history.try_claim(ACCOUNT, PEER, 5)
            assert token
            entered, release, expired = asyncio.Event(), threading.Event(), threading.Event()
            loop = asyncio.get_running_loop()

            def held():
                with history._lock:
                    loop.call_soon_threadsafe(entered.set)
                    if not release.wait(7):
                        expired.set()

            if lock == "application":
                thread = threading.Thread(target=held)
                thread.start()
                try:
                    await asyncio.wait_for(entered.wait(), 5)
                    _, message = await asyncio.wait_for(lookup_with_claim(client, history, ready, token), 4)
                    assert not expired.is_set()
                finally:
                    release.set()
                    await asyncio.to_thread(thread.join, 5)
                assert not thread.is_alive()
            else:
                with closing(sqlite3.connect(history.path)) as other:
                    # RESERVED still permits a real read but not a write.
                    other.execute("BEGIN IMMEDIATE" if lock == "reserved" else "BEGIN EXCLUSIVE")
                    _, message = await asyncio.wait_for(lookup_with_claim(client, history, ready, token), 4)

            if lock == "exclusive-empty":
                assert message is None
            else:
                assert reference(message) == (b"lookup" if lock == "exclusive" else b"push")
            assert client.lookups == ([5] if lock.startswith("exclusive") else [])
            assert history.release_claim(ACCOUNT, PEER, 5, token=token)
            assert failures(history, ACCOUNT) == (None, None, None)

    asyncio.run(run())


@pytest.mark.parametrize("state", ["expired", "replaced", "other-message", "other-peer", "renewed"])
def test_aged_reference_requires_this_exact_live_sqlite_token(history, age, state):
    async def run():
        client = Transport()
        async with listening(client, history) as ready:
            await queued(client, ready)
            age(31)
            peer, mid = (PEER + 1 if state == "other-peer" else PEER), (6 if state == "other-message" else 5)
            if (peer, mid) != (PEER, 5):
                history.start_realtime(ACCOUNT, peer, "live", 4)
                history.commit_realtime(ACCOUNT, peer, "live", mid, [
                    PendingMedia(peer, mid, LIVE["target"], GROUP.title, "photo", str(mid)),
                ])
            old_time = time.time() - 100 if state in {"expired", "replaced"} else None
            token = history.try_claim(ACCOUNT, peer, mid, ttl=90, now=old_time)
            assert token
            new_token = None
            if state == "replaced":
                new_token = history.try_claim(ACCOUNT, peer, mid)
                assert new_token and token != new_token
            client.server[5] = media(5, b"lookup")
            if state == "renewed":
                assert history.renew_claim(ACCOUNT, peer, mid, token=token)
                _, message = await lookup_with_claim(client, history, ready, token)
                assert reference(message) == b"push"
            else:
                with pytest.raises(runtime.RealtimeLookupInvalidated):
                    await lookup_with_claim(client, history, ready, token)
            assert not client.lookups
            assert failures(history, ACCOUNT) == (None, None, None)
            if new_token is not None:
                # A rejected older callback cannot invalidate the successor.
                assert history.owns_claim(ACCOUNT, peer, mid, token=new_token)
                _, message = await lookup_with_claim(client, history, ready, new_token)
                assert reference(message) == b"push"

    asyncio.run(run())


def test_another_accounts_listener_cannot_supply_the_new_lease(history, age):
    async def run():
        client, other_client = Transport(), Transport()
        async with listening(client, history) as ready, listening(other_client, history, "other") as other_ready:
            await queued(client, ready)
            age(31)
            token = history.try_claim("other", PEER, 5)
            assert token
            other_client.server[5] = media(5, b"other")
            # A real token on the same peer and ID does not transfer another
            # account's push across dispatchers, even if a caller passes the wrong one.
            try:
                _, message = await lookup_with_claim(other_client, history, ready, token, account="other")
            except runtime.RealtimeLookupInvalidated:
                pass
            else:
                assert reference(message) == b"other"
            other_client.lookups.clear()
            _, message = await lookup_with_claim(other_client, history, other_ready, token, account="other")
            assert reference(message) == b"other" and other_client.lookups == [5]
            assert history.release_claim("other", PEER, 5, token=token)
            assert failures(history, ACCOUNT) == failures(history, "other") == (None, None, None)

    asyncio.run(run())


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize(
    "error",
    [FileReferenceEmptyError, FileReferenceExpiredError, FileReferenceInvalidError, FilerefUpgradeNeededError,
     FloodWaitError],
)
def test_expired_file_reference_gets_a_fresh_lookup_but_real_floodwait_still_applies(
    tmp_path, monkeypatch, history, age, owner, error,
):
    async def run():
        client = Transport(error)
        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, _):
            await queued(client, ready)
            age(31)
            client.server[5] = media(5, b"lookup")
            started = time.time()
            release()

            if error is FloodWaitError:
                await eventually(lambda: failures(history, owner)[1] or history.contains(PEER, 5), seconds=8)
                missed, backoff, rounds = failures(history, owner)
                assert backoff and backoff[0] >= started + 590
                assert not missed and not rounds and not history.contains(PEER, 5)
                assert client.refs == [b"push"] and not client.lookups
                assert not history.active_claims() and history.pending_count() == 1
                assert failures(history, "other") == (None, None, None)
            else:
                await eventually(lambda: history.contains(PEER, 5) or failures(history, owner)[1], seconds=8)
                assert client.refs == [b"push", b"lookup"] and client.lookups == [5]
                assert not history.active_claims() and not history.pending_count()
                assert failures(history, owner) == (None, None, None)
                assert [p.read_bytes() for p in published_photos(tmp_path)] == [payload(5)]

    asyncio.run(run())


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize("loss", [
    "retention-expiry", "reconnect", "new-transport", "dc-switched", "wire-wait",
    "replace-lease", "remove-after-db-gate",
])
def test_aged_reference_cannot_cross_first_dispatch_after_authority_changes(
    tmp_path, monkeypatch, history, age, owner, loss,
):
    async def run():
        client = Transport()
        if loss == "new-transport":
            client._sender = SimpleNamespace(
                _reconnecting=False, _connection=SimpleNamespace(_connected=True),
                _send_loop_handle=object(), _recv_loop_handle=object(),
            )
        entered, resume = (block_folder_preparation(monkeypatch, owner)
                           if loss != "remove-after-db-gate" else (asyncio.Event(), asyncio.Event()))

        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, slots):
            await queued(client, ready)
            age(299 if loss == "retention-expiry" else 31)
            replace = None
            if loss == "remove-after-db-gate":
                begin = DownloadHistory.begin_media_transfer

                def detach(db, account, peer, mid, **kwargs):
                    allowed = begin(db, account, peer, mid, **kwargs)
                    if allowed and not entered.is_set():
                        # The write-lock phase already completed. Emulate a UI
                        # thread's reconfiguration before the first wire call.
                        slots.configure(make_plan([(owner, 1, [])]))
                        entered.set()
                    return allowed

                monkeypatch.setattr(DownloadHistory, "begin_media_transfer", detach)
            try:
                release()
                await eventually(lambda: entered.is_set() or client.lookups, seconds=8)
                assert entered.is_set(), "The retained reference should have reached local staging, not a reread"
                assert not client.refs and not client.lookups
                if loss == "retention-expiry":
                    age(2)  # Still unstarted, even though it already owns a claim.
                elif loss == "reconnect":
                    reconnect(client)
                    await eventually(lambda: PEER in ready, seconds=8)
                elif loss == "new-transport":
                    client._sender._send_loop_handle = object()
                elif loss == "dc-switched":
                    client.session.dc_id = 2
                elif loss == "wire-wait":
                    client._flood_waited_requests[GetFileRequest.CONSTRUCTOR_ID] = time.time() + 600
                elif loss == "replace-lease":
                    # Same owner/key but different token: a renewal must not be
                    # mistaken for a new lease, or the reverse.
                    moved = history.try_claim(owner, PEER, 5, now=time.time() + 1000)
                    assert moved
                    replace = moved
                if loss != "remove-after-db-gate":
                    client.server[5] = media(5, b"lookup")
                resume.set()
                if loss == "replace-lease":
                    await asyncio.sleep(0)
                    await eventually(lambda: slots.file_available((PEER, 5)), seconds=8)
                    assert history.owns_claim(owner, PEER, 5, token=replace)
                    assert not client.refs and not client.lookups
                elif loss in {"retention-expiry", "reconnect", "new-transport", "dc-switched", "wire-wait"}:
                    if loss == "new-transport":
                        await eventually(lambda: slots.file_available((PEER, 5)) or bool(client.lookups or client.refs),
                                         seconds=8)
                        assert b"push" not in client.refs
                        if not client.lookups:
                            # A valid implementation may quarantine the new
                            # transport until the real reconnect callback lands.
                            reconnect(client)
                    await eventually(lambda: history.contains(PEER, 5), seconds=8)
                    assert client.refs == [b"lookup"] and client.lookups == [5]
                else:
                    await eventually(lambda: not history.active_claims(), seconds=8)
                    assert not client.refs and not client.lookups and history.pending_count() == 1
                assert failures(history, owner) == (None, None, None)
            finally:
                resume.set()

    asyncio.run(run())


def test_an_ingress_during_history_revalidation_never_becomes_a_long_lived_reference(history, age):
    async def run():
        client = Transport()
        async with listening(client, history) as ready:
            client.release_catchup.clear()
            client.server[9] = media(9, b"later")
            reconnect(client)
            await asyncio.wait_for(client.catchup_entered.wait(), 5)
            assert PEER not in ready and ready.service.lookup_context(PEER) is not None
            try:
                # Unlike deferred ingestion before entity resolution, this
                # reaches the push callback with an entity but no readiness.
                await deliver(client, media(5))
                original = ready.fresh[PEER, 5]
                await asyncio.wait_for(original.durable.wait(), 5)
            finally:
                client.release_catchup.set()
            await eventually(lambda: PEER in ready and history.realtime_cursor(ACCOUNT, PEER, "live") == 9)
            age(31)
            assert not ready.candidates()
            client.server[5] = media(5, b"lookup")
            token = history.try_claim(ACCOUNT, PEER, 5)
            assert token
            _, message = await lookup_with_claim(client, history, ready, token)
            assert reference(message) == b"lookup" and client.lookups == [5]
            assert history.release_claim(ACCOUNT, PEER, 5, token=token)

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["photo", "video"])
def test_aged_remote_media_builds_the_original_telethon_file_location(history, age, monkeypatch, kind):
    async def run():
        client = Transport()
        monkeypatch.setitem(LIVE, "types", "photo,video")
        async with listening(client, history) as ready:
            entry = media(5)
            entry.message = "synthetic caption that should not be part of an aged transport"
            if kind == "video":
                entry.media = MessageMediaDocument(video=True, document=Document(
                    105, 17, b"push", entry.date, "video/mp4", len(payload(5)), 1,
                    [DocumentAttributeVideo(1, 15, 16)],
                ))
            await deliver(client, entry)
            await asyncio.wait_for(ready.fresh[PEER, 5].durable.wait(), 5)
            age(31)
            token = history.try_claim(ACCOUNT, PEER, 5)
            assert token
            actual_job, = history.pending_for_target(LIVE["target"], realtime=True)
            _, borrowed = await runtime.resolve_realtime_message(
                client, LIVE, actual_job, ready, coordinator(ACCOUNT), ACCOUNT,
                admission=admission_for(ready, history, ACCOUNT, PEER, 5, token),
            )
            assert borrowed is not None and not client.lookups

            telethon = TelegramClient(MemorySession(), 1, "offline")
            wire = []

            async def file(location, target, **kwargs):
                assert target is bytes and kwargs["file_size"] == len(payload(5))
                wire.append((location.id, location.file_reference, location.thumb_size))
                return payload(5)

            # Exercise actual Telethon type/thumbnail routing, never a sender.
            telethon.download_file = telethon._download_file = file
            assert await telethon.download_media(borrowed, bytes) == payload(5)
            assert wire == ([(105, b"push", "")] if kind == "video" else [(5, b"push", "x")])
            assert history.release_claim(ACCOUNT, PEER, 5, token=token)

    asyncio.run(run())


@pytest.mark.parametrize("change", ["reconnecting", "new-socket", "pending-identity"])
def test_cached_binding_cannot_be_reused_before_reconnect_callback(history, age, change):
    async def run():
        client = Transport()
        client._sender = SimpleNamespace(
            _reconnecting=False, _connection=SimpleNamespace(_connected=True),
            _send_loop_handle=object(), _recv_loop_handle=object(),
        )
        async with listening(client, history) as ready:
            await queued(client, ready)
            age(31)
            # Telethon can detach/replace the reactor before its account-level
            # callback updates 'ready' and advances the application's generation.
            if change == "reconnecting":
                client._sender._reconnecting = True
            elif change == "new-socket":
                client._sender._connection = SimpleNamespace(_connected=True)
                client._sender._send_loop_handle = object()
            else:
                client.monitor_recovery_unverified = lambda: True
            token = history.try_claim(ACCOUNT, PEER, 5)
            assert token
            client.server[5] = media(5, b"lookup")
            try:
                _, message = await lookup_with_claim(client, history, ready, token)
            except runtime.RealtimeLookupInvalidated:
                assert not client.lookups
            else:
                assert reference(message) == b"lookup" and client.lookups == [5]
            assert history.release_claim(ACCOUNT, PEER, 5, token=token)
            assert failures(history, ACCOUNT) == (None, None, None)

    asyncio.run(run())


@pytest.mark.parametrize("change", ["retention-expiry", "generation", "wire-wait"])
def test_aged_proof_is_rechecked_after_the_off_loop_sqlite_read(history, age, monkeypatch, change):
    async def run():
        client = Transport()
        async with listening(client, history) as ready:
            await queued(client, ready)
            age(31)
            token = history.try_claim(ACCOUNT, PEER, 5)
            assert token
            entered, resume = asyncio.Event(), threading.Event()
            loop = asyncio.get_running_loop()
            prove = getattr(DownloadHistory, "retained_realtime_claim", None)

            def pause_return(*args, **kwargs):
                verdict = prove(*args, **kwargs)
                assert verdict is True
                loop.call_soon_threadsafe(entered.set)
                assert resume.wait(10), "Proof read blocked the owner's event loop"
                return verdict

            if prove is not None:
                # This test targets a deliberate change while proof is in
                # flight, not the short independent SQLite BUSY budget.
                monkeypatch.setattr(runtime, "_QUEUED_PROOF_TIMEOUT", 5)
                monkeypatch.setattr(DownloadHistory, "retained_realtime_claim", staticmethod(pause_return))
            client.server[5] = media(5, b"lookup")
            task = asyncio.create_task(lookup_with_claim(client, history, ready, token))
            try:
                await eventually(lambda: entered.is_set() or task.done(), seconds=8)
                assert entered.is_set() and not task.done()
                if change == "retention-expiry":
                    age(270)  # Eligible when SQLite read started; no longer eligible when it returns.
                elif change == "wire-wait":
                    client._flood_waited_requests[GetFileRequest.CONSTRUCTOR_ID] = time.time() + 600
                else:
                    reconnect(client)
                    await eventually(lambda: PEER in ready, seconds=8)
                resume.set()
                if change in {"generation", "wire-wait"}:
                    with pytest.raises(runtime.RealtimeLookupInvalidated):
                        await asyncio.wait_for(task, 5)
                    assert not client.lookups
                    if change == "wire-wait":
                        # This now has no eligible retained hint. Its normal
                        # metadata path remains available to the queue.
                        _, message = await lookup_with_claim(client, history, ready, token)
                        assert reference(message) == b"lookup" and client.lookups == [5]
                else:
                    _, message = await asyncio.wait_for(task, 5)
                    assert reference(message) == b"lookup" and client.lookups == [5]
                assert history.release_claim(ACCOUNT, PEER, 5, token=token)
                assert failures(history, ACCOUNT) == (None, None, None)
            finally:
                resume.set()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
@pytest.mark.parametrize("policy", ["alternate", "cooldown", "unreadable", "sibling-cooldown"])
def test_live_sqlite_policy_after_staging_gates_only_aged_shortcuts(
    tmp_path, monkeypatch, history, age, owner, policy,
):
    async def run():
        entered, resume = block_folder_preparation(monkeypatch, owner)
        release_lookup = asyncio.Event()
        alternate_tokens = []

        class HeldLookup(Transport):
            async def get_messages(self, entity, *, ids):
                assert entity is GROUP
                self.lookups.append(ids)
                await release_lookup.wait()
                return self.server.get(ids)

        def alternate_token():
            with history._lock:
                row = history._connection.execute(
                    "SELECT fallback_token FROM media_timeout_retry WHERE peer_id=? AND message_id=?", (PEER, 5),
                ).fetchone()
                assert row is not None
                return row[0]

        client = HeldLookup()
        if policy == "alternate":
            client.on_wire = lambda: alternate_tokens.append(alternate_token())
        async with waiting_worker(tmp_path, monkeypatch, history, client, owner) as (ready, release, slots):
            await queued(client, ready)
            age(31)
            try:
                client.server[5] = media(5, b"lookup")
                release()
                await eventually(lambda: entered.is_set() or client.lookups, seconds=8)
                assert entered.is_set() and not client.lookups and not client.refs
                if policy == "alternate":
                    history.start_realtime("other", PEER, "live", 4)
                    assert history.record_realtime_failure(
                        "other", PEER, 5, epoch="live", started=time.time(),
                    ).alternate_window
                    assert alternate_token() is None
                elif policy == "unreadable":
                    assert history.record_realtime_failure(
                        owner, PEER, 5, epoch="live", started=time.time(), missing=True,
                    ).misses == 1
                else:
                    history.defer_realtime_push("other" if policy == "sibling-cooldown" else owner, PEER, 5, 600)
                before = failures(history, owner)
                resume.set()

                if policy == "alternate":
                    await eventually(lambda: client.lookups or client.refs, seconds=8)
                    assert client.lookups == [5] and not client.refs and alternate_token() is None
                    # Only the real ordinary reread can now spend this alternate.
                    release_lookup.set()
                    await eventually(lambda: history.contains(PEER, 5), seconds=8)
                    assert client.refs == [b"lookup"] and len(alternate_tokens) == 1 and alternate_tokens[0]
                elif policy == "sibling-cooldown":
                    await eventually(lambda: history.contains(PEER, 5), seconds=8)
                    assert client.refs == [b"push"] and not client.lookups
                else:
                    await eventually(lambda: slots.file_available((PEER, 5)), seconds=8)
                    assert not client.refs and not client.lookups
                    assert not history.active_claims() and history.pending_count() == 1
                    assert failures(history, owner) == before
                    assert not history.pending_for_peer(PEER, account_id=owner, realtime=True)
            finally:
                resume.set()
                release_lookup.set()

    asyncio.run(run())


@pytest.mark.parametrize(("seconds", "kind"), [(25, "photo"), (31, "photo"), (31, "video-chunks")])
def test_same_dc_real_telethon_dispatch_can_send_the_original_media(
    tmp_path, monkeypatch, history, age, seconds, kind,
):
    async def run():
        wire = []
        expected_location = types.InputPhotoFileLocation
        suffix = "jpg"
        entry = media(5)
        if kind == "video-chunks":
            # Lower only the threshold; keep actual window tasks, Telethon
            # iter_download and disk writes to exercise the same chunk path.
            monkeypatch.setattr(chunked, "MIN_CHUNKED_BYTES", 1)
            monkeypatch.setitem(LIVE, "types", "photo,video")
            suffix = "mp4"
            expected_location = types.InputDocumentFileLocation
            entry.media = MessageMediaDocument(video=True, document=Document(
                105, 17, b"push", entry.date, "video/mp4", len(payload(5)), 1,
                [DocumentAttributeVideo(1, 15, 16)],
            ))

        class Native(OfflineAccount):
            download_media = TelegramClient.download_media

            async def push(self, mid):
                for handler, _ in self.list_event_handlers():
                    await handler(SimpleNamespace(message=self.server[mid]))

            def _send(self, request):
                assert isinstance(request, GetFileRequest)
                assert isinstance(request.location, expected_location)
                assert request.offset == 0
                if kind == "video-chunks":
                    assert request.limit == chunked.REQUEST_BYTES
                wire.append((request.location.file_reference, [row[:3] for row in history.active_claims()]))
                response = asyncio.get_running_loop().create_future()
                response.set_result(types.upload.File(types.storage.FileJpeg(), 0, payload(5)))
                return response

            async def connect(self):
                raise AssertionError("The offline harness must not dial Telegram")

            async def _borrow_exported_sender(self, dc_id):
                raise AssertionError("This same-DC transport must not try to export a sender")

        monkeypatch.setattr(MTProtoSender, "send", lambda sender, request, ordered=False: sender._test_owner._send(request))
        client = Native(ACCOUNT)
        client.session.set_dc(1, "192.0.2.1", 443)
        client._sender._send_loop_handle = asyncio.get_running_loop().create_future()
        client._sender._recv_loop_handle = asyncio.get_running_loop().create_future()
        client.server = client.transport.server
        client.handlers = client._event_builders
        client.reconnect_handlers = client._tgdl_reconnect_callbacks
        async with waiting_worker(tmp_path, monkeypatch, history, client, ACCOUNT) as (ready, release, _):
            await queued(client, ready, entry=entry)
            age(seconds)
            release()
            await eventually(lambda: history.contains(PEER, 5) or client.transport.lookups, seconds=8)
            assert not client.transport.lookups
            assert len(wire) == 1 and wire[0][0] == b"push"
            if seconds == 31:
                assert wire[0][1] == [(PEER, 5, ACCOUNT)]
            assert not history.active_claims()
            outputs = [p for p in tmp_path.rglob(f"*.{suffix}") if CACHE_DIR not in p.relative_to(tmp_path).parts]
            assert [p.read_bytes() for p in outputs] == [payload(5)]

    asyncio.run(run())


@pytest.mark.parametrize("readable", [False, True])
def test_aged_message_alone_cannot_adopt_a_same_size_existing_file(
    tmp_path, monkeypatch, history, age, readable,
):
    async def run():
        client = Transport()
        async with waiting_worker(tmp_path, monkeypatch, history, client, ACCOUNT) as (ready, release, _):
            await queued(client, ready)
            pending, = history.pending_for_target(LIVE["target"], realtime=True)
            folder = await downloader.monitor_download_folder(tmp_path / "files", GROUP.title, GROUP)
            folder /= "photos"
            folder.mkdir()
            claimed_path = folder / f"{pending.base}.jpg"
            prior_bytes = b"x" * len(payload(5))
            claimed_path.write_bytes(prior_bytes)
            age(31)
            if readable:
                client.server[5] = media(5, b"lookup")
            release()
            await eventually(
                lambda: history.contains(PEER, 5) or any(failures(history, ACCOUNT)[:2]), seconds=8,
            )
            assert client.lookups == [5] and not client.refs
            assert history.contains(PEER, 5) is readable and not history.active_claims()
            assert failures(history, ACCOUNT) == (None if readable else (1,), None, None)
            assert claimed_path.read_bytes() == prior_bytes

    asyncio.run(run())

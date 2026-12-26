"""An expired reference is renewed once per file; every lane keeps its offset."""
import asyncio
import contextlib
import io
from datetime import datetime, timezone

import pytest
from telethon import errors, types

from tests.test_media_flood_resume import content
from tests.test_parallel_native_cleanup import B, document, flow, offline
from tgdl import downloader, media_reference
from tgdl.client import DiagnosticTelegramClient
from tgdl.media_reference import DocumentReference

PEER = types.PeerChannel(123)


def message(size, reference, *, doc_id=1, mid=5):
    doc = document(size)
    doc.id = doc_id
    doc.file_reference = reference
    msg = types.Message(mid, PEER, date=datetime.now(timezone.utc),
                        media=types.MessageMediaDocument(document=doc))
    msg._input_chat = types.InputPeerChannel(123, 9)
    return msg


class Server:
    """Real iterators and request gate; references die after a block count."""

    def __init__(self, client, data, *, error=errors.FileReferenceExpiredError, lifetime=None):
        self.data = data
        self.error = error
        self.lifetime = lifetime
        self.valid = b"fresh-0"
        self.served = {}
        self.rejected = 0
        self.refetches = []
        self.generation = 0
        client._sender.send = self.send
        client._sender._tgdl_observed = False
        client._tgdl_observe_sender(client._sender)
        client.get_messages = self.get_messages

    def send(self, req, ordered=False):
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        raw = getattr(req, "query", req)
        offset, limit, used = raw.offset, raw.limit, raw.location.file_reference

        def reply():
            if future.done():
                return
            if self.lifetime is not None and sum(self.served.values()) >= self.lifetime * (self.generation + 1):
                self.generation += 1
                self.valid = b"fresh-%d" % self.generation
            if used != self.valid:
                self.rejected += 1
                future.set_exception(self.error(raw))
                return
            self.served[offset] = self.served.get(offset, 0) + 1
            future.set_result(types.upload.File(types.storage.FileUnknown(), 0, self.data[offset:offset+limit]))
        loop.call_later(.003 + .002 * (offset // B % 3), reply)
        return future

    async def get_messages(self, chat, ids=None):
        self.refetches.append((chat, ids))
        await asyncio.sleep(.01)
        return message(len(self.data), self.valid)


async def save(client, msg, tmp_path, *, monitored, retries=0, stats=None, **kwargs):
    with contextlib.redirect_stdout(io.StringIO()):
        return await asyncio.wait_for(downloader._download_with_retry(
            client, msg, tmp_path, "test", stats or downloader.DownloadStats(), skip_existing=False,
            retries=retries, chunk_concurrency=8, monitor_flow=flow(8) if monitored else None, **kwargs), 20)


MODES = pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])


async def drained(client):
    # Sibling requests already on the wire keep their budget until their own
    # real reply; only then may the account's gate be empty again.
    gate = client._tgdl_transport
    async with asyncio.timeout(3):
        while gate._reserved or gate._queue or gate._accepted:
            await asyncio.sleep(.001)


@MODES
@pytest.mark.parametrize("error", media_reference.REFERENCE_ERRORS)
def test_stale_reference_is_refetched_once_for_all_lanes(tmp_path, monitored, error):
    async def run():
        client = offline(DiagnosticTelegramClient)
        data = content(40 * B + 99)
        server = Server(client, data, error=error)
        msg = message(len(data), b"stale")
        saved = await save(client, msg, tmp_path, monitored=monitored)
        assert saved.read_bytes() == data
        assert [(chat.channel_id, mid) for chat, mid in server.refetches] == [(123, 5)]
        assert server.rejected and set(server.served.values()) == {1}
        assert msg.media.document.file_reference == b"fresh-0"
        assert client._tgdl_transport._reserved == 0 and not client._tgdl_transport._queue

    asyncio.run(run())


@MODES
def test_reference_expiring_mid_file_keeps_every_received_block(tmp_path, monitored):
    async def run():
        client = offline(DiagnosticTelegramClient)
        data = content(64 * B)
        server = Server(client, data, lifetime=25)
        saved = await save(client, message(len(data), b"fresh-0"), tmp_path, monitored=monitored)
        assert saved.read_bytes() == data
        assert server.generation == 2 and len(server.refetches) == 2
        # No block was fetched twice: lanes resumed at their own offsets.
        assert sorted(server.served) == [i * B for i in range(64)] and set(server.served.values()) == {1}

    asyncio.run(run())


@MODES
@pytest.mark.parametrize("fate", ["deleted", "edited", "same-reference", "lookup-failed"])
def test_unusable_refetch_reports_the_reference_error_without_a_loop(tmp_path, monitored, fate):
    async def run():
        client = offline(DiagnosticTelegramClient)
        data = content(20 * B)
        server = Server(client, data)
        lookups = []

        async def get_messages(chat, ids=None):
            lookups.append(ids)
            if fate == "lookup-failed":
                raise ConnectionError("offline")
            return {"deleted": None, "edited": message(len(data), b"fresh-0", doc_id=2),
                    "same-reference": message(len(data), b"stale")}[fate]

        client.get_messages = get_messages
        stats = downloader.DownloadStats()
        assert await save(client, message(len(data), b"stale"), tmp_path, monitored=monitored, stats=stats) is None
        assert stats.failed == 1 and not server.served
        assert 1 <= len(lookups) <= 16  # At most one per lane, then the file ends.
        assert not list(tmp_path.rglob("*.mp4"))
        await drained(client)

    asyncio.run(run())


@MODES
def test_server_wait_during_refetch_is_propagated_unchanged(tmp_path, monitored):
    async def run():
        client = offline(DiagnosticTelegramClient)
        data = content(20 * B)
        Server(client, data)
        wait = errors.FloodWaitError(request=None, capture=300)

        async def get_messages(chat, ids=None):
            raise wait

        client.get_messages = get_messages
        with pytest.raises(errors.FloodWaitError) as raised:
            await save(client, message(len(data), b"stale"), tmp_path, monitored=monitored, retries=2)
        assert raised.value is wait

    asyncio.run(run())


@MODES
def test_comment_document_is_renewed_only_through_its_post(tmp_path, monitored):
    async def run():
        client = offline(DiagnosticTelegramClient)
        data = content(20 * B)
        server = Server(client, data)
        calls = []

        async def refresh():
            calls.append(True)
            return message(len(data), b"fresh-0")

        saved = await save(client, message(len(data), b"stale"), tmp_path, monitored=monitored,
                           refresh_message=refresh)
        assert saved.read_bytes() == data and calls == [True] and not server.refetches

    asyncio.run(run())


@MODES
def test_stop_during_refetch_cancels_every_lane(tmp_path, monitored):
    async def run():
        client = offline(DiagnosticTelegramClient)
        data = content(20 * B)
        Server(client, data)
        entered = asyncio.Event()

        async def get_messages(chat, ids=None):
            entered.set()
            await asyncio.Future()

        client.get_messages = get_messages
        task = asyncio.create_task(save(client, message(len(data), b"stale"), tmp_path, monitored=monitored))
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not list(tmp_path.rglob("*.mp4"))
        await drained(client)

    asyncio.run(run())


def test_renewals_are_bounded_and_shared_between_concurrent_lanes():
    async def run():
        doc = document(4 * B)
        doc.file_reference = b"0"
        calls = []

        async def refetch():
            calls.append(True)
            await asyncio.sleep(0)
            fresh = document(4 * B)
            fresh.file_reference = b"%d" % len(calls)
            return fresh

        reference = DocumentReference(doc, refetch)
        error = errors.FileReferenceExpiredError(None)
        await asyncio.gather(*(reference.renew(b"0", error) for _ in range(16)))
        assert calls == [True] and doc.file_reference == b"1"
        for _ in range(media_reference.MAX_RENEWALS - 1):
            await reference.renew(doc.file_reference, error)
        with pytest.raises(errors.FileReferenceExpiredError) as raised:
            await reference.renew(doc.file_reference, error)
        assert raised.value is error and len(calls) == media_reference.MAX_RENEWALS

    asyncio.run(run())


@MODES
def test_unanswered_reference_lookup_times_out_once_for_the_file(tmp_path, monkeypatch, monitored):
    async def run():
        client = offline(DiagnosticTelegramClient)
        data = content(20 * B)
        server = Server(client, data)
        calls = []
        async def get_messages(chat, ids=None):
            calls.append(ids)
            await asyncio.Future()
        client.get_messages = get_messages
        result = await asyncio.wait_for(save(client, message(len(data), b"stale"), tmp_path,
                                             monitored=monitored), 2)
        assert result is None and calls == [5] and not server.served
        assert not list(tmp_path.rglob("*.mp4"))
        await drained(client)
    monkeypatch.setattr(media_reference, "REFERENCE_REFRESH_TIMEOUT", .05)
    asyncio.run(run())


@MODES
def test_reference_refetch_rejects_changed_access_hash(tmp_path, monitored):
    async def run():
        client = offline(DiagnosticTelegramClient)
        data = content(20 * B)
        server = Server(client, data)
        original = message(len(data), b"stale")
        updated = message(len(data), b"fresh-0")
        updated.media.document.access_hash = original.media.document.access_hash + 1
        async def get_messages(chat, ids=None):
            return updated
        client.get_messages = get_messages
        assert await save(client, original, tmp_path, monitored=monitored) is None
        assert original.media.document.file_reference == b"stale" and not server.served
        await drained(client)
    asyncio.run(run())


def test_reference_refresh_guard_runs_on_both_sides_of_lookup():
    async def run():
        doc = document(4 * B)
        doc.file_reference = b"old"
        entered = asyncio.Event()
        resume = asyncio.Event()
        calls = []
        async def refetch():
            entered.set()
            await resume.wait()
            fresh = document(4 * B)
            fresh.file_reference = b"fresh"
            return fresh
        async def guard():
            calls.append(True)
            if len(calls) == 2:
                raise downloader.DownloadLeaseLost("claim no longer current")
        reference = DocumentReference(doc, refetch, guard)
        task = asyncio.create_task(reference.renew(b"old", errors.FileReferenceExpiredError(None)))
        await entered.wait()
        resume.set()
        with pytest.raises(downloader.DownloadLeaseLost):
            await task
        assert len(calls) == 2 and doc.file_reference == b"old"
    asyncio.run(run())


@pytest.mark.parametrize("lose_during_lookup", [False, True])
def test_outer_comment_retry_validates_live_claim_at_lookup_boundaries(tmp_path, monkeypatch, lose_during_lookup):
    from tgdl.history import DownloadHistory
    async def run():
        client = offline(DiagnosticTelegramClient)
        msg = message(4 * B, b"stale")
        peer = -1000000000123
        history = DownloadHistory(tmp_path / "history.sqlite3")
        account = "test-account"
        token = history.try_claim(account, peer, msg.id, manual_link=True)
        assert token
        calls = []
        async def download_one(*args, **kwargs):
            if not lose_during_lookup:
                assert history.release_claim(account, peer, msg.id, token=token)
            raise errors.FileReferenceExpiredError(None)
        async def refetch():
            calls.append(history.owns_claim(account, peer, msg.id, token=token))
            assert history.release_claim(account, peer, msg.id, token=token)
            return message(4 * B, b"fresh-0")
        monkeypatch.setattr(downloader, "_download_one", download_one)
        with pytest.raises(downloader.DownloadLeaseLost):
            await downloader._download_with_retry(client, msg, tmp_path, "test", downloader.DownloadStats(),
                skip_existing=False, retries=0, history=history, peer_id=peer, account_id=account,
                claim_token=token, refresh_message=refetch)
        assert calls == ([True] if lose_during_lookup else [])
        history.close()
    asyncio.run(run())

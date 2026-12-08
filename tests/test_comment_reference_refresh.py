"""Real Telethon download dispatch and file-reference handling, with offline RPCs."""
import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from telethon.errors import ChannelPrivateError, FileReferenceExpiredError, FilerefUpgradeNeededError
from telethon.sessions import MemorySession
from telethon.tl.functions.upload import GetFileRequest
from telethon.tl.types import Document, InputPeerChannel, Message, MessageMediaDocument, PeerChannel

from tgdl import chunked, downloader
from tgdl.client import DiagnosticTelegramClient


def reply(reference):
    date = datetime(2026, 12, 1, tzinfo=timezone.utc)
    doc = Document(88, 2, reference, date, "video/mp4", 5, 1, [])
    msg = Message(7, PeerChannel(22), date=date, message="", media=MessageMediaDocument(document=doc))
    # A resolved discussion peer enables Telethon's implicit refresh for full Messages.
    msg._input_chat = InputPeerChannel(22, 123)
    return msg


def offline_client(monkeypatch, error, calls, *, group_readable):
    client = DiagnosticTelegramClient(MemorySession(), 1, "a" * 32)

    async def rpc(sender, request):
        assert isinstance(request, GetFileRequest)
        ref = request.location.file_reference
        calls.append(ref)
        if ref == b"stale":
            raise error(request)
        return SimpleNamespace(bytes=b"video")

    async def direct_group(chat, ids):
        assert (chat.channel_id, ids) == (22, 7)
        calls.append("direct group")
        if not group_readable:
            raise ChannelPrivateError(request=None)
        return reply(b"fresh")

    monkeypatch.setattr(client, "_call", rpc)
    monkeypatch.setattr(client, "get_messages", direct_group)
    return client


@pytest.mark.parametrize("error", [FileReferenceExpiredError, FilerefUpgradeNeededError])
@pytest.mark.parametrize("fallback", [False, True], ids=["ordinary", "chunk-fallback"])
def test_comment_refreshes_document_through_post_only(monkeypatch, tmp_path, error, fallback):
    calls = []

    async def run():
        client = offline_client(monkeypatch, error, calls, group_readable=False)

        async def refresh():
            calls.append("post thread")
            return reply(b"fresh")

        async def stalled(*args, **kwargs):
            calls.append("chunk fallback")
            raise chunked.ChunkDownloadStalled("offline")

        if fallback:
            monkeypatch.setattr(chunked, "MIN_CHUNKED_BYTES", 1)
            monkeypatch.setattr(downloader, "download_chunked", stalled)
        stats = downloader.DownloadStats()
        saved = await downloader._download_with_retry(
            client, reply(b"stale"), tmp_path, "thread_reply", stats,
            skip_existing=False, retries=0, chunk_concurrency=2 if fallback else 1,
            refresh_message=refresh,
        )
        assert saved == tmp_path / "thread_reply.mp4"
        assert saved.read_bytes() == b"video"
        assert stats.failed == 0

    asyncio.run(run())
    stages = ["chunk fallback"] if fallback else []
    assert calls == [*stages, b"stale", "post thread", *stages, b"fresh"]


def test_ordinary_download_keeps_telethon_message_refresh(monkeypatch, tmp_path):
    calls = []

    async def run():
        client = offline_client(monkeypatch, FileReferenceExpiredError, calls, group_readable=True)
        saved = await downloader._download_with_retry(
            client, reply(b"stale"), tmp_path, "regular", downloader.DownloadStats(),
            skip_existing=False, retries=0,
        )
        assert saved.read_bytes() == b"video"

    asyncio.run(run())
    assert calls == [b"stale", "direct group", b"fresh"]

"""Desktop policy only: real Telegram media envelopes, no credentials or network."""
import asyncio
from contextlib import closing
from datetime import datetime, timezone
from threading import Event
from types import SimpleNamespace as NS

import pytest
from telethon.tl.types import (Document, Message, MessageFwdHeader, MessageMediaDocument,
                               MessageMediaWebPage, MessageReplyHeader, PeerChannel, WebPage)

from tgdl import browser, downloader, parser, preview_policy as policy
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.slots import SlotCoordinator


NOW = datetime(2026, 12, 7, tzinfo=timezone.utc)


def sample(mid, *, preview=False, forwarded=False, quoted=False):
    doc = Document(99, 1, b"ref", NOW, "video/mp4", 4, 1, [])
    media = (MessageMediaWebPage(WebPage(23, "https://example.org", "example.org", 1, document=doc))
             if preview else MessageMediaDocument(document=doc))
    return Message(mid, PeerChannel(333), NOW, "https://example.org", media=media,
                   fwd_from=MessageFwdHeader(NOW, from_id=PeerChannel(444)) if forwarded else None,
                   reply_to=MessageReplyHeader(reply_to_msg_id=5, quote_text="引用") if quoted else None)


@pytest.fixture(autouse=True)
def isolated_policy(monkeypatch):
    monkeypatch.setattr(policy, "_ENABLED", Event())


def test_preferences_restart_failed_save_and_live_admission(tmp_path):
    preview = sample(1, preview=True)
    assert not policy.load(tmp_path)
    assert not policy.skips(preview)
    old = policy.Admission()
    old.begin(preview)
    policy.save(tmp_path, True)
    old.begin(preview)  # retries for the same started transfer aren't cancelled
    with pytest.raises(policy.PreviewFiltered):
        policy.Admission().begin(preview)
    policy._ENABLED.clear()
    assert policy.load(tmp_path)
    with pytest.raises(OSError):
        policy.save(tmp_path / "missing", False)
    assert policy.enabled()
    assert all(not policy.skips(sample(2, **kw)) for kw in ({}, {"forwarded": True}, {"quoted": True}))
    policy.save(tmp_path, False)
    assert not policy.load(tmp_path)


def test_filtered_claim_is_fenced_and_does_not_block_later_explicit_save(tmp_path):
    with closing(DownloadHistory(tmp_path/"history.db")) as h:
        h.enqueue_media([PendingMedia(333, 42, "@source", "source", "video", "42")])
        stale = h.try_claim("A", 333, 42, ttl=1, now=1)
        active = h.try_claim("B", 333, 42)
        assert stale and active
        assert not h.discard_filtered_claim("A", 333, 42, token=stale)
        assert h.pending_count() == 1 and h.owns_claim("B", 333, 42, token=active)
        assert h.discard_filtered_claim("B", 333, 42, token=active)
        assert h.pending_count() == 0 and not h.active_claims()
        assert not h.contains(333, 42) and not h.monitor_file_hold(333, 42)
        assert h.try_claim("A", 333, 42, manual_link=True)


def test_gallery_suppresses_thumbnail_and_rechecks_stale_selection(tmp_path, monkeypatch):
    class Client:
        async def iter_messages(self, entity, **kwargs):
            for m in (sample(1, preview=True), sample(2, forwarded=True)):
                yield m

        async def download_media(self, message, **kwargs):
            assert message.id == 2 and kwargs["file"] is bytes
            return b"thumb"

    async def run():
        client = Client()
        stale, _ = await browser.list_media(client, None, with_thumbs=False)
        policy.save(tmp_path, True)
        listed = await browser.list_media(client, None)
        assert [m.id for m in listed] == [2]
        assert downloader.monitor_media(stale.message, {"video"}) is None
        assert downloader.monitor_media(listed[0].message, {"video"}) is not None

        # The gallery item was selected before the checkbox changed.
        monkeypatch.setattr(browser, "DownloadHistory", lambda: DownloadHistory(tmp_path/"history.db"))
        result = await browser.save_items(client, [stale], download_dir=tmp_path, title="source",
                                          entity=PeerChannel(333), gui_slots=SlotCoordinator())
        assert (result.saved, result.failed, result.skipped) == (0, 0, 1)

    asyncio.run(run())


def test_advanced_parser_keeps_url_captions_and_independent_cli_flags(tmp_path, monkeypatch):
    class Client:
        async def iter_messages(self, entity, **kwargs):
            yield sample(1, preview=True)
            yield sample(2, forwarded=True)

    async def resolve(*_):
        return NS(id=333, title="source")

    monkeypatch.setattr(parser, "resolve_channel", resolve)
    monkeypatch.setattr(parser, "urls_from_message", lambda m: [m.raw_text])
    policy.save(tmp_path, True)
    kwargs = dict(target="source", download_dir=tmp_path, since=None, until=None, limit=None, dry_run=True)
    assert asyncio.run(parser.parse_channel(Client(), **kwargs, account_id="secondary")).previews == 1
    assert asyncio.run(parser.parse_channel(Client(), **kwargs)).previews == 2
    assert asyncio.run(parser.parse_channel(Client(), **kwargs, keep_previews=False)).previews == 0


def test_enabling_filter_during_manual_chunk_preallocation_never_starts_rpc(tmp_path, monkeypatch):
    from tgdl import chunked
    msg = sample(58939, preview=True)
    msg.media.webpage.document.size = chunked.MIN_CHUNKED_BYTES
    prepared = []
    prepare = chunked.prepare_staging_file
    def toggle_during_prepare(output, size):
        prepare(output, size)
        prepared.append(size)
        policy.save(tmp_path, True)
    monkeypatch.setattr(chunked, "prepare_staging_file", toggle_during_prepare)
    def forbidden(*args, **kwargs):
        pytest.fail("media RPC started after preallocation despite enabled skip filter")
    client = NS(iter_download=forbidden, download_media=forbidden)
    stats = downloader.DownloadStats()
    with pytest.raises(policy.PreviewFiltered):
        asyncio.run(downloader._download_with_retry(client, msg, tmp_path/"out", "58939", stats,
                    skip_existing=True, retries=3, chunk_concurrency=2, manual_link=lambda: None))
    assert prepared == [chunked.MIN_CHUNKED_BYTES] and (stats.saved, stats.failed) == (0, 0)
    assert not list(tmp_path.rglob("58939.mp4"))


def test_enabling_filter_while_monitor_lease_is_being_admitted_skips_actual_rpc(tmp_path, monkeypatch):
    key = (333, 58922)
    stats = downloader.DownloadStats()
    ledger = DownloadHistory(tmp_path/"history.db")
    try:
        ledger.enqueue_media([PendingMedia(*key, "@source", "source", "video", "58922")])
        claim = ledger.try_claim("A", *key)
        admit = ledger.begin_media_transfer
        def toggle_while_admitting(*args, **kwargs):
            granted = admit(*args, **kwargs)
            assert granted
            policy.save(tmp_path, True)
            return granted
        monkeypatch.setattr(ledger, "begin_media_transfer", toggle_while_admitting)
        def forbidden(*args, **kwargs):
            pytest.fail("media RPC started after setting changed during lease admission")
        with pytest.raises(policy.PreviewFiltered):
            asyncio.run(downloader._download_one(NS(download_media=forbidden), sample(key[1], preview=True),
                tmp_path/"out", str(key[1]), skip_existing=True, stats=stats, history=ledger,
                peer_id=key[0], account_id="A", claim_token=claim, preview_admission=policy.Admission()))
        assert ledger.discard_filtered_claim("A", *key, token=claim)
        assert not ledger.contains(*key) and not ledger.monitor_file_hold(*key)
        assert stats.saved == stats.failed == 0
    finally:
        ledger.close()

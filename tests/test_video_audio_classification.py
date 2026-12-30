"""Real Telethon metadata and offline push/claimed-file regressions."""
import asyncio
import threading
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

import pytest
from telethon import types as tl
from telethon.extensions import BinaryReader

from tests import test_realtime_cursor_replay as cursor_tests
from tests import test_realtime_reconnect_dispatch as dispatch_tests
from tests.stage_progress import Stage
from tests.test_realtime_lifecycle import ACCOUNT, GROUP, PEER, OfflineTelegram, eventually
from tests.test_realtime_push_dispatch import LIVE
from tgdl import bot_scan, downloader, preview_policy
from tgdl.history import DownloadHistory
from tgdl.slots import SlotCoordinator, make_plan


NOW = datetime(2026, 1, 2, tzinfo=timezone.utc)
VIDEO_LIVE = dict(LIVE, types="video,animation")


def payload(mid):
    return f"synthetic-video-{mid}".encode()


def document(mid, attrs, mime="video/mp4", name="sample.mp4"):
    def attribute(kind):
        return {
            "video": lambda: tl.DocumentAttributeVideo(2, 640, 480),
            "round": lambda: tl.DocumentAttributeVideo(2, 480, 480, round_message=True),
            "audio": lambda: tl.DocumentAttributeAudio(2, voice=False),
            "voice": lambda: tl.DocumentAttributeAudio(2, voice=True),
            "gif": tl.DocumentAttributeAnimated,
            "sticker": lambda: tl.DocumentAttributeSticker("x", tl.InputStickerSetEmpty()),
        }[kind]()
    attributes = [attribute(kind) for kind in attrs]
    if name is not None:
        attributes.append(tl.DocumentAttributeFilename(name))
    return tl.Document(mid, 1, b"fixture", NOW, mime, len(payload(mid)), 1, attributes)


def photo(mid):
    return tl.Photo(mid, 1, b"fixture", NOW, [tl.PhotoSize("x", 10, 10, 24)], 1)


def message(mid, attrs=(), mime="video/mp4", name="sample.mp4", *,
            preview=False, video_flag=False):
    doc = document(mid, attrs, mime, name)
    if preview:
        media = tl.MessageMediaWebPage(tl.WebPage(
            mid, "https://example.invalid/video", "example.invalid/video", 0,
            document=doc, photo=photo(mid + 1000),
        ))
    else:
        media = tl.MessageMediaDocument(document=doc, video=video_flag)
    # Use the actual TL wire round trip, not mocked Message.video/audio flags.
    with BinaryReader(bytes(tl.Message(mid, tl.PeerChannel(PEER), NOW, "", media=media))) as reader:
        return reader.tgread_object()


@pytest.mark.parametrize(("attrs", "mime", "name", "expected"), [
    (("video", "audio"), "video/mp4", "sample.mp4", "video"),
    (("audio", "video"), "video/mp4", "sample.mp4", "video"),
    (("voice", "video"), "video/mp4", "sample.mp4", "video"),
    (("video", "voice"), "application/octet-stream", "sample.mp4", "video"),
    (("round", "audio"), "video/mp4", "sample.mp4", "video"),
    (("video", "gif", "audio"), "video/mp4", "sample.mp4", "video"),
    (("video", "gif"), "video/mp4", "sample.mp4", "video"),
    (("video",), "video/mp4", "sample.mp4", "video"),
    (("gif",), "video/mp4", "sample.mp4", "animation"),
    (("audio", "gif"), "video/mp4", "sample.mp4", "animation"),
    (("sticker", "video", "audio"), "video/mp4", "sample.mp4", None),
    (("audio",), "video/mp4", None, "video"),
    (("audio",), "VIDEO/X-MATROSKA", "sample.mkv", "video"),
    (("audio",), "audio/mpeg", "sample.mp3", None),
    (("audio",), "audio/mpeg", "sample.mp4", None),
    (("audio",), "application/octet-stream", "sample.mp4", None),
    (("audio",), "video/", "sample.mp4", None),
    (("audio",), "video/*", "sample.mp4", None),
    (("audio",), "video/ ", "sample.mp4", None),
    (("audio",), "video/mp4", "sample.jpg", None),
    (("voice",), "video/mp4", "sample.mp4", None),
    (("audio", "voice"), "video/mp4", "sample.mp4", None),
    (("voice", "audio"), "video/mp4", "sample.mp4", None),
    ((), "video/mp4", None, "video"),
    ((), "image/jpeg", "sample.jpg", "photo"),
    ((), "application/pdf", "sample.pdf", None),
])
def test_document_classification(attrs, mime, name, expected):
    msg = message(5, attrs, mime, name)
    if "video" in attrs and "audio" in attrs:
        assert msg.video is msg.audio is msg.document
    assert downloader.classify_message(msg) == expected
    assert downloader.monitor_media(msg, downloader.ALL_TYPES) == (
        (expected, "20260102_5") if expected else None
    )
    assert downloader.monitor_media(msg, {"photo"}) == (
        ("photo", "20260102_5") if expected == "photo" else None
    )


def test_media_video_flag_does_not_override_audio_mime():
    msg = message(5, ("audio",), "audio/mpeg", "renamed.mp4", video_flag=True)
    assert msg.media.video and msg.audio and not msg.video
    assert downloader.classify_message(msg) is None


@pytest.mark.parametrize(("attrs", "mime", "name", "expected"), [
    (("video", "audio"), "video/mp4", "sample.mp4", "video"),
    (("audio",), "video/mp4", None, "video"),
    (("video", "voice"), "video/mp4", "sample.mp4", "video"),
    (("audio",), "audio/mpeg", "sample.mp4", None),
    (("audio",), "video/mp4", "sample.jpg", None),
    ((), "image/jpeg", "sample.jpg", "photo"),
])
def test_preview_document_and_photo_keep_original_target_policy(monkeypatch, attrs, mime, name, expected):
    msg = message(5, attrs, mime, name, preview=True)
    monkeypatch.setattr(preview_policy, "_ENABLED", threading.Event())
    assert downloader.classify_message(msg) == expected
    if expected:
        chosen = downloader.download_target(msg)
        assert chosen is (msg.web_preview.document if expected == "video" else msg.web_preview.photo)
        assert downloader.monitor_media(msg, downloader.ALL_TYPES) == (expected, "20260102_5")
    else:
        assert downloader.monitor_media(msg, downloader.ALL_TYPES) is None
    preview_policy._publish(True)
    assert downloader.monitor_media(msg, downloader.ALL_TYPES) is None


def test_bot_media_accepts_video_without_weakening_archive_validation():
    folder = bot_scan.Folder(1, "synthetic", 3, 1)
    video = bot_scan.item_from_message(folder, message(5, ("audio", "video")))
    assert (video.kind, video.message_id, video.size) == ("video", 5, len(payload(5)))
    assert bot_scan.item_from_message(folder, message(6, ("audio",), "audio/mpeg")) is None
    invalid_archive = message(7, ("video", "audio"), "application/zip", "sample.zip")
    assert bot_scan.item_from_message(folder, invalid_archive) is None
    archive = bot_scan.item_from_message(folder, message(8, (), "application/zip", "sample.zip"))
    assert archive.kind == "archive" and archive.archive_suffix == ".zip"


def test_realtime_push_and_gap_history_ingest_video_once(tmp_path, monkeypatch):
    monkeypatch.setattr(dispatch_tests, "LIVE", VIDEO_LIVE)

    async def run(history):
        client = OfflineTelegram({})
        first = message(5, ("video", "audio"))
        second = message(7, ("audio", "video"))
        async with dispatch_tests.listening(client, history) as ready:
            await dispatch_tests.deliver(client, first)
            push = ready.fresh[PEER, 5]
            assert push.message is first and push.job.kind == "video"
            await asyncio.wait_for(push.durable.wait(), 4)

            # A genuine audio message is observed for cursor continuity, but not a job.
            await dispatch_tests.deliver(client, message(6, ("audio",), "audio/mpeg"))
            sub = ready.service._peers[PEER]
            if sub.flush_task is not None:
                await asyncio.wait_for(sub.flush_task, 4)
            assert (PEER, 6) not in ready.fresh
            assert history.realtime_cursor(ACCOUNT, PEER, "live") == 6

            client.server[7] = second  # The push was missed; only history can see this video.
            await ready.service._read_window(sub, GROUP, 7, sub.generation)
            jobs = history.pending_for_peer(PEER, account_id=ACCOUNT, realtime=True)
            assert sorted((job.message_id, job.kind) for job in jobs) == [(5, "video"), (7, "video")]
            assert history.realtime_cursor(ACCOUNT, PEER, "live") == 7

            await dispatch_tests.deliver(client, first)
            await ready.service._read_window(sub, GROUP, 7, sub.generation)
            assert history.pending_count() == 2
            assert not history.contains(PEER, 5) and not history.active_claims()

    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        asyncio.run(run(history))


@pytest.mark.parametrize("owner", [ACCOUNT, "secondary"])
def test_claimed_video_worker_writes_complete_payload(tmp_path, monkeypatch, owner):
    # Exercise actual GUI and secondary workers, including their fresh metadata
    # read and post-claim classifier. Only the Telegram transport is simulated.
    monkeypatch.setattr(cursor_tests, "LIVE", VIDEO_LIVE)

    async def run(history):
        stages = {mid: tuple(Stage(f"{mid}: {label}") for label in ("start", "write", "publish"))
                  for mid in (5, 7)}
        started = asyncio.Queue()
        commit = DownloadHistory.commit_published

        def observe(ledger, job, account, *args, **kwargs):
            result = commit(ledger, job, account, *args, **kwargs)
            if (ledger.path == history.path and account == owner and job.peer_id == PEER
                    and job.message_id in stages and result[0] == "finished"
                    and result[1] is not None and result[1][1]):
                stages[job.message_id][2].reached()
            return result

        monkeypatch.setattr(DownloadHistory, "commit_published", observe)

        class Client(OfflineTelegram):
            async def download_media(self, msg, *, file, progress_callback):
                assert msg.video is msg.audio is msg.document
                assert Path(file).suffix == ".mp4"
                assert any(row[:3] == (PEER, msg.id, owner) for row in history.active_claims())
                self.downloads.append(msg.id)
                stages[msg.id][0].reached()
                started.put_nowait(msg.id)
                data = payload(msg.id)
                Path(file).write_bytes(data)
                await progress_callback(len(data), len(data))
                stages[msg.id][1].reached()
                return str(file)

        client = Client({
            5: message(5, ("video", "audio")),
            6: message(6, ("audio",), "audio/mpeg"),
            7: message(7, ("audio", "video")),
        })
        slots = SlotCoordinator()
        slots.configure(make_plan([(owner, 1, [VIDEO_LIVE])], extras={owner: 0}))
        permit = slots.acquire(owner, 1, PEER, file_key=(PEER, 99), realtime_item=VIDEO_LIVE)
        assert permit is not None
        async with cursor_tests.worker(tmp_path, monkeypatch, history, client, owner, slots) as ready:
            try:
                await eventually(lambda: PEER in ready)
                jobs = history.pending_for_peer(PEER, account_id=owner, realtime=True)
                assert sorted((job.message_id, job.kind) for job in jobs) == [(5, "video"), (7, "video")]
                assert history.realtime_cursor(owner, PEER, "live") == 7
                assert not ready.fresh and not client.downloads
            finally:
                previous = time.monotonic()
                slots.release(permit)
                ready.queued.set()

            for _ in stages:
                mid = await asyncio.wait_for(started.get(), 4)
                begin, written, published = stages[mid]
                previous = await published.after(await written.after(await begin.after(previous)))
                assert history.contains(PEER, mid)

            # The only configured lane is reserved for this realtime peer,
            # so ordinary availability is intentionally false even when idle.
            await eventually(lambda: slots.base_in_use(owner) == 0
                             and slots.available(owner, 1, PEER, file_key=(PEER, 99)))
            assert sorted(client.downloads) == sorted(client.lookups) == [5, 7]
            assert history.pending_count() == 0 and not history.active_claims()
            assert not history.contains(PEER, 6)
            files = list((tmp_path / "files").rglob("*.mp4"))
            assert len(files) == 2
            assert sorted(p.read_bytes() for p in files) == [payload(5), payload(7)]
            assert all(p.parent.name == "videos" for p in files)

    with closing(DownloadHistory(tmp_path / "tgdl_download_history.sqlite3")) as history:
        asyncio.run(run(history))

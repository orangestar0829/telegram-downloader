"""Drive Telethon 1.46's real media path with fake GetFile responses (no login)."""
import asyncio
import builtins
import threading
from contextlib import closing
from pathlib import Path

import pytest
from telethon import functions, types
from telethon.client import downloads as telethon_downloads
from telethon.utils import stripped_photo_to_jpg
from telethon.sessions import MemorySession

from tgdl import chunked, downloader, media_idle, monitor_flow, temp_cleanup
from tgdl.client import DiagnosticTelegramClient
from tgdl.history import DownloadHistory
from tests.test_download_integrity import BASE, DATE, PEER, message


class OfflineClient(DiagnosticTelegramClient):
    def __init__(self, data):
        super().__init__(MemorySession(), 12345, "offline-app")
        self.data = data
        self.offsets = []

    async def _call(self, sender, request, *args, **kwargs):
        assert isinstance(request, functions.upload.GetFileRequest)
        self.offsets.append(request.offset)
        content = self.data[request.offset:request.offset + request.limit]
        return types.upload.File(types.storage.FileUnknown(), 0, content)


def tl_message(media):
    return types.Message(12, types.PeerChannel(PEER), date=DATE, media=media)


def download(client, target, path, *, monitored=True, **kwargs):
    flow = (monitor_flow.MonitorFlow(
        monitor_flow.MonitorPause(), monitor_flow.SharedSpeedLimiter(), lambda: 1,
    ) if monitored else None)
    return downloader._download_one(
        client, target, path, BASE, monitor_flow=flow,
        skip_existing=True, stats=downloader.DownloadStats(), **kwargs,
    )


def intercept_output(monkeypatch, folder, wrapper):
    # Baseline Telethon opens via builtins; the app's staging worker uses Path.
    def decorate(original):
        def wrapped(file, mode="r", *args, **kwargs):
            handle = original(file, mode, *args, **kwargs)
            if isinstance(file, (str, Path)):
                path = Path(file)
                if mode in {"wb", "r+b"} and path.name.startswith("normal.") and folder in path.parents:
                    return wrapper(handle)
            return handle
        return wrapped

    monkeypatch.setattr(builtins, "open", decorate(builtins.open))
    monkeypatch.setattr(Path, "open", decorate(Path.open))


class HandleWrapper:
    def __init__(self, handle):
        self._handle = handle

    def __getattr__(self, attr):
        return getattr(self._handle, attr)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self._handle.close()


@pytest.mark.parametrize("monitored", [False, True], ids=["manual", "monitor"])
def test_blocked_ordinary_telethon_write_isolated_and_drained_on_cancel(
    tmp_path, monkeypatch, monitored,
):
    slow, fast = tmp_path / "slow", tmp_path / "fast"
    payload = b"nonzero video data"
    entered, release = threading.Event(), threading.Event()

    class SlowWrite(HandleWrapper):
        def write(self, data):
            entered.set()
            assert release.wait(6), "writer stuck"
            return self._handle.write(data)

    intercept_output(monkeypatch, slow, SlowWrite)
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        async def run():
            client = OfflineClient(payload)
            msg = tl_message(message(len(payload)).media)
            a = asyncio.create_task(download(
                client, msg, slow, monitored=monitored, history=history, peer_id=PEER,
            ))
            # If the event loop itself is blocked, only a real thread can release it.
            timer = threading.Timer(4, release.set)
            timer.start()
            try:
                assert await asyncio.to_thread(entered.wait, 2)
                good = await asyncio.wait_for(download(client, msg, fast, monitored=monitored), 2)
                assert good.read_bytes() == payload and not release.is_set(), (
                    "the healthy download needed the stalled writer to return"
                )
                a.cancel()
                await asyncio.sleep(0)
                a.cancel()
                await asyncio.sleep(0.03)
                assert not a.done() and list(slow.rglob(temp_cleanup.MARKER))
            finally:
                timer.cancel()
                release.set()
                result, = await asyncio.gather(a, return_exceptions=True)
            assert isinstance(result, asyncio.CancelledError)
            assert not list(slow.glob("*.mp4")) and not history.contains(PEER, 12)
            assert not list((slow / temp_cleanup.CACHE_DIR).iterdir())

        asyncio.run(run())


@pytest.mark.parametrize("short_cdn", [False, True], ids=["complete", "old-prefix-would-mask-truncation"])
def test_telethon_late_cdn_redirect_discards_original_prefix(tmp_path, monkeypatch, short_cdn):
    # This regression targets the ordinary StreamWriter implementation, not
    # the new size-based selection of the upstream range downloader.
    monkeypatch.setattr(downloader, "chunkable_document", lambda *_: None)
    # Simulate a redirect after the first full GetFile reply. The CDN starts
    # at zero and sends an unrelated prefix in this test to make it visible.
    header = b"A" * (128 * 1024)
    tail = b"B" * 123
    expected = header + tail
    cdn = tail if short_cdn else expected
    paced = []

    async def record_paced(self, amount, *, pause):
        paced.append(amount)

    monkeypatch.setattr(monitor_flow.SharedSpeedLimiter, "consume", record_paced)

    class Redirected(OfflineClient):
        async def _get_cdn_client(self, redirect):
            return self

        async def _call(self, sender, request, *args, **kwargs):
            if isinstance(request, functions.upload.GetCdnFileRequest):
                return types.upload.CdnFile(cdn[request.offset:request.offset + request.limit])
            if request.offset:
                return types.upload.FileCdnRedirect(
                    self.session.dc_id, b"fake-cdn-token", b"k" * 32, b"v" * 32, [],
                )
            # If the old prefix is not dropped, short_cdn gives an apparently
            # valid total length, with the media data from the wrong response.
            assert request.limit == len(header)
            return types.upload.File(types.storage.FileUnknown(), 0, b"Z" * len(header))

    monkeypatch.setattr(telethon_downloads.AES, "decrypt_ige", lambda data, key, iv: data)
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        async def run():
            client = Redirected(expected)
            msg = tl_message(message(len(expected)).media)
            if short_cdn:
                from tgdl.monitor_rpc import MediaTransferFailure
                with pytest.raises(MediaTransferFailure, match="媒体传输字节数不符"):
                    await download(client, msg, tmp_path / "video", history=history, peer_id=PEER)
                assert not history.contains(PEER, 12)
                assert not list((tmp_path / "video").glob("*.mp4"))
                assert paced == [len(header), len(tail)]
            else:
                result = await download(client, msg, tmp_path / "video", history=history, peer_id=PEER)
                assert result.read_bytes() == expected and history.contains(PEER, 12)
                assert paced == [len(header), len(header), len(tail)]

        asyncio.run(run())


@pytest.mark.parametrize("monitored", [False, True], ids=["fixed", "monitor"])
def test_eligible_small_document_handles_cdn_redirect_via_native_fallback(tmp_path, monkeypatch, monitored):
    block = chunked.REQUEST_BYTES
    data = b"A" * block + b"real tail"
    calls = []
    monkeypatch.setattr(telethon_downloads.AES, "decrypt_ige", lambda data, key, iv: data)

    class Redirected(OfflineClient):
        async def _get_cdn_client(self, redirect):
            return self

        async def _call(self, sender, request, *args, **kwargs):
            assert request.limit == block
            calls.append((type(request), request.offset))
            if isinstance(request, functions.upload.GetCdnFileRequest):
                return types.upload.CdnFile(data[request.offset:request.offset + request.limit])
            assert isinstance(request, functions.upload.GetFileRequest)
            if request.offset:
                return types.upload.FileCdnRedirect(self.session.dc_id, b"cdn", b"k"*32, b"v"*32, [])
            return types.upload.File(types.storage.FileUnknown(), 0, b"Z" * block)

    async def run():
        client = Redirected(data)
        msg = tl_message(message(len(data)).media)
        client.session.set_dc(msg.media.document.dc_id, "192.0.2.1", 443)
        logs, events = [], []
        with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
            result = await download(
                client, msg, tmp_path / "video", monitored=monitored, chunk_concurrency=2,
                history=history, peer_id=PEER, on_saved=logs.append,
                on_progress=lambda *event: events.append(event),
            )
            assert result.read_bytes() == data and history.contains(PEER, 12)
            assert len(logs) == 1 and "下载完成" in logs[0]
        assert [(kind, offset) for kind, offset in calls if kind is functions.upload.GetCdnFileRequest] == [
            (functions.upload.GetCdnFileRequest, 0), (functions.upload.GetCdnFileRequest, block),
        ]
        assert sum(kind is functions.upload.GetFileRequest and offset == block for kind, offset in calls) == 2
        assert any(event[4] == "普通下载回退" and event[2] == 0 for event in events)
        assert not list((tmp_path / "video").rglob("data.mp4"))

    asyncio.run(run())


@pytest.mark.parametrize("variant", ["remote", "cached", "stripped"])
def test_direct_telethon_photo_variants_preserve_exact_content(tmp_path, monkeypatch, variant):
    payload = b"test JPEG bytes"
    if variant == "cached":
        size = types.PhotoCachedSize("x", 128, 128, payload)
    elif variant == "stripped":
        payload = b"\x01\x02\x03\xaa\xbb\xcc"
        size = types.PhotoStrippedSize("i", payload)
    else:
        size = types.PhotoSize("x", 128, 128, len(payload))
    photo = types.Photo(1, 1, b"ref", DATE, [size], 1)
    msg = tl_message(types.MessageMediaPhoto(photo=photo))
    expected = stripped_photo_to_jpg(payload) if variant == "stripped" else payload

    class ShortWrite(HandleWrapper):
        def write(self, data):
            return self._handle.write(data[:max(1, len(data) // 2)])

    intercept_output(monkeypatch, tmp_path, ShortWrite)

    async def run():
        client = OfflineClient(payload)
        client.session.set_dc(1, "127.0.0.1", 443)
        saved = await download(client, msg, tmp_path / "photos")
        assert saved.suffix == ".jpg" and saved.read_bytes() == expected

    asyncio.run(run())


@pytest.mark.parametrize("monitored", [False, True], ids=["manual", "monitor"])
def test_ordinary_telethon_chunk_fallback_writes_offloop(tmp_path, monkeypatch, monitored):
    payload = b"test fallback bytes"
    request_on_disk_thread = threading.Event()
    dest = tmp_path / "video"

    class OffloopRequired(HandleWrapper):
        def write(self, data):
            assert threading.current_thread() is not threading.main_thread()
            request_on_disk_thread.set()
            return self._handle.write(data)

    async def fail_chunks(*args, **kwargs):
        raise chunked.ChunkDownloadStalled("offline test")

    intercept_output(monkeypatch, dest, OffloopRequired)
    monkeypatch.setattr(chunked, "MIN_CHUNKED_BYTES", 1)
    monkeypatch.setattr(downloader, "download_chunked", fail_chunks)
    monkeypatch.setattr(downloader, "monitor_download_document", fail_chunks)

    async def run():
        client = OfflineClient(payload)
        msg = tl_message(message(len(payload)).media)
        saved = await download(client, msg, dest, monitored=monitored, chunk_concurrency=2)
        assert saved.read_bytes() == payload and request_on_disk_thread.is_set()

    asyncio.run(run())


def test_monitored_staging_wait_is_not_network_idle_or_paced_until_written(tmp_path, monkeypatch):
    monkeypatch.setattr(downloader, "chunkable_document", lambda *_: None)
    idle_seconds = 0.1
    monkeypatch.setattr(media_idle, "MEDIA_IDLE_SECONDS", idle_seconds)
    step = 128 * 1024
    payload = b"k" * step + b"bounded staging delay"
    entered, release = threading.Event(), threading.Event()
    paced, events = [], []

    class SlowWrite(HandleWrapper):
        def write(self, data):
            entered.set()
            assert release.wait(4)
            return self._handle.write(data)

    async def count_paced(self, amount, *, pause):
        paced.append(amount)

    intercept_output(monkeypatch, tmp_path, SlowWrite)
    monkeypatch.setattr(monitor_flow.SharedSpeedLimiter, "consume", count_paced)

    async def run():
        msg = tl_message(message(len(payload)).media)
        client = OfflineClient(payload)
        task = asyncio.create_task(download(
            client, msg, tmp_path / "video", on_progress=lambda *event: events.append(event),
        ))
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            await asyncio.sleep(idle_seconds * 2)
            assert not paced
            assert client.offsets == [0], "requested more bytes before committing the pending block"
            assert not any(event[2] for event in events), "reported unwritten bytes"
        finally:
            release.set()
            saved = await asyncio.wait_for(task, 2)
        assert saved.read_bytes() == payload and paced == [step, len(payload) - step]

    asyncio.run(run())


def test_incomplete_direct_staging_does_not_publish_or_mark_saved(tmp_path, monkeypatch):
    payload = b"truncated on disk"
    produced = False

    class ShortThenFail(HandleWrapper):
        def write(self, data):
            nonlocal produced
            if produced:
                return 0
            produced = True
            return self._handle.write(data[:3])

    folder = tmp_path / "video"
    intercept_output(monkeypatch, folder, ShortThenFail)
    with closing(DownloadHistory(tmp_path / "history.sqlite3")) as history:
        async def run():
            msg = tl_message(message(len(payload)).media)
            with pytest.raises(OSError, match="Incomplete staging write"):
                await download(OfflineClient(payload), msg, folder, history=history, peer_id=PEER)
            assert produced and not history.contains(PEER, 12)
            assert not list(folder.glob("*.mp4"))
            assert not list((folder / temp_cleanup.CACHE_DIR).iterdir())

        asyncio.run(run())

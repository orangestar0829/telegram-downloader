"""Keep already-downloaded bytes when Windows is retiring the previous owner."""
import asyncio
import errno
import os
from contextlib import closing
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from tgdl import downloader, history, realtime_runtime
from tgdl.history import DownloadHistory, PendingMedia
from tests.test_download_integrity import BASE, COMPLETE, PEER, Client, message


def _denial(code):
    exc = PermissionError(errno.EACCES, "cannot reopen marker")
    if code is not None:
        exc.winerror = code
    return exc


def test_cross_volume_retry_uses_copied_bytes_after_old_marker_disappears(tmp_path, monkeypatch):
    ledger_path, dest = tmp_path / "ledger", tmp_path / "downloads"
    msg, client = message(), Client()
    retired, rejected, link_bytes = [], [], []
    original_open, link = Path.open, os.link

    def retire(marker, identity):
        # Defer independently of the owner. The OS won't let the first open
        # succeed while the first attempt's marker is going away.
        retired.append(marker)
        marker.unlink()

    def marker_open(path, mode="r", *args, **kwargs):
        if mode == "r+b" and retired and path == retired[0] and not rejected:
            rejected.append(path)
            raise _denial(5)
        return original_open(path, mode, *args, **kwargs)

    def reject_first_link(src, dst):
        link_bytes.append(Path(src).read_bytes())
        if len(link_bytes) == 1:
            raise OSError(errno.EXDEV, "mount changed after the volume query")
        assert Path(src).parent.name.startswith("tgdl-publish-")
        return link(src, dst)

    monkeypatch.setattr(history, "defer_marker_removal", retire)
    monkeypatch.setattr(Path, "open", marker_open)
    monkeypatch.setattr(os, "link", reject_first_link)
    monkeypatch.setattr(downloader, "same_volume", AsyncMock(return_value=True))
    with closing(DownloadHistory(ledger_path)) as ledger:
        job = PendingMedia(PEER, msg.id, "test", "test", "video", BASE)
        ledger.enqueue_media([job])
        claim = ledger.try_claim("a", PEER, msg.id)
        result = asyncio.run(downloader._download_one(
            client, msg, dest, BASE, skip_existing=False, stats=downloader.DownloadStats(),
            history=ledger, peer_id=PEER, account_id="a", claim_token=claim,
        ))
        assert result == dest / f"{BASE}.mp4" and result.read_bytes() == COMPLETE
        assert ledger.contains(PEER, msg.id) and ledger.publication_intent(PEER, msg.id) is None
    assert rejected == [retired[0]] and link_bytes == [COMPLETE, COMPLETE] and client.calls == 1


@pytest.mark.parametrize(("system", "code", "count"), [
    ("nt", None, 3),   # CRT EACCES, no native error number
    ("nt", 5, 3),     # delete-pending or a real ACL denial
    ("nt", 32, 3),    # sharing violation
    ("nt", 303, 3),   # ERROR_DELETE_PENDING
    ("nt", 19, 1),    # a concrete non-sharing error wins over errno
    ("posix", None, 1),
])
@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_persistent_or_unrelated_denial_never_means_inactive(
        tmp_path, monkeypatch, system, code, count, asynchronous):
    from types import SimpleNamespace

    with closing(DownloadHistory(tmp_path / "ledger")) as ledger:
        token = "4" * 32
        marker = ledger._publisher_marker(token)
        error, attempts = _denial(code), []
        original_open = Path.open

        def deny(path, *args, **kwargs):
            if path == marker:
                attempts.append(1)
                raise error
            return original_open(path, *args, **kwargs)

        monkeypatch.setattr(Path, "open", deny)
        monkeypatch.setattr(history, "os", SimpleNamespace(name=system))
        monkeypatch.setattr(history, "MARKER_OPEN_DELAYS", (0, 0))
        monkeypatch.setattr(realtime_runtime, "MARKER_OPEN_DELAYS", (0, 0))
        with pytest.raises(PermissionError) as caught:
            if asynchronous:
                asyncio.run(realtime_runtime.publication_is_active(ledger, (token,)))
            else:
                ledger.publication_active((token,), reap=False)
        assert caught.value is error and len(attempts) == count


def test_two_marker_backoffs_leave_probe_capacity_and_recheck_live_owner(tmp_path, monkeypatch):
    from types import SimpleNamespace

    with closing(DownloadHistory(tmp_path / "ledger")) as ledger:
        tokens = "a" * 32, "b" * 32
        denied = {ledger._publisher_marker(token) for token in tokens}
        original_open = Path.open

        def deny_once(path, mode="r", *args, **kwargs):
            if mode == "r+b" and path in denied:
                denied.remove(path)
                raise _denial(5)
            return original_open(path, mode, *args, **kwargs)

        async def run():
            both_waiting, resume = asyncio.Event(), asyncio.Event()
            sleepers = set()

            async def pause(_delay):
                sleepers.add(asyncio.current_task())
                if len(sleepers) == 2:
                    both_waiting.set()
                await resume.wait()

            monkeypatch.setattr(realtime_runtime, "asyncio", SimpleNamespace(sleep=pause))
            with ledger.publication_owner(tokens[0]):  # still live after the temporary open error
                tasks = [asyncio.create_task(realtime_runtime.publication_is_active(ledger, (token,)))
                         for token in tokens]
                try:
                    await asyncio.wait_for(both_waiting.wait(), 2)
                    assert not await asyncio.wait_for(
                        realtime_runtime.publication_is_active(ledger, ("c" * 32,)), 2,
                    )
                finally:
                    resume.set()
                    results = await asyncio.gather(*tasks, return_exceptions=True)
                assert results == [True, False]

        monkeypatch.setattr(Path, "open", deny_once)
        asyncio.run(run())


@pytest.mark.skipif(os.name != "nt", reason="Windows delete-on-close sharing")
def test_native_delete_on_close_retirement_is_rechecked(tmp_path, monkeypatch):
    # The CRT adds DELETE access when O_TEMPORARY is set. Ordinary r+b opens
    # do not share DELETE: they fail until the last real handle is closed.
    with closing(DownloadHistory(tmp_path / "ledger")) as ledger:
        token = "e" * 32
        marker = ledger._publisher_marker(token)
        marker.parent.mkdir()
        marker.write_bytes(b"0")

        async def run():
            loop, first_denial = asyncio.get_running_loop(), asyncio.Event()
            original_open = Path.open

            def observe(path, *args, **kwargs):
                try:
                    return original_open(path, *args, **kwargs)
                except PermissionError:
                    if path == marker:
                        loop.call_soon_threadsafe(first_denial.set)
                    raise

            monkeypatch.setattr(Path, "open", observe)
            with os.fdopen(os.open(marker, os.O_RDWR | os.O_TEMPORARY), "rb"):
                probe = asyncio.create_task(realtime_runtime.publication_is_active(ledger, (token,)))
                try:
                    await asyncio.wait_for(first_denial.wait(), 2)
                except BaseException:
                    probe.cancel()
                    await asyncio.gather(probe, return_exceptions=True)
                    raise
            assert not await asyncio.wait_for(probe, 2) and not marker.exists()

        asyncio.run(run())

"""Volume decisions and the authoritative OS cross-device publication result."""
from unittest.mock import AsyncMock
import asyncio
import errno
import os
import shutil
from contextlib import closing
from pathlib import Path, PureWindowsPath
from types import SimpleNamespace

import pytest

from tgdl import cache_budget, downloader
from tgdl.history import DownloadHistory, PendingMedia
from tests.test_download_integrity import BASE, COMPLETE, PEER, Client, message


def test_windows_drive_letter_is_not_a_volume(monkeypatch):
    # Mounts under one drive letter and different letters aliasing one volume.
    src = PureWindowsPath("C:/Cache/.tgdl-cache/task/data.mp4")
    mounted, alias, unknown = map(PureWindowsPath, ["C:/Media", "D:/Other", "//server/media"])
    ids = {src: "volume-a", mounted: "volume-b", alias: "volume-a"}
    monkeypatch.setattr(downloader, "os", SimpleNamespace(name="nt"))
    monkeypatch.setattr(downloader, "_windows_volume_guid", ids.get, raising=False)
    assert not asyncio.run(downloader.same_volume(src, mounted))
    assert asyncio.run(downloader.same_volume(src, alias))
    assert asyncio.run(downloader.same_volume(src, unknown)) is None
    assert asyncio.run(downloader.same_volume(unknown / "independent-cache/file", unknown)) is None
    # Both identifiers may be unavailable on SMB. This stage is allocated
    # immediately below the target's own controlled cache; don't duplicate it.
    assert asyncio.run(downloader.same_volume(unknown / ".tgdl-cache/task/file", unknown))


@pytest.mark.parametrize("same_hint", [True, None], ids=["stale-hint", "no-volume-id"])
@pytest.mark.parametrize("claimed", [False, True])
def test_ssd_volume_publication_reuses_local_bytes(tmp_path, monkeypatch, claimed, same_hint):
    ssd, target = tmp_path / "Cache", tmp_path / "Media"
    target.mkdir()
    occupied = target / f"{BASE}.mp4"
    occupied.write_bytes(b"other process")
    calls = []
    monkeypatch.setattr(shutil, "disk_usage", lambda _: SimpleNamespace(free=100 * cache_budget.GIB))
    monkeypatch.setattr(downloader, "same_volume", AsyncMock(return_value=same_hint))
    real_link = os.link

    def mounted_link(src, dst):
        if ssd in Path(src).parents:
            calls.append("cross-volume")
            error = OSError(errno.EXDEV, "not the same device")
            error.winerror = 17
            raise error
        return real_link(src, dst)

    monkeypatch.setattr(os, "link", mounted_link)
    real_rename = Path.rename

    def mounted_rename(src, dst):
        if ssd in src.parents:
            error = OSError(errno.EXDEV, "cannot rename across the mounted volume")
            error.winerror = 17
            raise error
        return real_rename(src, dst)

    monkeypatch.setattr(Path, "rename", mounted_rename)
    monkeypatch.setattr(downloader, "chunkable_document", lambda target, _: target.media.document)

    class ChunkClient(Client):
        def iter_download(self):
            raise AssertionError("test uses its offline chunk transport")

    async def offline(client, doc, output, **kwargs):
        calls.append("network")
        output.write_bytes(COMPLETE)
        return output

    monkeypatch.setattr(downloader, "download_chunked", offline)
    with closing(DownloadHistory(tmp_path / "history")) as history:
        msg = message()
        claims, commits = {}, []
        if claimed:
            history.enqueue_media([PendingMedia(PEER, msg.id, "test", "test", "video", BASE)])
            claims = dict(account_id="a", claim_token=history.try_claim("a", PEER, msg.id))
        result = asyncio.run(downloader._download_one(
            ChunkClient(), msg, target, BASE, skip_existing=False, stats=downloader.DownloadStats(),
            history=history, peer_id=PEER, temp_download_dir=ssd, on_saved=commits.append, **claims,
        ))
        assert result == target / f"{BASE}_1.mp4" and result.read_bytes() == COMPLETE
        assert occupied.read_bytes() == b"other process" and history.contains(PEER, msg.id)
        assert calls == (["network", "cross-volume"] if same_hint else ["network"])
        assert len(commits) == 1


@pytest.mark.skipif(os.name != "nt", reason="native Win32 volume API")
def test_win32_volume_guid_for_local_file_and_directory(tmp_path):
    from uuid import UUID
    from tgdl.windows_volume import windows_volume_guid
    probe = tmp_path / "file"
    probe.touch()
    directory = windows_volume_guid(tmp_path)
    if str(tmp_path).startswith("\\\\") and directory is None:
        pytest.skip("network runner temp does not expose a local volume GUID")
    assert directory and directory.startswith("\\\\?\\volume{") and directory.endswith("}\\")
    UUID(directory.split("{")[1].split("}")[0])
    assert windows_volume_guid(probe) == directory


def test_kernel_cross_device_rejection_copies_once(tmp_path, monkeypatch):
    # Most build hosts use one volume and skip this exercise. When checkout
    # and temp differ we can invoke a *real* EXDEV with no mount privileges.
    source = Path(__file__).resolve()
    if source.stat().st_dev == tmp_path.stat().st_dev or os.name == "nt":
        pytest.skip("requires two different POSIX filesystems")
    monkeypatch.setattr(downloader, "same_volume", AsyncMock(return_value=True))
    final = tmp_path / "finished.txt"
    attempts = []

    async def publish(staged):
        attempts.append(staged)
        downloader._publish_noclobber(staged, final)
        return final

    result = asyncio.run(downloader._publish_on_destination(
        source, tmp_path, source.stat().st_size, ".txt", publish,
        require_current=lambda: None, committed=final.exists,
    ))
    assert len(attempts) == 2 and attempts[0] == source and tmp_path in attempts[1].parents
    assert result.read_bytes() == source.read_bytes()


@pytest.mark.parametrize("initial_same,crosses,lost", [
    (True, True, False), (True, True, True), (False, True, False), (False, True, True),
    (None, True, False), (None, False, False),
], ids=["stale", "stale-epoch-change", "known-different", "different-epoch-change",
        "unknown-dfs-crosses-device", "same-share-unknown-no-duplicate"])
def test_fresh_push_checks_final_folder_and_fences_cross_volume_copy(
    tmp_path, monkeypatch, initial_same, crosses, lost,
):
    import time
    from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
    from tgdl.realtime_runtime import FreshPush, transfer_push
    from tgdl.slots import SlotCoordinator, make_plan
    from tests.test_realtime_lifecycle import GROUP, TARGET, OfflineTelegram, payload, post
    from tests.test_realtime_release_regressions import row

    root, db = tmp_path / "media", tmp_path / "ledger"
    checked, copied, fetched, logged = [], [], [], []
    allowed = True
    mid = 99
    peer = GROUP.id
    job = PendingMedia(peer, mid, TARGET, GROUP.title, "photo", "img")

    async def check(source, folder, **kwargs):
        checked.append((source, folder))
        return initial_same

    link = os.link

    def link_across_mount(src, dst):
        if crosses and Path(src).parents[2] == root:
            error = OSError(errno.EXDEV, "not the destination device")
            error.winerror = 17
            raise error
        return link(src, dst)

    copy = downloader._copy_staged_media

    def copy_to_mount(src, dst, stop):
        nonlocal allowed
        copied.append(dst)
        copy(src, dst, stop)
        if lost:
            allowed = False

    monkeypatch.setattr(downloader, "same_volume", check)
    monkeypatch.setattr(os, "link", link_across_mount)
    monkeypatch.setattr(downloader, "_copy_staged_media", copy_to_mount)

    class Offline(OfflineTelegram):
        async def download_media(self, msg, **kwargs):
            fetched.append(msg.id)
            return await super().download_media(msg, **kwargs)

    async def run():
        slots = SlotCoordinator()
        channel = row(peer)
        slots.configure(make_plan([("a", 1, [channel])]))
        current = slots.matches
        monkeypatch.setattr(slots, "matches", lambda *args: allowed and current(*args))
        durable = asyncio.Event()
        durable.set()
        push = FreshPush(channel, job, post(mid), GROUP, 0, time.monotonic(), durable)
        with closing(DownloadHistory(db)) as history:
            history.start_realtime("a", peer, "epoch", mid - 1)
            history.commit_realtime("a", peer, "epoch", mid, [job])
            await transfer_push(push, ready=SimpleNamespace(valid=lambda _: True), slots=slots,
                                client=Offline({}), account="a", path=db, root=root,
                                flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                                on_saved=logged.append, on_progress=lambda *_: None, log=lambda _: None)
            assert history.contains(peer, mid) == (not lost)
        assert fetched == [mid] and len(checked) == 1 and len(copied) == int(crosses)
        source, actual_folder = checked[0]
        assert source.parents[2] == root and actual_folder != root
        if crosses:
            assert copied[0].parents[2] == actual_folder
        outputs = list(root.rglob("img.jpg"))
        assert [item.read_bytes() for item in outputs] == ([] if lost else [payload(mid)])
        assert len(logged) == int(not lost)

    asyncio.run(run())


def test_win32_unsupported_hardlink_then_rename_error_17_is_authoritative(tmp_path, monkeypatch):
    src, dst = tmp_path / "ready", tmp_path / "published"
    src.write_bytes(COMPLETE)

    def unsupported(*args):
        raise OSError(errno.ENOSYS, "destination cannot hardlink")

    def cannot_move(*args):
        error = OSError(errno.EINVAL, "not the same device")
        error.winerror = 17  # The Windows error is enough, even if errno differs.
        raise error

    monkeypatch.setattr(downloader, "os", SimpleNamespace(name="nt", link=unsupported))
    monkeypatch.setattr(Path, "rename", cannot_move)
    with pytest.raises(downloader._CrossVolumePublication):
        downloader._publish_noclobber(src, dst)
    assert not dst.exists() and src.read_bytes() == COMPLETE


def test_other_commit_errors_are_not_treated_as_media_cross_device(tmp_path, monkeypatch):
    src = tmp_path / "complete"
    src.write_bytes(COMPLETE)
    monkeypatch.setattr(downloader, "same_volume", AsyncMock(return_value=True))
    def no_copy(*args):
        pytest.fail("must not retry a history/logging failure as a publication")
    monkeypatch.setattr(downloader, "_copy_staged_media", no_copy)
    final = tmp_path / "finished"

    async def publish(source):
        downloader._publish_noclobber(source, final)
        raise OSError(errno.EXDEV, "history callback failed after publication")

    with pytest.raises(OSError, match="history callback failed"):
        asyncio.run(downloader._publish_on_destination(
            src, tmp_path, len(COMPLETE), "", publish, require_current=lambda: None,
            committed=lambda: False,
        ))
    assert final.read_bytes() == COMPLETE


@pytest.mark.skipif(os.name != "nt", reason="relative Windows filesystem paths")
def test_relative_destination_uses_its_private_stage_on_unknown_volume(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    root = Path("media")
    staged = (root / ".tgdl-cache/task/file").absolute()
    monkeypatch.setattr(downloader, "_windows_volume_guid", lambda _: None)
    assert asyncio.run(downloader.same_volume(staged, root))

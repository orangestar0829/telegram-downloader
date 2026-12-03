"""Only an OS-registered mounted folder can stand in for a configured root."""
import asyncio
import ctypes
import os
import stat
import subprocess
import time
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import pytest
from telethon.tl.types import PeerChannel

from tgdl import downloader, temp_cleanup, windows_volume
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
from tgdl.realtime_runtime import FreshPush, transfer_push
from tgdl.slots import SlotCoordinator, make_plan
from tests.test_realtime_lifecycle import GROUP, TARGET, OfflineTelegram, payload, post
from tests.test_realtime_release_regressions import row


_GUID = "\\\\?\\Volume{7ab1a94e-25aa-4000-8000-8ef7958a35b1}\\"
_MOUNT = 0xA0000003
_SYMLINK = 0xA000000C


def simulate_mounts(monkeypatch, *, tags, registered, has_guid=True):
    """Give callers real local directories and inject just the Windows metadata."""
    lstat = Path.lstat
    native_mount_paths = windows_volume._mount_paths_api
    activity = []

    def tagged(path, *args, **kwargs):
        result = lstat(path, *args, **kwargs)
        if path in tags:
            return SimpleNamespace(st_mode=result.st_mode, st_reparse_tag=tags[path],
                                   st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
        return result

    def per_path_not_allowed(*_):
        pytest.fail("only the precise mount point may be queried, not a containing volume")

    def name_for(entry, buf, capacity):
        assert entry.endswith("\\")
        activity.append(entry)
        if not has_guid:
            return False
        buf.value = _GUID
        return True

    def paths_for(guid, buf, capacity, returned):
        # The background Windows lane cache can query unrelated real GUIDs.
        if guid != _GUID:
            return native_mount_paths()(guid, buf, capacity, returned)
        assert capacity > 0
        paths = "".join(str(path).replace("/", "\\").upper().rstrip("\\") + "\\\0" for path in registered) + "\0"
        buf[:len(paths)] = paths
        ctypes.cast(returned, ctypes.POINTER(windows_volume.wintypes.DWORD))[0] = len(paths)
        return True

    monkeypatch.setattr(Path, "lstat", tagged)
    monkeypatch.setattr(windows_volume, "os", SimpleNamespace(name="nt"), raising=False)
    monkeypatch.setattr(windows_volume, "_volume_api", lambda: (per_path_not_allowed, name_for))
    monkeypatch.setattr(windows_volume, "_mount_paths_api", lambda: paths_for, raising=False)
    return activity


def test_mount_fixture_leaves_unrelated_guids_to_the_native_enumerator(tmp_path, monkeypatch):
    observed = []
    native_mount_paths = windows_volume._mount_paths_api
    unrelated = "unrelated-volume-guid"

    def native_paths(guid, *args):
        if guid == unrelated:
            observed.append(guid)
            return True
        return native_mount_paths()(guid, *args)

    monkeypatch.setattr(windows_volume, "_mount_paths_api", lambda: native_paths)
    simulate_mounts(monkeypatch, tags={tmp_path: _MOUNT}, registered=[tmp_path])
    assert windows_volume.is_registered_windows_mount(tmp_path)
    assert not observed
    assert windows_volume._mount_paths_api()(unrelated, None, 0, None)
    assert observed == [unrelated]


def test_registered_config_root_can_bind_and_reopen(tmp_path, monkeypatch):
    activity = simulate_mounts(monkeypatch, tags={tmp_path: _MOUNT}, registered=[tmp_path])
    entity = PeerChannel(33)
    folder = downloader.peer_download_folder(tmp_path, "Mapped Media", entity)
    assert folder == tmp_path / "Mapped Media" and folder.is_dir()
    assert downloader.peer_download_folder(tmp_path, "New Title", entity, create=False) == folder
    assert activity and all(path == str(tmp_path).replace("/", "\\") + "\\" for path in activity)


@pytest.mark.parametrize("tag,registered,has_guid", [
    (_MOUNT, False, True),   # Same tag and volume GUID are not registration: ordinary directory junction.
    (_MOUNT, True, False),   # No volume proof despite potential registered alias.
    (_SYMLINK, True, True),  # Not the NTFS mounted-folder tag.
])
def test_unproven_mount_or_symlink_cannot_be_used_as_config_root(tmp_path, monkeypatch, tag, registered, has_guid):
    simulate_mounts(monkeypatch, tags={tmp_path: tag}, registered=[tmp_path] if registered else [],
                    has_guid=has_guid)
    with pytest.raises(OSError, match="linked download directory"):
        downloader.peer_download_folder(tmp_path, "Mapped Media", PeerChannel(33))
    assert not list(tmp_path.iterdir())


@pytest.mark.skipif(os.name != "nt", reason="needs a native Windows junction")
@pytest.mark.parametrize("to_volume_root", [False, True], ids=["directory", "volume-root"])
def test_native_windows_junction_is_not_a_registered_mount(tmp_path, to_volume_root):
    target = Path(tmp_path.anchor) if to_volume_root else tmp_path / "ordinary-directory"
    if not to_volume_root:
        target.mkdir()
    link = tmp_path / "junction"
    # /J normally needs no elevation. Only the test-owned local link is
    # created/removed; the target is never modified or recursively cleaned.
    result = subprocess.run(["cmd.exe", "/d", "/c", "mklink", "/J", str(link), str(target)],
                            capture_output=True, timeout=10)
    if result.returncode:
        pytest.skip("runner does not support creating a directory junction")
    try:
        assert link.lstat().st_reparse_tag == _MOUNT
        assert not windows_volume.is_registered_windows_mount(link)
        assert downloader._unsafe_download_root(link)
    finally:
        link.rmdir()


@pytest.mark.parametrize("managed", ["index", "channel", "photos", "videos", "parsed", "cache"])
def test_reparse_exception_never_applies_to_managed_children(tmp_path, monkeypatch, managed):
    entity = PeerChannel(33)
    folder = downloader.peer_download_folder(tmp_path, "Mapped Media", entity)
    if managed == "index":
        target = tmp_path / downloader._FOLDER_INDEX
    elif managed == "channel":
        target = folder
    elif managed == "cache":
        target = temp_cleanup.temporary_root(tmp_path, create=True)
    else:
        target = folder / managed
        target.mkdir()
    activity = simulate_mounts(monkeypatch, tags={tmp_path: _MOUNT, target: _MOUNT},
                               registered=[tmp_path, target])
    if managed == "cache":
        with pytest.raises(OSError, match="Unsafe download cache directory"):
            temp_cleanup.temporary_root(tmp_path, create=True)
    else:
        with pytest.raises(OSError, match="linked download"):
            downloader.peer_download_folder(tmp_path, "New Title", entity)
    assert all(path == str(tmp_path).replace("/", "\\") + "\\" for path in activity)


def test_fresh_push_stages_and_publishes_in_registered_config_root(tmp_path, monkeypatch):
    root, db = tmp_path / "mounted", tmp_path / "ledger"
    root.mkdir()
    simulate_mounts(monkeypatch, tags={root: _MOUNT}, registered=[root])
    # Separate from admission, Windows compares the staged and final volume.
    monkeypatch.setattr(downloader, "_windows_volume_guid", lambda _: _GUID)
    peer, mid = GROUP.id, 99
    job = PendingMedia(peer, mid, TARGET, GROUP.title, "photo", "img")
    saved, logs = [], []

    async def run():
        slots = SlotCoordinator()
        channel = row(peer)
        slots.configure(make_plan([("a", 1, [channel])]))
        durable = asyncio.Event()
        durable.set()
        push = FreshPush(channel, job, post(mid), GROUP, 0, time.monotonic(), durable)
        with closing(DownloadHistory(db)) as history:
            history.start_realtime("a", peer, "epoch", mid - 1)
            history.commit_realtime("a", peer, "epoch", mid, [job])
            await transfer_push(
                push, ready=SimpleNamespace(valid=lambda _: True), slots=slots,
                client=OfflineTelegram({}), account="a", path=db, root=root,
                flow=MonitorFlow(MonitorPause(), SharedSpeedLimiter(), lambda: 1),
                on_saved=saved.append, on_progress=lambda *_: None, log=logs.append,
            )
            assert history.contains(peer, mid)
        outputs = [path for path in root.rglob("img.jpg") if temp_cleanup.CACHE_DIR not in path.parts]
        assert [file.read_bytes() for file in outputs] == [payload(mid)]
        assert len(saved) == 1

    asyncio.run(run())


@pytest.mark.parametrize("registered", [True, False], ids=["mounted-folder", "junction"])
def test_cleanup_respects_config_root_and_owned_child_boundaries(tmp_path, monkeypatch, registered):
    root = tmp_path / "configured"
    channel = root / "channel"

    def stage(parent, name):
        folder = temp_cleanup.temporary_root(parent, create=True) / f"tgdl-{name}"
        folder.mkdir()
        (folder / "data.mp4").write_bytes(b"staged")
        return folder

    root_stage = stage(root, "global")
    media_stage = stage(channel / "photos", "media")
    active = stage(channel / "photos", "active")
    untrusted = stage(channel / "videos", "off-limits")
    for folder in (root_stage, media_stage, untrusted):
        with temp_cleanup.own_temporary(folder):
            pass
    # Even registered nested volumes are not eligible as app-managed children.
    simulate_mounts(monkeypatch, tags={root: _MOUNT, channel / "videos": _MOUNT},
                    registered=[root, channel / "videos"] if registered else [channel / "videos"])
    with temp_cleanup.own_temporary(active):
        result = temp_cleanup.inspect_cleanup(None, root, include_old_layout=False)
        assert active.is_dir() and untrusted.is_dir() and not result.failed
        assert (result.deleted, result.active) == ((2, 1) if registered else (0, 0))
        assert [folder.exists() for folder in (root_stage, media_stage)] == [not registered] * 2

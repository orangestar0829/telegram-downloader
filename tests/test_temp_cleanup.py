"""Crash-recovery cleanup and live-lock safety tests."""
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from tgdl.single_instance import AlreadyRunning, gui_instance_guard
from tgdl.temp_cleanup import MARKER, inspect_cleanup, is_link_or_reparse_point, own_temporary


def test_crashed_ssd_download_is_cleaned_and_regular_file_preserved(tmp_path):
    ssd = tmp_path / "ssd"
    ssd.mkdir()
    orphan = ssd / "tgdl-dead"
    orphan.mkdir()
    with own_temporary(orphan):
        (orphan / "data.mp4").write_bytes(b"a" * 120)
    safe = ssd / "finished.mp4"
    safe.write_bytes(b"keep")
    result = inspect_cleanup(ssd, None)
    assert result.deleted == 1
    assert result.bytes_freed >= 120
    assert not orphan.exists()
    assert safe.read_bytes() == b"keep"


def test_active_transfer_cannot_be_cleaned(tmp_path):
    ssd = tmp_path / "ssd"
    ssd.mkdir()
    active = ssd / "tgdl-active"
    active.mkdir()
    with own_temporary(active):
        (active / "data.mp4").write_bytes(b"transferring")
        result = inspect_cleanup(ssd, None)
        assert result.active == 1
        assert result.deleted == 0
        assert (active / "data.mp4").exists()
    result = inspect_cleanup(ssd, None)
    assert result.deleted == 1
    assert not active.exists()


def test_hdd_publish_directory_cleanup_and_no_final_deletion(tmp_path):
    root = tmp_path / "downloads"
    media = root / "chat" / "videos"
    media.mkdir(parents=True)
    orphan = media / "tgdl-publish-crashed"
    orphan.mkdir()
    with own_temporary(orphan):
        (orphan / "data.mp4").write_bytes(b"partial")
    finished = media / "20261119_100.mp4"
    finished.write_bytes(b"complete")
    report = inspect_cleanup(None, root)
    assert report.deleted == 1
    assert not orphan.exists()
    assert finished.read_bytes() == b"complete"


def test_legacy_cache_is_only_deleted_after_manual_opt_in(tmp_path):
    ssd = tmp_path / "cache"
    ssd.mkdir()
    legacy = ssd / "tgdl-ab_c1234"
    legacy.mkdir()
    (legacy / "data.mp4").write_bytes(b"old")
    unknown = ssd / "tgdl-invalid"
    unknown.mkdir()
    (unknown / MARKER).write_text("not our marker", encoding="utf-8")
    first = inspect_cleanup(ssd, None)
    assert first.deleted == 0
    assert first.legacy == [legacy]
    assert legacy.exists() and unknown.exists()
    second = inspect_cleanup(ssd, None, approved_legacy=set(first.legacy))
    assert second.deleted == 1
    assert not legacy.exists()
    # Corrupted ownership marker: never guess whether another task is live.
    assert unknown.exists()


def test_old_cache_confirmation_cannot_delete_real_channels_or_new_candidates(tmp_path):
    root = tmp_path / "downloads"
    channel = root / "tgdl-ab_c1234"
    videos = channel / "videos"
    videos.mkdir(parents=True)
    final = videos / "20261119_100.mp4"
    final.write_bytes(b"irreplaceable")
    cache = videos / "tgdl-ab_c1234"
    cache.mkdir()
    (cache / "data.mp4").write_bytes(b"partial")
    unrelated = videos / "tgdl-12345678"
    unrelated.mkdir()
    (unrelated / "notes.txt").write_bytes(b"keep")
    first = inspect_cleanup(root, root)
    assert first.legacy == [cache]
    later = videos / "tgdl-87654321"
    later.mkdir()
    (later / "normal.mp4").write_bytes(b"new and unapproved")
    result = inspect_cleanup(root, root, approved_legacy={cache})
    assert result.deleted == 1
    assert not cache.exists()
    assert result.legacy == [later]
    assert (unrelated / "notes.txt").exists()
    assert final.read_bytes() == b"irreplaceable"


def test_windows_junction_attribute_is_detected_without_pathlib_is_junction(tmp_path, monkeypatch):
    junction = tmp_path / "junction"
    junction.mkdir()
    real_lstat = Path.lstat

    def fake_lstat(path):
        if path == junction:
            return SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x0400)
        return real_lstat(path)

    monkeypatch.setattr(Path, "lstat", fake_lstat)
    assert is_link_or_reparse_point(junction)
    assert not is_link_or_reparse_point(tmp_path)


def test_gui_single_instance_guard_rejects_another_live_instance(tmp_path):
    try:
        with gui_instance_guard(tmp_path):
            with pytest.raises(AlreadyRunning):
                with gui_instance_guard(tmp_path):
                    pass
    except AlreadyRunning:
        # Windows uses a named global-session mutex. A real installed GUI
        # running alongside the tests already proves the guard is occupied.
        pytest.skip("Installed Telegram Downloader GUI is already running")
    with gui_instance_guard(tmp_path):
        pass


def test_startup_only_scans_dedicated_cache_and_keeps_active_and_legacy(tmp_path, monkeypatch):
    from tgdl.temp_cleanup import temporary_root

    root = tmp_path / "downloads"
    media = root / "channel" / "videos"
    media.mkdir(parents=True)
    ssd = tmp_path / "ssd"
    cache = temporary_root(media, create=True)
    ssd_cache = temporary_root(ssd, create=True)
    finished = media / "finished.mp4"
    finished.write_bytes(b"finished")
    old = media / "tgdl-old"
    orphan = cache / "tgdl-publish-orphan"
    active = ssd_cache / "tgdl-active"
    for folder in (old, orphan, active):
        folder.mkdir()
    for folder in (old, orphan):
        with own_temporary(folder):
            (folder / "data.mp4").write_bytes(b"partial")

    real_iterdir = Path.iterdir
    inspected = []
    def iterdir(path):
        inspected.append(path)
        assert path != media, "startup must not enumerate finished media"
        assert path != ssd, "startup must not enumerate the configured SSD parent"
        return real_iterdir(path)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "iterdir", iterdir)
        with own_temporary(active):
            (active / "data.mp4").write_bytes(b"transferring")
            result = inspect_cleanup(ssd, root, include_old_layout=False)
            assert result.deleted == 1 and result.active == 1
            assert not result.failed
            assert cache in inspected and ssd_cache in inspected
            assert not orphan.exists()
            assert active.exists() and old.exists()
    assert finished.read_bytes() == b"finished"
    report = inspect_cleanup(ssd, root)
    assert report.deleted == 2 and not report.failed
    assert not old.exists() and not active.exists()
    assert finished.read_bytes() == b"finished"


def test_startup_does_not_follow_cache_junction(tmp_path, monkeypatch):
    from tgdl.temp_cleanup import temporary_root

    media = tmp_path / "channel" / "photos"
    cache = temporary_root(media, create=True)
    orphan = cache / "tgdl-orphan"
    orphan.mkdir()
    with own_temporary(orphan):
        (orphan / "data.jpg").write_bytes(b"untouched")
    real_lstat = Path.lstat

    def fake_lstat(path):
        if path == cache:
            return SimpleNamespace(st_mode=stat.S_IFDIR, st_file_attributes=0x0400)
        return real_lstat(path)

    monkeypatch.setattr(Path, "lstat", fake_lstat)
    assert inspect_cleanup(None, tmp_path, include_old_layout=False).deleted == 0
    assert (orphan / "data.jpg").read_bytes() == b"untouched"
    with pytest.raises(OSError, match="Unsafe download cache"):
        temporary_root(media, create=True)


@pytest.mark.parametrize("startup", [True, False])
def test_unreadable_comment_tree_does_not_hide_other_orphans(tmp_path, monkeypatch, startup):
    from tgdl.temp_cleanup import temporary_root
    base = tmp_path / "downloads"
    broken = base / "channel" / "评论"
    broken.mkdir(parents=True)
    ssd = tmp_path / "ssd"
    roots = [ssd, base / "channel" / "videos", base / "other" / "评论" / "123" / "photos"]
    orphans = []
    for item in roots:
        stage = temporary_root(item, create=True) / "tgdl-crash"
        stage.mkdir()
        with own_temporary(stage):
            (stage / "data.mp4").write_bytes(b"old")
        orphans.append(stage)
    original = Path.iterdir
    def sometimes_unreadable(path):
        if path == broken:
            raise PermissionError("access denied")
        return original(path)
    monkeypatch.setattr(Path, "iterdir", sometimes_unreadable)
    report = inspect_cleanup(ssd, base, include_old_layout=not startup)
    assert report.deleted == 3 and not any(p.exists() for p in orphans)
    assert any(str(broken) in issue and "access denied" in issue for issue in report.failed)

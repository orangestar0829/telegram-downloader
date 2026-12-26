"""Deleting an added account removes only that account's own local data."""
import os
import stat
import threading
from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.test_main_account_switch import Tree, _make_app
from tgdl.accounts import AccountRegistry


def test_registry_remove_deletes_only_that_account(tmp_path):
    registry = AccountRegistry(tmp_path)
    keep, gone = registry.add("留下"), registry.add("误加")
    registry.session_path(gone.id).with_suffix(".session").write_bytes(b"auth")

    assert registry.remove(gone.id) is None
    assert [a.id for a in registry.accounts()] == ["default", keep.id]
    assert not (tmp_path / "accounts" / gone.id).exists()
    assert registry.env_path(keep.id).is_file()
    with pytest.raises(ValueError):
        registry.remove("default")  # Never the original account (its folder is the data root).
    with pytest.raises(ValueError):
        registry.remove(gone.id)
    assert registry.env_path(keep.id).is_file()


def test_registry_remove_keeps_downloads_unknown_files_and_shared_data(tmp_path):
    registry = AccountRegistry(tmp_path)
    keep, gone = registry.add("留下"), registry.add("误加")
    folder = registry.account_dir(gone.id)
    session = registry.session_path(gone.id).with_suffix(".session")
    monitor = registry.monitor_path(gone.id)
    managed = [session, monitor, monitor.with_suffix(".tmp")]
    managed.extend(folder / (session.name + suffix) for suffix in ("-journal", "-wal", "-shm"))
    for path in managed:
        path.write_bytes(b"managed")
    preserved = [
        folder / "movie.mp4", folder / "downloads" / "clip.jpg", folder / "other.session",
        folder / "tgdl_session.session.bak", folder / ".env.backup", folder / "tdln" / "tdln.sqlite",
        folder / "downloads" / ".env", tmp_path / "tgdl_download_history.sqlite3",
        registry.session_path("default").with_suffix(".session"), registry.monitor_path(keep.id),
        tmp_path / "accounts.json.tmp",
    ]
    for path in preserved:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"keep")
    registry.remove(gone.id)
    assert not any(path.exists() for path in [*managed, registry.env_path(gone.id)])
    assert all(path.read_bytes() == b"keep" for path in preserved)
    assert registry.accounts()[1:] == [keep]


@pytest.mark.parametrize("locked_name", ["tgdl_session.session", "monitored_channels.json"])
def test_registry_remove_keeps_entry_until_locked_file_can_be_cleared(tmp_path, monkeypatch, locked_name):
    registry = AccountRegistry(tmp_path)
    gone = registry.add("可重试")
    session = registry.session_path(gone.id).with_suffix(".session")
    session.write_bytes(b"session")
    registry.monitor_path(gone.id).write_bytes(b"[]")
    locked = registry.account_dir(gone.id) / locked_name
    original = registry.registry_file.read_bytes()
    unlink = Path.unlink

    def simulate_lock(path, *args, **kwargs):
        if path == locked:
            raise PermissionError("in use")
        return unlink(path, *args, **kwargs)

    with monkeypatch.context() as patch:
        # Exercise the Windows fallback (no dir_fd) even on Linux CI.
        patch.setattr(os, "supports_dir_fd", set())
        patch.setattr(Path, "unlink", simulate_lock)
        with pytest.raises(PermissionError, match="in use"):
            registry.remove(gone.id)
    assert registry.registry_file.read_bytes() == original
    assert locked.is_file() and registry.env_path(gone.id).is_file()
    assert session.exists() == (locked == session)
    reopened = AccountRegistry(tmp_path)
    assert reopened.accounts()[1:] == [gone]
    reopened.remove(gone.id)
    assert not locked.exists() and not reopened.accounts()[1:]


def test_registry_replace_error_retains_index_and_retry_accepts_cleaned_folder(tmp_path, monkeypatch):
    registry = AccountRegistry(tmp_path)
    keep, gone = registry.add(), registry.add()
    original = registry.registry_file.read_bytes()

    def fail_replace(source, target):
        assert target == registry.registry_file and source.is_file()
        raise PermissionError("locked index")

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", fail_replace)
        with pytest.raises(PermissionError, match="locked index"):
            registry.remove(gone.id)
    assert not registry.account_dir(gone.id).exists()
    assert registry.registry_file.read_bytes() == original
    assert not list(tmp_path.glob("accounts.json.*.tmp"))
    reopened = AccountRegistry(tmp_path)
    assert reopened.accounts()[1:] == [keep, gone]
    reopened.remove(gone.id)
    assert reopened.accounts()[1:] == [keep]


@pytest.mark.parametrize("change", ["session", "registry"])
def test_registry_rechecks_for_concurrent_changes_before_unlisting(tmp_path, monkeypatch, change):
    registry = AccountRegistry(tmp_path)
    keep, gone = registry.add(), registry.add()
    session = registry.session_path(gone.id).with_suffix(".session")
    rmdir = Path.rmdir

    def during_cleanup(path):
        if change == "session":
            session.write_bytes(b"new session")
        else:
            AccountRegistry(tmp_path).rename(keep.id, "updated")
        return rmdir(path)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "rmdir", during_cleanup)
        with pytest.raises(OSError):
            registry.remove(gone.id)
    assert gone in registry.accounts()
    if change == "session":
        assert session.read_bytes() == b"new session"
    else:
        assert registry.accounts()[1].name == "updated"


@pytest.mark.skipif(os.name != "nt", reason="Native Windows file-sharing lock")
def test_registry_remove_retries_a_real_windows_session_lock(tmp_path):
    registry = AccountRegistry(tmp_path)
    gone = registry.add()
    session = registry.session_path(gone.id).with_suffix(".session")
    session.write_bytes(b"session")
    with session.open("rb"), pytest.raises(PermissionError):
        registry.remove(gone.id)
    assert registry.accounts()[1:] == [gone] and registry.env_path(gone.id).is_file()
    registry.remove(gone.id)
    assert not session.exists() and not registry.accounts()[1:]


@pytest.mark.parametrize("layout", ["directory", "hardlink", "symlink", "parent", "account", "root"])
def test_registry_preflights_entire_layout_before_unlinking(tmp_path, layout):
    registry = AccountRegistry(tmp_path / "data")
    keep, gone = registry.add(), registry.add()
    folder = registry.account_dir(gone.id)
    session = registry.session_path(gone.id).with_suffix(".session")
    session.write_bytes(b"session")
    monitor = registry.monitor_path(gone.id)
    protected = registry.env_path(keep.id)
    original = protected.read_bytes()
    if layout == "directory":
        monitor.mkdir()
    elif layout == "hardlink":
        monitor.hardlink_to(protected)
    else:
        if layout == "symlink":
            path, target = monitor, protected
        else:
            path = {"parent": folder.parent, "account": folder, "root": registry.root}[layout]
            target = path.rename(tmp_path / "relocated")
        try:
            path.symlink_to(target, target_is_directory=layout != "symlink")
        except OSError as exc:
            if getattr(exc, "winerror", None) != 1314:
                raise
            pytest.skip("Creating test symlinks requires Windows Developer Mode")

    with pytest.raises(OSError):
        registry.remove(gone.id)
    assert registry.accounts()[1:] == [keep, gone]
    assert protected.read_bytes() == original and session.read_bytes() == b"session"
    assert registry.env_path(gone.id).is_file()


@pytest.mark.parametrize("location", ["accounts", "account", "session", "index"])
def test_registry_rejects_windows_reparse_points_before_removing_files(tmp_path, monkeypatch, location):
    registry = AccountRegistry(tmp_path)
    gone = registry.add()
    folder = registry.account_dir(gone.id)
    session = registry.session_path(gone.id).with_suffix(".session")
    session.write_bytes(b"session")
    blocked = {"accounts": folder.parent, "account": folder, "session": session,
               "index": registry.registry_file}[location]
    lstat = Path.lstat

    def reparse(path):
        info = lstat(path)
        if path == blocked:
            return SimpleNamespace(st_mode=info.st_mode, st_nlink=info.st_nlink,
                                   st_file_attributes=stat.FILE_ATTRIBUTE_REPARSE_POINT)
        return info

    with monkeypatch.context() as patch:
        patch.setattr(Path, "lstat", reparse)
        with pytest.raises(OSError):
            registry.remove(gone.id)
    assert registry.accounts()[1:] == [gone]
    assert session.read_bytes() == b"session"
    assert registry.env_path(gone.id).is_file()


def _app(tmp_path, *, answer=True):
    app, b = _make_app(tmp_path)
    app._extra_runtimes, app._extra_futures = {}, {}
    app._login_dialog = None
    app._link_jobs, app._manual_jobs = {}, {}
    app._progress_entries = {f"{b.id}:-10022:5": {"status": "已暂停"}, "-10011:1": {"status": "下载中"}}
    app.progress_tree = Tree()
    for key in app._progress_entries:
        app.progress_tree.insert("", "end", iid=key, values=(key,))
    app._monitor_progress_states = {f"{b.id}:-10022:5:": "已暂停"}
    logs, prompts, notices = [], [], []
    app._log = logs.append
    app.messagebox = SimpleNamespace(
        askyesno=lambda *args, **kwargs: prompts.append(args) or answer,
        showinfo=lambda *args, **kwargs: notices.append(args),
        showwarning=lambda *args, **kwargs: notices.append(args),
        showerror=lambda *args, **kwargs: notices.append(args),
    )
    app._switch_main_account(b.id)
    window = SimpleNamespace(destroyed=False)
    window.destroy = lambda: setattr(window, "destroyed", True)
    return app, b, window, logs, prompts, notices


def test_unconnected_account_is_deleted_after_confirmation(tmp_path):
    app, b, window, logs, prompts, notices = _app(tmp_path)
    app._confirm_delete_account(b.id, window)

    assert len(prompts) == 1 and window.destroyed and not notices
    assert [a.id for a in app._account_registry.accounts()] == ["default"]
    assert not (tmp_path / "accounts" / b.id).exists()
    assert app._selected_view_account() == "default"
    assert b.id not in app._main_account_choices.values()
    # Its leftover progress must not reappear under the original account.
    assert list(app._progress_entries) == ["-10011:1"]
    assert app.progress_tree.get_children() == ("-10011:1",)
    assert not app._monitor_progress_states
    assert any("已删除账号" in line for line in logs)
    assert (tmp_path / "accounts" / "default" / ".env").is_file()


def test_declining_the_prompt_deletes_nothing(tmp_path):
    app, b, window, _logs, prompts, _notices = _app(tmp_path, answer=False)
    app._confirm_delete_account(b.id, window)

    assert len(prompts) == 1 and not window.destroyed
    assert b.id in [a.id for a in app._account_registry.accounts()]
    assert app._selected_view_account() == b.id


def test_busy_account_is_refused_before_asking(tmp_path):
    app, b, window, _logs, prompts, notices = _app(tmp_path)
    future = Future()
    app._extra_futures[b.id] = future
    app._extra_runtimes[b.id] = SimpleNamespace(
        status="已连接：B", monitoring=False, monitoring_draining=False, active_count=1)
    app._confirm_delete_account(b.id, window)
    assert not prompts and not window.destroyed and "下载" in notices[-1][1]

    app._extra_runtimes[b.id].active_count = 0
    app._link_jobs[b.id] = object()
    app._confirm_delete_account(b.id, window)
    assert not prompts and "按链接下载" in notices[-1][1]
    assert b.id in [a.id for a in app._account_registry.accounts()]


def test_idle_connected_account_disconnects_before_its_files_are_deleted(tmp_path):
    app, b, window, _logs, prompts, _notices = _app(tmp_path)
    future, stopped, scheduled = Future(), threading.Event(), []
    app._extra_futures[b.id] = future
    app._extra_runtimes[b.id] = SimpleNamespace(
        status="已连接：B", monitoring=False, monitoring_draining=False, active_count=0,
        stop=stopped.set,
    )
    app.root = SimpleNamespace(after=lambda _ms, func, *args: scheduled.append((func, args)))
    app._confirm_delete_account(b.id, window)

    assert stopped.is_set() and len(prompts) == 1
    assert b.id in [a.id for a in app._account_registry.accounts()]  # Session still open.
    assert app._account_delete_blocker(b.id) == "这个账号正在删除，请稍候。"
    func, args = scheduled.pop()
    future.set_result(None)  # The runtime finished disconnecting.
    func(*args)
    assert [a.id for a in app._account_registry.accounts()] == ["default"]
    assert b.id not in app._extra_runtimes and b.id not in app._extra_futures

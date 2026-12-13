"""Deleting an added account removes only that account's own local data."""
import threading
from concurrent.futures import Future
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


def test_registry_remove_unlists_even_when_a_file_is_locked(tmp_path, monkeypatch):
    registry = AccountRegistry(tmp_path)
    gone = registry.add("")

    def locked(_path):
        raise PermissionError("in use")

    monkeypatch.setattr("tgdl.accounts.shutil.rmtree", locked)
    assert registry.remove(gone.id) == tmp_path / "accounts" / gone.id
    assert [a.id for a in registry.accounts()] == ["default"]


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

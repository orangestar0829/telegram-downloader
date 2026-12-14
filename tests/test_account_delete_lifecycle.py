"""Tk delete confirmation, worker drain and storage must concern one generation."""
import asyncio
from concurrent.futures import Future
from queue import Queue
from types import SimpleNamespace
import threading

import pytest

from tests.test_account_delete import _app
from tests.test_main_account_switch import Var
from tgdl import gui, multi_runtime
from tgdl.account_identity import AccountIdentity
from tgdl.accounts import DEFAULT_ACCOUNT


def _connected(tmp_path):
    app, account, win, logs, prompts, notices = _app(tmp_path)
    timers = []
    app.root = SimpleNamespace(after=lambda ms, fn, *args: timers.append(lambda: fn(*args)))
    app.loop = SimpleNamespace(submit=lambda _: pytest.fail("unexpected reconnect or fetch"))
    runtime = SimpleNamespace(
        account=account, status="已连接：B", client=object(), monitoring=False,
        monitoring_draining=False, active_count=0, running_count=0, manual_actions=set(),
        link_task=None, _next_at={}, stop_event=threading.Event(), _run_task=object(), _download_task=object(),
        start_monitoring=lambda: pytest.fail("monitor started while deleting"),
    )
    runtime.stop = runtime.stop_event.set
    future = Future()
    app._extra_runtimes[account.id] = runtime
    app._extra_futures[account.id] = future
    session = app._saved_session_file(account.id)
    session.write_bytes(b"offline dummy")
    return SimpleNamespace(
        app=app, account=account, key=account.id, win=win, logs=logs, prompts=prompts,
        notices=notices, timers=timers, runtime=runtime, future=future, session=session,
    )


def _begin(case):
    case.app._confirm_delete_account(case.key, case.win)
    assert case.runtime.stop_event.is_set()
    assert case.app._account_deleting(case.key)
    assert case.app._selected_view_account() == DEFAULT_ACCOUNT
    assert case.session.is_file()
    return case.timers.pop()


def _stopped(case):
    case.runtime.client = case.runtime._run_task = case.runtime._download_task = None
    case.runtime.status = "已停止"
    case.future.set_result(None)


def _retained(case):
    assert case.account in case.app._account_registry.accounts()
    assert not case.app._account_deleting(case.key)
    assert not any("已删除账号" in line for line in case.logs)
    assert case.session.read_bytes() == b"offline dummy"


def test_delete_fences_reentrant_and_queued_actions_but_not_other_accounts(tmp_path):
    c = _connected(tmp_path)
    app = c.app
    pinned = app._pin_manual_action()
    assert pinned is not None

    def reentrant():
        # Still selected: a Tcl handler called during window destruction.
        app._monitor_start_stop()
        app._start_link_download()
        assert app._pin_manual_action() is None
        app._submit_manual(pinned, app.download_btn, None, transfer=True)
        app.on_list()
        app.on_login()
        app._open_tdln_settings()

    c.win.destroy = reentrant
    poll = _begin(c)
    assert not app._manual_jobs and not app._link_jobs
    _stopped(c)  # The old Future is already done, but the Tk poll has not fired.
    choice = next(k for k, v in app._main_account_choices.items() if v == c.key)
    app.main_account_choice.set(choice)
    app._switch_main_account()
    assert app._selected_view_account() == DEFAULT_ACCOUNT
    assert app._main_account_choices[app.main_account_choice.get()] == DEFAULT_ACCOUNT
    assert not app._restore_saved_session(c.key)
    app._check_saved_sessions_at_startup()
    app._open_account_login(c.key)
    app._load_secondary_dialogs(c.key, force=True)
    other = app._account_registry.add("other")
    app._switch_main_account(other.id)
    app._login_dialog, app._login_account_id = object(), other.id
    app._manual_jobs["other"] = SimpleNamespace(account=other.id)
    app._link_jobs[other.id] = object()
    app._account_dialog_fetches.add(other.id)
    poll()
    assert not c.session.exists() and not c.notices
    assert app._selected_view_account() == other.id and app._login_dialog is not None
    assert app._manual_jobs["other"].account == other.id and other.id in app._link_jobs
    assert other.id in app._account_dialog_fetches and app._monitor_active
    assert app._account_registry.env_path(other.id).is_file()


@pytest.mark.parametrize("changed", ["runtime", "future", "client", "fetch", "monitor", "manual", "link"])
def test_revalidate_after_modal_confirmation(tmp_path, changed):
    c = _connected(tmp_path)

    def prompt(*args, **kwargs):
        if changed == "runtime":
            c.app._extra_runtimes[c.key] = SimpleNamespace(**vars(c.runtime))
        elif changed == "future":
            c.app._extra_futures[c.key] = Future()
        elif changed == "client":
            c.runtime.client = object()
        elif changed == "fetch":
            c.app._account_dialog_fetches.add(c.key)
        elif changed == "monitor":
            c.runtime.monitoring = True
        elif changed == "manual":
            c.runtime.manual_actions.add(object())
        else:
            c.runtime.link_task = object()
        return True

    c.app.messagebox.askyesno = prompt
    c.app._confirm_delete_account(c.key, c.win)
    assert not c.win.destroyed and c.notices and not c.runtime.stop_event.is_set()
    _retained(c)


@pytest.mark.parametrize("changed", [
    "runtime", "future", "client", "_run_task", "_download_task", "manual_actions",
    "link_task", "monitoring", "monitoring_draining", "active_count", "running_count",
    "fetch", "login", "manual", "link", "closing",
])
def test_old_successful_future_alone_never_authorizes_cleanup(tmp_path, changed):
    c = _connected(tmp_path)
    poll = _begin(c)
    _stopped(c)
    if changed == "runtime":
        c.app._extra_runtimes[c.key] = SimpleNamespace(**vars(c.runtime))
    elif changed == "future":
        c.app._extra_futures[c.key] = Future()
    elif changed == "fetch":
        c.app._account_dialog_fetches.add(c.key)
    elif changed == "login":
        c.app._login_dialog = object()
    elif changed == "manual":
        c.app._manual_jobs["new"] = SimpleNamespace(account=c.key)
    elif changed == "link":
        c.app._link_jobs[c.key] = object()
    elif changed == "closing":
        c.app._closing = True
    else:
        setattr(c.runtime, changed, 1)
    runtime, future = c.app._extra_runtimes[c.key], c.app._extra_futures[c.key]
    poll()
    _retained(c)
    assert c.app._extra_runtimes[c.key] is runtime and c.app._extra_futures[c.key] is future


@pytest.mark.parametrize("outcome", ["cancel", "exception", "stop_failed", "missing_runtime", "missing_future"])
def test_uncertain_disconnect_never_unlists_or_removes_files(tmp_path, outcome):
    c = _connected(tmp_path)
    if outcome in ("cancel", "exception"):
        poll = _begin(c)
        c.runtime.client = c.runtime._run_task = c.runtime._download_task = None
        if outcome == "cancel":
            c.future.cancel()
        else:
            c.future.set_exception(OSError("disconnect failed"))
        poll()
        # Do not replace a failed generation with a new login on retry.
        c.app._switch_main_account(c.key)
        c.app.on_login()
        c.app._confirm_delete_account(c.key, c.win)
        assert len(c.prompts) == 1
    else:
        if outcome == "stop_failed":
            def failed():
                raise OSError("stop failed")
            c.runtime.stop = failed
        elif outcome == "missing_runtime":
            del c.app._extra_runtimes[c.key]
        else:
            del c.app._extra_futures[c.key]
        c.app._confirm_delete_account(c.key, c.win)
    assert c.notices
    _retained(c)


def test_timeout_and_stale_timer_cannot_finish_or_unlock_retry(tmp_path, monkeypatch):
    c = _connected(tmp_path)
    now = [1]
    monkeypatch.setattr(gui.time, "monotonic", lambda: now[0])
    stale = _begin(c)
    now[0] += 31
    stale()
    _retained(c)
    c.app._switch_main_account(c.key)
    poll = _begin(c)
    _stopped(c)
    stale()
    assert c.app._account_deleting(c.key) and c.session.exists()
    poll()
    assert c.account not in c.app._account_registry.accounts()


@pytest.mark.parametrize("failure", ["locked", "invalid", "leftover"])
def test_storage_failure_stays_listed_without_auto_restore_and_can_retry(tmp_path, monkeypatch, failure):
    c = _connected(tmp_path)
    poll = _begin(c)
    _stopped(c)

    def fail(account_id):
        assert c.app._account_deleting(account_id)
        if failure == "leftover":
            return c.session.parent
        if failure == "invalid":
            raise ValueError("bad layout")
        raise PermissionError("locked")

    with monkeypatch.context() as m:
        m.setattr(c.app._account_registry, "remove", fail)
        poll()
    _retained(c)
    assert c.notices and c.key in c.app._main_account_choices.values()
    assert c.key not in c.app._account_dialog_cache
    assert c.app._selected_view_account() == DEFAULT_ACCOUNT
    c.app._switch_main_account(c.key)
    assert c.app._selected_view_account() == c.key and not c.app._restore_saved_session(c.key)
    c.app._confirm_delete_account(c.key, c.win)
    assert c.account not in c.app._account_registry.accounts()
    assert not c.session.exists() and c.key not in c.app._main_account_choices.values()


def test_queued_progress_cannot_reappear_on_default_account(tmp_path):
    c = _connected(tmp_path)
    poll = _begin(c)
    c.app.progress_queue, c.app.progress_summary = Queue(), Var()
    c.app._progress_entries.clear()
    c.app._monitor_progress_state(-10022, 5, "已暂停", account_id=c.key)
    c.app._update_download_progress(f"{c.key}:-10022:5", "B", 1, 1, "完成")
    c.app._update_download_progress("-10011:1", "A", 1, 2, "下载中")
    _stopped(c)
    poll()
    c.app._drain_progress()
    assert list(c.app._progress_entries) == ["-10011:1"]
    assert not c.app._monitor_progress_states


@pytest.mark.parametrize("fail", [False, True])
def test_real_runtime_waits_for_disconnect_and_propagates_failure(tmp_path, monkeypatch, fail):
    c = _connected(tmp_path)
    entered, release = asyncio.Event(), asyncio.Event()

    class Client:
        async def disconnect(self):
            entered.set()
            await release.wait()
            if fail:
                raise OSError("session still open")

    async def restore(_settings):
        runtime.client = Client()
        return SimpleNamespace(id=1, first_name="Offline")

    async def idle(_settings):
        while not runtime.stop_event.is_set():
            await asyncio.sleep(0)

    monkeypatch.setattr(multi_runtime, "account_identity", AccountIdentity())
    monkeypatch.setattr(multi_runtime, "load_settings", lambda **_: object())
    runtime = multi_runtime.AccountMonitorRuntime(
        c.account, c.app._account_registry, ask=None, on_log=lambda *_: None, on_saved=lambda *_: None,
        on_progress=lambda *_: None, restore_session_only=True,
    )
    monkeypatch.setattr(runtime, "_restore_saved_session", restore)
    monkeypatch.setattr(runtime, "_download_loop", idle)
    c.app._extra_runtimes[c.key] = c.runtime = runtime

    async def scenario():
        task = asyncio.create_task(runtime.run())
        c.app._extra_futures[c.key] = c.future = task
        await asyncio.sleep(0)
        poll = _begin(c)
        await asyncio.wait_for(entered.wait(), 3)
        poll()
        assert c.session.is_file() and c.app._account_deleting(c.key)
        release.set()
        await asyncio.gather(task, return_exceptions=True)
        assert runtime.client is None
        c.timers.pop()()
        if fail:
            _retained(c)
        else:
            assert c.account not in c.app._account_registry.accounts() and not c.session.exists()

    asyncio.run(scenario())

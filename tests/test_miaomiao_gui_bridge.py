import asyncio
from concurrent.futures import Future
from types import SimpleNamespace
import threading
from unittest.mock import AsyncMock, Mock

import pytest

from tests.bot_fixtures import SMALL, enabled

from tgdl.gui import _App
from tgdl.manual_action import ManualAction


def bind(monkeypatch, root, account):
    monkeypatch.setattr("tgdl.gui.data_dir", lambda: root)
    monkeypatch.setattr("tgdl.miaomiao_bridge.data_dir", lambda: root)
    enabled(root, account, SMALL)


def options(**overrides):
    parts = dict(bot="@test_bot", folders=("one",), keywords=("赞助",),
                 expected_bot_id=70, status=Mock(), cancel=threading.Event())
    parts.update(overrides)
    return parts


def app_for_trial():
    app = _App.__new__(_App)
    app._selected_view_account = Mock(return_value="alpha")
    app._pin_manual_action = Mock(return_value=SimpleNamespace(account="alpha", client=object()))
    app._submit_manual = Mock(return_value=Future())
    app._miaomiao_button = object()
    return app


@pytest.mark.parametrize(("action", "changes"), [
    ("download", {}), ("preview", {"folders": ("one", "two")}),
    ("preview", {"expected_bot_id": None}), ("folders", {}),
])
def test_trials_reject_download_and_more_than_one_folder(action, changes):
    app = app_for_trial()
    with pytest.raises(ValueError, match="试跑只支持"):
        app._submit_miaomiao_trial("alpha", action, **options(**changes)).result()
    app._submit_manual.assert_not_called()


def test_trials_do_not_cross_accounts():
    app = app_for_trial()
    with pytest.raises(ValueError, match="账号已切换"):
        app._submit_miaomiao_trial("beta", "preview", **options()).result()
    app._pin_manual_action.assert_not_called()


def test_trial_rechecks_manual_owner_before_submission():
    app = app_for_trial()
    app._pin_manual_action.return_value.account = "beta"
    with pytest.raises(ValueError, match="账号已切换"):
        app._submit_miaomiao_trial("alpha", "preview", **options()).result()
    app._submit_manual.assert_not_called()


@pytest.mark.parametrize("state", ["_account_cleanup_pending", "_removed_account_ids"])
def test_queued_bot_entry_cannot_reuse_an_account_after_cleanup(tmp_path, monkeypatch, state):
    from tests.test_manual_account_actions import manual_app
    from tgdl import miaomiao_ui
    from tgdl.miaomiao_bridge import LoginPin

    app, owner, _, _, _ = manual_app(tmp_path)
    factory = Mock()
    monkeypatch.setattr(miaomiao_ui, "MiaomiaoDialog", factory)
    job = app._pin_manual_action()
    login = LoginPin.capture(app, job, 91)
    assert login.current()
    setattr(app, state, {owner.id})
    app._open_miaomiao_trial()
    factory.assert_not_called()
    assert not login.current() and not login.current(draining=True)
    assert app._pin_manual_action() is None
    assert app._submit_manual(job, Mock(), AsyncMock(), return_result=True) is None
    assert not app.loop.tasks


def test_bot_constructor_failure_releases_account_reservation(tmp_path, monkeypatch):
    from tests.test_account_delete_lifecycle import _begin, _connected, _stopped
    from tgdl import miaomiao_ui

    case = _connected(tmp_path)
    case.app._bot_page = Mock()
    case.app.feature_tabs = Mock()
    case.app.feature_tabs.select.return_value = str(case.app._bot_page)
    factory = Mock(side_effect=RuntimeError("window failed"))
    monkeypatch.setattr(miaomiao_ui, "MiaomiaoDialog", factory)
    with pytest.raises(RuntimeError, match="window failed"):
        case.app._open_miaomiao_trial()
    assert case.app._miaomiao_opening is None
    case.app.feature_tabs.select.return_value = ".other-page"
    poll = _begin(case)
    _stopped(case)
    poll()
    assert not case.session.exists()


def test_new_bot_admission_cannot_replace_unretired_job(tmp_path):
    from tests.test_manual_account_actions import manual_app

    app, owner, runtime, pump, _ = manual_app(tmp_path)
    button, work = Mock(), AsyncMock()

    async def scenario():
        reserved = app._pin_manual_action()
        first = app._submit_manual(reserved, button, work, return_result=True)
        await app.loop.drain()
        assert first.done() and not runtime.manual_actions
        app._switch_main_account("default")
        assert app._submit_manual(app._pin_manual_action(), button, work, return_result=True) is None
        assert app._manual_jobs[button] is reserved and reserved.account == owner.id
        work.assert_awaited_once()
        pump()
        assert button not in app._manual_jobs

    asyncio.run(scenario())


def test_approved_single_folder_uses_manual_action_without_transfer(monkeypatch, tmp_path):
    bind(monkeypatch, tmp_path, "alpha")
    from tgdl import miaomiao_bot

    app = app_for_trial()
    scan = AsyncMock(return_value="manifest")
    monkeypatch.setattr(miaomiao_bot, "scan_folders", scan)
    opts = options()
    assert app._submit_miaomiao_trial("alpha", "preview", **opts) is app._submit_manual.return_value
    (job, button, work), kwargs = app._submit_manual.call_args
    assert button is app._miaomiao_button and kwargs == {"return_result": True}
    assert asyncio.run(work(job.client, None)) == "manifest"
    scan.assert_awaited_once_with(
        job.client, "@test_bot", ("one",), ("赞助",), expected_bot_id=70, plugin=SMALL,
        progress=opts["status"], cancelled=opts["cancel"].is_set,
    )


def test_interrupt_targets_only_the_current_trial_and_awaits_cleanup(tmp_path, monkeypatch):
    from tests.test_manual_account_actions import manual_app
    from tgdl import miaomiao_bot

    app, owner, runtime, pump, _ = manual_app(tmp_path)
    app._miaomiao_button = Mock()

    async def scenario():
        started, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
        bind(monkeypatch, tmp_path, owner.id)

        async def pending(*args, **kwargs):
            try:
                started.set()
                await asyncio.Future()
            finally:
                cleaning.set()
                await release.wait()

        monkeypatch.setattr(miaomiao_bot, "scan_folders", pending)
        opts = options()
        future = app._submit_miaomiao_trial(owner.id, "preview", **opts)
        try:
            await asyncio.wait_for(started.wait(), 2)
            job = app._manual_jobs[app._miaomiao_button]
            app._interrupt_miaomiao_trial(threading.Event())  # stale request
            assert not job.interrupted.is_set()
            app._switch_main_account("default")
            opts["cancel"].set()
            app._interrupt_miaomiao_trial(opts["cancel"])
            await asyncio.wait_for(cleaning.wait(), 2)
            assert not future.done() and job in runtime.manual_actions
        finally:
            release.set()
            if cleaning.is_set():
                await app.loop.drain()
            else:
                await app.loop.close()
            pump()
        assert future.cancelled() and not app._manual_jobs and not runtime.manual_actions

    asyncio.run(scenario())


@pytest.mark.parametrize("expected", [True, False])
def test_secondary_trial_error_logs_only_safe_details_for_its_owner(tmp_path, monkeypatch, expected):
    from tests.test_manual_account_actions import manual_app
    from tgdl import miaomiao_bot

    app, owner, _, pump, _ = manual_app(tmp_path)
    app._miaomiao_button = Mock()
    app._log_account = Mock()
    bind(monkeypatch, tmp_path, owner.id)
    error = miaomiao_bot.BotError("菜单已变化") if expected else RuntimeError("private details")
    monkeypatch.setattr(miaomiao_bot, "scan_folders", AsyncMock(side_effect=error))

    async def scenario():
        future = app._submit_miaomiao_trial(owner.id, "preview", **options())
        app._switch_main_account("default")
        await app.loop.drain()
        pump()
        assert future.exception() is error
        account, detail = app._log_account.call_args.args
        assert account == owner.id and "private details" not in detail
        assert ("菜单已变化" if expected else "操作失败") in detail

    asyncio.run(scenario())


def exit_app():
    app = _App.__new__(_App)
    app._closing = app._monitor_active = False
    app._download_future = None
    app._stop_download = threading.Event()
    app._log, app.messagebox, app.root = Mock(), Mock(), Mock()
    app._save_window_layout, app._finish_close = Mock(), Mock()
    app._miaomiao_button = object()
    trial = ManualAction("default", object(), None, None)
    app._manual_jobs = {app._miaomiao_button: trial}
    return app, trial


def test_trial_only_exit_and_account_cancel_never_claim_a_file_is_downloading():
    app, trial = exit_app()
    prompt = app.messagebox.askyesno
    prompt.return_value = False
    app._confirm_cancel_current_download()
    assert "Bot 试跑" in prompt.call_args.args[1] and "手动任务" not in prompt.call_args.args[1]
    app._on_close()
    assert "停止Bot 试跑" in prompt.call_args.args[1] and "下载" not in prompt.call_args.args[1]
    assert prompt.call_args.kwargs["default"] == "no"
    assert not app._closing and not trial.interrupted.is_set()
    prompt.return_value = True
    app._on_close()
    app.messagebox.askyesnocancel.assert_not_called()
    assert app._closing and trial.interrupted.is_set()
    assert "下载" not in app._log.call_args.args[0]


@pytest.mark.parametrize("decision", [None, True, False])
def test_mixed_exit_warns_about_trial_but_preserves_download_choices(decision):
    app, trial = exit_app()
    transfer = ManualAction("default", object(), None, None, transfer=True)
    app._manual_jobs[object()] = transfer
    app._download_future = Future()
    app.messagebox.askyesnocancel.return_value = decision
    app._on_close()
    prompt = app.messagebox.askyesnocancel.call_args.args[1]
    assert "停止Bot 试跑" in prompt and "等待已开始的文件" in prompt
    assert app._closing == trial.interrupted.is_set() == transfer.stop.is_set() == (decision is not None)
    assert transfer.interrupted.is_set() == (decision is False)
    app._finish_close.assert_not_called()


def test_bound_catalog_serial_scan_restore_and_confirmed_account_transfer(tmp_path, monkeypatch):
    from tests.test_manual_account_actions import manual_app
    from tgdl import miaomiao_bot, miaomiao_batch, miaomiao_queue
    from tgdl.miaomiao_bot import Catalog, Folder, Item, Manifest
    from tgdl.miaomiao_bridge import BatchRequest, submit_batch

    app, owner, runtime, pump, _ = manual_app(tmp_path)
    monkeypatch.setattr("tgdl.manual_queue_ui.data_dir", lambda: tmp_path)
    async def one_saved(_batch, _queue, _client, _settings, *, on_saved, **kwargs):
        on_saved("[下载完成] 20261216_888.jpg | 1 KiB | 普通下载")
        return miaomiao_queue.DownloadReport(1, 0, 0, 0)

    runner = AsyncMock(side_effect=one_saved)
    app._register_download_source(miaomiao_queue.SOURCE_KEY, runner)
    runtime.client = SimpleNamespace(get_me=AsyncMock(return_value=SimpleNamespace(id=321)))
    app._slots = object()
    app._miaomiao_button = Mock()
    folder = Folder(1, "海", 1, 1)
    bind(monkeypatch, tmp_path, owner.id)
    catalog = Catalog(70, (folder,))
    item = Item(folder, 100, None, 1024, "photo", "a.jpg", 888, message_day="20261216", media_suffix=".jpg")
    manifest = Manifest(70, (item,), 0, (folder,), 1)
    result = miaomiao_batch.BatchResult(manifest, (manifest,), owner.id, 321, 8,
                                        (folder,), ("赞助",), "hash", plugin_pin=SMALL.pin)
    monkeypatch.setattr(miaomiao_bot, "list_folders", AsyncMock(return_value=catalog))
    scan = AsyncMock(return_value=result)
    restore = Mock(return_value=result)
    download = AsyncMock(side_effect=AssertionError("Bot must not start its own transfer"))
    monkeypatch.setattr(miaomiao_batch, "scan_selected", scan)
    monkeypatch.setattr(miaomiao_batch, "restore_batch", restore)
    monkeypatch.setattr(miaomiao_queue, "download_confirmed", download)
    monkeypatch.setattr("tgdl.miaomiao_bridge.data_dir", lambda: tmp_path)

    async def scenario():
        listed = app._submit_miaomiao_trial(
            owner.id, "folders", **options(folders=(), expected_bot_id=None, generation=8))
        await app.loop.drain()
        pump()
        scope = listed.result()
        assert (scope.account_id, scope.telegram_id, scope.generation) == (owner.id, 321, 8)
        assert scope.output_dir == tmp_path / "b-download"
        req = BatchRequest(scope, (folder,), ("赞助",))

        def run(action, **kwargs):
            return submit_batch(app, owner.id, action, request=req, status=Mock(),
                                cancel=threading.Event(), **kwargs)

        for action in ("restore", "scan"):
            future = run(action)
            assert not app._manual_jobs[app._miaomiao_button].transfer
            await app.loop.drain()
            pump()
            assert future.result() is result
            assert not app._manual_jobs and not app._manual_transfer_busy()
            download.assert_not_awaited()
        assert scan.await_count == restore.call_count == 1
        for invocation in (scan.await_args, restore.call_args):
            assert invocation.kwargs["catalog"] is catalog
            assert invocation.kwargs["checkpoint_dir"] == tmp_path / "miaomiao"
            assert invocation.kwargs["telegram_id"] == 321
            assert invocation.kwargs["account_id"] == owner.id
        with pytest.raises(ValueError, match="清单已改变"):
            run("download", completed=result)

        ticket = req.ticket(result, (item,))
        future = run("download", completed=result, ticket=ticket)
        assert not app._manual_transfer_busy() and app._miaomiao_button not in app._manual_jobs
        await app.loop.drain()
        batch = future.result()
        assert app._manual_queue.get(batch.key, owner.id) == batch
        assert miaomiao_queue.unpack_ticket(batch).selected_items[0].media_id == item.media_id
        runner.assert_not_awaited()
        pump()
        assert app._manual_transfer_busy()
        await app.loop.drain()
        pump()
        assert not app._manual_jobs and not app._manual_transfer_busy()
        runner.assert_awaited_once()
        assert runner.await_args.args[:3] == (batch, app._manual_queue, runtime.client)
        assert runner.await_args.kwargs["slots"] is app._slots
        saved = [line for account, line in app.logs if account == owner.id and "[下载完成]" in line]
        assert saved == ["[手动下载] [@test_bot] [下载完成] 20261216_888.jpg | 1 KiB | 普通下载"]
        runtime.client.get_me.return_value = SimpleNamespace(id=322)
        stale = run("download", completed=result, ticket=ticket)
        await app.loop.drain()
        pump()
        with pytest.raises(ValueError, match="账号连接"):
            stale.result()
        download.assert_not_awaited()
        runner.assert_awaited_once()
        assert len(app._manual_queue.pending(owner.id)) == 1
        app._switch_main_account("default")
        with pytest.raises(ValueError, match="账号已切换"):
            run("download", completed=result, ticket=ticket)
        assert not app._manual_jobs

    asyncio.run(scenario())


def test_batch_transfer_exit_does_not_describe_itself_as_trial():
    app, job = exit_app()
    job.transfer = True
    job.bot_label = "Bot 下载"
    app._download_future = Future()
    app.messagebox.askyesno.return_value = False
    app._confirm_cancel_current_download()
    prompt = app.messagebox.askyesno.call_args.args[1]
    assert "Bot 下载" in prompt and "试跑" not in prompt and "手动任务" not in prompt
    app.messagebox.askyesnocancel.return_value = None
    app._on_close()
    prompt = app.messagebox.askyesnocancel.call_args.args[1]
    assert "等待已开始的文件" in prompt and "试跑" not in prompt
    assert not job.interrupted.is_set()


@pytest.mark.parametrize("changed", ["client", "runtime", "session", "telegram_id", "during_read", "primary"])
def test_new_login_in_same_slot_cannot_restore_old_user_offline(tmp_path, monkeypatch, changed):
    from tests.test_manual_account_actions import manual_app
    from tgdl import miaomiao_bot, miaomiao_batch
    from tgdl.miaomiao_bot import Catalog, Folder
    from tgdl.miaomiao_bridge import BatchRequest, LoginChanged, submit_batch

    app, owner, runtime, pump, _ = manual_app(tmp_path)
    app._miaomiao_button = Mock()
    account = "default" if changed == "primary" else owner.id
    bind(monkeypatch, tmp_path, account)
    host = app if changed == "primary" else runtime
    if changed == "primary":
        app._switch_main_account("default")
    client = host.client = SimpleNamespace(
        get_me=AsyncMock(return_value=SimpleNamespace(id=123)), _self_id=123, session=object())
    replacement = SimpleNamespace(
        get_me=AsyncMock(return_value=SimpleNamespace(id=456)), _self_id=456, session=object())
    catalog = Catalog(70, (Folder(1, "test", 1, 1),))
    monkeypatch.setattr(miaomiao_bot, "list_folders", AsyncMock(return_value=catalog))
    restore = Mock(return_value="disk-only")
    monkeypatch.setattr(miaomiao_batch, "restore_batch", restore)
    monkeypatch.setattr("tgdl.miaomiao_bridge.data_dir", lambda: tmp_path)

    async def scenario():
        future = app._submit_miaomiao_trial(account, "folders", **options(
            folders=(), expected_bot_id=None, generation=99))
        await app.loop.drain()
        pump()
        scope = future.result()
        req = BatchRequest(scope, catalog.folders, ("赞助",))

        def read():
            return submit_batch(app, account, "restore", request=req, status=Mock(), cancel=threading.Event())

        client.get_me.reset_mock()
        current = read()
        await app.loop.drain()
        pump()
        assert current.result() == "disk-only"
        restore.assert_called_once()
        restore.reset_mock()
        if changed == "during_read":
            restore.side_effect = lambda **_: setattr(host, "client", replacement)
            stale = read()
            await app.loop.drain()
            pump()
            with pytest.raises(LoginChanged, match="重新读取文件夹"):
                stale.result()
            restore.assert_called_once()
        else:
            if changed == "runtime":
                app._extra_runtimes[owner.id] = SimpleNamespace(**vars(runtime))
            elif changed == "session":
                client.session = object()
            elif changed == "telegram_id":
                client._self_id = 456
            else:
                host.client = replacement
            with pytest.raises(LoginChanged, match="重新读取文件夹"):
                read()
            restore.assert_not_called()
        client.get_me.assert_not_awaited()
        replacement.get_me.assert_not_awaited()

    asyncio.run(scenario())


def test_transfer_graceful_runtime_drain_is_distinct_from_interrupt(tmp_path, monkeypatch):
    from tests.test_manual_account_actions import manual_app
    from tgdl import miaomiao_bot, miaomiao_batch, miaomiao_queue
    from tgdl.miaomiao_bot import Catalog, Folder, Item, Manifest
    from tgdl.miaomiao_bridge import BatchRequest, submit_batch

    app, owner, runtime, pump, _ = manual_app(tmp_path)
    app._slots = object()
    app._miaomiao_button = Mock()
    runtime.client = SimpleNamespace(get_me=AsyncMock(return_value=SimpleNamespace(id=123)))
    bind(monkeypatch, tmp_path, owner.id)
    folder = Folder(1, "folder", 1, 1)
    item = Item(folder, 10, None, 100, "video", "a.mp4", 111, message_day="20261216", media_suffix=".mp4")
    manifest = Manifest(70, (item,), 0, (folder,), 1)
    result = miaomiao_batch.BatchResult(manifest, (manifest,), owner.id, 123, 5, (folder,), ("赞助",), "hash", plugin_pin=SMALL.pin)
    monkeypatch.setattr(miaomiao_bot, "list_folders", AsyncMock(return_value=Catalog(70, (folder,))))

    async def check(batch, queue, client, settings, *, cancelled, interrupted, **kwargs):
        assert not interrupted() and not cancelled()
        job = app._queued_active[batch.key]
        job.stop.set()
        assert cancelled() and not interrupted()
        runtime._manual_drain_requested = True
        runtime.stop_event.set()
        runtime.status = "正在停止"
        assert not job.current(app) and cancelled() and not interrupted()
        runtime.client = object()
        assert interrupted()  # same slot, but the connection is gone
        runtime.client = client
        runtime._manual_drain_requested = False
        assert interrupted()
        runtime._manual_drain_requested = True
        job.interrupted.set()
        assert interrupted()
        return miaomiao_queue.DownloadReport(0, 0, 0, 1)

    monkeypatch.setattr("tgdl.manual_queue_ui.data_dir", lambda: tmp_path)
    runner = AsyncMock(side_effect=check)
    app._register_download_source(miaomiao_queue.SOURCE_KEY, runner)

    async def scenario():
        future = app._submit_miaomiao_trial(owner.id, "folders", **options(
            folders=(), expected_bot_id=None, generation=5))
        await app.loop.drain()
        pump()
        req = BatchRequest(future.result(), (folder,), ("赞助",))
        submitted = submit_batch(app, owner.id, "download", request=req, completed=result,
                                 ticket=req.ticket(result, (item,)), cancel=threading.Event(), status=Mock())
        await app.loop.drain()
        pump()
        batch = submitted.result()
        await app.loop.drain()
        pump()
        assert runner.await_count == 1 and not app._manual_jobs
        assert app._manual_queue.get(batch.key, owner.id) == batch

    asyncio.run(scenario())

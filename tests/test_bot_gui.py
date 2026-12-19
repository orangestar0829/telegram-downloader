"""The Bot page inside the application: account ownership, interruption, exit prompts and handoff.

Synthetic accounts and Bots only; no real Telegram session.
"""
import asyncio
from concurrent.futures import Future
from types import SimpleNamespace
import threading
from unittest.mock import AsyncMock, Mock

import pytest

from tests.bot_fixtures import SMALL
from tgdl import bot_session
from tgdl.gui import _App
from tgdl.manual_action import ManualAction
from tgdl.bot_scan import BotError, Catalog, Folder, Item, Manifest


def ctx(account):
    return bot_session.BotContext(account, SMALL, "@test_bot", ("赞助",), "测试 Bot")


@pytest.fixture(autouse=True)
def isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(bot_session, "data_dir", lambda: tmp_path)
    monkeypatch.setattr("tgdl.gui.data_dir", lambda: tmp_path)


@pytest.mark.parametrize("state", ["_account_cleanup_pending", "_removed_account_ids"])
def test_bot_jobs_cannot_reuse_an_account_after_cleanup(tmp_path, state):
    from tests.test_manual_account_actions import manual_app

    app, owner, _, _, _ = manual_app(tmp_path)
    app._bot_job_button = Mock()
    job = app._pin_manual_action()
    login = bot_session.LoginPin.capture(app, job, 91)
    assert login.current()
    setattr(app, state, {owner.id})
    assert not login.current() and not login.current(draining=True)
    assert app._pin_manual_action() is None
    with pytest.raises(bot_session.TGDLInputError):
        bot_session.read_catalog(app, ctx(owner.id), status=Mock(), cancel=threading.Event())
    assert not app.loop.tasks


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


def test_interrupt_targets_only_the_current_bot_job_and_awaits_cleanup(tmp_path, monkeypatch):
    from tests.test_manual_account_actions import manual_app

    app, owner, runtime, pump, _ = manual_app(tmp_path)
    app._bot_job_button = Mock()
    runtime.client = SimpleNamespace(get_me=AsyncMock(return_value=SimpleNamespace(id=321)))

    async def scenario():
        started, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def pending(*args, **kwargs):
            try:
                started.set()
                await asyncio.Future()
            finally:
                cleaning.set()
                await release.wait()

        monkeypatch.setattr(bot_session, "list_folders", pending)
        cancel = threading.Event()
        future = bot_session.read_catalog(app, ctx(owner.id), status=Mock(), cancel=cancel)
        try:
            await asyncio.wait_for(started.wait(), 2)
            job = app._manual_jobs[app._bot_job_button]
            app._interrupt_bot_job(threading.Event())  # A stale request.
            assert not job.interrupted.is_set()
            app._switch_main_account("default")
            cancel.set()
            app._interrupt_bot_job(cancel)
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
def test_bot_job_error_logs_only_safe_details_for_its_owner(tmp_path, monkeypatch, expected):
    from tests.test_manual_account_actions import manual_app

    app, owner, runtime, pump, _ = manual_app(tmp_path)
    app._bot_job_button = Mock()
    app._log_account = Mock()  # Switching accounts would cancel the job; only its own log matters.
    runtime.client = SimpleNamespace(get_me=AsyncMock(return_value=SimpleNamespace(id=321)))
    error = BotError("菜单已变化") if expected else RuntimeError("private details")
    monkeypatch.setattr(bot_session, "list_folders", AsyncMock(side_effect=error))

    async def scenario():
        future = bot_session.read_catalog(app, ctx(owner.id), status=Mock(), cancel=threading.Event())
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
    app._bot_job_button = object()
    job = ManualAction("default", object(), None, None)
    job.bot_label = "Bot 扫描"
    app._manual_jobs = {app._bot_job_button: job}
    return app, job


def test_bot_only_exit_and_account_cancel_never_claim_a_file_is_downloading():
    app, job = exit_app()
    prompt = app.messagebox.askyesno
    prompt.return_value = False
    app._confirm_cancel_current_download()
    assert "Bot 扫描" in prompt.call_args.args[1] and "手动任务" not in prompt.call_args.args[1]
    app._on_close()
    assert "停止Bot 扫描" in prompt.call_args.args[1] and "下载" not in prompt.call_args.args[1]
    assert prompt.call_args.kwargs["default"] == "no"
    assert not app._closing and not job.interrupted.is_set()
    prompt.return_value = True
    app._on_close()
    app.messagebox.askyesnocancel.assert_not_called()
    assert app._closing and job.interrupted.is_set()
    assert "下载" not in app._log.call_args.args[0]


@pytest.mark.parametrize("decision", [None, True, False])
def test_mixed_exit_warns_about_bot_but_preserves_download_choices(decision):
    app, job = exit_app()
    transfer = ManualAction("default", object(), None, None, transfer=True)
    app._manual_jobs[object()] = transfer
    app._download_future = Future()
    app.messagebox.askyesnocancel.return_value = decision
    app._on_close()
    prompt = app.messagebox.askyesnocancel.call_args.args[1]
    assert "停止Bot 扫描" in prompt and "等待已开始的文件" in prompt
    assert app._closing == job.interrupted.is_set() == transfer.stop.is_set() == (decision is not None)
    assert transfer.interrupted.is_set() == (decision is False)
    app._finish_close.assert_not_called()


def test_catalog_scan_and_one_click_handoff_to_the_download_queue(tmp_path, monkeypatch):
    from tests.test_manual_account_actions import manual_app
    from tgdl import bot_queue

    app, owner, runtime, pump, _ = manual_app(tmp_path)
    monkeypatch.setattr("tgdl.manual_queue_ui.data_dir", lambda: tmp_path)

    async def one_saved(_batch, _queue, _client, _settings, *, on_saved, **kwargs):
        on_saved("[下载完成] 20261216_888.jpg | 1 KiB | 普通下载")
        return bot_queue.DownloadReport(1, 0, 0, 0)

    runner = AsyncMock(side_effect=one_saved)
    app._register_download_source(bot_queue.SOURCE_KEY, runner)
    runtime.client = SimpleNamespace(get_me=AsyncMock(return_value=SimpleNamespace(id=321)))
    app._slots = object()
    app._bot_job_button = Mock()
    folder = Folder(1, "海", 1, 1)
    catalog = Catalog(70, (folder,))
    item = Item(folder, 100, None, 1024, "photo", "a.jpg", 888, message_day="20261216", media_suffix=".jpg")
    manifest = Manifest(70, (item,), 0, (folder,), 1)
    monkeypatch.setattr(bot_session, "list_folders", AsyncMock(return_value=catalog))

    async def scenario():
        listed = bot_session.read_catalog(app, ctx(owner.id), status=Mock(), cancel=threading.Event())
        assert not app._manual_jobs[app._bot_job_button].transfer
        await app.loop.drain()
        pump()
        user, read, _ = listed.result()
        assert (user, read) == (321, catalog) and not app._manual_jobs

        future = bot_session.enqueue(app, ctx(owner.id), user=321, manifest=manifest, items=(item,))
        assert not app._manual_transfer_busy() and app._bot_job_button not in app._manual_jobs
        await app.loop.drain()
        batch = future.result()
        assert app._manual_queue.get(batch.key, owner.id) == batch
        ticket = bot_queue.unpack_ticket(batch)
        assert ticket.paths == ((("Bot", "测试 Bot", "海"), "20261216_888"),)
        runner.assert_not_awaited()
        pump()
        assert app._manual_transfer_busy()
        await app.loop.drain()
        pump()
        assert not app._manual_jobs and not app._manual_transfer_busy()
        runner.assert_awaited_once()
        assert runner.await_args.args[:3] == (batch, app._manual_queue, runtime.client)
        saved = [line for account, line in app.logs if account == owner.id and "[下载完成]" in line]
        assert saved == ["[手动下载] [测试 Bot] [下载完成] 20261216_888.jpg | 1 KiB | 普通下载"]
        runtime.client.get_me.return_value = SimpleNamespace(id=322)
        stale = bot_session.enqueue(app, ctx(owner.id), user=321, manifest=manifest, items=(item,))
        await app.loop.drain()
        pump()
        with pytest.raises(ValueError, match="账号连接"):
            stale.result()
        runner.assert_awaited_once()
        app._switch_main_account("default")
        with pytest.raises(ValueError, match="账号已切换"):
            bot_session.enqueue(app, ctx(owner.id), user=321, manifest=manifest, items=(item,))
        assert not app._manual_jobs

    asyncio.run(scenario())


def test_bot_transfer_exit_does_not_describe_itself_as_a_scan():
    app, job = exit_app()
    job.transfer = True
    job.bot_label = "Bot 加入下载"
    app._download_future = Future()
    app.messagebox.askyesno.return_value = False
    app._confirm_cancel_current_download()
    prompt = app.messagebox.askyesno.call_args.args[1]
    assert "Bot 加入下载" in prompt and "扫描" not in prompt and "手动任务" not in prompt
    app.messagebox.askyesnocancel.return_value = None
    app._on_close()
    prompt = app.messagebox.askyesnocancel.call_args.args[1]
    assert "等待已开始的文件" in prompt and "扫描" not in prompt
    assert not job.interrupted.is_set()

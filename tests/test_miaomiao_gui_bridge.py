import asyncio
from concurrent.futures import Future
from types import SimpleNamespace
import threading
from unittest.mock import AsyncMock, Mock

import pytest

from tgdl.gui import _App
from tgdl.manual_action import ManualAction


def options(**overrides):
    parts = dict(bot="@test_bot", folders=("one",), keywords=("赞助",),
                 expected_bot_id=70, status=Mock(), cancel=threading.Event())
    parts.update(overrides)
    return parts


def app_for_trial():
    app = _App.__new__(_App)
    app._selected_view_account = Mock(return_value="alpha")
    app._pin_manual_action = Mock(return_value=SimpleNamespace(client=object()))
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


def test_approved_single_folder_uses_manual_action_without_transfer(monkeypatch):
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
        job.client, "@test_bot", ("one",), ("赞助",), expected_bot_id=70,
        progress=opts["status"], cancelled=opts["cancel"].is_set,
    )


def test_interrupt_targets_only_the_current_trial_and_awaits_cleanup(tmp_path, monkeypatch):
    from tests.test_manual_account_actions import manual_app
    from tgdl import miaomiao_bot

    app, owner, runtime, pump, _ = manual_app(tmp_path)
    app._miaomiao_button = Mock()

    async def scenario():
        started, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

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
    assert "妙妙屋 Bot 试跑" in prompt.call_args.args[1] and "手动任务" not in prompt.call_args.args[1]
    app._on_close()
    assert "停止妙妙屋 Bot 试跑" in prompt.call_args.args[1] and "下载" not in prompt.call_args.args[1]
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
    assert "停止妙妙屋 Bot 试跑" in prompt and "等待已开始的文件" in prompt
    assert app._closing == trial.interrupted.is_set() == transfer.stop.is_set() == (decision is not None)
    assert transfer.interrupted.is_set() == (decision is False)
    app._finish_close.assert_not_called()

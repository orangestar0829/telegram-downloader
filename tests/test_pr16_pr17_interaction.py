"""Offline account deletion vs. Bot's GUI, worker and on-disk ownership."""
import asyncio
from contextlib import closing
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from tests.bot_fixtures import SMALL, enabled
from tests.test_account_delete_lifecycle import _begin, _connected, _retained, _stopped
from tests.test_miaomiao_ui import dialog
from tests.test_parse_single_flight import SubmittedLoop
from tgdl import miaomiao_batch as batch, miaomiao_queue as queue, miaomiao_ui as ui
from tgdl.accounts import AccountRegistry, DEFAULT_ACCOUNT
from tgdl.errors import TGDLInputError
from tgdl.miaomiao_bot import Catalog, Folder, Item, Manifest
from tgdl.miaomiao_bridge import BatchRequest, CatalogScope, LoginPin, run_queued_batch, submit_batch
from tgdl.miaomiao_preferences import BotPreferences
from tgdl.slots import SlotCoordinator


@pytest.fixture
def case(tmp_path, monkeypatch):
    c = _connected(tmp_path)
    enabled(tmp_path, c.key, SMALL)
    enabled(tmp_path, DEFAULT_ACCOUNT, SMALL)
    c.app.loop = SubmittedLoop()
    c.app._miaomiao_button = Mock()
    c.app._download_future = c.app._download_task = None
    c.runtime.client = SimpleNamespace(session=object(), get_me=AsyncMock(return_value=SimpleNamespace(id=321)))
    monkeypatch.setattr("tgdl.miaomiao_bridge.data_dir", lambda: tmp_path)
    monkeypatch.setattr(queue, "data_dir", lambda: tmp_path)
    monkeypatch.setattr("tgdl.manual_queue_ui.data_dir", lambda: tmp_path)
    c.app._slots = SlotCoordinator()
    c.app._register_download_source(queue.SOURCE_KEY, run_queued_batch)
    return c


def _request(app):
    job = app._pin_manual_action()
    folder = Folder(1, "海", 1, 1)
    scope = CatalogScope(Catalog(70, (folder,)), job.account, 321, "@example_bot", 1,
                         job.settings.download_dir, LoginPin.capture(app, job, 321), SMALL.pin)
    req = BatchRequest(scope, (folder,), ("赞助", "广告"))
    item = Item(folder, 100, None, 4, "video", "sea.mp4", 888, message_day="20261216", media_suffix=".mp4")
    part = Manifest(70, (item,), 0, (folder,), 1)
    result = batch.BatchResult(part, (part,), job.account, 321, 1, req.selected, req.keywords, "hash", plugin_pin=SMALL.pin)
    return req, result, req.ticket(result, (item,))


def _submit(app, action, reviewed):
    request, result, ticket = reviewed
    approval = dict(completed=result, ticket=ticket) if action == "download" else {}
    return submit_batch(app, request.scope.account_id, action, request=request,
                        status=Mock(), cancel=Event(), **approval)


@pytest.mark.parametrize("action", ["scan", "restore", "cancel-restore", "download"])
def test_nested_delete_prompt_rechecks_bot_until_tk_retires_job(case, monkeypatch, action):
    """Start a Bot task from the nested event loop, not a fabricated busy flag."""
    app = case.app
    reviewed = _request(app)
    cancel = action == "cancel-restore"

    async def scenario():
        loop = asyncio.get_running_loop()
        started, release = asyncio.Event(), Event()

        def read(*args, **kwargs):
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            return reviewed[1]

        async def run(*args, **kwargs):
            return await asyncio.to_thread(read)

        monkeypatch.setattr(batch, "restore_batch", read)
        monkeypatch.setattr(batch, "scan_selected", run)
        if action == "download":
            # Exercise the real consent/SQLite boundary, not a Bot-private transfer.
            accept = app._manual_queue.accept
            def persist(*args, **kwargs):
                read()
                return accept(*args, **kwargs)
            monkeypatch.setattr(app._manual_queue, "accept", persist)
            monkeypatch.setattr(app, "_schedule_queued_downloads", Mock())
        with monkeypatch.context() as patch:
            def while_confirming(*args, **kwargs):
                _submit(app, "restore" if cancel else action, reviewed)
                return True

            patch.setattr(app.messagebox, "askyesno", while_confirming)
            app._confirm_delete_account(case.key, case.win)
        try:
            assert case.notices and not case.win.destroyed and not case.runtime.stop_event.is_set()
            _retained(case)
            await asyncio.wait_for(started.wait(), timeout=3)
            job, = app._manual_jobs.values()
            assert job in case.runtime.manual_actions and not job.transfer
            assert (app._miaomiao_button in app._manual_jobs) == (action != "download")
            if cancel:
                app._interrupt_miaomiao_trial(job.stop)
                # Dispatch the thread-safe cancel, then deliver it to the coroutine.
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                assert job.interrupted.is_set() and job in case.runtime.manual_actions
            app._confirm_delete_account(case.key, case.win)
            _retained(case)
        finally:
            release.set()
            await app.loop.drain()
        if cancel:
            assert app.loop.futures[0].cancelled()
        elif action == "download":
            accepted = app.loop.futures[0].result()
            assert app._manual_queue.get(accepted.key, case.key) == accepted
        else:
            assert app.loop.futures[0].result() is reviewed[1]
        assert not case.runtime.manual_actions
        app._confirm_delete_account(case.key, case.win)
        assert not case.prompts and len(case.notices) == 3
        _retained(case)
        while case.timers:
            case.timers.pop(0)()
        assert not app._manual_jobs
        if action == "download":
            app._confirm_delete_account(case.key, case.win)
            assert "下载待办" in case.notices[-1][1]
            _retained(case)
            # This is the same durable intent as the UI's explicit "取消剩余".
            app._queued_ready.pop(accepted.key)
            app._manual_queue.cancel(accepted.key, case.key)
        poll = _begin(case)
        _stopped(case)
        poll()
        assert not case.session.exists()

    asyncio.run(scenario())


def _select_bot_tab(app):
    app._bot_page = Mock()
    app.feature_tabs = Mock()
    app.feature_tabs.select.return_value = str(app._bot_page)


def test_embedded_idle_tab_does_not_block_delete_but_constructor_and_modal_do(case, dialog, monkeypatch):
    app = case.app
    request, _result, _ticket = _request(app)
    _select_bot_tab(app)
    relayout = app._queue_bot_layout = Mock()

    def open_dialog(parent, label, submit, *, interrupt, batch_submit, embedded, preferences,
                    account_current, layout_changed):
        app._confirm_delete_account(case.key, case.win)  # Tk may reenter during construction.
        assert embedded and preferences.path.name == "miaomiao.json"
        assert layout_changed is relayout
        dialog._submit, dialog._batch_submit = submit, batch_submit
        dialog._embedded = embedded
        dialog.window.winfo_exists.return_value = True
        dialog.window.destroy.side_effect = lambda: setattr(dialog.window.winfo_exists, "return_value", False)
        return dialog

    monkeypatch.setattr(ui, "MiaomiaoDialog", open_dialog)
    app._open_miaomiao_trial()
    assert len(case.notices) == 1 and not case.prompts and not case.win.destroyed
    assert app._account_delete_blocker(case.key) is None  # A permanent, idle tab is not work.
    dialog._confirming = True  # The nested resume confirmation spans Tk events.
    app._confirm_delete_account(case.key, case.win)
    assert len(case.notices) == 2 and not case.prompts and not app.loop.tasks
    _retained(case)
    dialog._confirming = False
    app.feature_tabs.select.return_value = ".other-page"
    poll = _begin(case)
    _stopped(case)
    poll()
    assert not case.session.exists()
    with pytest.raises(TGDLInputError):
        dialog._submit("folders", bot="@example_bot", folders=(), keywords=request.keywords,
                       status=Mock(), cancel=Event(), expected_bot_id=None).result(timeout=0)
    assert not app.loop.tasks


def test_delete_reservation_fences_stale_bot_callbacks_even_before_account_switch(case, monkeypatch):
    app = case.app
    reviewed = _request(app)
    constructor = Mock()
    observed = []
    monkeypatch.setattr(ui, "MiaomiaoDialog", constructor)

    def during_close():
        observed.append((app._selected_view_account(), app._account_deleting(case.key),
                         reviewed[0].scope.login.current()))
        app._open_miaomiao_trial()
        for action in ("scan", "restore", "download"):
            with pytest.raises(TGDLInputError):
                _submit(app, action, reviewed)

    case.win.destroy = during_close
    poll = _begin(case)
    assert observed == [(case.key, True, False)]
    constructor.assert_not_called()
    _stopped(case)
    poll()
    assert not case.session.exists() and not app.loop.tasks


@pytest.mark.parametrize("state", ["idle", "busy", "confirming"])
def test_reopening_bot_on_another_account_does_not_rebind_old_page(case, monkeypatch, state):
    app = case.app
    _select_bot_tab(app)
    old, new = Mock(), Mock()
    for page in old, new:
        page.busy, page._confirming, page._closing, page._scope = False, False, False, None
        page.window.winfo_exists.return_value = True
    old.busy, old._confirming = state == "busy", state == "confirming"
    def close():
        if not old.busy:
            old.window.winfo_exists.return_value = False
    old.close.side_effect = close
    factory = Mock(side_effect=[old, new])
    monkeypatch.setattr(ui, "MiaomiaoDialog", factory)
    app._open_miaomiao_trial()
    app._switch_main_account(DEFAULT_ACCOUNT)
    if state != "idle":
        assert app._miaomiao_dialog is old and factory.call_count == 1
        assert old.close.call_count == (1 if state == "busy" else 0)
        if state == "busy":
            old.window.winfo_exists.return_value = False  # Original owner's cleanup retired it.
        else:
            old._confirming = False  # The original modal has returned.
        case.timers.pop(0)()
    else:
        old.close.assert_called_once()
    assert app._miaomiao_dialog is new and factory.call_count == 2
    assert app._miaomiao_dialog_account == DEFAULT_ACCOUNT


def test_other_accounts_confirmed_bot_transfer_survives_delete(case, tmp_path):
    app = case.app
    app._switch_main_account(DEFAULT_ACCOUNT)
    app.client = SimpleNamespace(get_me=AsyncMock(return_value=SimpleNamespace(id=321)))
    app.settings = SimpleNamespace(download_dir=tmp_path)
    reviewed = _request(app)
    report = queue.DownloadReport(1, 0, 0, 0)
    async def run(batch, store, _client, _settings, **controls):
        store.completed(batch, 0)
        return report
    download = AsyncMock(side_effect=run)
    app._register_download_source(queue.SOURCE_KEY, download)

    async def scenario():
        future = _submit(app, "download", reviewed)
        app._switch_main_account(case.key)
        poll = _begin(case)
        _stopped(case)
        poll()
        assert not case.session.exists() and not case.notices
        await app.loop.drain()
        accepted = future.result()
        assert accepted.account == DEFAULT_ACCOUNT
        assert app._manual_queue.get(accepted.key, DEFAULT_ACCOUNT) == accepted
        download.assert_not_awaited()
        while case.timers:
            case.timers.pop(0)()
        await app.loop.drain()
        while case.timers:
            case.timers.pop(0)()
        download.assert_awaited_once()
        assert download.await_args.args[0] == accepted and download.await_args.args[2] is app.client
        assert not app._manual_queue.pending(DEFAULT_ACCOUNT)

    asyncio.run(scenario())


def test_delete_keeps_bot_media_and_both_ledgers_without_adopting_them_on_readd(case, tmp_path):
    request, result, ticket = _request(case.app)
    item, = ticket.selected_items
    clip = case.session.parent / "Bot" / "70" / "1-1" / "videos" / item.file_name
    clip.parent.mkdir(parents=True)
    clip.write_bytes(b"data")
    prefs = BotPreferences(tmp_path, case.key)
    prefs.remember("@example_bot")
    options = dict(bot_username=ticket.bot_username, catalog=request.scope.catalog,
                   selected=request.selected, keywords=request.keywords, account_id=case.key,
                   telegram_id=ticket.user_id, generation=1, checkpoint_dir=tmp_path / "miaomiao", plugin=SMALL)
    empty, path = batch._plan(**options)
    batch._save(path, empty, result.manifest, item.message_id)
    with closing(queue._Journal(ticket)) as ledger:
        ledger.enqueue(ticket)
        assert ledger.mark_saved(70, item.message_id, item.kind, clip)
    poll = _begin(case)
    _stopped(case)
    poll()
    assert not case.session.exists() and not prefs.path.exists() and clip.read_bytes() == b"data"
    registry = AccountRegistry(tmp_path)
    assert case.account not in registry.accounts()
    added = registry.add(case.account.name)
    assert added.id != case.key
    assert batch.restore_batch(**options).manifest.items[0].media_id == item.media_id
    with closing(queue._Journal(ticket)) as ledger:
        assert ledger.saved(70, item)
    options["account_id"] = added.id
    assert batch.restore_batch(**options) is None
    new_ticket = queue.prepare_download(
        ticket.manifest, ticket.selected_items, account_id=added.id, user_id=ticket.user_id,
        bot_username=ticket.bot_username, keywords=ticket.keywords, output_dir=ticket.output_dir, plugin_pin=SMALL.pin)
    with closing(queue._Journal(new_ticket)) as ledger:
        ledger.enqueue(new_ticket)
        assert not ledger.saved(70, item)

"""Offline account deletion vs. the Bot page, its jobs and on-disk ownership."""
import asyncio
from contextlib import closing
from threading import Event
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from tests.bot_fixtures import SMALL
from tests.test_account_delete_lifecycle import _begin, _connected, _retained, _stopped
from tests.test_parse_single_flight import SubmittedLoop
from tgdl import bot_session, bot_queue as queue
from tgdl.accounts import AccountRegistry, DEFAULT_ACCOUNT
from tgdl.bot_state import BotState, FolderResult
from tgdl.errors import TGDLInputError
from tgdl.bot_scan import Catalog, Folder, Item, Manifest
from tgdl.slots import SlotCoordinator

FOLDER = Folder(1, "海", 1, 1)
CATALOG = Catalog(70, (FOLDER,))
ITEM = Item(FOLDER, 100, None, 4, "video", "sea.mp4", 888, message_day="20261216", media_suffix=".mp4")
MANIFEST = Manifest(70, (ITEM,), 0, (FOLDER,), 1)


@pytest.fixture
def case(tmp_path, monkeypatch):
    c = _connected(tmp_path)
    c.app.loop = SubmittedLoop()
    c.app._bot_job_button = Mock()
    c.app._download_future = c.app._download_task = None
    c.runtime.client = SimpleNamespace(session=object(), get_me=AsyncMock(return_value=SimpleNamespace(id=321)))
    monkeypatch.setattr(bot_session, "data_dir", lambda: tmp_path)
    monkeypatch.setattr(queue, "data_dir", lambda: tmp_path)
    monkeypatch.setattr("tgdl.manual_queue_ui.data_dir", lambda: tmp_path)
    c.app._slots = SlotCoordinator()
    c.app._register_download_source(queue.SOURCE_KEY, bot_session.run_queued_batch)
    return c


def ctx(account):
    return bot_session.BotContext(account, SMALL, "@example_bot", ("赞助", "广告"), "示例")


def _submit(app, action, account):
    if action in ("catalog", "cancel-catalog"):
        return bot_session.read_catalog(app, ctx(account), status=Mock(), cancel=Event())
    if action == "scan":
        return bot_session.scan(app, ctx(account), user=321, catalog=CATALOG, folders=(FOLDER,),
                                status=Mock(), cancel=Event(), on_folder=Mock())
    return bot_session.enqueue(app, ctx(account), user=321, manifest=MANIFEST, items=(ITEM,))


@pytest.mark.parametrize("action", ["catalog", "scan", "cancel-catalog", "download"])
def test_nested_delete_prompt_rechecks_bot_until_tk_retires_job(case, monkeypatch, action):
    """Start a Bot task from the nested event loop, not a fabricated busy flag."""
    app = case.app
    cancel = action == "cancel-catalog"

    async def scenario():
        loop = asyncio.get_running_loop()
        started, release = asyncio.Event(), Event()

        def read(*args, **kwargs):
            loop.call_soon_threadsafe(started.set)
            assert release.wait(5)
            return CATALOG

        async def listing(*args, **kwargs):
            return await asyncio.to_thread(read)

        async def scanning(*args, **kwargs):
            await asyncio.to_thread(read)
            return MANIFEST, None

        monkeypatch.setattr(bot_session, "list_folders", listing)
        monkeypatch.setattr(bot_session, "_scan_folder", scanning)
        monkeypatch.setattr(bot_session, "resolve_bot", AsyncMock(return_value=SimpleNamespace(id=70)))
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
                _submit(app, action, case.key)
                return True

            patch.setattr(app.messagebox, "askyesno", while_confirming)
            app._confirm_delete_account(case.key, case.win)
        try:
            assert case.notices and not case.win.destroyed and not case.runtime.stop_event.is_set()
            _retained(case)
            await asyncio.wait_for(started.wait(), timeout=3)
            job, = app._manual_jobs.values()
            assert job in case.runtime.manual_actions and not job.transfer
            assert (app._bot_job_button in app._manual_jobs) == (action != "download")
            if cancel:
                job.stop.set()
                app._interrupt_bot_job(job.stop)
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                assert job.interrupted.is_set()  # No disk write to drain: it can retire at once.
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
        elif action == "scan":
            assert app.loop.futures[0].result().finished == 1
        else:
            assert app.loop.futures[0].result()[1] == CATALOG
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
            app._queued_ready.pop(accepted.key)
            app._manual_queue.cancel(accepted.key, case.key)
        poll = _begin(case)
        _stopped(case)
        poll()
        assert not case.session.exists()

    asyncio.run(scenario())


def test_idle_bot_page_does_not_block_delete_but_a_running_job_does(case):
    app = case.app
    app._bot_view = SimpleNamespace(account=case.key, busy=False, winfo_exists=lambda: True)
    assert app._account_delete_blocker(case.key) is None  # A permanent, idle tab is not work.
    app._bot_view.busy = True
    assert "Bot" in app._account_delete_blocker(case.key)
    app._bot_view.account = DEFAULT_ACCOUNT
    assert app._account_delete_blocker(case.key) is None


def test_delete_reservation_fences_stale_bot_callbacks_even_before_account_switch(case):
    app = case.app
    observed = []

    def during_close():
        observed.append((app._selected_view_account(), app._account_deleting(case.key)))
        for action in ("catalog", "scan", "download"):
            with pytest.raises(TGDLInputError):
                _submit(app, action, case.key)

    case.win.destroy = during_close
    poll = _begin(case)
    assert observed == [(case.key, True)]
    _stopped(case)
    poll()
    assert not case.session.exists() and not app.loop.tasks


def test_switching_accounts_moves_the_one_bot_page_and_stops_the_old_accounts_job(case):
    app = case.app
    view = app._bot_view = Mock()
    view.winfo_exists.return_value = True
    job = app._pin_manual_action()
    job.bot_label = "Bot 扫描"
    app._manual_jobs = {app._bot_job_button: job}
    app._switch_main_account(DEFAULT_ACCOUNT)
    view.set_account.assert_called_with(DEFAULT_ACCOUNT)
    assert job.interrupted.is_set()


def test_other_accounts_confirmed_bot_transfer_survives_delete(case, tmp_path):
    app = case.app
    app._switch_main_account(DEFAULT_ACCOUNT)
    app.client = SimpleNamespace(get_me=AsyncMock(return_value=SimpleNamespace(id=321)))
    app.settings = SimpleNamespace(download_dir=tmp_path)
    report = queue.DownloadReport(1, 0, 0, 0)

    async def run(batch, store, _client, _settings, **controls):
        store.completed(batch, 0)
        return report

    download = AsyncMock(side_effect=run)
    app._register_download_source(queue.SOURCE_KEY, download)

    async def scenario():
        future = _submit(app, "download", DEFAULT_ACCOUNT)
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


def test_delete_clears_bot_progress_but_keeps_media_and_records_without_adopting_them(case, tmp_path):
    ticket = queue.prepare_download(MANIFEST, (ITEM,), account_id=case.key, user_id=321,
                                    bot_username="@example_bot", keywords=("赞助",), output_dir=tmp_path)
    clip = case.session.parent / "Bot" / "70" / "1-1" / "videos" / "20261216_888.mp4"
    clip.parent.mkdir(parents=True)
    clip.write_bytes(b"data")
    state = BotState(tmp_path, case.key, 70)
    state.save_folder(321, FolderResult(FOLDER, "done", "2026-12-17 10:00", "", MANIFEST, (100,), ("赞助",)))
    assert state.path.exists()
    with closing(queue._Journal(ticket)) as ledger:
        ledger.enqueue(ticket)
        assert ledger.mark_saved(70, ITEM.message_id, ITEM.kind, clip)
    poll = _begin(case)
    _stopped(case)
    poll()
    assert not case.session.exists() and not state.path.exists() and clip.read_bytes() == b"data"
    registry = AccountRegistry(tmp_path)
    assert case.account not in registry.accounts()
    added = registry.add(case.account.name)
    assert added.id != case.key
    with closing(queue._Journal(ticket)) as ledger:
        assert ledger.saved(70, ITEM)
    assert BotState(tmp_path, added.id, 70).load() == (None, None, "", {})
    new_ticket = queue.prepare_download(MANIFEST, (ITEM,), account_id=added.id, user_id=321,
                                        bot_username="@example_bot", keywords=("赞助",), output_dir=tmp_path)
    with closing(queue._Journal(new_ticket)) as ledger:
        ledger.enqueue(new_ticket)
        assert not ledger.saved(70, ITEM)

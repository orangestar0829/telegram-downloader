"""Exercise real desktop action handlers with isolated saved profiles and no Telegram."""
import asyncio
import threading
from types import SimpleNamespace as NS

import pytest

from tests.test_main_account_switch import Var
from tests.test_parse_single_flight import parse_app
from tgdl import downloader, gui
from tgdl.account_context import current_account_id
from tgdl.config import update_env
from tgdl.downloader import DownloadStats
from tgdl.history import DownloadHistory, PendingMedia
from tgdl.slots import SlotCoordinator, make_plan


def manual_app(tmp_path):
    app, b, pump = parse_app(tmp_path)
    runtime = app._extra_runtimes[b.id]
    runtime.stop_event = threading.Event()
    runtime.manual_actions = set()
    runtime.active_count = 0
    app._link_jobs = {}
    app._download_future = app._download_task = None
    app._stop_download = threading.Event()
    app._applied_media_settings = (2, 0, 1, 0)
    app._types_string = lambda: "video"
    app.g_limit = Var("3")
    app.dl_limit = Var("7")
    app.p_limit = Var("11")
    app._selected_target = app.manual_var.get
    errors = []
    app.messagebox.showwarning = lambda *x: errors.append(x)
    app.messagebox.showinfo = lambda *x: errors.append(x)
    app._log_account = lambda a, s: app.logs.append((a, s))
    app._log_download_account = lambda a, s: app.logs.append((a, s))
    app._update_download_progress = lambda *_: None
    primary_ready = app._ensure_client

    async def primary():
        assert current_account_id.get() == "default", "a secondary operation opened the primary session"
        return await primary_ready()

    app._ensure_client = primary
    update_env({"temp_download_dir": str(tmp_path / "b-cache"), "chunk_concurrency": "3",
                "media_retries": "1"}, app._account_registry.env_path(b.id), partial=True)
    app._switch_main_account(b.id)
    app.manual_var.set("@b_channel")
    return app, b, runtime, pump, errors


@pytest.mark.parametrize("operation", ["batch", "parse"])
def test_switch_after_click_keeps_secondary_session_target_and_saved_options(tmp_path, monkeypatch, operation):
    app, b, runtime, pump, errors = manual_app(tmp_path)
    # A visible, unapplied draft must not override the saved configuration.
    app.media_concurrency_var.set("8")
    recorded = []
    progress = []
    app._update_download_progress = lambda *args: progress.append(args[0])

    async def run(client, **kwargs):
        recorded.append((current_account_id.get(), client, kwargs))
        if operation == "batch":
            kwargs["on_progress"]("item-1", "video", 10, 100, "下载中")

    monkeypatch.setattr(gui, "download_channel" if operation == "batch" else "parse_channel", run)

    async def scenario():
        (app.on_download if operation == "batch" else app.on_parse)()
        app._switch_main_account("default")
        app.manual_var.set("@a_channel")
        await app.loop.drain()
        pump()
        assert len(recorded) == 1, (app.logs, errors)
        owner, client, kwargs = recorded[0]
        assert (owner, client) == (b.id, runtime.client)
        assert kwargs["target"] == "@b_channel"
        assert kwargs["download_dir"] == tmp_path / "b-download"
        if operation == "batch":
            assert progress and progress[0].startswith(b.id + ":")
            assert kwargs["limit"] == 7
            assert (kwargs["concurrency"], kwargs["chunk_concurrency"], kwargs["retries"]) == (4, 3, 1)
            assert kwargs["temp_download_dir"] == tmp_path / "b-cache"
        else:
            assert kwargs["limit"] == 11

    asyncio.run(scenario())


def gallery_spies(app, monkeypatch):
    entity = NS(title="B channel")
    member = NS(id=17, kind="video")
    calls = []

    async def resolve(client, target):
        calls.append((current_account_id.get(), client, target))
        return entity

    async def media(client, resolved, **kwargs):
        assert resolved is entity
        assert (kwargs["limit"], kwargs["types"]) == (3, {"video"})
        return [member]

    monkeypatch.setattr(gui, "resolve_channel", resolve)
    monkeypatch.setattr(gui, "list_media", media)
    app._populate_gallery = lambda items: setattr(app, "gallery_cells", [(Var(True), x) for x in items])
    return calls, entity, member


def test_checked_gallery_media_save_stays_with_its_owner(tmp_path, monkeypatch):
    app, b, runtime, pump, errors = manual_app(tmp_path)
    calls, entity, member = gallery_spies(app, monkeypatch)
    saved = []

    async def save(client, selected, **kwargs):
        saved.append((current_account_id.get(), client, selected, kwargs))

    monkeypatch.setattr(gui, "save_items", save)

    async def scenario():
        app.on_load_gallery()
        await app.loop.drain()
        pump()
        assert calls == [(b.id, runtime.client, "@b_channel")], (app.logs, errors)
        assert [item for _, item in app.gallery_cells] == [member]
        app.on_save_selected()
        app._switch_main_account("default")
        await app.loop.drain()
        pump()
        assert len(saved) == 1, (app.logs, errors)
        owner, client, selection, opts = saved[0]
        assert (owner, client, selection) == (b.id, runtime.client, [member])
        assert opts["entity"] is entity
        assert opts["download_dir"] == tmp_path / "b-download"
        assert opts["temp_download_dir"] == tmp_path / "b-cache"
        assert (opts["concurrency"], opts["retries"], opts["chunk_concurrency"]) == (4, 1, 3)
        assert not app.gallery_cells

    asyncio.run(scenario())


def test_delayed_gallery_paint_is_invalid_after_switch_away_and_back(tmp_path, monkeypatch):
    app, b, runtime, pump, errors = manual_app(tmp_path)
    calls, _, _ = gallery_spies(app, monkeypatch)

    async def scenario():
        app.on_load_gallery()
        await app.loop.drain()  # Telegram reply is ready, Tk has not painted it.
        assert calls == [(b.id, runtime.client, "@b_channel")], (app.logs, errors)
        app._switch_main_account("default")
        app._switch_main_account(b.id)
        pump()
        assert not app.gallery_cells
        assert app._gallery_entity is None

    asyncio.run(scenario())


@pytest.mark.parametrize("action", ["on_load_gallery", "on_download", "on_parse"])
def test_disconnected_secondary_never_uses_primary(tmp_path, monkeypatch, action):
    app, _, runtime, pump, errors = manual_app(tmp_path)
    runtime.client = None
    runtime.status = "登录已失效"
    calls = []

    async def forbidden(*args, **kw):
        calls.append(args)

    monkeypatch.setattr(app, "_ensure_client", forbidden)
    for name in ("resolve_channel", "list_media", "parse_channel", "download_channel"):
        monkeypatch.setattr(gui, name, forbidden)

    async def scenario():
        getattr(app, action)()
        await app.loop.drain()
        pump()
        assert not calls
        assert errors or app.logs, "should explain that this account is not connected"

    asyncio.run(scenario())


def test_session_replaced_before_parse_dispatch_does_not_switch_users(tmp_path, monkeypatch):
    app, _, runtime, pump, _ = manual_app(tmp_path)
    calls = []

    async def parse(client, **kwargs):
        calls.append(client)

    monkeypatch.setattr(gui, "parse_channel", parse)

    async def scenario():
        app.on_parse()
        # Same runtime object, different Telegram session before the async task starts.
        runtime.client = object()
        await app.loop.drain()
        pump()
        assert not calls
        assert app.parse_btn.options["state"] == "normal"

    asyncio.run(scenario())


def test_other_account_cancel_cannot_interrupt_an_inflight_secondary_batch(tmp_path, monkeypatch):
    app, b, _, pump, errors = manual_app(tmp_path)
    app._monitor_download_future = None

    async def scenario():
        entered, cleaned = asyncio.Event(), asyncio.Event()
        app.loop.loop = asyncio.get_running_loop()

        async def transfer(*args, **kwargs):
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                cleaned.set()

        monkeypatch.setattr(gui, "download_channel", transfer)
        try:
            app.on_download()
            await asyncio.wait_for(entered.wait(), 1)
            app._switch_main_account("default")
            app._cancel_current_download()
            await asyncio.sleep(0)
            assert not cleaned.is_set(), "cancelling A interrupted B's manual download"
            app._switch_main_account(b.id)
            app._cancel_current_download()
            await asyncio.wait_for(cleaned.wait(), 1)
            await app.loop.drain()
            pump()
        finally:
            await app.loop.close()

    asyncio.run(scenario())


def test_secondary_uses_its_own_remaining_slot_and_respects_shared_leases(tmp_path, monkeypatch):
    slots = SlotCoordinator()
    slots.configure(make_plan([("default", 1, [{"peer_id": 1, "mode": "realtime"}]), ("b", 1, [])]))
    history = DownloadHistory(tmp_path / "history.sqlite3")
    history.enqueue_media([PendingMedia(20, 11, "@t", "T", "video", "11")])
    lease = history.try_claim("default", 20, 11)
    assert lease
    transferred = []

    async def transfer(client, message, *_args, **_kwargs):
        transferred.append(message.id)
        assert not slots.available("b", 1, file_key=(20, 99))
        assert slots.available("default", 1, 1, file_key=(1, 99))
        return None

    async def jobs():
        for mid in (10, 11):
            yield NS(id=mid), tmp_path, str(mid)

    async def scenario():
        stats = DownloadStats()
        await asyncio.wait_for(downloader.download_many(
            None, jobs(), stats=stats, concurrency=1, peer_id=20, account_id="b",
            gui_slots=slots, history=history,
        ), 1)
        assert transferred == [10]
        assert stats.skipped == 1
        assert history.owns_claim("default", 20, 11, token=lease)
        assert slots.available("b", 1, file_key=(20, 99))

    monkeypatch.setattr(downloader, "_download_with_retry", transfer)
    try:
        asyncio.run(scenario())
    finally:
        history.close()


def test_bulk_and_gallery_share_channel_success_but_not_private_group_ids(tmp_path, monkeypatch):
    """Two fake Telegram sessions, real transfer path, files, folder bindings and SQLite."""
    from contextlib import closing
    from telethon.tl.types import ChatForbidden
    from tests.test_message_links import FakeClient, NOW
    from tgdl import browser

    db = tmp_path / "history.sqlite3"
    monkeypatch.setattr("tgdl.history.default_history_path", lambda: db)
    a, b = FakeClient(), FakeClient()
    entity = b.group

    async def resolve(_client, _target):
        return entity

    async def messages(_entity, **_kwargs):
        yield a.reply

    monkeypatch.setattr(downloader, "resolve_channel", resolve)
    a.iter_messages = messages
    slots = SlotCoordinator()
    slots.configure(make_plan([("default", 2, []), ("b", 2, [])]))
    item = browser.MediaItem(b.reply, b.reply.id, "video", NOW)

    async def case():
        nonlocal entity
        # Different output roots rule out local filename checks accidentally hiding bad dedup.
        first = await browser.save_items(
            b, [item], download_dir=tmp_path / "b", title="Shared", entity=entity,
            account_id="b", gui_slots=slots,
        )
        assert first.saved == 1
        assert first.files[0].read_bytes() == b"1234"
        assert first.files[0].is_relative_to(tmp_path / "b")
        with closing(DownloadHistory(db)) as history:
            assert history.contains(entity.id, b.reply.id)
            assert history._connection.execute("""SELECT account_id, source_kind, source_id, peer_id,
                message_id, saved_bytes FROM download_completion_events""").fetchall() == [
                    ("b", "manual", entity.id, entity.id, b.reply.id, 4)]
        second = await downloader.download_channel(
            a, target="@shared", download_dir=tmp_path / "a", types={"video"},
            account_id="default", gui_slots=slots, limit=None, since=None, until=None,
        )
        assert second.saved == 0 and second.skipped == 1
        assert len(b.media_calls) == 1 and not a.media_calls

        # Basic-group message counters, on the other hand, are private to each account.
        # Same local folder, same Telegram peer and message IDs, but both must save.
        entity = ChatForbidden(44, "Local counters")
        root = tmp_path / "both"
        paths = []
        for account, client in (("default", a), ("b", b)):
            result = await browser.save_items(
                client, [item], download_dir=root, title=entity.title, entity=entity,
                account_id=account, gui_slots=slots,
            )
            assert result.saved == 1
            paths.append(result.files[0])
        assert paths[0] != paths[1] and all(p.read_bytes() == b"1234" for p in paths)
        with closing(DownloadHistory(db)) as history:
            assert sorted(history._connection.execute("""SELECT account_id, source_kind, source_id, saved_bytes
                FROM download_completion_events""").fetchall()) == [
                    ("b", "manual", b.group.id, 4), ("default", "manual", -44, 4)]

    asyncio.run(case())


@pytest.mark.parametrize("cancel", [False, True], ids=["drain", "cancel"])
def test_runtime_disconnect_waits_for_secondary_manual_cleanup(tmp_path, monkeypatch, cancel):
    from tgdl import multi_runtime
    from tgdl.account_identity import AccountIdentity

    app, b, _, pump, _ = manual_app(tmp_path)

    async def scenario():
        connected, entered, finish, cleaned, disconnected = (asyncio.Event() for _ in range(5))
        client = NS()

        async def disconnect():
            assert cleaned.is_set(), "secondary client was closed before manual file cleanup finished"
            disconnected.set()

        client.disconnect = disconnect

        async def authenticate(*_args):
            return NS(id=55, first_name="Secondary")

        monkeypatch.setattr(multi_runtime, "account_identity", AccountIdentity())
        monkeypatch.setattr(multi_runtime, "build_client", lambda _settings: client)
        runtime = multi_runtime.AccountMonitorRuntime(
            b, app._account_registry, ask=None, authenticate=authenticate,
            on_log=lambda *_: None, on_progress=lambda *_: None, on_saved=lambda *_: None,
            on_authenticated=connected.set,
        )
        app._extra_runtimes[b.id] = runtime
        stop_flags = []

        async def transfer(actual_client, **opts):
            assert actual_client is client
            stop_flags.append(opts["stop_event"])
            entered.set()
            try:
                await finish.wait()
            finally:
                await finish.wait()  # Explicit cancel must also join asynchronous cleanup.
                cleaned.set()

        monkeypatch.setattr(gui, "download_channel", transfer)
        owner = asyncio.create_task(runtime.run())
        try:
            await asyncio.wait_for(connected.wait(), 2)
            app.on_download()
            await asyncio.wait_for(entered.wait(), 2)
            app._switch_main_account("default")
            runtime.stop(cancel=cancel)
            await asyncio.sleep(0)
            assert stop_flags[0].is_set()
            assert not disconnected.is_set()
            finish.set()
            await asyncio.wait_for(owner, 3)
            await app.loop.drain()
            pump()
            assert disconnected.is_set()
        finally:
            finish.set()
            if not owner.done():
                runtime.stop(cancel=True)
            await asyncio.wait_for(owner, 3)
            await app.loop.close()

    asyncio.run(scenario())


def test_channel_change_never_paints_or_saves_previous_channel(tmp_path, monkeypatch):
    app, _, _, pump, errors = manual_app(tmp_path)
    gallery_spies(app, monkeypatch)
    saves = []

    async def save(*args, **kwargs):
        saves.append(args)

    monkeypatch.setattr(gui, "save_items", save)

    async def scenario():
        app.on_load_gallery()
        await app.loop.drain()  # Tk has not applied the original result.
        app.manual_var.set("@next")
        pump()
        assert not app.gallery_cells

        app.on_load_gallery()
        await app.loop.drain()
        pump()
        assert app.gallery_cells
        app.manual_var.set("@third")
        app.on_save_selected()  # Simulate a click before Tk delivers <<TreeviewSelect>>.
        await app.loop.drain()
        pump()
        assert errors and not saves and not app.gallery_cells

        app.on_load_gallery()
        await app.loop.drain()
        pump()
        app.manual_var.set("@fourth")
        app._gallery_target_changed()
        assert not app.gallery_cells and app._gallery_entity is None

    asyncio.run(scenario())


def test_other_account_busy_notice_visible_in_requester_log(tmp_path, monkeypatch):
    app, _, _, _, _ = manual_app(tmp_path)
    messages = []
    app._log = lambda text: messages.append((current_account_id.get(), text))

    async def scenario():
        wait = asyncio.Event()
        async def transfer(*args, **opts):
            await wait.wait()
        monkeypatch.setattr(gui, "download_channel", transfer)
        app.on_download()
        app._switch_main_account("default")
        app.on_download()
        wait.set()
        await app.loop.drain()
        assert any(owner == "default" and "已有下载任务" in text for owner, text in messages)

    asyncio.run(scenario())

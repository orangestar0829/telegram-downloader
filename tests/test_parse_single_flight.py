"""Headless GUI regressions: one parse owns its catalog until it finishes."""
import asyncio
import concurrent.futures
import inspect
from types import SimpleNamespace

import pytest

from tests.test_main_account_switch import Var, _make_app
from tgdl import gui
from tgdl.parser import write_catalog


class SubmittedLoop:
    """Real coroutines, with AsyncLoop's concurrent-Future interface, no thread/Tk."""

    def __init__(self):
        self.tasks = []
        self.futures = []

    def submit(self, coro):
        future = concurrent.futures.Future()
        task = asyncio.create_task(coro)
        self.tasks.append(task)
        self.futures.append(future)

        def finished(task):
            if task.cancelled():
                future.cancel()
            elif task.exception() is not None:
                future.set_exception(task.exception())
            else:
                future.set_result(task.result())

        task.add_done_callback(finished)
        return future

    async def drain(self):
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await asyncio.sleep(0)  # Deliver completion callbacks.

    async def close(self):
        for task in self.tasks:
            task.cancel()
        await self.drain()


def parse_app(tmp_path):
    app, secondary = _make_app(tmp_path)
    app._restore_saved_session = lambda _: None
    app._selected_target = lambda: "-10011"
    app.p_limit = Var("")
    for name in ("p_no_previews", "p_catalog_only", "p_no_bt", "p_dry"):
        setattr(app, name, Var(False))
    app.client = object()
    app.settings = SimpleNamespace(download_dir=tmp_path)
    app.loop = SubmittedLoop()
    callbacks = []
    app.root = SimpleNamespace(after=lambda _delay, callback: callbacks.append(callback))
    app.logs = []
    app._log = app.logs.append

    async def ensure():
        return app.client

    app._ensure_client = ensure

    def pump():
        while callbacks:
            callbacks.pop(0)()

    return app, secondary, pump


def test_switch_back_keeps_inflight_parse_button_disabled(tmp_path):
    app, secondary, _ = parse_app(tmp_path)

    async def scenario():
        try:
            app.on_parse()
            assert app.parse_btn.options["state"] == "disabled"
            app._switch_main_account(secondary.id)
            assert app._selected_view_account() == secondary.id  # Switching remains allowed.
            assert app.parse_btn.options["state"] == "disabled"
            app._switch_main_account("default")
            assert app.parse_btn.options["state"] == "disabled"
        finally:
            await app.loop.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("switch_accounts", [False, True], ids=["direct-reentry", "switch-back"])
def test_parse_entry_does_not_submit_a_second_catalog_writer(tmp_path, monkeypatch, switch_accounts):
    app, secondary, pump = parse_app(tmp_path)
    catalog = tmp_path / "parsed" / "links.jsonl"

    async def scenario():
        started, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def parse(_client, **kwargs):
            calls.append(kwargs["target"])
            started.set()
            await release.wait()
            # A second, shorter scan would truncate both real output formats.
            rows = [{"message_id": 1, "category": "direct", "url": "https://example.test/one"}]
            write_catalog(catalog, rows if len(calls) == 1 else [])

        monkeypatch.setattr(gui, "parse_channel", parse)
        try:
            app.on_parse()
            await asyncio.wait_for(started.wait(), 1)
            if switch_accounts:
                app._switch_main_account(secondary.id)
                app._switch_main_account("default")
            app.on_parse()  # Call the handler even if a stale UI event bypasses the button.
            await asyncio.sleep(0)
            release.set()
            await app.loop.drain()
            pump()
            assert len(app.loop.tasks) == 1, "on_parse must reject an unfinished parse"
            assert calls == ["-10011"]
            assert '"message_id": 1' in catalog.read_text(encoding="utf-8")
            assert "https://example.test/one" in catalog.with_suffix(".md").read_text(encoding="utf-8")
            assert app.parse_btn.options["state"] == "normal"
        finally:
            release.set()
            await app.loop.close()

    asyncio.run(scenario())


def test_task_runner_also_rejects_duplicate_and_closes_unused_coroutine(tmp_path):
    app, _, _ = parse_app(tmp_path)

    async def scenario():
        gate = asyncio.Event()

        async def work():
            await gate.wait()

        duplicate = work()
        try:
            app._run_task(work(), app.parse_btn)
            app._run_task(duplicate, app.parse_btn)
            assert len(app.loop.tasks) == 1, "task submission needs its own single-flight guard"
            assert inspect.getcoroutinestate(duplicate) == inspect.CORO_CLOSED
        finally:
            gate.set()
            await app.loop.close()
            duplicate.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("outcome", ["success", "error", "cancel"])
@pytest.mark.parametrize("finish_on_secondary", [False, True])
def test_finished_failed_or_cancelled_parse_can_run_again(
    tmp_path, monkeypatch, outcome, finish_on_secondary,
):
    app, secondary, pump = parse_app(tmp_path)

    async def scenario():
        started, release = asyncio.Event(), asyncio.Event()
        calls = []

        async def parse(_client, **_kwargs):
            calls.append(True)
            started.set()
            await release.wait()
            if outcome == "error":
                raise RuntimeError("offline parser failure")

        monkeypatch.setattr(gui, "parse_channel", parse)
        try:
            app.on_parse()
            await asyncio.wait_for(started.wait(), 1)
            if finish_on_secondary:
                app._switch_main_account(secondary.id)
            if outcome == "cancel":
                app.loop.tasks[0].cancel()
            release.set()
            await app.loop.drain()
            pump()
            assert app.parse_btn.options["state"] == ("disabled" if finish_on_secondary else "normal")
            if outcome == "error":
                assert any("offline parser failure" in line for line in app.logs)
            if finish_on_secondary:
                app._switch_main_account("default")
            assert app.parse_btn.options["state"] == "normal"
            app.on_parse()
            await app.loop.drain()
            pump()
            assert len(calls) == 2
            assert app.parse_btn.options["state"] == "normal"
        finally:
            release.set()
            await app.loop.close()

    asyncio.run(scenario())


def test_old_completion_callback_cannot_enable_a_new_running_parse(tmp_path, monkeypatch):
    app, _, pump = parse_app(tmp_path)

    async def scenario():
        release = asyncio.Event()

        async def parse(_client, **_kwargs):
            await release.wait()

        monkeypatch.setattr(gui, "parse_channel", parse)
        try:
            app.on_parse()
            release.set()
            await app.loop.drain()  # Leave Tk's old restore callback queued.
            release.clear()
            app.on_parse()
            await asyncio.sleep(0)
            pump()
            assert len(app.loop.tasks) == 2
            assert not app.loop.tasks[-1].done()
            assert app.parse_btn.options["state"] == "disabled"
        finally:
            release.set()
            await app.loop.close()

    asyncio.run(scenario())


def test_submit_failure_closes_coroutine_and_allows_retry(tmp_path):
    app, _, pump = parse_app(tmp_path)
    working_loop = app.loop

    def reject(_coro):
        raise RuntimeError("loop unavailable")

    async def work():
        pass

    unused = work()
    app.loop = SimpleNamespace(submit=reject)
    with pytest.raises(RuntimeError, match="loop unavailable"):
        app._run_task(unused, app.parse_btn)
    assert inspect.getcoroutinestate(unused) == inspect.CORO_CLOSED
    assert app.parse_btn.options["state"] == "normal"
    app.loop = working_loop

    async def scenario():
        app._run_task(work(), app.parse_btn)
        await app.loop.drain()
        pump()
        assert app.parse_btn.options["state"] == "normal"

    asyncio.run(scenario())


def test_rendered_tk_parse_button_tracks_task_across_account_switches(tmp_path, monkeypatch):
    tk = pytest.importorskip("tkinter")
    from tkinter import ttk

    try:
        root = tk.Tk()
    except tk.TclError:
        pytest.skip("Tk display unavailable")
    app, secondary, _ = parse_app(tmp_path)
    app.root = root
    root.title("离线解析状态回归")
    root.geometry("360x120")
    app.parse_btn = ttk.Button(root, text="解析所选", command=app.on_parse)
    app.parse_btn.pack(pady=36)

    async def scenario():
        started, release = asyncio.Event(), asyncio.Event()

        async def parse(*_args, **_kwargs):
            started.set()
            await release.wait()

        monkeypatch.setattr(gui, "parse_channel", parse)
        try:
            root.update()
            app.parse_btn.invoke()
            await asyncio.wait_for(started.wait(), 1)
            app._switch_main_account(secondary.id)
            app._switch_main_account("default")
            root.update()
            assert app.parse_btn.instate(["disabled"])
            app.parse_btn.invoke()
            app.on_parse()
            assert len(app.loop.tasks) == 1
            release.set()
            await app.loop.drain()
            root.update()
            assert app.parse_btn.instate(["!disabled"])
            app.parse_btn.invoke()
            await app.loop.drain()
            root.update()
            assert len(app.loop.tasks) == 2
            assert app.parse_btn.instate(["!disabled"])
        finally:
            release.set()
            await app.loop.close()

    try:
        asyncio.run(scenario())
    finally:
        root.destroy()

import asyncio
import concurrent.futures
import threading
from types import SimpleNamespace as NS

import pytest

from tgdl import gui, link_gui
from tgdl.account_context import current_account_id


class Choice:
    def __init__(self, value): self.value = value
    def get(self): return self.value


def app_for(monkeypatch, initial="B", connected=True):
    app = object.__new__(gui._App)
    app.loop = gui.AsyncLoop()
    app._closing = False
    app._link_jobs = {}
    app._slots = object()
    app._link_url = Choice("https://t.me/c/123/29")
    app._link_origin = Choice("")
    app._active_account = initial
    app._selected_view_account = lambda: app._active_account
    app._types_string = lambda: "video"
    app.root = NS(after=lambda delay, callback: callback())
    app._account_registry = NS(env_path=lambda a: a, session_path=lambda a: a)
    app._logs = []
    app._log_account = lambda a,s: app._logs.append((a,s))
    app._log_download_account = lambda a,s: app._logs.append((a,s))
    app._update_download_progress = lambda *args: None
    app.client = object()
    async def primary(): return app.client
    app._ensure_client = primary
    runtime = NS(client=object(), status="已连接：B" if connected else "等待验证码",
                 stop_event=threading.Event(), link_task=None)
    app._extra_runtimes = {"B":runtime}
    monkeypatch.setattr(link_gui, "load_settings", lambda env_path,session_path: (env_path,session_path))
    return app


@pytest.mark.parametrize("owner", ["B","default"])
def test_selected_client_and_isolated_cancel(monkeypatch,owner):
    app=app_for(monkeypatch,owner)
    started=threading.Event()
    cleaned=threading.Event()
    done=threading.Event()
    calls=[]
    async def transfer(client, request, **kw):
        calls.append((client,request.target.mid,kw["account"],kw["settings"],current_account_id.get()))
        started.set()
        try:
            await asyncio.sleep(100)
        finally:
            await asyncio.sleep(0)
            cleaned.set()
    monkeypatch.setattr(link_gui,"save_link",transfer)
    app._link_controls = lambda: done.set() if owner not in app._link_jobs else None
    try:
        app._start_link_download()
        future = app._link_jobs[owner].future
        assert started.wait(2)
        other = "default" if owner == "B" else "B"
        app._active_account = other
        assert not app._cancel_link(other) and not future.done()
        assert app._cancel_link(owner) and app._cancel_link(owner)
        future.result(3)
        assert done.wait(2) and cleaned.is_set() and not app._link_jobs
        assert calls == [(app.client if owner=="default" else app._extra_runtimes["B"].client,
                          29,owner,(owner,owner),owner)]
        assert app._extra_runtimes["B"].link_task is None
        assert any(owner==a and "已取消" in t for a,t in app._logs)
    finally:
        app.loop.stop();app.loop._thread.join(2)


def test_not_yet_authenticated_secondary_cannot_fall_back_to_primary(monkeypatch):
    app=app_for(monkeypatch,connected=False)
    retired=threading.Event()
    app._link_controls=lambda: retired.set() if not app._link_jobs else None
    async def forbidden(*args, **kwargs): raise AssertionError("no transfer permitted")
    monkeypatch.setattr(link_gui,"save_link",forbidden)
    try:
        app._start_link_download()
        assert retired.wait(2)
        assert any(a=="B" and "尚未连接" in line for a,line in app._logs)
    finally:
        app.loop.stop();app.loop._thread.join(2)

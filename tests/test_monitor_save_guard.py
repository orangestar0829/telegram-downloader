"""Production edit paths with a real account registry, no Telegram or display."""
import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.test_main_account_switch import _make_app
from tgdl import gui, monitor


@pytest.fixture
def account(tmp_path):
    app, other = _make_app(tmp_path)
    warnings = []
    app.messagebox.showwarning = lambda title, text: warnings.append(text)
    return app, app._account_registry.monitor_path("default"), other, warnings


def test_read_failure_at_startup_then_recover_and_append(account, monkeypatch):
    app, path, other, warnings = account
    other_path = app._account_registry.monitor_path(other.id)
    other_before = other_path.read_bytes()
    old = [{"target": "@old", "minutes": 70, "enabled": False, "extra": 7},
           {"target": "@also", "minutes": 6, "include_comments": True, "comments_epoch": "first"}]
    monitor.save_channels(old, path)
    before = path.read_bytes()
    app._log_startup = warnings.append
    monkeypatch.setattr(monitor, "monitor_path", lambda: path)
    monkeypatch.setattr(gui, "data_dir", lambda: app._account_registry.root)
    read = Path.read_text

    def busy(p, *args, **kwargs):
        if p == path:
            raise PermissionError("busy")
        return read(p, *args, **kwargs)

    app.manual_var.set("@newchannel")
    with monkeypatch.context() as denied:
        denied.setattr(Path, "read_text", busy)
        app._load_default_monitors()
        assert app._monitored == [] and "busy" in warnings[-1]
        assert not app._monitor_add()
        assert path.read_bytes() == before and "busy" in warnings[-1]
    assert app._monitor_add()
    assert [item["target"] for item in app._monitored] == ["@old", "@also", "@newchannel"]
    assert json.loads(path.read_text(encoding="utf-8"))[:2] == old
    assert other_path.read_bytes() == other_before


@pytest.mark.parametrize("secondary", [False, True])
def test_missing_loaded_file_is_not_recreated_by_add(account, secondary):
    app, path, other, warnings = account
    if secondary:
        app._switch_main_account(other.id)
        path = app._account_registry.monitor_path(other.id)
    visible = app._visible_monitors()
    old = path.read_bytes()
    app.monitor_tree.selected = ("0",)
    app.manual_var.set("@newchannel")
    moved = path.rename(path.with_suffix(".moved"))
    if secondary:
        app._sync_secondary_monitor_settings(other.id)
    assert not app._monitor_add() and "恢复文件" in warnings[-1]
    assert not path.exists() and moved.read_bytes() == old
    assert app._visible_monitors() is visible and app.monitor_tree.selection() == ("0",)
    assert "@newchannel" not in app._visible_monitor_next()
    moved.rename(path)
    assert app._monitor_add()
    assert monitor.load_channels(path) == [*visible, app._visible_monitors()[-1]]
    assert app._visible_monitors()[-1]["target"] == "@newchannel"


@pytest.mark.parametrize("secondary", [False, True])
def test_first_add_still_creates_a_new_accounts_file(account, secondary):
    app, path, other, warnings = account
    if secondary:
        path = app._account_registry.monitor_path(other.id)
    path.rename(path.with_suffix(".unused"))
    if secondary:
        app._switch_main_account(other.id)
    else:
        app._monitored = monitor.load_channels(path)
    app.manual_var.set("@firstchannel")
    assert app._monitor_add() and not warnings
    assert [row["target"] for row in monitor.load_channels(path)] == ["@firstchannel"]


@pytest.mark.parametrize("error", [PermissionError, ValueError])
def test_secondary_status_tick_retries_failed_read_once_without_losing_view(account, monkeypatch, error):
    app, _, other, warnings = account
    app._switch_main_account(other.id)
    path = app._account_registry.monitor_path(other.id)
    old, stamp = app._view_monitored, app._view_monitor_stamp
    app.monitor_tree.selected = ("0",)
    monitor.save_channels([{"target": "@updated"}], path)
    os.utime(path, ns=(stamp, stamp + 2_000_000_000))
    pending = []
    app.root = SimpleNamespace(after=lambda delay, callback: pending.append((delay, callback)))
    read = Path.read_text
    attempts = 0

    def fail_once(p, *args, **kwargs):
        nonlocal attempts
        if p == path:
            attempts += 1
            if attempts == 1:
                raise error("not ready")
        return read(p, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", fail_once)
    app._refresh_main_account_status()
    assert attempts == 1 and pending == [(1000, app._refresh_main_account_status)]
    assert app._view_monitored is old and app._view_monitor_stamp == stamp
    assert app.monitor_tree.selection() == ("0",) and not warnings

    pending.pop()[1]()
    assert attempts == 2 and pending == [(1000, app._refresh_main_account_status)]
    assert app._view_monitored[0]["target"] == "@updated"
    assert app._view_monitor_stamp == path.stat().st_mtime_ns
    assert not app.monitor_tree.selection() and not warnings
    app._closing = True
    pending.pop()[1]()
    assert not pending


@pytest.mark.parametrize("action", ["_monitor_toggle", "_monitor_remove", "_monitor_update"])
@pytest.mark.parametrize("secondary", [False, True])
def test_stale_selection_cannot_edit_replacement_or_another_row(account, action, secondary):
    app, path, other, warnings = account
    if secondary:
        app._switch_main_account(other.id)
        path = app._account_registry.monitor_path(other.id)
    app.monitor_tree.selected = ("0",)
    visible = app._visible_monitors()
    for replacement in ([dict(visible[0], enabled=False)], [{"target": "@first"}, *visible]):
        monitor.save_channels(replacement, path)
        before = path.read_bytes()
        getattr(app, action)()
        assert "已变更" in warnings[-1]
        assert path.read_bytes() == before
        assert app._visible_monitors() is visible and visible[0]["enabled"]


@pytest.mark.parametrize("change", ["account", "disk", "view"])
def test_edit_does_not_overwrite_changes_during_preflight(account, change):
    app, path, other, warnings = account
    original = path.read_bytes()
    other_path = app._account_registry.monitor_path(other.id)
    other_before = other_path.read_bytes()
    app.manual_var.set("@newchannel")
    plan = app._slot_plan

    def changed(*args, **kwargs):
        result = plan(*args, **kwargs)
        if change == "account":
            app._switch_main_account(other.id)
        elif change == "disk":
            monitor.save_channels([{"target": "@concurrent"}], path)
        else:
            app._monitored[0]["minutes"] = 39
        return result

    app._slot_plan = changed
    assert not app._monitor_add() and "已变更" in warnings[-1]
    if change == "disk":
        assert monitor.load_channels(path)[0]["target"] == "@concurrent"
    else:
        assert path.read_bytes() == original
    if change == "view":
        assert app._monitored[0]["minutes"] == 39
    assert other_path.read_bytes() == other_before
    assert "@newchannel" not in app._monitor_next


def test_background_updates_preserve_state_and_never_write_selected_secondary(account, monkeypatch):
    app, path, other, _ = account
    app._switch_main_account(other.id)
    other_path = app._account_registry.monitor_path(other.id)
    other_before = other_path.read_bytes()
    app.root = SimpleNamespace(after=lambda _, callback: callback())
    app.client = object()

    async def dialogs(client):
        return [SimpleNamespace(entity_id=-10011, title="new title", username=None, kind="channel")]

    monkeypatch.setattr(gui, "list_media_dialogs", dialogs)
    old = app._monitored
    path.write_bytes(b"bad")
    app._monitor_set_name("-10011", "scan title", 11)
    asyncio.run(app._load_dialogs())
    assert path.read_bytes() == b"bad"
    assert app._monitored is old and old[0]["name"] == "A 频道" and "peer_id" not in old[0]
    monitor.save_channels([*old, {"target": "@external"}], path)
    before = path.read_bytes()
    asyncio.run(app._load_dialogs())
    assert path.read_bytes() == before
    monitor.save_channels(old, path)
    app._monitor_set_name("-10011", "scan title", 11)
    asyncio.run(app._load_dialogs())
    saved, = monitor.load_channels(path)
    assert saved["name"] == "new title" and saved["peer_id"] == 11
    assert other_path.read_bytes() == other_before


def test_explicit_remove_does_not_prompt_or_delete_local_media(account, tmp_path):
    app, path, _, warnings = account
    media = tmp_path / "a-download" / "video.mp4"
    media.parent.mkdir()
    media.write_bytes(b"media")
    app.monitor_tree.selected = ("0",)
    app._monitor_remove()
    assert not warnings and monitor.load_channels(path) == []
    assert media.read_bytes() == b"media" and not app.monitor_tree.selection()

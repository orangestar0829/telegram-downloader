"""Exit decisions and window state use real files, without starting Telegram or Tk."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tgdl import gui, window_state


@pytest.fixture
def state_path(tmp_path, monkeypatch):
    path = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: path)
    return path


def _app(state, geometry="1500x960+50+20"):
    app = object.__new__(gui._App)
    app.root = SimpleNamespace(
        state=lambda: state, geometry=Mock(return_value=geometry),
        winfo_screenwidth=lambda: 1920, winfo_screenheight=lambda: 1080,
    )
    app._ui = SimpleNamespace(scale=1.5)
    app.body_split = object()
    app._sidebar_visible = False
    app._sidebar_width = 465
    app._closing = app._monitor_active = False
    app._download_future = None
    app._stop_download = Mock()
    app._finish_close = Mock()
    return app


@pytest.mark.parametrize("state", ["zoomed", "iconic", "withdrawn", "normal"])
def test_non_normal_or_invalid_geometry_keeps_prior_dpi_and_updates_sidebar(state_path, state):
    previous = {"geometry": "1250x900+100+50", "scale": 1.25, "other": "preserved"}
    state_path.write_text(json.dumps(previous), encoding="utf-8")
    app = _app(state, "1x1+0+0")
    app._on_close()
    app._finish_close.assert_called_once_with()
    if state != "normal":
        app.root.geometry.assert_not_called()
    assert json.loads(state_path.read_text(encoding="utf-8")) == {
        **previous, "sidebar": {"visible": False, "width": 310},
    }
    assert window_state.load_window_geometry(1920, 1080, 1.25) == previous["geometry"]
    assert window_state.load_sidebar_state() == (False, 310)


def test_first_exit_maximized_does_not_invent_geometry(state_path):
    _app("zoomed")._on_close()
    assert json.loads(state_path.read_text(encoding="utf-8")) == {
        "sidebar": {"visible": False, "width": 310},
    }
    assert window_state.load_window_geometry(1920, 1080) == "1080x820"
    app = _app("normal")
    app._sidebar_visible = True
    app._on_close()
    assert window_state.load_window_geometry(1920, 1080, 1.5) == "1500x960+50+20"
    assert window_state.load_sidebar_state() == (True, 310)
    # A subsequent legacy geometry-only save must reset scale, not the sidebar.
    assert window_state.save_window_geometry("1000x700+0+0", 1920, 1080)
    assert window_state.load_window_geometry(1920, 1080) == "1000x700+0+0"
    assert window_state.load_sidebar_state() == (True, 310)


def test_cancel_exit_does_not_write_layout(state_path):
    app = _app("normal")
    app._monitor_total_transfers = 1
    app.messagebox = SimpleNamespace(askyesnocancel=lambda *_: None)
    app._on_close()
    assert not app._closing and not state_path.exists()
    app._finish_close.assert_not_called()


def test_unreadable_layout_is_not_replaced_by_sidebar_only(state_path, monkeypatch):
    previous = b'{"geometry":"1000x700+80+40"}'
    state_path.write_bytes(previous)
    monkeypatch.setattr(Path, "read_text", Mock(side_effect=PermissionError))
    app = _app("iconic")
    app._on_close()
    assert state_path.read_bytes() == previous
    app._finish_close.assert_called_once_with()

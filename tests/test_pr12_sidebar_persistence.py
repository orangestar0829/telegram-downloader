"""Exit decisions and window state use real files, without starting Telegram or Tk."""

import ctypes
import json
from ctypes.wintypes import RECT
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tgdl import gui, window_state


@pytest.fixture
def state_path(tmp_path, monkeypatch):
    path = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: path)
    monkeypatch.setattr(window_state, "sys", SimpleNamespace(platform="linux"))
    return path


def _app(state, geometry="1500x960+50+20"):
    app = object.__new__(gui._App)
    app.root = SimpleNamespace(
        state=lambda: state, geometry=Mock(return_value=geometry), minsize=Mock(),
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


def _win32(monkeypatch, work, frame=(-12, -46, 12, 12)):
    def read_work_area(action, _size, ptr, _flags):
        assert action == 0x0030
        if work is None:
            return False
        ctypes.cast(ptr, ctypes.POINTER(RECT))[0] = RECT(*work)
        return True

    def adjust(ptr, style, menu, _extended_style, dpi):
        assert style == 0x00CF0000 and not menu and dpi == 144
        if frame is None:
            return False
        ctypes.cast(ptr, ctypes.POINTER(RECT))[0] = RECT(*frame)
        return True

    monkeypatch.setattr(window_state, "sys", SimpleNamespace(platform="win32"))
    user32 = SimpleNamespace(SystemParametersInfoW=read_work_area, AdjustWindowRectExForDpi=adjust)
    monkeypatch.setattr(ctypes, "windll", SimpleNamespace(user32=user32), raising=False)


def test_1080p_150_percent_fits_title_and_taskbar(state_path, monkeypatch):
    _win32(monkeypatch, (0, 0, 1920, 1008))
    app = _app("normal")
    app._restore_window_layout()
    # 1080 - 72 px taskbar - 58 px decorations; 1920 - 24 px frame.
    app.root.geometry.assert_called_once_with("1620x950+138+0")
    app.root.minsize.assert_called_once_with(1185, 930)
    # Retain the width of an older full-height window and fit its position.
    state_path.write_text('{"geometry":"1390x1080+600+0","scale":1.5}', encoding="utf-8")
    app._restore_window_layout()
    app.root.geometry.assert_called_with("1390x950+506+0")


def test_top_and_left_work_area_offsets_cap_minimum_and_round_trip(state_path, monkeypatch):
    _win32(monkeypatch, (90, 100, 1920, 1080))
    app = _app("normal", "1400x922+100+100")
    state_path.write_text('{"geometry":"900x700+0+0"}', encoding="utf-8")
    app._restore_window_layout()
    app.root.geometry.assert_called_once_with("1350x922+90+100")
    app.root.minsize.assert_called_once_with(1185, 922)
    app._on_close()
    app._restore_window_layout()
    app.root.geometry.assert_called_with("1400x922+100+100")


@pytest.mark.parametrize("work,frame", [
    (None, None), ((0, 0, 1920, 1008), None), ((0, 0, 1920, 1008), (0, 0, 0, 0)),
    ((0, 0, 3840, 2160), None),
])
def test_bad_or_unavailable_win32_metrics_leave_original_behavior(state_path, monkeypatch, work, frame):
    _win32(monkeypatch, work, frame)
    app = _app("normal")
    app._restore_window_layout()
    app.root.geometry.assert_called_once_with("1620x1080")
    app.root.minsize.assert_called_once_with(1185, 930)

import sys
import time
from types import SimpleNamespace

import pytest

from tgdl import ui_theme


class _Root:
    def __init__(self):
        self.pending = []
        self.visible = True
        self.on_map = None

    def bind(self, name, callback, *, add):
        assert (name, add) == ("<Map>", "+")
        self.on_map = callback

    def after_idle(self, callback):
        self.pending.append(callback)

    def winfo_viewable(self):
        return self.visible

    def winfo_id(self):
        return 42


def test_root_remap_only_coalesces_and_ignores_hidden_window(monkeypatch):
    monkeypatch.setattr(ui_theme, "sys", SimpleNamespace(platform="win32"))
    redraws = []
    monkeypatch.setattr(ui_theme, "_redraw_window_client", redraws.append)
    root = _Root()
    ui_theme.repaint_after_restore(root)
    event = SimpleNamespace(widget=root)
    root.on_map(SimpleNamespace(widget=object()))
    root.on_map(event)
    assert not root.pending
    root.on_map(SimpleNamespace(widget=object()))
    assert not root.pending

    root.on_map(event)
    root.on_map(event)
    assert len(root.pending) == 1
    root.pending.pop()()
    assert redraws == [42]
    root.on_map(event)
    root.visible = False
    root.pending.pop()()
    assert redraws == [42]


def test_repaint_hook_is_windows_only(monkeypatch):
    monkeypatch.setattr(ui_theme, "sys", SimpleNamespace(platform="linux"))
    ui_theme.repaint_after_restore(object())


@pytest.mark.skipif(sys.platform != "win32", reason="requires Windows window manager")
@pytest.mark.parametrize("simulated_dpi", [None, 144], ids=["native", "simulated-150-percent"])
def test_native_window_restores_and_repaints_client(simulated_dpi, monkeypatch):
    import ctypes
    from ctypes import wintypes
    import tkinter as tk
    from tkinter import ttk

    root = tk.Tk()
    starting_scaling = root.tk.call("tk", "scaling")
    try:
        root.withdraw()
        if simulated_dpi is not None:
            root.tk.call("tk", "scaling", simulated_dpi / 72)
        ui_theme.ensure_theme(root)
        root.geometry("640x480+30+40")
        text = ttk.Label(root, text="Visible after restore")
        text.pack(expand=True)
        redraws = []
        real_redraw = ui_theme._redraw_window_client

        def track_redraw(hwnd):
            redraws.append((hwnd, real_redraw(hwnd)))

        monkeypatch.setattr(ui_theme, "_redraw_window_client", track_redraw)
        ui_theme.repaint_after_restore(root)
        root.deiconify()

        def pump_until(condition):
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                root.update()
                if condition():
                    return
                time.sleep(0.01)
            pytest.fail(f"Window did not settle: {root.state()}, {len(redraws)} redraws")

        pump_until(text.winfo_viewable)
        assert not redraws
        geometry = root.geometry()
        native = ctypes.windll.user32
        native.GetAncestor.argtypes = (wintypes.HWND, wintypes.UINT)
        native.GetAncestor.restype = wintypes.HWND
        native.ShowWindow.argtypes = (wintypes.HWND, ctypes.c_int)
        native.ShowWindow.restype = wintypes.BOOL
        hwnd = native.GetAncestor(root.winfo_id(), 2)  # GA_ROOT
        assert hwnd
        for count in (1, 2, 3):
            native.ShowWindow(hwnd, 6)  # SW_MINIMIZE
            pump_until(lambda: root.state() == "iconic")
            assert len(redraws) == count - 1
            native.ShowWindow(hwnd, 9)  # SW_RESTORE
            pump_until(lambda: len(redraws) == count and text.winfo_viewable())
            assert root.state() == "normal"
            assert root.geometry() == geometry
            assert redraws[-1] == (root.winfo_id(), True)
    finally:
        if simulated_dpi is not None:
            root.tk.call("tk", "scaling", starting_scaling)
        root.destroy()

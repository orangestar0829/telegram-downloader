"""The display threshold is independent from recording and download receipts."""

import json
import queue
from collections import deque
from types import SimpleNamespace

import pytest

from tgdl import gui, window_state
from tgdl.log_format import LogChunk, LogLevel


def test_preferences_survive_geometry_changes_and_recover_per_field(tmp_path, monkeypatch):
    target = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: target)
    target.write_text('{"geometry":"1000x700+20+20","sidebar":{"visible":false,"width":280}}')
    assert window_state.load_runtime_log_levels() == (LogLevel.INFO, LogLevel.DEBUG)
    assert window_state.save_runtime_log_levels(LogLevel.ERROR, LogLevel.INFO)
    assert window_state.load_sidebar_state() == (False, 280)
    assert window_state.load_window_geometry(1920, 1080) == "1000x700+20+20"
    assert window_state.save_sidebar_state((True, 330))
    assert window_state.load_runtime_log_levels() == (LogLevel.ERROR, LogLevel.INFO)
    payload = json.loads(target.read_text())
    payload["runtime_log_levels"]["display"] = ["bad"]
    target.write_text(json.dumps(payload))
    assert window_state.load_runtime_log_levels() == (LogLevel.INFO, LogLevel.INFO)


def test_live_filters_apply_only_to_runtime_and_do_not_discard_history():
    app = object.__new__(gui._App)
    app._runtime_display_level = LogLevel.WARNING
    app.log_account_filter = SimpleNamespace(get=lambda: "乙")
    app._log_filter_options = {"乙": "b"}
    app._drain_progress = lambda: None
    app.root = SimpleNamespace(after=lambda *args: None)
    app.log_queue, app.download_queue = queue.Queue(), queue.Queue()
    app._run_log_records, app._download_log_records = deque(maxlen=8), deque(maxlen=8)
    class View:
        def __init__(self):
            self.text = ""
            self.follow = False
        def yview(self):
            return 0.0, 1.0
        def see(self, where):
            assert where == "end"
            self.follow = True
        def configure(self, **options):
            pass
        def insert(self, _, text):
            self.text += text
        def delete(self, *_):
            self.text = ""
    app.log, app._log_popup_text, app.download_log, app._download_popup_text = (View() for _ in range(4))
    app._append_to_log = lambda widget, text: widget.insert("end", text)
    for owner, msg, level in [("a", "wrong account", LogLevel.ERROR),
                              ("b", "pending", LogLevel.INFO), ("b", "retry", LogLevel.WARNING)]:
        app.log_queue.put(LogChunk(owner, msg, level))
    app.download_queue.put(LogChunk("a", "wrong receipt", LogLevel.INFO))
    app.download_queue.put(LogChunk("b", "receipt", LogLevel.INFO))
    app._drain_log()
    assert app.log.text == app._log_popup_text.text == "retry"
    assert app.download_log.text == app._download_popup_text.text == "receipt"
    app._runtime_display_level = LogLevel.INFO
    app._refresh_log_views()
    assert app.log.text == app._log_popup_text.text == "pendingretry"
    assert app.log.follow and app._log_popup_text.follow
    assert app.download_log.text == app._download_popup_text.text == "receipt"


def test_only_display_changes_redraw_and_write_failure_does_not_apply(monkeypatch, tmp_path):
    target = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: target)
    app = object.__new__(gui._App)
    app._runtime_display_level, app._runtime_file_level = window_state.load_runtime_log_levels()
    redraws = []
    app._refresh_log_views = lambda **opts: redraws.append(opts)
    assert app._set_runtime_log_levels(LogLevel.INFO, LogLevel.WARNING)
    assert not redraws and app._runtime_file_level == LogLevel.WARNING
    assert app._set_runtime_log_levels(LogLevel.DEBUG, LogLevel.WARNING)
    assert redraws == [{"runtime_only": True}]
    monkeypatch.setattr(gui, "save_runtime_log_levels", lambda *_: False)
    assert not app._set_runtime_log_levels(LogLevel.ERROR, LogLevel.ERROR)
    assert (app._runtime_display_level, app._runtime_file_level) == (LogLevel.DEBUG, LogLevel.WARNING)
    assert window_state.load_runtime_log_levels() == (LogLevel.DEBUG, LogLevel.WARNING)


def test_runtime_level_selectors_apply_immediately_and_revert_on_save_error(monkeypatch, tmp_path):
    tk = pytest.importorskip("tkinter")
    from tkinter import ttk
    try:
        root = tk.Tk()
    except tk.TclError:
        pytest.skip("Tk display unavailable")
    try:
        root.withdraw()
        target = tmp_path / "window_state.json"
        monkeypatch.setattr(window_state, "window_state_path", lambda: target)
        app = object.__new__(gui._App)
        app.root, app.ttk, app._px = root, ttk, lambda value: value
        app._runtime_display_level, app._runtime_file_level = window_state.load_runtime_log_levels()
        redraws, warnings = [], []
        app._refresh_log_views = lambda **options: redraws.append(options)
        app.messagebox = SimpleNamespace(showwarning=lambda *args, **kw: warnings.append(args))
        panel = ttk.Frame(root)
        app._build_runtime_log_controls(panel)
        display, file = [w for w in panel.winfo_children()[0].winfo_children()
                         if isinstance(w, ttk.Combobox)]
        assert (display.get(), file.get()) == ("信息", "调试")
        file.set("错误")
        file.event_generate("<<ComboboxSelected>>")
        assert redraws == []
        assert window_state.load_runtime_log_levels() == (LogLevel.INFO, LogLevel.ERROR)
        display.set("警告")
        display.event_generate("<<ComboboxSelected>>")
        assert redraws == [{"runtime_only": True}]
        assert (app._runtime_display_level, app._runtime_file_level) == (LogLevel.WARNING, LogLevel.ERROR)
        monkeypatch.setattr(gui, "save_runtime_log_levels", lambda *_: False)
        file.set("调试")
        file.event_generate("<<ComboboxSelected>>")
        assert (display.get(), file.get()) == ("警告", "错误")
        assert warnings and app._runtime_file_level == LogLevel.ERROR
    finally:
        root.destroy()

"""Column resizing in the live download progress table."""
import queue
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tgdl.gui import _App


def test_every_progress_column_can_absorb_a_header_drag():
    app = object.__new__(_App)
    app.ttk = SimpleNamespace(Treeview=Mock())
    tree = app._build_progress_table(object())
    assert {column: options["stretch"] for (column,), options in tree.column.call_args_list} == {
        "file": True, "progress": True, "speed": True, "status": True,
    }


def test_drag_progress_dividers_survives_live_updates():
    tk = pytest.importorskip("tkinter")
    from tkinter import ttk

    try:
        root = tk.Tk()
    except tk.TclError:
        pytest.skip("Tk display unavailable")
    try:
        root.geometry("800x160")
        app = object.__new__(_App)
        app.ttk = ttk
        tree = app.progress_tree = app._build_progress_table(root)
        tree.pack(fill="x")
        app.progress_queue = queue.Queue()
        app._progress_entries = {}
        app.progress_summary = tk.StringVar(root)
        app._update_download_progress("id", "channel / photo", 0, 100, "准备文件")
        app._drain_progress()
        root.update()
        cols = tree["columns"]

        def widths():
            return [tree.column(col, "width") for col in cols]

        for i, col in enumerate(cols[:-1]):
            before = widths()
            x, y, w, _ = tree.bbox("id", col)
            x, y = x + w, y // 2
            assert tree.identify_region(x, y) == "separator"
            for event, at in (("<ButtonPress-1>", x), ("<B1-Motion>", x + 30),
                              ("<ButtonRelease-1>", x + 30)):
                tree.event_generate(event, x=at, y=y)
            root.update()
            after = widths()
            assert after[i] > before[i] and after[i + 1] < before[i + 1]
            assert sum(after) == sum(before)  # no clipped/off-screen last column

        app._update_download_progress("id", "channel / photo", 50, 100, "下载中")
        app._drain_progress()
        root.update()
        assert "50%" in tree.item("id", "values")[1]
        assert widths() == after
    finally:
        root.destroy()

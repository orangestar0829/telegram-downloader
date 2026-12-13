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
        "#0": True, "file": True, "progress": True, "speed": True, "status": True,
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
        # The tree column shows the progress bar and file label; the rest are data columns.
        cols = ("#0", *tree["displaycolumns"])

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


def test_progress_table_allows_single_row_selection():
    app = object.__new__(_App)
    app.ttk = SimpleNamespace(Treeview=Mock())
    app._build_progress_table(object())
    assert app.ttk.Treeview.call_args.kwargs["selectmode"] == "browse"


def test_progress_actions_require_a_selected_controllable_file():
    app = object.__new__(_App)
    row = "B:42:17:video"
    tree = app.progress_tree = Mock()
    tasks = app._slots = SimpleNamespace(file_tasks=Mock())
    app._extra_runtimes = {"B": object()}
    app._view_account_id = "B"
    app._progress_entries = {row: {"status": "下载中"}}
    app._manual_file_status = {}
    app.ttk = SimpleNamespace(Button=Mock(side_effect=lambda *a, **kw: Mock()))
    app._build_progress_actions(object())
    assert [(call.kwargs["text"], call.kwargs["state"])
            for call in app.ttk.Button.call_args_list] == [
        ("暂停此文件", "disabled"), ("继续此文件", "disabled"), ("取消此文件", "disabled"),
    ]

    def check(*enabled):
        app._refresh_progress_actions()
        for action, button in app._progress_actions.items():
            button.state.assert_called_with(("!disabled" if action in enabled else "disabled",))

    tree.selection.return_value = ()
    check()
    tree.selection.return_value = (row,)
    tasks.file_tasks.running.return_value = True
    check("paused", "cancelled")
    tasks.file_tasks.running.assert_called_with((42, 17), "B")
    app._manual_file_status[(42, 17)] = "paused"
    check()  # do not continue while the previous transfer is still cleaning up
    tasks.file_tasks.running.return_value = False
    check("resume", "cancelled")
    app._manual_file_status[(42, 17)] = "cancelled"
    check("resume")
    app._view_account_id = "default"
    check()
    app._view_account_id = "B"
    app._manual_file_status.clear()
    app._progress_entries[row]["status"] = "完成"
    tasks.file_tasks.running.return_value = True
    check()


def test_mouse_selection_survives_live_refresh_and_dispatches_to_exact_row():
    tk = pytest.importorskip("tkinter")
    from tkinter import ttk

    try:
        root = tk.Tk()
    except tk.TclError:
        pytest.skip("Tk display unavailable")
    try:
        root.geometry("800x230")
        app = object.__new__(_App)
        app.tk, app.ttk = tk, ttk
        app._slots = SimpleNamespace(file_tasks=SimpleNamespace(running=lambda *args: True))
        dispatched = []
        app._control_monitor_file = lambda action: dispatched.append(
            (action, *app._monitor_file_key(tree.selection()[0]))
        )
        app._build_progress_panel(root).pack(fill="x")
        tree = app.progress_tree
        app.progress_queue = queue.Queue()
        app._progress_entries = {}
        first, second = "42:17:video", "42:18:video"
        for row in (first, second):
            app._update_download_progress(row, row, 0, 100, "准备文件")
        app._drain_progress()
        root.update()

        def click(row):
            x, y, _, _ = tree.bbox(row, "#0")
            tree.event_generate("<ButtonPress-1>", x=x + 5, y=y + 5)
            tree.event_generate("<ButtonRelease-1>", x=x + 5, y=y + 5)
            root.update()
            assert tree.selection() == (row,)

        click(first)
        click(second)
        app._update_download_progress(second, second, 50, 100, "下载中")
        app._drain_progress()
        root.update()
        assert tree.selection() == (second,)
        assert "50%" in tree.item(second, "values")[1]
        app._progress_actions["paused"].invoke()
        assert dispatched == [("paused", "default", (42, 18))]

        positions = [(button.winfo_rootx(), button.winfo_rooty())
                     for button in app._progress_actions.values()]
        assert all(y >= tree.winfo_rooty() + tree.winfo_height() for _, y in positions)
        app.progress_summary.set("正在下载 1 个文件，合计速度 9.00 B/s")
        root.update()
        app.progress_summary.set("正在下载 12 个文件，已暂停 2 个，合计速度 123.00 MiB/s")
        root.update()
        assert [(button.winfo_rootx(), button.winfo_rooty())
                for button in app._progress_actions.values()] == positions
    finally:
        root.destroy()

"""Account cancellation, file actions and the two log tabs have distinct scopes."""
from concurrent.futures import Future
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tests.test_gui_smoke import _build_gui_with_channels, _descendants, _tk_root
from tests.test_main_account_switch import _make_app
from tgdl import gui


def _cancel_app(tmp_path, secondary):
    app, other = _make_app(tmp_path)
    app.root = object()
    app.loop = SimpleNamespace(loop=object())
    app.messagebox = Mock()
    app._view_account_id = other.id if secondary else "default"
    app._manual_jobs = {owner: Mock(account=owner, transfer=False) for owner in ("default", other.id)}
    app._link_jobs = {owner: Mock() for owner in app._manual_jobs}
    app._stop_download = Event()
    app._monitor_download_future = Future()
    app._monitor_total_transfers = 1
    app._stop_primary_monitor = Mock()
    app._interrupt_primary_monitor = Mock()
    runtime = app._extra_runtimes[other.id]
    runtime.monitoring = True
    runtime.cancel_transfers = Mock()
    return app, runtime


@pytest.mark.parametrize("secondary", [False, True])
def test_cancel_confirmation_names_and_only_interrupts_selected_account(tmp_path, secondary):
    app, runtime = _cancel_app(tmp_path, secondary)
    owner = app._selected_view_account()
    name = next(label for label, account in app._main_account_choices.items() if account == owner)
    prompt = app.messagebox.askyesno
    prompt.return_value = False
    app._confirm_cancel_current_download()
    assert name in prompt.call_args.args[1] and "暂停" in prompt.call_args.args[1]
    assert prompt.call_args.kwargs["default"] == "no"
    assert not any(job.cancel.called for job in (*app._link_jobs.values(), *app._manual_jobs.values()))
    assert not app._stop_primary_monitor.called and not runtime.cancel_transfers.called

    prompt.return_value = True
    app._confirm_cancel_current_download()
    for jobs in (app._link_jobs, app._manual_jobs):
        assert [account for account, job in jobs.items() if job.cancel.called] == [owner]
    assert runtime.cancel_transfers.called == secondary
    assert app._stop_primary_monitor.called == app._interrupt_primary_monitor.called == (not secondary)


@pytest.mark.parametrize("secondary", [False, True])
def test_manual_only_confirmation_cannot_interrupt_a_new_monitor_transfer(tmp_path, secondary):
    app, runtime = _cancel_app(tmp_path, secondary)
    if secondary:
        runtime.active_count = 0
    else:
        app._monitor_total_transfers = 0

    def confirm(_title, message, **_kwargs):
        assert "暂停" not in message and "监控下载" not in message
        assert "手动任务" in message and "链接下载" in message
        runtime.active_count = app._monitor_total_transfers = 1
        return True

    app.messagebox.askyesno.side_effect = confirm
    app._confirm_cancel_current_download()
    assert app._manual_jobs[app._selected_view_account()].cancel.called
    assert not app._stop_primary_monitor.called and not runtime.cancel_transfers.called


def test_cancel_does_not_follow_an_account_switch_while_prompt_is_open(tmp_path):
    app, runtime = _cancel_app(tmp_path, True)

    def switch(*_args, **_kwargs):
        app._view_account_id = "default"
        return True

    app.messagebox.askyesno.side_effect = switch
    app._confirm_cancel_current_download()
    assert not any(job.cancel.called for job in (*app._link_jobs.values(), *app._manual_jobs.values()))
    assert not app._stop_primary_monitor.called and not runtime.cancel_transfers.called


def test_finished_monitor_worker_is_not_a_running_transfer(tmp_path):
    app, _ = _cancel_app(tmp_path, False)
    app._monitor_download_future.set_result(None)
    app._link_jobs.pop("default")
    app._manual_jobs.pop("default")
    app._confirm_cancel_current_download()
    app.messagebox.askyesno.assert_not_called()
    app.messagebox.showinfo.assert_called_once()
    app._stop_primary_monitor.assert_not_called()


def test_log_commands_do_nothing_on_progress_and_target_the_selected_log():
    app = object.__new__(gui._App)
    app._runtime_tab, app._downloads_tab, app._progress_tab = "runtime", "downloads", "progress"
    app.log_tabs, app.log, app.download_log = Mock(), Mock(), Mock()
    app._open_log_window, app._open_download_window = Mock(), Mock()
    for tab in (app._progress_tab, app._runtime_tab, app._downloads_tab):
        app.log_tabs.select.return_value = tab
        app._jump_to_latest_log()
        app._open_active_log_window()
    app.log.see.assert_called_once_with("end")
    app.download_log.see.assert_called_once_with("end")
    app._open_log_window.assert_called_once_with()
    app._open_download_window.assert_called_once_with()


@pytest.fixture
def desktop(monkeypatch, request):
    tk, root = _tk_root()
    from tkinter import scrolledtext, ttk

    old_scaling = root.tk.call("tk", "scaling")
    try:
        if hasattr(request, "param"):
            dpi, width, height = request.param
            root.tk.call("tk", "scaling", dpi / 72)
            root.geometry(f"{round(width * dpi / 96)}x{round(height * dpi / 96)}")
        else:
            root.geometry("790x620")
        yield _build_gui_with_channels(root, tk, ttk, scrolledtext, monkeypatch)
    finally:
        root.tk.call("tk", "scaling", old_scaling)
        root.destroy()


def test_log_tools_hide_and_return_after_resize_without_resetting_filter(desktop):
    app = desktop
    app.log_account_filter.set("测试账号")
    tools = app._log_filter_selector.master
    for tab in (app._runtime_tab, app._progress_tab, app._downloads_tab, app._progress_tab, app._runtime_tab):
        app.log_tabs.select(tab)
        if tab == app._progress_tab:
            app.root.geometry("1100x900")
        app.root.update()
        assert bool(tools.winfo_viewable()) == (tab != app._progress_tab)
        assert app.log_account_filter.get() == "测试账号"
        assert all(b.winfo_viewable() == (tab == app._progress_tab) for b in app._progress_actions.values())


def test_monitor_toggle_reserves_largest_themed_width_and_height():
    app = object.__new__(gui._App)
    actions = Mock()
    widgets = {}

    def button(parent, *, text, **options):
        assert parent is actions
        width, height = {"启动监控": (121, 44), "停止监控": (125, 42), "正在停止监控…": (169, 41)}[text]
        widget = widgets[text] = Mock()
        widget.winfo_reqwidth.return_value = width
        widget.winfo_reqheight.return_value = height
        return widget

    app.ttk = SimpleNamespace(Button=button)
    toggle = app._build_monitor_toggle(actions)
    actions.columnconfigure.assert_called_once_with(1, minsize=169)
    actions.rowconfigure.assert_called_once_with(0, minsize=44)
    assert toggle is widgets["启动监控"]
    toggle.grid.assert_called_once_with(row=0, column=1, sticky="nsew")
    toggle.destroy.assert_not_called()
    for label in ("停止监控", "正在停止监控…"):
        widgets[label].destroy.assert_called_once_with()


@pytest.mark.parametrize("desktop", [(96, 790, 620), (144, 790, 620), (144, 1080, 820)], indirect=True)
def test_monitor_toggle_keeps_toolbar_geometry_while_stopping(desktop):
    app = desktop
    app._monitor_active = False
    button = app.monitor_button
    widgets = {w.cget("text"): w for w in button.master.winfo_children()}
    row = (button, widgets["取消本账号下载…"], widgets["重试列表…"])

    def geometry(label):
        app._refresh_monitor_button()
        app.root.update()
        assert button.cget("text") == label
        right = 0
        for widget in row:
            assert widget.winfo_viewable()
            assert widget.winfo_width() >= widget.winfo_reqwidth()
            assert widget.winfo_height() >= widget.winfo_reqheight()
            assert widget.winfo_x() >= right
            right = widget.winfo_x() + widget.winfo_width()
        assert right <= button.master.winfo_width()
        return [(w.winfo_rootx(), w.winfo_rooty(), w.winfo_width(), w.winfo_height()) for w in row]

    idle = geometry("启动监控")
    button.state(["pressed"])
    assert geometry("启动监控") == idle
    button.state(["!pressed"])
    app._monitor_active = True
    app._monitor_download_future = Future()
    assert geometry("停止监控") == idle
    app._monitor_active = False
    assert geometry("正在停止监控…") == idle
    assert button.instate(["disabled"])
    app._monitor_download_future.set_result(None)
    assert geometry("启动监控") == idle
    assert not button.instate(["disabled"])


def test_cancel_sits_right_away_from_stop_and_retry_requires_separate_requeue_click(desktop, monkeypatch):
    app = desktop
    app._monitor_active = True
    app._monitor_download_future = Future()
    app._monitor_total_transfers = 1
    app.messagebox = Mock()
    app.messagebox.askyesno.return_value = False
    app._refresh_monitor_button()
    app.root.update()
    buttons = {b.cget("text"): b for b in app.monitor_button.master.winfo_children()}
    assert "停止监控" in buttons and "更多操作" not in buttons
    cancel = buttons["取消本账号下载…"]
    assert cancel.grid_info()["sticky"] == "e"
    assert cancel.winfo_rootx() > app.monitor_button.winfo_rootx() + app.monitor_button.winfo_width()
    app._cancel_current_download = Mock()
    cancel.invoke()
    app.messagebox.askyesno.assert_called_once()
    assert app.messagebox.askyesno.call_args.kwargs["default"] == "no"
    app._cancel_current_download.assert_not_called()  # Declining the prompt interrupts nothing.

    history = Mock()
    history.stopped_media_downloads.return_value = [
        SimpleNamespace(peer_id=42, message_id=7, title="测试频道", base="file.mp4")
    ]
    history.monitor_file_holds.return_value = history.server_deferral_stops.return_value = {}
    monkeypatch.setattr(gui, "DownloadHistory", Mock(return_value=history))
    app._slots, app._clear_file_control_progress, app._wake_file_control, app._log = Mock(), Mock(), Mock(), Mock()
    buttons["重试列表…"].invoke()
    window = next(w for w in app.root.winfo_children() if isinstance(w, app.tk.Toplevel))
    assert window.title() == "重试列表"
    tree = next(w for w in _descendants(window) if isinstance(w, app.ttk.Treeview))
    tree.selection_set("0")
    history.retry_stopped_media.assert_not_called()
    next(w for w in _descendants(window) if isinstance(w, app.ttk.Button)
         and w.cget("text") == "重新排队").invoke()
    history.retry_stopped_media.assert_called_once_with(42, 7)

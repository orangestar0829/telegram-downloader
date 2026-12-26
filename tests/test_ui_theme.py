"""The shared GUI theme and its themed stand-ins for stdlib widgets."""
from types import SimpleNamespace

import pytest

from tgdl import ui_theme


@pytest.fixture
def root():
    tk = pytest.importorskip("tkinter")
    try:
        window = tk.Tk()
    except tk.TclError as exc:
        pytest.skip(f"Tk display unavailable: {exc}")
    try:
        yield window
    finally:
        window.destroy()


def _settle(root, seconds=1.0):
    import time

    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        root.update()
        time.sleep(0.05)


def test_theme_is_applied_once_and_scales_sizes(root):
    from tkinter import ttk

    theme = ui_theme.ensure_theme(root)
    assert ui_theme.ensure_theme(root) is theme
    assert ttk.Style(root).theme_use() == "tgdl"
    assert theme.px(10) == max(1, round(10 * theme.scale))
    assert theme.control_height > 0
    # Every control on a row shares one height.
    heights = {ttk.Button(root, text="确定").winfo_reqheight(),
               ttk.Button(root, text="确定", style="Accent.TButton").winfo_reqheight(),
               ttk.Entry(root).winfo_reqheight(), ttk.Combobox(root).winfo_reqheight()}
    assert heights == {theme.control_height}


def test_theme_first_call_from_child_uses_tk_root_without_display(monkeypatch):
    tk = pytest.importorskip("tkinter")

    class Widget:
        _root = tk.Misc._root

        def __init__(self, master=None):
            self.master = master

        def winfo_fpixels(self, _unit):
            return 144

    owner = Widget()
    child = Widget(owner)
    applied = []
    monkeypatch.setattr(ui_theme, "_apply", lambda root, theme: applied.append((root, theme)))
    theme = ui_theme.ensure_theme(child)
    assert theme.root is owner
    assert ui_theme.ensure_theme(owner) is theme
    assert applied == [(owner, theme)]
    assert not hasattr(child, "_tgdl_theme")


def test_theme_cache_is_shared_by_child_frames_and_dialogs(root):
    import tkinter as tk
    from tkinter import ttk

    theme = ui_theme.ensure_theme(root)
    page = ttk.Frame(root)
    dialog = tk.Toplevel(page)
    content = ttk.Frame(dialog)
    try:
        for widget in (page, dialog, content):
            assert ui_theme.ensure_theme(widget) is theme
            assert ui_theme.theme_of(widget) is theme
            assert theme.root is root
    finally:
        dialog.destroy()


def test_scrolled_text_matches_the_stdlib_widget_api(root):
    ui_theme.ensure_theme(root)
    text = ui_theme.ScrolledText(root, height=3, wrap="word", state="disabled")
    text.pack(fill="both", expand=True)
    assert text.frame.winfo_manager() == "pack"
    assert str(text) == str(text.frame)
    text.configure(state="normal")
    text.insert("end", "第一行\n")
    assert text.get("1.0", "end-1c") == "第一行\n"
    _settle(root)
    assert text.vbar.winfo_manager() == ""  # nothing to scroll yet
    text.insert("end", "\n".join(str(i) for i in range(50)))
    text.see("end")
    root.update()
    assert text.vbar.winfo_manager() == "grid"


def test_placeholder_never_writes_hint_text_into_the_variable(root):
    import tkinter as tk
    from tkinter import ttk

    ui_theme.ensure_theme(root)
    var = tk.StringVar(root)
    writes = []
    var.trace_add("write", lambda *_: writes.append(var.get()))
    entry = ttk.Entry(root, textvariable=var)
    entry.pack()
    hint = ui_theme.Placeholder(entry, "搜索群组 / 频道", var, clear_button=True)
    root.update()
    assert var.get() == "" and writes == []
    assert hint.label.winfo_manager() == "place"
    var.set("摄影")
    root.update()
    assert hint.label.winfo_manager() == ""
    assert hint.clear.winfo_manager() == "place"
    hint._clear()
    assert var.get() == ""


def test_scrollbar_appears_only_while_the_table_overflows(root):
    from tkinter import ttk

    ui_theme.ensure_theme(root)
    box, tree = ui_theme.scrolled(root, lambda parent: ttk.Treeview(parent, height=3, show=""))
    box.pack()
    tree.insert("", "end", text="a")
    _settle(root)
    assert box.vertical_scrollbar.winfo_manager() == ""
    for index in range(20):
        tree.insert("", "end", text=str(index))
    root.update()
    assert box.vertical_scrollbar.winfo_manager() == "grid"


def test_themed_dialogs_forward_simpledialog_arguments(monkeypatch):
    calls = []
    monkeypatch.setattr(ui_theme, "ask_string",
                        lambda parent, title, prompt, **kw: calls.append((parent, title, prompt, kw))
                        or "名称")
    dialogs = ui_theme.ThemedDialogs("root")
    assert dialogs.askstring("重命名", "新名称", parent="owner", initialvalue="A") == "名称"
    assert dialogs.askstring("添加", "备注") == "名称"
    assert calls == [
        ("owner", "重命名", "新名称", {"initialvalue": "A", "show": ""}),
        ("root", "添加", "备注", {"initialvalue": "", "show": ""}),
    ]


def test_elide_middle_keeps_both_ends_of_a_long_path():
    font = SimpleNamespace(measure=len)
    path = r"C:\Users\someone\Downloads\TelegramDownloader"
    assert ui_theme.elide_middle(path, font, 100) == path
    short = ui_theme.elide_middle(path, font, 20)
    assert len(short) <= 20 and "…" in short
    assert short.startswith("C:\\Users") and short.endswith("Downloader")


def test_centered_position_is_over_the_owner_and_kept_on_screen():
    def owner(x, y, width=1600, height=1000):
        return SimpleNamespace(winfo_rootx=lambda: x, winfo_rooty=lambda: y,
                               winfo_width=lambda: width, winfo_height=lambda: height,
                               winfo_screenwidth=lambda: 3840, winfo_screenheight=lambda: 2160)

    x, y = ui_theme.centered_position(owner(900, 400), 1200, 700)
    assert x + 600 == 900 + 800  # Same horizontal centre as the app window.
    assert 400 < y and y + 700 < 400 + 1000
    # An app window near a screen edge never pushes the window off screen.
    assert ui_theme.centered_position(owner(-500, -300), 1200, 700) == (0, 0)
    assert ui_theme.centered_position(owner(3500, 2000), 1200, 700) == (3840 - 1200, 2160 - 700)

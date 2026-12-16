"""Two explicit paths: preview one Bot folder, or build and confirm a batch."""
from __future__ import annotations

from collections import deque
from concurrent.futures import CancelledError
import threading
import tkinter as tk
from tkinter import messagebox, ttk

from tgdl import ui_theme
from tgdl.bot_rules import PluginError
from tgdl.cache_budget import GIB, MIN_FREE_BYTES
from tgdl.errors import TGDLInputError
from tgdl.miaomiao_bot import Manifest, validate_bot_username
from tgdl.miaomiao_bridge import BatchRequest, CatalogScope, LoginChanged
from tgdl.progress import format_transfer_size
from tgdl.window_state import ClientArea, primary_client_area


def _batch_available():
    try:
        from tgdl.miaomiao_batch import restore_batch, scan_selected
        from tgdl.miaomiao_queue import download_confirmed, prepare_download
    except ImportError:
        return False
    return all(map(callable, (restore_batch, scan_selected, download_confirmed, prepare_download)))


def _keywords(text: str) -> tuple[str, ...]:
    words = (word.strip() for word in text.replace("，", ",").split(","))
    return tuple(dict.fromkeys(word for word in words if word))


def _size(items) -> str:
    known = sum(item.size for item in items if item.size and item.size > 0)
    unknown = sum(not item.size or item.size < 0 for item in items)
    size = f"{known / GIB:.2f} GiB" if known >= GIB else format_transfer_size(known)
    if unknown:
        size += f"（另有 {unknown} 个大小未知）"
    return size


def _summary(manifest: Manifest) -> str:
    count_only_note = (f" · 仅计数 {manifest.count_only} 个（类型不支持或整组无法复核）"
                       if manifest.count_only else "")
    return (f"Bot 报告 {manifest.received} 条消息（含广告媒体 {manifest.filtered} 个）"
            f" · 过滤 {manifest.filtered_groups} 组 · 去重后保留 {len(manifest.items)} 个附件"
            f" · 已知大小 {_size(manifest.items)}{count_only_note}")


def _range(catalog, folders):
    chosen = set(folders)
    return "、".join(str(i) for i, f in enumerate(catalog.folders, 1) if f in chosen)


def _confirmation(request, ticket, label):
    items = ticket.selected_items
    catalog = request.scope.catalog
    target = ticket.output_dir / "Bot" / str(catalog.bot_id)
    archives = tuple(item for item in items if item.kind == "archive")
    archive_note = f"其中压缩包 {len(archives)} 个，大小 {_size(archives)}\n" if archives else ""
    return (f"账号：{label}（Telegram ID：{ticket.user_id}）\n"
            f"Bot：{ticket.bot_username}（ID：{catalog.bot_id}）\n"
            f"清单范围：文件夹 {_range(catalog, request.selected)}\n"
            f"本次下载：文件夹 {_range(catalog, (item.folder for item in items))}\n"
            f"选中 {len(items)} / {len(ticket.manifest.items)} 个附件，大小 {_size(items)}\n"
            f"{archive_note}保存至：{target}\n\n"
            f"每个文件保存后须至少剩余 {MIN_FREE_BYTES / GIB:g} GiB，否则暂停。"
            "请另留临时空间，暂停后需重新确认。不会自动清理本地文件。确定开始下载？")


class MiaomiaoDialog:
    """No Bot requests on open, no file transfers from listing, scanning or restoring."""

    def __init__(self, parent: tk.Misc, account_label: str, submit, *, interrupt=None,
                 batch_submit=None, embedded=False, preferences=None, account_current=None,
                 layout_changed=None):
        self._submit = submit
        self._batch_submit = batch_submit if batch_submit and _batch_available() else None
        self._account_label = account_label
        self._interrupt = interrupt
        self._embedded = embedded
        self._preferences = preferences
        self._account_current = account_current or (lambda: True)
        self._layout_changed = layout_changed
        self._plugin = self._plugin_button = None
        self._plugin_warning = ""
        self._busy_action = None
        self._rendered_items = ()
        self._submitted_selection = None
        self._bot_display_name = ""
        self._generation = 0
        self._catalog = self._scope = None
        self._result = self._request = None
        self._batch = self._confirming = False
        self.busy = False
        self._cancel = threading.Event()
        self._timer = None
        self._closing = False

        win = self.window = ttk.Frame(parent) if embedded else tk.Toplevel(parent)
        if not embedded:
            win.withdraw()
            win.title("Bot")
            win.transient(parent)
        theme = ui_theme.ensure_theme(parent)
        p = theme.px
        shell = (ui_theme.dialog_frame(win, padding=(p(12), p(8))) if embedded
                 else ui_theme.dialog_frame(win))
        viewport = ttk.Frame(shell) if embedded else shell
        viewport.columnconfigure(0, weight=1)
        viewport.rowconfigure(0, weight=1)
        canvas = self._content_canvas = tk.Canvas(
            viewport, width=1, height=1, borderwidth=0, highlightthickness=0,
            background=ui_theme.BG, yscrollincrement=0,
        )
        canvas.grid(row=0, column=0, sticky="nsew")
        body = self._body = ttk.Frame(canvas)
        self._content_window = canvas.create_window((0, 0), window=body, anchor="nw")
        self._content_scrollbar = ttk.Scrollbar(viewport, orient="vertical", command=self._scroll_content)
        canvas.configure(yscrollcommand=self._content_scrollbar.set)
        self._content_fit_pending = self._content_focus_pending = None
        body.columnconfigure(0, weight=1)
        body.rowconfigure(3 if embedded else 6, weight=1 if embedded else 2)

        header = ttk.Frame(shell if embedded else body)
        if embedded:
            header.columnconfigure(0, weight=1)
            identity = ttk.Frame(header)
            identity.grid(row=0, column=0, sticky="ew")
            toolbar = ttk.Frame(header)
            toolbar.grid(row=0, column=1, sticky="e")
            self._header, self._header_identity, self._header_actions = header, identity, toolbar
        else:
            header.grid(row=0, column=0, sticky="ew")
            identity = toolbar = header
        if preferences is not None:
            self._plugin_button = ttk.Button(toolbar, text="插件设置", command=self._manage_plugins)
            self._plugin_button.pack(side="right", padx=(p(6 if embedded else 8), 0))
        self._identity = ttk.Label(identity, style="Muted.TLabel")
        self._identity.pack(side="right")
        self._account_header = ttk.Label(identity, text=f"当前账号：{account_label}",
                                         style="Section.TLabel", width=1)
        self._account_header.pack(side="left", fill="x", expand=True)
        disclosure = ("读取目录会发送 /start 并点击菜单。试跑和扫描会让 Bot 发送内容，"
                      "只生成清单，不会自动下载。")
        if not embedded:
            ttk.Label(body, style="Muted.TLabel", wraplength=p(576), justify="left",
                      text=disclosure).grid(row=1, column=0, sticky="w", pady=(p(4), p(8)))

        form = ttk.Frame(body)
        form.grid(row=2, column=0, sticky="ew", pady=(p(6), 0) if embedded else 0)
        form.columnconfigure(1, weight=1)
        self._form = form
        for row, label in enumerate(("Bot 用户名", "广告关键词")):
            ttk.Label(form, text=label).grid(row=row, column=0, sticky="w", padx=(0, p(10)))
        self._bot = tk.StringVar(win)
        self._bot_entry = ttk.Entry(form, textvariable=self._bot, width=12)
        self._bot_entry.grid(row=0, column=1, sticky="ew", pady=p(3))
        self._load = ttk.Button(toolbar if embedded else form, text="读取文件夹",
                                command=lambda: self._start("folders"))
        if embedded:
            self._scan_settings = ttk.Button(
                toolbar, text="扫描设置", command=self._toggle_scan_settings, width=8)
            self._scan_settings.pack(side="right", padx=(p(6), 0))
            self._load.pack(side="right")
            self._disclosure = ttk.Label(form, text=disclosure, style="Muted.TLabel", justify="left")
            self._disclosure.grid(row=4, column=0, columnspan=3, sticky="ew", pady=(p(4), 0))
            form.grid_remove()
        else:
            self._load.grid(row=0, column=2, sticky="e", padx=(p(8), 0))
        self._alias = tk.StringVar(win)
        if embedded:
            ttk.Label(form, text="显示名称").grid(row=3, column=0, sticky="w")
            self._alias_entry = ttk.Entry(form, textvariable=self._alias, width=12)
            self._alias_entry.grid(row=3, column=1, sticky="ew", pady=p(3))
            self._save_alias = ttk.Button(form, text="保存名称", command=self._remember_alias)
            self._save_alias.grid(row=3, column=2, sticky="e", padx=(p(8), 0))
            self._alias_entry.bind("<Return>", lambda _event: self._remember_alias() or "break")
        self._words = tk.StringVar(win, value="" if preferences else "赞助")
        self._word_entry = ttk.Entry(form, textvariable=self._words, width=12)
        self._word_entry.grid(row=1, column=1, columnspan=2, sticky="ew", pady=p(3))
        ttk.Label(form, text="多个词用逗号分隔，命中相册中的一条就过滤整组。",
                  style="Muted.TLabel").grid(row=2, column=1, columnspan=2, sticky="w")

        single_title, batch_title = "单文件夹试跑", "批量清单"
        # Size both headers for the longer label at the current Tk scale.
        # Include the shared tab padding, focus ring and border.
        tab_style = "Miaomiao.TNotebook"
        tab_width = max(theme.fonts["base"].measure(title) for title in (single_title, batch_title)) + p(36)
        ttk.Style(win).configure(tab_style, mintabwidth=tab_width)
        if embedded:
            panes = self._panes = ttk.Panedwindow(body, orient="vertical")
            panes.grid(row=3, column=0, sticky="nsew", pady=(p(5), 0))
            self._batch_share = 0.35
            self._sash_dragging = False
            self._tabs = ttk.Notebook(panes, style=tab_style)
            panes.add(self._tabs, weight=1)
        else:
            self._panes = None
            self._tabs = ttk.Notebook(body, style=tab_style)
            self._tabs.grid(row=3, column=0, sticky="nsew", pady=(p(8), 0))
        single = ttk.Frame(self._tabs, padding=p(8))
        self._tabs.add(single, text=single_title)
        self._folder = ttk.Combobox(single, height=12, width=12, state="disabled")
        self._folder.pack(fill="x")
        ttk.Label(single, text="只试跑一个文件夹，不会继续下一个。", style="Muted.TLabel").pack(
            anchor="w", pady=(p(5), 0))
        batch = ttk.Frame(self._tabs, padding=p(6))
        self._tab_pages = (single, batch)
        self._tabs.add(batch, text=batch_title, state="normal" if self._batch_submit else "disabled")
        self._picker_bar, self._folder_count, self._folder_all, self._folder_clear = self._selection_bar(
            batch, "文件夹", self._pick_folders, p)
        self._picker_bar.pack(fill="x", pady=(0, p(4)))
        picker, self._picker = ui_theme.scrolled(batch, lambda frame: ttk.Treeview(
            frame, columns=("index", "name", "count"), show="headings", height=4,
            selectmode="extended"), horizontal=True)
        picker.pack(fill="both", expand=True)
        for key, title, width in (("index", "序号", 64), ("name", "文件夹", 292), ("count", "消息数", 84)):
            self._picker.heading(key, text=title, anchor="w")
            self._picker.column(key, width=p(width), minwidth=p(56), stretch=key == "name")

        if embedded:
            media = self._media_panel = ttk.Frame(self._panes)
            media.columnconfigure(0, weight=1)
            media.rowconfigure(2, weight=1)
            self._panes.add(media, weight=2)
            # Native Treeview selection stays authoritative; the marks merely
            # expose it and provide a click target without needing Ctrl.
            self._selection_icons = theme.icons
            self._marked_rows = set()
            ttk.Label(self._picker_bar, text="文件夹", style="Section.TLabel").pack(
                side="left", before=self._folder_count, padx=(0, p(8)))
        else:
            media = body
        self._summary = ttk.Label(media, wraplength=p(576), justify="left")
        self._summary.grid(row=0 if embedded else 4, column=0,
                           sticky="ew" if embedded else "w", pady=(p(5 if embedded else 8), p(4)))
        self._media_bar, self._media_count, self._media_all, self._media_clear = self._selection_bar(
            media, "" if embedded else "媒体", self._pick_media, p)
        if embedded:
            ttk.Label(self._media_bar, text="附件清单", style="Section.TLabel").pack(
                side="left", before=self._media_count, padx=(0, p(8)))
        self._media_bar.grid(row=1 if embedded else 5, column=0, sticky="ew", pady=(0, p(4)))
        self._media_bar.grid_remove()
        columns = (("message", "消息 ID", 96), ("kind", "类型", 66),
                   ("name", "文件名", 220), ("size", "大小", 100))
        if embedded:
            self._trial_columns = tuple(key for key, _, _ in columns)
            columns = (("folder", "文件夹", 138),) + columns
        table, self._tree = ui_theme.scrolled(media, lambda frame: ttk.Treeview(
            frame, columns=tuple(key for key, _, _ in columns), show="headings", height=6,
            selectmode="browse"), horizontal=True)
        self._media_frame = table
        table.grid(row=2 if embedded else 6, column=0, sticky="nsew")
        self._tree.heading("#0", text="选中" if embedded else "文件夹", anchor="w")
        self._tree.column("#0", width=p(52 if embedded else 138), minwidth=p(52 if embedded else 60),
                          stretch=False)
        if embedded:
            self._tree.configure(displaycolumns=self._trial_columns)
            self._tree.bind("<Button-1>", self._toggle_media_mark, add="+")
        for key, title, width in columns:
            anchor = "e" if key == "size" else "w"
            self._tree.heading(key, text=title, anchor=anchor)
            self._tree.column(key, width=p(width), minwidth=p(96 if key == "name" else width),
                              stretch=key == "name", anchor=anchor)

        footer = self._footer = ttk.Frame(shell)
        footer.columnconfigure(0, weight=1)
        buttons = ttk.Frame(footer)
        if embedded:
            # Reserve the action footer before the header or scroll
            # viewport negotiate height inside the main window's sash.
            footer.pack(side="bottom", fill="x", pady=(p(3), 0))
            header.pack(side="top", fill="x")
            viewport.pack(side="top", fill="both", expand=True)
            summary = self._footer_info = ttk.Frame(footer)
            summary.columnconfigure(0, weight=1)
            separator = ttk.Separator(footer)
            separator.grid(row=0, column=0, columnspan=2, sticky="ew", pady=(0, p(5)))
            summary.grid(row=1, column=0, sticky="ew")
            buttons.grid(row=1, column=1, sticky="e")
            self._footer_actions = buttons
        else:
            footer.grid(row=1, column=0, columnspan=2, sticky="ew")
            summary = footer
            buttons.grid(row=1, column=0, sticky="ew")
        self._status = ttk.Label(summary, style="Muted.TLabel", wraplength=p(576), justify="left",
                                 **({"width": 1} if embedded else {}))
        self._status.grid(row=0, column=0, sticky="ew" if embedded else "w",
                          pady=0 if embedded else p(8))
        buttons.columnconfigure(1, weight=1)
        self._stop = ttk.Button(buttons, text="取消本次", command=self.cancel)
        self._stop.grid(row=0, column=0, padx=(0, p(6)) if embedded else 0)
        if not embedded:
            ttk.Button(buttons, text="关闭", command=self.close).grid(row=0, column=5)
        self._trial = ui_theme.primary_button(
            buttons, "试跑并生成清单", command=lambda: self._start("preview"))
        self._trial.grid(row=0, column=4, padx=(0, p(6 if embedded else 8)))
        self._restore = ttk.Button(buttons, text="恢复清单", command=lambda: self._start("restore"))
        scan_button = ttk.Button if embedded else ui_theme.primary_button
        self._scan = scan_button(buttons, text="扫描所选", command=lambda: self._start("scan"), width=9)
        download_button = ui_theme.primary_button if embedded else ttk.Button
        self._download = download_button(
            buttons, text="加入下载队列" if embedded else "下载所选…", command=self._confirm_download)
        for i, btn in enumerate((self._restore, self._scan), start=2):
            btn.grid(row=0, column=i, padx=(0, p(6 if embedded else 8)))
            btn.grid_remove()
        if embedded:
            self._target = ttk.Label(summary, style="Muted.TLabel", width=1, justify="left")
            self._target.grid(row=1, column=0, sticky="ew", pady=(p(3), 0))
            self._download.grid(row=0, column=5, sticky="e")
        else:
            self._download.grid(row=0, column=4, padx=(0, p(8)))
        self._download.grid_remove()

        self._traces = [(var, var.trace_add("write", handler)) for var, handler in (
            (self._bot, self._reset_catalog), (self._words, self._reset_preview))]
        self._folder.bind("<<ComboboxSelected>>", self._reset_preview)
        self._tabs.bind("<<NotebookTabChanged>>", self._change_tab)
        self._picker.bind("<<TreeviewSelect>>", self._change_folders)
        self._tree.bind("<<TreeviewSelect>>", self._media_changed)
        if not embedded:
            win.protocol("WM_DELETE_WINDOW", self.close)
        win.bind("<Destroy>", self._destroyed, add="+")
        win.bind("<FocusIn>", self._check_login, add="+")
        if preferences:
            self._refresh_plugin(force=True)
        else:
            self._reset_catalog()
        # Measure one fully usable row, including its heading and a horizontal
        # scrollbar, rather than letting a multi-line status consume all rows.
        self._tree.configure(height=1)
        self._picker.configure(height=1)
        win.update_idletasks()
        self._batch_min_height = (
            self._tabs.winfo_reqheight() + picker.horizontal_scrollbar.winfo_reqheight() + p(3)
        )
        self._media_min_height = (
            self._tree.winfo_reqheight() + table.horizontal_scrollbar.winfo_reqheight() + p(3)
        )
        if embedded:
            self._embedded_layout = None
            self._header.bind("<Configure>", self._layout_embedded_header, add="+")
            self._footer.bind("<Configure>", self._layout_embedded_footer, add="+")
            self._download.bind("<Configure>", self._layout_embedded_footer, add="+")
            self._footer_info.bind("<Configure>", self._wrap_embedded_footer, add="+")
            self._media_panel.bind("<Configure>", self._wrap_embedded_media, add="+")
            self._panes.bind("<Configure>", self._layout_embedded_panes, add="+")
            self._panes.bind("<ButtonPress-1>", self._start_dragging_panes, add="+")
            self._panes.bind("<ButtonRelease-1>", self._finish_dragging_panes, add="+")
            for tree in (self._picker, self._tree):
                tree.bind("<Configure>", self._queue_content_fit, add="+")
            self._form.bind("<Configure>", self._wrap_scan_notice, add="+")
        else:
            body.rowconfigure(6, minsize=self._media_min_height)
            self._tree.configure(height=6)
            self._picker.configure(height=4)
        if not embedded:
            sw, sh = parent.winfo_screenwidth(), parent.winfo_screenheight()
            area = primary_client_area(sw, sh, theme.scale) or ClientArea(
                0, 0, sw - p(16), sh - p(48)
            )
            min_width, min_height = min(p(626), area.width), min(p(572), area.height)
            win.minsize(min_width, min_height)
            # Reserve the batch table's wider request before mapping the dialog.
            # Change the viewport with the page, never the user's outer geometry.
            if self._batch_submit:
                self._tree.configure(show="tree headings")
            win.update_idletasks()
            requested_width = max(body.winfo_reqwidth(), footer.winfo_reqwidth()) + 2 * p(18)
            requested_height = body.winfo_reqheight() + footer.winfo_reqheight() + 2 * p(14)
            width = max(min_width, min(requested_width, area.width))
            height = max(min_height, min(requested_height, area.height))
            self._tree.configure(show="headings")
            self._size_tab_content(False)
            # Center the whole decorated window, not just the Tk client area.
            # Leave room for the caption and Windows' usable-screen boundary.
            x, y = ui_theme.centered_position(parent, width, height)
            x = max(area.left, min(x, area.left + area.width - width))
            y = max(area.top, min(y, area.top + area.height - height))
            win.geometry(f"{width}x{height}+{x}+{y}")
        canvas.bind("<Configure>", self._queue_content_fit, add="+")
        body.bind("<Configure>", self._queue_content_fit, add="+")
        # Row requests can change without changing the canvas or its embedded
        # frame size; a wrapped summary still needs a fresh scroll extent.
        self._summary.bind("<Configure>", self._queue_content_fit, add="+")
        win.bind("<FocusIn>", self._reveal_content_focus, add="+")
        win.bind("<MouseWheel>", self._scroll_content_wheel, add="+")
        if embedded:
            for widget in (self._bot_entry, self._word_entry, self._alias_entry,
                           self._tabs, self._picker, self._tree):
                widget.bind("<FocusIn>", self._reveal_content_focus, add="+")
            if self._batch_submit:
                self._tabs.select(1)
                self._change_tab()
        else:
            win.deiconify()
            self._bot_entry.focus_set()

    def _queue_content_fit(self, _event=None):
        if self._content_fit_pending is None:
            self._content_fit_pending = self.window.after_idle(self._fit_content_viewport)

    def _fit_content_viewport(self):
        self._content_fit_pending = None
        canvas, body = self._content_canvas, self._body
        # First use each table's normal ability to shrink; scroll the outer
        # body only when the usable viewport cannot fit even those minima.
        needed = body.winfo_reqheight()
        if not self._embedded:
            needed -= max(0, self._media_frame.winfo_reqheight() - self._media_min_height)
            if self._batch:
                needed -= max(0, self._tabs.winfo_reqheight() - self._batch_min_height)
        else:
            # Even in a short viewport, each pane must have room for at
            # least one complete row. Scroll the combined body only as a
            # fallback; do not steal space from the fixed action footer.
            overhead = max(0, needed - self._panes.winfo_reqheight())
            # Give the sash room to move inside the scrollable workspace,
            # even if both panes would otherwise be at their minima.
            drag_room = ui_theme.px(self.window, 36) if self._batch else 0
            needed = max(needed, overhead + sum(self._embedded_pane_minima()) + drag_room)
        width, viewport = canvas.winfo_width(), canvas.winfo_height()
        height = max(viewport, needed)
        if height > viewport:
            self._content_scrollbar.grid(row=0, column=1, sticky="ns")
        else:
            self._content_scrollbar.grid_remove()
        old_size = tuple(int(canvas.itemcget(self._content_window, dim)) for dim in ("width", "height"))
        if old_size != (width, height):
            canvas.itemconfigure(self._content_window, width=width, height=height)
            canvas.configure(scrollregion=(0, 0, width, height))
            if height > viewport and self._content_focus_pending is None:
                # The embedded frame's child geometry settles after the
                # canvas height is assigned. Re-check the focus at that time.
                self._content_focus_pending = self.window.after_idle(self._reveal_current_focus)
        if height <= viewport and canvas.canvasy(0) != 0:
            canvas.yview_moveto(0)
        if self._embedded:
            self._layout_embedded_panes()
            if self._layout_changed is not None:
                self._layout_changed()

    def embedded_height_bounds(self):
        """Client heights that keep a complete row reachable, and leave useful drag room."""
        p = lambda value: ui_theme.px(self.window, value)
        style = ttk.Style(self.window)
        row = self._tree.winfo_pixels(style.lookup("Treeview", "rowheight") or p(28))
        chrome = self._header.winfo_reqheight() + self._footer.winfo_reqheight() + p(19)
        minimum = chrome + 2 * row + p(8)
        preferred = chrome + sum(self._embedded_pane_minima()) + p(64)
        return minimum, max(minimum, preferred)

    def _reveal_current_focus(self):
        self._content_focus_pending = None
        try:
            widget = self.window.focus_get()
        except (KeyError, tk.TclError):
            # Native combo popdowns are not always Tkinter widget objects.
            return
        if widget is not None:
            self._reveal_content_widget(widget)

    def _reveal_content_focus(self, event):
        self._reveal_content_widget(event.widget)

    def _reveal_content_widget(self, child):
        canvas = self._content_canvas
        if (not isinstance(child, tk.Misc) or child is self._body or not child.winfo_viewable()
                or str(canvas.tk.call("focus")) != str(child)):
            return
        y = 0
        widget = child
        while widget is not self._body:
            if widget is canvas or not getattr(widget, "master", None):
                return
            y += widget.winfo_y()
            widget = widget.master
        top = canvas.canvasy(0)
        viewport = canvas.winfo_height()
        height = int(canvas.itemcget(self._content_window, "height"))
        if not height:
            return
        bottom = y + min(child.winfo_height(), viewport)
        if y < top:
            canvas.yview_moveto(y / height)
        elif bottom > top + viewport:
            canvas.yview_moveto((bottom - viewport) / height)

    def _scroll_content(self, *args):
        # An explicit scrollbar or wheel action takes priority over an idle
        # focus adjustment that was queued during a size change.
        if self._content_focus_pending is not None:
            self.window.after_cancel(self._content_focus_pending)
            self._content_focus_pending = None
        self._content_canvas.yview(*args)

    def _scroll_content_wheel(self, event):
        target = event.widget
        # The tables and the combobox retain their native wheel behavior.
        while getattr(target, "master", None) and target is not self._body:
            if target.winfo_class() in ("Treeview", "TCombobox", "TScrollbar"):
                return
            target = target.master
        if target is self._body and self._content_scrollbar.winfo_manager() and event.delta:
            self._scroll_content("scroll", -1 if event.delta > 0 else 1, "units")
            return "break"

    def _size_tab_content(self, batch):
        # ttk.Notebook otherwise requests the height of its tallest page.
        # Give trial only its natural height; let both batch tables resize
        # with the dialog, leaving the footer and status outside those rows.
        self._tabs.configure(height=self._tab_pages[int(batch)].winfo_reqheight())
        if self._embedded:
            self._layout_embedded_panes()
        else:
            self._body.rowconfigure(3, weight=int(batch),
                                    minsize=self._batch_min_height if batch else 0)
        self._queue_content_fit()

    def _toggle_scan_settings(self):
        if self._form.winfo_manager():
            self._form.grid_remove()
            self._scan_settings.configure(text="扫描设置")
        else:
            self._form.grid()
            self._scan_settings.configure(text="收起设置")
        self._queue_content_fit()

    def _layout_embedded_header(self, _event=None):
        width = self._header.winfo_width()
        if width <= 1:
            return
        stacked = width < self._header_actions.winfo_reqwidth() + ui_theme.px(self.window, 132)
        row, col = (1, 0) if stacked else (0, 1)
        if int(self._header_actions.grid_info()["row"]) != row:
            self._header_actions.grid_configure(row=row, column=col)

    def _layout_embedded_footer(self, _event=None):
        width = self._footer.winfo_width()
        if width <= 1:
            return
        gap = ui_theme.px(self.window, 6)
        actions = (self._stop, self._restore, self._scan, self._download) if self._batch else (
            self._stop, self._trial)
        actions_width = sum(widget.winfo_reqwidth() + gap for widget in actions)
        stacked = width < actions_width + ui_theme.px(self.window, 165)
        separate_download = self._batch and width < actions_width
        layout = (stacked, separate_download, self._batch)
        if layout != self._embedded_layout:
            self._embedded_layout = layout
            self._footer_actions.grid_configure(row=2 if stacked else 1, column=0 if stacked else 1)
            if self._batch:
                self._download.grid_configure(
                    row=int(separate_download), column=0 if separate_download else 5,
                    columnspan=6 if separate_download else 1,
                    pady=(gap, 0) if separate_download else 0,
                )

    @staticmethod
    def _wrap_labels(parent, *labels):
        width = parent.winfo_width()
        if width > 1:
            for label in labels:
                if label.winfo_pixels(label.cget("wraplength") or 0) != width:
                    label.configure(wraplength=width)

    def _wrap_embedded_footer(self, _event=None):
        self._wrap_labels(self._footer_info, self._status, self._target)

    def _wrap_embedded_media(self, _event=None):
        self._wrap_labels(self._media_panel, self._summary)

    def _wrap_scan_notice(self, _event=None):
        self._wrap_labels(self._form, self._disclosure)

    def _embedded_pane_minima(self):
        top = self._tabs.winfo_reqheight()
        configured = self._tabs.winfo_pixels(self._tabs.cget("height") or 0)
        if configured > 0:
            # A horizontal scrollbar can appear after the current tab's
            # requested height was set, so include its latest request.
            chrome = max(0, top - configured)
            top = max(top, self._tab_pages[int(self._batch)].winfo_reqheight() + chrome)
        return top, self._media_panel.winfo_reqheight(), ui_theme.px(self.window, 8)

    def _layout_embedded_panes(self, _event=None):
        if not self._panes or self._sash_dragging or self._panes.winfo_height() <= 1:
            return
        top_min, bottom_min, sash = self._embedded_pane_minima()
        height = self._panes.winfo_height()
        last = max(1, height - bottom_min - sash)
        target = max(top_min, round(height * self._batch_share)) if self._batch else top_min
        position = min(last, target)
        if self._panes.sashpos(0) != position:
            self._panes.sashpos(0, position)

    def _start_dragging_panes(self, event):
        if self._panes.identify(event.x, event.y) != "":
            if not self._batch:
                return "break"
            self._sash_dragging = True

    def _finish_dragging_panes(self, _event):
        if self._sash_dragging:
            self._sash_dragging = False
            height = self._panes.winfo_height()
            if height > 1:
                self._batch_share = self._panes.sashpos(0) / height
            self._layout_embedded_panes()

    def _refresh_page_identity(self):
        name = self._bot_display_name or (self._plugin.name if self._plugin else "Bot")
        bot = self._bot.get().strip()
        self._account_header.configure(text=f"{name}  ·  {bot}" if bot else name)

    def _refresh_plugin(self, *, force=False):
        before, old_warning = self._plugin, self._plugin_warning
        self._plugin_warning = ""
        try:
            self._plugin = self._preferences.require() if self._preferences.selected() else None
        except (OSError, PluginError):
            self._plugin = None
            self._plugin_warning = "当前插件版本不可用，请在「插件设置」中检查。"
        if force or self._plugin != before or old_warning != self._plugin_warning:
            self._bot.set((self._preferences.username() or self._plugin.username) if self._plugin else "")
            self._words.set(", ".join(self._plugin.rules.default_filters) if self._plugin else "")
            self._reset_catalog()

    def _manage_plugins(self):
        from tgdl.bot_plugin_ui import PluginDialog

        if self.busy or self._closing or self._confirming or not self._account_current():
            return
        self._confirming = True
        self._controls()
        try:
            PluginDialog(self.window, self._preferences, self._account_label,
                         lambda: not self._closing and self._account_current()).show()
        finally:
            self._confirming = False
            if not self._closing and self.window.winfo_exists():
                self._refresh_plugin()
                self._controls()

    def _remember_alias(self):
        if not self._preferences or self.busy or not self._scope or not self._check_login():
            return
        try:
            text = self._preferences.set_alias(self._catalog.bot_id, self._alias.get(),
                                               expected=self._scope.plugin_pin)
            self._bot_display_name = text or self._catalog.display_name or self._scope.bot_username
            self._alias.set(self._bot_display_name)
            self._refresh_page_identity()
        except (TGDLInputError, OSError, ValueError) as exc:
            self._failed(exc)

    def _fit_media_columns(self, batch):
        # The flexible filename column can retain width gained in trial mode.
        # Give the folder column its space when it reappears; on narrow
        # windows the existing horizontal scrollbar still handles overflow.
        tree = self._tree
        fixed = ("message", "kind", "size")
        if batch:
            fixed = ("#0", "folder", *fixed) if getattr(self, "_embedded", False) else ("#0", *fixed)
        available = tree.winfo_width() - ui_theme.px(tree, 4)
        width = available - sum(tree.column(name, "width") for name in fixed)
        tree.column("name", width=max(tree.column("name", "minwidth"), width))

    @staticmethod
    def _selection_bar(parent, label, pick, p):
        bar = ttk.Frame(parent)
        count = ttk.Label(bar, style="Muted.TLabel", width=1)
        count.pack(side="left", fill="x", expand=True)
        clear = ttk.Button(bar, text="清空", command=lambda: pick(False))
        clear.pack(side="right")
        all_button = ttk.Button(bar, text="全选" + label, command=lambda: pick(True))
        all_button.pack(side="right", padx=(p(6), p(6)))
        return bar, count, all_button, clear

    def _change_tab(self, *_):
        batch = self._tabs.index("current") == 1
        if self.busy or batch == self._batch:
            return
        self._batch = batch
        self._size_tab_content(batch)
        self._tree.configure(show="tree headings" if batch else "headings")
        if hasattr(self, "_trial_columns"):
            self._tree.configure(displaycolumns="#all" if batch else self._trial_columns)
        self._fit_media_columns(batch)
        if batch:
            self._trial.grid_remove()
            self._media_bar.grid()
            for btn in self._restore, self._scan, self._download:
                btn.grid()
        else:
            for btn in self._restore, self._scan, self._download:
                btn.grid_remove()
            self._media_bar.grid_remove()
            self._trial.grid()
        self._reset_preview()
        if hasattr(self, "_embedded_layout"):
            self._layout_embedded_footer()

    def _pick_folders(self, all_items):
        if not self.busy and not self._confirming:
            self._picker.selection_set(self._picker.get_children() if all_items else ())

    def _pick_media(self, all_items):
        if getattr(self, "_embedded", False):
            if not self._confirming and self._result is not None and (
                    not self.busy or self._busy_action == "scan"):
                items = self._result.manifest.items
                self._tree.selection_set(tuple(str(i) for i, item in enumerate(items)
                                               if all_items and item.size and item.size > 0))
                # Tk emits TreeviewSelect via the event queue. Keep the
                # one-click consent text in sync as soon as this action returns.
                self._controls()
            return
        if not self.busy and not self._confirming and self._complete():
            selected = set(self._tree.selection()) if all_items else set()
            # An existing explicit archive choice survives "全选媒体", but it
            # must not fetch several extra GiB just because the user clicks it.
            items = self._result.manifest.items
            self._tree.selection_set(tuple(str(index) for index, item in enumerate(items)
                                            if all_items and (item.kind != "archive"
                                                              or str(index) in selected)))

    def _change_folders(self, *_):
        if self._batch and not self.busy and self._request != self._selection():
            self._reset_preview()
        else:
            self._controls()

    def _media_changed(self, *_):
        if self._batch:
            if getattr(self, "_embedded", False) and self._result is not None:
                items = self._result.manifest.items
                ignored = [row for row in self._tree.selection()
                           if not row.isdecimal() or int(row) >= len(items)
                           or not items[int(row)].size or items[int(row)].size <= 0]
                if ignored:
                    self._tree.selection_remove(*ignored)
            self._sync_media_marks()
            self._controls()

    def _toggle_media_mark(self, event):
        tree = self._tree
        if (not self._batch or tree.cget("selectmode") == "none"
                or tree.identify_region(event.x, event.y) != "tree"):
            return
        row = tree.identify_row(event.y)
        if self._result is not None and row.isdecimal():
            items = self._result.manifest.items
            if int(row) < len(items) and (items[int(row)].size or 0) > 0:
                if row in tree.selection():
                    tree.selection_remove(row)
                else:
                    tree.selection_add(row)
                tree.focus(row)
                tree.focus_set()
        return "break"

    def _sync_media_marks(self):
        if not hasattr(self, "_marked_rows"):
            return
        selected = set(self._tree.selection()) if self._batch else set()
        for row in self._marked_rows ^ selected:
            if self._tree.exists(row):
                self._tree.item(row, **self._mark_options(row in selected))
        self._marked_rows = selected

    def _mark_options(self, checked, *, disabled=False):
        icon = self._selection_icons.get(
            "check_on" if checked else "check_off_disabled" if disabled else "check_off")
        if icon:
            return {"image": icon}
        return {"text": "[x]" if checked else "[ ]"}

    def _reset_catalog(self, *_):
        self._generation += 1
        self._scope = self._catalog = None
        package = getattr(self, "_plugin", None)
        embedded = getattr(self, "_embedded", False)
        identity = ("本地已启用" if embedded else package.name[:14]) if package else ""
        self._identity.configure(text=f"{identity} · {package.pin.plugin_version}" if package else "")
        if embedded:
            self._bot_display_name = ""
            self._alias.set("")
            if hasattr(self, "_marked_rows"):
                self._refresh_page_identity()
        self._folder.set("")
        self._folder.configure(values=())
        self._picker.delete(*self._picker.get_children())
        self._reset_preview()

    def _reset_preview(self, *_):
        self._result = self._request = None
        self._rendered_items = ()
        self._submitted_selection = None
        self._tree.delete(*self._tree.get_children())
        if hasattr(self, "_marked_rows"):
            self._marked_rows.clear()
        embedded = getattr(self, "_embedded", False)
        self._set_summary(("" if self._batch else "附件清单") if embedded else "媒体清单")
        if getattr(self, "_preferences", None) and not self._plugin:
            message = self._plugin_warning or "当前账号未启用插件，请先打开「插件设置」导入并启用。"
        elif self._catalog is None:
            message = ("请核对 Bot 用户名，「读取文件夹」会发送 /start 并点击菜单，不会自动下载。"
                       if getattr(self, "_plugin", None) and self._bot.get().strip()
                       else "请填写 Bot 的 @用户名，不要填写分享链接或分享码。")
        elif not _keywords(self._words.get()):
            message = "请至少填写一个广告关键词。"
        elif self._batch:
            message = "按 Ctrl / Shift 多选文件夹，按序扫描。恢复清单只读取已保存的进度。"
        elif self._folder.current() < 0:
            message = f"已读取 {len(self._catalog.folders)} 个文件夹，请选择一个试跑。"
        else:
            message = "仅试跑所选文件夹，不会继续下一个。"
        self._status.configure(text=message, style="Muted.TLabel")
        self._controls()

    def _selection(self):
        if not self._batch or not self._scope or not self._batch_submit:
            return None
        marked = set(self._picker.selection())
        selected = tuple(f for i, f in enumerate(self._catalog.folders) if str(i) in marked)
        words = _keywords(self._words.get())
        if (not selected or not words or self._scope.generation != self._generation
                or self._scope.bot_username != self._bot.get().strip()):
            return None
        return BatchRequest(self._scope, selected, words)

    def _complete(self):
        return (self._result is not None and self._request is not None
                and not self._result.error and self._result.failed is None
                and self._result.manifest.completed == self._request.selected)

    def _selected_items(self):
        embedded = getattr(self, "_embedded", False)
        if self._result is None or (not embedded and not self._complete()) or self._request != self._selection():
            return ()
        items = self._result.manifest.items
        return tuple(items[i] for i in sorted(int(x) for x in self._tree.selection())
                     if i < len(items) and (not embedded or (items[i].size and items[i].size > 0)))

    def _controls(self):
        locked = self.busy or self._confirming
        state = "disabled" if locked else "normal"
        embedded = getattr(self, "_embedded", False)
        can_pick = not locked or (embedded and self._busy_action == "scan")
        if embedded:
            alias_state = state if self._catalog is not None else "disabled"
            self._alias_entry.configure(state=alias_state)
            self._save_alias.configure(state=alias_state)
        if getattr(self, "_plugin_button", None) is not None:
            self._plugin_button.configure(state=state)
            if not self._plugin:
                state = "disabled"
        self._bot_entry.configure(state=state)
        self._word_entry.configure(state=state)
        self._load.configure(state=state if self._bot.get().strip() else "disabled")
        ready = not locked and self._catalog is not None
        self._folder.configure(state="readonly" if ready else "disabled")
        selected = ready and self._folder.current() >= 0 and _keywords(self._words.get())
        self._trial.configure(state="normal" if selected and not self._batch else "disabled")
        self._stop.configure(state="normal" if self.busy and not self._cancel.is_set()
                             and (not embedded or self._busy_action != "download") else "disabled")
        self._tabs.tab(0, state="disabled" if self._batch and locked else "normal")
        self._tabs.tab(1, state="disabled" if not self._batch_submit or (not self._batch and locked) else "normal")
        self._tree.configure(selectmode="none" if not can_pick else ("extended" if self._batch else "browse"))
        if not self._batch:
            if embedded:
                self._set_download_target("")
            return
        self._picker.configure(selectmode="extended" if ready else "none")
        total = len(self._catalog.folders) if self._catalog else 0
        self._folder_count.configure(text=f"已选 {len(self._picker.selection())} / {total} 个文件夹，按目录顺序扫描")
        for btn in self._folder_all, self._folder_clear:
            btn.configure(state="normal" if ready else "disabled")
        request = self._selection()
        allowed = "normal" if ready and request else "disabled"
        self._restore.configure(state=allowed)
        resume = self._result is not None and self._request == request
        self._scan.configure(text="继续扫描" if resume and not self._complete() else "扫描所选",
                             state="disabled" if resume and self._complete() else allowed)
        items = self._selected_items()
        unknown = any(not item.size or item.size < 0 for item in items)
        note = " · 请取消大小未知的附件" if unknown else ""
        self._media_count.configure(text=f"已选 {len(items)} 个 · 已知大小 {_size(items)}{note}")
        for btn in self._media_all, self._media_clear:
            btn.configure(state="normal" if can_pick and self._result is not None and self._result.manifest.items
                          and (embedded or self._complete()) else "disabled")
        if embedded:
            archives = tuple(i for i in items if i.kind == "archive")
            warning = f" · 含压缩包 {len(archives)} 个，{_size(archives)}" if archives else ""
            target = self._scope.output_dir / "Bot" / str(self._scope.catalog.bot_id) if self._scope else ""
            self._set_download_target(f"保存至：{target}{warning}" if target else "")
            self._download.configure(
                text=f"加入下载队列 · {len(items)} 个 · {_size(items)}" if items else "加入下载队列",
                state=state if self._complete() and items and items != self._submitted_selection else "disabled",
            )
            if hasattr(self, "_embedded_layout"):
                self._layout_embedded_footer()
        else:
            self._download.configure(state=state if items and not unknown else "disabled")

    def _set_download_target(self, text):
        self._target.configure(text=text)
        if getattr(self, "_panes", None) is not None:
            if text and not self._target.winfo_manager():
                self._target.grid()
            elif not text and self._target.winfo_manager():
                self._target.grid_remove()

    def _set_summary(self, text):
        self._summary.configure(text=text)
        if getattr(self, "_panes", None) is not None:
            if text and not self._summary.winfo_manager():
                self._summary.grid()
            elif not text and self._summary.winfo_manager():
                self._summary.grid_remove()
            self._queue_content_fit()

    def _ask(self, title, text):
        self._confirming = True
        self._controls()
        try:
            return messagebox.askyesno(title, text, parent=self.window, default="no")
        finally:
            self._confirming = False
            if not self._closing:
                self._controls()

    def _check_login(self, *_):
        if self.busy or self._closing or self._scope is None:
            return True
        try:
            self._scope.require_current()
        except LoginChanged as exc:
            self._failed(exc)
            return False
        return True

    def _confirm_download(self):
        if self.busy or self._closing or self._confirming or not self._check_login():
            return
        request, result = self._request, self._result
        items = self._selected_items()
        if not self._complete() or not items or any(not i.size or i.size < 0 for i in items):
            return
        try:
            ticket = request.ticket(result, items)
            if getattr(self, "_embedded", False):
                if items != self._submitted_selection:
                    self._launch("download", request=request, ticket=ticket)
                return
            if not self._ask("确认下载所选媒体", _confirmation(request, ticket, self._account_label)):
                return
            # A modal confirmation runs a nested Tk event loop. Never extend
            # consent to a different selection, reloaded catalog or new account.
            if (self._closing or self.busy or result is not self._result
                    or request != self._selection() or items != self._selected_items()):
                return
            self._launch("download", request=request, ticket=ticket)
        except Exception as exc:
            self._failed(exc)

    def _start(self, action):
        if self.busy or self._confirming or self._closing:
            return
        if getattr(self, "_preferences", None) and (not self._plugin or not self._account_current()):
            return
        if action != "folders" and not self._check_login():
            return
        if action == "folders":
            self._reset_catalog()
            self._launch(action)
        elif action == "preview" and not self._batch:
            index = self._folder.current()
            if self._catalog is None or index < 0 or not _keywords(self._words.get()):
                return
            self._reset_preview()
            self._launch(action, folders=(self._catalog.folders[index],))
        elif action in ("scan", "restore"):
            request = self._selection()
            if not request:
                return
            if action == "scan" and self._result is not None and self._request == request:
                if self._complete() or not self._ask(
                        "继续扫描", "已完成的文件夹将跳过。未完成的文件夹会从头请求，"
                        "请先在 Telegram 中核对上次发送结果。确定继续？"):
                    return
                if self._closing or request != self._selection():
                    return
            else:
                self._reset_preview()
            self._launch(action, request=request)

    def _launch(self, action, *, folders=(), request=None, ticket=None):
        self._busy_action = action
        self.busy = True
        self._cancel = threading.Event()
        self._controls()
        notice = {"folders": "正在读取文件夹…", "preview": "正在试跑所选文件夹…",
                  "restore": "正在读取上次清单…", "scan": "正在按顺序扫描所选文件夹…",
                  "download": "正在核对已确认的下载清单…"}[action]
        self._status.configure(text=notice, style="Muted.TLabel")
        # A worker only appends immutable values; only the Tk thread touches widgets.
        progress, checkpoints = deque(maxlen=1), deque(maxlen=1)
        try:
            if request:
                checkpoint = self._result if self._result and self._result.folders else None
                display = {"display": self._bot_display_name} if action == "download" and getattr(
                    self, "_embedded", False) else {}
                future = self._batch_submit(
                    action, request=request, completed=checkpoint, ticket=ticket,
                    on_checkpoint=checkpoints.append, status=progress.append, cancel=self._cancel, **display)
            else:
                future = self._submit(
                    action, bot=validate_bot_username(self._bot.get()), folders=folders,
                    keywords=_keywords(self._words.get()), expected_bot_id=self._catalog.bot_id if folders else None,
                    status=progress.append, cancel=self._cancel, generation=self._generation, scope=self._scope,
                    **({"plugin_pin": self._plugin.pin} if getattr(self, "_plugin", None) else {}))
        except Exception as exc:
            self._failed(exc)
            return
        self._poll(future, progress, action, folders, request, checkpoints)

    def _poll(self, future, progress, action, folders, request, checkpoints):
        self._timer = None
        if not future.done():
            if (getattr(self, "_embedded", False) and action == "scan" and checkpoints
                    and not self._cancel.is_set() and request == self._selection()):
                try:
                    request.scope.require_current()
                    self._accept_batch(request, checkpoints.pop(), incremental=True)
                    self._controls()
                except TGDLInputError:
                    self.cancel()
            if progress and not self._cancel.is_set():
                self._status.configure(text=progress.pop())
            self._timer = self.window.after(
                100, self._poll, future, progress, action, folders, request, checkpoints)
            return
        self.busy = False
        if self._closing:
            self.window.destroy()
            return
        try:
            if self._scope is not None:
                self._scope.require_current()  # Credential slot can change while Tk waits to paint.
            if request and request != self._selection():
                self._reset_preview()
                raise TGDLInputError("选择已变化，已忽略原清单。")
            if self._cancel.is_set() or future.cancelled():
                if action == "scan" and checkpoints:
                    self._accept_batch(request, checkpoints.pop())
                raise CancelledError
            result = future.result()
            if action == "folders":
                self._accept_catalog(result)
            elif action == "preview":
                if (result.bot_id != self._catalog.bot_id or result.completed != folders
                        or any(item.folder != folders[0] for item in result.items)):
                    raise TGDLInputError("Bot 或文件夹与所选内容不符，请重新读取文件夹。")
                self._display(result)
                self._status.configure(text="试跑完成，未下载文件。", style="Ok.TLabel")
            elif action == "download" and getattr(self, "_embedded", False):
                self._submitted_selection = self._selected_items()
                self._status.configure(text="已加入 TGD 下载队列，可离开此页。", style="Ok.TLabel")
            elif action == "download":
                remaining = result.remaining
                self._status.configure(
                    text=(f"已下载 {result.downloaded} · 已跳过 {result.skipped} · 失败 {result.failed}"
                          f" · 未完成 {remaining}  {result.error}"),
                    style="Warn.TLabel" if remaining or result.error else "Ok.TLabel")
            else:
                self._accept_batch(request, result)
            self._controls()
        except Exception as exc:
            self._failed(exc)

    def _accept_catalog(self, result):
        if (not isinstance(result, CatalogScope) or result.generation != self._generation
                or result.bot_username != self._bot.get().strip()):
            raise TGDLInputError("目录已变化，请重新读取文件夹。")
        result.require_current()
        if getattr(self, "_preferences", None):
            if not self._plugin or result.plugin_pin != self._plugin.pin:
                raise PluginError("插件已切换，请重新读取。")
            self._preferences.require(result.plugin_pin)
        if not result.catalog.folders:
            raise TGDLInputError("未找到可试跑的文件夹。")
        self._scope, self._catalog = result, result.catalog
        self._account_label = result.account_label or self._account_label
        self._account_header.configure(text=f"当前账号：{self._account_label}")
        enabled = "本地已启用 · " if getattr(self, "_embedded", False) and getattr(self, "_plugin", None) else ""
        self._identity.configure(text=f"{enabled}Bot ID：{self._catalog.bot_id}")
        if getattr(self, "_embedded", False):
            display = result.catalog.display_name or result.bot_username
            try:
                if self._preferences:
                    self._preferences.remember(result.bot_username, expected=result.plugin_pin)
                    display = self._preferences.alias(result.catalog.bot_id) or display
            except (TGDLInputError, OSError, ValueError):
                pass
            self._bot_display_name = display
            self._alias.set(display)
            if hasattr(self, "_marked_rows"):
                self._refresh_page_identity()
        # Button numbers can restart on each page; only the display is global.
        self._folder.configure(values=tuple(
            f"{ordinal} · {f.name}（{f.count} 条）"
            for ordinal, f in enumerate(self._catalog.folders, start=1)))
        for i, f in enumerate(self._catalog.folders):
            self._picker.insert("", "end", iid=str(i), values=(i + 1, f.name, f.count))
        self._reset_preview()
        (self._picker if self._batch else self._folder).focus_set()

    def _accept_batch(self, request, result, *, incremental=False):
        if result is None:
            raise TGDLInputError("没有匹配当前账号、目录和关键词的清单，请核对选择。")
        manifest = request.check_result(result)
        self._request, self._result = request, result
        if getattr(self, "_embedded", False):
            self._display_incremental(manifest)
        else:
            self._display(manifest)
        n, total = len(manifest.completed), len(request.selected)
        if incremental:
            self._status.configure(text=f"已核实 {n}/{total} 个完整文件夹，继续扫描中…",
                                   style="Muted.TLabel")
            return
        if self._complete():
            if getattr(self, "_embedded", False):
                tip = "可调整选择后加入下载队列。" if manifest.items else "没有可下载的媒体。"
            elif any(item.kind == "archive" for item in manifest.items):
                tip = "全选媒体不含压缩包，压缩包请在清单中手动选中。"
            else:
                tip = "请选择媒体后确认下载。" if manifest.items else "没有可下载的媒体。"
            self._status.configure(text=f"已完成 {n}/{total} 个文件夹，未启动下载。{tip}", style="Ok.TLabel")
        else:
            self._status.configure(text=f"已核实 {n}/{total} 个完整文件夹。{result.error or '请核对后继续扫描。'}",
                                   style="Warn.TLabel")

    def _display_incremental(self, manifest):
        previous = self._rendered_items
        items = manifest.items
        key = lambda item: (item.kind, item.media_id)
        selected = set(self._tree.selection())
        old_selected = {key(item) for i, item in enumerate(previous) if str(i) in selected}
        previous_keys = {key(item) for item in previous}
        prefix = (len(items) >= len(previous)
                  and all(key(a) == key(b) for a, b in zip(previous, items)))
        if not prefix:
            self._tree.delete(*self._tree.get_children())
            if hasattr(self, "_marked_rows"):
                self._marked_rows.clear()
        first = len(previous) if prefix else 0
        for i in range(first, len(items)):
            self._insert_row(i, items[i])
        self._rendered_items = items
        wanted = tuple(str(i) for i, item in enumerate(items) if item.size and item.size > 0
                       and (key(item) in old_selected
                            or (key(item) not in previous_keys and item.kind != "archive")))
        if tuple(sorted(self._tree.selection())) != tuple(sorted(wanted)):
            self._tree.selection_set(wanted)
        self._sync_media_marks()
        self._set_summary(_summary(manifest))

    def _insert_row(self, index, item):
        kinds = {"photo": "图片", "video": "视频", "animation": "GIF", "archive": "压缩包"}
        numbers = {f: i for i, f in enumerate(self._catalog.folders, 1)}
        fallback = f"未命名{item.archive_suffix}"
        name = item.file_name or fallback
        if getattr(self, "_embedded", False):
            suffix = item.media_suffix or item.archive_suffix
            name = (f"{item.message_day}_{item.media_id}{suffix}" if item.message_day and suffix
                    else "保存名待核对")
        folder = f"{numbers[item.folder]} · {item.folder.name}"
        values = (item.message_id, kinds.get(item.kind, item.kind), name,
                  "未知" if not item.size else format_transfer_size(item.size))
        if hasattr(self, "_marked_rows"):
            self._tree.insert("", "end", iid=str(index), values=(folder, *values),
                              **self._mark_options(False, disabled=not item.size or item.size <= 0))
        else:
            self._tree.insert("", "end", iid=str(index), text=folder, values=values)

    def _display(self, manifest: Manifest):
        self._tree.delete(*self._tree.get_children())
        for index, item in enumerate(manifest.items):
            self._insert_row(index, item)
        self._set_summary(_summary(manifest))

    def _failed(self, exc):
        self.busy = False
        if isinstance(exc, PluginError) and getattr(self, "_preferences", None):
            self._refresh_plugin(force=True)
        if isinstance(exc, LoginChanged):
            self._reset_catalog()
            self._account_header.configure(text="账号已变化，请重新读取文件夹。")
        if isinstance(exc, CancelledError):
            text = "已取消本次操作。"
            if self._result is not None and not self._complete():
                text += f"已保留 {len(self._result.folders)} 个完整文件夹的清单，可核对后继续。"
            self._status.configure(text=text, style="Muted.TLabel")
        else:
            message = str(exc) if isinstance(exc, TGDLInputError) else "操作失败，请检查账号和网络连接。"
            self._status.configure(text=message, style="Warn.TLabel")
        self._controls()

    def _request_stop(self):
        if self._cancel.is_set():
            return
        self._cancel.set()
        if self.busy and self._interrupt is not None:
            self._interrupt(self._cancel)

    def cancel(self):
        if self.busy:
            self._request_stop()
            self._stop.configure(state="disabled")
            self._status.configure(text="正在停止…")

    def close(self):
        self._closing = True
        if self.busy:
            if not getattr(self, "_embedded", False) or self._busy_action != "download":
                self.cancel()
        else:
            self.window.destroy()

    def _destroyed(self, event):
        if event.widget is self.window:
            self._closing = True
            if self._content_fit_pending is not None:
                self.window.after_cancel(self._content_fit_pending)
                self._content_fit_pending = None
            if self._content_focus_pending is not None:
                self.window.after_cancel(self._content_focus_pending)
                self._content_focus_pending = None
            self._request_stop()
            self._scope = self._catalog = self._request = self._result = None
            for var, trace in self._traces:
                var.trace_remove("write", trace)
            if self._timer is not None:
                self.window.after_cancel(self._timer)

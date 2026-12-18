"""The Bot tab: folders on the left, attachments on the right, one main button.

Only Tk code lives here. Jobs run through ``tgdl.bot_session``; nothing in this
module contacts Telegram directly. Worker callbacks go through a queue that
only the Tk thread drains.
"""
from __future__ import annotations

from concurrent.futures import CancelledError
from collections import Counter
import os
from pathlib import Path
import queue
import re
import threading
import tkinter as tk
from tkinter import filedialog, messagebox, ttk

from tgdl import bot_session, ui_theme
from tgdl.accounts import DEFAULT_ACCOUNT
from tgdl.bot_rules import BotRules, RulesError
from tgdl.bot_state import BotState, combine, folder_key, folder_status
from tgdl.bot_store import BotSettings, BotStore, parse_keywords, read_rules_file
from tgdl.cache_budget import GIB
from tgdl.errors import TGDLInputError
from tgdl.paths import data_dir
from tgdl.progress import format_transfer_size

KINDS = {"photo": "图片", "video": "视频", "animation": "GIF", "archive": "压缩包"}
_FIELD_HINTS = {"folder": "<文件夹名>", "page": "<页码>", "number": "<编号>", "date": "<日期>",
                "kind": "<类型>", "kind_dir": "<类型>", "media_id": "<媒体ID>", "message_id": "<消息ID>"}
RULES_HELP = (
    "规则文件是一个普通的 JSON 文件，只写这个 Bot 的菜单文字和计数格式，不含任何代码。\n\n"
    "必填：format（固定为 2）、name、bot_id（Bot 的数字 ID）、flow（目前只支持 folder_menu）、"
    "menu（欢迎标题和各个按钮的文字）、patterns（页码、文件夹行、条数和发送进度的格式）。\n"
    "可选：username、display_name、ads.keywords（广告关键词）、save_path（保存路径模板，"
    "默认 Bot/{bot_name}/{folder}/{date}_{media_id}）。\n\n"
    "完整的虚构示例见源码里的 tests/bot_fixtures.py 和 docs/bot.md。"
)


def size_text(items) -> str:
    known = sum(item.size for item in items if item.size and item.size > 0)
    unknown = sum(not item.size or item.size < 0 for item in items)
    text = f"{known / GIB:.1f} GiB" if known >= GIB else format_transfer_size(known)
    return text + (f"（另有 {unknown} 个大小未知）" if unknown else "")


def save_hint(rules: BotRules, bot_name: str) -> str:
    """The directory part of the save path, with per-file values shown as placeholders."""
    def fill(is_field, value):
        if not is_field:
            return value
        return {"bot_name": bot_name, "bot_id": str(rules.bot_id)}.get(value, _FIELD_HINTS.get(value, value))

    return "".join("".join(fill(*token) for token in part) + "\\" for part in rules.save_path.parts[:-1])


class BotPage(ttk.Frame):
    def __init__(self, parent, app, account: str):
        ui_theme.ensure_theme(parent)
        self._theme = ui_theme.theme_of(parent)
        super().__init__(parent, padding=self.px(12))
        self.app = app
        self.account = account
        self.store = BotStore(data_dir())
        self.rules: BotRules | None = None
        self.settings = BotSettings()
        self.user = None
        self.catalog = None
        self.read_at = ""
        self.results = {}
        self.checked = set()          # Folder keys ticked on the left.
        self.excluded = set()         # (kind, media_id) the user unticked.
        self.included = set()         # Archives the user ticked.
        self.downloaded = frozenset()
        self.pending = frozenset()    # Read from TGD's persistent download queue.
        self.handing_off = set()      # Clicked, not yet accepted by that queue.
        self.live = {}                # Folder key -> transient status while a job runs.
        self.events = queue.SimpleQueue()
        self.migration_errors = ()
        self.job = None               # (kind, future, cancel event, account)
        self.notice = ("", "Muted.TLabel")
        self._timer = self._refresh_timer = None
        self._height = 0
        self._build()
        self.bind("<Destroy>", self._destroyed, add="+")
        self.reload()
        self._schedule_refresh()

    # ------------------------------------------------------------ helpers
    def px(self, value):
        return self._theme.px(value) if self._theme else int(value)

    @property
    def busy(self):
        return self.job is not None

    def _icon(self, name, fallback):
        icons = getattr(self._theme, "icons", {}) or {}
        icon = icons.get(name)
        return {"image": icon} if icon else {"text": fallback}

    def _link(self, parent, text, command):
        label = ttk.Label(parent, text=text, style="Link.TLabel", cursor="hand2")
        label.bind("<Button-1>", lambda _e: None if str(label.cget("state")) == "disabled" else command())
        return label

    # -------------------------------------------------------------- build
    def _build(self):
        p = self.px
        self.columnconfigure(0, weight=1)
        self.rowconfigure(1, weight=1)

        header = ttk.Frame(self)
        header.grid(row=0, column=0, sticky="ew", pady=(0, p(10)))
        header.columnconfigure(2, weight=1)
        self.title = ttk.Label(header, text="Bot", style="Section.TLabel")
        self.title.grid(row=0, column=0, sticky="w")
        self.bot_choice = ttk.Combobox(header, state="readonly", width=16)
        self.bot_choice.bind("<<ComboboxSelected>>", self._choose_bot)
        self.subtitle = ttk.Label(header, style="Muted.TLabel")
        self.subtitle.grid(row=0, column=2, sticky="ew", padx=(p(10), p(10)))
        self.refresh_button = ttk.Button(header, text="刷新目录", command=self.read_catalog)
        self.refresh_button.grid(row=0, column=3, padx=(0, p(8)))
        self.settings_button = ttk.Button(header, text="设置", command=self.open_settings)
        self.settings_button.grid(row=0, column=4)

        # Empty states share one centred card.
        self.empty = ttk.Frame(self, style="Card.TFrame", relief="solid", borderwidth=1)
        card = ttk.Frame(self.empty, style="Card.TFrame")
        card.place(relx=0.5, rely=0.45, anchor="center")
        self.empty_title = ttk.Label(card, style="Section.TLabel", background=ui_theme.PANEL)
        self.empty_title.pack(pady=(0, p(8)))
        self.empty_text = ttk.Label(card, style="Card.TLabel", foreground=ui_theme.MUTED,
                                    wraplength=p(540), justify="center")
        self.empty_text.pack()
        buttons = ttk.Frame(card, style="Card.TFrame")
        buttons.pack(pady=(p(12), 0))
        self.empty_primary = ttk.Button(buttons, style="Accent.TButton")
        self.empty_primary.pack(side="left")
        self.empty_secondary = ttk.Button(buttons)
        self.empty_secondary.pack(side="left", padx=(p(10), 0))

        self.main = ttk.Panedwindow(self, orient="horizontal")
        left = ttk.Frame(self.main)
        right = ttk.Frame(self.main)
        self.main.add(left, weight=0)
        self.main.add(right, weight=1)
        self._sash_placed = False
        self.main.bind("<Configure>", self._place_sash, add="+")

        # Folders.
        left.columnconfigure(0, weight=1)
        left.rowconfigure(1, weight=1)
        bar = ttk.Frame(left)
        bar.grid(row=0, column=0, sticky="ew", pady=(0, p(4)))
        ttk.Label(bar, text="文件夹").pack(side="left")
        self.folder_count = ttk.Label(bar, style="Muted.TLabel")
        self.folder_count.pack(side="left", padx=(p(8), 0))
        self.folder_clear = self._link(bar, "清空", lambda: self._tick_folders(False))
        self.folder_clear.pack(side="right")
        self.folder_all = self._link(bar, "全选", lambda: self._tick_folders(True))
        self.folder_all.pack(side="right", padx=(0, p(10)))
        self.folders = ttk.Treeview(left, columns=("count", "status"), show="tree headings", selectmode="none",
                                    height=8)
        self.folders.heading("#0", text="名称", anchor="w")
        self.folders.heading("count", text="条数", anchor="e")
        self.folders.heading("status", text="状态", anchor="w")
        self.folders.column("#0", width=p(110), minwidth=p(80), stretch=True)
        self.folders.column("count", width=p(44), minwidth=p(40), anchor="e", stretch=False)
        self.folders.column("status", width=p(100), minwidth=p(80), stretch=False)
        self.folders.tag_configure("warn", foreground=ui_theme.WARN)
        self.folders.tag_configure("accent", foreground=ui_theme.ACCENT)
        self.folders.tag_configure("muted", foreground=ui_theme.MUTED)
        self.folders.grid(row=1, column=0, sticky="nsew")
        scroll = ttk.Scrollbar(left, orient="vertical", command=self.folders.yview)
        scroll.grid(row=1, column=1, sticky="ns")
        self.folders.configure(yscrollcommand=scroll.set)
        self.folders.bind("<Button-1>", self._click_folder)

        # Attachments.
        right.columnconfigure(0, weight=1)
        right.rowconfigure(2, weight=1)
        bar = ttk.Frame(right)
        bar.grid(row=0, column=0, columnspan=2, sticky="ew", pady=(0, p(4)), padx=(p(8), 0))
        ttk.Label(bar, text="附件").pack(side="left")
        self.item_count = ttk.Label(bar, style="Muted.TLabel")
        self.item_count.pack(side="left", padx=(p(8), 0))
        self.item_clear = self._link(bar, "清空", lambda: self._tick_items(False))
        self.item_clear.pack(side="right")
        self.item_all = self._link(bar, "全选", lambda: self._tick_items(True))
        self.item_all.pack(side="right", padx=(0, p(10)))
        self.hide_done = tk.BooleanVar(self, value=True)
        ttk.Checkbutton(bar, text="隐藏已下载", variable=self.hide_done,
                        command=self.render).pack(side="right", padx=(0, p(14)))
        self.banner = ttk.Frame(right, style="Card.TFrame", relief="solid", borderwidth=1)
        self.banner.columnconfigure(0, weight=1)
        self.banner_text = ttk.Label(self.banner, style="Card.TLabel", foreground=ui_theme.WARN,
                                     wraplength=p(560), justify="left")
        self.banner_text.grid(row=0, column=0, sticky="ew", padx=p(8), pady=p(5))
        self.banner_button = ttk.Button(self.banner, text="重新扫描", command=self._rescan_stopped)
        self.banner_button.grid(row=0, column=1, padx=(0, p(6)), pady=p(3))
        self.banner.bind("<Configure>", lambda e: self.banner_text.configure(
            wraplength=max(p(120), e.width - self.banner_button.winfo_reqwidth() - p(28))), add="+")
        self.items = ttk.Treeview(right, columns=("folder", "kind", "name", "size", "status"),
                                  show="tree headings", selectmode="none", height=8)
        self.items.heading("#0", text="")
        for column, text, width, anchor, stretch in (
                ("folder", "文件夹", 80, "w", False), ("kind", "类型", 46, "w", False),
                ("name", "保存名", 110, "w", True), ("size", "大小", 72, "e", False),
                ("status", "状态", 64, "w", False)):
            self.items.heading(column, text=text, anchor=anchor)
            self.items.column(column, width=p(width), minwidth=p(min(width, 46)), anchor=anchor, stretch=stretch)
        self.items.column("#0", width=p(30), minwidth=p(30), stretch=False)
        self.items.tag_configure("muted", foreground=ui_theme.FAINT)
        self.items.grid(row=2, column=0, sticky="nsew", padx=(p(8), 0))
        scroll = ttk.Scrollbar(right, orient="vertical", command=self.items.yview)
        scroll.grid(row=2, column=1, sticky="ns")
        self.items.configure(yscrollcommand=scroll.set)
        self.items.bind("<Button-1>", self._click_item)

        footer = self.footer = ttk.Frame(self)
        footer.grid(row=2, column=0, sticky="ew", pady=(p(10), 0))
        footer.columnconfigure(0, weight=1)
        self.info = ttk.Label(footer, anchor="w", justify="left")
        self.info.grid(row=0, column=0, sticky="ew")
        self.progress = ttk.Progressbar(footer, mode="determinate", maximum=1)
        self.path_hint = ttk.Label(footer, style="Muted.TLabel", anchor="w")
        self.path_hint.grid(row=2, column=0, sticky="ew")
        self.secondary = ttk.Button(footer, command=self._secondary)
        self.secondary.grid(row=0, column=1, rowspan=3, padx=(p(10), 0))
        self.primary = ttk.Button(footer, style="Accent.TButton", command=self._primary)
        self.primary.grid(row=0, column=2, rowspan=3, padx=(p(10), 0))

        footer.bind("<Configure>", lambda _e: self._wrap_footer(), add="+")

    def _wrap_footer(self):
        """Wrap the footer text beside the buttons; their labels change with the selection."""
        buttons = sum(b.winfo_reqwidth() + self.px(10) for b in (self.secondary, self.primary)
                      if b.winfo_manager())
        width = max(self.px(160), self.footer.winfo_width() - buttons)
        self.info.configure(wraplength=width)
        self.path_hint.configure(wraplength=width)

    def _place_sash(self, _event=None):
        if not self._sash_placed and self.main.winfo_width() > self.px(400):
            self._sash_placed = True
            self.main.sashpos(0, min(self.px(300), self.main.winfo_width() * 2 // 5))

    # -------------------------------------------------------------- state
    def set_account(self, account: str):
        if account == self.account:
            return
        self.cancel()
        self.account = account
        self.checked.clear()
        self.excluded.clear()
        self.included.clear()
        self.handing_off.clear()
        self.notice = ("", "Muted.TLabel")
        self.reload()

    def reload(self):
        try:
            bots = self.store.bots()
            self.rules = self.store.active()
        except (OSError, RulesError):
            bots, self.rules = [], None
        # Old plugins that could not be converted are retried on every reload.
        self.migration_errors = tuple(getattr(self.store, "migration_errors", ()))
        if self.migration_errors and self.rules is not None and not self.notice[0]:
            self.notice = (f"有旧插件没能自动转换：{self.migration_errors[0]}", "Warn.TLabel")
        self.bot_choice.configure(values=[f"{r.name}（{r.bot_id}）" for r in bots])
        if len(bots) > 1:
            self.bot_choice.grid(row=0, column=1, sticky="w", padx=(self.px(10), 0))
            self.bot_choice.current([r.bot_id for r in bots].index(self.rules.bot_id))
        else:
            self.bot_choice.grid_remove()
        self._bots = bots
        self.user, self.catalog, self.read_at, self.results = None, None, "", {}
        if self.rules is not None:
            self.settings = self.store.settings(self.rules.bot_id)
            self._load_state()
        self._refresh_marks()
        self.render()

    def _state(self):
        return BotState(data_dir(), self.account, self.rules.bot_id)

    def _load_state(self):
        try:
            self.user, self.catalog, self.read_at, self.results = self._state().load()
        except (OSError, ValueError):
            self.user, self.catalog, self.read_at, self.results = None, None, "", {}
        if self.catalog is not None:
            keys = {folder_key(f) for f in self.catalog.folders}
            self.checked &= keys - self._twins()

    def _queue(self):
        queue = getattr(self.app, "_manual_queue", None)
        if queue is None and hasattr(self.app, "_queue_setup"):
            self.app._queue_setup()
            queue = getattr(self.app, "_manual_queue", None)
        return queue

    def _refresh_marks(self):
        """Downloaded files and files still waiting, both from TGD's own records."""
        from tgdl.bot_queue import downloaded_media, queued_media

        before = self.downloaded, self.pending
        if self.rules is None or self.user is None:
            self.downloaded = self.pending = frozenset()
        else:
            bot_id = self.rules.bot_id
            self.downloaded = downloaded_media(self.account, self.user, bot_id, self.rules.legacy_plugin_id)
            queue = self._queue()
            self.pending = (queued_media(queue, self.account, self.user, bot_id)
                            if queue is not None else frozenset())
        return (self.downloaded, self.pending) != before

    def _schedule_refresh(self):
        def tick():
            self._refresh_timer = None
            if not self.winfo_exists():
                return
            if self.winfo_viewable() and self._refresh_marks():
                self.render()
            self._refresh_timer = self.after(4000, tick)
        self._refresh_timer = self.after(4000, tick)

    def bot_name(self):
        return self.settings.bot_name(self.rules) if self.rules else "Bot"

    def context(self):
        username = self.settings.effective_username(self.rules)
        if not username:
            raise TGDLInputError("请先在「设置」里填写 Bot 的 @用户名。")
        return bot_session.BotContext(self.account, self.rules, username,
                                      self.settings.effective_keywords(self.rules), self.bot_name())

    def _up_to_date(self, folder):
        result = self.results.get(folder_key(folder))
        return bool(result and result.done and not result.reason and not result.outdated
                    and result.folder.count == folder.count)

    def _twins(self):
        """Names listed more than once: saved results cannot tell them apart, so they stay locked."""
        if self.catalog is None:
            return set()
        counts = Counter(folder_key(f) for f in self.catalog.folders)
        return {key for key, count in counts.items() if count > 1}

    @staticmethod
    def _row(folder):
        return f"{folder.page}:{folder.number}"  # Unique per list, unlike names.

    def _stopped(self, folder):
        result = self.results.get(folder_key(folder))
        return bool(folder.count and result is not None and result.reason)

    def _scannable(self):
        """Ticked folders the Bot can send: (those needing a scan, all of them)."""
        folders = self._with_files()
        return [f for f in folders if not self._up_to_date(f)], folders

    def _checked_folders(self):
        if self.catalog is None:
            return ()
        twins = self._twins()
        return tuple(f for f in self.catalog.folders if folder_key(f) in self.checked and folder_key(f) not in twins)

    def _with_files(self):
        """Ticked folders the Bot still lists files for. An emptied folder offers no old files either."""
        return [f for f in self._checked_folders() if f.count]

    def _checked_results(self):
        return [self.results[folder_key(f)] for f in self._with_files()
                if folder_key(f) in self.results and self.results[folder_key(f)].done]

    def _earlier_keys(self):
        """Ticked folders whose files come from an earlier finished scan, not the current list.

        The Bot's count changed since then, or the last rescan stopped. Their
        files stay downloadable, but are labelled as the last verified result.
        """
        keys = set()
        for folder in self._with_files():
            result = self.results.get(folder_key(folder))
            if result is not None and result.done and not self._up_to_date(folder):
                keys.add(folder_key(folder))
        return keys

    def _visible_items(self):
        results = self._checked_results()
        if not results:
            return None, ()
        manifest = combine(results)
        return manifest, manifest.items

    def _item_state(self, item):
        """(selectable, ticked, status text)."""
        key = (item.kind, item.media_id)
        if key in self.downloaded:
            return False, False, "已下载"
        if key in self.pending or key in self.handing_off:
            return False, False, "排队中"
        if not item.size or item.size <= 0:
            return False, False, "大小未知"
        if item.kind == "archive":
            return True, key in self.included, "" if key in self.included else "需手动勾"
        return True, key not in self.excluded, ""

    def _selected_items(self):
        _, items = self._visible_items()
        return tuple(item for item in items if self._item_state(item)[1])

    def _stale_keywords(self):
        if self.rules is None:
            return []
        current = tuple(self.settings.effective_keywords(self.rules))
        return [r for r in self._checked_results() if tuple(r.keywords) != current]

    def _file_name(self, item):
        try:
            _dirs, name = self.rules.save_path.render({
                "bot_id": self.rules.bot_id, "bot_name": self.bot_name(), "date": item.message_day,
                "media_id": item.media_id, "message_id": item.message_id, "kind": item.kind,
                "page": item.folder.page, "number": item.folder.number, "folder": item.folder.name})
        except RulesError:
            name = f"{item.kind}_{item.media_id}"
        return name + (item.archive_suffix or item.media_suffix)

    def _download_root(self):
        if self.account == DEFAULT_ACCOUNT:
            settings = getattr(self.app, "settings", None)
            return Path(settings.download_dir) if settings is not None else None
        return None

    # ------------------------------------------------------------- render
    def render(self):
        if not self.winfo_exists():
            return
        rules = self.rules
        busy = self.busy
        self.title.configure(text=self.bot_name() if rules else "Bot")
        if rules is None:
            self.subtitle.configure(text="还没有规则文件")
        else:
            username = self.settings.effective_username(rules) or "未填写用户名"
            read = f" · 目录读取于 {self.read_at}" if self.read_at else ""
            self.subtitle.configure(text=f"{username}{read}")
        header_state = "disabled" if busy else "normal"
        self.settings_button.configure(state=header_state)
        self.refresh_button.configure(state=header_state if rules and self.catalog is not None else "disabled")
        if rules and self.catalog is not None:
            self.refresh_button.grid()
        else:
            self.refresh_button.grid_remove()
        self.bot_choice.configure(state="disabled" if busy else "readonly")

        if rules is None or self.catalog is None:
            self.main.grid_remove()
            self.empty.grid(row=1, column=0, sticky="nsew")
            if rules is None and self.migration_errors:
                shown = "\n".join(self.migration_errors[:3])
                more = f"\n另有 {len(self.migration_errors) - 3} 条。" if len(self.migration_errors) > 3 else ""
                self.empty_title.configure(text="旧插件没能自动转换")
                self.empty_text.configure(text=f"{shown}{more}\n修好后点「重试」，或者直接导入新的规则文件。")
                self.empty_primary.configure(text="导入规则文件…", command=self.import_rules,
                                             state=header_state)
                self.empty_secondary.configure(text="重试", command=self.reload, state=header_state)
                self.empty_secondary.pack(side="left", padx=(self.px(10), 0))
            elif rules is None:
                self.empty_title.configure(text="先导入 Bot 规则文件")
                self.empty_text.configure(text="规则文件写着这个 Bot 的菜单文字和按钮名。\n"
                                               "它只存在这台电脑上，不会上传，也不在公开仓库里。")
                self.empty_primary.configure(text="导入规则文件…", command=self.import_rules,
                                             state=header_state)
                self.empty_secondary.configure(text="怎么写规则文件", command=self._rules_help, state="normal")
                self.empty_secondary.pack(side="left", padx=(self.px(10), 0))
            else:
                self.empty_title.configure(text="读取 Bot 目录" if not busy else "正在读取目录…")
                self.empty_text.configure(text="会给 Bot 发送 /start 并点开文件夹菜单，列出所有文件夹。\n"
                                               "这一步不会下载任何东西。")
                self.empty_primary.configure(text="读取目录", command=self.read_catalog,
                                             state="disabled" if busy else "normal")
                self.empty_secondary.pack_forget()
        else:
            self.empty.grid_remove()
            self.main.grid(row=1, column=0, sticky="nsew")
            self._render_folders()
            self._render_items()
        self._render_footer()
        self.after_idle(self._report_height)

    def _report_height(self):
        """The window gives the Bot tab the height it asks for; ask again when that changes."""
        if not self.winfo_exists() or self.winfo_reqheight() == self._height:
            return
        self._height = self.winfo_reqheight()
        relayout = getattr(self.app, "_queue_split_layout", None)
        if relayout is not None:
            relayout()

    def _render_folders(self):
        tree = self.folders
        twins = self._twins()
        wanted = []
        for folder in self.catalog.folders:
            key = folder_key(folder)
            if key in twins:
                text, tag = "同名，暂不能扫描", "muted"
            else:
                text, tag = folder_status(folder, self.results.get(key), self.downloaded)
            if key in self.live:
                text, tag = self.live[key], "accent"
            ticked = key in self.checked and key not in twins
            icon = self._icon("check_on" if ticked else "check_off_disabled" if key in twins else "check_off",
                              "☑ " if ticked else "☐ ")
            name = folder.name if "image" in icon else icon.pop("text") + folder.name
            wanted.append((self._row(folder), dict(text=name, values=(folder.count, text), tags=(tag,), **icon)))
        existing = tree.get_children()
        if tuple(row for row, _ in wanted) != existing:
            tree.delete(*existing)
            for row, options in wanted:
                tree.insert("", "end", iid=row, **options)
        else:
            for row, options in wanted:
                tree.item(row, **options)
        ticked = len(self._checked_folders())
        self.folder_count.configure(text=f"已勾 {ticked} / {len(self.catalog.folders)}")

    def _render_items(self):
        tree = self.items
        tree.delete(*tree.get_children())
        manifest, items = self._visible_items()
        hide = self.hide_done.get()
        earlier = self._earlier_keys()
        shown = 0
        for item in items:
            selectable, ticked, status = self._item_state(item)
            if not status and folder_key(item.folder) in earlier:
                status = "上次核实"
            if hide and status == "已下载":
                continue
            icon = self._icon("check_on" if ticked else "check_off_disabled" if not selectable else "check_off",
                              "☑" if ticked else "☐")
            tree.insert("", "end", iid=f"{item.kind}:{item.media_id}", tags=("muted",) if not selectable else (),
                        values=(item.folder.name, KINDS.get(item.kind, item.kind), self._file_name(item),
                                format_transfer_size(item.size) if item.size else "未知", status), **icon)
            shown += 1
        if manifest is None:
            self.item_count.configure(text="勾选左边已扫描的文件夹")
        else:
            hidden = len(items) - shown
            extra = f" · 隐藏已下载 {hidden}" if hidden else ""
            extra += " · 含上次核实的结果" if earlier else ""
            self.item_count.configure(text=f"{len(items)} 个 · 过滤广告 {manifest.filtered}{extra}")
        stopped = next(((f, self.results[folder_key(f)]) for f in self._checked_folders() if self._stopped(f)), None)
        if stopped and not self.busy:
            folder, result = stopped
            kept = "上次扫到的附件仍可下载。" if result.done else ""
            self.banner_text.configure(text=f"⚠ {folder.name}：{result.reason} {kept}".strip())
            self.banner.grid(row=1, column=0, columnspan=2, sticky="ew", padx=(self.px(8), 0), pady=(0, self.px(6)))
        else:
            self.banner.grid_remove()

    def _render_footer(self):
        busy = self.busy
        rules = self.rules
        text, style = self.notice
        if not text and rules is not None and self.catalog is not None:
            text = self._summary()
        self.info.configure(text=text, style=style if self.notice[0] else "TLabel")
        if text or (rules is not None and self.catalog is not None):
            self.footer.grid()
        else:
            self.footer.grid_remove()
        if rules is not None and self.catalog is not None:
            root = self._download_root()
            prefix = f"{root}\\" if root else "下载目录\\"
            self.path_hint.configure(text=f"保存到 {prefix}{save_hint(rules, self.bot_name())}")
        else:
            self.path_hint.configure(text="")
        if busy and self.job[0] == "scan":
            self.progress.grid(row=1, column=0, sticky="ew", pady=self.px(3))
        else:
            self.progress.grid_remove()
        show = rules is not None and self.catalog is not None
        for button in (self.secondary, self.primary):
            if show:
                button.grid()
            else:
                button.grid_remove()
        if not show:
            return
        # Secondary: scan what needs it, or stop the running job.
        if busy:
            self.secondary.configure(text="停止", state="normal")
        else:
            need, scannable = self._scannable()
            if need:
                self.secondary.configure(text=f"扫描 {len(need)} 个", state="normal")
            elif scannable:
                self.secondary.configure(text=f"重新扫描 {len(scannable)} 个", state="normal")
            else:
                self.secondary.configure(text="扫描", state="disabled")
        stale = self._stale_keywords()
        if stale and not busy:
            self.primary.configure(text=f"重新过滤 {len(stale)} 个文件夹", state="normal")
            self._wrap_footer()
            return
        items = self._selected_items()
        earlier = self._earlier_keys()
        old = sum(folder_key(item.folder) in earlier for item in items)
        if items and old == len(items):
            # Not a fresh, complete list: say so on the button that confirms it.
            label = f"下载上次已核实的 {old} 项 · {size_text(items)}"
        elif old:
            label = f"下载 {len(items)} 个（含上次已核实 {old} 项）· {size_text(items)}"
        elif items:
            label = f"下载 {len(items)} 个 · {size_text(items)}"
        else:
            label = "下载"
        allowed = bool(items) and not stale and (not busy or self.job[0] == "scan")
        self.primary.configure(text=label, state="normal" if allowed else "disabled")
        self._wrap_footer()

    def _summary(self):
        checked = self._checked_folders()
        if not checked:
            return "在左边勾选文件夹，扫描后就能挑附件下载。"
        empty = [f.name for f in checked if not f.count]
        checked = [f for f in checked if f.count]
        done = [f.name for f in checked if self._up_to_date(f)]
        stopped = [f.name for f in checked if self._stopped(f)]
        waiting = len(checked) - len(done) - len(stopped)

        def names(values):
            return "、".join(values[:3]) + (f" 等 {len(values)} 个" if len(values) > 3 else "")

        parts = []
        if done:
            parts.append(f"{names(done)}已扫描")
        if stopped:
            parts.append(f"{names(stopped)}已停，可以单独重新扫描")
        if waiting:
            parts.append(f"{waiting} 个还没扫描或有更新")
        if empty:
            parts.append(f"{names(empty)}是空的，不用扫描")
        if self._earlier_keys():
            parts.append("有更新或已停的文件夹，右边列的是上次核实过的附件")
        if self._stale_keywords():
            parts.append("广告关键词改过，下载前要先重新过滤")
        return "；".join(parts) + "。"

    # ----------------------------------------------------------- clicking
    def _click_folder(self, event):
        # Ticking stays possible during a scan: finished folders can be downloaded meanwhile.
        row = self.folders.identify_row(event.y)
        folders = self.catalog.folders if self.catalog is not None else ()
        folder = next((f for f in folders if self._row(f) == row), None) if row else None
        if folder is not None and folder_key(folder) not in self._twins():
            self.checked.symmetric_difference_update({folder_key(folder)})
            self.render()
        return "break"

    def _click_item(self, event):
        row = self.items.identify_row(event.y)
        if not row:
            return "break"
        kind, media_id = row.split(":")
        key = (kind, int(media_id))
        _, items = self._visible_items()
        item = next((i for i in items if (i.kind, i.media_id) == key), None)
        if item is None or not self._item_state(item)[0]:
            return "break"
        if kind == "archive":
            self.included.symmetric_difference_update({key})
        else:
            self.excluded.symmetric_difference_update({key})
        self._render_items()
        self._render_footer()
        return "break"

    def _tick_folders(self, value):
        if self.catalog is not None:
            self.checked = {folder_key(f) for f in self.catalog.folders} - self._twins() if value else set()
            self.render()

    def _tick_items(self, value):
        _, items = self._visible_items()
        for item in items:
            key = (item.kind, item.media_id)
            if item.kind == "archive":
                (self.included.add if value else self.included.discard)(key)
            else:
                (self.excluded.discard if value else self.excluded.add)(key)
        self._render_items()
        self._render_footer()

    def _choose_bot(self, _event=None):
        index = self.bot_choice.current()
        if self.busy or not 0 <= index < len(self._bots):
            return
        self.store.set_active(self._bots[index].bot_id)
        self.checked.clear()
        self.reload()

    # ------------------------------------------------------------ actions
    def _say(self, text, style="Muted.TLabel"):
        self.notice = (text, style)
        self._render_footer()

    def _start(self, kind, launch):
        if self.busy or getattr(self.app, "_closing", False):
            return
        cancel = threading.Event()
        try:
            future = launch(cancel)
        except (TGDLInputError, RulesError) as exc:
            self._say(str(exc), "Warn.TLabel")
            return
        self.job = (kind, future, cancel, self.account)
        self.render()
        self._poll()

    def read_catalog(self):
        if self.rules is None:
            return
        self.notice = ("正在读取 Bot 目录…", "Muted.TLabel")
        self._start("catalog", lambda cancel: bot_session.read_catalog(
            self.app, self.context(), status=lambda text: self.events.put(("text", text)), cancel=cancel))

    def scan(self, folders):
        folders = tuple(folders)
        if not folders or self.catalog is None or self.user is None:
            return
        for folder in folders:
            self.live[folder_key(folder)] = "排队中"
        self.notice = (f"正在扫描 {len(folders)} 个文件夹…", "Muted.TLabel")
        self.progress.configure(value=0)
        self._start("scan", lambda cancel: bot_session.scan(
            self.app, self.context(), user=self.user, catalog=self.catalog, folders=folders,
            status=lambda folder, text: self.events.put(("folder-text", folder, text)), cancel=cancel,
            on_folder=lambda result: self.events.put(("folder", result))))
        if not self.busy:
            self.live.clear()
            self.render()

    def refilter(self, results):
        self.notice = ("正在按新的广告关键词重新过滤（只回读聊天记录，不点按钮）…", "Muted.TLabel")
        self._start("refilter", lambda cancel: bot_session.refilter(
            self.app, self.context(), user=self.user, results=results,
            status=lambda folder, text: self.events.put(("folder-text", folder, text)), cancel=cancel,
            on_folder=lambda result: self.events.put(("folder", result))))

    def _secondary(self):
        if self.busy:
            self.cancel()
            return
        need, scannable = self._scannable()
        if need:
            self.scan(need)
        elif scannable and self._ask("重新扫描", f"重新扫描 {len(scannable)} 个文件夹？Bot 会把这些文件夹的内容"
                                              "再发一遍；已经下载的文件不会重复下载。"):
            self.scan(scannable)

    def _rescan_stopped(self):
        stopped = [f for f in self._checked_folders() if self._stopped(f)]
        if stopped and not self.busy:
            self.scan(stopped)

    def _primary(self):
        stale = self._stale_keywords()
        if stale and not self.busy:
            self.refilter(stale)
            return
        items = self._selected_items()
        if not items or (self.busy and self.job[0] != "scan"):
            return
        manifest, _ = self._visible_items()
        try:
            handoff = bot_session.enqueue(self.app, self.context(), user=self.user, manifest=manifest, items=items)
        except (TGDLInputError, RulesError) as exc:
            self._say(str(exc), "Warn.TLabel")
            return
        keys = {(i.kind, i.media_id) for i in items}
        self.handing_off.update(keys)
        if hasattr(handoff, "done"):
            self._watch_handoff(handoff, keys)
        tabs, progress = getattr(self.app, "log_tabs", None), getattr(self.app, "_progress_tab", None)
        if tabs is not None and progress is not None:
            try:
                tabs.select(progress)
            except tk.TclError:
                pass
        self.notice = (f"已把 {len(items)} 个文件交给下载队列，进度在下方「下载进度」。", "Ok.TLabel")
        self.render()

    def _watch_handoff(self, future, keys):
        """The queue accepts the files on the worker; show it if that fails after all."""
        if not self.winfo_exists():
            return
        if not future.done():
            self.after(200, self._watch_handoff, future, keys)
            return
        self.handing_off.difference_update(keys)
        try:
            future.result()
        except BaseException as exc:  # noqa: BLE001 - only its safe message is shown
            self.notice = (f"没能加入下载队列：{exc}" if str(exc) else "没能加入下载队列。", "Warn.TLabel")
        self._refresh_marks()  # From now on the persistent queue says what is waiting.
        self.render()

    def cancel(self):
        if self.job is not None:
            self.job[2].set()
            interrupt = getattr(self.app, "_interrupt_bot_job", None)
            if interrupt is not None:
                interrupt(self.job[2])

    # ---------------------------------------------------------- job polling
    def _poll(self):
        self._timer = None
        if not self.winfo_exists() or self.job is None:
            return
        kind, future, cancel, owner = self.job
        changed = False
        while True:
            try:
                event = self.events.get_nowait()
            except queue.Empty:
                break
            changed = True
            if event[0] == "text":
                self.notice = (event[1], "Muted.TLabel")
            elif event[0] == "folder-text":
                _, folder, text = event
                match = re.search(r"(\d+)/(\d+) 条", text)
                label = f"扫描中 {match[1]}/{match[2]}" if match and kind == "scan" else "处理中"
                self.live[folder_key(folder)] = label
                if match and kind == "scan":
                    self.progress.configure(maximum=max(1, int(match[2])), value=int(match[1]))
                self.notice = (f"{'正在扫描' if kind == 'scan' else '正在处理'} {folder.name} · {text}",
                               "Muted.TLabel")
            elif event[0] == "folder":
                result = event[1]
                self.live.pop(folder_key(result.folder), None)
                self._load_state()
        if not future.done():
            if changed:
                self.render()
            self._timer = self.after(100, self._poll)
            return
        self.job = None
        self.live.clear()
        try:
            result = future.result()
            if owner != self.account:
                raise CancelledError  # The page now follows another account.
        except (CancelledError, bot_session.LoginChanged) as exc:
            self.notice = ("已停止。" if isinstance(exc, CancelledError) else str(exc), "Warn.TLabel")
        except Exception as exc:  # noqa: BLE001 - shown to the user, never raw chat text
            self.notice = (str(exc) or "操作失败。", "Warn.TLabel")
        else:
            self._finished(kind, result)
        if self.rules is not None:
            self._load_state()
        self._refresh_marks()
        self.render()

    def _finished(self, kind, result):
        if kind == "catalog":
            self.user, self.catalog, self.read_at = result
            count = len(self.catalog.folders)
            twins = "同名的文件夹分不清，暂不能扫描；其他的照常用。" if self._twins() else ""
            self.notice = (f"已读取 {count} 个文件夹。{twins}勾选文件夹后点「扫描」。", "Ok.TLabel")
        elif result.cancelled:
            self.notice = ("已停止。已经完成的文件夹都保存了。", "Warn.TLabel")
        elif result.stopped is not None:
            self.notice = (f"「{result.stopped.name}」停下了，前面完成的 {result.finished} 个已保存。", "Warn.TLabel")
        else:
            verb = "扫描" if kind == "scan" else "重新过滤"
            self.notice = (f"{verb}完成：{result.finished} 个文件夹。", "Ok.TLabel")

    # ---------------------------------------------------------- dialogs
    def _ask(self, title, text):
        return messagebox.askyesno(title, text, parent=self.winfo_toplevel(), default="no")

    def _rules_help(self):
        messagebox.showinfo("怎么写规则文件", RULES_HELP, parent=self.winfo_toplevel())

    def import_rules(self, parent=None):
        """Pick, review and install a rules file. Returns True when installed."""
        if self.busy:
            return False
        path = filedialog.askopenfilename(
            parent=parent or self.winfo_toplevel(), title="选择 Bot 规则文件",
            filetypes=(("Bot 规则文件", "*.json"), ("所有文件", "*.*")))
        if not path:
            return False
        try:
            rules = read_rules_file(path)
        except RulesError as exc:
            messagebox.showwarning("无法导入", str(exc), parent=parent or self.winfo_toplevel())
            return False
        replacing = any(r.bot_id == rules.bot_id for r in getattr(self, "_bots", ()))
        text = (f"名称：{rules.name}\nBot ID：{rules.bot_id}\n用户名：{rules.username or '未填写'}\n"
                f"玩法：目录型\n保存路径：{rules.save_path.template}\n\n"
                + ("会替换这个 Bot 现有的规则文件，旧文件留一份 .bak。" if replacing else "")
                + "确定导入？")
        if not messagebox.askyesno("导入规则文件", text, parent=parent or self.winfo_toplevel()):
            return False
        try:
            self.store.install(rules)
            self.store.set_active(rules.bot_id)
        except RulesError as exc:
            messagebox.showwarning("无法导入", str(exc), parent=parent or self.winfo_toplevel())
            return False
        self.notice = (f"已导入「{rules.name}」。", "Ok.TLabel")
        self.reload()
        return True

    def open_settings(self):
        if self.busy:
            return
        if self.rules is None:
            self.import_rules()
            return
        SettingsDialog(self)

    # ------------------------------------------------------------ teardown
    def _destroyed(self, event):
        if event.widget is not self:
            return
        if self.job is not None:
            self.job[2].set()
        for timer in (self._timer, self._refresh_timer):
            if timer is not None:
                try:
                    self.after_cancel(timer)
                except tk.TclError:
                    pass


class SettingsDialog:
    """Rules file, username, ad keywords and display name in one window."""

    def __init__(self, page: BotPage):
        self.page = page
        rules, settings = page.rules, page.settings
        p = page.px
        win = self.window = tk.Toplevel(page.winfo_toplevel())
        win.withdraw()
        win.title("Bot 设置")
        win.transient(page.winfo_toplevel())
        win.resizable(False, False)
        body = ttk.Frame(win, padding=p(18))
        body.pack(fill="both", expand=True)
        body.columnconfigure(1, weight=1)

        def hint(row, text):
            label = ttk.Label(body, text=text, style="Muted.TLabel", wraplength=p(520), justify="left")
            label.grid(row=row, column=1, columnspan=2, sticky="w", pady=(p(2), p(12)))
            return label

        ttk.Label(body, text="规则文件").grid(row=0, column=0, sticky="nw", padx=(0, p(12)), pady=(p(4), 0))
        ttk.Label(body, text=f"{rules.name}　✓ 已校验 · Bot ID {rules.bot_id}").grid(
            row=0, column=1, sticky="w", pady=(p(4), 0))
        ttk.Button(body, text="更换…", command=self._replace).grid(row=0, column=2, sticky="e")
        folder = page.store.root / f"{rules.bot_id}.json"
        line = ttk.Frame(body)
        line.grid(row=1, column=1, columnspan=2, sticky="w", pady=(p(2), p(12)))
        ttk.Label(line, text=str(folder), style="Muted.TLabel", wraplength=p(420)).pack(anchor="w")
        page._link(line, "打开所在文件夹", self._open_folder).pack(anchor="w")

        self.username = tk.StringVar(win, value=settings.effective_username(rules))
        self.keywords = tk.StringVar(win, value=", ".join(settings.effective_keywords(rules)))
        self.display = tk.StringVar(win, value=settings.bot_name(rules))
        for row, (label, variable, text) in enumerate((
                ("Bot 用户名", self.username,
                 "默认用规则文件里的。Bot 改了用户名时在这里改。\n数字 ID 对不上就不会发命令。"),
                ("广告关键词", self.keywords,
                 "消息文字里有任意一个词，就当广告过滤；相册里有一条命中，整组过滤。\n"
                 "只带链接按钮的消息也算广告。改完不用重扫，只会回读聊天记录重新过滤。"),
                ("显示名称", self.display,
                 "显示在页面标题上，也是下载目录里 Bot 那一层的名字。\n改了以后，新下载的文件会进新目录。")),
                start=1):
            ttk.Label(body, text=label).grid(row=row * 2, column=0, sticky="w", padx=(0, p(12)))
            ttk.Entry(body, textvariable=variable, width=44).grid(row=row * 2, column=1, columnspan=2, sticky="ew")
            hint(row * 2 + 1, text)
        self.error = ttk.Label(body, style="Warn.TLabel", wraplength=p(460))
        self.error.grid(row=8, column=0, columnspan=3, sticky="w")
        buttons = ttk.Frame(body)
        buttons.grid(row=9, column=0, columnspan=3, sticky="e", pady=(p(8), 0))
        ttk.Button(buttons, text="取消", command=win.destroy).pack(side="left")
        ttk.Button(buttons, text="保存", style="Accent.TButton", command=self._save).pack(
            side="left", padx=(p(10), 0))
        win.bind("<Escape>", lambda _e: win.destroy())
        show = getattr(page.app, "_show_centered_settings", None)
        if show is not None:
            show(win)
        else:
            win.deiconify()
        win.grab_set()

    def _open_folder(self):
        folder = self.page.store.root
        if hasattr(os, "startfile") and folder.is_dir():
            os.startfile(folder)  # noqa: S606 - the user's own data folder

    def _replace(self):
        if self.page.import_rules(parent=self.window):
            self.window.destroy()

    def _save(self):
        rules = self.page.rules
        username = self.username.get().strip()
        display = " ".join(self.display.get().split())
        try:
            keywords = parse_keywords(self.keywords.get())
            settings = BotSettings(
                "" if username == rules.username else username,
                None if keywords == rules.ad_keywords else keywords,
                "" if display == rules.name else display)
            self.page.store.save_settings(rules.bot_id, settings)
        except (RulesError, TGDLInputError) as exc:
            self.error.configure(text=str(exc))
            return
        self.window.destroy()
        self.page.notice = ("设置已保存。", "Ok.TLabel")
        self.page.reload()

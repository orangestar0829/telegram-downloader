"""Single-folder Bot trial. The account-bound bridge owns all Telegram work."""
from __future__ import annotations

from collections import deque
from concurrent.futures import CancelledError
import threading
import tkinter as tk
from tkinter import ttk

from tgdl import ui_theme
from tgdl.errors import TGDLInputError
from tgdl.miaomiao_bot import Manifest, validate_bot_username
from tgdl.progress import format_transfer_size


def _keywords(text: str) -> tuple[str, ...]:
    words = (word.strip() for word in text.replace("，", ",").split(","))
    return tuple(dict.fromkeys(word for word in words if word))


def _summary(manifest: Manifest) -> str:
    known = sum(item.size or 0 for item in manifest.items)
    unknown = sum(item.size is None for item in manifest.items)
    size = format_transfer_size(known)
    if unknown:
        size += f"（另有 {unknown} 个大小未知）"
    return (f"Bot 报告 {manifest.received} 条消息 · 过滤 {manifest.filtered_groups} 组"
            f" · 保留 {len(manifest.items)} 个附件 · 已知大小 {size}")


class MiaomiaoDialog:
    """A trial can send Bot commands, but never starts or schedules a download."""

    def __init__(self, parent: tk.Misc, account_label: str, submit, *, interrupt=None):
        self._submit = submit
        self._interrupt = interrupt
        self._catalog = None
        self.busy = False
        self._cancel = threading.Event()
        self._timer = None
        self._closing = False

        win = self.window = tk.Toplevel(parent)
        win.withdraw()
        win.title("妙妙屋 Bot · 单文件夹试跑")
        win.transient(parent)
        p = ui_theme.ensure_theme(parent).px
        body = ui_theme.dialog_frame(win)
        body.columnconfigure(0, weight=1)
        body.rowconfigure(4, weight=1)

        header = ttk.Frame(body)
        header.grid(row=0, column=0, sticky="ew")
        self._identity = ttk.Label(header, style="Muted.TLabel")
        self._identity.pack(side="right")
        ttk.Label(header, text=f"当前账号：{account_label}", style="Section.TLabel",
                  width=1).pack(side="left", fill="x", expand=True)
        ttk.Label(body, style="Muted.TLabel", wraplength=p(452), justify="left",
                  text="读取文件夹会向 Bot 发送 /start 并点击菜单。试跑会请求 Bot 在对话中发送内容，"
                       "只生成清单，不下载文件。").grid(
            row=1, column=0, sticky="w", pady=(p(4), p(8)))

        form = ttk.Frame(body)
        form.grid(row=2, column=0, sticky="ew")
        form.columnconfigure(1, weight=1)
        for row, label in enumerate(("Bot 用户名", "文件夹", "广告关键词")):
            ttk.Label(form, text=label).grid(row=row, column=0, sticky="w", padx=(0, p(10)))

        self._bot = tk.StringVar(win)
        self._bot_entry = ttk.Entry(form, textvariable=self._bot, width=12)
        self._bot_entry.grid(row=0, column=1, sticky="ew", pady=p(3))
        self._load = ttk.Button(form, text="读取文件夹", command=lambda: self._start("folders"))
        self._load.grid(row=0, column=2, sticky="e", padx=(p(8), 0))
        self._folder = ttk.Combobox(form, height=12, width=12, state="disabled")
        self._folder.grid(row=1, column=1, columnspan=2, sticky="ew", pady=p(3))
        self._words = tk.StringVar(win, value="赞助")
        self._word_entry = ttk.Entry(form, textvariable=self._words, width=12)
        self._word_entry.grid(row=2, column=1, columnspan=2, sticky="ew", pady=p(3))
        ttk.Label(form, text="多个词用逗号分隔，命中相册中的一条就过滤整组。",
                  style="Muted.TLabel").grid(row=3, column=1, columnspan=2, sticky="w")

        self._summary = ttk.Label(body, wraplength=p(452))
        self._summary.grid(row=3, column=0, sticky="w", pady=(p(12), p(6)))
        columns = (("message", "消息 ID", 102), ("kind", "类型", 72),
                   ("name", "文件名", 280), ("size", "大小", 114))
        table, self._tree = ui_theme.scrolled(body, lambda frame: ttk.Treeview(
            frame, columns=tuple(key for key, _, _ in columns), show="headings", height=8,
            selectmode="browse"), horizontal=True)
        table.grid(row=4, column=0, sticky="nsew")
        for key, title, width in columns:
            anchor = "e" if key == "size" else "w"
            self._tree.heading(key, text=title, anchor=anchor)
            self._tree.column(key, width=p(width), minwidth=p(96 if key == "name" else width),
                              stretch=key == "name", anchor=anchor)

        self._status = ttk.Label(body, style="Muted.TLabel", wraplength=p(452), justify="left")
        self._status.grid(row=5, column=0, sticky="w", pady=p(9))
        buttons = ttk.Frame(body)
        buttons.grid(row=6, column=0, sticky="ew")
        self._stop = ttk.Button(buttons, text="取消本次", command=self.cancel)
        self._stop.pack(side="left")
        ttk.Button(buttons, text="关闭", command=self.close).pack(side="right")
        self._trial = ui_theme.primary_button(
            buttons, "试跑并生成清单", command=lambda: self._start("preview"))
        self._trial.pack(side="right", padx=(0, p(8)))

        # Variables belong to the interpreter, not the transient window. Release
        # their callbacks on close so reopening the trial does not retain old UI.
        self._traces = [(var, var.trace_add("write", handler)) for var, handler in (
            (self._bot, self._reset_catalog), (self._words, self._reset_preview))]
        self._folder.bind("<<ComboboxSelected>>", self._reset_preview)
        win.protocol("WM_DELETE_WINDOW", self.close)
        win.bind("<Destroy>", self._destroyed, add="+")
        self._reset_catalog()
        ui_theme.center_over(win, parent)
        win.minsize(p(504), p(422))
        win.deiconify()
        self._bot_entry.focus_set()

    def _reset_catalog(self, *_):
        self._catalog = None
        self._identity.configure(text="")
        self._folder.set("")
        self._folder.configure(values=())
        self._reset_preview()

    def _reset_preview(self, *_):
        self._tree.delete(*self._tree.get_children())
        self._summary.configure(text="媒体清单")
        if self._catalog is None:
            message = "请填写 Bot 的 @用户名，不要填写分享链接或分享码。"
        elif self._folder.current() < 0:
            message = f"已读取 {len(self._catalog.folders)} 个文件夹，请选择一个试跑。"
        elif not _keywords(self._words.get()):
            message = "请至少填写一个广告关键词。"
        else:
            message = "仅试跑所选文件夹，不会继续下一个。"
        self._status.configure(text=message, style="Muted.TLabel")
        self._controls()

    def _controls(self):
        state = "disabled" if self.busy else "normal"
        self._bot_entry.configure(state=state)
        self._word_entry.configure(state=state)
        self._load.configure(state=state if self._bot.get().strip() else "disabled")
        ready = not self.busy and self._catalog is not None
        self._folder.configure(state="readonly" if ready else "disabled")
        selected = ready and self._folder.current() >= 0 and _keywords(self._words.get())
        self._trial.configure(state="normal" if selected else "disabled")
        self._stop.configure(state="normal" if self.busy and not self._cancel.is_set() else "disabled")

    def _start(self, action):
        if self.busy or action not in ("folders", "preview"):
            return
        folders, bot_id = (), None
        keywords = _keywords(self._words.get())
        if action == "folders":
            self._reset_catalog()
            notice = "正在读取文件夹…"
        else:
            index = self._folder.current()
            if self._catalog is None or index < 0 or not keywords:
                return
            folders = (self._catalog.folders[index],)
            bot_id = self._catalog.bot_id
            self._reset_preview()
            notice = "正在试跑所选文件夹…"

        self.busy = True
        self._cancel = threading.Event()
        self._controls()
        self._status.configure(text=notice, style="Muted.TLabel")
        # Only the Tk thread touches widgets. Each request owns its progress buffer.
        progress = deque(maxlen=1)
        try:
            future = self._submit(
                action, bot=validate_bot_username(self._bot.get()), folders=folders,
                keywords=keywords, expected_bot_id=bot_id, status=progress.append,
                cancel=self._cancel,
            )
        except Exception as exc:
            self._failed(exc)
            return
        self._poll(future, progress, folders)

    def _poll(self, future, progress, folders):
        self._timer = None
        if not future.done():
            if progress and not self._cancel.is_set():
                self._status.configure(text=progress.pop())
            self._timer = self.window.after(100, self._poll, future, progress, folders)
            return
        self.busy = False
        if self._closing:
            self.window.destroy()
            return
        try:
            if self._cancel.is_set() or future.cancelled():
                raise CancelledError
            result = future.result()
            if not folders:
                if not result.folders:
                    raise TGDLInputError("未找到可试跑的文件夹。")
                self._catalog = result
                self._identity.configure(text=f"Bot ID：{result.bot_id}")
                # Button numbers can restart on each page; only the display is global.
                self._folder.configure(values=tuple(
                    f"{ordinal} · {f.name}（{f.count} 条）"
                    for ordinal, f in enumerate(result.folders, start=1)))
                self._reset_preview()
            else:
                if (result.bot_id != self._catalog.bot_id or result.completed != folders
                        or any(item.folder != folders[0] for item in result.items)):
                    raise TGDLInputError("Bot 或文件夹与所选内容不符，请重新读取文件夹。")
                self._display(result)
            self._controls()
        except Exception as exc:
            self._failed(exc)

    def _display(self, manifest: Manifest):
        kinds = {"photo": "图片", "video": "视频", "animation": "GIF"}
        for item in manifest.items:
            self._tree.insert("", "end", values=(
                item.message_id, kinds.get(item.kind, item.kind), item.file_name or "未命名",
                "未知" if item.size is None else format_transfer_size(item.size)))
        self._summary.configure(text=_summary(manifest))
        self._status.configure(text="试跑完成，未下载文件。", style="Ok.TLabel")

    def _failed(self, exc):
        self.busy = False
        if isinstance(exc, CancelledError):
            self._status.configure(text="已取消本次操作。", style="Muted.TLabel")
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
        if self.busy:
            self._closing = True
            self.cancel()
        else:
            self.window.destroy()

    def _destroyed(self, event):
        if event.widget is self.window:
            self._request_stop()
            for var, trace in self._traces:
                var.trace_remove("write", trace)
            if self._timer is not None:
                self.window.after_cancel(self._timer)

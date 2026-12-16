"""Local-only Bot package management. No login objects or Telegram calls here."""
from __future__ import annotations

import tkinter as tk
from tkinter import filedialog, messagebox, ttk

from tgdl import ui_theme
from tgdl.bot_plugins import preview
from tgdl.bot_rules import PluginError


class PluginDialog:
    def __init__(self, parent, preferences, account_label, current):
        self.prefs, self.current = preferences, current
        owner = parent.winfo_toplevel()
        win = self.window = tk.Toplevel(owner)
        win.withdraw()
        win.title("Bot 插件设置")
        win.transient(owner)
        p = ui_theme.ensure_theme(owner).px
        body = ui_theme.dialog_frame(win)
        body.columnconfigure(0, weight=1)
        body.rowconfigure(2, weight=1)
        ttk.Label(body, text=f"当前账号：{account_label}", style="Section.TLabel",
                  wraplength=p(500)).grid(row=0, column=0, sticky="w")
        ttk.Label(body, text="只导入可信的 ZIP。导入不启用，切换版本不会迁移已确认的待办。",
                  wraplength=p(500), style="Muted.TLabel").grid(row=1, column=0, sticky="w", pady=p(8))

        table = self.table = ttk.Treeview(body, columns=("name", "version", "bot", "status"),
                                          show="headings", height=7, selectmode="browse")
        for key, title, width in (("name", "插件名称", 176), ("version", "版本", 92),
                                  ("bot", "默认 Bot ID", 152), ("status", "当前账号", 86)):
            table.heading(key, text=title)
            table.column(key, width=p(width), minwidth=p(50), stretch=key == "name")
        table.grid(row=2, column=0, sticky="nsew")
        scroll = ttk.Scrollbar(body, orient="vertical", command=table.yview)
        scroll.grid(row=2, column=1, sticky="ns")
        table.configure(yscrollcommand=scroll.set)
        self.status = ttk.Label(body, style="Muted.TLabel", wraplength=p(500))
        self.status.grid(row=3, column=0, sticky="ew", pady=p(10))
        actions = ttk.Frame(body)
        actions.grid(row=4, column=0, sticky="ew")
        ttk.Button(actions, text="导入插件", command=self.import_zip).pack(side="left")
        self.disable = ttk.Button(actions, text="停用", command=lambda: self.change(False))
        self.disable.pack(side="left", padx=p(8))
        ttk.Button(actions, text="关闭", command=win.destroy).pack(side="right")
        self.enable = ui_theme.primary_button(actions, "启用所选", command=lambda: self.change(True))
        self.enable.pack(side="right", padx=p(8))
        table.bind("<<TreeviewSelect>>", self.select)
        win.bind("<Escape>", lambda _event: win.destroy())
        self.reload()
        ui_theme.center_over(win, owner)
        win.minsize(min(win.winfo_reqwidth(), win.winfo_screenwidth()), min(p(260), win.winfo_screenheight()))

    def show(self):
        self.window.deiconify()
        ui_theme.grab_when_visible(self.window)
        self.window.wait_window()

    def report(self, exc):
        self.status.configure(text=str(exc) if isinstance(exc, PluginError) else "插件读写失败，请检查数据目录。",
                              style="Warn.TLabel")

    def reload(self, message=""):
        self.table.delete(*self.table.get_children())
        self.enable.configure(state="disabled")
        self.disable.configure(state="disabled")
        self.packages = {}
        self.active = None
        try:
            self.active = self.prefs.selected()
            if self.active:
                self.disable.configure(state="normal")
            for package in self.prefs.store.installed():
                pin = package.pin
                key = self.table.insert("", "end", values=(package.name, pin.plugin_version, pin.default_bot_id,
                                                           "已启用" if pin == self.active else "未启用"))
                self.packages[key] = package
            missing = self.active and all(p.pin != self.active for p in self.packages.values())
            self.status.configure(
                text=("已选版本不可用或内容有变；原待办暂停。" if missing else
                      message or ("请选择要启用的插件和版本。" if self.packages else "暂无可用插件，请先导入。")),
                style="Warn.TLabel" if missing else "Muted.TLabel")
        except (PluginError, OSError) as exc:
            self.report(exc)

    def selected(self):
        selection = self.table.selection()
        return self.packages.get(selection[0]) if len(selection) == 1 else None

    def select(self, _event=None):
        item = self.selected()
        self.enable.configure(state="normal" if item and item.pin != self.active else "disabled")
        if item:
            self.status.configure(text=f"{item.pin.plugin_id} · {item.pin.plugin_version} · "
                                  f"{item.username or '需填写用户名'} · 摘要 {item.pin.digest[:12]}",
                                  style="Muted.TLabel")

    def import_zip(self):
        path = filedialog.askopenfilename(parent=self.window, title="选择 Bot 插件",
                                          filetypes=(("Bot 插件 ZIP", "*.zip"),))
        if not path or not self.current():
            return
        try:
            package = preview(path)
            pin = package.pin
            if messagebox.askyesno(
                    "确认导入插件", f"插件：{package.name}\n插件 ID：{pin.plugin_id}\n版本：{pin.plugin_version}\n"
                    f"默认 Bot ID：{pin.default_bot_id}\n用户名：{package.username or '未预填'}\n"
                    f"内容摘要：{pin.digest[:16]}\n\n确认安装？不会自动启用或联系 Bot。",
                    parent=self.window, default="no") and self.current():
                installed = self.prefs.store.install(package)
                self.reload("导入成功，尚未启用。" if installed else "此版本已安装，未重复写入。")
        except (PluginError, OSError) as exc:
            self.report(exc)

    def change(self, enable):
        if not self.current():
            self.window.destroy()
            return
        try:
            if enable:
                package = self.selected()
                if not package:
                    return
                self.prefs.enable(package.pin)
            else:
                self.prefs.disable()
            self.window.destroy()
        except (PluginError, OSError) as exc:
            self.report(exc)

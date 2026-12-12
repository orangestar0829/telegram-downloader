"""Local Tk setup dialog for tdln; never opens the desktop login dialog."""
from __future__ import annotations

import asyncio
import queue
import threading

from tgdl.account_identity import account_identity
from tgdl.config import load_settings, parse_tdln_config, read_env_values, tdln_control_conflicts, tdln_requested
from tgdl.tdln_backend import TdlnError
from tgdl.tdln_login import LoginCancelled, match_or_login, render_qr


class TdlnSetupDialog:
    def __init__(self, app, account, path, saved):
        from tkinter import filedialog

        self.app, self.account, self.path, self.saved = app, account, path, saved
        self.future = None
        self.cancelled = threading.Event()
        self.events = queue.SimpleQueue()
        self.answers = queue.SimpleQueue()
        self.photo = None
        self.choice = None
        tk, ttk = app.tk, app.ttk
        self.win = win = tk.Toplevel(app.root)
        win.withdraw()
        win.transient(app.root)
        win.title(f"tdln 下载内核：{account_identity.label(account)}")
        win.protocol("WM_DELETE_WINDOW", self.cancel)
        px = getattr(app, "_px", int)
        win.configure(padx=px(10), pady=px(10))
        pad = {"padx": px(8), "pady": px(5)}
        win.columnconfigure(1, weight=1)
        self.enabled = tk.BooleanVar(master=win, value=tdln_requested(
            saved["tdln_enabled"], saved["tdln_executable"],
        ))
        self.switch = ttk.Checkbutton(win, text="启用 tdln（仅定时下载）", variable=self.enabled,
                                      command=self._sync)
        self.switch.grid(row=0, column=0, columnspan=3, sticky="w", **pad)
        self.fields = {}
        self.editors = []

        def pick(key):
            if key == "tdln_executable":
                chosen = filedialog.askopenfilename(
                    parent=win, title="选择 tdln 程序",
                    filetypes=[("tdln.exe", "tdln.exe"), ("所有文件", "*")],
                )
            else:
                chosen = filedialog.askdirectory(parent=win, title="选择已有 tdln 数据目录")
            if chosen:
                self.fields[key].set(chosen)

        for row, key, label in (
            (1, "tdln_executable", "tdln 程序"),
            (2, "tdln_data_dir", "数据目录（可自动查找）"),
        ):
            var = self.fields[key] = tk.StringVar(master=win, value=saved[key])
            ttk.Label(win, text=label).grid(row=row, column=0, sticky="w", **pad)
            entry = ttk.Entry(win, textvariable=var, width=36)
            entry.grid(row=row, column=1, sticky="ew", **pad)
            button = ttk.Button(win, text="选择", command=lambda k=key: pick(k))
            button.grid(row=row, column=2, **pad)
            self.editors.extend((entry, button))
        self.hint = ttk.Label(win, wraplength=px(435), style="Muted.TLabel")
        self.hint.grid(row=3, column=0, columnspan=3, sticky="w", **pad)
        self.qr = ttk.Label(win, anchor="center")
        self.qr.grid(row=4, column=0, columnspan=3)
        self.auth = ttk.Frame(win)
        self.auth.grid(row=5, column=0, columnspan=3, sticky="ew", **pad)
        self.auth.columnconfigure(0, weight=1)
        self.answer = tk.StringVar(master=win)
        self.send = ttk.Button(self.auth, text="确认", command=self._send_answer)
        self.send.grid(row=0, column=1, padx=5)
        self.auth.grid_remove()
        self.submit = ttk.Button(win, text="匹配并保存", command=self.start, style="Accent.TButton")
        self.submit.grid(row=6, column=1, sticky="e", **pad)
        self.close = ttk.Button(win, text="取消", command=self.cancel)
        self.close.grid(row=6, column=2, sticky="e", **pad)
        self._sync()
        app._show_centered_settings(win)
        win.grab_set()

    def _sync(self):
        enabled = self.enabled.get()
        for widget in self.editors:
            widget.configure(state="normal" if enabled else "disabled")
        conflicts = tdln_control_conflicts(self.saved) if enabled else ()
        self.submit.configure(state="normal", text="匹配并保存" if enabled else "保存")
        if conflicts:
            note = "启用后会暂时停用：" + "、".join(conflicts) + "。关闭 tdln 后自动恢复原值。"
        elif enabled:
            note = "按当前 Telegram 账号自动匹配。没有匹配会显示 tdln 登录二维码。"
            if self.saved["tdln_executable"] and self.saved["tdln_namespace"]:
                note += f" 上次配置：{self.saved['tdln_namespace']}。"
        else:
            note = "关闭内核不清除 tdln 登录、程序位置或数据目录。切换内核需重启。"
        self.hint.configure(text=note)

    def start(self):
        if self.future is not None or self.app._selected_view_account() != self.account:
            return
        draft = {key: var.get().strip() for key, var in self.fields.items()}
        draft["tdln_enabled"] = "1" if self.enabled.get() else "0"
        draft["tdln_namespace"] = self.saved["tdln_namespace"]
        if self._monitor_busy():
            self.hint.configure(text="请先停止当前账号的监控，等正在下载的文件结束，再切换内核。")
            return
        self.confirmed_controls = False
        if not self.enabled.get():
            self._save(draft)
            return
        try:
            self.saved = read_env_values(self.path)
            exe, data, _ = parse_tdln_config(
                draft["tdln_executable"], draft["tdln_data_dir"], "",
            )
            if exe is None or not exe.is_file():
                raise ValueError("请选择已解压的 tdln 程序。")
            if data is not None and not data.is_dir():
                raise ValueError("请选择有效的 tdln 数据目录；留空可自动查找。")
        except (ValueError, OSError) as exc:
            self.app.messagebox.showwarning("tdln 下载内核", str(exc), parent=self.win)
            return

        if conflicts := tdln_control_conflicts(self.saved):
            self.confirmed_controls = self.app.messagebox.askyesno(
                "启用 tdln",
                "启用后，当前账号的总限速、自动降速和 SSD 缓存会暂停，包括仍走原内核的任务。"
                "\n\n原值会保留，关闭 tdln 后自动恢复。继续匹配并启用？",
                icon="warning", default="no", parent=self.win,
            )
            if not self.confirmed_controls:
                return
        self.hint.configure(text="正在核对当前账号和已有 tdln 会话…")
        self.switch.configure(state="disabled")
        self.submit.configure(state="disabled")
        for editor in self.editors:
            editor.configure(state="disabled")

        def active_client():
            if self.account == "default":
                return self.app.client
            runtime = self.app._extra_runtimes.get(self.account)
            return runtime.client if runtime and runtime.status.startswith("已连接") else None

        async def run():
            # Resolve the desktop client on its own event loop. Never start TGD login.
            client = active_client()
            if client is None:
                raise TdlnError("桌面版当前账号未连接；先恢复该账号，再来匹配 tdln。")
            session = self.app._account_registry.session_path(self.account)
            try:
                settings = await asyncio.to_thread(load_settings, env_path=self.path, session_path=session)
            except (ValueError, OSError):
                raise TdlnError("无法读取当前账号的代理设置，请检查账号配置。") from None
            result = await match_or_login(
                client=client, settings=settings, exe=exe, data=data, session=session,
                events=self.events, answers=self.answers, cancelled=self.cancelled,
            )
            if client is not active_client():
                raise TdlnError("桌面账号连接已变化，未保存。请重新匹配。")
            return result

        self.draft = draft
        coro = run()
        try:
            self.future = self.app.loop.submit(coro)
        except Exception:
            coro.close()
            self.switch.configure(state="normal")
            self._sync()
            self.hint.configure(text="无法开始匹配，请关闭窗口后重试。")
            return
        self.win.after(60, self._poll)

    def _send_answer(self):
        answer = self.answer.get()
        if self.choice == "password":
            if not answer or any(ch in answer for ch in "\0\r\n") or len(answer) > 512:
                self.hint.configure(text="请输入有效的两步验证密码。")
                return
        elif self.choice is None or answer not in self.choice:
            return
        self.answer.set("")
        self.answers.put_nowait(answer)
        self.choice = None
        self.auth.grid_remove()
        self.hint.configure(text="正在验证 tdln 会话…")

    def _show_answer(self, choice):
        self.choice = choice
        if hasattr(self, "input"):
            self.input.destroy()
        self.answer.set("" if choice == "password" else choice[0])
        ttk = self.app.ttk
        if choice == "password":
            self.input = ttk.Entry(self.auth, textvariable=self.answer, show="*")
            self.hint.configure(text="tdln 需要 Telegram 两步验证密码。密码仅交给本机 tdln。")
        else:
            self.input = ttk.Combobox(self.auth, textvariable=self.answer, values=choice, state="readonly")
            self.hint.configure(text="找到多个属于当前 Telegram 账号的 tdln 会话，请选一个。")
        self.input.grid(row=0, column=0, sticky="ew")
        self.auth.grid()
        self.input.focus_set()

    def _poll(self):
        if getattr(self.app, "_closing", False):
            return   # Application shutdown owns the wait from this point on.
        if not self.cancelled.is_set():
            try:
                while True:
                    kind, data = self.events.get_nowait()
                    if kind == "qr":
                        from PIL import ImageTk
                        try:
                            self.photo = ImageTk.PhotoImage(render_qr(data), master=self.win)
                            self.qr.configure(image=self.photo)
                        except (ValueError, OSError, self.app.tk.TclError):
                            self.hint.configure(text="无法显示 tdln 二维码，请取消后重试。")
                            continue
                        self.hint.configure(text="请用当前 Telegram 账号扫码登录 tdln：设置 → 设备 → 连接桌面设备。")
                    elif kind in ("choose", "password"):
                        self._hide_qr()
                        self._show_answer(data if kind == "choose" else "password")
                    elif kind == "starting":
                        self.hint.configure(text="没有匹配的 tdln 会话，正在生成 tdln 登录二维码…")
            except queue.Empty:
                pass
        if not self.future.done():
            self.win.after(60, self._poll)
            return
        future, self.future = self.future, None
        self._hide_qr()
        self.auth.grid_remove()
        self.answer.set("")
        if self.cancelled.is_set():
            self._destroy()
            return
        self.switch.configure(state="normal")
        self._sync()
        try:
            state, namespace = future.result()
        except LoginCancelled:
            self._destroy()
        except TdlnError as exc:
            self.hint.configure(text=str(exc))
        except Exception:
            self.hint.configure(text="tdln 登录未完成，请重试。未更改选中的账号。")
        else:
            self._save({**self.draft, "tdln_data_dir": str(state), "tdln_namespace": namespace})

    def _monitor_busy(self):
        if self.account == "default":
            return (self.app._monitor_active or self.app._primary_monitor_draining()
                    or bool(self.app._monitor_total_transfers))
        runtime = self.app._extra_runtimes.get(self.account)
        return runtime is not None and (runtime.monitoring or runtime.monitoring_draining or runtime.active_count)

    def _save(self, values):
        if self.app._selected_view_account() != self.account:
            self.hint.configure(text="当前桌面账号变了，未保存。请关闭并重新打开设置。")
            return
        if self._monitor_busy():
            self.hint.configure(text="请先停止当前账号的监控，等正在下载的文件结束，再切换内核。")
            return
        if self.app._save_tdln_settings(self.path, values, self.win, confirmed_controls=self.confirmed_controls):
            self.app.messagebox.showinfo(
                "tdln 下载内核", "已保存。请重启桌面下载器使内核设置生效。", parent=self.win,
            )
            self._destroy()

    def _hide_qr(self):
        self.qr.configure(image="")
        self.photo = None

    def cancel(self):
        self.cancelled.set()
        self._hide_qr()
        self.auth.grid_remove()
        self.answer.set("")
        if self.future is None:
            self._destroy()
        else:
            self.hint.configure(text="正在关闭 tdln 登录，不更改桌面账号设置…")
            self.close.configure(state="disabled")

    def _destroy(self):
        self.app._tdln_setup_dialog = None
        self.win.destroy()

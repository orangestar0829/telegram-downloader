"""The manual-link GUI uses the selected account's live client, not a new session."""
import asyncio
from dataclasses import dataclass, field
import threading

from telethon.errors import FloodWaitError, FloodPremiumWaitError

from tgdl.account_context import current_account_id
from tgdl.accounts import DEFAULT_ACCOUNT
from tgdl.config import load_settings
from tgdl.errors import TGDLInputError
from tgdl.link_download import LINK_SCOPES, save_link, validate_link_scope
from tgdl.message_links import LinkRequest


@dataclass
class _LinkJob:
    cancelled: threading.Event = field(default_factory=threading.Event)
    started: bool = False
    task: object = None
    future: object = None

    def mark_started(self):
        self.started = True

    def mark_idle(self):
        self.started = False

    def cancel(self, loop):
        if self.cancelled.is_set():
            return
        self.cancelled.set()
        def interrupt():
            if (self.task is not None and not self.task.done()
                    and not getattr(self.task, "cancelling", lambda: 0)()):
                self.task.cancel()
        loop.call_soon_threadsafe(interrupt)


class LinkDownloadUI:
    def _build_link_tab(self, parent):
        ttk, tk = self.ttk, self.tk
        px = getattr(self, "_px", int)
        frame = ttk.Frame(parent)
        self._link_url = tk.StringVar()
        self._link_origin = tk.StringVar()
        self._link_scope = tk.StringVar(value="single")
        for i, (label, var) in enumerate((("消息链接", self._link_url), ("频道原帖（可选）", self._link_origin))):
            ttk.Label(frame, text=label).grid(row=i, column=0, sticky="w", pady=px(4))
            entry = ttk.Entry(frame, textvariable=var)
            entry.grid(row=i, column=1, sticky="ew", padx=(px(10), 0), pady=px(4))
            if i == 1:
                self._link_origin_entry = entry
        frame.columnconfigure(1, weight=1)
        scopes = ttk.Frame(frame)
        scopes.grid(row=2, column=0, columnspan=2, sticky="w", pady=(px(8), px(2)))
        ttk.Label(scopes, text="下载范围").pack(side="left", padx=(0, px(10)))
        for key, label in LINK_SCOPES.items():
            ttk.Radiobutton(scopes, text=label, variable=self._link_scope, value=key,
                            command=self._link_scope_changed).pack(side="left", padx=(0, px(12)))
        kinds = ttk.Frame(frame)
        kinds.grid(row=3, column=0, columnspan=2, sticky="w", pady=px(2))
        ttk.Label(kinds, text="媒体类型").pack(side="left", padx=(0, px(10)))
        for label, variable in (("图片", self.type_photo), ("视频", self.type_video), ("GIF", self.type_anim)):
            ttk.Checkbutton(kinds, text=label, variable=variable).pack(side="left", padx=(0, px(12)))
        self._link_hint = ttk.Label(frame, wraplength=px(560), style="Muted.TLabel")
        self._link_hint.grid(row=4, column=0, columnspan=2, sticky="w", pady=(px(8), px(10)))
        self._link_scope_changed()
        bar = ttk.Frame(frame)
        bar.grid(row=5, column=0, columnspan=2, sticky="w")
        self._link_start = ttk.Button(bar, text="开始下载", style="Accent.TButton",
                                      command=self._start_link_download)
        self._link_start.pack(side="left")
        self._link_stop = ttk.Button(bar, text="取消本次", state="disabled",
                                     command=lambda: self._cancel_link(self._selected_view_account()))
        self._link_stop.pack(side="left", padx=(px(8), 0))
        self._miaomiao_button = ttk.Button(
            bar, text="妙妙屋 Bot…", command=lambda: self._open_miaomiao_trial(),
        )
        self._miaomiao_button.pack(side="left", padx=(px(8), 0))
        return frame

    def _link_scope_changed(self):
        scope = self._link_scope.get()
        self._link_origin_entry.configure(state="disabled" if scope == "thread" else "normal")
        self._link_hint.configure(text={
            "single": "只下载链接指向的消息。讨论组链接无法直接读取时，可在第二栏补充频道原帖。",
            "album": "下载链接所属相册的媒体；不是相册时只下载该条。若链接来自评论，可补充频道原帖。",
            "thread": "第一栏粘贴频道原帖。下载原帖（含同组相册）及可读取评论中的所选媒体，不扫描其他帖子。",
        }[scope])

    def _link_controls(self):
        if not hasattr(self, "_link_start"):
            return
        busy = self._selected_view_account() in self._link_jobs
        self._link_start.configure(state="disabled" if busy else "normal")
        self._link_stop.configure(state="normal" if busy else "disabled")

    def _cancel_link(self, account):
        job = getattr(self, "_link_jobs", {}).get(account)
        if job is not None:
            job.cancel(self.loop.loop)
            return True
        return False

    def _start_link_download(self):
        account = self._selected_view_account()
        if self._closing or account in self._link_jobs:
            return
        try:
            scope_var = getattr(self, "_link_scope", None)
            scope = scope_var.get() if scope_var is not None else "single"
            # The disabled secondary entry belongs only to single/album modes.
            origin = "" if scope == "thread" else self._link_origin.get()
            request = LinkRequest.parse(self._link_url.get(), origin)
            validate_link_scope(request, scope)
            kinds = set(filter(None, self._types_string().split(",")))
            if not kinds:
                raise TGDLInputError("请至少勾选一种媒体类型")
        except TGDLInputError as exc:
            self.messagebox.showwarning("按链接下载", str(exc))
            return
        job = _LinkJob()
        self._link_jobs[account] = job
        self._link_controls()
        # Pin the authenticated secondary runtime at click time, not at dispatch.
        runtime = self._extra_runtimes.get(account)
        async def run():
            job.task = asyncio.current_task()
            token = current_account_id.set(account)
            registered = False
            try:
                if job.cancelled.is_set() or self._closing:
                    raise asyncio.CancelledError()
                if account == DEFAULT_ACCOUNT:
                    client = await self._ensure_client()
                    current = lambda: self.client is client
                    stopping = lambda: self._closing
                else:
                    if (runtime is None or self._extra_runtimes.get(account) is not runtime
                            or not runtime.status.startswith("已连接") or runtime.client is None
                            or runtime.stop_event.is_set()):
                        raise TGDLInputError("当前账号尚未连接，请先恢复该账号的登录")
                    client = runtime.client
                    current = lambda: self._extra_runtimes.get(account) is runtime and runtime.client is client
                    stopping = lambda: self._closing or runtime.stop_event.is_set()
                    runtime.link_task = job.task
                    registered = True
                settings = load_settings(env_path=self._account_registry.env_path(account),
                                         session_path=self._account_registry.session_path(account))

                def progress(key, label, done, total, state, *rate):
                    prefix = "" if account == DEFAULT_ACCOUNT else f"{account}:"
                    self._update_download_progress(f"{prefix}link:{key}", f"[链接] {label}",
                                                   done, total, state, *rate)

                log = lambda s: self._log_account(account, "[链接下载] " + s)
                log(f"正在读取{LINK_SCOPES[scope]}")
                result = await save_link(client, request, scope=scope, account=account, settings=settings, kinds=kinds,
                                         slots=self._slots, is_current=current, stopping=stopping,
                                         on_start=job.mark_started, on_idle=job.mark_idle, on_status=log, on_progress=progress,
                                         on_saved=lambda text: self._log_download_account(account, text))
                log(result)
            except asyncio.CancelledError:
                self._log_account(account, "[链接下载] 已取消；已保存的文件不会删除")
            except (FloodWaitError, FloodPremiumWaitError) as exc:
                self._log_account(account, f"[链接下载] Telegram 要求等待 {exc.seconds} 秒；本次已结束，不自动重试")
            except Exception as exc:
                self._log_account(account, f"[链接下载] 失败：{exc}")
            finally:
                if registered and runtime.link_task is job.task:
                    runtime.link_task = None
                current_account_id.reset(token)
                job.task = None

        coro = run()
        try:
            job.future = self.loop.submit(coro)
        except Exception:
            coro.close()
            self._link_jobs.pop(account, None)
            self._link_controls()
            raise

        def finished(_future):
            def retire():
                if self._link_jobs.get(account) is job:
                    self._link_jobs.pop(account)
                    self._link_controls()
                if self._closing:
                    self._finish_close()
            self.root.after(0, retire)
        job.future.add_done_callback(finished)

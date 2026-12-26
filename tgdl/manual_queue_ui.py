"""Tk composition for the application's source-neutral manual download queue."""
from __future__ import annotations

from tgdl.disk_probe import finish_file_write
from tgdl.errors import TGDLInputError
from tgdl.manual_queue import DestinationBudget, ManualQueue
from tgdl.paths import data_dir


class ManualQueueUI:
    def _queue_setup(self):
        if not hasattr(self, "_manual_queue"):
            self._manual_queue = ManualQueue(data_dir() / "manual-downloads.sqlite3")
            self._queued_sources = {}
            self._queued_ready = {}
            self._queued_active = {}
            self._queued_tick = None
            self._queued_budget = DestinationBudget()

    def _register_download_source(self, key, runner):
        self._queue_setup()
        self._queued_sources[key] = runner

    def _accept_download_batch(self, job, source, display, count, validate, prepare):
        self._queue_setup()
        if source not in self._queued_sources:
            raise TGDLInputError("此来源没有可用的下载处理器。")
        async def accept(client, _settings):
            payload, hints = await prepare(client)

            def persist():
                if job.interrupted.is_set() or getattr(self, "_closing", False):
                    raise TGDLInputError("清单还未交付，已取消。")
                validate()
                return self._manual_queue.accept(source, job.account, display, payload, count, hints=hints)
            return await finish_file_write(persist)

        future = self._submit_manual(job, None, accept, return_result=True)
        if future is None:
            raise TGDLInputError("已有操作正在结束，请稍后再提交。")

        def received(done):
            try:
                batch = done.result()
            except BaseException:
                return
            def accepted():
                if not self._closing:
                    self._queued_ready[batch.key] = batch.account
                    self._schedule_queued_downloads(0)
            self.root.after(0, accepted)
        future.add_done_callback(received)
        return future

    def _schedule_queued_downloads(self, delay=250):
        self._queue_setup()
        if self._queued_tick is None and not self._closing:
            self._queued_tick = self.root.after(delay, self._pump_download_queue)

    def _pump_download_queue(self):
        self._queued_tick = None
        if self._closing or not self._queued_ready:
            return
        if not self._manual_transfer_busy():
            for key, owner in tuple(self._queued_ready.items()):
                if self._manual_account_blocked(owner):
                    self._queued_ready.pop(key, None)
                    continue
                job = self._pin_manual_action(owner, quiet=True)
                if job is None or job.client is None:
                    # Persisted rows stay dormant. Do not silently log in.
                    self._queued_ready.pop(key, None)
                    continue

                async def run(client, settings, *, key=key, job=job):
                    batch = await finish_file_write(self._manual_queue.get, key, job.account)
                    if batch is None:
                        return None
                    runner = self._queued_sources.get(batch.source)
                    if runner is None:
                        raise TGDLInputError("这份待办的下载来源不可用。")
                    session = getattr(client, "session", None)

                    def interrupted():
                        return (job.interrupted.is_set() or self._manual_account_blocked(job.account)
                                or getattr(client, "session", None) is not session
                                or not job.current(self, draining=True))

                    result = await runner(
                        batch, self._manual_queue, client, settings, slots=self._slots,
                        volumes=self._queued_budget,
                        cancelled=lambda: job.stop.is_set() or (
                            job.runtime is not None and job.runtime.stop_event.is_set()),
                        interrupted=interrupted,
                        on_progress=self._manual_progress(job.account),
                        on_saved=lambda detail: self._log_download_account(
                            job.account, f"[手动下载] [{batch.display}] {detail}"),
                    )
                    tail = f" · {result.error}" if result.error else ""
                    self._log_account(job.account, f"[{batch.display}] 已保存 {result.downloaded} · "
                                      f"已跳过 {result.skipped} · 待处理 {result.remaining}{tail}")
                    return result

                future = self._submit_manual(job, None, run, transfer=True, return_result=True)
                if future is None:
                    break
                self._queued_ready.pop(key, None)
                self._queued_active[key] = job

                def retired(_done, *, key=key):
                    def finish():
                        self._queued_active.pop(key, None)
                        if not self._closing and self._queued_ready:
                            self._schedule_queued_downloads(0)
                    self.root.after(0, finish)
                future.add_done_callback(retired)
                break
        if self._queued_ready:
            self._schedule_queued_downloads()

    def _open_manual_queue(self):
        self._queue_setup()
        account = self._selected_view_account()
        prior = getattr(self, "_queue_window", None)
        if prior is not None and prior.winfo_exists():
            prior.lift()
            return
        win = self._queue_window = self.tk.Toplevel(self.root)
        win.withdraw()
        win.title("下载待办")
        win.transient(self.root)
        panel = self.ttk.Frame(win, padding=self._px(12))
        panel.pack(fill="both", expand=True)
        rows = self.ttk.Treeview(panel, columns=("source", "pending", "state"), show="headings", height=7)
        for field, title, width in (("source", "来源", 146), ("pending", "未完成", 80), ("state", "状态", 128)):
            rows.heading(field, text=title)
            rows.column(field, width=self._px(width))
        rows.pack(fill="both", expand=True)
        result_label = self.ttk.Label(panel, text="恢复后的待办不会自动下载。")
        result_label.pack(anchor="w", pady=self._px(6))
        bar = self.ttk.Frame(panel)
        bar.pack(fill="x")
        pending_read = False
        revision = 0

        def refresh():
            nonlocal pending_read
            if pending_read or not win.winfo_exists():
                return
            pending_read = True
            current = revision
            async def read():
                return await finish_file_write(self._manual_queue.pending, account)
            future = self._run_task(read(), None, error_owner=account)
            def resolved(done):
                try:
                    data = done.result()
                except BaseException:
                    data = None
                def paint():
                    nonlocal pending_read
                    pending_read = False
                    if not win.winfo_exists() or current != revision:
                        return
                    if data is None:
                        result_label.config(text="暂时无法读取下载待办。")
                        return
                    existing = set(rows.get_children())
                    for key, label, _total, left in data:
                        state = ("下载中" if key in self._queued_active else
                                 "排队中" if key in self._queued_ready else "等待继续")
                        if key in existing:
                            rows.item(key, values=(label, left, state))
                            existing.remove(key)
                        else:
                            rows.insert("", "end", iid=key, values=(label, left, state))
                    for key in existing:
                        rows.delete(key)
                self.root.after(0, paint)
            future.add_done_callback(resolved)

        def action(kind):
            nonlocal revision
            selection = rows.selection()
            if len(selection) != 1 or account != self._selected_view_account():
                return
            key = selection[0]
            revision += 1
            active = self._queued_active.get(key)
            if kind == "resume":
                if active is None:
                    self._queued_ready[key] = account
                    self._schedule_queued_downloads(0)
            elif kind == "pause":
                self._queued_ready.pop(key, None)
                if active is not None:
                    active.stop.set()
                result_label.config(text="已停止领取新文件，正在下载的文件会继续保存。")
            else:
                if not self.messagebox.askyesno("取消下载待办", "取消该批未完成任务？已保存文件不会删除。",
                                               parent=win, default="no"):
                    return
                if account != self._selected_view_account() or rows.selection() != (key,):
                    return
                self._queued_ready.pop(key, None)
                if active is not None:
                    active.cancel()
                async def cancel():
                    await finish_file_write(self._manual_queue.cancel, key, account)
                self._run_task(cancel(), None, error_owner=account)
            refresh()

        for kind, text in (("resume", "继续下载"), ("pause", "停止领取"), ("cancel", "取消剩余")):
            self.ttk.Button(bar, text=text, command=lambda kind=kind: action(kind)).pack(side="left")
        self.ttk.Button(bar, text="关闭", command=win.destroy).pack(side="right")

        def tick():
            if win.winfo_exists():
                refresh()
                win.after(700, tick)
        self._show_centered_settings(win)
        tick()

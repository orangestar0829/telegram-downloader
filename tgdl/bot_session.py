"""Account-bound Bot jobs for the Bot page: read the folder list, scan, re-filter, queue downloads.

Every function here is called on Tk's thread and hands a coroutine to the
application's manual-job runner. Progress callbacks run on the worker loop;
the page must marshal them back to Tk itself.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path

from tgdl.accounts import DEFAULT_ACCOUNT
from tgdl.bot_rules import BotRules, RulesError
from tgdl.bot_state import BotState, FolderResult, now_text
from tgdl.disk_probe import finish_file_write
from tgdl.errors import TGDLInputError
from tgdl.bot_scan import (
    BotError, Catalog, Folder, ScanBudget, _ScanStop, _Trial, _rpc, _scan_folder, list_folders,
    refilter_folder, resolve_bot,
)
from tgdl.paths import data_dir


class LoginChanged(TGDLInputError):
    def __init__(self):
        super().__init__("账号连接已改变，请重新读取目录。")


@dataclass(frozen=True, eq=False, repr=False)
class LoginPin:
    """In-memory incarnation, not persisted credentials or a reusable account slot."""

    app: object
    account_id: str
    client: object
    runtime: object
    session: object
    telegram_id: int

    @classmethod
    def capture(cls, app, job, user):
        return cls(app, job.account, job.client, job.runtime, getattr(job.client, "session", None), user)

    def current(self, *, draining=False):
        # Telethon's _self_id is its local cache, populated by get_me(). No
        # get_me(), session file, or network request is involved here.
        if (self.app._manual_account_blocked(self.account_id)
                or self.client is None or getattr(self.client, "session", None) is not self.session
                or getattr(self.client, "_self_id", self.telegram_id) != self.telegram_id):
            return False
        if self.account_id == DEFAULT_ACCOUNT:
            return self.runtime is None and self.app.client is self.client
        runtime = self.runtime
        if (runtime is None or self.app._extra_runtimes.get(self.account_id) is not runtime
                or runtime.client is not self.client):
            return False
        if runtime.stop_event.is_set():
            return (draining and getattr(runtime, "_manual_drain_requested", False)
                    and (runtime.status.startswith("已连接") or runtime.status == "正在停止"))
        return runtime.status.startswith("已连接")


async def telegram_id(client) -> int:
    me = await asyncio.wait_for(client.get_me(), timeout=20)
    user = getattr(me, "id", None)
    if type(user) is not int or user <= 0:
        raise TGDLInputError("无法确认当前 Telegram 账号，请重新登录。")
    return user


@dataclass(frozen=True)
class BotContext:
    """What the user chose, captured on Tk's thread when a job starts."""

    account_id: str
    rules: BotRules
    username: str
    keywords: tuple[str, ...]
    bot_name: str

    def state(self) -> BotState:
        return BotState(data_dir(), self.account_id, self.rules.bot_id)


@dataclass(frozen=True)
class ScanOutcome:
    finished: int
    stopped: Folder | None = None
    error: str = ""
    cancelled: bool = False


def _pin(app, account, label):
    if app._selected_view_account() != account or app._manual_account_blocked(account):
        raise TGDLInputError("当前账号已切换，请重新操作。")
    job = app._pin_manual_action(account)
    if job is None or job.client is None:
        raise TGDLInputError("请先登录当前 Telegram 账号。")
    if job.account != account:
        raise LoginChanged()
    job.bot_label = label
    return job


def _submit(app, job, run):
    future = app._submit_manual(job, app._bot_job_button, run, return_result=True)
    if future is None:
        raise TGDLInputError("已有 Bot 操作正在进行，或 TGD 正在关闭。")
    return future


def read_catalog(app, ctx: BotContext, *, status, cancel):
    """Send /start and page through the folder list; save names and counts locally."""
    job = _pin(app, ctx.account_id, "Bot 读取目录")
    job.stop = cancel

    async def run(client, _settings):
        if cancel.is_set():
            raise asyncio.CancelledError
        user = await telegram_id(client)
        if cancel.is_set() or not job.current(app):
            raise asyncio.CancelledError
        login = LoginPin.capture(app, job, user)
        catalog = await list_folders(
            client, ctx.username, rules=ctx.rules, progress=status,
            cancelled=lambda: (cancel.is_set() or not login.current()
                               or app._selected_view_account() != ctx.account_id))
        names = [" ".join(f.name.split()).casefold() for f in catalog.folders]
        read_at = now_text()
        await finish_file_write(ctx.state().save_catalog, user, catalog, read_at)
        if len(set(names)) != len(names):
            status("目录里有同名文件夹，同名的文件夹暂时不能扫描。")
        return user, catalog, read_at

    return _submit(app, job, run)


def scan(app, ctx: BotContext, *, user: int, catalog: Catalog, folders, status, cancel, on_folder):
    """Scan folders one by one. Each finished folder is saved before the next starts.

    The first folder that stops ends the run; earlier folders stay saved.
    """
    folders = tuple(folders)
    keys = [" ".join(f.name.split()).casefold() for f in catalog.folders]
    if (not folders or len(set(folders)) != len(folders)
            or any(f not in catalog.folders or keys.count(" ".join(f.name.split()).casefold()) != 1
                   for f in folders)):
        raise TGDLInputError("所选文件夹不在目录里，或名称重复无法区分，请刷新目录。")
    if any(f.count <= 0 for f in folders):
        raise TGDLInputError("空文件夹里没有内容，不用扫描。")
    job = _pin(app, ctx.account_id, "Bot 扫描")
    job.stop = cancel
    state = ctx.state()
    words = tuple(k.casefold() for k in ctx.keywords)

    async def run(client, _settings):
        if await telegram_id(client) != user:
            raise TGDLInputError("当前登录的不是读取目录时的 Telegram 账号，请刷新目录。")
        login = LoginPin.capture(app, job, user)

        def stopped():
            return (cancel.is_set() or job.interrupted.is_set() or not login.current()
                    or app._selected_view_account() != ctx.account_id)

        budget = ScanBudget()
        previous_terminal, high = None, 0
        for position, folder in enumerate(folders, 1):
            trial = None

            def note(event="批次通过", *, error=None):
                # Only local labels and counters; never chat text or folder names.
                phase = trial.phase if trial else "核对账号"
                sent = trial.received if trial else 0
                batch = f" 批次={trial.batch_number}" if trial and trial.batch_number else ""
                reason = ""
                if isinstance(error, _ScanStop):
                    reason = f" 来源={error.source} 类别={error.category}"
                    if error.message_id is not None:
                        reason += f" 消息={error.message_id}"
                elif error is not None:
                    reason = " 来源=扫描流程 类别=其他检查"
                try:
                    app._log_account(ctx.account_id, f"[Bot] {event} 目录={position}/{len(folders)}{batch}"
                                                     f" 阶段={phase} 已核实={sent}/{folder.count}{reason}")
                except Exception:
                    pass

            def report(text, folder=folder):
                status(folder, text)

            try:
                if stopped():
                    raise BotError("已停止扫描。")
                me = await budget.run(_rpc(client.get_me()))
                if getattr(me, "id", None) != user:
                    raise LoginChanged()
                bot = await budget.run(resolve_bot(client, ctx.username, ctx.rules.bot_id,
                                                   display_name=ctx.rules.display_name))
                trial = _Trial(client, bot, report, stopped, words, rules=ctx.rules, budget=budget)
                trial.high = high
                note("开始扫描")
                manifest, terminal = await budget.run(_scan_folder(
                    trial, folder, catalog, previous_terminal=previous_terminal, on_batch=note))
            except BotError as exc:
                if stopped():
                    note("停止 来源=用户 类别=取消")
                    return ScanOutcome(position - 1, cancelled=True)
                note("停止", error=exc)
                received = trial.received if trial else 0
                detail = f"已核实 {received}/{folder.count} 条，" if received else ""
                result = FolderResult(folder, "stopped", now_text(), f"{detail}{exc}")
                await finish_file_write(state.save_folder, user, result)
                on_folder(result)
                return ScanOutcome(position - 1, folder, str(exc))
            result = FolderResult(folder, "done", now_text(), "", manifest, trial.message_ids, ctx.keywords)
            await finish_file_write(state.save_folder, user, result)
            note(f"目录已核实 过滤媒体={manifest.filtered} 保留={len(manifest.items)}")
            on_folder(result)
            previous_terminal, high = terminal, trial.high
        return ScanOutcome(len(folders))

    return _submit(app, job, run)


def refilter(app, ctx: BotContext, *, user: int, results, status, cancel, on_folder):
    """Apply new ad keywords to finished folders by re-reading their messages; no clicks."""
    results = tuple(r for r in results if r.done)
    if not results:
        raise TGDLInputError("没有需要重新过滤的文件夹。")
    job = _pin(app, ctx.account_id, "Bot 重新过滤")
    job.stop = cancel
    state = ctx.state()

    async def run(client, _settings):
        if await telegram_id(client) != user:
            raise TGDLInputError("当前登录的不是扫描时的 Telegram 账号，请刷新目录。")
        bot = await resolve_bot(client, ctx.username, ctx.rules.bot_id, display_name=ctx.rules.display_name)
        for position, old in enumerate(results, 1):
            if cancel.is_set() or job.interrupted.is_set():
                return ScanOutcome(position - 1, cancelled=True)
            status(old.folder, f"重新过滤 {position}/{len(results)}")
            try:
                manifest = await refilter_folder(client, bot, old.folder, old.message_ids, ctx.keywords)
            except BotError as exc:
                result = FolderResult(old.folder, "stopped", now_text(), str(exc))
                await finish_file_write(state.save_folder, user, result, rescan=False)
                on_folder(result)
                return ScanOutcome(position - 1, old.folder, str(exc))
            # Re-reading old messages is not a rescan: an outdated list stays outdated.
            result = FolderResult(old.folder, "done", now_text(), "", manifest, old.message_ids, ctx.keywords,
                                  old.outdated)
            await finish_file_write(state.save_folder, user, result)
            on_folder(result)
        return ScanOutcome(len(results))

    return _submit(app, job, run)


def enqueue(app, ctx: BotContext, *, user: int, manifest, items):
    """Freeze the reviewed files, names and folders, then hand them to TGD's download queue."""
    from tgdl.bot_queue import SOURCE_KEY, naming_hints, pack_ticket, plan_paths, prepare_download

    job = _pin(app, ctx.account_id, "Bot 加入下载")
    output = Path(job.settings.download_dir)
    items = tuple(items)
    paths = plan_paths(ctx.rules.save_path, items, bot_id=ctx.rules.bot_id, bot_name=ctx.bot_name)
    ticket = prepare_download(
        manifest, items, account_id=ctx.account_id, user_id=user, bot_username=ctx.username,
        keywords=ctx.keywords, output_dir=output, history=ctx.rules.legacy_plugin_id, paths=paths,
    )

    def validate():
        if getattr(job.client, "_self_id", user) != user:
            raise LoginChanged()

    async def prepare(client):
        if await telegram_id(client) != user:
            raise LoginChanged()
        return pack_ticket(ticket), naming_hints(ticket)

    return app._accept_download_batch(job, SOURCE_KEY, ctx.bot_name, len(items), validate, prepare)


async def run_queued_batch(batch, queue, client, settings, **controls):
    from tgdl.manual_queue import OrdinaryPaused
    from tgdl.bot_queue import DownloadReport, download_confirmed, unpack_ticket

    try:
        ticket = unpack_ticket(batch)
        return await download_confirmed(
            client, settings, ticket, account_id=batch.account, queue=queue, batch=batch, **controls,
        )
    except (RulesError, OrdinaryPaused) as exc:
        remaining = await finish_file_write(queue.remaining, batch)
        return DownloadReport(0, 0, 0, len(remaining), f"待办已暂停：{exc}")

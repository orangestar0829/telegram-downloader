"""Account-bound bridge for the Bot catalog, serial scans and confirmed transfers."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

from tgdl.accounts import DEFAULT_ACCOUNT
from tgdl.bot_plugins import PluginPin
from tgdl.bot_rules import PluginError
from tgdl.disk_probe import finish_file_write
from tgdl.errors import TGDLInputError
from tgdl.miaomiao_bot import Catalog, Folder, Manifest, validate_bot_username
from tgdl.miaomiao_preferences import BotPreferences
from tgdl.paths import data_dir

if TYPE_CHECKING:
    from tgdl.miaomiao_batch import BatchResult
    from tgdl.miaomiao_queue import DownloadTicket


class LoginChanged(TGDLInputError):
    def __init__(self):
        super().__init__("账号连接已改变，请重新读取文件夹。")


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
        # get_me(), session file, or network request is involved in restoration.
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
            # The runtime keeps this same authorized client alive until owned
            # files have drained. Its normal "已连接" admission check is closed.
            return (draining and getattr(runtime, "_manual_drain_requested", False)
                    and (runtime.status.startswith("已连接") or runtime.status == "正在停止"))
        return runtime.status.startswith("已连接")


@dataclass(frozen=True)
class CatalogScope:
    catalog: Catalog
    account_id: str
    telegram_id: int
    bot_username: str
    generation: int
    output_dir: Path
    login: LoginPin = field(repr=False)
    plugin_pin: PluginPin
    account_label: str = field(default="", repr=False)

    def require_current(self):
        if (self.login.account_id != self.account_id or self.login.telegram_id != self.telegram_id
                or self.login.app._selected_view_account() != self.account_id or not self.login.current()):
            raise LoginChanged()


async def telegram_id(client) -> int:
    me = await asyncio.wait_for(client.get_me(), timeout=20)
    user = getattr(me, "id", None)
    if type(user) is not int or user <= 0:
        raise TGDLInputError("无法确认当前 Telegram 账号，请重新登录。")
    return user


@dataclass(frozen=True)
class BatchRequest:
    scope: CatalogScope
    selected: tuple[Folder, ...]
    keywords: tuple[str, ...]

    def validate(self, account):
        chosen = set(self.selected)
        if (self.scope.account_id != account or not chosen or not self.keywords
                or not isinstance(self.scope.plugin_pin, PluginPin)
                or self.scope.catalog.bot_id != int(self.scope.plugin_pin.default_bot_id)
                or not all(word.strip() for word in self.keywords)
                or len(chosen) != len(self.selected)
                or self.selected != tuple(f for f in self.scope.catalog.folders if f in chosen)):
            raise TGDLInputError("账号或文件夹与目录不符，请重新读取。")
        validate_bot_username(self.scope.bot_username)

    def check_result(self, result: BatchResult, *, complete=False) -> Manifest:
        scope, manifest = self.scope, result.manifest
        prefix = self.selected[:len(result.folders)]
        if (result.account_id != scope.account_id or result.telegram_id != scope.telegram_id
                or result.plugin_pin != scope.plugin_pin
                or result.generation != scope.generation or result.selected != self.selected
                or result.keywords != self.keywords or manifest.bot_id != scope.catalog.bot_id
                or manifest.completed != prefix or len(prefix) != len(result.folders)
                or any(part.completed != (folder,) or part.bot_id != manifest.bot_id
                       or part.received != folder.count for part, folder in zip(result.folders, prefix))
                or manifest.received != sum(f.count for f in prefix)
                or manifest.filtered != sum(part.filtered for part in result.folders)
                or len(manifest.items) + manifest.filtered > manifest.received
                or any(item.folder not in prefix for item in manifest.items)
                or (complete and (prefix != self.selected or result.error or result.failed))):
            raise TGDLInputError("当前清单不完整或与选择不符，请重新核对。")
        return manifest

    def ticket(self, result: BatchResult, items) -> DownloadTicket:
        from tgdl.miaomiao_queue import prepare_download

        manifest = self.check_result(result, complete=True)
        scope = self.scope
        return prepare_download(
            manifest, items, account_id=scope.account_id, user_id=scope.telegram_id,
            bot_username=scope.bot_username, keywords=self.keywords, output_dir=scope.output_dir,
            plugin_pin=scope.plugin_pin,
        )


def submit_batch(app, account, action, *, request: BatchRequest, status, cancel,
                 completed=None, on_checkpoint=None, ticket=None, display=None):
    """Called on Tk's thread. Only a frozen, explicitly approved ticket is a transfer."""
    if app._selected_view_account() != account:
        raise TGDLInputError("当前账号已切换，请关闭此窗口后重新打开。")
    request.validate(account)
    scope = request.scope
    scope.require_current()
    if scope.login.app is not app:
        raise LoginChanged()
    transfer = action == "download"
    if transfer:
        if (ticket is None or completed is None
                or request.ticket(completed, ticket.selected_items) != ticket):
            raise TGDLInputError("下载清单已改变，请重新确认。")
    elif action not in ("scan", "restore") or ticket is not None:
        raise TGDLInputError("不支持此清单操作。")
    elif completed is not None:
        manifest = request.check_result(completed)
        if action != "scan" or manifest.completed == request.selected:
            raise TGDLInputError("没有需要继续扫描的文件夹。")

    prefs = BotPreferences(data_dir(), account)
    plugin = prefs.require(scope.plugin_pin)
    job = app._pin_manual_action()
    if (job is None or job.client is not scope.login.client or job.runtime is not scope.login.runtime
            or job.account != account):
        raise LoginChanged()
    job.stop = cancel
    if transfer:
        from tgdl.miaomiao_queue import SOURCE_KEY, fill_legacy_dates, naming_hints, pack_ticket
        if Path(job.settings.download_dir) != ticket.output_dir:
            raise TGDLInputError("下载目录已改变，请重新读取并确认清单。")
        def validate_pinned_owner():
            # The click already checked the current tab and immutable ticket.
            # A later view change must not revoke consent or change its owner.
            if not scope.login.current() or job.stop.is_set() or job.interrupted.is_set():
                raise LoginChanged()

        async def prepare(client):
            await finish_file_write(prefs.require, plugin.pin)
            if client is not scope.login.client or await telegram_id(client) != scope.telegram_id:
                raise LoginChanged()
            validate_pinned_owner()
            ready = await fill_legacy_dates(client, ticket, check=validate_pinned_owner, plugin=plugin)
            validate_pinned_owner()
            await finish_file_write(prefs.require, plugin.pin)
            validate_pinned_owner()
            return pack_ticket(ready), naming_hints(ready)

        return app._accept_download_batch(
            job, SOURCE_KEY, display or scope.catalog.display_name or scope.bot_username,
            len(ticket.selected_items), validate_pinned_owner, prepare,
        )
    # Keep the ordinary manual-job admission, cancellation and shutdown paths.
    job.bot_label = "Bot 批量清单"

    async def run(client, settings):
        def interrupted():
            return job.interrupted.is_set() or not scope.login.current()

        def draining():
            return job.stop.is_set() or (job.runtime is not None and job.runtime.stop_event.is_set())

        def stopped():
            return (draining() or interrupted()
                    or app._selected_view_account() != account)

        await finish_file_write(prefs.require, plugin.pin)
        if stopped():
            raise asyncio.CancelledError
        if action != "restore" and (await telegram_id(client) != scope.telegram_id or stopped()):
            raise LoginChanged()
        from tgdl.miaomiao_batch import restore_batch, scan_selected

        options = dict(plugin=plugin, bot_username=scope.bot_username, catalog=scope.catalog,
                       selected=request.selected, keywords=request.keywords,
                       account_id=account, telegram_id=scope.telegram_id,
                       generation=scope.generation, checkpoint_dir=data_dir() / "miaomiao")
        if action == "restore":
            # Disk only: loading a checkpoint never sends a callback or resumes a transfer.
            def read_checkpoint():
                # A queued pool worker may outlive a login. Only in-memory pins
                # and events here, no Tk controls or Telegram requests.
                scope.require_current()
                if job.stop.is_set() or job.interrupted.is_set():
                    raise asyncio.CancelledError
                return restore_batch(**options)

            scope.require_current()
            # Keep the manual reservation until an already opened SQLite
            # connection closes, even when the user cancels the restore.
            restored = await finish_file_write(read_checkpoint)
            scope.require_current()
            return restored
        return await scan_selected(
            client, **options, expected_bot_id=scope.catalog.bot_id, progress=status,
            cancelled=stopped, completed=completed, on_checkpoint=on_checkpoint,
            diagnostic=lambda text: app._log_account(account, text),
        )

    future = app._submit_manual(job, app._miaomiao_button, run, return_result=True)
    if future is None:
        raise TGDLInputError("已有手动任务正在执行，或 TGD 正在关闭。")
    return future


async def run_queued_batch(batch, queue, client, settings, **controls):
    from tgdl.manual_queue import OrdinaryPaused
    from tgdl.miaomiao_queue import DownloadReport, download_confirmed, unpack_ticket

    try:
        ticket = unpack_ticket(batch)
        return await download_confirmed(
            client, settings, ticket, account_id=batch.account, queue=queue, batch=batch, **controls,
        )
    except (PluginError, OrdinaryPaused) as exc:
        remaining = await finish_file_write(queue.remaining, batch)
        return DownloadReport(0, 0, 0, len(remaining), f"待办已暂停：{exc}")

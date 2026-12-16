"""Tkinter GUI for tgdl — a login-first, Telegram-client-like front end.

Flow mirrors the official client: log in with your phone (code / 2FA in a
dialog), then your groups/channels are listed automatically; pick one and
download. api_id/api_hash are only needed once (or baked into the build), and
the download folder defaults automatically, so there is nothing else to fill.

The asyncio event loop runs in a background thread; the UI submits coroutines
to it and receives log output through a thread-safe queue.
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Callable
import concurrent.futures
from contextlib import closing
from dataclasses import dataclass, replace
import os
import queue
import stat
import subprocess
import sqlite3
import sys
import threading
import time
from pathlib import Path

from telethon.errors import AuthKeyDuplicatedError, FloodPremiumWaitError, FloodWaitError, UnauthorizedError

from tgdl import preview_policy
from tgdl.disk_probe import finish_file_write
from tgdl.accounts import AccountRegistry, DEFAULT_ACCOUNT
from tgdl.account_context import current_account_id
from tgdl.account_identity import account_identity
from tgdl.account_view import monitor_enabled_label, progress_owner
from tgdl.log_store import DailyLogStore

from tgdl.browser import list_media, save_items
from tgdl.channels import list_media_dialogs
from tgdl import comment_media
from tgdl.dialog_filter import filter_dialogs
from tgdl.client import build_client, validate_login_phone
from tgdl.config import (
    Settings,
    credentials_available,
    default_download_dir,
    load_settings,
    parse_monitor_auto_throttle,
    parse_tdln_config,
    tdln_control_conflicts,
    tdln_control_edits,
    tdln_controls_locked,
    tdln_requested,
    read_env_values,
    resolve_api_credentials,
    update_env,
)
from tgdl.downloader import download_channel, resolve_channel, scan_monitor_slice
from tgdl.errors import TGDLInputError
from tgdl.history import DownloadHistory
from tgdl.link_gui import LinkDownloadUI
from tgdl.login_dialog import TelegramLoginDialog
from tgdl.manual_action import ManualAction
from tgdl.manual_queue_ui import ManualQueueUI
from tgdl.log_format import LogChunk, TimestampedLines
from tgdl.monitor import (
    MONITOR_MODE_LABELS, REALTIME, SCHEDULED, MonitorDispatchSummary, MonitorUnreadableSummary,
    MonitorEdit, ScheduledScanGate, choose_monitor_download, configure_monitor_mode,
    load_channels, normalize_channels,
)

from tgdl.paths import data_dir, monitor_migration_error
from tgdl.progress import TDLN_DOWNLOADING, TDLN_WAITING, format_transfer_rate, format_transfer_size
from tgdl.slots import SlotCoordinator, make_plan
from tgdl.realtime_runtime import (
    ClaimedPushAdmission, LocalPublicationRecovery, RealtimeDispatch, RealtimeLookupInvalidated,
    RACE_WAITING, claim_monitor_job, finish_monitor_miss, recover_claimed, resolve_realtime_message,
    start_fresh, transfer_push,
)
from tgdl.realtime_burst import (
    RealtimeBurst, RealtimeTurn, launch_realtime, pause_excess_scheduled, realtime_candidates,
)
from tgdl.single_instance import AlreadyRunning, gui_instance_guard
from tgdl.tdln_backend import scheduled_session, session_key
from tgdl.tdln_batch import TdlnBatches
from tgdl.tdln_turns import TdlnChannelTurns
from tgdl.temp_cleanup import inspect_cleanup
from tgdl.telethon_diagnostics import install_telethon_diagnostics
from tgdl import ui_theme
from tgdl.window_state import (
    load_sidebar_state, load_window_geometry, minimum_size, primary_client_area,
    save_sidebar_state, save_window_geometry,
)

from tgdl import downloader as _downloader
from tgdl import http_fetch as _http_fetch
from tgdl import parser as _parser
from tgdl import torrent_fetch as _torrent_fetch
from tgdl.cli import parse_day, parse_types
from tgdl.parser import parse_channel


_ADD_ACCOUNT_CHOICE = "＋ 添加账号…"
_MONITOR_IDLE = dict(text="启动监控", state="normal", style="Accent.TButton")
_MONITOR_RUNNING = dict(text="停止监控", state="normal", style="TButton")
_MONITOR_DRAINING = dict(text="正在停止监控…", state="disabled", style="TButton")
_DIALOG_KIND_LABELS = {"channel": "频道", "supergroup": "超级群", "group": "群组"}
_TERMINAL_PROGRESS = frozenset((
    "完成", "失败", "限流等待", "已取消", "已跳过", "等待刷新引用", "等待重新调度", "tdln 无法下载",
))


@dataclass(frozen=True, eq=False)
class _AccountDeletion:
    """One confirmation owns one exact runtime generation, even across Tk callbacks."""
    runtime: object | None
    future: concurrent.futures.Future | None
    client: object | None


class _SavedSessionMissing(TGDLInputError):
    """The stored session file no longer exists."""

class _SavedSessionExpired(TGDLInputError):
    """Telegram did not authorize the saved session."""

class _SavedSessionMismatch(TGDLInputError):
    """The authenticated profile differs from the configured account."""


class _SilentBar:
    """Minimal no-op stand-in for tqdm used inside the GUI."""

    def __init__(self, *args, **kwargs) -> None:
        self.n = 0
        self.total = kwargs.get("total")

    def __enter__(self) -> "_SilentBar":
        return self

    def __exit__(self, *exc) -> bool:
        return False

    def update(self, _n: int = 1) -> None:
        pass

    def refresh(self) -> None:
        pass

    def set_postfix(self, *args, **kwargs) -> None:
        pass

    def close(self) -> None:
        pass


def _silence_progress_bars() -> None:
    for module in (_downloader, _http_fetch, _torrent_fetch, _parser):
        if hasattr(module, "tqdm"):
            module.tqdm = _SilentBar  # type: ignore[attr-defined]


def _icon_path() -> Path | None:
    candidates = []
    if getattr(sys, "frozen", False):
        base = Path(getattr(sys, "_MEIPASS", ""))
        candidates.append(base / "tgdl" / "assets" / "app.png")
    candidates.append(Path(__file__).resolve().parent / "assets" / "app.png")
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    return None


class AsyncLoop:
    """Runs an asyncio event loop in a dedicated background thread."""

    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        asyncio.set_event_loop(self.loop)
        self.loop.run_forever()

    def submit(self, coro):
        return asyncio.run_coroutine_threadsafe(coro, self.loop)

    def stop(self) -> None:
        self.loop.call_soon_threadsafe(self.loop.stop)


class _QueueWriter:
    def __init__(self, sink: "queue.Queue[LogChunk]", formatter: TimestampedLines | None = None,
                 persist: Callable[[str], None] | None = None) -> None:
        self._sink = sink
        self._formatter = formatter or TimestampedLines()
        self._persist = persist

    def write(self, text: str) -> int:
        if text:
            owner = current_account_id.get()
            formatted = self._formatter.format(
                text, prefix=f"[账号:{account_identity.label(owner)}] "
            )
            self._sink.put(LogChunk(owner, formatted))
            if self._persist is not None:
                self._persist(formatted)
        return len(text)

    def flush(self) -> None:
        pass


def run_gui() -> None:
    try:
        import tkinter as tk  # noqa: F401
        from tkinter import ttk  # noqa: F401
    except Exception as exc:  # pragma: no cover - platform dependent
        print(
            "Tkinter is not available. On Debian/Ubuntu install it with:\n"
            "  sudo apt-get install -y python3-tk\n"
            f"({exc})"
        )
        raise SystemExit(1)

    _silence_progress_bars()
    ui_theme.enable_high_dpi()
    try:
        with gui_instance_guard(data_dir()):
            _App().run()
    except AlreadyRunning as exc:
        from tkinter import messagebox
        messagebox.showinfo("已在运行", str(exc))


class _App(LinkDownloadUI, ManualQueueUI):
    # Tk publishes path edits; the asyncio thread publishes authorized settings.
    # Only immutable snapshots are exchanged under this lock, never file/network I/O.
    _default_settings_lock = threading.Lock()

    def __init__(self) -> None:
        import tkinter as tk
        from tkinter import messagebox, scrolledtext, simpledialog, ttk

        self.tk = tk
        self.ttk = ttk
        self.messagebox = messagebox
        self.simpledialog = simpledialog
        self.scrolledtext = scrolledtext

        self.loop = AsyncLoop()
        self.client = None
        self._client_lock = asyncio.Lock()
        self._client_starting_task = None
        self._client_starting_cleanup = False
        self._prompt_lock = asyncio.Lock()
        self.settings: Settings | None = None
        self._account_registry = AccountRegistry(data_dir())
        for registered in self._account_registry.accounts():
            account_identity.register(registered.id, registered.name)
        self._extra_runtimes = {}
        self._extra_futures = {}
        self._deleting_accounts: dict[str, _AccountDeletion] = {}
        self._account_cleanup_pending: set[str] = set()
        self._removed_account_ids: set[str] = set()
        self._miaomiao_opening = self._miaomiao_dialog = self._miaomiao_dialog_account = None
        self._login_dialog = None
        self._login_account_id = None
        self._default_login_future = None
        self._default_login_task = None
        self._view_account_id = "default"
        self._view_monitored = []
        self._default_dialog_rows = []
        self._default_status_text = "未登录"
        self._account_dialog_cache = {}
        self._account_dialog_fetches = set()
        self._log_store = DailyLogStore(data_dir() / "logs")
        self._run_log_records = deque(maxlen=5000)
        self._download_log_records = deque(maxlen=5000)
        self.log_queue: "queue.Queue[LogChunk]" = queue.Queue()
        self.download_queue: "queue.Queue[LogChunk]" = queue.Queue()
        self.progress_queue: "queue.Queue[tuple[str, str, int, int, str]]" = queue.Queue()
        self._progress_entries: dict[str, dict] = {}
        self._monitor_progress_states: dict[str, str] = {}
        self._log_popup = None
        self._log_popup_text = None
        self._download_popup = None
        self._download_popup_text = None

        self.root = tk.Tk()
        # Stay hidden while the theme measures controls and the UI is built.
        self.root.withdraw()
        self._ui = ui_theme.ensure_theme(self.root)
        self.simpledialog = ui_theme.ThemedDialogs(self.root)
        self.scrolledtext = ui_theme
        self.log_account_filter = tk.StringVar(value="全部账号")
        self._log_filter_options: dict[str, str | None] = {"全部账号": None}
        self.root.title("Telegram 下载器")
        self._restore_window_layout()
        self._app_icon = None
        try:
            icon = _icon_path()
            if icon is not None:
                self._app_icon = tk.PhotoImage(file=str(icon))
                self.root.iconphoto(True, self._app_icon)
        except Exception:
            pass

        env = read_env_values()
        self.creds_available = credentials_available()
        self.api_id_var = tk.StringVar(value=env["api_id"])
        self.api_hash_var = tk.StringVar(value=env["api_hash"])
        self.download_dir_var = tk.StringVar(value=env["download_dir"] or str(default_download_dir()))
        self.temp_download_dir_var = tk.StringVar(value=env["temp_download_dir"])
        self.proxy_host_var = tk.StringVar(value=env["proxy_host"])
        self.proxy_port_var = tk.StringVar(value=env["proxy_port"])
        self.proxy_username_var = tk.StringVar(value=env["proxy_username"])
        self.proxy_password_var = tk.StringVar(value=env["proxy_password"])
        self.realtime_extra_slots_var = tk.StringVar(value=env["realtime_extra_slots"])
        self.media_concurrency_var = tk.StringVar(value=env["media_concurrency"])
        self.media_retries_var = tk.StringVar(value=env["media_retries"])
        self.chunk_concurrency_var = tk.StringVar(value=env["chunk_concurrency"])
        self.media_speed_kib_var = tk.StringVar(value=env.get("media_speed_kib", "0"))
        self.monitor_auto_throttle_var = tk.BooleanVar(
            value=parse_monitor_auto_throttle(env.get("monitor_auto_throttle"))
        )
        # Editable form values are drafts. Only the Apply button publishes a
        # validated snapshot to the running monitor download worker.
        self._applied_media_settings = (
            int(env["media_concurrency"]),
            int(env["media_retries"]),
            int(env["chunk_concurrency"]),
            int(env.get("media_speed_kib", "0")),
        )
        self.status_var = tk.StringVar(value="未登录")
        self.manual_var = tk.StringVar()

        self.type_photo = tk.BooleanVar(value=True)
        self.type_video = tk.BooleanVar(value=True)
        self.type_anim = tk.BooleanVar(value=False)
        self.dl_limit = tk.StringVar()
        self._download_future = None
        self._manual_jobs = {}
        self._gallery_generation = 0
        self._link_jobs = {}
        self._download_task = None
        self._stop_download = threading.Event()
        self._closing = False
        self._monitor_cursor = 0
        self._load_default_monitors()
        self._slots = SlotCoordinator()
        self._realtime_ready = RealtimeDispatch()
        try:
            self._refresh_slot_plan()
        except (OSError, ValueError) as exc:
            self._log_startup(f"[实时监控] 名额配置无效，未启动实时监听：{exc}\n")
        self._monitor_next: dict[str, float] = {}
        self._monitor_totals: dict[str, dict[str, int]] = {}
        self._monitor_scan_future = None
        self._monitor_download_future = None
        self._monitor_worker_task = None
        self._monitor_scan_stop = threading.Event()
        self._scheduled_scan_gate = ScheduledScanGate()
        self._monitor_download_stop = threading.Event()
        self._monitor_slice_cursor = 0
        self._monitor_batch_used: dict[str, int] = {}
        self._monitor_scan_inflight = False
        self._monitor_active_transfers = 0
        self._monitor_total_transfers = 0
        self._monitor_live_concurrency = self._applied_media_settings[0]
        self._monitor_live_retries = self._applied_media_settings[1]
        self._monitor_live_chunks = self._applied_media_settings[2]
        self._monitor_live_speed_kib = self._applied_media_settings[3]
        self._monitor_live_auto_throttle = self.monitor_auto_throttle_var.get()
        self._monitor_live_throttle_settings = (
            self._monitor_live_auto_throttle, self._monitor_live_speed_kib,
        )
        self._monitor_throttle_publications: dict[str, tuple[bool, int]] = {}
        self._monitor_worker_retry_at = 0.0
        self._monitor_job = None
        self._monitor_active = False

        # gallery state
        self.g_limit = tk.StringVar(value="60")
        self.gallery_cells: list = []
        self._thumb_refs: list = []
        self._gallery_title = ""
        self._gallery_entity = None

        try:
            skip_previews = preview_policy.load(data_dir())
        except (OSError, ValueError) as exc:
            skip_previews = preview_policy.enabled()
            self._log_startup(f"[下载设置] 无法读取全局链接预览设置：{exc}\n")
        self.skip_link_previews_var = tk.BooleanVar(value=skip_previews)
        self.p_no_previews = tk.BooleanVar(value=False)
        self.p_catalog_only = tk.BooleanVar(value=False)
        self.p_no_bt = tk.BooleanVar(value=False)
        self.p_dry = tk.BooleanVar(value=False)
        self.p_limit = tk.StringVar()

        self._build_ui()
        self._refresh_tdln_controls(env)
        self._set_main_log_account_filter("default")
        # No trace_add on numeric inputs: intermediate text (e.g. 3 -> 30 ->
        # 3096) must never cause a live bandwidth change.

        self._stdout, self._stderr = sys.stdout, sys.stderr
        self._timestamp_formatter = TimestampedLines()
        self._download_timestamp_formatter = TimestampedLines()
        writer = _QueueWriter(self.log_queue, self._timestamp_formatter,
                              persist=self._log_store.write)
        sys.stdout = writer
        sys.stderr = writer
        self._telethon_diag_uninstall = install_telethon_diagnostics(self._log)
        self._log("[网络诊断] 已启用 Telethon FloodWait、连接恢复和分块停顿诊断\n")

        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self.root.after(100, self._drain_log)
        self.root.after(1000, self._refresh_main_account_status)
        self.root.after_idle(self._check_saved_sessions_at_startup)
        self._startup_cache_started = False
        self.root.bind("<Map>", self._on_startup_cache_map, add="+")
        ui_theme.repaint_after_restore(self.root)
        self.root.deiconify()

    # ---------- UI ----------
    def _load_default_monitors(self) -> None:
        try:
            self._monitored = load_channels()
            if migration_error := monitor_migration_error(data_dir()):
                self._log_startup(
                    f"[监控] 旧监控配置未迁移，原文件未删除，可修复后重启：{migration_error}\n"
                )
        except (ValueError, OSError) as exc:
            self._monitored = []
            self._log_startup(f"[监控] 配置读取失败：{exc}\n")

    def _slot_plan(self, account_id=None, *, rows=None, concurrency=None, extra_slots=None):
        registry = self._account_registry
        accounts = []
        extras = {}
        problems = {}
        for account in registry.accounts():
            selected = account.id == account_id
            stored = load_channels(registry.monitor_path(account.id))
            monitors = rows if selected and rows is not None else stored
            env = read_env_values(registry.env_path(account.id))
            editing_workers = selected and concurrency is not None
            try:
                saved_workers = int(env["media_concurrency"])
                if not 1 <= saved_workers <= 8:
                    raise ValueError
            except (TypeError, ValueError):
                saved_workers = None
                if not editing_workers:
                    problems[account.id, "workers"] = str(env["media_concurrency"])
            workers = concurrency if editing_workers else (saved_workers or Settings.media_concurrency)
            value = extra_slots if selected and extra_slots is not None else env.get("realtime_extra_slots", "3")
            try:
                extra = int(value)
                if not 0 <= extra <= 8:
                    raise ValueError
            except (TypeError, ValueError):
                if selected and extra_slots is not None:
                    raise ValueError("实时额外名额必须在 0–8 范围内。") from None
                # Keep this account's base slots and the other accounts' settings.
                extra = 0
                problems[account.id, "extra"] = str(value)
            extras[account.id] = extra
            if selected:
                def reserved(items):
                    return sum(r.get("enabled", True) and r.get("mode") == "realtime" for r in items)
                if editing_workers and saved_workers is None:
                    before = 0  # A repair must produce a valid layout.
                else:
                    before = max(0, reserved(stored) - (saved_workers or workers))
                after = max(0, reserved(monitors) - workers)
                if after > before:
                    raise ValueError(f"实时频道需要 {reserved(monitors)} 个固定名额，但账号 {account.id} 的文件并发是 {workers}。"
                                     "请先减少实时频道或手动调高并发；未保存更改。")
            accounts.append((account.id, workers, monitors))
        plan = make_plan(accounts, extras=extras, validate_all=False)
        previous = getattr(self, "_slot_setting_problems", {})
        for (key, field), value in problems.items():
            if previous.get((key, field)) != value:
                if field == "workers":
                    message = "[实时监控] 文件并发设置无效，名额分配暂用默认值。请在下载设置中改为 1–8。"
                else:
                    message = "[实时监控] 实时额外名额设置无效，已临时使用 0。请在下载设置中改为 0–8。"
                if hasattr(self, "_timestamp_formatter"):
                    self._log(message, owner_id=key)
                elif hasattr(self, "log_queue"):
                    self.log_queue.put(LogChunk(key, f"[账号:{account_identity.label(key)}] {message}\n"))
        self._slot_setting_problems = problems
        return plan

    def _refresh_slot_plan(self, plan=None) -> None:
        if not hasattr(self, "_slots"):
            self._slots = SlotCoordinator()
        self._slots.configure(self._slot_plan() if plan is None else plan)

    def _px(self, value: float) -> int:
        """Scale a size designed at 100 % display scaling (no-op before theming)."""
        theme = getattr(self, "_ui", None)
        return theme.px(value) if theme is not None else int(value)

    def _wrap_to_width(self, label, parent, *, margin: int = 0) -> None:
        """Let a long hint wrap with its container instead of a fixed pixel width."""
        def fit(event):
            width = max(self._px(120), event.width - margin)
            if str(label.cget("wraplength")) != str(width):
                label.configure(wraplength=width)
        parent.bind("<Configure>", fit, add="+")

    def _build_ui(self) -> None:
        tk, ttk = self.tk, self.ttk
        ui = self._ui = ui_theme.ensure_theme(self.root)
        p = ui.px

        # First-run credentials (only when the app has none yet).
        if not self.creds_available:
            setup = ttk.LabelFrame(self.root, text="首次设置（只需一次）：Telegram API",
                                   padding=(p(12), p(8)))
            self._setup_pack = {"fill": "x", "padx": p(12), "pady": (p(10), 0)}
            setup.pack(**self._setup_pack)
            msg = (
                "打开 https://my.telegram.org → API development tools，创建应用，"
                "把 api_id 和 api_hash 填到这里（只需一次，之后会记住）。"
            )
            hint = ttk.Label(setup, text=msg, style="Muted.TLabel")
            hint.grid(row=0, column=0, columnspan=5, sticky="w", pady=(0, p(8)))
            self._wrap_to_width(hint, setup, margin=p(24))
            ttk.Label(setup, text="api_id").grid(row=1, column=0, sticky="w")
            ttk.Entry(setup, textvariable=self.api_id_var, width=14).grid(
                row=1, column=1, sticky="w", padx=(p(8), p(16)))
            ttk.Label(setup, text="api_hash").grid(row=1, column=2, sticky="w")
            ttk.Entry(setup, textvariable=self.api_hash_var, width=36).grid(
                row=1, column=3, sticky="we", padx=(p(8), p(16)))
            ui_theme.primary_button(setup, "保存", command=self.on_save_creds).grid(row=1, column=4)
            setup.columnconfigure(3, weight=1)
            self._setup_frame = setup

        # Top bar: sidebar toggle, account and its status; account actions on the right.
        login = ttk.Frame(self.root, padding=(p(12), p(8)))
        self._login_frame = login
        login.pack(fill="x")
        self._sidebar_button = ttk.Button(
            login, style="Icon.TButton", cursor="hand2", command=self._toggle_sidebar,
            **({"image": ui.icons["sidebar_on"]} if ui.icons else {"text": "☰"}),
        )
        self._sidebar_button.pack(side="left", padx=(0, p(8)))
        self.main_account_choice = tk.StringVar()
        self._main_account_choices = {}
        self._main_account_selector = ttk.Combobox(
            login, textvariable=self.main_account_choice, state="readonly", width=24
        )
        self._main_account_selector.pack(side="left")
        self._main_account_selector.bind(
            "<<ComboboxSelected>>", lambda _event: self._switch_main_account()
        )
        self._refresh_main_account_choices()
        self.login_btn = ttk.Button(login, text="Telegram 登录", command=self.on_login,
                                    style="Accent.TButton")
        self.login_btn.pack(side="right")
        ttk.Button(login, text="账号设置", command=self._open_settings).pack(side="right", padx=p(8))
        self._account_status_label = ttk.Label(login, textvariable=self.status_var, foreground="#546174")
        self._account_status_label.pack(side="left", padx=p(12))
        ttk.Separator(self.root).pack(fill="x")

        # Status bar: download folder on the left, transfer summary on the right.
        if getattr(self, "progress_summary", None) is None:
            self.progress_summary = tk.StringVar(value="当前没有正在下载的文件")
        status = ttk.Frame(self.root, padding=(p(12), p(5)))
        status.pack(side="bottom", fill="x")
        ttk.Separator(self.root).pack(side="bottom", fill="x")
        lead = ttk.Label(status, text="下载到", style="Muted.TLabel")
        lead.grid(row=0, column=0, sticky="w")
        self._download_dir_display = tk.StringVar()
        path_label = ttk.Label(status, textvariable=self._download_dir_display)
        path_label.grid(row=0, column=1, sticky="w", padx=(p(6), p(4)))
        change = ui_theme.link_label(status, "更改", self._change_dir)
        change.grid(row=0, column=2, sticky="w", padx=p(4))
        opener = ui_theme.link_label(status, "打开文件夹", self._open_folder)
        opener.grid(row=0, column=3, sticky="w", padx=p(4))
        summary = ttk.Label(status, textvariable=self.progress_summary, style="Muted.TLabel")
        summary.grid(row=0, column=5, sticky="e")
        status.columnconfigure(4, weight=1)

        def fit_download_dir(*_):
            if not status.winfo_exists():
                return
            used = sum(widget.winfo_reqwidth() for widget in (lead, change, opener, summary))
            available = status.winfo_width() - used - p(24) - p(10) - p(16) - p(24)
            full = self.download_dir_var.get()
            self._download_dir_display.set(
                ui_theme.elide_middle(full, ui.fonts["base"], max(p(80), available))
                if status.winfo_width() > 1 else full
            )

        self.download_dir_var.trace_add("write", fit_download_dir)
        self.progress_summary.trace_add("write", fit_download_dir)
        status.bind("<Configure>", fit_download_dir, add="+")
        fit_download_dir()

        # Body: collapsible channel sidebar | features above, progress/logs below.
        self.body_split = ttk.Panedwindow(self.root, orient="horizontal")
        self.body_split.pack(fill="both", expand=True, padx=p(10), pady=p(10))
        sidebar = self._sidebar = ttk.Frame(self.body_split, padding=(0, 0, p(4), 0))
        self.main_split = ttk.Panedwindow(self.body_split, orient="vertical")
        visible, width = load_sidebar_state()
        self._sidebar_visible = True
        self._sidebar_width = p(width or 280)
        self.body_split.add(sidebar, weight=0)
        self.body_split.add(self.main_split, weight=1)
        self._build_channel_sidebar(sidebar)
        self.root.bind("<Control-b>", self._toggle_sidebar, add="+")
        self.root.bind("<Control-B>", self._toggle_sidebar, add="+")

        main_panel = ttk.Frame(self.main_split)
        log_panel = ttk.Frame(self.main_split)
        self.main_split.add(main_panel, weight=1)
        self.main_split.add(log_panel, weight=1)

        nb = self.feature_tabs = ttk.Notebook(main_panel)
        nb.pack(fill="both", expand=True)
        pages = [
            self._add_feature_page(nb, title, builder)
            for title, builder in (
                ("浏览媒体", self._build_gallery_tab),
                ("批量下载", self._build_download_tab),
                ("多频道监控", self._build_monitor_tab),
                ("按链接下载", self._build_link_tab),
                ("下载设置", self._build_download_settings_tab),
                ("高级解析", self._build_parse_tab),
            )
        ]
        self._install_bot_page(nb)
        nb.select(pages[2][0])

        # Progress and both logs share one notebook; its tools sit on the tab row.
        self.log_tabs = ttk.Notebook(log_panel)
        self.log_tabs.pack(fill="both", expand=True, pady=(p(6), 0))
        progress_frame = self._build_progress_panel(self.log_tabs)
        self._progress_tab = progress_frame
        self.log_tabs.add(progress_frame, text="下载进度")
        runtime_tab = ttk.Frame(self.log_tabs, padding=p(8))
        downloads_tab = ttk.Frame(self.log_tabs, padding=p(8))
        self._runtime_tab, self._downloads_tab = runtime_tab, downloads_tab
        self.log_tabs.add(runtime_tab, text="运行日志")
        self.log_tabs.add(downloads_tab, text="下载记录")
        self.log = self.scrolledtext.ScrolledText(runtime_tab, height=10, wrap="word", state="disabled")
        self.log.pack(fill="both", expand=True)
        self.download_log = self.scrolledtext.ScrolledText(downloads_tab, height=10, wrap="word",
                                                           state="disabled")
        self.download_log.pack(fill="both", expand=True)
        self.log_tabs.select(runtime_tab)

        toolbar = ttk.Frame(log_panel)
        self._log_filter_selector = ttk.Combobox(
            toolbar, textvariable=self.log_account_filter, state="readonly", width=14
        )
        self._log_filter_selector.pack(side="left")
        self._log_filter_selector.bind(
            "<<ComboboxSelected>>", lambda _event: self._refresh_log_views()
        )
        ttk.Button(toolbar, text="放大查看", command=self._open_active_log_window).pack(
            side="left", padx=(p(6), 0))
        ttk.Button(toolbar, text="跳转最新", command=self._jump_to_latest_log).pack(
            side="left", padx=(p(6), 0))
        self._refresh_log_accounts()

        tools_layout = [None]

        def place_log_tools(_event=None):
            # Share the tab row while it fits; otherwise move the notebook down.
            if not log_panel.winfo_exists():
                return
            if self._active_log_widget() is None:
                # Progress follows the main account, not the log filter.
                toolbar.place_forget()
                tools_layout[0] = None
                self.log_tabs.pack_configure(pady=(p(6), 0))
                return
            font = ui.fonts["base"]
            tabs_width = sum(font.measure(self.log_tabs.tab(tab, "text")) + p(30)
                             for tab in self.log_tabs.tabs())
            fits = log_panel.winfo_width() - toolbar.winfo_reqwidth() - p(12) >= tabs_width
            tools, tab = toolbar.winfo_reqheight(), self._log_tab_height()
            if fits:
                top = max(p(6), (tools - tab + 1) // 2)
                tools_y = max(0, top + (tab - tools) // 2)
            else:
                top, tools_y = tools + p(6), 0
            if tools_layout[0] != (top, tools_y):
                tools_layout[0] = (top, tools_y)
                self.log_tabs.pack_configure(pady=(top, 0))
                toolbar.place(relx=1.0, y=tools_y, anchor="ne")

        log_panel.bind("<Configure>", place_log_tools, add="+")
        self.log_tabs.bind("<<NotebookTabChanged>>", place_log_tools, add="+")
        self._place_log_tools = place_log_tools

        automatic_split = True
        layout_pending = False
        outside_bot_sash = None
        bot_layout_key = None
        bot_manual_sash = None
        dragging_bot_sash = False

        def apply_split_layout():
            nonlocal layout_pending, outside_bot_sash, bot_layout_key
            layout_pending = False
            if not self.main_split.winfo_exists():
                return
            dialog = getattr(self, "_miaomiao_dialog", None)
            if nb.select() == str(self._bot_page):
                # During account changes the old dialog may be destroyed
                # while Tk is constructing the new one. Keep the Bot split
                # until that window maps instead of restoring another tab's.
                if (dragging_bot_sash or dialog is None or not dialog.window.winfo_exists()
                        or not dialog.window.winfo_viewable()):
                    return
                height = self.main_split.winfo_height()
                current = self.main_split.sashpos(0)
                layout_key = (height, self.log_tabs.select())
                first_fit = outside_bot_sash is None or layout_key != bot_layout_key
                if outside_bot_sash is None:
                    outside_bot_sash = current
                bot_layout_key = layout_key
                lower = self._bot_log_minimum(progress_frame)
                overhead = max(self._log_tab_height(), main_panel.winfo_height()
                               - dialog.window.winfo_height())
                minimum, preferred = dialog.embedded_height_bounds()
                wanted = (bot_manual_sash if bot_manual_sash is not None else
                          preferred + overhead) if first_fit else current
                position = self._bot_split_position(height, wanted, minimum + overhead, lower)
                if position != current:
                    self.main_split.sashpos(0, position)
                return
            if outside_bot_sash is not None:
                if not automatic_split:
                    self.main_split.sashpos(0, outside_bot_sash)
                outside_bot_sash = bot_layout_key = None
            if automatic_split:
                main_height = max(content.winfo_reqheight() for _page, content in pages)
                main_height += max(0, nb.winfo_reqheight()
                                   - max(page.winfo_reqheight() for page, _content in pages))
                self._fit_log_split(main_height, log_panel.winfo_reqheight())
            self._reserve_log_space(progress_frame, toolbar)

        def queue_split_layout(_event=None):
            nonlocal layout_pending
            if not layout_pending:
                layout_pending = True
                self.root.after_idle(apply_split_layout)

        def preserve_user_split(event):
            nonlocal automatic_split, dragging_bot_sash
            if str(self.main_split.identify(event.x, event.y)) != "":
                if nb.select() == str(self._bot_page):
                    dragging_bot_sash = True
                else:
                    automatic_split = False

        def finish_bot_drag(_event):
            nonlocal dragging_bot_sash, bot_manual_sash
            if dragging_bot_sash:
                dragging_bot_sash = False
                bot_manual_sash = self.main_split.sashpos(0)
                queue_split_layout()

        def bot_page_changed(_event):
            if nb.select() == str(self._bot_page) or outside_bot_sash is not None:
                queue_split_layout()

        def bot_download_tab_changed(_event):
            if nb.select() == str(self._bot_page):
                queue_split_layout()

        # The Bot page gets a local floor, without replacing the ordinary
        # tabs' automatic or user-selected split.
        self._queue_bot_layout = queue_split_layout
        self.main_split.bind("<Configure>", queue_split_layout, add="+")
        self.main_split.bind("<ButtonPress-1>", preserve_user_split, add="+")
        self.main_split.bind("<ButtonRelease-1>", finish_bot_drag, add="+")
        nb.bind("<<NotebookTabChanged>>", bot_page_changed, add="+")
        self.log_tabs.bind("<<NotebookTabChanged>>", bot_download_tab_changed, add="+")
        queue_split_layout()

        def fit_sidebar(_event=None):
            # Never let the list squeeze the feature tabs; give back the
            # preferred width once the window is wide enough again.
            if not self._sidebar_visible or self.body_split.winfo_width() <= 1:
                return
            font = ui.fonts["base"]
            needed = sum(font.measure(nb.tab(tab, "text")) + p(30) for tab in nb.tabs()) + p(16)
            target = max(p(160), min(self._sidebar_width, self.body_split.winfo_width() - needed))
            if abs(self.body_split.sashpos(0) - target) > 1:
                self.body_split.sashpos(0, target)

        def remember_sidebar_width(_event=None):
            if self._sidebar_visible:
                self._sidebar_width = max(p(160), self.body_split.sashpos(0))

        self.body_split.bind("<Configure>", fit_sidebar, add="+")
        self.body_split.bind("<ButtonRelease-1>", remember_sidebar_width, add="+")
        self._fit_sidebar = fit_sidebar
        # Do not rely on a first Configure: the window may start minimized.
        if not visible:
            self._set_sidebar_visible(False)

    def _log_tab_height(self) -> int:
        ui = getattr(self, "_ui", None)
        if ui is None:
            return 0
        return ui.fonts["base"].metrics("linespace") + 2 * self._px(5) + 2

    def _build_channel_sidebar(self, sidebar) -> None:
        tk, ttk = self.tk, self.ttk
        p = self._px
        self._dialog_rows: list[tuple[str, str, str, str]] = []
        self.dialog_search_var = tk.StringVar()
        search_row = ttk.Frame(sidebar)
        search_row.pack(side="top", fill="x", pady=(0, p(8)))
        search = ttk.Entry(search_row, textvariable=self.dialog_search_var)
        search.pack(side="left", fill="x", expand=True)
        ui_theme.Placeholder(search, "搜索群组 / 频道", self.dialog_search_var, clear_button=True)
        self.dialog_search_count = tk.StringVar(value="")
        ttk.Label(search_row, textvariable=self.dialog_search_count, style="Muted.TLabel").pack(
            side="left", padx=(p(8), 0))
        self.dialog_search_var.trace_add("write", lambda *_: self._filter_dialog_tree())

        manual_row = ttk.Frame(sidebar)
        manual_row.pack(side="bottom", fill="x", pady=(p(8), 0))
        manual = ttk.Entry(manual_row, textvariable=self.manual_var)
        manual.pack(side="left", fill="x", expand=True)
        ui_theme.Placeholder(manual, "或输入 ID / @用户名 / 链接", self.manual_var, clear_button=True)
        self.refresh_btn = ttk.Button(manual_row, text="刷新", command=self.on_list)
        self.refresh_btn.pack(side="left", padx=(p(8), 0))

        def make_tree(parent):
            tree = ttk.Treeview(parent, columns=("id", "kind", "name"), displaycolumns=("name", "kind"),
                                show="headings", height=10, selectmode="browse")
            tree.heading("id", text="ID", anchor="w")
            tree.heading("kind", text="类型", anchor="w")
            tree.heading("name", text="名称", anchor="w")
            tree.column("id", width=p(120), anchor="w")
            tree.column("name", width=p(200), minwidth=p(80), anchor="w", stretch=True)
            tree.column("kind", width=p(64), minwidth=p(48), anchor="w", stretch=False)
            return tree

        tree_box, self.tree = ui_theme.scrolled(sidebar, make_tree)
        tree_box.pack(side="top", fill="both", expand=True)
        self._tree_empty_hint = ttk.Label(self.tree, style="Placeholder.TLabel", justify="center")
        self.tree.bind("<<TreeviewSelect>>", self._sidebar_selection_changed)
        self.manual_var.trace_add("write", self._manual_target_changed)
        self._update_tree_empty_hint(0, 0)

    def _manual_target_changed(self, *_):
        # Typing a new destination must not leave the old channel highlighted.
        selected = self.tree.selection()
        if self.manual_var.get().strip() and selected:
            self.tree.selection_remove(selected)
        self._gallery_target_changed()

    def _sidebar_selection_changed(self, _event=None):
        # Deselecting (also during filter/reload) is not a new target.
        if self.tree.selection() and self.manual_var.get():
            self.manual_var.set("")  # The trace also invalidates any stale gallery.
        else:
            self._gallery_target_changed()

    def _update_tree_empty_hint(self, total: int, shown: int) -> None:
        hint = getattr(self, "_tree_empty_hint", None)
        if hint is None:
            return
        if shown:
            hint.place_forget()
            return
        hint.configure(text="没有匹配的群组 / 频道" if total else "登录后会自动列出\n你的群组和频道")
        hint.place(relx=0.5, rely=0.45, anchor="center")

    def _toggle_sidebar(self, _event=None):
        if getattr(self, "_sidebar", None) is not None:
            self._set_sidebar_visible(not self._sidebar_visible)
        return "break"

    def _set_sidebar_visible(self, visible: bool) -> None:
        if visible == self._sidebar_visible:
            return
        split = self.body_split
        if visible:
            split.insert(0, self._sidebar, weight=0)
            self.root.update_idletasks()
            split.sashpos(0, self._sidebar_width)
        else:
            split.forget(self._sidebar)
        self._sidebar_visible = visible
        fit = getattr(self, "_fit_sidebar", None)
        if visible and fit is not None:
            fit()
        icons = getattr(self._ui, "icons", None)
        if icons:
            self._sidebar_button.configure(image=icons["sidebar_on" if visible else "sidebar_off"])
        # A hidden list means the selected channel is invisible; do not act on it.
        add_button = getattr(self, "_monitor_add_button", None)
        if add_button is not None:
            add_button.state(("!disabled",) if visible else ("disabled",))
        hint = getattr(self, "_monitor_add_hint", None)
        if hint is not None:
            if visible:
                hint.pack_forget()
            else:
                hint.pack(side="left", padx=(self._px(12), 0))

    def _sidebar_layout(self) -> tuple[bool, int] | None:
        split = getattr(self, "body_split", None)
        ui = getattr(self, "_ui", None)
        if split is None or ui is None:
            return None
        return self._sidebar_visible, min(2000, max(120, round(self._sidebar_width / ui.scale)))

    def _channel_list_hidden(self) -> bool:
        """Explain instead of acting on a channel the user cannot see."""
        if getattr(self, "_sidebar_visible", True):
            return False
        self.messagebox.showinfo(
            "频道列表已收起",
            "频道列表收起时看不到选中的是哪个频道。\n请先展开左侧列表（Ctrl+B）再操作。",
        )
        return True

    def _add_feature_page(self, notebook, title, builder):
        ttk = self.ttk
        page = ttk.Frame(notebook)
        canvas = self.tk.Canvas(page, highlightthickness=0, borderwidth=0, height=1,
                                background=ui_theme.BG)
        content = builder(canvas)
        content.configure(padding=(self._px(12), self._px(10)))
        window = canvas.create_window((0, 0), window=content, anchor="nw")
        scrollbar = ttk.Scrollbar(page, orient="vertical", command=canvas.yview)
        canvas.pack(side="left", fill="both", expand=True)
        canvas.configure(yscrollcommand=ui_theme.auto_hide(
            scrollbar, lambda: scrollbar.pack(side="right", fill="y", before=canvas)))
        notebook.add(page, text=title)

        layout_pending = False

        def sync_content():
            nonlocal layout_pending
            layout_pending = False
            height = content.winfo_reqheight()
            viewport = canvas.winfo_height()
            if int(canvas.cget("height")) != height:
                canvas.configure(height=height)
            # Zero lets Tk track the frame's natural height while it overflows.
            # Pinning the old request prevents a Configure event when a wider
            # page rewraps its labels and needs fewer lines.
            target = viewport if height < viewport else 0
            if int(canvas.itemcget(window, "height")) != target:
                canvas.itemconfigure(window, height=target)
            canvas.configure(scrollregion=(0, 0, canvas.winfo_width(), height))
            # A resized Tk canvas can retain its old origin after the last
            # wrapped line goes away. Never reset a still-scrollable page.
            if height <= viewport and canvas.canvasy(0) != 0:
                canvas.yview_moveto(0)

        def update_content(_event):
            nonlocal layout_pending
            # Let wrapping and geometry requests settle before measuring;
            # coalesce the canvas and embedded frame's Configure events.
            if not layout_pending:
                layout_pending = True
                canvas.after_idle(sync_content)

        def fit_width(event):
            # Remeasure at the new width before stretching a fitting page.
            canvas.itemconfigure(window, width=event.width, height=0)
            update_content(event)

        def ensure_focused_control_visible(event):
            child = event.widget
            # Tk also delivers FocusIn to ancestors along the focus path.
            # Treating the whole content frame as the target scrolled it to
            # the bottom even when the clicked control was already visible.
            if child in (page, canvas, content) or str(self.root.tk.call("focus")) != str(child):
                return
            y = 0
            while child is not content:
                if child is page or not getattr(child, "master", None):
                    return
                y += child.winfo_y()
                child = child.master
            top = canvas.canvasy(0)
            bottom = top + canvas.winfo_height()
            widget_height = event.widget.winfo_height()
            if y < top:
                canvas.yview_moveto(y / max(1, content.winfo_reqheight()))
            elif y + widget_height > bottom:
                canvas.yview_moveto(
                    (y + widget_height - canvas.winfo_height()) / max(1, content.winfo_reqheight())
                )

        canvas.bind("<Configure>", fit_width, add="+")
        content.bind("<Configure>", update_content, add="+")
        # Use the containing toplevel's FocusIn bindtag so keyboard traversal
        # reveals settings even when the tab's vertical scrollbar is needed.
        # The single main window owns these pages for their entire lifetime.
        self.root.bind("<FocusIn>", ensure_focused_control_visible, add="+")
        return page, content

    def _build_progress_panel(self, parent):
        ttk = self.ttk
        p = self._px
        frame = ttk.Frame(parent, padding=p(8))
        if getattr(self, "progress_summary", None) is None:
            self.progress_summary = self.tk.StringVar(value="当前没有正在下载的文件")
        controls = ttk.Frame(frame)
        controls.pack(side="bottom", fill="x", pady=(p(8), 0))
        self._build_progress_actions(controls)
        ttk.Button(controls, text="下载待办…", command=self._open_manual_queue).pack(
            side="left", padx=(p(6), 0))
        ttk.Label(controls, text="当前账号 · 选中监控文件后操作", style="Muted.TLabel").pack(
            side="left", padx=(p(12), 0))
        table = ttk.Frame(frame)
        table.pack(side="top", fill="both", expand=True)
        self.progress_tree = self._build_progress_table(table)
        scroll = ttk.Scrollbar(table, orient="vertical", command=self.progress_tree.yview)
        self.progress_tree.configure(yscrollcommand=ui_theme.auto_hide(
            scroll, lambda: scroll.pack(side="right", fill="y", before=self.progress_tree)))
        self.progress_tree.pack(side="left", fill="both", expand=True)
        self.progress_tree.bind("<<TreeviewSelect>>", self._refresh_progress_actions)
        return frame

    def _build_progress_table(self, parent):
        cols = ("file", "progress", "speed", "status")
        # The tree column shows a drawn progress bar and the file label; the
        # hidden "file" value keeps the row data complete for callers.
        tree = self.ttk.Treeview(parent, columns=cols, displaycolumns=cols[1:], show="tree headings",
                                 height=3, selectmode="browse")
        for column, title, width in (
            ("#0", "群组 / 文件", 330),
            ("file", "群组 / 文件", 270),
            ("progress", "下载进度", 190),
            ("speed", "速度", 100),
            ("status", "状态", 100),
        ):
            tree.heading(column, text=title, anchor="w")
            # Tk redistributes a dragged divider's width into stretchable columns on its right.
            tree.column(column, width=self._px(width), stretch=True)
        return tree

    def _build_progress_actions(self, parent):
        self._progress_actions = {}
        for index, (title, action) in enumerate((("暂停此文件", "paused"), ("继续此文件", "resume"),
                                                 ("取消此文件", "cancelled"))):
            button = self.ttk.Button(
                parent, text=title, state="disabled",
                command=lambda op=action: self._control_monitor_file(op),
            )
            button.pack(side="left", padx=(self._px(6) if index else 0, 0))
            self._progress_actions[action] = button

    def _refresh_progress_actions(self, _event=None):
        buttons = getattr(self, "_progress_actions", None)
        if not buttons:
            return
        allowed = set()
        selected = self.progress_tree.selection()
        if len(selected) == 1 and not getattr(self, "_closing", False):
            row = selected[0]
            owner, key = self._monitor_file_key(row)
            entry = self._progress_entries.get(row)
            if key is not None and entry is not None and owner == self._selected_view_account():
                tasks = self._slots.file_tasks
                held = getattr(self, "_manual_file_status", {}).get(key)
                if held:
                    if not tasks.running(key):
                        allowed.add("resume")
                        if held == "paused":
                            allowed.add("cancelled")
                elif entry["status"] not in _TERMINAL_PROGRESS and tasks.running(key, owner):
                    allowed.update(("paused", "cancelled"))
        for action, button in buttons.items():
            button.state(("!disabled" if action in allowed else "disabled",))

    def _reserve_log_space(self, progress_frame, toolbar) -> None:
        if not self.main_split.winfo_exists():
            return
        # Progress and logs are tabs of one notebook: keep the tab row plus the
        # progress tab (three rows and its actions) visible.
        reserve = progress_frame.winfo_reqheight() + toolbar.winfo_reqheight() + self._px(12)
        maximum = max(1, self.main_split.winfo_height() - reserve)
        if self.main_split.sashpos(0) > maximum:
            self.main_split.sashpos(0, maximum)

    def _bot_log_minimum(self, progress_frame):
        """Reserve the selected lower page, not the controls of two pages."""
        padding = self.log_tabs.pack_info().get("pady", 0)
        parts = self.root.tk.splitlist(str(padding)) if not isinstance(padding, (tuple, list)) else padding
        vertical = sum(self.root.winfo_pixels(value) for value in parts)
        if len(parts) == 1:
            vertical *= 2
        # The pack padding includes the extra tool line if it cannot
        # share the tabs. Prefer measured themed borders/chrome once mapped.
        tabs = self._log_tab_height() + vertical + self._px(8)

        def mapped_overhead(widget):
            if not widget.winfo_viewable() or widget.winfo_height() <= 1:
                return 0
            pane_height = self.log_tabs.master.winfo_height()
            sash_space = max(0, self.main_split.winfo_height()
                             - self.main_split.sashpos(0) - pane_height)
            return max(0, pane_height - widget.winfo_height()) + sash_space

        log = self._active_log_widget()
        if log is not None:
            text_line = self._ui.fonts["base"].metrics("linespace")
            return max(tabs + self._px(24), mapped_overhead(log)) + 2 * text_line
        tree = self.progress_tree
        style = self.ttk.Style(self.root)
        tree_style = tree.cget("style") or "Treeview"
        row = tree.winfo_pixels(style.lookup(tree_style, "rowheight") or self._px(28))
        extra_rows = max(0, int(tree.cget("height")) - 1)
        row_and_heading = tree.winfo_reqheight() - extra_rows * row
        rows = tree.get_children()
        if rows:
            box = tree.bbox(rows[0])
            if box:
                row_and_heading = max(row_and_heading, box[1] + box[3])
        frame_chrome = tabs + max(0, progress_frame.winfo_reqheight() - tree.winfo_reqheight())
        return max(frame_chrome, mapped_overhead(tree)) + row_and_heading

    @staticmethod
    def _bot_split_position(height, wanted, minimum, lower):
        return min(max(1, height - lower), max(minimum, wanted))

    @staticmethod
    def _initial_split_position(
        height: int, main_height: int | None = None, log_height: int | None = None,
    ) -> int:
        """Aim for the requested log height without crowding out the main panel."""
        last = max(180, height - 220)
        if main_height is None or log_height is None:
            return max(180, min(int(height * 0.52), last))
        return max(180, min(last, max(main_height, height - log_height - 5)))

    def _fit_log_split(self, main_height, log_height) -> None:
        height = self.main_split.winfo_height()
        if height > 1:
            self.main_split.sashpos(0, self._initial_split_position(height, main_height, log_height))

    def _active_log_widget(self):
        tab = self.log_tabs.select()
        if tab == str(self._runtime_tab):
            return self.log
        if tab == str(self._downloads_tab):
            return self.download_log
        return None

    def _jump_to_latest_log(self):
        log = self._active_log_widget()
        if log is not None:
            log.see("end")

    def _open_active_log_window(self):
        log = self._active_log_widget()
        if log is self.download_log:
            self._open_download_window()
        elif log is self.log:
            self._open_log_window()

    def _build_monitor_toggle(self, actions):
        # Reserve the largest themed size before mapping the row. This also
        # covers the longer disabled label without guessing a DPI or font.
        button = self.ttk.Button(actions, command=self._monitor_start_stop, **_MONITOR_IDLE)
        probes = [self.ttk.Button(actions, **state) for state in (_MONITOR_RUNNING, _MONITOR_DRAINING)]
        try:
            actions.columnconfigure(1, minsize=max(w.winfo_reqwidth() for w in (button, *probes)))
            actions.rowconfigure(0, minsize=max(w.winfo_reqheight() for w in (button, *probes)))
        finally:
            for probe in probes:
                probe.destroy()
        button.grid(row=0, column=1, sticky="nsew")
        return button

    def _build_monitor_tab(self, parent=None):
        tk, ttk = self.tk, self.ttk
        p = self._px
        frame = ttk.Frame(self.root if parent is None else parent)
        # The add/edit form lives in a dialog; its values stay on the app so
        # selection changes and account switches keep working as before.
        self.monitor_minutes_var = tk.StringVar(value="15")
        self.monitor_priority_var = tk.StringVar(value="0")
        self.monitor_batch_var = tk.StringVar(value="100")
        self.monitor_direction_var = tk.StringVar(value="从新到旧")
        self.monitor_mode_var = tk.StringVar(value=MONITOR_MODE_LABELS[SCHEDULED])
        self.monitor_comments = tk.BooleanVar(value=False)
        self.monitor_type_photo = tk.BooleanVar(value=True)
        self.monitor_type_video = tk.BooleanVar(value=True)
        self.monitor_type_anim = tk.BooleanVar(value=False)

        actions = ttk.Frame(frame)
        actions.pack(side="top", fill="x", pady=(0, p(8)))
        actions.columnconfigure(2, weight=1)
        ttk.Label(actions, text="当前账号", style="Muted.TLabel").grid(row=0, column=0, padx=(0, p(8)))
        self.monitor_button = self._build_monitor_toggle(actions)
        # Keep cancellation on the far side of the fixed-size monitor toggle.
        # It always asks for confirmation (default "No") before interrupting.
        ttk.Button(actions, text="取消本账号下载…", command=self._confirm_cancel_current_download).grid(
            row=0, column=2, sticky="e", padx=p(8))
        ttk.Button(actions, text="重试列表…", command=self._open_stopped_downloads).grid(
            row=0, column=3, sticky="e")

        notes = ttk.Label(
            frame, style="Muted.TLabel",
            text="停止监控后不再开始新任务，正在下载的文件会下完。"
                 "实时频道有新消息就下载，断线后自动补下；每个实时频道固定占 1 个下载名额。",
        )
        notes.pack(side="bottom", fill="x", pady=(p(8), 0))
        self._wrap_to_width(notes, frame, margin=p(24))
        edit = ttk.Frame(frame)
        edit.pack(side="bottom", fill="x", pady=(p(8), 0))
        self._monitor_add_button = ttk.Button(edit, text="添加当前频道…",
                                              command=lambda: self._open_monitor_dialog(editing=False))
        self._monitor_add_button.pack(side="left")
        self._monitor_edit_button = ttk.Button(
            edit, text="编辑所选…", command=lambda: self._open_monitor_dialog(editing=True))
        self._monitor_toggle_button = ttk.Button(edit, text="暂停此频道", command=self._monitor_toggle)
        self._monitor_remove_button = ttk.Button(edit, text="移除监控", command=self._monitor_remove)
        self._monitor_row_buttons = (
            self._monitor_edit_button, self._monitor_toggle_button, self._monitor_remove_button)
        for button in self._monitor_row_buttons:
            button.state(("disabled",))
            button.pack(side="left", padx=(p(8), 0))
        self._monitor_add_hint = ttk.Label(edit, text="展开左侧频道列表后才能添加",
                                           style="Muted.TLabel")

        columns = ("name", "target", "types", "minutes", "priority", "batch_size", "direction",
                   "enabled", "next", "mode")
        table = ttk.Frame(frame)
        table.pack(side="top", fill="both", expand=True)
        self.monitor_tree = ttk.Treeview(
            table, columns=columns, show="headings", height=5, selectmode="browse",
            displaycolumns=("name", "enabled", "next", "mode", "types", "minutes", "direction"),
        )
        monitor_scroll = ttk.Scrollbar(table, orient="vertical", command=self.monitor_tree.yview)
        monitor_horizontal = ttk.Scrollbar(table, orient="horizontal",
                                           command=self.monitor_tree.xview)
        table.columnconfigure(0, weight=1)
        table.rowconfigure(0, weight=1)
        self.monitor_tree.configure(
            yscrollcommand=ui_theme.auto_hide(
                monitor_scroll, lambda: monitor_scroll.grid(row=0, column=1, sticky="ns"),
                monitor_scroll.grid_remove),
            xscrollcommand=ui_theme.auto_hide(
                monitor_horizontal, lambda: monitor_horizontal.grid(row=1, column=0, sticky="ew"),
                monitor_horizontal.grid_remove),
        )
        for column, label, width, stretch in (
            ("name", "群组 / 频道", 190, True),
            ("target", "频道 ID / 用户名", 150, False),
            ("types", "下载类型", 120, False),
            ("minutes", "间隔(分)", 64, False),
            ("priority", "优先级", 60, False),
            ("batch_size", "每轮数量", 72, False),
            ("direction", "方向", 60, False),
            ("enabled", "状态", 60, False),
            ("next", "下次扫描", 122, False),
            ("mode", "方式", 72, False),
        ):
            self.monitor_tree.heading(column, text=label, anchor="w")
            self.monitor_tree.column(column, width=p(width),
                                     minwidth=p(140 if stretch else min(width, 60)),
                                     anchor="w", stretch=stretch)
        self.monitor_tree.grid(row=0, column=0, sticky="nsew")
        self.monitor_tree.bind("<<TreeviewSelect>>", self._monitor_selection_changed)
        self.monitor_tree.bind("<Double-1>", lambda event: (
            self._open_monitor_dialog(editing=True)
            if self.monitor_tree.identify_region(event.x, event.y) == "cell" else None))
        self._monitor_refresh()
        return frame

    def _monitor_target_index(self, rows: list[dict], target: str) -> int | None:
        """Match a saved target or its aliases in this account's local dialog cache."""
        from telethon import utils
        from telethon.tl.types import PeerChannel
        from tgdl.account_view import joined_channel_peer

        def key(raw):
            username, invite = utils.parse_username(raw)
            return f"@{username}" if username and not invite else raw

        for index, item in enumerate(rows):
            if item["target"] == target:
                return index
        candidates = {key(target)}
        dialogs = getattr(self, "_dialog_rows", ())
        try:
            peer = joined_channel_peer(dialogs, target)
        except ValueError:
            # The dialog list can still be loading. A Telegram-marked channel ID
            # identifies a saved peer, but an unmarked number or a chat ID cannot.
            peer = None
            try:
                marked_id = int(target)
            except ValueError:
                pass
            else:
                canonical, kind = utils.resolve_id(marked_id)
                if str(marked_id) == target and kind is PeerChannel and canonical > 0:
                    peer = canonical
        else:
            marked = str(utils.get_peer_id(PeerChannel(peer)))
            candidates.update((marked, str(peer)))
            candidates.update(f"@{name.casefold()}" for mid, _, _, name in dialogs
                              if mid == marked and name)
        for index, item in enumerate(rows):
            if peer is not None and item.get("peer_id"):
                if item["peer_id"] == peer:
                    return index
            elif key(item["target"]) in candidates:
                return index
        return None

    def _open_monitor_dialog(self, *, editing: bool):
        """Add the selected channel, or edit the selected monitor row, in a dialog."""
        tk, ttk = self.tk, self.ttk
        p = self._px
        account_id = self._selected_view_account()
        if not editing:
            if self._channel_list_hidden():
                return None
            target = self._selected_target()
            if not target:
                self.messagebox.showwarning("监控", "请先选择或输入频道")
                return None
            index = self._monitor_target_index(self._visible_monitors(), target)
            if index is not None:
                # Tree iids are storage indices, not the displayed priority ranks.
                self.monitor_tree.selection_set(str(index))
                self.monitor_tree.focus(str(index))
                self.monitor_tree.see(str(index))
                editing = True
        if editing:
            item = self._selected_monitor()
            if item is None:
                self.messagebox.showwarning("监控", "请先在监控列表中选一个频道")
                return None
            self._monitor_selection_changed()
            target = item["target"]
            opened_row = dict(item)
            title, subtitle = item.get("name") or "（待获取）", target
        else:
            title, subtitle = target, "手动输入"
            selected = self.tree.selection()
            if selected:
                values = self.tree.item(selected[0], "values")
                if values and str(values[0]) == target and len(values) > 2:
                    title, subtitle = str(values[2]), f"列表所选 · {target}"
        variables = (self.monitor_minutes_var, self.monitor_priority_var, self.monitor_batch_var,
                     self.monitor_direction_var, self.monitor_mode_var, self.monitor_comments,
                     self.monitor_type_photo, self.monitor_type_video, self.monitor_type_anim)
        saved_values = [variable.get() for variable in variables]

        win = tk.Toplevel(self.root)
        win.withdraw()
        win.title("编辑监控频道" if editing else "添加监控频道")
        win.transient(self.root)
        win.resizable(False, False)
        body = ui_theme.dialog_frame(win)
        ttk.Label(body, text=title, style="Section.TLabel").grid(row=0, column=0, columnspan=4,
                                                                 sticky="w")
        ttk.Label(body, text=subtitle, style="Muted.TLabel").grid(
            row=1, column=0, columnspan=4, sticky="w", pady=(0, p(12)))

        def field(row, column, label, widget):
            ttk.Label(body, text=label).grid(row=row, column=column, sticky="w", pady=p(5))
            widget.grid(row=row, column=column + 1, sticky="w", padx=(p(10), p(24)), pady=p(5))

        mode = ttk.Combobox(body, textvariable=self.monitor_mode_var, state="readonly", width=10,
                            values=tuple(MONITOR_MODE_LABELS.values()))
        field(2, 0, "监控方式", mode)
        direction = ttk.Combobox(body, textvariable=self.monitor_direction_var, state="readonly",
                                 width=10, values=("从新到旧", "从旧到新"))
        field(2, 2, "扫描方向", direction)
        minutes = ttk.Entry(body, textvariable=self.monitor_minutes_var, width=12)
        field(3, 0, "扫描间隔（分钟）", minutes)
        batch = ttk.Entry(body, textvariable=self.monitor_batch_var, width=12)
        field(3, 2, "每轮数量", batch)
        priority = ttk.Entry(body, textvariable=self.monitor_priority_var, width=12)
        field(4, 0, "优先级", priority)
        group = ttk.LabelFrame(body, text="下载内容", padding=(p(12), p(6)))
        group.grid(row=5, column=0, columnspan=4, sticky="ew", pady=(p(8), 0))
        kinds = ttk.Frame(group)
        kinds.pack(anchor="w")
        for text, variable in (("图片", self.monitor_type_photo), ("视频", self.monitor_type_video),
                               ("GIF", self.monitor_type_anim)):
            ttk.Checkbutton(kinds, text=text, variable=variable).pack(side="left", padx=(0, p(14)))
        ttk.Checkbutton(group, text="同时下载评论里的媒体（定时扫描，占用普通下载名额）",
                        variable=self.monitor_comments).pack(anchor="w", pady=(p(4), 0))
        realtime_hint = ttk.Label(body, style="Muted.TLabel", wraplength=p(420),
                                  text="实时监听：新消息一到就下载。"
                                       "扫描间隔、每轮数量和优先级只对评论里的媒体有效。")
        ttk.Separator(body).grid(row=7, column=0, columnspan=4, sticky="ew", pady=p(14))
        buttons = ttk.Frame(body)
        buttons.grid(row=8, column=0, columnspan=4, sticky="e")

        def update_scan_controls(*_):
            if not win.winfo_exists():
                return
            realtime = self._monitor_form_mode() == REALTIME
            realtime_only = realtime and not self.monitor_comments.get()
            for entry in (minutes, priority, batch):
                entry.configure(state="disabled" if realtime_only else "normal")
            direction.configure(state="disabled" if realtime_only else "readonly")
            if realtime:
                realtime_hint.grid(row=6, column=0, columnspan=4, sticky="w", pady=(p(8), 0))
            else:
                realtime_hint.grid_remove()

        traces = [(variable, variable.trace_add("write", update_scan_controls))
                  for variable in (self.monitor_mode_var, self.monitor_comments)]

        def close(restore: bool):
            for variable, trace in traces:
                try:
                    variable.trace_remove("write", trace)
                except tk.TclError:
                    pass
            if restore:
                for variable, value in zip(variables, saved_values):
                    variable.set(value)
            win.destroy()

        def save(_event=None):
            if self._closing:
                return
            if editing:
                selected = self._selected_monitor()
                current = selected["target"] if selected else None
            else:
                current = self._selected_target()
            if (account_id != self._selected_view_account() or current != target
                    or (editing and selected != opened_row)):
                self.messagebox.showwarning("监控", "账号或频道已变更，请重新选择。", parent=win)
                close(restore=False)
                return
            saved = self._monitor_update() if editing else self._monitor_add()
            if saved:
                close(restore=False)

        ttk.Button(buttons, text="取消", command=lambda: close(restore=True)).pack(side="right")
        ui_theme.primary_button(buttons, "保存", command=save).pack(side="right", padx=(0, p(8)))
        win.bind("<Return>", save)
        win.bind("<Escape>", lambda _event: close(restore=True))
        win.protocol("WM_DELETE_WINDOW", lambda: close(restore=True))
        update_scan_controls()
        ui_theme.center_over(win, self.root)
        win.deiconify()
        ui_theme.grab_when_visible(win)
        mode.focus_set()
        self._monitor_dialog = win
        return win

    def _monitor_file_key(self, progress_key):
        owner = progress_owner(progress_key, getattr(self, "_extra_runtimes", {}))
        if owner != DEFAULT_ACCOUNT:
            progress_key = progress_key.partition(":")[2]
        try:
            peer, mid, _ = progress_key.split(":", 2)
            peer, mid = int(peer), int(mid)
        except (TypeError, ValueError):
            return owner, None
        return owner, (peer, mid) if peer and mid > 0 else None

    def _wake_file_control(self):
        main = getattr(self, "_monitor_worker_wake", None)
        signals = [main] if main else []
        loop = getattr(getattr(self, "loop", None), "loop", None)
        if loop is not None:
            for runtime in getattr(self, "_extra_runtimes", {}).values():
                dispatch = getattr(runtime, "_realtime_ready", None)
                if isinstance(dispatch, RealtimeDispatch):
                    signals.append((loop, dispatch.queued))
        for loop, event in signals:
            try:
                loop.call_soon_threadsafe(event.set)
            except RuntimeError:
                pass

    def _clear_file_control_progress(self, key):
        getattr(self, "_manual_file_status", {}).pop(key, None)
        entries = getattr(self, "_progress_entries", {})
        for row_key in list(entries):
            if self._monitor_file_key(row_key)[1] == key:
                entries.pop(row_key)
                if self.progress_tree.exists(row_key):
                    self.progress_tree.delete(row_key)

    def _control_monitor_file(self, action):
        if getattr(self, "_closing", False):
            return
        selected = self.progress_tree.selection()
        if len(selected) != 1:
            self.messagebox.showinfo("单文件控制", "请在进度列表选中一个监控文件。", parent=self.root)
            return
        owner, key = self._monitor_file_key(selected[0])
        if key is None or owner != self._selected_view_account():
            return
        tasks = self._slots.file_tasks
        try:
            with closing(DownloadHistory(busy_timeout_ms=100)) as history:
                previous = history.monitor_file_hold(*key)
                if action == "resume":
                    if previous is None:
                        self.messagebox.showinfo("继续此文件", "这条任务没有手动暂停。", parent=self.root)
                        return
                    if not tasks.allow_resume(key):
                        self.messagebox.showinfo("继续此文件", "正在等待旧下载进程退出，请稍后继续。", parent=self.root)
                        return
                    if not history.resume_monitor_file(*key, reason=previous):
                        return
                    self._clear_file_control_progress(key)
                    outcome = "继续排队"
                else:
                    live = tasks.running(key, owner)
                    if previous is None and not live:
                        self.messagebox.showinfo("单文件控制", "请选正在监控下载的任务；手动下载不在此控制。",
                                                 parent=self.root)
                        return
                    push = tasks.unqueued_job(key, owner) if live else None
                    result = history.hold_monitor_file(
                        *key, reason=action, allow_unqueued=push is not None, unqueued_job=push,
                    )
                    if result not in ("paused", "cancelled"):
                        text = "此文件正在发布成品，不能中断。" if result == "publishing" else "此任务已结束或不在监控队列。"
                        self.messagebox.showinfo("单文件控制", text, parent=self.root)
                        return
                    tasks.hold(key)
                    status = getattr(self, "_manual_file_status", None)
                    if status is None:
                        status = self._manual_file_status = {}
                    status[key] = result
                    outcome = "已暂停" if result == "paused" else "已取消并停止重试"
        except sqlite3.Error:
            self.messagebox.showwarning("单文件控制", "下载记录忙，请稍后再试。", parent=self.root)
            return
        self._refresh_progress_actions()
        self._wake_file_control()
        self._log_account(owner, f"[单文件控制] 消息 {key[1]}：{outcome}")

    def _open_stopped_downloads(self) -> None:
        def load():
            history = DownloadHistory(busy_timeout_ms=100)
            try:
                rows = history.stopped_media_downloads()
                keys = [(item.peer_id, item.message_id) for item in rows]
                return rows, history.monitor_file_holds(keys), history.server_deferral_stops(keys)
            finally:
                history.close()

        try:
            rows, holds, deferrals = load()
        except sqlite3.Error:
            self.messagebox.showerror("重试列表", "下载记录暂不可读，请稍后再试。", parent=self.root)
            return
        if not rows:
            self.messagebox.showinfo("重试列表", "没有已停止自动重试的文件。", parent=self.root)
            return

        win = self.tk.Toplevel(self.root)
        win.title("重试列表")
        win.transient(self.root)
        frame = self.ttk.Frame(win, padding=self._px(12))
        frame.pack(fill="both", expand=True)
        self.ttk.Label(frame, text="所有账号共用此列表。重新排队后，文件会等待可用的监控账号下载。",
                       style="Muted.TLabel").pack(side="top", anchor="w", pady=(0, self._px(8)))
        actions = self.ttk.Frame(frame)
        actions.pack(side="bottom", fill="x", pady=(self._px(10), 0))
        tree = self.ttk.Treeview(frame, columns=("channel", "id", "file", "state"),
                                 show="headings", height=8, selectmode="browse")
        for name, title, width in (("channel", "群组 / 频道", 220), ("id", "消息 ID", 90),
                                   ("file", "文件名", 160), ("state", "状态", 165)):
            tree.heading(name, text=title, anchor="w")
            tree.column(name, width=self._px(width))
        scrollbar = self.ttk.Scrollbar(frame, orient="vertical", command=tree.yview)
        tree.configure(yscrollcommand=ui_theme.auto_hide(
            scrollbar, lambda: scrollbar.pack(side="right", fill="y", before=tree)))
        tree.pack(side="left", fill="both", expand=True)
        for index, item in enumerate(rows):
            key = item.peer_id, item.message_id
            reason = holds.get(key)
            status = ("多次限流等待、未完成" if key in deferrals else
                      {"paused": "手动暂停", "cancelled": "手动取消"}.get(reason, "停止自动重试"))
            tree.insert("", "end", iid=str(index), values=(item.title, item.message_id, item.base, status))

        def retry_selected():
            selection = tree.selection()
            if not selection:
                return
            item = rows[int(selection[0])]
            key = (item.peer_id, item.message_id)
            if not self._slots.file_tasks.allow_resume(key):
                self.messagebox.showinfo("重试列表", "正在等待旧下载进程退出，请稍后重试。", parent=win)
                return
            try:
                history = DownloadHistory(busy_timeout_ms=100)
                try:
                    reset = history.retry_stopped_media(item.peer_id, item.message_id)
                finally:
                    history.close()
            except sqlite3.Error:
                self.messagebox.showerror("重试列表", "下载记录忙，请稍后再试。", parent=win)
                return
            tree.delete(selection[0])
            if reset:
                self._clear_file_control_progress(key)
                self._wake_file_control()
                self._log(f"[下载重试] {item.title}/{item.message_id} 已重新排队，等待可用的监控账号。\n")

        self.ttk.Button(actions, text="重新排队", style="Accent.TButton",
                        command=retry_selected).pack(side="right")
        self._show_centered_settings(win)

    def _monitor_refresh(self):
        self._refresh_monitor_button()
        monitors = self._visible_monitors()
        due_map = self._visible_monitor_next()
        is_running = self._visible_monitor_running()
        account_id = self._selected_view_account()
        slots = getattr(self, "_slots", None)
        expected = {str(i) for i in range(len(monitors))}
        for iid in self.monitor_tree.get_children():
            if iid not in expected:
                self.monitor_tree.delete(iid)
        for index, item in enumerate(monitors):
            mode = item.get("mode", SCHEDULED)
            realtime = mode == REALTIME
            realtime_only = realtime and not item.get("include_comments")
            next_time = "-"
            if not realtime_only and item["enabled"] and is_running:
                scan = item
                if realtime:
                    # The comment lane is scheduled independently of the live listener.
                    _, scan = comment_media.monitor_rows((item,))
                due = due_map.get(scan["target"])
                if due:
                    stamp = time.strftime("%H:%M:%S", time.localtime(due))
                    next_time = f"评论 {stamp}" if realtime else stamp
                elif realtime:
                    next_time = "评论待扫描"
            values = (
                item.get("name") or "（待获取）", item["target"],
                self._monitor_types_label(item.get("types", "photo,video"))
                + ("（含评论）" if item.get("include_comments") else ""),
                "-" if realtime_only else item["minutes"],
                "-" if realtime_only else item.get("priority", 0),
                "-" if realtime_only else item.get("batch_size", 100),
                "-" if realtime_only else ("旧→新" if item.get("direction") == "oldest" else "新→旧"),
                monitor_enabled_label(item, account_id, slots), next_time, MONITOR_MODE_LABELS[mode],
            )
            iid = str(index)
            if self.monitor_tree.exists(iid):
                if tuple(map(str, values)) != tuple(self.monitor_tree.item(iid, "values")):
                    self.monitor_tree.item(iid, values=values)
            else:
                self.monitor_tree.insert("", "end", iid=iid, values=values)
        for rank, index in enumerate(sorted(
            range(len(monitors)),
            key=lambda i: -int(monitors[i].get("priority", 0)),
        )):
            self.monitor_tree.move(str(index), "", rank)
        self._refresh_monitor_row_actions()

    def _monitor_set_name(self, target: str, title: str, peer_id: int | None = None) -> None:
        """Persist canonical channel peer ID for cross-account task matching."""
        for item in self._monitored:
            if item["target"] != target:
                continue
            if (item.get("mode") == REALTIME and peer_id is not None
                    and int(peer_id) != item.get("peer_id")):
                break  # A scheduled scan already in flight cannot change enrollment.
            updates = {}
            if title and title != item.get("name"):
                updates["name"] = title
            if peer_id is not None and int(peer_id) != item.get("peer_id"):
                updates["peer_id"] = int(peer_id)
            if updates:
                self._save_monitor_details({target: updates})
            break

    def _save_monitor_details(self, changes: dict[str, dict]) -> None:
        """An asynchronous title/peer callback always belongs to the default account."""
        try:
            edit = MonitorEdit.read(self._account_registry.monitor_path(DEFAULT_ACCOUNT))
            if edit.rows != normalize_channels(self._monitored):
                raise ValueError("监控配置已变更，跳过本次名称更新。")
            rows = [{**item, **changes[item["target"]]} if item["target"] in changes else item
                    for item in self._monitored]
            edit.save(rows)
        except (ValueError, OSError) as exc:
            self._log(f"[监控] 未保存频道信息：{exc}\n")
            return
        self._monitored = rows
        self._monitor_refresh()

    def _monitor_form_mode(self) -> str:
        variable = getattr(self, "monitor_mode_var", None)
        return REALTIME if variable is not None and variable.get() == MONITOR_MODE_LABELS[REALTIME] else SCHEDULED

    def _monitor_candidate(self, target: str, old: dict | None, *, name: str = "") -> dict:
        mode = self._monitor_form_mode()
        comments_var = getattr(self, "monitor_comments", None)
        comments = comments_var.get() if comments_var is not None else (old or {}).get("include_comments")
        if mode == REALTIME and not comments:
            saved = old or {}
            minutes, priority, batch_size = (
                saved.get("minutes", 15), saved.get("priority", 0), saved.get("batch_size", 100),
            )
        else:
            minutes, priority, batch_size = self._monitor_form_values()
        types = self._monitor_types_string()
        if not types:
            raise ValueError("至少选择一种监控下载类型")
        row = {
            **(old or {}), "target": target, "minutes": minutes, "types": types,
            "enabled": (old or {}).get("enabled", True),
            "direction": "oldest" if self.monitor_direction_var.get() == "从旧到新" else "newest",
            "name": (old or {}).get("name") or name, "priority": priority, "batch_size": batch_size,
        }
        if comments:
            from uuid import uuid4
            row["include_comments"] = True
            if not (old or {}).get("include_comments"):
                row.update(comments_epoch=uuid4().hex, comments_since=int(time.time()))
        else:
            for field in ("include_comments", "comments_epoch", "comments_since"):
                row.pop(field, None)
        configure_monitor_mode(row, old, mode, getattr(self, "_dialog_rows", ()))
        return row

    def _monitor_add(self):
        if self._channel_list_hidden():
            return
        target = self._selected_target()
        if not target:
            self.messagebox.showwarning("监控", "请先选择或输入频道")
            return
        selected = self.tree.selection()
        selected_name = ""
        if selected:
            values = self.tree.item(selected[0], "values")
            if values and str(values[0]) == target and len(values) > 2:
                selected_name = str(values[2])
        try:
            account_id = self._selected_view_account()
            item = self._monitor_candidate(target, None, name=selected_name)
            if item.get("include_comments"):
                if not self.messagebox.askyesno(
                        "确认评论监控", f"为「{selected_name or target}」额外开启评论媒体下载？"):
                    return
                if account_id != self._selected_view_account() or self._selected_target() != target:
                    raise ValueError("账号或频道已变更，请重新选择。")
            # Re-read after any modal prompt. Another window may have added the
            # target while this form was open; Add must never turn into Replace.
            edit = self._visible_monitor_edit()
            rows = list(edit.rows)
            if (self._monitor_target_index(rows, target) is not None
                    or self._monitor_target_index(self._visible_monitors(), target) is not None):
                raise ValueError("此频道已在监控列表中，请选择「编辑所选…」。")
            self._save_visible_monitors([*rows, item], edit=edit)
        except (ValueError, OSError) as exc:
            self.messagebox.showwarning("监控配置无效", str(exc))
            return
        self.monitor_tree.selection_remove(self.monitor_tree.selection())
        self._visible_monitor_next()[target] = time.time()
        self._monitor_refresh()
        return True

    def _monitor_selected_index(self):
        selected = self.monitor_tree.selection()
        return int(selected[0]) if len(selected) == 1 else None

    def _selected_monitor(self):
        index = self._monitor_selected_index()
        monitors = self._visible_monitors()
        return monitors[index] if index is not None and 0 <= index < len(monitors) else None

    def _refresh_monitor_row_actions(self):
        if not hasattr(self, "_monitor_row_buttons"):
            return
        item = self._selected_monitor()
        for button in self._monitor_row_buttons:
            button.state(("disabled",) if item is None else ("!disabled",))
        action = "启用此频道" if item and not item.get("enabled", True) else "暂停此频道"
        if self._monitor_toggle_button.cget("text") != action:
            self._monitor_toggle_button.configure(text=action)

    def _monitor_selection_changed(self, _event=None):
        self._refresh_monitor_row_actions()
        dialog = getattr(self, "_monitor_dialog", None)
        if _event is not None and dialog is not None and dialog.winfo_exists():
            return  # A queued selection event must not overwrite the open draft.
        item = self._selected_monitor()
        if item is not None:
            self.monitor_minutes_var.set(str(item["minutes"]))
            self.monitor_priority_var.set(str(item.get("priority", 0)))
            self.monitor_batch_var.set(str(item.get("batch_size", 100)))
            self.monitor_direction_var.set(
                "从旧到新" if item.get("direction") == "oldest" else "从新到旧"
            )
            mode_var = getattr(self, "monitor_mode_var", None)
            if mode_var is not None:
                mode_var.set(MONITOR_MODE_LABELS[item.get("mode", SCHEDULED)])
            if getattr(self, "monitor_comments", None) is not None:
                self.monitor_comments.set(bool(item.get("include_comments")))
            self._monitor_set_types(item.get("types", "photo,video"))
        elif getattr(self, "monitor_comments", None) is not None:
            self.monitor_comments.set(False)

    def _monitor_update(self):
        selected = self._selected_monitor()
        if selected is None:
            self.messagebox.showwarning("监控", "请先在监控列表中选一个频道")
            return
        target = selected["target"]
        try:
            edit = self._visible_monitor_edit()
            rows = list(edit.rows)
            row_index = self._checked_monitor_index(rows, selected)
            rows[row_index] = self._monitor_candidate(target, rows[row_index])
            self._save_visible_monitors(rows, edit=edit)
        except (ValueError, OSError) as exc:
            self.messagebox.showwarning("监控配置无效", str(exc))
            return
        if self._selected_view_account() == "default":
            self._monitor_batch_used.pop(target, None)
            self._monitor_totals.pop(target, None)
        self._visible_monitor_next()[target] = time.time()
        self._monitor_refresh()
        return True

    @staticmethod
    def _monitor_types_label(raw: str) -> str:
        try:
            selected = parse_types(str(raw))
        except ValueError:
            return "未知类型"
        return "、".join(
            label for kind, label in (
                ("photo", "图片"), ("video", "视频"), ("animation", "GIF")
            ) if kind in selected
        )

    def _monitor_set_types(self, raw: str) -> None:
        try:
            selected = parse_types(str(raw))
        except ValueError:
            selected = set()
        self.monitor_type_photo.set("photo" in selected)
        self.monitor_type_video.set("video" in selected)
        self.monitor_type_anim.set("animation" in selected)

    def _monitor_types_string(self) -> str:
        return ",".join(
            name for name, variable in (
                ("photo", self.monitor_type_photo),
                ("video", self.monitor_type_video),
                ("animation", self.monitor_type_anim),
            ) if variable.get()
        )

    def _monitor_form_values(self) -> tuple[int, int, int]:
        try:
            minutes = int(self.monitor_minutes_var.get().strip())
            priority = int(self.monitor_priority_var.get().strip())
            batch_size = int(self.monitor_batch_var.get().strip())
        except ValueError as exc:
            raise ValueError("间隔、优先级及每轮数量必须填写整数") from exc
        if not 1 <= minutes <= 1440:
            raise ValueError("扫描间隔应为 1～1440 分钟")
        if not 1 <= batch_size <= 100_000:
            raise ValueError("每轮数量应为 1～100000")
        return minutes, priority, batch_size

    def _monitor_remove(self):
        self._monitor_edit_enabled(remove=True)

    def _monitor_toggle(self):
        self._monitor_edit_enabled(remove=False)

    def _monitor_edit_enabled(self, *, remove: bool) -> None:
        selected = self._selected_monitor()
        if selected is None:
            return
        target = selected["target"]
        try:
            edit = self._visible_monitor_edit()
            rows = list(edit.rows)
            row_index = self._checked_monitor_index(rows, selected)
            if remove:
                rows.pop(row_index)
            else:
                rows[row_index] = {**rows[row_index], "enabled": not selected.get("enabled", True)}
            self._save_visible_monitors(rows, edit=edit)
        except (ValueError, OSError) as exc:
            self.messagebox.showwarning("监控配置无效", str(exc))
            return
        if remove:
            self.monitor_tree.selection_remove(self.monitor_tree.selection())
            self._visible_monitor_next().pop(target, None)
        else:
            self._visible_monitor_next()[target] = time.time()
        if self._selected_view_account() == "default":
            self._monitor_batch_used.pop(target, None)
            self._monitor_totals.pop(target, None)
        self._monitor_refresh()

    def _primary_monitor_draining(self) -> bool:
        return not getattr(self, "_monitor_active", False) and any(
            worker is not None and not worker.done()
            for worker in (
                getattr(self, "_monitor_download_future", None),
                getattr(self, "_monitor_worker_task", None),
            )
        )

    def _refresh_monitor_button(self) -> None:
        button = getattr(self, "monitor_button", None)
        if button is None:
            return
        account_id = self._selected_view_account()
        runtime = self._extra_runtimes.get(account_id) if account_id != DEFAULT_ACCOUNT else None
        draining = (
            self._primary_monitor_draining() if account_id == DEFAULT_ACCOUNT
            else bool(getattr(runtime, "monitoring_draining", False))
        )
        if draining:
            button.configure(**_MONITOR_DRAINING)
        else:
            button.configure(**(_MONITOR_RUNNING if self._visible_monitor_running() else _MONITOR_IDLE))

    def _request_primary_download_stop(self) -> None:
        self._monitor_download_stop.set()
        wake = getattr(self, "_monitor_worker_wake", None)
        if wake is not None:
            loop, signal = wake
            loop.call_soon_threadsafe(signal.set)

    def _stop_primary_monitor(self) -> None:
        self._monitor_active = False
        self._monitor_scan_stop.set()
        self._request_primary_download_stop()
        if self._monitor_job is not None:
            self.root.after_cancel(self._monitor_job)
            self._monitor_job = None
        self._log("[监控] 已停止调度，正在下载的文件会继续完成\n")
        self._monitor_refresh()

    def _monitor_start_stop(self):
        if getattr(self, "_closing", False):
            return
        account_id = self._selected_view_account()
        if account_id in getattr(self, "_deleting_accounts", ()):
            return
        if account_id in getattr(self, "_tdln_restart_pending", ()):
            self.messagebox.showinfo("请先重启下载器", "当前账号的下载内核或保护设置已保存，重启后再启动监控。")
            return
        if account_id != DEFAULT_ACCOUNT:
            runtime = self._extra_runtimes.get(account_id)
            if runtime is None or runtime.client is None or not runtime.status.startswith("已连接"):
                self.messagebox.showinfo("当前账号未登录", "请先使用主窗口的「Telegram 登录」。")
                return
            if runtime.monitoring:
                runtime.stop_monitoring()
                self._log_account(account_id, "[监控] 已停止调度，正在下载的文件会继续完成")
            elif runtime.start_monitoring():
                self._log_account(account_id, "[监控] 已启动当前账号监控")
            else:
                return
            self._monitor_refresh()
            return
        if self._monitor_active:
            self._stop_primary_monitor()
            return
        if self._primary_monitor_draining():
            return
        if self.client is None:
            self.messagebox.showinfo("当前账号未登录", "请先使用主窗口的「Telegram 登录」。")
            return
        self._monitor_active = True
        # Existing scans get the old (possibly set) event and cannot resume
        # unobserved when a new monitor session starts.
        self._monitor_scan_stop = threading.Event()
        self._scheduled_scan_gate = ScheduledScanGate()
        self._monitor_download_stop.clear()
        self._monitor_batch_used.clear()
        self._monitor_totals.clear()
        self._comment_bindings = {}
        self._monitor_next = {item["target"]: time.time() for item in self._monitored}
        self._log("[监控] 已启动当前账号监控\n")
        self._monitor_tick()

    def _apply_media_settings(self) -> None:
        """Atomically validate, save, and apply this account’s download settings."""
        try:
            raw = (
                self.media_concurrency_var.get(),
                self.media_retries_var.get(),
                self.chunk_concurrency_var.get(),
                self.media_speed_kib_var.get(),
            )
            settings = tuple(int(value.strip()) for value in raw)
            extra_var = getattr(self, "realtime_extra_slots_var", None)
            extra_slots = int(extra_var.get()) if extra_var is not None else None
            if extra_slots is not None and not 0 <= extra_slots <= 8:
                raise ValueError("实时额外名额必须为 0–8")
        except (ValueError, TypeError, AttributeError):
            self.messagebox.showwarning("下载设置", "请填写完整的整数参数，未应用任何更改")
            return
        workers, retries, chunks, speed = settings
        auto_throttle = self.monitor_auto_throttle_var.get()
        if not (1 <= workers <= 8 and 0 <= retries <= 5
                and 1 <= chunks <= 8 and 0 <= speed <= 1048576):
            self.messagebox.showwarning(
                "下载设置", "并发/分块范围 1-8，失败重试范围 0-5，总限速范围 0-1048576 KiB/s"
            )
            return
        account_id = self._selected_view_account()
        previous = getattr(self, "_applied_media_settings", None)
        previous_auto_throttle = getattr(self, "_monitor_live_auto_throttle", False)
        try:
            registry = getattr(self, "_account_registry", None)
            path = registry.env_path(account_id) if registry is not None else None
            plan_args = {"concurrency": workers}
            if extra_slots is not None:
                plan_args["extra_slots"] = extra_slots
            plan = self._slot_plan(account_id, **plan_args) if registry is not None else None
            values = read_env_values(path) if path is not None else read_env_values()
            if tdln_controls_locked(values) and (speed != 0 or auto_throttle):
                raise ValueError("当前账号已启用 tdln；修改总限速或自动降速前，请先关闭 tdln。")
            proposed = dict(media_concurrency=workers, media_retries=retries,
                            chunk_concurrency=chunks, media_speed_kib=speed)
            if extra_slots is not None:
                proposed["realtime_extra_slots"] = extra_slots
            edits = {}
            for key, value in proposed.items():
                try:
                    previous_value = int(values.get(key, ""))
                except ValueError:
                    previous_value = None  # Allow a valid edit to repair a malformed setting.
                if value != previous_value:
                    edits[key] = str(value)
            if auto_throttle != parse_monitor_auto_throttle(values.get("monitor_auto_throttle")):
                edits["monitor_auto_throttle"] = "1" if auto_throttle else "0"
            if path is None:
                update_env(edits, partial=True)
            else:
                update_env(edits, path, partial=True)
        except (ValueError, OSError) as exc:
            self.messagebox.showwarning("下载设置", f"保存失败，设置未生效：{exc}")
            return
        if plan is not None:
            self._refresh_slot_plan(plan)
        self._refresh_tdln_controls({**values, **edits})
        self._publish_monitor_throttle_settings(account_id, auto_throttle, speed)
        auto_label = "开启" if auto_throttle else "关闭"
        if account_id != DEFAULT_ACCOUNT:
            self._log_account(account_id, (
                f"[下载设置] 已保存｜文件并发{workers}｜重试{retries}｜"
                f"分块并发{chunks}｜限速{speed} KiB/s｜自动降速降流{auto_label}；监控运行中自动读取\n"
            ))
            return
        self._applied_media_settings = settings
        self._monitor_live_concurrency = workers
        self._monitor_live_retries = retries
        self._monitor_live_chunks = chunks
        if previous != settings or previous_auto_throttle != auto_throttle:
            self._log(
                f"[下载设置] 已应用｜文件并发{workers}｜重试{retries}｜"
                f"分块并发{chunks}｜监控总限速{speed} KiB/s｜自动降速降流{auto_label}"
                "（0=不限速；运行中的监控下载逐步生效）\n"
            )

    def _publish_monitor_throttle_settings(
        self, account_id: str, enabled: bool, manual_kib: int,
    ) -> None:
        publication = (enabled, manual_kib)
        if account_id == DEFAULT_ACCOUNT:
            self._monitor_live_speed_kib = manual_kib
            self._monitor_live_auto_throttle = enabled
            self._monitor_live_throttle_settings = publication
            owner = self
        else:
            owner = self._extra_runtimes.get(account_id)
        loop = getattr(getattr(self, "loop", None), "loop", None)
        if owner is None or loop is None:
            return
        publications = self._monitor_throttle_publications
        publications[account_id] = publication

        def apply() -> None:
            # Supersede stale enables, but always apply an explicit disable:
            # queued off→on must fence the first generation's in-flight RPCs.
            if enabled and publications.get(account_id) is not publication:
                return
            if owner is not self and self._extra_runtimes.get(account_id) is not owner:
                return
            governor = getattr(owner, "_monitor_throttle", None)
            if governor is not None:
                governor.configure(enabled=enabled, manual_kib=manual_kib)

        try:
            loop.call_soon_threadsafe(apply)
        except RuntimeError:
            if not loop.is_closed():
                raise

    def _monitor_rows(self):
        return comment_media.monitor_rows(self._monitored, getattr(self, "_comment_bindings", None))

    def _monitor_tick(self):
        self._monitor_job = None
        if not self._monitor_active:
            return
        now = time.time()
        scan_busy = self._monitor_scan_inflight
        if not scan_busy:
            # Rotate a 20-message slice per channel, not a complete 500-media
            # batch. Sort by numeric priority, with cyclic fairness among
            # channels eligible in this tick.
            gate = self._scheduled_scan_gate
            item, scan_epoch = gate.select(
                self._monitor_rows(), self._monitor_next, now, self._monitor_slice_cursor,
                ordinary_capacity=self._slots.ordinary_capacity("default", 8),
            )
            if item is not None:
                self._monitor_slice_cursor += 1
                target = item["target"]
                quota = int(item.get("batch_size", 100))
                used = self._monitor_batch_used.get(target, 0)
                remaining = max(1, quota - used)
                if target not in self._monitor_totals:
                    display = item.get("name") or target
                    self._log(
                        f"[扫描] {display}：开始｜间隔{item['minutes']}分钟｜"
                        f"本轮上限{quota}\n"
                    )
                scan_stop = self._monitor_scan_stop
                def resolved(title, peer_id):
                    self.root.after(0, lambda: None if scan_stop.is_set() else
                                    self._monitor_set_name(target, title, peer_id))
                async def scan():
                    await self._ensure_client()
                    if "comment_parent" in item:
                        def bind(source, group):
                            if not scan_stop.is_set():
                                self._comment_bindings[target] = (source, group)
                        return await comment_media.scan_comments(
                            self.client, item=item, bind=bind, types=parse_types(item["types"]),
                            slice_size=20, match_limit=min(20, remaining), stop_event=scan_stop,
                            should_pause=lambda: gate.interrupted(scan_epoch),
                        )
                    return await scan_monitor_slice(
                        self.client, target=target, types=parse_types(item["types"]),
                        monitor_direction=item.get("direction", "newest"),
                        slice_size=20, match_limit=min(20, remaining),
                        stop_event=scan_stop,
                        should_pause=lambda: gate.interrupted(scan_epoch),
                        on_channel_resolved=resolved,
                    )
                # Reserve a slice for this channel without blocking Tk or
                # waiting for the media file downloads to finish.
                future = self.loop.submit(scan())
                self._monitor_scan_future = future
                self._monitor_scan_inflight = True
                def finish_scan(result=None, error=None):
                    self._monitor_scan_inflight = False
                    if not scan_stop.is_set():
                        self._finish_scheduled_slice(gate, target, result, error)

                def scanned(done):
                    try:
                        result = done.result()
                    except concurrent.futures.CancelledError:
                        self.root.after(0, finish_scan)
                    except Exception as exc:
                        self.root.after(0, lambda exc=exc: finish_scan(error=exc))
                    else:
                        self.root.after(0, lambda: finish_scan(result=result))
                future.add_done_callback(scanned)
        if self._monitor_download_future is not None and self._monitor_download_future.done():
            try:
                self._monitor_download_future.result()
            except concurrent.futures.CancelledError:
                pass
            except Exception as exc:
                self._monitor_worker_retry_at = now + 30
                self._log(f"[监控下载错误] {exc}；30 秒后尝试恢复\n")
            self._monitor_download_future = None
        worker = self._monitor_worker_task
        download_busy = (
            self._monitor_download_future is not None
            and not self._monitor_download_future.done()
        ) or (worker is not None and not worker.done())
        if (not download_busy and not self._monitor_download_stop.is_set()
                and now >= self._monitor_worker_retry_at):
            try:
                concurrency, retries, chunks = self._media_options()
            except ValueError as exc:
                self._log(f"[监控] 下载设置错误：{exc}\n")
            else:
                self._monitor_download_future = self.loop.submit(
                    self._monitor_download_worker(concurrency, retries, chunks)
                )
        self._monitor_refresh()
        self._monitor_job = self.root.after(1000, self._monitor_tick)

    def _finish_scheduled_slice(self, gate, target, result, error):
        continuing = False
        try:
            if error is not None:
                self._monitor_scan_error(target, error)
            elif result is not None:
                continuing = self._monitor_slice_done(target, result)
        finally:
            gate.finish(target, continuing=continuing)

    def _monitor_scan_error(self, target: str, exc: Exception) -> None:
        self._monitor_scan_inflight = False
        if not self._monitor_active:
            return
        self._monitor_totals.pop(target, None)
        item = next((x for x in self._monitor_rows() if x["target"] == target), None)
        delay = comment_media.scan_retry_delay(exc) if item and "comment_parent" in item else 60
        self._monitor_next[target] = time.time() + delay
        name = (item.get("name") or target) if item else target
        self._log(f"[扫描异常] {name}：失败｜{delay}秒后重试｜{exc}\n")

    def _monitor_slice_done(self, target: str, result) -> bool:
        self._monitor_scan_inflight = False
        if not self._monitor_active:
            return False
        item = next((x for x in self._monitor_rows() if x["target"] == target), None)
        if item is None:
            return False
        if result.scan_paused:
            self._monitor_next[target] = time.time()
            return True
        self._monitor_batch_used[target] = self._monitor_batch_used.get(target, 0) + result.matched
        quota_reached = self._monitor_batch_used[target] >= int(item.get("batch_size", 100))
        self._monitor_log_progress(target, result, quota_reached=quota_reached)
        if not result.more_pending or quota_reached:
            self._monitor_batch_used[target] = 0
            self._monitor_next[target] = time.time() + item["minutes"] * 60
            return False
        self._monitor_next[target] = time.time()
        return True

    async def _monitor_download_worker(self, concurrency: int, retries: int, chunks: int):
        from tgdl.realtime_runtime import supervise
        control = getattr(self, "_slots", None)
        watcher = None
        if control is not None and getattr(self, "_monitor_active", False):
            stop = self._monitor_scan_stop
            watcher = asyncio.create_task(supervise(
                account_id="default", slots=control, ready=self._realtime_ready,
                get_client=lambda: self.client, active=lambda: not stop.is_set(),
                finished=lambda: False, draining=stop.is_set,
                path=self._account_registry.root / "tgdl_download_history.sqlite3",
                log=lambda message: self._log(message + "\n"),
            ))
        try:
            await self._monitor_download_dispatch(concurrency, retries, chunks)
        finally:
            if watcher is not None:
                watcher.cancel()
                await asyncio.gather(watcher, return_exceptions=True)

    async def _monitor_download_dispatch(self, concurrency: int, retries: int, chunks: int):
        """Consume durable media jobs independently from the channel scanner."""
        from tgdl.downloader import (
            DownloadLeaseLost, DownloadStats, _download_with_retry, comment_download_folder, monitor_download_folder,
            recheck_missing_media,
        )
        from tgdl.monitor_flow import MonitorFlow, MonitorPause, SharedSpeedLimiter
        from tgdl.slots import SlotCoordinator
        slots = getattr(self, "_slots", None) or SlotCoordinator()
        self._monitor_worker_task = asyncio.current_task()
        history = DownloadHistory()
        active = {}
        active_jobs = {}
        active_slots = {}
        realtime_jobs: set[tuple[int, int]] = set()
        burst = RealtimeBurst()
        claims: dict[tuple[int, int], str | None] = {}
        retiring: set[tuple[int, int]] = set()
        committed: set[str] = set()
        staged_jobs = set()
        pauses = {}
        active_target: dict[tuple[int, int], str] = {}
        active_started: dict[tuple[int, int], float] = {}
        occupied_seconds: dict[str, float] = {}
        suspended_accounted: set[tuple[int, int]] = set()
        dispatch_log = MonitorDispatchSummary()
        unreadable_log = MonitorUnreadableSummary()
        priority_logged = False
        pause_requested_at: dict[tuple[int, int], float] = {}
        pause_delay_reported: set[tuple[int, int]] = set()
        paused_since: dict[tuple[int, int], float] = {}
        manual_turn_until = 0.0
        last_realtime_peer = None
        capacity_pauses = set()
        scan_gate = getattr(self, "_scheduled_scan_gate", None)
        limiter = SharedSpeedLimiter()
        governor = limiter.bind_auto_throttle(log=print)
        self._monitor_throttle = governor
        tdln_batches = TdlnBatches()
        tdln_turns = TdlnChannelTurns()

        ready_dispatch = getattr(self, "_realtime_ready", None)
        self._monitor_worker_wake = (
            (asyncio.get_running_loop(), ready_dispatch.queued)
            if isinstance(ready_dispatch, RealtimeDispatch) else None
        )

        async def wait_for_work(delay):
            if self._monitor_download_stop.is_set():
                return
            live = getattr(self, "_realtime_ready", None)
            if isinstance(live, RealtimeDispatch):
                await live.wait(delay)
            else:
                await asyncio.sleep(delay)

        def release_slot(key):
            slot = active_slots.pop(key, None)
            if slot is not None:
                slots.release(slot)

        def resume_scheduled(key, slot, item):
            active_slots[key] = slot
            if monitor_tdln_session is not None:
                tdln_turns.resumed(key, slots, tdln_batches)
            paused_since.pop(key, None)
            suspended_accounted.discard(key)
            active_started[key] = time.monotonic()
            pauses[key].resume()
            burst.ordinary_started(key, active_started[key])
            self._monitor_progress_state(key[0], key[1], "恢复中")
            dispatch_log.add("resumed", item.get("name") or item["target"])

        def launch(item, job, workers, *, realtime=False, borrow=False, turn=RealtimeTurn.DISTINCT):
            nonlocal last_realtime_peer
            key = (job.peer_id, job.message_id)
            if not realtime and comment_media.directly_reserved(item, job.peer_id, slots.reserved_peers()):
                return False
            tdln_session = None if realtime else scheduled_session(monitor_tdln_session, history, key, item=item)
            slot = slots.acquire("default", workers, job.peer_id if realtime else None,
                                 file_key=key, scheduled_monitor=not realtime, borrow=borrow,
                                 scheduled_comment="comment_parent" in item,
                                 realtime_item=item if realtime else None, tdln_session=tdln_session,
                                 tdln_group=tdln_batches if tdln_session is not None else None,
                                 uncovered_only=realtime and turn is not RealtimeTurn.RACE)
            if slot is None:
                return False
            token = None
            try:
                token = claim_monitor_job(
                    history, ready_dispatch, "default", job, before_race=turn is RealtimeTurn.PROBE,
                )
                if token is None or self._monitor_download_stop.is_set():
                    return False
                label = "评论下载" if "comment_parent" in item else ("实时下载" if realtime else "监控下载")
                pause = MonitorPause()
                flow = MonitorFlow(
                    pause=pause,
                    limiter=limiter,
                    chunks=lambda: governor.effective_chunks,
                )
                settings = self.settings
                if settings.temp_download_dir is not None:
                    staged_jobs.add(key)

                async def transfer(job=job, flow=flow, target=item["target"],
                                   media_types=item.get("types", "photo,video"),
                                   transfer_settings=settings, claim_token=token):
                    cooldown = 0
                    server_wait = 0
                    unreadable_reply = False
                    admission = None
                    retry_reason = None
                    pending_transfer = None
                    deferred = None
                    ticket = (slots.realtime_races.entry(key, "default")
                              if realtime and "comment_parent" not in item else None)

                    def claim_committed():
                        committed.add(claim_token)
                        if ticket is not None:
                            ticket.committed()

                    try:
                        recovered = await recover_claimed(
                            history, "default", job.peer_id, job.message_id, token=claim_token,
                        )
                        if recovered is not None:
                            claim_committed()
                            self._log_download(f"[{label}] [{job.title}] 已核验并恢复下载记录：{recovered.name}")
                            return
                        alternate = history.is_media_alternate(job.peer_id, job.message_id)
                        # Real-time mode is only for channels already joined;
                        # legacy scheduled/manual invite behaviour is unchanged.
                        is_comment = "comment_parent" in item
                        async def resolve_comment():
                            return await comment_media.transfer_comment(
                                self.client, history, item, "default", job.peer_id, job.message_id,
                            )
                        if is_comment:
                            entity, message = await resolve_comment()
                        elif realtime:
                            admission = ClaimedPushAdmission.for_claim(
                                ready_dispatch, history.path, "default", key, claim_token,
                            )
                            entity, message = await resolve_realtime_message(
                                self.client, item, job, ready_dispatch, slots, "default",
                                admission=admission,
                            )
                        elif alternate:
                            from tgdl.realtime import resolve_realtime_peer
                            entity = await resolve_realtime_peer(
                                self.client, target, expected_peer_id=job.peer_id,
                            )
                        else:
                            entity = await resolve_channel(self.client, target)
                        resolved_peer = _downloader.history_peer_id(entity)
                        if not is_comment and resolved_peer != job.peer_id:
                            cooldown = 3600
                            title = getattr(entity, "title", None) or job.title
                            self.root.after(0, lambda: self._monitor_set_name(
                                target, title, resolved_peer
                            ))
                            print("[监控] 监控目标与队列记录不符，跳过旧任务并重新识别频道")
                            return
                        if not is_comment and not realtime:
                            message = await self.client.get_messages(entity, ids=job.message_id)
                        if getattr(message, "date", None) is None:
                            unreadable_reply = True
                            return
                        if preview_policy.skips(message):
                            raise preview_policy.PreviewFiltered
                        if admission is None or not admission.used_retained:
                            history.record_readable_message(
                                "default", job.peer_id, job.message_id, token=claim_token,
                            )
                        # A real message may have been edited since it was queued.
                        kind = (_downloader.classify_message(message)
                                if isinstance(message, _downloader.Message)
                                else job.kind or _downloader.classify_message(message))
                        if kind is None or kind not in {
                            value.strip() for value in media_types.split(",") if value.strip()
                        }:
                            cooldown = 3600
                            return
                        channel_folder = await monitor_download_folder(
                            transfer_settings.download_dir,
                            getattr(entity, "title", None) or job.title, entity,
                        )
                        leaf = "photos" if kind == "photo" else "videos"
                        folder = (await comment_download_folder(channel_folder, job.peer_id, leaf)
                                  if is_comment else channel_folder / leaf)
                        async def refresh_comment():
                            return (await resolve_comment())[1]
                        stats = DownloadStats()
                        pending_transfer = stats
                        path = await _download_with_retry(
                            self.client, message, folder,
                            job.base or f"{message.date.strftime('%Y%m%d')}_{message.id}",
                            stats, skip_existing=True,
                            retries=getattr(self, "_monitor_live_retries", retries),
                            chunk_concurrency=chunks, history=history,
                            peer_id=job.peer_id, account_id="default", claim_token=claim_token,
                            on_claim_committed=claim_committed,
                            **({"realtime_ticket": ticket} if ticket is not None else {}),
                            **({"realtime_begin": admission} if admission and admission.push is not None else {}),
                            on_saved=lambda detail: self._log_download(f"[{label}] [{job.title}] {detail}"),
                            temp_download_dir=transfer_settings.temp_download_dir,
                            on_progress=self._update_download_progress,
                            monitor_flow=flow,
                            **({"refresh_message": refresh_comment,
                                "progress_source": comment_media.progress_source(entity, item)} if is_comment else {}),
                            **({"scheduled_tdln_settings": transfer_settings, "tdln_batches": tdln_batches}
                               if tdln_session is not None
                               else {}),
                        )
                        pending_transfer = None  # The optional metadata recheck is not a transfer.
                        if stats.media_retry_reason:
                            # Keep the observed transfer failure even if its optional recheck fails.
                            retry_reason = stats.media_retry_reason
                            unreadable_reply = (await refresh_comment() is None if is_comment else
                                               await recheck_missing_media(self.client, entity, job.message_id))
                            if unreadable_reply:
                                retry_reason = None
                        if stats.failed:
                            cooldown = 300 if stats.backend_setup_error else 60
                        elif path is None and not history.contains(job.peer_id, job.message_id):
                            cooldown = 300
                    except asyncio.CancelledError:
                        raise
                    except RealtimeLookupInvalidated:
                        return  # finally releases the claim without backoff.
                    except preview_policy.PreviewFiltered:
                        await finish_file_write(history.discard_filtered_claim, "default", job.peer_id, job.message_id, token=claim_token)
                    except DownloadLeaseLost:
                        print(f"[监控] 下载租约已失效，放弃保存 {job.title}/{job.message_id}")
                    except (FloodWaitError, FloodPremiumWaitError) as exc:
                        deferred = (pending_transfer if pending_transfer is not None
                                    and pending_transfer.media_server_wait else None)
                        server_wait = max(0, int(exc.seconds))
                        cooldown = max(60, server_wait)
                        print(f"[账号限流] {target}/{job.message_id}；等待{cooldown}秒")
                    except Exception as exc:
                        cooldown = 60
                        print(f"[监控] 下载 {job.title}/{job.message_id} 失败：{exc}")
                    finally:
                        if ticket is not None:
                            ticket.close()
                        if retry_reason:
                            retry = history.finish_media_timeout(
                                "default", job.peer_id, job.message_id, token=claim_token,
                                cooldown=server_wait, downloaded=stats.attempt_bytes,
                                variant=stats.media_variant_key,
                            )
                            if retry is not None:
                                print(f"[{retry_reason}] {job.title}/{job.message_id}｜第{retry.rounds}轮｜{retry.text()}")
                        elif deferred is not None:
                            result = history.finish_server_deferral(
                                "default", job.peer_id, job.message_id, token=claim_token,
                                cooldown=cooldown, downloaded=deferred.attempt_bytes,
                                variant=deferred.media_variant_key,
                            )
                            if result is not None and result.stopped:
                                print(f"[多次限流等待、未完成] {job.title}/{job.message_id}｜已暂停自动重试，请在「多频道监控」的「重试列表…」处理")
                        elif unreadable_reply:
                            retry = finish_monitor_miss(history, "default", job, claim_token, admission)
                            if retry is not None:
                                unreadable_log.add(job, retry)
                        else:
                            history.release_claim(
                                "default", job.peer_id, job.message_id,
                                token=claim_token, cooldown=cooldown,
                            )
                active[key] = asyncio.create_task(transfer())
                slots.file_tasks.track(key, "default", active[key])
                active_jobs[key] = job
                active_slots[key] = slot
                if realtime:
                    realtime_jobs.add(key)
                    if isinstance(ready_dispatch, RealtimeDispatch):
                        active[key].add_done_callback(ready_dispatch.task_done)
                    last_realtime_peer = job.peer_id
                    if borrow:
                        burst.borrowed.add(key)
                else:
                    burst.ordinary_started(key, time.monotonic())
                if tdln_session is not None:
                    tdln_turns.started(job.peer_id)
                claims[key] = token
                pauses[key] = pause
                active_target[key] = item["target"]
                active_started[key] = time.monotonic()
                return True
            finally:
                if key not in active:
                    slots.release(slot)
                    if token is not None:
                        if token is not None:
                            history.release_claim("default", *key, token=token)

        recovery = LocalPublicationRecovery()
        try:
            recovery.kick(history, print)
            await self._ensure_client()
            monitor_tdln_session = await session_key(getattr(self, "settings", None))
            last_lease_refresh = time.monotonic()
            while not self._monitor_download_stop.is_set() or active:
                if not self._monitor_download_stop.is_set():
                    recovery.kick(history, print)
                for line in dispatch_log.drain() + unreadable_log.drain():
                    print(line)
                enabled, baseline = getattr(self, "_monitor_live_throttle_settings", (
                    getattr(self, "_monitor_live_auto_throttle", False),
                    getattr(self, "_monitor_live_speed_kib", 0),
                ))
                configured_workers = getattr(self, "_monitor_live_concurrency", None) or concurrency
                governor.set_flow_ceiling(configured_workers, getattr(self, "_monitor_live_chunks", None) or chunks)
                governor.configure(manual_kib=baseline, enabled=enabled)
                now_lease = time.monotonic()
                finished = [key for key, task in active.items() if task.done()]
                for key in finished:
                    task = active.pop(key)
                    release_slot(key)
                    token = claims.pop(key)
                    was_realtime = key in realtime_jobs
                    realtime_jobs.discard(key)
                    burst.finished(key)
                    capacity_pauses.discard(key)
                    retiring.discard(key)
                    committed.discard(token)
                    active_jobs.pop(key)
                    staged_jobs.discard(key)
                    pauses.pop(key)
                    self._monitor_progress_state(key[0], key[1], "结束")
                    pause_requested_at.pop(key, None)
                    pause_delay_reported.discard(key)
                    paused_since.pop(key, None)
                    target = active_target.pop(key)
                    started_at = active_started.pop(key)
                    if not was_realtime and key not in suspended_accounted:
                        occupied_seconds[target] = (
                            occupied_seconds.get(target, 0.0)
                            + max(0.0, time.monotonic() - started_at)
                        )
                    suspended_accounted.discard(key)
                    try:
                        await task
                    except asyncio.CancelledError:
                        # Independent transfer cancellation must not stop the
                        # scheduler. A coroutine cancelled before its first
                        # step won't have executed its own finally clause.
                        if token is not None:
                            history.release_claim("default", *key, token=token)
                    except Exception as exc:
                        print(f"[监控] 下载任务 {key} 异常：{exc}")
                    finally:
                        slots.finish_suspended("default", key)
                if now_lease - last_lease_refresh >= 30:
                    for key, task in active.items():
                        token = claims[key]
                        # A completed SQLite commit consumes its token before
                        # the coroutine finishes releasing any SSD reservation.
                        if key in retiring or token is None or token in committed:
                            continue
                        if not history.renew_claim("default", *key, token=token):
                            retiring.add(key)
                            task.cancel()
                            print(f"[监控] 下载租约已失效，停止任务 {key}")
                    last_lease_refresh = now_lease
                file_cap = governor.effective_workers
                saved_ordinary = slots.ordinary_capacity("default", configured_workers)
                ordinary_capacity = slots.ordinary_capacity("default", file_cap)
                stopping = self._monitor_download_stop.is_set()
                reserved = slots.reserved_peers()
                rows = self._monitor_rows()
                by_target = {item["target"]: item for item in rows}
                # Existing scheduled permits keep their files running even
                # after the same peer's live lane is activated.
                draining = {key for key in active_slots
                            if key not in realtime_jobs and key not in retiring
                            and comment_media.directly_reserved(by_target.get(active_target[key]), key[0], reserved)}
                # A paused file normally keeps its durable claim while yielding
                # its permit. If an edit removed its lane, however, it could
                # never resume: retire it without deleting the pending row.
                for key, ctl in pauses.items():
                    if key in retiring or key in draining or not ctl.safely_suspended:
                        continue
                    permit = active_slots.get(key)
                    if permit is not None:
                        if not slots.suspend_scheduled(permit):
                            # The GUI may have published a newer plan since our snapshot.
                            draining.add(key)
                            continue
                        active_slots.pop(key)
                    item = by_target.get(active_target[key])
                    if (item is None or item.get("mode") == "realtime"
                            or comment_media.directly_reserved(item, key[0], reserved)
                            or slots.scheduled_lane_removed("default", configured_workers)):
                        retiring.add(key)
                        active[key].cancel()
                        print(f"[调度] {active_target[key]} 的暂停任务已返回队列｜普通下载名额或监控目标已变更")
                for key in draining:
                    if pauses[key].requested:
                        pauses[key].resume()
                        burst.preempted.discard(key)
                        capacity_pauses.discard(key)
                if stopping:
                    # With no new work admitted, finish parked files within
                    # the effective account ceiling even after a budget cut.
                    for key, ctl in pauses.items():
                        if key in retiring or not ctl.requested:
                            continue
                        if key not in active_slots:
                            slot = slots.resume_for_stop("default", file_cap, key)
                            if slot is None:
                                continue
                            active_slots[key] = slot
                        ctl.resume()
                        burst.preempted.discard(key)
                        self._monitor_progress_state(key[0], key[1], "恢复中")
                    self._monitor_active_transfers = len(active_slots)
                    self._monitor_total_transfers = len(active)
                    if active:
                        await asyncio.wait(active.values(), timeout=0.25,
                                           return_when=asyncio.FIRST_COMPLETED)
                    continue
                # Paused wall time must not count as occupied transfer time.
                for key, ctl in pauses.items():
                    if (key not in retiring and key not in active_slots and ctl.suspended
                            and key not in suspended_accounted):
                        paused_since[key] = time.monotonic()
                        pause_requested_at.pop(key, None)
                        pause_delay_reported.discard(key)
                        self._monitor_progress_state(key[0], key[1], "已暂停")
                        target = active_target[key]
                        occupied_seconds[target] = (
                            occupied_seconds.get(target, 0.0)
                            + max(0.0, time.monotonic() - active_started[key])
                        )
                        suspended_accounted.add(key)
                        channel = next(
                            (item for item in self._monitored if item["target"] == target),
                            None,
                        )
                        dispatch_log.add(
                            "paused", (channel.get("name") or target) if channel else target
                        )
                # A server-side GetFileRequest may still be waiting on Telegram
                # when a pause is requested. Explain a delayed handoff once,
                # instead of silently appearing to ignore priority.
                for key, requested_at in list(pause_requested_at.items()):
                    ctl = pauses.get(key)
                    if ctl is None or key not in active_slots or not ctl.requested or key in retiring:
                        pause_requested_at.pop(key, None)
                        continue
                    if (time.monotonic() - requested_at >= 5.0
                            and key not in pause_delay_reported):
                        pause_delay_reported.add(key)
                        print(
                            f"[调度] 等待暂停 {active_target[key]} 的下载任务｜"
                            "当前网络请求尚未到安全暂停点，优先任务暂时等待"
                        )
                running_keys = list(active_slots)
                ordinary_running = [key for key in running_keys if key not in realtime_jobs]
                if not any(ctl.suspended or ctl.requested for ctl in pauses.values()):
                    priority_logged = False
                self._monitor_active_transfers = len(running_keys)
                self._monitor_total_transfers = len(active)
                if not ordinary_capacity:
                    already_paused = {
                        key for key, ctl in pauses.items()
                        if ctl.requested and key not in realtime_jobs and key not in retiring
                    }
                    capacity_pauses.update(already_paused)
                    burst.preempted.difference_update(already_paused)
                if not ordinary_capacity or (ordinary_capacity < saved_ordinary and ordinary_capacity < file_cap):
                    ranked = sorted(ordinary_running, key=lambda key: (
                        int(by_target.get(active_target[key], {}).get("priority", 0)),
                        active_started[key],
                    ))
                    for key in pause_excess_scheduled(
                        ranked, ordinary_capacity, pauses, burst.preempted,
                        excluded=staged_jobs | retiring | draining | {k for k in ranked if claims[k] in committed},
                    ):
                        pause_requested_at.setdefault(key, time.monotonic())
                        if not ordinary_capacity:
                            capacity_pauses.add(key)
                recovering = capacity_pauses - retiring
                if scan_gate is not None:
                    scan_gate.publish(not ordinary_capacity or bool(recovering))
                live = getattr(self, "_realtime_ready", ())
                after_peer = last_realtime_peer if file_cap < configured_workers else None

                def fill_live(*, before_race=False):
                    return launch_realtime(
                        self._monitored, live, slots, history, "default", file_cap, active, burst,
                        lambda item, job, borrow, turn: launch(item, job, file_cap, realtime=True,
                                                              borrow=borrow, turn=turn),
                        after_peer=after_peer, before_race=before_race,
                    )

                fresh = start_fresh(live, slots, "default", file_cap, active, burst, True)
                if fresh is RACE_WAITING:
                    if fill_live(before_race=True) or self._monitor_download_stop.is_set():
                        self._monitor_active_transfers = len(active_slots)
                        continue
                    fresh = start_fresh(live, slots, "default", file_cap, active, burst)
                if fresh is not None:
                    key, permit, push = fresh
                    pause = MonitorPause()
                    flow = MonitorFlow(pause=pause, limiter=limiter, chunks=lambda: governor.effective_chunks)
                    active[key] = asyncio.create_task(transfer_push(
                        push, ready=live, slots=slots, client=self.client, account="default", path=history.path,
                        root=self.settings.download_dir, flow=flow, log=print,
                        on_saved=self._log_download, on_progress=self._update_download_progress,
                    ))
                    slots.file_tasks.track(key, "default", active[key], unqueued_job=push.job)
                    if isinstance(live, RealtimeDispatch):
                        active[key].add_done_callback(live.task_done)
                    active_jobs[key] = push.job
                    active_slots[key] = permit
                    claims[key] = None
                    pauses[key] = pause
                    active_target[key] = push.item["target"]
                    active_started[key] = time.monotonic()
                    realtime_jobs.add(key)
                    last_realtime_peer = key[0]
                    self._monitor_active_transfers = len(active_slots)
                    continue
                if file_cap < configured_workers and slots.base_in_use("default") >= file_cap:
                    await wait_for_work(0.25)
                    continue
                if fill_live():
                    self._monitor_active_transfers = len(active_slots)
                    continue
                overflow = list(realtime_candidates(
                    self._monitored, live, slots, history, "default",
                    file_cap, active, borrow=True, after_peer=after_peer,
                )) if ordinary_capacity else []
                if not overflow or burst.ordinary_turn:
                    burst.withdraw(pauses, active_slots, retiring)
                if not overflow and not burst.borrowed:
                    burst.no_ordinary_demand()
                if not burst.ordinary_turn:
                    manual_turn_until = 0.0

                def launch_overflow():
                    return any(launch(item, job, file_cap, realtime=True, borrow=True)
                               for item, job in overflow)

                if overflow and not burst.ordinary_turn:
                    if launch_overflow():
                        self._monitor_active_transfers = len(active_slots)
                        continue
                    # SSD staging may own cache capacity needed by the next
                    # realtime file, and existing manual permits are not ours.
                    if not slots.available("default", file_cap):
                        victims = sorted(
                            (key for key in ordinary_running if key not in staged_jobs
                             and key not in retiring and key not in draining and claims[key] not in committed),
                            key=lambda key: (
                                int(by_target.get(active_target[key], {}).get("priority", 0)),
                                active_started[key],
                            ),
                        )
                        victim = burst.request(pauses, victims, time.monotonic())
                        if victim is not None:
                            pause_requested_at[victim] = time.monotonic()
                    # Do not fill the next freed ordinary slot with another
                    # scheduled file while there is eligible live overflow.
                    await wait_for_work(0.1 if burst.preempted else 0.25)
                    continue
                # Preserve existing manual priority for *ordinary* monitor
                # work; real-time can independently use its reserved slot.
                manual_busy = (getattr(self, "_download_owner", DEFAULT_ACCOUNT) == DEFAULT_ACCOUNT
                               and self._download_future is not None and not self._download_future.done())
                # An active manual batch polls for ordinary permits every
                # 100 ms. On a sustained-burst return turn give it a chance
                # to take the freed permit, but don't wait for its next page.
                if (overflow and burst.ordinary_turn and manual_busy
                        and slots.available("default", file_cap)):
                    if manual_turn_until == 0.0:
                        manual_turn_until = time.monotonic() + 0.25
                    if time.monotonic() < manual_turn_until:
                        await wait_for_work(0.1)
                        continue
                else:
                    manual_turn_until = 0.0
                if recovering:
                    if ordinary_capacity and not manual_busy:
                        for key in sorted(recovering, key=lambda key: paused_since.get(key, float("inf"))):
                            if key in active_slots or key not in paused_since:
                                continue
                            slot = slots.acquire("default", file_cap, file_key=key, scheduled_monitor=True)
                            if slot is None:
                                continue
                            resume_scheduled(key, slot, by_target[active_target[key]])
                            capacity_pauses.discard(key)
                            break
                    await wait_for_work(0.1)
                    continue
                pending = []
                if ordinary_capacity:
                    candidates = sorted(
                        (
                            item for item in rows
                            if item.get("mode") != "realtime"
                            and not comment_media.directly_reserved(item, item.get("peer_id"), reserved)
                            and (item["enabled"] or any(
                                key not in retiring and key not in active_slots and ctl.suspended
                                and active_target[key] == item["target"]
                                and (not manual_busy or key in burst.preempted)
                                for key, ctl in pauses.items()
                            ))
                        ),
                        key=lambda item: -int(item.get("priority", 0)),
                    )
                    channel_jobs = []
                    for item in candidates:
                        suspended_jobs = [
                            active_jobs[key] for key, ctl in pauses.items()
                            if key not in retiring and key not in active_slots and ctl.suspended
                            and active_target[key] == item["target"]
                            and (not manual_busy or key in burst.preempted)
                            and slots.file_available(key, resuming="default")
                        ]
                        if suspended_jobs:
                            channel_jobs.append((item, suspended_jobs))
                            continue  # Resume all paused files before new ones at this priority.
                        if not item["enabled"] or manual_busy:
                            continue  # Only finish an already-started disabled channel.
                        enabled_kinds = {
                            value.strip() for value in item.get("types", "photo,video").split(",")
                            if value.strip()
                        }
                        peer = item.get("peer_id")
                        if peer:
                            eligible_jobs = history.pending_for_peer(
                                peer, account_id="default", limit=16,
                                kinds=enabled_kinds, **comment_media.route_filter(item, "default"),
                            )
                        elif "comment_parent" in item:
                            continue  # Not yet resolved for this account/enrollment.
                        else:
                            eligible_jobs = history.pending_for_target(
                                item["target"], limit=16, account_id="default",
                                kinds=enabled_kinds,
                            )
                        jobs = [
                            job for job in eligible_jobs if not comment_media.directly_reserved(item, job.peer_id, reserved)
                            and (key := (job.peer_id, job.message_id)) not in active and slots.file_available(key)
                        ]
                        if jobs:
                            channel_jobs.append((item, jobs))
                    pending = tdln_turns.candidates(
                        channel_jobs, slots, tdln_batches, monitor_tdln_session, history, paused_since,
                        can_fill=slots.available("default", file_cap),
                    )
                    # Staged transfers may hold the SSD reservation for the
                    # entire file. Pausing one while starting another could
                    # make the new transfer wait for that paused reservation.
                    # With staging, switch priorities only at the next free slot.
                    if pending and not staged_jobs and len(ordinary_running) >= ordinary_capacity:
                        high_priority = max(int(item.get("priority", 0)) for item, _ in pending)
                        priority_by_target = {
                            item["target"]: int(item.get("priority", 0))
                            for item in candidates
                        }
                        transitioning = any(
                            ctl.requested and key in active_slots and key not in retiring
                            for key, ctl in pauses.items()
                        )
                        victims = [
                            key for key in ordinary_running
                            if key not in retiring and key not in draining and claims[key] not in committed
                            and pauses[key].in_transfer and not pauses[key].requested
                            and priority_by_target.get(active_target[key], 0) < high_priority
                        ]
                        if victims and not transitioning:
                            victim = min(
                                victims,
                                key=lambda key: (
                                    priority_by_target.get(active_target[key], 0),
                                    active_started[key],
                                ),
                            )
                            pauses[victim].pause()
                            pause_requested_at[victim] = time.monotonic()
                            await wait_for_work(0.1)
                            continue
                    if not slots.available("default", file_cap):
                        await wait_for_work(0.25)
                        continue
                    active_counts: dict[str, int] = {}
                    current_occupied = dict(occupied_seconds)
                    now = time.monotonic()
                    for key, target in active_target.items():
                        if key in realtime_jobs or key not in active_slots:
                            continue
                        active_counts[target] = active_counts.get(target, 0) + 1
                        current_occupied[target] = (
                            current_occupied.get(target, 0.0)
                            + max(0.0, now - active_started[key])
                        )
                    selected = None
                    if pending:
                        # Strict priority: never resume or start a lower-rank
                        # job while any higher-rank file is still running or
                        # queued. At the winning rank, paused jobs get the
                        # first slot, before new media from the same rank.
                        highest = max(int(item.get("priority", 0)) for item, _ in pending)
                        highest_running = max(
                            (
                                int(next(
                                    (item.get("priority", 0) for item in candidates
                                     if item["target"] == active_target[key]), 0
                                ))
                                for key in ordinary_running
                            ),
                            default=None,
                        )
                        if highest_running is not None and highest_running > highest:
                            if overflow:
                                burst.no_ordinary_demand()
                                if launch_overflow():
                                    self._monitor_active_transfers = len(active_slots)
                                    continue
                            await wait_for_work(0.25)
                            continue  # Higher-priority transfer has not finished yet.
                        matching = [
                            pair for pair in pending
                            if int(pair[0].get("priority", 0)) == highest
                        ]
                        suspended_first = [
                            pair for pair in matching
                            if (pair[1].peer_id, pair[1].message_id) in paused_since
                        ]
                        if suspended_first:
                            selected = min(
                                suspended_first,
                                key=lambda pair: paused_since[
                                    (pair[1].peer_id, pair[1].message_id)
                                ],
                            )
                        else:
                            selected = choose_monitor_download(matching, active_counts, current_occupied)
                    if selected is not None:
                        item, job = selected
                        key = (job.peer_id, job.message_id)
                        if key in active:
                            slot = slots.acquire("default", file_cap, file_key=key, scheduled_monitor=True)
                            if slot is None:
                                await wait_for_work(0.25)
                                continue
                            resume_scheduled(key, slot, item)
                            continue
                        if not launch(item, job, file_cap):
                            await wait_for_work(0.03)
                            continue
                        self._monitor_active_transfers = len(running_keys) + 1
                        if not priority_logged and any(ctl.suspended for ctl in pauses.values()):
                            high_name = item.get("name") or item["target"]
                            print(f"[调度] {high_name}：已插队开始下载｜低优先级任务稍后恢复")
                            priority_logged = True
                        continue
                if overflow and not pending:
                    # A return turn is only for eligible ordinary work.
                    burst.no_ordinary_demand()
                    if launch_overflow():
                        self._monitor_active_transfers = len(active_slots)
                        continue
                await wait_for_work(0.25 if active else 1)
        finally:
            for line in dispatch_log.drain(force=True):
                print(line)
            # Graceful shutdown drained this set above. If the worker itself
            # was cancelled or failed, cancel any transfer it can no longer renew.
            for key, task in active.items():
                if key not in retiring and claims[key] not in committed and not task.done():
                    task.cancel()
            if active:
                await asyncio.gather(*active.values(), return_exceptions=True)
            for line in unreadable_log.drain(force=True):
                print(line)
            for key in active:
                release_slot(key)
                self._monitor_progress_state(key[0], key[1], "结束")
            self._monitor_active_transfers = 0
            self._monitor_total_transfers = 0
            try:
                for key, token in claims.items():
                    if token is not None:
                        history.release_claim("default", *key, token=token)
            finally:
                for key in active:
                    slots.finish_suspended("default", key)
                recovery.stop()
                history.close()
                if self._monitor_throttle is governor:
                    self._monitor_throttle = None
                self._monitor_worker_wake = None
                self._monitor_worker_task = None

    def _build_gallery_tab(self, parent=None):
        tk, ttk = self.tk, self.ttk
        p = self._px
        frame = ttk.Frame(self.root if parent is None else parent)

        ctrl = ttk.Frame(frame)
        ctrl.pack(side="top", fill="x")
        ttk.Label(ctrl, text="加载数量").pack(side="left")
        ttk.Entry(ctrl, textvariable=self.g_limit, width=6).pack(side="left", padx=p(8))
        self.load_gallery_btn = ttk.Button(ctrl, text="加载媒体", command=self.on_load_gallery)
        self.load_gallery_btn.pack(side="left")
        ttk.Button(ctrl, text="全选", command=lambda: self._gallery_set_all(True)).pack(
            side="left", padx=(p(16), 0))
        ttk.Button(ctrl, text="全不选", command=lambda: self._gallery_set_all(False)).pack(
            side="left", padx=(p(8), 0))
        self.save_sel_btn = ttk.Button(ctrl, text="保存所选", style="Accent.TButton",
                                       command=self.on_save_selected)
        self.save_sel_btn.pack(side="right")

        types = ttk.Frame(frame)
        types.pack(side="top", fill="x", pady=(p(8), 0))
        ttk.Label(types, text="媒体类型").pack(side="left", padx=(0, p(10)))
        for label, variable in (("图片", self.type_photo), ("视频", self.type_video), ("GIF", self.type_anim)):
            ttk.Checkbutton(types, text=label, variable=variable).pack(side="left", padx=(0, p(12)))
        ttk.Label(types, text="勾选会同步到「批量下载」「按链接下载」", style="Muted.TLabel").pack(side="left")

        wrap = ttk.Frame(frame)
        wrap.pack(side="top", fill="both", expand=True, pady=(p(8), 0))
        self.gallery_canvas = tk.Canvas(
            wrap, height=p(160), background=ui_theme.PANEL, highlightthickness=1,
            highlightbackground=ui_theme.BORDER, highlightcolor=ui_theme.BORDER,
        )
        vbar = ttk.Scrollbar(wrap, orient="vertical", command=self.gallery_canvas.yview)
        self.gallery_canvas.configure(yscrollcommand=ui_theme.auto_hide(
            vbar, lambda: vbar.pack(side="right", fill="y", padx=(p(2), 0),
                                    before=self.gallery_canvas)))
        self.gallery_canvas.pack(side="left", fill="both", expand=True)
        self.gallery_inner = ttk.Frame(self.gallery_canvas, style="Card.TFrame", padding=p(6))
        self.gallery_canvas.create_window((0, 0), window=self.gallery_inner, anchor="nw")
        self.gallery_inner.bind(
            "<Configure>",
            lambda e: self.gallery_canvas.configure(scrollregion=self.gallery_canvas.bbox("all")),
        )
        self.gallery_canvas.bind("<Configure>", lambda _event: self._layout_gallery(), add="+")
        self._populate_gallery([])
        return frame

    def _make_thumb_image(self, thumb: bytes | None):
        if not thumb:
            return None
        try:
            import io

            from PIL import Image, ImageTk

            image = Image.open(io.BytesIO(thumb))
            image.thumbnail((130, 130))
            return ImageTk.PhotoImage(image)
        except Exception:
            return None

    def _gallery_set_all(self, value: bool) -> None:
        for var, _item in self.gallery_cells:
            var.set(value)

    def _populate_gallery(self, items: list) -> None:
        for child in self.gallery_inner.winfo_children():
            child.destroy()
        self.gallery_cells = []
        self._thumb_refs = []
        self._gallery_widgets = []
        self._gallery_columns = None
        tk, ttk = self.tk, self.ttk
        p = self._px
        for item in items:
            cell = ttk.Frame(self.gallery_inner, style="Cell.TFrame", padding=p(6))
            image = self._make_thumb_image(item.thumb)
            if image is not None:
                self._thumb_refs.append(image)
                thumb_label = ttk.Label(cell, image=image, style="Card.TLabel")
            else:
                thumb_label = ttk.Label(cell, text=f"[{item.kind}]", width=16, anchor="center",
                                        style="Card.TLabel")
            thumb_label.pack()
            var = tk.BooleanVar(value=False)
            caption = f"{item.kind}  #{item.id}"
            ttk.Checkbutton(cell, text=caption, variable=var, style="Card.TCheckbutton").pack(
                pady=(p(4), 0))
            self.gallery_cells.append((var, item))
            self._gallery_widgets.append(cell)
        if not items:
            ttk.Label(self.gallery_inner, style="Card.TLabel", foreground=ui_theme.MUTED,
                      text="还没有媒体。选好左侧频道后点「加载媒体」预览图片和视频。").grid(
                row=0, column=0, padx=p(8), pady=p(8))
        self._layout_gallery()

    def _layout_gallery(self) -> None:
        """Fill the available width with thumbnail cells, reflowing on resize."""
        widgets = getattr(self, "_gallery_widgets", None)
        if not widgets:
            return
        p = self._px
        canvas_width = self.gallery_canvas.winfo_width()
        if canvas_width <= 1:
            columns = 4
        else:
            cell_width = max(widget.winfo_reqwidth() for widget in widgets) + 2 * p(4)
            columns = max(1, (canvas_width - 2 * p(6)) // max(1, cell_width))
        if columns == getattr(self, "_gallery_columns", None):
            return
        self._gallery_columns = columns
        for index, widget in enumerate(widgets):
            row, column = divmod(index, columns)
            widget.grid(row=row, column=column, padx=p(4), pady=p(4), sticky="n")

    def _start_link_download(self):
        if not self._account_deleting(self._selected_view_account()):
            super()._start_link_download()

    def _manual_account_blocked(self, account: str) -> bool:
        """In-memory checks only: also used by Bot workers after admission."""
        return (self._account_deleting(account)
                or account in getattr(self, "_account_cleanup_pending", ())
                or account in getattr(self, "_removed_account_ids", ()))

    def _pin_manual_action(self, account=None, *, quiet=False):
        account = account if account is not None else self._selected_view_account()
        if self._manual_account_blocked(account):
            return None
        if account == DEFAULT_ACCOUNT:
            return ManualAction(account, getattr(self, "client", None), None, getattr(self, "settings", None))
        runtime = self._extra_runtimes.get(account)
        if (runtime is None or runtime.client is None or not runtime.status.startswith("已连接")
                or runtime.stop_event.is_set()):
            if not quiet:
                self.messagebox.showinfo("当前账号未连接", "请先恢复当前账号的 Telegram 登录。")
            return None
        try:
            settings = load_settings(env_path=self._account_registry.env_path(account),
                                     session_path=self._account_registry.session_path(account))
        except (ValueError, OSError) as exc:
            if not quiet:
                self.messagebox.showwarning("当前账号设置", str(exc))
            return None
        return ManualAction(account, runtime.client, runtime, settings)

    def _submit_manual(self, job, button, work, *, transfer=False, return_result=False):
        if (getattr(self, "_closing", False) or self._manual_account_blocked(job.account)
                or self._task_running(button)):
            return
        if transfer and self._manual_transfer_busy():
            return
        jobs = getattr(self, "_manual_jobs", None)
        if jobs is None:
            jobs = self._manual_jobs = {}
        job_key = button if button is not None else object()
        if return_result and job_key in jobs:
            # A completed Bot future can still have a Tk retirement pending.
            return
        if transfer:
            self._stop_download = job.stop
            self._download_owner = job.account
        job.transfer = transfer
        jobs[job_key] = job

        async def run():
            task = job.task = asyncio.current_task()
            token = current_account_id.set(job.account)
            try:
                await job.bind(self)
                if (job.interrupted.is_set() or getattr(self, "_closing", False)
                        or self._manual_account_blocked(job.account)):
                    raise asyncio.CancelledError
                if job.runtime is not None:
                    job.runtime.manual_actions.add(job)
                if transfer:
                    self._download_task = task
                return await work(job.client, job.settings)
            except asyncio.CancelledError:
                if return_result:
                    raise
                self._log("[下载] 已取消浏览媒体、解析或手动下载任务；已保存的文件不会删除\n")
            except Exception as exc:
                if return_result:
                    raise
                self._log(f"[手动操作] 失败：{exc}\n")
            finally:
                if job.runtime is not None:
                    job.runtime.manual_actions.discard(job)
                if transfer and getattr(self, "_download_task", None) is task:
                    self._download_task = None
                current_account_id.reset(token)
                job.task = None

        try:
            future = self._run_task(run(), button, error_owner=job.account if return_result else None)
        except BaseException:
            jobs.pop(job_key, None)
            raise
        if future is None:
            jobs.pop(job_key, None)
            return
        if transfer:
            self._download_future = future

        def finished(_future):
            def retire():
                if jobs.get(job_key) is job:
                    jobs.pop(job_key)
                if getattr(self, "_closing", False):
                    self._finish_close()
            self.root.after(0, retire)
        future.add_done_callback(finished)
        return future

    def _install_bot_page(self, notebook):
        # Static composition: no network operation, discovery or third-party plugins.
        from tgdl.miaomiao_bridge import run_queued_batch
        from tgdl.miaomiao_queue import SOURCE_KEY

        self._register_download_source(SOURCE_KEY, run_queued_batch)
        self._bot_page = self.ttk.Frame(notebook)
        notebook.insert(3, self._bot_page, text="Bot")
        # A private task owner for the existing button-based scan lifecycle.
        # No launcher is shown in the link download page.
        self._miaomiao_button = self.ttk.Button(self._bot_page)
        notebook.bind("<<NotebookTabChanged>>", self._open_miaomiao_trial, add="+")

    def _open_miaomiao_trial(self, _event=None):
        from tgdl.miaomiao_ui import MiaomiaoDialog
        from tgdl.miaomiao_bridge import submit_batch
        from tgdl.miaomiao_preferences import BotPreferences

        account = self._selected_view_account()
        page = getattr(self, "_bot_page", None)
        if (page is None or self.feature_tabs.select() != str(page)
                or getattr(self, "_closing", False) or self._manual_account_blocked(account)
                or getattr(self, "_miaomiao_opening", None) is not None):
            return
        self._miaomiao_opening = account
        try:
            current = getattr(self, "_miaomiao_dialog", None)
            if current is not None and current.window.winfo_exists():
                if self._miaomiao_dialog_account == account:
                    return
                if current._confirming:
                    self.root.after(100, self._open_miaomiao_trial)
                    return
                current.close()
                if current.window.winfo_exists():
                    self.root.after(100, self._open_miaomiao_trial)
                    return
            if self._selected_view_account() != account or self._closing:
                return
            self._miaomiao_dialog = MiaomiaoDialog(
                page, account_identity.label(account),
                lambda action, **options: self._submit_miaomiao_trial(account, action, **options),
                interrupt=self._interrupt_miaomiao_trial,
                batch_submit=lambda action, **options: submit_batch(self, account, action, **options),
                embedded=True, preferences=BotPreferences(data_dir(), account),
                account_current=lambda: (not self._closing and self._selected_view_account() == account
                                         and not self._manual_account_blocked(account)),
                layout_changed=getattr(self, "_queue_bot_layout", None),
            )
            self._miaomiao_dialog.window.pack(fill="both", expand=True)
            self._miaomiao_dialog_account = account
        finally:
            self._miaomiao_opening = None

    def _interrupt_miaomiao_trial(self, cancel):
        # Only interrupt this request. Cancelling the Future directly would
        # retire the job before its coroutine finishes cleaning up.
        job = getattr(self, "_manual_jobs", {}).get(self._miaomiao_button)
        if job is not None and job.stop is cancel:
            job.cancel()

    def _submit_miaomiao_trial(self, account, action, *, bot, folders, keywords,
                               expected_bot_id, status, cancel, generation=0, scope=None, plugin_pin=None):
        from tgdl.miaomiao_bridge import CatalogScope, LoginPin, telegram_id
        from tgdl.miaomiao_bot import list_folders, scan_folders
        from tgdl.miaomiao_preferences import BotPreferences

        def rejected(message):
            result = concurrent.futures.Future()
            result.set_exception(TGDLInputError(message))
            return result

        if self._selected_view_account() != account or self._manual_account_blocked(account):
            return rejected("当前账号已切换，请关闭此窗口后重新打开")
        if ((action == "folders" and (folders or expected_bot_id is not None))
                or (action == "preview" and (len(folders) != 1 or not expected_bot_id))
                or action not in ("folders", "preview")):
            return rejected("试跑只支持读取 Bot 目录和检查一个已选文件夹")
        job = self._pin_manual_action()
        if job is None or job.client is None:
            return rejected("请先登录当前 Telegram 账号")
        if job.account != account or self._selected_view_account() != account:
            return rejected("当前账号已切换，请关闭此窗口后重新打开")
        job.stop = cancel
        prefs = BotPreferences(data_dir(), account)

        async def run(client, _settings):
            if cancel.is_set():
                raise asyncio.CancelledError
            plugin = await finish_file_write(prefs.require, plugin_pin)
            if scope is not None and scope.plugin_pin != plugin.pin:
                raise TGDLInputError("插件已切换，请重新读取文件夹。")
            if cancel.is_set():
                raise asyncio.CancelledError
            if action == "folders":
                user = await telegram_id(client)
                if cancel.is_set() or not job.current(self):
                    raise asyncio.CancelledError
                login = LoginPin.capture(self, job, user)
                catalog = await list_folders(
                    client, bot, plugin=plugin, progress=status,
                    cancelled=lambda: cancel.is_set() or not login.current())
                result = CatalogScope(catalog, account, user, bot, generation, Path(_settings.download_dir),
                                      login, plugin.pin, account_identity.label(account))
                result.require_current()
                return result
            if scope is not None:
                scope.require_current()
            if scope is not None and (
                    scope.account_id != account or scope.bot_username != bot
                    or scope.catalog.bot_id != expected_bot_id or folders[0] not in scope.catalog.folders
                    or scope.telegram_id != await telegram_id(client) or not job.current(self)):
                raise TGDLInputError("账号或目录已改变，请重新读取文件夹。")
            return await scan_folders(
                client, bot, folders, keywords, expected_bot_id=expected_bot_id, plugin=plugin,
                progress=status, cancelled=cancel.is_set,
            )

        return (self._submit_manual(job, self._miaomiao_button, run, return_result=True)
                or rejected("已有 Bot 操作，或 TGD 正在关闭"))

    def _manual_busy_notice(self):
        owner = getattr(self, "_download_owner", DEFAULT_ACCOUNT)
        viewer = self._selected_view_account()
        token = current_account_id.set(viewer)
        try:
            suffix = ("请先完成或取消当前任务。" if viewer == owner else
                      f"请等账号 {account_identity.label(owner)} 的任务完成，或切到该账号取消。")
            self._log("[下载] 已有下载任务在执行，" + suffix + "\n")
        finally:
            current_account_id.reset(token)

    def _manual_transfer_busy(self):
        future = getattr(self, "_download_future", None)
        return future is not None and not future.done()

    def _manual_options(self, job):
        if job.account == DEFAULT_ACCOUNT:
            return self._media_options()
        s = job.settings
        return s.media_concurrency, s.media_retries, s.chunk_concurrency

    def _manual_progress(self, account):
        prefix = "" if account == DEFAULT_ACCOUNT else account + ":"
        def progress(key, label, done, total, state, *rate):
            self._update_download_progress(f"{prefix}manual:{key}", label, done, total, state, *rate)
        return progress

    def _clear_manual_gallery(self):
        self._gallery_generation = getattr(self, "_gallery_generation", 0) + 1
        self._gallery_source = self._gallery_target = None
        stale = getattr(self, "_manual_jobs", {}).get(self.load_gallery_btn)
        if stale is not None:
            stale.cancel()
        self._populate_gallery([])
        self._gallery_entity = None
        self._gallery_title = ""

    def _gallery_target_changed(self, *_):
        target = getattr(self, "_gallery_target", None)
        if target is not None and target != self._selected_target():
            self._clear_manual_gallery()

    def on_load_gallery(self) -> None:
        if self._task_running(self.load_gallery_btn) or self._channel_list_hidden():
            return
        job = self._pin_manual_action()
        if job is None:
            return
        target = self._selected_target()
        if not target:
            self.messagebox.showwarning("未选择", "请先在左侧列表选一个群组 / 频道，或在列表下方手动输入。")
            return
        limit_raw = self.g_limit.get().strip()
        types_raw = self._types_string()
        self._gallery_target_changed()
        self._gallery_target = target
        generation = self._gallery_generation = getattr(self, "_gallery_generation", 0) + 1

        async def load(client, _settings):
            entity = await resolve_channel(client, target)
            title = getattr(entity, "title", None) or getattr(entity, "username", None) or str(target)
            print(f"正在加载「{title}」的媒体缩略图…")
            items = await list_media(client, entity, limit=int(limit_raw) if limit_raw else 60,
                                     types=set(types_raw.split(",")) if types_raw else None)
            def apply():
                if (not self._closing and generation == self._gallery_generation
                        and self._selected_view_account() == job.account and job.current(self)
                        and self._selected_target() == target and not job.interrupted.is_set()):
                    self._gallery_source = job
                    self._gallery_entity, self._gallery_title = entity, title
                    self._populate_gallery(items)
            self.root.after(0, apply)
            print(f"已加载 {len(items)} 个媒体。")
        self._submit_manual(job, self.load_gallery_btn, load)

    def on_save_selected(self) -> None:
        if self._manual_transfer_busy():
            self._manual_busy_notice()
            return
        job = self._pin_manual_action()
        if job is None:
            return
        source = getattr(self, "_gallery_source", None)
        if source is not None and (source.account != job.account or not source.current(self)
                                   or self._selected_target() != self._gallery_target):
            self._clear_manual_gallery()
            self.messagebox.showinfo("媒体列表已过期", "请重新加载当前频道的媒体。")
            return
        selected = [item for var, item in self.gallery_cells if var.get()]
        if not selected:
            self.messagebox.showwarning("未选择", "请先勾选要保存的图片/视频。")
            return
        concurrency, retries, chunks = self._manual_options(job)
        if not self._manual_capacity_available(job.account, concurrency):
            return
        entity, title = self._gallery_entity, self._gallery_title
        async def save(client, settings):
            await save_items(client, selected, download_dir=settings.download_dir,
                             title=title or "gallery", entity=entity, concurrency=concurrency,
                             retries=retries, chunk_concurrency=chunks,
                             temp_download_dir=settings.temp_download_dir,
                             on_progress=self._manual_progress(job.account),
                             on_saved=lambda detail: self._log_download(f"[手动下载] {detail}"),
                             gui_slots=getattr(self, "_slots", None), stop_event=job.stop,
                             account_id=job.account)
            print("保存完成。点窗口底部的「打开文件夹」查看。")
        self._submit_manual(job, self.save_sel_btn, save, transfer=True)

    def _build_download_tab(self, parent=None):
        ttk = self.ttk
        p = self._px
        frame = ttk.Frame(self.root if parent is None else parent)
        ttk.Label(frame, text="把左侧选中的频道按条件下载一次。自动任务请使用「多频道监控」。",
                  style="Muted.TLabel").grid(row=0, column=0, columnspan=3, sticky="w", pady=(0, p(10)))
        ttk.Label(frame, text="媒体类型").grid(row=1, column=0, sticky="w", pady=p(4))
        types = ttk.Frame(frame)
        types.grid(row=1, column=1, columnspan=2, sticky="w", padx=(p(10), 0), pady=p(4))
        for label, variable in (("图片", self.type_photo), ("视频", self.type_video), ("GIF", self.type_anim)):
            ttk.Checkbutton(types, text=label, variable=variable).pack(side="left", padx=(0, p(12)))
        ttk.Label(frame, text="数量上限").grid(row=2, column=0, sticky="w", pady=p(4))
        ttk.Entry(frame, textvariable=self.dl_limit, width=10).grid(
            row=2, column=1, sticky="w", padx=(p(10), p(8)), pady=p(4))
        ttk.Label(frame, text="留空 = 不限", style="Faint.TLabel").grid(row=2, column=2, sticky="w")
        self.download_btn = ttk.Button(frame, text="下载所选", style="Accent.TButton",
                                       command=self.on_download)
        self.download_btn.grid(row=3, column=0, columnspan=3, sticky="w", pady=(p(12), 0))
        frame.columnconfigure(2, weight=1)
        return frame

    def _refresh_tdln_controls(self, values):
        widgets = getattr(self, "_tdln_incompatible_widgets", ())
        if not widgets:
            return
        enabled = tdln_requested(values.get("tdln_enabled", ""), values.get("tdln_executable", ""))
        locked = tdln_controls_locked(values)
        for widget in widgets:
            widget.configure(state="disabled" if locked else "normal")
        conflicts = tdln_control_conflicts(values) if enabled else ()
        label = "tdln：未启用"
        if locked:
            label = "tdln：已启用（仅定时下载，切换内核需重启）"
        elif conflicts:
            label = "tdln：未启用，设置冲突：" + "、".join(conflicts)
        self._tdln_status.configure(text=label)

    def _save_tdln_settings(self, path, values, parent, *, confirmed_controls=False) -> bool:
        try:
            saved = read_env_values(path)
            enabled = tdln_requested(values.get("tdln_enabled", ""), values["tdln_executable"])
            values = {**values, "tdln_enabled": "1" if enabled else "0"}
            edits = tdln_control_edits(saved, enabled=enabled, confirmed=confirmed_controls)
            if enabled:
                exe, data, namespace = parse_tdln_config(
                    values["tdln_executable"], values["tdln_data_dir"], values["tdln_namespace"],
                )
                if exe is None or not exe.is_file():
                    raise ValueError("找不到 tdln 程序，请选择已解压的 tdln.exe。")
                if data is not None and not data.is_dir():
                    raise ValueError("找不到 tdln 数据目录，请选择已有的目录。")
                values["tdln_namespace"] = namespace
            update_env({**values, **edits}, path, partial=True)
        except (ValueError, OSError) as exc:
            self.messagebox.showwarning("tdln 下载内核", f"未保存：{exc}", parent=parent)
            return False
        self._refresh_tdln_controls({**saved, **values, **edits})
        if "media_speed_kib" in edits:
            if not hasattr(self, "_tdln_restart_pending"):
                self._tdln_restart_pending = set()
            self._tdln_restart_pending.add(self._selected_view_account())
            self.media_speed_kib_var.set(edits["media_speed_kib"])
            self.monitor_auto_throttle_var.set(parse_monitor_auto_throttle(edits["monitor_auto_throttle"]))
            self.temp_download_dir_var.set(edits["temp_download_dir"])
        return True

    def _open_tdln_settings(self):
        from tgdl.tdln_login_dialog import TdlnSetupDialog

        if current := getattr(self, "_tdln_setup_dialog", None):
            current.win.lift()
            return
        account = self._selected_view_account()
        if self._account_deleting(account):
            return
        path = self._account_registry.env_path(account)
        try:
            saved = read_env_values(path)
        except (ValueError, OSError) as exc:
            self.messagebox.showwarning("tdln 下载内核", f"无法读取当前账号设置：{exc}")
            return
        self._tdln_setup_dialog = TdlnSetupDialog(self, account, path, saved)

    def _save_link_preview_filter(self):
        try:
            preview_policy.save(data_dir(), self.skip_link_previews_var.get())
        except (OSError, ValueError) as exc:
            self.skip_link_previews_var.set(preview_policy.enabled())
            self.messagebox.showwarning("全局下载设置", f"设置未生效：{exc}")

    def _build_download_settings_tab(self, parent=None):
        ttk = self.ttk
        p = self._px
        frame = ttk.Frame(self.root if parent is None else parent)
        ttk.Label(frame, text="并发、限速和内核设置只应用于当前账号。", style="Muted.TLabel").grid(
            row=0, column=0, columnspan=6, sticky="w", pady=(0, p(8))
        )
        self._tdln_incompatible_widgets = []
        for row, col, title, hint, var in (
            (1, 0, "文件并发数", "1–8", self.media_concurrency_var),
            (1, 3, "失败重试", "0–5", self.media_retries_var),
            (2, 0, "单文件分块并发", "1–8", self.chunk_concurrency_var),
            (2, 3, "监控总限速 (KiB/s)", "0 = 不限", self.media_speed_kib_var),
            (3, 0, "实时额外名额", "0–8", self.realtime_extra_slots_var),
        ):
            ttk.Label(frame, text=title).grid(row=row, column=col, sticky="w", pady=p(4))
            entry = ttk.Entry(frame, textvariable=var, width=8)
            entry.grid(row=row, column=col + 1, sticky="w", padx=(p(10), p(6)), pady=p(4))
            ttk.Label(frame, text=hint, style="Faint.TLabel").grid(
                row=row, column=col + 2, sticky="w", padx=(0, p(28)))
            if var is self.media_speed_kib_var:
                self._tdln_incompatible_widgets.append(entry)
        throttle_row = ttk.Frame(frame)
        throttle_row.grid(row=4, column=0, columnspan=6, sticky="w", pady=(p(8), p(2)))
        auto = ttk.Checkbutton(
            throttle_row, text="Telegram 限流时自动降速降流", variable=self.monitor_auto_throttle_var,
        )
        auto.pack(side="left")
        self._tdln_incompatible_widgets.append(auto)
        ttk.Label(throttle_row, text="仅用于定时 / 实时监控下载", style="Faint.TLabel").pack(
            side="left", padx=(p(10), 0))
        preview_row = ttk.Frame(frame)
        preview_row.grid(row=5, column=0, columnspan=6, sticky="w", pady=p(2))
        ttk.Checkbutton(preview_row, text="跳过链接预览媒体", variable=self.skip_link_previews_var,
                        command=self._save_link_preview_filter).pack(side="left")
        ttk.Label(preview_row, text="所有账号、所有下载入口；勾选后立即保存", style="Faint.TLabel").pack(
            side="left", padx=(p(10), 0))
        actions = ttk.Frame(frame)
        actions.grid(row=6, column=0, columnspan=6, sticky="w", pady=(p(12), 0))
        ttk.Button(actions, text="应用并保存", style="Accent.TButton",
                   command=self._apply_media_settings).pack(side="left")
        ttk.Label(actions, text="保存后监控下载逐步使用新设置；已开始的手动任务不受影响。",
                  style="Muted.TLabel").pack(side="left", padx=(p(12), 0))
        tdln = ttk.Frame(frame)
        tdln.grid(row=7, column=0, columnspan=6, sticky="ew", pady=(p(8), 0))
        ttk.Button(tdln, text="tdln 内核设置…", command=self._open_tdln_settings).pack(side="left")
        self._tdln_status = ttk.Label(tdln, style="Muted.TLabel", wraplength=p(440))
        self._tdln_status.pack(side="left", padx=(p(12), 0), fill="x", expand=True)
        self._wrap_to_width(self._tdln_status, frame, margin=p(200))
        frame.columnconfigure(5, weight=1)
        return frame

    def _build_parse_tab(self, parent=None):
        ttk = self.ttk
        p = self._px
        frame = ttk.Frame(self.root if parent is None else parent)
        ttk.Label(frame, text="扫描消息里的链接：保留链接、下载预览、直链、磁力 / 种子。",
                  style="Muted.TLabel").grid(row=0, column=0, columnspan=4, sticky="w", pady=(0, p(10)))
        ttk.Label(frame, text="数量上限").grid(row=1, column=0, sticky="w", pady=p(4))
        ttk.Entry(frame, textvariable=self.p_limit, width=10).grid(
            row=1, column=1, sticky="w", padx=(p(10), p(8)), pady=p(4))
        ttk.Label(frame, text="留空 = 不限", style="Faint.TLabel").grid(row=1, column=2, sticky="w")
        options = ttk.Frame(frame)
        options.grid(row=2, column=0, columnspan=4, sticky="w", pady=(p(6), 0))
        for index, (text, variable) in enumerate((
            ("不保存链接预览图 / 视频", self.p_no_previews), ("只存链接清单，不下载", self.p_catalog_only),
            ("不下载磁力 / 种子", self.p_no_bt), ("试运行（只列出链接，不保存）", self.p_dry),
        )):
            ttk.Checkbutton(options, text=text, variable=variable).grid(
                row=index // 2, column=index % 2, sticky="w", padx=(0, p(24)), pady=p(2))
        self.parse_btn = ttk.Button(frame, text="解析所选", style="Accent.TButton", command=self.on_parse)
        self.parse_btn.grid(row=3, column=0, columnspan=4, sticky="w", pady=(p(12), 0))
        frame.columnconfigure(3, weight=1)
        return frame

    # ---------- helpers ----------
    def _log_startup(self, text: str) -> None:
        owner = "default"
        self.log_queue.put(LogChunk(owner, f"[账号:{account_identity.label(owner)}] {text}"))

    def _log(self, text: str, *, owner_id: str | None = None) -> None:
        owner = current_account_id.get() if owner_id is None else owner_id
        line = self._timestamp_formatter.format(text, prefix=f"[账号:{account_identity.label(owner)}] ")
        self.log_queue.put(LogChunk(owner, line))
        store = getattr(self, "_log_store", None)
        if store is not None:
            store.write(line)

    def _log_download(self, text: str, *, owner_id: str | None = None) -> None:
        owner = current_account_id.get() if owner_id is None else owner_id
        line = self._download_timestamp_formatter.format(
            text + "\n", prefix=f"[账号:{account_identity.label(owner)}] "
        )
        self.download_queue.put(LogChunk(owner, line))
        store = getattr(self, "_log_store", None)
        if store is not None:
            store.write("[下载记录] " + line)

    def _log_account(self, account_id: str, text: str) -> None:
        self._log(text.rstrip() + "\n", owner_id=account_id)

    def _log_download_account(self, account_id: str, text: str) -> None:
        self._log_download(text, owner_id=account_id)

    def _add_main_account(self) -> None:
        if self._closing:
            return
        name = self.simpledialog.askstring(
            "添加 Telegram 账号", "本地备注（选填，留空可直接添加）", parent=self.root
        )
        if name is None:
            self._refresh_main_account_choices()
            return
        try:
            account = self._account_registry.add(name)
            account_identity.register(account.id, account.name)
        except (ValueError, OSError) as exc:
            self.messagebox.showerror("添加失败", str(exc), parent=self.root)
            self._refresh_main_account_choices()
            return
        self._switch_main_account(account.id)
        self._log_account(account.id, "[账号] 已创建；使用「Telegram 登录」连接此账号")

    def _save_account_remark(self, account_id: str, remark: str) -> None:
        self._account_registry.rename(account_id, remark)
        if account_id != DEFAULT_ACCOUNT:
            account_identity.rename_fallback(account_id, remark)
        self._refresh_main_account_choices()
        self._refresh_log_accounts()

    def _account_deleting(self, account_id: str) -> bool:
        return account_id in getattr(self, "_deleting_accounts", ())

    @staticmethod
    def _disconnect_unconfirmed(runtime, future) -> bool:
        """A cancelled thread-safe Future can settle before asyncio cleanup."""
        if future is None or not future.done():
            return False
        try:
            future.result()
        except (Exception, asyncio.CancelledError):
            return True
        return (getattr(runtime, "client", None) is not None
                or getattr(runtime, "_run_task", None) is not None
                or getattr(runtime, "_download_task", None) is not None)

    def _account_delete_blocker(
        self, account_id: str, *, expected: _AccountDeletion | None = None, stopping: bool = False,
    ) -> str | None:
        """Check both Tk reservations and actual runtime ownership, including at commit."""
        if self._account_deleting(account_id) and self._deleting_accounts[account_id] is not expected:
            return "这个账号正在删除，请稍候。"
        owner = getattr(self, "_login_account_id", None)
        if owner == account_id or (owner is None and getattr(self, "_login_dialog", None) is not None):
            return "请先关闭登录窗口。"
        setup = getattr(self, "_tdln_setup_dialog", None)
        if setup is not None and getattr(setup, "account", account_id) == account_id:
            return "请先关闭 tdln 内核设置窗口。"
        dialog = getattr(self, "_miaomiao_dialog", None)
        if (getattr(self, "_miaomiao_opening", None) == account_id
                or (dialog is not None and getattr(self, "_miaomiao_dialog_account", None) == account_id
                    and dialog.window.winfo_exists()
                    and (not getattr(dialog, "_embedded", False) or dialog.busy or dialog._confirming))):
            return "请先结束这个账号的 Bot 操作，再删除账号。"
        if account_id in getattr(self, "_account_dialog_fetches", ()):
            return "这个账号正在加载频道列表，请稍后再试。"
        runtime = self._extra_runtimes.get(account_id)
        future = self._extra_futures.get(account_id)
        if (account_id in getattr(self, "_link_jobs", {})
                or getattr(runtime, "link_task", None) is not None):
            return "这个账号还有按链接下载的任务。请等它完成或先取消。"
        if (any(job.account == account_id for job in getattr(self, "_manual_jobs", {}).values())
                or getattr(runtime, "manual_actions", None)
                or (getattr(self, "_download_owner", None) == account_id
                    and (self._manual_transfer_busy() or getattr(self, "_download_task", None) is not None))):
            return "这个账号还有手动下载、浏览媒体或解析任务。请等它完成或先取消。"
        queue = getattr(self, "_manual_queue", None)
        if queue is not None:
            try:
                if queue.pending(account_id):
                    return "这个账号还有下载待办，请在「下载待办」继续下载或取消剩余，再删除账号。"
            except TGDLInputError:
                return "无法核实这个账号的下载待办，请先检查本地数据目录。"
        client = getattr(runtime, "client", None)
        if ((runtime is None) != (future is None)
                or getattr(getattr(runtime, "account", None), "id", account_id) != account_id
                or (expected is not None and (runtime is not expected.runtime or future is not expected.future
                    or (client is not None and client is not expected.client)))):
            return "账号连接已变更，请重新确认。"
        if runtime is None:
            return None
        if (runtime.monitoring or runtime.monitoring_draining or runtime.active_count > 0
                or getattr(runtime, "running_count", 0) > 0):
            return "这个账号还在监控或下载。请先停止监控，等文件下完再删除。"
        if self._disconnect_unconfirmed(runtime, future):
            return "无法确认账号已安全断开，请重启下载器后再试。"
        if not stopping and not future.done() and not str(runtime.status).startswith("已连接"):
            return "这个账号正在连接，请稍后再试。"
        return None

    def _confirm_delete_account(self, account_id: str, win) -> None:
        if self._closing or account_id == DEFAULT_ACCOUNT:
            return
        if self._selected_view_account() != account_id:
            self.messagebox.showwarning(
                "账号已切换", "设置窗口对应的账号已切换，请关闭窗口后重新打开。", parent=win)
            return
        if blocker := self._account_delete_blocker(account_id):
            self.messagebox.showinfo("暂时不能删除", blocker, parent=win)
            return
        runtime = self._extra_runtimes.get(account_id)
        attempt = _AccountDeletion(runtime, self._extra_futures.get(account_id), getattr(runtime, "client", None))
        name = account_identity.label(account_id)
        try:
            logged_in = self._saved_session_file(account_id).is_file()
        except OSError:
            logged_in = True
        note = ("\n\n手机 Telegram「设置 → 设备」里还会留着这台电脑的登录记录，"
                "需要的话可以在那里移除。" if logged_in else "")
        if not self.messagebox.askyesno(
            "删除此账号",
            f"确定删除账号「{name}」吗？\n\n会删掉它在本软件里的登录信息、设置和监控列表，删除后不能恢复。"
            f"\n已经下载的文件不会删除，其他账号不受影响。{note}",
            parent=win, default="no", icon="warning",
        ):
            return
        # Tk kept handling events while the prompt was open; check again.
        if self._closing or self._selected_view_account() != account_id:
            return
        if blocker := self._account_delete_blocker(account_id, expected=attempt):
            self.messagebox.showinfo("暂时不能删除", blocker, parent=win)
            return
        if not hasattr(self, "_deleting_accounts"):
            self._deleting_accounts = {}
        self._deleting_accounts[account_id] = attempt
        try:
            win.destroy()
            self._switch_main_account(DEFAULT_ACCOUNT)
        except Exception:
            self._abort_account_delete(account_id, "未能切换到原账号，请稍后再试。")
            return
        self._continue_account_delete(account_id, attempt, time.monotonic() + 30, begin=True)

    def _abort_account_delete(self, account_id: str, reason: str) -> None:
        self._deleting_accounts.pop(account_id, None)
        if self._closing:
            return
        name = account_identity.label(account_id)
        self._log(f"[账号] 未删除「{name}」：{reason}\n")
        self.messagebox.showwarning("没有删除", f"账号「{name}」没有删除：{reason}", parent=self.root)

    def _continue_account_delete(
        self, account_id: str, attempt: _AccountDeletion, deadline: float, *, begin: bool = False,
    ) -> None:
        # A delayed timer from an earlier attempt must never finish or unlock a later one.
        if self._deleting_accounts.get(account_id) is not attempt:
            return
        if self._closing or self._selected_view_account() == account_id:
            self._abort_account_delete(account_id, "请先切换到其他账号。")
            return
        if time.monotonic() >= deadline:
            self._abort_account_delete(account_id, "没能及时断开，请稍后再试。")
            return
        # Sample before the final checks: if the Future completes during them,
        # poll once more instead of mistaking done() for a successful result().
        waiting = attempt.future is not None and not attempt.future.done()
        if blocker := self._account_delete_blocker(account_id, expected=attempt, stopping=not begin):
            self._abort_account_delete(account_id, blocker)
            return
        if waiting:
            try:
                if begin:
                    name = account_identity.label(account_id)
                    self._log(f"[账号] 正在断开「{name}」，断开后删除\n")
                    attempt.runtime.stop()
                self.root.after(200, self._continue_account_delete, account_id, attempt, deadline)
            except Exception:
                self._abort_account_delete(account_id, "无法确认账号已安全断开，请稍后再试。")
            return

        # Tk owns runtime registration. Do not yield between checking the exact
        # generation above and removing its files. Never reconnect automatically
        # after a partial cleanup (including a failed registry write).
        try:
            if self._account_registry.remove(account_id) is not None:
                raise OSError("未能完成账号清理")
        except (ValueError, OSError):
            if not hasattr(self, "_account_cleanup_pending"):
                self._account_cleanup_pending = set()
            self._account_cleanup_pending.add(account_id)
            getattr(self, "_account_dialog_cache", {}).pop(account_id, None)
            self._abort_account_delete(account_id, "本地资料可能只清理了一部分，账号仍在列表中。请解除文件占用或检查权限后重试。")
            return

        self._deleting_accounts.pop(account_id)
        getattr(self, "_account_cleanup_pending", set()).discard(account_id)
        if not hasattr(self, "_removed_account_ids"):
            self._removed_account_ids = set()
        self._removed_account_ids.add(account_id)
        self._extra_runtimes.pop(account_id, None)
        self._extra_futures.pop(account_id, None)
        getattr(self, "_account_dialog_cache", {}).pop(account_id, None)
        getattr(self, "_account_dialog_fetches", set()).discard(account_id)
        # Without its runtime, progress_owner() would file leftover rows under the original account.
        prefix = f"{account_id}:"
        for key in [key for key in self._progress_entries if key.startswith(prefix)]:
            self._progress_entries.pop(key, None)
            tree = getattr(self, "progress_tree", None)
            if tree is not None and tree.exists(key):
                tree.delete(key)
        states = getattr(self, "_monitor_progress_states", {})
        for key in [key for key in states if key.startswith(prefix)]:
            states.pop(key, None)
        self._refresh_main_account_choices()
        self._refresh_log_accounts()
        try:
            self._refresh_slot_plan()
        except (OSError, ValueError) as exc:
            self._log(f"[实时监控] 名额配置无效：{exc}\n")
        self._log(f"[账号] 已删除账号「{account_identity.label(account_id)}」\n")

    def _selected_view_account(self) -> str:
        return getattr(self, "_view_account_id", "default")

    def _visible_monitors(self) -> list[dict]:
        return (self._monitored if self._selected_view_account() == "default"
                else getattr(self, "_view_monitored", []))

    def _visible_monitor_next(self):
        if self._selected_view_account() == "default":
            return self._monitor_next
        runtime = self._extra_runtimes.get(self._selected_view_account())
        return runtime._next_at if runtime is not None else {}

    def _visible_monitor_running(self) -> bool:
        if self._selected_view_account() == "default":
            return self._monitor_active
        runtime = self._extra_runtimes.get(self._selected_view_account())
        return bool(getattr(runtime, "monitoring", False))

    def _visible_monitor_edit(self) -> MonitorEdit:
        edit = MonitorEdit.read(self._account_registry.monitor_path(self._selected_view_account()))
        # An absent file is normal for a new account, not one showing saved rows.
        if edit.original is None and self._visible_monitors():
            raise ValueError("原监控配置文件暂时找不到，请恢复文件后重试。")
        return edit

    def _checked_monitor_index(self, rows: list[dict], selected: dict) -> int:
        # Tree iids are positions. Never silently apply a stale selection to
        # a replacement row, a re-enrollment, or an externally edited channel.
        index = self._monitor_selected_index()
        if (index is None or not 0 <= index < len(rows)
                or normalize_channels([selected]) != normalize_channels([rows[index]])):
            raise ValueError("监控配置已变更，请重新选择。")
        return index

    def _save_visible_monitors(self, rows: list[dict], *, edit: MonitorEdit) -> None:
        account_id = self._selected_view_account()
        path = self._account_registry.monitor_path(account_id)
        if edit.path != path:
            raise ValueError("账号已变更，请重新选择。")
        visible = normalize_channels(self._visible_monitors())
        plan = self._slot_plan(account_id, rows=rows)
        if (account_id != self._selected_view_account()
                or visible != normalize_channels(self._visible_monitors())):
            raise ValueError("账号或监控配置已变更，请重新选择。")
        edit.save(rows)
        if account_id == DEFAULT_ACCOUNT:
            self._monitored = rows
        else:
            self._view_monitored = rows
            try:
                self._view_monitor_stamp = path.stat().st_mtime_ns
            except OSError:
                self._view_monitor_stamp = None  # The save already succeeded.
        self._refresh_slot_plan(plan)

    def _refresh_main_account_choices(self) -> None:
        from tgdl.account_view import account_choices
        choices = account_choices(self._account_registry.accounts())
        selected = self._selected_view_account()
        changed = choices != getattr(self, "_main_account_choices", {})
        self._main_account_choices = choices
        selector = getattr(self, "_main_account_selector", None)
        if selector is not None and changed:
            selector.configure(values=(*choices, _ADD_ACCOUNT_CHOICE))
        choice = getattr(self, "main_account_choice", None)
        if choice is not None:
            current = next((label for label, account_id in choices.items()
                            if account_id == selected), None)
            if current is not None and choice.get() != current:
                choice.set(current)

    def _switch_main_account(self, account_id: str | None = None) -> None:
        """Switch the visible account without changing any running client's identity."""
        if account_id is None:
            selection = self.main_account_choice.get()
            if selection == _ADD_ACCOUNT_CHOICE:
                self._add_main_account()
                return
            account_id = self._main_account_choices.get(selection)
        if account_id is not None and self._account_deleting(account_id):
            # The combobox changes its label before invoking our handler.
            self._refresh_main_account_choices()
            return
        if account_id is None or account_id == self._selected_view_account():
            return
        if account_id not in {a.id for a in self._account_registry.accounts()}:
            return
        try:
            env = read_env_values(self._account_registry.env_path(account_id))
            if account_id != DEFAULT_ACCOUNT:
                monitor_path = self._account_registry.monitor_path(account_id)
                monitors = load_channels(monitor_path)
                stamp = monitor_path.stat().st_mtime_ns if monitor_path.exists() else None
        except (ValueError, OSError) as exc:
            self._refresh_main_account_choices()
            self.messagebox.showwarning("无法切换账号", str(exc))
            return
        self._view_account_id = account_id
        # A quick switch away and back must still fence a running Bot scan.
        # Already approved file transfers keep their original manual owner.
        job = getattr(self, "_manual_jobs", {}).get(getattr(self, "_miaomiao_button", None))
        if job and getattr(job, "bot_label", None) and not job.transfer and job.account != account_id:
            job.cancel()
        dialog = getattr(self, "_miaomiao_dialog", None)
        if dialog is not None and dialog.window.winfo_exists():
            dialog._check_login()
        if getattr(self, "_bot_page", None) is not None:
            self._open_miaomiao_trial()
        self._refresh_main_account_choices()
        setup = getattr(self, "_setup_frame", None)
        if setup is not None:
            if account_id == DEFAULT_ACCOUNT:
                setup.pack(before=self._login_frame, **getattr(
                    self, "_setup_pack", {"fill": "x", "padx": 6, "pady": 4}))
            else:
                setup.pack_forget()
        for name, var in (
            ("api_id", self.api_id_var), ("api_hash", self.api_hash_var),
            ("download_dir", self.download_dir_var),
            ("temp_download_dir", self.temp_download_dir_var),
            ("proxy_host", self.proxy_host_var), ("proxy_port", self.proxy_port_var),
            ("proxy_username", self.proxy_username_var),
            ("proxy_password", self.proxy_password_var),
            ("media_concurrency", self.media_concurrency_var),
            ("media_retries", self.media_retries_var),
            ("chunk_concurrency", self.chunk_concurrency_var),
            ("media_speed_kib", self.media_speed_kib_var),
        ):
            var.set(env.get(name, ""))
        extra_var = getattr(self, "realtime_extra_slots_var", None)
        if extra_var is not None:
            extra_var.set(env.get("realtime_extra_slots", "3"))
        self.monitor_auto_throttle_var.set(parse_monitor_auto_throttle(env.get("monitor_auto_throttle")))
        self._refresh_tdln_controls(env)
        self.manual_var.set("")
        self.dialog_search_var.set("")
        if account_id == "default":
            self._dialog_rows = getattr(self, "_default_dialog_rows", [])
        else:
            from tgdl.account_view import dialog_rows
            self._view_monitored = monitors
            self._view_monitor_stamp = stamp
            self._dialog_rows = dialog_rows(
                getattr(self, "_account_dialog_cache", {}).get(account_id, [])
            )
            if not self._dialog_rows:
                self._load_secondary_dialogs(account_id)
        self.tree.selection_remove(self.tree.selection())
        self._filter_dialog_tree()
        self.monitor_tree.selection_remove(self.monitor_tree.selection())
        self.monitor_tree.delete(*self.monitor_tree.get_children())
        self.monitor_minutes_var.set("15")
        self.monitor_priority_var.set("0")
        self.monitor_batch_var.set("100")
        self.monitor_direction_var.set("从新到旧")
        mode_var = getattr(self, "monitor_mode_var", None)
        if mode_var is not None:
            mode_var.set(MONITOR_MODE_LABELS[SCHEDULED])
        if getattr(self, "monitor_comments", None) is not None:
            self.monitor_comments.set(False)
        self._monitor_set_types("photo,video")
        self._monitor_refresh()
        self._clear_manual_gallery()
        for widget in (
            self.download_btn, self.load_gallery_btn, self.save_sel_btn,
            self.parse_btn,
        ):
            self._restore_task_button(widget)
        self._link_controls()
        self._set_main_log_account_filter(account_id)
        self._refresh_log_views()
        self._show_main_account_status()
        self._restore_saved_session(account_id)

    def _set_main_log_account_filter(self, account_id: str) -> None:
        self._refresh_log_accounts()
        key = next((label for label, owner in self._log_filter_options.items()
                    if owner == account_id), None)
        if key is not None:
            self.log_account_filter.set(key)

    def _load_secondary_dialogs(self, account_id: str, *, force: bool = False) -> None:
        """Fetch only for the account's actual client; reuse cached dialogs."""
        from tgdl.account_view import dialog_rows
        if self._account_deleting(account_id):
            return
        cache = getattr(self, "_account_dialog_cache", None)
        if cache is None:
            cache = {}
            self._account_dialog_cache = cache
        if not force and account_id in cache:
            if account_id == self._selected_view_account():
                self._dialog_rows = dialog_rows(cache[account_id])
                self._filter_dialog_tree()
            return
        pending = getattr(self, "_account_dialog_fetches", set())
        self._account_dialog_fetches = pending
        if account_id in pending:
            return
        runtime = self._extra_runtimes.get(account_id)
        if runtime is None or runtime.client is None or not runtime.status.startswith("已连接"):
            return
        client = runtime.client
        pending.add(account_id)

        async def fetch():
            context_token = current_account_id.set(account_id)
            try:
                return await list_media_dialogs(client)
            finally:
                current_account_id.reset(context_token)

        coro = fetch()
        try:
            future = self.loop.submit(coro)
        except Exception:
            pending.discard(account_id)
            coro.close()
            raise
        def finished(done):
            try:
                items, error = done.result(), None
            except (Exception, asyncio.CancelledError) as exc:
                items, error = None, exc
            def apply():
                pending.discard(account_id)
                if (self._account_deleting(account_id) or self._extra_runtimes.get(account_id) is not runtime
                        or runtime.client is not client):
                    return
                if items is not None:
                    cache[account_id] = items
                    if self._selected_view_account() == account_id:
                        self._dialog_rows = dialog_rows(items)
                        self._filter_dialog_tree()
                elif error is not None:
                    self._log_account(account_id, f"[频道列表] 加载失败：{error}\n")
            self.root.after(0, apply)
        future.add_done_callback(finished)

    def _sync_secondary_monitor_settings(self, account_id: str) -> None:
        """Observe edits to this account's on-disk monitors without Telegram polls."""
        if account_id == DEFAULT_ACCOUNT or account_id != self._selected_view_account():
            return
        path = self._account_registry.monitor_path(account_id)
        try:
            stamp = path.stat().st_mtime_ns
            if stamp == getattr(self, "_view_monitor_stamp", None):
                return
            rows = self._visible_monitor_edit().rows
        except (OSError, ValueError):
            # Keep the last good view and retry on the next status tick.
            return
        self._view_monitored = rows
        self._view_monitor_stamp = stamp
        self.monitor_tree.selection_remove(self.monitor_tree.selection())
        self._monitor_refresh()

    def _refresh_main_account_status(self) -> None:
        if getattr(self, "_closing", False):
            return
        self._refresh_main_account_choices()
        account_id = self._selected_view_account()
        from tgdl.account_view import account_choices
        expected_logs = {"全部账号": None}
        expected_logs.update(account_choices(self._account_registry.accounts()))
        if expected_logs != getattr(self, "_log_filter_options", {}):
            self._refresh_log_accounts()
        self._show_main_account_status()
        if account_id != DEFAULT_ACCOUNT:
            runtime = self._extra_runtimes.get(account_id)
            cache = getattr(self, "_account_dialog_cache", {})
            if (runtime is not None and runtime.status.startswith("已连接")
                    and account_id not in cache):
                # Retry with backoff if the network fails; do not poll Telegram.
                if not hasattr(self, "_account_dialog_retry_at"):
                    self._account_dialog_retry_at = {}
                if time.monotonic() >= self._account_dialog_retry_at.get(account_id, 0):
                    self._account_dialog_retry_at[account_id] = time.monotonic() + 60
                    self._load_secondary_dialogs(account_id)
        if account_id != "default":
            from tgdl.account_view import dialog_rows
            if not self._dialog_rows and account_id in getattr(self, "_account_dialog_cache", {}):
                self._dialog_rows = dialog_rows(self._account_dialog_cache[account_id])
                self._filter_dialog_tree()
            self._sync_secondary_monitor_settings(account_id)
            self._monitor_refresh()
        else:
            self._refresh_monitor_button()
        self.root.after(1000, self._refresh_main_account_status)

    def _refresh_log_accounts(self) -> None:
        from tgdl.account_view import account_choices
        registry = getattr(self, "_account_registry", None)
        choices = {"全部账号": None}
        if registry is not None:
            choices.update(account_choices(registry.accounts()))
        current = getattr(self, "log_account_filter", None)
        selected_id = (
            self._log_filter_options.get(current.get())
            if current is not None else None
        )
        self._log_filter_options = choices
        if current is not None and selected_id is not None:
            new_value = next((name for name, account in choices.items()
                              if account == selected_id), "全部账号")
            current.set(new_value)
        selector = getattr(self, "_log_filter_selector", None)
        if selector is not None:
            selector.configure(values=list(choices))
        var = getattr(self, "log_account_filter", None)
        if var is not None and var.get() not in choices:
            var.set("全部账号")

    def _log_visible(self, chunk: LogChunk) -> bool:
        var = getattr(self, "log_account_filter", None)
        selected = self._log_filter_options.get(var.get()) if var is not None else None
        return selected is None or selected == chunk.owner_id

    def _refresh_log_views(self) -> None:
        for widget, records, popup in (
            (self.log, getattr(self, "_run_log_records", ()), self._log_popup_text),
            (self.download_log, getattr(self, "_download_log_records", ()), self._download_popup_text),
        ):
            visible = "".join(chunk.text for chunk in records if self._log_visible(chunk))
            widget.configure(state="normal")
            widget.delete("1.0", "end")
            widget.insert("end", visible)
            widget.configure(state="disabled")
            if popup is not None:
                popup.configure(state="normal")
                popup.delete("1.0", "end")
                popup.insert("end", visible)
                popup.configure(state="disabled")

    def _update_download_progress(self, key: str, label: str, done: int, total: int,
                                  status: str, *rate: float) -> None:
        """Called from background downloads; only enqueue, never touch Tk."""
        self.progress_queue.put((key, label, done, total, status, *rate))

    def _monitor_progress_state(
        self, peer_id: int, message_id: int, status: str, *, account_id: str = "default",
    ) -> None:
        """Publish a worker pause/resume state to Tk without resetting bytes."""
        account = "" if account_id == "default" else account_id + ":"
        self._update_download_progress(
            f"__monitor_state__:{account}{peer_id}:{message_id}", "", 0, 0, status
        )

    def _drain_progress(self) -> None:
        now = time.monotonic()
        latest = {}
        states = getattr(self, "_monitor_progress_states", None)
        if states is None:
            states = {}
            self._monitor_progress_states = states
        try:
            while True:
                event = self.progress_queue.get_nowait()
                # A callback queued just before disconnect must not be attributed
                # to the default account after the secondary runtime is retired.
                owner = event[0].removeprefix("__monitor_state__:").partition(":")[0]
                if owner in getattr(self, "_removed_account_ids", ()):
                    continue
                if event[0].startswith("__monitor_state__:"):
                    prefix = event[0][len("__monitor_state__:"):] + ":"
                    if event[4] == "结束":
                        states.pop(prefix, None)
                    else:
                        states[prefix] = event[4]
                    continue
                if event[4] in ("下载中", TDLN_DOWNLOADING, TDLN_WAITING):
                    for prefix, status in list(states.items()):
                        if status == "恢复中" and event[0].startswith(prefix):
                            states.pop(prefix, None)
                latest[event[0]] = event
        except queue.Empty:
            pass
        for key, label, done, total, status, *rate in latest.values():
            old = self._progress_entries.get(key)
            if old is None:
                old = {"last_bytes": 0, "last_time": now, "speed": 0.0}
                self._progress_entries[key] = old
            interval = max(now - old["last_time"], 0.001)
            if status in (TDLN_DOWNLOADING, TDLN_WAITING):
                old["speed"] = rate[0] if rate else 0.0
            elif status == "下载中" and done >= old["last_bytes"]:
                measured = (done - old["last_bytes"]) / interval
                old["speed"] = measured if old["speed"] == 0 else old["speed"] * 0.5 + measured * 0.5
            elif status in ("普通下载回退", "重试等待", "等待缓存", "准备文件",
                            "等待媒体数据", "已收到媒体数据"):
                old["speed"] = 0.0
            old.update(label=label, done=done, total=total, status=status,
                       last_bytes=done, last_time=now, reported_speed=bool(rate))
            if status in _TERMINAL_PROGRESS:
                old["expires"] = now + 5
            else:
                old.pop("expires", None)
        running, paused = [], []
        total_speed = 0.0
        for key, entry in list(self._progress_entries.items()):
            file_key = self._monitor_file_key(key)[1]
            held = getattr(self, "_manual_file_status", {}).get(file_key)
            if held != "paused" and entry.get("expires", float("inf")) <= now:
                self._progress_entries.pop(key)
                if self.progress_tree.exists(key):
                    self.progress_tree.delete(key)
                continue
            if progress_owner(key, getattr(self, "_extra_runtimes", {})) != self._selected_view_account():
                if self.progress_tree.exists(key):
                    self.progress_tree.delete(key)
                continue
            display_status = entry["status"]
            if held in ("paused", "cancelled"):
                draining = self._slots.file_tasks.running(file_key)
                if held == "paused":
                    display_status = "暂停中" if draining else "已暂停"
                else:
                    display_status = "取消中" if draining else "已取消"
            elif display_status not in _TERMINAL_PROGRESS:
                display_status = next(
                    (status for prefix, status in states.items() if key.startswith(prefix)),
                    display_status,
                )
            total = entry["total"]
            done = entry["done"]
            ratio = min(1.0, done / total) if total else 0
            portion = format_transfer_size(done)
            if total:
                portion += f" / {format_transfer_size(total)}  {ratio:.0%}"
            fresh_speed = now - entry["last_time"] < 3 and (
                display_status == "下载中"
                or (display_status == TDLN_DOWNLOADING and entry.get("reported_speed"))
            )
            speed = format_transfer_rate(entry["speed"]) if fresh_speed else "—"
            values = (entry["label"], portion, speed, display_status)
            row = {"values": values}
            theme = getattr(self, "_ui", None)
            if theme is not None:
                # The tree column shows a drawn bar beside the file label.
                row["text"] = entry["label"]
                image = ui_theme.progress_image(
                    theme, ratio,
                    "done" if display_status == "完成" else
                    "active" if display_status not in _TERMINAL_PROGRESS and display_status != "已暂停"
                    else "idle",
                )
                if image is not None:
                    row["image"] = image
            if self.progress_tree.exists(key):
                self.progress_tree.item(key, **row)
            else:
                self.progress_tree.insert("", "end", iid=key, **row)
            if display_status == "已暂停":
                paused.append(entry)
            elif display_status not in _TERMINAL_PROGRESS:
                running.append(entry)
                if fresh_speed:
                    total_speed += entry["speed"]
        self._refresh_progress_actions()
        self.progress_summary.set(
            f"正在下载 {len(running)} 个文件"
            + (f"，已暂停 {len(paused)} 个" if paused else "")
            + f"，合计速度 {format_transfer_rate(total_speed)}"
            if running or paused else "当前没有正在下载的文件"
        )

    def _drain_log(self) -> None:
        self._drain_progress()
        store = getattr(self, "_log_store", None)
        if (store is not None and store.failed.is_set()
                and not getattr(self, "_log_write_warning", False)):
            self._log_write_warning = True
            self._log("[日志] 无法继续保存运行日志，请检查日志目录权限或磁盘空间。\n")
        try:
            while True:
                chunk = self.log_queue.get_nowait()
                records = getattr(self, "_run_log_records", None)
                if records is not None:
                    records.append(chunk)
                if self._log_visible(chunk):
                    self._append_to_log(self.log, chunk.text)
                    if self._log_popup_text is not None:
                        self._append_to_log(self._log_popup_text, chunk.text)
        except queue.Empty:
            pass
        try:
            while True:
                chunk = self.download_queue.get_nowait()
                records = getattr(self, "_download_log_records", None)
                if records is not None:
                    records.append(chunk)
                if self._log_visible(chunk):
                    self._append_to_log(self.download_log, chunk.text)
                    if self._download_popup_text is not None:
                        self._append_to_log(self._download_popup_text, chunk.text)
        except queue.Empty:
            pass
        self.root.after(100, self._drain_log)

    @staticmethod
    def _append_to_log(widget, chunk: str) -> None:
        follow = widget.yview()[1] >= 0.999
        widget.configure(state="normal")
        widget.insert("end", chunk)
        # Tk text widgets otherwise retain unlimited lines during long downloads.
        if hasattr(widget, "index") and hasattr(widget, "delete"):
            try:
                lines = int(widget.index("end-1c").split(".", 1)[0])
                if lines > 6000:
                    widget.delete("1.0", f"{lines - 5000}.0")
            except (ValueError, TypeError):
                pass
        if follow:
            widget.see("end")
        widget.configure(state="disabled")

    def _open_log_window(self) -> None:
        """Show complete live log even if the main window is short."""
        if self._log_popup is not None and self._log_popup.winfo_exists():
            self._log_popup.lift()
            return
        win = self.tk.Toplevel(self.root)
        win.title("Telegram 下载器 - 实时日志")
        width, height = self._px(850), self._px(480)
        x, y = ui_theme.centered_position(self.root, width, height)  # Over the app, not a desktop corner.
        win.geometry(f"{width}x{height}+{x}+{y}")
        body = self.ttk.Frame(win, padding=self._px(10))
        body.pack(fill="both", expand=True)
        self.ttk.Button(body, text="跳转最新", command=lambda: view.see("end")).pack(
            side="bottom", anchor="e", pady=(self._px(8), 0))
        view = self.scrolledtext.ScrolledText(body, wrap="word", state="normal")
        view.pack(fill="both", expand=True)
        view.insert("1.0", self.log.get("1.0", "end-1c"))
        view.see("end")
        view.configure(state="disabled")
        self._log_popup = win
        self._log_popup_text = view

        def on_close() -> None:
            self._log_popup_text = None
            self._log_popup = None
            win.destroy()

        win.protocol("WM_DELETE_WINDOW", on_close)

    def _open_download_window(self) -> None:
        if self._download_popup is not None and self._download_popup.winfo_exists():
            self._download_popup.lift()
            return
        win = self.tk.Toplevel(self.root)
        win.title("Telegram 下载器 - 下载记录")
        width, height = self._px(850), self._px(480)
        x, y = ui_theme.centered_position(self.root, width, height)  # Over the app, not a desktop corner.
        win.geometry(f"{width}x{height}+{x}+{y}")
        body = self.ttk.Frame(win, padding=self._px(10))
        body.pack(fill="both", expand=True)
        self.ttk.Button(body, text="跳转最新", command=lambda: view.see("end")).pack(
            side="bottom", anchor="e", pady=(self._px(8), 0))
        view = self.scrolledtext.ScrolledText(body, wrap="word", state="normal")
        view.pack(fill="both", expand=True)
        view.insert("1.0", self.download_log.get("1.0", "end-1c"))
        view.see("end")
        view.configure(state="disabled")
        self._download_popup = win
        self._download_popup_text = view

        def on_close() -> None:
            self._download_popup_text = None
            self._download_popup = None
            win.destroy()

        win.protocol("WM_DELETE_WINDOW", on_close)

    def _show_main_account_status(self) -> None:
        """Render the selected account's login state and monitor activity."""
        account_id = self._selected_view_account()
        primary = account_id == DEFAULT_ACCOUNT
        runtime = None if primary else self._extra_runtimes.get(account_id)
        status = (
            self._default_status_text if primary else
            runtime.status if runtime is not None else "未登录"
        )
        prefix, _, display = status.partition("：")
        if prefix in ("已登录", "已连接") and display:
            running = self._visible_monitor_running()
            draining = (
                self._primary_monitor_draining() if primary
                else bool(getattr(runtime, "monitoring_draining", False))
            )
            count = (
                getattr(self, "_monitor_active_transfers", 0) if primary
                else getattr(runtime, "running_count", runtime.active_count)
            )
            monitor = "监控运行中" if running else "监控停止中" if draining else "监控未启动"
            status = f"已登录：{display}｜{monitor}｜监控下载中 {count} 个"
        self._paint_account_status(status)

    def _paint_account_status(self, status: str) -> None:
        color = "#546174"
        if status.startswith(("已登录", "已连接")):
            color = "#13794d"
        elif status in ("登录已失效", "会话与账号不匹配"):
            color = "#b62d32"
            status += "｜请重新登录"
        elif status == "恢复登录失败":
            color = "#a05a14"
            status += "｜请检查此账号的网络、代理或设置"
        self.status_var.set(status)
        if (label := getattr(self, "_account_status_label", None)) is not None:
            label.configure(foreground=color)
        if (button := getattr(self, "login_btn", None)) is not None and hasattr(button, "configure"):
            logged_in = status.startswith(("已登录", "已连接"))
            button.configure(style="TButton" if logged_in else "Accent.TButton")

    def _set_status(self, text: str) -> None:
        def apply():
            self._default_status_text = text
            if self._selected_view_account() == "default":
                self._show_main_account_status()
        self.root.after(0, apply)

    def _current_download_dir(self) -> Path:
        raw = self.download_dir_var.get()
        if not raw:
            return default_download_dir()
        path = Path(raw).expanduser()
        return path if path.is_absolute() else data_dir() / path

    def _media_options(self) -> tuple[int, int, int]:
        # Pending edits must not affect a scheduled/manual download until
        # the user explicitly commits all fields with the Apply button.
        workers, retries, chunks, _rate = self._applied_media_settings
        return workers, retries, chunks

    def _selected_target(self) -> str | None:
        manual = self.manual_var.get().strip()
        if manual:
            return manual
        sel = self.tree.selection()
        if sel:
            values = self.tree.item(sel[0], "values")
            if values:
                return str(values[0])
        return None

    def _show_login_prompt(self, prompt: str, secret: bool, submit):
        # Do not use simpledialog.askstring: its nested Tk event loop is
        # difficult to dismiss safely when another account or shutdown cancels.
        win = self.tk.Toplevel(self.root)
        win.title("Telegram")
        win.transient(self.root)
        win.resizable(False, False)
        body = self.ttk.Frame(win, padding=(self._px(18), self._px(14)))
        body.pack(fill="both", expand=True)
        self.ttk.Label(body, text=prompt, wraplength=self._px(420)).pack(anchor="w", pady=(0, self._px(8)))
        entry = self.ttk.Entry(body, show="*" if secret else "", width=36)
        entry.pack(fill="x", pady=(0, self._px(14)))
        buttons = self.ttk.Frame(body)
        buttons.pack(anchor="e")

        def accept(_event=None):
            value = entry.get()
            entry.delete(0, "end")
            submit(value)

        def cancel(_event=None):
            entry.delete(0, "end")
            submit(None)

        self.ttk.Button(buttons, text="确定", command=accept, style="Accent.TButton").pack(
            side="left", padx=(0, self._px(8)))
        self.ttk.Button(buttons, text="取消", command=cancel).pack(side="left")
        win.bind("<Return>", accept)
        win.bind("<Escape>", cancel)
        win.protocol("WM_DELETE_WINDOW", cancel)

        def activate():
            if win.winfo_exists():
                win.grab_set()
                entry.focus_set()

        win.after_idle(activate)
        return win

    async def _ask(self, prompt: str, secret: bool = False) -> str:
        # The dialog lives on Tk's thread. Only the account waiting for input
        # suspends, and cancellation dismisses the dialog before the next opens.
        async with self._prompt_lock:
            if self._closing:
                raise asyncio.CancelledError()
            answer: concurrent.futures.Future[str | None] = concurrent.futures.Future()
            window = None

            def dismiss() -> None:
                if window is not None and window.winfo_exists():
                    window.destroy()

            def finish(value: str | None) -> None:
                dismiss()
                try:
                    answer.set_result(value)
                except concurrent.futures.InvalidStateError:
                    pass  # cancelled on the other thread

            def ask_on_ui() -> None:
                nonlocal window
                if answer.done() or self._closing:
                    finish(None)
                    return
                try:
                    window = self._show_login_prompt(prompt, secret, finish)
                except Exception as exc:
                    try:
                        answer.set_exception(exc)
                    except concurrent.futures.InvalidStateError:
                        pass

            self.root.after(0, ask_on_ui)
            try:
                value = await asyncio.wrap_future(answer)
            except asyncio.CancelledError:
                answer.cancel()
                self.root.after(0, dismiss)
                raise
            if value is None:
                raise RuntimeError("已取消")
            return value if secret else value.strip()

    def _task_running(self, button) -> bool:
        future = getattr(self, "_button_tasks", {}).get(button)
        return future is not None and not future.done()

    def _restore_task_button(self, button) -> None:
        disabled = self._task_running(button) or getattr(self, "_closing", False)
        button.config(state="disabled" if disabled else "normal")

    def _run_task(self, coro, button, *, error_owner=None):
        if button is not None and self._task_running(button):
            coro.close()
            return
        tasks = getattr(self, "_button_tasks", None)
        if tasks is None:
            tasks = self._button_tasks = {}
        if button is not None:
            button.config(state="disabled")
        try:
            future = self.loop.submit(coro)
        except Exception:
            coro.close()
            if button is not None:
                self._restore_task_button(button)
            raise
        if button is not None:
            tasks[button] = future

        def finished(fut) -> None:
            try:
                fut.result()
            except concurrent.futures.CancelledError:
                pass
            except Exception as exc:  # noqa: BLE001
                if error_owner is None:
                    self._log(f"\n[错误] {exc}\n")
                else:
                    # The worker has already reset its account context.
                    message = str(exc) if isinstance(exc, TGDLInputError) else "操作失败，请检查账号和网络连接。"
                    self._log_account(error_owner, f"[手动操作] {message}")
            finally:
                if button is not None:
                    def restore():
                        # A queued callback from the previous task cannot unlock its successor.
                        if tasks.get(button) is fut:
                            tasks.pop(button)
                            self._restore_task_button(button)
                    self.root.after(0, restore)

        future.add_done_callback(finished)
        return future

    def _save_dir_only(self) -> None:
        account_id = self._selected_view_account()
        path = self._account_registry.env_path(account_id)
        values = read_env_values(path)
        directory = self.download_dir_var.get() or str(default_download_dir())
        edits = {"download_dir": directory} if directory != values["download_dir"] else {}
        update_env(edits, path, partial=True)
        values.update(edits)
        self._apply_storage_paths(account_id, values)

    def _apply_storage_paths(self, account_id: str, values: dict[str, str]) -> None:
        directory = self._cleanup_path(values["download_dir"]) or default_download_dir()
        staging = self._cleanup_path(values["temp_download_dir"])
        if account_id == DEFAULT_ACCOUNT:
            with self._default_settings_lock:
                if self.settings is None:
                    self._pending_default_paths = directory, staging
                else:
                    self.settings = replace(
                        self.settings, download_dir=directory, temp_download_dir=staging,
                    )
        else:
            runtime = self._extra_runtimes.get(account_id)
            if set_paths := getattr(runtime, "set_download_paths", None):
                set_paths(directory, staging)

    # ---------- client ----------
    async def _ensure_client(self, *, authenticate=None):
        if self.client is not None:
            return self.client
        async with self._client_lock:
            if self.client is not None:
                return self.client
            if self._closing:
                raise asyncio.CancelledError()

            # Initialization can yield to other workers while the user is
            # entering a code. Only publish a fully authorized client.
            self._client_starting_task = asyncio.current_task()
            try:
                # Earlier saves are already on disk; retain only edits that race
                # this settings read or the subsequent login/restore.
                with self._default_settings_lock:
                    self._pending_default_paths = None
                    network_revision = getattr(self, "_default_network_revision", None)
                if authenticate is None:
                    try:
                        saved = self._saved_session_file(DEFAULT_ACCOUNT).stat()
                    except (FileNotFoundError, NotADirectoryError):
                        raise _SavedSessionMissing("没有旧会话，请点击主窗口的「Telegram 登录」。") from None
                    if not stat.S_ISREG(saved.st_mode):
                        raise _SavedSessionMissing("没有旧会话，请点击主窗口的「Telegram 登录」。")
                    if not saved.st_size:
                        raise _SavedSessionExpired("旧会话没有授权")
                    settings = load_settings(
                        env_path=self._account_registry.env_path(DEFAULT_ACCOUNT),
                        session_path=self._account_registry.session_path(DEFAULT_ACCOUNT),
                    )
                else:
                    settings = load_settings()
                client = build_client(settings)
                try:
                    if authenticate is None and not client.session.auth_key:
                        raise _SavedSessionExpired("旧会话没有授权")
                    if authenticate is not None:
                        me = await authenticate(client, settings.phone)
                    else:
                        # Normal handlers may reuse stored authorization, but
                        # only the explicit Login action opens an auth dialog.
                        if not client.is_connected():
                            await client.connect()
                        me = await client.get_me()
                        if me is None:
                            raise _SavedSessionExpired("登录已失效，请点击主窗口的「Telegram 登录」。")
                        if settings.phone and getattr(me, "phone", None):
                            if validate_login_phone(settings.phone) != validate_login_phone(me.phone):
                                raise _SavedSessionMismatch("当前会话的 Telegram 号码与设置不符。")
                except (asyncio.CancelledError, Exception):
                    self._client_starting_cleanup = True
                    await client.disconnect()
                    raise
                with self._default_settings_lock:
                    if self._pending_default_paths is not None:
                        directory, staging = self._pending_default_paths
                        settings = replace(settings, download_dir=directory, temp_download_dir=staging)
                    self.settings = settings
                    self._pending_default_paths = None
                    self.client = client
                    settings_changed = network_revision is not getattr(self, "_default_network_revision", None)
                if settings_changed and callable(disable := getattr(client, "disable_monitor_recovery", None)):
                    disable()
            finally:
                self._client_starting_task = None
                self._client_starting_cleanup = False

            display = account_identity.update(DEFAULT_ACCOUNT, me)
            self.root.after(0, self._refresh_log_accounts)
            status = f"已登录：{display}"
            print(status)
            self._set_status(status)
            return client

    async def client_start(self, client, settings):
        async def ask_phone() -> str:
            return validate_login_phone(await self._ask("请输入带国际区号的手机号："))

        await client.start(
            phone=validate_login_phone(settings.phone) if settings.phone else ask_phone,
            code_callback=lambda: self._ask("Telegram 发来的验证码:"),
            password=lambda: self._ask("两步验证密码:", secret=True),
        )

    # ---------- handlers ----------
    def on_save_creds(self) -> None:
        if self._selected_view_account() != "default":
            self.messagebox.showinfo("首次设置", "请切回原账号，或在当前账号的设置中修改 API 凭据。")
            return
        api_id = self.api_id_var.get().strip()
        api_hash = self.api_hash_var.get().strip()
        if not api_id or not api_hash:
            self.messagebox.showwarning("缺少信息", "请先填写 api_id 和 api_hash。")
            return
        path = self._account_registry.env_path("default")
        edits = {"api_id": api_id, "api_hash": api_hash}
        current = read_env_values(path)
        update_env(edits, path, partial=True)
        self._invalidate_monitor_transport(DEFAULT_ACCOUNT, {key for key in edits if edits[key] != current[key]})
        self.creds_available = True
        if getattr(self, "_setup_frame", None) is not None:
            self._setup_frame.destroy()
            self._setup_frame = None
        self._log("已保存凭据。现在点「Telegram 登录」。\n")

    def _invalidate_monitor_transport(self, account_id: str, edits) -> None:
        if not {"api_id", "api_hash", "phone", "proxy_host", "proxy_port",
                "proxy_username", "proxy_password"}.intersection(edits):
            return
        if account_id == DEFAULT_ACCOUNT:
            with self._default_settings_lock:
                self._default_network_revision = object()
                client = self.client
            if disable := getattr(client, "disable_monitor_recovery", None):
                disable()
        else:
            runtime = self._extra_runtimes.get(account_id)
            if invalidate := getattr(runtime, "invalidate_monitor_transport", None):
                invalidate()

    def _saved_session_file(self, account_id: str) -> Path:
        # AccountRegistry provides a stem; Telethon's SQLite backend appends .session.
        return self._account_registry.session_path(account_id).with_suffix(".session")

    def _check_saved_sessions_at_startup(self) -> None:
        if self._closing:
            return
        for account in self._account_registry.accounts():
            self._restore_saved_session(account.id)

    def _restore_saved_session(self, account_id: str) -> bool:
        """Reuse only the selected account's existing authorization; never show an auth dialog."""
        if (getattr(self, "_closing", False) or self._account_deleting(account_id)
                or account_id in getattr(self, "_account_cleanup_pending", ())
                or account_id == getattr(self, "_login_account_id", None)):
            return False
        if account_id == DEFAULT_ACCOUNT:
            if getattr(self, "client", None) is not None:
                return False
            pending = getattr(self, "_default_login_future", None)
        else:
            runtime = self._extra_runtimes.get(account_id)
            if (runtime is not None and runtime.client is not None
                    and runtime.status.startswith("已连接")):
                return False
            pending = getattr(self, "_extra_futures", {}).get(account_id)
        if pending is not None and not pending.done():
            return True
        if account_id != DEFAULT_ACCOUNT and self._disconnect_unconfirmed(runtime, pending):
            return False
        try:
            if not self._saved_session_file(account_id).is_file():
                return False
        except OSError as exc:
            self._log_account(account_id, f"[会话恢复] 无法读取会话文件：{type(exc).__name__}")
            return False

        if account_id == DEFAULT_ACCOUNT:
            async def restore_default():
                if self._closing:
                    return
                self._default_login_task = asyncio.current_task()
                try:
                    self._set_status("正在恢复登录")
                    await self._ensure_client()
                    try:
                        await self._load_dialogs()
                    except Exception as exc:
                        self._log_account(account_id, f"[频道列表] 加载失败：{type(exc).__name__}")
                except _SavedSessionMissing:
                    self._set_status("未登录")
                except (_SavedSessionExpired, UnauthorizedError, AuthKeyDuplicatedError):
                    self._set_status("登录已失效")
                except _SavedSessionMismatch:
                    self._set_status("会话与账号不匹配")
                except Exception as exc:
                    self._set_status("恢复登录失败")
                    self._log_account(account_id, f"[会话恢复] 连接失败：{type(exc).__name__}")
                finally:
                    self._default_login_task = None

            self._default_login_future = self.loop.submit(restore_default())
            return True

        from tgdl.multi_runtime import AccountMonitorRuntime

        account = next((item for item in self._account_registry.accounts()
                        if item.id == account_id), None)
        if account is None:
            return False

        def connected():
            if (not self._closing and self._extra_runtimes.get(account_id) is runtime
                    and not self._account_deleting(account_id)
                    and self._selected_view_account() == account_id):
                self._load_secondary_dialogs(account_id)

        runtime = AccountMonitorRuntime(
            account, self._account_registry, ask=self._ask, slots=getattr(self, "_slots", None),
            on_log=self._log_account, on_saved=self._log_download_account,
            on_progress=self._update_download_progress, restore_session_only=True,
            on_progress_state=lambda peer, mid, status: self._monitor_progress_state(
                peer, mid, status, account_id=account_id,
            ),
            on_authenticated=lambda: self.root.after(0, connected),
        )
        self._extra_runtimes[account_id] = runtime
        self._extra_futures[account_id] = self.loop.submit(runtime.run())
        return True

    def on_login(self) -> None:
        self._open_account_login(self._selected_view_account())

    def _open_account_login(self, account_id: str) -> None:
        """Open the same pinned login dialog for a selected account."""
        from tgdl.multi_runtime import AccountMonitorRuntime

        if self._closing or self._account_deleting(account_id):
            return
        existing = self._login_dialog
        if existing is not None:
            existing.win.lift()
            return
        if getattr(self, "_login_account_id", None) is not None:
            return  # A dialog constructor is processing nested Tk events.

        account = next((item for item in self._account_registry.accounts() if item.id == account_id), None)
        if account is None:
            return
        if account_id == "default" and self.client is not None:
            self._run_task(self._load_dialogs(), self.login_btn)
            return
        if account_id != "default":
            runtime = self._extra_runtimes.get(account_id)
            pending = self._extra_futures.get(account_id)
            if (runtime is not None and runtime.client is not None
                    and runtime.status.startswith("已连接")):
                self._load_secondary_dialogs(account_id, force=True)
                return
        else:
            pending = self._default_login_future
        if pending is not None and not pending.done():
            self.messagebox.showinfo("登录 Telegram", "该账号正在连接或清理上一次连接，请稍候。")
            return
        if account_id != DEFAULT_ACCOUNT and self._disconnect_unconfirmed(runtime, pending):
            self.messagebox.showwarning("登录 Telegram", "无法确认账号已安全断开，请重启下载器后再试。")
            return

        path = self._account_registry.env_path(account_id)
        values = read_env_values(path)
        if resolve_api_credentials({
            "TELEGRAM_API_ID": values["api_id"], "TELEGRAM_API_HASH": values["api_hash"],
        }) is None:
            if account_id == "default" and self.api_id_var.get().strip() and self.api_hash_var.get().strip():
                self.on_save_creds()
            else:
                self.messagebox.showwarning("缺少信息", "请先在当前账号的设置中填写 API ID 和 API Hash。")
                return

        def remember(phone: str) -> None:
            try:
                update_env({"phone": phone}, path, partial=True)
            except (OSError, ValueError):
                self._log_account(account_id, "[登录] 登录成功，但未能保存手机号。")

        def closed(dialog) -> None:
            if self._login_dialog is dialog:
                self._login_dialog = None
                self._login_account_id = None

        self._login_account_id = account_id
        try:
            dialog = TelegramLoginDialog(
                self, account_identity.label(account_id),
                on_close=closed, remember_phone=remember,
            )
        except Exception:
            self._login_account_id = None
            raise
        self._login_dialog = dialog

        def connected() -> None:
            if self._login_dialog is dialog:
                dialog.done()
            if (not self._closing and account_id != "default" and not self._account_deleting(account_id)
                    and self._extra_runtimes.get(account_id) is runtime and runtime.client is not None
                    and not runtime.stop_event.is_set()):
                getattr(self, "_account_cleanup_pending", set()).discard(account_id)
                self._load_secondary_dialogs(account_id)

        if account_id == "default":
            async def start_default():
                if self._closing:
                    return
                self._default_login_task = asyncio.current_task()
                try:
                    await self._ensure_client(authenticate=dialog.flow.authenticate)
                    self.root.after(0, connected)
                    try:
                        await self._load_dialogs()
                    except Exception as exc:
                        self._log_account(account_id, f"[频道列表] 加载失败：{type(exc).__name__}")
                finally:
                    self._default_login_task = None

            future = self.loop.submit(start_default())
            self._default_login_future = future
        else:
            runtime = AccountMonitorRuntime(
                account, self._account_registry, ask=self._ask, slots=getattr(self, "_slots", None),
                on_log=self._log_account, on_saved=self._log_download_account,
                on_progress=self._update_download_progress,
                on_progress_state=lambda peer, mid, status: self._monitor_progress_state(
                    peer, mid, status, account_id=account_id,
                ),
                authenticate=dialog.flow.authenticate,
                on_authenticated=lambda: self.root.after(0, connected),
            )
            self._extra_runtimes[account_id] = runtime
            future = self.loop.submit(runtime.run())
            self._extra_futures[account_id] = future

        def finished(done) -> None:
            try:
                done.result()
            except concurrent.futures.CancelledError:
                pass
            except Exception as exc:
                self._log_account(account_id, f"[登录] 启动失败：{type(exc).__name__}")

            def apply() -> None:
                if self._login_dialog is dialog:
                    dialog.done()
                    if not self._closing:
                        self.messagebox.showwarning(
                            "登录未完成", "请检查当前账号设置或日志，然后重试登录。",
                        )
            if not self._closing:
                self.root.after(0, apply)

        future.add_done_callback(finished)

    def on_list(self) -> None:
        account_id = self._selected_view_account()
        if self._account_deleting(account_id):
            return
        if account_id != "default":
            runtime = self._extra_runtimes.get(account_id)
            if runtime is None or runtime.client is None or not runtime.status.startswith("已连接"):
                if self._restore_saved_session(account_id):
                    return
                self.messagebox.showinfo("当前账号未连接", "请先使用主窗口的「Telegram 登录」。")
                return
            self._load_secondary_dialogs(account_id, force=True)
            return
        async def coro():
            await self._ensure_client()
            await self._load_dialogs()

        self._run_task(coro(), self.refresh_btn)

    async def _load_dialogs(self) -> None:
        items = await list_media_dialogs(self.client)
        rows = [
            (str(it.entity_id), it.kind, it.title, it.username or "")
            for it in items
        ]

        def apply():
            self._default_dialog_rows = rows
            if self._selected_view_account() == "default":
                self._dialog_rows = rows
                self._filter_dialog_tree()
            names = {str(row[0]): str(row[2]) for row in rows if row[2]}
            changes = {}
            for item in self._monitored:
                title = names.get(str(item["target"]))
                if title and title != item.get("name"):
                    changes[item["target"]] = {"name": title}
            if changes:
                self._save_monitor_details(changes)

        self.root.after(0, apply)
        print(f"已加载 {len(rows)} 个群组 / 频道。在左侧选一个，就能在右边各页操作。")

    def _filter_dialog_tree(self) -> None:
        rows = getattr(self, "_dialog_rows", [])
        keyword = self.dialog_search_var.get()
        selected = self.tree.selection()
        chosen = str(self.tree.item(selected[0], "values")[0]) if selected else None
        visible = filter_dialogs(rows, keyword)
        self.tree.delete(*self.tree.get_children())
        for row in visible:
            iid = str(row[0])
            kind = _DIALOG_KIND_LABELS.get(str(row[1]), row[1])
            self.tree.insert("", "end", iid=iid, values=(row[0], kind, row[2]))
            if iid == chosen:
                self.tree.selection_set(iid)
        self.dialog_search_count.set(f"{len(visible)} / {len(rows)}")
        self._update_tree_empty_hint(len(rows), len(visible))

    def _types_string(self) -> str:
        return ",".join(
            name
            for name, var in (
                ("photo", self.type_photo),
                ("video", self.type_video),
                ("animation", self.type_anim),
            )
            if var.get()
        )

    def on_download(self) -> None:
        if self._manual_transfer_busy():
            self._manual_busy_notice()
            return
        if self._channel_list_hidden():
            return
        job = self._pin_manual_action()
        if job is None:
            return
        target = self._selected_target()
        if not target:
            self.messagebox.showwarning("未选择", "请先在左侧列表选一个群组 / 频道，或在列表下方手动输入。")
            return
        types_raw = self._types_string()
        if not types_raw:
            self.messagebox.showwarning("未选择", "至少选择一种下载类型。")
            return
        limit = self.dl_limit.get().strip()
        concurrency, retries, chunks = self._manual_options(job)
        if not self._manual_capacity_available(job.account, concurrency):
            return

        async def download(client, settings):
            await download_channel(client, target=target, download_dir=settings.download_dir,
                                   temp_download_dir=settings.temp_download_dir,
                                   types=parse_types(types_raw), limit=int(limit) if limit else None,
                                   since=None, until=None, skip_existing=True, dry_run=False,
                                   concurrency=concurrency, retries=retries, chunk_concurrency=chunks,
                                   on_saved=lambda detail: self._log_download(f"[手动下载] {detail}"),
                                   on_progress=self._manual_progress(job.account),
                                   gui_slots=getattr(self, "_slots", None),
                                   stop_event=job.stop, account_id=job.account)
            print("下载完成。点窗口底部的「打开文件夹」查看。")
        self._submit_manual(job, self.download_btn, download, transfer=True)

    def _manual_capacity_available(self, account: str, workers: int) -> bool:
        slots = getattr(self, "_slots", None)
        if slots is not None and slots.ordinary_capacity(account, workers) == 0:
            self.messagebox.showinfo(
                "没有普通下载名额", "本账号的文件并发名额已全部预留给实时频道。"
                "请先将一个频道切回定时扫描、暂停该频道，或手动增加本账号的文件并发。"
            )
            return False
        return True

    def _monitor_log_progress(self, target: str, result, *, quota_reached: bool = False) -> None:
        """Accumulate slices silently; report only a completed scan round."""
        total = self._monitor_totals.setdefault(
            target, {"matched": 0, "queued": 0, "skipped": 0, "failed": 0,
                     "scanned_messages": 0, "batches": 0},
        )
        total["batches"] += 1
        for key in ("matched", "queued", "skipped", "failed", "scanned_messages"):
            total[key] += getattr(result, key, 0)
        if result.more_pending and not quota_reached:
            return
        channel = next((item for item in self._monitor_rows() if item["target"] == target), None)
        name = (channel.get("name") or target) if channel else target
        suffix = ""
        if quota_reached:
            limit = channel.get("batch_size", 100) if channel else 100
            suffix += f"｜达本轮上限{limit}，下轮续扫"
        if total["failed"]:
            suffix += f"｜失败{total['failed']}"
        self._log(
            f"[扫描] {name}：完成｜检查{total['scanned_messages']}条｜"
            f"匹配{total['matched']}｜新增{total['queued']}｜"
            f"跳过{total['skipped']}{suffix}\n"
        )
        self._monitor_totals.pop(target, None)

    def on_parse(self) -> None:
        if self._task_running(self.parse_btn):
            self._restore_task_button(self.parse_btn)
            return
        if self._channel_list_hidden():
            return
        job = self._pin_manual_action()
        if job is None:
            return
        target = self._selected_target()
        if not target:
            self.messagebox.showwarning("未选择", "请先在左侧列表选一个群组 / 频道，或在列表下方手动输入。")
            return
        limit = self.p_limit.get().strip()
        opts = {
            "no_previews": self.p_no_previews.get(),
            "catalog_only": self.p_catalog_only.get(),
            "no_bt": self.p_no_bt.get(),
            "dry": self.p_dry.get(),
        }

        async def parse(client, settings):
            kwargs = dict(
                target=target,
                download_dir=settings.download_dir,
                account_id=job.account,
                limit=int(limit) if limit else None,
                since=None,
                until=None,
                keep_previews=not opts["no_previews"],
                catalog_only=opts["catalog_only"],
                download_torrents=not opts["no_bt"],
                show_sensitive_details=False,
                dry_run=opts["dry"],
            )
            await parse_channel(client, **kwargs)
            print("解析完成。\n")

        self._submit_manual(job, self.parse_btn, parse)

    def _change_dir(self) -> None:
        from tkinter import filedialog

        account_id = self._selected_view_account()
        chosen = filedialog.askdirectory()
        if chosen and self._selected_view_account() == account_id:
            previous = self.download_dir_var.get()
            self.download_dir_var.set(chosen)
            try:
                self._save_dir_only()
            except (ValueError, OSError) as exc:
                self.download_dir_var.set(previous)
                self.messagebox.showwarning("无法保存下载目录", str(exc))

    def _open_folder(self) -> None:
        folder = self._current_download_dir()
        folder.mkdir(parents=True, exist_ok=True)
        try:
            if sys.platform.startswith("win"):
                os.startfile(str(folder))  # type: ignore[attr-defined]
            elif sys.platform == "darwin":
                subprocess.Popen(["open", str(folder)])
            else:
                subprocess.Popen(["xdg-open", str(folder)])
        except Exception as exc:  # noqa: BLE001
            self._log_account(self._selected_view_account(), f"[错误] 打不开文件夹:{exc}\n")

    def _show_centered_settings(self, window) -> None:
        """Position the completed form relative to the running app, not the desktop."""
        window.update_idletasks()
        parent = self.root
        left = parent.winfo_rootx() + (parent.winfo_width() - window.winfo_reqwidth()) // 2
        top = parent.winfo_rooty() + (parent.winfo_height() - window.winfo_reqheight()) // 2
        window.geometry(f"+{left}+{top}")
        window.deiconify()

    def _open_settings(self) -> None:
        settings_account_id = self._selected_view_account()
        account = next((row for row in self._account_registry.accounts()
                        if row.id == settings_account_id), None)
        if account is None:
            return
        tk, ttk = self.tk, self.ttk
        win = tk.Toplevel(self.root)
        win.withdraw()
        win.title(f"账号设置：{account_identity.label(settings_account_id)}")
        win.transient(self.root)
        body = ttk.Frame(win, padding=(self._px(18), self._px(14)))
        body.pack(fill="both", expand=True)
        pad = {"padx": self._px(8), "pady": self._px(4)}
        path = self._account_registry.env_path(settings_account_id)
        original = read_env_values(path)
        tdln_locked = tdln_controls_locked(original)
        fields = (
            ("api_id", "api_id", self.api_id_var, False),
            ("api_hash", "api_hash", self.api_hash_var, True),
            ("proxy_host", "SOCKS5 主机（留空则不用代理）", self.proxy_host_var, False),
            ("proxy_port", "SOCKS5 端口（例如 1080）", self.proxy_port_var, False),
            ("proxy_username", "代理用户名（选填）", self.proxy_username_var, False),
            ("proxy_password", "代理密码（选填）", self.proxy_password_var, True),
            ("download_dir", "下载目录", self.download_dir_var, False),
            ("temp_download_dir", "分块临时目录（建议 SSD，留空=下载目录）", self.temp_download_dir_var, False),
            ("phone", "手机号（选填，带国际区号）", None, False),
        )
        draft = {key: tk.StringVar(master=win, value=original[key])
                 for key, _label, _main_var, _secret in fields}
        remark = tk.StringVar(master=win, value=account.name)
        ttk.Label(body, text="本地备注（选填）").grid(row=0, column=0, sticky="w", **pad)
        ttk.Entry(body, textvariable=remark, width=43).grid(row=0, column=1, sticky="we", **pad)
        for row, (key, label, _main_var, secret) in enumerate(fields, start=1):
            ttk.Label(body, text=label).grid(row=row, column=0, sticky="w", **pad)
            entry = ttk.Entry(body, textvariable=draft[key], width=43, show="*" if secret else "")
            if key == "temp_download_dir" and tdln_locked:
                entry.configure(state="disabled")
            entry.grid(row=row, column=1, sticky="we", **pad)
        ttk.Label(
            body,
            text=("当前账号已启用 tdln；关闭 tdln 后可修改 SSD 缓存。"
                  if tdln_locked else
                  "SSD 缓存：最多占用 20 GiB，磁盘至少留 10 GiB 空闲；占满时新文件排队等待，不会改存到下载目录"),
            style="Muted.TLabel",
        ).grid(row=len(fields) + 1, column=0, columnspan=2, sticky="w", **pad)
        ttk.Button(body, text="检查并清理残留缓存", command=lambda: self._manual_cache_cleanup(
            draft["temp_download_dir"].get(), draft["download_dir"].get(),
            owner_id=settings_account_id,
        )).grid(
            row=len(fields) + 2, column=0, sticky="w", **pad
        )

        def save_and_close():
            if self._closing:
                return
            if self._selected_view_account() != settings_account_id:
                self.messagebox.showwarning(
                    "账号已切换", "设置窗口对应的账号已切换，请关闭窗口后重新打开。"
                )
                return
            try:
                new_remark = remark.get().strip()
                values = read_env_values(path)
                edits = {}
                for key, var in draft.items():
                    value = var.get()
                    if value != original[key]:
                        edits[key] = value if key in (
                            "proxy_username", "proxy_password", "download_dir", "temp_download_dir",
                        ) else value.strip()
                if tdln_controls_locked(values) and edits.get("temp_download_dir"):
                    raise ValueError("当前账号已启用 tdln；设置 SSD 缓存前，请先关闭 tdln。")
                values.update(edits)
                if edits:
                    host, port = values["proxy_host"], values["proxy_port"]
                    if port and not host:
                        raise ValueError("填写端口时必须填写 SOCKS5 主机。")
                    if host and not 1 <= int(port or "1080") <= 65535:
                        raise ValueError("SOCKS5 端口必须在 1-65535 之间。")
                    update_env(edits, path, partial=True)
                    self._invalidate_monitor_transport(settings_account_id, edits)
                if new_remark != account.name:
                    self._save_account_remark(settings_account_id, new_remark)
            except (ValueError, OSError) as exc:
                self.messagebox.showwarning("账号设置无效", str(exc), parent=win)
                return
            for key, _label, main_var, _secret in fields:
                if main_var is not None:
                    main_var.set(values[key])
            self._apply_storage_paths(settings_account_id, values)
            self._refresh_tdln_controls(values)
            win.destroy()
            runtime = self._extra_runtimes.get(settings_account_id)
            connected = (self.client is not None if settings_account_id == DEFAULT_ACCOUNT
                         else runtime is not None and runtime.client is not None)
            network_fields = {"api_id", "api_hash", "phone", "proxy_host", "proxy_port",
                              "proxy_username", "proxy_password"}
            if connected and network_fields.intersection(edits):
                self.messagebox.showinfo("设置已保存", "此账号的登录 / SOCKS5 更改在重启下载器后生效。")
            self._log_account(settings_account_id, "设置已保存。\n")

        ttk.Button(body, text="保存", command=save_and_close, style="Accent.TButton").grid(
            row=len(fields) + 2, column=1, sticky="e", **pad
        )
        if settings_account_id != DEFAULT_ACCOUNT:
            # Kept apart from Save; it always asks first (default "No").
            ttk.Separator(body).grid(row=len(fields) + 3, column=0, columnspan=2, sticky="ew",
                                     padx=pad["padx"], pady=self._px(10))
            danger = ttk.Frame(body)
            danger.grid(row=len(fields) + 4, column=0, columnspan=2, sticky="w", **pad)
            ttk.Button(danger, text="删除此账号…",
                       command=lambda: self._confirm_delete_account(settings_account_id, win)).pack(side="left")
            ttk.Label(danger, text="删除后不能恢复；已下载的文件不会删除", style="Muted.TLabel").pack(
                side="left", padx=(self._px(10), 0))
        self._show_centered_settings(win)

    # ---------- lifecycle ----------
    @staticmethod
    def _cleanup_path(raw: str) -> Path | None:
        if not raw:
            return None
        path = Path(raw).expanduser()
        return path if path.is_absolute() else data_dir() / path

    def _on_startup_cache_map(self, event) -> None:
        if event.widget is not self.root or self._startup_cache_started or self._closing:
            return
        self._startup_cache_started = True
        threading.Thread(target=self._startup_cache_cleanup, daemon=True).start()

    def _startup_cache_cleanup(self) -> None:
        # Do not touch Tk from the worker. Report through the normal log queue.
        seen = set()
        for account in self._account_registry.accounts():
            if self._closing:
                return
            try:
                env = read_env_values(self._account_registry.env_path(account.id))
                paths = (self._cleanup_path(env["temp_download_dir"]),
                         self._cleanup_path(env["download_dir"]))
            except (OSError, ValueError, RuntimeError) as exc:
                self._log_account(account.id, f"[缓存清理] 读取目录设置失败：{exc}")
                continue
            if paths in seen:
                continue
            seen.add(paths)
            report = inspect_cleanup(*paths, include_old_layout=False)
            if self._closing:
                return
            self._log_account(account.id, report.summary())
            for error in report.failed:
                self._log_account(account.id, f"[缓存清理] {error}")

    def _manual_cache_cleanup(self, ssd_raw=None, hdd_raw=None, *, owner_id=None):
        owner = self._selected_view_account() if owner_id is None else owner_id
        if ssd_raw is None:
            ssd_raw = self.temp_download_dir_var.get()
        if hdd_raw is None:
            hdd_raw = self.download_dir_var.get()
        ssd = self._cleanup_path(ssd_raw)
        hdd = self._cleanup_path(hdd_raw)
        # Work outside Tk's event loop: scanning a large HDD folder can block.
        def worker():
            report = inspect_cleanup(ssd, hdd)
            def finish():
                self._log_account(owner, report.summary() + "\n")
                if report.legacy:
                    total = len(report.legacy)
                    for path in report.legacy:
                        self._log_account(owner, f"[缓存清理] 待确认：{path}\n")
                    confirmed = self.messagebox.askyesno(
                        "旧版临时文件",
                        f"发现 {total} 项没有所有权标记的旧临时文件。"
                        "\n请先确认旧版本已关闭，并检查运行日志中列出的路径。"
                        "\n\n仍要清理这些文件吗？",
                        detail="\n".join(str(path) for path in report.legacy[:8]),
                    )
                    if confirmed:
                        threading.Thread(
                            target=legacy_worker, args=(set(report.legacy),), daemon=True,
                        ).start()
                for error in report.failed:
                    self._log_account(owner, f"[缓存清理] {error}\n")
            self.root.after(0, finish)

        def legacy_worker(approved):
            result = inspect_cleanup(ssd, hdd, approved_legacy=approved)
            self.root.after(0, lambda: self._log_account(owner, result.summary() + "\n"))
        threading.Thread(target=worker, daemon=True).start()

    def _interrupt_primary_monitor(self) -> None:
        worker = getattr(self, "_monitor_worker_task", None)
        if worker is None or worker is getattr(self, "_interrupted_monitor_worker", None):
            return
        self._interrupted_monitor_worker = worker
        # Keep the cross-thread Future joinable until child cleanup finishes.
        worker.get_loop().call_soon_threadsafe(lambda: None if worker.done() else worker.cancel())

    def _has_monitor_transfers(self, account_id: str) -> bool:
        if account_id != DEFAULT_ACCOUNT:
            runtime = self._extra_runtimes.get(account_id)
            return bool(runtime and runtime.active_count)
        future = getattr(self, "_monitor_download_future", None)
        return (future is not None and not future.done()
                and getattr(self, "_monitor_total_transfers", 0) > 0)

    def _confirm_cancel_current_download(self) -> None:
        if getattr(self, "_closing", False):
            return
        account_id = self._selected_view_account()
        choices = getattr(self, "_main_account_choices", {})
        name = next((label for label, owner in choices.items() if owner == account_id),
                    account_identity.label(account_id))
        monitor = self._has_monitor_transfers(account_id)
        affected = []
        if monitor:
            affected.append("监控下载")
        if account_id in getattr(self, "_link_jobs", {}):
            affected.append("链接下载")
        jobs = getattr(self, "_manual_jobs", {})
        trial = jobs.get(getattr(self, "_miaomiao_button", None))
        if trial is not None and trial.account == account_id:
            affected.append(getattr(trial, "bot_label", "Bot 试跑"))
        if (any(job is not trial and job.account == account_id for job in jobs.values())
                or (getattr(self, "_download_owner", DEFAULT_ACCOUNT) == account_id
                    and self._manual_transfer_busy() and not (trial and trial.transfer))):
            affected.append("手动任务（含媒体浏览和解析）")
        if not affected:
            self.messagebox.showinfo("取消本账号下载", f"账号「{name}」当前没有可取消的任务。", parent=self.root)
            return
        warning = "同时会暂停本账号的监控。" if monitor and self._visible_monitor_running() else ""
        if not self.messagebox.askyesno(
            "取消本账号下载", f"确定中断账号「{name}」的{'、'.join(affected)}吗？\n{warning}不影响其他账号。",
            parent=self.root, default="no",
        ):
            return
        # Tk keeps processing events while the prompt is open. Never extend a
        # manual-only confirmation to another account or a new monitor transfer.
        if self._selected_view_account() == account_id:
            self._cancel_current_download(include_monitor=monitor)

    def _cancel_current_download(self, *, include_monitor: bool = True) -> None:
        if getattr(self, "_closing", False):
            return
        account_id = self._selected_view_account()
        cancelled = self._cancel_link(account_id)
        for job in tuple(getattr(self, "_manual_jobs", {}).values()):
            if job.account == account_id:
                job.cancel()
                cancelled = True
        if account_id != DEFAULT_ACCOUNT:
            runtime = self._extra_runtimes.get(account_id)
            if include_monitor and self._has_monitor_transfers(account_id):
                runtime.cancel_transfers()
                self._log_account(account_id, "[监控] 正在取消当前下载并暂停监控；重新启动后继续未完成项目")
                self._monitor_refresh()
            elif not cancelled:
                self._log_account(account_id, "[下载] 当前没有可取消的下载任务")
            return
        # A secondary-owned manual transfer shares the global manual admission
        # limit, not the primary account's cancellation or monitor ownership.
        if getattr(self, "_download_owner", DEFAULT_ACCOUNT) == account_id:
            self._stop_download.set()
            if (self._manual_transfer_busy() and not any(
                    job.transfer for job in getattr(self, "_manual_jobs", {}).values())):
                self._download_future.cancel()
                cancelled = True
        if include_monitor and self._has_monitor_transfers(account_id):
            self._stop_primary_monitor()
            self._interrupt_primary_monitor()
            self._log("[监控] 正在取消当前下载并暂停监控；重新启动后继续未完成项目\n")
            cancelled = True
        if not cancelled:
            self._log("[下载] 当前没有可取消的下载任务\n")

    def _finish_close(self) -> None:
        if getattr(self, "_link_jobs", None) or getattr(self, "_manual_jobs", None):
            return
        if self._download_future is not None and not self._download_future.done():
            return
        if getattr(self, "_shutdown_started", False):
            return
        self._shutdown_started = True

        async def disconnect():
            tdln_dialog = getattr(self, "_tdln_setup_dialog", None)
            if tdln_dialog and tdln_dialog.future is not None:
                await asyncio.gather(asyncio.wrap_future(tdln_dialog.future), return_exceptions=True)
            starting = getattr(self, "_client_starting_task", None)
            if starting is not None and not starting.done():
                # Task.cancelling() was added in Python 3.11. Also track
                # our own disconnect on older versions, to avoid a second cancel.
                if (not getattr(self, "_client_starting_cleanup", False)
                        and not getattr(starting, "cancelling", lambda: 0)()):
                    starting.cancel()
                await asyncio.gather(starting, return_exceptions=True)
            # The authentication lock is released before Telegram's channel
            # list loads; join the still-running explicit login handler too.
            login = getattr(self, "_default_login_task", None)
            if login is not None and not login.done():
                login.cancel()
                await asyncio.gather(login, return_exceptions=True)
            # Cancellation can settle the thread-safe Future before the real
            # asyncio download task has removed its temporary chunk files.
            active = self._download_task
            if active is not None and not active.done():
                try:
                    await asyncio.wait_for(asyncio.shield(active), timeout=30)
                except (asyncio.CancelledError, Exception):
                    pass
            # A cancelled concurrent.futures.Future can report done() while
            # its underlying asyncio task still cleans up temporary chunks.
            monitor_worker = getattr(self, "_monitor_worker_task", None)
            if monitor_worker is not None and not monitor_worker.done():
                try:
                    await asyncio.shield(monitor_worker)
                except (asyncio.CancelledError, Exception):
                    pass
            for future in (self._monitor_scan_future, self._monitor_download_future):
                if future is not None and not future.done():
                    try:
                        await asyncio.wrap_future(future)
                    except (asyncio.CancelledError, Exception):
                        pass
            # Secondary runtimes are interrupted through runtime.stop().
            # These Futures are never cancelled from Tk, so completion means
            # the async tasks have cleaned up and their clients disconnected.
            for extra in getattr(self, "_extra_futures", {}).values():
                if not extra.done():
                    try:
                        await asyncio.wrap_future(extra)
                    except (asyncio.CancelledError, Exception):
                        pass
            if self.client is not None:
                await self.client.disconnect()

        try:
            future = self.loop.submit(disconnect())
            future.add_done_callback(lambda _f: self.root.after(0, self._destroy_after_disconnect))
        except Exception:
            self._destroy_after_disconnect()

    def _destroy_after_disconnect(self) -> None:
        self._telethon_diag_uninstall()
        sys.stdout, sys.stderr = self._stdout, self._stderr
        store = getattr(self, "_log_store", None)
        if store is not None:
            store.close()
        self.loop.stop()
        self.root.destroy()

    def _restore_window_layout(self) -> None:
        width, height = self.root.winfo_screenwidth(), self.root.winfo_screenheight()
        scale = self._ui.scale
        area = primary_client_area(width, height, scale)
        self.root.geometry(load_window_geometry(width, height, scale, area=area))
        if area is not None:
            width, height = area.width, area.height
        self.root.minsize(*minimum_size(width, height, scale))

    def _save_window_layout(self) -> None:
        if getattr(self, "root", None) is None:
            return
        sidebar = self._sidebar_layout()
        if self.root.state() == "normal":
            ui = getattr(self, "_ui", None)
            scale = ui.scale if ui is not None else 1.0
            width, height = self.root.winfo_screenwidth(), self.root.winfo_screenheight()
            if save_window_geometry(
                self.root.geometry(), width, height, scale=scale, sidebar=sidebar,
                area=primary_client_area(width, height, scale),
            ):
                return
        # A zoomed, iconic or invalid rectangle says nothing about the last
        # normal window. The sidebar preference is independent of that rect.
        if sidebar is not None:
            save_sidebar_state(sidebar)

    def _on_close(self) -> None:
        if self._closing:
            return
        manual_busy = self._download_future is not None and not self._download_future.done()
        monitor_busy = getattr(self, "_monitor_total_transfers", 0) > 0
        extra_busy = any(
            runtime.active_count > 0 for runtime in getattr(self, "_extra_runtimes", {}).values()
        )
        link_jobs = getattr(self, "_link_jobs", {})
        jobs = getattr(self, "_manual_jobs", {})
        manual_jobs = tuple(jobs.values())
        trial = jobs.get(getattr(self, "_miaomiao_button", None))
        trial_active = trial is not None and not trial.transfer
        trial_label = getattr(trial, "bot_label", "Bot 试跑")
        downloading = manual_busy or monitor_busy or extra_busy or bool(link_jobs) or any(
            job.transfer for job in manual_jobs
        )
        busy = downloading or bool(manual_jobs)
        decision = True
        if trial_active and not downloading:
            others = "及其他手动操作" if len(manual_jobs) > 1 else ""
            if not self.messagebox.askyesno(
                "安全退出", f"退出将停止{trial_label}{others}，确定退出吗？", default="no",
            ):
                return
        elif busy:
            notice = f"退出时会停止{trial_label}。\n" if trial_active else ""
            decision = self.messagebox.askyesnocancel(
                "安全退出",
                f"当前有文件正在下载。\n{notice}\n"
                "是：等待已开始的文件完成后退出（不再启动新文件）\n"
                "否：取消正在下载的文件并退出\n"
                "取消：继续下载，不退出",
            )
            if decision is None:
                return
        self._save_window_layout()
        self._closing = True
        for job in manual_jobs:
            if not decision or not job.transfer:
                job.cancel()
            else:
                job.stop.set()
        if decision:
            for owner, job in tuple(link_jobs.items()):
                if not job.started:
                    self._cancel_link(owner)
        if dialog := getattr(self, "_login_dialog", None):
            dialog.cancel()
        if tdln_dialog := getattr(self, "_tdln_setup_dialog", None):
            tdln_dialog.cancel()
        if self._monitor_active:
            self._stop_primary_monitor()
        self._stop_download.set()
        for runtime in getattr(self, "_extra_runtimes", {}).values():
            runtime.stop(cancel=not decision)
        if hasattr(self, "_monitor_scan_stop"):
            self._monitor_scan_stop.set()
        if hasattr(self, "_monitor_download_stop"):
            self._request_primary_download_stop()
        if busy:
            if not decision:
                for owner in tuple(link_jobs):
                    self._cancel_link(owner)
                if manual_busy and not any(job.transfer for job in manual_jobs):
                    self._download_future.cancel()
                if monitor_busy:
                    self._interrupt_primary_monitor()
            if trial_active and not downloading:
                self._log(f"[退出] 正在停止{trial_label}\n")
            else:
                self._log(
                    "[退出] 等待当前已开始的文件完成后关闭\n"
                    if decision else "[退出] 正在取消下载\n"
                )
            if manual_busy:
                return
        self._finish_close()

    def run(self) -> None:
        self.root.mainloop()


if __name__ == "__main__":
    run_gui()

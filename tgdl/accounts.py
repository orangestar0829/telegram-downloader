"""Per-account configuration locations with backwards-compatible migration."""
from __future__ import annotations

import errno
import json
import os
import re
import stat
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path

from tgdl.paths import data_file_present, prepare_data_dir

DEFAULT_ACCOUNT = "default"
_SAFE_ID = re.compile(r"^[a-z0-9_-]{1,48}$")


def _plain_entry(
    path: Path, *, directory: bool = False, dir_fd: int | None = None,
) -> tuple[int, int] | None:
    """Missing is retryable. Never follow a link or assume an I/O error means absent."""
    try:
        info = (path.lstat() if dir_fd is None else
                os.stat(path.name, dir_fd=dir_fd, follow_symlinks=False))
    except FileNotFoundError:
        return None
    if getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT:
        raise OSError(f"账号数据路径包含重解析点：{path.name}")
    if not (stat.S_ISDIR(info.st_mode) if directory else
            stat.S_ISREG(info.st_mode) and info.st_nlink == 1):
        raise OSError(f"账号数据路径不是独立的普通文件或目录：{path.name}")
    return info.st_dev, info.st_ino


def _checked_directory(path: Path) -> tuple[int, int] | None:
    # lstat on the leaf alone follows a junction/symlink in any parent.
    path = path.absolute()
    for parent in reversed(path.parents):
        if _plain_entry(parent, directory=True) is None:
            return None
    return _plain_entry(path, directory=True)


def _clear_account_files(folder: Path, files: tuple[Path, ...]) -> None:
    identity = _checked_directory(folder)
    if identity is None:
        return
    # Inspect every candidate before removing the first, including SQLite sidecars.
    candidates = [(path, _plain_entry(path)) for path in files]
    fd = None
    try:
        if os.unlink in os.supports_dir_fd:
            fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            opened = os.fstat(fd)
            if (opened.st_dev, opened.st_ino) != identity:
                raise OSError("账号目录已变更，请重试。")
        for path, expected in candidates:
            if expected is None:
                continue
            if fd is None and _checked_directory(folder) != identity:
                raise OSError("账号目录已变更，请重试。")
            if _plain_entry(path, dir_fd=fd) != expected:
                raise OSError("账号数据已变更，请重试。")
            if fd is not None:
                os.unlink(path.name, dir_fd=fd)
            else:  # Windows does not support dir_fd.
                path.unlink()
    finally:
        if fd is not None:
            os.close(fd)
    if _checked_directory(folder) != identity:
        raise OSError("账号目录已变更，请重试。")
    try:
        folder.rmdir()  # Empty only. Downloads and even unknown empty directories stay.
    except OSError as exc:
        if exc.errno not in (errno.ENOTEMPTY, errno.EEXIST):
            raise
        if _checked_directory(folder) != identity or any(_plain_entry(p) for p in files):
            raise OSError("账号数据已变更，请重试。") from None


@dataclass(frozen=True)
class Account:
    id: str
    name: str


class AccountRegistry:
    """All account config/session/monitor files live in accounts/<id>/.

    Root-level legacy files remain only as downgrade backups. The shared
    download-history SQLite database stays at the data root.
    """

    def __init__(self, root: Path | None = None) -> None:
        self.root = Path(root) if root is not None else prepare_data_dir()
        self.registry_file = self.root / "accounts.json"
        # Keep the default's optional remark alongside its other account data.
        # Older builds expect accounts.json to contain secondary accounts only.
        self._default_remark_file = self.root / "accounts" / DEFAULT_ACCOUNT / "remark.json"

    @staticmethod
    def validate(account_id: str) -> str:
        if not _SAFE_ID.fullmatch(account_id):
            raise ValueError("Invalid account id")
        return account_id

    def accounts(self) -> list[Account]:
        try:
            raw_remark = json.loads(self._default_remark_file.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            # An optional display setting must not block access to any account.
            raw_remark = ""
        remark = raw_remark.strip() if isinstance(raw_remark, str) else ""
        return [Account(DEFAULT_ACCOUNT, remark), *self._secondary_accounts()]

    def _secondary_accounts(self) -> list[Account]:
        result = []
        if not data_file_present(self.registry_file):
            return result
        rows = json.loads(self.registry_file.read_text(encoding="utf-8"))
        if not isinstance(rows, list):
            raise ValueError("Invalid account registry")
        seen = {DEFAULT_ACCOUNT}
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError("Invalid account registry entry")
            account_id = self.validate(str(row.get("id", "")))
            raw_name = row.get("remark", row.get("name", ""))
            name = raw_name.strip() if isinstance(raw_name, str) else ""
            if account_id in seen:
                raise ValueError("Duplicate account id")
            seen.add(account_id)
            result.append(Account(account_id, name))
        return result

    @staticmethod
    def _write_json(path: Path, data: object) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        # Do not truncate a pre-existing file or follow an old .tmp link.
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=path.parent, prefix=path.name + ".",
                suffix=".tmp", delete=False,
            ) as stream:
                temporary = Path(stream.name)
                json.dump(data, stream, ensure_ascii=False, indent=2)
            temporary.replace(path)
            temporary = None
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)

    def _write(self, rows: list[Account]) -> None:
        # Older builds require a nonempty name when reading accounts.json.
        # Carry an explicit empty remark without making downgrade lose accounts.
        self._write_json(self.registry_file, [
            {"id": a.id, "name": a.name} if a.name else
            {"id": a.id, "name": f"账号 {a.id[:8]}", "remark": ""}
            for a in rows
        ])

    def add(self, name: str = "") -> Account:
        name = name.strip()
        existing = self.accounts()
        account = Account(uuid.uuid4().hex[:16], name)
        while account.id in {a.id for a in existing}:
            account = Account(uuid.uuid4().hex[:16], name)
        from tgdl.config import read_env_values, update_env

        original = read_env_values(self.env_path(DEFAULT_ACCOUNT), include_process=False)
        values = {
            "api_id": original["api_id"], "api_hash": original["api_hash"],
            "phone": "", "download_dir": original["download_dir"],
            "temp_download_dir": original["temp_download_dir"],
            "proxy_host": "", "proxy_port": "", "proxy_username": "",
            "proxy_password": "", "media_concurrency": "1",
            "media_retries": original["media_retries"],
            "chunk_concurrency": original["chunk_concurrency"],
            "media_speed_kib": original["media_speed_kib"],
            "monitor_auto_throttle": "0",  # Never inherit another account's opt-in.
        }
        update_env(values, self.env_path(account.id))
        self._write(existing[1:] + [account])
        return account

    def rename(self, account_id: str, name: str) -> None:
        name = name.strip()
        if account_id == DEFAULT_ACCOUNT:
            self._write_json(self._default_remark_file, name)
            return
        rows = self.accounts()[1:]
        if not any(a.id == account_id for a in rows):
            raise ValueError("Unknown account")
        self._write([Account(a.id, name if a.id == account_id else a.name) for a in rows])

    def remove(self, account_id: str) -> None:
        """Clear known secondary-account files before unlisting the account.

        A locked file or failed registry write raises and leaves a retryable
        entry. A retry tolerates already removed files, not unsafe paths.
        """
        self.validate(account_id)
        if account_id == DEFAULT_ACCOUNT:
            raise ValueError("原账号不能删除")
        root = _checked_directory(self.root)
        index = _plain_entry(self.registry_file)
        rows = self._secondary_accounts()
        if not any(a.id == account_id for a in rows):
            raise ValueError("Unknown account")
        session = self.session_path(account_id).with_suffix(".session")
        monitor = self.monitor_path(account_id)
        # Session first: a Windows session lock should leave settings intact.
        # tdln stores may be shared, and neither a download nor a backup is ours.
        _clear_account_files(session.parent, (
            session, *(session.with_name(session.name + suffix) for suffix in ("-wal", "-shm", "-journal")),
            monitor, monitor.with_suffix(".tmp"), self.env_path(account_id), session.parent / "miaomiao.json",
            session.parent / "bot-state.json",
        ))
        if (_checked_directory(self.root) != root or _plain_entry(self.registry_file) != index
                or self._secondary_accounts() != rows):
            raise OSError("账号列表已变更，请重试。")
        self._write([a for a in rows if a.id != account_id])

    def account_dir(self, account_id: str) -> Path:
        self.validate(account_id)
        if account_id == DEFAULT_ACCOUNT:
            return self.root
        return self.root / "accounts" / account_id

    def env_path(self, account_id: str) -> Path:
        self.validate(account_id)
        return self.root / "accounts" / account_id / ".env"

    def session_path(self, account_id: str) -> Path:
        self.validate(account_id)
        return self.root / "accounts" / account_id / "tgdl_session"

    def monitor_path(self, account_id: str) -> Path:
        self.validate(account_id)
        return self.root / "accounts" / account_id / "monitored_channels.json"

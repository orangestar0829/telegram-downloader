from __future__ import annotations

import os
import re
import tempfile
import threading
from dataclasses import dataclass
from io import StringIO
from pathlib import Path

from dotenv import dotenv_values
from dotenv.parser import parse_stream
from tgdl.errors import TGDLInputError
from tgdl.paths import data_file_present, prepare_data_dir

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = prepare_data_dir()
SESSION_PATH = DATA_DIR / "accounts" / "default" / "tgdl_session"
ENV_PATH = DATA_DIR / "accounts" / "default" / ".env"

_ENV_KEYS = {
    "TELEGRAM_API_ID": "api_id",
    "TELEGRAM_API_HASH": "api_hash",
    "TELEGRAM_PHONE": "phone",
    "DOWNLOAD_DIR": "download_dir",
    "TEMP_DOWNLOAD_DIR": "temp_download_dir",
    "SOCKS5_HOST": "proxy_host",
    "SOCKS5_PORT": "proxy_port",
    "SOCKS5_USERNAME": "proxy_username",
    "SOCKS5_PASSWORD": "proxy_password",
    "MEDIA_CONCURRENCY": "media_concurrency",
    "MEDIA_RETRIES": "media_retries",
    "CHUNK_CONCURRENCY": "chunk_concurrency",
    "MEDIA_SPEED_KIB": "media_speed_kib",
    "REALTIME_EXTRA_SLOTS": "realtime_extra_slots",
    "MONITOR_AUTO_THROTTLE": "monitor_auto_throttle",
    "TGDL_TDLN_ENABLED": "tdln_enabled",
    "TGDL_TDLN_CONTROLS_SAVED": "tdln_controls_saved",
    "TGDL_TDLN_PREVIOUS_SPEED": "tdln_previous_speed",
    "TGDL_TDLN_PREVIOUS_AUTO": "tdln_previous_auto",
    "TGDL_TDLN_PREVIOUS_CACHE": "tdln_previous_cache",
    "TGDL_TDLN_EXE": "tdln_executable",
    "TGDL_TDLN_DATA": "tdln_data_dir",
    "TGDL_TDLN_NAMESPACE": "tdln_namespace",
}


# GUI settings and the login worker can save the same account concurrently.
_ENV_WRITE_LOCK = threading.Lock()


_LITERAL_ENV_VALUE = re.compile(r"[a-zA-Z0-9_.:/+@,-]+")
_ENV_BINDING = re.compile(
    r"(?P<key>\s*(?:export[^\S\r\n]+)?(?:'[^']+'|[^=\s#]+))"
    r"(?P<equals>[^\S\r\n]*=[^\S\r\n]*)?"
)
_ENV_QUOTED_VALUE = re.compile(r"""(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')""", re.DOTALL)
_ENV_EOL = re.compile(r"\r\n|\r|\n")
_ENV_INLINE_COMMENT = re.compile(r"[^\S\r\n]+#")
_ENV_ESCAPES = str.maketrans({"\\": r"\\", '"': r'\"', "\n": r"\n", "\r": r"\r", "\t": r"\t"})


@dataclass(frozen=True)
class Settings:
    api_id: int
    api_hash: str
    phone: str | None
    download_dir: Path
    proxy_host: str | None = None
    proxy_port: int | None = None
    proxy_username: str | None = None
    proxy_password: str | None = None
    media_concurrency: int = 3
    media_retries: int = 2
    chunk_concurrency: int = 1  # Legacy external tdln worker count; native window is automatic.
    media_speed_kib: int = 0
    temp_download_dir: Path | None = None
    session_path: Path | None = None
    monitor_auto_throttle: bool = False
    tdln_executable: Path | None = None
    tdln_data_dir: Path | None = None
    tdln_namespace: str = "default"


def tdln_requested(enabled: str, executable: str) -> bool:
    # Existing installations used the mere presence of an exe as opt-in.
    return parse_monitor_auto_throttle(enabled) if enabled.strip() else bool(executable.strip())


def tdln_control_conflicts(values: dict[str, str]) -> tuple[str, ...]:
    conflicts = []
    try:
        speed_is_off = int(values.get("media_speed_kib", "") or "0") == 0
    except ValueError:
        speed_is_off = False
    if not speed_is_off:
        conflicts.append("监控总限速")
    if parse_monitor_auto_throttle(values.get("monitor_auto_throttle")):
        conflicts.append("自动降速降流")
    if values.get("temp_download_dir"):
        conflicts.append("SSD 分块临时目录")
    return tuple(conflicts)


def tdln_controls_locked(values: dict[str, str]) -> bool:
    return (tdln_requested(values.get("tdln_enabled", ""), values.get("tdln_executable", ""))
            and bool(values.get("tdln_executable", "").strip())
            and not tdln_control_conflicts(values))


_TDLN_CONTROL_PRESET = (
    ("media_speed_kib", "tdln_previous_speed", "0"),
    ("monitor_auto_throttle", "tdln_previous_auto", "0"),
    ("temp_download_dir", "tdln_previous_cache", ""),
)


def tdln_control_edits(saved: dict[str, str], *, enabled: bool, confirmed: bool) -> dict[str, str]:
    """Apply or restore the account preset in the same atomic save as the engine switch."""
    has_snapshot = saved.get("tdln_controls_saved") == "1"
    if enabled:
        conflicts = tdln_control_conflicts(saved)
        if not conflicts:
            return {}
        if not confirmed:
            raise TGDLInputError("请先确认暂停：" + "、".join(conflicts) + "。当前设置未更改。")
        edits = {key: inactive for key, _backup, inactive in _TDLN_CONTROL_PRESET}
        if not has_snapshot:
            edits["tdln_controls_saved"] = "1"
            for key, backup, inactive in _TDLN_CONTROL_PRESET:
                edits[backup] = saved.get(key, inactive)
        return edits
    if not has_snapshot:
        return {}
    edits = {"tdln_controls_saved": "0"}
    for key, backup, inactive in _TDLN_CONTROL_PRESET:
        edits[key] = saved.get(backup, inactive)
        edits[backup] = ""
    return edits


def parse_tdln_config(exe: str, data: str, namespace: str) -> tuple[Path | None, Path | None, str]:
    def absolute(raw: str, label: str) -> Path | None:
        if not raw.strip():
            return None
        path = Path(raw.strip()).expanduser()
        if not path.is_absolute() or "\x00" in raw:
            raise TGDLInputError(f"{label} 必须是绝对路径。")
        return path

    namespace = namespace.strip() or "default"
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", namespace) or ".." in namespace:
        raise TGDLInputError("tdln 账号名格式无效；请填写 account ls 中的 namespace。")
    return absolute(exe, "tdln 程序"), absolute(data, "tdln 数据目录"), namespace


def default_download_dir() -> Path:
    """Sensible default so users never have to pick a folder."""
    return Path.home() / "Downloads" / "TelegramDownloader"


def _bundled_defaults() -> tuple[str, str] | None:
    """Optional api_id/api_hash baked into the build (tgdl/_defaults.py).

    This lets a distributed build ship its own credentials so end users only
    log in with their phone — exactly like the official client. The file is
    generated at build time from repo secrets and is never committed.
    """
    try:
        from tgdl import _defaults  # type: ignore[attr-defined]

        api_id = str(getattr(_defaults, "API_ID", "")).strip()
        api_hash = str(getattr(_defaults, "API_HASH", "")).strip()
        if api_id and api_hash:
            return api_id, api_hash
    except Exception:
        pass
    return None


def _file_env(path: Path) -> dict[str, str]:
    """Read a private account .env without altering global process state."""
    if not data_file_present(path):
        return {}
    with path.open(encoding="utf-8-sig", newline="") as stream:
        parsed = dotenv_values(stream=stream, interpolate=False)
    # Like load_dotenv, a bare KEY makes no assignment; KEY= is an explicit empty value.
    return {key: value for key, value in parsed.items() if value is not None}


def _account_env(path: Path) -> dict[str, str]:
    """Default/CLI: file > process; other accounts: file only. Never export."""
    source = {}
    if path.resolve() == ENV_PATH.resolve():
        source = {key: os.environ[key] for key in _ENV_KEYS
                  if key != "MONITOR_AUTO_THROTTLE" and key in os.environ}
        # These legacy process inputs were stripped; account file strings stay literal.
        for key in ("DOWNLOAD_DIR", "TEMP_DOWNLOAD_DIR", "SOCKS5_USERNAME"):
            if key in source:
                source[key] = source[key].strip()
    source.update(_file_env(path))
    return source


def resolve_api_credentials(env: dict[str, str] | None = None) -> tuple[str, str] | None:
    """Use default/CLI inputs or an isolated explicit mapping, then bundled keys."""
    source = _account_env(ENV_PATH) if env is None else env
    api_id = (source.get("TELEGRAM_API_ID", "") or "").strip()
    api_hash = (source.get("TELEGRAM_API_HASH", "") or "").strip()
    if api_id and api_hash:
        return api_id, api_hash
    return _bundled_defaults()


def credentials_available() -> bool:
    """True when the app already has api_id/api_hash (saved or bundled)."""
    return resolve_api_credentials() is not None


def read_env_values(path: Path | None = None, *, include_process: bool = True) -> dict[str, str]:
    """Read effective GUI values, or file-only values for copying saved account defaults."""
    values = {
        "api_id": "", "api_hash": "", "phone": "",
        "download_dir": str(default_download_dir()),
        "temp_download_dir": "",
        "proxy_host": "", "proxy_port": "",
        "proxy_username": "", "proxy_password": "",
        "media_concurrency": "3", "media_retries": "2",
        "chunk_concurrency": "1", "media_speed_kib": "0",
        "monitor_auto_throttle": "0", "realtime_extra_slots": "3",
        "tdln_enabled": "", "tdln_executable": "", "tdln_data_dir": "", "tdln_namespace": "default",
        "tdln_controls_saved": "", "tdln_previous_speed": "", "tdln_previous_auto": "", "tdln_previous_cache": "",
    }
    source_path = Path(path) if path is not None else ENV_PATH
    source = _account_env(source_path) if include_process else _file_env(source_path)
    for key, value in source.items():
        field = _ENV_KEYS.get(key)
        if field and value:
            values[field] = value
    return values


def _encode_env_value(key: str, value: str) -> str:
    if "\x00" in value:
        raise TGDLInputError(f"{key} cannot contain a NUL character.")
    if _LITERAL_ENV_VALUE.fullmatch(value):
        return value
    return '"' + value.translate(_ENV_ESCAPES) + '"'


def _replace_env_binding(original: str, old_value: str | None, encoded: str) -> str:
    """Replace only the value, retaining indentation, export, comments and EOL."""
    head = _ENV_BINDING.match(original)
    if head is None:  # The dotenv parser only gets here for a recognized key.
        raise TGDLInputError("Cannot safely update an existing .env setting.")
    rest = original[head.end():]
    equals = head["equals"]
    if equals is None:
        suffix = rest
    elif rest.startswith(('"', "'")):
        quoted = _ENV_QUOTED_VALUE.match(rest)
        if quoted is None:
            raise TGDLInputError("Cannot safely update an existing quoted .env setting.")
        suffix = rest[quoted.end():]
    elif old_value == "" and rest.startswith("#"):
        suffix = rest
    else:
        comment = _ENV_INLINE_COMMENT.search(rest)
        suffix = rest[comment.start():] if comment else rest[len(rest.rstrip()):]
    if suffix.startswith("#"):
        suffix = " " + suffix
    return head["key"] + (equals or "=") + encoded + suffix


def update_env(values: dict[str, str], path: Path | None = None, *, partial: bool = False) -> Path:
    """Save account values; partial saves write only supplied fields, without defaults."""
    desired = {} if partial else {
        "TELEGRAM_API_ID": values.get("api_id", ""),
        "TELEGRAM_API_HASH": values.get("api_hash", ""),
        "TELEGRAM_PHONE": values.get("phone", ""),
        "DOWNLOAD_DIR": values.get("download_dir", "") or "./downloads",
    }
    # Full saves retain the original core defaults; GUI patches must opt in explicitly.
    for key, name in _ENV_KEYS.items():
        if name in values and (partial or key not in desired):
            desired[key] = values[name]
    encoded = {key: _encode_env_value(key, value) for key, value in desired.items()}
    destination = Path(path) if path is not None else ENV_PATH
    # Atomic replacement protects readers; serialize the whole update so two
    # in-process writers cannot merge against the same stale file contents.
    with _ENV_WRITE_LOCK:
        return _write_env(destination, desired, encoded)


def _write_env(destination: Path, desired: dict[str, str], encoded: dict[str, str]) -> Path:
    if data_file_present(destination):
        with destination.open(encoding="utf-8", newline="") as stream:
            existing = stream.read()
    else:
        existing = ""
    bom = "\ufeff" if existing.startswith("\ufeff") else ""
    bindings = list(parse_stream(StringIO(existing.removeprefix("\ufeff"))))
    seen: set[str] = set()
    output: list[str] = [bom]
    for binding in bindings:
        key, value, original, _error = binding
        if key in encoded:
            seen.add(key)
            if value != desired[key]:
                output.append(_replace_env_binding(original.string, value, encoded[key]))
                continue
        output.append(original.string)
    updated = "".join(output)
    if missing := [key for key in desired if key not in seen]:
        newline = _ENV_EOL.search(existing)
        eol = newline[0] if newline else "\n"
        if updated != bom and not updated.endswith(("\r", "\n")):
            updated += eol
        updated += "".join(f"{key}={encoded[key]}{eol}" for key in missing)

    if updated == existing:
        return destination

    # A parse-back check also protects installations whose older dotenv parser
    # misinterprets a quoted value ending in a literal backslash.
    expected = {binding.key: binding.value for binding in bindings if binding.key is not None}
    expected.update(desired)
    reparsed = {
        binding.key: binding.value
        for binding in parse_stream(StringIO(updated.removeprefix("\ufeff")))
        if binding.key is not None
    }
    if expected != reparsed:
        raise TGDLInputError("Cannot save .env without changing its values. Upgrade python-dotenv and check the file.")

    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="", dir=destination.parent,
            prefix=destination.name + ".", suffix=".tmp", delete=False,
        ) as stream:
            temporary = Path(stream.name)
            stream.write(updated)
        temporary.replace(destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return destination


def load_settings(*, env_path: Path | None = None, session_path: Path | None = None) -> Settings:
    settings_path = Path(env_path) if env_path is not None else ENV_PATH
    values = _account_env(settings_path)
    creds = resolve_api_credentials(values)
    raw = values.get
    phone = raw("TELEGRAM_PHONE", "").strip() or None
    dd_raw = raw("DOWNLOAD_DIR", "")
    download_dir = Path(dd_raw).expanduser() if dd_raw else default_download_dir()
    if not download_dir.is_absolute():
        download_dir = DATA_DIR / download_dir
    staging_raw = raw("TEMP_DOWNLOAD_DIR", "")
    staging_dir = Path(staging_raw).expanduser() if staging_raw else None
    if staging_dir is not None and not staging_dir.is_absolute():
        staging_dir = DATA_DIR / staging_dir

    if creds is None:
        raise TGDLInputError(
            "Missing TELEGRAM_API_ID / TELEGRAM_API_HASH.\n"
            "1. Open https://my.telegram.org -> API development tools\n"
            "2. Enter api_id and api_hash once in the app (they are remembered)."
        )
    api_id_raw, api_hash = creds
    try:
        api_id = int(api_id_raw)
    except ValueError as exc:
        raise TGDLInputError("TELEGRAM_API_ID must be a number.") from exc

    host = raw("SOCKS5_HOST", "").strip() or None
    raw_port = raw("SOCKS5_PORT", "").strip()
    if raw_port and host is None:
        raise TGDLInputError("SOCKS5_PORT requires SOCKS5_HOST.")
    proxy_port = _bounded_int(raw_port or "1080", "SOCKS5_PORT", 1, 65535) if host else None

    tdln_executable, tdln_data_dir, tdln_namespace = None, None, "default"
    if tdln_requested(raw("TGDL_TDLN_ENABLED", ""), raw("TGDL_TDLN_EXE", "")):
        tdln_executable, tdln_data_dir, tdln_namespace = parse_tdln_config(
            raw("TGDL_TDLN_EXE", ""), raw("TGDL_TDLN_DATA", ""), raw("TGDL_TDLN_NAMESPACE", ""),
        )
        if tdln_executable is None:
            raise TGDLInputError("启用 tdln 时必须提供 tdln 程序路径。")

    return Settings(
        api_id=api_id,
        api_hash=api_hash,
        phone=phone,
        download_dir=download_dir,
        proxy_host=host,
        proxy_port=proxy_port,
        proxy_username=raw("SOCKS5_USERNAME", "") or None,
        proxy_password=raw("SOCKS5_PASSWORD", "") or None,
        media_concurrency=_bounded_int(
            raw("MEDIA_CONCURRENCY") or str(Settings.media_concurrency), "MEDIA_CONCURRENCY", 1, 8
        ),
        media_retries=_bounded_int(
            raw("MEDIA_RETRIES") or str(Settings.media_retries), "MEDIA_RETRIES", 0, 5
        ),
        chunk_concurrency=_bounded_int(
            raw("CHUNK_CONCURRENCY") or str(Settings.chunk_concurrency), "CHUNK_CONCURRENCY", 1, 8
        ),
        media_speed_kib=_bounded_int(
            raw("MEDIA_SPEED_KIB") or str(Settings.media_speed_kib), "MEDIA_SPEED_KIB", 0, 1048576
        ),
        temp_download_dir=staging_dir,
        session_path=session_path if session_path is not None else SESSION_PATH,
        monitor_auto_throttle=parse_monitor_auto_throttle(raw("MONITOR_AUTO_THROTTLE")),
        tdln_executable=tdln_executable,
        tdln_data_dir=tdln_data_dir,
        tdln_namespace=tdln_namespace,
    )


def parse_monitor_auto_throttle(raw: str | None) -> bool:
    """An explicit, recognized per-account value is required to opt in."""
    return (raw or "").strip().casefold() in {"1", "true", "yes", "on"}


def _bounded_int(raw: str, name: str, minimum: int, maximum: int) -> int:
    try:
        value = int(raw)
    except (TypeError, ValueError) as exc:
        raise TGDLInputError(f"{name} must be a number.") from exc
    if not minimum <= value <= maximum:
        raise TGDLInputError(f"{name} must be between {minimum} and {maximum}.")
    return value

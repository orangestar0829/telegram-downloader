"""Preserve baseline default/CLI env inputs without leaking into other accounts.

Precedence: account file > process environment > bundled credentials/defaults.
Explicit default-account paths are used by saved-session GUI callers too.
MONITOR_AUTO_THROTTLE is a newer account-only opt-in, not a legacy env input.
"""
import asyncio
import os
from contextlib import asynccontextmanager
from types import SimpleNamespace

import pytest

from tgdl import cli, config, gui
from tgdl.accounts import AccountRegistry
from tgdl.errors import TGDLInputError


PROCESS_VALUES = {
    "TELEGRAM_API_ID": "12345", "TELEGRAM_API_HASH": "synthetic-process-hash",
    "TELEGRAM_PHONE": "+15550000001",
    "DOWNLOAD_DIR": "process-downloads", "TEMP_DOWNLOAD_DIR": "process-staging",
    "SOCKS5_HOST": "process-proxy", "SOCKS5_PORT": "19080",
    "SOCKS5_USERNAME": "process-user", "SOCKS5_PASSWORD": "synthetic # password",
    "MEDIA_CONCURRENCY": "5", "MEDIA_RETRIES": "4",
    "CHUNK_CONCURRENCY": "3", "MEDIA_SPEED_KIB": "2048",
}


@pytest.fixture
def isolated_config(tmp_path, monkeypatch):
    registry = AccountRegistry(tmp_path)
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    monkeypatch.setattr(config, "ENV_PATH", registry.env_path("default"))
    monkeypatch.setattr(config, "SESSION_PATH", registry.session_path("default"))
    monkeypatch.setattr(config, "_bundled_defaults", lambda: None)
    # Only synthetic inputs are inspected; never read real user credentials.
    for key in config._ENV_KEYS:
        monkeypatch.delenv(key, raising=False)
    for key, value in PROCESS_VALUES.items():
        monkeypatch.setenv(key, value)
    return registry


def load_default(entry, registry):
    if entry == "implicit":
        return config.load_settings()
    return config.load_settings(
        env_path=registry.env_path("default"), session_path=registry.session_path("default"),
    )


def assert_process_unchanged():
    assert {key: os.environ.get(key) for key in PROCESS_VALUES} == PROCESS_VALUES


def assert_process_settings(settings, registry):
    assert (settings.api_id, settings.api_hash, settings.phone) == (
        12345, "synthetic-process-hash", "+15550000001",
    )
    assert settings.download_dir == registry.root / "process-downloads"
    assert settings.temp_download_dir == registry.root / "process-staging"
    assert (settings.proxy_host, settings.proxy_port, settings.proxy_username,
            settings.proxy_password) == (
        "process-proxy", 19080, "process-user", "synthetic # password",
    )
    assert (settings.media_concurrency, settings.media_retries,
            settings.chunk_concurrency, settings.media_speed_kib) == (5, 4, 3, 2048)
    assert settings.session_path == registry.session_path("default")


@pytest.mark.parametrize("entry", ["implicit", "explicit-default"])
def test_process_only_default_settings(entry, isolated_config):
    assert_process_settings(load_default(entry, isolated_config), isolated_config)
    assert_process_unchanged()


@pytest.mark.parametrize("entry", ["implicit", "explicit-default"])
@pytest.mark.parametrize("key", ["TELEGRAM_API_ID", "TELEGRAM_API_HASH", "MEDIA_CONCURRENCY"])
def test_valueless_default_key_keeps_process_value(entry, key, isolated_config):
    path = isolated_config.env_path("default")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{key}\n", encoding="utf-8")
    assert_process_settings(load_default(entry, isolated_config), isolated_config)
    assert config.resolve_api_credentials() == ("12345", "synthetic-process-hash")
    gui_values = config.read_env_values(path if entry == "explicit-default" else None)
    assert gui_values[config._ENV_KEYS[key]] == PROCESS_VALUES[key]
    assert_process_unchanged()


@pytest.mark.parametrize("entry", ["implicit", "explicit-default"])
@pytest.mark.parametrize("key,error", [
    ("TELEGRAM_API_ID", "Missing TELEGRAM_API_ID / TELEGRAM_API_HASH"),
    ("TELEGRAM_API_HASH", "Missing TELEGRAM_API_ID / TELEGRAM_API_HASH"),
])
def test_explicit_empty_default_key_still_overrides_process(entry, key, error, isolated_config):
    path = isolated_config.env_path("default")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"{key}=\n", encoding="utf-8")
    with pytest.raises(TGDLInputError, match=error):
        load_default(entry, isolated_config)
    assert_process_unchanged()


@pytest.mark.parametrize("entry", ["implicit", "explicit-default"])
def test_explicit_empty_concurrency_uses_default_not_process(entry, isolated_config):
    path = isolated_config.env_path("default")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("MEDIA_CONCURRENCY=\n", encoding="utf-8")
    assert load_default(entry, isolated_config).media_concurrency == 3
    assert config.read_env_values(path)["media_concurrency"] == "3"
    assert_process_unchanged()


@pytest.mark.parametrize("entry", ["implicit", "explicit-default"])
def test_file_credentials_still_allow_process_proxy_directories_and_concurrency(entry, isolated_config):
    # Do not use update_env here: it would also supply file defaults for other keys.
    path = isolated_config.env_path("default")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "TELEGRAM_API_ID=12345\nTELEGRAM_API_HASH=synthetic-process-hash\n", encoding="utf-8",
    )
    assert_process_settings(load_default(entry, isolated_config), isolated_config)
    assert_process_unchanged()


@pytest.mark.parametrize("entry", ["implicit", "explicit-default"])
def test_partial_file_credentials_merge_with_process_before_bundled_defaults(
    entry, isolated_config, monkeypatch,
):
    path = isolated_config.env_path("default")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("TELEGRAM_API_ID=67890\n", encoding="utf-8")
    monkeypatch.setattr(config, "_bundled_defaults", lambda: ("99", "synthetic-bundled-hash"))
    settings = load_default(entry, isolated_config)
    assert (settings.api_id, settings.api_hash) == (67890, "synthetic-process-hash")
    assert_process_unchanged()


@pytest.mark.parametrize("entry", ["implicit", "explicit-default"])
def test_file_overrides_process_values_without_exporting_them(entry, isolated_config):
    config.update_env({
        "api_id": "67890", "api_hash": "synthetic-file-hash", "phone": "+15550000002",
        "download_dir": "file-downloads", "temp_download_dir": "file-staging",
        "proxy_host": "file-proxy", "proxy_port": "19081",
        "proxy_username": "file-user", "proxy_password": "literal ${SOCKS5_USERNAME}",
        "media_concurrency": "2", "media_retries": "1",
        "chunk_concurrency": "4", "media_speed_kib": "1024",
    }, isolated_config.env_path("default"))
    settings = load_default(entry, isolated_config)
    assert (settings.api_id, settings.api_hash, settings.phone) == (
        67890, "synthetic-file-hash", "+15550000002",
    )
    assert settings.download_dir == isolated_config.root / "file-downloads"
    assert settings.temp_download_dir == isolated_config.root / "file-staging"
    assert (settings.proxy_host, settings.proxy_port, settings.proxy_username,
            settings.proxy_password) == ("file-proxy", 19081, "file-user", "literal ${SOCKS5_USERNAME}")
    assert (settings.media_concurrency, settings.media_retries,
            settings.chunk_concurrency, settings.media_speed_kib) == (2, 1, 4, 1024)
    assert_process_unchanged()


@pytest.mark.parametrize("entry", ["implicit", "explicit-default"])
def test_empty_file_values_disable_process_proxy_and_optional_paths(entry, isolated_config):
    config.update_env({
        "api_id": "67890", "api_hash": "synthetic-file-hash", "phone": "",
        "download_dir": "file-downloads", "temp_download_dir": "",
        "proxy_host": "", "proxy_port": "", "proxy_username": "", "proxy_password": "",
    }, isolated_config.env_path("default"))
    settings = load_default(entry, isolated_config)
    assert settings.phone is None and settings.temp_download_dir is None
    assert (settings.proxy_host, settings.proxy_port, settings.proxy_username,
            settings.proxy_password) == (None, None, None, None)
    assert_process_unchanged()


@pytest.mark.parametrize("entry", ["implicit", "explicit-default"])
def test_process_proxy_applies_even_with_bundled_credentials(entry, isolated_config, monkeypatch):
    monkeypatch.delenv("TELEGRAM_API_ID")
    monkeypatch.delenv("TELEGRAM_API_HASH")
    monkeypatch.setattr(config, "_bundled_defaults", lambda: ("99", "synthetic-bundled-hash"))
    settings = load_default(entry, isolated_config)
    assert (settings.api_id, settings.api_hash) == (99, "synthetic-bundled-hash")
    assert (settings.proxy_host, settings.proxy_port) == ("process-proxy", 19080)


def test_default_credential_discovery_keeps_process_support(isolated_config):
    assert config.resolve_api_credentials() == ("12345", "synthetic-process-hash")
    assert config.credentials_available()
    assert_process_unchanged()


def test_explicit_credential_mapping_never_merges_process(isolated_config, monkeypatch):
    assert config.resolve_api_credentials({}) is None
    monkeypatch.setattr(config, "_bundled_defaults", lambda: ("99", "synthetic-bundled-hash"))
    assert config.resolve_api_credentials({}) == ("99", "synthetic-bundled-hash")


def test_secondary_missing_credentials_cannot_borrow_process_or_default(isolated_config):
    config.update_env({"api_id": "67890", "api_hash": "synthetic-file-hash"}, config.ENV_PATH)
    with pytest.raises(TGDLInputError, match="Missing TELEGRAM_API_ID"):
        config.load_settings(env_path=isolated_config.env_path("secondary"))
    assert_process_unchanged()


def test_secondary_valueless_credentials_do_not_borrow_process(isolated_config):
    path = isolated_config.env_path("secondary")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("TELEGRAM_API_ID\nTELEGRAM_API_HASH\n", encoding="utf-8")
    with pytest.raises(TGDLInputError, match="Missing TELEGRAM_API_ID"):
        config.load_settings(env_path=path)
    assert config.read_env_values(path)["api_id"] == ""
    assert_process_unchanged()


def test_secondary_valueless_settings_use_defaults_not_process(isolated_config):
    path = isolated_config.env_path("secondary")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "TELEGRAM_API_ID=67890\nTELEGRAM_API_HASH=synthetic-secondary-hash\n"
        "TELEGRAM_PHONE\nDOWNLOAD_DIR\nTEMP_DOWNLOAD_DIR\nSOCKS5_HOST\nSOCKS5_PORT\n"
        "MEDIA_CONCURRENCY\nMEDIA_RETRIES\nCHUNK_CONCURRENCY\nMEDIA_SPEED_KIB\n",
        encoding="utf-8",
    )
    settings = config.load_settings(env_path=path)
    assert (settings.api_id, settings.api_hash) == (67890, "synthetic-secondary-hash")
    assert settings.phone is None and settings.temp_download_dir is None
    assert settings.download_dir == config.default_download_dir()
    assert settings.proxy_host is None and settings.proxy_port is None
    assert (settings.media_concurrency, settings.media_retries,
            settings.chunk_concurrency, settings.media_speed_kib) == (3, 2, 1, 0)
    assert_process_unchanged()


def test_secondary_load_is_file_only_and_does_not_poison_default(isolated_config):
    path = isolated_config.env_path("secondary")
    config.update_env({
        "api_id": "67890", "api_hash": "synthetic-secondary-hash", "download_dir": "secondary",
    }, path)
    settings = config.load_settings(env_path=path, session_path=isolated_config.session_path("secondary"))
    assert (settings.api_id, settings.api_hash) == (67890, "synthetic-secondary-hash")
    assert settings.phone is None
    assert settings.download_dir == isolated_config.root / "secondary"
    assert settings.temp_download_dir is None
    assert (settings.proxy_host, settings.proxy_port, settings.proxy_username,
            settings.proxy_password) == (None, None, None, None)
    assert (settings.media_concurrency, settings.media_retries,
            settings.chunk_concurrency, settings.media_speed_kib) == (3, 2, 1, 0)
    assert settings.session_path == isolated_config.session_path("secondary")
    assert_process_unchanged()
    assert_process_settings(config.load_settings(), isolated_config)


def test_legacy_env_support_does_not_enable_account_only_auto_throttle(isolated_config, monkeypatch):
    monkeypatch.setenv("MONITOR_AUTO_THROTTLE", "1")
    config.update_env({"api_id": "12345", "api_hash": "synthetic-process-hash"}, config.ENV_PATH)
    assert not config.load_settings().monitor_auto_throttle


@pytest.mark.parametrize("file_text", ["", "TELEGRAM_API_ID\nMEDIA_CONCURRENCY\n"],
                         ids=["no-file", "valueless-keys"])
def test_cli_download_consumes_process_settings_through_existing_entry(
    isolated_config, monkeypatch, file_text,
):
    if file_text:
        path = isolated_config.env_path("default")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(file_text, encoding="utf-8")
    seen = []
    client = object()

    @asynccontextmanager
    async def authenticated(settings):
        assert_process_settings(settings, isolated_config)
        yield client

    async def download(actual_client, **kwargs):
        assert actual_client is client
        seen.append(kwargs)

    monkeypatch.setattr(cli, "_authenticated_client", authenticated)
    monkeypatch.setattr(cli, "download_channel", download)
    args = cli.build_parser().parse_args(["download", "--channel", "@offline"])
    asyncio.run(cli.cmd_download(args))
    assert len(seen) == 1
    assert seen[0]["download_dir"] == isolated_config.root / "process-downloads"
    assert seen[0]["temp_download_dir"] == isolated_config.root / "process-staging"
    assert (seen[0]["concurrency"], seen[0]["retries"], seen[0]["chunk_concurrency"]) == (5, 4, 3)
    assert_process_unchanged()


def test_gui_default_login_and_remember_phone_keep_effective_process_settings(
    isolated_config, monkeypatch,
):
    app = object.__new__(gui._App)
    app._closing = False
    app._login_dialog = app._default_login_future = app.client = None
    app._account_registry = isolated_config
    app._extra_runtimes, app._extra_futures = {}, {}
    app._view_account_id = "default"
    app.api_id_var = app.api_hash_var = SimpleNamespace(get=lambda: "")
    app.messagebox = SimpleNamespace(
        showwarning=lambda *_: pytest.fail("process credentials must allow default login"),
    )
    dialogs = []

    class Dialog:
        def __init__(self, _app, _name, *, on_close, remember_phone):
            self.flow = SimpleNamespace(authenticate=object())
            self.remember_phone = remember_phone
            dialogs.append(self)

    def submit(coro):
        coro.close()  # The login UI boundary is offline; no client or credentials are used.
        return SimpleNamespace(add_done_callback=lambda _: None)

    app.loop = SimpleNamespace(submit=submit)
    monkeypatch.setattr(gui, "TelegramLoginDialog", Dialog)
    app.on_login()
    assert len(dialogs) == 1
    dialogs[0].remember_phone(PROCESS_VALUES["TELEGRAM_PHONE"])
    # Saving the successful login must not mask credentials/proxy with empty GUI defaults.
    assert_process_settings(config.load_settings(), isolated_config)
    assert_process_unchanged()
    assert config._file_env(config.ENV_PATH) == {"TELEGRAM_PHONE": PROCESS_VALUES["TELEGRAM_PHONE"]}
    monkeypatch.setenv("TELEGRAM_API_HASH", "rotated-process-hash")
    monkeypatch.setenv("SOCKS5_HOST", "rotated-proxy")
    monkeypatch.setenv("SOCKS5_PASSWORD", "rotated-password")
    monkeypatch.setenv("MEDIA_CONCURRENCY", "6")
    restarted = config.load_settings()
    assert restarted.api_hash == "rotated-process-hash"
    assert (restarted.proxy_host, restarted.proxy_password) == ("rotated-proxy", "rotated-password")
    assert restarted.media_concurrency == 6

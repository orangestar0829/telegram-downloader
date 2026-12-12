"""Partial GUI saves must not turn process-only configuration into file overrides."""
import os
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from threading import Event
from types import SimpleNamespace

import pytest

from tests.test_default_process_env import PROCESS_VALUES, isolated_config, load_default
from tests.test_main_account_switch import Var
from tgdl import config, gui


@pytest.mark.parametrize("entry", ["implicit", "explicit-default"])
@pytest.mark.parametrize("blank", [False, True], ids=["padded", "whitespace-only"])
def test_process_only_paths_and_username_keep_baseline_strip(entry, blank, isolated_config, monkeypatch):
    supplied = "   " if blank else "  padded-value  "
    for key in ("DOWNLOAD_DIR", "TEMP_DOWNLOAD_DIR", "SOCKS5_USERNAME"):
        monkeypatch.setenv(key, supplied)
    monkeypatch.setenv("SOCKS5_PASSWORD", "  literal password  ")
    settings = load_default(entry, isolated_config)
    assert settings.download_dir == (config.default_download_dir() if blank else
                                     isolated_config.root / "padded-value")
    assert settings.temp_download_dir == (None if blank else isolated_config.root / "padded-value")
    assert settings.proxy_username == (None if blank else "padded-value")
    assert settings.proxy_password == "  literal password  "
    assert os.environ["DOWNLOAD_DIR"] == supplied


@pytest.mark.parametrize("account_id", ["default", "secondary"])
def test_file_paths_username_and_password_remain_literal(account_id, isolated_config):
    path = isolated_config.env_path(account_id)
    config.update_env({
        "api_id": "67890", "api_hash": "file-hash", "download_dir": "  literal-dir  ",
        "temp_download_dir": "   ", "proxy_host": "file-proxy", "proxy_port": "1080",
        "proxy_username": "  literal-user  ", "proxy_password": "  ${LITERAL} # password  ",
    }, path)
    settings = config.load_settings(env_path=path)
    assert settings.download_dir == isolated_config.root / "  literal-dir  "
    assert settings.temp_download_dir == isolated_config.root / "   "
    assert settings.proxy_username == "  literal-user  "
    assert settings.proxy_password == "  ${LITERAL} # password  "


def save_app(registry):
    app = object.__new__(gui._App)
    app._account_registry = registry
    app._view_account_id = "default"
    app._extra_runtimes = {}
    app._closing = False
    app.client = None
    app.settings = config.load_settings()
    app._log = app._log_account = lambda *_: None
    app._slot_plan = lambda *_args, **_kwargs: None
    app._publish_monitor_throttle_settings = lambda *_: None
    app.messagebox = SimpleNamespace(
        showwarning=lambda *_args, **_kwargs: pytest.fail("unexpected save warning"),
        showinfo=lambda *_: None,
    )
    for field, value in config.read_env_values().items():
        setattr(app, field + "_var", Var(value))
    app.monitor_auto_throttle_var = Var(False)
    return app


def save_dialog_directory(app):
    drafts, buttons = [], {}

    def variable(**kwargs):
        var = Var(kwargs["value"])
        drafts.append(var)
        return var

    def button(_parent, *, text, command, **_options):
        buttons[text] = command
        return SimpleNamespace(grid=lambda **_kwargs: None)

    app.root = object()
    app.tk = SimpleNamespace(Toplevel=lambda _parent: SimpleNamespace(
        title=lambda _: None, transient=lambda _: None, withdraw=lambda: None, destroy=lambda: None,
    ), StringVar=variable)
    widget = lambda *_args, **_kwargs: SimpleNamespace(grid=lambda **_kwargs: None)
    frame = lambda *_args, **_kwargs: SimpleNamespace(pack=lambda **_kwargs: None)
    app.ttk = SimpleNamespace(Label=widget, Entry=widget, Button=button, Frame=frame)
    app._show_centered_settings = lambda _: None
    app._open_settings()
    drafts[6].set("user-directory")
    buttons["保存"]()


@pytest.mark.parametrize("action,expected", [
    ("directory", {"DOWNLOAD_DIR": "user-directory"}),
    ("directory-unchanged", {}),
    ("media", {"MEDIA_CONCURRENCY": "8"}),
    ("media-unchanged", {}),
    ("credentials", {"TELEGRAM_API_ID": "67890", "TELEGRAM_API_HASH": "user-saved-hash"}),
    ("dialog-directory", {"DOWNLOAD_DIR": "user-directory"}),
])
def test_gui_saves_only_edited_fields_and_allows_environment_rotation(
    action, expected, isolated_config, monkeypatch,
):
    path = isolated_config.env_path("default")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("# keep this comment\nCUSTOM=keep\n", encoding="utf-8")
    app = save_app(isolated_config)
    if action.startswith("directory"):
        if action == "directory":
            app.download_dir_var.set("user-directory")
        app._save_dir_only()
    elif action.startswith("media"):
        if action == "media":
            app.media_concurrency_var.set("8")
        app._apply_media_settings()
    elif action == "credentials":
        app.api_id_var.set("67890")
        app.api_hash_var.set("user-saved-hash")
        app.on_save_creds()
    else:
        save_dialog_directory(app)

    assert config._file_env(path) == {"CUSTOM": "keep", **expected}
    assert path.read_text(encoding="utf-8").startswith("# keep this comment\n")
    rotated = {**PROCESS_VALUES, "TELEGRAM_API_HASH": "rotated-hash",
               "SOCKS5_HOST": "rotated-proxy", "SOCKS5_PASSWORD": "rotated-password",
               "MEDIA_CONCURRENCY": "6", "MEDIA_RETRIES": "3", "DOWNLOAD_DIR": "rotated-dir"}
    for key, value in rotated.items():
        monkeypatch.setenv(key, value)
    restarted = config.load_settings()
    assert restarted.api_hash == expected.get("TELEGRAM_API_HASH", "rotated-hash")
    assert restarted.proxy_host == "rotated-proxy"
    assert restarted.proxy_password == "rotated-password"
    assert restarted.media_concurrency == int(expected.get("MEDIA_CONCURRENCY", "6"))
    assert restarted.media_retries == 3
    assert restarted.download_dir == isolated_config.root / expected.get("DOWNLOAD_DIR", "rotated-dir")
    assert {key: os.environ[key] for key in rotated} == rotated


def test_new_account_copies_saved_defaults_not_process_secrets(isolated_config):
    account = isolated_config.add("second")
    copied = config._file_env(isolated_config.env_path(account.id))
    assert copied["TELEGRAM_API_ID"] == copied["TELEGRAM_API_HASH"] == ""
    assert copied["SOCKS5_PASSWORD"] == copied["SOCKS5_HOST"] == ""
    assert copied["DOWNLOAD_DIR"] == str(config.default_download_dir())
    assert config.load_settings().api_hash == PROCESS_VALUES["TELEGRAM_API_HASH"]


def test_partial_saves_preserve_both_fields_when_login_and_gui_overlap(tmp_path, monkeypatch):
    path = tmp_path / ".env"
    path.write_text("CUSTOM=keep\n", encoding="utf-8")
    login_has_read = Event()
    release_login = Event()
    gui_started = Event()
    temp_file = config.tempfile.NamedTemporaryFile

    def delayed_temp_file(*args, **kwargs):
        if not login_has_read.is_set():
            login_has_read.set()
            assert release_login.wait(timeout=10)
        return temp_file(*args, **kwargs)

    def save_rate():
        gui_started.set()
        config.update_env({"media_speed_kib": "512"}, path, partial=True)

    monkeypatch.setattr(config.tempfile, "NamedTemporaryFile", delayed_temp_file)
    with ThreadPoolExecutor(max_workers=2) as pool:
        login = pool.submit(config.update_env, {"phone": "+15550000001"}, path, partial=True)
        try:
            assert login_has_read.wait(timeout=5)
            gui_save = pool.submit(save_rate)
            assert gui_started.wait(timeout=5)
            # Without serialization the GUI can replace the old file while
            # login is still holding its stale snapshot.
            with pytest.raises(FutureTimeoutError):
                gui_save.result(timeout=0.5)
        finally:
            release_login.set()
        login.result(timeout=5)
        gui_save.result(timeout=5)

    assert config._file_env(path) == {
        "CUSTOM": "keep", "TELEGRAM_PHONE": "+15550000001", "MEDIA_SPEED_KIB": "512",
    }


@pytest.mark.parametrize("inherited", ["02", " 2 ", "+2"])
def test_saving_rate_does_not_persist_equivalent_inherited_worker_count(
    inherited, isolated_config, monkeypatch,
):
    monkeypatch.setenv("MEDIA_CONCURRENCY", inherited)
    path = isolated_config.env_path("default")
    app = save_app(isolated_config)
    app.media_speed_kib_var.set("512")
    app._apply_media_settings()
    assert config._file_env(path) == {"MEDIA_SPEED_KIB": "512"}

    monkeypatch.setenv("MEDIA_CONCURRENCY", "4")
    assert config.load_settings(env_path=path).media_concurrency == 4


def test_valid_download_setting_can_replace_malformed_value(isolated_config):
    app = save_app(isolated_config)
    path = isolated_config.env_path("default")
    config.update_env({"media_concurrency": "bad"}, path, partial=True)
    app.media_concurrency_var.set("4")
    app._apply_media_settings()
    assert config.load_settings(env_path=path).media_concurrency == 4


@pytest.mark.parametrize("key,field,default", [
    ("MEDIA_CONCURRENCY", "media_concurrency", 3),
    ("MEDIA_RETRIES", "media_retries", 2),
    ("CHUNK_CONCURRENCY", "chunk_concurrency", 1),
    ("MEDIA_SPEED_KIB", "media_speed_kib", 0),
])
def test_explicit_blank_download_setting_uses_gui_default(tmp_path, key, field, default):
    path = tmp_path / ".env"
    path.write_text(f"TELEGRAM_API_ID=123\nTELEGRAM_API_HASH=offline\n{key}=\n",
                    encoding="utf-8")
    assert config.read_env_values(path)[field] == str(default)
    assert getattr(config.load_settings(env_path=path), field) == default

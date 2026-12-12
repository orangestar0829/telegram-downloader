"""An unavailable account file must never be treated as a fresh install."""
from pathlib import Path

import pytest

from tgdl import config, paths
from tgdl.accounts import AccountRegistry


def _deny_status(monkeypatch, blocked):
    """Simulate a metadata I/O error and Python 3.14's lossy query APIs."""
    def patch(name):
        original = getattr(Path, name)

        def query(path, *args, **kwargs):
            if path == blocked:
                if name in ("exists", "is_file"):
                    return False
                raise PermissionError("status unavailable")
            return original(path, *args, **kwargs)

        monkeypatch.setattr(Path, name, query)

    for name in ("stat", "lstat", "exists", "is_file"):
        patch(name)


def test_unavailable_env_blocks_fallback_and_partial_save(tmp_path, monkeypatch):
    env = tmp_path / ".env"
    original = b"SOCKS5_HOST=account-proxy\nCUSTOM=keep\n"
    env.write_bytes(original)
    monkeypatch.setattr(config, "ENV_PATH", env)
    monkeypatch.setenv("TELEGRAM_API_ID", "123")
    monkeypatch.setenv("TELEGRAM_API_HASH", "synthetic")
    monkeypatch.setenv("SOCKS5_HOST", "process-proxy")
    _deny_status(monkeypatch, env)
    with pytest.raises(PermissionError, match="status unavailable"):
        config.load_settings()
    with pytest.raises(PermissionError, match="status unavailable"):
        config.read_env_values(env, include_process=False)
    with pytest.raises(PermissionError, match="status unavailable"):
        config.update_env({"media_concurrency": "2"}, env, partial=True)
    assert env.read_bytes() == original
    assert list(tmp_path.iterdir()) == [env]


def test_unavailable_registry_cannot_be_replaced_by_new_account(tmp_path, monkeypatch):
    registry = AccountRegistry(tmp_path)
    before = b'[{"id":"second","name":"second"}]'
    registry.registry_file.write_bytes(before)
    _deny_status(monkeypatch, registry.registry_file)
    with pytest.raises(PermissionError, match="status unavailable"):
        registry.add("third")
    assert registry.registry_file.read_bytes() == before
    assert list(tmp_path.iterdir()) == [registry.registry_file]


@pytest.mark.parametrize("name", [".env", "tgdl_session.session", "tgdl_download_history.sqlite3"])
def test_unavailable_destination_blocks_legacy_import(tmp_path, monkeypatch, name):
    app = tmp_path / "app"
    app.mkdir()
    (app / "portable.flag").touch()
    data = app / "data"
    target = (data if name.endswith(".sqlite3") else data / "accounts" / "default") / name
    target.parent.mkdir(parents=True)
    target.write_bytes(b"current data")
    (app / name).write_bytes(b"legacy data")
    monkeypatch.setattr(paths, "executable_dir", lambda: app)
    monkeypatch.setattr(paths, "user_data_dir", lambda: tmp_path / "installed")
    _deny_status(monkeypatch, target)
    with pytest.raises(PermissionError, match="status unavailable"):
        paths.prepare_data_dir()
    assert target.read_bytes() == b"current data"
    assert (app / name).read_bytes() == b"legacy data"


def test_cannot_skip_unavailable_active_source_in_favor_of_rollback(tmp_path, monkeypatch):
    app = tmp_path / "app"
    app.mkdir()
    (app / "portable.flag").touch()
    installed = tmp_path / "installed"
    active = installed / "accounts" / "default" / ".env"
    active.parent.mkdir(parents=True)
    active.write_bytes(b"SOCKS5_HOST=active\n")
    (installed / ".env").write_bytes(b"SOCKS5_HOST=rollback\n")
    monkeypatch.setattr(paths, "executable_dir", lambda: app)
    monkeypatch.setattr(paths, "user_data_dir", lambda: installed)
    _deny_status(monkeypatch, active)
    with pytest.raises(PermissionError, match="status unavailable"):
        paths.prepare_data_dir()
    assert not (app / "data" / ".env").exists()
    assert not (app / "data" / "accounts" / "default" / ".env").exists()


def test_portable_marker_status_error_does_not_switch_profiles(tmp_path, monkeypatch):
    marker = tmp_path / "portable.flag"
    marker.touch()
    monkeypatch.setattr(paths, "executable_dir", lambda: tmp_path)
    _deny_status(monkeypatch, marker)
    with pytest.raises(PermissionError, match="status unavailable"):
        paths.data_dir()


def test_env_migration_does_not_replace_newer_settings_during_copy(tmp_path, monkeypatch):
    (tmp_path / ".env").write_text("SOCKS5_HOST=legacy\n", encoding="utf-8")
    target = tmp_path / "accounts" / "default" / ".env"
    copy = paths.shutil.copy2

    def concurrent_save(source, pending):
        copy(source, pending)
        target.write_bytes(b"SOCKS5_HOST=current\n")

    monkeypatch.setattr(paths.shutil, "copy2", concurrent_save)
    assert paths.migrate_default_env(tmp_path) == target
    assert target.read_bytes() == b"SOCKS5_HOST=current\n"
    assert list(target.parent.iterdir()) == [target]


def test_unavailable_monitor_is_preserved_with_a_nonfatal_warning(tmp_path, monkeypatch):
    app = tmp_path / "app"
    destination = app / "data"
    current = destination / "accounts" / "default" / "monitored_channels.json"
    current.parent.mkdir(parents=True)
    current.write_bytes(b'[{"target":"@current"}]')
    legacy = destination / current.name
    legacy.write_bytes(b'[{"target":"@legacy"}]')
    (app / "portable.flag").touch()
    monkeypatch.setattr(paths, "executable_dir", lambda: app)
    monkeypatch.setattr(paths, "user_data_dir", lambda: tmp_path / "installed")
    with monkeypatch.context() as denied:
        _deny_status(denied, current)
        assert paths.prepare_data_dir() == destination
        assert "status unavailable" in paths.monitor_migration_error(destination)
    assert paths.prepare_data_dir() == destination
    assert paths.monitor_migration_error(destination) is None
    assert current.read_bytes() == b'[{"target":"@current"}]'
    assert legacy.read_bytes() == b'[{"target":"@legacy"}]'

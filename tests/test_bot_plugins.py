"""Synthetic package lifecycle, rule and account isolation. Never contact a Bot."""
from dataclasses import replace
from pathlib import Path
import stat
from zipfile import ZipInfo

import pytest

from tests.bot_fixtures import DEMO, bundle, plugin, rules
from tgdl.bot_plugins import PluginError, PluginStore, preview
from tgdl.miaomiao_preferences import BotPreferences


def _zip(tmp_path, entries=None):
    path = tmp_path / "source.zip"
    path.write_bytes(bundle(entries or list(zip(("manifest.json", "rules.json"), DEMO.files))))
    return path


def test_import_is_local_preview_then_atomic_explicit_account_binding(tmp_path):
    root = tmp_path / "data"
    source = _zip(tmp_path)
    reviewed = preview(source)
    assert reviewed == DEMO and not root.exists()
    source.unlink()
    a, b = (BotPreferences(root, key) for key in ("a", "b"))
    assert a.store.install(reviewed)
    folder = root / "plugins/bot/demo/1.0.0"
    assert {p.name for p in folder.iterdir()} == {"manifest.json", "rules.json"}
    assert a.store.installed() == [DEMO]
    assert not a.store.install(reviewed)
    assert a.selected() is b.selected() is None
    with pytest.raises(PluginError):
        a.require(DEMO.pin)
    a.enable(DEMO.pin)
    a.remember("@example_bot", expected=DEMO.pin)
    a.set_alias(777, "local", expected=DEMO.pin)
    assert a.require(DEMO.pin) == DEMO and not b.selected()
    assert a.alias(777) == "local" and not b.alias(777)
    with pytest.raises(PluginError, match="拒绝覆盖"):
        a.store.install(plugin(name="same version, other bytes"))
    update = plugin(plugin_version="1.0.1")
    a.store.install(update)
    assert a.require(DEMO.pin) == DEMO
    a.enable(update.pin)
    assert a.alias(777) == "local" and a.username() == "@example_bot"
    with pytest.raises(PluginError):
        a.require(DEMO.pin)
    other = plugin(plugin_id="another")
    a.store.install(other)
    a.enable(other.pin)
    assert not a.alias(777) and not a.username()
    a.enable(DEMO.pin)
    assert a.alias(777) == "local"
    a.disable()
    with pytest.raises(PluginError):
        a.require()
    a.enable(DEMO.pin)
    (folder / "rules.json").write_bytes(DEMO.files[1] + b" ")
    with pytest.raises(PluginError, match="变化"):
        a.require()
    (folder / "rules.json").unlink()
    with pytest.raises(PluginError):
        a.require()


@pytest.mark.parametrize("bad", ["../rules.json", "/rules.json", "Rules.json", "sub/rules.json",
                                  r"sub\rules.json", "C:rules.json", "rules.json.", "extra.py",
                                  "manifest.JSON", "rules.json/"])
def test_archive_exact_name_allowlist(tmp_path, bad):
    for records in [[("manifest.json", DEMO.files[0]), (bad, DEMO.files[1])],
                    [("manifest.json", DEMO.files[0]), ("rules.json", DEMO.files[1]), (bad, b"")]]:
        with pytest.raises(PluginError):
            preview(_zip(tmp_path, records))


def test_no_extra_duplicate_trailer_symlink_or_oversized_expansion(tmp_path):
    with pytest.warns(UserWarning, match="Duplicate"):
        duplicate = _zip(tmp_path, [("rules.json", b"{}"), ("rules.json", DEMO.files[1])])
    with pytest.raises(PluginError):
        preview(duplicate)
    symlink = ZipInfo("rules.json")
    symlink.external_attr = (stat.S_IFLNK | 0o777) << 16
    executable = ZipInfo("rules.json")
    executable.external_attr = (stat.S_IFREG | 0o755) << 16
    for entry in [(symlink, DEMO.files[1]), (executable, DEMO.files[1]), ("rules.json", b"x"*70000)]:
        with pytest.raises(PluginError):
            preview(_zip(tmp_path, [("manifest.json", DEMO.files[0]), entry]))
    source = _zip(tmp_path)
    valid = source.read_bytes()
    for altered in (valid + b"trailer", b"extra" + valid, valid[:-1], b"bad", b"x"*170000):
        source.write_bytes(altered)
        with pytest.raises(PluginError):
            preview(source)


@pytest.mark.parametrize("changes", [
    dict(kind="channel"), dict(plugin_id="a.b"), dict(plugin_id="CON"), dict(plugin_id="aux"),
    dict(plugin_id="../settings"), dict(plugin_version="01.02.0"), dict(plugin_version="0.0.1/../"),
    dict(rule_schema_version=True), dict(rule_schema_version=2), dict(default_bot_id=777),
    dict(default_bot_id="0777"), dict(default_bot_id="0"), dict(default_bot_id="1\n"),
    dict(default_bot_id="9999999999999999999"), dict(name="a\nb"), dict(name="ab\u202ecd"),
    dict(default_username="@test/another"), dict(min_tgd_version="999.0.0"),
    dict(max_tgd_version="0.0.1"), dict(entrypoint="tools.py"),
])
def test_reject_unknown_or_invalid_metadata(changes):
    with pytest.raises(PluginError):
        plugin(**changes)


@pytest.mark.parametrize("raw", [b'{"kind":"bot","kind":"bot"}', b"{", b"\xff", b"[NaN]",
                                 b"["*1500+b"]"*1500, b'{"a":1.0}'])
def test_json_is_strict(raw):
    with pytest.raises(PluginError):
        type(DEMO).parse(raw, DEMO.files[1])


def test_schema_rejects_extensions_invalid_limits_and_expression_injection():
    for key, value in (("rpc", "send"), ("handler", "exec"), ("url", "https://example.invalid"),
                       ("file", "../db"), ("env", "HOME"), ("on_error", "skip")):
        with pytest.raises(PluginError):
            plugin(rules() | {key: value})
    for key, value in (("pages", 0), ("batches", 51), ("actions", True), ("seconds", 7201)):
        raw = rules()
        raw["limits"][key] = value
        with pytest.raises(PluginError):
            plugin(raw)
    for template in ("{count}{count}", "{name}", "{count}", "{user.__dict__}", "{1}"):
        raw = rules()
        raw["formats"]["detail"] = [template]
        with pytest.raises(PluginError):
            plugin(raw)
    raw = rules()
    raw["formats"]["detail"] = ["(.*)+ {count}"]
    compiled, = plugin(raw).rules.formats.detail
    assert not compiled.fullmatch("anything 7") and compiled.fullmatch("(.*)+ 7")


def test_atomic_install_failure_does_not_leave_staged_version(tmp_path, monkeypatch):
    store = PluginStore(tmp_path)
    monkeypatch.setattr(Path, "rename", lambda *_: (_ for _ in ()).throw(OSError("synthetic")))
    with pytest.raises(OSError):
        store.install(DEMO)
    assert not list((store.root / "demo").iterdir())
    with pytest.raises(PluginError):
        store.install(replace(DEMO, name="different"))


def test_linked_plugin_parent_is_refused(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    try:
        (tmp_path / "plugins").symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("symlinks are unavailable")
    with pytest.raises((OSError, PluginError)):
        PluginStore(tmp_path).install(DEMO)
    assert not list(outside.iterdir())


def test_frozen_host_version_is_from_build_not_source_or_process(tmp_path, monkeypatch):
    from tgdl import bot_plugins
    from types import SimpleNamespace

    monkeypatch.setattr(bot_plugins, "sys", SimpleNamespace(frozen=True))
    monkeypatch.setattr(bot_plugins, "__file__", str(tmp_path / "bot_plugins.py"))
    monkeypatch.setenv("TGDL_PACKAGE_VERSION", "99.1.2")
    with pytest.raises(PluginError):
        plugin(min_tgd_version="1.0.0")
    (tmp_path / "tgdl-version.txt").write_text("2.4.5", encoding="ascii")
    plugin(min_tgd_version="2.4.5", max_tgd_version="2.4.5")
    with pytest.raises(PluginError):
        plugin(min_tgd_version="2.4.6")
    with pytest.raises(PluginError):
        plugin(max_tgd_version="2.4.4")


@pytest.mark.parametrize("confirm,switched", [(False, False), (True, False), (True, True)])
def test_import_dialog_uses_preview_snapshot_never_auto_enables(tmp_path, monkeypatch, confirm, switched):
    from unittest.mock import Mock
    from tgdl.bot_plugin_ui import PluginDialog

    source = _zip(tmp_path)
    dialog = object.__new__(PluginDialog)
    dialog.prefs = BotPreferences(tmp_path / "state", "a")
    dialog.window = object()
    dialog.current = Mock(side_effect=[True, not switched])
    dialog.reload = Mock()
    monkeypatch.setattr("tgdl.bot_plugin_ui.filedialog.askopenfilename", lambda **_: str(source))

    def review(_title, text, **kwargs):
        assert all(value in text for value in (DEMO.pin.plugin_id, DEMO.pin.plugin_version,
                                                DEMO.pin.default_bot_id, DEMO.name))
        assert kwargs["default"] == "no" and not dialog.prefs.store.installed()
        source.write_bytes(b"not a plugin")  # Replacing the ZIP must not change consent.
        return confirm

    monkeypatch.setattr("tgdl.bot_plugin_ui.messagebox.askyesno", review)
    dialog.import_zip()
    assert dialog.prefs.store.installed() == ([DEMO] if confirm and not switched else [])
    assert dialog.prefs.selected() is None

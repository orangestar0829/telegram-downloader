"""Monitor edits use the complete current file, not the runtime's tolerant view."""
import json
from pathlib import Path

import pytest

from tgdl import monitor, paths


def test_only_missing_monitor_file_is_a_new_list(tmp_path, monkeypatch):
    path = tmp_path / "channels.json"
    assert monitor.load_channels(path) == []
    first = monitor.MonitorEdit.read(path)
    first.save([{"target": "@first"}])
    assert monitor.load_channels(path)[0]["target"] == "@first"
    old = path.read_bytes()
    real = Path.lstat

    def inaccessible(p):
        if p == path:
            raise PermissionError("temporarily unavailable")
        return real(p)

    monkeypatch.setattr(Path, "lstat", inaccessible)
    for read in (monitor.load_channels, monitor.MonitorEdit.read):
        with pytest.raises(PermissionError):
            read(path)
    assert path.read_bytes() == old


def test_missing_after_lookup_is_not_a_new_list(tmp_path, monkeypatch):
    path = tmp_path / "channels.json"
    path.write_text("[]", encoding="utf-8")

    def lost(*args, **kwargs):
        raise FileNotFoundError("lost after lookup")

    monkeypatch.setattr(Path, "read_text", lost)
    with pytest.raises(FileNotFoundError):
        monitor.load_channels(path)


def test_unmigrated_legacy_not_replaced_by_an_empty_account(tmp_path, monkeypatch):
    monkeypatch.setattr(paths, "data_dir", lambda: tmp_path)
    legacy = tmp_path / "monitored_channels.json"
    legacy.write_text("bad", encoding="utf-8")
    paths.prepare_data_dir()
    path = tmp_path / "accounts" / "default" / legacy.name
    with pytest.raises(ValueError, match="未迁移"):
        monitor.MonitorEdit.read(path)
    assert not path.exists() and legacy.read_bytes() == b"bad"


@pytest.mark.parametrize("bad", ["not json", "{}", '[{"target":"old"}, null]',
                                  '[{"target":"old"}, {"target":"old"}]'])
def test_edit_does_not_drop_unreadable_or_ambiguous_rows(tmp_path, bad):
    path = tmp_path / "channels.json"
    path.write_text(bad, encoding="utf-8")
    with pytest.raises(ValueError):
        monitor.MonitorEdit.read(path)
    assert path.read_text(encoding="utf-8") == bad


def test_snapshot_preserves_unrelated_fields_and_rejects_a_second_writer(tmp_path):
    path = tmp_path / "channels.json"
    old = [{"target": "@one", "vendor": {"more": [11]}}, {"target": "@two", "priority": 8}]
    monitor.save_channels(old, path)
    edit = monitor.MonitorEdit.read(path)
    edit.save([{**edit.rows[0], "enabled": False}, edit.rows[1]])
    assert json.loads(path.read_text(encoding="utf-8")) == [{**old[0], "enabled": False}, old[1]]
    before = path.read_bytes()
    with pytest.raises(ValueError, match="已变更"):
        edit.save([])
    assert path.read_bytes() == before

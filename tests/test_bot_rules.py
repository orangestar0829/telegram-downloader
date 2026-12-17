"""Format-2 rules files, save paths, the shared store and old-plugin conversion. All synthetic."""
import json

import pytest

from tests.bot_fixtures import DEMO, data, make, rules
from tgdl.bot_rules import (
    DEFAULT_SAVE_PATH, RulesError, SavePath, convert_v1, label, parse_rules, safe_component,
)
from tgdl.bot_store import BotSettings, BotStore, parse_keywords, read_rules_file


def test_demo_rules_and_defaults():
    assert DEMO.bot_id == 777 and DEMO.flow == "folder_menu" and DEMO.ad_keywords == ("赞助", "广告")
    assert DEMO.menu.folders_title == DEMO.menu.folders_button == "资料目录"
    assert DEMO.save_path.template == DEFAULT_SAVE_PATH
    assert DEMO.patterns.jump and not make(patterns={k: v for k, v in rules()["patterns"].items()
                                                     if k != "jump"}).patterns.jump


@pytest.mark.parametrize("change", [
    {"format": 1}, {"flow": "code"}, {"bot_id": "0"}, {"bot_id": "abc"}, {"username": "bot"},
    {"extra": 1}, {"name": ""}, {"ads": {"keywords": ["a,b"]}}, {"legacy_plugin_id": "Bad"},
    {"menu": rules()["menu"] | {"view_button": "后页"}},
    {"menu": rules()["menu"] | {"batch_title": "资料目录"}},
    {"menu": rules()["menu"] | {"welcome": "🤖"}},
    {"patterns": rules()["patterns"] | {"row": "{name}{number}{count}"}},
    {"patterns": rules()["patterns"] | {"detail": "{count}"}},
])
def test_invalid_rules_are_refused(change):
    with pytest.raises(RulesError):
        make(**change)


def test_json_hazards_are_refused():
    for raw in (b"", b"[]", b'{"a":1,"a":2}', b'{"a":1.5}', b"\xff", b" " * (64 * 1024 + 1)):
        with pytest.raises(RulesError):
            parse_rules(raw)
    with_bom = parse_rules(b"\xef\xbb\xbf" + data(rules()))  # A BOM from Notepad is fine.
    assert (with_bom.bot_id, with_bom.menu, with_bom.patterns) == (DEMO.bot_id, DEMO.menu, DEMO.patterns)


def test_labels_ignore_leading_emoji_and_symbols_only():
    assert label("🗂️ 资料目录") == "资料目录" and label("☆ 标记") == "标记" and label("📍 1-2/3") == "1-2/3"
    assert label("【示例】标题") == "【示例】标题" and label("12 个") == "12 个"


@pytest.mark.parametrize("template", [
    "Videos/{media_id}", "Bot/../{media_id}", "Bot/{folder}", "Bot/{folder}/{folder}_{media_id}",
    "Bot//{media_id}", "Bot/{media_id}.mp4", "Bot/C:/{media_id}", "Bot\\{media_id}", "Bot/{unknown}/{media_id}",
    "Bot/a/b/c/d/e/{media_id}", "Bot/_{media_id}", "Bot/ {media_id}",
])
def test_unsafe_save_paths_are_refused(template):
    with pytest.raises(RulesError):
        SavePath.parse(template)


def test_save_path_renders_safe_folder_names():
    path = SavePath.parse(DEFAULT_SAVE_PATH)
    values = dict(bot_id=777, bot_name="示例: Bot", date="20261210", media_id=90011, message_id=5,
                  kind="photo", page=1, number=3, folder='城市/夜景?* ..')
    assert path.render(values) == (("Bot", "示例 Bot", "城市夜景"), "20261210_90011")
    assert path.render(values | {"folder": "CON"})[0][-1] == "_CON"
    assert path.render(values | {"folder": "..."})[0][-1] == "_"
    assert path.render(values | {"folder": "x" * 200})[0][-1] == "x" * 80
    legacy = SavePath.parse("Bot/{bot_id}/{page}-{number}/{kind_dir}/{date}_{media_id}")
    assert legacy.render(values) == (("Bot", "777", "1-3", "photos"), "20261210_90011")
    with pytest.raises(RulesError):
        path.render(values | {"date": ""})
    assert safe_component("a\x00b\tc") == "a b c"


def _v1():
    manifest = {"kind": "bot", "plugin_id": "demo", "name": "示例", "plugin_version": "1.0.0",
                "rule_schema_version": 1, "default_bot_id": "777", "default_username": "@trial_fixture_bot"}
    old = {
        "menu": dict(welcome="示例资料库", stats="示例摘要", folders="资料目录", next_page="后页",
                     detail="资料统计", view="阅读资料", next_batch="读取下一组", next_cue="下一组",
                     progress="分组已送达", complete="资料投递完毕", next_hint="继续", details_button="资料详情",
                     favorite="标记"),
        "formats": {k: [rules()["patterns"][v] if isinstance(rules()["patterns"][v], str) else
                        rules()["patterns"][v][0]] for k, v in
                    (("page", "page"), ("row", "row"), ("detail", "detail"), ("progress", "progress"),
                     ("complete", "done"), ("jump", "jump"))},
        "limits": dict(pages=20, batches=50, folders=44, actions=3300, seconds=7200),
        "notices": ["加载中"], "default_filters": ["赞助"], "ad_labels": ["赞助", "广告"],
        "ad_heading": "【示例】赞助通知", "ad_footers": ["【赞助领取示例】"], "ad_link": "【了解更多】",
    }
    return data(manifest), data(old)


def test_old_plugin_converts_to_format_2_and_keeps_its_history_scope():
    converted = parse_rules(convert_v1(*_v1()))
    assert converted.bot_id == 777 and converted.ad_keywords == ("赞助", "广告")
    assert converted.menu == DEMO.menu and converted.legacy_plugin_id == "demo"
    manifest, old = _v1()
    shared = parse_rules(convert_v1(manifest.replace(b'"demo"', b'"miaomiao"'), old))
    assert shared.legacy_plugin_id == ""


def test_store_install_replaces_with_a_backup_and_settings_are_shared(tmp_path):
    store = BotStore(tmp_path)
    assert store.bots() == [] and store.active() is None
    assert store.install(DEMO) and not store.install(DEMO)
    renamed = make(name="改过的名字")
    assert store.install(renamed)
    assert store.get(777).name == "改过的名字"
    assert (tmp_path / "bots/777.json.bak").read_bytes() == DEMO.raw
    assert [r.bot_id for r in store.bots()] == [777] and store.active().bot_id == 777
    other = make(bot_id="70", name="另一个")
    store.install(other)
    store.set_active(70)
    assert store.active().bot_id == 70
    store.save_settings(777, BotSettings("@another_bot", ("推广",), "我的 Bot"))
    settings = store.settings(777)
    assert settings == BotSettings("@another_bot", ("推广",), "我的 Bot")
    assert settings.effective_keywords(DEMO) == ("推广",) and settings.bot_name(DEMO) == "我的 Bot"
    assert BotSettings().effective_username(DEMO) == "@trial_fixture_bot"
    assert BotSettings().effective_keywords(DEMO) == DEMO.ad_keywords
    with pytest.raises(RulesError):
        store.save_settings(777, BotSettings(username="https://t.me/x"))
    (tmp_path / "bots/70.json").write_text("{broken", encoding="utf-8")
    assert [r.bot_id for r in store.bots()] == [777]


def test_preview_reads_a_picked_file_without_writing(tmp_path):
    source = tmp_path / "picked.json"
    source.write_bytes(DEMO.raw)
    assert read_rules_file(source) == DEMO and list(tmp_path.iterdir()) == [source]
    source.write_bytes(b"not json")
    with pytest.raises(RulesError):
        read_rules_file(source)


def test_keywords_parse_from_a_text_box():
    assert parse_keywords(" 赞助, 广告，赞助\n推广 ") == ("赞助", "广告", "推广")
    assert parse_keywords("") == ()
    with pytest.raises(RulesError):
        parse_keywords(",".join(str(i) for i in range(40)))


def test_enabled_old_plugin_is_converted_once_with_username_and_alias(tmp_path):
    manifest, old = _v1()
    folder = tmp_path / "plugins/bot/demo/1.0.0"
    folder.mkdir(parents=True)
    (folder / "manifest.json").write_bytes(manifest)
    (folder / "rules.json").write_bytes(old)
    account = tmp_path / "accounts/default"
    account.mkdir(parents=True)
    pin = {"plugin_id": "demo", "plugin_version": "1.0.0", "default_bot_id": "777",
           "rule_schema_version": 1, "digest": "0" * 64}
    (account / "miaomiao.json").write_text(json.dumps({
        "enabled": pin, "profiles": {"demo:777": {"username": "@renamed_bot", "aliases": {"777": "资源库"}}},
    }), encoding="utf-8")
    store = BotStore(tmp_path)
    converted, = store.bots()
    assert converted.bot_id == 777 and converted.legacy_plugin_id == "demo"
    assert store.settings(777) == BotSettings("@renamed_bot", None, "资源库")
    assert (folder / "rules.json").read_bytes() == old  # Old files stay where they were.
    (tmp_path / "bots/777.json").unlink()
    assert store.bots() == []  # Converted once; a deleted file is not brought back.

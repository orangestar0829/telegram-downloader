"""Where Bot rules files and their shared settings live. Nothing here contacts a Bot.

Rules files sit in ``<data>/bots/<bot_id>.json`` and are shared by every
account. Re-importing a file for the same Bot replaces it and keeps one
``.bak`` copy. The per-Bot settings (username, ad keywords, display name)
live next to them in ``settings.json``.
"""
from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
import re
import shutil

from tgdl.accounts import AccountRegistry, _checked_directory, _plain_entry
from tgdl.bot_rules import (
    FILE_LIMIT, USERNAME, BotRules, RulesError, convert_v1, literal, load_json, parse_rules,
)

_RULES_FILE = re.compile(r"([1-9][0-9]{0,18})\.json")
_SETTINGS = "settings.json"


@dataclass(frozen=True)
class BotSettings:
    """User choices for one Bot. Empty values fall back to the rules file."""

    username: str = ""
    keywords: tuple[str, ...] | None = None
    display_name: str = ""

    def effective_username(self, rules: BotRules) -> str:
        return self.username or rules.username

    def effective_keywords(self, rules: BotRules) -> tuple[str, ...]:
        return rules.ad_keywords if self.keywords is None else self.keywords

    def bot_name(self, rules: BotRules) -> str:
        return self.display_name or rules.name


def parse_keywords(text: str) -> tuple[str, ...]:
    words = []
    for word in re.split(r"[,，\n]", text):
        word = " ".join(word.split())
        if word and word not in words:
            words.append(word)
    if len(words) > 32 or any(len(word) > 96 for word in words):
        raise RulesError("广告关键词最多 32 个，每个不超过 96 个字符。")
    return tuple(words)


def _read_file(path: Path, limit=FILE_LIMIT) -> bytes:
    ident = _plain_entry(path)
    if not ident or not 0 < path.stat().st_size <= limit:
        raise RulesError("规则文件缺失、为空或超过 64 KiB。")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit or _plain_entry(path) != ident:
        raise RulesError("规则文件读取时发生变化。")
    return data


def read_rules_file(path) -> BotRules:
    """Preview a file the user picked; no writes."""
    try:
        return parse_rules(_read_file(Path(path)))
    except OSError:
        raise RulesError("无法读取所选规则文件。") from None


class BotStore:
    def __init__(self, data_root):
        self.data_root = Path(data_root)
        self.root = self.data_root / "bots"

    # ------------------------------------------------------------- rules
    def bots(self) -> list[BotRules]:
        self.migrate_legacy()
        try:
            if not _checked_directory(self.root):
                return []
            entries = []
            for path in self.root.iterdir():
                if _RULES_FILE.fullmatch(path.name):
                    try:
                        rules = parse_rules(_read_file(path))
                    except (OSError, RulesError):
                        continue  # A broken file is shown as missing, never half-used.
                    if str(rules.bot_id) + ".json" == path.name:
                        entries.append(rules)
        except OSError:
            return []
        return sorted(entries, key=lambda rules: (rules.name, rules.bot_id))

    def get(self, bot_id: int) -> BotRules:
        try:
            rules = parse_rules(_read_file(self.root / f"{int(bot_id)}.json"))
        except OSError:
            raise RulesError("规则文件不可用，请重新导入。") from None
        if rules.bot_id != int(bot_id):
            raise RulesError("规则文件与 Bot ID 不符，请重新导入。")
        return rules

    def install(self, rules: BotRules) -> bool:
        """Publish exactly the reviewed bytes. Returns False when nothing changed."""
        if parse_rules(rules.raw) != rules:
            raise RulesError("规则文件预览已失效，请重新选择。")
        self.root.mkdir(parents=True, exist_ok=True)
        if not _checked_directory(self.root):
            raise RulesError("规则目录不可用。")
        target = self.root / f"{rules.bot_id}.json"
        try:
            if _plain_entry(target):
                if _read_file(target) == rules.raw:
                    return False
                shutil.copyfile(target, target.with_name(target.name + ".bak"))
            temporary = target.with_name(target.name + ".tmp")
            temporary.unlink(missing_ok=True)
            with temporary.open("xb") as stream:
                stream.write(rules.raw)
            temporary.replace(target)
        except OSError:
            raise RulesError("规则文件保存失败，请检查数据目录。") from None
        return True

    # ---------------------------------------------------------- settings
    def _settings_snapshot(self) -> dict:
        path = self.root / _SETTINGS
        try:
            if not _checked_directory(self.root) or not _plain_entry(path):
                return {}
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, RecursionError):
            return {}
        return raw if isinstance(raw, dict) else {}

    def _write_settings(self, snapshot):
        try:
            AccountRegistry._write_json(self.root / _SETTINGS, snapshot)
        except OSError:
            raise RulesError("Bot 设置保存失败，请检查数据目录。") from None

    def settings(self, bot_id: int) -> BotSettings:
        raw = self._settings_snapshot().get("bots", {})
        entry = raw.get(str(bot_id), {}) if isinstance(raw, dict) else {}
        if not isinstance(entry, dict):
            return BotSettings()
        username = entry.get("username", "")
        keywords = entry.get("keywords")
        display = entry.get("display_name", "")
        try:
            username = username if isinstance(username, str) and USERNAME.fullmatch(username) else ""
            keywords = (parse_keywords(",".join(keywords))
                        if isinstance(keywords, list) and all(isinstance(k, str) for k in keywords) else None)
            display = literal(display, maximum=48) if isinstance(display, str) and display else ""
        except RulesError:
            return BotSettings()
        return BotSettings(username, keywords, display)

    def save_settings(self, bot_id: int, settings: BotSettings):
        if settings.username and not USERNAME.fullmatch(settings.username):
            raise RulesError("请输入 Bot 的 @用户名，不要填写分享链接。")
        if settings.display_name:
            try:
                literal(settings.display_name, maximum=48)
            except RulesError:
                raise RulesError("显示名称不能为空，且不超过 48 个字符。") from None
        snapshot = self._settings_snapshot()
        bots = snapshot.get("bots")
        if not isinstance(bots, dict):
            bots = snapshot["bots"] = {}
        entry = {}
        if settings.username:
            entry["username"] = settings.username
        if settings.keywords is not None:
            entry["keywords"] = list(settings.keywords)
        if settings.display_name:
            entry["display_name"] = settings.display_name
        bots[str(int(bot_id))] = entry
        self._write_settings(snapshot)

    def active(self) -> BotRules | None:
        bots = self.bots()
        chosen = str(self._settings_snapshot().get("active", ""))
        return next((rules for rules in bots if str(rules.bot_id) == chosen), bots[0] if bots else None)

    def set_active(self, bot_id: int):
        snapshot = self._settings_snapshot()
        snapshot["active"] = str(int(bot_id))
        self._write_settings(snapshot)

    # --------------------------------------------------------- migration
    def migrate_legacy(self):
        """Convert old installed plugins once. Old files are left in place."""
        snapshot = self._settings_snapshot()
        if snapshot.get("migrated"):
            return
        plugins = self.data_root / "plugins" / "bot"
        try:
            if not _checked_directory(plugins):
                return  # Nothing to convert; check again next time.
        except OSError:
            return
        pins, profiles = [], {}
        accounts = self.data_root / "accounts"
        try:
            for folder in (accounts.iterdir() if _checked_directory(accounts) else ()):
                path = folder / "miaomiao.json"
                try:
                    if not _checked_directory(folder) or not _plain_entry(path):
                        continue
                    raw = json.loads(path.read_text(encoding="utf-8"))
                except (OSError, ValueError, RecursionError):
                    continue
                pin = raw.get("enabled") if isinstance(raw, dict) else None
                if isinstance(pin, dict) and isinstance(pin.get("plugin_id"), str):
                    pins.append((pin.get("plugin_id"), pin.get("plugin_version")))
                    key = f"{pin.get('plugin_id')}:{pin.get('default_bot_id')}"
                    profile = (raw.get("profiles") or {}).get(key) or {
                        k: raw[k] for k in ("username", "aliases") if k in raw}
                    if isinstance(profile, dict):
                        profiles.setdefault(str(pin.get("default_bot_id")), profile)
        except OSError:
            pass
        if not pins:
            # Nothing enabled: offer the newest installed version of each plugin.
            try:
                for folder in plugins.iterdir():
                    versions = [p.name for p in folder.iterdir()
                                if re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", p.name)] if folder.is_dir() else []
                    if versions:
                        pins.append((folder.name, max(versions, key=lambda v: tuple(map(int, v.split("."))))))
            except OSError:
                pass
        converted = []
        for plugin_id, version in dict.fromkeys(pins):
            if not isinstance(version, str) or not re.fullmatch(r"[a-z][a-z0-9_-]{0,47}", plugin_id):
                continue
            folder = plugins / plugin_id / version
            try:
                if not _checked_directory(folder):
                    continue
                raw = convert_v1(_read_file(folder / "manifest.json"), _read_file(folder / "rules.json"))
                rules = parse_rules(raw)
            except (OSError, RulesError):
                continue
            try:
                exists = bool(_checked_directory(self.root) and _plain_entry(self.root / f"{rules.bot_id}.json"))
            except OSError:
                continue
            if not exists:
                self.install(rules)  # Never replace a rules file the user already has.
            converted.append(rules)
        snapshot = self._settings_snapshot()
        bots = snapshot.setdefault("bots", {})
        for rules in converted:
            profile = profiles.get(str(rules.bot_id), {})
            entry = bots.setdefault(str(rules.bot_id), {})
            username = profile.get("username")
            if isinstance(username, str) and USERNAME.fullmatch(username) and username != rules.username:
                entry.setdefault("username", username)
            alias = (profile.get("aliases") or {}).get(str(rules.bot_id)) if isinstance(
                profile.get("aliases"), dict) else None
            if isinstance(alias, str) and alias.strip() and len(alias) <= 48:
                entry.setdefault("display_name", " ".join(alias.split()))
        snapshot["migrated"] = True
        self._write_settings(snapshot)

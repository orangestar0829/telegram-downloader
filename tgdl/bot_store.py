"""Where Bot rules files and their shared settings live. Nothing here contacts a Bot.

Rules files sit in ``<data>/bots/<bot_id>.json`` and are shared by every
account. Re-importing a file for the same Bot replaces it and keeps one
``.bak`` copy. The per-Bot settings (username, ad keywords, display name)
live next to them in ``settings.json``.
"""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import re
import shutil

from tgdl.accounts import AccountRegistry, _checked_directory, _plain_entry
from tgdl.bot_rules import (
    FILE_LIMIT, LEGACY_PLUGIN_ID, USERNAME, BotRules, RulesError, convert_v1, literal, load_json, parse_rules,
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
    migration_errors: tuple[str, ...] = ()

    def migrate_legacy(self) -> tuple[str, ...]:
        """Convert each account's enabled old plugin, checked against its pin.

        Only the exact package an account enabled is converted: same ID,
        version, Bot ID and digest. Anything that fails is reported and tried
        again next time; the migration is only marked done once nothing is left.
        Old files are never changed or removed.
        """
        snapshot = self._settings_snapshot()
        if snapshot.get("migrated"):
            self.migration_errors = ()
            return ()
        errors, candidates = _enabled_pins(self.data_root / "accounts")
        if not candidates and not errors:
            self.migration_errors = ()
            return ()  # Nothing was ever enabled here; nothing to write.
        converted = []
        by_bot = {}
        for pin, profile in candidates:
            by_bot.setdefault(pin.bot_id, []).append((pin, profile))
        for bot_id, pins in by_bot.items():
            try:
                existing = bool(_checked_directory(self.root) and _plain_entry(self.root / f"{bot_id}.json"))
            except OSError:
                existing = False
            if existing:
                continue  # The user's own rules file wins over any old plugin.
            failures = []
            # Accounts may have enabled different versions; the newest valid one is used.
            for pin, profile in sorted(pins, key=lambda entry: entry[0].version_key, reverse=True):
                try:
                    rules = _verified_conversion(self.data_root / "plugins" / "bot", pin)
                    self.install(rules)
                except RulesError as exc:
                    failures.append(f"旧插件 {pin.plugin_id} {pin.version}：{exc}")
                    continue
                converted.append((rules, profile))
                failures = []
                break
            errors.extend(failures)
        snapshot = self._settings_snapshot()
        bots = snapshot.setdefault("bots", {})
        for rules, profile in converted:
            entry = bots.setdefault(str(rules.bot_id), {})
            username = profile.get("username")
            if isinstance(username, str) and USERNAME.fullmatch(username) and username != rules.username:
                entry.setdefault("username", username)
            aliases = profile.get("aliases")
            alias = aliases.get(str(rules.bot_id)) if isinstance(aliases, dict) else None
            if isinstance(alias, str) and alias.strip() and len(" ".join(alias.split())) <= 48:
                entry.setdefault("display_name", " ".join(alias.split()))
        if not errors:
            snapshot["migrated"] = True
        if converted or not errors:
            self._write_settings(snapshot)
        self.migration_errors = tuple(dict.fromkeys(errors))
        return self.migration_errors


_OLD_PLUGIN_ID = re.compile(r"[a-z][a-z0-9_-]{0,47}")
_OLD_VERSION = re.compile(r"(?:0|[1-9][0-9]{0,4})(?:\.(?:0|[1-9][0-9]{0,4})){2}")
_OLD_PIN_FIELDS = {"plugin_id", "plugin_version", "default_bot_id", "rule_schema_version", "digest"}


@dataclass(frozen=True)
class _OldPin:
    plugin_id: str
    version: str
    bot_id: int
    digest: str

    @property
    def version_key(self):
        return tuple(map(int, self.version.split(".")))

    @classmethod
    def parse(cls, raw):
        if not isinstance(raw, dict) or set(raw) != _OLD_PIN_FIELDS:
            return None
        plugin_id, version, bot_id = raw["plugin_id"], raw["plugin_version"], raw["default_bot_id"]
        digest, schema = raw["digest"], raw["rule_schema_version"]
        if (not isinstance(plugin_id, str) or not _OLD_PLUGIN_ID.fullmatch(plugin_id)
                or not isinstance(version, str) or not _OLD_VERSION.fullmatch(version)
                or not isinstance(bot_id, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", bot_id)
                or not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest)
                or type(schema) is not int or schema != 1):
            return None
        return cls(plugin_id, version, int(bot_id), digest)


def _enabled_pins(accounts: Path):
    """Every account's enabled pin and its username/alias profile, as the old settings read them."""
    errors, found = [], []
    try:
        folders = sorted(accounts.iterdir()) if _checked_directory(accounts) else []
    except OSError:
        return ["账号目录无法读取，旧插件暂时没有转换。"], []
    for folder in folders:
        path = folder / "miaomiao.json"
        try:
            if not _checked_directory(folder) or not _plain_entry(path):
                continue
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, RecursionError):
            errors.append(f"账号 {folder.name} 的旧 Bot 设置无法读取。")
            continue
        if not isinstance(raw, dict) or raw.get("enabled") is None:
            continue
        pin = _OldPin.parse(raw["enabled"])
        if pin is None:
            errors.append(f"账号 {folder.name} 的旧插件启用记录无效。")
            continue
        key = f"{pin.plugin_id}:{pin.bot_id}"
        profiles = raw.get("profiles")
        profile = profiles.get(key) if isinstance(profiles, dict) else None
        if profile is None and pin.plugin_id == LEGACY_PLUGIN_ID:
            # Only the original compatibility ID adopts the pre-plugin username and alias.
            profile = {k: raw[k] for k in ("username", "aliases") if k in raw}
        found.append((pin, profile if isinstance(profile, dict) else {}))
    return errors, found


def _verified_conversion(plugins: Path, pin: _OldPin) -> BotRules:
    """Convert only the exact package the account enabled, as the old store's require() did."""
    folder = plugins / pin.plugin_id / pin.version
    try:
        if not _checked_directory(folder):
            raise RulesError("插件目录不存在或不可用。")
        if {entry.name for entry in folder.iterdir()} != {"manifest.json", "rules.json"}:
            raise RulesError("插件目录里的文件不完整，或多了别的文件。")
        manifest, rules = _read_file(folder / "manifest.json"), _read_file(folder / "rules.json")
    except OSError:
        raise RulesError("插件文件读取失败。") from None
    if sha256(len(manifest).to_bytes(4, "big") + manifest + rules).hexdigest() != pin.digest:
        raise RulesError("内容和启用时记录的摘要不一致，可能被改过，没有转换。")
    info = load_json(manifest)
    if (not isinstance(info, dict)
            or (info.get("plugin_id"), info.get("plugin_version"), info.get("default_bot_id"),
                info.get("rule_schema_version")) != (pin.plugin_id, pin.version, str(pin.bot_id), 1)):
        raise RulesError("插件清单和启用记录不一致，没有转换。")
    try:
        converted = parse_rules(convert_v1(manifest, rules))
    except RulesError as exc:
        raise RulesError(f"无法转换成新格式（{exc}）") from None
    if converted.bot_id != pin.bot_id:
        raise RulesError("转换后的 Bot ID 和启用记录不一致，没有转换。")
    return converted

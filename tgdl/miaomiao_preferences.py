"""Account-local Bot preference and plugin selection (never login state)."""
from __future__ import annotations

import json
from pathlib import Path
import re

from tgdl.accounts import AccountRegistry, _checked_directory, _plain_entry
from tgdl.bot_plugins import LEGACY_PLUGIN_ID, PluginPin, PluginStore
from tgdl.bot_rules import PluginError
from tgdl.errors import TGDLInputError
from tgdl.miaomiao_bot import validate_bot_username


class BotPreferences:
    def __init__(self, root: Path, account: str):
        # Keep the registered settings path so account deletion still clears it.
        self.path = Path(root) / "accounts" / AccountRegistry.validate(account) / "miaomiao.json"
        self.store = PluginStore(root)

    def _read(self):
        try:
            if not _checked_directory(self.path.parent) or not _plain_entry(self.path):
                return {}
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError, RecursionError):
            raise PluginError("Bot 设置无法安全读取。") from None
        if not isinstance(raw, dict):
            raise PluginError("Bot 设置格式无效。")
        return raw

    def selected(self):
        raw = self._read().get("enabled")
        return PluginPin.parse(raw) if raw is not None else None

    def require(self, expected=None):
        selected = self.selected()
        if selected is None:
            raise PluginError("当前账号尚未启用插件，请打开「插件设置」。")
        if expected is not None and expected != selected:
            raise PluginError("插件已切换，请启用原插件版本后重试。")
        return self.store.require(selected)

    def enable(self, pin):
        package = self.store.require(pin)
        snapshot = self._read()
        snapshot["enabled"] = pin.record()
        AccountRegistry._write_json(self.path, snapshot)
        return package

    def disable(self):
        snapshot = self._read()
        snapshot.pop("enabled", None)
        AccountRegistry._write_json(self.path, snapshot)

    @staticmethod
    def _profile(snapshot, *, expected=None, write=False):
        raw = snapshot.get("enabled")
        pin = PluginPin.parse(raw) if raw is not None else None
        if expected is not None and pin != expected:
            raise PluginError("插件已切换，请重新读取文件夹。")
        if pin is None:
            return snapshot
        profiles = snapshot.setdefault("profiles", {})
        if not isinstance(profiles, dict):
            raise PluginError("Bot 设置格式无效。")
        key = f"{pin.plugin_id}:{pin.default_bot_id}"
        if key not in profiles and pin.plugin_id == LEGACY_PLUGIN_ID:
            # The old slot predates plugins. Only its stable compatibility ID
            # can adopt a prior username/alias. Do not move login or history.
            profiles[key] = {k: snapshot[k] for k in ("username", "aliases") if k in snapshot}
        profile = profiles.setdefault(key, {}) if write else profiles.get(key, {})
        if not isinstance(profile, dict):
            raise PluginError("Bot 设置格式无效。")
        return profile

    def username(self):
        try:
            value = self._profile(self._read()).get("username", "")
            return validate_bot_username(value) if isinstance(value, str) and value else ""
        except (OSError, ValueError, TGDLInputError):
            return ""

    def alias(self, bot_id):
        raw = self._profile(self._read()).get("aliases", {})
        return raw.get(str(bot_id), "") if isinstance(raw, dict) else ""

    def remember(self, verified_username, *, expected=None):
        snapshot = self._read()
        profile = self._profile(snapshot, expected=expected, write=True)
        profile["username"] = validate_bot_username(verified_username)
        AccountRegistry._write_json(self.path, snapshot)

    def set_alias(self, verified_bot_id, alias, *, expected=None):
        if type(verified_bot_id) is not int or verified_bot_id <= 0:
            raise TGDLInputError("请先验证 Bot 身份。")
        alias = " ".join(re.sub(r"[\[\]]", "", alias).split())
        if len(alias) > 80:
            raise TGDLInputError("Bot 名称请不超过 80 个字符。")
        snapshot = self._read()
        profile = self._profile(snapshot, expected=expected, write=True)
        aliases = profile.get("aliases", {})
        if not isinstance(aliases, dict):
            raise TGDLInputError("Bot 名称设置格式无效。")
        if alias:
            aliases[str(verified_bot_id)] = alias
        else:
            aliases.pop(str(verified_bot_id), None)
        profile["aliases"] = aliases
        AccountRegistry._write_json(self.path, snapshot)
        return alias

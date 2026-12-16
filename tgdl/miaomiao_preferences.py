"""Local presentation preferences for the built-in Bot, not login state."""
from __future__ import annotations

import json
import re
from pathlib import Path

from tgdl.accounts import AccountRegistry
from tgdl.errors import TGDLInputError
from tgdl.temp_cleanup import is_link_or_reparse_point
from tgdl.miaomiao_bot import validate_bot_username


class BotPreferences:
    def __init__(self, root: Path, account: str):
        self.path = Path(root) / "accounts" / AccountRegistry.validate(account) / "miaomiao.json"

    def _read(self):
        if is_link_or_reparse_point(self.path.parent) or is_link_or_reparse_point(self.path):
            raise TGDLInputError("Bot 设置路径无效。")
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return {}
        if not isinstance(raw, dict):
            raise TGDLInputError("Bot 设置格式无效。")
        return raw

    def username(self):
        try:
            value = self._read().get("username", "")
            return validate_bot_username(value) if isinstance(value, str) and value else ""
        except (OSError, ValueError, TGDLInputError):
            return ""

    def alias(self, bot_id):
        raw = self._read().get("aliases", {})
        return raw.get(str(bot_id), "") if isinstance(raw, dict) else ""

    def remember(self, verified_username):
        snapshot = self._read()
        snapshot["username"] = validate_bot_username(verified_username)
        AccountRegistry._write_json(self.path, snapshot)

    def set_alias(self, verified_bot_id, alias):
        if type(verified_bot_id) is not int or verified_bot_id <= 0:
            raise TGDLInputError("请先验证 Bot 身份。")
        alias = " ".join(re.sub(r"[\[\]]", "", alias).split())
        if len(alias) > 80:
            raise TGDLInputError("Bot 名称请不超过 80 个字符。")
        snapshot = self._read()
        aliases = snapshot.get("aliases", {})
        if not isinstance(aliases, dict):
            raise TGDLInputError("Bot 名称设置格式无效。")
        if alias:
            aliases[str(verified_bot_id)] = alias
        else:
            aliases.pop(str(verified_bot_id), None)
        snapshot["aliases"] = aliases
        AccountRegistry._write_json(self.path, snapshot)
        return alias

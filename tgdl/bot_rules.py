"""Plain, data-only rules for one Bot (format 2). No code, scripts or regular expressions.

A rules file chooses one built-in flow and fills in the Bot's own words. It is
shared by every account, has no version pin, and is never needed to download
files that were already confirmed.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from hashlib import sha256
import json
import re
import unicodedata

from tgdl.errors import TGDLInputError

FORMAT = 2
FLOWS = ("folder_menu",)
DEFAULT_SAVE_PATH = "Bot/{bot_name}/{folder}/{date}_{media_id}"
# The plugin ID whose download records and frozen names predate plugin scopes.
LEGACY_PLUGIN_ID = "miaomiao"
FILE_LIMIT = 64 * 1024
USERNAME = re.compile(r"@[a-zA-Z][a-zA-Z0-9_]{3,31}")
_PLUGIN_ID = re.compile(r"[a-z][a-z0-9_-]{0,47}")
_RESERVED = re.compile(r"(?:con|prn|aux|nul|com[0-9]|lpt[0-9])(?:\..*)?", re.I)


class RulesError(TGDLInputError):
    """Safe to show: never includes imported text or paths."""


def fields(obj, required, optional=()):
    if (not isinstance(obj, dict) or set(required) - obj.keys()
            or obj.keys() - set(required) - set(optional)):
        raise RulesError("规则文件字段缺失或包含不支持的字段。")
    return obj


def literal(value, *, maximum=96):
    if (not isinstance(value, str) or not 1 <= len(value) <= maximum or value != value.strip()
            or any(unicodedata.category(c)[0] == "C" or c in "  " for c in value)):
        raise RulesError("规则文件里的文字为空、过长或包含控制字符。")
    return value


def _texts(value, *, maximum=8):
    """One string, or a short list of alternatives."""
    values = [value] if isinstance(value, str) else value
    if not isinstance(values, list) or not 1 <= len(values) <= maximum:
        raise RulesError("规则文件匹配项数量无效。")
    entries = tuple(map(literal, values))
    if len(set(entries)) != len(entries):
        raise RulesError("规则文件包含重复匹配项。")
    return entries


def load_json(raw: bytes):
    def pairs(entries):
        result = dict(entries)
        if len(result) != len(entries):
            raise RulesError("规则文件中存在重复字段。")
        return result

    def reject(_):
        raise RulesError("规则文件不允许小数或非有限数字。")

    if not 0 < len(raw) <= FILE_LIMIT:
        raise RulesError("规则文件为空或超过 64 KiB。")
    try:
        return json.loads(raw.decode("utf-8-sig"), object_pairs_hook=pairs,
                          parse_constant=reject, parse_float=reject)
    except RulesError:
        raise
    except (ValueError, RecursionError):
        raise RulesError("规则文件必须是有效的 UTF-8 JSON。") from None


def label(text: str) -> str:
    """Drop leading emoji and symbols, so a button or title matches by its words."""
    text = text.replace("️", "").strip()
    start = 0
    while start < len(text) and (text[start].isspace()
                                 or unicodedata.category(text[start]) in ("So", "Sk", "Mn", "Cf")):
        start += 1
    return text[start:]


# Token order is fixed per pattern. A template cannot change a field's role or
# add a match-all route. Whitespace in a literal stands for optional spacing.
_PATTERNS = {
    "page": ("total", "page", "pages"),
    "row": ("number", "name", "count"),
    "detail": ("count",),
    "progress": ("sent", "total"),
    "done": ("total",),
    "jump": ("first", "last", "total"),
}


def _template(spec, tokens):
    parts = re.split(r"\{([a-z]+)\}", spec)
    if (tuple(parts[1::2]) != tokens or not any(p.strip() for p in parts[::2])
            or any(not p.strip() for p in parts[2:-1:2])
            or any("{" in p or "}" in p for p in parts[::2])):
        raise RulesError("计数模板缺少文字分隔符，或占位符不符合约定。")

    def escaped(text):
        symbols = {"(": "[（(]", ")": "[）)]", ":": "[:：]"}
        return r"[ \t　]*".join("".join(symbols.get(c, re.escape(c)) for c in part)
                                 for part in re.split(r"\s+", text))

    # Never compile imported text as a regular expression. Bound every
    # variable-length capture; a folder name cannot span several lines.
    return re.compile("".join(escaped(part) if i % 2 == 0 else
                              (r"([^\r\n]{1,256}?)" if part == "name" else r"([0-9]{1,9})")
                              for i, part in enumerate(parts)))


@dataclass(frozen=True)
class Patterns:
    page: tuple
    row: tuple
    detail: tuple
    progress: tuple
    done: tuple
    jump: tuple = ()  # Optional evidence: a visible range must agree with the counts.

    @classmethod
    def parse(cls, raw):
        fields(raw, set(_PATTERNS) - {"jump"}, ("jump",))
        return cls(**{key: tuple(_template(t, _PATTERNS[key]) for t in _texts(value))
                      for key, value in raw.items()})


def match_one(patterns, line):
    matches = [m for p in patterns if (m := p.fullmatch(line))]
    return matches[0] if len(matches) == 1 else None


def find_values(patterns, text):
    return [match.groups() for pattern in patterns for match in pattern.finditer(text)]


@dataclass(frozen=True)
class Menu:
    welcome: str
    folders_button: str
    folders_title: str
    next_page_button: str
    view_button: str
    next_batch_button: str
    batch_title: str
    done_title: str

    @classmethod
    def parse(cls, raw):
        names = set(cls.__annotations__)
        fields(raw, names - {"folders_title"}, ("folders_title",))
        values = {key: label(literal(value)) for key, value in raw.items()}
        values.setdefault("folders_title", values["folders_button"])
        if not all(values.values()):
            raise RulesError("菜单文字不能只有表情或符号。")
        menu = cls(**values)
        actions = (menu.folders_button, menu.next_page_button, menu.view_button, menu.next_batch_button)
        titles = (menu.welcome, menu.folders_title, menu.batch_title, menu.done_title)
        if (len(set(actions)) != len(actions) or any(x.isdecimal() for x in actions)
                or len(set(titles)) != len(titles)):
            raise RulesError("菜单按钮或标题有重复，无法区分。")
        return menu


# ----------------------------------------------------------------- save path
_PATH_FIELDS = {"bot_id", "bot_name", "date", "media_id", "message_id", "kind", "kind_dir",
                "page", "number", "folder"}
# A file name may only hold values made of ASCII letters, digits, "_" and "-".
_NAME_FIELDS = {"bot_id", "date", "media_id", "message_id", "kind", "page", "number"}
_KIND_DIRS = {"photo": "photos", "archive": "archives"}
_BASENAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
_COMPONENT_LIMIT = 80


def kind_dir(kind: str) -> str:
    return _KIND_DIRS.get(kind, "videos")


def safe_component(text: str) -> str:
    """One Windows-safe directory name; remote words can never add a level."""
    text = unicodedata.normalize("NFC", str(text))
    text = "".join(" " if unicodedata.category(c)[0] == "C" else c for c in text)
    text = re.sub(r'[\\/:*?"<>|]', "", text)
    text = " ".join(text.split())[:_COMPONENT_LIMIT].rstrip(". ").strip()
    if not text or set(text) <= {"."}:
        return "_"
    return "_" + text if _RESERVED.fullmatch(text) else text


@dataclass(frozen=True)
class SavePath:
    template: str
    parts: tuple  # Each part: a tuple of (is_field, text) tokens.

    @classmethod
    def parse(cls, value):
        if not isinstance(value, str) or not 1 <= len(value) <= 200 or "\\" in value:
            raise RulesError("save_path 无效，请用 / 分隔，例如 Bot/{bot_name}/{folder}/{date}_{media_id}。")
        pieces = value.split("/")
        if not 2 <= len(pieces) <= 6 or pieces[0] != "Bot":
            raise RulesError("save_path 必须以 Bot/ 开头，最多 6 层。")
        parts = []
        for index, piece in enumerate(pieces):
            tokens = re.split(r"\{([a-z_]+)\}", piece)
            names = tokens[1::2]
            if (not piece.strip(". ") or piece != piece.strip()
                    or ":" in piece or any(name not in _PATH_FIELDS for name in names)
                    or any("{" in t or "}" in t for t in tokens[::2])):
                raise RulesError("save_path 中有空层级、.. 或不认识的占位符。")
            parts.append(tuple((i % 2 == 1, t) for i, t in enumerate(tokens) if t))
        name = parts[-1]
        if (not any(is_field and text == "media_id" for is_field, text in name)
                or any(is_field and text not in _NAME_FIELDS for is_field, text in name)
                or any(not is_field and not re.fullmatch(r"[A-Za-z0-9_-]+", text) for is_field, text in name)
                or (not name[0][0] and not name[0][1][0].isalnum())):
            raise RulesError("save_path 的文件名必须包含 {media_id}，且只能用日期、ID 这类占位符和字母数字。")
        return cls(value, tuple(parts))

    def render(self, values: dict) -> tuple[tuple[str, ...], str]:
        """Return (directory names, file base name without extension)."""
        def fill(part):
            return "".join(str(values[text]) if is_field else text for is_field, text in part)

        values = dict(values)
        values.setdefault("kind_dir", kind_dir(values.get("kind", "")))
        try:
            dirs = tuple(safe_component(fill(part)) for part in self.parts[:-1])
            name = fill(self.parts[-1])
        except KeyError:
            raise RulesError("save_path 用到了这种 Bot 没有的信息。") from None
        if not _BASENAME.fullmatch(name):
            raise RulesError("保存文件名无效，请检查 save_path。")
        return dirs, name


# --------------------------------------------------------------------- rules
@dataclass(frozen=True)
class BotRules:
    name: str
    bot_id: int
    username: str
    display_name: str
    flow: str
    save_path: SavePath
    menu: Menu
    patterns: Patterns
    ad_keywords: tuple[str, ...]
    legacy_plugin_id: str = ""
    digest: str = ""
    raw: bytes = field(default=b"", repr=False, compare=False)


_TOP_REQUIRED = ("format", "name", "bot_id", "flow", "menu", "patterns")
_TOP_OPTIONAL = ("username", "display_name", "save_path", "ads", "legacy_plugin_id")


def parse_rules(raw: bytes) -> BotRules:
    data = fields(load_json(raw), _TOP_REQUIRED, _TOP_OPTIONAL)
    if type(data["format"]) is not int or data["format"] != FORMAT:
        raise RulesError("只支持 format 为 2 的规则文件。")
    if data["flow"] not in FLOWS:
        raise RulesError("目前只支持目录型（folder_menu）Bot。")
    bot_id = data["bot_id"]
    if isinstance(bot_id, str) and re.fullmatch(r"[1-9][0-9]{0,18}", bot_id):
        bot_id = int(bot_id)
    if type(bot_id) is not int or not 0 < bot_id < 2 ** 63:
        raise RulesError("bot_id 必须是 Bot 的数字 ID。")
    username = data.get("username", "")
    if "username" in data and (not isinstance(username, str) or not USERNAME.fullmatch(username)):
        raise RulesError("username 必须是 @开头的 Bot 用户名。")
    display = literal(data["display_name"]) if "display_name" in data else ""
    ads = fields(data.get("ads", {}), (), ("keywords",))
    keywords = _texts(ads["keywords"], maximum=32) if "keywords" in ads else ()
    if any("," in word or "，" in word for word in keywords):
        raise RulesError("广告关键词里不能有逗号。")
    legacy = data.get("legacy_plugin_id", "")
    if "legacy_plugin_id" in data and (not isinstance(legacy, str) or not _PLUGIN_ID.fullmatch(legacy)):
        raise RulesError("legacy_plugin_id 无效。")
    return BotRules(
        literal(data["name"], maximum=48), bot_id, username, display, data["flow"],
        SavePath.parse(data.get("save_path", DEFAULT_SAVE_PATH)), Menu.parse(data["menu"]),
        Patterns.parse(data["patterns"]), keywords, legacy, sha256(raw).hexdigest(), raw,
    )


def convert_v1(manifest: bytes, rules: bytes) -> bytes:
    """Turn an old manifest.json + rules.json pair into a format-2 rules file."""
    info, old = load_json(manifest), load_json(rules)
    try:
        menu, formats = old["menu"], old["formats"]
        words = []
        for word in [*old.get("default_filters", []), *old.get("ad_labels", [])]:
            if word not in words:
                words.append(word)
        data = {
            "format": FORMAT, "name": info["name"], "bot_id": info["default_bot_id"],
            **({"username": info["default_username"]} if "default_username" in info else {}),
            **({"display_name": info["expected_display_name"]} if "expected_display_name" in info else {}),
            "flow": "folder_menu",
            "menu": {
                "welcome": menu["welcome"], "folders_button": menu["folders"],
                "next_page_button": menu["next_page"], "view_button": menu["view"],
                "next_batch_button": menu["next_batch"], "batch_title": menu["progress"],
                "done_title": menu["complete"],
            },
            "patterns": {
                "page": formats["page"], "row": formats["row"], "detail": formats["detail"],
                "progress": formats["progress"], "done": formats["complete"],
                **({"jump": formats["jump"]} if formats.get("jump") else {}),
            },
            "ads": {"keywords": words[:32]} if words else {},
        }
        if info.get("plugin_id", LEGACY_PLUGIN_ID) != LEGACY_PLUGIN_ID:
            # Keep its earlier download records and frozen file names.
            data["legacy_plugin_id"] = info["plugin_id"]
    except (KeyError, TypeError, AttributeError):
        raise RulesError("旧插件内容不完整，无法转换。") from None
    if not data["ads"]:
        del data["ads"]
    raw = json.dumps(data, ensure_ascii=False, indent=2).encode()
    parse_rules(raw)
    return raw

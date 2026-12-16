"""Declarative vocabulary of the bounded folder protocol. No supplied regex or code."""
from __future__ import annotations

from dataclasses import dataclass
import re
import unicodedata

from tgdl.errors import TGDLInputError


class PluginError(TGDLInputError):
    """Messages are safe to show, never include imported text or paths."""


def fields(obj, required, optional=()):
    if (not isinstance(obj, dict) or set(required) - obj.keys()
            or obj.keys() - set(required) - set(optional)):
        raise PluginError("插件字段缺失或包含不支持的字段。")
    return obj


def literal(value, *, maximum=96):
    if (not isinstance(value, str) or not 1 <= len(value) <= maximum or value != value.strip()
            or any(unicodedata.category(c)[0] == "C" or c in "\u2028\u2029" for c in value)):
        raise PluginError("插件文字为空、过长或包含控制字符。")
    return value


def _list(values, maximum=16):
    if not isinstance(values, list) or not 1 <= len(values) <= maximum:
        raise PluginError("插件匹配项数量无效。")
    entries = tuple(map(literal, values))
    if len(set(entries)) != len(entries):
        raise PluginError("插件包含重复匹配项。")
    return entries


# Token order is part of schema 1. A template cannot change a field's role
# or add a match-all route. Whitespace in a literal stands for optional spacing.
_FORMATS = {
    "page": ("total", "page", "pages"),
    "row": ("number", "name", "count"),
    "detail": ("count",),
    "progress": ("sent", "total"),
    "complete": ("total",),
    "jump": ("first", "last", "total"),
}


def _template(spec, tokens):
    parts = re.split(r"\{([a-z]+)\}", spec)
    if (tuple(parts[1::2]) != tokens or not any(p.strip() for p in parts[::2])
            or any(not p.strip() for p in parts[2:-1:2])
            or any("{" in p or "}" in p for p in parts[::2])):
        raise PluginError("插件计数模板缺少文字分隔符，或占位符不符合约定。")

    def escaped(text):
        symbols = {"(": "[（(]", ")": "[）)]", ":": "[:：]"}
        return r"[ \t　]*".join("".join(symbols.get(c, re.escape(c)) for c in part)
                                 for part in re.split(r"\s+", text))

    # Never compile source from the ZIP as regular expressions. Bound every
    # variable-length capture; a directory name cannot span several lines.
    return re.compile("".join(escaped(part) if i % 2 == 0 else
                              (r"([^\r\n]{1,256}?)" if part == "name" else r"([0-9]{1,9})")
                              for i, part in enumerate(parts)))


@dataclass(frozen=True)
class Formats:
    page: tuple
    row: tuple
    detail: tuple
    progress: tuple
    complete: tuple
    jump: tuple

    @classmethod
    def parse(cls, raw):
        fields(raw, _FORMATS)
        return cls(**{key: tuple(_template(t, tokens) for t in _list(raw[key], 8))
                      for key, tokens in _FORMATS.items()})


def match_one(patterns, line):
    matches = [m for p in patterns if (m := p.fullmatch(line))]
    return matches[0] if len(matches) == 1 else None


def find_values(patterns, text):
    return [match.groups() for pattern in patterns for match in pattern.finditer(text)]


@dataclass(frozen=True)
class Limits:
    pages: int
    batches: int
    folders: int
    actions: int
    seconds: int

    @classmethod
    def parse(cls, raw):
        bounds = dict(pages=20, batches=50, folders=44, actions=3300, seconds=7200)
        fields(raw, bounds)
        if any(type(raw[k]) is not int or not 1 <= raw[k] <= limit for k, limit in bounds.items()):
            raise PluginError("插件次数或时间上限无效。")
        return cls(**raw)


@dataclass(frozen=True)
class Menu:
    welcome: str
    stats: str
    folders: str
    next_page: str
    detail: str
    view: str
    next_batch: str
    next_cue: str
    progress: str
    complete: str
    next_hint: str
    details_button: str
    favorite: str

    @classmethod
    def parse(cls, raw):
        fields(raw, cls.__annotations__)
        menu = cls(**{key: literal(value) for key, value in raw.items()})
        actions = (menu.folders, menu.next_page, menu.view, menu.next_batch)
        if (len(set(actions)) != len(actions) or any(x.isdecimal() for x in actions)
                or menu.next_cue not in menu.next_batch
                or len({menu.welcome, menu.folders, menu.progress, menu.complete}) != 4):
            raise PluginError("插件按钮或结束条件有歧义。")
        return menu


@dataclass(frozen=True)
class Rules:
    menu: Menu
    formats: Formats
    limits: Limits
    notices: tuple[str, ...]
    default_filters: tuple[str, ...]
    ad_labels: tuple[str, ...]
    ad_heading: str
    ad_footers: tuple[str, ...]
    ad_link: str
    balance_label: str = ""

    @classmethod
    def parse(cls, raw):
        fields(raw, set(cls.__annotations__) - {"balance_label"}, ("balance_label",))
        label = raw.get("balance_label", "")
        if "balance_label" in raw and not re.fullmatch(
                r"(?:(?:您|你|我)的|当前|账户|账号)?(?:金币|银币|星币|积分)(?:余额|结余)", literal(label)):
            raise PluginError("余额字段仅支持固定货币与余额标签。")
        rules = cls(Menu.parse(raw["menu"]), Formats.parse(raw["formats"]),
                    Limits.parse(raw["limits"]), _list(raw["notices"], 32),
                    _list(raw["default_filters"]), _list(raw["ad_labels"]),
                    literal(raw["ad_heading"]), _list(raw["ad_footers"]), literal(raw["ad_link"]), label)
        if (not any(label in rules.ad_heading for label in rules.ad_labels)
                or any("," in word or "，" in word for word in rules.default_filters)):
            raise PluginError("插件广告模板或默认过滤词无效。")
        return rules

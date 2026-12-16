"""Local, data-only Bot packages. Nothing here executes or contacts a Bot."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import re
import struct
import sys
from tempfile import mkdtemp
import zipfile
import zlib

import tgdl
from tgdl.accounts import _checked_directory, _plain_entry
from tgdl.bot_rules import PluginError, Rules, fields, literal


LEGACY_PLUGIN_ID = "miaomiao"
_NAMES = ("manifest.json", "rules.json")
_ZIP_LIMIT = 160 * 1024
_FILE_LIMIT = 64 * 1024
_ID = re.compile(r"[a-z][a-z0-9_-]{0,47}")
_RESERVED = re.compile(r"con|prn|aux|nul|com[0-9]|lpt[0-9]")
_VERSION = re.compile(r"(?:0|[1-9][0-9]{0,4})(?:\.(?:0|[1-9][0-9]{0,4})){2}")


def _version(version):
    if not isinstance(version, str) or not _VERSION.fullmatch(version):
        raise PluginError("插件版本必须为三段数字，例如 1.0.0。")
    return tuple(map(int, version.split(".")))


def _host_version():
    if not getattr(sys, "frozen", False):
        return _version(tgdl.__version__)
    try:
        return _version(Path(__file__).with_name("tgdl-version.txt").read_text(encoding="ascii"))
    except (OSError, UnicodeError):
        raise PluginError("当前测试包无法确认 TGD 版本，不支持限定版本的插件。") from None


def _identity(plugin_id, version, bot_id, schema):
    if not isinstance(plugin_id, str) or not _ID.fullmatch(plugin_id) or _RESERVED.fullmatch(plugin_id):
        raise PluginError("插件 ID 只能用小写字母开头的安全标识。")
    _version(version)
    if (not isinstance(bot_id, str) or not re.fullmatch(r"[1-9][0-9]{0,18}", bot_id)
            or int(bot_id) >= 2**63):
        raise PluginError("默认 Bot ID 必须是正整数的十进制字符串。")
    if type(schema) is not int or schema != 1:
        raise PluginError("此插件规则版本与当前 TGD 不兼容。")


@dataclass(frozen=True)
class PluginPin:
    plugin_id: str
    plugin_version: str
    default_bot_id: str
    rule_schema_version: int
    digest: str

    def __post_init__(self):
        _identity(self.plugin_id, self.plugin_version, self.default_bot_id, self.rule_schema_version)
        if not isinstance(self.digest, str) or not re.fullmatch(r"[0-9a-f]{64}", self.digest):
            raise PluginError("插件摘要无效。")

    @classmethod
    def parse(cls, raw):
        return cls(**fields(raw, cls.__annotations__))

    def record(self):
        return asdict(self)


def _json(raw):
    def pairs(entries):
        result = dict(entries)
        if len(result) != len(entries):
            raise PluginError("插件 JSON 中存在重复字段。")
        return result

    def reject(_):
        raise PluginError("插件 JSON 不允许小数或非有限数字。")

    if not 0 < len(raw) <= _FILE_LIMIT:
        raise PluginError("插件文件为空或超过大小上限。")
    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=pairs,
                          parse_constant=reject, parse_float=reject)
    except PluginError:
        raise
    except (ValueError, RecursionError):
        raise PluginError("插件必须是有效的 UTF-8 JSON。") from None


@dataclass(frozen=True)
class BotPlugin:
    pin: PluginPin
    name: str
    username: str
    display_name: str
    rules: Rules = field(repr=False)
    files: tuple[bytes, bytes] = field(repr=False)

    @classmethod
    def parse(cls, manifest, rules):
        info = fields(_json(manifest), ("kind", "name", "plugin_id", "plugin_version",
                                       "default_bot_id", "rule_schema_version"),
                      ("default_username", "expected_display_name", "min_tgd_version", "max_tgd_version"))
        if info["kind"] != "bot":
            raise PluginError("目前只支持 Bot 插件。")
        digest = sha256(len(manifest).to_bytes(4, "big") + manifest + rules).hexdigest()
        pin = PluginPin(info["plugin_id"], info["plugin_version"], info["default_bot_id"],
                        info["rule_schema_version"], digest)
        if "min_tgd_version" in info or "max_tgd_version" in info:
            version = _host_version()
            if not _version(info.get("min_tgd_version", "0.0.0")) <= version <= _version(
                    info.get("max_tgd_version", "99999.99999.99999")):
                raise PluginError("插件不支持当前 TGD 版本。")
        username = info.get("default_username", "")
        if "default_username" in info and (not isinstance(username, str)
                or not re.fullmatch(r"@[a-zA-Z][a-zA-Z0-9_]{3,31}", username)):
            raise PluginError("插件预填用户名无效。")
        display = literal(info["expected_display_name"]) if "expected_display_name" in info else ""
        return cls(pin, literal(info["name"], maximum=48), username, display,
                   Rules.parse(_json(rules)), (manifest, rules))


def _file(path, limit):
    ident = _plain_entry(path)
    if not ident or not 0 < path.stat().st_size <= limit:
        raise PluginError("插件文件缺失、为空或超过大小上限。")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit or _plain_entry(path) != ident:
        raise PluginError("插件文件读取时发生变化。")
    return data


def _unzip(data):
    # Accept a deliberately small ZIP subset: exactly two contiguous ordinary
    # records, no descriptors, comments, self-extracting prefix, ZIP64 or extras.
    if len(data) < 22:
        raise ValueError
    tag, disk, start, n, total, size, offset, comment = struct.unpack_from("<4s4H2IH", data, len(data)-22)
    if ((tag, disk, start, n, total, comment) != (b"PK\x05\x06", 0, 0, 2, 2, 0)
            or offset + size != len(data) - 22 or size != 92 + sum(map(len, _NAMES))):
        raise ValueError
    with zipfile.ZipFile(BytesIO(data)) as archive:
        members = sorted(archive.infolist(), key=lambda entry: entry.header_offset)
        if len(members) != 2 or {e.orig_filename for e in members} != set(_NAMES):
            raise ValueError
        cursor, result = 0, {}
        for e in members:
            if (e.header_offset != cursor or e.extra or e.comment or e.flag_bits & ~0x800
                    or (e.external_attr >> 16) & 0o170000 not in (0, 0o100000)
                    or (e.external_attr >> 16) & 0o111 or e.external_attr & 0x418 or e.volume
                    or not 0 < e.file_size <= _FILE_LIMIT
                    or e.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)):
                raise ValueError
            sig, _, flag, method, _, _, crc, packed, length, name_len, extra = struct.unpack_from(
                "<4s5H3I2H", data, cursor)
            cursor += 30
            if ((sig, flag, method, crc, packed, length, extra) != (
                    b"PK\x03\x04", e.flag_bits, e.compress_type, e.CRC, e.compress_size, e.file_size, 0)
                    or data[cursor:cursor+name_len] != e.filename.encode("ascii")):
                raise ValueError
            cursor += name_len
            content = data[cursor:cursor+packed]
            cursor += packed
            if method == zipfile.ZIP_DEFLATED:
                reader = zlib.decompressobj(-15)
                content = reader.decompress(content, length + 1)
                if not reader.eof or reader.unused_data or reader.unconsumed_tail:
                    raise ValueError
            if len(content) != length or zlib.crc32(content) != crc:
                raise ValueError
            result[e.filename] = content
        if cursor != offset:
            raise ValueError
        return tuple(result[name] for name in _NAMES)


def preview(path):
    """Read once into an immutable snapshot; no extraction and no writes."""
    try:
        files = _unzip(_file(Path(path), _ZIP_LIMIT))
    except PluginError:
        raise
    except (OSError, ValueError, struct.error, zlib.error, zipfile.BadZipFile, NotImplementedError):
        raise PluginError("请选择只含 manifest.json 和 rules.json 的普通 ZIP。") from None
    return BotPlugin.parse(*files)


class PluginStore:
    def __init__(self, data_root):
        self.root = Path(data_root) / "plugins" / "bot"

    @staticmethod
    def _read(path):
        if not _checked_directory(path) or {p.name for p in path.iterdir()} != set(_NAMES):
            raise PluginError("插件未安装或目录内容不完整。")
        item = BotPlugin.parse(*(_file(path / name, _FILE_LIMIT) for name in _NAMES))
        if (path.parent.name, path.name) != (item.pin.plugin_id, item.pin.plugin_version):
            raise PluginError("插件清单与安装位置不符。")
        return item

    def require(self, pin):
        try:
            plugin = self._read(self.root / pin.plugin_id / pin.plugin_version)
        except OSError:
            raise PluginError("插件目录不可用，请检查后重试。") from None
        if plugin.pin != pin:
            raise PluginError("插件内容已变化，请检查原版本。")
        return plugin

    def installed(self):
        if not _checked_directory(self.root):
            return []
        entries = []
        for folder in self.root.iterdir():
            if not _ID.fullmatch(folder.name) or _RESERVED.fullmatch(folder.name):
                continue
            try:
                if not _checked_directory(folder):
                    continue
                for path in folder.iterdir():
                    if _VERSION.fullmatch(path.name):
                        try:
                            entries.append(self._read(path))
                        except (OSError, PluginError):
                            continue  # Never offer an invalid or incompatible version.
            except OSError:
                continue
        return sorted(entries, key=lambda x: (x.pin.plugin_id, _version(x.pin.plugin_version)))

    def install(self, plugin):
        """Publish only the bytes reviewed by the user. Never replace a version."""
        if BotPlugin.parse(*plugin.files) != plugin:
            raise PluginError("插件预览已失效，请重新选择。")
        pin = plugin.pin
        parent = self.root / pin.plugin_id
        target = parent / pin.plugin_version
        _checked_directory(parent)
        parent.mkdir(parents=True, exist_ok=True)
        identity = _checked_directory(parent)
        if _checked_directory(target):
            if self._read(target).pin == pin:
                return False
            raise PluginError("同版本插件内容不同，拒绝覆盖，请更新版本号。")
        temporary = Path(mkdtemp(prefix=".pending-", dir=parent))
        try:
            for name, raw in zip(_NAMES, plugin.files):
                with (temporary / name).open("xb") as stream:
                    stream.write(raw)
            if _checked_directory(parent) != identity or _checked_directory(target) is not None:
                raise PluginError("插件目录已变化，请重新导入。")
            temporary.rename(target)
        except BaseException:
            for name in _NAMES:
                (temporary / name).unlink(missing_ok=True)
            temporary.rmdir()
            raise
        return True

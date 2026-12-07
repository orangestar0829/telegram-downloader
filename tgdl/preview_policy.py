"""One media preference for the whole desktop process, not a Telegram account.

Only the GUI loads or saves it. Workers never access Tk or read preferences
from disk on their event loop; the CLI keeps its independent parser flags.
"""
import json
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import Event

from telethon.tl.types import MessageMediaWebPage


_ENABLED = Event()
SKIP_REASON = "已按下载设置跳过链接预览媒体"


class PreviewFiltered(Exception):
    """Policy skip, not transfer failure, unreadable media or saved history."""


def enabled() -> bool:
    return _ENABLED.is_set()


def skips(message) -> bool:
    return enabled() and isinstance(getattr(message, "media", None), MessageMediaWebPage)


def _publish(value: bool) -> None:
    if value:
        _ENABLED.set()
    else:
        _ENABLED.clear()


def load(root: Path) -> bool:
    try:
        value = json.loads((root / "skip_link_previews.json").read_text(encoding="utf-8"))
    except FileNotFoundError:
        value = False
    if type(value) is not bool:
        raise ValueError("链接预览设置不是布尔值")
    _publish(value)
    return value


def save(root: Path, value: bool) -> None:
    # GUI singleton, one Tk-thread writer. Publish only after atomic replace.
    path = root / "skip_link_previews.json"
    temp = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=root, prefix="skip_link_previews.",
                                suffix=".tmp", delete=False) as stream:
            temp = Path(stream.name)
            stream.write(json.dumps(value) + "\n")
        temp.replace(path)
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)
    _publish(value)


class Admission:
    """Live until the first dispatch; never interrupt a running file on toggle."""
    def __init__(self):
        self.started = False

    def check(self, message):
        if not self.started and skips(message):
            raise PreviewFiltered(SKIP_REASON)

    def begin(self, message):
        self.check(message)
        self.started = True

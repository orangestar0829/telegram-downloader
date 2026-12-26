"""Persist the main GUI window's normal size, position and sidebar layout.

Sizes are designed at 100 % display scaling. Saved geometry records the
scale it was measured at, so a file written before the GUI became DPI aware
(or on a monitor with another scale) is converted instead of shrinking.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import NamedTuple

from tgdl.log_format import LogLevel
from tgdl.paths import data_dir

DEFAULT_WIDTH = 1080
DEFAULT_HEIGHT = 820
MIN_WIDTH = 790
MIN_HEIGHT = 620
_GEOMETRY = re.compile(r"^(\d+)x(\d+)([+-]\d+)([+-]\d+)$")


class ClientArea(NamedTuple):
    """Allowed outer origin and maximum Tk client size on the primary screen."""

    left: int
    top: int
    width: int
    height: int


def primary_client_area(screen_width: int, screen_height: int, scale: float) -> ClientArea | None:
    """Reserve the Windows taskbar and the normal resizable window's frame.

    Use Tk's original screen-only behavior if the Win32 measurements are not
    available or are in a different coordinate space. Never cap maximization.
    """
    if sys.platform != "win32":
        return None
    try:
        import ctypes
        from ctypes.wintypes import RECT

        user32 = ctypes.windll.user32
        work, frame = RECT(), RECT()
        # SPI_GETWORKAREA returns physical pixels, even for virtualized callers.
        if not user32.SystemParametersInfoW(0x0030, 0, ctypes.byref(work), 0):
            return None
        if not (0 <= work.left < work.right <= screen_width
                and 0 <= work.top < work.bottom <= screen_height):
            return None
        # WS_OVERLAPPEDWINDOW, no menu; the empty client rect yields just the chrome.
        if not user32.AdjustWindowRectExForDpi(
            ctypes.byref(frame), 0x00CF0000, False, 0, round(96 * scale)
        ):
            return None
    except (ImportError, AttributeError, OSError):
        return None
    border_w, border_h = frame.right - frame.left, frame.bottom - frame.top
    width, height = work.right - work.left, work.bottom - work.top
    if not (0 < border_w < width and 0 < border_h < height):
        return None
    return ClientArea(work.left, work.top, width - border_w, height - border_h)


def window_state_path() -> Path:
    return data_dir() / "window_state.json"


def safe_geometry(value: object, screen_width: int, screen_height: int, *,
                  scale: float = 1.0, area: ClientArea | None = None) -> str | None:
    """Validate saved geometry; never restore an invisible/off-screen window."""
    if not isinstance(value, str):
        return None
    matched = _GEOMETRY.fullmatch(value)
    if matched is None:
        return None
    width, height, x, y = map(int, matched.groups())
    bounds = area or ClientArea(0, 0, screen_width, screen_height)
    min_width, min_height = minimum_size(bounds.width, bounds.height, scale)
    if width < min_width or height < min_height:
        return None
    if width > screen_width or height > screen_height:
        return None
    if x < 0 or y < 0 or x + 100 > screen_width or y + 80 > screen_height:
        return None
    # Fit a previously full-height client or a moved taskbar without discarding
    # the user's other dimension. Tk positions include the outer frame.
    width, height = min(width, bounds.width), min(height, bounds.height)
    x = max(bounds.left, min(x, bounds.left + bounds.width - width))
    y = max(bounds.top, min(y, bounds.top + bounds.height - height))
    return f"{width}x{height}+{x}+{y}"


def minimum_size(screen_width: int, screen_height: int, scale: float = 1.0) -> tuple[int, int]:
    return (min(round(MIN_WIDTH * scale), screen_width),
            min(round(MIN_HEIGHT * scale), screen_height))


def _read_state() -> dict | None:
    """An unreadable file may contain good geometry; do not replace it on update."""
    try:
        payload = json.loads(window_state_path().read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return {}
    except OSError:
        return None
    return payload if isinstance(payload, dict) else {}


def _saved_scale(payload: dict) -> float:
    value = payload.get("scale", 1.0)
    if isinstance(value, (int, float)) and 0.5 <= value <= 5:
        return float(value)
    return 1.0


def _rescale(value: object, ratio: float) -> object:
    if ratio == 1 or not isinstance(value, str):
        return value
    matched = _GEOMETRY.fullmatch(value)
    if matched is None:
        return value
    width, height, x, y = map(int, matched.groups())
    return (f"{round(width * ratio)}x{round(height * ratio)}"
            f"{round(x * ratio):+d}{round(y * ratio):+d}")


def load_window_geometry(screen_width: int, screen_height: int, scale: float = 1.0, *,
                         area: ClientArea | None = None) -> str:
    payload = _read_state() or {}
    restored = safe_geometry(_rescale(payload.get("geometry"), scale / _saved_scale(payload)),
                             screen_width, screen_height, scale=scale, area=area)
    if restored is not None:
        return restored
    # A laptop or a smaller replacement display can be below the desktop
    # default. Do not ask the window manager for an already oversized window.
    width = min(round(DEFAULT_WIDTH * scale), area.width if area else screen_width)
    height = min(round(DEFAULT_HEIGHT * scale), area.height if area else screen_height)
    if area is None:
        return f"{width}x{height}"
    x, y = area.left + (area.width - width) // 2, area.top + (area.height - height) // 2
    return f"{width}x{height}+{x}+{y}"


def load_runtime_log_levels() -> tuple[LogLevel, LogLevel]:
    """Global runtime preferences; a bad field must not discard the other one."""
    levels = (_read_state() or {}).get("runtime_log_levels")
    if not isinstance(levels, dict):
        return LogLevel.INFO, LogLevel.DEBUG

    def get(key: str, fallback: LogLevel) -> LogLevel:
        name = levels.get(key)
        return LogLevel.__members__.get(name, fallback) if isinstance(name, str) else fallback

    return get("display", LogLevel.INFO), get("file", LogLevel.DEBUG)


def save_runtime_log_levels(display: LogLevel, file: LogLevel) -> bool:
    payload = _read_state()
    if payload is None:
        return False
    payload["runtime_log_levels"] = {"display": display.name, "file": file.name}
    return _write_state(payload, None)


def load_sidebar_state() -> tuple[bool, int | None]:
    """Return (visible, width at 100 % scaling) of the channel sidebar."""
    sidebar = (_read_state() or {}).get("sidebar")
    if not isinstance(sidebar, dict):
        return True, None
    visible = sidebar.get("visible", True)
    width = sidebar.get("width")
    if not isinstance(width, int) or not 120 <= width <= 2000:
        width = None
    return visible if isinstance(visible, bool) else True, width


def save_window_geometry(geometry: str, screen_width: int, screen_height: int, *,
                         scale: float = 1.0, sidebar: tuple[bool, int] | None = None,
                         area: ClientArea | None = None) -> bool:
    checked = safe_geometry(geometry, screen_width, screen_height, scale=scale, area=area)
    if checked is None:
        return False
    payload = _read_state()
    if payload is None:
        return False
    payload["geometry"] = checked
    if scale != 1.0:
        payload["scale"] = round(scale, 4)
    else:
        payload.pop("scale", None)
    return _write_state(payload, sidebar)


def save_sidebar_state(sidebar: tuple[bool, int]) -> bool:
    """Update just the sidebar, leaving normal geometry and its DPI paired."""
    payload = _read_state()
    return payload is not None and _write_state(payload, sidebar)


def _write_state(payload: dict, sidebar: tuple[bool, int] | None) -> bool:
    if sidebar is not None:
        visible, width = sidebar
        payload["sidebar"] = {"visible": bool(visible), "width": int(width)}
    path = window_state_path()
    temp = path.with_suffix(".tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        temp.write_text(json.dumps(payload, ensure_ascii=False) + "\n", encoding="utf-8")
        temp.replace(path)
        return True
    except OSError:
        return False

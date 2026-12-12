"""Persist the main GUI window's normal size, position and sidebar layout.

Sizes are designed at 100 % display scaling. Saved geometry records the
scale it was measured at, so a file written before the GUI became DPI aware
(or on a monitor with another scale) is converted instead of shrinking.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

from tgdl.paths import data_dir

DEFAULT_WIDTH = 1080
DEFAULT_HEIGHT = 820
MIN_WIDTH = 790
MIN_HEIGHT = 620
_GEOMETRY = re.compile(r"^(\d+)x(\d+)([+-]\d+)([+-]\d+)$")


def window_state_path() -> Path:
    return data_dir() / "window_state.json"


def safe_geometry(value: object, screen_width: int, screen_height: int) -> str | None:
    """Validate saved geometry; never restore an invisible/off-screen window."""
    if not isinstance(value, str):
        return None
    matched = _GEOMETRY.fullmatch(value)
    if matched is None:
        return None
    width, height, x, y = map(int, matched.groups())
    if width < min(MIN_WIDTH, screen_width) or height < min(MIN_HEIGHT, screen_height):
        return None
    if width > screen_width or height > screen_height:
        return None
    if x < 0 or y < 0 or x + 100 > screen_width or y + 80 > screen_height:
        return None
    # Preserve the saved size while ensuring the close button/title bar can
    # still be reached after changing resolution or disconnecting a display.
    x = min(x, max(0, screen_width - width))
    y = min(y, max(0, screen_height - height))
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


def _safe_scaled(value: object, screen_width: int, screen_height: int, scale: float) -> str | None:
    if not isinstance(value, str):
        return None
    matched = _GEOMETRY.fullmatch(value)
    if matched is None:
        return None
    width, height, x, y = map(int, matched.groups())
    min_width, min_height = minimum_size(screen_width, screen_height, scale)
    if width < min_width or height < min_height:
        return None
    return safe_geometry(value, screen_width, screen_height)


def load_window_geometry(screen_width: int, screen_height: int, scale: float = 1.0) -> str:
    payload = _read_state() or {}
    restored = _safe_scaled(_rescale(payload.get("geometry"), scale / _saved_scale(payload)),
                            screen_width, screen_height, scale)
    if restored is not None:
        return restored
    # A laptop or a smaller replacement display can be below the desktop
    # default. Do not ask the window manager for an already oversized window.
    return (f"{min(round(DEFAULT_WIDTH * scale), screen_width)}"
            f"x{min(round(DEFAULT_HEIGHT * scale), screen_height)}")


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
                         scale: float = 1.0, sidebar: tuple[bool, int] | None = None) -> bool:
    checked = safe_geometry(geometry, screen_width, screen_height)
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

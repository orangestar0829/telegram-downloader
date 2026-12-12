"""Describe and verify the runtime loaded by the frozen Windows application."""

import json
import platform
import re
import sqlite3
import ssl
import sys
from importlib import metadata
from importlib.util import find_spec
from io import BytesIO
from pathlib import Path
from traceback import format_exc
from xml.parsers import expat

# python.org Windows AMD64 3.14.11 still ships SQLite 3.50.4.
PYTHON_VERSION = (3, 14, 11)
SQLITE_MIN = (3, 50, 4)
EXPAT_MIN = (2, 11, 0)
OPENSSL_MIN = (3, 5, 10)
ZSTD_MIN = (1, 6, 0)
BUNDLED_WITH_METADATA = (
    "aiohttp", "attrs", "cryptg", "Pillow", "pyaes", "python-dotenv",
    "python-socks", "qrcode", "rsa", "Telethon", "tqdm",
)
REPORTED_PACKAGES = (*BUNDLED_WITH_METADATA, "idna", "pyasn1", "multidict")
REPORT_NAME = "runtime-dependencies.json"


def version_tuple(value):
    match = re.fullmatch(r"(?:expat_)?(\d+)\.(\d+)\.(\d+)", value)
    if not match:
        raise ValueError(f"Unexpected runtime version: {value}")
    return tuple(map(int, match.groups()))


def verify_versions(python, openssl, openssl_info, sqlite, expat_version, zstd_version):
    if tuple(python[:3]) != PYTHON_VERSION:
        raise ValueError(f"Expected CPython {PYTHON_VERSION}, got {python}")
    # CPython preserves OpenSSL's historical (major, minor, fix, patch,
    # status) tuple. In OpenSSL 3.x, the version's third number is patch.
    match = re.match(r"OpenSSL (\d+)\.(\d+)\.(\d+)(?:\s|$)", openssl)
    version = tuple(map(int, match.groups())) if match else ()
    info = tuple(openssl_info)
    if (
        len(info) != 5
        or version != (info[0], info[1], info[3])
        or version[:2] != OPENSSL_MIN[:2]
        or version < OPENSSL_MIN
    ):
        raise ValueError(f"Expected OpenSSL 3.5 LTS at least {OPENSSL_MIN}, got {openssl}")
    if version_tuple(sqlite) < SQLITE_MIN:
        raise ValueError(f"SQLite is below the build baseline: {sqlite}")
    if version_tuple(expat_version) < EXPAT_MIN:
        raise ValueError(f"Expat is below the build baseline: {expat_version}")
    if version_tuple(zstd_version) < ZSTD_MIN:
        raise ValueError(f"Zstandard is below the build baseline: {zstd_version}")


def check_image_support():
    """Exercise the app's QR and thumbnail operations without a login/network."""
    from PIL import Image, ImageTk
    from tgdl.qr_auth import qr_image

    with BytesIO() as stream:
        qr_image("offline-image-check").save(stream, format="PNG")
        stream.seek(0)
        with Image.open(stream) as thumbnail:
            thumbnail.load()
            thumbnail.thumbnail((130, 130))
            if thumbnail.size != (130, 130) or thumbnail.getextrema()[0] != (0, 255):
                raise ValueError("Frozen QR/thumbnail check failed")


def collect():
    from compression import zstd

    verify_versions(sys.version_info, ssl.OPENSSL_VERSION, ssl.OPENSSL_VERSION_INFO,
                    sqlite3.sqlite_version, expat.EXPAT_VERSION, zstd.zstd_version)
    # Import the packages normally to catch missing Windows wheels/DLLs too.
    import aiohttp
    import cryptg
    import python_socks
    import telethon
    from tkinter import Tcl
    from idna import __version__ as idna_version
    from pyasn1 import __version__ as pyasn1_version
    from multidict import __version__ as multidict_version

    if find_spec("PIL._imagingft") is not None:
        raise ValueError("Unexpected FreeType font extension in the Windows build")
    check_image_support()
    return {
        "frozen": bool(getattr(sys, "frozen", False)),
        "python": platform.python_version(),
        "architecture": platform.machine(),
        "openssl": ssl.OPENSSL_VERSION,
        "sqlite": sqlite3.sqlite_version,
        "expat": expat.EXPAT_VERSION,
        "zstd": zstd.zstd_version,
        "tcl": Tcl().eval("info patchlevel"),
        "pillow_freetype": False,
        "python_distributions": {
            **{name: metadata.version(name) for name in BUNDLED_WITH_METADATA},
            "idna": idna_version,
            "pyasn1": pyasn1_version,
            "multidict": multidict_version,
        },
    }


def run_build_probe() -> int:
    """Write only inside the build driver's fresh, temporary staging directory."""
    if sys.platform != "win32" or not getattr(sys, "frozen", False) or sys.maxsize <= 2**32:
        return 1
    root = Path(sys.executable).resolve(strict=True).parent
    stage = Path.cwd().resolve(strict=True)
    if stage.parent != root or not stage.name.startswith(".tgdl-build-"):
        return 1
    try:
        (root / REPORT_NAME).lstat()
    except FileNotFoundError:
        pass
    else:
        # Both shipped formats already include the finished report.
        return 1
    try:
        report = collect()
        with (stage / REPORT_NAME).open("x", encoding="utf-8") as stream:
            json.dump(report, stream, indent=2, sort_keys=True)
            stream.write("\n")
        return 0
    except Exception:
        # A windowed EXE has no reliable stderr; surface the error to the driver.
        try:
            with (stage / "error.txt").open("x", encoding="utf-8") as stream:
                stream.write(format_exc())
        except OSError:
            pass
        return 1

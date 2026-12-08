"""Describe and verify the runtime loaded by the frozen Windows application."""

import json
import platform
import re
import sqlite3
import ssl
import sys
from importlib import metadata
from pathlib import Path
from xml.parsers import expat

# Windows binary baseline verified against python.org's 3.14.10 AMD64 release.
PYTHON_VERSION = (3, 14, 10)
SQLITE_MIN = (3, 50, 4)
EXPAT_MIN = (2, 9, 0)
OPENSSL_MIN = (3, 5, 9)
BUNDLED_WITH_METADATA = (
    "aiohttp", "attrs", "cryptg", "Pillow", "pyaes", "python-dotenv",
    "python-socks", "qrcode", "rsa", "Telethon", "tqdm",
)


def version_tuple(value):
    match = re.fullmatch(r"(?:expat_)?(\d+)\.(\d+)\.(\d+)", value)
    if not match:
        raise ValueError(f"Unexpected runtime version: {value}")
    return tuple(map(int, match.groups()))


def verify_versions(python, openssl, openssl_info, sqlite, expat_version):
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


def collect():
    verify_versions(sys.version_info, ssl.OPENSSL_VERSION, ssl.OPENSSL_VERSION_INFO,
                    sqlite3.sqlite_version, expat.EXPAT_VERSION)
    # Import the packages normally to catch missing Windows wheels/DLLs too.
    import aiohttp
    import cryptg
    import python_socks
    import telethon
    from PIL import Image
    from tkinter import Tcl
    from idna import __version__ as idna_version
    from pyasn1 import __version__ as pyasn1_version
    from multidict import __version__ as multidict_version

    return {
        "frozen": bool(getattr(sys, "frozen", False)),
        "python": platform.python_version(),
        "architecture": platform.machine(),
        "openssl": ssl.OPENSSL_VERSION,
        "sqlite": sqlite3.sqlite_version,
        "expat": expat.EXPAT_VERSION,
        "tcl": Tcl().eval("info patchlevel"),
        "python_distributions": {
            **{name: metadata.version(name) for name in BUNDLED_WITH_METADATA},
            "idna": idna_version,
            "pyasn1": pyasn1_version,
            "multidict": multidict_version,
        },
    }


def write_frozen_report(path):
    if sys.platform != "win32" or not getattr(sys, "frozen", False) or sys.maxsize <= 2**32:
        raise ValueError("The runtime report requires a frozen 64-bit Windows build")
    report = collect()
    Path(path).write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")

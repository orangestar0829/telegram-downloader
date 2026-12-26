# PyInstaller spec for Telegram Downloader (GUI).
# Build from the repository root:  pyinstaller --noconfirm packaging/tgdl.spec
# Note: PyInstaller runs a .spec with the working directory set to the spec's
# folder (packaging/), so relative paths below are relative to packaging/.
import os
import re
import sys
from pathlib import Path

from PyInstaller.utils.hooks import collect_all, collect_submodules, copy_metadata

# Resolve everything from the spec's own directory (absolute), NOT the current
# working directory: PyInstaller does not reliably chdir to the spec folder on
# every platform, and CI invokes it from the repo root. SPECPATH is injected by
# PyInstaller and points at this file's directory.
try:
    _HERE = os.path.abspath(SPECPATH)  # noqa: F821 - provided by PyInstaller
except NameError:  # pragma: no cover - fallback when run oddly
    _HERE = os.path.abspath(os.getcwd())
_ROOT = os.path.abspath(os.path.join(_HERE, os.pardir))

# Make the repo root importable so collect_submodules("tgdl") works.
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

# Fail the build loudly if tgdl cannot be found (rather than shipping a broken
# exe that raises ModuleNotFoundError at runtime).
import importlib

try:
    importlib.import_module("tgdl.gui")
except Exception as exc:  # pragma: no cover - build-time guard
    raise SystemExit(f"[tgdl.spec] cannot import tgdl from {_ROOT!r}: {exc}")

APP_NAME = "TelegramDownloader"

datas, binaries, hiddenimports = [], [], []
for pkg in ("telethon", "aiohttp", "dotenv", "tqdm", "rsa", "pyaes", "PIL", "qrcode", "cryptg", "python_socks"):
    pkg_datas, pkg_binaries, pkg_hidden = collect_all(pkg)
    datas += pkg_datas
    binaries += pkg_binaries
    hiddenimports += pkg_hidden
hiddenimports += collect_submodules("tgdl")
if sys.platform == "win32":
    hiddenimports = [module for module in hiddenimports if module != "PIL._imagingft"]
# The frozen runtime probe requires distribution metadata even when an
# indirect dependency is included by a module hook without its dist-info.
from tgdl.build_runtime import BUNDLED_WITH_METADATA
for distribution in BUNDLED_WITH_METADATA:
    datas += copy_metadata(distribution)

# Bundle the window icon so the GUI can load it at runtime.
datas += [(os.path.join(_ROOT, "tgdl", "assets", "app.png"), os.path.join("tgdl", "assets"))]

# Numeric package version for local Bot rule compatibility; no rule files
# or account settings are collected. Untagged previews have no release version.
label = os.environ.get("TGDL_PACKAGE_VERSION", "0.0.0-dev")
numeric = re.fullmatch(r"([0-9]+)\.([0-9]+)\.([0-9]+)(?:\.([0-9]+))?(?:-.+)?", label)
if numeric and label != "0.0.0-dev":
    runtime_version = Path(_ROOT) / "build" / "tgdl-version.txt"
    runtime_version.parent.mkdir(parents=True, exist_ok=True)
    runtime_version.write_text(".".join(str(int(n)) for n in numeric.groups()[:3]), encoding="ascii")
    datas += [(str(runtime_version), "tgdl")]

block_cipher = None

a = Analysis(
    [os.path.join(_HERE, "gui_main.py")],
    pathex=[_ROOT],
    binaries=binaries,
    datas=datas,
    hiddenimports=hiddenimports,
    hookspath=[],
    hooksconfig={},
    runtime_hooks=[],
    # The app uses Image/ImageTk for QR codes and thumbnails, never font
    # files. Omit the unused Windows FreeType extension (statically linked
    # Brotli) and test-only packages installed on the build runner.
    excludes=["PIL._imagingft", "pytest", "_pytest"] if sys.platform == "win32" else [],
    win_no_prefer_redirects=False,
    win_private_assemblies=False,
    cipher=block_cipher,
    noarchive=False,
)

pyz = PYZ(a.pure, a.zipped_data, cipher=block_cipher)

# PyInstaller treats the Windows resource as code: never substitute a raw ref.
exe_version = None
if sys.platform == "win32":
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]*", label):
        raise ValueError("Invalid package version")
    parts = tuple(map(int, numeric.groups("0"))) if numeric else (0, 0, 0, 0)
    if max(parts) > 65535:
        raise ValueError("Numeric PE version component exceeds 65535")
    resource = (Path(_HERE) / "version_info.txt").read_text(encoding="utf-8")
    generated = Path(_ROOT) / "build" / "version_info.txt"
    generated.parent.mkdir(exist_ok=True)
    generated.write_text(resource.replace("@PACKAGE_VERSION@", label).replace("@VERSION_TUPLE@", str(parts)),
                         encoding="utf-8")
    exe_version = str(generated)

exe = EXE(
    pyz,
    a.scripts,
    [],
    exclude_binaries=True,
    name=APP_NAME,
    debug=False,
    bootloader_ignore_signals=False,
    strip=False,
    upx=False,
    console=False,  # windowed GUI app (no console window)
    disable_windowed_traceback=False,
    target_arch=None,
    codesign_identity=None,
    entitlements_file=None,
    icon=os.path.join(_HERE, "app.ico"),
    version=exe_version,
)

coll = COLLECT(
    exe,
    a.binaries,
    a.zipfiles,
    a.datas,
    strip=False,
    upx=False,
    upx_exclude=[],
    name=APP_NAME,
)

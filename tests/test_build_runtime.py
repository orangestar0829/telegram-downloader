import json
import runpy
from pathlib import Path
from types import SimpleNamespace

import pytest

from tgdl import build_runtime as runtime


def verify(python=(3, 14, 11), openssl="OpenSSL 3.5.10 1 Dec 2026", openssl_info=(3, 5, 0, 10, 0),
           sqlite="3.50.4", expat="expat_2.11.0", zstd="1.6.0"):
    runtime.verify_versions(python, openssl, openssl_info, sqlite, expat, zstd)


def test_windows_runtime_baseline_and_later_lts_patch():
    verify()
    verify(openssl="OpenSSL 3.5.11", openssl_info=(3, 5, 0, 11, 0),
           sqlite="3.54.1", expat="expat_2.12.0", zstd="1.6.1")


@pytest.mark.parametrize("kwargs", [
    {"python": (3, 12, 10)},
    {"python": (3, 14, 10)},
    {"openssl": "LibreSSL 3.5.10"},
    {"openssl": "OpenSSL 3.0.16", "openssl_info": (3, 0, 0, 16, 0)},
    {"openssl": "OpenSSL 3.5.9", "openssl_info": (3, 5, 0, 9, 0)},
    {"openssl_info": (3, 5, 10)},
    {"openssl_info": (3, 5, 0, 9, 0)},
    {"openssl": "OpenSSL 3.5.10-dev"},
    {"sqlite": "3.49.1"},
    {"expat": "expat_2.10.0"},
    {"expat": "unknown"},
    {"zstd": "1.5.7"},
    {"zstd": "unknown"},
])
def test_rejects_legacy_or_unknown_windows_runtime(kwargs):
    with pytest.raises(ValueError):
        verify(**kwargs)


def test_frozen_report_is_exclusive_and_only_for_fresh_builds(tmp_path, monkeypatch):
    exe = tmp_path / "TelegramDownloader.exe"
    exe.touch()
    monkeypatch.setattr(runtime, "sys", SimpleNamespace(
        platform="win32", frozen=True, maxsize=2**63 - 1, executable=str(exe),
    ))
    monkeypatch.setattr(runtime, "collect", lambda: {"frozen": True})
    monkeypatch.chdir(tmp_path)
    assert runtime.run_build_probe() == 1
    assert not (tmp_path / runtime.REPORT_NAME).exists()

    stage = tmp_path / ".tgdl-build-sample"
    stage.mkdir()
    monkeypatch.chdir(stage)
    assert runtime.run_build_probe() == 0
    report = stage / runtime.REPORT_NAME
    assert json.loads(report.read_text()) == {"frozen": True}

    report.write_text("existing")
    (stage / "error.txt").write_text("also existing")
    assert runtime.run_build_probe() == 1
    assert report.read_text() == "existing"
    assert (stage / "error.txt").read_text() == "also existing"
    report.rename(tmp_path / runtime.REPORT_NAME)
    assert runtime.run_build_probe() == 1
    assert not report.exists()


def test_frozen_distributions_must_match_lock(monkeypatch):
    packaging = Path(__file__).resolve().parents[1] / "packaging"
    monkeypatch.syspath_prepend(str(packaging.parent))
    verify = runpy.run_path(str(packaging / "verify_frozen_runtime.py"))["verify_packages"]
    versions = {name: "1.0" for name in runtime.REPORTED_PACKAGES}
    lock = "\n".join(f"{name.lower()}==1.0" for name in versions)
    lock = lock.replace("python-socks==", "python-socks[asyncio]==")
    report = {"frozen": True, "architecture": "AMD64", "python_distributions": versions,
              "pillow_freetype": False}
    verify(report, lock)
    with pytest.raises(ValueError, match="versions"):
        verify(report, lock.replace("pillow==1.0", "pillow==2.0"))
    with pytest.raises(ValueError, match="font"):
        verify({**report, "pillow_freetype": True}, lock)


def test_qr_thumbnail_smoke():
    runtime.check_image_support()

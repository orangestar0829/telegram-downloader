"""Run the frozen executable's non-GUI runtime probe before packaging."""

import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from tgdl.build_runtime import REPORTED_PACKAGES, REPORT_NAME


def verify_packages(report, lock):
    if report.get("frozen") is not True or report.get("architecture") != "AMD64":
        raise ValueError("Expected a frozen AMD64 runtime")
    if report.get("pillow_freetype") is not False:
        raise ValueError("Unexpected font extension in frozen runtime")
    pins = {
        name.lower(): version
        for name, version in re.findall(r"^([\w.-]+)(?:\[.*?\])?==([^\s]+)", lock, re.MULTILINE)
    }
    expected = {name: pins[name.lower()] for name in REPORTED_PACKAGES}
    if report["python_distributions"] != expected:
        raise ValueError("Frozen package versions differ from the Windows lock")


def main():
    root = Path(sys.argv[1]).resolve(strict=True)
    if any(root.rglob("_imagingft*.pyd")):
        raise ValueError("Unexpected bundled Pillow FreeType module")
    with tempfile.TemporaryDirectory(prefix=".tgdl-build-", dir=root) as tmp:
        stage = Path(tmp)
        try:
            subprocess.run(
                [str(root / "TelegramDownloader.exe"), "--build-runtime-report"],
                cwd=stage, check=True, timeout=60,
            )
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
            error = stage / "error.txt"
            if error.is_file():
                raise RuntimeError(error.read_text(encoding="utf-8")) from exc
            raise
        raw = (stage / REPORT_NAME).read_bytes()
        verify_packages(json.loads(raw), (HERE / "requirements-windows.lock").read_text("utf-8"))
        with (root / REPORT_NAME).open("xb") as output:
            output.write(raw)
        print(raw.decode("utf-8"))


if __name__ == "__main__":
    main()

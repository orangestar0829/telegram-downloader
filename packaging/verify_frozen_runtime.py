"""Run the frozen executable's non-GUI runtime probe before packaging."""

import subprocess
import sys
from pathlib import Path


def main():
    root = Path(sys.argv[1]).resolve()
    report = root / "runtime-dependencies.json"
    error = report.with_suffix(".error.txt")
    report.unlink(missing_ok=True)
    error.unlink(missing_ok=True)
    try:
        subprocess.run(
            [str(root / "TelegramDownloader.exe"), "--build-runtime-report", str(report)],
            check=True,
            timeout=60,
        )
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        if error.is_file():
            raise RuntimeError(error.read_text(encoding="utf-8")) from exc
        raise
    print(report.read_text(encoding="utf-8"))


if __name__ == "__main__":
    main()

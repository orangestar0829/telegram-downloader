"""Run the frozen executable's non-GUI runtime probe before packaging."""

import subprocess
import sys
from pathlib import Path


def main():
    root = Path(sys.argv[1]).resolve()
    report = root / "runtime-dependencies.json"
    report.unlink(missing_ok=True)
    subprocess.run(
        [str(root / "TelegramDownloader.exe"), "--build-runtime-report", str(report)],
        check=True,
        timeout=60,
    )
    print(report.read_text(encoding="utf-8"))


if __name__ == "__main__":
    main()

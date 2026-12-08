"""PyInstaller entry point for the Telegram Downloader GUI."""

import sys

if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--build-runtime-report":
        from pathlib import Path
        from traceback import format_exc

        report_path = Path(sys.argv[2])
        try:
            from tgdl.build_runtime import write_frozen_report

            write_frozen_report(report_path)
        except Exception:
            # This is a windowed executable: don't let PyInstaller show a
            # blocking exception dialog during the unattended build probe.
            report_path.with_suffix(".error.txt").write_text(format_exc(), encoding="utf-8")
            raise SystemExit(1) from None
    else:
        from tgdl.gui import run_gui

        run_gui()

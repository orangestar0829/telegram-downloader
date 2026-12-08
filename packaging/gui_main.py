"""PyInstaller entry point for the Telegram Downloader GUI."""

import sys

if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--build-runtime-report":
        from tgdl.build_runtime import write_frozen_report

        write_frozen_report(sys.argv[2])
    else:
        from tgdl.gui import run_gui

        run_gui()

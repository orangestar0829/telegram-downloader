"""PyInstaller entry point for the Telegram Downloader GUI."""

import sys

if __name__ == "__main__":
    if sys.argv[1:2] == ["--build-runtime-report"]:
        if len(sys.argv) != 2:
            raise SystemExit(1)
        from tgdl.build_runtime import run_build_probe

        raise SystemExit(run_build_probe())
    elif sys.argv[1:2] == ["ledger-export"]:
        from tgdl.cli import main

        main()
    else:
        from tgdl.gui import run_gui

        run_gui()

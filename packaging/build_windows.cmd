@echo off
REM Build the Windows GUI exe (PyInstaller) and NSIS installer.
REM Run from the repository root on Windows:  packaging\build_windows.cmd [version]
setlocal
cd /d "%~dp0.."

set "VERSION=%~1"
if "%VERSION%"=="" set "VERSION=0.0.0-dev"
set "TGDL_PACKAGE_VERSION=%VERSION%"

echo === Installing build dependencies ===
python -c "import sys; assert sys.version_info[:3] == (3, 14, 11) and sys.platform == 'win32' and sys.maxsize > 2**32, 'Use 64-bit CPython 3.14.11 in a fresh virtual environment'" || goto :err
python -m pip install --require-hashes --only-binary=:all: -r packaging\requirements-windows-bootstrap.lock || goto :err
python -m pip install --require-hashes --no-build-isolation --only-binary=:all: --no-binary=pyaes -r packaging\requirements-windows.lock || goto :err
python -m pip check || goto :err

echo === Building exe with PyInstaller ===
python -m PyInstaller --noconfirm --clean packaging\tgdl.spec || goto :err
python packaging\verify_frozen_runtime.py dist\TelegramDownloader || goto :err
python packaging\build_uninstall_manifest.py dist\TelegramDownloader packaging\uninstall_manifest.nsh || goto :err

echo === Building installer with NSIS ===
set "MAKENSIS=makensis"
where makensis >nul 2>nul || set "MAKENSIS=%PROGRAMFILES(x86)%\NSIS\makensis.exe"
"%MAKENSIS%" /DVERSION=%VERSION% packaging\installer.nsi || goto :err

echo === Packaging portable ZIP ===
powershell -NoProfile -Command "New-Item -ItemType File -Path dist/TelegramDownloader/portable.flag -Force | Out-Null; New-Item -ItemType Directory -Path dist/TelegramDownloader/data -Force | Out-Null; Set-Content -Path dist/TelegramDownloader/data/README.txt -Value 'Keep this folder when upgrading: .env, tgdl_session.session, tgdl_download_history.sqlite3'" || goto :err
powershell -NoProfile -Command "Compress-Archive -Path dist/TelegramDownloader -DestinationPath TelegramDownloader-%VERSION%-portable-win64.zip -Force" || goto :err

echo.
echo Done.
echo   Installer: TelegramDownloader-Setup-%VERSION%.exe
echo   Portable:  TelegramDownloader-%VERSION%-portable-win64.zip
goto :eof

:err
echo Build failed.
exit /b 1

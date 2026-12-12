# Disposable hosted runner only: never install or start apps on a developer machine.
param([Parameter(Mandatory)][string]$Version)
$ErrorActionPreference = 'Stop'
if ($env:GITHUB_ACTIONS -ne 'true' -or $env:TGDL_RUNNER_ENVIRONMENT -ne 'github-hosted' -or !$IsWindows) {
    throw 'This smoke check requires an isolated GitHub-hosted Windows runner'
}
$work = Join-Path $env:RUNNER_TEMP ("tgdl-smoke-" + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $work | Out-Null
$installed = Join-Path $work 'installed'
$portable = Join-Path $work 'portable'
$source = (Resolve-Path 'dist/TelegramDownloader').Path
$setup = (Resolve-Path "TelegramDownloader-Setup-$Version.exe").Path
$archive = (Resolve-Path "TelegramDownloader-$Version-portable-win64.zip").Path
$oldLocal = $env:LOCALAPPDATA
$env:LOCALAPPDATA = Join-Path $work 'local'
$profileRoot = Join-Path $env:LOCALAPPDATA 'TelegramDownloader'
$legacy = "SOCKS5_HOST=127.0.0.1`nSOCKS5_PORT=1080`nMEDIA_CONCURRENCY=2`n"
$active = "SOCKS5_HOST=127.0.0.1`nSOCKS5_PORT=1081`nMEDIA_CONCURRENCY=3`n"

function Assert-Contents($Path, $Expected) {
    if ([IO.File]::ReadAllText($Path) -cne $Expected) { throw 'Settings changed unexpectedly' }
}

function Test-Payload($Root) {
    foreach ($file in 'TelegramDownloader.exe', 'runtime-dependencies.json') {
        $expected = (Get-FileHash -LiteralPath (Join-Path $source $file)).Hash
        $actual = (Get-FileHash -LiteralPath (Join-Path $Root $file)).Hash
        if ($expected -ne $actual) { throw "Package differs from verified build: $file" }
    }
    $exe = Get-Item -LiteralPath (Join-Path $Root 'TelegramDownloader.exe')
    if ($exe.VersionInfo.ProductVersion -cne $Version) { throw 'Wrong PE product version' }
    if (Get-ChildItem -LiteralPath $Root -Filter '_imagingft*.pyd' -Recurse -Force) {
        throw 'Unexpected FreeType module'
    }
}

function Test-Startup($Root) {
    $app = Start-Process -FilePath (Join-Path $Root 'TelegramDownloader.exe') -WorkingDirectory $Root -PassThru
    try {
        # Inspect this process only. No foreground activation or mouse/keyboard input.
        $end = [datetime]::UtcNow.AddSeconds(60)
        do {
            Start-Sleep -Milliseconds 250
            $app.Refresh()
            if ($app.HasExited) { throw 'App exited before startup' }
            if ($app.MainWindowTitle -like 'Telegram *') { break }
        } until ([datetime]::UtcNow -gt $end)
        if ($app.MainWindowTitle -notlike 'Telegram *') { throw 'No Telegram main window' }
        if (!$app.CloseMainWindow() -or !$app.WaitForExit(30000) -or $app.ExitCode -ne 0) {
            throw 'GUI did not exit normally'
        }
    } finally {
        if (!$app.HasExited) { $app.Kill() }
        $app.Dispose()
    }
}

try {
    # No credentials, sessions, accounts, monitors, or live downloads in this fixture.
    New-Item -ItemType Directory -Path $profileRoot | Out-Null
    $original = Join-Path $profileRoot '.env'
    $current = Join-Path $profileRoot 'accounts/default/.env'
    [IO.File]::WriteAllText($original, $legacy)
    $installer = Start-Process -FilePath $setup -ArgumentList "/S /D=$installed" -PassThru
    if (!$installer.WaitForExit(120000) -or $installer.ExitCode -ne 0) { throw 'NSIS install failed' }
    Test-Payload $installed
    Test-Startup $installed
    Assert-Contents $current $legacy
    [IO.File]::WriteAllText($current, $active)
    Test-Startup $installed
    Assert-Contents $original $legacy
    Assert-Contents $current $active
    Write-Host 'Installed: payload, version, migration and restart passed'

    Expand-Archive -LiteralPath $archive -DestinationPath $portable
    $appRoot = Join-Path $portable 'TelegramDownloader'
    Test-Payload $appRoot
    if (!(Test-Path -LiteralPath (Join-Path $appRoot 'portable.flag') -PathType Leaf)) {
        throw 'Portable marker missing'
    }
    Test-Startup $appRoot
    $localSettings = Join-Path $appRoot 'data/accounts/default/.env'
    Assert-Contents $localSettings $active
    [IO.File]::WriteAllText($localSettings, $legacy)
    Test-Startup $appRoot
    Assert-Contents $localSettings $legacy
    Assert-Contents $current $active
    Write-Host 'Portable: payload, version, active profile import and restart passed'
} finally {
    $env:LOCALAPPDATA = $oldLocal
}

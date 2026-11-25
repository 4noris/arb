param(
    [Parameter(Mandatory=$true)][string]$SdkRoot,
    [Parameter(Mandatory=$true)][string]$FxcApiDll,
    [string]$DatafeedDirectory = 'C:\MetaTrader 5 Platform\History\Datafeed',
    [string]$PythonExecutable = 'python',
    [switch]$InstallAutostart
)
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $projectRoot
if (Get-NetTCPConnection -State Listen -LocalPort 8091 -ErrorAction SilentlyContinue) { throw 'Stop the existing router before installation or update.' }
foreach ($path in @($FxcApiDll,(Join-Path $SdkRoot 'Libs\MetaQuotes.MT5GatewayAPI64.dll'),(Join-Path $SdkRoot 'Libs\MetaQuotes.MT5CommonAPI64.dll'),(Join-Path $SdkRoot 'Libs\MT5APIGateway64.dll'))) {
    if (-not (Test-Path -LiteralPath $path -PathType Leaf)) { throw "Required licensed SDK file missing: $path" }
}
if (-not (Test-Path -LiteralPath $DatafeedDirectory -PathType Container)) { throw 'MT5 History Datafeed directory not found.' }
if (-not (Get-Command npm.cmd -ErrorAction SilentlyContinue)) { throw 'Install Node.js with npm first.' }
& $PythonExecutable scripts/check_python.py
if ($LASTEXITCODE -ne 0) { throw 'Python 3.11 x64 is required.' }
$python = Join-Path $projectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python)) {
    & $PythonExecutable -m venv (Join-Path $projectRoot '.venv')
    if ($LASTEXITCODE -ne 0) { throw 'Python environment creation failed.' }
}
& $python scripts/check_python.py
if ($LASTEXITCODE -ne 0) { throw 'Existing .venv must use Python 3.11 x64.' }
& $python -m pip install -r requirements-server.txt
if ($LASTEXITCODE -ne 0) { throw 'Dependency installation failed.' }
$vendorDirectory = Join-Path $projectRoot 'vendor\fxcapi'
New-Item -ItemType Directory -Force -Path $vendorDirectory | Out-Null
$sdkDestination = Join-Path $vendorDirectory 'FXCAPI.dll'
if ([IO.Path]::GetFullPath($FxcApiDll) -ne [IO.Path]::GetFullPath($sdkDestination)) { Copy-Item -LiteralPath $FxcApiDll -Destination $sdkDestination -Force }
& npm.cmd ci --prefix router/web
if ($LASTEXITCODE -ne 0) { throw 'Dashboard dependency installation failed.' }
& npm.cmd run build --prefix router/web
if ($LASTEXITCODE -ne 0) { throw 'Dashboard build failed.' }
& (Join-Path $projectRoot 'router\build_bridge.ps1')
if ($LASTEXITCODE -ne 0) { throw 'FxCubic connector build failed.' }
& (Join-Path $projectRoot 'native\build.ps1') -SdkRoot $SdkRoot -PythonExecutable $python
if ($LASTEXITCODE -ne 0) { throw 'Native feeder build failed.' }
& $python scripts/server.py install-feeder --datafeed-directory $DatafeedDirectory
if ($LASTEXITCODE -ne 0) { throw 'Feeder installation failed.' }
if ($InstallAutostart) { & (Join-Path $projectRoot 'router\install_autostart.ps1') -PythonExecutable $python }
& $python scripts/server.py start
if ($LASTEXITCODE -ne 0) { throw 'Router startup failed.' }
Write-Output 'Open http://127.0.0.1:8091 on THIS server and enter MT5 / FxCubic connections. Re-enable the MT5 feeder after configuration.'

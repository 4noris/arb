param([string]$SdkRoot = 'D:\MetaTrader5SDK', [string]$PythonExecutable = 'python')
$ErrorActionPreference = 'Stop'
$output = Join-Path $PSScriptRoot 'bin'
New-Item -ItemType Directory -Force -Path $output | Out-Null
$compiler = Join-Path $env:WINDIR 'Microsoft.NET\Framework64\v4.0.30319\csc.exe'
$common = Join-Path $SdkRoot 'Libs\MetaQuotes.MT5CommonAPI64.dll'
$gateway = Join-Path $SdkRoot 'Libs\MetaQuotes.MT5GatewayAPI64.dll'
& $compiler /nologo /platform:x64 /target:exe "/out:$output\FxCubicTOBFeeder.exe" /r:System.Web.Extensions.dll "/r:$common" "/r:$gateway" (Join-Path $PSScriptRoot 'Program.cs')
if ($LASTEXITCODE -ne 0) { throw 'Native feeder compilation failed' }
foreach ($name in @('MetaQuotes.MT5CommonAPI64.dll','MetaQuotes.MT5GatewayAPI64.dll','MT5APIGateway64.dll')) {
    Copy-Item -LiteralPath (Join-Path $SdkRoot "Libs\$name") -Destination $output -Force
}
& (Join-Path $output 'FxCubicTOBFeeder.exe') --self-test
if ($LASTEXITCODE -ne 0) { throw 'Native feeder self-test failed' }
& $PythonExecutable (Join-Path $PSScriptRoot 'test_discovery.py')
if ($LASTEXITCODE -ne 0) { throw 'MT5 module discovery test failed' }

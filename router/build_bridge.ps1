param([string]$OutputDirectory = '')
$ErrorActionPreference = 'Stop'
$routerRoot = Split-Path -Parent $PSScriptRoot
$bridgeOutput = if ($OutputDirectory) { [System.IO.Path]::GetFullPath($OutputDirectory) } else { Join-Path $PSScriptRoot 'bridge\bin' }
New-Item -ItemType Directory -Force -Path $bridgeOutput | Out-Null
$sdkSource = Join-Path $routerRoot 'vendor\fxcapi\FXCAPI.dll'
$sdkTarget = Join-Path $bridgeOutput 'FXCAPI.dll'
Copy-Item -LiteralPath $sdkSource -Destination $sdkTarget -Force
$compiler = Join-Path $env:WINDIR 'Microsoft.NET\Framework64\v4.0.30319\csc.exe'
& $compiler /nologo /target:exe "/out:$bridgeOutput\RouterBridge.exe" /r:System.Web.Extensions.dll "/r:$sdkTarget" (Join-Path $PSScriptRoot 'bridge\Connection.cs')
if ($LASTEXITCODE -ne 0) { throw 'Bridge connector build failed' }
Write-Output 'Bridge SDK connector built. Server remains manually configurable.'

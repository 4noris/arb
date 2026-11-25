$ErrorActionPreference = 'Continue'
$project = $PSScriptRoot
Set-Location -LiteralPath $project
$python = Join-Path $project '.venv\Scripts\python.exe'
if (Test-Path -LiteralPath $python) {
    & $python -c 'import MT5Manager' 2>$null
    if ($LASTEXITCODE -ne 0) { $python = 'C:\Users\shaik\AppData\Local\Programs\Python\Python311\python.exe' }
} else { $python = 'C:\Users\shaik\AppData\Local\Programs\Python\Python311\python.exe' }
while ($true) {
    & $python -m uvicorn app:app --host 127.0.0.1 --port 8080
    Start-Sleep -Seconds 5
}

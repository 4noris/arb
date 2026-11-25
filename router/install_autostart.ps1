param([string]$PythonExecutable = '')
$ErrorActionPreference = 'Stop'
$serviceScript = Join-Path $PSScriptRoot 'service.py'
if (-not $PythonExecutable) { $PythonExecutable = (& python -c 'import sys; print(sys.executable)').Trim() }
$pythonWindowless = Join-Path (Split-Path -Parent $PythonExecutable) 'pythonw.exe'
if (-not (Test-Path -LiteralPath $pythonWindowless)) { throw 'pythonw.exe not found beside Python.' }
$currentAccount = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
try {
    $action = New-ScheduledTaskAction -Execute $pythonWindowless -Argument ('"' + $serviceScript + '"') -WorkingDirectory (Split-Path -Parent $PSScriptRoot)
    $trigger = New-ScheduledTaskTrigger -AtLogOn -User $currentAccount
    $principal = New-ScheduledTaskPrincipal -UserId $currentAccount -LogonType Interactive -RunLevel Limited
    $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable -ExecutionTimeLimit ([TimeSpan]::Zero) -MultipleInstances IgnoreNew -RestartCount 999 -RestartInterval (New-TimeSpan -Minutes 1)
    Register-ScheduledTask -TaskName 'HybridRoutingService' -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Description 'Hybrid router: current-user autostart and continuous health watchdog' -Force | Out-Null
    Write-Output 'Installed Windows sign-in task: HybridRoutingService. No execution time limit.'
} catch {
    # Same-user startup avoids storing an account password and preserves DPAPI access.
    $startupKey = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run'
    New-Item -Path $startupKey -Force | Out-Null
    Set-ItemProperty -Path $startupKey -Name 'HybridRoutingService' -Value ('"' + $pythonWindowless + '" "' + $serviceScript + '"')
    Write-Output 'Installed current-user Windows sign-in autostart: HybridRoutingService.'
}

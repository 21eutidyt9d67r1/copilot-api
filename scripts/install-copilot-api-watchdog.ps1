param(
  [string]$Root = "C:\Users\xlian\copilot-api",
  [string]$TaskName = "Copilot API Gateway"
)

$ErrorActionPreference = "Stop"
$watchdogPath = Join-Path $Root "scripts\copilot-api-watchdog.ps1"
$powerShellPath = (Get-Command pwsh.exe -ErrorAction Stop).Source
$userId = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name

if (-not (Test-Path $watchdogPath)) {
  throw "Watchdog script not found: $watchdogPath"
}

$action = New-ScheduledTaskAction `
  -Execute $powerShellPath `
  -Argument "-NoProfile -NonInteractive -WindowStyle Hidden -ExecutionPolicy Bypass -File `"$watchdogPath`"" `
  -WorkingDirectory $Root
$logonTrigger = New-ScheduledTaskTrigger -AtLogOn -User $userId
$rearmTrigger = New-ScheduledTaskTrigger `
  -Once `
  -At (Get-Date).AddMinutes(1) `
  -RepetitionInterval (New-TimeSpan -Minutes 1) `
  -RepetitionDuration (New-TimeSpan -Days 3650)
$principal = New-ScheduledTaskPrincipal `
  -UserId $userId `
  -LogonType Interactive `
  -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet `
  -AllowStartIfOnBatteries `
  -DontStopIfGoingOnBatteries `
  -StartWhenAvailable `
  -ExecutionTimeLimit ([TimeSpan]::Zero) `
  -MultipleInstances IgnoreNew `
  -RestartCount 999 `
  -RestartInterval (New-TimeSpan -Minutes 1)
# Task Scheduler priority 2 maps to AboveNormal.
$settings.Priority = 2

Register-ScheduledTask `
  -TaskName $TaskName `
  -Action $action `
  -Trigger @($logonTrigger, $rearmTrigger) `
  -Principal $principal `
  -Settings $settings `
  -Description "Health-monitored Copilot API gateway watchdog" `
  -Force | Out-Null

Start-ScheduledTask -TaskName $TaskName

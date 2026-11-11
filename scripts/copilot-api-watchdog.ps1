param(
  [string]$Root = "C:\Users\xlian\copilot-api",
  [string]$BunPath = "Q:\.tools\.npm-global\node_modules\bun\bin\bun.exe",
  [int]$Port = 4141
)

$ErrorActionPreference = "Stop"
# Keep the gateway responsive while normal-priority builds saturate the machine.
[System.Diagnostics.Process]::GetCurrentProcess().PriorityClass = [System.Diagnostics.ProcessPriorityClass]::AboveNormal
$entryPoint = Join-Path $Root "dist\main.js"
$stateDirectory = Join-Path $env:LOCALAPPDATA "copilot-api"
$watchdogLog = Join-Path $stateDirectory "watchdog.log"
$healthUrl = "http://127.0.0.1:$Port/"
$curlPath = "$env:SystemRoot\System32\curl.exe"
$env:COPILOT_FORCE_MODEL = "0"
$consecutiveFailures = 0
$lastFailureKind = $null
$lastHeartbeat = [DateTime]::MinValue

New-Item -ItemType Directory -Path $stateDirectory -Force | Out-Null

function Write-WatchdogLog {
  param([string]$Message)

  if ((Test-Path $watchdogLog) -and (Get-Item $watchdogLog).Length -ge 10MB) {
    Move-Item -Path $watchdogLog -Destination "$watchdogLog.1" -Force
  }
  Add-Content -Path $watchdogLog -Value "$(Get-Date -Format o) $Message"
}

function Start-Gateway {
  if (-not (Test-Path $entryPoint)) {
    throw "Gateway entry point not found: $entryPoint"
  }
  if (-not (Test-Path $BunPath)) {
    throw "Bun executable not found: $BunPath"
  }

  foreach ($name in @("gateway-stdout.log", "gateway-stderr.log")) {
    $logPath = Join-Path $stateDirectory $name
    if (Test-Path -LiteralPath $logPath) {
      Move-Item -LiteralPath $logPath -Destination "$logPath.1" -Force
    }
  }

  $process = Start-Process `
    -FilePath $BunPath `
    -ArgumentList @($entryPoint, "start", "--port", $Port) `
    -WorkingDirectory $Root `
    -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $stateDirectory "gateway-stdout.log") `
    -RedirectStandardError (Join-Path $stateDirectory "gateway-stderr.log") `
    -PassThru
  $process.PriorityClass = [System.Diagnostics.ProcessPriorityClass]::AboveNormal
  Write-WatchdogLog "Started gateway PID $($process.Id)"
  return $process
}

function Find-Gateway {
  $gatewayProcess = Get-CimInstance Win32_Process | Where-Object {
    $_.ExecutablePath -eq $BunPath -and
    $_.CommandLine -like "*$entryPoint*" -and
    $_.CommandLine -match "(?:--port\s+|--port=)$Port(?:\s|$)"
  } | Select-Object -First 1

  if ($null -eq $gatewayProcess) {
    return $null
  }

  try {
    return [System.Diagnostics.Process]::GetProcessById($gatewayProcess.ProcessId)
  } catch {
    return $null
  }
}

function Test-GatewayHealth {
  $listenerPresent = $null -ne (
    Get-NetTCPConnection `
      -State Listen `
      -LocalPort $Port `
      -ErrorAction SilentlyContinue |
      Select-Object -First 1
  )

  $curlDetails = & $curlPath `
    --silent `
    --show-error `
    --fail `
    --connect-timeout 2 `
    --max-time 5 `
    --output NUL `
    --write-out "http=%{http_code} connect=%{time_connect}s firstByte=%{time_starttransfer}s total=%{time_total}s" `
    $healthUrl
  $curlExitCode = $LASTEXITCODE
  return [PSCustomObject]@{
    CurlExitCode = $curlExitCode
    Details = $curlDetails -join " "
    Http = $curlExitCode -eq 0
    Listener = $listenerPresent
  }
}

function Write-GatewaySnapshot {
  param([System.Diagnostics.Process]$Process)

  $Process.Refresh()
  if ($Process.HasExited) {
    Write-WatchdogLog "Gateway snapshot: PID $($Process.Id) already exited"
    return
  }

  $connections = @(
    Get-NetTCPConnection -OwningProcess $Process.Id -ErrorAction SilentlyContinue
  )
  $states = ($connections | Group-Object State | ForEach-Object {
    "$($_.Name)=$($_.Count)"
  }) -join ","
  Write-WatchdogLog (
    "Gateway snapshot: PID=$($Process.Id) Priority=$($Process.PriorityClass) CPUSeconds=$($Process.TotalProcessorTime.TotalSeconds)" +
    " WorkingSetBytes=$($Process.WorkingSet64) PrivateBytes=$($Process.PrivateMemorySize64)" +
    " Handles=$($Process.HandleCount) Threads=$($Process.Threads.Count) TCP=[$states]"
  )
}

function Stop-Gateway {
  param(
    [System.Diagnostics.Process]$Process,
    [string]$Reason
  )

  Write-WatchdogLog "Stopping gateway PID $($Process.Id): $Reason"
  Stop-Process -Id $Process.Id -Force -ErrorAction SilentlyContinue
  $Process.WaitForExit(10000) | Out-Null
}

trap {
  Add-Content -Path $watchdogLog -Value "$(Get-Date -Format o) Fatal watchdog error: $($_.Exception.Message)"
  exit 1
}

Write-WatchdogLog "Watchdog started"
$gateway = Find-Gateway
if ($null -ne $gateway) {
  $gateway.PriorityClass = [System.Diagnostics.ProcessPriorityClass]::AboveNormal
  Write-WatchdogLog "Adopted existing gateway PID $($gateway.Id)"
}

while ($true) {
  try {
    if (((Get-Date) - $lastHeartbeat).TotalSeconds -ge 60) {
      Write-WatchdogLog "Watchdog heartbeat"
      $lastHeartbeat = Get-Date
    }

    if ($null -eq $gateway -or $gateway.HasExited) {
      if ($null -ne $gateway) {
        Write-WatchdogLog "Gateway PID $($gateway.Id) exited with code $($gateway.ExitCode)"
      }
      Start-Sleep -Seconds 3
      $gateway = Start-Gateway
      $consecutiveFailures = 0
      $lastFailureKind = $null
      Start-Sleep -Seconds 120
    }

    $health = Test-GatewayHealth
    if ($health.Http) {
      $consecutiveFailures = 0
      $lastFailureKind = $null
    } else {
      $failureKind =
        if (-not $health.Listener) { "TCP unavailable" }
        elseif ($health.CurlExitCode -eq 7) { "TCP saturated" }
        else { "HTTP busy" }
      if ($failureKind -ne $lastFailureKind) {
        $consecutiveFailures = 0
      }
      $consecutiveFailures += 1
      $lastFailureKind = $failureKind
      $failureLimit = if ($failureKind -eq "TCP unavailable") { 2 } else { 4 }
      Write-WatchdogLog "Health check failed: $failureKind ($consecutiveFailures/$failureLimit) curl=$($health.CurlExitCode) $($health.Details)"
      if ($consecutiveFailures -eq 1 -or $consecutiveFailures -ge $failureLimit) {
        try {
          Write-GatewaySnapshot -Process $gateway
        } catch {
          Write-WatchdogLog "Failed to capture gateway snapshot: $($_.Exception.Message)"
        }
      }
      if ($consecutiveFailures -ge $failureLimit) {
        Stop-Gateway -Process $gateway -Reason "$failureLimit consecutive $failureKind health check failures"
        $gateway = $null
        $consecutiveFailures = 0
        $lastFailureKind = $null
      }
    }
  } catch {
    Write-WatchdogLog "Watchdog loop error: $($_.Exception.Message)"
    if ($null -ne $gateway -and -not $gateway.HasExited) {
      Stop-Gateway -Process $gateway -Reason "watchdog loop error"
    }
    $gateway = $null
    $consecutiveFailures = 0
    $lastFailureKind = $null
    Start-Sleep -Seconds 10
  }

  Start-Sleep -Seconds 10
}

# FIREWATCH 360 - start backend and frontend in separate PowerShell windows.
# Waits for backend health before launching the UI. Never kills processes.
[CmdletBinding()]
param(
    [int]$BackendPort = 0,
    [int]$FrontendPort = 8899
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$backendScript = Join-Path $PSScriptRoot 'start-backend.ps1'
$frontendScript = Join-Path $PSScriptRoot 'start-frontend.ps1'
if ($BackendPort -le 0) {
    $BackendPort = if ($env:FIREWATCH_BACKEND_PORT) { [int]$env:FIREWATCH_BACKEND_PORT } else { 8901 }
}

foreach ($script in @($backendScript, $frontendScript)) {
    if (-not (Test-Path -LiteralPath $script)) {
        Write-Host "ERROR: missing $script" -ForegroundColor Red
        exit 1
    }
}

function Start-InNewWindow([string]$ScriptPath, [string[]]$Arguments) {
    $argumentList = @('-NoExit', '-ExecutionPolicy', 'Bypass', '-File', $ScriptPath) + $Arguments
    return Start-Process -FilePath 'powershell.exe' -ArgumentList $argumentList -WorkingDirectory $projectRoot -PassThru
}

Write-Host ''
Write-Host 'FIREWATCH 360 - combined development startup' -ForegroundColor Cyan
Write-Host "Backend  : http://127.0.0.1:$BackendPort"
Write-Host "Frontend : http://localhost:$FrontendPort"
Write-Host ''

$backendProcess = Start-InNewWindow $backendScript @('-Port', "$BackendPort")
Write-Host "Backend launcher started (PID $($backendProcess.Id)). Waiting for health..."

$healthy = $false
for ($attempt = 1; $attempt -le 40; $attempt++) {
    Start-Sleep -Seconds 1
    try {
        $health = Invoke-RestMethod -Uri "http://127.0.0.1:$BackendPort/api/health" -TimeoutSec 2
        if ($health.status -eq 'healthy') { $healthy = $true; break }
    } catch { }
}

if (-not $healthy) {
    Write-Host 'Backend did not become healthy within 40 seconds.' -ForegroundColor Red
    Write-Host 'Inspect the backend window for the exact error (port owner, WinError 10013 or missing key).'
    Write-Host 'The frontend was not started.'
    exit 1
}

Write-Host 'Backend healthy.' -ForegroundColor Green
$frontendProcess = Start-InNewWindow $frontendScript @('-BackendPort', "$BackendPort", '-Port', "$FrontendPort")
Write-Host "Frontend launcher started (PID $($frontendProcess.Id))."
Start-Sleep -Seconds 2

Write-Host ''
Write-Host 'Open:' -ForegroundColor Green
Write-Host "  UI      http://localhost:$FrontendPort/"
Write-Host "  Docs    http://127.0.0.1:$BackendPort/docs"
Write-Host "  Health  http://127.0.0.1:$BackendPort/api/health"
Write-Host ''
Write-Host 'Close each window to stop that service. No process was terminated automatically.'

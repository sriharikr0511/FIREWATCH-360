# FIREWATCH 360 - start the FastAPI backend from the correct directory.
#
# Never terminates an existing process. If the port is occupied it reports the
# owning PID and stops, so the operator decides what to do.
[CmdletBinding()]
param(
    [int]$Port = 0,
    [switch]$NoReload
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$backendDir = Join-Path $projectRoot 'backend'
$python = Join-Path $backendDir '.venv\Scripts\python.exe'
$appFile = Join-Path $backendDir 'app\main.py'

if ($Port -le 0) {
    $Port = if ($env:FIREWATCH_BACKEND_PORT) { [int]$env:FIREWATCH_BACKEND_PORT } else { 8901 }
}
$apiBase = "http://127.0.0.1:$Port/api/v1"

Write-Host ''
Write-Host 'FIREWATCH 360 - backend' -ForegroundColor Cyan
Write-Host "Project : $projectRoot"
Write-Host "Port    : $Port"
Write-Host ''

if (-not (Test-Path -LiteralPath $appFile)) {
    Write-Host "ERROR: Expected $appFile." -ForegroundColor Red
    Write-Host 'Run this script from the repository scripts folder; the backend must contain app\main.py.'
    exit 1
}
if (-not (Test-Path -LiteralPath $python)) {
    Write-Host "ERROR: Virtual environment not found at $python" -ForegroundColor Red
    Write-Host 'Create it once from the backend directory:'
    Write-Host '  python -m venv .venv'
    Write-Host '  .\.venv\Scripts\python.exe -m pip install -r requirements.txt'
    exit 1
}
if (-not (Test-Path -LiteralPath (Join-Path $backendDir '.env'))) {
    Write-Host 'NOTE: backend\.env is missing. Copy backend\.env.example and configure FIRMS_MAP_KEY.' -ForegroundColor Yellow
}

function Get-PortListener([int]$LocalPort) {
    if (Get-Command Get-NetTCPConnection -ErrorAction SilentlyContinue) {
        $connection = Get-NetTCPConnection -LocalPort $LocalPort -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($connection) { return $connection }
    }
    # Some Windows network stacks (notably with WSL/Hyper-V) do not expose the
    # listener through the CIM cmdlet. Always fall back to netstat rather than
    # assuming the port is free and attempting a duplicate bind.
    $line = netstat -ano | Select-String -Pattern 'LISTENING' | Select-String -Pattern "[:.]$LocalPort\s" | Select-Object -First 1
    if ($line) {
        $parts = ($line.ToString() -split '\s+') | Where-Object { $_ }
        return [pscustomobject]@{ OwningProcess = [int]$parts[-1]; LocalPort = $LocalPort }
    }
    return $null
}

function Test-PortBindable([int]$LocalPort) {
    $probe = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, $LocalPort)
    try { $probe.Start(); return $true } catch { return $false } finally { try { $probe.Stop() } catch { } }
}

# HTTP health first: some Windows/WSL network stacks hide listening sockets from
# both Get-NetTCPConnection and netstat even though the service is reachable.
$preHealth = $null
try { $preHealth = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/api/health" -TimeoutSec 3 } catch { $preHealth = $null }
if ($preHealth -and $preHealth.status -eq 'healthy') {
    Write-Host "FIREWATCH backend is already healthy on port $Port." -ForegroundColor Green
    Write-Host "API docs : http://127.0.0.1:$Port/docs"
    Write-Host "Health   : http://127.0.0.1:$Port/api/health"
    Write-Host "CORS/API : $apiBase"
    exit 0
}

$listener = Get-PortListener $Port
if ($listener) {
    $ownerId = [int]$listener.OwningProcess
    $owner = Get-Process -Id $ownerId -ErrorAction SilentlyContinue
    $health = $null
    try { $health = Invoke-RestMethod -Uri "http://127.0.0.1:$Port/api/health" -TimeoutSec 3 } catch { $health = $null }

    if ($health -and $health.status -eq 'healthy') {
        Write-Host "FIREWATCH backend is already healthy on port $Port (PID $ownerId)." -ForegroundColor Green
        Write-Host "API docs : http://127.0.0.1:$Port/docs"
        Write-Host "Health   : http://127.0.0.1:$Port/api/health"
        Write-Host "CORS/API : $apiBase"
        exit 0
    }

    Write-Host "ERROR: Port $Port is already in use by PID $ownerId ($($owner.ProcessName))." -ForegroundColor Red
    Write-Host 'It is not a healthy FIREWATCH backend, or it does not answer on this port.'
    Write-Host 'This script will NOT stop it. Verify ownership first:'
    Write-Host "  Get-Process -Id $ownerId | Select-Object Id,ProcessName,Path"
    Write-Host "  Stop-Process -Id $ownerId    # only after you confirm it is safe"
    Write-Host ''
    Write-Host 'WinError 10013 (socket access forbidden) is different from an occupied port:'
    Write-Host '  netsh interface ipv4 show excludedportrange protocol=tcp'
    Write-Host 'If the port falls in an excluded range, choose another port, e.g.:'
    Write-Host '  .\scripts\start-backend.ps1 -Port 8902'
    Write-Host 'Then start the frontend with a matching API base:'
    Write-Host '  .\scripts\start-frontend.ps1 -BackendPort 8902'
    exit 1
}

# Independent of listener visibility, prove the socket can be bound before
# launching uvicorn. This avoids a duplicate process and a raw bind traceback.
if (-not (Test-PortBindable $Port)) {
    Write-Host "ERROR: port $Port cannot be bound and its owner is not visible to netstat." -ForegroundColor Red
    Write-Host 'Another service is using it. Inspect with:'
    Write-Host "  netstat -ano | findstr :$Port"
    Write-Host 'Choose another port and matching frontend port, or stop the verified owner manually.'
    exit 1
}

# Keep the documented frontend API base in sync with this backend port for the
# lifetime of this shell. The scripts never rewrite .env or .env.local.
$env:VITE_API_BASE_URL = $apiBase
$env:FIREWATCH_BACKEND_PORT = "$Port"

$envFile = Join-Path $projectRoot '.env.local'
if (Test-Path -LiteralPath $envFile) {
    $configured = Get-Content -LiteralPath $envFile | Where-Object { $_ -match '^\s*VITE_API_BASE_URL\s*=' } | Select-Object -First 1
    if ($configured -and $configured -notmatch [regex]::Escape(":$Port/api/v1")) {
        Write-Host "NOTE: .env.local sets $($configured.Trim())" -ForegroundColor Yellow
        Write-Host "      This shell exports $apiBase; update .env.local if the frontend is started elsewhere."
    }
}

Write-Host 'Starting uvicorn from the backend directory (app.main is importable only there).' -ForegroundColor Green
Write-Host "  Docs   : http://127.0.0.1:$Port/docs"
Write-Host "  Health : http://127.0.0.1:$Port/api/health"
Write-Host ''

$uvicornArgs = @('-m', 'uvicorn', 'app.main:app', '--host', '127.0.0.1', '--port', "$Port")
if (-not $NoReload) { $uvicornArgs += '--reload' }

Push-Location $backendDir
try {
    & $python @uvicornArgs
    $code = $LASTEXITCODE
} finally {
    Pop-Location
}

if ($code -ne 0) {
    Write-Host ''
    Write-Host "Backend exited with code $code." -ForegroundColor Red
    Write-Host 'If the output contains WinError 10013, the socket is forbidden by Windows:'
    Write-Host '  - check excluded port ranges: netsh interface ipv4 show excludedportrange protocol=tcp'
    Write-Host '  - choose another -Port and matching frontend -BackendPort'
    Write-Host 'If it contains ModuleNotFoundError: No module named ''app'', do not run uvicorn'
    Write-Host 'from the project root; this script always runs from backend\.'
}
exit $code

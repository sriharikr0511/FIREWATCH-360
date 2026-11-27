# FIREWATCH 360 - start the Vite frontend.
# Never terminates an existing process; reports the owning PID instead.
[CmdletBinding()]
param(
    [int]$BackendPort = 0,
    [int]$Port = 8899
)

$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
$packageFile = Join-Path $projectRoot 'package.json'

if ($BackendPort -le 0) {
    $BackendPort = if ($env:FIREWATCH_BACKEND_PORT) { [int]$env:FIREWATCH_BACKEND_PORT } else { 8901 }
}
$apiBase = "http://127.0.0.1:$BackendPort/api/v1"

Write-Host ''
Write-Host 'FIREWATCH 360 - frontend' -ForegroundColor Cyan
Write-Host "Project     : $projectRoot"
Write-Host "Frontend    : http://localhost:$Port"
Write-Host "Backend API : $apiBase"
Write-Host ''

if (-not (Test-Path -LiteralPath $packageFile)) {
    Write-Host "ERROR: package.json not found at $projectRoot." -ForegroundColor Red
    exit 1
}
if (-not (Get-Command npm -ErrorAction SilentlyContinue)) {
    Write-Host 'ERROR: npm is not on PATH. Install Node.js 20.19+ or 22.12+.' -ForegroundColor Red
    exit 1
}
if (-not (Test-Path -LiteralPath (Join-Path $projectRoot 'node_modules'))) {
    Write-Host 'Installing frontend dependencies (node_modules is missing)...' -ForegroundColor Yellow
    Push-Location $projectRoot
    try { & npm install; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE } } finally { Pop-Location }
}

$health = $null
try { $health = Invoke-RestMethod -Uri "http://127.0.0.1:$BackendPort/api/health" -TimeoutSec 3 } catch { $health = $null }
if (-not $health) {
    Write-Host "WARNING: no healthy backend on port $BackendPort. The UI will show its demo/offline state." -ForegroundColor Yellow
    Write-Host "         Start it with: .\scripts\start-backend.ps1 -Port $BackendPort"
}

function Test-PortBusy([int]$LocalPort) {
    if (Get-Command Get-NetTCPConnection -ErrorAction SilentlyContinue) {
        $connection = Get-NetTCPConnection -LocalPort $LocalPort -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($connection) { return $connection }
    }
    # Fall back to netstat when the CIM cmdlet cannot see the listener.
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

# HTTP first: the UI may be reachable even when the listener is invisible to
# netstat/Get-NetTCPConnection in this Windows network stack.
$alreadyResponding = $false
try { $alreadyResponding = (Invoke-WebRequest -Uri "http://127.0.0.1:$Port" -TimeoutSec 3 -UseBasicParsing).StatusCode -eq 200 } catch { $alreadyResponding = $false }
if ($alreadyResponding) {
    Write-Host "A frontend already responds on http://127.0.0.1:$Port." -ForegroundColor Green
    exit 0
}

$busy = Test-PortBusy $Port
if ($busy) {
    $ownerId = if ($busy.OwningProcess) { [int]$busy.OwningProcess } else { 0 }
    $responds = $false
    try { $responds = (Invoke-WebRequest -Uri "http://127.0.0.1:$Port" -TimeoutSec 3 -UseBasicParsing).StatusCode -eq 200 } catch { $responds = $false }
    if ($responds) {
        Write-Host "A frontend already responds on http://localhost:$Port." -ForegroundColor Green
        if ($ownerId) { Write-Host "Owning PID: $ownerId" }
        exit 0
    }
    Write-Host "ERROR: port $Port is in use and is not responding as the FIREWATCH frontend." -ForegroundColor Red
    if ($ownerId) {
        Write-Host "Owning PID: $ownerId. Verify before stopping it:"
        Write-Host "  Get-Process -Id $ownerId | Select-Object Id,ProcessName,Path"
        Write-Host "  Stop-Process -Id $ownerId"
    } else {
        Write-Host "Run: netstat -ano | findstr :$Port"
    }
    exit 1
}

if (-not (Test-PortBindable $Port)) {
    Write-Host "ERROR: port $Port is in use, but its owner is not visible to netstat." -ForegroundColor Red
    Write-Host "Run: netstat -ano | findstr :$Port"
    Write-Host 'Choose another frontend port only after checking that no FIREWATCH UI is already running.'
    exit 1
}

$env:VITE_API_BASE_URL = $apiBase
$env:FIREWATCH_BACKEND_PORT = "$BackendPort"

Push-Location $projectRoot
try {
    & npm run dev
    $code = $LASTEXITCODE
} finally {
    Pop-Location
}
exit $code

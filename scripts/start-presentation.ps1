# Start everything for a live demonstration: WSL (Hadoop services), backend, UI.
# Run from the project folder:  .\scripts\start-presentation.ps1
$ErrorActionPreference = 'Stop'

Write-Host 'Starting WSL and the Hadoop services (up to 3 minutes after a restart)...' -ForegroundColor Cyan
$check = 'source /etc/profile.d/firewatch-bigdata.sh; for i in $(seq 1 60); do ' +
         'hdfs dfsadmin -safemode get 2>/dev/null | grep -q OFF && yarn node -list 2>/dev/null | grep -q RUNNING && exit 0; ' +
         'sleep 3; done; exit 1'
wsl.exe --exec bash -c $check
if ($LASTEXITCODE -ne 0) {
    Write-Host 'Hadoop is not ready. Run: wsl --shutdown   and then this script again.' -ForegroundColor Red
    exit 1
}
Write-Host 'Hadoop is ready.' -ForegroundColor Green

& (Join-Path $PSScriptRoot 'start-firewatch.ps1')
Start-Process 'http://localhost:8899/'

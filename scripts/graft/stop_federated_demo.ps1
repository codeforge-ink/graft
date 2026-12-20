$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

$pgStop = Join-Path $repoRoot ".local_pg\stop_demo_pg.ps1"
if (Test-Path $pgStop) {
    & $pgStop
}

$mysqlPidFile = Join-Path $repoRoot "demo_mysql\mysql.pid"
if (Test-Path $mysqlPidFile) {
    $pidVal = (Get-Content $mysqlPidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
    if ($pidVal) {
        Stop-Process -Id ([int]$pidVal) -Force -ErrorAction SilentlyContinue
        Write-Host "Stopped MySQL demo server (PID $pidVal)"
    }
    Remove-Item -Force $mysqlPidFile -ErrorAction SilentlyContinue
}

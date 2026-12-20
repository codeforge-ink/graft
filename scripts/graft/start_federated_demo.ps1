param(
    [int]$PgPort = 5432,
    [int]$MysqlPort = 3307,
    [switch]$Reset
)

$ErrorActionPreference = "Stop"
$repoRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

# 1. Start PostgreSQL 17.5 and seed crm.customers
$pgStart = Join-Path $repoRoot ".local_pg\start_demo_pg.ps1"
$psql = Join-Path $repoRoot ".local_pg\pgsql\bin\psql.exe"
if (-not (Test-Path $pgStart)) {
    throw "PostgreSQL helper script not found at $pgStart"
}
if ($Reset) {
    & $pgStart -Port $PgPort -Reset
} else {
    & $pgStart -Port $PgPort
}

$env:PGPASSWORD = "graft"
& $psql -h 127.0.0.1 -p $PgPort -U postgres -d postgres -v ON_ERROR_STOP=1 -c "ALTER USER postgres WITH PASSWORD 'graft';" | Out-Null
$dbExists = (& $psql -h 127.0.0.1 -p $PgPort -U postgres -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname = 'demo';").Trim()
if ($dbExists -ne "1") {
    Write-Host "Creating PostgreSQL database 'demo' ..."
    & $psql -h 127.0.0.1 -p $PgPort -U postgres -d postgres -v ON_ERROR_STOP=1 -c "CREATE DATABASE demo;" | Out-Null
}

$pgSeedSql = @"
CREATE SCHEMA IF NOT EXISTS crm;
CREATE TABLE IF NOT EXISTS crm.customers (
    customer_id INTEGER PRIMARY KEY,
    customer_name VARCHAR(64) NOT NULL,
    tier VARCHAR(32) NOT NULL,
    city VARCHAR(64) NOT NULL,
    credit_limit DOUBLE PRECISION NOT NULL
);
"@
$pgSeedSql | & $psql -h 127.0.0.1 -p $PgPort -U postgres -d demo -v ON_ERROR_STOP=1 | Out-Null

$custCount = (& $psql -h 127.0.0.1 -p $PgPort -U postgres -d demo -tAc "SELECT count(*) FROM crm.customers;").Trim()
if ($Reset -or $custCount -eq "0") {
    $insertCustomers = @"
TRUNCATE TABLE crm.customers;
INSERT INTO crm.customers (customer_id, customer_name, tier, city, credit_limit) VALUES
    (1, 'Alice', 'vip',        'Shanghai',  50000.0),
    (2, 'Bob',   'enterprise', 'Beijing',  120000.0),
    (3, 'Carol', 'starter',    'Shenzhen',  10000.0),
    (4, 'Dave',  'pro',        'Hangzhou',  35000.0),
    (5, 'Eve',   'enterprise', 'Singapore', 95000.0),
    (6, 'Frank', 'vip',        'Tokyo',     80000.0);
"@
    $insertCustomers | & $psql -h 127.0.0.1 -p $PgPort -U postgres -d demo -v ON_ERROR_STOP=1 | Out-Null
    Write-Host "Seeded PostgreSQL table crm.customers (6 rows)"
}

# 2. Start MySQL 8.0 demo server (SQLite-backed)
$mysqlDir = Join-Path $repoRoot "demo_mysql"
New-Item -ItemType Directory -Force -Path $mysqlDir | Out-Null
$mysqlPidFile = Join-Path $mysqlDir "mysql.pid"
$mysqlLog = Join-Path $mysqlDir "mysql.log"
$mysqlDb = Join-Path $mysqlDir "inventory.sqlite"
$mysqlScript = Join-Path $PSScriptRoot "demo_mysql_server.py"

function Test-TcpPort([string]$TargetHost, [int]$TargetPort) {
    try {
        $client = New-Object System.Net.Sockets.TcpClient
        $iar = $client.BeginConnect($TargetHost, $TargetPort, $null, $null)
        $ok = $iar.AsyncWaitHandle.WaitOne(300, $false)
        if ($ok -and $client.Connected) {
            $client.EndConnect($iar)
            $client.Close()
            return $true
        }
        $client.Close()
    } catch {
    }
    return $false
}

if ($Reset -and (Test-Path $mysqlPidFile)) {
    $oldPid = (Get-Content $mysqlPidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
    if ($oldPid) {
        Stop-Process -Id ([int]$oldPid) -Force -ErrorAction SilentlyContinue
        Start-Sleep -Milliseconds 300
    }
    Remove-Item -Force $mysqlPidFile -ErrorAction SilentlyContinue
}

if (-not (Test-TcpPort "127.0.0.1" $MysqlPort)) {
    $pyArgs = @($mysqlScript, "--port", "$MysqlPort", "--db", $mysqlDb)
    if ($Reset) {
        $pyArgs += "--reset"
    }
    $proc = Start-Process -FilePath "python" -ArgumentList $pyArgs -RedirectStandardOutput $mysqlLog -RedirectStandardError (Join-Path $mysqlDir "mysql.err.log") -PassThru -WindowStyle Hidden
    Set-Content -Path $mysqlPidFile -Value $proc.Id
    $ready = $false
    for ($i = 0; $i -lt 30; $i++) {
        if (Test-TcpPort "127.0.0.1" $MysqlPort) {
            $ready = $true
            break
        }
        Start-Sleep -Milliseconds 150
    }
    if (-not $ready) {
        throw "MySQL demo server failed to listen on 127.0.0.1:$MysqlPort; check $mysqlLog"
    }
    Write-Host "Started MySQL 8.0 demo server (PID $($proc.Id)) on 127.0.0.1:$MysqlPort"
} else {
    Write-Host "MySQL 8.0 demo server is already listening on 127.0.0.1:$MysqlPort"
}

# 3. Verify Iceberg demo warehouse
$icebergDir = Join-Path $repoRoot "demo_iceberg"
if (-not (Test-Path (Join-Path $icebergDir "retail\products\metadata"))) {
    throw "Iceberg demo warehouse not found at $icebergDir"
}

Write-Host ""
Write-Host "=== Federated 3-Engine Environment Ready ==="
Write-Host "  PostgreSQL 17.5 : postgres://postgres:graft@127.0.0.1:$PgPort/demo?schema=crm   (table: customers)"
Write-Host "  MySQL 8.0       : mysql://root:graft@127.0.0.1:$MysqlPort/inventory             (tables: warehouses, shipments)"
Write-Host "  Apache Iceberg  : iceberg://c:/code/duckdb/demo_iceberg?schema=retail           (tables: products, orders)"

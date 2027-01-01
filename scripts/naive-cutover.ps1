#Requires -Version 5.1
$ErrorActionPreference = "Stop"

$RootDir = Split-Path -Parent $PSScriptRoot
$LogDir  = Join-Path $RootDir "scripts\logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

$Invariant = [System.Globalization.CultureInfo]::InvariantCulture
$Processes = @()

function Write-Section($Title) {
    Write-Host ""
    Write-Host "================================================================" -ForegroundColor Cyan
    Write-Host " $Title" -ForegroundColor Cyan
    Write-Host "================================================================" -ForegroundColor Cyan
}

function Assert-PortsFree($Ports) {
    foreach ($port in $Ports) {
        $listener = Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($null -ne $listener) {
            throw "Port $port is already in use by PID=$($listener.OwningProcess). Stop running Java services first, then re-run."
        }
    }
}

function Wait-ForPortClosed($Port, $TimeoutSeconds = 10) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $listener = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($null -eq $listener) {
            return
        }
        Start-Sleep -Milliseconds 250
    }
    throw "Port $Port is still listening after stopping its process."
}

function Format-Usd([decimal]$Amount) {
    return "`$" + $Amount.ToString("N4", $Invariant)
}

function Format-SignedUsd([decimal]$Amount) {
    if ($Amount -ge 0) {
        return "+`$" + $Amount.ToString("N4", $Invariant)
    }
    return "-`$" + ([math]::Abs($Amount)).ToString("N4", $Invariant)
}

function Wait-ForHealth($Name, $Url, $Proc, $TimeoutSeconds = 40) {
    $deadline = (Get-Date).AddSeconds($TimeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        if ($Proc.HasExited) {
            throw "$Name (PID=$($Proc.Id)) exited early with code $($Proc.ExitCode). Check $LogDir\$Name.out.log"
        }
        try {
            $resp = Invoke-RestMethod -Uri $Url -TimeoutSec 2
            if ($resp.status -eq "UP") {
                Write-Host "  [READY] $Name ($Url)" -ForegroundColor Green
                return
            }
        } catch {
            Start-Sleep -Milliseconds 500
        }
    }
    throw "$Name did not become healthy at $Url within ${TimeoutSeconds}s. Check logs in $LogDir"
}

function Start-ServiceJar($Name, $JarPath, $ExtraEnv = @{}) {
    if (-not (Test-Path $JarPath)) {
        throw "Missing JAR: $JarPath. Run '.\mvnw.cmd clean package -DskipTests' first."
    }

    $stdout = Join-Path $LogDir "$Name.out.log"
    $stderr = Join-Path $LogDir "$Name.err.log"

    $savedEnv = @{}
    foreach ($key in $ExtraEnv.Keys) {
        $savedEnv[$key] = [Environment]::GetEnvironmentVariable($key, "Process")
        [Environment]::SetEnvironmentVariable($key, $ExtraEnv[$key], "Process")
    }

    try {
        $proc = Start-Process -FilePath "java" `
            -ArgumentList @("-jar", $JarPath) `
            -WorkingDirectory $RootDir `
            -RedirectStandardOutput $stdout `
            -RedirectStandardError $stderr `
            -PassThru `
            -WindowStyle Hidden
        $script:Processes += $proc
        Write-Host "  [START] $Name (PID=$($proc.Id))" -ForegroundColor Gray
        return $proc
    } finally {
        foreach ($key in $ExtraEnv.Keys) {
            [Environment]::SetEnvironmentVariable($key, $savedEnv[$key], "Process")
        }
    }
}

function Stop-TrackedProcess($Proc, $Name) {
    if ($null -eq $Proc) { return }
    $prev = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        # /T kills the entire process tree (both Oracle javapath shim and real child JVM)
        cmd /c "taskkill /PID $($Proc.Id) /T /F >nul 2>&1"
        if (-not $Proc.HasExited) {
            $Proc.WaitForExit(5000) | Out-Null
        }
        Write-Host "  [STOP]  $Name (PID tree $($Proc.Id))" -ForegroundColor DarkYellow
    } finally {
        $ErrorActionPreference = $prev
    }
}

function Sample-ServingApi([ref]$TotalChecks, [ref]$OkChecks, [ref]$ErrorChecks, $Count = 15) {
    for ($i = 1; $i -le $Count; $i++) {
        $userId = "user-{0:D3}" -f (($i % 20) + 1)
        $TotalChecks.Value++
        try {
            $resp = Invoke-WebRequest -Uri "http://localhost:8082/api/users/$userId/spend" -UseBasicParsing -TimeoutSec 2
            if ($resp.StatusCode -eq 200) {
                $OkChecks.Value++
            } else {
                $ErrorChecks.Value++
            }
        } catch {
            $status = $_.Exception.Response.StatusCode.value__
            if ($status -ge 500 -or $null -eq $status) {
                $ErrorChecks.Value++
            }
        }
        Start-Sleep -Milliseconds 150
    }
}

try {
    Write-Section "PREFLIGHT: Verify Service Ports (8081-8084) Are Free"
    Assert-PortsFree @(8081, 8082, 8083, 8084)
    Write-Host "  [OK] Ports 8081-8084 are free" -ForegroundColor Green

    Write-Section "STEP 1: Reset Postgres, Redis, and Kafka to a Clean Baseline"

    docker compose exec -T postgres psql -U shadowshift -d shadowshift -c `
        "TRUNCATE TABLE user_spend_serving, v1_processed_events, v2_shadow_state;" | Out-Null
    Write-Host "  [OK] PostgreSQL tables truncated"

    docker compose exec -T redis redis-cli FLUSHALL | Out-Null
    Write-Host "  [OK] Redis state cleared"

    $ErrorActionPreference = "Continue"
    docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --delete --group group-v1 2>$null | Out-Null
    docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --delete --group group-v2 2>$null | Out-Null
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --delete --topic order-events 2>$null | Out-Null
    Start-Sleep -Seconds 3
    $ErrorActionPreference = "Stop"

    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic order-events --partitions 6 --replication-factor 1 | Out-Null
    Write-Host "  [OK] Kafka topic 'order-events' recreated (6 partitions)"

    Write-Section "STEP 2: Run Steady-State Production (Producer + Serving API + Pipeline V1)"

    $servingProc  = Start-ServiceJar "serving-api"    (Join-Path $RootDir "serving-api\target\serving-api-0.1.0-SNAPSHOT.jar")
    $v1Proc       = Start-ServiceJar "pipeline-v1"    (Join-Path $RootDir "pipeline-v1\target\pipeline-v1-0.1.0-SNAPSHOT.jar")
    $producerProc = Start-ServiceJar "event-producer" (Join-Path $RootDir "event-producer\target\event-producer-0.1.0-SNAPSHOT.jar") @{
        "PRODUCER_RATE_PER_SECOND" = "60"
    }

    Wait-ForHealth "serving-api"    "http://localhost:8082/actuator/health" $servingProc
    Wait-ForHealth "pipeline-v1"    "http://localhost:8083/actuator/health" $v1Proc
    Wait-ForHealth "event-producer" "http://localhost:8081/actuator/health" $producerProc

    Write-Host "  Waiting for Pipeline V1 to receive partitions and populate all 100 users..."
    $v1WarmDeadline = (Get-Date).AddSeconds(45)
    do {
        Start-Sleep -Seconds 1
        $v1Summary = Invoke-RestMethod "http://localhost:8082/api/serving/summary"
    } while (($v1Summary.totalUsers -lt 100 -or $v1Summary.totalOrders -lt 400) -and (Get-Date) -lt $v1WarmDeadline)

    if ($v1Summary.totalUsers -lt 100) {
        throw "Pipeline V1 did not populate all 100 users within 45s (users=$($v1Summary.totalUsers))."
    }

    $apiTotal  = 0
    $apiOk     = 0
    $apiErrors = 0
    Sample-ServingApi ([ref]$apiTotal) ([ref]$apiOk) ([ref]$apiErrors) 15

    $v1Summary = Invoke-RestMethod "http://localhost:8082/api/serving/summary"
    Write-Host ("  Pre-cutover Serving Summary: users={0}, orders={1}, spend={2}" -f `
        $v1Summary.totalUsers, $v1Summary.totalOrders, (Format-Usd ([decimal]$v1Summary.aggregateSpend))) -ForegroundColor Green

    Write-Section "STEP 3: Perform NAIVE CUTOVER (Stop V1 -> Start Buggy V2 Writing Live)"

    Stop-TrackedProcess $v1Proc "pipeline-v1"
    Wait-ForPortClosed 8083
    Write-Host "  [OK] Confirmed pipeline-v1 stopped and port 8083 released" -ForegroundColor DarkYellow

    $v2Proc = Start-ServiceJar "pipeline-v2" (Join-Path $RootDir "pipeline-v2\target\pipeline-v2-0.1.0-SNAPSHOT.jar") @{
        "V2_TARGET_TABLE" = "user_spend_serving"
    }
    Wait-ForHealth "pipeline-v2" "http://localhost:8084/actuator/health" $v2Proc

    Invoke-RestMethod -Method Post "http://localhost:8084/internal/chaos" `
        -ContentType "application/json" `
        -Body '{"doubleCountRate": 0.25}' | Out-Null
    Write-Host "  [CHAOS] Injected silent 25% double-count bug on live Pipeline V2" -ForegroundColor Red

    Write-Host "  Running buggy V2 live while polling serving-api..."
    Start-Sleep -Seconds 6
    Sample-ServingApi ([ref]$apiTotal) ([ref]$apiOk) ([ref]$apiErrors) 35

    Write-Section "STEP 4: Pause Traffic, Drain V2, and Audit Against Kafka Ground Truth"

    Invoke-RestMethod -Method Post "http://localhost:8081/internal/producer/pause" | Out-Null
    $producerStatus = Invoke-RestMethod "http://localhost:8081/internal/producer/status"
    Write-Host ("  [OK] Producer paused at totalSent={0}. Waiting for V2 to drain and flush..." -f $producerStatus.totalSent)

    $drainDeadline = (Get-Date).AddSeconds(30)
    do {
        Start-Sleep -Seconds 1
        $v2Status = Invoke-RestMethod "http://localhost:8084/internal/v2/status"
    } while (($v2Status.eventsProcessed -lt $producerStatus.totalSent -or $v2Status.pendingDirtyUsers -gt 0) -and (Get-Date) -lt $drainDeadline)
    Start-Sleep -Seconds 2

    $v2Status   = Invoke-RestMethod "http://localhost:8084/internal/v2/status"
    $chaosState = Invoke-RestMethod "http://localhost:8084/internal/chaos"
    $finalApi   = Invoke-RestMethod "http://localhost:8082/api/serving/summary"
    $crashes    = [int]$v2Proc.HasExited + [int]$servingProc.HasExited + [int]$producerProc.HasExited

    Write-Host "  Reading immutable Kafka topic 'order-events' from offset 0 for ground truth..."
    $ErrorActionPreference = "Continue"
    $rawMessages = docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh `
        --bootstrap-server kafka:29092 `
        --topic order-events `
        --from-beginning `
        --timeout-ms 4000 2>$null
    $ErrorActionPreference = "Stop"

    $kafkaOrders = 0L
    [decimal]$kafkaSpend = 0
    $amountRegex = [regex]'"amount"\s*:\s*([0-9]+(?:\.[0-9]+)?)'

    foreach ($line in $rawMessages) {
        if ($line -and $line.StartsWith("{")) {
            $m = $amountRegex.Match($line)
            if ($m.Success) {
                $kafkaOrders++
                $kafkaSpend += [decimal]::Parse($m.Groups[1].Value, $Invariant)
            }
        }
    }

    $dbOrders = [long]$finalApi.totalOrders
    [decimal]$dbSpend = [decimal]$finalApi.aggregateSpend
    $orderDrift = $dbOrders - $kafkaOrders
    [decimal]$dollarDrift = $dbSpend - $kafkaSpend
    $http200Pct = if ($apiTotal -gt 0) { [math]::Round(($apiOk / $apiTotal) * 100.0, 2) } else { 0 }
    $v2OwnedRows = if ($null -ne $finalApi.rowsByVersion.V2) { [long]$finalApi.rowsByVersion.V2 } else { 0L }

    Write-Section "BASELINE REPORT: THE SILENT CORRUPTION FAILURE"

    Write-Host "  [Monitoring Signals - Everything Looked Green]" -ForegroundColor Yellow
    Write-Host ("    Serving API HTTP 200s     : {0}/{1} ({2}%)" -f $apiOk, $apiTotal, $http200Pct)
    Write-Host ("    Serving API HTTP 5xx      : {0}" -f $apiErrors)
    Write-Host ("    Pipeline V2 Exceptions    : {0}" -f $v2Status.errors)
    Write-Host ("    Service Crashes           : {0}" -f $crashes)
    Write-Host ("    V2 Pending Dirty Users    : {0}" -f $v2Status.pendingDirtyUsers)
    Write-Host ""
    Write-Host "  [Database Reality vs. Kafka Ground Truth]" -ForegroundColor Red
    Write-Host ("    Kafka Ground Truth Orders : {0}" -f $kafkaOrders)
    Write-Host ("    Postgres Serving Orders   : {0}  (DRIFT: {1:+#;-#;0} orders)" -f $dbOrders, $orderDrift)
    Write-Host ("    Kafka Ground Truth Spend  : {0}" -f (Format-Usd $kafkaSpend))
    Write-Host ("    Postgres Serving Spend    : {0}  (SILENT DRIFT: {1})" -f (Format-Usd $dbSpend), (Format-SignedUsd $dollarDrift))
    Write-Host ("    V2 Double-Counted Events  : {0}" -f $chaosState.eventsDoubleCounted)
    Write-Host ("    Rows Owned by V2          : {0} / {1} users" -f $v2OwnedRows, $finalApi.totalUsers)
    Write-Host ""

    if ($crashes -eq 0 -and $apiErrors -eq 0 -and $v2Status.errors -eq 0 -and $v2OwnedRows -eq 100 -and $orderDrift -eq $chaosState.eventsDoubleCounted) {
        Write-Host "  [PROVEN] Naive cutover caused EXACT silent corruption (+$orderDrift orders, $(Format-SignedUsd $dollarDrift)) with 0 crashes and 100% HTTP 200s." -ForegroundColor Magenta
    } else {
        Write-Host "  [CHECK] Unexpected result - inspect logs in $LogDir" -ForegroundColor Yellow
    }
} finally {
    Write-Section "CLEANUP: Stopping Background Services"
    foreach ($p in $Processes) {
        Stop-TrackedProcess $p ("PID " + $p.Id)
    }
}
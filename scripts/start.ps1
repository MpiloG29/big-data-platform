# ---------------------------------------------------------------------------
# start.ps1  —  one-shot platform startup with health gating
# ---------------------------------------------------------------------------

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

# 1. Bootstrap .env from the example template if it doesn't exist yet.
if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Host "[INFO] Created .env from .env.example"
}

# 2. Build images and start every service in detached mode.
Write-Host "[INFO] Starting all services..."
docker compose up --build -d

# 3. Wait for Airflow webserver to become healthy (up to 3 minutes).
Write-Host "[INFO] Waiting for Airflow webserver (up to 180 s)..."
$maxWait = 180
$elapsed = 0
$ready   = $false

while ($elapsed -lt $maxWait -and -not $ready) {
    Start-Sleep -Seconds 5
    $elapsed += 5
    try {
        $r = Invoke-WebRequest `
            -Uri "http://localhost:8080/health" `
            -UseBasicParsing `
            -ErrorAction Stop
        if ($r.StatusCode -eq 200) { $ready = $true }
    } catch {
        # Not ready yet — keep waiting.
    }
    Write-Host "  ...${elapsed}s / ${maxWait}s"
}

# 4. Unpause the demo DAG so it runs on the next scheduler heartbeat.
if ($ready) {
    Write-Host "[INFO] Airflow is ready."
    docker exec bdp-airflow-scheduler `
        airflow dags unpause streaming_demo_pipeline
    Write-Host "[INFO] DAG 'streaming_demo_pipeline' unpaused."
} else {
    Write-Host "[WARN] Airflow not ready after ${maxWait}s."
    Write-Host "       Run manually: docker exec bdp-airflow-scheduler airflow dags unpause streaming_demo_pipeline"
}

# 5. Print service endpoints.
Write-Host ""
Write-Host "=============================="
Write-Host " Platform ready — endpoints"
Write-Host "=============================="
Write-Host "  Airflow     http://localhost:8080  (admin / admin)"
Write-Host "  Grafana     http://localhost:3000  (admin / admin)"
Write-Host "  Prometheus  http://localhost:9090"
Write-Host "  MinIO       http://localhost:9001  (minioadmin / minioadmin123)"
Write-Host "  Jupyter     http://localhost:8888  (token: data-platform)"
Write-Host "  Spark UI    http://localhost:8081"
Write-Host "  cAdvisor    http://localhost:8088"
Write-Host ""

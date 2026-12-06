# ============================================================================
#  run_all.ps1 - Tự động hóa toàn bộ pipeline Big Data Dynamic Pricing
#
#  Cách dùng (PowerShell, tại thư mục dự án):
#     .\run_all.ps1                 # chạy đầy đủ: hạ tầng -> upload -> ETL -> ML -> demo
#     .\run_all.ps1 -SkipUpload     # bỏ qua bước upload dữ liệu thô
#     .\run_all.ps1 -SkipBatch      # bỏ qua ETL + Train (chỉ bật demo real-time)
#     .\run_all.ps1 -DemoOnly       # chỉ mở 3 cửa sổ: Streaming, Producer, Dashboard
# ============================================================================
param(
    [switch]$SkipUpload,
    [switch]$SkipBatch,
    [switch]$DemoOnly
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$Python = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
if (-not (Test-Path $Python)) { $Python = "python" }

$J = "/opt/spark/jars_custom"
$S3Jars = "$J/hadoop-aws-3.3.4.jar,$J/aws-java-sdk-bundle-1.12.262.jar,$J/postgresql-42.7.3.jar"
$KafkaJars = "$J/spark-sql-kafka-0-10_2.12-3.5.1.jar,$J/spark-token-provider-kafka-0-10_2.12-3.5.1.jar,$J/kafka-clients-3.5.1.jar,$J/commons-pool2-2.11.1.jar,$J/postgresql-42.7.3.jar"

function Step($msg) { Write-Host "`n==== $msg ====" -ForegroundColor Cyan }

function Submit($jars, $job, $extraArgs = @()) {
    docker exec spark-master /opt/spark/bin/spark-submit @extraArgs --jars $jars "/opt/spark/jobs/$job"
    if ($LASTEXITCODE -ne 0) { throw "spark-submit $job that bai (exit $LASTEXITCODE)" }
}

if (-not $DemoOnly) {
    Step "1. KHOI DONG HA TANG DOCKER"
    docker compose up -d --build
    if ($LASTEXITCODE -ne 0) { throw "docker compose up that bai" }

    Write-Host "Cho PostgreSQL san sang..."
    do { Start-Sleep 2; docker exec postgres pg_isready -U admin -d pricing_db *> $null } until ($LASTEXITCODE -eq 0)

    Write-Host "Tao Kafka topic booking_events..."
    docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 `
        --create --if-not-exists --topic booking_events --partitions 3 --replication-factor 1

    if (-not $SkipUpload) {
        Step "2. UPLOAD DU LIEU THO LEN DATA LAKE (RustFS)"
        & $Python upload_data.py
        if ($LASTEXITCODE -ne 0) { throw "upload_data.py that bai" }
    }

    if (-not $SkipBatch) {
        Step "3. BATCH ETL (PySpark)"
        Submit $S3Jars "etl_processing.py"

        Step "4. HUAN LUYEN MO HINH (Spark MLlib)"
        Submit $S3Jars "train_model.py" @("--driver-memory", "1g", "--executor-memory", "3g")
    }
}

Step "5. BAT DEMO REAL-TIME (3 cua so moi)"
Start-Process powershell -ArgumentList "-NoExit", "-Command", `
    "docker exec -it spark-master /opt/spark/bin/spark-submit --jars $KafkaJars /opt/spark/jobs/streaming_pricing.py"
Start-Sleep 20
Start-Process powershell -ArgumentList "-NoExit", "-Command", "& '$Python' streaming/kafka_producer.py"
Start-Process powershell -ArgumentList "-NoExit", "-Command", "& '$Python' -m streamlit run app/dashboard.py"

Write-Host "`nDashboard: http://localhost:8501 | Spark UI: http://localhost:8080 | RustFS: http://localhost:9001" -ForegroundColor Green

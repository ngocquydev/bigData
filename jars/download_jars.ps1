# Tải đầy đủ 7 file JAR cho Apache Spark 3.5.1 (S3A, PostgreSQL, Kafka) vào thư mục jars/
$ErrorActionPreference = "Stop"
$dir = $PSScriptRoot
$m = "https://repo1.maven.org/maven2"

$jars = @{
    "hadoop-aws-3.3.4.jar"                           = "$m/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"
    "aws-java-sdk-bundle-1.12.262.jar"               = "$m/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"
    "postgresql-42.7.3.jar"                          = "$m/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar"
    "spark-sql-kafka-0-10_2.12-3.5.1.jar"            = "$m/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar"
    "spark-token-provider-kafka-0-10_2.12-3.5.1.jar" = "$m/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar"
    "kafka-clients-3.5.1.jar"                        = "$m/org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar"
    "commons-pool2-2.11.1.jar"                       = "$m/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"
}

foreach ($name in $jars.Keys) {
    $out = Join-Path $dir $name
    if (Test-Path $out) {
        Write-Host "[SKIP] Da co $name"
        continue
    }
    Write-Host "[DOWN] $name ..."
    Invoke-WebRequest -Uri $jars[$name] -OutFile $out
}
Write-Host "Hoan tat tai 7 file JAR!" -ForegroundColor Green


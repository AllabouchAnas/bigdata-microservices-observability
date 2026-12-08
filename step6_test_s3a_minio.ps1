# Step 6: Test Spark -> MinIO using S3A
# Run this script from PowerShell.
# It creates a temporary PySpark test script and runs it inside local-pyspark:3.5.1.

$ErrorActionPreference = "Stop"

$JarDir = Join-Path $env:TEMP "pyspark-s3a-jars"
$TestScript = Join-Path $env:TEMP "test_s3a_minio.py"

# Verify that the two required dependency JARs exist.
$HadoopAwsJar = Join-Path $JarDir "hadoop-aws-3.3.4.jar"
$AwsSdkJar = Join-Path $JarDir "aws-java-sdk-bundle-1.12.262.jar"

if (-not (Test-Path $HadoopAwsJar)) {
    throw "Missing dependency: $HadoopAwsJar. Download the Hadoop AWS JAR first."
}
if (-not (Test-Path $AwsSdkJar)) {
    throw "Missing dependency: $AwsSdkJar. Download the AWS SDK bundle first."
}

# Create the temporary PySpark test.
@'
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("MinIO-S3A-Connectivity-Test")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "password")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

data = [
    (1, "bronze-test"),
    (2, "s3a-parquet"),
    (3, "spark-minio")
]

df = spark.createDataFrame(data, ["id", "label"])
path = "s3a://bronze/test/"

print("\n=== WRITING PARQUET TO MINIO ===")
df.write.mode("overwrite").parquet(path)
print("WRITE SUCCESS:", path)

print("\n=== READING PARQUET FROM MINIO ===")
result = spark.read.parquet(path)
result.show()

count = result.count()
assert count == 3, f"Expected 3 rows, got {count}"

print("READ SUCCESS")
print("ROWS:", count)

spark.stop()
'@ | Set-Content -Encoding UTF8 $TestScript

Write-Host "`nCreated test script: $TestScript"
Write-Host "Starting Spark S3A test..." -ForegroundColor Cyan

$Network = "bigdata-microservices-observability_default"
$JarMount = "${JarDir}:/opt/s3a-jars:ro"
$ScriptMount = "${TestScript}:/opt/test_s3a.py:ro"

$DockerArgs = @(
    "run", "--rm",
    "--network", $Network,
    "-v", $JarMount,
    "-v", $ScriptMount,
    "--entrypoint", "spark-submit",
    "local-pyspark:3.5.1",
    "--jars",
    "/opt/s3a-jars/hadoop-aws-3.3.4.jar,/opt/s3a-jars/aws-java-sdk-bundle-1.12.262.jar",
    "/opt/test_s3a.py"
)

& docker @DockerArgs
if ($LASTEXITCODE -ne 0) {
    throw "Spark S3A test failed with exit code $LASTEXITCODE. Review the error output above."
}

Write-Host "`nSUCCESS: Spark wrote and read the Parquet test data through MinIO." -ForegroundColor Green

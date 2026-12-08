@'
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp

spark = (
    SparkSession.builder
    .appName("Hudi-MinIO-Test")
    .config("spark.sql.extensions",
            "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "password")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

data = [
    ("span-001", "gateway", 120.5),
    ("span-002", "order", 85.0),
    ("span-003", "payment", 210.3)
]

df = spark.createDataFrame(
    data, ["span_id", "service", "duration_ms"]
).withColumn("ingest_time", current_timestamp())

path = "s3a://silver/hudi_test"

print("=== WRITING HUDI TABLE ===")

df.write.format("hudi") \
    .option("hoodie.table.name", "hudi_test") \
    .option("hoodie.datasource.write.recordkey.field", "span_id") \
    .option("hoodie.datasource.write.precombine.field", "ingest_time") \
    .option("hoodie.datasource.write.operation", "upsert") \
    .mode("overwrite") \
    .save(path)

print("HUDI WRITE SUCCESS")

print("=== READING HUDI TABLE ===")

result = spark.read.format("hudi").load(path)
result.select("span_id", "service", "duration_ms").show()

count = result.count()
print("ROWS:", count)

assert count == 3, f"Expected 3 rows, got {count}"

print("SUCCESS: Hudi write/read on MinIO passed!")

spark.stop()
'@ | Set-Content -Encoding UTF8 "$env:TEMP\test_hudi_minio.py"
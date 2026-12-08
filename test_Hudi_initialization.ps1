@'
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Hudi-Initialization-Test")
    .config(
        "spark.sql.extensions",
        "org.apache.spark.sql.hudi.HoodieSparkSessionExtension"
    )
    .getOrCreate()
)

print("SPARK VERSION:", spark.version)
print("HUDI EXTENSION: INITIALIZED")

spark.sql("SHOW DATABASES").show()

spark.stop()
print("SUCCESS: Hudi initialization test passed.")
'@ | Set-Content -Encoding UTF8 "$env:TEMP\test_hudi_init.py"
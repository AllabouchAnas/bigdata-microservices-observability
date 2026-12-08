import os
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("InspectBronzePayloads").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.endpoint", "http://minio:9000")
hadoop_conf.set("fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
hadoop_conf.set("fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")
hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
hadoop_conf.set(
    "fs.s3a.aws.credentials.provider",
    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
)

for name in ["traces", "metriques"]:
    print(f"\n===== {name.upper()} SAMPLE JSON =====")
    df = spark.read.parquet(f"s3a://bronze/{name}/")
    df.select("raw_value").show(3, truncate=False)

spark.stop()

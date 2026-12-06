from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("TestS3Connection")
    .master("spark://spark-master:7077")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "password123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config(
        "spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    .getOrCreate()
)

data = [("Ho Chi Minh", 120.5), ("Tokyo", 250.0), ("Bangkok", 85.0)]
df = spark.createDataFrame(data, ["city", "avg_price"])
df.write.mode("overwrite").parquet("s3a://datalake/processed/test_output.parquet")

print("===> GHI DU LIEU LEN STORAGE THANH CONG! <===")
spark.stop()
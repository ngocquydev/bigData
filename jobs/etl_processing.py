"""Giai đoạn 3 - PySpark ETL.

Đọc dữ liệu thô (Inside Airbnb) từ s3a://datalake/raw/, làm sạch, quy đổi ngoại tệ
về USD, trích xuất đặc trưng, join calendar x listings, lưu Parquet (Curated Zone)
và đẩy các bảng tổng hợp sang PostgreSQL (Serving Layer).

Lưu ý: file calendar bản mới của Inside Airbnb KHÔNG còn cột price, nên giá gốc
được lấy từ bảng listings, sau đó điều chỉnh theo cuối tuần / mùa cao điểm.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    countDistinct,
    dayofweek,
    input_file_name,
    month,
    regexp_extract,
    regexp_replace,
    round as spark_round,
    size,
    split,
    when,
)

RAW = "s3a://datalake/raw"
PROCESSED = "s3a://datalake/processed/hotel_pricing.parquet"

spark = (
    SparkSession.builder.appName("AirbnbBigDataETL")
    .master("spark://spark-master:7077")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "password123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.executor.memory", "3g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------------------
# 1. LISTINGS
# ---------------------------------------------------------------------------
print("===> 1. DANG DOC DU LIEU LISTINGS TU DATA LAKE...")
raw_listings = (
    spark.read.option("header", "true")
    .option("multiLine", "true")
    .option("escape", '"')
    .csv(f"{RAW}/*_listings.csv.gz")
)

listings_df = (
    raw_listings.withColumn(
        "city", regexp_extract(input_file_name(), r"raw/([a-z]+)_listings", 1)
    )
    .select(
        col("id").alias("listing_id"),
        col("city"),
        col("room_type"),
        col("accommodates").cast("int"),
        col("bedrooms").cast("double"),
        col("bathrooms_text"),
        col("amenities"),
        regexp_replace(col("price"), r"[\$,]", "").cast("double").alias("raw_price"),
        col("review_scores_rating").cast("double"),
        col("number_of_reviews").cast("int"),
        col("latitude").cast("double"),
        col("longitude").cast("double"),
    )
    .filter(
        col("listing_id").isNotNull()
        & (col("city") != "")
        & col("room_type").isNotNull()
        & col("raw_price").isNotNull()
        & (col("raw_price") > 0)
    )
)

# Quy đổi tỷ giá về USD (Bangkok THB, London GBP, Singapore SGD, Tokyo JPY)
listings_usd = listings_df.withColumn(
    "base_price_usd",
    when(col("city") == "bangkok", col("raw_price") / 34.0)
    .when(col("city") == "london", col("raw_price") / 0.79)
    .when(col("city") == "singapore", col("raw_price") / 1.34)
    .when(col("city") == "tokyo", col("raw_price") / 150.0)
    .otherwise(col("raw_price")),
).filter((col("base_price_usd") >= 10.0) & (col("base_price_usd") <= 1500.0))

listings_clean = (
    listings_usd.withColumn(
        "bathrooms",
        regexp_extract(col("bathrooms_text"), r"(\d+\.?\d*)", 1).cast("double"),
    )
    .withColumn("amenities_count", size(split(col("amenities"), ",")))
    .fillna(
        {
            "bedrooms": 1.0,
            "bathrooms": 1.0,
            "accommodates": 2,
            "review_scores_rating": 4.5,
            "number_of_reviews": 0,
        }
    )
    .drop("bathrooms_text", "amenities", "raw_price")
)

# ---------------------------------------------------------------------------
# 2. CALENDAR
# ---------------------------------------------------------------------------
print("===> 2. DANG DOC DU LIEU CALENDAR (HANG CHUC TRIEU DONG)...")
raw_calendar = (
    spark.read.option("header", "true")
    .option("escape", '"')
    .csv(f"{RAW}/*_calendar.csv.gz")
)

calendar_clean = (
    raw_calendar.withColumn(
        "city_cal", regexp_extract(input_file_name(), r"raw/([a-z]+)_calendar", 1)
    )
    .select(
        col("listing_id"),
        col("city_cal"),
        col("date").cast("date"),
        col("available"),
        col("minimum_nights").cast("int"),
    )
    .filter(col("listing_id").isNotNull() & col("date").isNotNull())
    .withColumn("month", month(col("date")))
    .withColumn("day_of_week", dayofweek(col("date")))  # 1=CN ... 6=T6, 7=T7
    .withColumn("is_weekend", when(col("day_of_week").isin([6, 7]), 1).otherwise(0))
    .withColumn("is_booked", when(col("available") == "f", 1).otherwise(0))
)

# ---------------------------------------------------------------------------
# 3. JOIN & TÍNH GIÁ BIẾN ĐỘNG THEO THỜI GIAN
# ---------------------------------------------------------------------------
print("===> 3. DANG JOIN BANG CALENDAR VA LISTINGS...")
joined_df = calendar_clean.join(
    listings_clean,
    (calendar_clean.listing_id == listings_clean.listing_id)
    & (calendar_clean.city_cal == listings_clean.city),
    "inner",
).drop(calendar_clean.listing_id, calendar_clean.city_cal, "available")

full_df = joined_df.withColumn(
    "price_usd",
    spark_round(
        col("base_price_usd")
        * (1.0 + when(col("is_weekend") == 1, 0.15).otherwise(0.0))
        * (1.0 + when(col("month").isin([6, 7, 8, 12]), 0.12).otherwise(0.0)),
        2,
    ),
).drop("base_price_usd")

# ---------------------------------------------------------------------------
# 4. LƯU PARQUET PHÂN VÙNG THEO THÀNH PHỐ (CURATED ZONE)
# ---------------------------------------------------------------------------
print("===> 4. LUU DU LIEU PARQUET XUONG DATA LAKE (CURATED ZONE)...")
full_df.write.mode("overwrite").partitionBy("city").parquet(PROCESSED)

# Đọc lại từ Parquet (cột, nén) thay vì tính lại từ CSV.gz -> nhanh hơn nhiều
curated = spark.read.parquet(PROCESSED).cache()
total_rows = curated.count()
print(f"===> TONG SO BAN GHI SACH SAU KHI JOIN: {total_rows:,} DONG!")

# ---------------------------------------------------------------------------
# 5. ĐẨY BẢNG TỔNG HỢP BI SANG POSTGRESQL
# ---------------------------------------------------------------------------
print("===> 5. TONG HOP CHI SO PHAN TICH (BI) VA GHI VAO POSTGRESQL...")
pg_url = "jdbc:postgresql://postgres:5432/pricing_db"
pg_properties = {
    "user": "admin",
    "password": "password123",
    "driver": "org.postgresql.Driver",
}


def to_pg(df, table):
    df.write.jdbc(url=pg_url, table=table, mode="overwrite", properties=pg_properties)
    print(f"   [OK] Ghi bang {table}")


# 5.1 Thị trường theo thành phố x loại phòng x ngày thường/cuối tuần
to_pg(
    curated.groupBy("city", "room_type", "is_weekend").agg(
        count("*").alias("total_records"),
        avg("price_usd").alias("avg_price_usd"),
        avg("is_booked").alias("occupancy_rate"),
        avg("review_scores_rating").alias("avg_rating"),
    ),
    "market_analysis",
)

# 5.2 Xu hướng theo tháng (mùa vụ)
to_pg(
    curated.groupBy("city", "month").agg(
        avg("price_usd").alias("avg_price_usd"),
        avg("is_booked").alias("occupancy_rate"),
        count("*").alias("total_records"),
    ),
    "monthly_trend",
)

# 5.3 Giá cơ sở theo phân khúc -> phục vụ Streaming & Web App
to_pg(
    curated.groupBy("city", "room_type").agg(
        avg("price_usd").alias("base_price_usd"),
        avg("is_booked").alias("historical_occupancy"),
        countDistinct("listing_id").alias("num_listings"),
    ),
    "segment_baseline",
)

# 5.4 Thống kê tổng quan dữ liệu (dùng cho báo cáo Chương 3)
to_pg(
    curated.groupBy("city").agg(
        count("*").alias("calendar_records"),
        countDistinct("listing_id").alias("num_listings"),
        avg("price_usd").alias("avg_price_usd"),
        avg("is_booked").alias("occupancy_rate"),
    ),
    "dataset_stats",
)

print("===> HOAN TAT GIAI DOAN 3: ETL THANH CONG 100%! <===")
spark.stop()

"""Giai đoạn 5 - Spark Structured Streaming: định giá động thời gian thực.

Kafka topic `booking_events` -> cửa sổ trượt (2 phút, trượt 30 giây) -> tỷ lệ đặt
phòng real-time theo (city, room_type) -> join giá cơ sở (segment_baseline) ->
công thức giá tối ưu -> PostgreSQL:
  * realtime_pricing_history : lịch sử mọi lần cập nhật (append)
  * realtime_pricing         : giá mới nhất của từng phân khúc (dashboard đọc)

Công thức: P_opt = P_base * (1 + 0.40 * (O_curr - 0.60) + 0.12 * W_ratio),
giới hạn trong [0.7, 1.5] * P_base để tránh sốc giá.
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    expr,
    from_json,
    greatest,
    least,
    lit,
    max as spark_max,
    round as spark_round,
    row_number,
    window,
)
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

TARGET_OCCUPANCY = 0.60
ALPHA_OCC = 0.40
BETA_WEEKEND = 0.12
MIN_MULT, MAX_MULT = 0.70, 1.50

spark = (
    SparkSession.builder.appName("RealTimeDynamicPricing")
    .master("spark://spark-master:7077")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType(
    [
        StructField("event_time", StringType(), True),
        StructField("city", StringType(), True),
        StructField("room_type", StringType(), True),
        StructField("is_booking", IntegerType(), True),
        StructField("is_weekend", IntegerType(), True),
    ]
)

raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "booking_events")
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed_stream = (
    raw_stream.select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("timestamp", col("event_time").cast("timestamp"))
    .filter(col("timestamp").isNotNull() & col("city").isNotNull())
)

windowed_demand = (
    parsed_stream.withWatermark("timestamp", "1 minute")
    .groupBy(window(col("timestamp"), "2 minutes", "30 seconds"), col("city"), col("room_type"))
    .agg(
        count("*").alias("event_count"),
        avg("is_booking").alias("realtime_occupancy"),
        avg("is_weekend").alias("weekend_ratio"),
    )
)

pg_url = "jdbc:postgresql://postgres:5432/pricing_db"
pg_properties = {"user": "admin", "password": "password123", "driver": "org.postgresql.Driver"}

# Giá cơ sở theo phân khúc (kết quả Batch Layer) - nhỏ, cache trong bộ nhớ
baseline_df = (
    spark.read.jdbc(url=pg_url, table="segment_baseline", properties=pg_properties)
    .select("city", "room_type", "base_price_usd", "historical_occupancy")
    .cache()
)
print(f"===> DA NAP {baseline_df.count()} PHAN KHUC GIA CO SO TU POSTGRESQL")


def process_batch(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        return

    # Mỗi phân khúc có nhiều cửa sổ chồng nhau; chọn cửa sổ "đầy" nhất đang mở:
    # cửa sổ có window.end nhỏ nhất trong khoảng [max_end - 90s, max_end].
    flat = batch_df.select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "city",
        "room_type",
        "event_count",
        "realtime_occupancy",
        "weekend_ratio",
    )
    seg = Window.partitionBy("city", "room_type")
    latest = (
        flat.withColumn("max_end", spark_max("window_end").over(seg))
        .filter(col("window_end") >= col("max_end") - expr("INTERVAL 90 SECONDS"))
        .withColumn("rn", row_number().over(seg.orderBy(col("window_end").asc())))
        .filter(col("rn") == 1)
        .drop("max_end", "rn")
    )

    multiplier = (
        lit(1.0)
        + lit(ALPHA_OCC) * (col("realtime_occupancy") - lit(TARGET_OCCUPANCY))
        + lit(BETA_WEEKEND) * col("weekend_ratio")
    )
    enriched = latest.join(baseline_df, on=["city", "room_type"], how="inner").select(
        current_timestamp().alias("updated_at"),
        "window_start",
        "window_end",
        "city",
        "room_type",
        "event_count",
        spark_round("realtime_occupancy", 4).alias("realtime_occupancy"),
        spark_round("weekend_ratio", 4).alias("weekend_ratio"),
        spark_round("historical_occupancy", 4).alias("historical_occupancy"),
        spark_round("base_price_usd", 2).alias("base_price_usd"),
        spark_round(
            col("base_price_usd") * least(greatest(multiplier, lit(MIN_MULT)), lit(MAX_MULT)), 2
        ).alias("optimal_price_usd"),
        lit(batch_id).cast("long").alias("batch_id"),
    )

    enriched.write.jdbc(
        url=pg_url, table="realtime_pricing_history", mode="append", properties=pg_properties
    )

    # Bảng "giá hiện hành": bản ghi mới nhất của mỗi phân khúc
    latest_per_segment = spark.read.jdbc(
        url=pg_url,
        table=(
            "(SELECT DISTINCT ON (city, room_type) * FROM realtime_pricing_history "
            "ORDER BY city, room_type, updated_at DESC) AS t"
        ),
        properties=pg_properties,
    )
    (
        latest_per_segment.write.option("truncate", "true").jdbc(
            url=pg_url, table="realtime_pricing", mode="overwrite", properties=pg_properties
        )
    )
    print(f"===> [Batch {batch_id}] Cap nhat {enriched.count()} phan khuc vao PostgreSQL")


query = (
    windowed_demand.writeStream.outputMode("update")
    .foreachBatch(process_batch)
    .trigger(processingTime="10 seconds")
    .start()
)
print("===> STREAMING DA KHOI DONG - DANG CHO SU KIEN TU KAFKA (booking_events)...")
query.awaitTermination()

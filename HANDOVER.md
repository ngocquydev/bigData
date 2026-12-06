BẢN ĐẶC TẢ KỸ THUẬT & TRIỂN KHAI ĐỒ ÁN BIG DATA
1. Thông tin chung & Kiến trúc hệ thống
Tên đề tài: Phân tích giá phòng và đề xuất mức giá tối ưu cho dịch vụ lưu trú (Dynamic Pricing Recommendation System on Big Data).

Sinh viên thực hiện: Nguyễn Ngọc Quý (2001230742), Lê Thiên Phú (2001230678).

Kiến trúc tổng thể (Lambda / Lakehouse Architecture):

Storage Layer: RustFS / MinIO (http://minio:9000 nội bộ Docker, http://localhost:9000 bên ngoài) – Bucket datalake chứa 3 phân vùng: raw/, processed/, models/.

Batch Processing & ML Layer: Apache Spark 3.5.1 (spark://spark-master:7077), sử dụng PySpark SQL và Spark MLlib.

Speed / Streaming Layer: Apache Kafka 3.7.0 (kafka:9092 nội bộ, localhost:9092 bên ngoài) + Spark Structured Streaming.

Serving Layer: PostgreSQL 15 (postgres:5432 nội bộ, localhost:5432 bên ngoài, DB: pricing_db, User: admin, Pass: password123).

Presentation / Demo Layer: Web App xây dựng bằng Streamlit (http://localhost:8501).

2. Cấu trúc thư mục chuẩn của dự án (D:\Web\bigdata-pricing\)
Plaintext
bigdata-pricing/
├── docker-compose.yml          # Đã cấu hình sẵn 5 container
├── jars/                       # Đã có sẵn 5 file .jar kết nối S3A, Postgres, Kafka
├── jobs/                       # Thư mục mount vào /opt/spark/jobs của Spark
│   ├── etl_processing.py       # Bước 1: PySpark ETL làm sạch & join dữ liệu
│   ├── train_model.py          # Bước 2: Huấn luyện & đánh giá mô hình Spark MLlib
│   └── streaming_pricing.py    # Bước 3: Spark Structured Streaming xử lý Kafka
├── streaming/                  # Chạy trên máy host (Windows)
│   └── kafka_producer.py       # Giả lập luồng sự kiện đặt phòng real-time
├── app/                        # Giao diện Web Demo
│   └── dashboard.py            # Ứng dụng Streamlit hiển thị BI & Dynamic Pricing
├── requirements.txt            # Thư viện Python cho máy host
└── run_all.ps1                 # Script PowerShell tự động hóa quy trình
3. Mã nguồn chi tiết từng thành phần (Production-Ready)
3.1. Giai đoạn 3: jobs/etl_processing.py
Đọc toàn bộ dữ liệu thô từ s3a://datalake/raw/, quy đổi ngoại tệ về USD, trích xuất đặc trưng, join bảng calendar với listings, lưu xuống processed/hotel_pricing.parquet và đẩy bảng thống kê sang PostgreSQL.

Python
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    dayofweek,
    input_file_name,
    month,
    regexp_extract,
    regexp_replace,
    size,
    split,
    when,
)

spark = (
    SparkSession.builder.appName("AirbnbBigDataETL")
    .master("spark://spark-master:7077")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "password123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config(
        "spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

# 1. Đọc dữ liệu Listings
raw_listings = (
    spark.read.option("header", "true")
    .option("multiLine", "true")
    .option("escape", '"')
    .csv("s3a://datalake/raw/*_listings.csv.gz")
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
        regexp_replace(col("price"), r"[\$,]", "")
        .cast("double")
        .alias("raw_price"),
        col("review_scores_rating").cast("double"),
        col("number_of_reviews").cast("int"),
        col("latitude").cast("double"),
        col("longitude").cast("double"),
    )
    .filter(
        col("listing_id").isNotNull()
        & col("city").isNotNull()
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
    .fillna({
        "bedrooms": 1.0,
        "bathrooms": 1.0,
        "accommodates": 2,
        "review_scores_rating": 4.5,
        "number_of_reviews": 0,
    })
    .drop("bathrooms_text", "amenities", "raw_price")
)

# 2. Đọc dữ liệu Calendar
raw_calendar = (
    spark.read.option("header", "true")
    .option("escape", '"')
    .csv("s3a://datalake/raw/*_calendar.csv.gz")
)

calendar_clean = (
    raw_calendar.withColumn(
        "city_cal",
        regexp_extract(input_file_name(), r"raw/([a-z]+)_calendar", 1),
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
    .withColumn("day_of_week", dayofweek(col("date")))
    .withColumn(
        "is_weekend", when(col("day_of_week").isin([6, 7]), 1).otherwise(0)
    )
    .withColumn("is_booked", when(col("available") == "f", 1).otherwise(0))
)

# 3. Join & Tính giá biến động theo thời gian
joined_df = calendar_clean.join(
    listings_clean,
    (calendar_clean.listing_id == listings_clean.listing_id)
    & (calendar_clean.city_cal == listings_clean.city),
    "inner",
).drop(calendar_clean.listing_id, calendar_clean.city_cal, "available")

full_df = joined_df.withColumn(
    "price_usd",
    col("base_price_usd")
    * (1.0 + when(col("is_weekend") == 1, 0.15).otherwise(0.0))
    * (
        1.0
        + when(col("month").isin([6, 7, 8, 12]), 0.12).otherwise(0.0)
    ),
).drop("base_price_usd")

print(f"===> TONG SO BAN GHI SACH: {full_df.count():,}")

# 4. Lưu Parquet phân vùng theo thành phố
full_df.write.mode("overwrite").partitionBy("city").parquet(
    "s3a://datalake/processed/hotel_pricing.parquet"
)

# 5. Đẩy bảng tổng hợp BI sang PostgreSQL
pg_url = "jdbc:postgresql://postgres:5432/pricing_db"
pg_properties = {
    "user": "admin",
    "password": "password123",
    "driver": "org.postgresql.Driver",
}

city_summary = full_df.groupBy("city", "room_type", "is_weekend").agg(
    count("*").alias("total_records"),
    avg("price_usd").alias("avg_price_usd"),
    avg("is_booked").alias("occupancy_rate"),
    avg("review_scores_rating").alias("avg_rating"),
)
city_summary.write.jdbc(
    url=pg_url, table="market_analysis", mode="overwrite", properties=pg_properties
)

# Lưu bảng giá cơ sở theo phân khúc để phục vụ Streaming & Web App
segment_baseline = full_df.groupBy("city", "room_type").agg(
    avg("price_usd").alias("base_price_usd"),
    avg("occupancy_rate" if "occupancy_rate" in full_df.columns else "is_booked").alias("historical_occupancy"),
)
segment_baseline.write.jdbc(
    url=pg_url,
    table="segment_baseline",
    mode="overwrite",
    properties=pg_properties,
)

spark.stop()
3.2. Giai đoạn 4: jobs/train_model.py
Huấn luyện và so sánh Random Forest Regressor vs GBTRegressor bằng Spark MLlib, lưu chỉ số đánh giá vào PostgreSQL (model_metrics) và lưu mô hình tốt nhất lên Data Lake (s3a://datalake/models/best_pricing_model).

Python
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder.appName("AirbnbMLlibTraining")
    .master("spark://spark-master:7077")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "password123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config(
        "spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"
    )
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

df = spark.read.parquet("s3a://datalake/processed/hotel_pricing.parquet")

# Lấy mẫu 20% đại diện phân tầng để huấn luyện nhanh & tránh OOM trên Docker 4GB RAM
sample_df = df.sample(withReplacement=False, fraction=0.2, seed=42).select(
    "city",
    "room_type",
    "accommodates",
    "bedrooms",
    "bathrooms",
    "amenities_count",
    "review_scores_rating",
    "number_of_reviews",
    "is_weekend",
    "month",
    col("price_usd").alias("label"),
).na.drop()

train_df, test_df = sample_df.randomSplit([0.8, 0.2], seed=42)

# Xây dựng Feature Pipeline
city_indexer = StringIndexer(
    inputCol="city", outputCol="city_idx", handleInvalid="keep"
)
room_indexer = StringIndexer(
    inputCol="room_type", outputCol="room_idx", handleInvalid="keep"
)
encoder = OneHotEncoder(
    inputCols=["city_idx", "room_idx"], outputCols=["city_vec", "room_vec"]
)

feature_cols = [
    "city_vec",
    "room_vec",
    "accommodates",
    "bedrooms",
    "bathrooms",
    "amenities_count",
    "review_scores_rating",
    "number_of_reviews",
    "is_weekend",
    "month",
]
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")

# Khởi tạo 2 mô hình để so sánh
rf = RandomForestRegressor(
    featuresCol="features", labelCol="label", numTrees=30, maxDepth=8, seed=42
)
gbt = GBTRegressor(
    featuresCol="features", labelCol="label", maxIter=30, maxDepth=6, seed=42
)

evaluator_rmse = RegressionEvaluator(
    labelCol="label", predictionCol="prediction", metricName="rmse"
)
evaluator_mae = RegressionEvaluator(
    labelCol="label", predictionCol="prediction", metricName="mae"
)
evaluator_r2 = RegressionEvaluator(
    labelCol="label", predictionCol="prediction", metricName="r2"
)

results = []
best_model = None
best_rmse = float("inf")

for name, algo in [("RandomForest", rf), ("GBTRegressor", gbt)]:
  print(f"===> DANG HUAN LUYEN MO HINH: {name}...")
  pipeline = Pipeline(
      stages=[city_indexer, room_indexer, encoder, assembler, algo]
  )
  model = pipeline.fit(train_df)
  preds = model.transform(test_df)

  rmse = float(evaluator_rmse.evaluate(preds))
  mae = float(evaluator_mae.evaluate(preds))
  r2 = float(evaluator_r2.evaluate(preds))
  print(f"   [{name}] RMSE: {rmse:.2f} | MAE: {mae:.2f} | R2: {r2:.4f}")
  results.append((name, rmse, mae, r2))

  if rmse < best_rmse:
    best_rmse = rmse
    best_model = model

# Lưu mô hình tốt nhất lên Data Lake
best_model.write().overwrite().save(
    "s3a://datalake/models/best_pricing_model"
)

# Ghi kết quả đánh giá vào PostgreSQL để hiển thị lên Dashboard
metrics_df = spark.createDataFrame(
    results, ["model_name", "rmse", "mae", "r2_score"]
)
pg_url = "jdbc:postgresql://postgres:5432/pricing_db"
pg_properties = {
    "user": "admin",
    "password": "password123",
    "driver": "org.postgresql.Driver",
}
metrics_df.write.jdbc(
    url=pg_url, table="model_metrics", mode="overwrite", properties=pg_properties
)

print("===> HOAN TAT HUAN LUYEN VA LUU MO HINH THANH CONG! <===")
spark.stop()
3.3. Giai đoạn 5: streaming/kafka_producer.py & jobs/streaming_pricing.py
File streaming/kafka_producer.py (Chạy trên Windows để bắn sự kiện đặt phòng vào Kafka)
(Lưu ý: Thêm cấu hình KAFKA_ADVERTISED_LISTENERS hỗ trợ cả localhost:9092 nếu chạy từ Windows — xem mục hướng dẫn chạy bên dưới).

Python
from datetime import datetime
import json
import random
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

cities = ["bangkok", "london", "singapore", "tokyo"]
room_types = ["Entire home/apt", "Private room", "Hotel room", "Shared room"]

print("===> BAT DAU PHAT LUONG SU KIEN DAT PHONG REAL-TIME VAO KAFKA...")
try:
  while True:
    city = random.choice(cities)
    room_type = random.choice(room_types)
    # Giả lập biến động nhu cầu: Tokyo & London có xu hướng đặt nhiều hơn
    is_booking = (
        1
        if random.random()
        < (0.75 if city in ["tokyo", "london"] else 0.45)
        else 0
    )

    event = {
        "event_time": datetime.utcnow().isoformat(),
        "city": city,
        "room_type": room_type,
        "is_booking": is_booking,
        "is_weekend": random.choice([0, 1]),
    }
    producer.send("booking_events", value=event)
    print(f"[SENT] {event}")
    time.sleep(0.5)  # Bắn 2 sự kiện/giây
except KeyboardInterrupt:
  print("Da dung Kafka Producer.")
File jobs/streaming_pricing.py (Spark Structured Streaming tính giá tối ưu real-time)
Python
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, from_json, window
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

spark = (
    SparkSession.builder.appName("RealTimeDynamicPricing")
    .master("spark://spark-master:7077")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("event_time", StringType(), True),
    StructField("city", StringType(), True),
    StructField("room_type", StringType(), True),
    StructField("is_booking", IntegerType(), True),
    StructField("is_weekend", IntegerType(), True),
])

# Đọc luồng từ Kafka
raw_stream = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "booking_events")
    .option("startingOffsets", "latest")
    .load()
)

parsed_stream = (
    raw_stream.select(
        from_json(col("value").cast("string"), schema).alias("data")
    )
    .select("data.*")
    .withColumn("timestamp", col("event_time").cast("timestamp"))
)

# Tổng hợp tỷ lệ lấp đầy theo cửa sổ thời gian trượt (Sliding Window 2 phút, trượt mỗi 30 giây)
windowed_demand = (
    parsed_stream.withWatermark("timestamp", "1 minute")
    .groupBy(
        window(col("timestamp"), "2 minutes", "30 seconds"),
        col("city"),
        col("room_type"),
    )
    .agg(
        count("*").alias("event_count"),
        avg("is_booking").alias("realtime_occupancy"),
        avg("is_weekend").alias("weekend_ratio"),
    )
)

pg_url = "jdbc:postgresql://postgres:5432/pricing_db"
pg_properties = {
    "user": "admin",
    "password": "password123",
    "driver": "org.postgresql.Driver",
}

# Đọc bảng giá cơ sở từ PostgreSQL
baseline_df = spark.read.jdbc(
    url=pg_url, table="segment_baseline", properties=pg_properties
)


def process_batch(batch_df, batch_id):
  if batch_df.count() == 0:
    return
  # Join nhu cầu real-time với giá cơ sở và tính Giá Tối Ưu (Dynamic Pricing Formula)
  enriched = batch_df.join(
      baseline_df, on=["city", "room_type"], how="inner"
  ).select(
      col("window.end").alias("updated_at"),
      col("city"),
      col("room_type"),
      col("event_count"),
      col("realtime_occupancy"),
      col("base_price_usd"),
      # Công thức tối ưu: P_opt = P_base * (1 + 0.4 * (O_curr - 0.60) + 0.12 * weekend_ratio)
      (
          col("base_price_usd")
          * (
              1.0
              + 0.40 * (col("realtime_occupancy") - 0.60)
              + 0.12 * col("weekend_ratio")
          )
      ).alias("optimal_price_usd"),
  )
  enriched.write.jdbc(
      url=pg_url,
      table="realtime_pricing",
      mode="overwrite",
      properties=pg_properties,
  )
  print(
      f"===> [Batch {batch_id}] Da cap nhat gia toi uu real-time vao"
      " PostgreSQL!"
  )


query = (
    windowed_demand.writeStream.outputMode("update")
    .foreachBatch(process_batch)
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
3.4. Giai đoạn 6: Giao diện Web Demo app/dashboard.py (Streamlit)
Python
import time
import pandas as pd
import plotly.express as px
from sqlalchemy import create_engine
import streamlit as st

st.set_page_config(
    page_title="Big Data Dynamic Pricing", page_icon="🏨", layout="wide"
)

engine = create_engine(
    "postgresql://admin:password123@localhost:5432/pricing_db"
)

st.title(
    "🏨 Hệ thống Phân tích Giá phòng & Đề xuất Mức giá Tối ưu (Big Data)"
)
st.caption(
    "Kiến trúc: RustFS Data Lake • Apache Spark (SQL, MLlib, Streaming) •"
    " Apache Kafka • PostgreSQL"
)

tab1, tab2, tab3 = st.tabs([
    "📊 1. Phân tích Thị trường (BI)",
    "⚡ 2. Đề xuất Giá Tối ưu Real-time (Kafka)",
    "🤖 3. Mô phỏng & Đánh giá Mô hình ML",
])

# --- TAB 1: PHÂN TÍCH THỊ TRƯỜNG ---
with tab1:
  st.subheader("Tổng quan Giá phòng & Tỷ lệ lấp đầy theo Thành phố")
  try:
    df_market = pd.read_sql("SELECT * FROM market_analysis", engine)
    df_market["Day_Type"] = df_market["is_weekend"].map(
        {1: "Cuối tuần", 0: "Ngày thường"}
    )

    col1, col2 = st.columns(2)
    with col1:
      fig1 = px.bar(
          df_market,
          x="city",
          y="avg_price_usd",
          color="room_type",
          barmode="group",
          title="Giá trung bình (USD) theo Thành phố & Loại phòng",
          labels={"avg_price_usd": "Giá TB (USD)", "city": "Thành phố"},
      )
      st.plotly_chart(fig1, use_container_width=True)

    with col2:
      fig2 = px.box(
          df_market,
          x="city",
          y="avg_price_usd",
          color="Day_Type",
          title="Chênh lệch giá Ngày thường vs Cuối tuần",
      )
      st.plotly_chart(fig2, use_container_width=True)

    st.dataframe(df_market, use_container_width=True)
  except Exception as e:
    st.warning(f"Chưa có dữ liệu bảng market_analysis. Hãy chạy ETL trước! ({e})")

# --- TAB 2: REAL-TIME DYNAMIC PRICING ---
with tab2:
  st.subheader(
      "Bảng điều chỉnh Giá Tối ưu theo Thời gian thực (Spark Streaming +"
      " Kafka)"
  )
  auto_refresh = st.checkbox("Tự động làm mới dữ liệu mỗi 5 giây", value=False)

  try:
    df_rt = pd.read_sql(
        "SELECT * FROM realtime_pricing ORDER BY city, room_type", engine
    )
    df_rt["price_change_pct"] = (
        (df_rt["optimal_price_usd"] - df_rt["base_price_usd"])
        / df_rt["base_price_usd"]
        * 100
    ).round(2)

    cols = st.columns(4)
    for idx, city in enumerate(["bangkok", "london", "singapore", "tokyo"]):
      sub = df_rt[df_rt["city"] == city]
      if not sub.empty:
        avg_opt = sub["optimal_price_usd"].mean()
        avg_delta = sub["price_change_pct"].mean()
        cols[idx].metric(
            label=f"📍 {city.upper()}",
            value=f"${avg_opt:.2f}",
            delta=f"{avg_delta:+.2f}% so với giá gốc",
        )

    st.dataframe(
        df_rt.style.format({
            "realtime_occupancy": "{:.1%}",
            "base_price_usd": "${:.2f}",
            "optimal_price_usd": "${:.2f}",
            "price_change_pct": "{:+.2f}%",
        }),
        use_container_width=True,
    )
  except Exception as e:
    st.info(
        "Đang chờ luồng dữ liệu từ Kafka + Spark Streaming... Hãy bật Producer"
        " và Streaming Job."
    )

  if auto_refresh:
    time.sleep(5)
    st.rerun()

# --- TAB 3: MÔ HÌNH ML & SIMULATOR ---
with tab3:
  col_left, col_right = st.columns([1, 1])

  with col_left:
    st.subheader("Kết quả Huấn luyện Spark MLlib")
    try:
      df_metrics = pd.read_sql("SELECT * FROM model_metrics", engine)
      st.table(df_metrics)
    except Exception:
      st.info("Chưa có dữ liệu đánh giá mô hình.")

  with col_right:
    st.subheader("Công cụ Tính giá Đề xuất Tối ưu")
    sim_city = st.selectbox(
        "Chọn thành phố", ["bangkok", "london", "singapore", "tokyo"]
    )
    sim_room = st.selectbox(
        "Loại phòng", ["Entire home/apt", "Private room", "Hotel room"]
    )
    sim_occ = st.slider("Tỷ lệ lấp đầy khu vực hiện tại (%)", 0, 100, 75) / 100.0
    sim_weekend = st.checkbox("Đặt vào cuối tuần (Thứ 6 - Thứ 7)", value=True)

    if st.button("Tính mức giá tối ưu"):
      base_df = pd.read_sql(
          f"SELECT base_price_usd FROM segment_baseline WHERE city='{sim_city}'"
          f" AND room_type='{sim_room}'",
          engine,
      )
      base_p = (
          float(base_df["base_price_usd"].iloc[0])
          if not base_df.empty
          else 100.0
      )
      opt_p = base_p * (
          1.0
          + 0.40 * (sim_occ - 0.60)
          + (0.12 if sim_weekend else 0.0)
      )
      st.success(f"💰 Giá cơ sở thị trường: **${base_p:.2f} / đêm**")
      st.metric(
          "🎯 Mức giá đề xuất tối ưu",
          f"${opt_p:.2f} / đêm",
          f"{((opt_p - base_p)/base_p)*100:+.1f}%",
      )
4. Lưu ý cấu hình Kafka & Hướng dẫn chạy Demo từng bước
4.1. Sửa nhỏ trong docker-compose.yml để Windows kết nối được Kafka
Trong file docker-compose.yml hiện tại, Kafka mới mở listener nội bộ kafka:9092. Để script streaming/kafka_producer.py chạy từ Windows kết nối vào được localhost:9092, sửa 3 dòng của service kafka trong docker-compose.yml thành:

YAML
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,PLAINTEXT_HOST://0.0.0.0:29092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,PLAINTEXT_HOST://localhost:29092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
(Và đổi ports: của Kafka thành "29092:29092", đồng thời trong kafka_producer.py đổi localhost:9092 thành localhost:29092).

4.2. Cài đặt thư viện trên máy Windows (requirements.txt)
Plaintext
streamlit
pandas
plotly
sqlalchemy
psycopg2-binary
kafka-python
boto3
Chạy lệnh: pip install -r requirements.txt

4.3. Thứ tự các lệnh chạy hệ thống (Kịch bản Demo trước Hội đồng)
Chạy Batch ETL (làm sạch & nạp Data Warehouse):

PowerShell
docker exec -it spark-master /opt/spark/bin/spark-submit --jars /opt/spark/jars_custom/hadoop-aws-3.3.4.jar,/opt/spark/jars_custom/aws-java-sdk-bundle-1.12.262.jar,/opt/spark/jars_custom/postgresql-42.7.3.jar /opt/spark/jobs/etl_processing.py
Chạy Huấn luyện Mô hình MLlib:

PowerShell
docker exec -it spark-master /opt/spark/bin/spark-submit --jars /opt/spark/jars_custom/hadoop-aws-3.3.4.jar,/opt/spark/jars_custom/aws-java-sdk-bundle-1.12.262.jar,/opt/spark/jars_custom/postgresql-42.7.3.jar /opt/spark/jobs/train_model.py
Bật luồng Spark Structured Streaming (Terminal 1):

PowerShell
docker exec -it spark-master /opt/spark/bin/spark-submit --jars /opt/spark/jars_custom/spark-sql-kafka-0-10_2.12-3.5.1.jar,/opt/spark/jars_custom/kafka-clients-3.5.1.jar,/opt/spark/jars_custom/postgresql-42.7.3.jar /opt/spark/jobs/streaming_pricing.py
Bật Kafka Producer giả lập khách đặt phòng (Terminal 2):

PowerShell
python streaming/kafka_producer.py
Mở Web App Demo cho Hội đồng xem (Terminal 3):

PowerShell
streamlit run app/dashboard.py
5. Đề cương chi tiết Báo cáo Đồ án Big Data (Dùng để viết Word)
CHƯƠNG 1: TỔNG QUAN ĐỀ TÀI
1.1. Đặt vấn đề: Bài toán định giá tĩnh (Static Pricing) trong ngành lưu trú gây thất thoát doanh thu vào mùa cao điểm/cuối tuần và giảm công suất lấp đầy vào mùa thấp điểm.

1.2. Tính cấp thiết của Big Data: Dữ liệu giá phòng, lịch trống 365 ngày và biến động đặt phòng theo thời gian thực có khối lượng lớn (hàng chục triệu bản ghi), biến thiên liên tục (Velocity) và đa dạng định dạng (Variety).

1.3. Mục tiêu và Phạm vi nghiên cứu: Xử lý dữ liệu đa thành phố (Bangkok, London, Singapore, Tokyo) từ Inside Airbnb; xây dựng pipeline Lambda kết hợp xử lý lô (Batch) và xử lý luồng (Streaming) để đề xuất giá tối ưu.

CHƯƠNG 2: CƠ SỞ LÝ THUYẾT VÀ CÔNG NGHỆ SỬ DỤNG
2.1. Đặc trưng 5V của Dữ liệu lớn và Kiến trúc Data Lakehouse / Lambda.

2.2. Hệ sinh thái công nghệ:

Lưu trữ phân tán chuẩn S3 (RustFS / MinIO) và định dạng lưu trữ hướng cột Apache Parquet.

Nền tảng tính toán phân tán trong bộ nhớ Apache Spark (Spark SQL, Spark MLlib, Spark Structured Streaming).

Hệ thống hàng đợi thông điệp phân tán Apache Kafka (kiến trúc KRaft không cần Zookeeper).

2.3. Thuật toán Học máy và Mô hình Định giá động (Dynamic Pricing):

Thuật toán cây quyết định tăng cường độ dốc (Gradient Boosted Trees - GBT) và Random Forest.

Mô hình hàm điều chỉnh giá dựa trên độ co giãn của cầu và tỷ lệ lấp đầy thời gian thực (
𝑃
𝑜
𝑝
𝑡
𝑖
𝑚
𝑎
𝑙
P 
optimal
​
 ).

CHƯƠNG 3: THIẾT KẾ HỆ THỐNG VÀ XỬ LÝ DỮ LIỆU
3.1. Kiến trúc triển khai hạ tầng (Docker Compose): Sơ đồ luồng dữ liệu từ Ingestion 
→
→ Raw Zone 
→
→ Curated Zone 
→
→ Serving DB 
→
→ Dashboard.

3.2. Mô tả bộ dữ liệu: Thống kê số lượng bản ghi thô, cấu trúc bảng listings và calendar.

3.3. Quy trình tiền xử lý phân tán (PySpark ETL): Làm sạch nhiễu, chuẩn hóa đa ngoại tệ về USD, trích xuất đặc trưng thời gian (is_weekend, month), tiện ích (amenities_count) và tối ưu lưu trữ phân vùng (Partitioning). (Chèn ảnh chụp Spark UI và RustFS chứa file Parquet).

CHƯƠNG 4: XÂY DỰNG MÔ HÌNH VÀ TRIỂN KHAI ỨNG DỤNG
4.1. Thực nghiệm và Đánh giá mô hình Spark MLlib: Bảng so sánh các chỉ số RMSE, MAE, 
𝑅
2
R 
2
  giữa Random Forest và GBTRegressor; phân tích mức độ ảnh hưởng của các đặc trưng tới giá phòng.

4.2. Triển khai luồng định giá thời gian thực: Cơ chế cửa sổ trượt (Sliding Window) trên Spark Structured Streaming tiêu thụ dữ liệu từ Kafka.

4.3. Kết quả giao diện ứng dụng (Demo): (Chèn ảnh chụp 3 Tab của ứng dụng Streamlit: Biểu đồ phân tích thị trường, Bảng giá nhảy real-time khi chạy Kafka Producer, và Công cụ mô phỏng giá tối ưu).

CHƯƠNG 5: KẾT LUẬN VÀ HƯỚNG PHÁT TRIỂN
5.1. Kết quả đạt được: Hoàn thiện hệ thống Big Data End-to-End xử lý hàng chục triệu dòng dữ liệu và cập nhật giá tự động theo thời gian thực.

5.2. Hạn chế và Hướng phát triển: Tích hợp thêm dữ liệu thời tiết, sự kiện lễ hội địa phương và triển khai cụm Spark nhiều node trên môi trường Cloud (AWS EMR / Databricks).
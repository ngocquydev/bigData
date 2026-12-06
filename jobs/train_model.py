"""Giai đoạn 4 - Huấn luyện & đánh giá mô hình dự đoán giá bằng Spark MLlib.

So sánh RandomForestRegressor vs GBTRegressor, ghi chỉ số (RMSE, MAE, R2) vào
PostgreSQL (model_metrics), ghi độ quan trọng đặc trưng (feature_importance) và
lưu mô hình tốt nhất lên Data Lake (s3a://datalake/models/best_pricing_model).
"""

import time

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

TARGET_SAMPLE_ROWS = 1_000_000  # đủ đại diện, tránh OOM trên Docker Desktop

spark = (
    SparkSession.builder.appName("AirbnbMLlibTraining")
    .master("spark://spark-master:7077")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "password123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.executor.memory", "3g")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("s3a://datalake/processed/hotel_pricing.parquet")
total = df.count()
fraction = min(1.0, TARGET_SAMPLE_ROWS / max(total, 1))
print(f"===> TONG {total:,} DONG - LAY MAU fraction={fraction:.4f}")

# Lấy mẫu phân tầng theo thành phố để giữ tỷ lệ giữa các thị trường
cities = [r["city"] for r in df.select("city").distinct().collect()]
sample_df = (
    df.sampleBy("city", fractions={c: fraction for c in cities}, seed=42)
    .select(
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
    )
    .na.drop()
)

train_df, test_df = sample_df.randomSplit([0.8, 0.2], seed=42)
train_df = train_df.cache()
test_df = test_df.cache()
print(f"===> TRAIN: {train_df.count():,} | TEST: {test_df.count():,}")

# Feature pipeline
city_indexer = StringIndexer(inputCol="city", outputCol="city_idx", handleInvalid="keep")
room_indexer = StringIndexer(inputCol="room_type", outputCol="room_idx", handleInvalid="keep")
encoder = OneHotEncoder(inputCols=["city_idx", "room_idx"], outputCols=["city_vec", "room_vec"])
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

rf = RandomForestRegressor(featuresCol="features", labelCol="label", numTrees=30, maxDepth=8, seed=42)
gbt = GBTRegressor(featuresCol="features", labelCol="label", maxIter=30, maxDepth=6, seed=42)

evaluators = {
    m: RegressionEvaluator(labelCol="label", predictionCol="prediction", metricName=m)
    for m in ("rmse", "mae", "r2")
}

results = []
best = {"rmse": float("inf"), "model": None, "name": None, "preds": None}

for name, algo in [("RandomForest", rf), ("GBTRegressor", gbt)]:
    print(f"===> DANG HUAN LUYEN MO HINH: {name}...")
    t0 = time.time()
    model = Pipeline(stages=[city_indexer, room_indexer, encoder, assembler, algo]).fit(train_df)
    train_sec = time.time() - t0
    preds = model.transform(test_df)
    rmse, mae, r2 = (float(evaluators[m].evaluate(preds)) for m in ("rmse", "mae", "r2"))
    print(f"   [{name}] RMSE: {rmse:.2f} | MAE: {mae:.2f} | R2: {r2:.4f} | {train_sec:.0f}s")
    results.append((name, rmse, mae, r2, float(train_sec)))
    if rmse < best["rmse"]:
        best.update(rmse=rmse, model=model, name=name, preds=preds)

print(f"===> MO HINH TOT NHAT: {best['name']} (RMSE={best['rmse']:.2f})")
best["model"].write().overwrite().save("s3a://datalake/models/best_pricing_model")

# Độ quan trọng đặc trưng: map chỉ số vector -> tên đặc trưng qua metadata
attrs = best["preds"].schema["features"].metadata["ml_attr"]["attrs"]
idx_to_name = {a["idx"]: a["name"] for group in attrs.values() for a in group}
importances = best["model"].stages[-1].featureImportances.toArray()
fi_rows = sorted(
    ((best["name"], idx_to_name.get(i, f"f{i}"), float(v)) for i, v in enumerate(importances)),
    key=lambda r: -r[2],
)
for _, n, v in fi_rows[:10]:
    print(f"   {n:<35} {v:.4f}")

pg_url = "jdbc:postgresql://postgres:5432/pricing_db"
pg_properties = {"user": "admin", "password": "password123", "driver": "org.postgresql.Driver"}

spark.createDataFrame(results, ["model_name", "rmse", "mae", "r2_score", "train_seconds"]).write.jdbc(
    url=pg_url, table="model_metrics", mode="overwrite", properties=pg_properties
)
spark.createDataFrame(fi_rows, ["model_name", "feature", "importance"]).write.jdbc(
    url=pg_url, table="feature_importance", mode="overwrite", properties=pg_properties
)

print("===> HOAN TAT HUAN LUYEN VA LUU MO HINH THANH CONG! <===")
spark.stop()


"""
Phase 3: Feature Engineering Analysis & Statistical Validation
Calculates feature distributions, correlations, skewness, and validates candidate features
strictly on the training split (8,072,998 records).
"""
import sys
import os
import json
import math
from pathlib import Path

PROJECT_ROOT = Path("E:/Big Data Project")
sys.path.insert(0, str(PROJECT_ROOT))

os.environ["HADOOP_HOME"] = "E:\\hadoop"
os.environ["JAVA_HOME"] = "E:\\Java\\jdk-17"
current_path = os.environ.get("PATH", "")
if "E:\\hadoop\\bin" not in current_path:
    os.environ["PATH"] = f"E:\\hadoop\\bin;E:\\Java\\jdk-17\\bin;{current_path}"

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

def get_spark():
    temp_dir = str(PROJECT_ROOT / "data" / "temp")
    os.makedirs(temp_dir, exist_ok=True)
    return SparkSession.builder \
        .appName("Phase3FeatureAnalysis") \
        .master("local[4]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.local.dir", temp_dir) \
        .config("spark.sql.shuffle.partitions", 8) \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
        .config("spark.network.timeout", "800s") \
        .config("spark.executor.heartbeatInterval", "60s") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()

def main():
    spark = get_spark()
    train_path = "E:/Big Data Project/data/processed/train.parquet"
    train_df = spark.read.parquet(train_path)

    train_cnt = train_df.count()
    print(f"Training split records: {train_cnt:,}")

    # 1. Investigate Target Skewness: list_price vs log(list_price)
    print("\n--- 1. Target Skewness Analysis ---")
    price_stats = train_df.agg(
        F.skewness("list_price").alias("skew_raw_price"),
        F.kurtosis("list_price").alias("kurt_raw_price"),
        F.min("list_price").alias("min_raw_price"),
        F.max("list_price").alias("max_raw_price"),
        F.avg("list_price").alias("avg_raw_price"),
        F.percentile_approx("list_price", 0.5).alias("median_raw_price")
    ).collect()[0].asDict()

    train_df_log = train_df.withColumn("log_list_price", F.log(F.col("list_price")))
    log_price_stats = train_df_log.agg(
        F.skewness("log_list_price").alias("skew_log_price"),
        F.kurtosis("log_list_price").alias("kurt_log_price"),
        F.min("log_list_price").alias("min_log_price"),
        F.max("log_list_price").alias("max_log_price"),
        F.avg("log_list_price").alias("avg_log_price"),
        F.percentile_approx("log_list_price", 0.5).alias("median_log_price")
    ).collect()[0].asDict()

    print(f"Raw list_price Skewness: {price_stats['skew_raw_price']:.4f}, Kurtosis: {price_stats['kurt_raw_price']:.4f}")
    print(f"Log list_price Skewness: {log_price_stats['skew_log_price']:.4f}, Kurtosis: {log_price_stats['kurt_log_price']:.4f}")

    # 2. Distance to Major Texas Metros
    # Centroids:
    # Austin:      30.2672, -97.7431
    # Dallas:      32.7767, -96.7970
    # Houston:     29.7604, -95.3698
    # San Antonio: 29.4241, -98.4936
    # Haversine distance in miles:
    # d = 2 * R * asin(sqrt(sin^2(dlat/2) + cos(lat1)*cos(lat2)*sin^2(dlng/2)))
    # In PySpark:
    def haversine_dist(lat_col, lng_col, target_lat, target_lng):
        r = 3958.8  # Earth radius in miles
        dlat = F.radians(F.col(lat_col) - F.lit(target_lat))
        dlng = F.radians(F.col(lng_col) - F.lit(target_lng))
        a = F.sin(dlat / 2.0) ** 2 + F.cos(F.radians(F.lit(target_lat))) * F.cos(F.radians(F.col(lat_col))) * (F.sin(dlng / 2.0) ** 2)
        c = 2.0 * F.atan2(F.sqrt(a), F.sqrt(1.0 - a))
        return r * c

    # 3. Engineer and validate features on train
    df_feat = train_df \
        .withColumn("property_age", F.greatest(F.lit(0.0), F.lit(2026.0) - F.col("year_built"))) \
        .withColumn("is_new_construction", F.when(F.col("property_age") <= 1.0, 1).otherwise(0)) \
        .withColumn("bed_bath_ratio", F.col("beds") / F.greatest(F.col("baths"), F.lit(0.5))) \
        .withColumn("total_rooms", F.col("beds") + F.col("baths")) \
        .withColumn("sqft_per_room", F.col("sqft") / F.greatest(F.col("total_rooms"), F.lit(1.0))) \
        .withColumn("lot_sqft_is_missing", F.when(F.col("lot_sqft").isNull(), 1).otherwise(0)) \
        .withColumn("amenity_score", F.col("pool") + F.col("garage") + F.col("waterfront") + F.col("fireplace") + F.col("basement") + F.col("central_air")) \
        .withColumn("dist_to_austin", haversine_dist("lat", "lng", 30.2672, -97.7431)) \
        .withColumn("dist_to_dallas", haversine_dist("lat", "lng", 32.7767, -96.7970)) \
        .withColumn("dist_to_houston", haversine_dist("lat", "lng", 29.7604, -95.3698)) \
        .withColumn("dist_to_san_antonio", haversine_dist("lat", "lng", 29.4241, -98.4936)) \
        .withColumn("dist_to_nearest_metro", F.least(
            F.col("dist_to_austin"), F.col("dist_to_dallas"), F.col("dist_to_houston"), F.col("dist_to_san_antonio")
        )) \
        .withColumn("log_list_price", F.log(F.col("list_price")))

    print("\n--- 2. Engineered Numerical Features Summary ---")
    num_cols = [
        "property_age", "bed_bath_ratio", "total_rooms", "sqft_per_room",
        "amenity_score", "dist_to_austin", "dist_to_dallas", "dist_to_houston",
        "dist_to_san_antonio", "dist_to_nearest_metro"
    ]

    for c in num_cols:
        stats = df_feat.agg(
            F.min(c).alias("min"),
            F.max(c).alias("max"),
            F.round(F.avg(c), 2).alias("avg"),
            F.round(F.stddev(c), 2).alias("stddev"),
            F.round(F.percentile_approx(c, 0.5), 2).alias("median")
        ).collect()[0].asDict()
        print(f"  {c:22s}: Min={stats['min']:8.2f}, Max={stats['max']:8.2f}, Mean={stats['avg']:8.2f}, Median={stats['median']:8.2f}")

    # 4. Correlations with log_list_price
    print("\n--- 3. Correlations with log_list_price ---")
    corr_cols = [
        "sqft", "beds", "baths", "property_age", "total_rooms", "sqft_per_room",
        "hoa_fee", "amenity_score", "pool", "garage", "waterfront", "fireplace",
        "central_air", "dist_to_nearest_metro", "lat", "lng"
    ]
    corrs = {}
    for c in corr_cols:
        r = df_feat.stat.corr(c, "log_list_price")
        corrs[c] = round(r, 4)
        print(f"  Corr({c:22s}, log_list_price) = {r:+.4f}")

    # 5. Check High-Cardinality Frequency Encoding on Train
    print("\n--- 4. City and ZIP Frequency Distribution on Train ---")
    city_counts = train_df.filter(F.col("city").isNotNull()).groupBy("city").count()
    zip_counts = train_df.filter(F.col("zip").isNotNull()).groupBy("zip").count()

    print(f"  Distinct Cities in Train: {city_counts.count():,}")
    print(f"  Distinct ZIPs in Train:   {zip_counts.count():,}")

    # Top 15 cities cover what % of dataset?
    top15_cities = city_counts.orderBy(F.desc("count")).limit(15)
    top15_sum = top15_cities.agg(F.sum("count")).collect()[0][0]
    print(f"  Top 15 cities share: {top15_sum:,} ({top15_sum / train_cnt * 100:.2f}%)")

    # Top 50 cities share
    top50_cities = city_counts.orderBy(F.desc("count")).limit(50)
    top50_sum = top50_cities.agg(F.sum("count")).collect()[0][0]
    print(f"  Top 50 cities share: {top50_sum:,} ({top50_sum / train_cnt * 100:.2f}%)")

    # Top 100 ZIPs share
    top100_zips = zip_counts.orderBy(F.desc("count")).limit(100)
    top100_sum = top100_zips.agg(F.sum("count")).collect()[0][0]
    print(f"  Top 100 ZIPs share: {top100_sum:,} ({top100_sum / train_cnt * 100:.2f}%)")

    # Save analysis results
    results = {
        "target_skewness": {
            "raw_price": price_stats,
            "log_price": log_price_stats
        },
        "correlations_with_log_price": corrs,
        "location_coverage": {
            "top15_cities_pct": round(top15_sum / train_cnt * 100, 2),
            "top50_cities_pct": round(top50_sum / train_cnt * 100, 2),
            "top100_zips_pct": round(top100_sum / train_cnt * 100, 2)
        }
    }
    with open(PROJECT_ROOT / "data" / "processed" / "phase3_feature_analysis.json", "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)

    spark.stop()

if __name__ == "__main__":
    main()

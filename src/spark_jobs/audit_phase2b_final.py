"""
Phase 2B Final Audit & Accounting Reconciliation Script
Performs exhaustive checks on tasks 1-10.
"""
import sys
import os
import json
import time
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
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

def get_spark():
    temp_dir = str(PROJECT_ROOT / "data" / "temp")
    os.makedirs(temp_dir, exist_ok=True)
    return SparkSession.builder \
        .appName("Phase2BFinalAudit") \
        .master("local[4]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.local.dir", temp_dir) \
        .config("spark.sql.shuffle.partitions", 8) \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
        .config("spark.ui.enabled", "false") \
        .config("spark.network.timeout", "800s") \
        .config("spark.executor.heartbeatInterval", "60s") \
        .getOrCreate()

def main():
    spark = get_spark()
    schema = StructType([
        StructField("id", StringType(), True),
        StructField("street", StringType(), True),
        StructField("unit", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("zip", StringType(), True),
        StructField("lat", DoubleType(), True),
        StructField("lng", DoubleType(), True),
        StructField("property_type", StringType(), True),
        StructField("beds", DoubleType(), True),
        StructField("baths", DoubleType(), True),
        StructField("sqft", DoubleType(), True),
        StructField("lot_sqft", DoubleType(), True),
        StructField("year_built", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("list_price", DoubleType(), True),
        StructField("last_sold_price", DoubleType(), True),
        StructField("last_sold_date", StringType(), True),
        StructField("heating_type", StringType(), True),
        StructField("central_air", StringType(), True),
        StructField("hoa_fee", DoubleType(), True),
        StructField("pool", StringType(), True),
        StructField("garage", StringType(), True),
        StructField("waterfront", StringType(), True),
        StructField("fireplace", StringType(), True),
        StructField("basement", StringType(), True),
        StructField("listing_type", StringType(), True),
        StructField("parcel_apn", StringType(), True),
        StructField("county_fips", StringType(), True),
        StructField("source_count", IntegerType(), True)
    ])

    raw_csv_path = "E:/Big Data Project/realestatedataset-texas-2026-09.csv"
    df_raw = spark.read.option("header", "true").schema(schema).csv(raw_csv_path)

    valid_prop_types = [
        "single_family", "manufactured", "apartment", "townhouse",
        "condo", "land", "multi_family", "other"
    ]

    print("==================================================")
    print("TASK 1 & 2: RECONCILING EXCLUSION ACCOUNTING")
    print("==================================================")

    # 1. Raw count
    raw_count = df_raw.count()
    print(f"1. Total Raw CSV records: {raw_count:,}")

    # Build flags explicitly avoiding three-valued nulls
    # Note: is_erroneous_luxury as defined in cleaning.py had nulls when sqft is null on non-land!
    df_audit = df_raw.withColumn(
        "flag_malformed_type",
        (~F.col("property_type").isin(valid_prop_types)) | F.col("property_type").isNull()
    ).withColumn(
        "flag_out_of_state_coords",
        (F.col("lat") < 25.8) | (F.col("lat") > 36.5) | (F.col("lng") < -106.6) | (F.col("lng") > -93.5)
    ).withColumn(
        "flag_null_or_zero_price",
        F.col("list_price").isNull() | (F.col("list_price") <= 0)
    ).withColumn(
        "flag_sub_10k_price",
        (F.col("list_price") > 0) & (F.col("list_price") < 10000)
    ).withColumn(
        "raw_erroneous_luxury_expr",
        ((F.col("property_type") != "land") & (F.col("sqft") > 0) & ((F.col("list_price") / F.col("sqft")) > 5000.0)) |
        ((F.col("property_type") != "land") & (F.col("list_price") > 50000000.0) & ((F.col("sqft") < 1000.0) | F.col("sqft").isNull()))
    )

    # Categorize how raw_erroneous_luxury_expr evaluated:
    df_audit = df_audit.withColumn(
        "flag_luxury_true", F.coalesce(F.col("raw_erroneous_luxury_expr") == True, F.lit(False))
    ).withColumn(
        "flag_luxury_null", F.col("raw_erroneous_luxury_expr").isNull()
    )

    # Count mutually exclusive and overlapping sets
    # We want a waterfall decomposition of exclusions:
    # Hierarchy:
    # E1: Malformed type
    # E2: Out of state coordinates (not E1)
    # E3: Null or zero price (not E1, not E2)
    # E4: Sub 10k price (not E1, not E2, not E3)
    # E5: Confirmed erroneous luxury (not E1, not E2, not E3, not E4, flag_luxury_true)
    # E6: Null-evaluated luxury (silent drop due to sqft IS NULL on non-land) (not E1..E5, flag_luxury_null)
    
    waterfall = df_audit.withColumn(
        "exclusion_category",
        F.when(F.col("flag_malformed_type"), "1_malformed_property_type")
         .when(F.col("flag_out_of_state_coords"), "2_out_of_state_coordinates")
         .when(F.col("flag_null_or_zero_price"), "3_null_or_zero_list_price")
         .when(F.col("flag_sub_10k_price"), "4_sub_10k_nominal_price")
         .when(F.col("flag_luxury_true"), "5_erroneous_luxury_explicit")
         .when(F.col("flag_luxury_null"), "6_null_luxury_silent_drop_missing_sqft")
         .otherwise("0_retained")
    )

    waterfall_counts = waterfall.groupBy("exclusion_category").count().orderBy("exclusion_category").collect()
    print("\nWaterfall / Non-Overlapping Exclusion Decomposition:")
    total_excluded_waterfall = 0
    retained_waterfall = 0
    for row in waterfall_counts:
        cat = row["exclusion_category"]
        cnt = row["count"]
        pct = (cnt / raw_count) * 100
        print(f"  {cat}: {cnt:,} ({pct:.2f}%)")
        if cat != "0_retained":
            total_excluded_waterfall += cnt
        else:
            retained_waterfall = cnt

    print(f"\nSum of non-overlapping exclusions: {total_excluded_waterfall:,}")
    print(f"Retained in waterfall: {retained_waterfall:,}")
    print(f"Total check: {retained_waterfall + total_excluded_waterfall:,} == {raw_count:,}")

    # Check overlaps between individual conditions
    print("\nIndividual Condition Counts (Independent, with overlaps):")
    ind_counts = df_audit.agg(
        F.sum(F.when(F.col("flag_malformed_type"), 1).otherwise(0)).alias("malformed_type"),
        F.sum(F.when(F.col("flag_out_of_state_coords"), 1).otherwise(0)).alias("out_of_state_coords"),
        F.sum(F.when(F.col("flag_null_or_zero_price"), 1).otherwise(0)).alias("null_or_zero_price"),
        F.sum(F.when(F.col("flag_sub_10k_price"), 1).otherwise(0)).alias("sub_10k_price"),
        F.sum(F.when(F.col("flag_luxury_true"), 1).otherwise(0)).alias("luxury_true"),
        F.sum(F.when(F.col("flag_luxury_null"), 1).otherwise(0)).alias("luxury_null_sqft")
    ).collect()[0].asDict()

    for k, v in ind_counts.items():
        print(f"  {k}: {v:,}")

    print("\n==================================================")
    print("TASK 4 & 5: VERIFY SPLITS AND PARCEL GROUPING")
    print("==================================================")
    processed_dir = PROJECT_ROOT / "data" / "processed"
    train_df = spark.read.parquet(str(processed_dir / "train.parquet"))
    val_df = spark.read.parquet(str(processed_dir / "val.parquet"))
    test_df = spark.read.parquet(str(processed_dir / "test.parquet"))
    full_df = spark.read.parquet(str(processed_dir / "cleaned_dataset.parquet"))

    train_cnt = train_df.count()
    val_cnt = val_df.count()
    test_cnt = test_df.count()
    full_cnt = full_df.count()

    print(f"Train count: {train_cnt:,} ({train_cnt/full_cnt*100:.2f}%)")
    print(f"Val count:   {val_cnt:,} ({val_cnt/full_cnt*100:.2f}%)")
    print(f"Test count:  {test_cnt:,} ({test_cnt/full_cnt*100:.2f}%)")
    print(f"Combined sum of splits: {train_cnt + val_cnt + test_cnt:,}")
    print(f"Cleaned dataset count:  {full_cnt:,}")
    print(f"Matches exact: {train_cnt + val_cnt + test_cnt == full_cnt}")

    # Parcel apn audit
    print("\nChecking parcel_apn handling:")
    train_null_apn = train_df.filter(F.col("parcel_apn").isNull()).count()
    val_null_apn = val_df.filter(F.col("parcel_apn").isNull()).count()
    test_null_apn = test_df.filter(F.col("parcel_apn").isNull()).count()
    print(f"  Train null APNs: {train_null_apn:,}")
    print(f"  Val null APNs:   {val_null_apn:,}")
    print(f"  Test null APNs:  {test_null_apn:,}")

    # Confirm distinct parcel overlap
    train_apns = train_df.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()
    val_apns = val_df.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()
    test_apns = test_df.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()

    ol_tv = train_apns.join(val_apns, on="parcel_apn", how="inner").count()
    ol_tt = train_apns.join(test_apns, on="parcel_apn", how="inner").count()
    ol_vt = val_apns.join(test_apns, on="parcel_apn", how="inner").count()
    print(f"  Parcel overlap Train/Val: {ol_tv}")
    print(f"  Parcel overlap Train/Test: {ol_tt}")
    print(f"  Parcel overlap Val/Test: {ol_vt}")

    # Confirm distinct id overlap (for null parcel_apn records)
    train_ids = train_df.filter(F.col("parcel_apn").isNull()).select("id").distinct()
    val_ids = val_df.filter(F.col("parcel_apn").isNull()).select("id").distinct()
    test_ids = test_df.filter(F.col("parcel_apn").isNull()).select("id").distinct()

    ol_id_tv = train_ids.join(val_ids, on="id", how="inner").count()
    ol_id_tt = train_ids.join(test_ids, on="id", how="inner").count()
    ol_id_vt = val_ids.join(test_ids, on="id", how="inner").count()
    print(f"  ID overlap for null-APN Train/Val: {ol_id_tv}")
    print(f"  ID overlap for null-APN Train/Test: {ol_id_tt}")
    print(f"  ID overlap for null-APN Val/Test: {ol_id_vt}")

    print("\n==================================================")
    print("TASK 7: CATEGORICAL COLUMNS AUDIT")
    print("==================================================")
    cat_cols = ["property_type", "status", "city", "zip", "heating_type", "listing_type", "state"]
    print("Distinct values and null counts for categorical features in cleaned dataset:")
    for col_name in cat_cols:
        null_c = full_df.filter(F.col(col_name).isNull()).count()
        dist_c = full_df.select(col_name).distinct().count()
        print(f"  {col_name}: {null_c:,} nulls, {dist_c:,} distinct values")

    print("\n==================================================")
    print("TASK 8: AMENITIES & HOA TRANSFORMATIONS")
    print("==================================================")
    amenities = ["pool", "garage", "waterfront", "fireplace", "basement", "central_air"]
    for col_name in amenities:
        distinct_vals = [r[0] for r in full_df.select(col_name).distinct().collect()]
        print(f"  {col_name} distinct values: {distinct_vals}")

    hoa_stats = full_df.agg(
        F.min("hoa_fee").alias("min_hoa"),
        F.max("hoa_fee").alias("max_hoa"),
        F.round(F.avg("hoa_fee"), 2).alias("avg_hoa"),
        F.round(F.percentile_approx("hoa_fee", 0.5), 2).alias("median_hoa")
    ).collect()[0].asDict()
    print(f"  HOA fee statistics: {hoa_stats}")

    print("\n==================================================")
    print("TASK 9: PARQUET SCHEMAS MATCHING")
    print("==================================================")
    schemas_match = (
        (train_df.schema == val_df.schema) and
        (train_df.schema == test_df.schema) and
        (train_df.schema == full_df.schema)
    )
    print(f"All Parquet schemas match identically: {schemas_match}")

    print("\n==================================================")
    print("TASK 10: ORIGINAL CSV IMMUTABILITY")
    print("==================================================")
    raw_file = Path(raw_csv_path)
    print(f"Path: {raw_file}")
    print(f"Exists: {raw_file.exists()}")
    print(f"Size: {raw_file.stat().st_size:,} bytes")
    print(f"Matches expected 2,007,481,815: {raw_file.stat().st_size == 2007481815}")

    spark.stop()

if __name__ == "__main__":
    main()

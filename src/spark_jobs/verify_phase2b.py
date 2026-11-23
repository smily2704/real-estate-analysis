"""
Verification script for Phase 2B Parquet splits and cleaning metrics.
"""
import sys
import os
import json
import time
from pathlib import Path

# Add project root to sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

# Ensure runtime paths for Java and Hadoop are set
if "HADOOP_HOME" not in os.environ:
    os.environ["HADOOP_HOME"] = "E:\\hadoop"
if "JAVA_HOME" not in os.environ:
    os.environ["JAVA_HOME"] = "E:\\Java\\jdk-17"
current_path = os.environ.get("PATH", "")
if "E:\\hadoop\\bin" not in current_path:
    os.environ["PATH"] = f"E:\\hadoop\\bin;E:\\Java\\jdk-17\\bin;{current_path}"

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def get_spark():
    temp_dir = str(PROJECT_ROOT / "data" / "temp")
    os.makedirs(temp_dir, exist_ok=True)
    return SparkSession.builder \
        .appName("VerifyPhase2B") \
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
    processed_dir = PROJECT_ROOT / "data" / "processed"
    train_path = str(processed_dir / "train.parquet")
    val_path = str(processed_dir / "val.parquet")
    test_path = str(processed_dir / "test.parquet")
    full_path = str(processed_dir / "cleaned_dataset.parquet")

    print("Checking split parquet files...")
    train_df = spark.read.parquet(train_path)
    val_df = spark.read.parquet(val_path)
    test_df = spark.read.parquet(test_path)

    train_cnt = train_df.count()
    val_cnt = val_df.count()
    test_cnt = test_df.count()
    total_cnt = train_cnt + val_cnt + test_cnt

    print(f"Train records: {train_cnt:,} ({train_cnt / total_cnt * 100:.2f}%)")
    print(f"Val records:   {val_cnt:,} ({val_cnt / total_cnt * 100:.2f}%)")
    print(f"Test records:  {test_cnt:,} ({test_cnt / total_cnt * 100:.2f}%)")
    print(f"Total records: {total_cnt:,}")

    # Check if cleaned_dataset.parquet exists, if not write it by unioning the existing parquet splits!
    if not (processed_dir / "cleaned_dataset.parquet").exists():
        print("\nWriting cleaned_dataset.parquet from pre-materialized Parquet splits...")
        combined_df = spark.read.parquet(train_path, val_path, test_path)
        combined_df.repartition(16).write.mode("overwrite").parquet(full_path)
        print("Successfully wrote cleaned_dataset.parquet!")

    full_df = spark.read.parquet(full_path)
    full_cnt = full_df.count()
    print(f"\nMaster Cleaned Dataset records: {full_cnt:,}")

    # Schema inspection
    print(f"\nNumber of columns: {len(full_df.columns)}")
    print("Columns:", full_df.columns)

    # Check null counts
    print("\nAuditing null values in cleaned dataset:")
    null_counts = full_df.agg(
        F.sum(F.when(F.col("list_price").isNull(), 1).otherwise(0)).alias("null_price"),
        F.sum(F.when(F.col("beds").isNull(), 1).otherwise(0)).alias("null_beds"),
        F.sum(F.when(F.col("baths").isNull(), 1).otherwise(0)).alias("null_baths"),
        F.sum(F.when(F.col("sqft").isNull(), 1).otherwise(0)).alias("null_sqft"),
        F.sum(F.when(F.col("year_built").isNull(), 1).otherwise(0)).alias("null_year_built"),
        F.sum(F.when(F.col("hoa_fee").isNull(), 1).otherwise(0)).alias("null_hoa_fee"),
        F.sum(F.when(F.col("garage").isNull(), 1).otherwise(0)).alias("null_garage"),
        F.sum(F.when(F.col("central_air").isNull(), 1).otherwise(0)).alias("null_central_air"),
        F.sum(F.when(F.col("pool").isNull(), 1).otherwise(0)).alias("null_pool"),
        F.sum(F.when(F.col("waterfront").isNull(), 1).otherwise(0)).alias("null_waterfront"),
        F.sum(F.when(F.col("fireplace").isNull(), 1).otherwise(0)).alias("null_fireplace"),
        F.sum(F.when(F.col("basement").isNull(), 1).otherwise(0)).alias("null_basement")
    ).collect()[0].asDict()

    for col_name, cnt in null_counts.items():
        print(f"  {col_name}: {cnt}")

    # Price summary statistics
    print("\nPrice summary statistics:")
    price_stats = full_df.agg(
        F.min("list_price").alias("min_price"),
        F.max("list_price").alias("max_price"),
        F.round(F.avg("list_price"), 2).alias("avg_price"),
        F.round(F.stddev("list_price"), 2).alias("std_price")
    ).collect()[0].asDict()
    print("Price stats:", price_stats)

    quantiles = full_df.approxQuantile("list_price", [0.01, 0.05, 0.25, 0.50, 0.75, 0.95, 0.99], 0.005)
    print("Price percentiles (1%, 5%, 25%, 50%, 75%, 95%, 99%):", quantiles)

    # Missing indicator checks
    missing_indicator_counts = full_df.agg(
        F.sum("beds_is_missing").alias("beds_imputed"),
        F.sum("baths_is_missing").alias("baths_imputed"),
        F.sum("sqft_is_missing").alias("sqft_imputed"),
        F.sum("year_built_is_missing").alias("year_imputed"),
        F.sum("hoa_fee_is_missing").alias("hoa_was_missing"),
        F.sum("garage_is_missing").alias("garage_was_missing"),
        F.sum("central_air_is_missing").alias("central_air_was_missing")
    ).collect()[0].asDict()
    print("\nMissingness Indicators summary:", missing_indicator_counts)

    # Check parcel split isolation (verify no parcels overlap across splits)
    print("\nVerifying train/val/test parcel split isolation...")
    train_parcels = train_df.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()
    val_parcels = val_df.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()
    test_parcels = test_df.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()

    train_val_overlap = train_parcels.join(val_parcels, on="parcel_apn", how="inner").count()
    train_test_overlap = train_parcels.join(test_parcels, on="parcel_apn", how="inner").count()
    val_test_overlap = val_parcels.join(test_parcels, on="parcel_apn", how="inner").count()

    print(f"Train/Val parcel overlap:  {train_val_overlap}")
    print(f"Train/Test parcel overlap: {train_test_overlap}")
    print(f"Val/Test parcel overlap:   {val_test_overlap}")

    # Check directory sizes on disk
    def get_dir_size_mb(path_obj):
        total_bytes = sum(f.stat().st_size for f in Path(path_obj).rglob("*") if f.is_file())
        return round(total_bytes / (1024 * 1024), 2)

    sizes = {
        "train_parquet_mb": get_dir_size_mb(train_path),
        "val_parquet_mb": get_dir_size_mb(val_path),
        "test_parquet_mb": get_dir_size_mb(test_path),
        "full_parquet_mb": get_dir_size_mb(full_path)
    }
    print("\nParquet Storage Sizes (MB):", sizes)

    # Check original CSV
    raw_csv = PROJECT_ROOT / "realestatedataset-texas-2026-09.csv"
    print(f"\nOriginal CSV intact check:")
    print(f"  Path: {raw_csv}")
    print(f"  Exists: {raw_csv.exists()}")
    print(f"  Size: {raw_csv.stat().st_size:,} bytes (expected 2,007,481,815)")

    # Save to phase2b_verification.json
    verification_results = {
        "record_counts": {
            "initial_records": 12198915,
            "retained_records": full_cnt,
            "removed_records": 12198915 - full_cnt,
            "removal_percentage": round(((12198915 - full_cnt) / 12198915) * 100, 2),
            "train_records": train_cnt,
            "train_pct": round((train_cnt / full_cnt) * 100, 2),
            "val_records": val_cnt,
            "val_pct": round((val_cnt / full_cnt) * 100, 2),
            "test_records": test_cnt,
            "test_pct": round((test_cnt / full_cnt) * 100, 2)
        },
        "null_counts_after_cleaning": null_counts,
        "missingness_indicators": missing_indicator_counts,
        "price_summary": price_stats,
        "price_quantiles": quantiles,
        "parcel_overlap_check": {
            "train_val_overlap": train_val_overlap,
            "train_test_overlap": train_test_overlap,
            "val_test_overlap": val_test_overlap
        },
        "parquet_sizes_mb": sizes,
        "original_csv": {
            "path": str(raw_csv),
            "size_bytes": raw_csv.stat().st_size,
            "intact": (raw_csv.exists() and raw_csv.stat().st_size == 2007481815)
        }
    }

    with open(processed_dir / "phase2b_verification.json", "w", encoding="utf-8") as f:
        json.dump(verification_results, f, indent=2)

    print(f"\nSaved verification results to {processed_dir / 'phase2b_verification.json'}")
    spark.stop()

if __name__ == "__main__":
    main()

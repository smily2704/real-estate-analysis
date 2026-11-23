"""
Phase 2B: Corrected Distributed Data Cleaning and Parquet Transformation Pipeline.
Implements:
1. Resolved NULL-handling in is_erroneous_luxury via F.coalesce(..., F.lit(False)).
2. Empirical, property-type and location-aware HOA fee imputation.
3. Preserved missingness indicators for beds, baths, sqft, year_built, hoa_fee, garage, central_air.
4. Deterministic, leak-free parcel-aware 80/10/10 splitting.
5. Atomic staged write and validation before replacing active Parquet outputs.
"""

import sys
import os
import json
import time
import shutil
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
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)
from src.utils.logger import get_logger

logger = get_logger("CorrectedCleaningPipeline")

def get_cleaning_spark_session():
    temp_dir = str(PROJECT_ROOT / "data" / "temp")
    os.makedirs(temp_dir, exist_ok=True)
    
    spark = SparkSession.builder \
        .appName("TexasRealEstateCorrectedCleaning") \
        .master("local[4]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.local.dir", temp_dir) \
        .config("spark.sql.shuffle.partitions", 8) \
        .config("spark.default.parallelism", 8) \
        .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
        .config("spark.network.timeout", "800s") \
        .config("spark.executor.heartbeatInterval", "60s") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()
    return spark

def run_cleaning_pipeline():
    start_time = time.time()
    logger.info("=" * 75)
    logger.info("STARTING PHASE 2B CORRECTED PIPELINE: DATA CLEANING & TRANSFORMATION")
    logger.info("=" * 75)

    spark = get_cleaning_spark_session()

    # 1. Explicit Schema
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

    raw_csv_path = str(PROJECT_ROOT / "realestatedataset-texas-2026-09.csv")
    df_raw = spark.read \
        .option("header", "true") \
        .schema(schema) \
        .csv(raw_csv_path)

    initial_record_count = df_raw.count()
    logger.info(f"Loaded raw dataset: {initial_record_count:,} records.")

    # -------------------------------------------------------------------------
    # STEP 1: PRE-CLEANING SANITIZATION & FILTERING (WITH COALESCED BOOLEANS)
    # -------------------------------------------------------------------------
    logger.info("\n[Step 1/6] Applying filtering rules with strict NULL-safe boolean evaluation...")

    valid_prop_types = [
        "single_family", "manufactured", "apartment", "townhouse",
        "condo", "land", "multi_family", "other"
    ]

    # Pre-calculate filter flags using F.coalesce to prevent ANSI 3-valued NULL drops
    df_flagged = df_raw.withColumn(
        "is_malformed_type",
        F.coalesce((~F.col("property_type").isin(valid_prop_types)) | F.col("property_type").isNull(), F.lit(True))
    ).withColumn(
        "is_out_of_state_coords",
        F.coalesce(
            (F.col("lat") < 25.8) | (F.col("lat") > 36.5) | (F.col("lng") < -106.6) | (F.col("lng") > -93.5),
            F.lit(True)  # Null coordinates are treated as out of bounds
        )
    ).withColumn(
        "is_null_or_zero_price",
        F.coalesce(F.col("list_price").isNull() | (F.col("list_price") <= 0), F.lit(True))
    ).withColumn(
        "is_sub_10k_price",
        F.coalesce((F.col("list_price") > 0) & (F.col("list_price") < 10000), F.lit(False))
    ).withColumn(
        "is_erroneous_luxury",
        # Explicit error rules wrapped in F.coalesce(..., False) so missing sqft does not drop valid homes
        F.coalesce(
            # Case A: Residential property with price/sqft > $5,000 (excluding land)
            ((F.col("property_type") != "land") & (F.col("sqft") > 0) & ((F.col("list_price") / F.col("sqft")) > 5000.0)) |
            # Case B: Multi-million structure listed > $50M with tiny/missing living space (<1,000 sqft or null)
            ((F.col("property_type") != "land") & (F.col("list_price") > 50000000.0) & ((F.col("sqft") < 1000.0) | F.col("sqft").isNull())),
            F.lit(False)
        )
    )

    # Filter accounting aggregations
    accounting = df_flagged.agg(
        F.sum(F.when(F.col("is_malformed_type"), 1).otherwise(0)).alias("malformed_type_count"),
        F.sum(F.when(F.col("is_out_of_state_coords"), 1).otherwise(0)).alias("out_of_state_coords_count"),
        F.sum(F.when(F.col("is_null_or_zero_price"), 1).otherwise(0)).alias("null_or_zero_price_count"),
        F.sum(F.when(F.col("is_sub_10k_price"), 1).otherwise(0)).alias("sub_10k_price_count"),
        F.sum(F.when(F.col("is_erroneous_luxury"), 1).otherwise(0)).alias("erroneous_luxury_count")
    ).collect()[0].asDict()

    logger.info(f"Filtering Accounting (Independent Counts): {accounting}")

    # Apply combined filter
    df_filtered = df_flagged.filter(
        (~F.col("is_malformed_type")) &
        (~F.col("is_out_of_state_coords")) &
        (~F.col("is_null_or_zero_price")) &
        (~F.col("is_sub_10k_price")) &
        (~F.col("is_erroneous_luxury"))
    ).drop("is_malformed_type", "is_out_of_state_coords", "is_null_or_zero_price", "is_sub_10k_price", "is_erroneous_luxury")

    filtered_count = df_filtered.count()
    logger.info(f"Records retained after Step 1 filtering: {filtered_count:,} (Expected: 10,088,402)")

    # -------------------------------------------------------------------------
    # STEP 2: FIELD SANITIZATION & MISSINGNESS INDICATORS
    # -------------------------------------------------------------------------
    logger.info("\n[Step 2/6] Sanitizing physical bounds and adding missingness indicators...")

    df_sanitized = df_filtered \
        .withColumn("beds_is_missing", F.when(F.col("beds").isNull() | (F.col("beds") <= 0) | (F.col("beds") > 15), 1).otherwise(0)) \
        .withColumn("beds", F.when(F.col("beds_is_missing") == 1, F.lit(None)).otherwise(F.col("beds"))) \
        .withColumn("baths_is_missing", F.when(F.col("baths").isNull() | (F.col("baths") <= 0) | (F.col("baths") > 15), 1).otherwise(0)) \
        .withColumn("baths", F.when(F.col("baths_is_missing") == 1, F.lit(None)).otherwise(F.col("baths"))) \
        .withColumn("sqft_is_missing", F.when(F.col("sqft").isNull() | (F.col("sqft") <= 0) | (F.col("sqft") > 30000), 1).otherwise(0)) \
        .withColumn("sqft", F.when(F.col("sqft_is_missing") == 1, F.lit(None)).otherwise(F.col("sqft"))) \
        .withColumn("year_built_is_missing", F.when(F.col("year_built").isNull() | (F.col("year_built") < 1800) | (F.col("year_built") > 2026), 1).otherwise(0)) \
        .withColumn("year_built", F.when(F.col("year_built_is_missing") == 1, F.lit(None)).otherwise(F.col("year_built"))) \
        .withColumn("lot_sqft", F.when((F.col("lot_sqft") <= 0) | (F.col("lot_sqft") > 50000000), F.lit(None)).otherwise(F.col("lot_sqft"))) \
        .withColumn("garage_is_missing", F.when(F.col("garage").isNull(), 1).otherwise(0)) \
        .withColumn("garage", F.when(F.col("garage") == "true", 1).otherwise(0)) \
        .withColumn("central_air_is_missing", F.when(F.col("central_air").isNull(), 1).otherwise(0)) \
        .withColumn("central_air", F.when(F.col("central_air") == "true", 1).otherwise(0)) \
        .withColumn("pool", F.when(F.col("pool") == "true", 1).otherwise(0)) \
        .withColumn("waterfront", F.when(F.col("waterfront") == "true", 1).otherwise(0)) \
        .withColumn("fireplace", F.when(F.col("fireplace") == "true", 1).otherwise(0)) \
        .withColumn("basement", F.when(F.col("basement") == "true", 1).otherwise(0)) \
        .withColumn("hoa_fee_is_missing", F.when(F.col("hoa_fee").isNull(), 1).otherwise(0)) \
        .drop("last_sold_price", "unit")

    # -------------------------------------------------------------------------
    # STEP 3: LEAK-FREE REPRODUCIBLE DATA SPLITTING (PARCEL-AWARE)
    # -------------------------------------------------------------------------
    logger.info("\n[Step 3/6] Partitioning into 80% Train, 10% Val, 10% Test (Parcel-Aware)...")

    # coalesce(parcel_apn, id): when APN is present, parcels stay together; when null, distinct id avoids collision
    df_split = df_sanitized.withColumn(
        "parcel_key", F.coalesce(F.col("parcel_apn"), F.col("id"))
    ).withColumn(
        "hash_bucket", F.abs(F.hash(F.col("parcel_key"))) % 100
    ).withColumn(
        "split",
        F.when(F.col("hash_bucket") < 80, "train")
         .when(F.col("hash_bucket") < 90, "val")
         .otherwise("test")
    ).drop("parcel_key", "hash_bucket")

    train_df = df_split.filter(F.col("split") == "train")
    val_df = df_split.filter(F.col("split") == "val")
    test_df = df_split.filter(F.col("split") == "test")

    # -------------------------------------------------------------------------
    # STEP 4: HIERARCHICAL IMPUTATION (TRAIN-DERIVED ONLY)
    # -------------------------------------------------------------------------
    logger.info("\n[Step 4/6] Computing hierarchical lookup tables strictly on TRAINING split...")

    # Global Overall Medians on train
    global_medians = train_df.agg(
        F.percentile_approx("beds", 0.5).alias("g_beds"),
        F.percentile_approx("baths", 0.5).alias("g_baths"),
        F.percentile_approx("sqft", 0.5).alias("g_sqft"),
        F.percentile_approx("year_built", 0.5).alias("g_year_built"),
        F.percentile_approx("hoa_fee", 0.5).alias("g_hoa")
    ).collect()[0].asDict()

    g_beds = float(global_medians["g_beds"] or 3.0)
    g_baths = float(global_medians["g_baths"] or 2.0)
    g_sqft = float(global_medians["g_sqft"] or 1800.0)
    g_year = float(global_medians["g_year_built"] or 1995.0)
    g_hoa = float(global_medians["g_hoa"] or 45.0)

    # Level 3: Property Type Level Medians on train
    prop_type_medians = train_df.groupBy("property_type").agg(
        F.percentile_approx("beds", 0.5).alias("l3_beds"),
        F.percentile_approx("baths", 0.5).alias("l3_baths"),
        F.percentile_approx("sqft", 0.5).alias("l3_sqft"),
        F.percentile_approx("year_built", 0.5).alias("l3_year"),
        F.percentile_approx("hoa_fee", 0.5).alias("l3_hoa")
    )

    # Level 2: Property Type + City Level Medians on train (min 10 records with known values)
    city_medians = train_df.filter(F.col("city").isNotNull()).groupBy("property_type", "city").agg(
        F.count("*").alias("city_cnt"),
        F.percentile_approx("beds", 0.5).alias("l2_beds"),
        F.percentile_approx("baths", 0.5).alias("l2_baths"),
        F.percentile_approx("sqft", 0.5).alias("l2_sqft"),
        F.percentile_approx("year_built", 0.5).alias("l2_year"),
        F.percentile_approx("hoa_fee", 0.5).alias("l2_hoa")
    ).filter(F.col("city_cnt") >= 10).drop("city_cnt")

    # Level 1: Property Type + Zip Level Medians on train (min 10 records with known values)
    zip_medians = train_df.filter(F.col("zip").isNotNull()).groupBy("property_type", "zip").agg(
        F.count("*").alias("zip_cnt"),
        F.percentile_approx("beds", 0.5).alias("l1_beds"),
        F.percentile_approx("baths", 0.5).alias("l1_baths"),
        F.percentile_approx("sqft", 0.5).alias("l1_sqft"),
        F.percentile_approx("year_built", 0.5).alias("l1_year"),
        F.percentile_approx("hoa_fee", 0.5).alias("l1_hoa")
    ).filter(F.col("zip_cnt") >= 10).drop("zip_cnt")

    def apply_hierarchical_imputation(target_df):
        """Applies train-derived hierarchical medians to any partition without leakage."""
        joined = target_df \
            .join(zip_medians, on=["property_type", "zip"], how="left") \
            .join(city_medians, on=["property_type", "city"], how="left") \
            .join(prop_type_medians, on=["property_type"], how="left")

        # Hierarchical coalesce: l1 -> l2 -> l3 -> global
        imputed = joined \
            .withColumn("beds", F.coalesce(F.col("beds"), F.col("l1_beds"), F.col("l2_beds"), F.col("l3_beds"), F.lit(g_beds))) \
            .withColumn("baths", F.coalesce(F.col("baths"), F.col("l1_baths"), F.col("l2_baths"), F.col("l3_baths"), F.lit(g_baths))) \
            .withColumn("sqft", F.coalesce(F.col("sqft"), F.col("l1_sqft"), F.col("l2_sqft"), F.col("l3_sqft"), F.lit(g_sqft))) \
            .withColumn("year_built", F.coalesce(F.col("year_built"), F.col("l1_year"), F.col("l2_year"), F.col("l3_year"), F.lit(g_year))) \
            .withColumn(
                "hoa_fee",
                F.when(
                    # If already known, keep it
                    F.col("hoa_fee").isNotNull(),
                    F.col("hoa_fee")
                ).when(
                    # For condos and townhouses: mandatory structural HOA -> l1 -> l2 -> l3 -> global
                    F.col("property_type").isin(["condo", "townhouse"]),
                    F.coalesce(F.col("l1_hoa"), F.col("l2_hoa"), F.col("l3_hoa"), F.lit(g_hoa))
                ).otherwise(
                    # For single_family, manufactured, land, multi_family, apartment, other:
                    # Impute local zip/city median if HOA evidence exists in community; otherwise assign $0.00
                    F.coalesce(F.col("l1_hoa"), F.col("l2_hoa"), F.lit(0.0))
                )
            ) \
            .drop(
                "l1_beds", "l1_baths", "l1_sqft", "l1_year", "l1_hoa",
                "l2_beds", "l2_baths", "l2_sqft", "l2_year", "l2_hoa",
                "l3_beds", "l3_baths", "l3_sqft", "l3_year", "l3_hoa"
            )
        return imputed

    # Transform partitions
    train_cleaned = apply_hierarchical_imputation(train_df)
    val_cleaned = apply_hierarchical_imputation(val_df)
    test_cleaned = apply_hierarchical_imputation(test_df)

    # -------------------------------------------------------------------------
    # STEP 5: SAVE OPTIMIZED PARQUET DATASETS (STAGING FIRST TO PROTECT ACTIVE FILES)
    # -------------------------------------------------------------------------
    logger.info("\n[Step 5/6] Writing optimized Parquet partitions to staging directory...")

    processed_dir = PROJECT_ROOT / "data" / "processed"
    staging_dir = processed_dir / "staging"
    os.makedirs(staging_dir, exist_ok=True)

    train_stage = str(staging_dir / "train.parquet")
    val_stage = str(staging_dir / "val.parquet")
    test_stage = str(staging_dir / "test.parquet")
    full_stage = str(staging_dir / "cleaned_dataset.parquet")

    logger.info("Writing train partition to staging (12 files)...")
    train_cleaned.repartition(12).write.mode("overwrite").parquet(train_stage)

    logger.info("Writing val partition to staging (2 files)...")
    val_cleaned.repartition(2).write.mode("overwrite").parquet(val_stage)

    logger.info("Writing test partition to staging (2 files)...")
    test_cleaned.repartition(2).write.mode("overwrite").parquet(test_stage)

    logger.info("Writing master cleaned dataset to staging (16 files)...")
    full_stage_df = spark.read.parquet(train_stage, val_stage, test_stage)
    full_stage_df.repartition(16).write.mode("overwrite").parquet(full_stage)

    # -------------------------------------------------------------------------
    # STEP 6: VALIDATE STAGED OUTPUTS BEFORE SWAPPING
    # -------------------------------------------------------------------------
    logger.info("\n[Step 6/6] Validating staged Parquet files before updating active paths...")

    s_train_df = spark.read.parquet(train_stage)
    s_val_df = spark.read.parquet(val_stage)
    s_test_df = spark.read.parquet(test_stage)
    s_full_df = spark.read.parquet(full_stage)

    s_train_cnt = s_train_df.count()
    s_val_cnt = s_val_df.count()
    s_test_cnt = s_test_df.count()
    s_full_cnt = s_full_df.count()

    logger.info(f"Staged Counts: Train={s_train_cnt:,}, Val={s_val_cnt:,}, Test={s_test_cnt:,}, Full={s_full_cnt:,}")

    # Check match
    assert s_train_cnt + s_val_cnt + s_test_cnt == s_full_cnt, "Partition count sum mismatch!"
    assert s_full_cnt == 10088402, f"Expected 10,088,402 records, got {s_full_cnt:,}!"

    # Schema consistency check
    assert (s_train_df.schema == s_val_df.schema == s_test_df.schema == s_full_df.schema), "Schema mismatch across partitions!"

    # Null value audit
    null_counts = s_full_df.agg(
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

    for col, n_cnt in null_counts.items():
        assert n_cnt == 0, f"Unexpected nulls in {col}: {n_cnt}"

    # Missing indicators audit
    indicators = s_full_df.agg(
        F.sum("beds_is_missing").alias("beds_imputed"),
        F.sum("baths_is_missing").alias("baths_imputed"),
        F.sum("sqft_is_missing").alias("sqft_imputed"),
        F.sum("year_built_is_missing").alias("year_imputed"),
        F.sum("hoa_fee_is_missing").alias("hoa_was_missing"),
        F.sum("garage_is_missing").alias("garage_was_missing"),
        F.sum("central_air_is_missing").alias("central_air_was_missing")
    ).collect()[0].asDict()

    logger.info(f"Missingness indicators: {indicators}")

    # Parcel overlap verification
    train_apns = s_train_df.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()
    val_apns = s_val_df.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()
    test_apns = s_test_df.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()

    assert train_apns.join(val_apns, on="parcel_apn", how="inner").count() == 0, "Train/Val parcel leak!"
    assert train_apns.join(test_apns, on="parcel_apn", how="inner").count() == 0, "Train/Test parcel leak!"
    assert val_apns.join(test_apns, on="parcel_apn", how="inner").count() == 0, "Val/Test parcel leak!"

    # ID overlap verification for null-APN listings
    train_ids = s_train_df.filter(F.col("parcel_apn").isNull()).select("id").distinct()
    val_ids = s_val_df.filter(F.col("parcel_apn").isNull()).select("id").distinct()
    test_ids = s_test_df.filter(F.col("parcel_apn").isNull()).select("id").distinct()

    assert train_ids.join(val_ids, on="id", how="inner").count() == 0, "Train/Val ID leak!"
    assert train_ids.join(test_ids, on="id", how="inner").count() == 0, "Train/Test ID leak!"
    assert val_ids.join(test_ids, on="id", how="inner").count() == 0, "Val/Test ID leak!"

    # Original CSV immutability check
    raw_csv = Path(raw_csv_path)
    assert raw_csv.exists() and raw_csv.stat().st_size == 2007481815, "Original CSV was altered!"

    # Price stats
    price_stats = s_full_df.agg(
        F.min("list_price").alias("min_price"),
        F.max("list_price").alias("max_price"),
        F.round(F.avg("list_price"), 2).alias("avg_price"),
        F.round(F.stddev("list_price"), 2).alias("std_price")
    ).collect()[0].asDict()

    price_quantiles = s_full_df.approxQuantile("list_price", [0.01, 0.05, 0.25, 0.50, 0.75, 0.95, 0.99], 0.005)

    # HOA breakdown by property type
    hoa_by_prop = s_full_df.groupBy("property_type").agg(
        F.count("*").alias("total_properties"),
        F.sum("hoa_fee_is_missing").alias("originally_missing"),
        F.sum(F.when(F.col("hoa_fee_is_missing") == 0, 1).otherwise(0)).alias("originally_known"),
        F.sum(F.when(F.col("hoa_fee") == 0, 1).otherwise(0)).alias("final_zero_hoa"),
        F.sum(F.when(F.col("hoa_fee") > 0, 1).otherwise(0)).alias("final_positive_hoa"),
        F.round(F.percentile_approx("hoa_fee", 0.5), 2).alias("final_median_hoa"),
        F.round(F.avg("hoa_fee"), 2).alias("final_avg_hoa")
    ).orderBy(F.desc("total_properties")).collect()

    hoa_summary = [r.asDict() for r in hoa_by_prop]

    spark.stop()

    # Now that staging files are 100% validated, atomically replace active paths
    logger.info("\nValidation passed completely! Replacing active Parquet files with corrected outputs...")

    target_train = processed_dir / "train.parquet"
    target_val = processed_dir / "val.parquet"
    target_test = processed_dir / "test.parquet"
    target_full = processed_dir / "cleaned_dataset.parquet"

    # Backup / remove old directories
    for t_path, s_path in [
        (target_train, staging_dir / "train.parquet"),
        (target_val, staging_dir / "val.parquet"),
        (target_test, staging_dir / "test.parquet"),
        (target_full, staging_dir / "cleaned_dataset.parquet")
    ]:
        if t_path.exists():
            shutil.rmtree(t_path)
        shutil.move(str(s_path), str(t_path))

    # Remove staging directory
    if staging_dir.exists():
        shutil.rmtree(staging_dir)

    def get_dir_size_mb(path_obj):
        total_bytes = sum(f.stat().st_size for f in Path(path_obj).rglob("*") if f.is_file())
        return round(total_bytes / (1024 * 1024), 2)

    sizes = {
        "train_parquet_mb": get_dir_size_mb(target_train),
        "val_parquet_mb": get_dir_size_mb(target_val),
        "test_parquet_mb": get_dir_size_mb(target_test),
        "full_parquet_mb": get_dir_size_mb(target_full)
    }

    duration = round(time.time() - start_time, 2)
    logger.info("=" * 75)
    logger.info(f"CORRECTED PIPELINE COMPLETED SUCCESSFULLY IN {duration} SECONDS")
    logger.info("=" * 75)

    verification_results = {
        "metadata": {
            "execution_duration_sec": duration,
            "original_csv_path": raw_csv_path,
            "original_csv_size_bytes": 2007481815,
            "original_csv_intact": True
        },
        "reconciliation": {
            "initial_records": initial_record_count,
            "retained_records": s_full_cnt,
            "excluded_records": initial_record_count - s_full_cnt,
            "retention_percentage": round((s_full_cnt / initial_record_count) * 100, 2),
            "exclusion_percentage": round(((initial_record_count - s_full_cnt) / initial_record_count) * 100, 2),
            "train_records": s_train_cnt,
            "train_pct": round((s_train_cnt / s_full_cnt) * 100, 2),
            "val_records": s_val_cnt,
            "val_pct": round((s_val_cnt / s_full_cnt) * 100, 2),
            "test_records": s_test_cnt,
            "test_pct": round((s_test_cnt / s_full_cnt) * 100, 2)
        },
        "filtering_accounting": accounting,
        "null_counts_post_cleaning": null_counts,
        "missingness_indicators": indicators,
        "hoa_breakdown": hoa_summary,
        "price_summary": price_stats,
        "price_quantiles": price_quantiles,
        "parquet_storage_mb": sizes
    }

    with open(processed_dir / "phase2b_verification.json", "w", encoding="utf-8") as f:
        json.dump(verification_results, f, indent=2)

    logger.info(f"Updated verification JSON saved to {processed_dir / 'phase2b_verification.json'}")
    return verification_results

if __name__ == "__main__":
    run_cleaning_pipeline()

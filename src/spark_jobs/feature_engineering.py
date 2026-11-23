"""
Phase 3: Production-Grade Feature Engineering Pipeline for Texas Real Estate.
Implements:
1. Target transformation: log_list_price = log(list_price) with documented inverse exp().
2. Structural ratio features: property_age, is_new_construction, bed_bath_ratio,
   total_rooms, sqft_per_room, lot_to_living_ratio, amenity_score.
3. Spatial Haversine distance features to Austin, DFW, Houston, San Antonio, and dist_to_nearest_metro.
4. Market density / frequency encodings derived strictly on training split.
5. Top-50 city vocabulary binning and StringIndexers fitted strictly on training split.
6. Explicit One-Hot Encoded binary columns for property_type and status.
7. 100% leak-free transformation applied consistently to train, val, test.
8. Writes to data/processed/features/ keeping Phase 2B outputs untouched.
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
from pyspark.ml.feature import StringIndexer
from pyspark.ml import Pipeline
from src.utils.logger import get_logger

logger = get_logger("FeatureEngineeringPipeline")

def get_spark():
    temp_dir = str(PROJECT_ROOT / "data" / "temp")
    os.makedirs(temp_dir, exist_ok=True)
    
    spark = SparkSession.builder \
        .appName("Phase3FeatureEngineering") \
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

def run_feature_pipeline():
    start_time = time.time()
    logger.info("=" * 75)
    logger.info("STARTING PHASE 3: FEATURE ENGINEERING & DATASET PREPARATION")
    logger.info("=" * 75)

    spark = get_spark()

    processed_dir = PROJECT_ROOT / "data" / "processed"
    features_dir = processed_dir / "features"
    os.makedirs(features_dir, exist_ok=True)

    train_src = str(processed_dir / "train.parquet")
    val_src = str(processed_dir / "val.parquet")
    test_src = str(processed_dir / "test.parquet")

    logger.info("Loading existing Phase 2B Parquet splits...")
    train_df = spark.read.parquet(train_src)
    val_df = spark.read.parquet(val_src)
    test_df = spark.read.parquet(test_src)

    train_count = train_df.count()
    val_count = val_df.count()
    test_count = test_df.count()
    total_count = train_count + val_count + test_count

    logger.info(f"Loaded splits: Train={train_count:,}, Val={val_count:,}, Test={test_count:,}, Total={total_count:,}")
    assert total_count == 10088402, f"Expected 10,088,402 records, got {total_count:,}!"

    # -------------------------------------------------------------------------
    # STEP 1: COMPUTE TRANSFORMATION PARAMETERS STRICTLY ON TRAINING DATA
    # -------------------------------------------------------------------------
    logger.info("\n[Step 1/5] Deriving statistical parameters strictly from training partition...")

    # A. Market Density / Frequency Tables
    city_freq = train_df.filter(F.col("city").isNotNull()).groupBy("city").agg(
        (F.count("*") / F.lit(train_count)).alias("city_listing_density")
    )
    zip_freq = train_df.filter(F.col("zip").isNotNull()).groupBy("zip").agg(
        (F.count("*") / F.lit(train_count)).alias("zip_listing_density")
    )
    county_freq = train_df.filter(F.col("county_fips").isNotNull()).groupBy("county_fips").agg(
        (F.count("*") / F.lit(train_count)).alias("county_listing_density")
    )

    # B. Top-50 Most Populous Cities in Train
    top50_cities = [
        r[0] for r in train_df.filter(F.col("city").isNotNull()) \
            .groupBy("city").count().orderBy(F.desc("count")).limit(50).collect()
    ]
    logger.info(f"Learned Top 50 Cities from training set. Top 5: {top50_cities[:5]}")

    # C. Lot Size Hierarchical Median Tables (on train)
    g_lot = float(train_df.filter(F.col("lot_sqft").isNotNull()).agg(F.percentile_approx("lot_sqft", 0.5)).collect()[0][0] or 8712.0)
    
    prop_lot = train_df.filter(F.col("lot_sqft").isNotNull()).groupBy("property_type").agg(
        F.percentile_approx("lot_sqft", 0.5).alias("p_lot")
    )
    zip_lot = train_df.filter(F.col("lot_sqft").isNotNull() & F.col("zip").isNotNull()).groupBy("property_type", "zip").agg(
        F.count("*").alias("zip_lot_cnt"),
        F.percentile_approx("lot_sqft", 0.5).alias("z_lot")
    ).filter(F.col("zip_lot_cnt") >= 10).drop("zip_lot_cnt")

    # -------------------------------------------------------------------------
    # STEP 2: SPATIAL & STRUCTURAL FEATURE TRANSFORMATION FUNCTION
    # -------------------------------------------------------------------------
    logger.info("\n[Step 2/5] Constructing mathematical and spatial transformations...")

    def add_spatial_distance_features(df):
        r = 3958.8  # Earth radius in statute miles
        def haversine_to(target_lat, target_lng):
            dlat = F.radians(F.col("lat") - F.lit(target_lat))
            dlng = F.radians(F.col("lng") - F.lit(target_lng))
            a = F.sin(dlat / 2.0) ** 2 + F.cos(F.radians(F.lit(target_lat))) * F.cos(F.radians(F.col("lat"))) * (F.sin(dlng / 2.0) ** 2)
            c = 2.0 * F.atan2(F.sqrt(a), F.sqrt(1.0 - a))
            return F.round(r * c, 2)

        return df \
            .withColumn("dist_to_austin", haversine_to(30.2672, -97.7431)) \
            .withColumn("dist_to_dallas", haversine_to(32.7767, -96.7970)) \
            .withColumn("dist_to_houston", haversine_to(29.7604, -95.3698)) \
            .withColumn("dist_to_san_antonio", haversine_to(29.4241, -98.4936)) \
            .withColumn("dist_to_nearest_metro", F.least(
                F.col("dist_to_austin"), F.col("dist_to_dallas"), F.col("dist_to_houston"), F.col("dist_to_san_antonio")
            )) \
            .withColumn("is_metro_area", F.when(F.col("dist_to_nearest_metro") <= 30.0, 1).otherwise(0)) \
            .withColumn("is_rural", F.when(F.col("dist_to_nearest_metro") > 60.0, 1).otherwise(0))

    def transform_partition(df):
        # 1. Join training lookup statistics
        j = df \
            .join(city_freq, on="city", how="left") \
            .join(zip_freq, on="zip", how="left") \
            .join(county_freq, on="county_fips", how="left") \
            .join(zip_lot, on=["property_type", "zip"], how="left") \
            .join(prop_lot, on=["property_type"], how="left")

        # 2. Impute lot_sqft and create missingness indicator
        j = j \
            .withColumn("lot_sqft_is_missing", F.when(F.col("lot_sqft").isNull(), 1).otherwise(0)) \
            .withColumn("lot_sqft", F.coalesce(F.col("lot_sqft"), F.col("z_lot"), F.col("p_lot"), F.lit(g_lot))) \
            .drop("z_lot", "p_lot")

        # Fill null densities (for unseen cities/zips in val/test) with 0.0
        j = j \
            .withColumn("city_listing_density", F.coalesce(F.col("city_listing_density"), F.lit(0.0))) \
            .withColumn("zip_listing_density", F.coalesce(F.col("zip_listing_density"), F.lit(0.0))) \
            .withColumn("county_listing_density", F.coalesce(F.col("county_listing_density"), F.lit(0.0)))

        # 3. Structural & Ratio Features
        j = j \
            .withColumn("property_age", F.greatest(F.lit(0.0), F.lit(2026.0) - F.col("year_built"))) \
            .withColumn("is_new_construction", F.when(F.col("property_age") <= 1.0, 1).otherwise(0)) \
            .withColumn("bed_bath_ratio", F.round(F.col("beds") / F.greatest(F.col("baths"), F.lit(0.5)), 4)) \
            .withColumn("total_rooms", F.col("beds") + F.col("baths")) \
            .withColumn("sqft_per_room", F.round(F.col("sqft") / F.greatest(F.col("total_rooms"), F.lit(1.0)), 2)) \
            .withColumn("lot_to_living_ratio", F.round(F.col("lot_sqft") / F.col("sqft"), 4)) \
            .withColumn("amenity_score", F.col("pool") + F.col("garage") + F.col("waterfront") + F.col("fireplace") + F.col("basement") + F.col("central_air"))

        # 4. Spatial distance features
        j = add_spatial_distance_features(j)

        # 5. Distressed & Special Listing Flags
        distressed_types = ["auction", "foreclosure", "bank_owned"]
        j = j \
            .withColumn("is_distressed_listing", F.when(F.col("listing_type").isin(distressed_types), 1).otherwise(0)) \
            .withColumn("is_special_listing", F.when(F.col("listing_type").isNotNull(), 1).otherwise(0)) \
            .withColumn("has_previous_sale", F.when(F.col("last_sold_date").isNotNull(), 1).otherwise(0))

        # 6. Categoricals clean representation
        j = j \
            .withColumn("heating_type_clean", F.coalesce(F.col("heating_type"), F.lit("missing_or_none"))) \
            .withColumn(
                "top_city_clean",
                F.when(F.col("city").isin(top50_cities), F.col("city")).otherwise("other_city")
            )

        # 7. Target transformation: log(list_price)
        # Inverse: list_price = exp(log_list_price)
        j = j.withColumn("log_list_price", F.round(F.log(F.col("list_price")), 6))

        return j

    logger.info("Transforming train, val, and test partitions with training-derived lookups...")
    train_transformed = transform_partition(train_df)
    val_transformed = transform_partition(val_df)
    test_transformed = transform_partition(test_df)

    # -------------------------------------------------------------------------
    # STEP 3: CATEGORICAL ENCODING PIPELINE (FITTED STRICTLY ON TRAIN)
    # -------------------------------------------------------------------------
    logger.info("\n[Step 3/5] Fitting StringIndexers strictly on training data...")

    indexers = [
        StringIndexer(inputCol="property_type", outputCol="property_type_idx", handleInvalid="keep"),
        StringIndexer(inputCol="status", outputCol="status_idx", handleInvalid="keep"),
        StringIndexer(inputCol="heating_type_clean", outputCol="heating_type_idx", handleInvalid="keep"),
        StringIndexer(inputCol="top_city_clean", outputCol="top_city_idx", handleInvalid="keep")
    ]

    indexer_pipeline = Pipeline(stages=indexers)
    indexer_model = indexer_pipeline.fit(train_transformed)

    train_indexed = indexer_model.transform(train_transformed)
    val_indexed = indexer_model.transform(val_transformed)
    test_indexed = indexer_model.transform(test_transformed)

    # Explicit One-Hot Encoded Binary Indicator Columns
    valid_types = ["single_family", "manufactured", "apartment", "townhouse", "condo", "land", "multi_family", "other"]
    valid_statuses = ["active", "pending", "sold", "off_market", "coming_soon", "other"]

    def add_explicit_binary_ohe(df):
        d = df
        for pt in valid_types:
            d = d.withColumn(f"prop_type_{pt}", F.when(F.col("property_type") == pt, 1).otherwise(0))
        for st in valid_statuses:
            d = d.withColumn(f"status_{st}", F.when(F.col("status") == st, 1).otherwise(0))
        return d

    train_final = add_explicit_binary_ohe(train_indexed)
    val_final = add_explicit_binary_ohe(val_indexed)
    test_final = add_explicit_binary_ohe(test_indexed)

    # -------------------------------------------------------------------------
    # STEP 4: WRITE FEATURE PARQUET DATASETS
    # -------------------------------------------------------------------------
    logger.info("\n[Step 4/5] Writing ML-ready feature datasets to data/processed/features/...")

    train_feat_path = str(features_dir / "train_features.parquet")
    val_feat_path = str(features_dir / "val_features.parquet")
    test_feat_path = str(features_dir / "test_features.parquet")
    full_feat_path = str(features_dir / "features_dataset.parquet")

    logger.info("Writing train_features.parquet (repartitioned to 12 files)...")
    train_final.repartition(12).write.mode("overwrite").parquet(train_feat_path)

    logger.info("Writing val_features.parquet (repartitioned to 2 files)...")
    val_final.repartition(2).write.mode("overwrite").parquet(val_feat_path)

    logger.info("Writing test_features.parquet (repartitioned to 2 files)...")
    test_final.repartition(2).write.mode("overwrite").parquet(test_feat_path)

    logger.info("Writing consolidated features_dataset.parquet (16 files)...")
    full_feat_df = spark.read.parquet(train_feat_path, val_feat_path, test_feat_path)
    full_feat_df.repartition(16).write.mode("overwrite").parquet(full_feat_path)

    # -------------------------------------------------------------------------
    # STEP 5: VERIFICATION & AUDIT ACCOUNTING
    # -------------------------------------------------------------------------
    logger.info("\n[Step 5/5] Conducting complete validation and quality checks on feature datasets...")

    saved_train = spark.read.parquet(train_feat_path)
    saved_val = spark.read.parquet(val_feat_path)
    saved_test = spark.read.parquet(test_feat_path)
    saved_full = spark.read.parquet(full_feat_path)

    c_train = saved_train.count()
    c_val = saved_val.count()
    c_test = saved_test.count()
    c_full = saved_full.count()

    logger.info(f"Feature Record Counts: Train={c_train:,}, Val={c_val:,}, Test={c_test:,}, Full={c_full:,}")

    # 1. Assertions on counts
    assert c_train == train_count, f"Train count altered! {c_train} vs {train_count}"
    assert c_val == val_count, f"Val count altered! {c_val} vs {val_count}"
    assert c_test == test_count, f"Test count altered! {c_test} vs {test_count}"
    assert c_train + c_val + c_test == c_full, "Split sum does not equal full count!"
    assert c_full == 10088402, f"Total records altered! Expected 10,088,402, got {c_full}"

    # 2. Schema identity check
    assert (saved_train.schema == saved_val.schema == saved_test.schema == saved_full.schema), "Feature schema mismatch!"
    feature_columns = saved_full.columns
    logger.info(f"Total Columns in Feature Datasets: {len(feature_columns)}")

    # 3. Model Predictor Columns Null Check
    modeled_features = [
        # Structural
        "beds", "baths", "sqft", "lot_sqft", "year_built", "property_age",
        "is_new_construction", "bed_bath_ratio", "total_rooms", "sqft_per_room",
        "lot_to_living_ratio", "hoa_fee", "source_count",
        # Amenities
        "pool", "garage", "waterfront", "fireplace", "basement", "central_air", "amenity_score",
        # Spatial
        "lat", "lng", "dist_to_austin", "dist_to_dallas", "dist_to_houston", "dist_to_san_antonio",
        "dist_to_nearest_metro", "is_metro_area", "is_rural",
        # Market density
        "city_listing_density", "zip_listing_density", "county_listing_density",
        # Missingness indicators
        "beds_is_missing", "baths_is_missing", "sqft_is_missing", "year_built_is_missing",
        "lot_sqft_is_missing", "hoa_fee_is_missing", "garage_is_missing", "central_air_is_missing",
        "has_previous_sale",
        # Distressed
        "is_distressed_listing", "is_special_listing",
        # Indexed Categoricals
        "property_type_idx", "status_idx", "heating_type_idx", "top_city_idx",
        # One-Hot Encoded flags
        "prop_type_single_family", "prop_type_manufactured", "prop_type_apartment",
        "prop_type_townhouse", "prop_type_condo", "prop_type_land", "prop_type_multi_family", "prop_type_other",
        "status_active", "status_pending", "status_sold", "status_off_market", "status_coming_soon", "status_other",
        # Targets
        "list_price", "log_list_price"
    ]

    null_checks = saved_full.agg(*[
        F.sum(F.when(F.col(c).isNull() | F.isnan(c), 1).otherwise(0)).alias(c)
        for c in modeled_features
    ]).collect()[0].asDict()

    for col, null_val in null_checks.items():
        assert null_val == 0, f"Unexpected NULL or NaN in modeled feature '{col}': {null_val}"

    logger.info(f"Verified 0 NULLs and 0 NaNs across all {len(modeled_features)} modeled features and targets!")

    # 4. Parcel Contamination Verification
    train_apns = saved_train.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()
    val_apns = saved_val.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()
    test_apns = saved_test.filter(F.col("parcel_apn").isNotNull()).select("parcel_apn").distinct()

    assert train_apns.join(val_apns, on="parcel_apn", how="inner").count() == 0, "Train/Val parcel leak in features!"
    assert train_apns.join(test_apns, on="parcel_apn", how="inner").count() == 0, "Train/Test parcel leak in features!"
    assert val_apns.join(test_apns, on="parcel_apn", how="inner").count() == 0, "Val/Test parcel leak in features!"

    train_ids = saved_train.filter(F.col("parcel_apn").isNull()).select("id").distinct()
    val_ids = saved_val.filter(F.col("parcel_apn").isNull()).select("id").distinct()
    test_ids = saved_test.filter(F.col("parcel_apn").isNull()).select("id").distinct()

    assert train_ids.join(val_ids, on="id", how="inner").count() == 0, "Train/Val ID leak in features!"
    assert train_ids.join(test_ids, on="id", how="inner").count() == 0, "Train/Test ID leak in features!"
    assert val_ids.join(test_ids, on="id", how="inner").count() == 0, "Val/Test ID leak in features!"

    # 5. Check Original CSV and Phase 2B Files Immutability
    raw_csv = Path(PROJECT_ROOT / "realestatedataset-texas-2026-09.csv")
    assert raw_csv.exists() and raw_csv.stat().st_size == 2007481815, "Original CSV was altered!"

    # 6. File Sizes on Disk
    def get_dir_size_mb(path_obj):
        total_bytes = sum(f.stat().st_size for f in Path(path_obj).rglob("*") if f.is_file())
        return round(total_bytes / (1024 * 1024), 2)

    sizes = {
        "train_features_mb": get_dir_size_mb(train_feat_path),
        "val_features_mb": get_dir_size_mb(val_feat_path),
        "test_features_mb": get_dir_size_mb(test_feat_path),
        "full_features_mb": get_dir_size_mb(full_feat_path)
    }

    duration = round(time.time() - start_time, 2)
    logger.info("=" * 75)
    logger.info(f"PHASE 3 FEATURE PIPELINE COMPLETED SUCCESSFULLY IN {duration} SECONDS")
    logger.info("=" * 75)

    # Save Pipeline Verification Metadata
    verification_data = {
        "pipeline_metadata": {
            "execution_duration_sec": duration,
            "total_records": c_full,
            "total_columns": len(feature_columns),
            "modeled_features_count": len(modeled_features) - 2,  # minus 2 targets
            "targets": ["list_price", "log_list_price"],
            "target_inverse_formula": "list_price = exp(log_list_price)",
            "original_csv_size_bytes": 2007481815,
            "original_csv_intact": True
        },
        "split_counts": {
            "train_records": c_train,
            "train_pct": round(c_train / c_full * 100, 2),
            "val_records": c_val,
            "val_pct": round(c_val / c_full * 100, 2),
            "test_records": c_test,
            "test_pct": round(c_test / c_full * 100, 2)
        },
        "feature_columns_list": feature_columns,
        "modeled_features_list": modeled_features,
        "learned_parameters": {
            "top50_cities": top50_cities,
            "global_lot_sqft_median": g_lot,
            "string_indexers": ["property_type_idx", "status_idx", "heating_type_idx", "top_city_idx"]
        },
        "storage_sizes_mb": sizes
    }

    with open(features_dir / "phase3_verification.json", "w", encoding="utf-8") as f:
        json.dump(verification_data, f, indent=2)

    logger.info(f"Feature verification JSON saved to {features_dir / 'phase3_verification.json'}")
    spark.stop()
    return verification_data

if __name__ == "__main__":
    run_feature_pipeline()

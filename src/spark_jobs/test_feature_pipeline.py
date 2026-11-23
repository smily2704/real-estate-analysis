"""
Test feature engineering logic on train, val, and test splits.
Verifies fitting on train only and applying to val and test.
"""
import sys
import os
import json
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
from pyspark.ml.feature import StringIndexer, OneHotEncoder
from pyspark.ml import Pipeline

def get_spark():
    temp_dir = str(PROJECT_ROOT / "data" / "temp")
    os.makedirs(temp_dir, exist_ok=True)
    return SparkSession.builder \
        .appName("TestFeaturePipeline") \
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
    processed_dir = PROJECT_ROOT / "data" / "processed"
    
    train_df = spark.read.parquet(str(processed_dir / "train.parquet"))
    val_df = spark.read.parquet(str(processed_dir / "val.parquet"))
    test_df = spark.read.parquet(str(processed_dir / "test.parquet"))

    print(f"Train records: {train_df.count():,}")
    print(f"Val records:   {val_df.count():,}")
    print(f"Test records:  {test_df.count():,}")

    # 1. Haversine distance helper
    def add_spatial_features(df):
        r = 3958.8  # miles
        def dist_to(t_lat, t_lng):
            dlat = F.radians(F.col("lat") - F.lit(t_lat))
            dlng = F.radians(F.col("lng") - F.lit(t_lng))
            a = F.sin(dlat / 2.0) ** 2 + F.cos(F.radians(F.lit(t_lat))) * F.cos(F.radians(F.col("lat"))) * (F.sin(dlng / 2.0) ** 2)
            c = 2.0 * F.atan2(F.sqrt(a), F.sqrt(1.0 - a))
            return r * c

        return df \
            .withColumn("dist_to_austin", dist_to(30.2672, -97.7431)) \
            .withColumn("dist_to_dallas", dist_to(32.7767, -96.7970)) \
            .withColumn("dist_to_houston", dist_to(29.7604, -95.3698)) \
            .withColumn("dist_to_san_antonio", dist_to(29.4241, -98.4936)) \
            .withColumn("dist_to_nearest_metro", F.least(
                F.col("dist_to_austin"), F.col("dist_to_dallas"), F.col("dist_to_houston"), F.col("dist_to_san_antonio")
            )) \
            .withColumn("is_metro_area", F.when(F.col("dist_to_nearest_metro") <= 30.0, 1).otherwise(0)) \
            .withColumn("is_rural", F.when(F.col("dist_to_nearest_metro") > 60.0, 1).otherwise(0))

    # 2. Learn Frequency Encoded Tables Strictly from Train
    train_total = train_df.count()

    city_freq = train_df.filter(F.col("city").isNotNull()).groupBy("city").agg(
        (F.count("*") / F.lit(train_total)).alias("city_listing_density")
    )
    zip_freq = train_df.filter(F.col("zip").isNotNull()).groupBy("zip").agg(
        (F.count("*") / F.lit(train_total)).alias("zip_listing_density")
    )
    county_freq = train_df.filter(F.col("county_fips").isNotNull()).groupBy("county_fips").agg(
        (F.count("*") / F.lit(train_total)).alias("county_listing_density")
    )

    # Top 50 cities on train
    top50_city_list = [r[0] for r in train_df.filter(F.col("city").isNotNull()).groupBy("city").count().orderBy(F.desc("count")).limit(50).collect()]
    print(f"Top 50 Cities on Train extracted. Sample: {top50_city_list[:10]}")

    # Lot sqft hierarchical imputation tables (on train)
    g_lot = float(train_df.filter(F.col("lot_sqft").isNotNull()).agg(F.percentile_approx("lot_sqft", 0.5)).collect()[0][0] or 8712.0)
    
    prop_lot = train_df.filter(F.col("lot_sqft").isNotNull()).groupBy("property_type").agg(
        F.percentile_approx("lot_sqft", 0.5).alias("p_lot")
    )
    zip_lot = train_df.filter(F.col("lot_sqft").isNotNull() & F.col("zip").isNotNull()).groupBy("property_type", "zip").agg(
        F.count("*").alias("zip_lot_cnt"),
        F.percentile_approx("lot_sqft", 0.5).alias("z_lot")
    ).filter(F.col("zip_lot_cnt") >= 10).drop("zip_lot_cnt")

    def transform_partition(df):
        # 1. Join train-derived lookups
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
        j = add_spatial_features(j)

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
                F.when(F.col("city").isin(top50_city_list), F.col("city")).otherwise("other_city")
            )

        # 7. Targets
        j = j.withColumn("log_list_price", F.round(F.log(F.col("list_price")), 6))

        return j

    train_feat = transform_partition(train_df)
    val_feat = transform_partition(val_df)
    test_feat = transform_partition(test_df)

    # StringIndexers fitted strictly on train
    indexers = [
        StringIndexer(inputCol="property_type", outputCol="property_type_idx", handleInvalid="keep"),
        StringIndexer(inputCol="status", outputCol="status_idx", handleInvalid="keep"),
        StringIndexer(inputCol="heating_type_clean", outputCol="heating_type_idx", handleInvalid="keep"),
        StringIndexer(inputCol="top_city_clean", outputCol="top_city_idx", handleInvalid="keep")
    ]

    pipeline = Pipeline(stages=indexers)
    pipeline_model = pipeline.fit(train_feat)

    train_indexed = pipeline_model.transform(train_feat)
    val_indexed = pipeline_model.transform(val_feat)
    test_indexed = pipeline_model.transform(test_feat)

    # Expand property_type and status into explicit binary one-hot columns for maximum interoperability
    valid_types = ["single_family", "manufactured", "apartment", "townhouse", "condo", "land", "multi_family", "other"]
    valid_statuses = ["active", "pending", "sold", "off_market", "coming_soon", "other"]

    def add_explicit_ohe(df):
        d = df
        for pt in valid_types:
            d = d.withColumn(f"prop_type_{pt}", F.when(F.col("property_type") == pt, 1).otherwise(0))
        for st in valid_statuses:
            d = d.withColumn(f"status_{st}", F.when(F.col("status") == st, 1).otherwise(0))
        return d

    final_train = add_explicit_ohe(train_indexed)
    final_val = add_explicit_ohe(val_indexed)
    final_test = add_explicit_ohe(test_indexed)

    print("\nVerifying feature schema and sample counts:")
    print(f"Final Train Columns count: {len(final_train.columns)}")
    print(f"Final Val Columns count:   {len(final_val.columns)}")
    print(f"Final Test Columns count:  {len(final_test.columns)}")
    print("Schema match (train == val == test):", (final_train.schema == final_val.schema == final_test.schema))

    print("\nSample engineered features on train (first 3 rows):")
    sample_cols = [
        "list_price", "log_list_price", "property_age", "bed_bath_ratio", "total_rooms",
        "sqft_per_room", "lot_to_living_ratio", "amenity_score", "dist_to_nearest_metro",
        "city_listing_density", "zip_listing_density", "property_type_idx", "top_city_clean"
    ]
    final_train.select(sample_cols).show(3, truncate=False)

    spark.stop()

if __name__ == "__main__":
    main()

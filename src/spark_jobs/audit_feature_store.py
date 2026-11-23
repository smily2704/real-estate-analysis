"""
Audit script for Phase 3 Feature Store.
Reconciles column counts, modeled predictors, metadata, and formula implementations.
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

def main():
    spark = SparkSession.builder \
        .appName("Phase3Audit") \
        .master("local[4]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.local.dir", "E:/Big Data Project/data/temp") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()

    features_path = "E:/Big Data Project/data/processed/features/train_features.parquet"
    df = spark.read.parquet(features_path)

    cols = df.columns
    total_cols = len(cols)
    print(f"Total Columns in Parquet: {total_cols}")

    # Read phase3_verification.json
    with open("E:/Big Data Project/data/processed/features/phase3_verification.json", "r") as f:
        meta = json.load(f)

    modeled_list = meta["modeled_features_list"]
    print(f"Modeled features list in JSON length: {len(modeled_list)}")

    # Check targets in modeled list
    targets = [c for c in modeled_list if c in ["list_price", "log_list_price"]]
    print(f"Targets present in modeled_list in JSON: {targets}")
    
    # Exclude targets from predictors
    actual_predictors = [c for c in modeled_list if c not in ["list_price", "log_list_price"]]
    print(f"Actual predictor count (modeled_list minus targets): {len(actual_predictors)}")

    # Let's count categories in the report table:
    # Physical Dimensions: 6 (sqft, lot_sqft, beds, baths, total_rooms, sqft_per_room)
    # Property Age & Timing: 2 (year_built, property_age)
    # Ratios & Proportions: 2 (bed_bath_ratio, lot_to_living_ratio)
    # Financial & Syndication: 2 (hoa_fee, source_count)
    # Amenities: 7 (pool, garage, waterfront, fireplace, basement, central_air, amenity_score)
    # Spatial Coordinates: 2 (lat, lng)
    # Metro Distances: 5 (dist_to_austin, dist_to_dallas, dist_to_houston, dist_to_san_antonio, dist_to_nearest_metro)
    # Geographic Indicators: 2 (is_metro_area, is_rural)
    # Market Activity Densities: 3 (city_listing_density, zip_listing_density, county_listing_density)
    # Missingness Indicators: 9 (beds_is_missing, baths_is_missing, sqft_is_missing, year_built_is_missing, lot_sqft_is_missing, hoa_fee_is_missing, garage_is_missing, central_air_is_missing, has_previous_sale)
    # Listing Type Flags: 3 (is_new_construction, is_distressed_listing, is_special_listing)
    # Indexed Categoricals: 4 (property_type_idx, status_idx, heating_type_idx, top_city_idx)
    # Property Type One-Hot: 8 (prop_type_single_family, prop_type_manufactured, prop_type_apartment, prop_type_townhouse, prop_type_condo, prop_type_land, prop_type_multi_family, prop_type_other)
    # Status One-Hot: 6 (status_active, status_pending, status_sold, status_off_market, status_coming_soon, status_other)
    
    # Let's sum the table categories:
    table_sum = 6 + 2 + 2 + 2 + 7 + 2 + 5 + 2 + 3 + 9 + 3 + 4 + 8 + 6
    print(f"Sum of table categories in report: {table_sum}")

    # Now let's see which columns in actual_predictors match or differ!
    diff_predictors = set(actual_predictors) ^ set([
        "sqft", "lot_sqft", "beds", "baths", "total_rooms", "sqft_per_room",
        "year_built", "property_age",
        "bed_bath_ratio", "lot_to_living_ratio",
        "hoa_fee", "source_count",
        "pool", "garage", "waterfront", "fireplace", "basement", "central_air", "amenity_score",
        "lat", "lng",
        "dist_to_austin", "dist_to_dallas", "dist_to_houston", "dist_to_san_antonio", "dist_to_nearest_metro",
        "is_metro_area", "is_rural",
        "city_listing_density", "zip_listing_density", "county_listing_density",
        "beds_is_missing", "baths_is_missing", "sqft_is_missing", "year_built_is_missing", "lot_sqft_is_missing",
        "hoa_fee_is_missing", "garage_is_missing", "central_air_is_missing", "has_previous_sale",
        "is_new_construction", "is_distressed_listing", "is_special_listing",
        "property_type_idx", "status_idx", "heating_type_idx", "top_city_idx",
        "prop_type_single_family", "prop_type_manufactured", "prop_type_apartment", "prop_type_townhouse",
        "prop_type_condo", "prop_type_land", "prop_type_multi_family", "prop_type_other",
        "status_active", "status_pending", "status_sold", "status_off_market", "status_coming_soon", "status_other"
    ])
    print(f"Difference between actual_predictors and table: {diff_predictors}")

    # Now let's classify all 78 columns in the Parquet schema:
    targets = ["list_price", "log_list_price"]
    non_modeled_meta = [
        "id", "parcel_apn", "street", "state", "split",
        "city", "zip", "county_fips",
        "property_type", "status", "heating_type", "listing_type", "last_sold_date",
        "heating_type_clean", "top_city_clean"
    ]
    print(f"Non-modeled metadata columns count: {len(non_modeled_meta)}")
    print(f"Target columns count: {len(targets)}")
    
    modeled_in_schema = [c for c in cols if c not in targets and c not in non_modeled_meta]
    print(f"Modeled predictors directly in Parquet schema count: {len(modeled_in_schema)}")
    print(f"Total: {len(modeled_in_schema)} + {len(targets)} + {len(non_modeled_meta)} = {len(modeled_in_schema) + len(targets) + len(non_modeled_meta)} (Expected 78)")

    # Audit StringIndexer metadata
    print("\n--- Categorical Indexer Metadata Check ---")
    for col_name in ["property_type_idx", "status_idx", "heating_type_idx", "top_city_idx"]:
        field = df.schema[col_name]
        print(f"  Field: {col_name}, DataType: {field.dataType}, Metadata: {field.metadata}")

    # Check distinct values of indexers
    for col_name in ["property_type_idx", "status_idx", "heating_type_idx", "top_city_idx"]:
        distinct_vals = [r[0] for r in df.select(col_name).distinct().orderBy(col_name).collect()]
        print(f"  {col_name} distinct index values: {distinct_vals[:10]} ... (total {len(distinct_vals)})")

    # Audit property_age features
    print("\n--- Property Age Feature Audit ---")
    age_check = df.agg(
        F.min("year_built").alias("min_yr"),
        F.max("year_built").alias("max_yr"),
        F.min("property_age").alias("min_age"),
        F.max("property_age").alias("max_age"),
        F.sum("year_built_is_missing").alias("missing_year_cnt"),
        F.sum(F.when(F.col("property_age") == 31.0, 1).otherwise(0)).alias("age_is_median_31"),
        F.sum("is_new_construction").alias("new_constr_cnt")
    ).collect()[0].asDict()
    print("  Age & Year Built Stats:", age_check)

    # Audit Haversine formulas
    print("\n--- Geographic Haversine Distance Audit ---")
    geo_check = df.agg(
        F.min("lat").alias("min_lat"), F.max("lat").alias("max_lat"),
        F.min("lng").alias("min_lng"), F.max("lng").alias("max_lng"),
        F.min("dist_to_austin").alias("min_d_aus"), F.max("dist_to_austin").alias("max_d_aus"),
        F.min("dist_to_dallas").alias("min_d_dal"), F.max("dist_to_dallas").alias("max_d_dal"),
        F.min("dist_to_houston").alias("min_d_hou"), F.max("dist_to_houston").alias("max_d_hou"),
        F.min("dist_to_san_antonio").alias("min_d_sa"), F.max("dist_to_san_antonio").alias("max_d_sa"),
        F.min("dist_to_nearest_metro").alias("min_d_near"), F.max("dist_to_nearest_metro").alias("max_d_near"),
        F.sum("is_metro_area").alias("metro_cnt"),
        F.sum("is_rural").alias("rural_cnt")
    ).collect()[0].asDict()
    print("  Geo Distances Check:", geo_check)

    # Audit Target Transformation and Log-Normal Mean Adjustment
    print("\n--- Target Transformation & Variance Audit ---")
    log_stats = df.agg(
        F.min("list_price").alias("min_p"),
        F.max("list_price").alias("max_p"),
        F.min("log_list_price").alias("min_log_p"),
        F.max("log_list_price").alias("max_log_p"),
        F.avg("log_list_price").alias("mean_log_p"),
        F.variance("log_list_price").alias("var_log_p"),
        F.stddev("log_list_price").alias("std_log_p")
    ).collect()[0].asDict()
    print("  Log Target Stats:", log_stats)

    spark.stop()

if __name__ == "__main__":
    main()

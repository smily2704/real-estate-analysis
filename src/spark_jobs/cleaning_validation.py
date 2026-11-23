"""
Phase 2B Preparation: Deep Dive Investigations on Cleaning Decisions
Executes targeted PySpark queries across 12.2M records to validate:
1. Low-price listings ($0, <$10k, $10k-$25k)
2. High-price outliers ($5M, $10M, $20M, $50M, $100M)
3. Missing amenity patterns (pool, waterfront, fireplace, garage, central_air, basement)
4. HOA fee distribution and property-type associations
5. Numeric feature imputation distributions (beds, baths, sqft, year_built)
6. Cleaning decision matrix synthesis
"""

import sys
import os
import json
import time
from pathlib import Path

# Add project root to sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)
import pandas as pd

def run_investigations():
    start_time = time.time()
    print("=" * 70)
    print("STARTING DATA CLEANING VALIDATION & DEEP-DIVE INVESTIGATION")
    print("=" * 70)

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

    temp_dir = str(PROJECT_ROOT / "data" / "temp")
    os.makedirs(temp_dir, exist_ok=True)

    print("\n[Step 1/5] Initializing SparkSession...")
    spark = SparkSession.builder \
        .appName("CleaningValidation") \
        .master("local[4]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.local.dir", temp_dir) \
        .config("spark.sql.shuffle.partitions", 8) \
        .config("spark.default.parallelism", 8) \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()

    csv_path = str(PROJECT_ROOT / "realestatedataset-texas-2026-09.csv")
    df = spark.read \
        .option("header", "true") \
        .schema(schema) \
        .csv(csv_path)

    total_count = df.count()
    print(f"Total dataset records: {total_count:,}")

    # =========================================================================
    # INVESTIGATION 1: LOW-PRICE LISTINGS
    # =========================================================================
    print("\n[Step 2/5] Running Investigation 1: Low-Price Listings...")
    
    # Define brackets
    df_low = df.withColumn(
        "price_bracket",
        F.when(F.col("list_price") == 0, "1_exact_zero")
         .when((F.col("list_price") > 0) & (F.col("list_price") < 10000), "2_under_10k")
         .when((F.col("list_price") >= 10000) & (F.col("list_price") < 25000), "3_10k_to_25k")
         .otherwise("4_normal_or_null")
    )

    # Counts by bracket
    bracket_counts = df_low.groupBy("price_bracket").count().toPandas().set_index("price_bracket")["count"].to_dict()
    print("Price Bracket Counts:", bracket_counts)

    # Property type distribution by bracket
    prop_type_low = df_low.filter(F.col("price_bracket") != "4_normal_or_null") \
                          .groupBy("price_bracket", "property_type") \
                          .count() \
                          .orderBy("price_bracket", F.desc("count")) \
                          .toPandas()

    # Status distribution by bracket
    status_low = df_low.filter(F.col("price_bracket") != "4_normal_or_null") \
                       .groupBy("price_bracket", "status") \
                       .count() \
                       .orderBy("price_bracket", F.desc("count")) \
                       .toPandas()

    # Top cities by bracket
    cities_low = df_low.filter(F.col("price_bracket") != "4_normal_or_null") \
                       .groupBy("price_bracket", "city") \
                       .count() \
                       .orderBy("price_bracket", F.desc("count")) \
                       .toPandas()

    # Sqft stats by bracket
    sqft_low = df_low.filter(F.col("price_bracket") != "4_normal_or_null") \
                     .groupBy("price_bracket") \
                     .agg(
                         F.count("*").alias("total_in_bracket"),
                         F.sum(F.when(F.col("sqft").isNull(), 1).otherwise(0)).alias("sqft_null_count"),
                         F.round(F.avg("sqft"), 1).alias("avg_sqft"),
                         F.round(F.min("sqft"), 1).alias("min_sqft"),
                         F.round(F.max("sqft"), 1).alias("max_sqft")
                     ).toPandas()

    # Sample rows from each bracket
    sample_exact_zero = df.filter(F.col("list_price") == 0) \
                          .select("id", "city", "property_type", "status", "beds", "baths", "sqft", "list_price") \
                          .limit(5).toPandas().to_dict(orient="records")

    sample_under_10k = df.filter((F.col("list_price") > 0) & (F.col("list_price") < 10000)) \
                         .select("id", "city", "property_type", "status", "beds", "baths", "sqft", "list_price") \
                         .limit(5).toPandas().to_dict(orient="records")

    sample_10k_to_25k = df.filter((F.col("list_price") >= 10000) & (F.col("list_price") < 25000)) \
                          .select("id", "city", "property_type", "status", "beds", "baths", "sqft", "list_price") \
                          .limit(5).toPandas().to_dict(orient="records")

    inv1_results = {
        "bracket_counts": bracket_counts,
        "property_type_breakdown": prop_type_low.to_dict(orient="records"),
        "status_breakdown": status_low.to_dict(orient="records"),
        "top_cities_breakdown": cities_low.groupby("price_bracket").head(5).to_dict(orient="records"),
        "sqft_statistics": sqft_low.to_dict(orient="records"),
        "samples": {
            "exact_zero": sample_exact_zero,
            "under_10k": sample_under_10k,
            "10k_to_25k": sample_10k_to_25k
        }
    }

    # =========================================================================
    # INVESTIGATION 2: HIGH-PRICE OUTLIERS
    # =========================================================================
    print("\n[Step 3/5] Running Investigation 2: High-Price Outliers...")
    
    high_thresholds = [5_000_000, 10_000_000, 20_000_000, 50_000_000, 100_000_000]
    high_counts_agg = df.agg(*[
        F.sum(F.when(F.col("list_price") >= t, 1).otherwise(0)).alias(f"gte_{int(t/1_000_000)}M")
        for t in high_thresholds
    ]).collect()[0].asDict()

    print("High-price outlier counts:", high_counts_agg)

    # Top 15 highest priced properties overall
    top_15_expensive = df.withColumn("price_per_sqft", F.when(F.col("sqft") > 0, F.col("list_price") / F.col("sqft")).otherwise(None)) \
                         .select("id", "city", "property_type", "status", "beds", "baths", "sqft", "lot_sqft", "year_built", "list_price", "price_per_sqft") \
                         .orderBy(F.desc("list_price")) \
                         .limit(15) \
                         .toPandas()

    # Representative properties between $5M and $10M (Genuine luxury bracket)
    luxury_5m_10m_sample = df.filter((F.col("list_price") >= 5_000_000) & (F.col("list_price") < 10_000_000)) \
                             .withColumn("price_per_sqft", F.when(F.col("sqft") > 0, F.col("list_price") / F.col("sqft")).otherwise(None)) \
                             .select("id", "city", "property_type", "status", "beds", "baths", "sqft", "lot_sqft", "year_built", "list_price", "price_per_sqft") \
                             .limit(8) \
                             .toPandas()

    # Distribution of property types for properties >= $5M
    prop_type_gte_5m = df.filter(F.col("list_price") >= 5_000_000) \
                         .groupBy("property_type") \
                         .agg(
                             F.count("*").alias("count"),
                             F.round(F.avg("list_price"), 2).alias("avg_price"),
                             F.round(F.avg("sqft"), 1).alias("avg_sqft"),
                             F.round(F.avg("lot_sqft"), 1).alias("avg_lot_sqft")
                         ).orderBy(F.desc("count")).toPandas()

    # Suspicious high price indicators (e.g. sqft < 1000 and price >= $5M)
    suspicious_high = df.filter((F.col("list_price") >= 5_000_000) & ((F.col("sqft") < 1000) | (F.col("sqft").isNull()))) \
                        .select("id", "city", "property_type", "status", "beds", "baths", "sqft", "lot_sqft", "year_built", "list_price") \
                        .limit(10) \
                        .toPandas()

    inv2_results = {
        "threshold_counts": high_counts_agg,
        "top_15_most_expensive": top_15_expensive.to_dict(orient="records"),
        "luxury_5m_10m_sample": luxury_5m_10m_sample.to_dict(orient="records"),
        "prop_type_distribution_gte_5m": prop_type_gte_5m.to_dict(orient="records"),
        "suspicious_small_sqft_high_price_count": int(df.filter((F.col("list_price") >= 5_000_000) & ((F.col("sqft") < 1000) | (F.col("sqft").isNull()))).count()),
        "suspicious_samples": suspicious_high.to_dict(orient="records")
    }

    # =========================================================================
    # INVESTIGATION 3: MISSING AMENITY VALUES
    # =========================================================================
    print("\n[Step 4/5] Running Investigation 3: Missing Amenity Values...")
    amenities = ["pool", "waterfront", "fireplace", "garage", "central_air", "basement"]
    
    # Check distinct values for each amenity
    amenity_distinct_vals = {}
    for col in amenities:
        distinct_vals = [r[col] for r in df.select(col).distinct().limit(10).collect()]
        amenity_distinct_vals[col] = distinct_vals

    print("Amenity distinct values in raw data:", amenity_distinct_vals)

    # Missing percentage by property type
    amenity_by_prop_type = df.groupBy("property_type").agg(
        F.count("*").alias("total_count"),
        F.round(F.sum(F.when(F.col("pool").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("pool_null_pct"),
        F.round(F.sum(F.when(F.col("waterfront").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("waterfront_null_pct"),
        F.round(F.sum(F.when(F.col("fireplace").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("fireplace_null_pct"),
        F.round(F.sum(F.when(F.col("garage").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("garage_null_pct"),
        F.round(F.sum(F.when(F.col("central_air").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("central_air_null_pct"),
        F.round(F.sum(F.when(F.col("basement").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("basement_null_pct")
    ).orderBy(F.desc("total_count")).toPandas()

    # Amenity presence vs Price correlation (for single family homes)
    # Check if properties with amenity == 'true' have higher average prices
    amenity_price_impact = df.filter(F.col("property_type") == "single_family").agg(
        # Pool
        F.round(F.avg(F.when(F.col("pool") == "true", F.col("list_price"))), 2).alias("avg_price_with_pool"),
        F.round(F.avg(F.when(F.col("pool").isNull(), F.col("list_price"))), 2).alias("avg_price_pool_null"),
        # Garage
        F.round(F.avg(F.when(F.col("garage") == "true", F.col("list_price"))), 2).alias("avg_price_with_garage"),
        F.round(F.avg(F.when(F.col("garage").isNull(), F.col("list_price"))), 2).alias("avg_price_garage_null"),
        # Fireplace
        F.round(F.avg(F.when(F.col("fireplace") == "true", F.col("list_price"))), 2).alias("avg_price_with_fireplace"),
        F.round(F.avg(F.when(F.col("fireplace").isNull(), F.col("list_price"))), 2).alias("avg_price_fireplace_null"),
        # Central Air
        F.round(F.avg(F.when(F.col("central_air") == "true", F.col("list_price"))), 2).alias("avg_price_with_ac"),
        F.round(F.avg(F.when(F.col("central_air").isNull(), F.col("list_price"))), 2).alias("avg_price_ac_null"),
        # Waterfront
        F.round(F.avg(F.when(F.col("waterfront") == "true", F.col("list_price"))), 2).alias("avg_price_with_waterfront"),
        F.round(F.avg(F.when(F.col("waterfront").isNull(), F.col("list_price"))), 2).alias("avg_price_waterfront_null")
    ).collect()[0].asDict()

    inv3_results = {
        "distinct_values": amenity_distinct_vals,
        "null_rates_by_property_type": amenity_by_prop_type.to_dict(orient="records"),
        "single_family_price_comparison": amenity_price_impact
    }

    # =========================================================================
    # INVESTIGATION 4: HOA FEE & INVESTIGATION 5: NUMERIC IMPUTATION
    # =========================================================================
    print("\n[Step 5/5] Running Investigation 4 & 5: HOA Fees and Numeric Imputations...")
    
    # HOA fee stats
    hoa_stats = df.filter(F.col("hoa_fee").isNotNull()).agg(
        F.count("*").alias("known_hoa_count"),
        F.round(F.avg("hoa_fee"), 2).alias("avg_hoa"),
        F.round(F.min("hoa_fee"), 2).alias("min_hoa"),
        F.round(F.max("hoa_fee"), 2).alias("max_hoa"),
        F.sum(F.when(F.col("hoa_fee") == 0, 1).otherwise(0)).alias("zero_hoa_count")
    ).collect()[0].asDict()

    hoa_quantiles = df.filter(F.col("hoa_fee").isNotNull()).approxQuantile("hoa_fee", [0.25, 0.50, 0.75, 0.90, 0.99], 0.005)

    # HOA missing rate by property type
    hoa_by_prop_type = df.groupBy("property_type").agg(
        F.count("*").alias("total_listings"),
        F.sum(F.when(F.col("hoa_fee").isNull(), 1).otherwise(0)).alias("hoa_null_count"),
        F.round(F.sum(F.when(F.col("hoa_fee").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("hoa_null_pct"),
        F.round(F.avg("hoa_fee"), 2).alias("avg_known_hoa")
    ).orderBy(F.desc("total_listings")).toPandas()

    inv4_results = {
        "known_stats": hoa_stats,
        "quantiles": {
            "p25": hoa_quantiles[0],
            "p50_median": hoa_quantiles[1],
            "p75": hoa_quantiles[2],
            "p90": hoa_quantiles[3],
            "p99": hoa_quantiles[4]
        },
        "by_property_type": hoa_by_prop_type.to_dict(orient="records")
    }

    # Numeric Imputation Audit (beds, baths, sqft, year_built)
    numeric_nulls_by_type = df.groupBy("property_type").agg(
        F.count("*").alias("total"),
        F.round(F.sum(F.when(F.col("beds").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("beds_null_pct"),
        F.round(F.sum(F.when(F.col("baths").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("baths_null_pct"),
        F.round(F.sum(F.when(F.col("sqft").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("sqft_null_pct"),
        F.round(F.sum(F.when(F.col("year_built").isNull(), 1).otherwise(0)) / F.count("*") * 100, 2).alias("year_built_null_pct")
    ).orderBy(F.desc("total")).toPandas()

    # Median variations across top 5 cities for Single Family homes
    median_by_city_sf = df.filter(
        (F.col("property_type") == "single_family") &
        (F.col("city").isin(["Houston", "San Antonio", "Austin", "Dallas", "Fort Worth"]))
    ).groupBy("city").agg(
        F.count("*").alias("sf_count"),
        F.round(F.avg("beds"), 2).alias("avg_beds"),
        F.round(F.avg("baths"), 2).alias("avg_baths"),
        F.round(F.avg("sqft"), 1).alias("avg_sqft"),
        F.round(F.avg("year_built"), 0).alias("avg_year_built")
    ).toPandas()

    inv5_results = {
        "null_percentages_by_property_type": numeric_nulls_by_type.to_dict(orient="records"),
        "city_medians_single_family": median_by_city_sf.to_dict(orient="records")
    }

    # Save all results to processed/
    all_investigation_results = {
        "metadata": {
            "total_records": total_count,
            "execution_duration_sec": round(time.time() - start_time, 2)
        },
        "investigation_1_low_prices": inv1_results,
        "investigation_2_high_outliers": inv2_results,
        "investigation_3_missing_amenities": inv3_results,
        "investigation_4_hoa_fees": inv4_results,
        "investigation_5_numeric_imputation": inv5_results
    }

    output_json = PROJECT_ROOT / "data" / "processed" / "cleaning_validation_results.json"
    with open(output_json, "w", encoding="utf-8") as f:
        json.dump(all_investigation_results, f, indent=2)

    print(f"\nSaved all investigation results to: {output_json}")
    print("=" * 70)
    print(f"ALL INVESTIGATIONS FINISHED IN {time.time() - start_time:.2f} SECONDS")
    print("=" * 70)

    spark.stop()

if __name__ == "__main__":
    run_investigations()

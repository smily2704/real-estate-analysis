"""
Test different HOA imputation formulations on the candidate dataset.
"""
import sys
import os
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

def main():
    spark = SparkSession.builder \
        .appName("TestHOAStrategies") \
        .master("local[4]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.local.dir", "E:/Big Data Project/data/temp") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()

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

    valid_types = ["single_family", "manufactured", "apartment", "townhouse", "condo", "land", "multi_family", "other"]

    # Step 1: Filter with corrected is_erroneous_luxury
    df_clean = df_raw.filter(
        F.col("property_type").isin(valid_types) &
        (F.col("list_price") >= 10000) &
        (F.col("lat") >= 25.8) & (F.col("lat") <= 36.5) &
        (F.col("lng") >= -106.6) & (F.col("lng") <= -93.5) &
        (~F.coalesce(
            ((F.col("property_type") != "land") & (F.col("sqft") > 0) & ((F.col("list_price") / F.col("sqft")) > 5000.0)) |
            ((F.col("property_type") != "land") & (F.col("list_price") > 50000000.0) & ((F.col("sqft") < 1000.0) | F.col("sqft").isNull())),
            F.lit(False)
        ))
    )

    total_records = df_clean.count()
    print(f"Total records in candidate cleaned population: {total_records:,}")

    # Create parcel-aware train split to compute lookup tables
    df_split = df_clean.withColumn("parcel_key", F.coalesce(F.col("parcel_apn"), F.col("id"))) \
        .withColumn("hash_bucket", F.abs(F.hash(F.col("parcel_key"))) % 100) \
        .withColumn("split", F.when(F.col("hash_bucket") < 80, "train").when(F.col("hash_bucket") < 90, "val").otherwise("test"))

    train_df = df_split.filter(F.col("split") == "train")

    # Global median HOA on train
    g_hoa = float(train_df.agg(F.percentile_approx("hoa_fee", 0.5)).collect()[0][0] or 42.0)
    print(f"Global training median HOA: ${g_hoa:.2f}")

    # Level 3: Property type medians on train
    prop_type_hoa = train_df.groupBy("property_type").agg(
        F.percentile_approx("hoa_fee", 0.5).alias("l3_hoa")
    )

    # Level 2: Property type + city medians on train (min 10 records with known HOA)
    city_hoa = train_df.filter(F.col("hoa_fee").isNotNull() & F.col("city").isNotNull()) \
        .groupBy("property_type", "city").agg(
            F.count("*").alias("city_hoa_cnt"),
            F.percentile_approx("hoa_fee", 0.5).alias("l2_hoa")
        ).filter(F.col("city_hoa_cnt") >= 10).drop("city_hoa_cnt")

    # Level 1: Property type + zip medians on train (min 10 records with known HOA)
    zip_hoa = train_df.filter(F.col("hoa_fee").isNotNull() & F.col("zip").isNotNull()) \
        .groupBy("property_type", "zip").agg(
            F.count("*").alias("zip_hoa_cnt"),
            F.percentile_approx("hoa_fee", 0.5).alias("l1_hoa")
        ).filter(F.col("zip_hoa_cnt") >= 10).drop("zip_hoa_cnt")

    # Join lookups
    joined = df_clean \
        .join(zip_hoa, on=["property_type", "zip"], how="left") \
        .join(city_hoa, on=["property_type", "city"], how="left") \
        .join(prop_type_hoa, on=["property_type"], how="left")

    # Formulation:
    # 1. Condos & Townhouses: mandatory HOA -> l1 -> l2 -> l3 -> g_hoa
    # 2. Single Family:
    #    - If local zip or city median exists (l1 or l2), impute local median!
    #    - If no local HOA evidence exists in zip or city, assign $0.00 (supported by neighborhood evidence of no HOA).
    # 3. Manufactured, Land, Multi-Family, Apartment, Other:
    #    - If local zip or city median exists (l1 or l2), impute local median!
    #    - If no local HOA evidence exists, assign $0.00.
    imputed = joined.withColumn(
        "hoa_fee_is_missing", F.when(F.col("hoa_fee").isNull(), 1).otherwise(0)
    ).withColumn(
        "imputed_hoa",
        F.when(
            F.col("hoa_fee").isNotNull(),
            F.col("hoa_fee")
        ).when(
            F.col("property_type").isin(["condo", "townhouse"]),
            F.coalesce(F.col("l1_hoa"), F.col("l2_hoa"), F.col("l3_hoa"), F.lit(g_hoa))
        ).otherwise(
            # For single_family, land, manufactured, multi_family, apartment, other:
            # If local zip/city evidence shows an HOA exists in that community, impute it!
            # Otherwise (no HOA in that community), assign $0.00!
            F.coalesce(F.col("l1_hoa"), F.col("l2_hoa"), F.lit(0.0))
        )
    )

    print("\nHOA Fee Imputation Results by Property Type:")
    breakdown = imputed.groupBy("property_type").agg(
        F.count("*").alias("total_properties"),
        F.sum("hoa_fee_is_missing").alias("originally_missing"),
        F.sum(F.when(F.col("hoa_fee_is_missing") == 0, 1).otherwise(0)).alias("originally_known"),
        F.sum(F.when(F.col("imputed_hoa") == 0, 1).otherwise(0)).alias("final_zero_hoa"),
        F.sum(F.when(F.col("imputed_hoa") > 0, 1).otherwise(0)).alias("final_positive_hoa"),
        F.round(F.percentile_approx("imputed_hoa", 0.5), 2).alias("final_median_hoa"),
        F.round(F.avg("imputed_hoa"), 2).alias("final_avg_hoa")
    ).orderBy(F.desc("total_properties"))

    breakdown.show(20, truncate=False)

    spark.stop()

if __name__ == "__main__":
    main()

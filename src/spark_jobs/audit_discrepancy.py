"""
Audit script to reconcile the 448,663 record discrepancy and perform exhaustive verification.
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
        .appName("AuditDiscrepancy") \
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

    raw_count = df_raw.count()
    print(f"Raw CSV record count: {raw_count:,}")

    valid_prop_types = [
        "single_family", "manufactured", "apartment", "townhouse",
        "condo", "land", "multi_family", "other"
    ]

    # Evaluate the exact filter flags as written in cleaning.py
    df_flagged = df_raw.withColumn(
        "is_malformed_type", ~F.col("property_type").isin(valid_prop_types) | F.col("property_type").isNull()
    ).withColumn(
        "is_out_of_state_coords", (F.col("lat") < 25.8) | (F.col("lat") > 36.5) | (F.col("lng") < -106.6) | (F.col("lng") > -93.5)
    ).withColumn(
        "is_null_or_zero_price", F.col("list_price").isNull() | (F.col("list_price") <= 0)
    ).withColumn(
        "is_sub_10k_price", (F.col("list_price") > 0) & (F.col("list_price") < 10000)
    ).withColumn(
        "is_erroneous_luxury",
        # Case A: Residential property with price/sqft > $5,000 (excluding land)
        ((F.col("property_type") != "land") & (F.col("sqft") > 0) & ((F.col("list_price") / F.col("sqft")) > 5000.0)) |
        # Case B: Multi-million structure listed > $50M with tiny/missing living space (<1,000 sqft or null)
        ((F.col("property_type") != "land") & (F.col("list_price") > 50000000.0) & ((F.col("sqft") < 1000.0) | F.col("sqft").isNull()))
    )

    # What df_filtered did:
    df_filtered_original = df_flagged.filter(
        (~F.col("is_malformed_type")) &
        (~F.col("is_out_of_state_coords")) &
        (~F.col("is_null_or_zero_price")) &
        (~F.col("is_sub_10k_price")) &
        (~F.col("is_erroneous_luxury"))
    )
    filtered_cnt = df_filtered_original.count()
    print(f"Records retained by cleaning.py filter: {filtered_cnt:,}")
    print(f"Total excluded: {raw_count - filtered_cnt:,}")

    # Now let us check:
    # Check null count of is_erroneous_luxury
    luxury_null_count = df_flagged.filter(F.col("is_erroneous_luxury").isNull()).count()
    print(f"Total records where is_erroneous_luxury is NULL: {luxury_null_count:,}")

    # Check how many records passed the other 4 filters but had is_erroneous_luxury IS NULL
    passed_other_4 = df_flagged.filter(
        (~F.col("is_malformed_type")) &
        (~F.col("is_out_of_state_coords")) &
        (~F.col("is_null_or_zero_price")) &
        (~F.col("is_sub_10k_price"))
    )
    passed_other_4_cnt = passed_other_4.count()
    print(f"Records passing first 4 filters: {passed_other_4_cnt:,}")

    luxury_null_in_passed = passed_other_4.filter(F.col("is_erroneous_luxury").isNull()).count()
    print(f"Passed first 4 filters BUT is_erroneous_luxury IS NULL: {luxury_null_in_passed:,}")

    luxury_true_in_passed = passed_other_4.filter(F.col("is_erroneous_luxury") == True).count()
    print(f"Passed first 4 filters AND is_erroneous_luxury == True: {luxury_true_in_passed:,}")

    luxury_false_in_passed = passed_other_4.filter(F.col("is_erroneous_luxury") == False).count()
    print(f"Passed first 4 filters AND is_erroneous_luxury == False: {luxury_false_in_passed:,}")

    print(f"Sum of (luxury_null + luxury_true + luxury_false): {luxury_null_in_passed + luxury_true_in_passed + luxury_false_in_passed:,}")
    print(f"Difference from passed_other_4_cnt: {passed_other_4_cnt - (luxury_null_in_passed + luxury_true_in_passed + luxury_false_in_passed):,}")

    # Inspect the records where is_erroneous_luxury is NULL
    print("\nSample records where is_erroneous_luxury is NULL (in passed_other_4):")
    sample_null_luxury = passed_other_4.filter(F.col("is_erroneous_luxury").isNull()) \
        .select("id", "property_type", "list_price", "sqft", "beds", "baths", "city", "status") \
        .limit(10)
    sample_null_luxury.show(10, truncate=False)

    # What are the property types of these records?
    print("\nProperty types of records where is_erroneous_luxury is NULL:")
    passed_other_4.filter(F.col("is_erroneous_luxury").isNull()) \
        .groupBy("property_type") \
        .count() \
        .orderBy(F.desc("count")) \
        .show(20, truncate=False)

    # Check sqft distribution of these records
    print("\nSqft null check on these records:")
    passed_other_4.filter(F.col("is_erroneous_luxury").isNull()) \
        .agg(
            F.sum(F.when(F.col("sqft").isNull(), 1).otherwise(0)).alias("sqft_is_null"),
            F.sum(F.when(F.col("sqft").isNotNull(), 1).otherwise(0)).alias("sqft_not_null")
        ).show()

    spark.stop()

if __name__ == "__main__":
    main()

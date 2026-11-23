"""
Inspect HOA fee distribution and patterns across property types.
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
        .appName("InspectHOA") \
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

    df = spark.read.option("header", "true").schema(schema).csv("E:/Big Data Project/realestatedataset-texas-2026-09.csv")

    # Filter out price < 10k, null price, out of state coords, malformed type
    valid_types = ["single_family", "manufactured", "apartment", "townhouse", "condo", "land", "multi_family", "other"]
    df_clean_scope = df.filter(
        F.col("property_type").isin(valid_types) &
        (F.col("list_price") >= 10000) &
        (F.col("lat") >= 25.8) & (F.col("lat") <= 36.5) &
        (F.col("lng") >= -106.6) & (F.col("lng") <= -93.5)
    )

    print("Analyzing HOA fee patterns by property type in candidate cleaned population:")
    hoa_by_type = df_clean_scope.groupBy("property_type").agg(
        F.count("*").alias("total_records"),
        F.sum(F.when(F.col("hoa_fee").isNull(), 1).otherwise(0)).alias("null_hoa_cnt"),
        F.sum(F.when(F.col("hoa_fee").isNotNull(), 1).otherwise(0)).alias("known_hoa_cnt"),
        F.sum(F.when(F.col("hoa_fee") == 0, 1).otherwise(0)).alias("zero_hoa_cnt"),
        F.sum(F.when(F.col("hoa_fee") > 0, 1).otherwise(0)).alias("positive_hoa_cnt"),
        F.round(F.percentile_approx("hoa_fee", 0.5), 2).alias("median_all_known"),
        F.round(F.expr("percentile_approx(case when hoa_fee > 0 then hoa_fee else null end, 0.5)"), 2).alias("median_positive_only")
    ).withColumn(
        "null_pct", F.round(F.col("null_hoa_cnt") / F.col("total_records") * 100, 2)
    ).withColumn(
        "known_zero_pct", F.round(F.col("zero_hoa_cnt") / F.col("known_hoa_cnt") * 100, 2)
    ).withColumn(
        "known_pos_pct", F.round(F.col("positive_hoa_cnt") / F.col("known_hoa_cnt") * 100, 2)
    ).orderBy(F.desc("total_records"))

    hoa_by_type.show(20, truncate=False)

    spark.stop()

if __name__ == "__main__":
    main()

"""
Phase 2A: Distributed Exploratory Data Analysis & Data Quality Assessment
Executes memory-conscious PySpark aggregations across ~12.2M records.
Generates structured summaries, Power BI extracts, and visualization charts.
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
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

def run_eda():
    start_time = time.time()
    print("=" * 70)
    print("PHASE 2A: PYSPARK EXPLORATORY DATA ANALYSIS & DATA QUALITY AUDIT")
    print("=" * 70)
    
    # 1. Define Explicit Schema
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
    
    # 2. Initialize Optimized SparkSession
    temp_dir = str(PROJECT_ROOT / "data" / "temp")
    os.makedirs(temp_dir, exist_ok=True)
    
    print("\n[Step 1/6] Initializing SparkSession...")
    spark = SparkSession.builder \
        .appName("TexasRealEstateEDA") \
        .master("local[4]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.local.dir", temp_dir) \
        .config("spark.sql.shuffle.partitions", 8) \
        .config("spark.default.parallelism", 8) \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()
        
    csv_path = str(PROJECT_ROOT / "realestatedataset-texas-2026-09.csv")
    print(f"Reading dataset: {csv_path}")
    
    df = spark.read \
        .option("header", "true") \
        .option("mode", "DROPMALFORMED") \
        .schema(schema) \
        .csv(csv_path)
        
    # Task 2: Verify Total Count, Columns, Schema
    total_records = df.count()
    num_cols = len(df.columns)
    print(f"Total Records: {total_records:,}")
    print(f"Total Columns: {num_cols}")
    
    # Check ID uniqueness
    print("\n[Step 2/6] Checking ID Uniqueness & Duplicates...")
    distinct_id_count = df.select("id").distinct().count()
    duplicate_ids = total_records - distinct_id_count
    print(f"Distinct IDs: {distinct_id_count:,} | Duplicate IDs: {duplicate_ids:,}")
    
    # Task 3: Unified Single-Pass Data Quality Audit
    print("\n[Step 3/6] Running Unified Single-Pass Data Quality Audit...")
    
    def is_missing_expr(col_name, dtype):
        if dtype in ("double", "float"):
            return F.when(F.col(col_name).isNull() | F.isnan(F.col(col_name)), 1).otherwise(0)
        else:
            return F.when(F.col(col_name).isNull(), 1).otherwise(0)
            
    # Missing expressions for all 30 columns
    missing_exprs = [
        F.sum(is_missing_expr(c, dt)).alias(f"missing_{c}")
        for c, dt in df.dtypes
    ]
    
    # Quality anomalies expressions
    anomaly_exprs = [
        # Price anomalies
        F.sum(F.when(F.col("list_price") <= 0, 1).otherwise(0)).alias("zero_or_negative_price"),
        F.sum(F.when(F.col("list_price") < 10000, 1).otherwise(0)).alias("under_10k_price"),
        # Structural anomalies
        F.sum(F.when((F.col("sqft") <= 0) | (F.col("sqft") > 30000), 1).otherwise(0)).alias("invalid_sqft"),
        F.sum(F.when((F.col("lot_sqft") <= 0) | (F.col("lot_sqft") > 10000000), 1).otherwise(0)).alias("invalid_lot_sqft"),
        F.sum(F.when((F.col("beds") <= 0) | (F.col("beds") > 15), 1).otherwise(0)).alias("unrealistic_beds"),
        F.sum(F.when((F.col("baths") <= 0) | (F.col("baths") > 15), 1).otherwise(0)).alias("unrealistic_baths"),
        # Geographic anomalies (Texas Bounding Box: Lat 25.8 to 36.5, Lng -106.6 to -93.5)
        F.sum(F.when(
            (F.col("lat") < 25.8) | (F.col("lat") > 36.5) |
            (F.col("lng") < -106.6) | (F.col("lng") > -93.5), 1
        ).otherwise(0)).alias("out_of_texas_coords"),
        # Construction year anomalies
        F.sum(F.when((F.col("year_built") < 1800) | (F.col("year_built") > 2026), 1).otherwise(0)).alias("invalid_year_built"),
        # Numeric aggregates
        F.avg("list_price").alias("avg_price"),
        F.stddev("list_price").alias("std_price"),
        F.min("list_price").alias("min_price"),
        F.max("list_price").alias("max_price"),
        F.avg("sqft").alias("avg_sqft"),
        F.stddev("sqft").alias("std_sqft"),
        F.min("sqft").alias("min_sqft"),
        F.max("sqft").alias("max_sqft")
    ]
    
    audit_results = df.agg(*(missing_exprs + anomaly_exprs)).collect()[0].asDict()
    
    # Structure missing values
    missing_dict = {}
    for c in df.columns:
        m_count = audit_results.get(f"missing_{c}", 0)
        missing_dict[c] = {
            "missing_count": int(m_count),
            "missing_percentage": round((m_count / total_records) * 100, 2)
        }
        
    # Structure quality summary
    quality_anomalies = {
        "zero_or_negative_price": int(audit_results["zero_or_negative_price"]),
        "under_10k_price": int(audit_results["under_10k_price"]),
        "invalid_sqft_le_0_or_gt_30k": int(audit_results["invalid_sqft"]),
        "invalid_lot_sqft_le_0_or_gt_10M": int(audit_results["invalid_lot_sqft"]),
        "unrealistic_beds_le_0_or_gt_15": int(audit_results["unrealistic_beds"]),
        "unrealistic_baths_le_0_or_gt_15": int(audit_results["unrealistic_baths"]),
        "out_of_texas_coords": int(audit_results["out_of_texas_coords"]),
        "invalid_year_built_outside_1800_2026": int(audit_results["invalid_year_built"])
    }
    
    # Task 4 & 5: Percentiles & Outlier Analysis via approxQuantile
    print("\n[Step 4/6] Computing Percentiles & Quantile-Based Outlier Boundaries...")
    quantiles_probs = [0.01, 0.05, 0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99]
    price_quantiles = df.approxQuantile("list_price", quantiles_probs, 0.001)
    sqft_quantiles = df.filter(F.col("sqft") > 0).approxQuantile("sqft", quantiles_probs, 0.001)
    
    q25 = price_quantiles[3]
    median_price = price_quantiles[4]
    q75 = price_quantiles[5]
    iqr = q75 - q25
    lower_outlier_bound = max(0.0, q25 - 1.5 * iqr)
    upper_outlier_bound = q75 + 1.5 * iqr
    extreme_upper_bound = q75 + 3.0 * iqr
    
    # Count outliers
    outlier_counts = df.agg(
        F.sum(F.when(F.col("list_price") > upper_outlier_bound, 1).otherwise(0)).alias("iqr_outliers_mild"),
        F.sum(F.when(F.col("list_price") > extreme_upper_bound, 1).otherwise(0)).alias("iqr_outliers_extreme")
    ).collect()[0]
    
    price_stats = {
        "mean": round(float(audit_results["avg_price"]), 2),
        "stddev": round(float(audit_results["std_price"]), 2),
        "min": float(audit_results["min_price"]),
        "max": float(audit_results["max_price"]),
        "median": float(median_price),
        "q25": float(q25),
        "q75": float(q75),
        "iqr": float(iqr),
        "mild_outlier_threshold_1_5_iqr": float(upper_outlier_bound),
        "extreme_outlier_threshold_3_0_iqr": float(extreme_upper_bound),
        "mild_outliers_count": int(outlier_counts["iqr_outliers_mild"]),
        "mild_outliers_pct": round((outlier_counts["iqr_outliers_mild"] / total_records) * 100, 2),
        "extreme_outliers_count": int(outlier_counts["iqr_outliers_extreme"]),
        "extreme_outliers_pct": round((outlier_counts["iqr_outliers_extreme"] / total_records) * 100, 2),
        "percentiles": {f"p{int(p*100)}": q for p, q in zip(quantiles_probs, price_quantiles)}
    }
    
    # Price per square foot analysis (filtering positive prices and living areas)
    print("\n[Step 5/6] Computing Aggregations: Cities, Property Types, Age, and Beds/Baths...")
    df_valid_sqft = df.filter((F.col("sqft") > 0) & (F.col("list_price") > 0)) \
                      .withColumn("price_per_sqft", F.col("list_price") / F.col("sqft"))
    
    ppsqft_stats = df_valid_sqft.agg(
        F.avg("price_per_sqft").alias("avg_ppsqft"),
        F.min("price_per_sqft").alias("min_ppsqft"),
        F.max("price_per_sqft").alias("max_ppsqft")
    ).collect()[0]
    
    ppsqft_quantiles = df_valid_sqft.approxQuantile("price_per_sqft", [0.25, 0.50, 0.75], 0.001)
    
    # Top 15 Cities
    top_cities_df = df.filter(F.col("city").isNotNull()) \
                      .groupBy("city") \
                      .agg(
                          F.count("*").alias("listing_count"),
                          F.round(F.avg("list_price"), 2).alias("avg_price"),
                          F.round(F.avg("sqft"), 1).alias("avg_sqft")
                      ) \
                      .orderBy(F.desc("listing_count")) \
                      .limit(15) \
                      .toPandas()
                      
    top_cities_df["market_share_pct"] = (top_cities_df["listing_count"] / total_records * 100).round(2)
    
    # Property Types
    prop_type_df = df.groupBy("property_type") \
                     .agg(
                         F.count("*").alias("listing_count"),
                         F.round(F.avg("list_price"), 2).alias("avg_price")
                     ) \
                     .orderBy(F.desc("listing_count")) \
                     .toPandas()
                     
    # Property Status
    status_df = df.groupBy("status") \
                  .agg(
                      F.count("*").alias("listing_count"),
                      F.round(F.avg("list_price"), 2).alias("avg_price")
                  ) \
                  .orderBy(F.desc("listing_count")) \
                  .toPandas()
                  
    # Beds & Baths matrix vs Price
    beds_baths_df = df.filter(
        (F.col("beds").between(1, 6)) &
        (F.col("baths").between(1, 5)) &
        (F.col("list_price") > 0)
    ).groupBy("beds", "baths") \
     .agg(
         F.count("*").alias("count"),
         F.round(F.avg("list_price"), 2).alias("avg_price"),
         F.round(F.avg("sqft"), 1).alias("avg_sqft")
     ).orderBy("beds", "baths") \
     .toPandas()
     
    # Property Age Buckets (2026 - year_built)
    current_year = 2026
    age_df = df.filter((F.col("year_built").between(1800, current_year))) \
               .withColumn("property_age", F.lit(current_year) - F.col("year_built")) \
               .withColumn("age_bucket", F.when(F.col("property_age") <= 5, "0-5 yrs (Brand New)")
                                         .when(F.col("property_age") <= 15, "6-15 yrs (Modern)")
                                         .when(F.col("property_age") <= 30, "16-30 yrs (Established)")
                                         .when(F.col("property_age") <= 50, "31-50 yrs (Mature)")
                                         .when(F.col("property_age") <= 75, "51-75 yrs (Older)")
                                         .otherwise("75+ yrs (Historic)")) \
               .groupBy("age_bucket") \
               .agg(
                   F.count("*").alias("listing_count"),
                   F.round(F.avg("list_price"), 2).alias("avg_price")
               ).toPandas()
               
    # Save Power BI CSV Extracts
    powerbi_dir = PROJECT_ROOT / "data" / "powerbi"
    os.makedirs(powerbi_dir, exist_ok=True)
    top_cities_df.to_csv(powerbi_dir / "city_summary.csv", index=False)
    prop_type_df.to_csv(powerbi_dir / "property_type_summary.csv", index=False)
    beds_baths_df.to_csv(powerbi_dir / "beds_baths_price_matrix.csv", index=False)
    age_df.to_csv(powerbi_dir / "property_age_summary.csv", index=False)
    print(f"Exported Power BI datasets to: {powerbi_dir}")
    
    # Save EDA Summary JSON
    summary_report = {
        "execution_metadata": {
            "total_records": total_records,
            "total_columns": num_cols,
            "distinct_ids": distinct_id_count,
            "duplicate_ids": duplicate_ids,
            "execution_duration_sec": round(time.time() - start_time, 2)
        },
        "column_metadata": {c: str(t) for c, t in df.dtypes},
        "missing_values": missing_dict,
        "quality_anomalies": quality_anomalies,
        "price_statistics": price_stats,
        "sqft_statistics": {
            "mean": round(float(audit_results["avg_sqft"]), 2),
            "stddev": round(float(audit_results["std_sqft"]), 2),
            "min": float(audit_results["min_sqft"]),
            "max": float(audit_results["max_sqft"]),
            "median": float(sqft_quantiles[4]),
            "percentiles": {f"p{int(p*100)}": q for p, q in zip(quantiles_probs, sqft_quantiles)}
        },
        "price_per_sqft": {
            "mean": round(float(ppsqft_stats["avg_ppsqft"]), 2),
            "median": round(float(ppsqft_quantiles[1]), 2),
            "q25": round(float(ppsqft_quantiles[0]), 2),
            "q75": round(float(ppsqft_quantiles[2]), 2),
            "min": round(float(ppsqft_stats["min_ppsqft"]), 2),
            "max": round(float(ppsqft_stats["max_ppsqft"]), 2)
        },
        "top_15_cities": top_cities_df.to_dict(orient="records"),
        "property_types": prop_type_df.to_dict(orient="records"),
        "property_status": status_df.to_dict(orient="records"),
        "property_age": age_df.to_dict(orient="records")
    }
    
    processed_dir = PROJECT_ROOT / "data" / "processed"
    os.makedirs(processed_dir, exist_ok=True)
    with open(processed_dir / "eda_summary.json", "w", encoding="utf-8") as f:
        json.dump(summary_report, f, indent=2)
    print(f"Exported EDA summary JSON to: {processed_dir / 'eda_summary.json'}")
    
    # Task 7: Generate Visualizations using Matplotlib
    print("\n[Step 6/6] Generating Visualizations...")
    figures_dir = PROJECT_ROOT / "reports" / "figures"
    os.makedirs(figures_dir, exist_ok=True)
    
    # Chart 1: Missing Values Overview
    plt.figure(figsize=(12, 6))
    missing_series = pd.Series({k: v["missing_percentage"] for k, v in missing_dict.items()}).sort_values(ascending=False)
    bars = plt.bar(missing_series.index, missing_series.values, color="#e74c3c")
    plt.xticks(rotation=90, fontsize=9)
    plt.ylabel("Missing Percentage (%)", fontsize=11)
    plt.title("Missing Value Rate Across All 30 Features (~12.2M Rows)", fontsize=13, fontweight="bold")
    plt.grid(axis="y", linestyle="--", alpha=0.5)
    plt.tight_layout()
    plt.savefig(figures_dir / "missing_values_overview.png", dpi=150)
    plt.close()
    
    # Chart 2: Top 15 Cities by Listings & Average Price
    fig, ax1 = plt.subplots(figsize=(14, 7))
    ax2 = ax1.twinx()
    
    cities = top_cities_df["city"].tolist()
    counts = top_cities_df["listing_count"].tolist()
    avg_prices = top_cities_df["avg_price"].tolist()
    
    ax1.bar(range(len(cities)), counts, color="#3498db", alpha=0.8, label="Listing Count")
    ax2.plot(range(len(cities)), avg_prices, color="#e67e22", marker="o", linewidth=2.5, label="Average Price ($)")
    
    ax1.set_xticks(range(len(cities)))
    ax1.set_xticklabels(cities, rotation=45, ha="right", fontsize=10)
    ax1.set_ylabel("Total Listings", color="#2980b9", fontsize=11, fontweight="bold")
    ax2.set_ylabel("Average Listing Price ($)", color="#d35400", fontsize=11, fontweight="bold")
    ax2.yaxis.set_major_formatter(plt.FuncFormatter(lambda x, p: f"${x:,.0f}"))
    plt.title("Top 15 Texas Cities: Market Inventory vs. Average Listing Price", fontsize=14, fontweight="bold")
    plt.tight_layout()
    plt.savefig(figures_dir / "top_cities_analysis.png", dpi=150)
    plt.close()
    
    # Chart 3: Property Type Distribution
    plt.figure(figsize=(10, 5))
    clean_prop_df = prop_type_df.dropna(subset=["property_type"]).head(6)
    plt.barh(clean_prop_df["property_type"], clean_prop_df["listing_count"], color="#2ecc71")
    plt.xlabel("Listing Count", fontsize=11)
    plt.title("Distribution of Property Types", fontsize=13, fontweight="bold")
    plt.gca().invert_yaxis()
    plt.grid(axis="x", linestyle="--", alpha=0.5)
    plt.tight_layout()
    plt.savefig(figures_dir / "property_types.png", dpi=150)
    plt.close()
    
    # Chart 4: Price Percentile Curve
    plt.figure(figsize=(10, 6))
    pct_labels = ["p1", "p5", "p10", "p25", "p50 (Median)", "p75", "p90", "p95", "p99"]
    pct_vals = price_quantiles
    plt.plot(pct_labels, pct_vals, marker="s", color="#8e44ad", linewidth=2.5, markersize=7)
    plt.title("Texas Real Estate Price Percentile Progression", fontsize=13, fontweight="bold")
    plt.ylabel("Listing Price ($)", fontsize=11)
    plt.grid(True, linestyle="--", alpha=0.6)
    plt.gca().yaxis.set_major_formatter(plt.FuncFormatter(lambda x, p: f"${x:,.0f}"))
    plt.tight_layout()
    plt.savefig(figures_dir / "price_distribution.png", dpi=150)
    plt.close()
    
    # Chart 5: Property Age Distribution
    plt.figure(figsize=(10, 5))
    age_order = ["0-5 yrs (Brand New)", "6-15 yrs (Modern)", "16-30 yrs (Established)", "31-50 yrs (Mature)", "51-75 yrs (Older)", "75+ yrs (Historic)"]
    age_df_sorted = age_df.set_index("age_bucket").reindex(age_order).reset_index().dropna()
    plt.bar(range(len(age_df_sorted)), age_df_sorted["listing_count"], color="#16a085")
    plt.xticks(range(len(age_df_sorted)), age_df_sorted["age_bucket"], rotation=30, ha="right", fontsize=9)
    plt.ylabel("Count of Properties", fontsize=11)
    plt.title("Age Distribution of Texas Properties", fontsize=13, fontweight="bold")
    plt.grid(axis="y", linestyle="--", alpha=0.5)
    plt.tight_layout()
    plt.savefig(figures_dir / "property_age_distribution.png", dpi=150)
    plt.close()
    
    # Chart 6: Beds & Baths vs Average Price Matrix
    plt.figure(figsize=(9, 6))
    pivot_df = beds_baths_df.pivot(index="beds", columns="baths", values="avg_price")
    plt.imshow(pivot_df.values, cmap="YlOrRd", aspect="auto")
    plt.colorbar(label="Average Listing Price ($)", format=plt.FuncFormatter(lambda x, p: f"${x:,.0f}"))
    plt.xticks(range(len(pivot_df.columns)), [f"{int(c)} Baths" for c in pivot_df.columns])
    plt.yticks(range(len(pivot_df.index)), [f"{int(r)} Beds" for r in pivot_df.index])
    for i in range(len(pivot_df.index)):
        for j in range(len(pivot_df.columns)):
            val = pivot_df.values[i, j]
            if not pd.isna(val):
                plt.text(j, i, f"${val/1000:,.0f}k", ha="center", va="center", color="black" if val < pivot_df.values.max()*0.7 else "white", fontsize=9, fontweight="bold")
    plt.title("Average Property Price by Bedrooms & Bathrooms", fontsize=13, fontweight="bold")
    plt.tight_layout()
    plt.savefig(figures_dir / "beds_baths_vs_price.png", dpi=150)
    plt.close()
    
    print(f"Generated 6 charts in: {figures_dir}")
    print("\n" + "=" * 70)
    print(f"EDA & DATA QUALITY AUDIT COMPLETED IN {time.time() - start_time:.2f} SECONDS")
    print("=" * 70)
    
    spark.stop()

if __name__ == "__main__":
    run_eda()

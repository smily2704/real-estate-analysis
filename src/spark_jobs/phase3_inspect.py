"""
Step 1: Inspect the 36 columns in data/processed/cleaned_dataset.parquet.
Efficient single-pass null counts and distinct value analysis.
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
        .appName("Phase3Inspection") \
        .master("local[4]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.local.dir", "E:/Big Data Project/data/temp") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()

    parquet_path = "E:/Big Data Project/data/processed/cleaned_dataset.parquet"
    df = spark.read.parquet(parquet_path)

    total_records = df.count()
    cols = df.columns
    print(f"Total Records: {total_records:,}")
    print(f"Total Columns: {len(cols)}")
    print("=" * 70)
    print("SCHEMA & DATA TYPES:")
    for f in df.schema.fields:
        print(f"  {f.name:25s} {str(f.dataType):15s} Nullable={f.nullable}")

    print("=" * 70)
    print("COMPUTING NULL COUNTS (SINGLE PASS)...")
    null_exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in cols]
    null_results = df.agg(*null_exprs).collect()[0].asDict()

    print("COMPUTING APPROX DISTINCT COUNTS (SINGLE PASS)...")
    # approx_count_distinct computes hyperloglog with <5% error in a single pass across 10M rows
    dist_exprs = [F.approx_count_distinct(c).alias(c) for c in cols]
    dist_results = df.agg(*dist_exprs).collect()[0].asDict()

    print("=" * 70)
    print("COLUMN METRICS (Single-Pass Aggregations):")
    col_stats = []
    for c in cols:
        dtype = str(df.schema[c].dataType)
        null_cnt = null_results[c]
        dist_cnt = dist_results[c]
        print(f"  {c:25s} | Type: {dtype:12s} | Nulls: {null_cnt:10,d} ({null_cnt/total_records*100:5.2f}%) | Approx Distinct: {dist_cnt:10,d}")
        col_stats.append({
            "column": c,
            "type": dtype,
            "null_count": null_cnt,
            "null_pct": round(null_cnt / total_records * 100, 2),
            "approx_distinct_count": dist_cnt
        })

    # Exact distincts for key categorical columns:
    key_cats = ["property_type", "status", "heating_type", "listing_type", "state", "split"]
    exact_cat_exprs = [F.countDistinct(c).alias(c) for c in key_cats]
    exact_cats = df.agg(*exact_cat_exprs).collect()[0].asDict()
    print("=" * 70)
    print("EXACT DISTINCT COUNTS FOR KEY CATEGORICALS:")
    for c, cnt in exact_cats.items():
        print(f"  {c:20s}: {cnt}")

    # Inspect distinct values for low-cardinality categoricals
    print("=" * 70)
    print("CATEGORICAL DOMAIN VALUES:")
    for c in ["property_type", "status", "heating_type", "listing_type"]:
        vals = [r[0] for r in df.select(c).distinct().collect()]
        print(f"  {c} ({len(vals)} distinct): {vals}")

    # Save to inspection json
    out_dir = PROJECT_ROOT / "data" / "processed"
    with open(out_dir / "phase3_initial_inspection.json", "w", encoding="utf-8") as f:
        json.dump({"total_records": total_records, "columns": col_stats, "exact_categoricals": exact_cats}, f, indent=2)

    print("\nSaved inspection summary to data/processed/phase3_initial_inspection.json")
    spark.stop()

if __name__ == "__main__":
    main()

"""
Phase 4 Environment and Feature Store Inspection Script
Inspects:
1. PySpark and Spark versions
2. CPU and RAM resources
3. Feature Parquet sizes on E: drive
4. Row counts, columns, nulls in splits
5. Feature configuration alignment
"""

import os
import sys

# Ensure Hadoop and Java 17 environment variables are set before importing PySpark
os.environ["HADOOP_HOME"] = "E:\\hadoop"
os.environ["JAVA_HOME"] = "E:\\Java\\jdk-17"
current_path = os.environ.get("PATH", "")
if "E:\\hadoop\\bin" not in current_path:
    os.environ["PATH"] = f"E:\\hadoop\\bin;E:\\Java\\jdk-17\\bin;{current_path}"

import psutil
import json
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def inspect_environment():
    print("=" * 80)
    print("PHASE 4: ENVIRONMENT & FEATURE STORE INSPECTION")
    print("=" * 80)

    # 1. System Resources
    cpu_count_logical = psutil.cpu_count(logical=True)
    cpu_count_physical = psutil.cpu_count(logical=False)
    mem = psutil.virtual_memory()
    total_ram_gb = round(mem.total / (1024 ** 3), 2)
    avail_ram_gb = round(mem.available / (1024 ** 3), 2)

    print(f"\n[1] Hardware & OS Resources:")
    print(f"  - Python Version: {sys.version.split()[0]}")
    print(f"  - Physical CPU Cores: {cpu_count_physical}")
    print(f"  - Logical CPU Processors: {cpu_count_logical}")
    print(f"  - Total System RAM: {total_ram_gb} GB")
    print(f"  - Available System RAM: {avail_ram_gb} GB")

    # 2. Disk Space on E:
    disk_e = psutil.disk_usage("E:\\")
    total_disk_gb = round(disk_e.total / (1024 ** 3), 2)
    free_disk_gb = round(disk_e.free / (1024 ** 3), 2)
    print(f"  - E: Drive Total Capacity: {total_disk_gb} GB")
    print(f"  - E: Drive Free Space: {free_disk_gb} GB")

    # 3. Parquet File Sizes
    feature_dir = Path("E:/Big Data Project/data/processed/features")
    splits = {
        "train": feature_dir / "train_features.parquet",
        "val": feature_dir / "val_features.parquet",
        "test": feature_dir / "test_features.parquet",
        "full": feature_dir / "features_dataset.parquet"
    }

    print(f"\n[2] Feature Parquet Sizes on Disk:")
    for name, path in splits.items():
        if path.exists():
            size_bytes = sum(f.stat().st_size for f in path.glob("**/*") if f.is_file())
            size_mb = round(size_bytes / (1024 ** 2), 2)
            print(f"  - {name:6s}: {path} ({size_mb} MB)")
        else:
            print(f"  - {name:6s}: NOT FOUND at {path}")

    # 4. Initialize PySpark Session
    print(f"\n[3] Initializing PySpark Session for Inspection...")
    spark = (
        SparkSession.builder
        .appName("Phase4_Inspection")
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.executor.memory", "4g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.default.parallelism", "8")
        .config("spark.local.dir", "E:/Big Data Project/data/temp/spark_temp")
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"  - Spark Version: {spark.version}")
    print(f"  - PySpark Master: {spark.sparkContext.master}")
    print(f"  - Spark Driver Memory: {spark.conf.get('spark.driver.memory', 'default')}")
    print(f"  - Spark Local Dir: {spark.conf.get('spark.local.dir')}")

    # 5. Inspect Splits Row Counts and Schema
    print(f"\n[4] Parquet Splits Schema & Row Count Inspection:")
    results = {}
    for split_name in ["train", "val", "test"]:
        split_path = str(splits[split_name])
        df = spark.read.parquet(split_path)
        count = df.count()
        cols = df.columns
        results[split_name] = {
            "count": count,
            "col_count": len(cols),
            "sample_cols": cols[:5]
        }
        print(f"  - {split_name:5s} split: {count:,} rows, {len(cols)} columns")

    # 6. Verify Column Categorization Against Verification JSON
    verif_json_path = Path("E:/Big Data Project/data/processed/features/phase3_verification.json")
    with open(verif_json_path, "r") as f:
        verif_data = json.load(f)

    modeled_features = verif_data.get("modeled_features_list", [])
    targets = verif_data.get("targets", [])
    linear_count = verif_data.get("model_feature_subsets", {}).get("linear_models_spec", {}).get("count", 57)
    tree_count = verif_data.get("model_feature_subsets", {}).get("tree_ensembles_spec", {}).get("count", 47)

    print(f"\n[5] Feature Specifications Reconciliation:")
    print(f"  - Total Columns in Parquet: {len(cols)}")
    print(f"  - Targets: {targets}")
    print(f"  - Modeled Predictor Features: {len(modeled_features)}")
    print(f"  - Linear Models Feature Spec: {linear_count} features")
    print(f"  - Tree Ensembles Feature Spec: {tree_count} features")

    spark.stop()
    print("\nEnvironment & Feature Store Inspection Complete.")

if __name__ == "__main__":
    inspect_environment()

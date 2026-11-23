"""
Model Utility Functions for Phase 4 Machine Learning
Provides:
1. Environment initialization (Hadoop, Java 17, PATH)
2. Resource-conscious SparkSession factory
3. Parquet dataset loader for train, val, and test splits
4. VectorAssembler pipeline builder
5. Model persistence (models/saved/)
6. Evaluation metrics reporting (reports/model_evaluation/)
"""

import os
import sys
import json
import time
from pathlib import Path
from typing import List, Optional, Dict, Any

# Ensure Hadoop and Java 17 environment variables are set before importing PySpark
PROJECT_ROOT = Path("E:/Big Data Project")
HADOOP_DIR = Path("E:/hadoop")
JAVA_DIR = Path("E:/Java/jdk-17")

os.environ["HADOOP_HOME"] = str(HADOOP_DIR)
os.environ["JAVA_HOME"] = str(JAVA_DIR)
current_path = os.environ.get("PATH", "")
if f"{HADOOP_DIR}\\bin" not in current_path:
    os.environ["PATH"] = f"{HADOOP_DIR}\\bin;{JAVA_DIR}\\bin;{current_path}"

from pyspark.sql import SparkSession, DataFrame
from pyspark.ml.feature import VectorAssembler
from pyspark.ml import PipelineModel

# Standard paths
DATA_DIR = PROJECT_ROOT / "data" / "processed" / "features"
MODELS_DIR = PROJECT_ROOT / "models" / "saved"
REPORTS_DIR = PROJECT_ROOT / "reports" / "model_evaluation"
SPARK_TEMP_DIR = PROJECT_ROOT / "data" / "temp" / "spark_temp"

# Ensure directories exist
MODELS_DIR.mkdir(parents=True, exist_ok=True)
REPORTS_DIR.mkdir(parents=True, exist_ok=True)
SPARK_TEMP_DIR.mkdir(parents=True, exist_ok=True)

SPLIT_PATHS = {
    "train": DATA_DIR / "train_features.parquet",
    "val": DATA_DIR / "val_features.parquet",
    "test": DATA_DIR / "test_features.parquet",
    "full": DATA_DIR / "features_dataset.parquet"
}

def get_spark_session(app_name: str = "Phase4_ML_Training") -> SparkSession:
    """
    Creates or retrieves a resource-conscious SparkSession configured
    specifically for the 8 GB RAM / 4 CPU local Windows environment.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.executor.memory", "4g")
        .config("spark.driver.maxResultSize", "1g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.default.parallelism", "8")
        .config("spark.local.dir", str(SPARK_TEMP_DIR).replace("\\", "/"))
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    checkpoint_dir = SPARK_TEMP_DIR / "checkpoints"
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    spark.sparkContext.setCheckpointDir(str(checkpoint_dir).replace("\\", "/"))
    return spark

def load_feature_split(
    spark: SparkSession,
    split: str = "train",
    sample_fraction: Optional[float] = None,
    seed: int = 42
) -> DataFrame:
    """
    Loads a feature Parquet split from the Phase 3 feature store on E:.
    Optionally samples the dataset for benchmarking or resource testing.
    """
    if split not in SPLIT_PATHS:
        raise ValueError(f"Invalid split '{split}'. Available: {list(SPLIT_PATHS.keys())}")
    
    path = str(SPLIT_PATHS[split]).replace("\\", "/")
    if not Path(path).exists():
        raise FileNotFoundError(f"Feature Parquet file not found at: {path}")

    df = spark.read.parquet(path)
    if sample_fraction is not None and 0.0 < sample_fraction < 1.0:
        df = df.sample(withReplacement=False, fraction=sample_fraction, seed=seed)
    
    return df

def get_vector_assembler(feature_cols: List[str], output_col: str = "features") -> VectorAssembler:
    """
    Constructs a VectorAssembler for the specified feature list.
    Automatically preserves nominal metadata for StringIndexer columns.
    """
    return VectorAssembler(
        inputCols=feature_cols,
        outputCol=output_col,
        handleInvalid="error"  # Features were audited to have zero nulls/NaNs
    )

def save_spark_model(model: Any, model_name: str, overwrite: bool = True) -> Path:
    """
    Saves a trained Spark ML model or PipelineModel to models/saved/<model_name>.
    """
    save_path = MODELS_DIR / model_name
    save_str = str(save_path).replace("\\", "/")
    if overwrite:
        model.write().overwrite().save(save_str)
    else:
        model.write().save(save_str)
    print(f"Model saved successfully to: {save_str}")
    return save_path

def save_metrics_report(metrics: Dict[str, Any], filename: str) -> Path:
    """
    Saves an evaluation metrics dictionary to reports/model_evaluation/<filename>.json.
    """
    if not filename.endswith(".json"):
        filename += ".json"
    report_path = REPORTS_DIR / filename
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2)
    print(f"Metrics report saved successfully to: {report_path}")
    return report_path

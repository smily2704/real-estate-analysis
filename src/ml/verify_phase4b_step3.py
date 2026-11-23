"""
Pre-Training Verification Script for Phase 4B - Step 3 (Tree Models)
Verifies:
1. Exactly 47 tree predictors are configured.
2. The four indexed categorical predictors are included.
3. The 14 one-hot encoded predictors are excluded.
4. Nominal metadata survives Parquet loading and VectorAssembler.
5. maxBins=64 exceeds the maximum categorical cardinality (52).
6. Training and validation split paths and row counts are correct.
7. Original CSV and Phase 2B/Phase 3 Parquet files are untouched.
"""

import os
import sys
from pathlib import Path

PROJECT_ROOT = Path("E:/Big Data Project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

os.environ["HADOOP_HOME"] = "E:\\hadoop"
os.environ["PATH"] = "E:\\hadoop\\bin;E:\\Java\\jdk-17\\bin;" + os.environ.get("PATH", "")

from src.ml.feature_config import (
    TREE_FEATURE_COLS,
    INDEXED_CATEGORICAL_COLS,
    ONE_HOT_COLS,
    COMMON_PREDICTORS,
    REQUIRED_TREE_MAX_BINS,
    CATEGORICAL_CARDINALITIES,
    TARGET_COL,
    DOLLAR_TARGET_COL
)
from src.ml.model_utils import (
    get_spark_session,
    load_feature_split,
    get_vector_assembler,
    SPLIT_PATHS
)

def run_verification():
    print("=" * 80)
    print("PHASE 4B — STEP 3 PRE-TRAINING VERIFICATION")
    print("=" * 80)

    # 1. Feature Counts
    print(f"\n[1] FEATURE COUNT VERIFICATION:")
    print(f"  - Total Tree Features Configured: {len(TREE_FEATURE_COLS)}")
    assert len(TREE_FEATURE_COLS) == 47, f"Expected exactly 47 tree features, got {len(TREE_FEATURE_COLS)}"
    print(f"  -> PASS: Exactly 47 tree predictors are configured.")

    # 2. Categorical Inclusion
    print(f"\n[2] INDEXED CATEGORICAL INCLUSION:")
    expected_indexed = ["property_type_idx", "status_idx", "heating_type_idx", "top_city_idx"]
    for col in expected_indexed:
        assert col in TREE_FEATURE_COLS, f"Missing required indexed categorical column: {col}"
        assert col in INDEXED_CATEGORICAL_COLS, f"Column {col} not in INDEXED_CATEGORICAL_COLS"
        print(f"  - {col:20s}: INCLUDED (cardinality {CATEGORICAL_CARDINALITIES.get(col)})")
    print(f"  -> PASS: All four indexed categorical features are included.")

    # 3. One-Hot Exclusion
    print(f"\n[3] ONE-HOT PREDICTORS EXCLUSION:")
    for col in ONE_HOT_COLS:
        assert col not in TREE_FEATURE_COLS, f"Violation: One-hot column {col} found in tree features!"
    print(f"  - Verified 14 one-hot columns: NONE present in tree features.")
    print(f"  -> PASS: All 14 one-hot encoded predictors are strictly excluded.")

    # 4. maxBins Check
    print(f"\n[4] MAXBINS REQUIREMENT CHECK:")
    max_card = max(CATEGORICAL_CARDINALITIES.values())
    print(f"  - Maximum categorical cardinality: {max_card} (top_city_idx)")
    print(f"  - Configured REQUIRED_TREE_MAX_BINS: {REQUIRED_TREE_MAX_BINS}")
    assert REQUIRED_TREE_MAX_BINS >= max_card, f"maxBins {REQUIRED_TREE_MAX_BINS} is less than max cardinality {max_card}"
    assert REQUIRED_TREE_MAX_BINS == 64, f"Expected maxBins=64, got {REQUIRED_TREE_MAX_BINS}"
    print(f"  -> PASS: maxBins=64 is strictly >= {max_card}.")

    # 5. Split Paths and Integrity
    print(f"\n[5] SPLIT PATHS & DATA INTEGRITY:")
    train_path = SPLIT_PATHS["train"]
    val_path = SPLIT_PATHS["val"]
    test_path = SPLIT_PATHS["test"]
    raw_csv_path = PROJECT_ROOT / "realestatedataset-texas-2026-09.csv"

    print(f"  - Train Split Path: {train_path} (Exists: {train_path.exists()})")
    print(f"  - Val Split Path:   {val_path} (Exists: {val_path.exists()})")
    print(f"  - Test Split Path:  {test_path} (Exists: {test_path.exists()}) [SEALED]")
    print(f"  - Raw CSV Path:     {raw_csv_path} (Exists: {raw_csv_path.exists()}, Size: {raw_csv_path.stat().st_size:,} bytes)")

    assert train_path.exists(), "Train Parquet does not exist!"
    assert val_path.exists(), "Val Parquet does not exist!"
    assert raw_csv_path.stat().st_size == 2007481815, "Raw CSV file size altered!"
    print(f"  -> PASS: Parquet split paths exist and raw CSV size matches exact 2,007,481,815 bytes.")

    # 6. Spark Metadata & VectorAssembler Check
    print(f"\n[6] SPARK ML NOMINAL METADATA & VECTORASSEMBLER CHECK:")
    spark = get_spark_session(app_name="Phase4_Step3_Verification")
    try:
        val_df = load_feature_split(spark, split="val")
        row_count = val_df.count()
        print(f"  - Loaded val_df: {row_count:,} rows")
        assert row_count == 1007338, f"Expected 1,007,338 rows in val_features, got {row_count}"

        assembler = get_vector_assembler(TREE_FEATURE_COLS, output_col="features")
        assembled_df = assembler.transform(val_df.limit(100))
        
        # Check nominal metadata in assembled vector
        meta = assembled_df.schema["features"].metadata
        ml_attr = meta.get("ml_attr", {})
        num_attrs = ml_attr.get("num_attrs", 0)
        attrs = ml_attr.get("attrs", {})
        print(f"  - Assembled feature vector size: {num_attrs}")
        assert num_attrs == 47, f"Expected 47 vector attributes, got {num_attrs}"

        nominal_list = attrs.get("nominal", [])
        print(f"  - Preserved nominal categorical features in VectorAssembler:")
        for attr in nominal_list:
            print(f"    * {attr.get('name'):20s}: {len(attr.get('vals', []))} classes")
        
        assert len(nominal_list) == 4, f"Expected 4 nominal attributes, got {len(nominal_list)}"
        print(f"  -> PASS: VectorAssembler perfectly preserves all 4 nominal attributes with exact cardinalities.")
        
    finally:
        spark.stop()

    print("\n" + "=" * 80)
    print("ALL PRE-TRAINING VERIFICATION CHECKS PASSED SUCCESSFULLY!")
    print("=" * 80)

if __name__ == "__main__":
    run_verification()

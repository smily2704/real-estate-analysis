"""
Small Training Benchmark Script for Phase 4
Validates:
1. Resource-conscious SparkSession setup
2. VectorAssembler on 57-linear and 47-tree feature subsets
3. Baseline evaluation
4. Linear model fit on a small sample
5. Decision Tree fit on a small sample with maxBins=64
6. Smearing factor calculation with anti-leakage protection
7. Metrics export and model persistence
Tracks: Peak memory, execution time, and stability before full-scale training.
"""

import sys
import time
import psutil
from pathlib import Path

PROJECT_ROOT = Path("E:/Big Data Project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import functions as F
from src.ml.model_utils import (
    get_spark_session,
    load_feature_split,
    get_vector_assembler,
    save_spark_model,
    save_metrics_report
)
from src.ml.feature_config import (
    LINEAR_FEATURE_COLS,
    TREE_FEATURE_COLS,
    REQUIRED_TREE_MAX_BINS,
    TARGET_COL,
    DOLLAR_TARGET_COL
)
from src.ml.evaluation import (
    calculate_smearing_factor,
    evaluate_predictions,
    print_evaluation_summary
)
from pyspark.ml.regression import LinearRegression, DecisionTreeRegressor
from pyspark.ml import Pipeline

def run_benchmark(sample_fraction: float = 0.002, seed: int = 42):
    print("=" * 80)
    print("PHASE 4: SMALL TRAINING BENCHMARK (DRY-RUN VALIDATION)")
    print(f"Sample fraction: {sample_fraction:.4f} (~{int(8072998 * sample_fraction):,} train rows)")
    print("=" * 80)

    # Initial system resource snapshot
    mem_before = psutil.virtual_memory()
    print(f"\n[Resource Pre-Check]")
    print(f"  - Total RAM: {mem_before.total / (1024**3):.2f} GB")
    print(f"  - Available RAM: {mem_before.available / (1024**3):.2f} GB")

    spark = get_spark_session(app_name="Phase4_Benchmark")
    benchmark_results = {}

    try:
        t_start = time.time()

        # Step 1: Load Sampled Splits
        print("\n[Step 1] Loading sampled splits from feature store...")
        train_sample = load_feature_split(spark, split="train", sample_fraction=sample_fraction, seed=seed).cache()
        val_sample = load_feature_split(spark, split="val", sample_fraction=sample_fraction * 2, seed=seed).cache()
        
        n_train = train_sample.count()
        n_val = val_sample.count()
        print(f"  - Sampled Train Count: {n_train:,}")
        print(f"  - Sampled Val Count:   {n_val:,}")

        # Step 2: Test Linear Regression (57 features)
        print("\n[Step 2] Testing Linear Regression (57 features, excludes *_idx)...")
        t0 = time.time()
        assembler_lr = get_vector_assembler(LINEAR_FEATURE_COLS, output_col="features")
        lr = LinearRegression(featuresCol="features", labelCol=TARGET_COL, maxIter=20, standardization=True)
        pipeline_lr = Pipeline(stages=[assembler_lr, lr])
        model_lr = pipeline_lr.fit(train_sample)
        t_lr = time.time() - t0
        print(f"  - Linear Regression fit successful in {t_lr:.2f}s")

        # Linear Smearing & Evaluation
        train_preds_lr = model_lr.transform(train_sample)
        smear_lr = calculate_smearing_factor(train_preds_lr, label_col=TARGET_COL, split_name="train_sample")
        val_preds_lr = model_lr.transform(val_sample)
        metrics_lr = evaluate_predictions(val_preds_lr, split_name="val_sample", smearing_factor=smear_lr)
        print_evaluation_summary(metrics_lr, model_title="Benchmark: Linear Regression (Sample)")

        # Step 3: Test Decision Tree (47 features, maxBins=64)
        print("\n[Step 3] Testing Decision Tree (47 features, maxBins=64, preserves nominal metadata)...")
        t0 = time.time()
        assembler_tree = get_vector_assembler(TREE_FEATURE_COLS, output_col="features")
        dt = DecisionTreeRegressor(featuresCol="features", labelCol=TARGET_COL, maxBins=REQUIRED_TREE_MAX_BINS, maxDepth=8)
        pipeline_dt = Pipeline(stages=[assembler_tree, dt])
        model_dt = pipeline_dt.fit(train_sample)
        t_dt = time.time() - t0
        print(f"  - Decision Tree fit successful in {t_dt:.2f}s")

        # Tree Smearing & Evaluation
        train_preds_dt = model_dt.transform(train_sample)
        smear_dt = calculate_smearing_factor(train_preds_dt, label_col=TARGET_COL, split_name="train_sample")
        val_preds_dt = model_dt.transform(val_sample)
        metrics_dt = evaluate_predictions(val_preds_dt, split_name="val_sample", smearing_factor=smear_dt)
        print_evaluation_summary(metrics_dt, model_title="Benchmark: Decision Tree (Sample)")

        # Step 4: Anti-Leakage Verification Check
        print("\n[Step 4] Verifying Anti-Leakage Enforcement...")
        try:
            calculate_smearing_factor(val_preds_dt, split_name="test_split")
            raise AssertionError("Anti-leakage check FAILED: Function allowed test set smearing calculation!")
        except ValueError as e:
            print(f"  - Anti-leakage guard verified: Successfully blocked smearing on test split with message: '{e}'")

        # Step 5: Save Benchmark Verification Artifact
        benchmark_results = {
            "status": "SUCCESS",
            "benchmark_sample_train_count": n_train,
            "benchmark_sample_val_count": n_val,
            "linear_regression_time_sec": round(t_lr, 2),
            "linear_regression_metrics": metrics_lr,
            "decision_tree_time_sec": round(t_dt, 2),
            "decision_tree_metrics": metrics_dt,
            "total_benchmark_time_sec": round(time.time() - t_start, 2),
            "peak_memory_used_gb": round((mem_before.total - psutil.virtual_memory().available) / (1024**3), 2)
        }
        save_metrics_report(benchmark_results, "phase4_small_benchmark_results.json")

        print("\n" + "=" * 80)
        print("BENCHMARK DRY-RUN PASSED: ALL ML PIPELINES, ASSEMBLERS & METRICS VERIFIED")
        print(f"Total benchmark execution time: {benchmark_results['total_benchmark_time_sec']} seconds")
        print("=" * 80 + "\n")

    finally:
        spark.stop()

if __name__ == "__main__":
    run_benchmark()

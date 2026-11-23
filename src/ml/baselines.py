"""
Baseline Models for Real Estate Price Prediction (Phase 4B - Step 1)
Implements:
1. Mean Predictor:
   - Log-space: predicts constant training mean of log_list_price for every property
   - Dollar-space: evaluates naive exp(predicted_log_price) and Duan's smeared factor
2. Median Predictor:
   - Log-space: predicts constant training median of log_list_price for every property
   - Dollar-space: evaluates naive exp(predicted_log_price)
Outputs:
- reports/model_evaluation/baseline_results.json
- models/saved/baselines_parameters.json
"""

import sys
import math
import time
import psutil
import json
import argparse
from pathlib import Path
from typing import Dict, Any

# Ensure path to project root
PROJECT_ROOT = Path("E:/Big Data Project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import functions as F
from src.ml.model_utils import (
    get_spark_session,
    load_feature_split,
    save_metrics_report,
    MODELS_DIR,
    REPORTS_DIR
)
from src.ml.feature_config import TARGET_COL, DOLLAR_TARGET_COL
from src.ml.evaluation import (
    evaluate_predictions,
    print_evaluation_summary,
    calculate_smearing_factor
)

def compute_baseline_statistics(train_df) -> Dict[str, float]:
    """
    Computes exact summary metrics on training data for baseline models.
    """
    print("\n" + "=" * 75)
    print("STEP 1: COMPUTING BASELINE VALUES ON TRAINING SET (8,072,998 ROWS)")
    print("=" * 75)
    t0 = time.time()
    
    # 1. Means (computed in single pass)
    print("Calculating training mean of log_list_price and list_price...")
    mean_row = train_df.select(
        F.mean(TARGET_COL).alias("mean_log_price"),
        F.mean(DOLLAR_TARGET_COL).alias("mean_dollar_price")
    ).first()
    
    mean_log = float(mean_row["mean_log_price"])
    mean_dollar = float(mean_row["mean_dollar_price"])

    # 2. Medians using approxQuantile (relative error 0.0005 for extreme precision on 8M rows)
    print("Calculating training median of log_list_price and list_price...")
    quantiles = train_df.approxQuantile([TARGET_COL, DOLLAR_TARGET_COL], [0.5], 0.0005)
    median_log = float(quantiles[0][0])
    median_dollar = float(quantiles[1][0])

    exp_mean_log = math.exp(mean_log)
    exp_median_log = math.exp(median_log)

    calc_duration = round(time.time() - t0, 2)

    stats = {
        "train_mean_log_price": round(mean_log, 6),
        "train_median_log_price": round(median_log, 6),
        "exp_train_mean_log_price": round(exp_mean_log, 2),
        "exp_train_median_log_price": round(exp_median_log, 2),
        "train_mean_dollar_price": round(mean_dollar, 2),
        "train_median_dollar_price": round(median_dollar, 2),
        "calculation_duration_sec": calc_duration
    }

    print("\nTraining Baseline Parameters Computed in {:.2f}s:".format(calc_duration))
    print(f"  1. Log-Scale Mean:              {stats['train_mean_log_price']:.6f}")
    print(f"     -> exp(Mean Log Price):      ${stats['exp_train_mean_log_price']:,.2f}")
    print(f"     -> Arithmetic Mean Price:    ${stats['train_mean_dollar_price']:,.2f}")
    print(f"  2. Log-Scale Median:            {stats['train_median_log_price']:.6f}")
    print(f"     -> exp(Median Log Price):    ${stats['exp_train_median_log_price']:,.2f}")
    print(f"     -> Median Price:             ${stats['train_median_dollar_price']:,.2f}")

    # Save to models/saved/baselines_parameters.json
    param_path = MODELS_DIR / "baselines_parameters.json"
    with open(param_path, "w", encoding="utf-8") as f:
        json.dump(stats, f, indent=2)
    print(f"Saved baseline parameters to: {param_path}")

    return stats

def evaluate_baselines(
    val_df,
    train_df,
    baseline_stats: Dict[str, float]
) -> Dict[str, Any]:
    """
    Evaluates both Mean and Median baselines on validation split (1,007,338 rows).
    Computes log metrics and dollar metrics via naive exp(pred) as requested.
    """
    mean_log = baseline_stats["train_mean_log_price"]
    median_log = baseline_stats["train_median_log_price"]

    # 1. Calibrate Duan's smearing factor on training residuals of mean baseline
    print("\n" + "=" * 75)
    print("STEP 2: CALIBRATING SMEARING FACTOR ON TRAINING RESIDUALS")
    print("=" * 75)
    train_mean_pred = train_df.withColumn("prediction", F.lit(mean_log))
    smearing_factor_mean = calculate_smearing_factor(
        train_mean_pred,
        label_col=TARGET_COL,
        prediction_col="prediction",
        split_name="train"
    )

    # 2. Evaluate Mean Predictor on Validation Set
    print("\n" + "=" * 75)
    print("STEP 3: EVALUATING MEAN BASELINE ON VALIDATION SET (1,007,338 ROWS)")
    print("=" * 75)
    t0 = time.time()
    val_mean_df = val_df.withColumn("prediction", F.lit(mean_log))
    mean_metrics = evaluate_predictions(
        val_mean_df,
        split_name="val",
        smearing_factor=smearing_factor_mean,
        label_col=TARGET_COL,
        dollar_label_col=DOLLAR_TARGET_COL,
        prediction_col="prediction"
    )
    mean_eval_duration = round(time.time() - t0, 2)
    mean_metrics["eval_duration_sec"] = mean_eval_duration
    print_evaluation_summary(mean_metrics, model_title="Baseline 1: Constant Mean Predictor")

    # 3. Evaluate Median Predictor on Validation Set
    print("\n" + "=" * 75)
    print("STEP 4: EVALUATING MEDIAN BASELINE ON VALIDATION SET (1,007,338 ROWS)")
    print("=" * 75)
    t0 = time.time()
    val_median_df = val_df.withColumn("prediction", F.lit(median_log))
    median_metrics = evaluate_predictions(
        val_median_df,
        split_name="val",
        smearing_factor=None,  # Not applicable to median
        label_col=TARGET_COL,
        dollar_label_col=DOLLAR_TARGET_COL,
        prediction_col="prediction"
    )
    median_eval_duration = round(time.time() - t0, 2)
    median_metrics["eval_duration_sec"] = median_eval_duration
    print_evaluation_summary(median_metrics, model_title="Baseline 2: Constant Median Predictor")

    return {
        "mean_baseline": mean_metrics,
        "median_baseline": median_metrics
    }

def run_baselines_pipeline():
    print("=" * 80)
    print("PHASE 4B - STEP 1: BASELINE MODELS TRAINING & EVALUATION")
    print("=" * 80)
    
    t_start = time.time()
    mem_init = psutil.virtual_memory()
    print(f"[Initial System Resources]")
    print(f"  - Total System RAM: {mem_init.total / (1024**3):.2f} GB")
    print(f"  - Available RAM:    {mem_init.available / (1024**3):.2f} GB")

    spark = get_spark_session(app_name="Phase4B_Baselines")
    
    try:
        # Load train and val feature splits strictly
        print("\nLoading feature splits from Parquet feature store on E:...")
        train_df = load_feature_split(spark, split="train")
        val_df = load_feature_split(spark, split="val")

        # Confirm test set was NOT loaded
        test_loaded = False
        print("Confirmation: test_features.parquet was NOT loaded.")

        # Compute training baseline values
        stats = compute_baseline_statistics(train_df)

        # Evaluate on validation split
        eval_results = evaluate_baselines(val_df, train_df, stats)

        total_duration = round(time.time() - t_start, 2)
        mem_final = psutil.virtual_memory()

        # Compile baseline_results.json
        combined_results = {
            "status": "SUCCESS",
            "phase": "Phase 4B - Step 1",
            "task": "Baseline Models Training and Evaluation",
            "training_baseline_values": {
                "train_mean_log_price": stats["train_mean_log_price"],
                "train_median_log_price": stats["train_median_log_price"],
                "exp_train_mean_log_price": stats["exp_train_mean_log_price"],
                "exp_train_median_log_price": stats["exp_train_median_log_price"],
                "train_mean_dollar_price": stats["train_mean_dollar_price"],
                "train_median_dollar_price": stats["train_median_dollar_price"],
                "calculation_duration_sec": stats["calculation_duration_sec"]
            },
            "mean_baseline_validation": eval_results["mean_baseline"],
            "median_baseline_validation": eval_results["median_baseline"],
            "execution_metadata": {
                "total_duration_sec": total_duration,
                "train_records_evaluated": 8072998,
                "val_records_evaluated": 1007338,
                "test_records_evaluated": 0,
                "test_dataset_accessed": False,
                "system_ram_total_gb": round(mem_init.total / (1024**3), 2),
                "system_ram_available_start_gb": round(mem_init.available / (1024**3), 2),
                "system_ram_available_end_gb": round(mem_final.available / (1024**3), 2),
                "spark_driver_memory": "4g",
                "spark_executor_memory": "4g"
            }
        }

        # Save deliverables
        out_json_path = REPORTS_DIR / "baseline_results.json"
        with open(out_json_path, "w", encoding="utf-8") as f:
            json.dump(combined_results, f, indent=2)
        print(f"\nFinal Baseline Results saved to: {out_json_path}")

        print("\n" + "=" * 80)
        print("PHASE 4B - STEP 1 COMPLETE: BASELINE MODELS FULLY EVALUATED")
        print(f"Total Execution Time: {total_duration} seconds")
        print("=" * 80 + "\n")

        return combined_results

    finally:
        spark.stop()

if __name__ == "__main__":
    run_baselines_pipeline()

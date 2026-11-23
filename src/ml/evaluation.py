"""
Evaluation Metrics & Anti-Leakage Evaluation Module for Phase 4
Implements:
1. Log-space regression metrics: MAE, RMSE, R²
2. Dollar-space naive back-transformed metrics: exp(prediction)
3. Duan's non-parametric smearing estimator for expected mean price / portfolio totals
4. Strict anti-leakage enforcement (forbids smearing factor calibration on test split)
5. Comprehensive evaluation report generator
"""

import math
from typing import Dict, Any, Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.ml.evaluation import RegressionEvaluator

def calculate_smearing_factor(
    train_predictions_df: DataFrame,
    label_col: str = "log_list_price",
    prediction_col: str = "prediction",
    split_name: str = "train"
) -> float:
    """
    Computes Duan's non-parametric smearing factor S_hat on training residuals:
        S_hat = (1 / N) * sum(exp(e_i))
    where e_i = log_price - log_prediction.

    STRICT ANTI-LEAKAGE ENFORCEMENT:
    Raises a ValueError if split_name indicates test set evaluation.
    """
    if "test" in split_name.lower():
        raise ValueError(
            "CRITICAL ANTI-LEAKAGE VIOLATION: "
            "Duan's smearing factor MUST NOT be calibrated on the test set! "
            "It must be calibrated strictly on training or out-of-fold residuals."
        )

    # Compute residual e_i and exp(e_i)
    residual_df = train_predictions_df.withColumn(
        "_exp_residual",
        F.exp(F.col(label_col) - F.col(prediction_col))
    )

    # Calculate arithmetic mean of exp(e_i)
    smearing_factor = residual_df.select(F.mean("_exp_residual")).first()[0]
    smearing_factor = float(smearing_factor)

    print(f"[{split_name.upper()}] Duan's Smearing Factor Calibrated: {smearing_factor:.6f}")
    return smearing_factor

def evaluate_predictions(
    predictions_df: DataFrame,
    split_name: str = "val",
    smearing_factor: Optional[float] = None,
    label_col: str = "log_list_price",
    dollar_label_col: str = "list_price",
    prediction_col: str = "prediction"
) -> Dict[str, Any]:
    """
    Evaluates model predictions across both log space and dollar space.
    Computes:
    - Log space: MAE, RMSE, R²
    - Dollar space (Naive exp(pred)): MAE, RMSE, MedAE, MAPE, Total Portfolio Sum
    - Dollar space (Smeared): MAE, RMSE, Total Portfolio Sum (if smearing_factor is provided)
    """
    # 1. Log-Space Evaluators
    rmse_eval = RegressionEvaluator(labelCol=label_col, predictionCol=prediction_col, metricName="rmse")
    mae_eval = RegressionEvaluator(labelCol=label_col, predictionCol=prediction_col, metricName="mae")
    r2_eval = RegressionEvaluator(labelCol=label_col, predictionCol=prediction_col, metricName="r2")

    log_rmse = float(rmse_eval.evaluate(predictions_df))
    log_mae = float(mae_eval.evaluate(predictions_df))
    log_r2 = float(r2_eval.evaluate(predictions_df))

    # 2. Add Dollar Predictions
    # Naive exponentiation
    eval_df = predictions_df.withColumn(
        "dollar_pred_naive",
        F.exp(F.col(prediction_col))
    ).withColumn(
        "abs_dollar_error_naive",
        F.abs(F.col(dollar_label_col) - F.col("dollar_pred_naive"))
    ).withColumn(
        "sq_dollar_error_naive",
        F.pow(F.col(dollar_label_col) - F.col("dollar_pred_naive"), 2)
    ).withColumn(
        "pct_dollar_error_naive",
        F.abs(F.col(dollar_label_col) - F.col("dollar_pred_naive")) / F.greatest(F.col(dollar_label_col), F.lit(1.0))
    )

    if smearing_factor is not None:
        eval_df = eval_df.withColumn(
            "dollar_pred_smeared",
            F.col("dollar_pred_naive") * F.lit(smearing_factor)
        ).withColumn(
            "abs_dollar_error_smeared",
            F.abs(F.col(dollar_label_col) - F.col("dollar_pred_smeared"))
        ).withColumn(
            "sq_dollar_error_smeared",
            F.pow(F.col(dollar_label_col) - F.col("dollar_pred_smeared"), 2)
        ).withColumn(
            "pct_dollar_error_smeared",
            F.abs(F.col(dollar_label_col) - F.col("dollar_pred_smeared")) / F.greatest(F.col(dollar_label_col), F.lit(1.0))
        )

    # 3. Compute Aggregates in a Single Spark Pass
    agg_exprs = [
        F.count("*").alias("count"),
        F.mean("abs_dollar_error_naive").alias("mean_abs_error_naive"),
        F.mean("sq_dollar_error_naive").alias("mean_sq_error_naive"),
        F.mean("pct_dollar_error_naive").alias("mean_pct_error_naive"),
        F.sum(dollar_label_col).alias("actual_portfolio_total"),
        F.sum("dollar_pred_naive").alias("naive_portfolio_total")
    ]

    if smearing_factor is not None:
        agg_exprs.extend([
            F.mean("abs_dollar_error_smeared").alias("mean_abs_error_smeared"),
            F.mean("sq_dollar_error_smeared").alias("mean_sq_error_smeared"),
            F.mean("pct_dollar_error_smeared").alias("mean_pct_error_smeared"),
            F.sum("dollar_pred_smeared").alias("smeared_portfolio_total")
        ])

    agg_row = eval_df.agg(*agg_exprs).first()

    total_count = int(agg_row["count"])
    dollar_mae_naive = float(agg_row["mean_abs_error_naive"])
    dollar_rmse_naive = float(math.sqrt(agg_row["mean_sq_error_naive"]))
    dollar_mape_naive = float(agg_row["mean_pct_error_naive"]) * 100.0

    actual_sum = float(agg_row["actual_portfolio_total"])
    naive_sum = float(agg_row["naive_portfolio_total"])
    naive_coverage_pct = round((naive_sum / actual_sum) * 100.0, 2) if actual_sum > 0 else 0.0

    metrics = {
        "split": split_name,
        "sample_count": total_count,
        "log_metrics": {
            "mae": round(log_mae, 4),
            "rmse": round(log_rmse, 4),
            "r2": round(log_r2, 4)
        },
        "dollar_metrics_naive": {
            "mae": round(dollar_mae_naive, 2),
            "rmse": round(dollar_rmse_naive, 2),
            "mape_pct": round(dollar_mape_naive, 2),
            "actual_total_usd": round(actual_sum, 2),
            "predicted_total_usd": round(naive_sum, 2),
            "portfolio_coverage_pct": naive_coverage_pct
        }
    }

    if smearing_factor is not None:
        dollar_mae_smeared = float(agg_row["mean_abs_error_smeared"])
        dollar_rmse_smeared = float(math.sqrt(agg_row["mean_sq_error_smeared"]))
        dollar_mape_smeared = float(agg_row["mean_pct_error_smeared"]) * 100.0
        smeared_sum = float(agg_row["smeared_portfolio_total"])
        smeared_coverage_pct = round((smeared_sum / actual_sum) * 100.0, 2) if actual_sum > 0 else 0.0

        metrics["dollar_metrics_smeared"] = {
            "smearing_factor": round(smearing_factor, 6),
            "mae": round(dollar_mae_smeared, 2),
            "rmse": round(dollar_rmse_smeared, 2),
            "mape_pct": round(dollar_mape_smeared, 2),
            "predicted_total_usd": round(smeared_sum, 2),
            "portfolio_coverage_pct": smeared_coverage_pct
        }

    return metrics

def print_evaluation_summary(metrics: Dict[str, Any], model_title: str = "Model"):
    """
    Prints a clean, formatted evaluation table.
    """
    split = metrics.get("split", "val").upper()
    log_m = metrics.get("log_metrics", {})
    dol_n = metrics.get("dollar_metrics_naive", {})
    dol_s = metrics.get("dollar_metrics_smeared", None)

    print("\n" + "=" * 70)
    print(f"EVALUATION RESULTS: {model_title} [{split} SPLIT - {metrics.get('sample_count', 0):,} rows]")
    print("=" * 70)
    print(f"  Log-Scale Target (log_list_price):")
    print(f"    - MAE:  {log_m.get('mae', 0.0):.4f}")
    print(f"    - RMSE: {log_m.get('rmse', 0.0):.4f}")
    print(f"    - R²:   {log_m.get('r2', 0.0):.4f}")
    print(f"  Dollar Space (Naive exp(pred)):")
    print(f"    - Dollar MAE:             ${dol_n.get('mae', 0.0):,.2f}")
    print(f"    - Dollar RMSE:            ${dol_n.get('rmse', 0.0):,.2f}")
    print(f"    - Dollar MAPE:            {dol_n.get('mape_pct', 0.0):.2f}%")
    print(f"    - Actual Portfolio Sum:   ${dol_n.get('actual_total_usd', 0.0):,.2f}")
    print(f"    - Naive Portfolio Sum:    ${dol_n.get('predicted_total_usd', 0.0):,.2f} ({dol_n.get('portfolio_coverage_pct', 0.0):.2f}%)")

    if dol_s:
        print(f"  Dollar Space (Duan's Smeared Factor S={dol_s.get('smearing_factor', 1.0):.4f}):")
        print(f"    - Dollar MAE:             ${dol_s.get('mae', 0.0):,.2f}")
        print(f"    - Dollar RMSE:            ${dol_s.get('rmse', 0.0):,.2f}")
        print(f"    - Dollar MAPE:            {dol_s.get('mape_pct', 0.0):.2f}%")
        print(f"    - Smeared Portfolio Sum:  ${dol_s.get('predicted_total_usd', 0.0):,.2f} ({dol_s.get('portfolio_coverage_pct', 0.0):.2f}%)")
    print("=" * 70 + "\n")

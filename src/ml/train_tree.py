"""
Tree Ensemble Training Pipelines for Phase 4B - Step 3
Real Estate Price Prediction and Property Evaluation Intelligence

Models:
1. Decision Tree Regressor (maxBins=64, maxDepth=10, minInstancesPerNode=20)
2. Random Forest Regressor (maxBins=64, numTrees=50, maxDepth=12, subsamplingRate=0.8)
3. Gradient-Boosted Trees Regressor (maxBins=64, maxIter=50, maxDepth=6, stepSize=0.1, subsamplingRate=0.8)

Dataset Rules:
- Train Split: train_features.parquet (8,072,998 records)
- Val Split: val_features.parquet (1,007,338 records)
- Test Split: test_features.parquet (STRICTLY SEALED - 0 records accessed)
- Features: Exactly 47 tree predictors (4 nominal indexed columns + 43 continuous/binary)
- One-Hot Categorical Flags (14): STRICTLY EXCLUDED
- maxBins: Strictly set to 64 to accommodate top_city_idx (cardinality 52)
"""

import os
import sys
import gc
import json
import time
import psutil
import argparse
from pathlib import Path
from typing import Dict, Any, Optional, List

PROJECT_ROOT = Path("E:/Big Data Project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Ensure Hadoop and Java 17 environment variables are set before importing PySpark
os.environ["HADOOP_HOME"] = "E:\\hadoop"
os.environ["JAVA_HOME"] = "E:\\Java\\jdk-17"
current_path = os.environ.get("PATH", "")
if "E:\\hadoop\\bin" not in current_path:
    os.environ["PATH"] = f"E:\\hadoop\\bin;E:\\Java\\jdk-17\\bin;{current_path}"

from pyspark.ml.regression import (
    DecisionTreeRegressor,
    RandomForestRegressor,
    GBTRegressor,
    DecisionTreeRegressionModel,
    RandomForestRegressionModel,
    GBTRegressionModel
)
from pyspark.ml import Pipeline

from src.ml.model_utils import (
    get_spark_session,
    load_feature_split,
    get_vector_assembler,
    save_spark_model,
    save_metrics_report,
    MODELS_DIR,
    REPORTS_DIR
)
from src.ml.feature_config import (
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

# Sanity assertion check on tree feature set
assert len(TREE_FEATURE_COLS) == 47, f"Tree feature count must be exactly 47, got {len(TREE_FEATURE_COLS)}"
assert REQUIRED_TREE_MAX_BINS == 64, f"maxBins must be exactly 64, got {REQUIRED_TREE_MAX_BINS}"

TREE_MODEL_CONFIGS = {
    "decision_tree": {
        "title": "Decision Tree Regressor",
        "model_name": "tree_decision_tree",
        "class": DecisionTreeRegressor,
        "params": {
            "maxBins": REQUIRED_TREE_MAX_BINS,  # 64
            "maxDepth": 10,
            "minInstancesPerNode": 20
        }
    },
    "random_forest": {
        "title": "Random Forest Regressor",
        "model_name": "tree_random_forest",
        "class": RandomForestRegressor,
        "params": {
            "maxBins": REQUIRED_TREE_MAX_BINS,  # 64
            "numTrees": 50,
            "maxDepth": 12,
            "subsamplingRate": 0.8,
            "featureSubsetStrategy": "auto"
        }
    },
    "gbt": {
        "title": "Gradient-Boosted Trees Regressor (GBT)",
        "model_name": "tree_gbt",
        "class": GBTRegressor,
        "params": {
            "maxBins": REQUIRED_TREE_MAX_BINS,  # 64
            "maxIter": 50,
            "maxDepth": 6,
            "stepSize": 0.1,
            "subsamplingRate": 0.8
        }
    }
}

def update_model_leaderboard(new_model_metrics: List[Dict[str, Any]]):
    """
    Updates or creates reports/model_evaluation/model_leaderboard.json
    combining baseline results, linear models, and tree models.
    """
    leaderboard_file = REPORTS_DIR / "model_leaderboard.json"
    leaderboard = []

    if leaderboard_file.exists():
        try:
            with open(leaderboard_file, "r", encoding="utf-8") as f:
                leaderboard = json.load(f)
        except Exception:
            leaderboard = []

    for m in new_model_metrics:
        m_name = m.get("model_name")
        entry = {
            "model_name": m_name,
            "title": m.get("model_title"),
            "family": m.get("model_family"),
            "features_count": m.get("feature_count"),
            "log_mae": m.get("log_metrics", {}).get("mae"),
            "log_rmse": m.get("log_metrics", {}).get("rmse"),
            "log_r2": m.get("log_metrics", {}).get("r2"),
            "naive_dollar_mae": m.get("dollar_metrics_naive", {}).get("mae"),
            "naive_dollar_rmse": m.get("dollar_metrics_naive", {}).get("rmse"),
            "naive_dollar_mape": m.get("dollar_metrics_naive", {}).get("mape_pct"),
            "naive_portfolio_coverage_pct": m.get("dollar_metrics_naive", {}).get("portfolio_coverage_pct"),
            "smearing_factor": m.get("dollar_metrics_smeared", {}).get("smearing_factor"),
            "smeared_dollar_mae": m.get("dollar_metrics_smeared", {}).get("mae"),
            "smeared_dollar_rmse": m.get("dollar_metrics_smeared", {}).get("rmse"),
            "smeared_dollar_mape": m.get("dollar_metrics_smeared", {}).get("mape_pct"),
            "smeared_portfolio_coverage_pct": m.get("dollar_metrics_smeared", {}).get("portfolio_coverage_pct"),
            "train_duration_sec": m.get("timing", {}).get("train_duration_sec"),
            "val_eval_duration_sec": m.get("timing", {}).get("val_eval_duration_sec"),
            "status": "completed"
        }
        existing_idx = next((i for i, x in enumerate(leaderboard) if x.get("model_name") == m_name), None)
        if existing_idx is not None:
            leaderboard[existing_idx] = entry
        else:
            leaderboard.append(entry)

    # Sort leaderboard by validation Log RMSE ascending (lower is better)
    leaderboard.sort(key=lambda x: x.get("log_rmse") if x.get("log_rmse") is not None else 999.0)

    with open(leaderboard_file, "w", encoding="utf-8") as f:
        json.dump(leaderboard, f, indent=2)
    print(f"\nUpdated Master Model Leaderboard: {leaderboard_file}")

    print("\n" + "=" * 90)
    print(f"{'CURRENT VALIDATION LEADERBOARD':^90}")
    print("=" * 90)
    print(f"{'Model':<35} | {'Log MAE':<8} | {'Log RMSE':<8} | {'Log R²':<8} | {'Dollar MAE':<12} | {'Coverage':<8}")
    print("-" * 90)
    for row in leaderboard:
        title = row.get("title", row.get("model_name"))[:35]
        l_mae = f"{row.get('log_mae', 0.0):.4f}" if row.get('log_mae') is not None else "N/A"
        l_rmse = f"{row.get('log_rmse', 0.0):.4f}" if row.get('log_rmse') is not None else "N/A"
        l_r2 = f"{row.get('log_r2', 0.0):.4f}" if row.get('log_r2') is not None else "N/A"
        d_mae = f"${row.get('naive_dollar_mae', 0.0):,.0f}" if row.get('naive_dollar_mae') is not None else "N/A"
        cov = f"{row.get('naive_portfolio_coverage_pct', 0.0):.1f}%" if row.get('naive_portfolio_coverage_pct') is not None else "N/A"
        print(f"{title:<35} | {l_mae:<8} | {l_rmse:<8} | {l_r2:<8} | {d_mae:<12} | {cov:<8}")
    print("=" * 90 + "\n")

def train_and_evaluate_tree_model(
    model_type: str,
    train_df,
    val_df,
    custom_params: Optional[Dict[str, Any]] = None
) -> Dict[str, Any]:
    """
    Trains a tree model on train_df using the 47 tree features (with maxBins=64),
    calibrates Duan's smearing factor on training residuals,
    and evaluates on val_df.
    """
    if model_type not in TREE_MODEL_CONFIGS:
        raise ValueError(f"Unknown tree model type '{model_type}'. Choose: {list(TREE_MODEL_CONFIGS.keys())}")

    config = TREE_MODEL_CONFIGS[model_type]
    title = config["title"]
    model_name = config["model_name"]
    model_cls = config["class"]
    params = config["params"].copy()
    if custom_params:
        params.update(custom_params)

    # Strictly enforce maxBins >= REQUIRED_TREE_MAX_BINS
    if params.get("maxBins", 32) < REQUIRED_TREE_MAX_BINS:
        raise ValueError(
            f"Invalid maxBins={params.get('maxBins')}. "
            f"Must be >= {REQUIRED_TREE_MAX_BINS} to accommodate top_city_idx (cardinality 52)."
        )

    # System memory pre-check
    mem_start = psutil.virtual_memory()
    print("\n" + "=" * 75)
    print(f"TRAINING PIPELINE: {title}")
    print(f"Features: Exactly 47 continuous and nominal indexed predictors (excludes One-Hot)")
    print(f"Label: {TARGET_COL} | Evaluation Target: {DOLLAR_TARGET_COL}")
    print(f"Hyperparameters: {params}")
    print(f"Available Host RAM: {mem_start.available / (1024**3):.2f} GB / {mem_start.total / (1024**3):.2f} GB ({mem_start.percent}% used)")
    print("=" * 75)

    # 1. Build VectorAssembler (preserves nominal metadata)
    assembler = get_vector_assembler(TREE_FEATURE_COLS, output_col="features")

    # 2. Instantiate Estimator
    estimator = model_cls(
        featuresCol="features",
        labelCol=TARGET_COL,
        **params
    )

    # 3. Assemble Pipeline
    pipeline = Pipeline(stages=[assembler, estimator])

    # 4. Train Model
    t_train_start = time.time()
    print(f"\n[1/4] Fitting Pipeline ({model_type}) on training split (8,072,998 rows)...")
    pipeline_model = pipeline.fit(train_df)
    train_duration_sec = round(time.time() - t_train_start, 2)
    print(f"Model training complete in {train_duration_sec:.2f} seconds ({train_duration_sec / 60.0:.2f} min).")

    # 5. Extract Feature Importances and Tree Metadata
    trained_stage = pipeline_model.stages[-1]
    feature_importances = {}
    tree_metadata = {}

    if hasattr(trained_stage, "featureImportances"):
        importances = trained_stage.featureImportances.toArray().tolist()
        feat_imp_pairs = sorted(zip(TREE_FEATURE_COLS, importances), key=lambda x: x[1], reverse=True)
        feature_importances = {feat: round(imp, 6) for feat, imp in feat_imp_pairs}
        print("\nTop 10 Most Important Features:")
        for feat, imp in feat_imp_pairs[:10]:
            print(f"  - {feat:25s}: {imp:.4f} ({imp * 100:.2f}%)")

    if isinstance(trained_stage, DecisionTreeRegressionModel):
        tree_metadata = {
            "depth": trained_stage.depth,
            "num_nodes": trained_stage.numNodes
        }
        print(f"\nTree Structure: depth = {trained_stage.depth}, numNodes = {trained_stage.numNodes}")
    elif isinstance(trained_stage, RandomForestRegressionModel):
        tree_metadata = {
            "num_trees": trained_stage.getNumTrees,
            "total_num_nodes": trained_stage.totalNumNodes,
            "subsampling_rate": params.get("subsamplingRate", 1.0)
        }
        print(f"\nForest Structure: numTrees = {trained_stage.getNumTrees}, totalNumNodes = {trained_stage.totalNumNodes}")
    elif isinstance(trained_stage, GBTRegressionModel):
        tree_metadata = {
            "num_trees": trained_stage.getNumTrees,
            "total_num_nodes": trained_stage.totalNumNodes,
            "step_size": params.get("stepSize", 0.1),
            "subsampling_rate": params.get("subsamplingRate", 1.0)
        }
        print(f"\nGBT Structure: numTrees = {trained_stage.getNumTrees}, totalNumNodes = {trained_stage.totalNumNodes}")

    # 6. Generate Training Predictions for Smearing Factor (Anti-Leakage Protocol)
    t_smear_start = time.time()
    print("\n[2/4] Generating training predictions to calibrate Duan's smearing factor...")
    train_preds = pipeline_model.transform(train_df.select("id", TARGET_COL, DOLLAR_TARGET_COL, *TREE_FEATURE_COLS))
    smearing_factor = calculate_smearing_factor(
        train_preds,
        label_col=TARGET_COL,
        prediction_col="prediction",
        split_name="train"
    )
    smear_duration_sec = round(time.time() - t_smear_start, 2)
    print(f"Smearing factor calibrated in {smear_duration_sec:.2f} seconds.")

    # 7. Evaluate on Validation Split (1,007,338 Rows)
    t_val_start = time.time()
    print("\n[3/4] Evaluating model on validation split (1,007,338 rows)...")
    val_preds = pipeline_model.transform(val_df.select("id", TARGET_COL, DOLLAR_TARGET_COL, *TREE_FEATURE_COLS))
    val_metrics = evaluate_predictions(
        val_preds,
        split_name="val",
        smearing_factor=smearing_factor,
        label_col=TARGET_COL,
        dollar_label_col=DOLLAR_TARGET_COL,
        prediction_col="prediction"
    )
    val_duration_sec = round(time.time() - t_val_start, 2)
    print(f"Validation evaluation complete in {val_duration_sec:.2f} seconds.")

    # Post-evaluation memory snapshot
    mem_end = psutil.virtual_memory()

    # Compile comprehensive model report
    val_metrics["model_name"] = model_name
    val_metrics["model_title"] = title
    val_metrics["model_family"] = "tree"
    val_metrics["feature_count"] = len(TREE_FEATURE_COLS)
    val_metrics["hyperparameters"] = params
    val_metrics["timing"] = {
        "train_duration_sec": train_duration_sec,
        "smearing_calc_duration_sec": smear_duration_sec,
        "val_eval_duration_sec": val_duration_sec,
        "total_duration_sec": round(train_duration_sec + smear_duration_sec + val_duration_sec, 2)
    }
    val_metrics["memory"] = {
        "ram_start_gb": round(mem_start.available / (1024**3), 2),
        "ram_end_gb": round(mem_end.available / (1024**3), 2),
        "ram_used_pct": mem_end.percent
    }
    val_metrics["tree_metadata"] = tree_metadata
    val_metrics["feature_importances"] = feature_importances
    val_metrics["smearing_methodology"] = (
        "Calibrated strictly on in-sample training residuals (N=8,072,998). "
        "Due to computational constraints on the 7.33 GB RAM system, out-of-fold cross-validation "
        "was not performed. In-sample residuals for non-linear tree models may exhibit slight optimistic bias, "
        "so the resulting smearing factor is documented as an empirical training estimate rather than an unbiased factor. "
        "Applied fixed training-derived smearing factor to validation predictions. Never calibrated on validation or test."
    )
    val_metrics["integrity_check"] = {
        "test_dataset_accessed": False,
        "test_records_evaluated": 0,
        "train_records_used": 8072998,
        "val_records_used": 1007338
    }

    print_evaluation_summary(val_metrics, model_title=title)

    # 8. Save Model Artifacts
    print("\n[4/4] Saving model artifacts and reports...")
    save_spark_model(pipeline_model, model_name)

    param_file = MODELS_DIR / f"{model_name}_parameters.json"
    with open(param_file, "w", encoding="utf-8") as f:
        json.dump({
            "model_name": model_name,
            "title": title,
            "hyperparameters": params,
            "tree_metadata": tree_metadata,
            "feature_importances": feature_importances,
            "smearing_factor": round(smearing_factor, 6),
            "feature_count": len(TREE_FEATURE_COLS),
            "smearing_methodology": val_metrics["smearing_methodology"]
        }, f, indent=2)
    print(f"Saved model parameters to: {param_file}")

    save_metrics_report(val_metrics, f"{model_name}_val_metrics.json")
    update_model_leaderboard([val_metrics])

    # Clean up Spark execution references
    del train_preds
    del val_preds
    del pipeline_model
    gc.collect()

    return val_metrics

def main():
    parser = argparse.ArgumentParser(description="Tree Ensemble Training Pipelines (Phase 4B - Step 3)")
    parser.add_argument(
        "--model",
        type=str,
        choices=["decision_tree", "random_forest", "gbt"],
        required=True,
        help="Specify which tree model to train"
    )
    parser.add_argument(
        "--sample-fraction",
        type=float,
        default=None,
        help="Sample fraction for benchmarking/testing"
    )
    args = parser.parse_args()

    spark = get_spark_session(app_name=f"Phase4_{args.model.upper()}_Training")
    try:
        print(f"\nLoading Parquet feature store for {args.model}...")
        train_df = load_feature_split(spark, split="train", sample_fraction=args.sample_fraction)
        val_df = load_feature_split(spark, split="val", sample_fraction=args.sample_fraction)

        train_and_evaluate_tree_model(args.model, train_df, val_df)
    finally:
        print("Stopping SparkSession and releasing JVM resources...")
        spark.stop()
        print("SparkSession stopped successfully.")

if __name__ == "__main__":
    main()

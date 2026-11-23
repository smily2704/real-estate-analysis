"""
Spark ETL Pre-Aggregation and Power BI Data Export Pipeline
Phase 5B: Real Estate Price Prediction and Property Evaluation Intelligence

Generates optimized Star Schema datasets for Power BI Desktop:
1. Tier 1 — Statewide Aggregated Fact Tables (100% Market Coverage: 10,088,402 properties)
   - fact_property_type_summary.csv
   - fact_city_summary.csv
   - fact_county_summary.csv
   - fact_price_band_summary.csv
   - fact_metro_distance_gradient.csv
   - fact_model_leaderboard.csv
   - fact_feature_importance.csv
   - fact_subgroup_diagnostics.csv
2. Tier 2 — Property Valuation Intelligence Fact Table
   - fact_property_valuation_sample.csv (Exactly 100,000 curated unique properties)
3. Tier 3 — Conformed Dimension Tables
   - dim_geography.csv
   - dim_property_type.csv
   - dim_price_band.csv
   - dim_age_group.csv
   - dim_valuation_status.csv
   - dim_model.csv

Resource & Governance Controls:
- Uses PySpark for large-scale data processing on E: drive.
- Never collects large datasets to driver or Pandas.
- Model weights (tree_gbt) and raw data remain 100% unaltered.
- Staging directory validation before replacing existing summaries.
"""

import os
import sys
import json
import math
import time
import shutil
from pathlib import Path
from typing import Dict, Any, List

# Ensure Hadoop and Java 17 environment variables are set before PySpark import
PROJECT_ROOT = Path("E:/Big Data Project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

os.environ["HADOOP_HOME"] = "E:\\hadoop"
os.environ["JAVA_HOME"] = "E:\\Java\\jdk-17"
current_path = os.environ.get("PATH", "")
if "E:\\hadoop\\bin" not in current_path:
    os.environ["PATH"] = f"E:\\hadoop\\bin;E:\\Java\\jdk-17\\bin;{current_path}"

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.ml import PipelineModel

from src.ml.model_utils import (
    get_spark_session,
    MODELS_DIR,
    REPORTS_DIR,
    SPARK_TEMP_DIR
)

# Output Paths
POWERBI_DIR = PROJECT_ROOT / "data" / "powerbi"
STAGING_DIR = POWERBI_DIR / "staging"
ARCHIVE_DIR = POWERBI_DIR / "archive_eda_summaries"
TEMP_SCORED_DIR = PROJECT_ROOT / "data" / "temp" / "scored_staging.parquet"

# Model Configuration
SMEARING_FACTOR = 1.097178  # Certified Phase 4 Training Smearing Multiplier

# Official Texas 254 Counties FIPS Lookup Dictionary
TEXAS_COUNTY_LOOKUP = {
    "48001": "Anderson", "48003": "Andrews", "48005": "Angelina", "48007": "Aransas",
    "48009": "Archer", "48011": "Armstrong", "48013": "Atascosa", "48015": "Austin",
    "48017": "Bailey", "48019": "Bandera", "48021": "Bastrop", "48023": "Baylor",
    "48025": "Bee", "48027": "Bell", "48029": "Bexar", "48031": "Blanco",
    "48033": "Borden", "48035": "Bosque", "48037": "Bowie", "48039": "Brazoria",
    "48041": "Brazos", "48043": "Brewster", "48045": "Briscoe", "48047": "Brooks",
    "48049": "Brown", "48051": "Burleson", "48053": "Burnet", "48055": "Caldwell",
    "48057": "Calhoun", "48059": "Callahan", "48061": "Cameron", "48063": "Camp",
    "48065": "Carson", "48067": "Cass", "48069": "Castro", "48071": "Chambers",
    "48073": "Cherokee", "48075": "Childress", "48077": "Clay", "48079": "Cochran",
    "48081": "Coke", "48083": "Coleman", "48085": "Collin", "48087": "Collingsworth",
    "48089": "Colorado", "48091": "Comal", "48093": "Comanche", "48095": "Concho",
    "48097": "Cooke", "48099": "Coryell", "48101": "Cottle", "48103": "Crane",
    "48105": "Crockett", "48107": "Crosby", "48109": "Culberson", "48111": "Dallam",
    "48113": "Dallas", "48115": "Dawson", "48117": "Deaf Smith", "48119": "Delta",
    "48121": "Denton", "48123": "DeWitt", "48125": "Dickens", "48127": "Dimmit",
    "48129": "Donley", "48131": "Duval", "48133": "Eastland", "48135": "Ector",
    "48137": "Edwards", "48139": "Ellis", "48141": "El Paso", "48143": "Erath",
    "48145": "Falls", "48147": "Fannin", "48149": "Fayette", "48151": "Fisher",
    "48153": "Floyd", "48155": "Foard", "48157": "Fort Bend", "48159": "Franklin",
    "48161": "Freestone", "48163": "Frio", "48165": "Gaines", "48167": "Galveston",
    "48169": "Garza", "48171": "Gillespie", "48173": "Glasscock", "48175": "Goliad",
    "48177": "Gonzales", "48179": "Gray", "48181": "Grayson", "48183": "Gregg",
    "48185": "Grimes", "48187": "Guadalupe", "48189": "Hale", "48191": "Hall",
    "48193": "Hamilton", "48195": "Hansford", "48197": "Hardeman", "48199": "Hardin",
    "48201": "Harris", "48203": "Harrison", "48205": "Hartley", "48207": "Haskell",
    "48209": "Hays", "48211": "Hemphill", "48213": "Henderson", "48215": "Hidalgo",
    "48217": "Hill", "48219": "Hockley", "48221": "Hood", "48223": "Hopkins",
    "48225": "Houston", "48227": "Howard", "48229": "Hudspeth", "48231": "Hunt",
    "48233": "Hutchinson", "48235": "Irion", "48237": "Jack", "48239": "Jackson",
    "48241": "Jasper", "48243": "Jeff Davis", "48245": "Jefferson", "48247": "Jim Hogg",
    "48249": "Jim Wells", "48251": "Johnson", "48253": "Jones", "48255": "Karnes",
    "48257": "Kaufman", "48259": "Kendall", "48261": "Kenedy", "48263": "Kent",
    "48265": "Kerr", "48267": "Kimble", "48269": "King", "48271": "Kinney",
    "48273": "Kleberg", "48275": "Knox", "48277": "Lamar", "48279": "Lamb",
    "48281": "Lampasas", "48283": "La Salle", "48285": "Lavaca", "48287": "Lee",
    "48289": "Leon", "48291": "Liberty", "48293": "Limestone", "48295": "Lipscomb",
    "48297": "Live Oak", "48299": "Llano", "48301": "Loving", "48303": "Lubbock",
    "48305": "Lynn", "48307": "McCulloch", "48309": "McLennan", "48311": "McMullen",
    "48313": "Madison", "48315": "Marion", "48317": "Martin", "48319": "Mason",
    "48321": "Matagorda", "48323": "Maverick", "48325": "Medina", "48327": "Menard",
    "48329": "Midland", "48331": "Milam", "48333": "Mills", "48335": "Mitchell",
    "48337": "Montague", "48339": "Montgomery", "48341": "Moore", "48343": "Morris",
    "48345": "Motley", "48347": "Nacogdoches", "48349": "Navarro", "48351": "Newton",
    "48353": "Nolan", "48355": "Nueces", "48357": "Ochiltree", "48359": "Oldham",
    "48361": "Orange", "48363": "Palo Pinto", "48365": "Panola", "48367": "Parker",
    "48369": "Parmer", "48371": "Pecos", "48373": "Polk", "48375": "Potter",
    "48377": "Presidio", "48379": "Rains", "48381": "Randall", "48383": "Reagan",
    "48385": "Real", "48387": "Red River", "48389": "Reeves", "48391": "Refugio",
    "48393": "Roberts", "48395": "Robertson", "48397": "Rockwall", "48399": "Runnels",
    "48401": "Rusk", "48403": "Sabine", "48405": "San Augustine", "48407": "San Jacinto",
    "48409": "San Patricio", "48411": "San Saba", "48413": "Schleicher", "48415": "Scurry",
    "48417": "Shackelford", "48419": "Shelby", "48421": "Sherman", "48423": "Smith",
    "48425": "Somervell", "48427": "Starr", "48429": "Stephens", "48431": "Sterling",
    "48433": "Stonewall", "48435": "Sutton", "48437": "Swisher", "48439": "Tarrant",
    "48441": "Taylor", "48443": "Terrell", "48445": "Terry", "48447": "Throckmorton",
    "48449": "Titus", "48451": "Tom Green", "48453": "Travis", "48455": "Trinity",
    "48457": "Tyler", "48459": "Upshur", "48461": "Upton", "48463": "Uvalde",
    "48465": "Val Verde", "48467": "Van Zandt", "48469": "Victoria", "48471": "Walker",
    "48473": "Waller", "48475": "Ward", "48477": "Washington", "48479": "Webb",
    "48481": "Wharton", "48483": "Wheeler", "48485": "Wichita", "48487": "Wilbarger",
    "48489": "Willacy", "48491": "Williamson", "48493": "Wilson", "48495": "Winkler",
    "48497": "Wise", "48499": "Wood", "48501": "Yoakum", "48503": "Young",
    "48505": "Zapata", "48507": "Zavala"
}

def setup_directories():
    """Sets up clean staging and archive directories."""
    STAGING_DIR.mkdir(parents=True, exist_ok=True)
    ARCHIVE_DIR.mkdir(parents=True, exist_ok=True)
    print(f"[SETUP] Output staging directory: {STAGING_DIR}")
    print(f"[SETUP] Archive directory: {ARCHIVE_DIR}")

def export_static_dimensions():
    """Generates standard conformed dimension tables directly to staging."""
    print("\n[STEP 1] Generating Conformed Dimension Tables (Tier 3)...")

    # 1. dim_property_type.csv
    dim_pt = [
        {"property_type_key": "single_family", "property_type_label": "Single-Family Home", "property_category": "Residential", "sort_order": 1},
        {"property_type_key": "condo", "property_type_label": "Condominium", "property_category": "Residential", "sort_order": 2},
        {"property_type_key": "townhouse", "property_type_label": "Townhouse", "property_category": "Residential", "sort_order": 3},
        {"property_type_key": "manufactured", "property_type_label": "Manufactured / Mobile Home", "property_category": "Residential", "sort_order": 4},
        {"property_type_key": "multi_family", "property_type_label": "Multi-Family Residential", "property_category": "Residential", "sort_order": 5},
        {"property_type_key": "apartment", "property_type_label": "Apartment / Commercial Res", "property_category": "Commercial", "sort_order": 6},
        {"property_type_key": "land", "property_type_label": "Vacant Land / Acreage", "property_category": "Land", "sort_order": 7},
        {"property_type_key": "other", "property_type_label": "Other / Special Purpose", "property_category": "Other", "sort_order": 8}
    ]
    import csv
    with open(STAGING_DIR / "dim_property_type.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(dim_pt[0].keys()))
        writer.writeheader()
        writer.writerows(dim_pt)
    print("  -> Generated dim_property_type.csv (8 rows)")

    # 2. dim_price_band.csv
    dim_pb = [
        {"price_band_key": "band_1", "price_band_label": "1. Under $150k", "min_price": 0.0, "max_price": 150000.0, "sort_order": 1},
        {"price_band_key": "band_2", "price_band_label": "2. $150k - $300k", "min_price": 150000.0, "max_price": 300000.0, "sort_order": 2},
        {"price_band_key": "band_3", "price_band_label": "3. $300k - $500k", "min_price": 300000.0, "max_price": 500000.0, "sort_order": 3},
        {"price_band_key": "band_4", "price_band_label": "4. $500k - $1M", "min_price": 500000.0, "max_price": 1000000.0, "sort_order": 4},
        {"price_band_key": "band_5", "price_band_label": "5. Over $1M", "min_price": 1000000.0, "max_price": 500000000.0, "sort_order": 5}
    ]
    with open(STAGING_DIR / "dim_price_band.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(dim_pb[0].keys()))
        writer.writeheader()
        writer.writerows(dim_pb)
    print("  -> Generated dim_price_band.csv (5 rows)")

    # 3. dim_age_group.csv
    dim_ag = [
        {"age_group_key": "age_1", "age_group_label": "1. Under 5 yrs (New)", "min_age": 0, "max_age": 4, "sort_order": 1},
        {"age_group_key": "age_2", "age_group_label": "2. 5 - 15 yrs", "min_age": 5, "max_age": 14, "sort_order": 2},
        {"age_group_key": "age_3", "age_group_label": "3. 15 - 30 yrs", "min_age": 15, "max_age": 29, "sort_order": 3},
        {"age_group_key": "age_4", "age_group_label": "4. 30 - 50 yrs", "min_age": 30, "max_age": 49, "sort_order": 4},
        {"age_group_key": "age_5", "age_group_label": "5. 50+ yrs (Historic)", "min_age": 50, "max_age": 200, "sort_order": 5}
    ]
    with open(STAGING_DIR / "dim_age_group.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(dim_ag[0].keys()))
        writer.writeheader()
        writer.writerows(dim_ag)
    print("  -> Generated dim_age_group.csv (5 rows)")

    # 4. dim_valuation_status.csv
    dim_vs = [
        {"valuation_status_key": "undervalued_sig", "valuation_status_label": "Significantly Undervalued (> +25%)", "opportunity_class": "High Investment Opportunity", "color_hex": "#2E7D32", "sort_order": 1},
        {"valuation_status_key": "undervalued_mod", "valuation_status_label": "Moderately Undervalued (+10% to +25%)", "opportunity_class": "Attractive Value", "color_hex": "#7CB342", "sort_order": 2},
        {"valuation_status_key": "fair_value", "valuation_status_label": "Fairly Valued (-10% to +10%)", "opportunity_class": "Fair Market Value", "color_hex": "#757575", "sort_order": 3},
        {"valuation_status_key": "overvalued_mod", "valuation_status_label": "Moderately Overvalued (-25% to -10%)", "opportunity_class": "Premium Asking Price", "color_hex": "#FFA000", "sort_order": 4},
        {"valuation_status_key": "overvalued_sig", "valuation_status_label": "Significantly Overvalued (< -25%)", "opportunity_class": "High Risk / Overpriced", "color_hex": "#C62828", "sort_order": 5}
    ]
    with open(STAGING_DIR / "dim_valuation_status.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(dim_vs[0].keys()))
        writer.writeheader()
        writer.writerows(dim_vs)
    print("  -> Generated dim_valuation_status.csv (5 rows)")

    # 5. dim_model.csv
    dim_m = [
        {"model_key": "tree_gbt", "model_display_name": "Gradient-Boosted Trees (GBT)", "model_family": "Gradient Boosted Trees", "model_rank": 1, "is_champion": 1},
        {"model_key": "tree_decision_tree", "model_display_name": "Decision Tree Regressor", "model_family": "Decision Trees", "model_rank": 2, "is_champion": 0},
        {"model_key": "linear_regression_ols", "model_display_name": "Ordinary Least Squares (OLS)", "model_family": "Linear Regression", "model_rank": 3, "is_champion": 0},
        {"model_key": "linear_regression_ridge", "model_display_name": "Ridge Regression (L2)", "model_family": "Regularized Linear", "model_rank": 4, "is_champion": 0},
        {"model_key": "linear_regression_lasso", "model_display_name": "Lasso Regression (L1)", "model_family": "Regularized Linear", "model_rank": 5, "is_champion": 0},
        {"model_key": "baseline_mean", "model_display_name": "Mean Baseline Predictor", "model_family": "Baseline", "model_rank": 6, "is_champion": 0},
        {"model_key": "baseline_median", "model_display_name": "Median Baseline Predictor", "model_family": "Baseline", "model_rank": 7, "is_champion": 0},
        {"model_key": "tree_random_forest", "model_display_name": "Random Forest Regressor (OOM)", "model_family": "Random Forest", "model_rank": 8, "is_champion": 0}
    ]
    with open(STAGING_DIR / "dim_model.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(dim_m[0].keys()))
        writer.writeheader()
        writer.writerows(dim_m)
    print("  -> Generated dim_model.csv (8 rows)")

def export_model_reports_to_staging():
    """Exports certified Phase 4 model evaluation artifacts to Tier 1 fact tables."""
    print("\n[STEP 2] Exporting Model Reports to Tier 1 Fact Tables...")
    import csv

    # 1. fact_model_leaderboard.csv
    with open(REPORTS_DIR / "model_leaderboard.json") as f:
        leaderboard_data = json.load(f)

    with open(REPORTS_DIR / "final_test_results.json") as f:
        test_results = json.load(f)

    leaderboard_rows = []
    for item in leaderboard_data:
        m_key = item.get("model_name")
        is_gbt = (m_key == "tree_gbt")
        leaderboard_rows.append({
            "model_key": m_key,
            "model_name": item.get("title"),
            "model_family": item.get("family"),
            "predictor_count": item.get("features_count"),
            "val_log_rmse": item.get("log_rmse"),
            "val_log_mae": item.get("log_mae"),
            "val_log_r2": item.get("log_r2"),
            "val_dollar_mae": item.get("naive_dollar_mae"),
            "val_dollar_rmse": item.get("naive_dollar_rmse"),
            "val_dollar_mape": item.get("naive_dollar_mape"),
            "val_portfolio_coverage_pct": item.get("naive_portfolio_coverage_pct"),
            "smearing_factor": item.get("smearing_factor"),
            "smeared_coverage_pct": item.get("smeared_portfolio_coverage_pct"),
            "test_log_rmse": test_results["log_metrics"]["rmse"] if is_gbt else None,
            "test_log_mae": test_results["log_metrics"]["mae"] if is_gbt else None,
            "test_log_r2": test_results["log_metrics"]["r2"] if is_gbt else None,
            "test_dollar_mae": test_results["dollar_metrics_naive"]["mae"] if is_gbt else None,
            "test_dollar_rmse": test_results["dollar_metrics_naive"]["rmse"] if is_gbt else None,
            "test_dollar_mape": test_results["dollar_metrics_naive"]["mape_pct"] if is_gbt else None,
            "test_smeared_coverage_pct": test_results["dollar_metrics_smeared"]["portfolio_coverage_pct"] if is_gbt else None,
            "model_status": "CHAMPION_CERTIFIED" if is_gbt else ("FAILED_OOM" if "random_forest" in m_key else "COMPLETED")
        })

    with open(STAGING_DIR / "fact_model_leaderboard.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(leaderboard_rows[0].keys()))
        writer.writeheader()
        writer.writerows(leaderboard_rows)
    print(f"  -> Generated fact_model_leaderboard.csv ({len(leaderboard_rows)} rows)")

    # 2. fact_feature_importance.csv
    with open(MODELS_DIR / "tree_gbt_parameters.json") as f:
        gbt_params = json.load(f)

    feat_importances = gbt_params.get("feature_importances", {})
    sorted_feats = sorted(feat_importances.items(), key=lambda x: x[1], reverse=True)

    def categorize_feature(fname: str) -> str:
        if fname in ["sqft", "lot_sqft", "beds", "baths", "total_rooms", "sqft_per_room", "bed_bath_ratio", "lot_to_living_ratio"]:
            return "Physical Dimension"
        elif fname in ["lat", "lng", "dist_to_nearest_metro", "dist_to_austin", "dist_to_dallas", "dist_to_houston", "dist_to_san_antonio", "is_metro_area", "is_rural", "top_city_idx"]:
            return "Geographic & Location"
        elif fname in ["year_built", "property_age", "is_new_construction"]:
            return "Age & Temporal"
        elif fname in ["property_type_idx", "status_idx", "heating_type_idx"]:
            return "Property Structural Type"
        elif fname in ["city_listing_density", "zip_listing_density", "county_listing_density", "source_count"]:
            return "Market Density & Activity"
        elif "missing" in fname:
            return "Data Quality Indicator"
        elif fname in ["hoa_fee", "has_previous_sale", "is_distressed_listing", "is_special_listing"]:
            return "Financial & Transaction Flag"
        else:
            return "Amenity Feature"

    feat_rows = []
    for rank, (fname, weight) in enumerate(sorted_feats, start=1):
        feat_rows.append({
            "feature_name": fname,
            "importance_rank": rank,
            "importance_weight": round(weight, 6),
            "importance_pct": round(weight * 100.0, 4),
            "feature_category": categorize_feature(fname)
        })

    with open(STAGING_DIR / "fact_feature_importance.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(feat_rows[0].keys()))
        writer.writeheader()
        writer.writerows(feat_rows)
    print(f"  -> Generated fact_feature_importance.csv ({len(feat_rows)} rows)")

    # 3. fact_subgroup_diagnostics.csv
    subgroups = test_results.get("subgroup_analyses", {})
    subgroup_rows = []
    for group_name, items in subgroups.items():
        clean_dim_name = group_name.replace("by_", "").replace("_", " ").title()
        for item in items:
            subgroup_rows.append({
                "dimension_type": clean_dim_name,
                "subgroup_label": str(item.get("subgroup")),
                "record_count": int(item.get("record_count", 0)),
                "pct_of_test": float(item.get("pct_of_test", 0.0)),
                "actual_usd": float(item.get("actual_usd", 0.0)),
                "log_mae": float(item.get("log_mae", 0.0)),
                "log_rmse": float(item.get("log_rmse", 0.0)),
                "naive_dollar_mae": float(item.get("naive_dollar_mae", 0.0)),
                "naive_dollar_rmse": float(item.get("naive_dollar_rmse", 0.0)),
                "naive_dollar_mape": float(item.get("naive_dollar_mape", 0.0)),
                "smeared_dollar_mae": float(item.get("smeared_dollar_mae", 0.0)),
                "smeared_dollar_rmse": float(item.get("smeared_dollar_rmse", 0.0)),
                "smeared_dollar_mape": float(item.get("smeared_dollar_mape", 0.0)),
                "smeared_coverage_pct": float(item.get("smeared_coverage_pct", 0.0))
            })

    with open(STAGING_DIR / "fact_subgroup_diagnostics.csv", "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(subgroup_rows[0].keys()))
        writer.writeheader()
        writer.writerows(subgroup_rows)
    print(f"  -> Generated fact_subgroup_diagnostics.csv ({len(subgroup_rows)} rows)")

def run_spark_export_pipeline():
    """Runs the PySpark pipeline for statewide aggregations and 100k curated sample."""
    print("\n" + "=" * 80)
    print("[STEP 3] Launching Apache Spark for Statewide Aggregations & Sample Scoring...")
    print("=" * 80)

    spark = get_spark_session(app_name="Phase5B_PowerBI_ETL")

    try:
        # 1. Load saved model
        model_path = MODELS_DIR / "tree_gbt"
        print(f"  -> Loading saved GBT PipelineModel from: {model_path}...")
        pipeline_model = PipelineModel.load(str(model_path).replace("\\", "/"))

        # 2. Load full features dataset (10,088,402 rows)
        features_path = PROJECT_ROOT / "data" / "processed" / "features" / "features_dataset.parquet"
        print(f"  -> Reading full features dataset from: {features_path}...")
        df_full = spark.read.parquet(str(features_path).replace("\\", "/"))

        # Verify row count
        full_count = df_full.count()
        print(f"  -> Confirmed full population: {full_count:,} records.")
        assert full_count == 10088402, f"Expected 10,088,402 rows, found {full_count}"

        # 3. Model Inference & Projected Columns
        print("  -> Applying GBT PipelineModel transformation to full population...")
        scored_full = pipeline_model.transform(df_full)

        # Standardize distance, price bands, and opportunity classifications
        scored_projected = (
            scored_full
            .withColumn("predicted_price_naive", F.exp(F.col("prediction")))
            .withColumn("predicted_price_smeared", F.col("predicted_price_naive") * F.lit(SMEARING_FACTOR))
            .withColumn("price_difference", F.col("predicted_price_naive") - F.col("list_price"))
            .withColumn(
                "valuation_deviation_pct",
                (F.col("price_difference") / F.greatest(F.col("list_price"), F.lit(1.0))) * 100.0
            )
            .withColumn(
                "valuation_status_key",
                F.when(F.col("valuation_deviation_pct") > 25.0, "undervalued_sig")
                 .when(F.col("valuation_deviation_pct") > 10.0, "undervalued_mod")
                 .when(F.col("valuation_deviation_pct") >= -10.0, "fair_value")
                 .when(F.col("valuation_deviation_pct") >= -25.0, "overvalued_mod")
                 .otherwise("overvalued_sig")
            )
            .withColumn(
                "valuation_status_label",
                F.when(F.col("valuation_deviation_pct") > 25.0, "Significantly Undervalued (> +25%)")
                 .when(F.col("valuation_deviation_pct") > 10.0, "Moderately Undervalued (+10% to +25%)")
                 .when(F.col("valuation_deviation_pct") >= -10.0, "Fairly Valued (-10% to +10%)")
                 .when(F.col("valuation_deviation_pct") >= -25.0, "Moderately Overvalued (-25% to -10%)")
                 .otherwise("Significantly Overvalued (< -25%)")
            )
            .withColumn(
                "price_band_key",
                F.when(F.col("list_price") < 150000, "band_1")
                 .when(F.col("list_price") < 300000, "band_2")
                 .when(F.col("list_price") < 500000, "band_3")
                 .when(F.col("list_price") < 1000000, "band_4")
                 .otherwise("band_5")
            )
            .withColumn(
                "price_band_label",
                F.when(F.col("list_price") < 150000, "1. Under $150k")
                 .when(F.col("list_price") < 300000, "2. $150k - $300k")
                 .when(F.col("list_price") < 500000, "3. $300k - $500k")
                 .when(F.col("list_price") < 1000000, "4. $500k - $1M")
                 .otherwise("5. Over $1M")
            )
            .withColumn(
                "distance_band_key",
                F.when(F.col("dist_to_nearest_metro") < 10.0, "dist_0_10")
                 .when(F.col("dist_to_nearest_metro") < 25.0, "dist_10_25")
                 .when(F.col("dist_to_nearest_metro") < 50.0, "dist_25_50")
                 .when(F.col("dist_to_nearest_metro") < 100.0, "dist_50_100")
                 .otherwise("dist_over_100")
            )
            .withColumn(
                "distance_band_label",
                F.when(F.col("dist_to_nearest_metro") < 10.0, "1. Under 10 miles")
                 .when(F.col("dist_to_nearest_metro") < 25.0, "2. 10 - 25 miles")
                 .when(F.col("dist_to_nearest_metro") < 50.0, "3. 25 - 50 miles")
                 .when(F.col("dist_to_nearest_metro") < 100.0, "4. 50 - 100 miles")
                 .otherwise("5. Over 100 miles")
            )
            .select(
                "id", "parcel_apn", "street", "city", "top_city_clean", "zip", "county_fips",
                "lat", "lng", "property_type", "beds", "baths", "sqft", "year_built",
                "property_age", "list_price", "dist_to_nearest_metro", "is_metro_area",
                "predicted_price_naive", "predicted_price_smeared", "price_difference",
                "valuation_deviation_pct", "valuation_status_key", "valuation_status_label",
                "price_band_key", "price_band_label", "distance_band_key", "distance_band_label"
            )
        )

        # 4. Materialize narrow scored projection to E: drive temporary scratch space
        # This completely avoids re-running the 50 GBT trees for each individual aggregation
        print(f"  -> Materializing narrow scored dataset to local staging: {TEMP_SCORED_DIR}...")
        if TEMP_SCORED_DIR.exists():
            shutil.rmtree(TEMP_SCORED_DIR, ignore_errors=True)

        scored_projected.write.parquet(str(TEMP_SCORED_DIR).replace("\\", "/"), mode="overwrite")
        print("  -> Narrow scored projection materialized successfully.")

        # Read back from materialized staging
        scored_df = spark.read.parquet(str(TEMP_SCORED_DIR).replace("\\", "/"))

        # 5. Generate Tier 1 Fact Tables
        print("\n[STEP 4] Computing Statewide Aggregated Fact Tables (Tier 1)...")

        # A. fact_property_type_summary.csv
        print("  -> Aggregating fact_property_type_summary...")
        df_pt = (
            scored_df.groupBy("property_type")
            .agg(
                F.count("*").alias("listing_count"),
                F.round(F.mean("list_price"), 2).alias("avg_listing_price"),
                F.round(F.expr("percentile_approx(list_price, 0.5, 1000)"), 2).alias("median_listing_price"),
                F.round(F.mean("sqft"), 1).alias("avg_sqft"),
                F.round(F.mean(F.col("list_price") / F.greatest(F.col("sqft"), F.lit(1.0))), 2).alias("avg_price_per_sqft"),
                F.round(F.sum("list_price"), 2).alias("total_portfolio_usd"),
                F.round(F.sum("predicted_price_naive"), 2).alias("naive_portfolio_usd"),
                F.round(F.sum("predicted_price_smeared"), 2).alias("smeared_portfolio_usd")
            )
            .withColumn("property_type_key", F.col("property_type"))
            .withColumn("market_share_pct", F.round((F.col("listing_count") / F.lit(full_count)) * 100.0, 2))
            .withColumn("smeared_coverage_pct", F.round((F.col("smeared_portfolio_usd") / F.col("total_portfolio_usd")) * 100.0, 2))
            .select(
                "property_type_key", "listing_count", "market_share_pct",
                "avg_listing_price", "median_listing_price", "avg_sqft",
                "avg_price_per_sqft", "total_portfolio_usd", "naive_portfolio_usd",
                "smeared_portfolio_usd", "smeared_coverage_pct"
            )
            .orderBy(F.col("listing_count").desc())
        )
        df_pt.toPandas().to_csv(STAGING_DIR / "fact_property_type_summary.csv", index=False)
        print("     Saved fact_property_type_summary.csv")

        # B. fact_price_band_summary.csv
        print("  -> Aggregating fact_price_band_summary...")
        df_pb = (
            scored_df.groupBy("price_band_key", "price_band_label")
            .agg(
                F.count("*").alias("listing_count"),
                F.round(F.sum("list_price"), 2).alias("total_portfolio_usd"),
                F.round(F.sum("predicted_price_naive"), 2).alias("naive_portfolio_usd"),
                F.round(F.sum("predicted_price_smeared"), 2).alias("smeared_portfolio_usd")
            )
            .withColumn("market_share_pct", F.round((F.col("listing_count") / F.lit(full_count)) * 100.0, 2))
            .withColumn("smeared_coverage_pct", F.round((F.col("smeared_portfolio_usd") / F.col("total_portfolio_usd")) * 100.0, 2))
            .select(
                "price_band_key", "price_band_label", "listing_count", "market_share_pct",
                "total_portfolio_usd", "naive_portfolio_usd", "smeared_portfolio_usd", "smeared_coverage_pct"
            )
            .orderBy("price_band_key")
        )
        df_pb.toPandas().to_csv(STAGING_DIR / "fact_price_band_summary.csv", index=False)
        print("     Saved fact_price_band_summary.csv")

        # C. fact_metro_distance_gradient.csv
        print("  -> Aggregating fact_metro_distance_gradient...")
        df_md = (
            scored_df.groupBy("distance_band_key", "distance_band_label")
            .agg(
                F.count("*").alias("listing_count"),
                F.round(F.mean("list_price"), 2).alias("avg_listing_price"),
                F.round(F.expr("percentile_approx(list_price, 0.5, 1000)"), 2).alias("median_listing_price"),
                F.round(F.mean(F.col("list_price") / F.greatest(F.col("sqft"), F.lit(1.0))), 2).alias("avg_price_per_sqft"),
                F.round(F.sum("list_price"), 2).alias("total_portfolio_usd")
            )
            .withColumn("market_share_pct", F.round((F.col("listing_count") / F.lit(full_count)) * 100.0, 2))
            .select(
                "distance_band_key", "distance_band_label", "listing_count", "market_share_pct",
                "avg_listing_price", "median_listing_price", "avg_price_per_sqft", "total_portfolio_usd"
            )
            .orderBy("distance_band_key")
        )
        df_md.toPandas().to_csv(STAGING_DIR / "fact_metro_distance_gradient.csv", index=False)
        print("     Saved fact_metro_distance_gradient.csv")

        # D. fact_city_summary.csv (Municipalities with >= 50 listings)
        print("  -> Aggregating fact_city_summary (threshold >= 50 listings)...")
        # Standardize city names by trimming and title casing
        clean_city_col = F.trim(F.col("city"))
        df_city = (
            scored_df.filter(clean_city_col.isNotNull() & (clean_city_col != ""))
            .groupBy(clean_city_col.alias("city_name"))
            .agg(
                F.first("county_fips").alias("county_fips"),
                F.count("*").alias("listing_count"),
                F.round(F.mean("list_price"), 2).alias("avg_listing_price"),
                F.round(F.expr("percentile_approx(list_price, 0.5, 500)"), 2).alias("median_listing_price"),
                F.round(F.mean("sqft"), 1).alias("avg_sqft"),
                F.round(F.mean(F.col("list_price") / F.greatest(F.col("sqft"), F.lit(1.0))), 2).alias("avg_price_per_sqft"),
                F.round(F.mean("dist_to_nearest_metro"), 2).alias("dist_to_nearest_metro"),
                F.round(F.sum("list_price"), 2).alias("total_portfolio_usd"),
                F.round(F.sum("predicted_price_smeared"), 2).alias("smeared_portfolio_usd")
            )
            .filter(F.col("listing_count") >= 50)
            .withColumn("market_share_pct", F.round((F.col("listing_count") / F.lit(full_count)) * 100.0, 3))
            .select(
                "city_name", "county_fips", "listing_count", "market_share_pct",
                "avg_listing_price", "median_listing_price", "avg_sqft",
                "avg_price_per_sqft", "dist_to_nearest_metro", "total_portfolio_usd",
                "smeared_portfolio_usd"
            )
            .orderBy(F.col("listing_count").desc())
        )
        pdf_city = df_city.toPandas()
        pdf_city.to_csv(STAGING_DIR / "fact_city_summary.csv", index=False)
        print(f"     Saved fact_city_summary.csv ({len(pdf_city)} cities)")

        # E. fact_county_summary.csv (All Texas Counties represented)
        print("  -> Aggregating fact_county_summary...")
        df_county = (
            scored_df.filter(F.col("county_fips").isNotNull())
            .groupBy("county_fips")
            .agg(
                F.count("*").alias("listing_count"),
                F.round(F.mean("list_price"), 2).alias("avg_listing_price"),
                F.round(F.expr("percentile_approx(list_price, 0.5, 500)"), 2).alias("median_listing_price"),
                F.round(F.mean(F.col("list_price") / F.greatest(F.col("sqft"), F.lit(1.0))), 2).alias("avg_price_per_sqft"),
                F.max("is_metro_area").alias("is_metro_county"),
                F.round(F.sum("list_price"), 2).alias("total_portfolio_usd")
            )
            .orderBy(F.col("listing_count").desc())
        )
        pdf_county = df_county.toPandas()

        # Add official Texas county names
        pdf_county["county_name"] = pdf_county["county_fips"].apply(
            lambda fips: TEXAS_COUNTY_LOOKUP.get(str(fips).zfill(5), f"County {fips}")
        )
        pdf_county["county_density_rank"] = range(1, len(pdf_county) + 1)
        pdf_county["market_share_pct"] = (pdf_county["listing_count"] / full_count * 100.0).round(3)

        county_cols = [
            "county_fips", "county_name", "listing_count", "county_density_rank",
            "market_share_pct", "avg_listing_price", "median_listing_price",
            "avg_price_per_sqft", "is_metro_county", "total_portfolio_usd"
        ]
        pdf_county = pdf_county[county_cols]
        pdf_county.to_csv(STAGING_DIR / "fact_county_summary.csv", index=False)
        print(f"     Saved fact_county_summary.csv ({len(pdf_county)} counties)")

        # F. dim_geography.csv (Unique cities from fact_city_summary + coordinates)
        print("  -> Generating dim_geography.csv...")
        df_geo = (
            scored_df.filter(clean_city_col.isNotNull() & (clean_city_col != ""))
            .groupBy(clean_city_col.alias("city_name"))
            .agg(
                F.first("county_fips").alias("county_fips"),
                F.max("is_metro_area").alias("is_metro_area"),
                F.round(F.mean("lat"), 6).alias("latitude"),
                F.round(F.mean("lng"), 6).alias("longitude"),
                F.count("*").alias("city_total_listings")
            )
            .filter(F.col("city_total_listings") >= 50)
            .orderBy(F.col("city_total_listings").desc())
        )
        pdf_geo = df_geo.toPandas()
        pdf_geo["county_name"] = pdf_geo["county_fips"].apply(
            lambda fips: TEXAS_COUNTY_LOOKUP.get(str(fips).zfill(5), "Texas Region")
        )

        # Classify Major Texas Metro Shed
        def classify_metro_region(row):
            cname = str(row["county_name"]).lower()
            city = str(row["city_name"]).lower()
            if cname in ["harris", "fort bend", "montgomery", "brazoria", "galveston", "liberty", "waller", "chambers"] or city in ["houston", "katy", "spring", "sugar land", "woodlands"]:
                return "Houston Metro"
            elif cname in ["dallas", "tarrant", "collin", "denton", "ellis", "kaufman", "rockwall", "johnson", "parker", "wise"] or city in ["dallas", "fort worth", "arlington", "plano", "frisco"]:
                return "Dallas-Fort Worth Metro"
            elif cname in ["travis", "williamson", "hays", "bastrop", "caldwell"] or city in ["austin", "round rock", "cedar park", "georgetown"]:
                return "Austin Metro"
            elif cname in ["bexar", "comal", "guadalupe", "medina", "wilson", "kendall"] or city in ["san antonio", "new braunfels"]:
                return "San Antonio Metro"
            elif cname in ["el paso", "webb", "cameron", "hidalgo", "starr", "maverick"] or city in ["el paso", "laredo", "mcallen", "brownsville"]:
                return "Border / Valley"
            elif cname in ["potter", "randall", "lubbock", "midland", "ector", "taylor", "wichita"] or city in ["lubbock", "amarillo", "midland", "odessa"]:
                return "Panhandle / Plains"
            elif cname in ["smith", "gregg", "jefferson", "orange", "bowie"] or city in ["tyler", "longview", "beaumont"]:
                return "East Texas"
            else:
                return "Central / Rural Texas"

        pdf_geo["metro_region"] = pdf_geo.apply(classify_metro_region, axis=1)
        geo_cols = ["city_name", "county_fips", "county_name", "metro_region", "is_metro_area", "latitude", "longitude"]
        pdf_geo = pdf_geo[geo_cols]
        pdf_geo.to_csv(STAGING_DIR / "dim_geography.csv", index=False)
        print(f"     Saved dim_geography.csv ({len(pdf_geo)} municipalities)")

        # 6. Generate Tier 2: Property Valuation Intelligence Sample (Exactly 100,000 properties)
        print("\n[STEP 5] Curating Tier 2: 100,000-Property Intelligence Sample...")
        # Sampling Strategy:
        # 1. 10,000 Top Undervalued Opportunities (High positive deviation > 25%)
        # 2. 10,000 Top Overvalued Listings (High negative deviation < -25%)
        # 3. 80,000 Stratified Representative Core Market Properties across all property types
        # 4. Strict Deduplication by ID and exact fill-up/trim to 100,000 unique records

        print("  -> Filtering 10,000 top undervalued opportunities...")
        df_undervalued = (
            scored_df.filter(F.col("valuation_deviation_pct") > 25.0)
            .orderBy(F.col("valuation_deviation_pct").desc())
            .limit(10000)
        )

        print("  -> Filtering 10,000 top overvalued listings...")
        df_overvalued = (
            scored_df.filter(F.col("valuation_deviation_pct") < -25.0)
            .orderBy(F.col("valuation_deviation_pct").asc())
            .limit(10000)
        )

        print("  -> Sampling 80,000 stratified core market properties...")
        # Sampling fraction: 80,000 / 10,088,402 ~= 0.00793
        df_stratified = scored_df.sample(withReplacement=False, fraction=0.0085, seed=42).limit(82000)

        # Union and drop duplicates
        print("  -> Unioning candidate subsets and deduplicating by ID...")
        df_sample_combined = df_undervalued.unionByName(df_overvalued).unionByName(df_stratified).dropDuplicates(["id"])

        current_sample_count = df_sample_combined.count()
        print(f"     Combined candidate pool size: {current_sample_count:,} unique properties.")

        if current_sample_count < 100000:
            diff = 100000 - current_sample_count
            print(f"     Topping up {diff} representative properties to reach exactly 100,000...")
            df_remaining = scored_df.join(df_sample_combined.select("id"), on="id", how="left_anti").limit(diff)
            df_final_sample = df_sample_combined.unionByName(df_remaining)
        else:
            print("     Trimming to exactly 100,000 properties...")
            df_final_sample = df_sample_combined.limit(100000)

        # Verify exact 100,000 count
        final_sample_count = df_final_sample.count()
        print(f"  -> Verified final sample count: {final_sample_count:,} unique properties.")
        assert final_sample_count == 100000, f"Sample count must be 100,000, found {final_sample_count}"

        # Select and format export columns
        df_sample_export = df_final_sample.select(
            F.col("id").alias("property_id"),
            F.coalesce(F.col("parcel_apn"), F.lit("UNAVAILABLE")).alias("parcel_apn"),
            F.col("street").alias("street_address"),
            F.col("city").alias("city_name"),
            F.col("zip").alias("zip_code"),
            F.col("county_fips"),
            F.round(F.col("lat"), 6).alias("latitude"),
            F.round(F.col("lng"), 6).alias("longitude"),
            F.col("property_type").alias("property_type_key"),
            F.col("beds").cast("int").alias("beds"),
            F.round(F.col("baths"), 1).alias("baths"),
            F.round(F.col("sqft"), 1).alias("sqft"),
            F.col("year_built").cast("int").alias("year_built"),
            F.col("property_age").cast("int").alias("property_age"),
            F.round(F.col("list_price"), 2).alias("actual_price"),
            F.round(F.col("predicted_price_naive"), 2).alias("predicted_price_naive"),
            F.round(F.col("predicted_price_smeared"), 2).alias("predicted_price_smeared"),
            F.round(F.col("price_difference"), 2).alias("price_difference"),
            F.round(F.col("valuation_deviation_pct"), 2).alias("valuation_deviation_pct"),
            F.col("valuation_status_key"),
            F.col("valuation_status_label")
        )

        sample_csv_path = STAGING_DIR / "fact_property_valuation_sample.csv"
        print(f"  -> Writing fact_property_valuation_sample.csv to staging: {sample_csv_path}...")
        # Write to staging as single CSV file
        df_sample_export.toPandas().to_csv(sample_csv_path, index=False)
        print(f"     Successfully exported fact_property_valuation_sample.csv ({sample_csv_path.stat().st_size / 1e6:.2f} MB)")

    finally:
        print("\n[CLEANUP] Stopping SparkSession and removing temporary staged Parquet...")
        spark.stop()
        if TEMP_SCORED_DIR.exists():
            shutil.rmtree(TEMP_SCORED_DIR, ignore_errors=True)
        print("  -> Temporary resources cleared.")

def validate_and_archive_deliverables():
    """Validates all staged CSVs, archives old summaries, and copies validated outputs to data/powerbi/."""
    print("\n" + "=" * 80)
    print("[STEP 6] Validating Data Quality, Integrity & Finalizing Deliverables...")
    print("=" * 80)
    import pandas as pd

    expected_files = [
        # Tier 1
        "fact_property_type_summary.csv",
        "fact_city_summary.csv",
        "fact_county_summary.csv",
        "fact_price_band_summary.csv",
        "fact_metro_distance_gradient.csv",
        "fact_model_leaderboard.csv",
        "fact_feature_importance.csv",
        "fact_subgroup_diagnostics.csv",
        # Tier 2
        "fact_property_valuation_sample.csv",
        # Tier 3
        "dim_geography.csv",
        "dim_property_type.csv",
        "dim_price_band.csv",
        "dim_age_group.csv",
        "dim_valuation_status.csv",
        "dim_model.csv"
    ]

    manifest_entries = []
    print(f"\nAuditing {len(expected_files)} staged CSV files:")

    # 1. Inspect and validate each file
    for fname in expected_files:
        fpath = STAGING_DIR / fname
        assert fpath.exists(), f"Missing expected output file: {fname}"

        df = pd.read_csv(fpath)
        row_count = len(df)
        col_count = len(df.columns)
        fsize_bytes = fpath.stat().st_size

        # Check for infinite numbers
        numeric_cols = df.select_dtypes(include=["number"]).columns
        has_inf = df[numeric_cols].isin([float("inf"), float("-inf")]).any().any()
        assert not has_inf, f"Infinite values detected in {fname}"

        # Missing values check
        null_counts = df.isnull().sum().to_dict()

        # Tier 2 check
        if fname == "fact_property_valuation_sample.csv":
            assert row_count == 100000, f"fact_property_valuation_sample must have 100,000 rows, found {row_count}"
            unique_ids = df["property_id"].nunique()
            assert unique_ids == 100000, f"Property sample must have 100,000 distinct IDs, found {unique_ids}"

        print(f"  [OK] {fname:<36} | {row_count:>7,} rows | {col_count:>2} cols | {fsize_bytes / 1024:>8.1f} KB")

        manifest_entries.append({
            "file_name": fname,
            "row_count": row_count,
            "column_count": col_count,
            "file_size_bytes": fsize_bytes,
            "columns": list(df.columns),
            "tier": "Tier 1 Fact" if "fact" in fname and fname != "fact_property_valuation_sample.csv" else ("Tier 2 Sample" if fname == "fact_property_valuation_sample.csv" else "Tier 3 Dimension"),
            "population_source": (
                "Full Cleaned Dataset (10,088,402 records)" if "summary" in fname or "gradient" in fname or "geography" in fname
                else ("Curated 100,000-Property Sample from Full Cleaned Population" if fname == "fact_property_valuation_sample.csv"
                else ("Certified Phase 4 Holdout Evaluation (1,008,066 records)" if "subgroup" in fname
                else ("GBT Model Artifacts / Governance" if "importance" in fname or "leaderboard" in fname or "model" in fname
                else "Conformed Domain Dimension")))
            )
        })

    # 2. Archive older EDA summaries
    print("\n[STEP 7] Archiving older Phase 1 EDA summaries safely...")
    legacy_files = ["city_summary.csv", "property_type_summary.csv", "property_age_summary.csv", "beds_baths_price_matrix.csv"]
    for lfname in legacy_files:
        src_path = POWERBI_DIR / lfname
        if src_path.exists():
            dest_path = ARCHIVE_DIR / lfname
            shutil.move(str(src_path), str(dest_path))
            print(f"  -> Archived legacy file: {lfname} -> {ARCHIVE_DIR.name}/")

    # 3. Copy validated files from staging to data/powerbi/
    print("\n[STEP 8] Publishing validated CSV exports to data/powerbi/...")
    for fname in expected_files:
        src = STAGING_DIR / fname
        dest = POWERBI_DIR / fname
        shutil.copy2(str(src), str(dest))

    # Write export manifest JSON
    manifest = {
        "pipeline_phase": "Phase 5B",
        "export_timestamp": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "total_files_exported": len(manifest_entries),
        "total_export_size_mb": round(sum(item["file_size_bytes"] for item in manifest_entries) / (1024**2), 2),
        "certified_smearing_factor": SMEARING_FACTOR,
        "files": manifest_entries
    }

    manifest_path = POWERBI_DIR / "export_manifest.json"
    with open(manifest_path, "w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
    print(f"\n[MANIFEST] Saved export manifest to: {manifest_path}")

    # Remove staging directory
    shutil.rmtree(STAGING_DIR, ignore_errors=True)
    print("  -> Staging directory cleaned.")

    print("\n" + "=" * 80)
    print("PHASE 5B ETL COMPLETE: ALL 15 POWER BI DATASETS GENERATED AND VERIFIED")
    print(f"Total Export Volume: {manifest['total_export_size_mb']:.2f} MB across {manifest['total_files_exported']} files")
    print("=" * 80)

def main():
    setup_directories()
    export_static_dimensions()
    export_model_reports_to_staging()
    run_spark_export_pipeline()
    validate_and_archive_deliverables()

if __name__ == "__main__":
    main()

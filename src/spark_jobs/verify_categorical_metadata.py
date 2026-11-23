"""
Verify categorical metadata preservation through VectorAssembler and maxBins requirement.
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
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import DecisionTreeRegressor

def main():
    spark = SparkSession.builder \
        .appName("VerifyCategoricalMetadata") \
        .master("local[2]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.local.dir", "E:/Big Data Project/data/temp") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()

    df = spark.read.parquet("E:/Big Data Project/data/processed/features/train_features.parquet")

    # 1. Exact Cardinalities
    cats = ["property_type_idx", "status_idx", "heating_type_idx", "top_city_idx"]
    print("--- 1. EXACT CATEGORICAL CARDINALITIES ---")
    cardinalities = {}
    for c in cats:
        distinct_vals = [r[0] for r in df.select(c).distinct().collect()]
        metadata_vals = df.schema[c].metadata.get("ml_attr", {}).get("vals", [])
        print(f"Column: {c}")
        print(f"  Distinct values in data: {len(distinct_vals)} (Values: {sorted(distinct_vals)})")
        print(f"  Values defined in metadata: {len(metadata_vals)} (Metadata vals: {metadata_vals[:5]}...)")
        cardinalities[c] = {
            "distinct_in_data": len(distinct_vals),
            "metadata_cardinality": len(metadata_vals)
        }

    max_cardinality = max(info["metadata_cardinality"] for info in cardinalities.values())
    print(f"\nMaximum Categorical Cardinality in Metadata: {max_cardinality}")
    print(f"Spark Default maxBins: 32")
    print(f"Required maxBins for Phase 4: Must be >= {max_cardinality} (Recommended: maxBins = 64 or 128)")

    # 2. Test VectorAssembler on Tree Feature Set
    print("\n--- 2. VECTORASSEMBLER METADATA SURVIVAL TEST ---")
    tree_features = [
        "sqft", "lot_sqft", "beds", "baths", "total_rooms", "sqft_per_room",
        "year_built", "property_age", "is_new_construction",
        "bed_bath_ratio", "lot_to_living_ratio",
        "hoa_fee", "source_count",
        "pool", "garage", "waterfront", "fireplace", "basement", "central_air", "amenity_score",
        "lat", "lng",
        "dist_to_austin", "dist_to_dallas", "dist_to_houston", "dist_to_san_antonio", "dist_to_nearest_metro",
        "is_metro_area", "is_rural",
        "city_listing_density", "zip_listing_density", "county_listing_density",
        "beds_is_missing", "baths_is_missing", "sqft_is_missing", "year_built_is_missing", "lot_sqft_is_missing",
        "hoa_fee_is_missing", "garage_is_missing", "central_air_is_missing", "has_previous_sale",
        "is_distressed_listing", "is_special_listing",
        "property_type_idx", "status_idx", "heating_type_idx", "top_city_idx"
    ]

    print(f"Tree feature subset size: {len(tree_features)} features")

    assembler = VectorAssembler(inputCols=tree_features, outputCol="features")
    df_vector = assembler.transform(df.limit(100))

    # Inspect the vector column metadata directly
    features_field = df_vector.schema["features"]
    ml_attr = features_field.metadata.get("ml_attr", {})
    attrs = ml_attr.get("attrs", {})
    
    nominal_list = attrs.get("nominal", [])
    numeric_list = attrs.get("numeric", [])

    print(f"\nNominal (Categorical) attributes detected in assembled vector: {len(nominal_list)}")
    for item in nominal_list:
        name = item.get("name")
        vals = item.get("vals", [])
        print(f"  {name:25s}: Nominal with {len(vals)} values (Metadata preserved!)")

    print(f"Numeric attributes detected in assembled vector: {len(numeric_list)}")
    print(f"Total attributes in assembled vector: {len(nominal_list) + len(numeric_list)}")
    assert len(nominal_list) == 4, "Expected 4 nominal attributes!"
    assert len(nominal_list) + len(numeric_list) == len(tree_features), "Mismatch in assembled attribute count!"

    # 3. Test that DecisionTreeRegressor accepts this vector with maxBins=64
    dt = DecisionTreeRegressor(featuresCol="features", labelCol="log_list_price", maxBins=64, maxDepth=2)
    sample_df = df_vector.select("features", "log_list_price")
    model = dt.fit(sample_df)
    print("\nDecisionTreeRegressor test fit successful with maxBins=64!")
    print(f"Model numFeatures: {model.numFeatures}")

    spark.stop()

if __name__ == "__main__":
    main()

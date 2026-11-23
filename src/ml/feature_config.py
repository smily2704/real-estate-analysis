"""
Feature Configuration for Phase 4 Machine Learning Pipelines
Defines:
1. Target variables (log_list_price for training, list_price for evaluation)
2. Administrative / Excluded metadata columns
3. Complete 61 modeled predictor inventory
4. Model-specific feature specifications:
   - Linear Models: 57 predictors (14 One-Hot flags + 43 continuous/binary; excludes *_idx)
   - Tree Ensembles: 47 predictors (4 nominal indexed columns + 43 continuous/binary; excludes One-Hot flags)
5. Categorical metadata and required maxBins parameter (maxBins=64)
"""

# 1. Target Variables
TARGET_COL = "log_list_price"
DOLLAR_TARGET_COL = "list_price"

# 2. Excluded Administrative Metadata Columns (15 columns)
METADATA_COLS = [
    "id",
    "parcel_apn",
    "street",
    "state",
    "split",
    "city",
    "zip",
    "county_fips",
    "property_type",
    "status",
    "heating_type",
    "listing_type",
    "last_sold_date",
    "heating_type_clean",
    "top_city_clean"
]

# 3. Common Continuous & Binary Predictors (43 columns)
# Shared by both Linear and Tree models
COMMON_PREDICTORS = [
    # Physical Dimensions (6)
    "sqft",
    "lot_sqft",
    "beds",
    "baths",
    "total_rooms",
    "sqft_per_room",

    # Property Age & Timing (2)
    "year_built",
    "property_age",

    # Ratios & Proportions (2)
    "bed_bath_ratio",
    "lot_to_living_ratio",

    # Financial & Syndication (2)
    "hoa_fee",
    "source_count",

    # Amenities (7)
    "pool",
    "garage",
    "waterfront",
    "fireplace",
    "basement",
    "central_air",
    "amenity_score",

    # Spatial Coordinates (2)
    "lat",
    "lng",

    # Metro Distances (5)
    "dist_to_austin",
    "dist_to_dallas",
    "dist_to_houston",
    "dist_to_san_antonio",
    "dist_to_nearest_metro",

    # Geographic Indicators (2)
    "is_metro_area",
    "is_rural",

    # Market Activity Densities (3)
    "city_listing_density",
    "zip_listing_density",
    "county_listing_density",

    # Missingness Indicators (8)
    "beds_is_missing",
    "baths_is_missing",
    "sqft_is_missing",
    "year_built_is_missing",
    "lot_sqft_is_missing",
    "hoa_fee_is_missing",
    "garage_is_missing",
    "central_air_is_missing",

    # Listing & Transaction Flags (4)
    "is_new_construction",
    "is_distressed_listing",
    "is_special_listing",
    "has_previous_sale"
]

# 4. Explicit One-Hot Encoded Categorical Indicators (14 columns)
# Used by Linear Models to avoid false ordinal ordering
ONE_HOT_COLS = [
    # Property Type One-Hot (8)
    "prop_type_single_family",
    "prop_type_manufactured",
    "prop_type_apartment",
    "prop_type_townhouse",
    "prop_type_condo",
    "prop_type_land",
    "prop_type_multi_family",
    "prop_type_other",

    # Status One-Hot (6)
    "status_active",
    "status_pending",
    "status_sold",
    "status_off_market",
    "status_coming_soon",
    "status_other"
]

# 5. String-Indexed Categorical Columns (4 columns)
# Used by Tree Ensembles with native nominal metadata
INDEXED_CATEGORICAL_COLS = [
    "property_type_idx",
    "status_idx",
    "heating_type_idx",
    "top_city_idx"
]

# Categorical cardinalities in Spark ML nominal metadata
CATEGORICAL_CARDINALITIES = {
    "property_type_idx": 9,
    "status_idx": 7,
    "heating_type_idx": 11,
    "top_city_idx": 52
}

# Maximum categorical cardinality across nominal features
MAX_CATEGORICAL_CARDINALITY = 52

# Mandatory Spark ML parameter for Tree Ensembles (must exceed 52)
REQUIRED_TREE_MAX_BINS = 64

# 6. Complete Inventory of All 61 Modeled Predictors
ALL_MODELED_PREDICTORS = COMMON_PREDICTORS + ONE_HOT_COLS + INDEXED_CATEGORICAL_COLS

# 7. Model-Specific Feature Specifications
# Linear Models (57 features: 43 common + 14 one-hot, zero indexed categoricals)
LINEAR_FEATURE_COLS = COMMON_PREDICTORS + ONE_HOT_COLS

# Tree Ensembles (47 features: 43 common + 4 indexed categoricals, zero one-hot flags)
TREE_FEATURE_COLS = COMMON_PREDICTORS + INDEXED_CATEGORICAL_COLS

# Sanity assertion check
assert len(COMMON_PREDICTORS) == 43, f"Expected 43 common predictors, got {len(COMMON_PREDICTORS)}"
assert len(ONE_HOT_COLS) == 14, f"Expected 14 one-hot columns, got {len(ONE_HOT_COLS)}"
assert len(INDEXED_CATEGORICAL_COLS) == 4, f"Expected 4 indexed columns, got {len(INDEXED_CATEGORICAL_COLS)}"
assert len(ALL_MODELED_PREDICTORS) == 61, f"Expected 61 modeled predictors, got {len(ALL_MODELED_PREDICTORS)}"
assert len(LINEAR_FEATURE_COLS) == 57, f"Expected 57 linear features, got {len(LINEAR_FEATURE_COLS)}"
assert len(TREE_FEATURE_COLS) == 47, f"Expected 47 tree features, got {len(TREE_FEATURE_COLS)}"

def get_feature_spec(model_family: str):
    """
    Returns the exact feature list for a given model family.
    model_family: 'linear' or 'tree'
    """
    family = model_family.lower()
    if family in ["linear", "linear_regression", "ridge", "lasso"]:
        return LINEAR_FEATURE_COLS
    elif family in ["tree", "decision_tree", "random_forest", "gbt", "gradient_boosted_trees"]:
        return TREE_FEATURE_COLS
    else:
        raise ValueError(f"Unknown model family '{model_family}'. Choose 'linear' or 'tree'.")

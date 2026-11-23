# Phase 3 Report: Feature Engineering and Feature Selection

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence  
**Environment:** Apache Spark 3.5.3 | PySpark | Eclipse Temurin Java 17 LTS | Python 3.12.10 | Windows  
**Pipeline Code:** [`src/spark_jobs/feature_engineering.py`](file:///E:/Big%20Data%20Project/src/spark_jobs/feature_engineering.py)  
**Verification Results:** [`data/processed/features/phase3_verification.json`](file:///E:/Big%20Data%20Project/data/processed/features/phase3_verification.json)  
**Output Datasets:** [`data/processed/features/*.parquet`](file:///E:/Big%20Data%20Project/data/processed/features)  
**Phase 2B Data Status:** Unmodified and preserved in [`data/processed/`](file:///E:/Big%20Data%20Project/data/processed)  
**Original Raw CSV Status:** [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) (2,007,481,815 bytes — **100% Unmodified**)  

---

## 1. Executive Summary

Phase 3 engineered, validated, and materialized an ML-ready feature store for the 10,088,402 cleaned Texas real estate properties. 

To eliminate data leakage, all statistical transformations, frequency encodings, high-cardinality vocabularies, and StringIndexer models were fitted **strictly on the 8,072,998 training records** and transformed downstream onto the validation (1,007,338 records) and test (1,008,066 records) partitions.

| Metric | Phase 2B Cleaned Data | Phase 3 ML-Ready Features | Delta / Details |
| :--- | :--- | :--- | :--- |
| **Total Record Count** | 10,088,402 | **10,088,402** | Zero record loss |
| **Train Records (80%)** | 8,072,998 | **8,072,998** | Identical partition |
| **Val Records (10%)** | 1,007,338 | **1,007,338** | Identical partition |
| **Test Records (10%)** | 1,008,066 | **1,008,066** | Identical partition |
| **Total Column Count** | 36 columns | **78 columns** | +42 engineered features & encodings |
| **Modeled Predictors** | — | **61 features** | Null-free, finite, ML-ready |
| **Target Variables** | 1 (`list_price`) | **2** (`list_price`, `log_list_price`) | Normalized target added |
| **Modeled Features Nulls**| — | **0 nulls / 0 NaNs** | Verified across all 10.08M records |
| **Total Features Storage**| 656.88 MB | **983.76 MB** | Snappy compressed Parquet |

---

## 2. Target Variable Analysis & Normalization

The target variable `list_price` spans from $10,000 to $451,155,229 with extreme skewness.

### Skewness & Kurtosis Reduction:
* **Raw `list_price`:**
  * Skewness: **+67.33**
  * Kurtosis: **+10,735.49**
  * Training directly on raw price leads to unstable gradients, high sensitivity to luxury outliers, and violations of homoscedasticity in linear and tree-based loss functions.
* **Log-Transformed Target (`log_list_price`):**
  $$\text{log\_list\_price} = \ln(\text{list\_price})$$
  * Skewness: **-0.595** (Near-symmetric distribution)
  * Kurtosis: **+2.47** (Near-Gaussian mesokurtic behavior)
  * Stabilizes variance, ensures percentage-error fairness across affordable vs. luxury housing, and optimizes RMSE in log space (equivalent to optimizing RMSLE).

### Inverse Target Transformation (Inference & Evaluation):
For model evaluation against actual dollar amounts and Power BI reporting:
$$\widehat{\text{list\_price}} = \exp(\widehat{\text{log\_list\_price}})$$

> [!IMPORTANT]
> Neither `list_price` nor `log_list_price`, nor any target-derived metrics (such as price per square foot), are used as input features in any model predictor set. Target leakage is completely prevented.

---

## 3. Newly Engineered Features and Formulas

The 42 newly generated columns provide strong predictive signals across structural, spatial, market density, and listing status dimensions:

```mermaid
flowchart LR
    subgraph S[Structural Ratios]
        A["property_age = 2026 - year_built"]
        B["bed_bath_ratio = beds / max(baths, 0.5)"]
        C["total_rooms = beds + baths"]
        D["sqft_per_room = sqft / max(total_rooms, 1)"]
        E["lot_to_living_ratio = lot_sqft / sqft"]
        F["amenity_score = sum(amenities)"]
    end
    subgraph G[Spatial Distance Hubs]
        H["dist_to_austin (Haversine)"]
        I["dist_to_dallas (Haversine)"]
        J["dist_to_houston (Haversine)"]
        K["dist_to_san_antonio (Haversine)"]
        L["dist_to_nearest_metro = min(dist_to_*)"]
        M["is_metro_area / is_rural"]
    end
    subgraph MKT[Market & Density]
        N["city_listing_density (Train Freq)"]
        O["zip_listing_density (Train Freq)"]
        P["county_listing_density (Train Freq)"]
        Q["Top-50 City Binning"]
    end
```

### 1. Structural & Property Characteristics:
* **`property_age`:** $\max(0.0, 2026.0 - \text{year\_built})$. Captures depreciation, architectural era, and maintenance lifecycle ($r = -0.2620$ with log price).
* **`is_new_construction`:** $\mathbb{I}(\text{property\_age} \le 1.0)$. Identifies modern builder inventory with premium warranties.
* **`bed_bath_ratio`:** $\text{beds} / \max(\text{baths}, 0.5)$. Captures functional layout suitability (e.g. 4 beds with 1 bath indicates obsolescence).
* **`total_rooms`:** $\text{beds} + \text{baths}$. Strong aggregate capacity measure ($r = +0.4307$ with log price).
* **`sqft_per_room`:** $\text{sqft} / \max(\text{total\_rooms}, 1.0)$. Measures room spaciousness ($r = +0.3368$).
* **`lot_to_living_ratio`:** $\text{lot\_sqft} / \text{sqft}$. Distinguishes high-density zero-lot-line urban homes from suburban and rural acreage estates.
* **`amenity_score`:** $\text{pool} + \text{garage} + \text{waterfront} + \text{fireplace} + \text{basement} + \text{central\_air}$. Integer scale from 0 to 6 ($r = +0.4206$).

### 2. Spatial & Location Features:
* **Centroids for Texas Core Metros:**
  * Austin: $(30.2672^\circ\text{N}, -97.7431^\circ\text{W})$
  * Dallas-Fort Worth: $(32.7767^\circ\text{N}, -96.7970^\circ\text{W})$
  * Houston: $(29.7604^\circ\text{N}, -95.3698^\circ\text{W})$
  * San Antonio: $(29.4241^\circ\text{N}, -98.4936^\circ\text{W})$
* **Haversine Great-Circle Distances:**
  $$\text{dist}(lat, lng) = 2 R \arcsin\left(\sqrt{\sin^2\left(\frac{\Delta lat}{2}\right) + \cos(lat_1)\cos(lat_2)\sin^2\left(\frac{\Delta lng}{2}\right)}\right)$$
  Calculated to each of the 4 metros in statute miles ($R = 3958.8$ miles).
* **`dist_to_nearest_metro`:** Distance to the nearest major economic hub ($r = -0.2705$).
* **`is_metro_area`:** Binary indicator ($\text{dist\_to\_nearest\_metro} \le 30.0$ miles).
* **`is_rural`:** Binary indicator ($\text{dist\_to\_nearest\_metro} > 60.0$ miles).

### 3. Market Density & Activity Encodings (Fitted on Train):
* **`city_listing_density`:** Proportion of training listings in that municipality.
* **`zip_listing_density`:** Proportion of training listings in that postal code.
* **`county_listing_density`:** Proportion of training listings in that county.
* Provides continuous market liquidity and inventory volume signals without target leakage.

### 4. Distressed & Transactional Indicators:
* **`is_distressed_listing`:** Binary flag for auction, foreclosure, or bank-owned sales.
* **`is_special_listing`:** Binary flag indicating non-standard retail listing types.
* **`has_previous_sale`:** Binary flag for whether prior transaction history was recorded.

---

## 4. Categorical Feature Handling & Encodings

| Categorical Column | Raw Cardinality | Strategy Selected | Justification |
| :--- | :---: | :--- | :--- |
| **`property_type`** | 8 | **One-Hot Encoding** + StringIndexer | 8 categories (`single_family`, `condo`, etc.) are low-cardinality; 8 binary columns provide orthogonal signals for both linear and tree models. |
| **`status`** | 6 | **One-Hot Encoding** + StringIndexer | 6 categories (`active`, `pending`, `sold`, etc.) are low-cardinality and directly correlate with market discount factors. |
| **`heating_type`** | 10 (incl. null) | Null filled with `"missing_or_none"` $\rightarrow$ StringIndexer | Low cardinality (10 values); treating missingness as a discrete category preserves HVAC infrastructure signals without row loss. |
| **`city`** | 4,285 | **Top-50 Frequency Binning** + StringIndexer + Density | One-hot encoding 4,285 cities would cause extreme dimensionality explosion. The Top 50 cities cover ~50% of the state; all others are grouped into `"other_city"`, complemented by continuous `city_listing_density`. |
| **`zip`** | 2,602 | **Spatial Coordinates** + Continuous Density | One-hot encoding 2,602 ZIPs is strictly avoided. Exact GPS coordinates (`lat`, `lng`), metro distances, and `zip_listing_density` represent geographic variation with zero dimensionality penalty. |
| **`county_fips`** | 375 | **`county_listing_density`** | Frequency encoding provides county-level market volume signal without high-cardinality sparsity. |

---

## 5. Feature Eligibility and Selection Matrix

The 78 columns in the feature dataset are classified into specific roles:

### A. Excluded from Model Input (Retained for Reporting, Joins, and Power BI):
* `id`: Unique listing key (pure identifier).
* `parcel_apn`: Property tax parcel key (administrative identifier).
* `street`: Raw text address (high cardinality unstructured text).
* `state`: Zero variance (100% "TX").
* `split`: Dataset partition marker (`train`, `val`, `test`).
* `city`, `zip`, `county_fips`, `heating_type`, `listing_type`, `last_sold_date`: Raw string categoricals replaced by clean indexers and density encodings.

### B. Target Variables:
* `list_price`: Original dollar valuation target (evaluation metric).
* `log_list_price`: Transformed model objective target ($\ln(\text{list\_price})$).

### C. The 61 Modeled Predictors (Null-Free & Scalable):

| Category | Count | Feature Names |
| :--- | :---: | :--- |
| **Physical Dimensions** | 6 | `sqft`, `lot_sqft`, `beds`, `baths`, `total_rooms`, `sqft_per_room` |
| **Property Age & Timing** | 2 | `year_built`, `property_age` |
| **Ratios & Proportions** | 2 | `bed_bath_ratio`, `lot_to_living_ratio` |
| **Financial & Syndication** | 2 | `hoa_fee`, `source_count` |
| **Amenities** | 7 | `pool`, `garage`, `waterfront`, `fireplace`, `basement`, `central_air`, `amenity_score` |
| **Spatial Coordinates** | 2 | `lat`, `lng` |
| **Metro Distances** | 5 | `dist_to_austin`, `dist_to_dallas`, `dist_to_houston`, `dist_to_san_antonio`, `dist_to_nearest_metro` |
| **Geographic Indicators** | 2 | `is_metro_area`, `is_rural` |
| **Market Activity Densities**| 3 | `city_listing_density`, `zip_listing_density`, `county_listing_density` |
| **Missingness Indicators** | 9 | `beds_is_missing`, `baths_is_missing`, `sqft_is_missing`, `year_built_is_missing`, `lot_sqft_is_missing`, `hoa_fee_is_missing`, `garage_is_missing`, `central_air_is_missing`, `has_previous_sale` |
| **Listing Type Flags** | 3 | `is_new_construction`, `is_distressed_listing`, `is_special_listing` |
| **Indexed Categoricals** | 4 | `property_type_idx`, `status_idx`, `heating_type_idx`, `top_city_idx` |
| **Property Type One-Hot** | 8 | `prop_type_single_family`, `prop_type_manufactured`, `prop_type_apartment`, `prop_type_townhouse`, `prop_type_condo`, `prop_type_land`, `prop_type_multi_family`, `prop_type_other` |
| **Status One-Hot** | 6 | `status_active`, `status_pending`, `status_sold`, `status_off_market`, `status_coming_soon`, `status_other` |
| **Total Modeled Features** | **61** | **All 100% populated with 0 nulls and 0 NaNs** |

---

## 6. Correlation Analysis with Log List Price

Top linear correlations evaluated on the 8,072,998 training records:

| Feature | Pearson $r$ with $\ln(\text{Price})$ | Interpretation |
| :--- | :---: | :--- |
| `sqft` | **+0.5430** | Strongest single predictor; primary living space drives valuation |
| `total_rooms` | **+0.4307** | Total capacity provides stronger linear correlation than beds alone |
| `amenity_score` | **+0.4206** | Compound luxury features heavily elevate valuation |
| `beds` | **+0.3846** | Bedroom count reflects household size suitability |
| `baths` | **+0.3618** | Bathroom count strongly indicates home tier |
| `fireplace` | **+0.3460** | Prevalent in upscale suburban and luxury properties |
| `sqft_per_room` | **+0.3368** | Premium spaciousness indicator |
| `garage` | **+0.3204** | Enclosed parking significantly increases home equity |
| `central_air` | **+0.3005** | Essential climate infrastructure in Texas |
| `dist_to_nearest_metro` | **-0.2705** | Negative distance decay: properties further from metros decrease in value |
| `property_age` | **-0.2620** | Older homes suffer depreciation unless updated |
| `pool` | **+0.1212** | Moderately positive amenity value |
| `waterfront` | **+0.0934** | Rare luxury attribute |

---

## 7. Leakage Prevention and Verification Checklist

All seven required Phase 3 validation criteria were executed and verified:

* [x] **No Target Leakage:** Neither `list_price` nor `log_list_price` is included in any feature engineering inputs. No target-encoded price statistics were generated.
* [x] **No Train/Validation/Test Mixing:**
  * Train/Val Parcel Overlap: **0**
  * Train/Test Parcel Overlap: **0**
  * Val/Test Parcel Overlap: **0**
  * Listing ID Overlap across splits: **0**
* [x] **No Accidental Record Loss:**
  * Train: **8,072,998**
  * Validation: **1,007,338**
  * Test: **1,008,066**
  * Total: **10,088,402** (100% matched to Phase 2B).
* [x] **Identical Schemas:** All 4 feature datasets (`train_features.parquet`, `val_features.parquet`, `test_features.parquet`, `features_dataset.parquet`) share identical 78-column schemas.
* [x] **Zero Unexpected Nulls / NaNs:** All 61 modeled features and targets have **0 nulls and 0 NaNs**.
* [x] **Reproducible Transformations:** StringIndexers, top-50 city vocabularies, and lot size medians are saved to JSON metadata and pipeline stages.
* [x] **Raw CSV Immutability:** [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) verified at exactly **2,007,481,815 bytes** (100% intact).

---

## 8. Directory Structure & Storage Footprint

The feature store is materialized in [`data/processed/features/`](file:///E:/Big%20Data%20Project/data/processed/features):

```
data/processed/features/
├── train_features.parquet/     (772.63 MB, 12 partitions, 8,072,998 records)
├── val_features.parquet/       (96.94 MB, 2 partitions, 1,007,338 records)
├── test_features.parquet/      (97.06 MB, 2 partitions, 1,008,066 records)
├── features_dataset.parquet/   (983.76 MB, 16 partitions, 10,088,402 records)
└── phase3_verification.json    (Full programmatic verification metadata)
```

The Phase 2B clean Parquet files in [`data/processed/`](file:///E:/Big%20Data%20Project/data/processed) remain untouched and available.

---

## 9. Next Steps: Phase 4 Recommendation

Phase 3 is complete and fully validated. The dataset is ready for **Phase 4: Model Training and Evaluation**.

Recommended Phase 4 Strategy:
1. **Target:** `log_list_price` as training target, evaluated via RMSE, MAE, $R^2$, and back-transformed Dollar-RMSE ($\exp(\hat{y})$).
2. **Algorithms to Compare:**
   * **Baseline:** Linear Regression / Ridge Regression (interpretable feature coefficients).
   * **Tree Ensemble:** Random Forest Regressor (non-linear interactions).
   * **Gradient Boosting:** GBTRegressor / LightGBM (peak predictive accuracy).
3. **Evaluation Protocol:**
   * Fit on Train (8.07M).
   * Tune hyperparameters on Validation (1.00M).
   * Final unbiased evaluation on Test (1.00M).

# Phase 3 Final Audit: Feature Store Technical Verification

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI  
**Environment:** Apache Spark 3.5.3 | PySpark | Eclipse Temurin Java 17 LTS | Python 3.12.10 | Windows  
**Audit Job:** [`src/spark_jobs/audit_feature_store.py`](file:///E:/Big%20Data%20Project/src/spark_jobs/audit_feature_store.py)  
**Metadata Verification Job:** [`src/spark_jobs/verify_categorical_metadata.py`](file:///E:/Big%20Data%20Project/src/spark_jobs/verify_categorical_metadata.py)  
**Feature Datasets:** [`data/processed/features/*.parquet`](file:///E:/Big%20Data%20Project/data/processed/features)  
**Feature Verification Metadata:** [`data/processed/features/phase3_verification.json`](file:///E:/Big%20Data%20Project/data/processed/features/phase3_verification.json)  
**Original Raw CSV Status:** [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) (2,007,481,815 bytes — **100% Unmodified**)  

---

## 1. Feature Count & Schema Reconciliation

### Detailed Column Inventory (Total: 78 Columns)
An exact audit of the Parquet schema across `train_features.parquet`, `val_features.parquet`, `test_features.parquet`, and `features_dataset.parquet` confirms exactly **78 total columns**:

$$\mathbf{78 \text{ Total Columns}} = \mathbf{61 \text{ Modeled Predictors}} + \mathbf{2 \text{ Target Variables}} + \mathbf{15 \text{ Excluded Metadata Columns}}$$

### A. Target Variables (2 Columns):
* `list_price`: Original property listing price in USD (dollar evaluation target).
* `log_list_price`: Natural log-transformed price $\ln(\text{list\_price})$ (training objective).

### B. Excluded Metadata / Administrative Columns (15 Columns):
These columns are retained in the feature Parquet files for tracking, joining, entity resolution, and Power BI dashboarding, but **must be excluded from model training**:
1. `id`: Primary listing key (unique string identifier).
2. `parcel_apn`: Tax assessor parcel number (administrative grouping key).
3. `street`: Raw street address text (unstructured high-cardinality string).
4. `state`: Single constant value (`TX` across 100% of rows — zero variance).
5. `split`: Dataset partition marker (`train`, `val`, `test`).
6. `city`: Raw city name string (replaced by `city_listing_density`, `top_city_clean`, and `top_city_idx`).
7. `zip`: Raw 5-digit postal code (replaced by `zip_listing_density`, `lat`, `lng`, and metro distances).
8. `county_fips`: Raw county FIPS code (replaced by `county_listing_density`).
9. `property_type`: Raw string type (replaced by `property_type_idx` and 8 One-Hot Encoded flags).
10. `status`: Raw string status (replaced by `status_idx` and 6 One-Hot Encoded flags).
11. `heating_type`: Raw string heating type (replaced by `heating_type_idx`).
12. `listing_type`: Raw sparse string listing type (replaced by `is_distressed_listing` and `is_special_listing`).
13. `last_sold_date`: Raw date string (replaced by transaction history flag `has_previous_sale`).
14. `heating_type_clean`: Preprocessed string categorical used as input to StringIndexer.
15. `top_city_clean`: Preprocessed string categorical (Top-50 cities + "other_city") used as input to StringIndexer.

### C. Complete Inventory of the 61 Modeled Predictors:

| # | Category | Count | Predictor Names |
| :-: | :--- | :---: | :--- |
| 1 | **Physical Dimensions** | 6 | `sqft`, `lot_sqft`, `beds`, `baths`, `total_rooms`, `sqft_per_room` |
| 2 | **Property Age & Timing** | 2 | `year_built`, `property_age` |
| 3 | **Ratios & Proportions** | 2 | `bed_bath_ratio`, `lot_to_living_ratio` |
| 4 | **Financial & Syndication** | 2 | `hoa_fee`, `source_count` |
| 5 | **Amenities** | 7 | `pool`, `garage`, `waterfront`, `fireplace`, `basement`, `central_air`, `amenity_score` |
| 6 | **Spatial Coordinates** | 2 | `lat`, `lng` |
| 7 | **Metro Distances** | 5 | `dist_to_austin`, `dist_to_dallas`, `dist_to_houston`, `dist_to_san_antonio`, `dist_to_nearest_metro` |
| 8 | **Geographic Indicators** | 2 | `is_metro_area`, `is_rural` |
| 9 | **Market Activity Densities**| 3 | `city_listing_density`, `zip_listing_density`, `county_listing_density` |
| 10 | **Missingness Indicators** | 8 | `beds_is_missing`, `baths_is_missing`, `sqft_is_missing`, `year_built_is_missing`, `lot_sqft_is_missing`, `hoa_fee_is_missing`, `garage_is_missing`, `central_air_is_missing` |
| 11 | **Listing & Transaction Flags** | 4 | `is_new_construction`, `is_distressed_listing`, `is_special_listing`, `has_previous_sale` |
| 12 | **Indexed Categoricals** | 4 | `property_type_idx`, `status_idx`, `heating_type_idx`, `top_city_idx` |
| 13 | **Property Type One-Hot** | 8 | `prop_type_single_family`, `prop_type_manufactured`, `prop_type_apartment`, `prop_type_townhouse`, `prop_type_condo`, `prop_type_land`, `prop_type_multi_family`, `prop_type_other` |
| 14 | **Status One-Hot** | 6 | `status_active`, `status_pending`, `status_sold`, `status_off_market`, `status_coming_soon`, `status_other` |
| **Total** | **Modeled Predictors** | **61** | **All verified 100% populated with 0 nulls and 0 NaNs** |

$$\text{Sub-sum Reconciled: } 6 + 2 + 2 + 2 + 7 + 2 + 5 + 2 + 3 + 8 + 4 + 4 + 8 + 6 = \mathbf{61}$$

> [!NOTE]
> **Reclassification of `has_previous_sale`:**  
> `has_previous_sale` indicates whether a historical transaction record (`last_sold_date`) was present for the property ($\mathbb{I}(\text{last\_sold\_date} \text{ is not null})$). It conveys repeat-sale liquidity and transaction history rather than data incompleteness. It is properly classified under **Listing & Transaction Flags**, leaving strictly 8 data imputation missingness indicators.

---

## 2. Categorical Encoding Audit & Spark ML Compatibility

### Actual Categorical Cardinality Audit
Using [`src/spark_jobs/verify_categorical_metadata.py`](file:///E:/Big%20Data%20Project/src/spark_jobs/verify_categorical_metadata.py), the four indexed categorical features were inspected directly in the Parquet feature store:

| Column Name | Observed Categories in Train | Nominal Metadata Classes | Classes / Values Included |
| :--- | :---: | :---: | :--- |
| `property_type_idx` | 8 | 9 | 8 property types + 1 metadata slot |
| `status_idx` | 6 | 7 | 6 listing statuses + 1 metadata slot |
| `heating_type_idx` | 10 | 11 | 10 heating categories + 1 metadata slot |
| `top_city_idx` | 51 | 52 | 50 top cities + `other_city` + 1 metadata slot |

### Spark MLlib Tree Ensembles: The `maxBins` Requirement
* **Correction of Parameter Terminology:**  
  In PySpark MLlib decision trees (`DecisionTreeRegressor`, `RandomForestRegressor`, `GBTRegressor`), the hyperparameter controlling categorical binning is **`maxBins`** (not `maxCategories`).
* **The Constraint:**  
  Spark MLlib enforces that `maxBins >= max(categorical_cardinalities)`. If any categorical feature in `VectorAssembler` has a cardinality exceeding `maxBins`, Spark throws an immediate fatal error:  
  `java.lang.IllegalArgumentException: DecisionTree requires maxBins >= max categories, but maxBins=32 < max categories=52`
* **Phase 4 Setting:**  
  Because `top_city_idx` has **52 metadata classes**, the default `maxBins=32` is insufficient. All tree models in Phase 4 **must be configured with `maxBins = 64` (or 128)**.

### Nominal Metadata Survival Verification
The physical schema of `features` generated by `VectorAssembler` was inspected:
* Spark's `VectorAssembler` successfully detects and copies `'type': 'nominal'` metadata from the individual columns into `schema["features"].metadata["ml_attr"]["attrs"]["nominal"]`.
* Verification confirmed **4 nominal attributes** and **43 numeric attributes** inside the assembled vector.
* A live Spark `DecisionTreeRegressor(maxBins=64)` successfully fit on the assembled vector without errors, proving native multi-way categorical splitting functions as intended.

### Model-Specific Feature Specifications

```mermaid
flowchart TD
    Store[Phase 3 Feature Store: 61 Modeled Features]
    
    Store --> LR[Linear Regression / Ridge / Lasso Spec]
    Store --> RF[Random Forest / Spark GBT Spec]
    Store --> XGB[XGBoost / LightGBM Spec]
    
    LR --> LR_Feat["57 Predictors:
    - 14 Explicit One-Hot Columns (prop_type_*, status_*)
    - 43 Continuous / Binary Predictors
    EXCLUDE: 4 *_idx columns (prevents false ordinality)"]
    
    RF --> RF_Feat["47 Predictors:
    - 4 Nominal Indexed Columns (*_idx) with maxBins=64
    - 43 Continuous / Binary Predictors
    EXCLUDE: 14 One-Hot columns (prevents tree dilution)"]
    
    XGB --> XGB_Feat["57 or 47 Predictors:
    - Uses native categorical splits or One-Hot flags
    - Continuous / Binary Predictors"]
```

1. **For Linear Models (Linear Regression, Ridge, Lasso):**
   * **Include (57 features):** The 14 explicit One-Hot Encoded flags (`prop_type_*`, `status_*`) + 43 continuous/binary features.
   * **Exclude (4 features):** `property_type_idx`, `status_idx`, `heating_type_idx`, and `top_city_idx`.
   * **Reason:** Linear models treat vector values as continuous scalar quantities. Passing arbitrary indices ($0.0 \dots 7.0$) imposes false ordinal bias ($7.0 > 0.0$).
2. **For Tree Ensembles in PySpark (RandomForestRegressor, GBTRegressor):**
   * **Include (47 features):** The 4 nominal indexed columns (`*_idx`) with `maxBins = 64` + 43 continuous/binary features.
   * **Exclude (14 features):** The 14 individual One-Hot flags (`prop_type_*`, `status_*`).
   * **Reason:** One-hot encoding medium- or high-cardinality features degrades tree performance by diluting variable importance across sparse orthogonal splits and forcing deep, unbalanced trees. Spark ML's native categorical splitting evaluates multi-category subsets directly from the nominal indices.

---

## 3. Property-Age Feature Audit

The calculation of `property_age` and `is_new_construction` was verified:

$$\text{property\_age} = \max(0.0, 2026.0 - \text{year\_built})$$
$$\text{is\_new\_construction} = \mathbb{I}(\text{property\_age} \le 1.0)$$

### Key Audit Findings:
1. **Imputation Sequencing & Distinguishability:**
   * In Phase 2B, `year_built` anomalies and missing values were imputed using hierarchical training medians.
   * `year_built_is_missing` was generated **prior to imputation** and is fully preserved in the feature store (812,170 records in train; 1,015,474 in full dataset).
   * Models can learn independent pricing slopes for verified vs. imputed properties.
2. **Zero False New Constructions:**
   * The training hierarchical median construction years range from 1985 to 2012 across all property types and locations. No lookup cell had a median of 2025 or 2026.
   * Consequently, **zero imputed properties were assigned `is_new_construction = 1`**. All 121,505 new construction properties represent verified modern builder inventory.
3. **Reference Year Reproducibility:**
   * The reference year `2026.0` reflects the dataset vintage (`realestatedataset-texas-2026-09.csv`). It is hardcoded as a fixed scalar constant, ensuring mathematical reproducibility across training, validation, testing, and production inference.

---

## 4. Geographic & Spatial Feature Audit

The Haversine great-circle distance implementation was verified:

$$d = 2 R \arcsin \left( \sqrt{\sin^2\left(\frac{\Delta \phi}{2}\right) + \cos(\phi_1)\cos(\phi_2)\sin^2\left(\frac{\Delta \lambda}{2}\right)} \right)$$

where $R = 3958.8$ miles (WGS84 mean earth radius).

### Key Audit Findings:
1. **Coordinates Integrity:** Texas bounding box filtering in Phase 2B ensured all coordinates fall strictly within $[25.84^\circ\text{N}, 36.50^\circ\text{N}]$ and $[-106.60^\circ\text{W}, -93.52^\circ\text{W}]$. Coordinate null count is strictly **0**.
2. **Distance Boundaries & Thresholds:**
   * `dist_to_nearest_metro`: Minimum is **0.00 miles** (downtown urban cores); Maximum is **582.50 miles** (remote West Texas / Panhandle border).
   * `is_metro_area`: $\text{dist} \le 30.0$ miles captures 3,911,543 training properties (**48.45%** of listings).
   * `is_rural`: $\text{dist} > 60.0$ miles captures 2,689,217 training properties (**33.31%** of listings).
   * Suburban outer ring ($30 < \text{dist} \le 60$): Captures remaining **18.24%** of listings.
3. **DFW Single-Centroid Limitation & Mitigation:**
   * Using the Dallas centroid ($32.7767^\circ\text{N}, -96.7970^\circ\text{W}$) causes properties in western Tarrant County to show a metro distance of ~30–35 miles instead of 5–10 miles from Fort Worth downtown.
   * This is mitigated by continuous `lat` and `lng`, continuous `city_listing_density`, and `top_city_idx`, which explicitly models Fort Worth as a distinct top city category.

---

## 5. Target Transformation & Back-Transformation Audit

### A. Target Transformation:
$$\text{log\_list\_price} = \ln(\text{list\_price})$$
* Range: $9.210340 \le \text{log\_list\_price} \le 19.383906$ ($\$10,000 \le \text{list\_price} \le \$262,013,400$ in train).
* Training Mean: $12.5057$, Variance: $0.7302$, Standard Deviation: $0.8545$.
* Target Leakage Check: **Zero target-derived features exist in the predictor list**.

### B. Mathematical Clarification on Back-Transformation:
When predicting $\widehat{z} = \widehat{\ln(y)}$, exponentiating $\exp(\widehat{z})$ yields a **back-transformed log-scale prediction**, NOT unconditionally the exact conditional median.

#### 1. Conditional Median Interpretation & Assumptions:
$\exp(\widehat{z})$ equals the conditional median $\text{Median}(y \mid X)$ **if and only if**:
* The model explicitly estimates the conditional median of $\ln(y)$, which holds under $L_1$ loss (Mean Absolute Error) or when the conditional error distribution $\epsilon = \ln(y) - \widehat{\ln(y)}$ is strictly symmetric around zero (such that conditional mean equals conditional median).
* In standard regression (Spark MLlib `LinearRegression`, `RandomForestRegressor`, `GBTRegressor`), models optimize Mean Squared Error (MSE), estimating the **conditional mean of the log price**, $\mathbb{E}[\ln(y) \mid X]$.
* Exponentiating this conditional mean yields the **geometric mean** of price:
  $$\exp(\mathbb{E}[\ln(y) \mid X]) = \text{Geometric Mean}(y \mid X)$$
  This equals the conditional median $\text{Median}(y \mid X)$ only if the error distribution in log space is symmetric. If residuals exhibit skewness, $\exp(\widehat{z})$ diverges from the true median.

#### 2. Expected Arithmetic Mean & Portfolio Valuation (Jensen's Inequality):
By Jensen's inequality, since the exponential function is strictly convex:
$$\mathbb{E}[\exp(Z)] > \exp(\mathbb{E}[Z])$$
Naive back-transformation $\exp(\widehat{z})$ systematically underestimates the expected dollar price by roughly $\exp(\sigma^2 / 2) \approx \exp(0.73 / 2) \approx 1.44$ (a ~30–40% undercount on portfolio totals).

To predict expected mean prices and total portfolio valuation, an adjustment factor is required:
* **Duan's Non-Parametric Smearing Estimator:**
  $$\widehat{\text{Price}}_{\text{mean}} = \exp(\widehat{z}) \times \widehat{S}$$
  where the smearing factor is the empirical average of the exponentiated residuals:
  $$\widehat{S} = \frac{1}{N_{\text{calib}}} \sum_{i=1}^{N_{\text{calib}}} \exp(e_i), \quad e_i = \ln(y_i) - \widehat{z}_i$$

#### 3. Strict Anti-Leakage Smearing Calibration Protocol for Phase 4:
To prevent circular calibration and data leakage:
1. **Never Calibrate on the Test Set:** $\widehat{S}$ must NEVER be computed using test set observations or test residuals.
2. **Model Selection Calibration:** During validation, $\widehat{S}$ is calculated strictly on training residuals:
   $$\widehat{S}_{\text{train}} = \frac{1}{N_{\text{train}}} \sum_{i \in \text{train}} \exp\left(\ln(y_i) - \widehat{\ln(y)}_i\right)$$
   and applied to evaluate mean dollar predictions on the validation set.
3. **Out-of-Fold Calibration (Optional / Recommended):** For cross-validated models, out-of-fold training residuals are pooled to compute $\widehat{S}_{\text{OOF}}$, preventing in-sample overfitting of the smearing factor.
4. **Final Model Test Evaluation:** The smearing factor calibrated on training (or pooled train+val for final retraining) is held fixed and applied out-of-sample to the test predictions.

---

## 6. Feature Definitions & Formula Verification

| Feature Name | Exact Formula | Protection / Bounds | Leakage Check |
| :--- | :--- | :--- | :---: |
| `bed_bath_ratio` | `beds / greatest(baths, 0.5)` | Protected denominator $\ge 0.5$; range $[0.07, 24.0]$ | **Zero** |
| `total_rooms` | `beds + baths` | Non-negative scalar; range $[1.5, 30.0]$ | **Zero** |
| `sqft_per_room` | `sqft / greatest(total_rooms, 1.0)` | Protected denominator $\ge 1.0$; range $[0.2, 14,917.5]$ | **Zero** |
| `lot_to_living_ratio` | `lot_sqft / sqft` | Living area $\ge 100$ sqft; protected from zero division | **Zero** |
| `amenity_score` | `pool + garage + waterfront + fireplace + basement + central_air` | Strictly bounded integer $[0, 6]$ | **Zero** |
| `city_listing_density` | `count(train_city) / 8,072,998` | Derived strictly on train; unseen values fill with $0.0$ | **Zero** |
| `zip_listing_density` | `count(train_zip) / 8,072,998` | Derived strictly on train; unseen values fill with $0.0$ | **Zero** |
| `county_listing_density`| `count(train_county) / 8,072,998` | Derived strictly on train; unseen values fill with $0.0$ | **Zero** |
| `is_distressed_listing` | $\mathbb{I}(\text{listing\_type} \in \{\text{auction}, \text{foreclosure}, \text{bank\_owned}\})$ | Binary flag $[0, 1]$ | **Zero** |
| `is_special_listing` | $\mathbb{I}(\text{listing\_type} \text{ is not null})$ | Binary flag $[0, 1]$ | **Zero** |
| `has_previous_sale` | $\mathbb{I}(\text{last\_sold\_date} \text{ is not null})$ | Binary transaction history flag $[0, 1]$ | **Zero** |

---

## 7. Audit Conclusion & Phase 4 Readiness

1. **Schema & Predictors Reconciled:**
   * Exactly 78 total columns ($61 \text{ predictors} + 2 \text{ targets} + 15 \text{ metadata}$).
   * `has_previous_sale` properly classified as a transaction history indicator, leaving strictly 8 data missingness indicators.
2. **Spark ML Compatibility Confirmed:**
   * PySpark MLlib uses **`maxBins`** (not `maxCategories`).
   * Cardinalities audited: `property_type_idx` (8/9), `status_idx` (6/7), `heating_type_idx` (10/11), `top_city_idx` (51/52).
   * Phase 4 tree models MUST be initialized with `maxBins = 64` (or 128).
   * Vector assembler preserves nominal categorical metadata.
   * Model-specific subsets formalized: 57 predictors for linear models vs. 47 predictors for tree models.
3. **Target Back-Transformation Protocol Established:**
   * $\exp(\widehat{\ln(y)})$ documented as back-transformed log prediction / geometric mean (conditional median under symmetry).
   * Duan's smearing multiplier documented for arithmetic mean / portfolio sums with strict anti-leakage training calibration.
4. **Readiness Determination:**
   * The feature store in [`data/processed/features/`](file:///E:/Big%20Data%20Project/data/processed/features) is **100% sound, leak-free, verified, and ready for Phase 4 Model Training**.

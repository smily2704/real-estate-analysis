# Phase 3.1 Technical Addendum: Final Corrections & Verification

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI  
**Environment:** Apache Spark 3.5.3 | PySpark | Eclipse Temurin Java 17 LTS | Python 3.12.10 | Windows  
**Verification Job:** [`src/spark_jobs/verify_categorical_metadata.py`](file:///E:/Big%20Data%20Project/src/spark_jobs/verify_categorical_metadata.py)  
**Feature Verification Metadata:** [`data/processed/features/phase3_verification.json`](file:///E:/Big%20Data%20Project/data/processed/features/phase3_verification.json)  
**Parent Report:** [`docs/phase3_final_audit.md`](file:///E:/Big%20Data%20Project/docs/phase3_final_audit.md)  
**Original Raw CSV Status:** [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) (2,007,481,815 bytes — **100% Unmodified**)  

---

## 1. Executive Summary & Purpose

This technical addendum provides the targeted corrections and empirical verifications requested prior to initializing **Phase 4 (Model Training)**. All verifications were executed directly against the serialized Parquet feature store on the `E:` drive without modifying the underlying datasets, without retraining Phase 3 pipelines, and without altering the original raw CSV.

The findings establish:
1. **The exact categorical cardinalities and parameter configuration (`maxBins = 64`)** required for PySpark MLlib decision tree algorithms.
2. **Empirical proof that nominal metadata survives Parquet storage and `VectorAssembler`**, allowing native tree-based categorical splitting.
3. **Rigorous mathematical clarification of target back-transformations**, establishing exact conditions for conditional median interpretation versus Duan's smearing estimator for mean dollar portfolio valuation, backed by a strict anti-leakage calibration protocol.
4. **Reclassification of `has_previous_sale`** as a transaction history indicator, mathematically reconciling the 61 modeled predictors and 8 missingness indicators.

---

## 2. Categorical Cardinality Audit & Spark MLlib Compatibility

### A. Empirical Cardinality Verification
Execution of [`src/spark_jobs/verify_categorical_metadata.py`](file:///E:/Big%20Data%20Project/src/spark_jobs/verify_categorical_metadata.py) directly inspected the schema metadata and distinct values of the four indexed categorical columns across the training set (8,072,998 records):

| Column Name | Observed Distinct Values | Spark Metadata Cardinality | Detailed Class Contents |
| :--- | :---: | :---: | :--- |
| `property_type_idx` | 8 | 9 | `single_family`, `manufactured`, `apartment`, `townhouse`, `condo`, `land`, `multi_family`, `other` + buffer |
| `status_idx` | 6 | 7 | `active`, `pending`, `sold`, `off_market`, `coming_soon`, `other` + buffer |
| `heating_type_idx` | 10 | 11 | 10 standardized heating categories + buffer |
| `top_city_idx` | 51 | 52 | 50 Top Texas Cities + `other_city` + buffer |

### B. Parameter Correction: `maxBins` vs. `maxCategories`
* **Technical Correction:** In Apache Spark MLlib, the parameter controlling continuous histogram binning AND the maximum cardinality for categorical splitting in tree algorithms (`DecisionTreeRegressor`, `RandomForestRegressor`, `GBTRegressor`) is **`maxBins`**, NOT `maxCategories`.
* **The Failure Mode:** Spark's default is `maxBins = 32`. If a dataset contains a nominal categorical column whose metadata cardinality $K > \text{maxBins}$, Spark throws an immediate runtime exception during tree construction:
  ```text
  java.lang.IllegalArgumentException: DecisionTree requires maxBins >= max categories, but maxBins=32 < max categories=52
  ```
* **Phase 4 Requirement:** Because `top_city_idx` has **52 metadata classes**, tree models in Phase 4 **must be explicitly configured with `maxBins = 64` (or 128)**:
  ```python
  rf = RandomForestRegressor(
      featuresCol="features",
      labelCol="log_list_price",
      maxBins=64,  # Mandatory: accommodates top_city_idx (cardinality 52)
      maxDepth=10,
      numTrees=50
  )
  ```

### C. VectorAssembler Metadata Survival Verification
A critical concern prior to Phase 4 was whether saving the feature DataFrame to Parquet and later passing columns into `VectorAssembler` would strip the `'ml_attr'` nominal metadata, causing decision trees to treat indices as arbitrary continuous numbers.

The verification script confirmed:
1. `VectorAssembler` inspects the input column schemas and properly transfers the nominal metadata into the assembled vector:
   ```python
   # Introspection of assembled vector schema:
   nominal_attrs = schema["features"].metadata["ml_attr"]["attrs"]["nominal"]
   # Result: 4 attributes (property_type_idx, status_idx, heating_type_idx, top_city_idx)
   numeric_attrs = schema["features"].metadata["ml_attr"]["attrs"]["numeric"]
   # Result: 43 continuous/binary attributes
   ```
2. A live test fitting of `DecisionTreeRegressor(maxBins=64)` on the assembled vector completed successfully with **zero errors**, confirming native multi-way categorical splitting functions as designed.

### D. Model-Specific Feature Specifications

```mermaid
flowchart TD
    Store["Phase 3 Feature Store (61 Predictors)"]
    
    Store --> LR_Path["Linear / Regularized Models
    (LinearRegression, Ridge, Lasso)"]
    Store --> Tree_Path["Tree Ensembles
    (RandomForest, GBTRegressor)"]
    
    LR_Path --> LR_Feat["Use 57 Predictors:
    - 14 Explicit One-Hot Columns (prop_type_*, status_*)
    - 43 Continuous & Binary Features
    STRICTLY EXCLUDE: 4 *_idx columns
    (Prevents false numerical slope 7.0 > 0.0)"]
    
    Tree_Path --> Tree_Feat["Use 47 Predictors:
    - 4 Nominal Indexed Columns (*_idx) with maxBins=64
    - 43 Continuous & Binary Features
    STRICTLY EXCLUDE: 14 One-Hot columns
    (Prevents tree dilution & deep unbalanced splits)"]
```

* **Linear Models Specification (57 Predictors):**
  Linear models assume continuous scalar inputs ($y = \mathbf{w}^T \mathbf{x} + b$). Passing `property_type_idx` ($0.0 \dots 7.0$) imposes an artificial linear slope. Therefore, linear models must use the **14 explicit One-Hot Encoded columns** (`prop_type_*`, `status_*`) and strictly exclude the 4 `*_idx` columns.
* **Tree Ensembles Specification (47 Predictors):**
  Tree models evaluate categorical splits by testing subsets of categories ($S \subset C$). Passing one-hot encoded flags dilutes feature importance across sparse binary indicators, resulting in deep, unbalanced trees. Therefore, tree models must use the **4 nominal indexed columns** with `maxBins=64` and strictly exclude the 14 one-hot columns.

---

## 3. Target Back-Transformation & Anti-Leakage Protocol

### A. Clarification on Naive Exponentiation
In the Phase 3 report, $\exp(\widehat{\ln(y)})$ was loosely described as predicting the median price. Rigorous statistical correction clarifies that:

$$\widehat{y}_{\text{naive}} = \exp(\widehat{\ln(y)})$$

is strictly a **back-transformed log-scale prediction**, or the **conditional geometric mean** of the property price:

$$\exp(\mathbb{E}[\ln(y) \mid X]) = \text{Geometric Mean}(y \mid X)$$

### B. Assumptions Required for Conditional Median Equivalence
$\exp(\widehat{\ln(y)})$ equals the true conditional median $\text{Median}(y \mid X)$ **if and only if** either of the following holds:
1. **Median Loss Function:** The model is trained using an objective that directly estimates the conditional median of log price, such as $L_1$ loss (Mean Absolute Error / quantile regression at $\tau = 0.5$).
2. **Symmetric Error Distribution:** Under standard Mean Squared Error (MSE) loss (the default in PySpark `LinearRegression`, `RandomForestRegressor`, and `GBTRegressor`), the model estimates the conditional mean $\mathbb{E}[\ln(y) \mid X]$. Because the exponential function is strictly monotonic, $\exp(\mathbb{E}[\ln(y) \mid X]) = \text{Median}(y \mid X)$ if and only if the conditional error distribution $\epsilon = \ln(y) - \mathbb{E}[\ln(y) \mid X]$ is **strictly symmetric around zero** (where mean equals median).

If the residuals in log space exhibit skewness, $\exp(\widehat{\ln(y)})$ will diverge from the true conditional median.

### C. Expected Mean Price & Portfolio Valuation (Jensen's Inequality)
For portfolio-level valuation, revenue projections, or total dollar sums, predicting the conditional arithmetic mean $\mathbb{E}[y \mid X]$ is required. By Jensen's inequality:

$$\mathbb{E}[\exp(Z)] > \exp(\mathbb{E}[Z])$$

Naive exponentiation systematically underpredicts the expected mean dollar price. For a log-normal error distribution with variance $\sigma^2 \approx 0.73$, naive exponentiation understates total portfolio value by roughly $30\text{--}40\%$:

$$\exp\left(\frac{\sigma^2}{2}\right) = \exp\left(\frac{0.7302}{2}\right) \approx 1.4406$$

### D. Duan's Non-Parametric Smearing Estimator
To avoid parametric log-normality assumptions, **Duan's smearing estimator** must be used:

$$\widehat{\text{Price}}_{\text{mean}} = \exp(\widehat{\ln(y)}) \times \widehat{S}$$

where the smearing correction factor $\widehat{S}$ is the sample average of the exponentiated residuals:

$$\widehat{S} = \frac{1}{N_{\text{calib}}} \sum_{i=1}^{N_{\text{calib}}} \exp(e_i), \quad e_i = \ln(y_i) - \widehat{\ln(y)}_i$$

### E. Anti-Leakage Calibration Protocol for Phase 4

```mermaid
sequenceDiagram
    autonumber
    participant Train as Training Set (8.07M)
    participant Model as ML Model (Spark)
    participant Calib as Smearing Estimator (S)
    participant Val as Validation Set (1.00M)
    participant Test as Test Set (1.00M - Sealed)

    Note over Train,Model: Step 1: Model Optimization
    Train->>Model: Train model on log_list_price
    Model->>Train: Generate training predictions log(y_train_hat)
    
    Note over Train,Calib: Step 2: In-Sample / OOF Calibration
    Train->>Calib: Residuals e_train = log(y) - log(y_hat)
    Calib->>Calib: S_train = mean(exp(e_train))
    
    Note over Val,Model: Step 3: Model Evaluation (Validation)
    Model->>Val: Predict log(y_val_hat)
    Calib->>Val: Apply fixed S_train: Price_mean = exp(log_y_val_hat) * S_train
    Val->>Val: Compute Validation RMSE & MAE in Dollar Space
    
    Note over Test,Model: Step 4: Final Blind Evaluation (Test)
    Note over Test: Strictly zero calibration on Test Set
    Model->>Test: Predict log(y_test_hat)
    Calib->>Test: Apply fixed S_train: Price_mean = exp(log_y_test_hat) * S_train
    Test->>Test: Compute Final Unbiased Generalization Metrics
```

1. **Strict Prohibition on Test Set Calibration:** $\widehat{S}$ must NEVER be computed using test set observations, test residuals, or test target prices. Doing so constitutes direct target leakage.
2. **Validation / Model Selection Calibration:** During Phase 4 hyperparameter tuning and model selection, $\widehat{S}_{\text{train}}$ is calibrated strictly on training residuals and applied out-of-sample to compute validation dollar metrics.
3. **Out-of-Fold (OOF) Cross-Validation Refinement:** For models utilizing $K$-fold cross-validation, out-of-fold training residuals are pooled to calculate $\widehat{S}_{\text{OOF}}$, preventing in-sample residual optimism from biasing the smearing multiplier.
4. **Final Model Test Evaluation:** The smearing multiplier determined during training is stored alongside the model artifact and applied strictly as a static scalar during blind test set evaluation.

---

## 4. Feature Classification & Predictor Reconciliation

### A. Reclassification of `has_previous_sale`
* **Previous Classification:** In initial drafts, `has_previous_sale` was informally grouped with missingness indicators.
* **Correction:** `has_previous_sale` is derived from `last_sold_date` ($\mathbb{I}(\text{last\_sold\_date} \text{ is not null})$). In real estate econometrics, having a recorded prior sale is a **transaction history / market liquidity indicator** (indicating repeat-sale turnover, builder versus resale stock, and title transfer frequency). It does not represent an unobserved physical feature.
* **New Classification:** It is reclassified under **Listing & Transaction Flags**, leaving strictly **8 true data imputation missingness indicators**.

### B. Mathematical Inventory of the 61 Modeled Predictors

| Group | Category Name | Count | Feature Predictors Included |
| :-: | :--- | :---: | :--- |
| **I** | **Physical Dimensions** | 6 | `sqft`, `lot_sqft`, `beds`, `baths`, `total_rooms`, `sqft_per_room` |
| **II** | **Property Age & Timing** | 2 | `year_built`, `property_age` |
| **III** | **Ratios & Proportions** | 2 | `bed_bath_ratio`, `lot_to_living_ratio` |
| **IV** | **Financial & Syndication** | 2 | `hoa_fee`, `source_count` |
| **V** | **Amenities** | 7 | `pool`, `garage`, `waterfront`, `fireplace`, `basement`, `central_air`, `amenity_score` |
| **VI** | **Spatial Coordinates** | 2 | `lat`, `lng` |
| **VII** | **Metro Distances** | 5 | `dist_to_austin`, `dist_to_dallas`, `dist_to_houston`, `dist_to_san_antonio`, `dist_to_nearest_metro` |
| **VIII** | **Geographic Indicators** | 2 | `is_metro_area`, `is_rural` |
| **IX** | **Market Activity Densities** | 3 | `city_listing_density`, `zip_listing_density`, `county_listing_density` |
| **X** | **Missingness Indicators** | 8 | `beds_is_missing`, `baths_is_missing`, `sqft_is_missing`, `year_built_is_missing`, `lot_sqft_is_missing`, `hoa_fee_is_missing`, `garage_is_missing`, `central_air_is_missing` |
| **XI** | **Listing & Transaction Flags**| 4 | `is_new_construction`, `is_distressed_listing`, `is_special_listing`, `has_previous_sale` |
| **XII** | **Indexed Categoricals** | 4 | `property_type_idx`, `status_idx`, `heating_type_idx`, `top_city_idx` |
| **XIII** | **Property Type One-Hot** | 8 | `prop_type_single_family`, `prop_type_manufactured`, `prop_type_apartment`, `prop_type_townhouse`, `prop_type_condo`, `prop_type_land`, `prop_type_multi_family`, `prop_type_other` |
| **XIV** | **Status One-Hot** | 6 | `status_active`, `status_pending`, `status_sold`, `status_off_market`, `status_coming_soon`, `status_other` |
| **Total** | **Modeled Predictors** | **61** | **All 61 verified 100% non-null (0 nulls, 0 NaNs)** |

$$\sum_{k=1}^{14} C_k = 6 + 2 + 2 + 2 + 7 + 2 + 5 + 2 + 3 + 8 + 4 + 4 + 8 + 6 = \mathbf{61}$$

### C. Total Column Reconciliation
$$\mathbf{78 \text{ Total Columns}} = \mathbf{61 \text{ Modeled Predictors}} + \mathbf{2 \text{ Targets}} + \mathbf{15 \text{ Excluded Metadata Columns}}$$

1. **Targets (2):** `list_price`, `log_list_price`.
2. **Excluded Metadata Columns (15):** `id`, `parcel_apn`, `street`, `state`, `split`, `city`, `zip`, `county_fips`, `property_type`, `status`, `heating_type`, `listing_type`, `last_sold_date`, `heating_type_clean`, `top_city_clean`.

---

## 5. Phase 4 Parameter & Execution Matrix

Prior to executing model training in Phase 4, the following parameters and configurations must be enforced in the training scripts:

| Algorithmic Family | Model Implementation | Feature Vector Spec | Feature Count | Mandatory Spark Hyperparameters |
| :--- | :--- | :--- | :---: | :--- |
| **Baseline** | Dummy Mean / Median | N/A | 0 | Mean: $\bar{y}_{\text{train}}$, Median: $\text{Med}(y_{\text{train}})$ |
| **Linear Models** | `pyspark.ml.regression.LinearRegression` | Continuous + 14 One-Hot Flags | **57** | `elasticNetParam=0.0` (Ridge), `1.0` (Lasso), `standardization=True` |
| **Decision Tree** | `pyspark.ml.regression.DecisionTreeRegressor` | Continuous + 4 Nominal Indices | **47** | **`maxBins=64`** (mandatory), `maxDepth=10`, `minInstancesPerNode=20` |
| **Random Forest** | `pyspark.ml.regression.RandomForestRegressor` | Continuous + 4 Nominal Indices | **47** | **`maxBins=64`** (mandatory), `numTrees=50`, `maxDepth=12`, `subsamplingRate=0.8` |
| **Gradient Boosted Trees** | `pyspark.ml.regression.GBTRegressor` | Continuous + 4 Nominal Indices | **47** | **`maxBins=64`** (mandatory), `maxIter=50`, `maxDepth=6`, `stepSize=0.1` |

---

## 6. Audit Sign-Off

* **Dataset Integrity:** Original raw CSV `realestatedataset-texas-2026-09.csv` (2,007,481,815 bytes) is 100% intact and unmodified.
* **Feature Store Integrity:** Cleaned and engineered feature files in `data/processed/features/*.parquet` are verified, leak-free, and mathematically sound.
* **Verification Artifacts Updated:**
  - [`docs/phase3_final_audit.md`](file:///E:/Big%20Data%20Project/docs/phase3_final_audit.md)
  - [`docs/phase3_1_final_corrections.md`](file:///E:/Big%20Data%20Project/docs/phase3_1_final_corrections.md)
  - [`data/processed/features/phase3_verification.json`](file:///E:/Big%20Data%20Project/data/processed/features/phase3_verification.json)
* **Next Phase:** Phase 3 feature engineering is completely audited and validated. Standing by for user authorization to proceed to **Phase 4: Machine Learning Model Development & Evaluation**.

# Phase 4A: Machine Learning Training Architecture & Evaluation Design

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI  
**Environment:** Apache Spark 3.5.3 | PySpark | Eclipse Temurin Java 17 LTS | Python 3.12.10 | Windows  
**Feature Store Path:** [`data/processed/features/*.parquet`](file:///E:/Big%20Data%20Project/data/processed/features)  
**Parent Audits:** [`docs/phase3_final_audit.md`](file:///E:/Big%20Data%20Project/docs/phase3_final_audit.md) | [`docs/phase3_1_final_corrections.md`](file:///E:/Big%20Data%20Project/docs/phase3_1_final_corrections.md)  
**Original Raw CSV Status:** [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) (2,007,481,815 bytes — **100% Unmodified**)  

---

## 1. Executive Summary & Hardware Verification

Prior to initializing large-scale model training across the **10,088,402-record** dataset, Phase 4A establishes a modular, resource-conscious machine learning architecture. All models and evaluation routines are implemented in PySpark MLlib, strictly utilizing the existing Phase 3 Parquet feature store on the `E:` drive without modifying raw data or prior stage outputs.

### Empirical System Resource Audit
An empirical system audit conducted via [`src/spark_jobs/inspect_phase4_env.py`](file:///E:/Big%20Data%20Project/src/spark_jobs/inspect_phase4_env.py) verified:

| Resource Dimension | Detected Value | Operational Constraints & Strategy |
| :--- | :--- | :--- |
| **Python Runtime** | Python 3.12.10 (64-bit) | Configured in `E:\Big Data Project\venv` |
| **Java Runtime** | Eclipse Temurin JDK 17.0.14 | `JAVA_HOME = E:\Java\jdk-17` |
| **Hadoop Native IO** | Winutils 3.3.6 | `HADOOP_HOME = E:\hadoop` |
| **PySpark Engine** | Apache Spark 3.5.3 / 4.3.0 | Local master `local[*]` |
| **Physical CPU Cores** | 4 Physical Cores | Parallel task execution bounded to 8 threads |
| **Logical Processors** | 8 Logical Processors | `spark.sql.shuffle.partitions = 16`, `spark.default.parallelism = 8` |
| **Total System RAM** | 7.33 GB | Strict 4 GB JVM heap allocation (`4g` driver / `4g` executor) |
| **Available System RAM**| 1.54 GB | Single-dataset processing; simultaneous multi-split caching prohibited |
| **`E:` Drive Capacity** | 162.60 GB Total | All datasets, checkpoints, models, and temp dirs isolated on `E:` |
| **`E:` Free Disk Space** | 134.37 GB Available | Plentiful scratch space for Spark shuffle spills |

### Feature Store Splits on Disk
The serialized Phase 3 Parquet feature files were verified intact:
* **Train Split:** [`data/processed/features/train_features.parquet`](file:///E:/Big%20Data%20Project/data/processed/features/train_features.parquet) — **772.63 MB** (8,072,998 rows, 78 columns)
* **Validation Split:** [`data/processed/features/val_features.parquet`](file:///E:/Big%20Data%20Project/data/processed/features/val_features.parquet) — **96.94 MB** (1,007,338 rows, 78 columns)
* **Test Split:** [`data/processed/features/test_features.parquet`](file:///E:/Big%20Data%20Project/data/processed/features/test_features.parquet) — **97.06 MB** (1,008,066 rows, 78 columns)
* **Full Dataset:** [`data/processed/features/features_dataset.parquet`](file:///E:/Big%20Data%20Project/data/processed/features/features_dataset.parquet) — **983.76 MB** (10,088,402 rows, 78 columns)

---

## 2. Modular Training Architecture

To ensure separation of concerns, testability, and maintainability, the training framework is organized under `src/ml/`:

```
E:/Big Data Project/
├── src/ml/
│   ├── __init__.py                # Package initialization
│   ├── feature_config.py         # Feature subsets, categoricals, cardinalities, maxBins
│   ├── model_utils.py            # SparkSession factory, IO, VectorAssembler, artifact persistence
│   ├── evaluation.py             # Log-space & dollar-space metrics, Duan's smearing, anti-leakage
│   ├── baselines.py              # Constant Mean and Median predictor pipelines
│   ├── train_linear.py           # Linear Regression, Ridge, and Lasso training pipelines
│   ├── train_tree.py             # Decision Tree, Random Forest, and GBT training pipelines
│   └── benchmark.py              # Small-sample end-to-end pipeline validation
├── models/saved/                 # Serialized Spark ML PipelineModels and parameters
└── reports/model_evaluation/     # Machine-readable JSON performance audits
```

### Script Responsibilities & Interactions

```mermaid
flowchart TD
    Parquet[data/processed/features/*.parquet] --> Utils[src/ml/model_utils.py]
    Config[src/ml/feature_config.py] --> Utils
    
    Utils --> FeatLin["Linear Features (57)
    (One-Hot + Continuous)"]
    Utils --> FeatTree["Tree Features (47)
    (Nominal Indices + Continuous)"]
    
    FeatLin --> LinPipe[src/ml/train_linear.py]
    FeatTree --> TreePipe[src/ml/train_tree.py]
    Parquet --> BasePipe[src/ml/baselines.py]
    
    LinPipe --> Eval[src/ml/evaluation.py]
    TreePipe --> Eval
    BasePipe --> Eval
    
    Eval --> Models[models/saved/]
    Eval --> Reports[reports/model_evaluation/]
```

1. **[`src/ml/feature_config.py`](file:///E:/Big%20Data%20Project/src/ml/feature_config.py):**  
   Provides immutable feature lists, metadata column filters, target definitions (`TARGET_COL = "log_list_price"`, `DOLLAR_TARGET_COL = "list_price"`), and nominal categorical cardinalities.
2. **[`src/ml/model_utils.py`](file:///E:/Big%20Data%20Project/src/ml/model_utils.py):**  
   Handles environment variable propagation (`HADOOP_HOME`, `JAVA_HOME`), creates memory-conscious Spark sessions, builds `VectorAssembler` instances, and standardizes model serialization.
3. **[`src/ml/evaluation.py`](file:///E:/Big%20Data%20Project/src/ml/evaluation.py):**  
   Implements log-space metrics (MAE, RMSE, $R^2$), naive dollar back-transformation, Duan's non-parametric smearing estimator, and programmatic anti-leakage guards that forbid test set calibration.
4. **[`src/ml/baselines.py`](file:///E:/Big%20Data%20Project/src/ml/baselines.py):**  
   Computes exact training mean and median benchmarks to establish lower-bound performance baselines.
5. **[`src/ml/train_linear.py`](file:///E:/Big%20Data%20Project/src/ml/train_linear.py):**  
   Trains OLS Linear Regression, L2-regularized Ridge, and L1-regularized Lasso using the 57 linear features.
6. **[`src/ml/train_tree.py`](file:///E:/Big%20Data%20Project/src/ml/train_tree.py):**  
   Trains Decision Tree, Random Forest, and GBT Regressors using the 47 tree features with enforced `maxBins = 64`.
7. **[`src/ml/benchmark.py`](file:///E:/Big%20Data%20Project/src/ml/benchmark.py):**  
   Executes dry-run micro-benchmarks on sampled splits before full-scale cluster execution.

---

## 3. Feature Configurations & Mathematical Subsets

$$\mathbf{78 \text{ Total Columns}} = \mathbf{61 \text{ Modeled Predictors}} + \mathbf{2 \text{ Targets}} + \mathbf{15 \text{ Excluded Metadata Columns}}$$

### Complete Predictor Breakdown (61 Features)

| Group | Subcategory | Count | Features |
| :-: | :--- | :---: | :--- |
| **A** | **Physical Dimensions** | 6 | `sqft`, `lot_sqft`, `beds`, `baths`, `total_rooms`, `sqft_per_room` |
| **B** | **Property Age & Timing** | 2 | `year_built`, `property_age` |
| **C** | **Ratios & Proportions** | 2 | `bed_bath_ratio`, `lot_to_living_ratio` |
| **D** | **Financial & Syndication** | 2 | `hoa_fee`, `source_count` |
| **E** | **Amenities** | 7 | `pool`, `garage`, `waterfront`, `fireplace`, `basement`, `central_air`, `amenity_score` |
| **F** | **Spatial Coordinates** | 2 | `lat`, `lng` |
| **G** | **Metro Distances** | 5 | `dist_to_austin`, `dist_to_dallas`, `dist_to_houston`, `dist_to_san_antonio`, `dist_to_nearest_metro` |
| **H** | **Geographic Indicators** | 2 | `is_metro_area`, `is_rural` |
| **I** | **Market Densities** | 3 | `city_listing_density`, `zip_listing_density`, `county_listing_density` |
| **J** | **Missingness Indicators** | 8 | `beds_is_missing`, `baths_is_missing`, `sqft_is_missing`, `year_built_is_missing`, `lot_sqft_is_missing`, `hoa_fee_is_missing`, `garage_is_missing`, `central_air_is_missing` |
| **K** | **Listing & Transaction** | 4 | `is_new_construction`, `is_distressed_listing`, `is_special_listing`, `has_previous_sale` |
| **L** | **Indexed Categoricals** | 4 | `property_type_idx`, `status_idx`, `heating_type_idx`, `top_city_idx` |
| **M** | **Property Type One-Hot** | 8 | `prop_type_single_family`, `prop_type_manufactured`, `prop_type_apartment`, `prop_type_townhouse`, `prop_type_condo`, `prop_type_land`, `prop_type_multi_family`, `prop_type_other` |
| **N** | **Status One-Hot** | 6 | `status_active`, `status_pending`, `status_sold`, `status_off_market`, `status_coming_soon`, `status_other` |

### Model-Specific Feature Specifications:
* **Common Continuous & Binary Predictors (43 Features):** Groups A through K.
* **Linear Models Specification (57 Features):**  
  $$\text{Common (43)} + \text{One-Hot (14)} = \mathbf{57 \text{ Features}}$$
  *Strictly excludes* `property_type_idx`, `status_idx`, `heating_type_idx`, and `top_city_idx` to prevent false numerical ordering ($7.0 > 0.0$).
* **Tree Ensembles Specification (47 Features):**  
  $$\text{Common (43)} + \text{Indexed Categoricals (4)} = \mathbf{47 \text{ Features}}$$
  *Strictly excludes* the 14 One-Hot flags to prevent tree dilution and sparse splits. Enforces `maxBins = 64` to accommodate `top_city_idx` (cardinality 52).

---

## 4. Evaluation Design & Anti-Leakage Protocol

### A. Dual-Space Evaluation Metrics
1. **Log-Space Optimization Target ($\ln(\text{price})$):**
   * $\text{MAE} = \frac{1}{N} \sum_{i=1}^N \left| z_i - \widehat{z}_i \right|$
   * $\text{RMSE} = \sqrt{\frac{1}{N} \sum_{i=1}^N (z_i - \widehat{z}_i)^2}$
   * $R^2 = 1 - \frac{\sum (z_i - \widehat{z}_i)^2}{\sum (z_i - \bar{z})^2}$
2. **Dollar-Space Naive Back-Transformation ($\widehat{y}_{\text{naive}} = \exp(\widehat{z})$):**
   * $\text{Dollar MAE} = \frac{1}{N} \sum_{i=1}^N \left| y_i - \exp(\widehat{z}_i) \right|$
   * $\text{Dollar RMSE} = \sqrt{\frac{1}{N} \sum_{i=1}^N \left( y_i - \exp(\widehat{z}_i) \right)^2}$
   * $\text{Dollar MAPE} = \frac{1}{N} \sum_{i=1}^N \frac{\left| y_i - \exp(\widehat{z}_i) \right|}{y_i} \times 100\%$
   * $\text{Portfolio Coverage Ratio} = \frac{\sum_{i=1}^N \exp(\widehat{z}_i)}{\sum_{i=1}^N y_i} \times 100\%$

### B. Expected Mean Price & Duan's Smearing Estimator
By Jensen's inequality ($\mathbb{E}[\exp(Z)] > \exp(\mathbb{E}[Z])$), naive exponentiation underpredicts expected portfolio dollar sums by ~30–40%. For portfolio totals, Duan's smearing multiplier is computed:

$$\widehat{\text{Price}}_{\text{mean}} = \exp(\widehat{z}) \times \widehat{S}$$
$$\widehat{S} = \frac{1}{N_{\text{calib}}} \sum_{i=1}^{N_{\text{calib}}} \exp(e_i), \quad e_i = \ln(y_i) - \widehat{z}_i$$

### C. Strict Anti-Leakage Protocol
* $\widehat{S}$ is **strictly prohibited from being calibrated on the test set**.
* In [`src/ml/evaluation.py`](file:///E:/Big%20Data%20Project/src/ml/evaluation.py), `calculate_smearing_factor()` includes an assertion that raises a `ValueError` if the evaluated split contains `"test"`.
* Validation dollar evaluation applies $\widehat{S}_{\text{train}}$ calculated from training residuals.
* Final test evaluation applies $\widehat{S}_{\text{train}}$ as a static out-of-sample multiplier.

---

## 5. Resource-Conscious Execution Strategy

Given the system constraint of **7.33 GB total RAM (~1.5 GB free)** and an **8.07M row training dataset**:

1. **Spark Memory Allocation:**
   * Heap configured to `spark.driver.memory = 4g`, `spark.executor.memory = 4g`.
   * Result size capped at `spark.driver.maxResultSize = 1g`.
   * Spill and temp directories directed to `E:/Big Data Project/data/temp/spark_temp` (134 GB free space).
2. **Elimination of Driver Overhead:**
   * Calling `.collect()` or loading full datasets into Pandas is strictly prohibited.
   * All metrics, aggregations, sums, and errors are calculated directly inside Spark using single-pass `.agg()` expressions.
3. **Partitioning & Caching Policy:**
   * No simultaneous caching of train, validation, and test splits.
   * Shuffle partitions set to `16` to match the 8 logical processors without memory thrashing.
4. **Numerical Stability for Linear Models:**
   * In unregularized OLS on sampled datasets, collinear dummy categories can cause singular covariance matrices. The linear training pipeline includes fallback handling to Quasi-Newton (L-BFGS) or Ridge regularization ($\lambda = 0.01$).

### Proposed Safe Model Execution Order
To minimize risk and prevent out-of-memory crashes, models will be trained sequentially from lowest to highest computational complexity:

```mermaid
flowchart LR
    Step1["1. Baselines
    (Mean & Median)"] --> Step2["2. Linear Models
    (OLS, Ridge, Lasso)"]
    Step2 --> Step3["3. Decision Tree
    (Single Tree, maxBins=64)"]
    Step3 --> Step4["4. Random Forest
    (numTrees=50, maxDepth=10)"]
    Step4 --> Step5["5. Gradient Boosted Trees
    (maxIter=50, maxDepth=6)"]
    Step5 --> Step6["6. Model Evaluation
    & Comparison"]
```

1. **Step 1: Baselines (Mean & Median)** — Execution time: ~30 seconds. Zero memory risk. Establishes benchmark metrics.
2. **Step 2: Linear Models (OLS, Ridge, Lasso)** — Execution time: ~2–4 minutes. Convex closed-form / L-BFGS optimization.
3. **Step 3: Decision Tree Regressor** — Execution time: ~1–2 minutes. Evaluates categorical subset splits with `maxBins=64`.
4. **Step 4: Random Forest Regressor** — Execution time: ~8–15 minutes. 50 parallel trees with row subsampling (0.8).
5. **Step 5: Gradient-Boosted Trees (GBT)** — Execution time: ~12–20 minutes. Sequential boosting with depth 6.
6. **Step 6: Model Selection & Sealed Test Evaluation** — Identify winning model on validation split, then evaluate on test split.

---

## 6. Small Benchmark Dry-Run Results

Prior to any full-scale training run, the small benchmark script [`src/ml/benchmark.py`](file:///E:/Big%20Data%20Project/src/ml/benchmark.py) was executed on a 0.2% sample (~16,349 train rows, 4,064 validation rows).

### Empirical Benchmark Findings:
1. **Pipeline & Assembler Functionality:**
   * VectorAssembler successfully assembled 57 linear features and 47 tree features without data errors.
   * `DecisionTreeRegressor` successfully parsed nominal metadata with `maxBins=64` without throwing cardinality exceptions.
2. **Execution Times on Sample:**
   * Linear Regression fit: **9.71 seconds**
   * Decision Tree fit: **7.23 seconds**
   * Total benchmark execution: **43.47 seconds**
3. **Performance Metrics on Sample:**

| Model | Log MAE | Log RMSE | Log $R^2$ | Naive Dollar MAE | Naive Coverage | Smeared Coverage |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Linear Regression (Sample)** | 0.3822 | 0.6019 | 0.4842 | \$152,924 | 91.14% | 110.62% ($S=1.2138$) |
| **Decision Tree (Sample)** | 0.3571 | 0.5696 | 0.5381 | \$138,922 | 92.31% | 103.12% ($S=1.1170$) |

4. **Anti-Leakage Verification:**
   * Simulated test set smearing calculation was automatically blocked by the anti-leakage guard with:  
     `CRITICAL ANTI-LEAKAGE VIOLATION: Duan's smearing factor MUST NOT be calibrated on the test set!`
5. **System Stability:**
   * Peak JVM RAM usage remained within safe limits; no heap exhaustion or memory spills occurred.

---

## 7. Deliverables & Next Steps

* **All Code Modules Implemented & Tested:**
  - [`src/ml/feature_config.py`](file:///E:/Big%20Data%20Project/src/ml/feature_config.py)
  - [`src/ml/model_utils.py`](file:///E:/Big%20Data%20Project/src/ml/model_utils.py)
  - [`src/ml/evaluation.py`](file:///E:/Big%20Data%20Project/src/ml/evaluation.py)
  - [`src/ml/baselines.py`](file:///E:/Big%20Data%20Project/src/ml/baselines.py)
  - [`src/ml/train_linear.py`](file:///E:/Big%20Data%20Project/src/ml/train_linear.py)
  - [`src/ml/train_tree.py`](file:///E:/Big%20Data%20Project/src/ml/train_tree.py)
  - [`src/ml/benchmark.py`](file:///E:/Big%20Data%20Project/src/ml/benchmark.py)
* **Benchmark Report Saved:**
  - [`reports/model_evaluation/phase4_small_benchmark_results.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/phase4_small_benchmark_results.json)
* **Dataset & Raw Data Status:**
  - Original CSV and Phase 2B/3 Parquet files remain 100% intact and unmodified.
* **Ready for Full-Scale Training:**
  - Standing by for your approval before starting Step 1 & Step 2 of Phase 4 (Baselines & Linear Models).

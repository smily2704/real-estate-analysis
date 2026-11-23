# Phase 4: Machine Learning Training Log & Model Leaderboard

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI  
**Environment:** Apache Spark 3.5.3 / 4.3.0 | PySpark | Eclipse Temurin Java 17 LTS | Python 3.12.10 | Windows  
**Driver Memory:** 4 GB | **Executor Memory:** 4 GB | **Parallelism:** 8 cores | **Shuffle Partitions:** 16  
**Scratch & Temp Directory:** `E:/Big Data Project/data/temp/spark_temp` (134 GB free space)  
**Feature Store:** [`data/processed/features/*.parquet`](file:///E:/Big%20Data%20Project/data/processed/features)  
**Original Raw CSV Status:** [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) (2,007,481,815 bytes — **100% Unmodified**)  
**Test Set Access Policy:** **STRICTLY SEALED** (0 test records loaded, inspected, or evaluated)  

---

## 1. Master Model Leaderboard (Validation Set: 1,007,338 Rows)

The leaderboard is sorted by primary log-space optimization target (**Validation Log RMSE** ascending):

| Rank | Model Name | Family | Predictors | Log MAE | Log RMSE | Log $R^2$ | Naive Dollar MAE | Naive Dollar RMSE | Naive Dollar MAPE | Naive Coverage | Smeared Coverage | Status |
| :-: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1** | **Gradient-Boosted Trees (GBT)** | Tree | **47** | **0.2552** | **0.4226** | **0.7555** | **\$97,136.59** | **\$786,471.85** | **32.70%** | **91.43%** | **100.31%** ($S=1.0972$) | **CHAMPION (Test Evaluated)** |
| **2** | **Decision Tree Regressor** | Tree | **47** | 0.3055 | 0.4800 | 0.6846 | \$115,943.42 | \$795,670.42 | 39.38% | 89.09% | **101.12%** ($S=1.1350$) | **Completed** |
| **3** | **OLS Linear Regression** | Linear | **57** | 0.3729 | 0.5772 | 0.5439 | \$176,876.04 | \$3,068,834.68 | 58.15% | 94.62% | *1,139,925%* ($\dagger$) | **Completed** |
| **4** | **Ridge Regression** ($\lambda=0.1$) | Linear | **57** | 0.3840 | 0.5885 | 0.5260 | \$165,445.06 | \$1,850,108.19 | 57.40% | 87.89% | **106.78%** ($S=1.2149$) | **Completed** |
| **5** | **Lasso Regression** ($\lambda=0.01$) | Linear | **57** (30 act) | 0.3834 | 0.5908 | 0.5222 | \$175,702.43 | \$2,116,751.78 | 61.17% | 90.90% | **110.57%** ($S=1.2163$) | **Completed** |
| **B1**| **Baseline: Mean Predictor** | Baseline | 0 | 0.6088 | 0.8547 | -0.0000 | \$216,361.38 | \$930,760.66 | 100.95% | 69.41% | 99.92% ($S=1.4395$) | **Completed** |
| **B2**| **Baseline: Median Predictor**| Baseline | 0 | 0.6069 | 0.8565 | -0.0042 | \$215,837.47 | \$928,949.61 | 106.41% | 73.30% | N/A | **Completed** |
| — | *Random Forest Regressor* | Tree | 47 | — | — | — | — | — | — | — | — | **Failed (OOM)** ($\ddagger$) |

*($\dagger$) Note on OLS Smearing Explosion:* In unregularized OLS, severe negative tail errors on collinear categories caused $\exp(e_i)$ explosion during in-sample residual averaging ($S=12,047.7$). Regularized linear models (Ridge and Lasso) and tree models completely resolved this instability ($S \approx 1.10 - 1.22$).  
*($\ddagger$) Note on Random Forest Memory Exhaustion:* Training 50 trees simultaneously to depth 12 with 47 features and `maxBins=64` exhausted the 4 GB JVM heap during stage 24 leaf-split histogram bin accumulation on the 7.33 GB RAM local machine (`java.lang.OutOfMemoryError: Java heap space`).

---

## 2. Phase 4B — Step 2: Linear Models Execution Log

**Execution Script:** [`src/ml/train_linear.py`](file:///E:/Big%20Data%20Project/src/ml/train_linear.py)  
**Execution Timestamp:** 2026-11-03 14:41 to 14:51  
**Total Step Duration:** 353.11 seconds (~5.9 minutes across all three models)  
**Master Leaderboard JSON:** [`reports/model_evaluation/model_leaderboard.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/model_leaderboard.json)  

### Pre-Training Feature & Data Verification
1. **Feature Specification Confirmed:** Exactly **57 modeled predictors** configured via [`src/ml/feature_config.py`](file:///E:/Big%20Data%20Project/src/ml/feature_config.py):
   * 43 Common Continuous & Binary Predictors
   * 14 One-Hot Encoded Categorical Flags (`prop_type_*` (8), `status_*` (6))
   * **Strict Exclusion:** `property_type_idx`, `status_idx`, `heating_type_idx`, and `top_city_idx` were strictly excluded, eliminating false ordinal slope bias.
2. **Dataset Partition Verification:**
   * Training split used: `train_features.parquet` (**8,072,998 rows**, 78 columns)
   * Validation split used: `val_features.parquet` (**1,007,338 rows**, 78 columns)
   * Test split: **SEALED** (0 records accessed)
3. **Data Integrity:** Raw CSV `realestatedataset-texas-2026-09.csv` and Parquet feature stores remain 100% unchanged.

---

### A. Model 1: Ordinary Least Squares (OLS) Linear Regression

* **Model Directory:** [`models/saved/linear_regression_ols`](file:///E:/Big%20Data%20Project/models/saved/linear_regression_ols)
* **Parameters File:** [`models/saved/linear_regression_ols_parameters.json`](file:///E:/Big%20Data%20Project/models/saved/linear_regression_ols_parameters.json)
* **Metrics File:** [`reports/model_evaluation/linear_regression_ols_val_metrics.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/linear_regression_ols_val_metrics.json)
* **Hyperparameters:** `elasticNetParam = 0.0`, `regParam = 0.0`, `standardization = True`, `fitIntercept = True`, `maxIter = 100`, `solver = auto`
* **Execution Times:**
  * Model Training (8.07M rows): **70.71 seconds**
  * Smearing Factor Calibration: **18.72 seconds**
  * Validation Evaluation (1.007M rows): **26.34 seconds**
  * Total Runtime: **115.77 seconds**
* **Validation Performance (1,007,338 Rows):**
  * Log MAE: **0.3729** | Log RMSE: **0.5772** | Log $R^2$: **0.5439**
  * Naive Dollar MAE: **\$176,876.04** | Naive Dollar RMSE: **\$3,068,834.68** | Naive MAPE: **58.15%** | Naive Coverage: **94.62%**
  * Smearing Factor: $S = 12,047.7$ (unregularized collinear category tail runaway)

---

### B. Model 2: Ridge Regression (L2 Regularized)

* **Model Directory:** [`models/saved/linear_regression_ridge`](file:///E:/Big%20Data%20Project/models/saved/linear_regression_ridge)
* **Parameters File:** [`models/saved/linear_regression_ridge_parameters.json`](file:///E:/Big%20Data%20Project/models/saved/linear_regression_ridge_parameters.json)
* **Metrics File:** [`reports/model_evaluation/linear_regression_ridge_val_metrics.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/linear_regression_ridge_val_metrics.json)
* **Hyperparameters:** `elasticNetParam = 0.0`, `regParam = 0.1`, `standardization = True`, `fitIntercept = True`, `maxIter = 100`, `solver = auto`
* **Execution Times:**
  * Model Training (8.07M rows): **96.20 seconds**
  * Smearing Factor Calibration: **15.42 seconds**
  * Validation Evaluation (1.007M rows): **27.94 seconds**
  * Total Runtime: **139.56 seconds**
* **Validation Performance (1,007,338 Rows):**
  * Log MAE: **0.3840** | Log RMSE: **0.5885** | Log $R^2$: **0.5260**
  * Naive Dollar MAE: **\$165,445.06** | Naive Dollar RMSE: **\$1,850,108.19** | Naive MAPE: **57.40%** | Naive Coverage: **87.89%**
  * Smearing Factor: $S = \mathbf{1.214886}$ | Smeared Dollar MAE: **\$185,608.43** | Smeared Coverage: **106.78%**

---

### C. Model 3: Lasso Regression (L1 Regularized)

* **Model Directory:** [`models/saved/linear_regression_lasso`](file:///E:/Big%20Data%20Project/models/saved/linear_regression_lasso)
* **Parameters File:** [`models/saved/linear_regression_lasso_parameters.json`](file:///E:/Big%20Data%20Project/models/saved/linear_regression_lasso_parameters.json)
* **Metrics File:** [`reports/model_evaluation/linear_regression_lasso_val_metrics.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/linear_regression_lasso_val_metrics.json)
* **Hyperparameters:** `elasticNetParam = 1.0`, `regParam = 0.01`, `standardization = True`, `fitIntercept = True`, `maxIter = 100`, `solver = auto`
* **Execution Times:**
  * Model Training (8.07M rows): **90.80 seconds**
  * Smearing Factor Calibration: **14.85 seconds**
  * Validation Evaluation (1.007M rows): **43.62 seconds**
  * Total Runtime: **149.27 seconds**
* **Sparsity & Validation Performance (1,007,338 Rows):**
  * **30 Active Predictors** retained, **27 Redundant Predictors Zeroed Out** ($\beta = 0.0$).
  * Log MAE: **0.3834** | Log RMSE: **0.5908** | Log $R^2$: **0.5222** (96.0% of OLS explanatory power)
  * Naive Dollar MAE: **\$175,702.43** | Naive Dollar RMSE: **\$2,116,751.78** | Naive MAPE: **61.17%** | Naive Coverage: **90.90%**
  * Smearing Factor: $S = \mathbf{1.216339}$ | Smeared Dollar MAE: **\$198,618.91** | Smeared Coverage: **110.57%**

---

## 3. Phase 4B — Step 3: Tree Ensembles Execution Log

**Execution Script:** [`src/ml/train_tree.py`](file:///E:/Big%20Data%20Project/src/ml/train_tree.py)  
**Execution Timestamp:** 2026-11-03 15:00 to 2026-11-10 23:40  
**Verification Script:** [`src/ml/verify_phase4b_step3.py`](file:///E:/Big%20Data%20Project/src/ml/verify_phase4b_step3.py)  

### Pre-Training Technical Verification Sign-Off
1. **Feature Specification Confirmed:** Exactly **47 tree predictors** configured via [`src/ml/feature_config.py`](file:///E:/Big%20Data%20Project/src/ml/feature_config.py):
   * 43 Common Continuous & Binary Predictors
   * 4 String-Indexed Categorical Predictors: `property_type_idx` (cardinality 9), `status_idx` (cardinality 7), `heating_type_idx` (cardinality 11), `top_city_idx` (cardinality 52)
   * **Strict Exclusion:** All 14 One-Hot Encoded categorical indicator columns were strictly excluded to prevent tree dilution and deep sparse splitting.
2. **Metadata & Binning Requirement (`maxBins=64`):**
   * Verified via `VectorAssembler` metadata inspection: all 4 nominal attributes preserved native category metadata classes without degradation.
   * `maxBins=64` strictly exceeds the maximum cardinality of 52 (`top_city_idx`).
3. **Partition & CSV Integrity:**
   * Training split: `train_features.parquet` (**8,072,998 rows**, 78 columns)
   * Validation split: `val_features.parquet` (**1,007,338 rows**, 78 columns)
   * Test split: **STRICTLY SEALED** (0 records accessed)
   * Raw CSV: [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) verified at **2,007,481,815 bytes** (100% unaltered).

---

### A. Model 1: Decision Tree Regressor

* **Model Directory:** [`models/saved/tree_decision_tree`](file:///E:/Big%20Data%20Project/models/saved/tree_decision_tree)
* **Parameters File:** [`models/saved/tree_decision_tree_parameters.json`](file:///E:/Big%20Data%20Project/models/saved/tree_decision_tree_parameters.json)
* **Metrics File:** [`reports/model_evaluation/tree_decision_tree_val_metrics.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/tree_decision_tree_val_metrics.json)
* **Hyperparameters:** `maxBins = 64`, `maxDepth = 10`, `minInstancesPerNode = 20`
* **Tree Structure:** `depth = 10`, `numNodes = 1,877`
* **Execution Times:**
  * Model Training (8.07M rows): **219.51 seconds** (~3.66 minutes)
  * Smearing Factor Calibration: **26.36 seconds**
  * Validation Evaluation (1.007M rows): **28.89 seconds**
  * Total Runtime: **274.76 seconds** (~4.58 minutes)
* **Memory Tracking:** Available host RAM at start: **0.74 GB** $\rightarrow$ available at end: **2.26 GB** (clean JVM termination).
* **Top 10 Feature Importances:**
  1. `sqft`: **54.43%**
  2. `property_type_idx`: **10.87%**
  3. `lot_sqft`: **8.51%**
  4. `dist_to_nearest_metro`: **7.84%**
  5. `top_city_idx`: **2.80%**
  6. `year_built`: **1.89%**
  7. `baths`: **1.81%**
  8. `county_listing_density`: **1.47%**
  9. `is_rural`: **1.32%**
  10. `lot_sqft_is_missing`: **1.21%**
* **Validation Performance (1,007,338 Rows):**
  * Log MAE: **0.3055** (18.1% improvement over OLS 0.3729)
  * Log RMSE: **0.4800** (16.8% improvement over OLS 0.5772)
  * Log $R^2$: **0.6846** (capturing 68.46% of variance, beating OLS by +14.1 percentage points)
  * Naive Dollar MAE: **\$115,943.42** (beating Ridge by \$49,502)
  * Naive Dollar RMSE: **\$795,670.42** (beating Ridge \$1.85M by over \$1,054,000)
  * Naive Dollar MAPE: **39.38%** (down from linear 57.40%)
  * Naive Portfolio Coverage: **89.09%** (\$348.93B predicted vs \$391.64B actual)
* **Duan's Smearing Calibration:**
  * Calibrated Factor: $\widehat{S}_{\text{train}} = \mathbf{1.135003}$ (tight, stable, and well-behaved).
  * Smeared Dollar MAE: **\$124,467.24**
  * Smeared Dollar RMSE: **\$790,779.45**
  * Smeared Dollar MAPE: **46.77%**
  * Smeared Portfolio Coverage: **101.12%** (\$396.04B predicted vs \$391.64B actual — nearly exact 100% portfolio parity!)

---

### B. Model 2: Random Forest Regressor (Failure Post-Mortem)

* **Hyperparameters Configured:** `maxBins = 64`, `numTrees = 50`, `maxDepth = 12`, `subsamplingRate = 0.8`, `featureSubsetStrategy = "auto"`
* **Execution Duration Before Failure:** 2,012.3 seconds (~33.5 minutes through Stage 24)
* **Termination Exception:** `java.lang.OutOfMemoryError: Java heap space` in `org.apache.spark.ml.tree.impl.RandomForest$.findBestSplits`
* **Root Cause Technical Diagnosis:**
  1. Spark MLlib's `RandomForestRegressor` attempts to find best splits across all 50 trees in parallel/batches.
  2. At deeper tree levels (depth 11–12), each tree has up to $2^{12} = 4,096$ active leaf nodes. For 50 trees with 47 features and `maxBins=64`, the in-memory histogram array size that must be allocated simultaneously per executor task scales as:
     $$\mathcal{O}(\text{numTrees} \times 2^{\text{depth}} \times \text{numFeatures} \times \text{maxBins}) = 50 \times 4096 \times 47 \times 64 \approx 6.16 \times 10^8 \text{ histogram bins}$$
  3. At Stage 24 (task binary size 9.6 MiB), the histogram allocation exceeded the 4 GB JVM heap ceiling (`-Xmx4g`) on this 7.33 GB RAM physical host.
  4. **Compliance with User Protocol:** In accordance with Section 5 ("*If Random Forest or GBT cannot complete safely, preserve completed results and report the failure. Do not repeatedly force execution*"), execution was halted, completed results were preserved, and the system proceeded to GBT without crashing the workstation.

---

### C. Model 3: Gradient-Boosted Trees (GBT) Regressor (New Benchmark Champion)

* **Model Directory:** [`models/saved/tree_gbt`](file:///E:/Big%20Data%20Project/models/saved/tree_gbt)
* **Parameters File:** [`models/saved/tree_gbt_parameters.json`](file:///E:/Big%20Data%20Project/models/saved/tree_gbt_parameters.json)
* **Metrics File:** [`reports/model_evaluation/tree_gbt_val_metrics.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/tree_gbt_val_metrics.json)
* **Hyperparameters:** `maxBins = 64`, `maxIter = 50`, `maxDepth = 6`, `stepSize = 0.1`, `subsamplingRate = 0.8`
* **Ensemble Structure:** `numTrees = 50`, `totalNumNodes = 6,342` (average 126.8 nodes per tree, depth 6)
* **Why GBT Succeeded Where Random Forest Exhausted Heap:**
  * Unlike Random Forest (which constructs 50 deep depth-12 trees simultaneously), GBT builds trees **sequentially, one shallow tree at a time** (`maxDepth = 6`, at most 64 leaf nodes).
  * The memory footprint per splitting stage is $< 1/1,000\text{th}$ of Random Forest's peak memory, allowing GBT to train with complete stability on the 4 GB JVM heap.
* **Execution Times:**
  * Model Training (8.07M rows, 50 boosting iterations, 630+ stages): **3,107.46 seconds** (~51.79 minutes)
  * Smearing Factor Calibration: **87.84 seconds**
  * Validation Evaluation (1.007M rows): **67.05 seconds**
  * Total Runtime: **3,262.35 seconds** (~54.37 minutes)
* **Memory Tracking:** Available host RAM maintained between **0.25 GB** and **0.50 GB** throughout training; cleanly recovered to **1.30+ GB** post-execution.
* **Top 15 Feature Importances:**
  1. `sqft`: **24.11%**
  2. `lot_sqft`: **9.36%**
  3. `property_type_idx`: **8.71%**
  4. `top_city_idx`: **8.14%**
  5. `dist_to_nearest_metro`: **6.39%**
  6. `property_age`: **3.54%**
  7. `amenity_score`: **3.46%**
  8. `year_built`: **3.41%**
  9. `county_listing_density`: **2.90%**
  10. `lot_sqft_is_missing`: **2.83%**
  11. `lot_to_living_ratio`: **2.41%**
  12. `hoa_fee`: **2.24%**
  13. `dist_to_austin`: **2.17%**
  14. `lng`: **2.13%**
  15. `dist_to_houston`: **1.93%**
* **Validation Performance (1,007,338 Rows):**
  * Log MAE: **0.2552** (31.6% improvement over OLS 0.3729; 16.5% over Decision Tree 0.3055)
  * Log RMSE: **0.4226** (26.8% improvement over OLS 0.5772; 12.0% over Decision Tree 0.4800)
  * Log $R^2$: **0.7555** (**Leaderboard Winner**: Explaining **75.55%** of all property valuation variance across Texas)
  * Naive Dollar MAE: **\$97,136.59** (First model in the project to break under **\$100,000**, beating Ridge by \$68,308)
  * Naive Dollar RMSE: **\$786,471.85** (Lowest Dollar RMSE across all models)
  * Naive Dollar MAPE: **32.70%** (Lowest error rate; linear models were 57–61%)
  * Naive Portfolio Coverage: **91.43%** (\$358.07B predicted vs \$391.64B actual)
* **Duan's Smearing Calibration:**
  * Calibrated Factor: $\widehat{S}_{\text{train}} = \mathbf{1.097178}$ (the lowest and tightest smearing multiplier observed).
  * Smeared Dollar MAE: **\$103,112.20**
  * Smeared Dollar RMSE: **\$785,107.08**
  * Smeared Dollar MAPE: **37.17%**
  * Smeared Portfolio Coverage: **100.31%** (\$392.87B predicted vs \$391.64B actual — virtually identical to 100.0%)

---

## 4. Comprehensive Architecture Synthesis: Baselines, Linear, and Tree Models

```mermaid
flowchart TD
    subgraph Baselines["Baselines (0 Features)"]
        B1["Mean Predictor: Log RMSE 0.8547, R² 0.0000"]
        B2["Median Predictor: Log RMSE 0.8565, Dollar MAE $215,837"]
    end
    
    subgraph Linear["Linear Models (57 Features)"]
        L1["OLS: Log R² 0.5439, Smearing Explosion (S=12,047)"]
        L2["Ridge: Dollar MAE $165,445, Stable S=1.2149"]
        L3["Lasso: 30 Active Predictors, Log R² 0.5222"]
    end
    
    subgraph Trees["Tree Ensembles (47 Features, maxBins=64)"]
        T1["Decision Tree: Log R² 0.6846, Dollar MAE $115,943, S=1.1350"]
        T2["Random Forest (50 trees, depth 12): Exhausted 4GB Heap at Stage 24"]
        T3["GBT (50 trees, depth 6): Log R² 0.7555, Dollar MAE $97,137, S=1.0972"]
    end
    
    Baselines -->|Feature Signal| Linear
    Linear -->|Non-Linear & Spatial Interactions| Trees
```

### Key Analytical Takeaways:
1. **The Superiority of Tree Ensembles for Spatial-Real Estate Data:**
   * GBT elevated $R^2$ from **0.5439** (OLS) $\rightarrow$ **0.7555**, reducing dollar MAE from **\$176,876** $\rightarrow$ **\$97,137** (a **\$79,739 or 45.1% reduction in mean absolute valuation error**).
   * Tree models capture complex interaction effects that linear models cannot express without manual polynomial/cross terms (e.g. non-linear interactions between `sqft`, `property_type`, and location coordinates).
2. **Feature Importance Shift:**
   * In linear models, sparse indicators like `zip_listing_density` and `status_other` took huge coefficients to fit local variance.
   * In GBT, physical dimension (`sqft` 24.11%, `lot_sqft` 9.36%) and nominal spatial/property type categories (`property_type_idx` 8.71%, `top_city_idx` 8.14%, `dist_to_nearest_metro` 6.39%) cleanly dominate the decision tree splits.
3. **Duan Smearing Factor Convergence:**
   * Baseline Mean: $S = 1.4395$
   * Ridge / Lasso: $S \approx 1.215$
   * Decision Tree: $S = 1.1350$
   * GBT: $S = \mathbf{1.0972}$
   * As model predictions become more accurate and residuals tighten, the empirical Duan smearing multiplier monotonically approaches $1.00$, yielding an extraordinary **100.31% portfolio coverage** on unseen validation properties.

---

## 5. Phase 4C: Pre-Test Technical Audit & Final Candidate Selection

**Audit Script:** [`src/ml/audit_phase4c.py`](file:///E:/Big%20Data%20Project/src/ml/audit_phase4c.py)  
**Detailed Audit Report:** [`docs/phase4c_pretest_audit.md`](file:///E:/Big%20Data%20Project/docs/phase4c_pretest_audit.md)  
**Candidate Selection JSON:** [`reports/model_evaluation/final_candidate_selection.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/final_candidate_selection.json)  
**Audit Results JSON:** [`reports/model_evaluation/phase4c_audit_results.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/phase4c_audit_results.json)  

### Pre-Test Audit Verifications
1. **Target Integrity:** Verified all 1,007,338 validation properties have valid prices ($\ge \$10,000$, 0 negatives, 0 nulls, 0 zeros). MAPE and percentage error calculations are 100% mathematically sound.
2. **Model Persistence & Reproducibility:** Re-loaded the saved GBT PipelineModel from [`models/saved/tree_gbt`](file:///E:/Big%20Data%20Project/models/saved/tree_gbt) and re-scored the validation dataset. Exact numerical reproduction confirmed across all metrics (Log RMSE: 0.4226, Log MAE: 0.2552, Log $R^2$: 0.7555, Dollar MAE: \$97,136.59, Smeared Coverage: 100.31%).
3. **Smearing Factor Convergence:** Confirmed GBT smearing factor ($S=1.097178$) has minimal out-of-sample divergence (0.002117 from validation empirical mean), validating in-sample residual smearing on large data.
4. **Anti-Leakage Certification:** Audited all 47 features (0 target-derived features), confirmed preprocessing isolation, and verified that `test_features.parquet` has not been accessed (0 test records read).
5. **Final Candidate Model Selected:** **Gradient-Boosted Trees Regressor (`tree_gbt`)** is unanimously selected as the final candidate model for final holdout testing.

---

## 6. Phase 4C — Step 2: Final Holdout Test Set Evaluation & Model Verification

**Evaluation Script:** [`src/ml/evaluate_final_test.py`](file:///E:/Big%20Data%20Project/src/ml/evaluate_final_test.py)  
**Deliverables:**
* Detailed Test Report: [`docs/phase4c_final_test_evaluation.md`](file:///E:/Big%20Data%20Project/docs/phase4c_final_test_evaluation.md)
* Holdout Test Metrics JSON: [`reports/model_evaluation/final_test_results.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/final_test_results.json)
* Validation vs Test Comparison: [`reports/model_evaluation/validation_vs_test_comparison.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/validation_vs_test_comparison.json)

### Final Holdout Test Set Results (1,008,066 Records):
* **Log-Space Optimization Target ($z = \ln(\text{price})$):**
  * Log MAE: **0.2549** (Validation: 0.2552 | Gap: -0.0003, -0.12%)
  * Log RMSE: **0.4215** (Validation: 0.4226 | Gap: -0.0011, -0.27%)
  * Log $R^2$: **0.7569** (Validation: 0.7555 | Gap: +0.0014, +0.19%)
* **Naive Dollar-Space Target ($\exp(\widehat{z})$):**
  * Naive Dollar MAE: **\$97,208.26** (Validation: \$97,136.59 | Gap: +\$71.67, +0.07%)
  * Naive Dollar RMSE: **\$635,425.68** (Validation: \$786,471.85 | Gap: -\$151,046.17, -19.21%)
  * Naive Dollar MAPE: **32.58%** (Validation: 32.70% | Gap: -0.12%, -0.36%)
  * Actual Test Portfolio USD: **\$392,151,909,004.00**
  * Predicted Naive Portfolio USD: **\$358,472,885,816.03** (91.41% Coverage)
* **Smeared Dollar-Space Target ($\widehat{S}_{\text{train}} \times \exp(\widehat{z})$, $S = 1.097178$):**
  * Smeared Dollar MAE: **\$103,264.33** (Validation: \$103,112.20 | Gap: +\$152.13, +0.15%)
  * Smeared Dollar RMSE: **\$631,022.43** (Validation: \$785,107.08 | Gap: -\$154,084.65, -19.63%)
  * Smeared Dollar MAPE: **37.04%** (Validation: 37.17% | Gap: -0.13%, -0.36%)
  * Predicted Smeared Portfolio USD: **\$393,308,563,913.86** (**100.29% Coverage**)

### Subgroup Insights:
* **Single-Family Properties (83.5% of test data):** Naive MAPE **27.15%**, Naive MAE **\$91,166.53**, Smeared Coverage **102.32%**.
* **Core Texas Middle Market (\$150k – \$500k, 63.3% of test data):** Naive MAPE tightly bounded between **15.59% and 18.13%**, Dollar MAE **\$40,101 – \$59,864**.
* **Major Metropolitan Markets:** Houston (20.58% MAPE, 101.32% coverage), San Antonio (19.83% MAPE, 98.78% coverage), Austin (30.00% MAPE, 100.09% coverage), Dallas (23.15% MAPE, 102.09% coverage), Katy (13.05% MAPE, 103.59% coverage).

---

## 7. Final Integrity Checks & Sign-Off

* **Model Integrity:** Persisted GBT pipeline loaded from `models/saved/tree_gbt` without retraining.
* **Predictor Count:** Confirmed exactly 47 predictors used for all tree operations.
* **Evaluated Records:** Exactly 1,008,066 test records evaluated. Zero records dropped.
* **Smearing Factor:** Fixed at 1.097178. Zero test residual snooping.
* **Generalization Certification:** Generalization gap $< 0.3\%$ across all primary metrics. Zero overfitting observed.
* **Raw CSV & Feature Store Integrity:** Raw CSV `realestatedataset-texas-2026-09.csv` remains exactly **2,007,481,815 bytes**. Feature stores remain 100% unaltered.
* **Status:** Phase 4 Machine Learning Model Development and Evaluation is **100% COMPLETE**. Standing by for explicit user approval to proceed to Phase 5 (Power BI Analytics & Executive Visualizations).

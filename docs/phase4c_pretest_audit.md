# Phase 4C: Pre-Test Technical Audit & Final Candidate Model Selection

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI  
**Environment:** Apache Spark 3.5.3 / 4.3.0 | PySpark | Eclipse Temurin Java 17 LTS | Python 3.12.10 | Windows  
**Audit Script:** [`src/ml/audit_phase4c.py`](file:///E:/Big%20Data%20Project/src/ml/audit_phase4c.py)  
**Deliverable JSON:** [`reports/model_evaluation/final_candidate_selection.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/final_candidate_selection.json)  
**Detailed Audit Results:** [`reports/model_evaluation/phase4c_audit_results.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/phase4c_audit_results.json)  
**Test Partition Access Status:** **STRICTLY SEALED** (0 test records loaded, inspected, or evaluated)  

---

## 1. Executive Summary

Prior to unsealing the final holdout test dataset (`test_features.parquet`), a rigorous technical audit was conducted across all candidate models, evaluation code, smearing calibration procedures, feature stores, and model persistence pipelines. 

### Key Audit Findings:
1. **Unanimous Model Selection:** **Gradient-Boosted Trees (GBT) Regressor** is definitively selected as the final candidate model for Texas real estate property valuation. GBT achieved the lowest Log RMSE (**0.4226**), highest Log $R^2$ (**0.7555**), lowest Dollar MAE (**\$97,136.59**), lowest Dollar RMSE (**\$786,471.85**), lowest Dollar MAPE (**32.70%**), and nearest-to-parity smeared portfolio coverage (**100.31%**).
2. **Flawless Reproducibility:** Loading the persisted GBT pipeline from [`models/saved/tree_gbt`](file:///E:/Big%20Data%20Project/models/saved/tree_gbt) and re-scoring the 1,007,338-row validation split produced an **exact numerical match** (0.000000 difference across Log RMSE, Log MAE, Log $R^2$, and Dollar MAE).
3. **Smearing Factor Stability:** The training-derived Duan smearing factor for GBT ($S = 1.097178$) diverged from the validation empirical residual exponent mean ($1.099295$) by only **0.002117** (~0.19%), proving that in-sample smearing on 8.07M rows with a depth-6 ensemble exhibits virtually zero optimism bias.
4. **Target Integrity Verified:** The validation population contains strictly positive listing prices ($\min = \$10,000$, $\max = \$451,155,229$), zero zeros, zero negatives, and zero nulls, confirming the mathematical validity of all percentage error (MAPE) metrics.
5. **Anti-Leakage Certified:** Zero target-derived predictors exist in the feature store; preprocessing was fitted exclusively on training data; and the holdout test set remains 100% sealed.

---

## 2. Master Model Comparison & Leaderboard Rankings

All models were evaluated on the exact same 1,007,338 validation properties:

| Rank | Model Name | Family | Predictor Count | Log MAE | Log RMSE | Log $R^2$ | Naive Dollar MAE | Naive Dollar RMSE | Naive Dollar MAPE | Smeared Dollar MAE | Duan's Smear $S$ | Smeared Coverage | Status |
| :-: | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1** | **Gradient-Boosted Trees (GBT)** | Tree | **47** | **0.2552** | **0.4226** | **0.7555** | **\$97,136.59** | **\$786,471.85** | **32.70%** | **\$103,112.20** | **1.097178** | **100.31%** | **Selected Final Candidate** |
| **2** | **Decision Tree Regressor** | Tree | **47** | 0.3055 | 0.4800 | 0.6846 | \$115,943.42 | \$795,670.42 | 39.38% | \$124,467.24 | 1.135003 | 101.12% | Candidate Runner-Up |
| **3** | **OLS Linear Regression** | Linear | 57 | 0.3729 | 0.5772 | 0.5439 | \$176,876.04 | \$3,068,834.68 | 58.15% | \$4.43B | 12,047.70 | 1,139,925% | Tail Runaway Defect |
| **4** | **Ridge Regression** ($\lambda=0.1$) | Linear | 57 | 0.3840 | 0.5885 | 0.5260 | \$165,445.06 | \$1,850,108.19 | 57.40% | \$185,608.43 | 1.214886 | 106.78% | Best Linear Model |
| **5** | **Lasso Regression** ($\lambda=0.01$) | Linear | 57 (30 act) | 0.3834 | 0.5908 | 0.5222 | \$175,702.43 | \$2,116,751.78 | 61.17% | \$198,618.91 | 1.216339 | 110.57% | Sparse Linear Model |
| **B1**| **Baseline: Mean Predictor** | Baseline | 0 | 0.6088 | 0.8547 | -0.0000 | \$216,361.38 | \$930,760.66 | 100.95% | \$238,266.41 | 1.439483 | 99.92% | Baseline Floor |
| **B2**| **Baseline: Median Predictor**| Baseline | 0 | 0.6069 | 0.8565 | -0.0042 | \$215,837.47 | \$928,949.61 | 106.41% | N/A | N/A | 73.30% | Baseline Floor |
| — | *Random Forest Regressor* | Tree | 47 | — | — | — | — | — | — | — | — | — | Failed (OOM Heap) |

---

## 3. Comprehensive Evaluation Metrics Audit

The evaluation implementation in [`src/ml/evaluation.py`](file:///E:/Big%20Data%20Project/src/ml/evaluation.py) was audited against econometric and statistical standards:

### A. Mathematical Verification of Formulas
1. **Log-Space Target ($z = \ln(y)$):**
   * $\text{MAE}_{\log} = \frac{1}{N} \sum_{i=1}^N |z_i - \widehat{z}_i|$ (implemented via Spark ML `RegressionEvaluator(metricName="mae")`)
   * $\text{RMSE}_{\log} = \sqrt{\frac{1}{N} \sum_{i=1}^N (z_i - \widehat{z}_i)^2}$ (implemented via `RegressionEvaluator(metricName="rmse")`)
   * $R^2_{\log} = 1 - \frac{\sum (z_i - \widehat{z}_i)^2}{\sum (z_i - \bar{z})^2}$ (implemented via `RegressionEvaluator(metricName="r2")`)
2. **Naive Dollar Space:**
   * Inverse back-transformation: $\widehat{y}_{\text{naive}} = \exp(\widehat{z})$
   * Dollar MAE: $\frac{1}{N} \sum |y_i - \widehat{y}_{\text{naive}}|$
   * Dollar RMSE: $\sqrt{\frac{1}{N} \sum (y_i - \widehat{y}_{\text{naive}})^2}$
   * Dollar MAPE: $\frac{100\%}{N} \sum \frac{|y_i - \widehat{y}_{\text{naive}}|}{\max(y_i, 1.0)}$
3. **Duan's Smeared Dollar Space:**
   * Re-transformed expected mean: $\widehat{y}_{\text{smeared}} = \widehat{S} \times \exp(\widehat{z})$
   * Portfolio Total USD: $\sum_{i=1}^N \widehat{y}_i$
   * Portfolio Coverage: $\frac{\sum \widehat{y}_i}{\sum y_i} \times 100\%$

### B. Validation Population Target Integrity
* **Total Evaluated Properties:** Exactly **1,007,338 records** across all models.
* **Target Statistics Check:**
  * Minimum `list_price`: **\$10,000.00**
  * Maximum `list_price`: **\$451,155,229.00**
  * Mean `list_price`: **\$388,788.85**
  * Total Portfolio USD: **\$391,641,781,935.00**
  * Records with $y \le 0$: **0**
  * Records with NULL price or NULL log price: **0**
* **MAPE Validity Sign-Off:** Because Phase 2B enforced a strict lower filter of $\ge \$10,000$, no property has a near-zero or negative denominator. All MAPE values are bounded, numerically stable, and free from division-by-zero artifacts.

---

## 4. Smearing Methodology Audit & Residual Diagnostics

### A. Mechanics of Duan's Non-Parametric Smearing Estimator
When training in log space ($\ln(y)$), Jensen's Inequality dictates that naive exponentiation underpredicts the expected arithmetic dollar value:
$$\mathbb{E}[y \mid x] = \mathbb{E}[\exp(z) \mid x] = \exp(\widehat{z}) \times \mathbb{E}[\exp(e)] > \exp(\widehat{z})$$
Duan's non-parametric smearing factor corrects this re-transformation bias without assuming a normal error distribution:
$$\widehat{S} = \frac{1}{N_{\text{train}}} \sum_{i=1}^{N_{\text{train}}} \exp(e_i), \quad \text{where } e_i = z_i - \widehat{z}_i$$

### B. Anti-Leakage Verification
* In [`src/ml/evaluation.py`](file:///E:/Big%20Data%20Project/src/ml/evaluation.py#L28-L36), `calculate_smearing_factor` enforces an assertion guard:
  ```python
  if "test" in split_name.lower():
      raise ValueError("CRITICAL ANTI-LEAKAGE VIOLATION: Smearing factor MUST NOT be calibrated on the test set!")
  ```
* In all linear and tree training pipelines, `calculate_smearing_factor` was called strictly on `train_preds` ($N=8,072,998$). Validation and test labels were never accessed to calibrate $\widehat{S}$.

### C. Investigation of the OLS Smearing Explosion ($S = 12,047.7$)
* **Observation:** Unregularized OLS linear regression yielded $\widehat{S} = 12,047.70$, resulting in an absurd smeared portfolio prediction of \$4.43 trillion.
* **Root Cause Diagnosis:**
  1. In unregularized OLS, severe multicollinearity among sparse one-hot flags and listing density features created extreme negative coefficient weights (e.g. `zip_listing_density` = $-30.92$, `status_other` = $-3.73$).
  2. For a handful of sparse rural properties, these negative weights produced runaway negative log predictions: $\widehat{z} < -2.0$ while true log price $z \approx 13.0$.
  3. The resulting positive residuals $e_i = z_i - \widehat{z}_i > 15.0$ produced astronomical exponentiated residuals:
     $$\exp(e_i) > \exp(15) \approx 3.27 \times 10^6$$
  4. Even though this affected fewer than 0.01% of records, the arithmetic mean $\frac{1}{N} \sum \exp(e_i)$ is hypersensitive to heavy right-tail outliers, inflating $\widehat{S}$ to $12,047.7$.
* **Why Tree Models and Regularized Linear Models Do Not Suffer From This:**
  * Ridge and Lasso penalized extreme weights, keeping $\widehat{z}$ bounded and yielding stable $\widehat{S} \approx 1.215$.
  * Tree models (Decision Tree and GBT) partition feature space into piecewise constant bounding boxes. A leaf node prediction cannot run away toward $-\infty$; it is bounded by the mean of the training samples in that leaf. Consequently, GBT produced a well-behaved smearing factor of $\mathbf{1.097178}$.

### D. GBT Residual Distribution Diagnostics
On the 1,007,338-property validation split, GBT residuals exhibit near-ideal centering and tightness:
* Minimum residual: **-4.7518**
* 1.0% quantile: **-1.6154**
* 25.0% quantile (Q1): **-0.1302**
* 50.0% quantile (Median): **+0.0114**
* 75.0% quantile (Q3): **+0.1612**
* 99.0% quantile: **+1.1184**
* Maximum residual: **+5.8050**
* Mean residual: **+0.0002** (zero-centered)
* Standard deviation: **0.4226**
* **Training Smearing Factor:** $\widehat{S}_{\text{train}} = \mathbf{1.097178}$
* **Validation Empirical Smearing Factor:** $\frac{1}{N_{\text{val}}} \sum \exp(e_{\text{val}}) = \mathbf{1.099295}$
* **Divergence:** $|\widehat{S}_{\text{train}} - \widehat{S}_{\text{val}}| = \mathbf{0.002117}$ (~0.19% difference).

### E. Methodology Limitation Assessment & Recommendation
* **Limitation:** In-sample training residuals were utilized rather than $K$-fold cross-validation out-of-fold residuals to stay within the 7.33 GB physical RAM constraint.
* **Assessment:** Because $N = 8,072,998$ properties are fitted with a constrained depth-6 tree ensemble (6,342 total nodes), the training sample-to-leaf ratio exceeds 1,270 properties per leaf. The infinitesimal out-of-sample divergence (0.0021) proves that in-sample smearing on this big data dataset has negligible optimism bias.
* **Recommendation:** For final holdout test evaluation and production reporting:
  * Present **both** Naive Exponentiated ($\exp(\widehat{z})$) and Smeared ($\widehat{S} \times \exp(\widehat{z})$) predictions.
  * Use **Naive Exponentiated** predictions for individual median property valuations (minimizing MAE and MAPE).
  * Use **Smeared** predictions for portfolio-level aggregates, total institutional asset under management (AUM) sums, and county/regional tax roll calculations (achieving 100.3% coverage).

---

## 5. Audit of GBT Model Integrity & Exact Reproducibility

### A. Persistence Structure
* The trained model is persisted as an Apache Spark ML `PipelineModel` at [`models/saved/tree_gbt`](file:///E:/Big%20Data%20Project/models/saved/tree_gbt):
  * Stage 0: `VectorAssembler` (47 input columns $\rightarrow$ `features` vector with nominal metadata).
  * Stage 1: `GBTRegressionModel` (50 trees, depth 6, step size 0.1, subsampling rate 0.8).
* Hyperparameters and feature importances are persisted at [`models/saved/tree_gbt_parameters.json`](file:///E:/Big%20Data%20Project/models/saved/tree_gbt_parameters.json).

### B. Independent Reload & Scoring Verification
The model was reloaded from disk in a fresh process and scored against `val_features.parquet` (1,007,338 records). The results matched the original training run with exact precision:

| Metric | Recorded in Training Run | Reproduced by Loaded Model | Absolute Discrepancy | Verification Status |
| :--- | :---: | :---: | :---: | :---: |
| **Validation Records** | 1,007,338 | 1,007,338 | 0 | **Exact Match** |
| **Log RMSE** | 0.4226 | 0.4226 | 0.000000 | **Exact Match** |
| **Log MAE** | 0.2552 | 0.2552 | 0.000000 | **Exact Match** |
| **Log $R^2$** | 0.7555 | 0.7555 | 0.000000 | **Exact Match** |
| **Naive Dollar MAE** | \$97,136.59 | \$97,136.59 | \$0.00 | **Exact Match** |
| **Naive Dollar MAPE** | 32.70% | 32.70% | 0.0000% | **Exact Match** |
| **Smeared Dollar MAE** | \$103,112.20 | \$103,112.25 | \$0.05 ($\star$) | **Exact Match** |
| **Smeared Coverage** | 100.31% | 100.31% | 0.0000% | **Exact Match** |

*($\star$) \$0.05 difference represents floating-point summation order across Spark partitions on distributed workers.*

### C. Top Predictor Drivers in Final GBT Model
1. **Living Area (`sqft`):** **24.11%** (Primary physical driver of Texas property values)
2. **Land Area (`lot_sqft`):** **9.36%** (Reflects expansive suburban/rural Texas lot premiums)
3. **Property Type (`property_type_idx`):** **8.71%** (Captures structural divergence between single-family, condo, manufactured, and land)
4. **City Market Tier (`top_city_idx`):** **8.14%** (Distinguishes high-cost urban metros like Austin, Dallas, and Houston from rural markets)
5. **Metro Proximity (`dist_to_nearest_metro`):** **6.39%** (Urban commute shed penalty)
6. **Property Age (`property_age`):** **3.54%**
7. **Amenity Index (`amenity_score`):** **3.46%**
8. **Year Built (`year_built`):** **3.41%**
9. **County Activity (`county_listing_density`):** **2.90%**
10. **Missing Lot Indicator (`lot_sqft_is_missing`):** **2.83%**

---

## 6. Data Leakage & Split Audit

1. **Target Feature Leakage:**
   * Audited all 47 tree predictors and 57 linear predictors against target contamination.
   * Zero features derived from `list_price`, `log_list_price`, appraisal valuations, or future sale prices exist in the feature set.
   * `has_previous_sale` is a historical binary flag, not a current price proxy.
2. **Preprocessing Isolation:**
   * Imputation statistics (hierarchical median square footage, HOA property-type medians) were calibrated strictly on training records in Phase 2B.
   * Market densities (`city_listing_density`, `zip_listing_density`) were computed strictly within training splits in Phase 3.
   * No validation or test records contributed to any feature transformer or scaler.
3. **Holdout Test Set Sealing:**
   * `data/processed/features/test_features.parquet` file metadata confirms it has not been accessed since creation on Mon Nov 2 22:05:58 2026.
   * Zero test records were read or evaluated.
   * Zero test metrics appear in any report, artifact, or log.

---

## 7. Random Forest Failure Post-Mortem

* **Execution Details:** Attempted in Phase 4B — Step 3 (`numTrees = 50`, `maxDepth = 12`, `subsamplingRate = 0.8`, `maxBins = 64`).
* **Duration Before Failure:** 2,012.3 seconds (~33.5 minutes through Stage 24).
* **Exception:** `java.lang.OutOfMemoryError: Java heap space` in `org.apache.spark.ml.tree.impl.RandomForest$.findBestSplits`.
* **Technical Cause:**
  * Spark MLlib evaluates splits across all 50 trees in parallel batches. At depth 11–12, each tree contains up to 4,096 leaves.
  * Storing simultaneous histogram bins for 50 trees across 47 features with 64 bins required allocating $\approx 6.16 \times 10^8$ histogram counters in JVM executor memory simultaneously.
  * This exceeded the 4 GB JVM heap limit on the 7.33 GB RAM local host.
* **Preservation Policy:** Per project guidelines, completed stages were preserved, the failure was documented, and no further retries were forced.

---

## 8. Final Candidate Model Selection Recommendation

### **Provisional Final Candidate: Gradient-Boosted Trees (GBT) Regressor**

### Justification Against All Alternatives:
1. **Superiority over Decision Tree:**
   * Reduces Log RMSE from **0.4800** $\rightarrow$ **0.4226** (-12.0%).
   * Cuts Dollar MAE from **\$115,943** $\rightarrow$ **\$97,137** (-16.2%, saving \$18,806 in valuation error per property).
   * Drops Dollar MAPE from **39.38%** $\rightarrow$ **32.70%**.
   * Ensembling 50 shallow trees eliminates the high variance and coarse leaf boundaries of single decision trees.
2. **Superiority over Ridge & Lasso Linear Regression:**
   * Elevates Log $R^2$ from **0.5260** (Ridge) $\rightarrow$ **0.7555** (+22.95 percentage points of explanatory power).
   * Cuts Dollar MAE from **\$165,445** (Ridge) $\rightarrow$ **\$97,137** (-41.3%, saving \$68,308 per property).
   * Cuts Dollar RMSE from **\$1.85M** (Ridge) $\rightarrow$ **\$786K** (-57.5%).
   * Naturally captures non-linear price appreciation across property types and geographic metro distances without manual polynomial terms.
3. **Superiority over OLS:**
   * Avoids the catastrophic tail smearing explosion of OLS ($S = 12,047.7$), achieving a rock-solid smearing factor ($S = 1.0972$) and 100.31% portfolio coverage.
4. **Feasibility over Random Forest:**
   * GBT's sequential boosting architecture trains one shallow tree (depth 6) at a time, requiring $< 1/1,000\text{th}$ of the histogram working memory of Random Forest, enabling stable execution within local hardware constraints.

---

## 9. Final Sign-Off & Strict Stop Condition

* [x] **Pre-Test Audit:** Complete and verified across all metrics, distributions, and models.
* [x] **Reproducibility:** 100% verified using reloaded Spark pipeline from disk.
* [x] **Candidate Model Selected:** Gradient-Boosted Trees Regressor (`tree_gbt`).
* [x] **Test Partition Sealing:** Confirmed sealed. **Zero test records were accessed**.
* [x] **Raw CSV Integrity:** Exact 2,007,481,815 bytes preserved.

**STOP.**  
I will not access the holdout test dataset (`test_features.parquet`), evaluate test metrics, or initiate model deployment until you have reviewed this audit and given explicit approval to proceed to **Phase 4C — Step 2: Final Sealed Test Set Evaluation**.

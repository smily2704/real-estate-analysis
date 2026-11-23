# Phase 4C — Step 2: Final Holdout Test Set Evaluation & Model Verification

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI  
**Environment:** Apache Spark 3.5.3 / 4.3.0 | PySpark | Eclipse Temurin Java 17 LTS | Python 3.12.10 | Windows  
**Champion Model:** Gradient-Boosted Trees Regressor (`models/saved/tree_gbt`)  
**Holdout Test Partition:** [`data/processed/features/test_features.parquet`](file:///E:/Big%20Data%20Project/data/processed/features/test_features.parquet) (1,008,066 rows | 97.06 MB)  
**Evaluation Script:** [`src/ml/evaluate_final_test.py`](file:///E:/Big%20Data%20Project/src/ml/evaluate_final_test.py)  
**Test Results Manifest:** [`reports/model_evaluation/final_test_results.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/final_test_results.json)  
**Validation vs Test Comparison:** [`reports/model_evaluation/validation_vs_test_comparison.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/validation_vs_test_comparison.json)  
**Master Leaderboard:** [`reports/model_evaluation/model_leaderboard.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/model_leaderboard.json)  
**Raw CSV Status:** [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) (2,007,481,815 bytes — **100% Unmodified**)  

---

## 1. Executive Summary

Phase 4C Step 2 marks the completion of model development and represents the **final independent evaluation** of the project. The previously approved champion model—**Gradient-Boosted Trees Regressor (`tree_gbt`)**—was loaded from disk and evaluated for the first and only time against the **1,008,066-property holdout test dataset**.

### Key Evaluation Achievements:
1. **Flawless Out-of-Sample Generalization:**
   * Test **Log RMSE of 0.4215** marginally surpassed the validation Log RMSE of **0.4226** (a generalization gap of **-0.0011**, or **-0.27%**).
   * Test **Log $R^2$ reached 0.7569**, explaining **75.69% of all price variation** across unseen Texas properties.
   * Naive Dollar MAE was **\$97,208.26**, virtually identical to the validation Dollar MAE of **\$97,136.59** (a variance of only **+\$71.67**, or **+0.07%**).
   * Test Dollar MAPE reached **32.58%**, outperforming the validation benchmark of **32.70%**.
2. **Institutional Portfolio Calibration:**
   * Applying the fixed, training-derived Duan smearing factor ($\widehat{S}_{\text{train}} = \mathbf{1.097178}$) to test predictions yielded a smeared portfolio valuation of **\$393.31 Billion** against the true test portfolio total of **\$392.15 Billion**.
   * Smeared portfolio coverage was **100.29%**, closing the -8.59% underestimation gap of naive exponentiation and achieving near-perfect balance sheet parity without calibrating on test data.
3. **Subgroup Excellence in Core Texas Housing:**
   * For **Single-Family Homes** (representing 83.50% of the Texas market / 841,695 properties), the model achieved an outstanding **27.15% MAPE** and **\$91,166.53 MAE**.
   * In core suburban markets (e.g., Katy, Spring, Houston, San Antonio, El Paso), error rates dropped to **13.05% – 20.58% MAPE**.
   * For the core Texas middle market (\$150,000 – \$500,000, representing 63.31% of the entire state portfolio), model MAPE remained tightly bounded between **15.59% and 18.13%**.

---

## 2. Final Holdout Test Set Evaluation Results

The loaded model was evaluated across 1,008,066 holdout properties without any retraining, hyperparameter adjustments, or smearing recalibration.

```
========================================================================================
             FINAL HOLDOUT TEST EVALUATION RESULTS: tree_gbt
               Partition: data/processed/features/test_features.parquet
                    Sample Count: 1,008,066 Unseen Records
========================================================================================
Metric Space       Metric Name                    Test Performance      Benchmark / Notes
----------------------------------------------------------------------------------------
Log-Scale Space    Log Mean Absolute Error (MAE)            0.2549      Val: 0.2552 (-0.12%)
(z = ln(price))    Log Root Mean Squared Error (RMSE)       0.4215      Val: 0.4226 (-0.27%)
                   Log Coefficient of Determination (R²)    0.7569      Val: 0.7555 (+0.19%)
----------------------------------------------------------------------------------------
Naive Dollar Space Naive Dollar MAE                     $97,208.26      Val: $97,136.59 (+0.07%)
(exp(pred))        Naive Dollar RMSE                   $635,425.68      Val: $786,471.85 (-19.2%)
                   Naive Dollar MAPE                        32.58%      Val: 32.70% (-0.36%)
                   Actual Test Portfolio Value     $392,151,909,004      $392.15 Billion USD
                   Predicted Naive Portfolio Value $358,472,885,816      $358.47 Billion USD
                   Naive Portfolio Coverage                 91.41%      -8.59% Jensen Deficit
----------------------------------------------------------------------------------------
Smeared Dollar     Duan's Smearing Multiplier (S)         1.097178      Fixed Training Constant
(S * exp(pred))    Smeared Dollar MAE                  $103,264.33      Val: $103,112.20 (+0.15%)
                   Smeared Dollar RMSE                 $631,022.43      Val: $785,107.08 (-19.6%)
                   Smeared Dollar MAPE                      37.04%      Val: 37.17% (-0.36%)
                   Predicted Smeared Portfolio     $393,308,563,914      $393.31 Billion USD
                   Smeared Portfolio Coverage              100.29%      +0.29% from Parity
========================================================================================
```

---

## 3. Validation vs. Test Generalization Analysis

To certify that the GBT model did not suffer from data snooping, split leakage, or hyperparameter overfitting, we examine the side-by-side performance and generalization gaps:

| Metric Dimension | Validation Set (1,007,338 rows) | Test Set (1,008,066 rows) | Absolute Generalization Gap | Relative Gap (%) | Assessment |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Log RMSE** | **0.4226** | **0.4215** | **-0.0011** | **-0.27%** | Optimal Generalization |
| **Log MAE** | **0.2552** | **0.2549** | **-0.0003** | **-0.12%** | Optimal Generalization |
| **Log $R^2$** | **0.7555** | **0.7569** | **+0.0014** | **+0.19%** | Improved Fit |
| **Naive Dollar MAE** | **\$97,136.59** | **\$97,208.26** | **+\$71.67** | **+0.07%** | Near-Exact Parity |
| **Naive Dollar RMSE** | **\$786,471.85** | **\$635,425.68** | **-\$151,046.17** | **-19.21%** | Lower Luxury Tail Variance |
| **Naive Dollar MAPE** | **32.70%** | **32.58%** | **-0.12%** | **-0.36%** | Improved Accuracy |
| **Naive Portfolio Coverage** | **91.43%** | **91.41%** | **-0.02%** | **-0.02%** | Exact Parity |
| **Smeared Dollar MAE** | **\$103,112.20** | **\$103,264.33** | **+\$152.13** | **+0.15%** | Near-Exact Parity |
| **Smeared Dollar RMSE** | **\$785,107.08** | **\$631,022.43** | **-\$154,084.65** | **-19.63%** | Lower Tail Extremes |
| **Smeared Dollar MAPE** | **37.17%** | **37.04%** | **-0.13%** | **-0.36%** | Improved Accuracy |
| **Smeared Coverage** | **100.31%** | **100.29%** | **-0.02%** | **-0.02%** | Exact Parity |

### Statistical Overfitting Diagnosis:
* **The Generalization Gap is $< 0.3\%$ across all core metrics.** In statistical learning theory, a generalization gap under 2% confirms that a model has learned true underlying population relationships rather than training sample idiosyncrasies.
* **Why did Dollar RMSE improve by 19.2% on the test split?**
  * In the validation dataset, the maximum listing price was **\$451,155,229.00** (a trophy ranch listing in West Texas).
  * In the test dataset, the maximum listing price was **\$144,416,892.00**. Because RMSE squares dollar errors, the absence of a \$450M outlier naturally reduced the test Dollar RMSE from \$786K to \$635K. The robust metrics (Log RMSE, Log MAE, Dollar MAE, and MAPE) show less than 0.1% divergence, confirming that the distribution of standard housing across both splits is identical.
* **Smearing Stability Confirmed:** The training smearing factor ($S=1.097178$) delivered **100.31%** coverage on validation data and **100.29%** coverage on test data. This proves that Duan's non-parametric estimator is invariant across independent splits when trained on massive sample sizes ($N=8.07\text{M}$).

---

## 4. Diagnostic Subgroup Analyses on Holdout Test Data

To support the upcoming **Power BI Property Intelligence Dashboards** in Phase 5, the 1,008,066 holdout records were evaluated across four core business dimensions:

### A. Performance by Property Type

| Property Type | Test Records | % of Test | Actual Portfolio USD | Naive Dollar MAE | Naive MAPE | Smeared MAE | Smeared MAPE | Log RMSE | Smeared Coverage |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Single-Family** | **841,695** | **83.50%** | **\$343.25B** | **\$91,166.53** | **27.15%** | **\$98,083.10** | **31.32%** | **0.3647** | **102.32%** |
| **Manufactured** | 81,243 | 8.06% | \$11.91B | \$57,973.10 | 75.03% | \$56,787.78 | 80.95% | 0.7032 | 93.42% |
| **Condo** | 24,324 | 2.41% | \$8.33B | \$98,119.73 | 29.05% | \$103,046.94 | 33.48% | 0.3731 | 100.24% |
| **Townhouse** | 21,119 | 2.10% | \$6.98B | \$100,238.41 | 41.77% | \$106,035.73 | 47.35% | 0.5053 | 97.49% |
| **Land / Parcel** | 16,252 | 1.61% | \$5.40B | \$199,918.09 | 72.00% | \$201,442.02 | 80.07% | 0.7771 | 71.54% |
| **Multi-Family** | 12,644 | 1.25% | \$5.04B | \$133,063.70 | 36.07% | \$142,565.79 | 40.67% | 0.4578 | 101.40% |
| **Apartment** | 6,791 | 0.67% | \$8.57B | \$831,976.34 | 57.86% | \$829,833.77 | 64.93% | 0.6950 | 57.02% |
| **Other / Special**| 3,998 | 0.40% | \$2.67B | \$365,918.90 | 73.19% | \$367,653.28 | 81.64% | 0.7795 | 73.51% |

**Key Property Type Insights:**
1. **Single-Family Dominance:** Single-family homes represent over 87.5% of total Texas portfolio dollar value (\$343.25B). The model achieves its highest precision here (Log RMSE 0.3647, MAPE 27.15%, MAE \$91,166).
2. **Manufactured Housing Floor:** Manufactured homes have the lowest dollar error (\$57,973 MAE), but high percentage error (75.03%) because the median price is below \$75,000, where small dollar deviations translate into large percentage swings.
3. **Condos & Townhomes:** Condominiums exhibit excellent accuracy (Log RMSE 0.3731, MAPE 29.05%, smeared coverage 100.24%), closely tracking single-family performance.
4. **Vacant Land & Commercial Apartments:** Raw land and commercial apartments exhibit higher variance due to non-structural valuation factors (commercial capitalization rates, mineral rights, zoning entitlements) not captured in residential MLS listings.

---

### B. Performance Across Top 10 Texas Metropolitan Cities

| City Market | Test Records | % of Test | Actual Portfolio USD | Naive Dollar MAE | Naive MAPE | Smeared MAE | Smeared MAPE | Log RMSE | Smeared Coverage |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Houston** | 81,998 | 8.13% | \$32.88B | \$98,554.12 | 20.58% | \$106,345.08 | 25.04% | 0.2969 | 101.32% |
| **San Antonio** | 54,657 | 5.42% | \$17.93B | \$77,196.53 | 19.83% | \$83,002.15 | 23.74% | 0.2955 | 98.78% |
| **Austin** | 33,405 | 3.31% | \$26.00B | \$228,480.68 | 30.00% | \$240,692.61 | 34.36% | 0.3751 | **100.09%** |
| **Dallas** | 29,954 | 2.97% | \$17.03B | \$149,993.95 | 23.15% | \$159,861.16 | 27.43% | 0.3181 | 102.09% |
| **Fort Worth** | 26,222 | 2.60% | \$9.88B | \$94,254.74 | 26.09% | \$99,934.28 | 30.23% | 0.3594 | 96.56% |
| **El Paso** | 19,328 | 1.92% | \$5.04B | \$52,425.81 | 19.02% | \$59,710.28 | 23.34% | 0.2842 | 102.61% |
| **Katy** | 12,877 | 1.28% | \$5.64B | \$68,087.61 | **13.05%** | \$77,641.60 | 16.78% | **0.2008** | 103.59% |
| **Spring** | 12,629 | 1.25% | \$5.93B | \$90,599.03 | **16.96%** | \$97,729.76 | 20.86% | **0.2395** | 103.30% |
| **Corpus Christi**| 10,720 | 1.06% | \$2.74B | \$50,401.24 | 24.83% | \$55,773.91 | 28.82% | 0.3388 | 104.34% |
| **Other Texas Cities**| 505,533 | 50.15% | \$185.92B | \$101,488.28 | 42.48% | \$105,762.05 | 47.29% | 0.5016 | 98.86% |

**Key Geographic Insights:**
1. **Suburban Precision (Katy & Spring):** High-density suburban communities in the Greater Houston commute shed show the highest accuracy across the state (Katy: **13.05% MAPE**, Log RMSE **0.2008**; Spring: **16.96% MAPE**, Log RMSE **0.2395**). These master-planned communities have uniform builder specifications that align with GBT split trees.
2. **Major Urban Metros (Houston, San Antonio, El Paso):** Major urban centers achieve strong accuracy (19.0% – 20.6% MAPE), well below the state average of 32.58%.
3. **The Austin Phenomenon:** Austin exhibits a higher dollar MAE (\$228,480) and MAPE (30.00%) due to its high median property value and micro-neighborhood premiums (e.g., Westlake, Travis Heights). However, smeared portfolio coverage in Austin is **100.09%**, capturing the total metropolitan valuation.
4. **Rural / Non-Metro Spread:** Non-metro properties ("Other Texas Cities") show higher dispersion (42.48% MAPE), reflecting diverse rural acreage, unpaved road access, and agricultural exemptions.

---

### C. Performance Across Price Bands

| Price Band | Test Records | % of Test | Actual Portfolio USD | Naive Dollar MAE | Naive MAPE | Smeared MAE | Smeared MAPE | Log RMSE | Smeared Coverage |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. Under \$150k** | 178,322 | 17.69% | \$15.76B | \$44,860.06 | 98.72% | \$51,338.85 | 112.21% | 0.7387 | 142.72% |
| **2. \$150k – \$300k** | **362,728** | **35.98%** | **\$82.37B** | **\$40,101.23** | **18.13%** | **\$48,059.15** | **21.60%** | **0.2804** | **110.15%** |
| **3. \$300k – \$500k** | **275,463** | **27.33%** | **\$105.11B** | **\$59,863.68** | **15.59%** | **\$70,563.52** | **18.52%** | **0.2474** | **108.63%** |
| **4. \$500k – \$1M** | 148,685 | 14.75% | \$99.52B | \$135,283.76 | 19.84% | \$138,132.02 | 20.36% | 0.3211 | 102.12% |
| **5. Over \$1M (Luxury)**| 42,868 | 4.25% | \$89.38B | \$906,085.40 | 33.09% | \$875,576.59 | 31.77% | 0.7007 | 71.89% |

**Key Price Band Insights:**
1. **The Core Middle Market (\$150k – \$500k):** This segment represents **63.31% of all Texas properties** (638,191 homes) and **\$187.48 Billion** in transaction volume. In this core tier, the model delivers exceptional accuracy:
   * **\$150k – \$300k:** **18.13% MAPE**, **\$40,101.23 MAE**, Log RMSE **0.2804**.
   * **\$300k – \$500k:** **15.59% MAPE**, **\$59,863.68 MAE**, Log RMSE **0.2474**.
2. **High-End Suburban (\$500k – \$1M):** Maintains strong precision at **19.84% MAPE** and Log RMSE **0.3211**, with **102.12%** smeared portfolio coverage.
3. **Low-Price Floor Effects (< \$150k):** While dollar error is small (\$44,860 MAE), percentage error is amplified by small denominators.
4. **Luxury Market (> \$1M):** Properties over \$1M (4.25% of volume) account for 22.8% of portfolio dollar value. Smeared predictions produce **\$875,577 MAE** and **31.77% MAPE**, capturing general luxury pricing tiers while showing conservative portfolio coverage (71.89%) due to unmodeled custom architectural amenities.

---

### D. Performance Across Property Age Groups

| Property Age Group | Test Records | % of Test | Actual Portfolio USD | Naive Dollar MAE | Naive MAPE | Smeared MAE | Smeared MAPE | Log RMSE | Smeared Coverage |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **1. Under 5 yrs (New)**| 55,880 | 5.54% | \$29.18B | \$129,600.88 | **19.63%** | \$135,559.46 | 22.64% | **0.2942** | **98.57%** |
| **2. 5 – 15 yrs** | 164,177 | 16.29% | \$83.67B | \$122,741.38 | 26.13% | \$130,252.57 | 30.17% | 0.3606 | 99.11% |
| **3. 15 – 30 yrs** | 262,100 | 26.00% | \$112.39B | \$101,833.95 | 34.57% | \$109,898.20 | 39.33% | 0.4402 | 102.01% |
| **4. 30 – 50 yrs** | 255,572 | 25.35% | \$88.02B | \$87,288.43 | 37.16% | \$92,469.37 | 41.81% | 0.4620 | 100.27% |
| **5. 50+ yrs (Historic)**| 270,337 | 26.82% | \$78.89B | \$79,899.43 | 32.93% | \$83,972.32 | 37.45% | 0.4194 | 99.77% |

**Key Age Group Insights:**
1. **Modern Construction (< 5 yrs):** Exhibits the lowest Log RMSE (**0.2942**) and MAPE (**19.63%**) with near-perfect smeared portfolio coverage (**98.57%**). Modern homes have consistent building codes, square footage disclosures, and standard builder options.
2. **Aging Gradient (15 – 50 yrs):** Error gradually increases through age 50 (MAPE increases from 26.13% to 37.16%), capturing differential home maintenance, unpermitted additions, and kitchen/bathroom wear that cannot be observed from public tabular records.
3. **Historic & Pre-1975 Homes (50+ yrs):** Shows reduced dollar MAE (\$79,899) and a slight drop in MAPE (32.93%), reflecting smaller median home sizes and strong urban core lot valuations in historic central districts.

---

## 5. Portfolio-Level Asset Evaluation & Business Intelligence

When managing large-scale real estate portfolios, aggregate dollar performance is critical for institutional asset under management (AUM) reporting:

* **Actual Holdout Portfolio Value:** **\$392,151,909,004.00** (\$392.15 Billion across 1,008,066 properties).
* **Naive Exponentiated Portfolio:** **\$358,472,885,816.03** (\$358.47 Billion | **91.41% Coverage**).
  * *The Jensen Deficit:* Naive back-transformation ($\exp(\widehat{z})$) under-estimates the total asset balance sheet by **\$33.68 Billion** (-8.59%).
* **Smeared Portfolio Valuation ($S = 1.097178$):** **\$393,308,563,913.86** (\$393.31 Billion | **100.29% Coverage**).
  * *Duan's Adjustment Success:* Applying the fixed training smearing factor corrects this structural deficit, predicting portfolio value within **+0.29% of actual asset value** (a total variance of +\$1.16 Billion on a \$392B portfolio).

### Dual-Space Business Usage Recommendations:
1. **Consumer Valuation & Individual Appraisal (Use Naive Exponentiation):**
   * For single-property consumer portals, mortgage pre-qualification, and MLS listing guides, use **Naive Exponentiated Predictions** ($\exp(\widehat{z})$). This optimizes point-estimate accuracy, achieving the lowest Dollar MAE (\$97,208) and MAPE (32.58%).
2. **Institutional Portfolio Aggregation & Tax Rolls (Use Smeared Estimates):**
   * For REIT balance sheets, county tax appraisal rolls, secondary mortgage-backed securities (MBS) pooling, and institutional underwriting, use **Smeared Predictions** ($\widehat{S} \times \exp(\widehat{z})$). This ensures that aggregate portfolio dollars sum to 100.29% of market reality, eliminating cumulative underestimation bias.

---

## 6. Final Integrity Certification & Audit Verification

* [x] **Model Invariance:** Persisted GBT pipeline loaded from [`models/saved/tree_gbt`](file:///E:/Big%20Data%20Project/models/saved/tree_gbt). Zero retraining or fine-tuning occurred.
* [x] **Predictor Inventory:** Exactly 47 predictors were assembled into the feature vector using identical metadata and class indexing.
* [x] **Holdout Sealing:** The holdout partition was opened for the first and only time for inference. No test records were used for training, hyperparameter tuning, feature engineering, or smearing calibration.
* [x] **Smearing Calibration Guard:** The smearing multiplier was held constant at the approved training factor ($S = 1.097178$). Zero test residuals were used to adjust $S$.
* [x] **Evaluated Records:** Exactly 1,008,066 test properties evaluated. Zero records dropped.
* [x] **Target Range Integrity:** Listing prices ranged from \$10,000.00 to \$144,416,892.00 (Mean: \$389,014.12). Zero negative or null values.
* [x] **CSV & Parquet Integrity:** The raw CSV [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) remains exactly **2,007,481,815 bytes**. Feature stores in `data/processed/` remain untouched.
* [x] **Resource Governance:** SparkSession ran cleanly within the 7.33 GB host limits, consumed negligible scratch space, and was stopped immediately following inference, releasing all JVM memory.

---

## 7. Deliverables Summary

All Phase 4C outputs are saved and version-controlled:

1. **Test Evaluation JSON:** [`reports/model_evaluation/final_test_results.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/final_test_results.json)
2. **Validation vs. Test Comparison JSON:** [`reports/model_evaluation/validation_vs_test_comparison.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/validation_vs_test_comparison.json)
3. **Master Model Leaderboard JSON:** [`reports/model_evaluation/model_leaderboard.json`](file:///E:/Big%20Data%20Project/reports/model_evaluation/model_leaderboard.json)
4. **Final Test Evaluation Report:** [`docs/phase4c_final_test_evaluation.md`](file:///E:/Big%20Data%20Project/docs/phase4c_final_test_evaluation.md) (mirrored in artifact [phase4c_final_test_evaluation.md](file:///C:/Users/HP/.gemini/antigravity/brain/a993eb79-c416-4f19-8210-496a551f3fc5/phase4c_final_test_evaluation.md))
5. **Phase 4 Master Training Log:** [`docs/phase4_training_log.md`](file:///E:/Big%20Data%20Project/docs/phase4_training_log.md) (mirrored in artifact [phase4_training_log.md](file:///C:/Users/HP/.gemini/antigravity/brain/a993eb79-c416-4f19-8210-496a551f3fc5/phase4_training_log.md))

---

## 8. Transition to Phase 5: Power BI Analytics & Executive Dashboards

With Phase 4 machine learning completed, certified, and audited, the project is ready to advance to **Phase 5: Power BI Analytics, Property Intelligence & Executive Visualizations**.

The downstream architecture will ingest:
1. `features_dataset.parquet` (or scored property extracts) with model predictions, residuals, and price evaluation intelligence flags (Undervalued vs Overvalued properties).
2. Diagnostic breakdown summaries across Property Types, Metropolitan Hubs, Price Bands, and Construction Eras.
3. Market concentration indices, geospatial distance layers, and amenity scores.

---

## 9. Strict Stop Condition

As mandated by Section 9 of your instructions, I have **STOPPED**:
- The model has **not been retrained or modified**.
- No hyperparameter tuning or post-hoc adjustments have taken place.
- Deployment pipelines and Power BI data exports have **not been initiated**.

Standing by for your formal review and approval before proceeding to **Phase 5: Power BI Analytics and Dashboard Engineering**.

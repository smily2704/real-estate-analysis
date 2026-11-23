# Evaluation Presentation Guide
## Real Estate Price Prediction and Property Evaluation Intelligence
### *Using Big Data Analytics, Apache Spark, Machine Learning, and Power BI*

**Prepared:** 2026-11-23 · **Status:** All pipeline phases complete · **All 4 dashboards working in Power BI Desktop 2.159.1231.0**

---

## 0. The 60-Second Summary (say this first)

> We took a **2 GB / 12.2 million-record Texas real-estate listing file**, ran it through a **distributed PySpark pipeline** — cleaning, feature engineering, model training and sealed holdout evaluation — and produced a **certified Gradient-Boosted Trees price model** that explains **75.69% of out-of-sample price variance** with a **$97,208 dollar MAE** on 1,008,066 never-seen properties.
>
> The model and its aggregates feed a **15-table Power BI star schema** that powers **four executive dashboards** covering **$3.92 trillion** of listed portfolio value across **10,088,402 properties**, **1,554 cities** and **254 counties**.
>
> Everything is reproducible from source, every number on every dashboard traces back to a certified artifact, and the raw dataset was never modified.

---

## 1. What the Project Is

| Item | Value |
|---|---|
| **Title** | Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI |
| **Raw dataset** | `realestatedataset-texas-2026-09.csv` (project root, untouched) |
| **Raw size** | 2,007,481,815 bytes (~1.87 GiB) |
| **Raw records** | ~12,198,915 listings · 30 columns |
| **Target variable** | `list_price` (USD) |
| **Cleaned population** | **10,088,402** properties · **$3,920,010,433,260** listed portfolio value |
| **Geography** | Texas metros — Houston, San Antonio, Austin, Dallas, Fort Worth, El Paso, Katy, Spring, Corpus Christi, Plano, Allen, McKinney … |
| **Stack** | PySpark 3.5 (ETL + MLlib) · Python 3.12 venv · Power BI Desktop (TMSL/`model.bim` + PBIP/PBIR) |

**Environment constraints worth mentioning (they shaped the engineering):**
- **7.33 GB RAM** host → Spark tuned to 3 GB driver/executor; all spill/shuffle redirected to `E:\` (`data/temp/`).
- Because of the memory ceiling, a **memory-optimized dual-tier strategy** was used: full-population *aggregates* for executive dashboards, plus a **curated 100,000-row stratified sample** for row-level valuation drill-down — instead of loading 10M rows into a report.
- Random Forest **genuinely failed with OOM**; that failure is disclosed, not hidden (see §5.3).

---

## 2. How Everything Works — End-to-End Pipeline

```
 ┌──────────────────────────────────────────────────────────────────────────┐
 │ STAGE 1  INGEST          src/spark_jobs/ingestion.py                    │
 │          Explicit 30-column schema → distributed read of 2 GB CSV       │
 └────────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
 ┌──────────────────────────────────────────────────────────────────────────┐
 │ STAGE 2  CLEAN            src/spark_jobs/cleaning.py                    │
 │          Outlier rules, imputation WITH missingness indicators,          │
 │          HOA/garage/AC handling, null strategy                           │
 │          → data/processed/cleaned_dataset.parquet  (10,088,402 rows)     │
 │          Logged: 849.84 s   [logs/pipeline.log]                          │
 └────────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
 ┌──────────────────────────────────────────────────────────────────────────┐
 │ STAGE 3  SPLIT            Train 8,072,998 | Val 1,007,338 | Test 1,008,066│
 │          Test partition SEALED — never touched during training/tuning    │
 └────────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
 ┌──────────────────────────────────────────────────────────────────────────┐
 │ STAGE 4  FEATURES         src/spark_jobs/feature_engineering.py         │
 │          Lookups (top-50 cities, price bands, age groups) derived from   │
 │          TRAIN ONLY → no leakage. StringIndexers fit on train only.      │
 │          → data/processed/features/   78 columns, 63 modeled features,   │
 │            0 NULLs / 0 NaNs.   Logged: 556.55 s                          │
 └────────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
 ┌──────────────────────────────────────────────────────────────────────────┐
 │ STAGE 5  TRAIN            src/ml/train_tree.py, train_linear.py         │
 │          5 candidates + 2 baselines on the TRAIN split (8.07M rows)     │
 │          → models/saved/   (MLlib PipelineModel checkpoints)             │
 └────────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
 ┌──────────────────────────────────────────────────────────────────────────┐
 │ STAGE 6  EVALUATE         src/ml/evaluation.py, evaluate_final_test.py  │
 │          (a) Validation leaderboard  → reports/model_evaluation/*.json   │
 │          (b) ONE sealed holdout evaluation of the champion               │
 │          (c) Duan smearing factor α = 1.097178 (training-derived, fixed) │
 │          → final_test_results.json, model_leaderboard.json               │
 └────────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
 ┌──────────────────────────────────────────────────────────────────────────┐
 │ STAGE 7  EXPORT           src/spark_jobs/export_powerbi_data.py         │
 │          Pre-aggregation into 15 governed CSVs (20.68 MB)                │
 │          + data/powerbi/export_manifest.json (row counts, schema, tier)  │
 │          **This is the boundary: Power BI never touches the 2 GB file.** │
 └────────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
 ┌──────────────────────────────────────────────────────────────────────────┐
 │ STAGE 8  SEMANTIC MODEL   *.Dataset/model.bim  (TMSL, compat 1606)      │
 │          15-table star schema · 6 dims + 9 facts · 15 M partitions      │
 │          7 relationships (D1) / 8 (D2–D4) · ~60 DAX measures            │
 └────────────────────────────────┬─────────────────────────────────────────┘
                                  ▼
 ┌──────────────────────────────────────────────────────────────────────────┐
 │ STAGE 9  REPORTS          *.Report/definition/  (PBIP + PBIR format)    │
 │          D1 (14 visuals) · D2 (15) · D3 (16) · D4 (15)  = 60 visuals    │
 └──────────────────────────────────────────────────────────────────────────┘
```

### Key architectural ideas to explain if asked

1. **Two-tier data strategy.** Tier 1 = full-population aggregates (city, county, property type, price band). Tier 2 = a **tail-enriched stratified 100,000-row sample** carrying per-property actual price, naive prediction and smeared prediction. This is what makes row-level valuation screening possible on a 7.33 GB machine.
2. **Star schema with deliberate disconnections.** `fact_county_summary`, `fact_metro_distance_gradient`, `fact_feature_importance` and `fact_subgroup_diagnostics` are **intentionally not joined** to `dim_geography`, because joining a county-grain fact to a city-grain dimension would create fan traps and non-additive rollups. County numbers are bridged instead with **DAX `TREATAS`**.
3. **Visual interaction decoupling.** Each dashboard explicitly sets slicer→visual interactions in `report.json` so a whole-county figure can never be silently filtered by a city slicer (and so certified KPI cards can never be polluted by exploratory slicers).
4. **Governed export boundary.** `export_manifest.json` records row count, column count, tier and population source for every CSV — so every dashboard number is traceable.

---

## 3. What Was Built — Deliverable Inventory

### 3.1 Code (`src/`)

| Path | Purpose |
|---|---|
| `src/config/config.py` | Paths, explicit PySpark schemas, Spark hardware tuning |
| `src/spark_jobs/ingestion.py` | Distributed ingestion with custom schema |
| `src/spark_jobs/cleaning.py` | Distributed data-quality & outlier cleaning |
| `src/spark_jobs/feature_engineering.py` | Spark ML transformers & feature assembling |
| `src/spark_jobs/export_powerbi_data.py` | Phase 5B governed CSV export (47 KB, the biggest job) |
| `src/ml/train_tree.py` · `train_linear.py` | Distributed training |
| `src/ml/evaluation.py` · `evaluate_final_test.py` | Metrics, leaderboard, sealed holdout eval |
| `src/ml/baselines.py` | Mean / median baseline predictors |
| `src/ml/audit_phase4c.py`, `src/spark_jobs/audit_*.py` | Independent verification scripts |
| `src/utils/logger.py` | Centralised pipeline logging → `logs/pipeline.log` |
| `tests/test_environment.py` · `test_spark_quick.py` | Environment / resource diagnostics |

### 3.2 Data artifacts

| Path | Content |
|---|---|
| `data/processed/cleaned_dataset.parquet` | 10,088,402 cleaned rows (34 files, ~689 MB) |
| `data/processed/train|val|test.parquet` | The three splits (test = sealed) |
| `data/processed/features/` | ML-ready feature store, 78 columns (73 files, ~2.0 GB) |
| `data/powerbi/*.csv` | **15 governed exports (20.68 MB)** — the Power BI source of truth |
| `data/powerbi/export_manifest.json` | Row counts, schemas, tiers, certified smearing factor |
| `data/powerbi/dax_measures.dax` | Full DAX measure library (4 folders) |
| `data/temp/` | Spark spill/shuffle (kept on E: by design) |

### 3.3 Model artifacts

| Path | Content |
|---|---|
| `models/saved/tree_gbt/` | **Champion** MLlib GBT PipelineModel |
| `models/saved/tree_decision_tree/`, `linear_regression_{ols,ridge,lasso}/` | Other candidates |
| `models/saved/*_parameters.json` | Hyperparameters as trained |

### 3.4 Reports (`powerbi/reports/`) — **this is what you demo**

| File | Note |
|---|---|
| `Dashboard1_Executive_Overview.pbip` + `.Report/` + `.Dataset/` | ✅ **Verified working** |
| `Dashboard2_Property_Valuation_Intelligence.pbip` + … | ✅ **Verified working** |
| `Dashboard3_Geographic_Market_Intelligence.pbip` + … | ✅ **Verified working** |
| `Dashboard4_Model_Performance_Risk_Analytics.pbip` + … | ✅ **Verified working** |
| `Dashboard*_*.pbix` / `.pbit` | Earlier packaged templates (dated 15–17 Nov) — **not** the verified artifacts |

> **Open the `.pbip` files.** That is the form that was refreshed, rendered, saved and re-opened end-to-end. In Power BI Desktop: **File → Open Report → `Dashboard*_*.pbip`**, or double-click the `.pbip`.

### 3.5 Documentation (`docs/`) — 30 documents, ~560 KB

Grouped by what they prove:

| Claim you want to make | Document that proves it |
|---|---|
| "Here's the overall plan & completion" | `final_project_completion_report.md` |
| "The raw data is documented" | `data_dictionary.md`, `phase5_data_dictionary.md` |
| "Cleaning was rigorous" | `phase2b_cleaning_report.md`, `phase2b_final_audit.md`, `cleaning_decisions_report.md` |
| "Features were built without leakage" | `phase3_feature_engineering_report.md`, `phase3_final_audit.md` |
| "Training was set up correctly" | `phase4a_training_setup.md`, `phase4_training_log.md` |
| "The test set was sealed and evaluated once" | `phase4c_pretest_audit.md`, **`phase4c_final_test_evaluation.md`** |
| "The EDA was done" | `exploratory_data_analysis_report.md` |
| "The Power BI data model is sound" | `phase5_powerbi_architecture.md`, `phase5b_export_report.md`, **`phase5c_data_model.md`** |
| "Every DAX measure is specified" | **`phase5c_dax_measure_library.md`** (35 KB) |
| "Each dashboard is specified & audited" | `phase5d_dashboard{1,2,3,4}_report.md` + `_plan.md` + `_data_audit.md` |
| "Everything was delivered & fixed" | `scratch/DELIVERY_REPORT_20261123.md`, `scratch/CHANGELOG.md` |
| **This guide** | `docs/EVALUATION_PRESENTATION_GUIDE.md` |

---

## 4. The Four Dashboards — What to Show

All four share the **Executive Navy & Teal** design system, a 1280×720 canvas, a governance header banner and a governance footer.

### D1 — Executive Market Overview *(14 visuals)*
**Audience:** C-suite / investment committee. **Population:** full 10,088,402.

| KPI Card | Renders | Audited value |
|---|---|---|
| TOTAL PROPERTIES | `10.09M` | 10,088,402 |
| TOTAL LISTED PORTFOLIO VALUE | `$3.92T` | $3,920,010,433,260 |
| AVERAGE LISTING PRICE | `$388,566` | $388,566.04 |
| SMEARING-ADJUSTED PORTFOLIO COVERAGE | `100.37%` | $3,934,394,617,316 / $3,920,010,433,260 |

**Visuals:** 3 slicers (City / Price Band / Property Type) · Property-type distribution · Price distribution across 5 approved tiers · **Portfolio Reconciliation (Actual vs. Naive vs. Smeared)** · Top 10 Texas cities by listing count · Average vs. median price by property type · governance footer.

**The talking point:** *the reconciliation chart.* Naive exponentiation of log predictions gives **$3.586T — a −$334.1B gap (91.48% coverage)**. Applying the fixed training-derived **Duan smearing factor α = 1.0972** restores **100.37%** balance-sheet parity. This is the single best "we understood the statistics" moment in the whole project.

**Also quotable:** under-$300k homes = **53.64% of inventory but only 25.03% of equity**; >$500k = **18.99% of listings but 48.09% ($1.885T) of capital**.

---

### D2 — Property Valuation Intelligence *(15 visuals)*
**Audience:** analysts screening deals. **Population:** curated 100,000-property sample (portfolio value $120,434,315,491).

| KPI Card | Value |
|---|---|
| PROPERTIES ANALYZED | 100,000 |
| AVG ACTUAL PRICE (MEDIAN $284,500) | $1,204,343 |
| AVG MODEL VALUE (NAIVE $387,945) | $425,645 |
| UNDERVALUED SIGNALS (> +10%) | 33,967 (33.97%) |
| OVERVALUED PROPERTIES (< −10%) | 36,090 (36.09%) |

**Visuals:** 4 slicers (Valuation Status / Property Type / City / Price Band) · Opportunity Screening Distribution (5 tiers) · **Valuation Deviation % Histogram (naive basis, 10 bins)** · Actual vs. smeared estimate by property type · **13-column Property Valuation Explorer table** (address, beds, baths, sqft, actual, naive, smeared, dev $, dev %, status).

**The talking point:** this is the *row-level* product of the ML model — every property carries an actual price and a model price, and the 5 opportunity tiers reconcile exactly to 100,000 (22,324 + 11,643 + 29,943 + 14,750 + 21,340). The histogram reconciles exactly too (10 bins = 100,000).

**Be ready to explain:** the sample average ($1.20M) is far above the median ($284,500) because the sample is **deliberately tail-enriched** — it over-represents luxury/trophy properties so valuation error in the expensive tail is visible rather than averaged away.

---

### D3 — Geographic Market Intelligence *(16 visuals)*
**Audience:** market expansion / spatial strategy. **Population:** full 10,088,402.

| KPI Card | Value |
|---|---|
| Texas Cities | **1,554** |
| Texas Counties | **254** |
| Mapped Listings | **10,075,721** |
| Avg Listing Price (mapped) | **$388,529** |
| Highest-Priced Enclave | **Highland Park: $4.09M** |

**Visuals:** 4 slicers (Metro Commute Shed / Urban vs. Rural / County / City) · **Texas property bubble map** (lat/lng, sized by listing count) · Top 10 cities by listing volume · **Metro distance-decay gradient** (5 distance bands) · Urban vs. rural market share donut · Top 10 whole-county bars (via `TREATAS`) · governance footer.

**The talking points:**
- **Statewide reconciliation is exact:** full population, feature store, splits and macro facts all reconcile with **$0.00 variance** to $3,920,010,433,260.
- **Why 10,075,721 ≠ 10,088,402:** 12,681 listings have unmapped/out-of-state geography — disclosed, not silently dropped.
- **Why 1,554 not 1,555:** 1,554 is the physical row count; VertiPaq injects one runtime `(Blank)` member for 192 unmapped rural-hamlet records. (An earlier draft said 1,555 — the audited number is **1,554**.)
- **Travis County = 415,699 listings** vs **Austin city = 333,685** — the deliberate reason county and city grains are decoupled.

---

### D4 — Model Performance & Risk Analytics *(15 visuals)*
**Audience:** model risk / technical reviewers. **This is your ML credibility dashboard.**

| KPI Card | Value |
|---|---|
| Certified Test Log RMSE | **0.4215** |
| Certified Test R² | **75.69%** |
| Certified Test Dollar MAE | **$97,208.26** |
| Certified Test Dollar MAPE | **32.58%** |
| Certified Test Smeared Coverage | **100.29%** |

**Visuals:** 2 slicers (Model Family / Subgroup Dimension) · certified-champion status badge · 5 KPI cards · **Model Leaderboard table (7 completed + Random Forest `FAILED (OOM)`)** · **Feature Importance bar (47 features)** · Validation-vs-Test generalization panel · **Subgroup Diagnostics column chart (28 subgroups)** · risk-governance callout · non-appraisal disclosure footer.

**The talking points:**
- **Sealed test set, evaluated once** on 1,008,066 never-seen properties.
- **Validation vs. test gap < 0.3%** (Log RMSE 0.4226 → 0.4215, −0.27%; MAPE 32.70% → 32.58%, −0.36%) → strong observed generalization *without* claiming proof of zero leakage.
- **Random Forest failed with a real OOM** on this 7.33 GB host — it is shown as `FAILED (OOM)` with null metrics. **Zero fabricated numbers.**
- **Top features:** `sqft` 24.11%, `lot_sqft` 9.36%, `property_type` 8.71%, `top_city` 8.14%, `dist_to_nearest_metro` 6.39%.
- Sub-$150k band and manufactured/land types are the weakest segments — disclosed as risk, not hidden.

---

## 5. Machine Learning Results (the numbers to quote)

### 5.1 Champion model — Gradient-Boosted Trees Regressor

| Metric | Validation split (N = 1,007,338) | **Sealed holdout test (N = 1,008,066)** |
|---|---|---|
| Log RMSE | 0.4226 | **0.4215** |
| Log MAE | 0.2552 | **0.2549** |
| Log R² | 0.7555 | **0.7569 (75.69%)** |
| Dollar MAE | $97,136.59 | **$97,208.26** |
| Dollar RMSE | $786,471.85 | **$635,425.68** |
| Dollar MAPE | 32.70% | **32.58%** |
| Naive portfolio coverage | 91.43% | **91.41%** |
| **Duan smearing factor** | 1.097178 | **1.097178** (fixed, training-derived) |
| **Smeared portfolio coverage** | 100.31% | **100.29%** |

*Training time: 3,107 s. Evaluation: 39.7 s. Source: `reports/model_evaluation/final_test_results.json`.*

**Why dollar RMSE differs so much between splits ($786k vs $635k):** the validation split contains a $451.2M trophy ranch; the test split's max is $144.4M. Squaring dollar errors magnifies extreme tail outliers — robust log metrics are barely affected (−0.27%). Explain this proactively; it's a sign of rigor, not a problem.

### 5.2 Full leaderboard (validation split)

| Rank | Model | Log RMSE | Log R² | Dollar MAPE | Status |
|---|---|---|---|---|---|
| 1 | **Gradient-Boosted Trees** | **0.4226** | **0.7555** | **32.70%** | **CHAMPION_CERTIFIED** |
| 2 | Decision Tree | 0.4800 | 0.6846 | 39.38% | COMPLETED |
| 3 | OLS Linear | 0.5772 | 0.5439 | 58.15% | COMPLETED |
| 4 | Ridge (L2) | 0.5885 | 0.5260 | 57.40% | COMPLETED |
| 5 | Lasso (L1) | 0.5908 | 0.5222 | 61.17% | COMPLETED |
| 6 | Baseline: Mean | 0.8547 | 0.0000 | 100.95% | COMPLETED |
| 7 | Baseline: Median | 0.8565 | −0.0042 | 106.41% | COMPLETED |
| — | Random Forest | — | — | — | **FAILED (OOM)** |

*Versus the mean baseline: **Log RMSE cut 50.6%** (0.8547 → 0.4226) and **dollar MAPE cut from 100.95% → 32.70%** (a 67.6% reduction).*

### 5.3 Random Forest OOM — how to talk about it

> "Random Forest with 50 trees to depth 12 exhausted the 4 GB JVM driver heap during distributed leaf-split histogram accumulation on a 7.33 GB machine. We recorded it as `FAILED (OOM)` with null metrics rather than reporting a number we didn't get. It's visible on the D4 leaderboard."

This is a **strength** — an evaluator who sees an honest failure row will trust the other rows.

### 5.4 Duan smearing (the statistics highlight)

Log-space models predict *geometric* means. Naively exponentiating gives a **systematic −8.6% undercount** of portfolio value ($3.586T vs $3.920T). The **Duan smearing factor α = 1.097178**, derived from training residuals and **frozen** (never re-tuned), lifts smeared coverage from **91.41% → 100.29%**. It is applied consistently in the CSV exports, the DAX measures and both D1/D2.

---

## 6. Demo Run-of-Show (~12 minutes)

### Before the session
1. Close memory-heavy apps (only ~7.33 GB RAM total).
2. Launch **Power BI Desktop** from the taskbar/start menu. *One instance at a time — do not open two reports simultaneously.*
3. Have `docs/` open in a file explorer as your evidence trail.

### Minute-by-minute

| Time | What | Say |
|---|---|---|
| 0:00 | **Slide / verbal: the problem** | 2 GB, 12.2M raw Texas listings; goal = predict price + produce valuation intelligence at portfolio scale on a 7.33 GB laptop. |
| 1:00 | **Show the raw file in Explorer** | `realestatedataset-texas-2026-09.csv`, 2,007,481,815 bytes, untouched. |
| 1:30 | **Show `logs/pipeline.log`** | Point at `CORRECTED PIPELINE COMPLETED … 849.84 SECONDS` and `PHASE 3 … 556.55 SECONDS`, and the split line `Train=8,072,998, Val=1,007,338, Test=1,008,066`. |
| 2:30 | **Show `data/powerbi/export_manifest.json`** | 15 files, 20.68 MB, certified smearing factor 1.097178 — the governed boundary. |
| 3:00 | **Open D1 `.pbip`** | Wait for render. Walk the 4 KPI cards → slicers → **portfolio reconciliation chart** (the −$334.1B → 100.37% story). Cross-filter: click "Houston" in the city slicer and watch the whole page respond. |
| 5:00 | **Open D2 `.pbip`** | Show the 5 opportunity tiers, the deviation histogram, then **scroll the 13-column explorer table** — this is one row per property with actual vs. model price. |
| 6:30 | **Open D3 `.pbip`** | Bubble map + top-10 cities. Select **Travis** county → show the county bar filters while city visuals stay decoupled. Quote 1,554 / 254 / 10,075,721 / $388,529. |
| 8:00 | **Open D4 `.pbip`** | **The ML credibility moment.** 5 KPI cards → leaderboard (point at the `FAILED (OOM)` row) → feature importance → subgroup diagnostics → generalization panel (<0.3% gap). |
| 10:30 | **Show the docs** | Open `phase4c_final_test_evaluation.md` and `phase5c_dax_measure_library.md` — "every number has a specification behind it." |
| 11:30 | **Close** | Close reports one at a time. |

### Live interactions that always impress
- **D1:** click a city slicer item → every visual cross-filters.
- **D2:** set *Valuation Status = High Opportunity* → the explorer table and all KPIs update.
- **D3:** pick a county → the whole-county bar filters but the city-grain visuals deliberately do not (explain *why*).
- **D4:** set *Model Family = Linear Regression* on the slicer → the leaderboard filters but the **certified champion KPI cards do not move** (explain: certified benchmarks are decoupled from exploratory slicing by design).

### Optional live refresh
Home → **Refresh** takes ~30–60 s and reloads the 15 CSVs. It is safe to run **once**, on **one** report at a time. If you refresh, let it finish before opening another report.

---

## 7. Anticipated Questions & Answers

| Question | Answer |
|---|---|
| **Why not feed the 2 GB file straight into Power BI?** | 7.33 GB RAM. We pre-aggregate in Spark into 15 governed CSVs (20.68 MB) plus one curated 100k sample. Same insight, ~100× less memory. |
| **Isn't the 100k sample biased?** | It's **deliberately tail-enriched** and labelled as *exploratory* everywhere. All headline portfolio numbers come from the **full 10,088,402 population**, not the sample. |
| **How do you know there's no data leakage?** | All lookups (top-50 cities, price bands, age groups) and all `StringIndexer`s are fit on the **training partition only**. `phase3_final_audit.md` and `phase4c_pretest_audit.md` document the checks. We claim *strong observed generalization*, not proof of zero leakage. |
| **Was the test set used for tuning?** | No. It was sealed, then evaluated **once** for the champion. `phase4c_final_test_evaluation.md` records it. |
| **Why is R² only 75.69%?** | Prices have a heavy luxury tail (max $144M in test). On the log scale we explain 75.69% of variance; in dollar terms MAPE is 32.58% and portfolio coverage is 100.29%. |
| **Why is the sample average price ($1.2M) so high?** | Tail-enriched sampling by design; the statewide average is $388,566 and the sample median is $284,500. |
| **Why is D1's average ($388,566) different from D3's ($388,529)?** | D1 = all 10,088,402 statewide; D3 = only the 10,075,721 geographically mapped listings. Difference = 12,681 unmapped listings, disclosed on D3. |
| **Why 1,554 cities and not 1,555?** | 1,554 physical rows; VertiPaq adds one runtime `(Blank)` member for 192 unmapped rural-hamlet records. |
| **Why do 4 tables have no relationships?** | Joining a county-grain fact to a city-grain dimension creates fan traps and non-additive rollups. They're bridged with `TREATAS` or read as standalone measures. |
| **What about the Random Forest?** | It OOM'd on this hardware. Shown as `FAILED (OOM)` with null metrics. No fabricated numbers anywhere. |
| **Is this a legal appraisal?** | No. Every dashboard footer carries a **non-appraisal disclosure** (not TREC/USPAP/FIRREA licensed). |
| **Can it be reproduced?** | Yes — stages are logged, hyperparameters are in `models/saved/*_parameters.json`, exports are in `export_manifest.json`, and all backups are timestamped under `scratch/`. |

---

## 8. Known Limitations (disclose these yourself — it builds credibility)

1. **Hardware ceiling.** 7.33 GB RAM forced the dual-tier strategy and caused the Random Forest OOM.
2. **Sample vs. population.** D2 runs on a 100k tail-enriched sample; D1/D3 on full population. Never mix them in one sentence.
3. **Dollar RMSE split gap** (19.21%) driven by a $451.2M outlier in validation — robust log metrics unaffected.
4. **Sub-$150k weakness.** Dollar MAPE ~98.7% in the lowest price band; coverage 130%. Disclosed on D4.
5. **Smearing assumes approximate homoscedasticity.** α is fixed at 1.097178 — correct on average, not per-property.
6. **No live API/frontend yet.** `src/backend/app.py` and `frontend/` are documented placeholders for a future serving phase.
7. **`.pbix`/`.pbit` files are earlier templates** (15–17 Nov). The **verified** artifacts are the `.pbip` projects.
8. **D1 declares 7 relationships, D2–D4 declare 8** — D1 predates the R8 price-band→sample relationship. By design, not a defect; D1 renders all values correctly.

---

## 9. Files to Have Open During the Demo

```
E:\Big Data Project\
├── realestatedataset-texas-2026-09.csv        ← "this is the raw input, untouched"
├── logs\pipeline.log                          ← "proof the pipeline ran"
├── data\powerbi\export_manifest.json          ← "the governed boundary"
├── reports\model_evaluation\final_test_results.json   ← "the certified metrics"
├── docs\
│   ├── EVALUATION_PRESENTATION_GUIDE.md       ← this file
│   ├── final_project_completion_report.md
│   ├── phase4c_final_test_evaluation.md
│   ├── phase5c_data_model.md
│   ├── phase5c_dax_measure_library.md
│   └── phase5d_dashboard{1..4}_report.md
├── powerbi\reports\
│   ├── Dashboard1_Executive_Overview.pbip     ← OPEN THIS
│   ├── Dashboard2_Property_Valuation_Intelligence.pbip
│   ├── Dashboard3_Geographic_Market_Intelligence.pbip
│   └── Dashboard4_Model_Performance_Risk_Analytics.pbip
└── scratch\
    ├── DELIVERY_REPORT_20261123.md            ← "what was verified and how"
    └── CHANGELOG.md                           ← "every change, timestamped"
```

---

## 10. One-Paragraph Closing Statement

> "This project took a 2 GB, 12.2-million-record raw file through a fully logged Spark pipeline — schema-controlled ingestion, leakage-safe feature engineering, five-model benchmarking against two baselines, and a single sealed holdout evaluation — to produce a certified Gradient-Boosted Trees valuation model with 75.69% out-of-sample R² and 100.29% portfolio-value coverage after Duan smearing correction. The model's outputs are exported through a governed 15-table manifest into a Power BI star schema that drives four working dashboards covering $3.92 trillion of listed value across 10.09 million properties, 1,554 cities and 254 counties. Every number on every visual traces back to a certified artifact, every failure — including a genuine Random Forest out-of-memory event — is disclosed rather than hidden, and the source dataset has not been modified."

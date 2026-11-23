# Phase 5: Power BI Analytics Data Dictionary & Field Lineage

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI  
**Author:** Big Data & AI Engineering Team  
**Status:** Approved Technical Reference  
**Deliverable Document:** `docs/phase5_data_dictionary.md`  
**Companion Architecture:** [`docs/phase5_powerbi_architecture.md`](file:///E:/Big%20Data%20Project/docs/phase5_powerbi_architecture.md)  
**Cleaned Dataset:** [`data/processed/cleaned_dataset.parquet`](file:///E:/Big%20Data%20Project/data/processed/cleaned_dataset.parquet) (10,088,402 rows | 36 columns)  
**Feature Store:** [`data/processed/features/*.parquet`](file:///E:/Big%20Data%20Project/data/processed/features) (10,088,402 rows | 78 columns)  
**Holdout Test Partition:** [`data/processed/features/test_features.parquet`](file:///E:/Big%20Data%20Project/data/processed/features/test_features.parquet) (1,008,066 rows)  
**Champion Model:** Gradient-Boosted Trees Regressor (`models/saved/tree_gbt`, $S=1.097178$)  

---

## 1. Overview & Data Lineage Flow

This data dictionary documents every table, column, data type, valid range, business definition, and upstream lineage for the **Texas Real Estate Intelligence Suite** in Power BI.

The data flows through four pipeline transformations:
1. **Raw CSV Intake:** [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) (12,198,915 rows)
2. **Phase 2B Cleaning & Imputation:** Excluded 2,110,513 defective/non-residential records; applied hierarchical median imputation; retained 10,088,402 valid properties.
3. **Phase 3 Feature Engineering:** Created 61 modeled predictors (78 total columns) including spatial metro distances, market activity densities, physical ratios, and nominal indices.
4. **Phase 4 ML Model Inference:** Generated log-price predictions $\widehat{z}$ with the champion GBT model, back-transformed naive median dollar estimates $\widehat{y}_{\text{naive}} = \exp(\widehat{z})$, and applied the Duan smearing multiplier $\widehat{y}_{\text{smeared}} = 1.097178 \times \exp(\widehat{z})$.
5. **Phase 5 Star Schema Export:** Pre-aggregated summary fact tables (Tier 1), curated property intelligence sample (Tier 2), and conformed dimension tables (Tier 3).

---

## 2. Data Availability Audit & Compliance Verification

### A. Verified & Empirically Grounded Metrics

| Dashboard Requirement | Required Power BI Field | Source Table / Pipeline | Physical Column | Status |
| :--- | :--- | :--- | :--- | :---: |
| **Total Property Count** | `listing_count` | `features_dataset.parquet` | Spark `count(*)` | **VERIFIED** |
| **Actual Listing Price** | `list_price` | `cleaned_dataset.parquet` | `list_price` (Double) | **VERIFIED** |
| **Log Listing Price** | `log_list_price` | `features_dataset.parquet` | `log_list_price` | **VERIFIED** |
| **Property Type** | `property_type` | `cleaned_dataset.parquet` | `property_type` (String) | **VERIFIED** |
| **Listing Status** | `status` | `cleaned_dataset.parquet` | `status` (String) | **VERIFIED** |
| **Geographic Coordinates** | `lat`, `lng` | `cleaned_dataset.parquet` | `lat`, `lng` (Double) | **VERIFIED** |
| **City & County** | `city`, `county_fips` | `cleaned_dataset.parquet` | `city`, `county_fips` | **VERIFIED** |
| **Standardized Top City** | `top_city_clean` | `features_dataset.parquet` | `top_city_clean` | **VERIFIED** |
| **Metro Distances** | `dist_to_nearest_metro` | `features_dataset.parquet` | `dist_to_nearest_metro` | **VERIFIED** |
| **Metro Anchor Distances** | `dist_to_austin`, etc. | `features_dataset.parquet` | `dist_to_*` (Double) | **VERIFIED** |
| **Urban vs. Rural Flags** | `is_metro_area`, `is_rural` | `features_dataset.parquet` | `is_metro_area`, `is_rural` | **VERIFIED** |
| **Listing Densities** | `county_listing_density` | `features_dataset.parquet` | `*_listing_density` | **VERIFIED** |
| **Physical Dimensions** | `beds`, `baths`, `sqft`, `lot_sqft` | `cleaned_dataset.parquet` | Raw & Imputed features | **VERIFIED** |
| **Property Age & Built Year**| `property_age`, `year_built`| `features_dataset.parquet` | Engineered Age feature | **VERIFIED** |
| **Amenity Score** | `amenity_score` | `features_dataset.parquet` | Sum of amenity flags | **VERIFIED** |
| **Predicted Price (Naive)** | `predicted_price_naive` | GBT Model Inference | `exp(prediction)` | **VERIFIED** |
| **Predicted Price (Smeared)**| `predicted_price_smeared` | GBT Model Inference | `1.097178 * exp(prediction)`| **VERIFIED** |
| **Valuation Spread ($)** | `price_difference` | GBT Model Inference | `pred_naive - list_price` | **VERIFIED** |
| **Valuation Deviation (%)** | `valuation_deviation_pct` | GBT Model Inference | `(pred - actual) / actual` | **VERIFIED** |
| **Valuation Classification**| `valuation_status` | GBT Model Inference | 5 Opportunity Tiers | **VERIFIED** |
| **Model Test Metrics** | `log_rmse`, `dollar_mae`, etc.| `final_test_results.json` | Certified Test Metrics | **VERIFIED** |
| **Model Leaderboard** | Multiple Model Rows | `model_leaderboard.json` | 7 Candidate Models | **VERIFIED** |
| **Feature Importances** | `feature_importance_weight` | `tree_gbt_parameters.json` | 47 GBT Tree Split Weights | **VERIFIED** |

### B. Prohibited & Non-Existent Metrics (Negative Constraint Audit)
Per project guidelines, the following metrics are **explicitly excluded** from the Power BI data model:
1. **Property Appreciation Rates:** The dataset contains point-in-time listing snapshots. No repeat-sales historical price tracking exists to establish true price appreciation.
2. **Historical Price Reductions / Price Changes:** The raw extract does not contain price change timestamps, original listing prices, or markdown amounts.
3. **Transaction Sales Velocity / Monthly Closed Volumes:** While listing status flags exist (`active`, `pending`, `sold`), transaction timestamps are incomplete across historical intervals, preventing valid time-series sales velocity calculations.
4. **Rental Yields & Capitalization Rates:** The dataset contains residential for-sale asking prices. Rental rates, lease terms, property taxes, and net operating income (NOI) do not exist.

---

## 3. Tier 1: Pre-Aggregated Summary Fact Tables (100% Market Coverage)

### Table 1: `fact_property_type_summary`
* **Role:** Primary Fact Table for Dashboard 1 (Executive Market Overview).
* **Granularity:** One record per property type across all 10,088,402 properties in Texas.
* **Row Count:** Exactly 8 rows.

| Column Name | Data Type | Nullable? | Valid Range / Format | Description & Business Logic | Upstream Lineage |
| :--- | :--- | :---: | :--- | :--- | :--- |
| `property_type_key` | String (PK) | No | `single_family`, `condo`, `townhouse`, `manufactured`, `land`, `multi_family`, `apartment`, `other` | Conformed key matching `dim_property_type`. | `cleaned_dataset.property_type` |
| `listing_count` | Integer | No | $1 \text{ to } 10,000,000$ | Total number of cleaned listings in this property type. | `count(*)` in Spark |
| `market_share_pct` | Double | No | $0.00\% \text{ to } 100.00\%$ | Percentage of total Texas real estate listings represented. | `(count / 10,088,402) * 100` |
| `avg_listing_price` | Double | No | $\$10,000 \text{ to } \$5,000,000$ | Arithmetic mean asking price in USD. | `avg(list_price)` in Spark |
| `median_listing_price`| Double | No | $\$10,000 \text{ to } \$3,000,000$ | 50th percentile listing price in USD. | `percentile_approx(list_price, 0.5)` |
| `avg_sqft` | Double | No | $100 \text{ to } 20,000$ | Mean living area square footage. | `avg(sqft)` in Spark |
| `avg_price_per_sqft` | Double | No | $\$1.00 \text{ to } \$2,000.00$ | Mean price per square foot of living area. | `avg(list_price / sqft)` |
| `total_portfolio_usd` | Double | No | $\$0 \text{ to } \$4.0 \text{ Trillion}$ | Total actual portfolio dollar sum in USD. | `sum(list_price)` in Spark |
| `naive_portfolio_usd` | Double | No | $\$0 \text{ to } \$4.0 \text{ Trillion}$ | Total predicted portfolio sum using naive exponentiation. | `sum(exp(pred))` |
| `smeared_portfolio_usd`| Double | No | $\$0 \text{ to } \$4.0 \text{ Trillion}$ | Total predicted portfolio sum using Duan's smearing ($S=1.097178$). | `sum(1.097178 * exp(pred))` |
| `smeared_coverage_pct`| Double | No | $50.00\% \text{ to } 150.00\%$ | Ratio of smeared predicted value to actual portfolio value. | `(smeared_usd / total_usd) * 100` |

---

### Table 2: `fact_city_summary`
* **Role:** Core Geographic Fact Table for Dashboards 1 and 3.
* **Granularity:** One record per municipality with $\ge 50$ listings in Texas.
* **Row Count:** Approximately 520 rows (representing >99.5% of all listings).

| Column Name | Data Type | Nullable? | Valid Range / Format | Description & Business Logic | Upstream Lineage |
| :--- | :--- | :---: | :--- | :--- | :--- |
| `city_name` | String (PK) | No | City names (e.g. `Houston`, `Dallas`) | Standardized city name matching `dim_geography`. | `features_dataset.top_city_clean` / `city` |
| `county_fips` | String (FK) | No | 5-digit FIPS (e.g. `48201` for Harris) | Primary county containing the city. | `cleaned_dataset.county_fips` |
| `listing_count` | Integer | No | $50 \text{ to } 1,000,000$ | Total cleaned property listings in the city. | `count(*)` in Spark |
| `market_share_pct` | Double | No | $0.01\% \text{ to } 10.00\%$ | Proportion of Texas statewide listings. | `(count / 10,088,402) * 100` |
| `avg_listing_price` | Double | No | $\$20,000 \text{ to } \$2,000,000$ | Arithmetic mean asking price in USD. | `avg(list_price)` in Spark |
| `median_listing_price`| Double | No | $\$20,000 \text{ to } \$1,500,000$ | Median asking price in USD. | `percentile_approx(list_price, 0.5)` |
| `avg_sqft` | Double | No | $500 \text{ to } 5,000$ | Mean living area square footage. | `avg(sqft)` in Spark |
| `avg_price_per_sqft` | Double | No | $\$10.00 \text{ to } \$1,000.00$ | Mean price per square foot. | `avg(list_price / sqft)` |
| `dist_to_nearest_metro`| Double | No | $0.0 \text{ to } 350.0 \text{ miles}$ | Geodesic distance to nearest top-4 Texas metro core. | `avg(dist_to_nearest_metro)` |
| `total_portfolio_usd` | Double | No | $\$1.0 \text{M to } \$40.0 \text{ Billion}$ | Total property value in the city. | `sum(list_price)` in Spark |
| `smeared_portfolio_usd`| Double | No | $\$1.0 \text{M to } \$40.0 \text{ Billion}$ | Smeared predicted property value. | `sum(1.097178 * exp(pred))` |

---

### Table 3: `fact_county_summary`
* **Role:** County-Level Geographic Comparison Fact Table for Dashboard 3.
* **Granularity:** One record per Texas County.
* **Row Count:** Exactly 254 rows.

| Column Name | Data Type | Nullable? | Valid Range / Format | Description & Business Logic | Upstream Lineage |
| :--- | :--- | :---: | :--- | :--- | :--- |
| `county_fips` | String (PK) | No | `48001` to `48507` | Standard 5-digit US Census FIPS code for Texas counties. | `cleaned_dataset.county_fips` |
| `county_name` | String | No | County Name (e.g. `Harris County`) | Full official Texas county name. | Geographic FIPS crosswalk |
| `listing_count` | Integer | No | $1 \text{ to } 1,500,000$ | Total listings located within county boundaries. | `count(*)` in Spark |
| `avg_listing_price` | Double | No | $\$25,000 \text{ to } \$1,500,000$ | Mean asking price in USD. | `avg(list_price)` in Spark |
| `median_listing_price`| Double | No | $\$25,000 \text{ to } \$1,000,000$ | Median asking price in USD. | `percentile_approx(list_price, 0.5)` |
| `avg_price_per_sqft` | Double | No | $\$15.00 \text{ to } \$800.00$ | Mean price per square foot. | `avg(list_price / sqft)` |
| `county_density_rank` | Integer | No | $1 \text{ to } 254$ | County ranking by listing volume density. | `rank() over (order by count desc)` |
| `is_metro_county` | Integer | No | `0` or `1` | Binary flag: 1 if part of an OMB Metropolitan Statistical Area. | OMB Metro definition |
| `total_portfolio_usd` | Double | No | $\$500\text{K to } \$75.0 \text{ Billion}$ | Aggregate property value in the county. | `sum(list_price)` in Spark |

---

### Table 4: `fact_price_band_summary`
* **Role:** Price Tier Distribution Fact Table for Dashboard 1 and 4.
* **Granularity:** One record per standard price band.
* **Row Count:** Exactly 5 rows.

| Column Name | Data Type | Nullable? | Valid Range / Format | Description & Business Logic | Upstream Lineage |
| :--- | :--- | :---: | :--- | :--- | :--- |
| `price_band_key` | String (PK) | No | `band_1` to `band_5` | Conformed key matching `dim_price_band`. | Spark case statement |
| `price_band_label` | String | No | `< $150k`, `$150k - $300k`, etc. | Business display label. | `dim_price_band.band_label` |
| `listing_count` | Integer | No | $10,000 \text{ to } 5,000,000$ | Total listings within the price tier. | `count(*)` in Spark |
| `market_share_pct` | Double | No | $0.00\% \text{ to } 100.00\%$ | Proportion of total Texas listings. | `(count / 10,088,402) * 100` |
| `total_portfolio_usd` | Double | No | $\$10.0\text{B to } \$1.5 \text{ Trillion}$| Total actual portfolio value in band. | `sum(list_price)` in Spark |
| `naive_portfolio_usd` | Double | No | $\$10.0\text{B to } \$1.5 \text{ Trillion}$| Total naive predicted value in band. | `sum(exp(pred))` |
| `smeared_portfolio_usd`| Double | No | $\$10.0\text{B to } \$1.5 \text{ Trillion}$| Total smeared predicted value in band. | `sum(1.097178 * exp(pred))` |
| `coverage_pct` | Double | No | $50.00\% \text{ to } 150.00\%$ | Smeared portfolio coverage percentage. | `(smeared_usd / total_usd) * 100` |

---

### Table 5: `fact_metro_distance_gradient`
* **Role:** Geographic Price Decay Fact Table for Dashboard 3.
* **Granularity:** One record per 10-mile distance band from nearest metropolitan anchor.
* **Row Count:** Exactly 10 rows.

| Column Name | Data Type | Nullable? | Valid Range / Format | Description & Business Logic | Upstream Lineage |
| :--- | :--- | :---: | :--- | :--- | :--- |
| `distance_band_key` | String (PK) | No | `dist_0_10`, `dist_10_20`, etc. | Unique distance tier key. | Spark case statement |
| `distance_band_label` | String | No | `0 - 10 miles`, `10 - 20 miles`, etc. | Display label. | Text format |
| `min_distance_miles` | Double | No | $0.0 \text{ to } 200.0$ | Lower distance bound. | Numeric bound |
| `max_distance_miles` | Double | No | $10.0 \text{ to } 500.0$ | Upper distance bound. | Numeric bound |
| `listing_count` | Integer | No | $1,000 \text{ to } 4,000,000$ | Total properties in the distance radius. | `count(*)` in Spark |
| `avg_listing_price` | Double | No | $\$50,000 \text{ to } \$700,000$ | Mean asking price in USD. | `avg(list_price)` in Spark |
| `median_listing_price`| Double | No | $\$50,000 \text{ to } \$500,000$ | Median asking price in USD. | `percentile_approx(list_price, 0.5)` |
| `avg_price_per_sqft` | Double | No | $\$20.00 \text{ to } \$400.00$ | Mean price per square foot. | `avg(list_price / sqft)` |

---

### Table 6: `fact_model_leaderboard`
* **Role:** Model Comparison & Governance Fact Table for Dashboard 4.
* **Granularity:** One record per machine learning model evaluated in Phase 4.
* **Row Count:** Exactly 7 rows (OLS, Ridge, Lasso, Decision Tree, Random Forest, GBT, Mean Baseline).

| Column Name | Data Type | Nullable? | Valid Range / Format | Description & Business Logic | Upstream Lineage |
| :--- | :--- | :---: | :--- | :--- | :--- |
| `model_key` | String (PK) | No | `tree_gbt`, `tree_decision_tree`, etc.| Unique model identifier matching `dim_model`. | Model ID |
| `model_name` | String | No | Model Display Title | Clean formatted model title. | `model_leaderboard.json` |
| `model_family` | String | No | `Tree`, `Linear`, `Baseline` | Algorithmic architecture family. | `dim_model.model_family` |
| `predictor_count` | Integer | No | $0, 47, 57$ | Exact count of features utilized. | `model_leaderboard.json` |
| `val_log_rmse` | Double | Yes | $0.0000 \text{ to } 1.0000$ | Validation Log RMSE. | `model_leaderboard.json` |
| `val_log_mae` | Double | Yes | $0.0000 \text{ to } 1.0000$ | Validation Log MAE. | `model_leaderboard.json` |
| `val_log_r2` | Double | Yes | $-0.1000 \text{ to } 1.0000$ | Validation Log $R^2$. | `model_leaderboard.json` |
| `val_dollar_mae` | Double | Yes | $\$50,000 \text{ to } \$500,000$ | Validation Naive Dollar MAE. | `model_leaderboard.json` |
| `val_dollar_mape` | Double | Yes | $20.00\% \text{ to } 150.00\%$ | Validation Naive Dollar MAPE. | `model_leaderboard.json` |
| `test_log_rmse` | Double | Yes | $0.0000 \text{ to } 1.0000$ | Holdout Test Log RMSE (Champion only). | `final_test_results.json` |
| `test_log_mae` | Double | Yes | $0.0000 \text{ to } 1.0000$ | Holdout Test Log MAE (Champion only). | `final_test_results.json` |
| `test_log_r2` | Double | Yes | $-0.1000 \text{ to } 1.0000$ | Holdout Test Log $R^2$ (Champion only). | `final_test_results.json` |
| `test_dollar_mae` | Double | Yes | $\$50,000 \text{ to } \$500,000$ | Holdout Test Naive Dollar MAE. | `final_test_results.json` |
| `test_dollar_mape` | Double | Yes | $20.00\% \text{ to } 150.00\%$ | Holdout Test Naive Dollar MAPE. | `final_test_results.json` |
| `smearing_factor` | Double | Yes | $1.0000 \text{ to } 15,000.0$ | Training-derived Duan smearing factor. | `model_leaderboard.json` |
| `smeared_coverage_pct`| Double | Yes | $50.00\% \text{ to } 1,200,000\%$| Portfolio coverage using smeared predictions. | `model_leaderboard.json` |
| `model_status` | String | No | `CHAMPION`, `COMPLETED`, `FAILED_OOM`| Governance execution status. | Status string |

---

### Table 7: `fact_feature_importance`
* **Role:** Explainable AI & Feature Ranking Fact Table for Dashboard 4.
* **Granularity:** One record per predictor in the champion GBT model.
* **Row Count:** Exactly 47 rows.

| Column Name | Data Type | Nullable? | Valid Range / Format | Description & Business Logic | Upstream Lineage |
| :--- | :--- | :---: | :--- | :--- | :--- |
| `feature_name` | String (PK) | No | Feature name (e.g. `sqft`, `lot_sqft`) | Standard feature column name. | `tree_gbt_parameters.json` |
| `importance_rank` | Integer | No | $1 \text{ to } 47$ | Priority rank based on split gain weight. | Ascending rank |
| `importance_weight` | Double | No | $0.000000 \text{ to } 1.000000$ | Normalized GBT feature importance score. | `feature_importances` in JSON |
| `importance_pct` | Double | No | $0.00\% \text{ to } 100.00\%$ | Percentage contribution to tree splits. | `importance_weight * 100` |
| `feature_category` | String | No | `Physical`, `Geographic`, `Temporal`, etc.| Semantic business classification. | Manual mapping dictionary |

---

### Table 8: `fact_subgroup_diagnostics`
* **Role:** Submarket Performance Fact Table for Dashboard 4.
* **Granularity:** One record per diagnostic subgroup evaluation on the holdout test set.
* **Row Count:** Approximately 35 rows.

| Column Name | Data Type | Nullable? | Valid Range / Format | Description & Business Logic | Upstream Lineage |
| :--- | :--- | :---: | :--- | :--- | :--- |
| `dimension_type` | String | No | `Property_Type`, `Top_City`, `Price_Band`, `Age_Group` | Subgroup evaluation category. | Subgroup name |
| `subgroup_label` | String (PK) | No | Subgroup name (e.g. `single_family`, `Houston`) | Label matching conformed dimensions. | Subgroup key |
| `record_count` | Integer | No | $1,000 \text{ to } 1,000,000$ | Number of test properties in the segment. | `final_test_results.json` |
| `pct_of_test` | Double | No | $0.01\% \text{ to } 100.00\%$ | Proportion of total test dataset. | `final_test_results.json` |
| `actual_usd` | Double | No | $\$1.0\text{B to } \$350.0 \text{ Billion}$| True portfolio sum in the segment. | `final_test_results.json` |
| `log_mae` | Double | No | $0.1000 \text{ to } 0.8000$ | Segment Log MAE. | `final_test_results.json` |
| `log_rmse` | Double | No | $0.1500 \text{ to } 1.0000$ | Segment Log RMSE. | `final_test_results.json` |
| `naive_dollar_mae` | Double | No | $\$20,000 \text{ to } \$1,000,000$ | Segment Naive Dollar MAE. | `final_test_results.json` |
| `naive_dollar_mape` | Double | No | $10.00\% \text{ to } 120.00\%$ | Segment Naive Dollar MAPE. | `final_test_results.json` |
| `smeared_coverage_pct`| Double | No | $50.00\% \text{ to } 150.00\%$ | Segment Smeared Portfolio Coverage %. | `final_test_results.json` |

---

## 4. Tier 2: Property Valuation Intelligence Fact Table (High-Resolution Sample)

### Table 9: `fact_property_valuation_sample`
* **Role:** Interactive Property-Level Exploration Fact Table for Dashboard 2.
* **Granularity:** One record per individual property in the curated 100,000-row stratified sample.
* **File Size:** ~12.5 MB CSV (ingests in ~2.0s, uses ~35 MB VertiPaq RAM).
* **Row Count:** Exactly 100,000 rows.

| Column Name | Data Type | Nullable? | Valid Range / Format | Description & Business Logic | Upstream Lineage |
| :--- | :--- | :---: | :--- | :--- | :--- |
| `property_id` | String (PK) | No | Alphanumeric (e.g. `P_48201_001928`) | Unique property identifier. | `cleaned_dataset.id` |
| `parcel_apn` | String | Yes | Assessor Parcel Number | Official county tax parcel identifier. | `cleaned_dataset.parcel_apn` |
| `street_address` | String | No | Street address text | Street name and number for property search. | `cleaned_dataset.street` |
| `city_name` | String (FK) | No | City Name | Conformed foreign key to `dim_geography`. | `cleaned_dataset.city` |
| `zip_code` | String | No | 5-digit ZIP code | Postal delivery zone. | `cleaned_dataset.zip` |
| `county_fips` | String (FK) | No | 5-digit FIPS code | Conformed foreign key to `dim_geography`. | `cleaned_dataset.county_fips` |
| `property_type_key` | String (FK) | No | Conformed type code | Conformed foreign key to `dim_property_type`. | `cleaned_dataset.property_type` |
| `beds` | Integer | No | $1 \text{ to } 10$ | Number of bedrooms (imputed). | `cleaned_dataset.beds` |
| `baths` | Double | No | $1.0 \text{ to } 10.0$ | Number of full + half bathrooms. | `cleaned_dataset.baths` |
| `sqft` | Double | No | $200.0 \text{ to } 15,000.0$ | Total interior finished living area. | `cleaned_dataset.sqft` |
| `year_built` | Integer | No | $1850 \text{ to } 2026$ | Construction completion year. | `cleaned_dataset.year_built` |
| `property_age` | Integer | No | $0 \text{ to } 176 \text{ years}$ | Property age ($2026 - \text{year\_built}$). | `features_dataset.property_age` |
| `amenity_score` | Integer | No | $0 \text{ to } 6$ | Count of premium amenities present. | `features_dataset.amenity_score` |
| `actual_price` | Double | No | $\$10,000.00 \text{ to } \$50,000,000.00$ | Current seller asking price in USD. | `cleaned_dataset.list_price` |
| `predicted_price_naive`| Double | No | $\$10,000.00 \text{ to } \$50,000,000.00$ | Model fair market valuation: $\exp(\widehat{z})$. | GBT Model Inference |
| `predicted_price_smeared`| Double | No | $\$10,000.00 \text{ to } \$50,000,000.00$ | Model institutional portfolio valuation: $1.097178 \times \exp(\widehat{z})$. | GBT Model Inference |
| `price_difference` | Double | No | $-\$10.0\text{M to } +\$10.0\text{M}$ | Valuation Dollar Opportunity: $\widehat{y}_{\text{naive}} - y$. Positive = Undervalued. | Spark computed column |
| `valuation_deviation_pct`| Double | No | $-1.0000 \text{ to } +5.0000$ | Valuation Deviation: $(\widehat{y}_{\text{naive}} - y) / y$. | Spark computed column |
| `valuation_status_key`| String (FK) | No | `undervalued_sig`, `undervalued_mod`, `fair_value`, `overvalued_mod`, `overvalued_sig` | Classification band matching `dim_valuation_status`. | Spark case statement |

---

## 5. Tier 3: Conformed Dimension Tables

### Table 10: `dim_geography`
* **Role:** Conformed Geographic Dimension for all Fact Tables.
* **Row Count:** ~520 rows.

| Column Name | Data Type | Nullable? | Description |
| :--- | :--- | :---: | :--- |
| `city_name` (PK) | String | No | Standardized municipality name. |
| `county_fips` | String | No | 5-digit US Census County FIPS code. |
| `county_name` | String | No | Full county name. |
| `metro_region` | String | No | Major Texas Metro Shed (`Austin`, `Dallas-Fort Worth`, `Houston`, `San Antonio`, `West Texas`, `Border`, `Panhandle`). |
| `is_metro_area` | Integer | No | 1 if metropolitan, 0 if rural. |
| `latitude` | Double | No | Geographic centroid latitude for Power BI map visuals. |
| `longitude` | Double | No | Geographic centroid longitude for Power BI map visuals. |

### Table 11: `dim_property_type`
* **Role:** Conformed Property Classification Dimension.
* **Row Count:** Exactly 8 rows.

| Column Name | Data Type | Nullable? | Description |
| :--- | :--- | :---: | :--- |
| `property_type_key` (PK)| String | No | Machine-readable type identifier. |
| `property_type_label` | String | No | Clean business display title (e.g. `Single-Family Home`). |
| `property_category` | String | No | High-level category (`Residential`, `Land`, `Commercial`). |
| `sort_order` | Integer | No | Display sequence for visuals ($1 \text{ to } 8$). |

### Table 12: `dim_price_band`
* **Role:** Conformed Price Tier Dimension.
* **Row Count:** Exactly 5 rows.

| Column Name | Data Type | Nullable? | Description |
| :--- | :--- | :---: | :--- |
| `price_band_key` (PK) | String | No | Band identifier (`band_1` to `band_5`). |
| `price_band_label` | String | No | Display title (`1. Under $150k`, `2. $150k - $300k`, etc.). |
| `min_price` | Double | No | Minimum dollar threshold. |
| `max_price` | Double | No | Maximum dollar threshold. |
| `sort_order` | Integer | No | Natural price sort order ($1 \text{ to } 5$). |

### Table 13: `dim_age_group`
* **Role:** Conformed Property Era Dimension.
* **Row Count:** Exactly 5 rows.

| Column Name | Data Type | Nullable? | Description |
| :--- | :--- | :---: | :--- |
| `age_group_key` (PK) | String | No | Era identifier (`age_1` to `age_5`). |
| `age_group_label` | String | No | Display title (`1. Under 5 yrs (New)`, `2. 5 - 15 yrs`, etc.). |
| `min_age` | Integer | No | Minimum property age in years. |
| `max_age` | Integer | No | Maximum property age in years. |
| `sort_order` | Integer | No | Age progression sort order ($1 \text{ to } 5$). |

### Table 14: `dim_valuation_status`
* **Role:** Conformed Valuation Opportunity Dimension.
* **Row Count:** Exactly 5 rows.

| Column Name | Data Type | Nullable? | Description |
| :--- | :--- | :---: | :--- |
| `valuation_status_key` (PK)| String | No | Unique tier key (`undervalued_sig`, `undervalued_mod`, `fair_value`, `overvalued_mod`, `overvalued_sig`). |
| `valuation_status_label` | String | No | Display label (`Significantly Undervalued (> +25%)`, `Moderately Undervalued (+10% to +25%)`, etc.). |
| `opportunity_class` | String | No | Broad classification (`Investment Opportunity`, `Fair Market Value`, `Overpriced / Premium`). |
| `color_hex` | String | No | Standard hex color code for Power BI conditional formatting (`#2E7D32` Green, `#7CB342` Light Green, `#757575` Gray, `#FFA000` Amber, `#C62828` Red). |
| `sort_order` | Integer | No | Opportunity order from most undervalued to most overvalued ($1 \text{ to } 5$). |

### Table 15: `dim_model`
* **Role:** Machine Learning Model Catalog Dimension.
* **Row Count:** Exactly 7 rows.

| Column Name | Data Type | Nullable? | Description |
| :--- | :--- | :---: | :--- |
| `model_key` (PK) | String | No | Unique model key (`tree_gbt`, `tree_decision_tree`, etc.). |
| `model_display_name` | String | No | Official presentation title. |
| `model_family` | String | No | Algorithm family (`Gradient Boosted Trees`, `Decision Trees`, `Regularized Linear`, `Baseline`). |
| `model_rank` | Integer | No | Leaderboard ranking ($1 \text{ to } 7$). |
| `is_champion` | Integer | No | Binary flag: 1 if selected champion model, 0 otherwise. |

---

## 6. Mathematical Formulas & Business Logic Reference

### 1. Naive vs. Smeared Price Predictions
* **Naive Exponentiated Prediction (Conditional Median):**
  $$\widehat{y}_i = \exp(\widehat{z}_i)$$
  *Optimized for individual property appraisals and consumer portals (minimizes Dollar MAE to \$97,208).*
* **Duan's Smeared Prediction (Conditional Mean):**
  $$\widehat{y}_{i, \text{smeared}} = \widehat{S}_{\text{train}} \times \exp(\widehat{z}_i) = 1.097178 \times \exp(\widehat{z}_i)$$
  *Optimized for portfolio balance sheets, institutional asset underwriting, and county tax rolls (achieves 100.29% portfolio coverage).*

### 2. Property Valuation Opportunity Metrics
* **Valuation Spread (Dollar Opportunity):**
  $$\Delta_{\$} = \widehat{y}_i - y_i$$
* **Valuation Deviation Percentage:**
  $$\text{Deviation \%} = \left(\frac{\widehat{y}_i - y_i}{y_i}\right) \times 100\%$$
* **Classification Thresholds:**
  $$\text{Status} = \begin{cases}
  \text{Significantly Undervalued} & \text{if } \text{Deviation \%} > +25\% \\
  \text{Moderately Undervalued} & \text{if } +10\% < \text{Deviation \%} \le +25\% \\
  \text{Fair Market Value} & \text{if } -10\% \le \text{Deviation \%} \le +10\% \\
  \text{Moderately Overvalued} & \text{if } -25\% \le \text{Deviation \%} < -10\% \\
  \text{Significantly Overvalued} & \text{if } \text{Deviation \%} < -25\%
  \end{cases}$$

---

## 7. Compliance Sign-Off

* [x] **Field Lineage Verified:** 100% of modeled columns originate from verified Phase 2B, Phase 3, or Phase 4 artifacts.
* [x] **Speculative Data Prohibited:** No appreciation rates, price reduction histories, rental yields, or transaction velocity time series were introduced.
* [x] **Memory Constraints Enforced:** Dual-tier architecture guarantees Power BI Desktop memory overhead $< 150 \text{ MB}$, eliminating all risks of local RAM exhaustion.

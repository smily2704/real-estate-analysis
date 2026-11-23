# Phase 5C.1: Power BI Data Model Architecture & Relationship Specification

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI  
**Document ID:** `docs/phase5c_data_model.md`  
**Execution Timestamp:** 2026-11-12  
**Status:** Certified Architecture & Relationship Specification (Version 2.0 — Fully Reconciled)  

---

## Executive Summary

Phase 5C.1 establishes the finalized **Data Model Architecture, Relationship Topology, and Table Inventory** for the Power BI reporting layer. 

Following technical review, this specification definitively resolves five key modeling considerations:
1. **Disconnected Subgroup Diagnostics:** Removed all proposed inactive physical relationships (R8–R11) to eliminate polymorphic multi-grain schema conflicts; designed a pure DAX dynamic filtering strategy using `dimension_type` and `subgroup_label`.
2. **Explicit Disconnected Fact Table Strategy:** Defined precise DAX filtering rules for `fact_county_summary` (using type-safe `TREATAS` on matching `county_fips`), `fact_metro_distance_gradient` (self-contained spatial benchmark), and `fact_feature_importance` (dedicated model diagnostic).
3. **Alignment with the Original Four-Dashboard Structure:**
   - **Dashboard 1: Executive Overview**
   - **Dashboard 2: Property Valuation Intelligence (including investment screening)**
   - **Dashboard 3: Geographic Market Intelligence**
   - **Dashboard 4: Model Performance & Governance**
4. **Unmatched Geography Handling:** Formally documented Power BI engine handling of unmatched/null rural hamlet listings (192 records out of 100k) to guarantee zero property record loss and zero valuation distortion.
5. **Final Physical Relationship Model:** Enforces exactly **7 active, single-direction physical relationships** with zero Many-to-Many joins, zero circular dependencies, and complete isolation of the three underlying data universes.

---

## 1. Table Inventory & Classification Matrix

The 15 exported CSV files in [`data/powerbi/`](file:///e:/Big%20Data%20Project/data/powerbi/) are organized into four architectural tiers:

```
========================================================================================================================
FINAL POWER BI TABLE INVENTORY & CLASSIFICATION MATRIX
========================================================================================================================
Table Name                          Tier / Role            Rows   Cols   Primary Key / Grain     Model Status
------------------------------------------------------------------------------------------------------------------------
dim_geography.csv                   Dimension (Tier 3)    1,554      7   city_name               Active Dimension
dim_property_type.csv               Dimension (Tier 3)        8      4   property_type_key       Active Dimension
dim_price_band.csv                  Dimension (Tier 3)        5      5   price_band_key          Active Dimension
dim_valuation_status.csv            Dimension (Tier 3)        5      5   valuation_status_key    Active Dimension
dim_model.csv                       Dimension (Tier 3)        8      5   model_key               Active Dimension
dim_age_group.csv                   Dimension (Tier 3)        5      5   age_group_key           Disconnected Dimension
------------------------------------------------------------------------------------------------------------------------
fact_city_summary.csv               Macro Fact (Tier 1)   1,554     11   city_name               Active Fact
fact_property_type_summary.csv      Macro Fact (Tier 1)       8     11   property_type_key       Active Fact
fact_price_band_summary.csv         Macro Fact (Tier 1)       5      8   price_band_key          Active Fact
fact_model_leaderboard.csv          ML Fact (Tier 1)          7     21   model_key               Active Fact
fact_property_valuation_sample.csv  Micro Fact (Tier 2) 100,000     21   property_id             Active Fact
------------------------------------------------------------------------------------------------------------------------
fact_county_summary.csv             Macro Fact (Tier 1)     365     10   county_fips             Disconnected Fact (DAX TREATAS)
fact_metro_distance_gradient.csv    Macro Fact (Tier 1)       5      8   distance_band_key       Disconnected Fact (Self-Contained)
fact_feature_importance.csv         ML Fact (Tier 1)         47      5   feature_name            Disconnected Fact (Self-Contained)
fact_subgroup_diagnostics.csv       ML Fact (Tier 1)         28     14   Composite Key           Disconnected Fact (DAX Dynamic)
========================================================================================================================
TOTALS: 15 Files | 103,596 Records | 20.68 MB uncompressed | Compresses to ~4.5 MB in VertiPaq in-memory storage
```

---

## 2. Final Physical Relationship Specification

### 2.1 The Seven Active Physical Relationships

The model relies strictly on **7 active, single-direction (`Dimension` $\rightarrow$ `Fact`)** relationships. Every active relationship connects a unique primary key on the dimension side (`1`) to a valid foreign key on the fact side (`*` or `1`):

| # | Fact Table (Many Side) | Foreign Key Column | Dimension Table (One Side) | Primary Key Column | Cardinality | Cross-Filter Direction | Relationship Status | Business & Dashboard Usage |
| :-: | :--- | :--- | :--- | :--- | :---: | :---: | :---: | :--- |
| **R1** | `fact_property_valuation_sample` | `property_type_key` | `dim_property_type` | `property_type_key` | Many-to-One (`* : 1`) | Single (`Dim` $\rightarrow$ `Fact`) | **Active** | Filters 100k sample by Property Type in Dashboards 2 & 3. |
| **R2** | `fact_property_valuation_sample` | `city_name` | `dim_geography` | `city_name` | Many-to-One (`* : 1`) | Single (`Dim` $\rightarrow$ `Fact`) | **Active** | Filters 100k sample by Metro Region, County, or City in Dashboards 2 & 3. |
| **R3** | `fact_property_valuation_sample` | `valuation_status_key`| `dim_valuation_status` | `valuation_status_key` | Many-to-One (`* : 1`) | Single (`Dim` $\rightarrow$ `Fact`) | **Active** | Slices 100k sample by Undervalued/Overvalued tiers in Dashboard 2. |
| **R4** | `fact_property_type_summary` | `property_type_key` | `dim_property_type` | `property_type_key` | One-to-One (`1 : 1`) | Single (`Dim` $\rightarrow$ `Fact`) | **Active** | Slices full-state portfolio totals by Property Type in Dashboard 1. |
| **R5** | `fact_city_summary` | `city_name` | `dim_geography` | `city_name` | One-to-One (`1 : 1`) | Single (`Dim` $\rightarrow$ `Fact`) | **Active** | Slices macro city metrics, metro regions, coordinates in Dashboards 1 & 3. |
| **R6** | `fact_price_band_summary` | `price_band_key` | `dim_price_band` | `price_band_key` | One-to-One (`1 : 1`) | Single (`Dim` $\rightarrow$ `Fact`) | **Active** | Slices macro price band distributions in Dashboard 1. |
| **R7** | `fact_model_leaderboard` | `model_key` | `dim_model` | `model_key` | Many-to-One (`* : 1`) | Single (`Dim` $\rightarrow$ `Fact`) | **Active** | Slices ML leaderboard and model metadata in Dashboard 4. |

### 2.2 Relationship Architecture Diagram

```mermaid
erDiagram
    %% ===================================================
    %% CONFORMED DIMENSIONS (ACTIVE IN PHYSICAL MODEL)
    %% ===================================================
    dim_geography {
        string city_name PK "Unique City Name (1,554)"
        int county_fips "5-digit FIPS code"
        string county_name "Texas County Name"
        string metro_region "Metro Commute Shed"
        int is_metro_area "Metro Flag (0/1)"
        float latitude "Centroid Latitude"
        float longitude "Centroid Longitude"
    }

    dim_property_type {
        string property_type_key PK "Internal Key (8)"
        string property_type_label "Display Label"
        string property_category "Residential / Commercial"
        int sort_order "Sort Sequence (1-8)"
    }

    dim_price_band {
        string price_band_key PK "Band Key (5)"
        string price_band_label "Display Bracket"
        float min_price "Lower Bound USD"
        float max_price "Upper Bound USD"
        int sort_order "Sort Sequence (1-5)"
    }

    dim_valuation_status {
        string valuation_status_key PK "Status Key (5)"
        string valuation_status_label "Display Label"
        string opportunity_class "Investment Tier"
        string color_hex "Brand Hex Color"
        int sort_order "Sort Sequence (1-5)"
    }

    dim_model {
        string model_key PK "Model Key (8)"
        string model_display_name "Model Full Title"
        string model_family "Algorithm Family"
        int model_rank "Leaderboard Rank"
        int is_champion "Champion Flag (0/1)"
    }

    %% ===================================================
    %% CONNECTED FACT TABLES (ACTIVE PHYSICAL RELATIONSHIPS)
    %% ===================================================
    fact_property_valuation_sample {
        string property_id PK "Property ID (100k)"
        string city_name FK "City Name"
        string property_type_key FK "Property Type Key"
        string valuation_status_key FK "Valuation Status Key"
        float actual_price "Actual Listing Price USD"
        float predicted_price_naive "Model-Estimated Value USD"
        float predicted_price_smeared "Smearing-Adjusted Value USD"
        float price_difference "Valuation Delta USD"
        float valuation_deviation_pct "Deviation %"
    }

    fact_property_type_summary {
        string property_type_key FK "Property Type Key"
        int listing_count "Cleaned Listings"
        float total_portfolio_usd "Actual Portfolio USD"
        float naive_portfolio_usd "Naive Estimate USD"
        float smeared_portfolio_usd "Smeared Estimate USD"
        float smeared_coverage_pct "Smeared Coverage %"
    }

    fact_city_summary {
        string city_name FK "City Identifier"
        int listing_count "Cleaned Listings"
        float avg_listing_price "Mean Price USD"
        float median_listing_price "Median Price USD"
        float total_portfolio_usd "Actual Portfolio USD"
        float smeared_portfolio_usd "Smeared Estimate USD"
    }

    fact_price_band_summary {
        string price_band_key FK "Price Band Key"
        int listing_count "Cleaned Listings"
        float total_portfolio_usd "Actual Portfolio USD"
        float smeared_portfolio_usd "Smeared Estimate USD"
        float smeared_coverage_pct "Smeared Coverage %"
    }

    fact_model_leaderboard {
        string model_key FK "Model Key"
        float val_log_rmse "Validation RMSE"
        float test_log_rmse "Holdout Test RMSE"
        float test_dollar_mae "Holdout Dollar MAE"
        float test_smeared_coverage_pct "Holdout Smeared Coverage"
    }

    %% ===================================================
    %% ACTIVE CONNECTIONS (ALL SINGLE DIRECTION: DIM -> FACT)
    %% ===================================================
    dim_property_type ||--o{ fact_property_valuation_sample : "R1: filters (Active * : 1)"
    dim_geography ||--o{ fact_property_valuation_sample : "R2: filters (Active * : 1)"
    dim_valuation_status ||--o{ fact_property_valuation_sample : "R3: filters (Active * : 1)"

    dim_property_type ||--|| fact_property_type_summary : "R4: filters (Active 1 : 1)"
    dim_geography ||--|| fact_city_summary : "R5: filters (Active 1 : 1)"
    dim_price_band ||--|| fact_price_band_summary : "R6: filters (Active 1 : 1)"
    dim_model ||--o{ fact_model_leaderboard : "R7: filters (Active * : 1)"
```

---

## 3. Disconnected Table Governance & DAX Strategy

To preserve architectural purity, exactly **5 tables remain disconnected from the physical relationship graph**. Their filtering, slicing, and visualization strategies are defined below:

```
========================================================================================================================
DISCONNECTED TABLES GOVERNANCE & INTEGRATION STRATEGY
========================================================================================================================
Disconnected Table Name             Role / Grain         Integration Strategy         DAX Technique / Mechanism
------------------------------------------------------------------------------------------------------------------------
fact_subgroup_diagnostics.csv       ML Subgroups (28)    Decoupled Diagnostic Table  Slicer on dimension_type + dynamic DAX
fact_county_summary.csv             County Macro (365)   Dynamic Context Transfer     TREATAS on integer county_fips
fact_metro_distance_gradient.csv    Distance Bands (5)   Self-Contained Benchmark     Direct axis binding (distance_band_label)
fact_feature_importance.csv         Feature Weights (47) Self-Contained Diagnostics   Direct axis binding + category slicer
dim_age_group.csv                   Vintage Tiers (5)    Conformed Classification     DAX SWITCH / Dynamic segmentation
========================================================================================================================
```

### 3.1 `fact_subgroup_diagnostics` (Resolved Issue 1)
* **Architectural Rationale:** `fact_subgroup_diagnostics` contains 28 rows spanning 4 distinct business dimensions:
  - 8 Property Types (`apartment`, `condo`, `land`, `manufactured`, `multi_family`, `other`, `single_family`, `townhouse`)
  - 10 Top Cities (`Houston`, `San Antonio`, `Austin`, `Dallas`, `Fort Worth`, `El Paso`, `Katy`, `Spring`, `Corpus Christi`, `other_city`)
  - 5 Price Bands (`1. Under $150k` to `5. Over $1M`)
  - 5 Age Groups (`1. Under 5 yrs (New)` to `5. 50+ yrs`)
  All labels reside in the single column `subgroup_label`. Creating physical relationships from four separate dimensions into this one column would create an invalid polymorphic schema. Proposed relationships R8–R11 are **completely removed**.
* **DAX Implementation Strategy in Dashboard 4:**
  1. **Native Visual Filtering (Recommended):** Visuals displaying subgroup accuracy use `fact_subgroup_diagnostics[dimension_type]` as a top-level slicer or visual page filter. Slicing by `dimension_type = "Property Type"` cleanly isolates the 8 property type rows without cross-dimensional contamination.
  2. **Dynamic Cross-Slicing DAX Measure:** If an analyst selects a property type, city, price band, or age group from a conformed dimension slicer on another page, a dynamic measure harvests the selected value and retrieves the exact holdout metric:
     ```dax
     Diagnostic Holdout MAPE = 
     VAR SelectedType = SELECTEDVALUE(dim_property_type[property_type_key])
     VAR SelectedCity = SELECTEDVALUE(dim_geography[city_name])
     VAR SelectedBand = SELECTEDVALUE(dim_price_band[price_band_label])
     RETURN
         IF(
             ISINSCOPE(fact_subgroup_diagnostics[subgroup_label]),
             -- Inside the subgroup table visual: evaluate native row context
             SELECTEDVALUE(fact_subgroup_diagnostics[naive_dollar_mape]),
             -- In an external KPI card: dynamically harvest context
             CALCULATE(
                 MAX(fact_subgroup_diagnostics[naive_dollar_mape]),
                 FILTER(
                     ALL(fact_subgroup_diagnostics),
                     (fact_subgroup_diagnostics[dimension_type] = "Property Type" && fact_subgroup_diagnostics[subgroup_label] = SelectedType) ||
                     (fact_subgroup_diagnostics[dimension_type] = "Top Cities"    && fact_subgroup_diagnostics[subgroup_label] = SelectedCity) ||
                     (fact_subgroup_diagnostics[dimension_type] = "Price Bands"   && fact_subgroup_diagnostics[subgroup_label] = SelectedBand)
                 )
             )
         )
     ```

### 3.2 `fact_county_summary` (Resolved Issue 2)
* **Architectural Rationale:** In `dim_geography`, each record is a city. Because a Texas county contains multiple cities, `county_fips` is non-unique in `dim_geography` (e.g. Harris County appears over 30 times). Joining on `county_fips` would create an invalid Many-to-Many join.
* **DAX Implementation Strategy in Dashboard 3:**
  - Both `dim_geography[county_fips]` and `fact_county_summary[county_fips]` are integer data types with identical semantic meaning (Federal Information Processing Standard county code).
  - When filtering by `metro_region` or `county_name` in a geographic slicer, the county-level portfolio measures use type-safe `TREATAS`:
    ```dax
    County Filtered Portfolio Value = 
    CALCULATE(
        SUM(fact_county_summary[total_portfolio_usd]),
        TREATAS(VALUES(dim_geography[county_fips]), fact_county_summary[county_fips])
    )
    ```
  - For county choropleth maps and density ranking bar charts, visuals bind directly to `fact_county_summary[county_name]` and `fact_county_summary[county_density_rank]`.

### 3.3 `fact_metro_distance_gradient` (Resolved Issue 2)
* **Architectural Rationale:** Pre-computed macroeconomic summary analyzing how average prices and price-per-sqft decay as distance from the nearest metropolitan center increases (`<10 mi`, `10-25 mi`, `25-50 mi`, `50-100 mi`, `>100 mi`).
* **Implementation Strategy in Dashboard 3:**
  - Operates as a **self-contained analytical fact table**.
  - Visuals bind directly to `distance_band_label` for the category axis, `avg_listing_price` for the column bars, and `avg_price_per_sqft` for line overlays.
  - Requires no TREATAS or external joins because distance bands represent statewide macro cohorts.

### 3.4 `fact_feature_importance` (Resolved Issue 2)
* **Architectural Rationale:** Documents the 47 split-gain importance weights of the certified GBT model.
* **Implementation Strategy in Dashboard 4:**
  - Operates as a **dedicated diagnostic fact table**.
  - Filtered internally using its own `feature_category` column ("Physical Dimension", "Geographic Spatial", "Temporal Vintage", "Categorical Specification").
  - Visual bar charts plot `feature_name` sorted descending by `importance_pct` or `importance_rank`.

---

## 4. Alignment with the Four-Dashboard Architecture (Resolved Issue 3)

The data model directly services the four planned Power BI dashboards:

```
+-------------------------------------------------------------------------------------------------------------------+
|                                 FOUR-DASHBOARD POWER BI REPORTING SUITE                                            |
+-----------------------------------+-----------------------------------+-------------------------------------------+
| DASHBOARD TITLE                   | PRIMARY AUDIENCE & BUSINESS GOAL  | UNDERLYING SOURCE TABLES                  |
+-----------------------------------+-----------------------------------+-------------------------------------------+
| Dashboard 1: Executive Overview   | C-Suite / Institutional Investors: | • fact_property_type_summary (Macro)      |
|                                   | Statewide portfolio sizing ($3.9T)| • fact_city_summary (Macro)               |
|                                   | macro price distributions, and    | • fact_price_band_summary (Macro)         |
|                                   | actual vs. smeared reconciliation.| • dim_property_type, dim_geography        |
+-----------------------------------+-----------------------------------+-------------------------------------------+
| Dashboard 2: Property Valuation   | Underwriters & Property Analysts: | • fact_property_valuation_sample (Micro)  |
| Intelligence (incl. Investment    | Micro-level property valuation,   | • dim_valuation_status                    |
| Screening)                        | Actual Price vs. Model Value,     | • dim_property_type                       |
|                                   | deviation %, bargain screening.   | • dim_geography                           |
+-----------------------------------+-----------------------------------+-------------------------------------------+
| Dashboard 3: Geographic Market    | Regional Asset Managers:          | • fact_city_summary (Macro)               |
| Intelligence                      | Metro vs. non-metro analysis,     | • fact_county_summary (Macro)             |
|                                   | county exposure, commuting gradient|• fact_metro_distance_gradient (Macro)     |
|                                   | geospatial price heatmaps.        | • dim_geography                           |
+-----------------------------------+-----------------------------------+-------------------------------------------+
| Dashboard 4: Model Performance &  | Risk Officers & Data Scientists:  | • fact_model_leaderboard (ML Governance)  |
| Governance                        | Champion vs. candidate metrics,   | • fact_feature_importance (Diagnostics)   |
|                                   | holdout test proof, 47 feature    | • fact_subgroup_diagnostics (Holdout Test)|
|                                   | weights, subgroup diagnostics.    | • dim_model                               |
+-----------------------------------+-----------------------------------+-------------------------------------------+
```

---

## 5. Unmatched Geography & Null Handling (Resolved Issue 4)

### 5.1 Empirical Finding
An exhaustive audit of `fact_property_valuation_sample.csv` (100,000 properties) revealed:
* **99,806 records (99.81%):** Perfectly match `dim_geography[city_name]`.
* **192 records (0.19%):** Possess valid GPS coordinates, valid county FIPS, and valid listing prices, but represent unincorporated rural hamlets (e.g. "O'brien", "Aleppo", "Porum", "West Livingston") not classified as major incorporated municipal centroids in `dim_geography`.
* **2 records (0.002%):** Unincorporated rural land tracts where MLS recorded no municipality string.

### 5.2 Technical Handling in VertiPaq & DAX
1. **Zero Record Dropping in Power BI:** In Power BI relational architecture, when a fact record contains a foreign key value not present in the related dimension (or null), the VertiPaq engine automatically routes that record to an internal `(Blank)` dimension member. **No property records or dollar values are dropped.**
2. **Graceful Presentation via DAX:** To prevent confusing `(Blank)` labels on visuals while retaining 100% of property data, reporting measures apply `COALESCE`:
   ```dax
   Display City = 
   COALESCE(
       SELECTEDVALUE(dim_geography[city_name]), 
       SELECTEDVALUE(fact_property_valuation_sample[city_name]),
       "Unincorporated / Rural Texas"
   )
   ```
3. **Geospatial Coordinate Integrity:** Map visuals bind directly to `fact_property_valuation_sample[latitude]` and `fact_property_valuation_sample[longitude]`. All 100,000 properties plot accurately across Texas regardless of municipal centroid matching.
4. **County-Level Rollup:** Every property retains its 5-digit `county_fips`, ensuring uninterrupted rollups to the county and state levels.

---

## 6. Slicing & Filter Propagation Matrix

```
========================================================================================================================
DIMENSION SLICING & FILTER PROPAGATION MATRIX
========================================================================================================================
Slicer Dimension        Source Column                  Filters Macro Facts?     Filters 100k Sample?   Target Dashboards
------------------------------------------------------------------------------------------------------------------------
City                    dim_geography[city_name]       Yes (fact_city_summary)  Yes (sample)           Dashboard 1, 2, 3
County                  dim_geography[county_name]     Via TREATAS (county_sum) Yes (sample)           Dashboard 1, 2, 3
Metro Region            dim_geography[metro_region]    Yes (fact_city_summary)  Yes (sample)           Dashboard 1, 2, 3
Metro / Non-Metro Flag  dim_geography[is_metro_area]   Yes (fact_city_summary)  Yes (sample)           Dashboard 1, 3
Property Type           dim_property_type[prop_type]   Yes (fact_property_type) Yes (sample)           Dashboard 1, 2, 3
Price Band              dim_price_band[band_label]     Yes (fact_price_band)    Via DAX Calculated     Dashboard 1, 2
Valuation Status        dim_valuation_status[status]   N/A (Sample Specific)    Yes (sample)           Dashboard 2
Model Selector          dim_model[model_display_name]  Yes (fact_model_lead.)   N/A (Champion GBT)     Dashboard 4
Subgroup Dimension Type fact_subgroup_diag[dim_type]   N/A                      N/A (Diagnostic Fact)  Dashboard 4
========================================================================================================================
```

---

## 7. Model Boundaries, Governance & Known Limitations

1. **Strict Population Boundaries:**
   - **Full Cleaned Population (10,088,402 records | \$3.923 Trillion):** Feeds Dashboard 1 and macro cards in Dashboard 3.
   - **Holdout Test Population (1,008,066 records | \$392.15 Billion):** Feeds Dashboard 4. Certified metrics: Log RMSE `0.4215`, Log MAE `0.2549`, Dollar MAE `$97,208.26`, Dollar MAPE `32.58%`, Smeared Coverage `100.29%`.
   - **Curated 100k Sample (100,000 records | \$39.14 Billion):** Feeds Dashboard 2. It is an exploratory reporting sample, not an evaluation benchmark.
2. **Standardized Valuation Terminology Enforced:**
   - **Actual Listing Price:** Asking price in MLS.
   - **Model-Estimated Property Value:** $\exp(\widehat{z})$. Unadjusted point estimate minimizing dollar MAE. (Not a guaranteed conditional median; not a licensed appraisal).
   - **Smearing-Adjusted Model Estimate:** $S \cdot \exp(\widehat{z}) = 1.097178 \cdot \exp(\widehat{z})$. Conditional mean expectation for institutional portfolio aggregation.
   - **Total Listed Portfolio Value:** Sum of actual listing prices.
3. **Known Model Limitations Documented:**
   - `fact_county_summary` contains 365 rows reflecting historical county variants or census subdivisions; filtered via TREATAS on valid Texas FIPS (48001–48507).
   - `fact_subgroup_diagnostics` Top Cities dimension tracks the top 10 metropolitan markets; smaller cities are aggregated into `other_city`.

---

## 8. Readiness Sign-Off & Transition to Phase 5C.2

The relationship specification is finalized and verified:
- [x] R8–R11 removed; `fact_subgroup_diagnostics` decoupled.
- [x] DAX filtering strategy documented for all disconnected tables (`fact_county_summary`, `fact_metro_distance_gradient`, `fact_feature_importance`).
- [x] Full alignment with the original four-dashboard structure certified.
- [x] Unmatched geography handling documented with zero record loss.
- [x] Physical relationships strictly limited to 7 active, single-direction joins.
- [x] Tri-population isolation and terminology governance enforced.

**Phase 5C.1 is complete.** Awaiting user approval to proceed to **Phase 5C.2: DAX Measure Library Development**.

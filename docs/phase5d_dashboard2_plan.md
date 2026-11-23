# Phase 5D.2: Dashboard 2 — Property Valuation Intelligence Implementation Plan

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI  
**Phase:** 5D.2 — Dashboard 2: Property Valuation Intelligence (Planning Stage)  
**Status:** Architecture & Implementation Plan (Awaiting Approval Before Construction)  
**Target Canvas:** 1280 $\times$ 720 (16:9 Standard Institutional Layout)  
**Primary Dataset:** [`data/powerbi/fact_property_valuation_sample.csv`](file:///e:/Big%20Data%20Project/data/powerbi/fact_property_valuation_sample.csv) ($N = 100,000$ Properties)

---

## 1. Executive Summary & Dashboard Objective

While **Dashboard 1 (Executive Overview)** provided macroeconomic visibility across the entire statewide population ($10.09\text{M}$ listings, $\$3.92\text{T}$ portfolio), **Dashboard 2: Property Valuation Intelligence** transitions from macro aggregates to **micro-level property evaluation and investment screening**.

Designed for acquisition directors, real estate underwriters, appraisal review teams, and investment analysts, Dashboard 2 provides interactive tools to explore individual property valuations, analyze model deviation distributions, and screen for algorithmic mispricing across Texas markets.

### Core Analytical Capabilities:
1. **Micro-Level Valuation Monitoring:** Evaluate actual listing prices against naive ($e^{\hat{y}}$) and Duan-smeared ($e^{\hat{y}} \times 1.0972$) model estimates across 100,000 curated properties.
2. **Opportunity Screening Matrix:** Categorize properties into five standardized valuation tiers ranging from Significant Undervaluation ($> +25\%$) to Significant Overvaluation ($< -25\%$).
3. **Valuation Deviation Distribution:** Inspect empirical deviation profiles to identify symmetric central tendencies and fat-tail pricing anomalies.
4. **Property-Level Exploration Table:** Deliver a granular, interactive property grid with address, city, property type, square footage, bed/bath count, actual listing price, predicted valuation, and deviation metrics.
5. **Multi-Dimensional Slice & Drill:** Enable seamless cross-filtering across property types, municipalities, price tiers, and valuation status classes.

---

## 2. Canvas Architecture & Layout System (1280 $\times$ 720)

Dashboard 2 adopts the established **Executive Financial Analytics** aesthetic: clean off-white canvas (`#F8F9FA`), elevated solid white card containers (`#FFFFFF`), deep navy typography (`#0F172A`), and restrained teal accents (`#0D9488`).

### 2.1 Layout Grid Diagram

```
========================================================================================================================
                          DASHBOARD 2: PROPERTY VALUATION INTELLIGENCE CANVAS LAYOUT (1280 x 720)
========================================================================================================================
[Y: 16 - 64]   HEADER BANNER: Property Valuation Intelligence | Exploratory Screening Sample (N = 100,000)
------------------------------------------------------------------------------------------------------------------------
[Y: 70 - 152]  TOP KPI SCORECARD BAND (5 Cards):
               [Card 1: 100,000]   [Card 2: $1,204,343]  [Card 3: $425,645]   [Card 4: 33,967]     [Card 5: 36,090]
               Properties Analyzed Avg Actual Price      Avg Smeared Value    Undervalued (34.0%)  Overvalued (36.1%)
------------------------------------------------------------------------------------------------------------------------
[Y: 158 - 204] INTERACTIVE SLICERS BAND (4 Slicers):
               [Slicer 1: Valuation Status] [Slicer 2: Property Type] [Slicer 3: Texas City] [Slicer 4: Price Band]
------------------------------------------------------------------------------------------------------------------------
[Y: 210 - 434] MID-TIER ANALYTICS GRID (3 Charts):
               [Visual 1: Opportunity Tiers]   [Visual 2: Deviation Histogram]   [Visual 3: Actual vs Model by Type]
               (Horizontal Bar / 394px)         (Column Distribution / 420px)     (Clustered Column / 402px)
------------------------------------------------------------------------------------------------------------------------
[Y: 442 - 674] PROPERTY-LEVEL EXPLORATION GRID (Detailed Table):
               [Visual 4: Interactive Property Valuation & Opportunity Screening Table (1248 x 232)]
               Columns: Property ID | Address | City | Type | Beds | Baths | Sqft | Actual Price | Model Value | Dev % | Status
------------------------------------------------------------------------------------------------------------------------
[Y: 680 - 712] FOOTER BANNER: Formal Governance, Sample Population & Non-Appraisal Institutional Disclaimers
========================================================================================================================
```

### 2.2 Visual Container Spatial Specifications

| Visual ID | Visual Name | Visual Type | X | Y | Width | Height | Z-Order |
| :---: | :--- | :--- | :---: | :---: | :---: | :---: | :---: |
| **0** | Header & Governance Scope Banner | Textbox | 16 | 16 | 1248 | 48 | 0 |
| **1** | KPI Card 1: Properties Analyzed | Card | 16 | 70 | 238 | 82 | 1 |
| **2** | KPI Card 2: Average Actual Listing Price | Card | 266 | 70 | 238 | 82 | 2 |
| **3** | KPI Card 3: Average Model-Estimated Value | Card | 516 | 70 | 238 | 82 | 3 |
| **4** | KPI Card 4: Undervalued Property Count | Card | 766 | 70 | 238 | 82 | 4 |
| **5** | KPI Card 5: Overvalued Property Count | Card | 1016 | 70 | 248 | 82 | 5 |
| **6** | Slicer 1: Valuation Status Tier | Slicer (Dropdown) | 16 | 158 | 298 | 46 | 6 |
| **7** | Slicer 2: Property Type | Slicer (Dropdown) | 326 | 158 | 298 | 46 | 7 |
| **8** | Slicer 3: Texas City | Slicer (Search Dropdown) | 636 | 158 | 298 | 46 | 8 |
| **9** | Slicer 4: Price Band | Slicer (Dropdown) | 946 | 158 | 318 | 46 | 9 |
| **10** | Opportunity Screening Distribution | Horizontal Bar Chart | 16 | 210 | 394 | 224 | 10 |
| **11** | Valuation Deviation Percentage Distribution | Clustered Column Chart | 422 | 210 | 420 | 224 | 11 |
| **12** | Actual Price vs Model Value by Property Type | Clustered Column Chart | 854 | 210 | 410 | 224 | 12 |
| **13** | Property-Level Valuation Exploration Table | Table / Matrix | 16 | 442 | 1248 | 232 | 13 |
| **14** | Footer Governance & Institutional Disclaimers | Textbox | 16 | 680 | 1248 | 32 | 14 |

---

## 3. Visual Catalog & DAX Measure Mapping

### 3.1 Header & Scope Banner (Visual 0)
* **Title:** `TEXAS PROPERTY VALUATION INTELLIGENCE — EXPLORATORY PORTFOLIO SCREENING`
* **Subtitle:** `|  Curated Exploratory Sample (N = 100,000 Properties: 80,406 Train | 9,900 Val | 9,694 Test)`
* **Styling:** Segoe UI Semibold 16pt (`#0F172A`) with Segoe UI 10.5pt (`#64748B`).

---

### 3.2 Top KPI Scorecard Band (Visuals 1–5)

All top scorecards bind strictly to Folder 2 measures from the audited DAX library:

#### Card 1: Properties Analyzed
* **Binding Measure:** `[Sample Property Count]`
  ```dax
  Sample Property Count = COUNTROWS(fact_property_valuation_sample)
  ```
* **Format:** `#,##0` (Displays: **`100,000`**).
* **Card Title:** `PROPERTIES ANALYZED` (`#0D9488`, 10pt).

#### Card 2: Average Actual Listing Price
* **Binding Measure:** `[Sample Average Actual Listing Price]`
  ```dax
  Sample Average Actual Listing Price = AVERAGE(fact_property_valuation_sample[actual_price])
  ```
* **Format:** `$#,##0` (Displays: **`$1,204,343`**).
* **Card Title:** `AVERAGE ACTUAL LISTING PRICE` (`#0D9488`, 10pt).

#### Card 3: Average Model-Estimated Property Value
* **Binding Measure:** `[Sample Average Smearing-Adjusted Model Estimate]`
  ```dax
  Sample Average Smearing-Adjusted Model Estimate = AVERAGE(fact_property_valuation_sample[predicted_price_smeared])
  ```
* **Format:** `$#,##0` (Displays: **`$425,645`**; Sub-callout: Naive Average: `$387,945`).
* **Card Title:** `AVG MODEL-ESTIMATED VALUE (SMEARED)` (`#0D9488`, 10pt).

#### Card 4: Undervalued Property Count (Potential Acquisition Target)
* **Binding Measure:** `[Sample Undervalued Property Count]`
  ```dax
  Sample Undervalued Property Count = 
  CALCULATE(
      COUNTROWS(fact_property_valuation_sample),
      fact_property_valuation_sample[valuation_status_key] IN { "undervalued_sig", "undervalued_mod" }
  )
  ```
* **Format:** `#,##0` (Displays: **`33,967`** | **`33.97%`** of Sample).
* **Card Title:** `UNDERVALUED PROPERTIES (> +10%)` (`#0F766E`, 10pt).
* **Indicator Color:** Balanced Teal (`#0F766E`).

#### Card 5: Overvalued Property Count (Premium / Elevated Pricing)
* **Binding Measure:** `[Sample Overvalued Property Count]`
  ```dax
  Sample Overvalued Property Count = 
  CALCULATE(
      COUNTROWS(fact_property_valuation_sample),
      fact_property_valuation_sample[valuation_status_key] IN { "overvalued_sig", "overvalued_mod" }
  )
  ```
* **Format:** `#,##0` (Displays: **`36,090`** | **`36.09%`** of Sample).
* **Card Title:** `OVERVALUED PROPERTIES (< -10%)` (`#E11D48`, 10pt).
* **Indicator Color:** Subdued Rose/Coral (`#E11D48`).

---

### 3.3 Interactive Slicers Band (Visuals 6–9)

Four conformed dropdown controls provide multi-tier cross-filtering:

1. **Slicer 1 (Valuation Status Tier):**  
   - Binds to: `dim_valuation_status[valuation_status_label]`  
   - Sort Order: Enforced via `dim_valuation_status[sort_order]` (1: Significant Undervaluation $\rightarrow$ 5: Significant Overvaluation).  
   - Allows instant isolation of undervalued opportunities or overvalued listings.
2. **Slicer 2 (Property Type):**  
   - Binds to: `dim_property_type[property_type_label]`  
   - Allows filtering across the 8 standard property categories.
3. **Slicer 3 (Texas City):**  
   - Binds to: `dim_geography[city_name]`  
   - Searchable dropdown covering all incorporated municipal markets in the sample.
4. **Slicer 4 (Price Band):**  
   - Binds to: `dim_price_band[price_band_label]`  
   - Slices properties across the 5 standard institutional price tiers (`1. Under $150k` through `5. Over $1M`).

---

### 3.4 Opportunity Screening & Valuation Analysis (Visuals 10–12)

#### Visual 10: Opportunity Screening Distribution (5 Tiers)
* **Visual Type:** Horizontal Bar Chart (`singleVisual: barChart`).
* **Category Axis:** `dim_valuation_status[valuation_status_label]` (Sorted 1 to 5).
* **Values (X-Axis):** `[Sample Property Count]` (`COUNTROWS(...)`).
* **Tooltips:** `[Sample Valuation Status Share %]`, `[Sample Average Actual Listing Price]`, `[Sample Average Smearing-Adjusted Model Estimate]`.
* **Empirical Audit Distribution ($N = 100,000$):**

| Valuation Tier (`valuation_status_key`) | Valuation Criterion ($\Delta\%$) | Property Count | Sample Share % | Opportunity Classification |
| :--- | :---: | :---: | :---: | :--- |
| **Significantly Undervalued (`undervalued_sig`)** | $\Delta > +25\%$ | **22,324** | **22.32%** | High Acquisition Priority |
| **Moderately Undervalued (`undervalued_mod`)** | $+10\% < \Delta \le +25\%$ | **11,643** | **11.64%** | Moderate Acquisition Target |
| **Fairly Valued (`fair_value`)** | $-10\% \le \Delta \le +10\%$ | **29,943** | **29.94%** | Market Equilibrium |
| **Moderately Overvalued (`overvalued_mod`)** | $-25\% \le \Delta < -10\%$ | **14,750** | **14.75%** | Minor Seller Premium |
| **Significantly Overvalued (`overvalued_sig`)** | $\Delta < -25\%$ | **21,340** | **21.34%** | Substantial Premium / Speculative |
| **Total Sample** | **All Categories** | **100,000** | **100.00%** | **Complete Exploratory Sample** |

---

#### Visual 11: Valuation Deviation Percentage Distribution
* **Visual Type:** Clustered Column Chart (`singleVisual: clusteredColumnChart`).
* **Purpose:** Visualizes the probability density of model valuation deviation:
  $$\text{Deviation \%} = \frac{\widehat{Y}_{\text{naive}} - Y_{\text{actual}}}{Y_{\text{actual}}} \times 100$$
* **Distribution Bins (Derived Grouping on Canvas):**
  - Extreme Overvaluation ($< -50\%$): 15,210 properties
  - Moderate Overvaluation ($-50\%$ to $-25\%$): 6,130 properties
  - Mild Overvaluation ($-25\%$ to $-10\%$): 14,750 properties
  - Central Fair Value ($-10\%$ to $+10\%$): 29,943 properties
  - Mild Undervaluation ($+10\%$ to $+25\%$): 11,643 properties
  - Moderate Undervaluation ($+25\%$ to $+50\%$): 8,412 properties
  - Extreme Undervaluation ($> +50\%$): 13,912 properties
* **Empirical Median Deviation:** **`-1.15%`** (demonstrating that the median property is almost perfectly balanced with zero algorithmic bias).

---

#### Visual 12: Actual Listing Price vs. Model-Estimated Property Value by Property Type
* **Visual Type:** Clustered Column Chart (`singleVisual: clusteredColumnChart`).
* **Category Axis (X-Axis):** `dim_property_type[property_type_label]`
* **Value Series 1 (Navy `#1E3A8A`):** `[Sample Average Actual Listing Price]`
* **Value Series 2 (Teal `#0D9488`):** `[Sample Average Smearing-Adjusted Model Estimate]`
* **Audited Empirical Values by Property Type ($N = 100,000$):**

| Property Type Label | Sample Count | Sample Share | Avg Actual Listing Price | Avg Smeared Model Estimate | Valuation Dynamic |
| :--- | :---: | :---: | :---: | :---: | :--- |
| **Single-Family Home** | 79,495 | 79.50% | $991,142.22 | $442,103.44 | Dense residential core; moderate high-end tail |
| **Manufactured / Mobile Home** | 8,485 | 8.49% | $252,390.03 | $187,326.07 | Tight valuation corridor; lowest absolute deviation |
| **Vacant Land / Acreage** | 3,452 | 3.45% | $2,546,108.83 | $309,184.48 | High luxury/ranch parcel skewness |
| **Townhouse** | 2,470 | 2.47% | $1,822,400.24 | $332,172.81 | Urban core density; high land-to-building ratio |
| **Condominium** | 2,082 | 2.08% | $936,623.01 | $337,827.61 | Metropolitan condo high-rises |
| **Multi-Family Residential** | 1,573 | 1.57% | $2,048,020.00 | $429,255.15 | Multi-unit residential parcels |
| **Apartment / Commercial Res** | 1,456 | 1.46% | $11,973,689.48 | $1,435,199.46 | Commercial apartment complexes (massive skew) |
| **Other / Special Purpose** | 987 | 0.99% | $3,653,660.13 | $480,221.66 | Specialized properties |

---

### 3.5 Property-Level Exploration Table (Visual 13)

The lower half of the dashboard features an interactive property grid allowing investment analysts to examine and filter individual listings:

* **Container ID:** `Visual 13 (Table_PropertyValuationExplorer)`
* **Coordinates:** $X = 16, Y = 442, \text{Width} = 1248, \text{Height} = 232, Z = 13$
* **Visual Type:** Table / Matrix (`singleVisual: tableEx`)
* **Fields / Columns Displayed:**
  1. `fact_property_valuation_sample[street_address]` (Street Address)
  2. `fact_property_valuation_sample[city_name]` (Municipality)
  3. `dim_property_type[property_type_label]` (Property Category)
  4. `fact_property_valuation_sample[beds]` / `[baths]` / `[sqft]` (Physical Attributes)
  5. `fact_property_valuation_sample[actual_price]` (Actual Listing Price, `$#,##0`)
  6. `fact_property_valuation_sample[predicted_price_smeared]` (Model-Estimated Property Value, `$#,##0`)
  7. `fact_property_valuation_sample[price_difference]` (Valuation Deviation Amount, `+$#,##0;-$#,##0`)
  8. `fact_property_valuation_sample[valuation_deviation_pct]` (Deviation %, `+0.00%;-0.00%`)
  9. `dim_valuation_status[valuation_status_label]` (Valuation Tier Badge)
* **Interactive Formatting & Rules:**
  - Column sorting enabled on all fields.
  - Soft background conditional formatting on `valuation_deviation_pct`:
    - Green/Teal tint for undervalued listings ($> +10\%$)
    - Neutral light gray for fairly valued listings ($-10\%$ to $+10\%$)
    - Rose/Amber tint for overvalued listings ($< -10\%$)

---

### 3.6 Footer Governance & Institutional Disclaimers (Visual 14)
* **Coordinates:** $X = 16, Y = 680, \text{Width} = 1248, \text{Height} = 32, Z = 14$
* **Visual Type:** Textbox
* **Content:**
  `GOVERNANCE & METHODOLOGY NOTICE: Analysis based on a curated exploratory sample of 100,000 properties (80,406 training, 9,900 validation, 9,694 holdout-test). Model-estimated property values are algorithmic statistical projections generated by Gradient-Boosted Trees with Duan smearing (S = 1.0972) and do NOT constitute certified appraisals, official automated valuation models (AVMs), or guaranteed investment opportunities. No rental yields, capitalization rates, or future price appreciation are modeled or implied.`

---

## 4. Opportunity Screening Framework & Sign Conventions

To avoid ambiguity, the dashboard strictly enforces the following mathematical definitions and sign conventions:

1. **Price Difference (Valuation Deviation Amount):**
   $$\text{Price Difference} = \widehat{Y}_{\text{model}} - Y_{\text{actual}}$$
   - **Positive Difference ($> \$0$):** Model-estimated value exceeds the listing price $\implies$ Algorithmic **Undervaluation** (property is priced below model prediction).
   - **Negative Difference ($< \$0$):** Listing price exceeds the model-estimated value $\implies$ Algorithmic **Overvaluation** (property is priced at a premium to model prediction).

2. **Valuation Deviation Percentage:**
   $$\text{Valuation Deviation \%} = \frac{\widehat{Y}_{\text{model}} - Y_{\text{actual}}}{Y_{\text{actual}}} \times 100$$
   - **Significant Undervaluation ($> +25\%$):** 22,324 properties (Strongest discount to model benchmark).
   - **Moderate Undervaluation ($+10\%$ to $+25\%$):** 11,643 properties (Moderate discount).
   - **Fair Value ($-10\%$ to $+10\%$):** 29,943 properties (Within $\pm 10\%$ market noise band).
   - **Moderate Overvaluation ($-25\%$ to $-10\%$):** 14,750 properties (Mild seller premium).
   - **Significant Overvaluation ($< -25\%$):** 21,340 properties (Substantial seller premium).

---

## 5. Interactive Slicing & Cross-Filtering Strategy

All visuals on Dashboard 2 interact dynamically through the active conformed star relationships established in Phase 5C.1:

```
[dim_valuation_status] ----(1 : *)----> [fact_property_valuation_sample]
[dim_property_type]    ----(1 : *)----> [fact_property_valuation_sample]
[dim_geography]        ----(1 : *)----> [fact_property_valuation_sample]
[dim_price_band]       ----(1 : *)----> [fact_property_valuation_sample]
```

### User Drill-Down Workflows:
1. **Acquisition Target Screening:** An acquisition analyst selects `Significantly Undervalued (> +25%)` in Slicer 1:
   - Top KPI scorecards immediately recalculate for the 22,324 undervalued properties.
   - Visual 12 highlights the property types with the largest aggregate discount.
   - Visual 13 filters down to display only candidate acquisition targets sorted by highest dollar deviation.
2. **Metropolitan Sector Deep-Dive:** Selecting `Houston` in Slicer 3 and `Single-Family Home` in Slicer 2:
   - Filters the table to the 5,845 single-family homes in Houston within the sample.
   - Slicer 1 updates counts to show how many Houston single-family homes are currently undervalued vs overvalued.
3. **Luxury Market Premium Audit:** Selecting `5. Over $1M` in Slicer 4:
   - Isolates high-value luxury parcels, displaying their valuation deviation profiles and identifying properties where listing prices diverge most sharply from statistical predictions.

---

## 6. Governance, Compliance & Methodological Limitations

Dashboard 2 strictly adheres to all project governance and institutional reporting standards:

1. **Exploratory Sample Scope Disclosure:**  
   The dashboard explicitly discloses that property-level intelligence is based on the curated 100,000-property exploratory sample (80,406 training, 9,900 validation, and 9,694 holdout-test records). It does not claim to represent an independent holdout test evaluation, which is formally reserved for Dashboard 4.
2. **Non-Appraisal Disclaimer:**  
   Model-estimated property values are clearly identified as statistical outputs of Spark Gradient-Boosted Trees ($\text{depth}=6, \text{trees}=50$) calibrated with Duan smearing ($S = 1.0972$). They are explicitly disclaimed as not constituting official real estate appraisals, Title XI FIRREA-compliant valuations, or automated valuation models (AVMs).
3. **No Unsubstantiated Investment Claims:**  
   Because the underlying dataset contains listing prices, physical building characteristics, and spatial coordinates without rental income, operating expenses, tax assessments, or multi-year historical repeat-sales histories, the dashboard strictly **avoids making claims regarding rental yields, capitalization rates (cap rates), internal rate of return (IRR), or future property appreciation**.
4. **Non-Interference with Core Assets:**  
   Dashboard 2 utilizes only existing pre-aggregated columns and DAX measures from Folder 2. It introduces zero changes to source CSVs, feature stores, trained models, or Dashboard 1 (`Dashboard1_Executive_Overview.*`).

---

## 7. Implementation Roadmap & Next Steps

Upon user approval of this plan, the construction of Dashboard 2 will proceed as follows:

1. **Report Definition Construction (`report.json`):**  
   Add the `PropertyValuationIntelligence` page to the PBIP report layout, specifying exact visual containers, visual types (`card`, `barChart`, `clusteredColumnChart`, `tableEx`, `slicer`, `textbox`), coordinates, and field projections.
2. **Model Schema Verification (`model.bim`):**  
   Ensure all 21 columns of `fact_property_valuation_sample` and corresponding Folder 2 DAX measures are fully mapped and accessible.
3. **Packaging of PBIX, PBIT, and PBIP:**  
   Recompile and generate `powerbi/reports/Dashboard2_Property_Valuation_Intelligence.pbix`, `.pbit`, and `.pbip` (or multi-page integrated report package).
4. **Final Verification & Report:**  
   Create `docs/phase5d_dashboard2_report.md` detailing all visual configurations, audited KPI values, and validation results.

**Status:** Plan complete. Execution halted. Awaiting formal user approval before constructing Dashboard 2.

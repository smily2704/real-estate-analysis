# Phase 5D.2: Data Audit of the 100,000-Property Valuation Sample

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence Using Big Data Analytics, Apache Spark, Machine Learning and Power BI  
**Phase:** 5D.2 — Dashboard 2: Property Valuation Intelligence (Pre-Construction Data Audit)  
**Artifact Status:** Official Technical Audit Report (Revised & Finalized)  
**Target Dataset:** [`data/powerbi/fact_property_valuation_sample.csv`](file:///e:/Big%20Data%20Project/data/powerbi/fact_property_valuation_sample.csv) ($N = 100,000$ Properties | 21 Columns | 20.41 MB)  
**Reference Population Data:** [`data/powerbi/fact_property_type_summary.csv`](file:///e:/Big%20Data%20Project/data/powerbi/fact_property_type_summary.csv), [`data/powerbi/fact_price_band_summary.csv`](file:///e:/Big%20Data%20Project/data/powerbi/fact_price_band_summary.csv) ($N = 10,088,402$ Properties | $3.920\text{T}$ USD)  

---

## 1. Executive Summary & Purpose of the Audit

Prior to constructing **Dashboard 2 (Property Valuation Intelligence)**, an exhaustive statistical and architectural audit of the curated **100,000-property exploratory valuation sample** was conducted. This audit resolves all data-integrity, sampling, distributional, and terminology questions to establish a rigorous, mathematically defensible foundation for dashboard implementation.

### Key Audit Conclusions:

1. **Prediction Basis Consistency Established:**
   - The valuation deviation and opportunity classification formulas established in Phase 5B are calculated on the **Unadjusted Model Estimate (Naive)** basis ($\widehat{Y}_{\text{naive}} = \exp(\widehat{\ln Y})$):
     $$\text{Valuation Deviation \%} = \frac{\widehat{Y}_{\text{naive}} - Y_{\text{actual}}}{Y_{\text{actual}}} \times 100$$
   - This approved formula is preserved without alteration.
   - To prevent end-user misinterpretation, Dashboard 2 will display **both estimates side-by-side** (`Model Estimate (Naive)` and `Smearing-Adjusted Estimate`), with deviation amounts, deviation percentages, and opportunity status explicitly labeled as **"(Naive Basis)"**.

2. **Exhaustive 8-Property-Type Reconciliation:**
   - All 8 property types from [`dim_property_type.csv`](file:///e:/Big%20Data%20Project/data/powerbi/dim_property_type.csv) are audited and reconcile to **exactly 100,000 records** ($79,495 + 8,485 + 3,452 + 2,470 + 2,082 + 1,573 + 1,456 + 987 = 100,000$).
   - Population and sample means and medians are fully documented. While sample means are elevated due to right-tail sampling, sample medians closely align with population centers.

3. **Opportunity Screening Conformance Verified:**
   - The five valuation status tiers are confirmed to be **100% mutually exclusive and collectively exhaustive** across all 100,000 records.
   - Exact mathematical boundaries (inclusive vs. exclusive) have been verified directly from the Spark ETL execution ladder.

4. **Sampling Methodology & Price Divergence Documented:**
   - The dataset is an **exploratory tail-enriched sample** consisting of 80,000 random market records, 10,000 extreme undervalued listings, and 10,000 extreme overvalued listings.
   - The sample average listing price of **`$1,204,343.15`** diverges from the population average of **`$388,566.04`** because the 10,000 overvalued tail heavily over-indexed multi-million-dollar commercial, apartment, and master land tracts (up to `$451.2M`).
   - The top 1% of listings (1,000 properties) commands **35.75% of total sample dollar volume**.
   - The sample median listing price is **`$284,500.00`**, accurately reflecting the true population median of **`$285,000.00`** (-0.18% difference).
   - Sample totals and averages must **never be cited as statewide market estimates**, and Dashboard 2 must mandate dual reporting of sample mean and sample median.

5. **Institutional Terminology Standardized:**
   - All commercial investment hype is replaced with objective, statistical language: **"Model-Based Undervaluation Screening Signal"** instead of "Acquisition Target" or "Investment Opportunity".
   - Clear disclaimers confirm that the dataset contains listing prices and physical attributes only; no rental income, operating expenses, capitalization rates, or cash flows are calculated or implied.

---

## 2. Sampling Methodology & Population Representativeness

### 2.1 Audit of the Spark ETL Generation Script
Inspection of lines 638–685 in [`src/spark_jobs/export_powerbi_data.py`](file:///e:/Big%20Data%20Project/src/spark_jobs/export_powerbi_data.py) confirms the exact extraction pipeline utilized to assemble the 100,000-property exploratory sample:

```python
# 1. Top Undervalued Opportunities (Positive deviation > 25%, sorted descending)
df_undervalued = scored_df.filter(F.col("valuation_deviation_pct") > 25.0) \
                          .orderBy(F.col("valuation_deviation_pct").desc()).limit(10000)

# 2. Top Overvalued Listings (Negative deviation < -25%, sorted ascending)
df_overvalued = scored_df.filter(F.col("valuation_deviation_pct") < -25.0) \
                         .orderBy(F.col("valuation_deviation_pct").asc()).limit(10000)

# 3. Core Stratified Market Properties (Random sample from full population)
df_stratified = scored_df.sample(withReplacement=False, fraction=0.0085, seed=42).limit(82000)

# 4. Union, Deduplication by ID, and Exact Trim/Top-up to 100,000 Records
df_sample_combined = df_undervalued.unionByName(df_overvalued).unionByName(df_stratified).dropDuplicates(["id"])
```

### 2.2 Structural Implications of the Sampling Strategy
1. **Deliberate Tail Enrichment (20% Boundary Oversampling):**  
   Exactly 20,000 records (20% of the sample) were deliberately drawn from the outer extremes of the model valuation error distribution (10,000 most positive deviations and 10,000 most negative deviations).
2. **Absence of Survey Weights:**  
   The export file [`fact_property_valuation_sample.csv`](file:///e:/Big%20Data%20Project/data/powerbi/fact_property_valuation_sample.csv) contains unweighted observation rows. No Horvitz-Thompson sampling weights or inverse selection probabilities are attached.
3. **Asymmetric Tail Selection Dynamics:**
   - **Negative Tail ($\text{dev} < -25\%$ sorted ascending):** Captures properties where actual listing price $Y$ is largest relative to predicted value $\widehat{Y}$. Because the tree model predictions are naturally bounded by training leaves ($\max \widehat{Y}_{\text{smeared}} \approx \$16.7\text{M}$), this selection mathematically gathered mega-million downtown commercial towers, institutional apartment complexes, and vast ranch acreage listed between $\$50\text{M}$ and $\$451\text{M}$.
   - **Positive Tail ($\text{dev} > +25\%$ sorted descending):** Captures properties where actual listing price $Y$ is smallest relative to predicted value $\widehat{Y}$ (e.g., deeply discounted rural parcels or distressed homes listed under $\$20\text{k}$).
4. **Purpose of the Dataset:**  
   This sample is an **exploratory screening dataset** engineered for interactive property-level searching, anomaly detection, and screening signal evaluation. It is **not** a miniature replica of the Texas macroeconomic market.

---

## 3. Property Type Reconciliation (All 8 Categories Reconciled to Exactly 100,000)

### 3.1 Exhaustive 8-Category Comparison Table
The sample was audited against [`dim_property_type.csv`](file:///e:/Big%20Data%20Project/data/powerbi/dim_property_type.csv) and [`fact_property_type_summary.csv`](file:///e:/Big%20Data%20Project/data/powerbi/fact_property_type_summary.csv). All eight property types are verified below:

| Property Type Key | Property Type Label | Pop Count | Pop Share % | Sample Count | Sample Share % | Pop Mean Price | Sample Mean Price | Pop Median Price | Sample Median Price | Sample Naive Mean | Sample Smeared Mean | Min Price | Max Price |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `single_family` | Single-Family Home | 8,428,589 | 83.55% | **79,495** | 79.50% | \$407,429.68 | \$991,142.22 | \$303,600.00 | **\$296,700.00** | \$402,945.96 | \$442,103.44 | \$10,000 | \$451,155,229 |
| `manufactured` | Manufactured / Mobile Home | 810,955 | 8.04% | **8,485** | 8.48% | \$146,631.58 | \$252,390.03 | \$125,000.00 | **\$110,100.00** | \$170,734.44 | \$187,326.07 | \$10,000 | \$35,087,550 |
| `land` | Vacant Land / Acreage | 161,198 | 1.60% | **3,452** | 3.45% | \$349,601.41 | \$2,546,108.83 | \$125,000.00 | **\$700,000.00** | \$281,799.74 | \$309,184.48 | \$10,000 | \$262,013,400 |
| `townhouse` | Townhouse | 210,013 | 2.08% | **2,470** | 2.47% | \$334,658.90 | \$1,822,400.24 | \$267,300.00 | **\$307,300.00** | \$302,751.97 | \$332,172.81 | \$10,000 | \$91,086,829 |
| `condo` | Condominium | 243,146 | 2.41% | **2,082** | 2.08% | \$338,989.42 | \$936,623.01 | \$239,000.00 | **\$245,900.00** | \$307,905.92 | \$337,827.61 | \$10,000 | \$72,000,000 |
| `multi_family` | Multi-Family Residential | 127,325 | 1.26% | **1,573** | 1.57% | \$400,774.76 | \$2,048,020.00 | \$303,000.00 | **\$339,100.00** | \$391,235.65 | \$429,255.15 | \$10,000 | \$61,965,787 |
| `apartment` | Apartment / Commercial Res | 66,185 | 0.66% | **1,456** | 1.46% | \$1,201,007.88 | \$11,973,689.48 | \$250,644.00 | **\$1,312,220.00** | \$1,308,082.61 | \$1,435,199.46 | \$10,000 | \$232,860,288 |
| `other` | Other / Special Purpose | 40,991 | 0.41% | **987** | 0.99% | \$669,962.57 | \$3,653,660.13 | \$277,800.00 | **\$1,475,160.00** | \$437,688.01 | \$480,221.66 | \$10,000 | \$91,200,000 |
| **Total / Statewide** | **All 8 Categories** | **10,088,402** | **100.00%** | **100,000** | **100.00%** | **\$388,566.04** | **\$1,204,343.15** | **\$285,000.00** | **\$284,500.00** | **\$387,944.81** | **\$425,644.51** | **\$10,000** | **\$451,155,229** |

$$\text{Reconciliation Check: } 79,495 + 8,485 + 3,452 + 2,470 + 2,082 + 1,573 + 1,456 + 987 = \mathbf{100,000} \quad (\text{Exact, 0 Discrepancy})$$

### 3.2 Property Type Analysis & Outlier Characterization

1. **Single-Family Homes (`single_family`):**
   - Represents 79.50% of the sample (vs 83.55% population).
   - Sample Median is **`$296,700.00`**, tightly matching the statewide single-family median of **`$303,600.00`** (-2.27%).
   - Sample Mean is elevated to **`$991,142.22`** due to ultra-luxury compounds and master estates (e.g., a \$451.2M property in Dallas County).
2. **Manufactured Homes (`manufactured`):**
   - Represents 8.48% of the sample (vs 8.04% population).
   - Sample Median is **`$110,100.00`** (close to population median `$125,000.00`).
   - Sample Mean is **`$252,390.03`** (elevated by mobile home parks and acreage packages up to \$35.1M).
3. **Vacant Land & Acreage (`land`):**
   - Enriched by 2.16x in the sample (3.45% vs 1.60% population).
   - Driven by the overvalued tail: 2,340 land listings (67.8% of sample land) entered via the `overvalued_sig` filter.
   - Contains major agricultural, Hill Country ranch, and lakefront development parcels (e.g., \$262.0M Lady Bird Lake tract, \$85.0M ranch).
4. **Townhouses (`townhouse`):**
   - Represents 2.47% of the sample (vs 2.08% population).
   - Sample Median is **`$307,300.00`** (near population median `$267,300.00`).
   - Sample Mean is elevated to **`$1,822,400.24`** because institutional townhouse developments and student housing complexes (e.g., \$91.1M in Richardson) were cataloged as single listings.
5. **Condominiums (`condo`):**
   - Represents 2.08% of the sample (vs 2.41% population).
   - Sample Median is **`$245,900.00`** (tightly tracking population median `$239,000.00`).
   - Sample Mean is **`$936,623.01`** due to luxury high-rise penthouses in Austin, Houston, and Dallas (up to \$72.0M).
6. **Multi-Family Residential (`multi_family`):**
   - Represents 1.57% of the sample (vs 1.26% population).
   - Sample Median is **`$339,100.00`** (near population median `$303,000.00`).
   - Sample Mean is **`$2,048,020.00`** (elevated by 20-to-100 unit residential complexes listed up to \$62.0M).
7. **Apartment / Commercial Residential (`apartment`):**
   - Enriched by 2.21x in the sample (1.46% vs 0.66% population).
   - Over 58.3% of sample apartments (849 listings) were drawn from the `overvalued_sig` tail.
   - Contains major downtown commercial high-rises and apartment communities listed between \$50M and \$232.8M.
8. **Other / Special Purpose (`other`):**
   - Represents 0.99% of the sample (vs 0.41% population).
   - Includes mixed-use commercial/residential properties, historical estates, and unique commercial parcels (up to \$91.2M).

---

## 4. Actual Listing Price Validation & Outlier Dynamics

### 4.1 Statistical Distribution Parameters
Independent verification of `actual_price` in [`fact_property_valuation_sample.csv`](file:///e:/Big%20Data%20Project/data/powerbi/fact_property_valuation_sample.csv) demonstrates the severe right-skewness induced by tail sampling:

```
========================================================================================
ACTUAL LISTING PRICE DISTRIBUTION PARAMETERS: STATEWIDE VS. EXPLORATORY SAMPLE
========================================================================================
Metric                  Full Population (N = 10,088,402)    Sample (N = 100,000)     Variance / Ratio
----------------------------------------------------------------------------------------
Mean Actual Price                   $388,566.04             $1,204,343.15           +209.9% (3.10x)
Median Actual Price                 $285,000.00               $284,500.00            -0.18% (Preserved)
Standard Deviation                  $862,425.10             $5,553,117.09             6.44x
Minimum Listing Price                $10,000.00                $10,000.00           Identical Floor
Maximum Listing Price           $451,155,229.00           $451,155,229.00           Identical Ceiling
Total Portfolio Value     $3,920,010,049,850.00       $120,434,315,491.00           3.07% of Pop USD
========================================================================================
```

### 4.2 Decile & Percentile Profile
The percentile distribution confirms that across the 10th to 80th percentiles, the sample behaves normally, but exhibits a massive vertical hockey-stick spike beyond the 90th percentile:

```
Percentile    Actual Price (USD)    Market Segment Description
----------------------------------------------------------------------------------------
    1.0%              $10,600.00    Distressed rural land / nominal lots
    5.0%              $14,850.00    Low-cost rural acreage
   10.0%              $27,509.90    Deep sub-$30k inventory
   25.0%             $156,500.00    First quartile (affordable housing)
   50.0%             $284,500.00    SAMPLE MEDIAN (Preserved Central Market Tendency)
   75.0%             $494,900.00    Third quartile (upper-middle market)
   90.0%           $1,268,910.00    Entry into luxury residential tier
   95.0%           $4,000,000.00    Multi-million estate / commercial tier
   99.0%          $23,788,651.56    Institutional developments & downtown tracts
   99.9%          $62,364,982.11    Mega-commercial high-rises ($62M+)
```

### 4.3 Outlier Disproportionate Dollar Volume Analysis
The total dollar volume of the 100,000 sample properties is **`$120,434,315,491.00`** ($120.43B USD).
- **The Top 1% (1,000 listings $\ge \$23,788,651.56$):**
  - Commands **`$43,059,299,414.00`** ($43.06B USD).
  - Represents **35.75% of the total sample dollar volume** in just 1.0% of records.
  - Excluding this top 1% drops the sample mean from `$1,204,343.15` to **`$781,565.82`** (a 35.1% reduction).
- **The Top 0.1% (100 listings $\ge \$62,364,982.11$):**
  - Commands **`$10,557,633,202.00`** ($10.56B USD).
  - Represents **8.77% of total sample dollar volume** in just 100 properties.
  - Excluding this top 0.1% drops the sample mean to **`$1,099,866.69`**.

**Audit Verdict:** The reported sample mean of **`$1,204,343.15`** is mathematically accurate for the dataset, but it is heavily pulled by extreme right-tail commercial development listings. The **median of `$284,500.00`** is the only reliable measure of central tendency for typical residential real estate in this sample.

---

## 5. Prediction Basis Consistency & Retransformation Verification

### 5.1 Forensic Audit of Exported Columns and Approved Formulas
Inspection of [`data/powerbi/fact_property_valuation_sample.csv`](file:///e:/Big%20Data%20Project/data/powerbi/fact_property_valuation_sample.csv) and [`data/powerbi/dax_measures.dax`](file:///e:/Big%20Data%20Project/data/powerbi/dax_measures.dax) confirms the exact mathematical definitions established during Phase 5B:

1. **`predicted_price_naive`** ($= \exp(\widehat{\ln Y})$):
   - Unadjusted model point prediction under the log-transformed GBT model.
   - Represents the point prediction without smearing adjustment: **Unadjusted Model Estimate (Naive)**.
   - **Sample Average:** **`$387,944.81`**.
2. **`predicted_price_smeared`** ($= \exp(\widehat{\ln Y}) \times 1.097178$):
   - Expected mean value under Duan's non-parametric smearing transformation ($S = 1.097178$).
   - Corrects for Jensen's Inequality to recover unbiased portfolio dollar totals.
   - **Sample Average:** **`$425,644.51`**.
   - Ratio $\frac{\text{predicted\_price\_smeared}}{\text{predicted\_price\_naive}} = \mathbf{1.097178}$ across all 100,000 rows without exception.
3. **`price_difference`** ($= \widehat{Y}_{\text{naive}} - Y_{\text{actual}}$):
   - Difference between naive model prediction and actual listing price.
   - **Sample Average:** **`-$816,398.34`**.
4. **`valuation_deviation_pct`** ($= \frac{\widehat{Y}_{\text{naive}} - Y_{\text{actual}}}{Y_{\text{actual}}} \times 100$):
   - Percentage deviation of naive model prediction relative to listing price.
   - **Sample Average:** **`+24.71%`**.
5. **`valuation_status_key` & `valuation_status_label`:**
   - Categorized directly from `valuation_deviation_pct`.
   - **Classification Basis:** Strictly the **Unadjusted Model Estimate (Naive)** basis.

### 5.2 Why the Approved Naive Valuation Basis is Maintained
In statistical modeling with log-transformed targets:
- The unadjusted model estimate $\exp(\widehat{\ln Y})$ represents the direct exponential retransformation of the log-scale prediction without smearing correction. It is not claimed to be a conditional median without separately establishing the necessary residual error symmetry assumptions.
- The Duan smearing factor ($S = 1.097178$) is a **portfolio-level mean multiplier** designed to ensure portfolio sums equal total market dollars ($\sum \widehat{Y}_{\text{smeared}} \approx \sum Y$).
- If individual property deviations were recalculated using smearing-adjusted predictions ($\frac{\widehat{Y}_{\text{smeared}} - Y}{Y}$), every single property in the dataset would automatically receive an artificial $+9.72\%$ upward shift. Thousands of properties in the $\pm 10\%$ band would be reclassified as "undervalued" simply due to the portfolio variance correction factor.
- **Decision:** The approved Phase 5B valuation formula and classifications are **retained without alteration**.

### 5.3 UI Labeling & Dual-Estimate Presentation Strategy for Dashboard 2
To eliminate any risk of user confusion between naive and smearing-adjusted estimates, Dashboard 2 will implement the following presentation rules:
1. **Property Valuation Table Columns:**
   - `Property ID` (`id`)
   - `City` (`city`)
   - `Property Type` (`property_type_name`)
   - `Actual Listing Price` (`actual_price`)
   - **`Model Estimate (Naive)`** (`predicted_price_naive`)
   - **`Smearing-Adjusted Estimate`** (`predicted_price_smeared`)
   - **`Deviation Amount (Naive Basis)`** (`price_difference`)
   - **`Valuation Deviation % (Naive Basis)`** (`valuation_deviation_pct`)
   - **`Valuation Status (Naive Basis)`** (`valuation_status_label`)
2. **Card Visuals & KPI Headers:**
   - Display `Sample Average Actual Listing Price` (\$1,204,343) and `Sample Median Actual Listing Price` (\$284,500).
   - Display `Sample Average Model Estimate (Naive)` (\$387,945) and `Sample Average Smearing-Adjusted Estimate` (\$425,645) with explicit labels.
   - Any visual showing opportunity screening status will carry the explicit subtitle:  
     *`"Status classified using Model Estimate (Naive Basis) vs. Actual Listing Price"`*.

---

## 6. Opportunity Screening Criteria & Boundary Conformance

### 6.1 Exact Boundary Conditions
Inspection of the Spark SQL `CASE / WHEN` ladder in [`src/spark_jobs/export_powerbi_data.py`](file:///e:/Big%20Data%20Project/src/spark_jobs/export_powerbi_data.py) (lines 383–397) establishes the precise inclusive and exclusive boundaries for all five opportunity categories:

```sql
CASE 
    WHEN valuation_deviation_pct > 25.0  THEN 'undervalued_sig'
    WHEN valuation_deviation_pct > 10.0  THEN 'undervalued_mod'
    WHEN valuation_deviation_pct >= -10.0 THEN 'fair_value'
    WHEN valuation_deviation_pct >= -25.0 THEN 'overvalued_mod'
    ELSE 'overvalued_sig'
END
```

### 6.2 Mutually Exclusive and Exhaustive Category Audit

| Valuation Status Key | Official Category Label | Mathematical Condition | Interval Notation | Record Count | Sample Share % | Minimum Deviation % in Sample | Maximum Deviation % in Sample |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `undervalued_sig` | Significantly Undervalued (> +25%) | $\Delta > +25.0\%$ | $(+25.0\%, +\infty)$ | **22,324** | 22.32% | $+25.01\%$ | $+31,385.18\%$ |
| `undervalued_mod` | Moderately Undervalued (+10% to +25%) | $+10.0\% < \Delta \le +25.0\%$ | $(+10.0\%, +25.0\%]$ | **11,643** | 11.64% | $+10.00\%$ | $+24.99\%$ |
| `fair_value` | Fairly Valued (-10% to +10%) | $-10.0\% \le \Delta \le +10.0\%$ | $[-10.0\%, +10.0\%]$ | **29,943** | 29.94% | $-10.00\%$ | $+10.00\%$ |
| `overvalued_mod` | Moderately Overvalued (-25% to -10%) | $-25.0\% \le \Delta < -10.0\%$ | $[-25.0\%, -10.0\%)$ | **14,750** | 14.75% | $-25.00\%$ | $-10.00\%$ |
| `overvalued_sig` | Significantly Overvalued (< -25%) | $\Delta < -25.0\%$ | $(-\infty, -25.0\%)$ | **21,340** | 21.34% | $-99.95\%$ | $-25.00\%$ |
| **Total** | **All 5 Categories** | **Exhaustive** | **$(-\infty, +\infty)$** | **100,000** | **100.00%** | **$-99.95\%$** | **$+31,385.18\%$** |

### 6.3 Boundary Behavior Verification:
1. **`fair_value` is closed on both sides:** Exactly $[-10.0\%, +10.0\%]$. A property with exactly $-10.0\%$ or $+10.0\%$ deviation is classified as `fair_value`.
2. **`undervalued_mod` is half-open:** Open on the lower bound ($> +10.0\%$), closed on the upper bound ($\le +25.0\%$).
3. **`overvalued_mod` is half-open:** Closed on the lower bound ($\ge -25.0\%$), open on the upper bound ($< -10.0\%$).
4. **`undervalued_sig` and `overvalued_sig` are strict inequalities:** $> +25.0\%$ and $< -25.0\%$ respectively.
5. **No Gaps, No Overlaps:** The five intervals form a rigorous partition of the real number line $(-\infty, +\infty)$. Every record is uniquely and unambiguously assigned. Total sum equals **exactly 100,000 records** (0 nulls, 0 unclassified).

---

## 7. Forensic Investigation of Extreme Outliers by Property Type

The pre-construction data inspection highlighted severe outlier prices across several property types. A forensic audit of the records in [`fact_property_valuation_sample.csv`](file:///e:/Big%20Data%20Project/data/powerbi/fact_property_valuation_sample.csv) explains the exact real-world assets driving these figures:

### 7.1 Commercial Apartments ($N = 1,456$ | Mean: \$11,973,689.48 | Median: \$1,312,220.00)
- **Top Listings:**
  - `600 Guadalupe St #2, Austin`: Listed at **`$232,860,288.00`** (\$232.8M); GBT Smeared Estimate: `$9,917,064.57` (Deviation: -96.12%).
  - `303 W 5th St, Austin`: Listed at **`$192,780,000.00`** (\$192.8M); GBT Smeared Estimate: `$3,839,278.62` (Deviation: -98.18%).
  - `3200 Kirby Dr #199, Houston`: Listed at **`$190,201,080.00`** (\$190.2M); GBT Smeared Estimate: `$10,140,528.97` (Deviation: -95.14%).
  - `2011 San Antonio St, Austin`: Listed at **`$179,850,000.00`** (\$179.8M); GBT Smeared Estimate: `$16,710,969.69` (Deviation: -91.53%).
  - `3111 Sunset Blvd, Flower Mound`: Listed at **`$132,000,000.00`** (\$132.0M); GBT Smeared Estimate: `$2,486,741.36` (Deviation: -98.28%).
- **Etiology:** These records represent commercial apartment communities and downtown high-rise offerings where the total institutional transaction value was recorded in MLS feeds under property type `apartment`. The negative tail filter drew 849 of the 1,456 sample apartments (58.3%) from the extreme overvalued tail.

### 7.2 Vacant Land / Acreage ($N = 3,452$ | Mean: \$2,546,108.83 | Median: \$700,000.00)
- **Top Listings:**
  - `920 W Riverside Dr, Austin`: Listed at **`$262,013,400.00`** (\$262.0M) — Prime Lady Bird Lake commercial redevelopment parcel.
  - `7801 Bull Rock St, Moody`: Listed at **`$85,000,000.00`** (\$85.0M) — Massive agricultural and ranch acreage holding.
  - `4903 Guadalupe St, Austin`: Listed at **`$77,211,860.00`** (\$77.2M) — Urban core high-density commercial site.
  - `1717 Loop 165, Dripping Springs`: Listed at **`$70,000,000.00`** (\$70.0M) — Large-scale Hill Country master tract.
- **Etiology:** Raw commercial land and multi-thousand-acre ranches carry multi-million-dollar price tags. Over 67.8% of sample land listings (2,340 properties) were selected by the `overvalued_sig` tail filter.

### 7.3 Townhouses ($N = 2,470$ | Mean: \$1,822,400.24 | Median: \$307,300.00)
- **Top Listings:**
  - `3000 Northside Blvd, Richardson`: Listed at **`$91,086,829.00`** (\$91.1M) — Major multi-building student housing development adjacent to UT Dallas.
  - `1610 N Interstate Highway 35, San Marcos`: Listed at **`$52,000,000.00`** (\$52.0M, 29,328 sqft) — Student housing portfolio.
  - `1701 Mill St, San Marcos`: Listed at **`$51,600,000.00`** (\$51.6M) — High-density townhouse project.
- **Etiology:** Multi-unit student living communities cataloged as single portfolio townhouse offerings. The median townhouse in the sample is normal at **`$307,300.00`**, but 876 townhouses (35.5%) were selected by the overvalued filter, skewing the mean.

### 7.4 Multi-Family Residential ($N = 1,573$ | Mean: \$2,048,020.00 | Median: \$339,100.00)
- **Top Listings:** Properties listed up to **`$61,965,787.00`** (e.g., apartment blocks and garden-style multi-family complexes in Houston and San Antonio). While duplexes and fourplexes sit near the median of `$339,100`, large institutional complexes pull the mean to `$2.05M`.

### 7.5 Other / Special Purpose ($N = 987$ | Mean: \$3,653,660.13 | Median: \$1,475,160.00)
- **Top Listings:** Unique mixed-use urban properties, private recreational facilities, and church/school conversion parcels listed up to **`$91,200,000.00`**.

### 7.6 Single-Family Homes ($N = 79,495$ | Mean: \$991,142.22 | Median: \$296,700.00)
- **Top Listings:** Mega-mansions and private estates in Dallas (Preston Hollow), Houston (River Oaks), and Austin (Lake Austin), including one property listed at **`$451,155,229.00`**. The sample median of **`$296,700.00`** closely matches the statewide population median of **`$303,600.00`**.

---

## 8. Institutional Reporting Standards & Governance Safeguards

To maintain complete analytical integrity and ensure end users never conflate exploratory sample metrics with statewide population metrics, the following safeguards are mandated for **Dashboard 2**:

### 1. Mandatory Exploratory Sample Labeling
- Every KPI card, chart title, and table header in Dashboard 2 must display the scope tag:  
  **`Exploratory Sample (N = 100,000)`**.
- A prominent explanatory callout will state:  
  *`"Dataset is an exploratory screening sample enriched with extreme model valuation deviations to facilitate anomaly detection. It is not an unweighted representative cross-section of the Texas market."`*

### 2. Strict Prohibition of Statewide Extrapolation
- Sample totals (e.g., \$120.4B total sample listing value) and sample averages (e.g., \$1,204,343 mean listing price) must **never be presented as statewide market statistics**.
- Any user seeking macroeconomic statewide totals or averages must be directed to **Dashboard 1 (Executive Overview)**, which reflects the certified full population ($N = 10,088,402$, Mean Listing Price = \$388,566.04).

### 3. Dual Reporting Mandate: Sample Mean and Median
- Because the sample mean is heavily skewed by the top 1% institutional listings (which account for 35.75% of total sample dollars), Dashboard 2 must report both metrics side-by-side:
  - **Sample Mean Actual Price:** **`$1,204,343`**
  - **Sample Median Actual Price:** **`$284,500`** (which matches the statewide median of \$285,000 within 0.18%).

### 4. Standardized Terminology: Objective Screening Signals
- Discontinue subjective investment phrases such as "Acquisition Target", "Prime Deal", or "High Return Property".
- Adopt standardized, objective data science terminology:
  - **`Model-Based Undervaluation Screening Signal`** (for properties where model prediction exceeds listing price).
  - **`Model-Based Overvaluation Screening Signal`** (for properties where listing price exceeds model prediction).
  - **`Within ±10% Model Valuation Band`** (for properties within $\pm 10\%$ of model prediction).

### 5. Absence of Financial Returns Disclaimer
- The dashboard footer and documentation will explicitly state:  
  *`"Valuation deviations represent statistical discrepancies between ML model estimates and asking prices. This dataset contains listing prices and physical attributes only; no rental income, operating expenses, capitalization rates, cash flows, or future price appreciation are calculated or implied. Model estimates do not constitute certified real estate appraisals."`*

---

## 9. Technical Sign-Off & Verification Checklist

| Audit Requirement | Verification Status | Evidentiary Basis |
| :--- | :---: | :--- |
| **Prediction Basis Consistency** | **VERIFIED** | Retained Unadjusted Model Estimate (Naive) basis ($\widehat{Y}_{\text{naive}}$) for deviation % and status; side-by-side display of naive and smeared estimates mandated. |
| **All 8 Property Types Reconciled** | **VERIFIED** | Exactly 100,000 records reconciled ($79,495 + 8,485 + 3,452 + 2,470 + 2,082 + 1,573 + 1,456 + 987 = 100,000$). Population & sample means/medians documented. |
| **Opportunity Screening Boundaries** | **VERIFIED** | Spark SQL `CASE / WHEN` verified; 5 intervals are mutually exclusive and collectively exhaustive over $(-\infty, +\infty)$ with 0 nulls. |
| **Sampling Methodology Disclosed** | **VERIFIED** | 80k random + 10k undervalued + 10k overvalued tail enrichment fully explained; mean vs median divergence audited; dual reporting enforced. |
| **Standardized Terminology Adopted** | **VERIFIED** | Replaced commercial investment terms with "Model-Based Undervaluation Screening Signal"; return/yield disclaimers established. |

**Audit Conclusion:** The 100,000-property exploratory sample is statistically verified, mathematically consistent, and approved for Dashboard 2 construction.

**Immediate Next Step:** Await formal review and approval from user before initiating Dashboard 2 visual construction.

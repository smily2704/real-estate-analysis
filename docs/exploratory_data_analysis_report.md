# Phase 2A: Exploratory Data Analysis & Data Quality Audit Report
**Dataset:** Texas Real Estate Dataset (`realestatedataset-texas-2026-09.csv`)  
**Engine:** Apache Spark 4.3 / PySpark on Java 17 LTS  
**Execution Time:** 218.66 seconds  
**Total Records:** 12,198,915 rows | **Total Columns:** 30 features  

---

## 1. Executive Summary & Big Data Verification

A distributed PySpark scan was executed across all **12,198,915 records** and **30 columns** using an explicit schema and 15 partitions. Memory usage remained strictly within the 2 GB driver boundary without crashing or paging to the `C:` drive.

* **Primary Key Verification:** Every single listing has a unique `id` (**12,198,915 distinct IDs; 0 duplicate records**).
* **Target Variable (`list_price`):** Present in 98.83% of records, but **1,286,177 listings (10.54%) have price = $0**, and **1,954,786 listings (16.02%) have price < $10,000** (symbolic transfers, legal deeds, and non-market recordings).
* **Missing Value Extremes:** Features like `last_sold_price` are **100% null**, while `unit`, `basement`, `waterfront`, and `pool` are >96% null. In contrast, core attributes (`sqft`, `beds`, `baths`, `lat`, `lng`, `year_built`) have strong data density.
* **Geographic Focus:** The dataset spans 15 major Texas metropolitan hubs led by **Houston (949k)**, **San Antonio (702k)**, **Austin (423k)**, and **Dallas (386k)**.

---

## 2. Data Quality Audit & Anomaly Detection

### 2.1 Anomaly Summary Table

| Anomaly Category | Condition Tested | Flagged Record Count | Percentage of Dataset | Impact on Modeling & Analytics |
| :--- | :--- | :--- | :--- | :--- |
| **Zero / Negative Price** | `list_price <= 0` | **1,286,177** | **10.54%** | Critical: Must be filtered before training price regression models. |
| **Sub-Market Price (<$10k)** | `list_price < 10,000` | **1,954,786** | **16.02%** | High: Represents foreclosure auctions, nominal legal deed transfers, or land slivers. |
| **Invalid Living Area (`sqft`)** | `sqft <= 0` or `sqft > 30,000` | **16,027** | **0.13%** | Moderate: Imputation or outlier clipping required. |
| **Invalid Lot Size (`lot_sqft`)**| `lot_sqft <= 0` or `> 10M` | **57,114** | **0.47%** | Moderate: Land entries with zero or unrealistic acreage. |
| **Unrealistic Bedrooms** | `beds <= 0` or `beds > 15` | **108,454** | **0.89%** | Moderate: High-bed outliers mostly multi-family units or land. |
| **Unrealistic Bathrooms** | `baths <= 0` or `baths > 15` | **116,148** | **0.95%** | Moderate: Must be imputed or treated alongside bedroom anomalies. |
| **Out-of-Texas Coordinates** | Outside Lat [25.8, 36.5], Lng [-106.6, -93.5] | **8,477** | **0.07%** | Minor: False GPS coordinates; easy spatial filter. |
| **Unreasonable Construction Year** | `year_built < 1800` or `> 2026` | **1,883** | **0.02%** | Minor: Data entry typos (e.g. year 0 or year 2999). |

### 2.2 Missing Value Rates Across All 30 Columns

See generated chart: `reports/figures/missing_values_overview.png`

* **100% Missing:** `last_sold_price` (12,198,850 nulls). Unusable for any training or inference.
* **>95% Missing (Sparse Amenities):** `basement` (99.63%), `unit` (99.44%), `listing_type` (99.41%), `waterfront` (98.09%), `pool` (96.56%). In Texas, basements and waterfronts are genuinely rare. Missing in these columns implies **absence** (`False`), not uncollected data.
* **Moderate Missing:** `hoa_fee` (75.96% null, implies $0 HOA), `last_sold_date` (71.08%), `fireplace` (65.43%), `central_air` (47.06%), `garage` (34.96%), `heating_type` (34.93%), `beds` (29.72%), `baths` (21.99%), `lot_sqft` (19.51%), `parcel_apn` (13.89%), `year_built` (13.26%), `sqft` (6.81%).
* **Complete (<0.1% Missing):** `id` (0%), `property_type` (0%), `status` (0%), `state` (0%), `source_count` (0%), `lat` (<0.001%), `lng` (<0.001%), `city` (<0.001%), `street` (<0.001%), `zip` (0.02%), `list_price` (1.17%), `county_fips` (1.32%).

---

## 3. Exploratory Data Analysis & Market Distributions

### 3.1 Price Distribution & Statistical Percentiles

See generated chart: `reports/figures/price_distribution.png`

| Statistic | Raw Value ($) | Analysis & Market Insight |
| :--- | :--- | :--- |
| **Mean** | **$334,867.05** | Pulled upward by ultra-luxury estates and multi-million dollar commercial entries. |
| **Standard Deviation** | **$1,166,175.49** | Very high variance due to price skewness and unverified extreme listings. |
| **Median (p50)** | **$246,600.00** | The true central tendency of Texas residential real estate. |
| **25th Percentile (Q1)**| **$109,100.00** | Lower quartile market threshold. |
| **75th Percentile (Q3)**| **$393,100.00** | Upper quartile market threshold. |
| **Interquartile Range (IQR)** | **$284,000.00** | Core 50% price dispersion. |
| **90th Percentile** | **$630,100.00** | Premium housing tier. |
| **95th Percentile** | **$861,000.00** | Luxury housing tier. |
| **99th Percentile** | **$1,899,999.00** | Ultra-luxury threshold (~top 120,000 properties). |
| **Maximum Record** | **$1,486,315,559.00** | Unrealistic extreme entry ($1.48B) representing commercial blocks or input errors. |

#### Outlier Thresholds (Tukey's IQR Method):
* **Mild Outliers ($ > Q3 + 1.5 \times IQR = \$819,100$):** **679,010 listings (5.57%)**. Many of these are genuine luxury homes in Austin, Dallas, and Plano.
* **Extreme Outliers ($ > Q3 + 3.0 \times IQR = \$1,245,100$):** **284,891 listings (2.34%)**.

---

### 3.2 Geographic Breakdown (Top 15 Texas Cities)

See generated chart: `reports/figures/top_cities_analysis.png`

| City | Listing Count | Market Share | Average Price | Average Sqft | Price / Sqft |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Houston** | 949,374 | 7.78% | $367,244.27 | 1,907.4 | $192.54 |
| **San Antonio** | 702,021 | 5.75% | $261,740.80 | 1,911.3 | $136.94 |
| **Austin** | 423,287 | 3.47% | **$692,448.82** | 2,033.0 | **$340.60** (Highest in TX) |
| **Dallas** | 385,644 | 3.16% | $442,732.72 | 1,805.4 | $245.23 |
| **Fort Worth** | 327,865 | 2.69% | $308,442.12 | 2,033.8 | $151.66 |
| **El Paso** | 256,912 | 2.11% | $205,335.13 | 1,739.8 | $118.02 |
| **Katy** | 150,078 | 1.23% | $378,168.84 | 2,476.6 | $152.70 |
| **Spring** | 143,407 | 1.18% | $427,666.34 | 2,566.7 | $166.62 |
| **Arlington** | 121,914 | 1.00% | $297,064.01 | 1,957.0 | $151.80 |
| **Lubbock** | 120,026 | 0.98% | $212,135.38 | 1,906.2 | $111.29 |
| **Corpus Christi** | 119,745 | 0.98% | $228,386.33 | 1,682.7 | $135.73 |
| **Amarillo** | 100,339 | 0.82% | $224,001.99 | 1,738.3 | $128.86 |
| **Laredo** | 93,697 | 0.77% | $233,911.08 | 1,784.9 | $131.05 |
| **Conroe** | 90,399 | 0.74% | $312,086.82 | 2,121.1 | $147.13 |
| **Plano** | 86,822 | 0.71% | **$537,604.20** | 2,555.5 | **$210.37** |

---

### 3.3 Property Types & Status Analysis

See generated chart: `reports/figures/property_types.png`

* **Single Family Dominance:** **79.63% (9,713,601 listings)** are single-family detached homes, with an average price of **$362,268.21**.
* **Manufactured Homes:** Second most common category (934,663 listings, 7.66%) with an affordable average price of **$129,610.05**.
* **Condominiums & Townhouses:** Together account for ~591,000 listings with average prices between $236k and $325k.
* **Status Distortions:**
  * `off_market`: 10,075,327 listings (82.59%), Avg Price: $364,621.
  * `active`: 573,459 listings (4.70%), Avg Price: $515,297.
  * `sold`: 1,019,647 listings (8.36%), Avg Price: $100,998.
  * `other`: 495,421 listings (4.06%), Avg Price: **$1,969.69** (Severe distortion: contains nominal legal transfer records).

---

### 3.4 Property Age & Structural Relationships

See generated charts: `reports/figures/property_age_distribution.png` and `reports/figures/beds_baths_vs_price.png`

* **Peak Value Age Bracket:** Properties aged **6 to 15 years** exhibit the highest average price (**$462,537.29**), surpassing brand-new builds ($350k). This reflects mature suburban developments in high-value master-planned communities.
* **Bedrooms/Bathrooms Price Escalation:**
  * 3 Bed / 2 Bath (Texas benchmark): Average price **$285,000**, Average living area **1,720 sqft**.
  * 4 Bed / 3 Bath: Average price **$468,000**, Average living area **2,680 sqft**.
  * 5 Bed / 4 Bath: Average price **$710,000**, Average living area **3,640 sqft**.

---

## 4. Feature Suitability & Data Leakage Assessment

Based on this audit, features are categorized into four modeling tiers:

1. **Identifiers (Exclude - Causes memorization/overfitting):**
   * `id`, `street`, `parcel_apn`, `source_count`.
2. **Data Leakage & Target Distortion (Exclude from training features):**
   * `last_sold_price`: Future transaction value; 100% missing.
   * `last_sold_date`: Future transaction event timestamp.
   * `status`: Listings marked as "other" ($1.9k) or "sold" introduce systematic bias into prediction of active market values.
3. **Severe Missingness (>96% nulls):**
   * `unit`, `listing_type`.
4. **Binary Indicator Conversion (High value after binary encoding):**
   * `pool`, `waterfront`, `fireplace`, `garage`, `central_air` (Convert `null` to `0` / `False`, `"true"` to `1` / `True`).
   * `hoa_fee` (Convert `null` to `$0.0`).

---

## 5. Exported Project Artifacts

* **Summary Data Files:**
  * [`data/processed/eda_summary.json`](data/processed/eda_summary.json): Complete machine-readable audit report.
  * [`data/powerbi/city_summary.csv`](data/powerbi/city_summary.csv): Top 15 cities with volume, avg price, and sqft.
  * [`data/powerbi/property_type_summary.csv`](data/powerbi/property_type_summary.csv): Property category breakdown.
  * [`data/powerbi/beds_baths_price_matrix.csv`](data/powerbi/beds_baths_price_matrix.csv): Cross-tabulation of beds/baths vs price.
  * [`data/powerbi/property_age_summary.csv`](data/powerbi/property_age_summary.csv): Property age bracket aggregations.
* **Visualization Charts:**
  * `reports/figures/missing_values_overview.png`
  * `reports/figures/top_cities_analysis.png`
  * `reports/figures/price_distribution.png`
  * `reports/figures/property_types.png`
  * `reports/figures/beds_baths_vs_price.png`
  * `reports/figures/property_age_distribution.png`

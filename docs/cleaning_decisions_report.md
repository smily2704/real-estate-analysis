# Data Cleaning & Validation Decisions Report
**Project:** Real Estate Price Prediction and Property Evaluation Intelligence  
**Dataset:** `realestatedataset-texas-2026-09.csv` (12,198,915 records, 30 columns)  
**Investigation Script:** [`src/spark_jobs/cleaning_validation.py`](../src/spark_jobs/cleaning_validation.py)  
**Output Data:** [`data/processed/cleaning_validation_results.json`](../data/processed/cleaning_validation_results.json)  

---

## 1. Investigation 1: Low-Price Listings

### 1.1 Volume and Breakdown by Bracket

| Price Bracket | Record Count | % of Dataset | Dominant Property Types | Dominant Status | Avg Sqft | Interpretation & Ground Truth |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`list_price == 0`** | **1,286,177** | **10.54%** | Single Family (65.6%), Apartment (21.9%), Townhouse (4.8%) | `sold` (59.5%), `off_market` (39.7%), `active` (0.6%) | 1,927.4 | **Non-Disclosure Public Filings:** Texas is a non-disclosure state. When deeds are transferred or recorded post-sale without mandatory price disclosure, counties record $0.00. |
| **`0 < list_price < 10,000`** | **668,609** | **5.48%** | Single Family (48.0%), Apartment (26.2%), Manufactured (15.2%) | `other` (73.5%), `off_market` (26.1%), `active` (0.2%) | 1,383.5 | **Monthly Rentals & Nominal Transfers:** Representative samples reveal prices of $1,500, $1,695, $1,900, $2,000 — these are **monthly rental listings** entered into MLS or symbolic deeds. |
| **`10,000 <= list_price < 25,000`** | **216,585** | **1.78%** | **Manufactured Homes (50.4%)**, Single Family (39.7%), Land (5.0%) | `off_market` (96.7%), `active` (1.7%), `sold` (1.1%) | 1,132.4 | **Distressed Properties & Mobile Homes:** Over half are manufactured mobile homes and rural parcels in Odessa, Tyler, and Lufkin. These are genuine low-value property transactions. |

### 1.2 Inspection of Sample Records

* **Exact Zero Sample:**
  * `stp_81ex0vA8kq` (San Antonio): Single family, 4 beds, 2 baths, 1,459 sqft, status `sold`, price `$0.0`.
  * `stp_gjPXEbYJjm` (San Antonio): Townhouse, 3 beds, 2 baths, 1,258 sqft, status `sold`, price `$0.0`.
  * *Verdict:* Clear legal deed recording with undisclosed transaction price.
* **Under $10k Sample:**
  * `stp_GkVdE6G8zE` (San Antonio): Single family, 2 beds, 1 bath, status `other`, price `$1,500.0`.
  * `stp_KkyE2J8vk0` (San Antonio): Single family, 2 beds, 1 bath, status `other`, price `$1,900.0`.
  * `stp_KzKrXg6o1B` (San Antonio): Single family, 4 beds, 2 baths, 1,620 sqft, status `other`, price `$2,000.0`.
  * *Verdict:* Monthly lease/rental rates mistakenly aggregated into purchase price data.

### 1.3 Recommended Treatment:
1. **Exclude `list_price < $10,000`** from price prediction model training (**1,954,786 rows affected**). Retaining them severely corrupts regression models by treating monthly rentals and $0 deed records as whole-home valuations.
2. **Retain `10,000 <= list_price < 25,000`** when `property_type IN ('manufactured', 'land')` or when confirmed as valid structure sales.

---

## 2. Investigation 2: High-Price Outliers

### 2.1 Threshold Frequency

| Threshold | Property Count | % of Dataset | Dominant Categories | Findings |
| :--- | :--- | :--- | :--- | :--- |
| **$\ge \$5,000,000$** | **20,379** | 0.17% | Single Family (65.9%), Apartment Complexes (17.8%), Land (5.3%) | Represents luxury estates, multifamily complexes, and large land holdings. |
| **$\ge \$10,000,000$** | **7,942** | 0.07% | Single Family, Commercial Land, Multifamily | High concentration in Austin, Dallas, and large ranches. |
| **$\ge \$20,000,000$** | **3,642** | 0.03% | Large Land Acreage, Luxury Compounds | Transition zone into mega-ranches and data entry errors. |
| **$\ge \$50,000,000$** | **1,036** | 0.009% | Mega-Acreage Ranches, Commercial developments | Heavy presence of multi-million square foot lots. |
| **$\ge \$100,000,000$**| **157** | 0.001% | Commercial Land, Obvious Typos | High rate of data entry typos (e.g. manufactured home at $240M). |

### 2.2 Representative Case Studies: Genuine Luxury vs. Suspicious Records

#### Case A: Genuine Luxury Residential Estates ($\$5M - \$10M$)
* `stp_81aMbX2Q1x` (Plano, TX): 5 beds, 7.5 baths, 13,022 sqft living area, 23,805 sqft lot, built 2014. List price: **$5,923,200** ($454.86 / sqft).
  * *Verdict:* **Genuine luxury estate.** Architecture, room count, and price/sqft align with North Texas executive housing.
* `stp_PjxdWDgMjO` (San Antonio, TX): 4 beds, 6 baths, 4,732 sqft, 702,797 sqft lot (16.1 acres), built 2017. List price: **$5,250,000** ($1,109 / sqft).
  * *Verdict:* **Genuine gated acreage estate.**

#### Case B: Multi-Acre Ranches Classified as "Single Family"
* `stp_XzQ8gpGv18` (West Columbia, TX): Listed as `single_family`, 408 sqft cabin, 20 baths, **104,103,477 sqft lot (2,390 acres)**. List price: **$6,333,130**.
* `stp_PjxdOKVXjO` (New Braunfels, TX): Listed as `single_family`, 920 sqft home, **23,056,307 sqft lot (529 acres)**. List price: **$11,161,730**.
  * *Verdict:* **Land/Ranch misclassification.** The valuation is 99% driven by thousands of acres of agricultural land, not the tiny cabin.

#### Case C: Severe Typographical & Data Entry Errors
* `stp_qz2D7B2Yk7` (Taylor, TX): 800 sqft structure, listed at **$1,486,315,559 ($1.48 Billion)** ($1.85M / sqft!).
* `stp_ozLXEGyKze` (Austin, TX): 2-bed apartment, 1,587 sqft, listed at **$802,218,806 ($802 Million)** ($505k / sqft!).
* `stp_X1N3M3oLzn` (Mineola, TX): 4-bed **manufactured home**, 2,272 sqft, listed at **$239,900,000 ($240 Million)** ($105k / sqft!).

### 2.3 Recommended Treatment:
1. **Do NOT apply a flat price cap at $5M or $10M**, as that would discard ~20,000 genuine luxury homes in Austin, Dallas, and Plano.
2. **Filter by Price per Square Foot & Property Consistency:**
   * Flag/exclude listings where `price_per_sqft > $5,000` (highest genuine luxury in Texas rarely exceeds $2,500/sqft).
   * Flag/exclude properties priced $\ge \$20,000,000$ unless living area $\ge 5,000$ sqft or confirmed commercial acreage.
   * Remove extreme outliers with `list_price > $50,000,000` from standard single-family residential prediction models (**1,036 records affected**).

---

## 3. Investigation 3: Missing Amenity Values

### 3.1 Distinct Values in Raw Dataset
Across all 12,198,915 records, the raw values for `pool`, `waterfront`, `fireplace`, `garage`, `central_air`, and `basement` are exclusively:
$$\text{Values} = [\text{"true"}, \text{NULL}]$$
**There is not a single `"false"` string in any of these columns.**

### 3.2 Property Type & Price Correlation Analysis

| Amenity | Single Family Null % | Land Null % | Manufactured Null % | Condo Null % | Avg Price When "true" | Avg Price When NULL | Price Premium for "true" |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`fireplace`** | 59.79% | 97.97% | 95.28% | 70.16% | **$456,152** | **$298,906** | **+$157,246 (+52.6%)** |
| **`central_air`**| 40.49% | 95.75% | 79.59% | 42.24% | **$394,248** | **$315,038** | **+$79,210 (+25.1%)** |
| **`garage`** | 25.17% | 94.24% | 80.80% | 62.10% | **$379,164** | **$311,498** | **+$67,666 (+21.7%)** |
| **`pool`** | 96.47% | 99.71% | 99.77% | 91.24% | **$411,912** | **$360,449** | **+$51,463 (+14.3%)** |
| **`waterfront`**| 97.96% | 98.37% | 99.31% | 95.89% | **$504,271** | **$359,300** | **+$144,971 (+40.3%)** |
| **`basement`** | 99.58% | 99.95% | 99.90% | 99.69% | **$489,120** | **$362,140** | **+$126,980 (+35.1%)** |

### 3.3 Defensibility & Recommendation

1. **Why `null` predominantly represents absence:**
   * MLS input forms utilize boolean checkboxes. When an agent lists a property without a swimming pool or waterfront, the box is simply left unchecked, exporting as `null`.
   * On vacant `land`, all structural amenities are 94% to 99% null.
2. **The "Central Air" Nuance:**
   * In single-family homes, 40.49% are null. A portion of older homes (pre-1970) utilize window or wall units rather than central HVAC, while others simply omitted the field.
3. **Recommended Multi-Layered Strategy:**
   * **Primary Transformation:** Encode `null -> 0` and `"true" -> 1` for all 6 amenity columns.
   * **Missing Indicator Flags:** For `central_air` and `garage` (which have moderate missingness and strong predictive power), introduce explicit boolean flags:
     * `has_central_air` (0 or 1) + `central_air_is_missing` (0 or 1)
     * `has_garage` (0 or 1) + `garage_is_missing` (0 or 1)
   * This retains the physical interpretation (absence) while allowing tree-based ML algorithms to capture any subtle signal carried by unrecorded fields.

---

## 4. Investigation 4: HOA Fee

### 4.1 Known Distribution

* **Known Count:** 2,933,141 records (**24.04% of dataset**)
* **Missing Count:** 9,265,772 records (**75.96% of dataset**)
* **Distribution of Known Fees ($/month):**
  * Minimum: $0.00
  * 25th Percentile: **$26.00**
  * Median (p50): **$45.00**
  * 75th Percentile: **$83.00**
  * 90th Percentile: **$190.00**
  * 99th Percentile: **$825.00**
  * Maximum: $30,000.00
  * Mean: $95.20

### 4.2 Missingness by Property Type

* **`condo`:** Only **51.46% null** (48.54% reported; average known HOA = **$411.43 / month**). Condos almost universally carry mandatory HOA fees covering building maintenance and shared amenities.
* **`townhouse`:** **72.97% null** (known average = **$250.43 / month**).
* **`single_family`:** **72.58% null** (known average = **$73.36 / month**). In Texas, many mature neighborhoods have no HOA or voluntary civic associations.
* **`manufactured`:** **97.94% null** (rarely in HOA developments).
* **`land`:** **96.86% null**.

### 4.3 Recommended Treatment:
1. **Do NOT impute null as the mean ($95/mo) or median ($45/mo) across the board.** Doing so would falsely assign monthly fees to 7 million single-family homes that have no HOA.
2. **Defensible Hybrid Strategy:**
   * Impute `hoa_fee = 0.0` for `single_family`, `manufactured`, and `land` when null.
   * For `condo` and `townhouse` where `hoa_fee` is null, impute the median HOA fee for condos within the same `city` or `zip`.
   * Create an explicit binary indicator `has_hoa_fee` (1 if > 0, 0 otherwise).

---

## 5. Investigation 5: Numeric Feature Imputation

### 5.1 Missingness Breakdown by Property Type

| Property Type | Total Volume | `beds` Missing % | `baths` Missing % | `sqft` Missing % | `year_built` Missing % |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **`single_family`** | 9,713,601 | 25.73% | 16.63% | **3.92%** | **9.42%** |
| **`condo`** | 281,277 | 12.72% | 9.92% | **1.82%** | **2.99%** |
| **`apartment`** | 525,124 | 6.47% | 4.08% | 12.31% | 44.52% |
| **`townhouse`** | 310,339 | 32.27% | 30.35% | 27.81% | 38.85% |
| **`manufactured`** | 934,663 | 76.11% | 72.93% | 6.71% | 11.00% |
| **`land`** | 195,086 | **85.55%** | **90.03%** | **87.40%** | **87.07%** |

*Notice:* For residential homes (`single_family` and `condo`), living area (`sqft`) is remarkably complete (<4% missing), while missing bedrooms/bathrooms in `land` reflects genuine structural absence.

### 5.2 Spatial Variation Across Texas Cities (Single Family Homes)

| Metro City | Median / Avg Beds | Median / Avg Baths | Avg Living Area (sqft) | Avg Year Built |
| :--- | :--- | :--- | :--- | :--- |
| **Austin** | 3.46 | 2.51 | **2,243.5** | **1989** |
| **Houston** | 3.28 | 2.30 | **2,056.6** | **1981** |
| **Fort Worth** | 3.27 | 2.08 | **2,046.3** | **1984** |
| **Dallas** | 3.17 | 2.24 | **2,008.7** | **1968** (Older housing stock) |
| **San Antonio** | 3.27 | 2.21 | **1,940.8** | **1988** |

### 5.3 Hierarchical Imputation Strategy

To achieve high predictive fidelity without overfitting, impute missing values using a 4-tier fallback hierarchy:

$$\text{Imputation Value} = 
\begin{cases} 
\text{Median}(X \mid \text{property\_type}, \text{zip}) & \text{if count} \ge 15 \\
\text{Median}(X \mid \text{property\_type}, \text{city}) & \text{if count} \ge 15 \\
\text{Median}(X \mid \text{property\_type}) & \text{if count} \ge 15 \\
\text{Global Median}(X) & \text{otherwise}
\end{cases}$$

### 5.4 Data Leakage Prevention Protocol

> [!IMPORTANT]
> **Strict Partitioning Before Imputation:**
> Computing medians across all 12.2 million rows before splitting introduces **lookahead data leakage**, giving models artificial knowledge of test partition distributions.
> In Phase 2B, the dataset must be split into `train` (80%), `validation` (10%), and `test` (10%) splits **first**. Median lookup tables will be computed strictly on the `train` partition, and then joined to transform `validation` and `test` splits.

---

## 6. Comprehensive Cleaning Recommendations Table

| # | Column / Feature Condition | Problem Identified | Proposed Treatment | Reason for Treatment | Expected Records Affected |
|---|---|---|---|---|---|
| **1** | `list_price <= 0` | 1.28M rows have price $0; non-disclosure deed transfers. | **Filter out** from ML dataset. | Cannot predict market value on $0 legal filings. | 1,286,177 rows (10.5%) |
| **2** | `0 < list_price < 10,000` | Overwhelmingly monthly rental listings ($1,500-$2,000) under status "other". | **Filter out** from ML dataset. | Prevents model learning rental rates as sale prices. | 668,609 rows (5.5%) |
| **3** | `list_price > $50,000,000` or `price_per_sqft > $5,000` | Extreme typographical anomalies ($1.48B, $802M) or acreage misclassified as homes. | **Filter out** extreme outliers; retain verified luxury ($1M-$20M). | Protects regression loss functions (RMSE) from catastrophic distortion. | ~1,500 rows (<0.02%) |
| **4** | `sqft <= 0` or `sqft > 30,000` (for single family/condos) | Structural area missing or impossibly large commercial blocks. | Filter `sqft <= 0`; cap extreme values; impute missing `sqft` via hierarchical median. | Living space is the #1 physical predictor of home price. | ~16,000 rows (0.13%) |
| **5** | `beds` & `baths` missing | Missing in 29.7% and 21.9% of rows (partly land/mobile homes). | Impute via hierarchical median: `(property_type, zip) -> (property_type, city)`. | Preserves critical room count signal without discarding millions of rows. | ~3.6M beds, ~2.7M baths |
| **6** | `pool`, `waterfront`, `fireplace`, `garage`, `basement` | Raw values are only `"true"` or `null` (checkbox format). | Cast `null -> 0`, `"true" -> 1`. Add `garage_is_missing` indicator. | `null` signifies absence (unticked box), confirmed by price differences. | All 12.2M rows |
| **7** | `central_air` | 47% null; strong price premium (+$79k for active AC). | Cast `null -> 0`, `"true" -> 1`. Add explicit `ac_is_missing` flag. | Accommodates older homes with window units vs. unrecorded modern AC. | 5.74M rows (47.1%) |
| **8** | `hoa_fee` | 75.9% null; known fees median $45/mo; condos average $411/mo. | Impute `0.0` for single family/land/manufactured; impute city condo median for condos; add `has_hoa` flag. | Prevents penalizing zero-HOA subdivisions while reflecting condo costs. | 9.26M rows (75.9%) |
| **9** | `lat`, `lng` outside Texas box | 8,477 rows have coordinates outside [25.8, 36.5] Lat, [-106.6, -93.5] Lng. | **Filter out** invalid coordinate rows. | Prevents corrupted geospatial clustering and map distortions. | 8,477 rows (0.07%) |
| **10**| `year_built < 1800` or `> 2026` | 1,883 rows have data entry typos (year 0, year 2999). | Replace invalid years with `null`, then impute via local median. | Prevents negative or millennium property ages. | 1,883 rows (0.02%) |
| **11**| `last_sold_price` & `unit` | 100% missing (`last_sold_price`) and 99.4% missing (`unit`). | **Drop columns entirely** from feature set. | Zero variance / zero predictive information. | 12.2M rows (100%) |
| **12**| `id`, `street`, `parcel_apn` | High-cardinality primary keys and tax parcel IDs. | **Exclude from ML feature vector** (retain `id` as identifier in metadata). | Avoids model overfitting to unique string hashes. | 12.2M rows |
| **13**| Shifted coordinate rows | 2 malformed rows have longitude values shifted into `property_type`. | **Filter out** malformed rows where `property_type` is numeric. | Fixes CSV parsing comma shift anomaly. | 2 rows |

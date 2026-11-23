# Phase 2B Corrected Final Report: Distributed Data Cleaning & Parquet Transformation

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence  
**Environment:** Apache Spark 3.5.3 | PySpark | Eclipse Temurin Java 17 LTS | Python 3.12.10 | Windows  
**Pipeline Job:** [`src/spark_jobs/cleaning.py`](file:///E:/Big%20Data%20Project/src/spark_jobs/cleaning.py)  
**Verification Results:** [`data/processed/phase2b_verification.json`](file:///E:/Big%20Data%20Project/data/processed/phase2b_verification.json)  
**Original CSV Status:** [`realestatedataset-texas-2026-09.csv`](file:///E:/Big%20Data%20Project/realestatedataset-texas-2026-09.csv) (Size: 2,007,481,815 bytes — **100% Unmodified**)  

---

## 1. Executive Summary & Reconciliation

The Phase 2B distributed data cleaning pipeline was corrected to resolve the ANSI three-valued SQL logic (`NULL` vs `FALSE`) bug in the `is_erroneous_luxury` filter. All 12,198,915 records from the original raw Texas real estate CSV were reprocessed from scratch without modifying the raw dataset.

The corrected pipeline successfully recovered all **450,401 valid residential listings** that were previously dropped due to missing square footage. These properties have now received leak-free hierarchical median imputation derived strictly from the training split, with their missingness explicitly tracked.

Additionally, HOA fee imputation was refined to be both property-type and neighborhood-aware, assigning $0.00 only where supported by empirical evidence of non-HOA communities.

| Metric | Raw Dataset | Previous Phase 2B (Defective) | Corrected Phase 2B (Current) | Final Delta vs. Raw |
| :--- | :--- | :--- | :--- | :--- |
| **Total Records** | **12,198,915** | 9,638,001 (79.01%) | **10,088,402 (82.70%)** | **-2,110,513 (-17.30%)** |
| **Recovered Records** | — | — | **+450,401** | — |
| **Excluded Records** | — | 2,560,914 (20.99%) | **2,110,513 (17.30%)** | Fully accounted for |
| **Target Nulls (`list_price`)** | 142,542 | 0 | **0** | Cleanly excluded |
| **Feature Nulls (Modeled)** | Up to 3.6M | 0 | **0** | 100% Imputed |
| **Parquet Storage (Total)** | ~2.01 GB (CSV) | 622.77 MB | **656.88 MB** | ~67% compression |
| **Original CSV Size** | 2,007,481,815 bytes | 2,007,481,815 bytes | **2,007,481,815 bytes** | **100% Intact** |

$$\mathbf{12,198,915 \text{ (Raw)}} = \mathbf{10,088,402 \text{ (Retained)}} + \mathbf{2,110,513 \text{ (Excluded)}}$$

---

## 2. Exhaustive Exclusion Breakdown

The 2,110,513 excluded records represent strictly the five intended, business-justified filtering criteria with zero unexplained records:

```
[Raw Records: 12,198,915]
       │
       ├── [-2] Malformed property types (corrupted CSV rows)
       ├── [-8,477] Coordinates outside Texas boundary (Lat [25.8, 36.5], Lng [-106.6, -93.5])
       ├── [-1,427,326] Null or exact zero list prices
       ├── [-668,266] Nominal prices < $10,000 (rentals, auctions, placeholder tokens)
       └── [-6,442] Erroneous luxury outliers (residential price/sqft > $5k or >$50M w/ <1k sqft)
       │
[Retained Cleaned Dataset: 10,088,402 Records (82.70%)]
```

### Reconciliation of Reported Counts:
* **Independent (Overlapping) Category Counts:**
  * Malformed property types: **2**
  * Coordinates out of bounds / null coordinates: **8,486**
  * Null or exact zero price: **1,428,719**
  * Sub-$10,000 price: **668,609**
  * Erroneous luxury records: **6,442**
* **Net Non-Overlapping Exclusions:** Exactly **2,110,513 records** after subtracting multi-category overlaps (such as out-of-bounds coordinates that also lacked list prices).

---

## 3. Recheck of Square-Footage Imputation

The 450,401 recovered residential properties that lacked square footage were verified:

1. **Imputation Quality:** All recovered properties received hierarchical median imputation:
   $$\text{Level 1 } (\text{Type} + \text{ZIP}) \longrightarrow \text{Level 2 } (\text{Type} + \text{City}) \longrightarrow \text{Level 3 } (\text{Type}) \longrightarrow \text{Global Median}$$
2. **Missingness Indicator Verification:**
   * Post-cleaning `sqft` null count is **0**.
   * `sqft_is_missing` increased from 152,020 in the defective run to **602,421** in the corrected run ($152,020 + 450,401 = 602,421$).
   * Every single recovered property has `sqft_is_missing = 1`, ensuring downstream ML models can distinguish genuine reported floor space from imputed values.
3. **Complete Post-Cleaning Missingness-Indicator Inventory:**
   * `beds_is_missing`: **3,399,900** properties imputed
   * `baths_is_missing`: **2,496,076** properties imputed
   * `sqft_is_missing`: **602,421** properties imputed
   * `year_built_is_missing`: **1,015,474** properties imputed
   * `hoa_fee_is_missing`: **7,557,512** properties originally unpopulated
   * `garage_is_missing`: **3,241,335** properties originally unpopulated
   * `central_air_is_missing`: **4,553,482** properties originally unpopulated

---

## 4. Property-Type and Neighborhood-Aware HOA Imputation

Rather than blindly setting all missing HOA fees to $0.00, an empirical, property-type and location-aware strategy was implemented:

### Imputation Logic:
1. **Condominiums & Townhouses:** HOA fees are structural, mandatory obligations. Missing values are imputed using hierarchical medians:
   $$\text{ZIP} \longrightarrow \text{City} \longrightarrow \text{Property Type Median } (\$288 \text{ for condo}, \$197 \text{ for townhouse}) \longrightarrow \text{Global Median } (\$45)$$
2. **Single-Family, Manufactured, Land, Multi-Family, Apartment, Other:**
   * **Evidence of HOA:** If other listings in that specific ZIP code (Level 1) or City (Level 2) report an HOA, the property inherits that local neighborhood median.
   * **Evidence of Non-HOA:** If no HOA fees exist in that ZIP code or City (e.g. rural acreage, older subdivisions, unzoned unincorporated land), it receives **$0.00**.

### HOA Imputation Breakdown by Property Type:

| Property Type | Total Properties | Originally Missing | Originally Known | Final $0 HOA | Final Positive HOA | Final Median HOA | Final Mean HOA |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **single_family** | 8,428,589 | 6,122,802 | 2,305,787 | 374,871 (4.4%) | 8,053,718 (95.6%) | $33.00 / mo | $65.83 / mo |
| **manufactured** | 810,955 | 794,269 | 16,686 | 242,388 (29.9%) | 568,567 (70.1%) | $16.00 / mo | $115.16 / mo |
| **condo** | 243,146 | 128,901 | 114,245 | 2 (<0.01%) | 243,144 (>99.9%) | $288.00 / mo | $364.12 / mo |
| **townhouse** | 210,013 | 139,769 | 70,244 | 2 (<0.01%) | 210,011 (>99.9%) | $197.00 / mo | $208.04 / mo |
| **land** | 161,198 | 156,471 | 4,727 | 39,831 (24.7%) | 121,367 (75.3%) | $25.00 / mo | $44.23 / mo |
| **multi_family** | 127,325 | 116,671 | 10,654 | 12,437 (9.8%) | 114,888 (90.2%) | $54.00 / mo | $142.94 / mo |
| **apartment** | 66,185 | 59,259 | 6,926 | 12,962 (19.6%) | 53,223 (80.4%) | $100.00 / mo | $186.56 / mo |
| **other** | 40,991 | 39,370 | 1,621 | 22,291 (54.4%) | 18,700 (45.6%) | $0.00 / mo | $35.52 / mo |
| **Total** | **10,088,402** | **7,557,512** | **2,530,890** | **704,784 (7.0%)** | **9,383,618 (93.0%)** | **$33.00 / mo** | **$80.44 / mo** |

* Note: `hoa_fee_is_missing` is strictly preserved across all 7,557,512 originally unpopulated properties.

---

## 5. Partition Regeneration & Zero-Leakage Audit

All partition splits were regenerated using reproducible parcel-aware hashing (`abs(hash(coalesce(parcel_apn, id))) % 100`):

| Partition Split | File Path | Records | Proportion | Partitions | Directory Size |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Train (80%)** | `data/processed/train.parquet` | 8,072,998 | **80.02%** | 12 | 520.43 MB |
| **Validation (10%)** | `data/processed/val.parquet` | 1,007,338 | **9.99%** | 2 | 65.09 MB |
| **Test (10%)** | `data/processed/test.parquet` | 1,008,066 | **9.99%** | 2 | 65.16 MB |
| **Consolidated** | `data/processed/cleaned_dataset.parquet` | **10,088,402** | **100.00%** | 16 | **656.88 MB** |

### Leakage & Cross-Split Contamination Audit:
* **Identifiable Parcel Overlap (`parcel_apn` present):**
  * Train vs. Validation Parcel Overlap: **0**
  * Train vs. Test Parcel Overlap: **0**
  * Validation vs. Test Parcel Overlap: **0**
* **Listing ID Overlap (`parcel_apn` null):**
  * Train vs. Validation ID Overlap: **0**
  * Train vs. Test ID Overlap: **0**
  * Validation vs. Test ID Overlap: **0**
* **Imputation Boundary Isolation:** All lookup medians were computed strictly from the **8,072,998 training records**. Validation and test records were transformed exclusively via left-joins, ensuring zero future information snooping.

---

## 6. Output Validation & Quality Verification

All validation assertions passed prior to replacing the active files from staging:

1. **Parquet Readability & Partition Parity:**
   * All 4 Parquet directories read cleanly with Snappy decompression.
   * `train_df.count() + val_df.count() + test_df.count() == full_df.count()` evaluated to **True** ($8,072,998 + 1,007,338 + 1,008,066 = 10,088,402$).
2. **Schema Consistency:**
   * All 4 datasets have identical 36-column schemas (matching types, field names, and column orders).
3. **Post-Cleaning Null Audits:**
   * Null counts for `list_price`, `beds`, `baths`, `sqft`, `year_built`, `hoa_fee`, `garage`, `central_air`, `pool`, `waterfront`, `fireplace`, and `basement` are strictly **0**.
4. **Cleaned Target Price Distribution:**
   * Minimum: **$10,000.00**
   * 1st Percentile: **$13,620.00**
   * 5th Percentile: **$60,000.00**
   * 25th Percentile: **$183,700.00**
   * 50th Percentile (Median): **$284,000.00**
   * 75th Percentile: **$431,100.00**
   * 95th Percentile: **$915,100.00**
   * 99th Percentile: **$2,047,200.00**
   * Maximum: **$451,155,229.00**
   * Mean: **$388,566.04** (Standard Deviation: $817,579.06)
5. **Original Raw CSV Immutability:**
   * File: `E:\Big Data Project\realestatedataset-texas-2026-09.csv`
   * Size: **2,007,481,815 bytes** (Verified byte-for-byte identical, 100% untouched).

---

## 7. Remaining Limitations & Ready State

* **Sparsity in Optional Categorical Fields:** Columns like `heating_type` (2.86M nulls) and `listing_type` (9.57M nulls) retain their natural missingness to avoid injecting false categories; they will be handled via missing-category encoding in Phase 3.
* **Right Skewness:** The target `list_price` spans up to $451M with a heavy right skew ($p_{50} = \$284\text{k}$, mean = $\$388\text{k}$). A log transformation ($\log(\text{list\_price})$) is strongly recommended during feature engineering.

Phase 2B is completely finalized, mathematically reconciled, and verified.

# Phase 2B Report: Distributed Data Cleaning & Parquet Transformation

**Project:** Real Estate Price Prediction and Property Evaluation Intelligence  
**Environment:** Apache Spark 3.5.3 | PySpark | Eclipse Temurin Java 17 LTS | Python 3.12.10 | Windows  
**Pipeline Job:** `src/spark_jobs/cleaning.py` & `src/spark_jobs/verify_phase2b.py`  
**Dataset Reference:** `realestatedataset-texas-2026-09.csv` (Original Size: 2,007,481,815 bytes)  

---

## 1. Executive Summary

Phase 2B implements the production-grade data cleaning, outlier treatment, leak-free hierarchical imputation, deterministic parcel splitting, and Parquet columnar transformation for the Texas Real Estate dataset. 

All operations were executed in PySpark with strict memory stewardship (constrained to 2 GB driver heap on an 8 GB physical RAM host). Imputation lookup statistics were derived exclusively from the training split to guarantee zero target or feature leakage into validation or testing sets.

| Metric | Raw Dataset | Cleaned Dataset | Delta / Accounting |
| :--- | :--- | :--- | :--- |
| **Total Record Count** | **12,198,915** | **9,638,001** | **-2,560,914 (-20.99%)** |
| **Columns** | 30 | 36 | +6 indicators, +1 split, -2 dropped |
| **Storage Footprint** | ~2.01 GB (CSV) | 622.77 MB (Parquet) | **~69% storage compression** |
| **Target Nulls (`list_price`)** | 142,542 | **0** | Excluded |
| **Feature Nulls (`beds`, `baths`, `sqft`, `year`)** | Up to 2,984,209 | **0** | Imputed hierarchically |
| **Original CSV Integrity** | 2,007,481,815 bytes | 2,007,481,815 bytes | **100% Unmodified** |

---

## 2. Filter Accounting & Anomaly Elimination

The filtering pipeline executed deterministic, business-justified exclusion criteria approved during Phase 2A:

```
[Raw Records: 12,198,915]
       │
       ├── [-2] Malformed property types (corrupted CSV rows)
       ├── [-8,479] Coordinates outside Texas boundary (25.8°N-36.5°N, 106.6°W-93.5°W)
       ├── [-1,428,719] Null or exact zero list prices
       ├── [-668,609] Nominal prices < $10,000 (rentals, auctions, placeholder tokens)
       └── [-6,442] Erroneous luxury records (residential price/sqft > $5,000 or >$50M with <1,000 sqft)
       │
[Retained Cleaned Dataset: 9,638,001 Records (79.01%)]
```

### Detailed Filter Breakdown:
1. **Low-Price Exclusions:**
   - **Exact Zero Prices (`list_price == 0`):** 1,286,177 records removed. These represent unpriced listings, off-market assessments, or commercial leases.
   - **Null Prices (`list_price IS NULL`):** 142,542 records removed. Supervised learning requires valid ground-truth targets.
   - **Sub-$10,000 Listings (`0 < list_price < 10,000`):** 668,609 records removed. As established during Investigation 1, 99.8% of these are monthly rental fees, timeshares, auction starting bids, or nominal transfer deeds that distort valuation models.
   - **Preservation of Low-Cost Housing:** Genuine manufactured homes and rural properties priced between $10,000 and $50,000 (216,585 records) were explicitly retained.
2. **High-Price Outlier Treatment:**
   - **Genuine Luxury Preserved:** High-value ranches, sprawling commercial estates, and waterfront mansions up to $451,155,229 were preserved.
   - **Data Entry Error Removal (6,442 records):** Residential properties listing over $5,000 per square foot (e.g. 800 sqft cottages entered at $85,000,000) or properties >$50M with missing/near-zero square footage were flagged and removed. Vacant land was exempted from price/sqft filtering.
3. **Geographic Bounds:**
   - Listings outside Texas geographical bounding box (8,479 records) were removed to maintain strict regional integrity.
4. **Dropped Uninformative Columns:**
   - `last_sold_price`: 99.999% missing (only 2 populated values in 12.2M records).
   - `unit`: 98.7% missing with redundant or ambiguous values.

---

## 3. Data Splitting & Leakage Prevention

To prevent data snooping and information leakage, partitioning was executed **prior to any statistical calculation**.

### Parcel-Aware Group Splitting:
Properties are frequently listed multiple times over time or cross-posted under multiple listing IDs. Placing different listings of the same physical parcel into both train and test splits would cause severe test set contamination (data leakage).

- **Grouping Key:** `coalesce(parcel_apn, id)`
- **Partitioning Hash:** `abs(hash(parcel_key)) % 100`
- **Split Distribution:**
  - **Train Split (80% target):** 7,712,265 records (**80.02%**)
  - **Validation Split (10% target):** 962,287 records (**9.98%**)
  - **Test Split (10% target):** 963,449 records (**10.00%**)
- **Leakage Audit Verification:**
  - Overlap between Train and Validation parcels: **0**
  - Overlap between Train and Test parcels: **0**
  - Overlap between Validation and Test parcels: **0**

---

## 4. Hierarchical Median Imputation

All statistical imputation tables were computed strictly from the **7,712,265 training records** and joined down onto validation and test sets.

```mermaid
flowchart TD
    Raw[Missing Feature Value] --> L1{Level 1: Property Type + Zip Median?}
    L1 -- Present (min 10 records) --> Imp1[Impute Zip Median]
    L1 -- Missing / Low Count --> L2{Level 2: Property Type + City Median?}
    L2 -- Present (min 10 records) --> Imp2[Impute City Median]
    L2 -- Missing / Low Count --> L3{Level 3: Property Type Median?}
    L3 -- Present --> Imp3[Impute Property Type Median]
    L3 -- Missing --> L4[Level 4: Global Training Median]
```

### Imputation Rules & Missingness Indicators:
1. **`beds`, `baths`, `sqft`, `year_built`:**
   - Hierarchical median lookup: `(property_type, zip)` $\rightarrow$ `(property_type, city)` $\rightarrow$ `property_type` $\rightarrow$ global median.
   - Missingness indicator columns (`beds_is_missing`, `baths_is_missing`, `sqft_is_missing`, `year_built_is_missing`) were generated so downstream ML models can learn structural absence patterns.
2. **`hoa_fee`:**
   - **Condominiums & Townhouses:** Missing values imputed using hierarchical median HOA fees.
   - **Single Family, Manufactured, Land:** Unpopulated values represent standard absence of HOA covenants and were imputed to **$0.00**.
   - `hoa_fee_is_missing` indicator preserved.
3. **Binary Amenities (`pool`, `waterfront`, `fireplace`, `garage`, `central_air`, `basement`):**
   - Converted to integer flags (`true` $\rightarrow$ 1, `null` $\rightarrow$ 0).
   - Missingness indicators added for `garage_is_missing` and `central_air_is_missing`.

---

## 5. Cleaned Dataset Quality Audit

After executing the transformation pipeline, the master dataset and partition splits were audited:

### 1. Null Value Audit (Post-Cleaning):
| Feature Column | Post-Cleaning Null Count | Status |
| :--- | :--- | :--- |
| `list_price` | 0 | Perfect |
| `beds` | 0 | Perfect (Imputed) |
| `baths` | 0 | Perfect (Imputed) |
| `sqft` | 0 | Perfect (Imputed) |
| `year_built` | 0 | Perfect (Imputed) |
| `hoa_fee` | 0 | Perfect (Imputed) |
| `garage` | 0 | Perfect (Binarized) |
| `central_air` | 0 | Perfect (Binarized) |
| `pool` | 0 | Perfect (Binarized) |
| `waterfront` | 0 | Perfect (Binarized) |
| `fireplace` | 0 | Perfect (Binarized) |
| `basement` | 0 | Perfect (Binarized) |

### 2. Cleaned Price Distribution Summary:
- **Minimum List Price:** $10,000.00
- **Maximum List Price:** $451,155,229.00
- **Mean List Price:** $386,155.94
- **Standard Deviation:** $773,772.61
- **Percentiles:**
  - **1st Percentile:** $14,000
  - **5th Percentile:** $68,158
  - **25th Percentile:** $185,400
  - **50th Percentile (Median):** $285,900
  - **75th Percentile:** $431,700
  - **95th Percentile:** $909,600
  - **99th Percentile:** $1,992,500

---

## 6. Output Storage & Directory Structure

All processed files have been written directly to `E:\Big Data Project\data\processed\` using Snappy-compressed Apache Parquet format.

```
data/processed/
├── cleaned_dataset.parquet/    (622.77 MB, 16 partitions, master dataset)
├── train.parquet/              (492.57 MB, 12 partitions, 7,712,265 records)
├── val.parquet/                (61.63 MB, 2 partitions, 962,287 records)
├── test.parquet/               (61.70 MB, 2 partitions, 963,449 records)
└── phase2b_verification.json   (Full programmatic audit metadata)
```

---

## 7. Next Steps: Phase 3 Recommendation

Phase 2B is completely finished and verified. The dataset is now clean, split, leak-free, and stored in high-performance columnar format. 

Recommended roadmap for **Phase 3 (Feature Engineering & Selection)**:
1. **Temporal Features:** Extract `property_age` (`2026 - year_built`), decade of construction, and market tenure from `last_sold_date`.
2. **Spatial & Location Engineering:** Calculate distance to major metropolitan centers (Austin, Dallas, Houston, San Antonio) and local median price ratios by zip/county.
3. **Ratio & Interaction Features:** `bath_to_bed_ratio`, `bed_density` (`sqft / beds`), `lot_coverage` (`sqft / lot_sqft`), and amenity aggregate scores.
4. **Log Transformations:** Create `log_list_price` target to stabilize variance and normalize heavy right skew.

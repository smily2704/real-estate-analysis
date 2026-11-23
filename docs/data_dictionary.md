# Real Estate Texas Dataset - Data Dictionary & Schema

**Dataset File:** `realestatedataset-texas-2026-09.csv`  
**File Size:** ~2,007,481,815 bytes (~1.87 GiB / 2.01 GB)  
**Total Records:** ~12,198,915 rows (plus 1 header row)  
**Total Columns:** 30  
**Geographic Coverage:** State of Texas (major metropolitan areas including San Antonio, Dallas, Plano, Allen, McKinney, Houston, Austin, etc.)

---

## Column Descriptions & Data Types

| # | Column Name | Raw CSV Type | PySpark SQL Type | Target Python Type | Description & Analysis Notes | Sample Value | Missing % (Sample) |
|---|---|---|---|---|---|---|---|
| 1 | `id` | String | `StringType()` | `str` | Unique record identifier (Primary Key) | `stp_7zJrXwwpzb` | 0.0% |
| 2 | `street` | String | `StringType()` | `str` | Street address of property | `216 Terry Ct` | 0.0% |
| 3 | `unit` | Float / String | `StringType()` | `str / None` | Unit, suite, or apartment number | `A`, `101` | ~100.0% (Mostly single family) |
| 4 | `city` | String | `StringType()` | `str` | City location in Texas | `San Antonio`, `Dallas` | 0.0% |
| 5 | `state` | String | `StringType()` | `str` | State code (TX) | `TX` | 0.0% |
| 6 | `zip` | Integer | `StringType()` | `str` | 5-digit postal code (stored as string to preserve leading zeros) | `78212` | 0.0% |
| 7 | `lat` | Float | `DoubleType()` | `float` | Latitude coordinate for GIS mapping | `29.449175` | 0.0% |
| 8 | `lng` | Float | `DoubleType()` | `float` | Longitude coordinate for GIS mapping | `-98.48481` | 0.0% |
| 9 | `property_type` | String | `StringType()` | `str` | Property category (`single_family`, `multi_family`, `condo`, etc.) | `single_family` | 0.0% |
| 10 | `beds` | Float | `DoubleType()` | `float` | Number of bedrooms | `4.0` | 0.6% |
| 11 | `baths` | Float | `DoubleType()` | `float` | Number of bathrooms (full + half) | `2.0` | 0.6% |
| 12 | `sqft` | Float | `DoubleType()` | `float` | Living area in square feet | `1327.0` | 0.1% |
| 13 | `lot_sqft` | Float | `DoubleType()` | `float` | Lot area in square feet | `11499.0` | 9.7% |
| 14 | `year_built` | Float | `IntegerType()` | `int / float` | Year the structure was constructed | `1940.0` | 2.9% |
| 15 | `status` | String | `StringType()` | `str` | Listing status (`off_market`, `for_sale`) | `off_market` | 0.0% |
| 16 | `list_price` | Integer / Float | `DoubleType()` | `float` | **Target variable**: Property listing price in USD | `421200` | 0.0% |
| 17 | `last_sold_price` | Float | `DoubleType()` | `float` | Previous historical sold price | `285000.0` | High (~99-100% sparse) |
| 18 | `last_sold_date` | Date / String | `DateType()` | `str (YYYY-MM-DD)` | Date of previous transaction | `2012-07-12` | 72.7% |
| 19 | `heating_type` | String | `StringType()` | `str` | Heating system type (`wall`, `central`, `forced_air`, etc.) | `wall` | 3.4% |
| 20 | `central_air` | Boolean / String | `BooleanType()` | `bool` | Central AC indicator | `True` | 49.0% |
| 21 | `hoa_fee` | Float | `DoubleType()` | `float` | Monthly/periodic HOA fee in USD | `29.0` | 81.4% |
| 22 | `pool` | Boolean / String | `BooleanType()` | `bool` | Swimming pool presence indicator | `True` | 98.8% |
| 23 | `garage` | Boolean / String | `BooleanType()` | `bool` | Garage indicator | `True` | 29.9% |
| 24 | `waterfront` | Boolean / String | `BooleanType()` | `bool` | Waterfront location indicator | `True` | 99.8% |
| 25 | `fireplace` | Boolean / String | `BooleanType()` | `bool` | Fireplace presence indicator | `True` | 64.7% |
| 26 | `basement` | Boolean / String | `BooleanType()` | `bool` | Basement foundation indicator | `True` | 99.8% |
| 27 | `listing_type` | String | `StringType()` | `str` | Transaction type (`auction`, `standard`) | `auction` | 99.8% |
| 28 | `parcel_apn` | Mixed (String) | `StringType()` | `str` | Assessor Parcel Number | `100012` | 0.2% |
| 29 | `county_fips` | Float / String | `StringType()` | `str` | County FIPS identifier code | `48029` | 0.01% |
| 30 | `source_count` | Integer | `IntegerType()` | `int` | Number of aggregated data sources | `1` | 0.0% |

---

## Machine Learning & Big Data Considerations

1. **Target Feature:** `list_price`. Properties with price = 0 or extreme outliers should be filtered during Spark data cleaning.
2. **Key Predictive Features:** `beds`, `baths`, `sqft`, `lot_sqft`, `year_built`, `property_type`, `city`, `zip`, `lat`, `lng`, `central_air`, `garage`, `hoa_fee`.
3. **Data Quality & Imputation:**
   - Sparse binary amenities (`pool`, `waterfront`, `fireplace`, `basement`) can be treated as binary flags where missing values indicate absence (`False` / 0).
   - `hoa_fee`: Missing values typically indicate zero HOA fees (`0.0`).
   - `sqft`, `beds`, `baths`, `year_built`: Imputed conditionally by median per `zip` or `city`.
4. **Power BI Aggregation Targets:**
   - Average and median price per square foot by city and county.
   - Price trend by year built and property type.
   - Spatial distribution (latitude/longitude clustering and heatmaps).

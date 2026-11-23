"""
Central Configuration for Real Estate Price Prediction and Intelligence System.
Defines paths, Spark session parameters, and explicit PySpark schema.
"""

from pathlib import Path

# Base Paths
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

# Dataset Paths (Original raw dataset is maintained untouched in workspace root)
RAW_DATA_PATH = PROJECT_ROOT / "realestatedataset-texas-2026-09.csv"
DATA_DIR = PROJECT_ROOT / "data"
PROCESSED_DATA_DIR = DATA_DIR / "processed"
POWERBI_DATA_DIR = DATA_DIR / "powerbi"
TEMP_DIR = DATA_DIR / "temp"

# Models and Artifacts Paths
MODELS_DIR = PROJECT_ROOT / "models"
SAVED_MODELS_DIR = MODELS_DIR / "saved"

# Logs and Reports
LOGS_DIR = PROJECT_ROOT / "logs"

# Ensure runtime directories exist on E: drive
for directory in [PROCESSED_DATA_DIR, POWERBI_DATA_DIR, TEMP_DIR, SAVED_MODELS_DIR, LOGS_DIR]:
    directory.mkdir(parents=True, exist_ok=True)

# Spark Settings Optimized for Local Execution on ~8 GB RAM with Low C: Drive Space
# - In local[*] mode, driver and executor run in the same JVM process.
# - Setting driver memory to 2g leaves ~5.3 GB for the OS and background tasks.
# - Temp/spill directories point to E:\ to protect C:\ (<600 MB free).
SPARK_APP_NAME = "TexasRealEstateAnalytics"
SPARK_MASTER = "local[*]"
SPARK_DRIVER_MEMORY = "2g"
SPARK_LOCAL_DIR = str(TEMP_DIR)
SPARK_SQL_SHUFFLE_PARTITIONS = 8
SPARK_DEFAULT_PARALLELISM = 8

# Explicit PySpark Schema Definition (Avoids expensive schema inference over 12M rows)
RAW_COLUMNS = [
    "id", "street", "unit", "city", "state", "zip", "lat", "lng",
    "property_type", "beds", "baths", "sqft", "lot_sqft", "year_built",
    "status", "list_price", "last_sold_price", "last_sold_date",
    "heating_type", "central_air", "hoa_fee", "pool", "garage",
    "waterfront", "fireplace", "basement", "listing_type", "parcel_apn",
    "county_fips", "source_count"
]

FEATURE_COLUMNS = [
    "beds", "baths", "sqft", "lot_sqft", "year_built",
    "property_type", "city", "zip", "lat", "lng",
    "central_air", "garage", "pool", "fireplace", "hoa_fee"
]

TARGET_COLUMN = "list_price"

# Real Estate Price Prediction and Property Evaluation Intelligence
*Using Big Data Analytics, Apache Spark, Machine Learning, and Power BI*

## 1. Project Overview
This project builds an end-to-end Big Data & Machine Learning platform for predicting real estate listing prices and generating property valuation intelligence across Texas metropolitan markets (San Antonio, Dallas, Plano, Allen, McKinney, etc.). The solution leverages Apache Spark for distributed ETL and feature engineering, Spark MLlib for scalable regression modeling, FastAPI for serving predictions, and Power BI for enterprise reporting.

---

## 2. Dataset Information
- **Dataset File:** `realestatedataset-texas-2026-09.csv` (retained untouched in root)
- **Size:** 2,007,481,815 bytes (~1.87 GiB / ~2.01 GB)
- **Records:** ~12,198,915 listings
- **Columns:** 30 features (geographical coordinates, structural details, transaction history, and amenities)
- **Target Variable:** `list_price` (USD)
- **Data Dictionary:** See [`docs/data_dictionary.md`](docs/data_dictionary.md)

---

## 3. Project Directory Structure

```text
E:\Big Data Project\
├── data/
│   ├── raw/                  # Reference directory for raw dataset
│   ├── processed/            # Cleaned, partitioned Parquet datasets
│   ├── powerbi/              # Aggregated analytics datasets for Power BI
│   └── temp/                 # Local Spark spill & shuffle storage (on E: drive)
├── docs/
│   └── data_dictionary.md    # Complete 30-column metadata & type schema
├── frontend/
│   └── README.md             # Frontend architectural plan
├── models/
│   └── saved/                # Trained MLlib models & pipeline transformers
├── notebooks/                # Exploratory data analysis notebooks
├── powerbi/
│   ├── README.md             # Power BI dashboard architecture & integration guide
│   └── reports/              # Storage for .pbix templates and dashboards
├── src/
│   ├── __init__.py
│   ├── config/
│   │   ├── __init__.py
│   │   └── config.py         # Paths, explicit PySpark schemas, and Spark hardware tuning
│   ├── spark_jobs/
│   │   ├── __init__.py
│   │   ├── ingestion.py      # Distributed ingestion with custom schema
│   │   ├── cleaning.py       # Distributed data quality and outlier cleaning
│   │   └── feature_engineering.py # Spark ML transformers & feature assembling
│   ├── ml/
│   │   ├── __init__.py
│   │   ├── train.py          # Distributed model training (Random Forest, GBT, Linear)
│   │   ├── evaluate.py       # Evaluation metrics (RMSE, MAE, R²)
│   │   └── predict.py        # Valuation inference engine
│   ├── backend/
│   │   ├── __init__.py
│   │   └── app.py            # FastAPI service entrypoint
│   └── utils/
│       ├── __init__.py
│       └── logger.py         # Centralized pipeline logger
├── tests/
│   ├── __init__.py
│   └── test_environment.py   # System resources and environment validator
├── .gitignore                # Git ignore rules for big data & artifacts
├── README.md                 # Project documentation
├── realestatedataset-texas-2026-09.csv # Original untouched raw dataset
└── requirements.txt          # Essential Python dependencies
```

---

## 4. Hardware & Environment Considerations
- **Disk Allocation:** C: drive has ~0.59 GB free, whereas E: drive has ~141 GB free. The project is explicitly configured to store all Spark scratch/spill files, shuffle data, and parquet outputs on the **E: drive** (`data/temp/`).
- **RAM Constraint:** Total RAM is ~7.33 GB with ~0.7 GB currently available. Spark memory parameters are tuned to `3g` driver/executor memory to prevent out-of-memory errors.
- **Java Compatibility:** System currently has JDK 26.0.2.1 installed without `JAVA_HOME`. PySpark officially supports Java 8, 11, or 17 LTS. Installing Java 17 LTS is recommended.
- **Python Compatibility:** System currently runs Python 3.14.0. Setting up a dedicated virtual environment with Python 3.11/3.12 is recommended for stable PySpark worker compatibility.

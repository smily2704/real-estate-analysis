# Power BI Analytics & Reporting

This directory contains Power BI templates, schema mapping documents, and report artifacts.

## Planned Power BI Integration Architecture
1. **Aggregated Data Ingestion:**
   - Ingest processed, aggregated datasets from `data/powerbi/` (e.g., city-level pricing, zip code trends, historical price movement, property feature correlations).
   - Direct connection via Parquet or aggregated CSV extracts to ensure snappy dashboard performance.

2. **Dashboard Visualizations:**
   - **Market Overview:** Overall average price, price per square foot, inventory counts by city and county.
   - **Geographic Intelligence:** Map visuals displaying property pricing clusters and high-growth zip codes across Texas.
   - **Valuation Driver Analysis:** Visual impact of square footage, year built, garage, pool, and AC on property prices.
   - **Model Evaluation Dashboard:** Actual vs. Predicted price distributions and error analysis.

*Power BI templates (.pbix) will be placed in `powerbi/reports/` once aggregated datasets are generated.*

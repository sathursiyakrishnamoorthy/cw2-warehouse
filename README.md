# CW2 Warehouse: 6DATA006W Big Data Analytics

- Student ID: [your ID] | Terminal digit D0: 4 | Track: EVEN (Warehouse IoT)
- Dataset: Warehouse IoT Multi-Source Operations Data
- Publisher: colabsss
- Link: [Kaggle URL] | Date accessed: [date] | Licence: [from Kaggle page]
- File: warehouse_iot_dataset.csv | Rows: 2,500 | Columns: 18
- Label: Target (0 = stable stock, 1 = stock at risk, as published)

## Native vs derived data
- Bronze keeps all 18 native columns as text, plus ingest_timestamp,
  source_file, source_system and source_row_number.
- Silver renames native columns with a `src_` prefix and adds the derived
  Table 3 columns (record_id, product_id, category = Warehouse_ID,
  primary_metric, secondary_metric, target_label, event_timestamp,
  summary_context, scd_value).
- summary_context is GENERATED text, not source data.
- SCD2 change batch is SYNTHETIC (seed 42, effective 2024-01-19 00:00:00);
  change_origin marks every row.

## Layers (ADLS Gen2)
bronze/warehouse_iot, silver/warehouse_iot (partitioned by category),
gold/warehouse_iot, gold/dim_productstate

## How to run
1. python -m venv .venv ; activate ; pip install -r requirements.txt
2. Download the CSV into data/raw/ (do not edit it)
3. Local mode: run bronze.py, silver.py, gold.py, scd2.py, plans.py
4. ADLS mode: set USE_ADLS=1, ADLS_ACCOUNT and ADLS_KEY (environment only),
   then run the same scripts.

## Video demo: 
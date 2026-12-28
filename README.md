# Olist E-commerce Sales Analytics on Databricks

Portfolio-grade medallion pipeline for the Kaggle **Brazilian E-Commerce Public Dataset by Olist**. Raw CSVs land in a Unity Catalog volume, Auto Loader writes Bronze Delta tables, Silver cleans and upserts, and Gold (next stage) will publish business aggregates for Databricks SQL.

**GitHub:** [https://github.com/xdt-ai/olist-ecommerce](https://github.com/xdt-ai/olist-ecommerce)

## Architecture

```mermaid
flowchart LR
  CSV["Kaggle CSVs"] --> VOL["UC Volume<br/>landing/raw/entity"]
  VOL --> AL["Auto Loader<br/>availableNow"]
  AL --> BR["bronze.*<br/>all STRING + lineage"]
  BR --> SI["silver.*<br/>typed MERGE"]
  SI --> Q["silver.quarantine"]
  SI --> GO["gold.*<br/>aggregates"]
  GO --> SQL["Databricks SQL<br/>dashboard views"]
```

| Layer | Status | Role |
|---|---|---|
| Bronze | Done | Faithful CSV ingest, schema evolution, rescued data |
| Silver | Done | Cast, normalise, dedup, DQ, hash MERGE, late-arriving FK promotion |
| Gold | Next | Sales by month / category / state, delivery, seller KPIs, reviews |
| Job + SQL | Next | Asset Bundle workflow and serving views |

Catalog `olist` (widget override, Free Edition fallback `workspace`). Schemas: `landing`, `bronze`, `silver`, `gold`. Volumes: `/Volumes/<catalog>/landing/raw/<entity>/` and `/Volumes/<catalog>/landing/checkpoints/`.

## Data model

### Bronze
One table per source file. Every business column is STRING, plus `_rescued_data`, `_source_file`, `_source_file_modified_at`, `_ingested_at`.

### Silver

| Table | Grain | Business key |
|---|---|---|
| `orders` | 1 row / order | `order_id` |
| `order_items` | 1 row / line | `order_id`, `order_item_id` |
| `order_payments` | 1 row / payment | `order_id`, `payment_sequential` |
| `order_reviews` | 1 row / review–order | `review_id`, `order_id` |
| `customers` | 1 row / order-customer | `customer_id` (`customer_unique_id` is the real buyer) |
| `sellers` | 1 row / seller | `seller_id` |
| `products` | 1 row / product | `product_id` |
| `geolocation` | 1 row / ZIP prefix | `zip_code_prefix` |
| `category_translation` | 1 row / category | `product_category_name` |
| `quarantine` | 1 row / failed record | `entity`, `business_key`, `rule_id` |
| `pipeline_control` | 1 row / entity | `entity` (incremental watermark) |

`customer_id` is minted per order. Repeat-customer metrics belong on `customer_unique_id` in Gold.

## Design decisions

- **Bronze stays STRING.** A bad source value never breaks ingest. Typing is a Silver contract.
- **Explicit Silver schemas.** Extra Bronze columns from Auto Loader `addNewColumns` are ignored until the Silver cleaner is extended. A missing required column fails the job.
- **Dedup** uses the business key and `row_number()`. Most entities keep the latest `_ingested_at`, then `_source_file_modified_at`. Reviews keep the latest `review_answer_timestamp`, then `_ingested_at`. Multiple reviews per order stay in Silver.
- **Geolocation** is rolled up to ZIP: average lat/lng, most frequent city and state. Exact duplicate points are dropped before the average so copies do not inflate `point_count`. Soft geo misses (customer ZIP with no centroid) stay in Silver.
- **Quarantine, never silent drop.** Failed casts, rescued rows, invalid domains, and orphan foreign keys land in `silver.quarantine` with `rule_id` and `reason`.
- **Late-arriving dimensions.** Dimensions run before facts. Orphan quarantine rows are re-checked every run and MERGEd into Silver once the parent exists.
- **MERGE updates only when the business hash changed.** `_row_hash` is SHA-256 of business columns. Re-running with identical values is a no-op.
- **`run_mode=full`** (default) reads all Bronze. **`run_mode=incremental`** reads Bronze rows with `_ingested_at` greater than the watermark in `silver.pipeline_control`. An empty incremental batch still updates the control row (`last_success_at` now, `last_run_mode=incremental`, `rows_processed=0`) and leaves the watermark unchanged. Geolocation incremental re-aggregates every Bronze point for ZIPs that received a new row, because the average depends on history.
- **No deletes from source.** MERGE does not remove Silver keys that disappear from a later file.
- **Serverless-safe.** `trigger(availableNow=True)`, no RDD APIs, no blocked `spark.conf` hacks.

## Repository layout

```
.
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   └── 02_silver_transform.py
├── scripts/
│   └── upload_raw.ps1
├── src/olist_pipeline/
│   ├── config.py
│   ├── transforms.py
│   ├── quality.py
│   └── merge.py
├── tests/
├── requirements-dev.txt
└── README.md
```

Gold notebooks, `databricks.yml`, and SQL serving views land in later stages.

## Deploy and run

1. Clone this repo into a Databricks workspace (Repos or Asset Bundle checkout).
2. Run `notebooks/01_bronze_ingestion.py` once with widget `catalog` (`olist` or `workspace`) so the landing folders exist.
3. Upload the CSVs with `scripts/upload_raw.ps1` (Databricks CLI profile `olist`).
4. Re-run Bronze to ingest the files, then run `notebooks/02_silver_transform.py` with widgets `catalog` and `run_mode` (`full` or `incremental`).
5. Confirm Silver counts, `pipeline_control` watermarks, and `quarantine` reasons.

Re-running Bronze with no new files adds 0 rows. Re-running Silver with `full` rewrites hashes only when business columns changed.

## Local tests

```bash
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -r requirements-dev.txt
pytest
```

Tests cover the pure functions in `src/olist_pipeline` with a local SparkSession. They need Java 17+ on `PATH`.

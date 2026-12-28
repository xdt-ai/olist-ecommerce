# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 01 · Bronze Ingestion — Olist E-commerce (Auto Loader → Unity Catalog)
# MAGIC
# MAGIC **Project:** E-commerce Sales Analytics · Medallion Architecture
# MAGIC **Layer:** Bronze (raw, append-only, full fidelity)
# MAGIC
# MAGIC **What this notebook does**
# MAGIC 1. Creates the Unity Catalog objects (catalog, schemas, volumes).
# MAGIC 2. Ingests each raw CSV folder incrementally with Auto Loader into its own Bronze Delta table.
# MAGIC 3. Adds lineage/audit columns and validates the load.
# MAGIC
# MAGIC **Design choices (the "why")**
# MAGIC - **Everything lands as STRING.** Bronze is a faithful copy of the source. Typing happens in Silver,
# MAGIC   so a bad value in the source never breaks ingestion.
# MAGIC - **`_rescued_data`** captures malformed or unexpected values instead of silently dropping them.
# MAGIC - **`addNewColumns`** schema evolution: if the source adds a column, the stream stops once,
# MAGIC   records the new schema, and picks it up on restart. The retry below handles that automatically.
# MAGIC - **`trigger(availableNow=True)`** processes all new files, then stops. You get incremental
# MAGIC   ingestion at batch-job cost, and it works on serverless compute and Free Edition.

# COMMAND ----------

# MAGIC %md ## 1 · Configuration

# COMMAND ----------

# --- Unity Catalog naming --------------------------------------------------
# Job parameter / widget. Free Edition workspaces that cannot create catalogs
# can pass catalog=workspace and the rest of the code works unchanged.
dbutils.widgets.text("catalog", "olist", "Unity Catalog")
CATALOG = dbutils.widgets.get("catalog").strip() or "olist"

SCHEMA_LANDING = "landing"   # volumes for raw files + stream state
SCHEMA_BRONZE  = "bronze"
SCHEMA_SILVER  = "silver"    # created now, used in Step 2
SCHEMA_GOLD    = "gold"      # created now, used in Step 3

RAW_VOLUME        = "raw"
CHECKPOINT_VOLUME = "checkpoints"

RAW_ROOT        = f"/Volumes/{CATALOG}/{SCHEMA_LANDING}/{RAW_VOLUME}"
CHECKPOINT_ROOT = f"/Volumes/{CATALOG}/{SCHEMA_LANDING}/{CHECKPOINT_VOLUME}"

# --- Source entities -------------------------------------------------------
# One sub-folder per entity under RAW_ROOT, e.g. /Volumes/olist/landing/raw/orders/
# Upload the matching Kaggle CSV into each folder.
#   key   = folder name = bronze table name
#   value = per-entity CSV options (reviews contain free-text with line breaks)
ENTITIES = {
    "orders":              {"source_file": "olist_orders_dataset.csv",              "multiline": False},
    "order_items":         {"source_file": "olist_order_items_dataset.csv",         "multiline": False},
    "order_payments":      {"source_file": "olist_order_payments_dataset.csv",      "multiline": False},
    "order_reviews":       {"source_file": "olist_order_reviews_dataset.csv",       "multiline": True},
    "customers":           {"source_file": "olist_customers_dataset.csv",           "multiline": False},
    "sellers":             {"source_file": "olist_sellers_dataset.csv",             "multiline": False},
    "products":            {"source_file": "olist_products_dataset.csv",            "multiline": False},
    "geolocation":         {"source_file": "olist_geolocation_dataset.csv",         "multiline": False},
    "category_translation":{"source_file": "product_category_name_translation.csv", "multiline": False},
}

# COMMAND ----------

# MAGIC %md ## 2 · Unity Catalog setup (idempotent)

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")

for schema, comment in [
    (SCHEMA_LANDING, "Raw landing files and streaming state"),
    (SCHEMA_BRONZE,  "Raw, append-only Delta tables (source fidelity)"),
    (SCHEMA_SILVER,  "Cleaned, typed, deduplicated, conformed data"),
    (SCHEMA_GOLD,    "Business-level aggregates for analytics / BI"),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")

# Managed volumes: governed by UC, no external storage credentials needed.
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA_LANDING}.{RAW_VOLUME} "
          f"COMMENT 'Landing zone for raw Olist CSV files'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA_LANDING}.{CHECKPOINT_VOLUME} "
          f"COMMENT 'Auto Loader checkpoints and schema tracking'")

# Create one landing folder per entity so uploads have a clear destination.
for entity in ENTITIES:
    dbutils.fs.mkdirs(f"{RAW_ROOT}/{entity}")

print(f"✅ Upload each CSV into its folder under {RAW_ROOT}/<entity>/ before running section 3.")
for entity, cfg in ENTITIES.items():
    print(f"   {cfg['source_file']:<45} →  {RAW_ROOT}/{entity}/")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Upload the data
# MAGIC Catalog Explorer → `olist` → `landing` → `raw` → open each entity folder → **Upload to this volume**.
# MAGIC Put each CSV in its own folder. Auto Loader treats a folder as one source with one schema.

# COMMAND ----------

# MAGIC %md ## 3 · Auto Loader ingestion function

# COMMAND ----------

from pyspark.sql import DataFrame, functions as F
from pyspark.errors import StreamingQueryException


def _build_bronze_stream(entity: str, multiline: bool) -> DataFrame:
    """Return a streaming DataFrame that reads one entity's CSV folder with Auto Loader."""
    source_path = f"{RAW_ROOT}/{entity}/"
    schema_location = f"{CHECKPOINT_ROOT}/bronze_{entity}"  # schema history lives with the checkpoint

    return (
        spark.readStream.format("cloudFiles")
        # --- Auto Loader options ---
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", schema_location)    # tracks inferred schema over time
        .option("cloudFiles.inferColumnTypes", "false")           # keep everything STRING in Bronze
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")# evolve when new columns appear
        .option("rescuedDataColumn", "_rescued_data")             # never lose malformed data
        # --- CSV parsing options ---
        .option("header", "true")
        .option("multiLine", str(multiline).lower())              # free-text fields with newlines
        .option("escape", '"')                                    # Olist uses "" inside quoted text
        .load(source_path)
        # --- Lineage / audit columns (underscore prefix = technical metadata) ---
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_source_file_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )


def ingest_to_bronze(entity: str, multiline: bool = False, max_retries: int = 1) -> dict:
    """
    Incrementally load new files for `entity` into {CATALOG}.bronze.{entity}.

    Retries once if the run failed because the schema evolved (Auto Loader stops
    on purpose when it detects new columns; the restart picks them up).
    """
    target_table = f"{CATALOG}.{SCHEMA_BRONZE}.{entity}"
    checkpoint = f"{CHECKPOINT_ROOT}/bronze_{entity}"

    for attempt in range(max_retries + 1):
        try:
            query = (
                _build_bronze_stream(entity, multiline)
                .writeStream
                .option("checkpointLocation", checkpoint)  # exactly-once: which files are already loaded
                .option("mergeSchema", "true")             # let the Delta table accept evolved columns
                .trigger(availableNow=True)                # process backlog, then stop
                .queryName(f"bronze_{entity}")
                .toTable(target_table)
            )
            query.awaitTermination()
            # Sum all micro-batches; on serverless a value can be None.
            rows = 0
            for p in (query.recentProgress or []):
                n = p.get("numInputRows") if isinstance(p, dict) else getattr(p, "numInputRows", None)
                rows += int(n or 0)
            return {
                "entity": entity,
                "table": target_table,
                "rows_this_run": rows,
                "status": "OK",
            }
        except StreamingQueryException as e:
            schema_changed = "UnknownFieldException" in str(e) or "UNKNOWN_FIELD" in str(e)
            if schema_changed and attempt < max_retries:
                print(f"↻ {entity}: schema evolved, restarting stream to pick up new columns…")
                continue
            raise

# COMMAND ----------

# MAGIC %md ## 4 · Run ingestion for all entities

# COMMAND ----------

results = []
for entity, cfg in ENTITIES.items():
    # Skip empty folders so a missing upload doesn't fail the whole run.
    if not dbutils.fs.ls(f"{RAW_ROOT}/{entity}"):
        print(f"⚠️  {entity}: no files found, skipping")
        results.append({"entity": entity, "table": None, "rows_this_run": 0, "status": "SKIPPED"})
        continue
    res = ingest_to_bronze(entity, multiline=cfg["multiline"])
    print(f"✅ {res['table']:<40} +{(res['rows_this_run'] or 0):>8,} rows")
    results.append(res)

display(spark.createDataFrame(results, "entity STRING, table STRING, rows_this_run BIGINT, status STRING"))

# COMMAND ----------

# MAGIC %md ## 5 · Validation
# MAGIC Run these after every load. Re-running section 4 with no new files should add **0 rows**.
# MAGIC That shows the checkpoint is working and the pipeline is idempotent.

# COMMAND ----------

from functools import reduce

checks = []
for entity in ENTITIES:
    table = f"{CATALOG}.{SCHEMA_BRONZE}.{entity}"
    if not spark.catalog.tableExists(table):
        continue
    df = spark.table(table)
    checks.append(
        df.agg(
            F.lit(entity).alias("entity"),
            F.count("*").alias("total_rows"),
            F.countDistinct("_source_file").alias("files_loaded"),
            F.sum(F.when(F.col("_rescued_data").isNotNull(), 1).otherwise(0)).alias("rows_with_rescued_data"),
            F.max("_ingested_at").alias("last_ingested_at"),
        )
    )

display(reduce(DataFrame.unionByName, checks).orderBy("entity"))

# COMMAND ----------

# Peek at a table: note every business column is STRING, plus the audit columns.
display(spark.table(f"{CATALOG}.{SCHEMA_BRONZE}.orders").limit(10))

# COMMAND ----------

# Document the table in Unity Catalog. Good governance, and it reads well in a portfolio.
for entity in ENTITIES:
    table = f"{CATALOG}.{SCHEMA_BRONZE}.{entity}"
    if spark.catalog.tableExists(table):
        spark.sql(f"""
            COMMENT ON TABLE {table} IS
            'Bronze: raw Olist {entity} ingested via Auto Loader (all STRING). Source: Kaggle Olist dataset.'
        """)

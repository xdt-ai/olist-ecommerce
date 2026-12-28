# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver Transform — clean, quarantine, MERGE
# MAGIC
# MAGIC **Layer:** Silver (typed, deduplicated, conformed)
# MAGIC
# MAGIC Reads Bronze STRING tables, applies the Silver contract, and upserts Delta tables.
# MAGIC Failing rows go to `silver.quarantine` with a reason. Nothing is dropped silently.
# MAGIC
# MAGIC **Run modes**
# MAGIC - `full` (default): read every Bronze row, rebuild each entity's quarantine slice.
# MAGIC - `incremental`: read Bronze rows with `_ingested_at` greater than the last successful
# MAGIC   watermark in `silver.pipeline_control`. MERGE still runs on the business key and
# MAGIC   updates a Silver row only when the business-column hash changed. An empty batch
# MAGIC   still writes a control row (`last_run_mode=incremental`, `rows_processed=0`).
# MAGIC
# MAGIC Dimensions run before facts. After every entity is processed, orphan quarantine rows
# MAGIC are re-checked so a late-arriving customer, order, product, or seller can promote
# MAGIC the fact into Silver.

# COMMAND ----------

# MAGIC %md ## 1 · Widgets, imports, catalog

# COMMAND ----------

import os
import sys

dbutils.widgets.text("catalog", "olist", "Unity Catalog")
dbutils.widgets.dropdown("run_mode", "full", ["full", "incremental"], "Run mode")

CATALOG = dbutils.widgets.get("catalog").strip() or "olist"
RUN_MODE = dbutils.widgets.get("run_mode").strip().lower() or "full"


def _add_src_to_path() -> str:
    """Locate src/olist_pipeline whether the notebook cwd is the repo root or notebooks/."""
    here = os.getcwd()
    for candidate in (
        os.path.join(here, "src"),
        os.path.join(here, "..", "src"),
        os.path.abspath("src"),
        os.path.abspath(os.path.join("..", "src")),
    ):
        path = os.path.abspath(candidate)
        if os.path.isdir(os.path.join(path, "olist_pipeline")):
            if path not in sys.path:
                sys.path.insert(0, path)
            return path
    raise RuntimeError("Could not find src/olist_pipeline. Run this notebook from the repo root.")


SRC_ROOT = _add_src_to_path()
print(f"catalog={CATALOG}  run_mode={RUN_MODE}  src={SRC_ROOT}")

# COMMAND ----------

from pyspark.sql import functions as F

from olist_pipeline.config import (
    BRONZE_REQUIRED_COLUMNS,
    DIMENSION_ENTITIES,
    FACT_ENTITIES,
    PROCESS_ORDER,
    resolve_run_mode,
    silver_table,
)
from olist_pipeline.merge import (
    apply_fact_foreign_keys,
    assert_bronze_contract,
    bronze_max_ingested_at,
    delete_quarantine_keys,
    ensure_control_table,
    ensure_quarantine_table,
    ensure_silver_schema,
    get_watermark,
    merge_silver,
    prepare_silver_frame,
    read_bronze,
    record_empty_incremental,
    recheck_orphan_quarantine,
    refresh_product_categories,
    replace_quarantine_entity,
    set_watermark,
    table_exists,
    to_quarantine_rows,
    upsert_quarantine_rows,
)
from olist_pipeline.quality import apply_entity_rules, split_valid_invalid
from olist_pipeline.transforms import (
    aggregate_geolocation,
    business_key_expr,
    clean_bronze,
    clean_geolocation_points,
    enrich_products,
    point_key_expr,
)
from olist_pipeline.config import bronze_table

RUN_MODE = resolve_run_mode(RUN_MODE)

# COMMAND ----------

# MAGIC %md ## 2 · Silver control objects

# COMMAND ----------

ensure_silver_schema(spark, CATALOG)
ensure_control_table(spark, CATALOG)
ensure_quarantine_table(spark, CATALOG)

# COMMAND ----------

# MAGIC %md ## 3 · Entity processors
# MAGIC
# MAGIC Schema evolution: Bronze may add columns through Auto Loader `addNewColumns`.
# MAGIC Silver selects an explicit contract and ignores unknown columns until this notebook
# MAGIC is extended. A missing required Bronze column fails the job.

# COMMAND ----------

def _is_empty(df) -> bool:
    return df.limit(1).count() == 0


def _write_quarantine(entity: str, invalid_df, key_expr) -> int:
    rows = to_quarantine_rows(invalid_df, entity, key_expr)
    count = rows.count()
    if RUN_MODE == "full":
        replace_quarantine_entity(spark, CATALOG, entity, rows)
    else:
        upsert_quarantine_rows(spark, CATALOG, rows)
    return count


def process_standard_entity(entity: str) -> dict:
    bronze_name = bronze_table(CATALOG, entity)
    if not table_exists(spark, bronze_name):
        print(f"⚠️  {entity}: Bronze table missing, skipping")
        return {"entity": entity, "status": "SKIPPED", "rows_read": 0, "rows_valid": 0, "rows_quarantined": 0}

    watermark = get_watermark(spark, CATALOG, entity)
    bronze = read_bronze(spark, CATALOG, entity, RUN_MODE, watermark)
    assert_bronze_contract(bronze, entity, BRONZE_REQUIRED_COLUMNS[entity])

    rows_read = bronze.count()
    if rows_read == 0 and RUN_MODE == "incremental":
        record_empty_incremental(spark, CATALOG, entity, watermark)
        print(f"·  {entity}: no new Bronze rows; control row updated")
        return {
            "entity": entity,
            "status": "NO_NEW_ROWS",
            "rows_read": 0,
            "rows_valid": 0,
            "rows_quarantined": 0,
            "rows_processed": 0,
        }
    if rows_read == 0:
        print(f"·  {entity}: no Bronze rows")
        return {"entity": entity, "status": "NO_NEW_ROWS", "rows_read": 0, "rows_valid": 0, "rows_quarantined": 0}

    cleaned = clean_bronze(bronze, entity)
    checked = apply_entity_rules(cleaned, entity)
    checked = apply_fact_foreign_keys(spark, CATALOG, entity, checked)
    valid, invalid = split_valid_invalid(checked)

    if entity == "products":
        translation_name = silver_table(CATALOG, "category_translation")
        translation = (
            spark.table(translation_name)
            if table_exists(spark, translation_name)
            else spark.createDataFrame(
                [],
                "product_category_name STRING, product_category_name_english STRING",
            )
        )
        valid = enrich_products(valid, translation)

    prepared = prepare_silver_frame(valid, entity)
    merge_silver(spark, CATALOG, entity, prepared)

    resolved = prepared.select(business_key_expr(entity).alias("business_key"))
    delete_quarantine_keys(spark, CATALOG, entity, resolved)

    quarantined = _write_quarantine(entity, invalid, business_key_expr(entity))
    valid_count = prepared.count()

    set_watermark(
        spark,
        CATALOG,
        entity,
        bronze_max_ingested_at(spark, CATALOG, entity),
        RUN_MODE,
        rows_read,
        valid_count,
        quarantined,
    )
    print(f"✅ {silver_table(CATALOG, entity):<42} valid={valid_count:>8,}  quarantine={quarantined:>6,}")
    return {
        "entity": entity,
        "status": "OK",
        "rows_read": rows_read,
        "rows_valid": valid_count,
        "rows_quarantined": quarantined,
    }


def process_geolocation() -> dict:
    """Point-level DQ, then ZIP rollup: avg lat/lng and most frequent city/state."""
    entity = "geolocation"
    bronze_name = bronze_table(CATALOG, entity)
    if not table_exists(spark, bronze_name):
        print(f"⚠️  {entity}: Bronze table missing, skipping")
        return {"entity": entity, "status": "SKIPPED", "rows_read": 0, "rows_valid": 0, "rows_quarantined": 0}

    watermark = get_watermark(spark, CATALOG, entity)
    bronze_all = spark.table(bronze_name)
    assert_bronze_contract(bronze_all, entity, BRONZE_REQUIRED_COLUMNS[entity])

    if RUN_MODE == "incremental" and watermark is not None:
        new_rows = bronze_all.where(F.col("_ingested_at") > F.lit(watermark))
        rows_read = new_rows.count()
        if rows_read == 0:
            record_empty_incremental(spark, CATALOG, entity, watermark)
            print(f"·  {entity}: no new Bronze rows; control row updated")
            return {
                "entity": entity,
                "status": "NO_NEW_ROWS",
                "rows_read": 0,
                "rows_valid": 0,
                "rows_quarantined": 0,
                "rows_processed": 0,
            }
        # A new point changes the ZIP average, so re-read every Bronze point for affected ZIPs.
        affected = (
            clean_geolocation_points(new_rows)
            .select("zip_code_prefix")
            .where(F.col("zip_code_prefix").isNotNull())
            .distinct()
        )
        source = (
            clean_geolocation_points(bronze_all)
            .join(affected, on="zip_code_prefix", how="inner")
        )
        # Points with a null ZIP cannot join; keep the new invalid ones for quarantine.
        null_zip_new = clean_geolocation_points(new_rows).where(F.col("zip_code_prefix").isNull())
        source = source.unionByName(null_zip_new, allowMissingColumns=True)
    else:
        source = bronze_all
        rows_read = source.count()
        source = clean_geolocation_points(source)

    checked = apply_entity_rules(source, entity)
    valid_points, invalid_points = split_valid_invalid(checked)

    rolled = aggregate_geolocation(valid_points.drop("_dq_rule_id", "_dq_reason", "_cast_failed", "_rescued_data"))
    prepared = prepare_silver_frame(rolled, entity)
    merge_silver(spark, CATALOG, entity, prepared)

    quarantined = _write_quarantine(entity, invalid_points, point_key_expr())
    valid_count = prepared.count()

    set_watermark(
        spark,
        CATALOG,
        entity,
        bronze_max_ingested_at(spark, CATALOG, entity),
        RUN_MODE,
        rows_read,
        valid_count,
        quarantined,
    )
    print(f"✅ {silver_table(CATALOG, entity):<42} zips={valid_count:>8,}  quarantine={quarantined:>6,}")
    return {
        "entity": entity,
        "status": "OK",
        "rows_read": rows_read,
        "rows_valid": valid_count,
        "rows_quarantined": quarantined,
    }

# COMMAND ----------

# MAGIC %md ## 4 · Run dimensions, then facts

# COMMAND ----------

results = []
for entity in DIMENSION_ENTITIES:
    if entity == "geolocation":
        results.append(process_geolocation())
    else:
        results.append(process_standard_entity(entity))

# Late translations should refresh English names on products already in Silver.
refresh_product_categories(spark, CATALOG)

for entity in FACT_ENTITIES:
    results.append(process_standard_entity(entity))

# COMMAND ----------

# MAGIC %md ## 5 · Re-check orphan quarantine
# MAGIC A fact that arrived before its parent stays in quarantine with an `orphan_*` reason.
# MAGIC Every run retries those rows and MERGEs them into Silver once the parent exists.

# COMMAND ----------

promoted = recheck_orphan_quarantine(spark, CATALOG)
print("Promoted from quarantine:", promoted)

# COMMAND ----------

# MAGIC %md ## 6 · Validation

# COMMAND ----------

display(spark.createDataFrame(results))

summary = []
for entity in PROCESS_ORDER:
    name = silver_table(CATALOG, entity)
    if not table_exists(spark, name):
        continue
    summary.append(
        spark.table(name).agg(
            F.lit(entity).alias("entity"),
            F.count("*").alias("silver_rows"),
            F.max("_silver_processed_at").alias("last_processed_at"),
        )
    )

if summary:
    from functools import reduce
    from pyspark.sql import DataFrame

    display(reduce(DataFrame.unionByName, summary).orderBy("entity"))

display(spark.table(silver_table(CATALOG, "pipeline_control")).orderBy("entity"))
display(
    spark.table(silver_table(CATALOG, "quarantine"))
    .groupBy("entity", "rule_id")
    .count()
    .orderBy("entity", "rule_id")
)

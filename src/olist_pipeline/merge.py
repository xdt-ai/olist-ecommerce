"""Delta / Unity Catalog helpers: watermarks, hash MERGE, quarantine, comments.

Notebooks call these functions. Pure transforms stay in transforms.py / quality.py.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Iterable

from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from olist_pipeline.config import (
    CONTROL_TABLE,
    LINEAGE_COLUMNS,
    ORPHAN_RULE_IDS,
    QUARANTINE_TABLE,
    SCHEMA_SILVER,
    SILVER_COLUMNS,
    SILVER_KEYS,
    TABLE_COMMENTS,
    bronze_table,
    silver_table,
)
from olist_pipeline.quality import apply_fk_check, split_valid_invalid
from olist_pipeline.transforms import add_row_hash, business_key_expr, deduplicate

CONTROL_SCHEMA = StructType(
    [
        StructField("entity", StringType(), False),
        StructField("last_watermark", TimestampType(), True),
        StructField("last_success_at", TimestampType(), True),
        StructField("last_run_mode", StringType(), True),
        StructField("rows_read", LongType(), True),
        StructField("rows_valid", LongType(), True),
        StructField("rows_quarantined", LongType(), True),
        StructField("rows_processed", LongType(), True),
    ]
)

QUARANTINE_SCHEMA = StructType(
    [
        StructField("entity", StringType(), False),
        StructField("business_key", StringType(), False),
        StructField("rule_id", StringType(), False),
        StructField("reason", StringType(), True),
        StructField("payload", StringType(), True),
        StructField("_source_file", StringType(), True),
        StructField("_ingested_at", TimestampType(), True),
        StructField("_quarantined_at", TimestampType(), True),
    ]
)

COLUMN_COMMENTS: dict[str, dict[str, str]] = {
    "orders": {
        "order_id": "Natural order key from Olist.",
        "customer_id": "Per-order customer key. Join to silver.customers.",
        "order_status": "Lower-cased lifecycle status.",
        "is_delivery_date_missing": "True when status is delivered but the customer delivery timestamp is null.",
        "_row_hash": "SHA-256 of business columns. MERGE updates only when this value changes.",
    },
    "customers": {
        "customer_id": "Per-order customer identifier.",
        "customer_unique_id": "Persistent buyer identifier across orders.",
        "customer_zip_code_prefix": "5-digit ZIP prefix stored as text.",
    },
    "order_reviews": {
        "review_id": "Review identifier. Not unique on its own in the source.",
        "order_id": "Order the review belongs to.",
        "review_score": "Score from 1 to 5.",
    },
    "geolocation": {
        "zip_code_prefix": "5-digit ZIP prefix. Grain of this table.",
        "lat": "Average latitude of distinct valid points for the ZIP.",
        "lng": "Average longitude of distinct valid points for the ZIP.",
        "city": "Most frequent city name for the ZIP.",
        "state": "Most frequent state code for the ZIP.",
        "point_count": "Number of distinct valid points that contributed to the averages.",
    },
    "products": {
        "product_category_name": "Portuguese category, lower-cased.",
        "product_category_name_english": "English category when a translation exists.",
        "category_translated": "False when the Portuguese category has no translation row.",
        "product_name_length": "Renamed from the source typo product_name_lenght.",
        "product_description_length": "Renamed from the source typo product_description_lenght.",
    },
    "quarantine": {
        "rule_id": "First failing quality or foreign-key rule.",
        "reason": "Human-readable explanation of the failure.",
        "payload": "JSON of the cleaned row, used to re-check late-arriving parents.",
        "business_key": "Pipe-separated Silver business key, or point key for geolocation.",
    },
}


def table_exists(spark: SparkSession, name: str) -> bool:
    return spark.catalog.tableExists(name)


def ensure_silver_schema(spark: SparkSession, catalog: str) -> None:
    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS {catalog}.{SCHEMA_SILVER} "
        "COMMENT 'Cleaned, typed, deduplicated, conformed data'"
    )


def ensure_control_table(spark: SparkSession, catalog: str) -> str:
    name = silver_table(catalog, CONTROL_TABLE)
    if not table_exists(spark, name):
        (
            spark.createDataFrame([], CONTROL_SCHEMA)
            .write.format("delta")
            .mode("overwrite")
            .saveAsTable(name)
        )
        spark.sql(
            f"COMMENT ON TABLE {name} IS '{TABLE_COMMENTS[CONTROL_TABLE]}'"
        )
        return name
    if "rows_processed" not in spark.table(name).columns:
        spark.sql(f"ALTER TABLE {name} ADD COLUMN rows_processed BIGINT")
    return name


def ensure_quarantine_table(spark: SparkSession, catalog: str) -> str:
    name = silver_table(catalog, QUARANTINE_TABLE)
    if not table_exists(spark, name):
        (
            spark.createDataFrame([], QUARANTINE_SCHEMA)
            .write.format("delta")
            .mode("overwrite")
            .saveAsTable(name)
        )
        spark.sql(
            f"COMMENT ON TABLE {name} IS '{TABLE_COMMENTS[QUARANTINE_TABLE]}'"
        )
    return name


def get_watermark(spark: SparkSession, catalog: str, entity: str):
    control = silver_table(catalog, CONTROL_TABLE)
    if not table_exists(spark, control):
        return None
    rows = (
        spark.table(control)
        .where(F.col("entity") == entity)
        .select("last_watermark")
        .limit(1)
        .collect()
    )
    if not rows:
        return None
    return rows[0]["last_watermark"]


def empty_incremental_metrics(watermark, now: datetime) -> dict:
    """Control-row values when incremental finds no new Bronze rows.

    The watermark stays put. The run is still a success, with zero rows processed.
    """
    return {
        "last_watermark": watermark,
        "last_success_at": now,
        "last_run_mode": "incremental",
        "rows_read": 0,
        "rows_valid": 0,
        "rows_quarantined": 0,
        "rows_processed": 0,
    }


def set_watermark(
    spark: SparkSession,
    catalog: str,
    entity: str,
    watermark,
    run_mode: str,
    rows_read: int,
    rows_valid: int,
    rows_quarantined: int,
    rows_processed: int | None = None,
    success_at: datetime | None = None,
) -> None:
    from delta.tables import DeltaTable

    if rows_processed is None:
        rows_processed = rows_read
    if success_at is None:
        success_at = datetime.now(timezone.utc).replace(tzinfo=None)

    control = ensure_control_table(spark, catalog)
    update = spark.createDataFrame(
        [
            (
                entity,
                watermark,
                success_at,
                run_mode,
                int(rows_read),
                int(rows_valid),
                int(rows_quarantined),
                int(rows_processed),
            )
        ],
        CONTROL_SCHEMA,
    )
    (
        DeltaTable.forName(spark, control)
        .alias("t")
        .merge(update.alias("s"), "t.entity = s.entity")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def record_empty_incremental(spark: SparkSession, catalog: str, entity: str, watermark) -> dict:
    """Write a zero-row incremental success without moving the watermark."""
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    metrics = empty_incremental_metrics(watermark, now)
    set_watermark(
        spark,
        catalog,
        entity,
        metrics["last_watermark"],
        metrics["last_run_mode"],
        metrics["rows_read"],
        metrics["rows_valid"],
        metrics["rows_quarantined"],
        rows_processed=metrics["rows_processed"],
        success_at=metrics["last_success_at"],
    )
    return metrics


def bronze_max_ingested_at(spark: SparkSession, catalog: str, entity: str):
    table = bronze_table(catalog, entity)
    if not table_exists(spark, table):
        return None
    row = spark.table(table).agg(F.max("_ingested_at").alias("mx")).collect()[0]
    return row["mx"]


def read_bronze(
    spark: SparkSession,
    catalog: str,
    entity: str,
    run_mode: str,
    watermark,
) -> DataFrame:
    df = spark.table(bronze_table(catalog, entity))
    if run_mode == "incremental" and watermark is not None:
        df = df.where(F.col("_ingested_at") > F.lit(watermark))
    return df


def assert_bronze_contract(df: DataFrame, entity: str, required: Iterable[str]) -> None:
    """Fail the job when a required Bronze column is missing. Extra columns are ignored."""
    missing = [col for col in required if col not in df.columns]
    if missing:
        raise ValueError(
            f"Bronze {entity} is missing required columns {missing}. "
            "Silver uses an explicit contract; add the columns to the cleaner before rerunning."
        )
    missing_lineage = [col for col in LINEAGE_COLUMNS if col not in df.columns]
    if missing_lineage:
        raise ValueError(f"Bronze {entity} is missing lineage columns {missing_lineage}.")


def empty_parent(spark: SparkSession, key_col: str) -> DataFrame:
    return spark.createDataFrame([], StructType([StructField(key_col, StringType(), True)]))


def read_silver_or_empty(spark: SparkSession, catalog: str, entity: str, key_col: str) -> DataFrame:
    name = silver_table(catalog, entity)
    if table_exists(spark, name):
        return spark.table(name)
    return empty_parent(spark, key_col)


def apply_fact_foreign_keys(
    spark: SparkSession, catalog: str, entity: str, df: DataFrame
) -> DataFrame:
    """Resolve FKs against current Silver dimensions / orders."""
    if entity == "orders":
        customers = read_silver_or_empty(spark, catalog, "customers", "customer_id")
        return apply_fk_check(
            df,
            "customer_id",
            customers,
            "customer_id",
            "orphan_customer",
            "customer_id is not present in silver.customers",
        )
    if entity == "order_items":
        orders = read_silver_or_empty(spark, catalog, "orders", "order_id")
        products = read_silver_or_empty(spark, catalog, "products", "product_id")
        sellers = read_silver_or_empty(spark, catalog, "sellers", "seller_id")
        df = apply_fk_check(
            df, "order_id", orders, "order_id", "orphan_order",
            "order_id is not present in silver.orders",
        )
        df = apply_fk_check(
            df, "product_id", products, "product_id", "orphan_product",
            "product_id is not present in silver.products",
        )
        return apply_fk_check(
            df, "seller_id", sellers, "seller_id", "orphan_seller",
            "seller_id is not present in silver.sellers",
        )
    if entity in {"order_payments", "order_reviews"}:
        orders = read_silver_or_empty(spark, catalog, "orders", "order_id")
        return apply_fk_check(
            df, "order_id", orders, "order_id", "orphan_order",
            "order_id is not present in silver.orders",
        )
    return df


def prepare_silver_frame(df: DataFrame, entity: str) -> DataFrame:
    """Dedup, hash, stamp, and project the Silver contract."""
    keyed = deduplicate(df, entity)
    hashed = add_row_hash(keyed, entity).withColumn(
        "_silver_processed_at", F.current_timestamp()
    )
    return hashed.select(*SILVER_COLUMNS[entity])


def merge_silver(spark: SparkSession, catalog: str, entity: str, source: DataFrame) -> None:
    """Insert new keys; update only when the business-column hash changed."""
    from delta.tables import DeltaTable

    target = silver_table(catalog, entity)
    if source.limit(1).count() == 0:
        return
    if not table_exists(spark, target):
        (
            source.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target)
        )
        apply_table_comments(spark, catalog, entity)
        return

    keys = SILVER_KEYS[entity]
    condition = " AND ".join([f"t.{k} = s.{k}" for k in keys])
    (
        DeltaTable.forName(spark, target)
        .alias("t")
        .merge(source.alias("s"), condition)
        .whenMatchedUpdateAll(condition="t._row_hash <> s._row_hash OR t._row_hash IS NULL")
        .whenNotMatchedInsertAll()
        .execute()
    )
    apply_table_comments(spark, catalog, entity)


def _payload_columns(df: DataFrame) -> list[str]:
    skip = {"_dq_rule_id", "_dq_reason", "_rn"}
    return [c for c in df.columns if c not in skip]


def to_quarantine_rows(df: DataFrame, entity: str, key_expr) -> DataFrame:
    payload_cols = _payload_columns(df)
    return df.select(
        F.lit(entity).alias("entity"),
        key_expr.alias("business_key"),
        F.col("_dq_rule_id").alias("rule_id"),
        F.col("_dq_reason").alias("reason"),
        F.to_json(F.struct(*[F.col(c) for c in payload_cols])).alias("payload"),
        F.col("_source_file"),
        F.col("_ingested_at"),
        F.current_timestamp().alias("_quarantined_at"),
    )


def replace_quarantine_entity(
    spark: SparkSession, catalog: str, entity: str, rows: DataFrame
) -> None:
    """Full-mode rewrite of one entity's quarantine slice."""
    table = ensure_quarantine_table(spark, catalog)
    spark.sql(f"DELETE FROM {table} WHERE entity = '{entity}'")
    if rows.limit(1).count() == 0:
        return
    rows.select(*[f.name for f in QUARANTINE_SCHEMA.fields]).write.format("delta").mode(
        "append"
    ).saveAsTable(table)


def upsert_quarantine_rows(spark: SparkSession, catalog: str, rows: DataFrame) -> None:
    from delta.tables import DeltaTable

    table = ensure_quarantine_table(spark, catalog)
    if rows.limit(1).count() == 0:
        return
    staged = rows.select(*[f.name for f in QUARANTINE_SCHEMA.fields])
    (
        DeltaTable.forName(spark, table)
        .alias("t")
        .merge(
            staged.alias("s"),
            "t.entity = s.entity AND t.business_key = s.business_key AND t.rule_id = s.rule_id",
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def delete_quarantine_keys(
    spark: SparkSession, catalog: str, entity: str, keys: DataFrame
) -> None:
    """Drop quarantine rows whose business key is now valid in Silver."""
    table = silver_table(catalog, QUARANTINE_TABLE)
    if not table_exists(spark, table) or keys.limit(1).count() == 0:
        return
    keys.select(F.col("business_key")).distinct().createOrReplaceTempView(
        "_olist_resolved_keys"
    )
    spark.sql(
        f"""
        DELETE FROM {table}
        WHERE entity = '{entity}'
          AND business_key IN (SELECT business_key FROM _olist_resolved_keys)
        """
    )


def apply_table_comments(spark: SparkSession, catalog: str, entity: str) -> None:
    table = silver_table(catalog, entity)
    if not table_exists(spark, table):
        return
    comment = TABLE_COMMENTS.get(entity)
    if comment:
        spark.sql(f"COMMENT ON TABLE {table} IS '{comment}'")
    for column, text in COLUMN_COMMENTS.get(entity, {}).items():
        if column in spark.table(table).columns:
            safe = text.replace("'", "\\'")
            spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} COMMENT '{safe}'")


def refresh_product_categories(spark: SparkSession, catalog: str) -> None:
    """Re-apply translations so a late category file updates existing products."""
    products_name = silver_table(catalog, "products")
    translation_name = silver_table(catalog, "category_translation")
    if not table_exists(spark, products_name) or not table_exists(spark, translation_name):
        return
    products = spark.table(products_name).drop(
        "product_category_name_english", "category_translated", "_row_hash", "_silver_processed_at"
    )
    from olist_pipeline.transforms import enrich_products

    enriched = enrich_products(products, spark.table(translation_name))
    prepared = (
        add_row_hash(enriched, "products")
        .withColumn("_silver_processed_at", F.current_timestamp())
        .select(*SILVER_COLUMNS["products"])
    )
    merge_silver(spark, catalog, "products", prepared)


def reconstruct_from_payload(spark: SparkSession, rows: DataFrame, schema) -> DataFrame:
    return rows.select(
        F.from_json(F.col("payload"), schema).alias("_row"),
        F.col("business_key"),
        F.col("rule_id"),
    ).select("_row.*", "business_key", "rule_id")


def recheck_orphan_quarantine(spark: SparkSession, catalog: str) -> dict[str, int]:
    """Promote quarantined orphans whose parents now exist. Repeat so orders unblock items."""
    promoted = {entity: 0 for entity in ("orders", "order_items", "order_payments", "order_reviews")}
    quarantine_name = silver_table(catalog, QUARANTINE_TABLE)
    if not table_exists(spark, quarantine_name):
        return promoted

    # Two passes: orders first, then facts that depend on orders.
    for _ in range(2):
        for entity in ("orders", "order_items", "order_payments", "order_reviews"):
            n = _promote_entity_orphans(spark, catalog, entity)
            promoted[entity] += n
    return promoted


def _payload_ddl(spark: SparkSession, payload: str) -> str:
    """Infer a from_json schema without RDDs so the path stays serverless-safe."""
    return (
        spark.range(1)
        .select(F.schema_of_json(F.lit(payload)).alias("ddl"))
        .collect()[0]["ddl"]
    )


def _promote_entity_orphans(spark: SparkSession, catalog: str, entity: str) -> int:
    quarantine_name = silver_table(catalog, QUARANTINE_TABLE)
    orphans = (
        spark.table(quarantine_name)
        .where(F.col("entity") == entity)
        .where(F.col("rule_id").isin(list(ORPHAN_RULE_IDS)))
    )
    sample_row = orphans.select("payload").limit(1).collect()
    if not sample_row or not sample_row[0]["payload"]:
        return 0

    ddl = _payload_ddl(spark, sample_row[0]["payload"])
    reconstructed = orphans.select(
        F.from_json(F.col("payload"), ddl).alias("_row"),
        "business_key",
    ).select("_row.*", "business_key")

    for col in ("_dq_rule_id", "_dq_reason", "rule_id"):
        if col in reconstructed.columns:
            reconstructed = reconstructed.drop(col)

    checked = reconstructed.withColumn("_dq_rule_id", F.lit(None).cast("string")).withColumn(
        "_dq_reason", F.lit(None).cast("string")
    )
    checked = apply_fact_foreign_keys(spark, catalog, entity, checked)
    valid, _still = split_valid_invalid(checked)
    valid_count = valid.count()
    if valid_count == 0:
        return 0

    prepared = prepare_silver_frame(valid.drop("business_key"), entity)
    merge_silver(spark, catalog, entity, prepared)
    resolved = valid.select("business_key").distinct()
    delete_quarantine_keys(spark, catalog, entity, resolved)
    return valid_count

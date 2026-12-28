"""Catalog names, entity contracts, and Silver processing order.

Keep business constants here so notebooks stay free of hard-coded lists.
"""

from __future__ import annotations

DEFAULT_CATALOG = "olist"
FALLBACK_CATALOG = "workspace"

SCHEMA_LANDING = "landing"
SCHEMA_BRONZE = "bronze"
SCHEMA_SILVER = "silver"
SCHEMA_GOLD = "gold"

CONTROL_TABLE = "pipeline_control"
QUARANTINE_TABLE = "quarantine"

# Dimensions first so fact foreign keys can resolve in the same run.
DIMENSION_ENTITIES = (
    "category_translation",
    "customers",
    "sellers",
    "products",
    "geolocation",
)
FACT_ENTITIES = (
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
)
PROCESS_ORDER = DIMENSION_ENTITIES + FACT_ENTITIES

# Bronze table name matches the landing folder / Auto Loader entity.
BRONZE_REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "orders": (
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ),
    "order_items": (
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
    ),
    "order_payments": (
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    ),
    "order_reviews": (
        "review_id",
        "order_id",
        "review_score",
        "review_comment_title",
        "review_comment_message",
        "review_creation_date",
        "review_answer_timestamp",
    ),
    "customers": (
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ),
    "sellers": (
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
    ),
    "products": (
        "product_id",
        "product_category_name",
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ),
    "geolocation": (
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
        "geolocation_city",
        "geolocation_state",
    ),
    "category_translation": (
        "product_category_name",
        "product_category_name_english",
    ),
}

LINEAGE_COLUMNS = (
    "_rescued_data",
    "_source_file",
    "_source_file_modified_at",
    "_ingested_at",
)

# Silver grain keys. Geolocation is aggregated, so the Silver key differs from Bronze.
SILVER_KEYS: dict[str, tuple[str, ...]] = {
    "orders": ("order_id",),
    "order_items": ("order_id", "order_item_id"),
    "order_payments": ("order_id", "payment_sequential"),
    "order_reviews": ("review_id", "order_id"),
    "customers": ("customer_id",),
    "sellers": ("seller_id",),
    "products": ("product_id",),
    "geolocation": ("zip_code_prefix",),
    "category_translation": ("product_category_name",),
}

# Business columns that participate in the MERGE row hash. Lineage is excluded
# so a re-ingest of identical values does not rewrite the Silver row.
HASH_COLUMNS: dict[str, tuple[str, ...]] = {
    "orders": (
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "is_delivery_date_missing",
    ),
    "order_items": (
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
    ),
    "order_payments": (
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value",
    ),
    "order_reviews": (
        "review_id",
        "order_id",
        "review_score",
        "review_comment_title",
        "review_comment_message",
        "review_creation_date",
        "review_answer_timestamp",
    ),
    "customers": (
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ),
    "sellers": (
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
    ),
    "products": (
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "category_translated",
        "product_name_length",
        "product_description_length",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm",
    ),
    "geolocation": (
        "zip_code_prefix",
        "lat",
        "lng",
        "city",
        "state",
        "point_count",
    ),
    "category_translation": (
        "product_category_name",
        "product_category_name_english",
    ),
}

# Columns persisted on each Silver table, in write order.
SILVER_COLUMNS: dict[str, tuple[str, ...]] = {
    entity: HASH_COLUMNS[entity]
    + ("_source_file", "_source_file_modified_at", "_ingested_at", "_row_hash", "_silver_processed_at")
    for entity in HASH_COLUMNS
}

ORDER_STATUSES = frozenset(
    {
        "approved",
        "canceled",
        "created",
        "delivered",
        "invoiced",
        "processing",
        "shipped",
        "unavailable",
    }
)
PAYMENT_TYPES = frozenset(
    {"credit_card", "boleto", "voucher", "debit_card", "not_defined"}
)
BRAZIL_STATES = frozenset(
    {
        "AC", "AL", "AP", "AM", "BA", "CE", "DF", "ES", "GO", "MA",
        "MT", "MS", "MG", "PA", "PB", "PR", "PE", "PI", "RJ", "RN",
        "RS", "RO", "RR", "SC", "SP", "SE", "TO",
    }
)

# Loose Brazil bounding box; points outside are treated as corrupt GPS.
LAT_MIN, LAT_MAX = -34.0, 6.0
LNG_MIN, LNG_MAX = -74.0, -34.0

ORPHAN_RULE_IDS = frozenset(
    {"orphan_customer", "orphan_order", "orphan_product", "orphan_seller"}
)

TABLE_COMMENTS: dict[str, str] = {
    "orders": "Silver: one cleaned row per order_id. Typed timestamps, validated status, late customer FKs quarantined.",
    "order_items": "Silver: one cleaned row per order line (order_id, order_item_id).",
    "order_payments": "Silver: one cleaned row per payment (order_id, payment_sequential).",
    "order_reviews": "Silver: one cleaned row per (review_id, order_id). Multiple reviews per order are kept.",
    "customers": "Silver: one row per customer_id. customer_unique_id is the persistent buyer.",
    "sellers": "Silver: one cleaned row per seller_id.",
    "products": "Silver: one cleaned row per product_id, with English category when a translation exists.",
    "geolocation": "Silver: one row per zip_code_prefix. lat/lng are averages; city/state are the most frequent values.",
    "category_translation": "Silver: Portuguese to English product category names.",
    "quarantine": "Silver: rows that failed data-quality or foreign-key checks. Orphans are re-checked every run.",
    "pipeline_control": "Silver: last successful run per entity. Incremental empty batches set rows_processed=0 and keep the watermark.",
}


def resolve_catalog(raw: str | None) -> str:
    """Return the widget catalog, defaulting to olist. Empty input also falls back."""
    value = (raw or "").strip()
    return value or DEFAULT_CATALOG


def resolve_run_mode(raw: str | None) -> str:
    value = (raw or "full").strip().lower() or "full"
    if value not in {"full", "incremental"}:
        raise ValueError(f"run_mode must be 'full' or 'incremental', got {raw!r}")
    return value


def fq(catalog: str, schema: str, table: str) -> str:
    return f"{catalog}.{schema}.{table}"


def bronze_table(catalog: str, entity: str) -> str:
    return fq(catalog, SCHEMA_BRONZE, entity)


def silver_table(catalog: str, entity: str) -> str:
    return fq(catalog, SCHEMA_SILVER, entity)

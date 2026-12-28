"""Pure Silver transformations: trim, cast, dedup, geolocation rollup, row hash.

These functions take and return DataFrames so they can be unit-tested locally
without Unity Catalog or Delta.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.column import Column

from olist_pipeline.config import HASH_COLUMNS, SILVER_KEYS

TIMESTAMP_FORMATS = (
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd HH:mm:ss.SSS",
    "yyyy-MM-dd",
)


def empty_to_null(column: Column | str) -> Column:
    """Trim strings and treat blanks as null so downstream casts stay honest."""
    col = F.col(column) if isinstance(column, str) else column
    trimmed = F.trim(col.cast("string"))
    return F.when(trimmed.isNull() | (trimmed == ""), F.lit(None)).otherwise(trimmed)


def normalize_lower(column: Column | str) -> Column:
    return F.lower(empty_to_null(column))


def normalize_upper(column: Column | str) -> Column:
    return F.upper(empty_to_null(column))


def normalize_zip(column: Column | str) -> Column:
    """Keep ZIP prefixes as 5-character text so leading zeroes survive."""
    digits = F.regexp_replace(empty_to_null(column), r"[^0-9]", "")
    return (
        F.when(digits.isNull() | (digits == ""), F.lit(None))
        .otherwise(F.lpad(digits, 5, "0"))
    )


def parse_timestamp(column: Column | str) -> Column:
    raw = empty_to_null(column)
    parsed = F.to_timestamp(raw, TIMESTAMP_FORMATS[0])
    for fmt in TIMESTAMP_FORMATS[1:]:
        parsed = F.coalesce(parsed, F.to_timestamp(raw, fmt))
    return parsed


def parse_int(column: Column | str) -> Column:
    return empty_to_null(column).cast("int")


def parse_double(column: Column | str) -> Column:
    return empty_to_null(column).cast("double")


def parse_money(column: Column | str) -> Column:
    return empty_to_null(column).cast("decimal(12,2)")


def _source_present(column: str) -> Column:
    return empty_to_null(column).isNotNull()


def _cast_failed(source_col: str, typed_col: Column) -> Column:
    """True when Bronze had a value that Silver could not type."""
    return _source_present(source_col) & typed_col.isNull()


def _with_cast_flag(df: DataFrame, failures: list[Column]) -> DataFrame:
    flag = failures[0]
    for extra in failures[1:]:
        flag = flag | extra
    return df.withColumn("_cast_failed", flag)


def _keep_lineage(df: DataFrame) -> list[Column]:
    cols = []
    for name in ("_rescued_data", "_source_file", "_source_file_modified_at", "_ingested_at"):
        if name in df.columns:
            cols.append(F.col(name))
        elif name == "_rescued_data":
            cols.append(F.lit(None).cast("string").alias(name))
        else:
            cols.append(F.lit(None).alias(name))
    return cols


def clean_orders(df: DataFrame) -> DataFrame:
    purchase = parse_timestamp("order_purchase_timestamp")
    approved = parse_timestamp("order_approved_at")
    carrier = parse_timestamp("order_delivered_carrier_date")
    delivered = parse_timestamp("order_delivered_customer_date")
    estimated = parse_timestamp("order_estimated_delivery_date")
    status = normalize_lower("order_status")
    typed = df.select(
        empty_to_null("order_id").alias("order_id"),
        empty_to_null("customer_id").alias("customer_id"),
        status.alias("order_status"),
        purchase.alias("order_purchase_timestamp"),
        approved.alias("order_approved_at"),
        carrier.alias("order_delivered_carrier_date"),
        delivered.alias("order_delivered_customer_date"),
        estimated.alias("order_estimated_delivery_date"),
        (
            (status == F.lit("delivered")) & delivered.isNull()
        ).alias("is_delivery_date_missing"),
        *_keep_lineage(df),
        # Source strings kept only until DQ can tell "missing" from "unparsable".
        empty_to_null("order_purchase_timestamp").alias("_src_purchase"),
        empty_to_null("order_approved_at").alias("_src_approved"),
        empty_to_null("order_delivered_carrier_date").alias("_src_carrier"),
        empty_to_null("order_delivered_customer_date").alias("_src_delivered"),
        empty_to_null("order_estimated_delivery_date").alias("_src_estimated"),
    )
    return _with_cast_flag(
        typed,
        [
            F.col("_src_purchase").isNotNull() & F.col("order_purchase_timestamp").isNull(),
            F.col("_src_approved").isNotNull() & F.col("order_approved_at").isNull(),
            F.col("_src_carrier").isNotNull() & F.col("order_delivered_carrier_date").isNull(),
            F.col("_src_delivered").isNotNull() & F.col("order_delivered_customer_date").isNull(),
            F.col("_src_estimated").isNotNull() & F.col("order_estimated_delivery_date").isNull(),
        ],
    ).drop("_src_purchase", "_src_approved", "_src_carrier", "_src_delivered", "_src_estimated")


def clean_order_items(df: DataFrame) -> DataFrame:
    item_id = parse_int("order_item_id")
    price = parse_money("price")
    freight = parse_money("freight_value")
    ship_limit = parse_timestamp("shipping_limit_date")
    # Cast flags are evaluated on the Bronze frame, before columns are renamed.
    return df.select(
        empty_to_null("order_id").alias("order_id"),
        item_id.alias("order_item_id"),
        empty_to_null("product_id").alias("product_id"),
        empty_to_null("seller_id").alias("seller_id"),
        ship_limit.alias("shipping_limit_date"),
        price.alias("price"),
        freight.alias("freight_value"),
        (
            _cast_failed("order_item_id", item_id)
            | _cast_failed("price", price)
            | _cast_failed("freight_value", freight)
            | _cast_failed("shipping_limit_date", ship_limit)
        ).alias("_cast_failed"),
        *_keep_lineage(df),
    )


def clean_order_payments(df: DataFrame) -> DataFrame:
    sequential = parse_int("payment_sequential")
    installments = parse_int("payment_installments")
    value = parse_money("payment_value")
    return df.select(
        empty_to_null("order_id").alias("order_id"),
        sequential.alias("payment_sequential"),
        normalize_lower("payment_type").alias("payment_type"),
        installments.alias("payment_installments"),
        value.alias("payment_value"),
        (
            _cast_failed("payment_sequential", sequential)
            | _cast_failed("payment_installments", installments)
            | _cast_failed("payment_value", value)
        ).alias("_cast_failed"),
        *_keep_lineage(df),
    )


def clean_order_reviews(df: DataFrame) -> DataFrame:
    score = parse_int("review_score")
    created = parse_timestamp("review_creation_date")
    answered = parse_timestamp("review_answer_timestamp")
    return df.select(
        empty_to_null("review_id").alias("review_id"),
        empty_to_null("order_id").alias("order_id"),
        score.alias("review_score"),
        empty_to_null("review_comment_title").alias("review_comment_title"),
        empty_to_null("review_comment_message").alias("review_comment_message"),
        created.alias("review_creation_date"),
        answered.alias("review_answer_timestamp"),
        (
            _cast_failed("review_score", score)
            | _cast_failed("review_creation_date", created)
            | _cast_failed("review_answer_timestamp", answered)
        ).alias("_cast_failed"),
        *_keep_lineage(df),
    )


def clean_customers(df: DataFrame) -> DataFrame:
    return df.select(
        empty_to_null("customer_id").alias("customer_id"),
        empty_to_null("customer_unique_id").alias("customer_unique_id"),
        normalize_zip("customer_zip_code_prefix").alias("customer_zip_code_prefix"),
        normalize_lower("customer_city").alias("customer_city"),
        normalize_upper("customer_state").alias("customer_state"),
        *_keep_lineage(df),
    ).withColumn("_cast_failed", F.lit(False))


def clean_sellers(df: DataFrame) -> DataFrame:
    return df.select(
        empty_to_null("seller_id").alias("seller_id"),
        normalize_zip("seller_zip_code_prefix").alias("seller_zip_code_prefix"),
        normalize_lower("seller_city").alias("seller_city"),
        normalize_upper("seller_state").alias("seller_state"),
        *_keep_lineage(df),
    ).withColumn("_cast_failed", F.lit(False))


def clean_products(df: DataFrame) -> DataFrame:
    name_len = parse_int("product_name_lenght")
    desc_len = parse_int("product_description_lenght")
    photos = parse_int("product_photos_qty")
    weight = parse_int("product_weight_g")
    length = parse_int("product_length_cm")
    height = parse_int("product_height_cm")
    width = parse_int("product_width_cm")
    return df.select(
        empty_to_null("product_id").alias("product_id"),
        normalize_lower("product_category_name").alias("product_category_name"),
        name_len.alias("product_name_length"),
        desc_len.alias("product_description_length"),
        photos.alias("product_photos_qty"),
        weight.alias("product_weight_g"),
        length.alias("product_length_cm"),
        height.alias("product_height_cm"),
        width.alias("product_width_cm"),
        (
            _cast_failed("product_name_lenght", name_len)
            | _cast_failed("product_description_lenght", desc_len)
            | _cast_failed("product_photos_qty", photos)
            | _cast_failed("product_weight_g", weight)
            | _cast_failed("product_length_cm", length)
            | _cast_failed("product_height_cm", height)
            | _cast_failed("product_width_cm", width)
        ).alias("_cast_failed"),
        *_keep_lineage(df),
    )


def clean_geolocation_points(df: DataFrame) -> DataFrame:
    lat = parse_double("geolocation_lat")
    lng = parse_double("geolocation_lng")
    return df.select(
        normalize_zip("geolocation_zip_code_prefix").alias("zip_code_prefix"),
        lat.alias("lat"),
        lng.alias("lng"),
        normalize_lower("geolocation_city").alias("city"),
        normalize_upper("geolocation_state").alias("state"),
        (
            _cast_failed("geolocation_lat", lat) | _cast_failed("geolocation_lng", lng)
        ).alias("_cast_failed"),
        *_keep_lineage(df),
    )


def clean_category_translation(df: DataFrame) -> DataFrame:
    return df.select(
        normalize_lower("product_category_name").alias("product_category_name"),
        normalize_lower("product_category_name_english").alias("product_category_name_english"),
        *_keep_lineage(df),
    ).withColumn("_cast_failed", F.lit(False))


CLEANERS = {
    "orders": clean_orders,
    "order_items": clean_order_items,
    "order_payments": clean_order_payments,
    "order_reviews": clean_order_reviews,
    "customers": clean_customers,
    "sellers": clean_sellers,
    "products": clean_products,
    "geolocation": clean_geolocation_points,
    "category_translation": clean_category_translation,
}


def clean_bronze(df: DataFrame, entity: str) -> DataFrame:
    try:
        cleaner = CLEANERS[entity]
    except KeyError as exc:
        raise ValueError(f"Unknown entity {entity!r}") from exc
    return cleaner(df)


def enrich_products(products: DataFrame, translation: DataFrame) -> DataFrame:
    """Left-join English names. Missing translations stay Portuguese and flagged."""
    lookup = translation.select(
        "product_category_name",
        F.col("product_category_name_english"),
    ).dropDuplicates(["product_category_name"])
    joined = products.join(lookup, on="product_category_name", how="left")
    return joined.withColumn(
        "category_translated",
        F.col("product_category_name").isNotNull()
        & F.col("product_category_name_english").isNotNull(),
    )


def most_frequent(df: DataFrame, key: str, value_col: str, alias: str) -> DataFrame:
    """Mode with a deterministic tie-break on the value itself."""
    counts = (
        df.where(F.col(value_col).isNotNull())
        .groupBy(key, value_col)
        .agg(F.count(F.lit(1)).alias("_n"))
    )
    window = Window.partitionBy(key).orderBy(F.col("_n").desc(), F.col(value_col).asc())
    return (
        counts.withColumn("_rn", F.row_number().over(window))
        .where(F.col("_rn") == 1)
        .select(F.col(key), F.col(value_col).alias(alias))
    )


def aggregate_geolocation(points: DataFrame) -> DataFrame:
    """Collapse valid GPS points to one row per ZIP prefix.

    Exact duplicate points are dropped first so copies do not inflate point_count.
    Latitude and longitude are averages, rounded to 6 decimals for a stable hash.
    """
    distinct_points = points.dropDuplicates(
        ["zip_code_prefix", "lat", "lng", "city", "state"]
    )
    stats = distinct_points.groupBy("zip_code_prefix").agg(
        F.round(F.avg("lat"), 6).alias("lat"),
        F.round(F.avg("lng"), 6).alias("lng"),
        F.count(F.lit(1)).cast("int").alias("point_count"),
        F.max("_source_file").alias("_source_file"),
        F.max("_source_file_modified_at").alias("_source_file_modified_at"),
        F.max("_ingested_at").alias("_ingested_at"),
    )
    cities = most_frequent(distinct_points, "zip_code_prefix", "city", "city")
    states = most_frequent(distinct_points, "zip_code_prefix", "state", "state")
    return stats.join(cities, on="zip_code_prefix", how="left").join(
        states, on="zip_code_prefix", how="left"
    )


def dedup_order_columns(entity: str) -> list[Column]:
    if entity == "order_reviews":
        # Same review key: keep the latest answer, then the latest ingest.
        return [
            F.col("review_answer_timestamp").desc_nulls_last(),
            F.col("_ingested_at").desc_nulls_last(),
        ]
    return [
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file_modified_at").desc_nulls_last(),
    ]


def deduplicate(df: DataFrame, entity: str) -> DataFrame:
    keys = list(SILVER_KEYS[entity])
    window = Window.partitionBy(*keys).orderBy(*dedup_order_columns(entity))
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .where(F.col("_rn") == 1)
        .drop("_rn")
    )


def add_row_hash(df: DataFrame, entity: str) -> DataFrame:
    """SHA-256 of business columns. Nulls use a sentinel so hash(null) is stable."""
    parts = [
        F.coalesce(F.col(name).cast("string"), F.lit("\\N"))
        for name in HASH_COLUMNS[entity]
    ]
    return df.withColumn("_row_hash", F.sha2(F.concat_ws("||", *parts), 256))


def business_key_expr(entity: str) -> Column:
    keys = SILVER_KEYS[entity]
    return F.concat_ws("|", *[F.coalesce(F.col(k).cast("string"), F.lit("")) for k in keys])


def point_key_expr() -> Column:
    """Quarantine key for a geolocation point, which has no Silver ZIP grain yet."""
    return F.concat_ws(
        "|",
        F.coalesce(F.col("zip_code_prefix"), F.lit("")),
        F.coalesce(F.col("lat").cast("string"), F.lit("")),
        F.coalesce(F.col("lng").cast("string"), F.lit("")),
        F.coalesce(F.col("city"), F.lit("")),
        F.coalesce(F.col("state"), F.lit("")),
    )

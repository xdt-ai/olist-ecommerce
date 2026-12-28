"""Data-quality rules and foreign-key checks for Silver.

Failing rows receive `_dq_rule_id` and `_dq_reason` and are written to quarantine.
Valid rows keep those columns null until the caller splits the frame.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.column import Column

from olist_pipeline.config import (
    BRAZIL_STATES,
    LAT_MAX,
    LAT_MIN,
    LNG_MAX,
    LNG_MIN,
    ORDER_STATUSES,
    PAYMENT_TYPES,
)

Rule = tuple[str, str, Column]


def apply_rules(df: DataFrame, rules: list[Rule]) -> DataFrame:
    """Attach the first matching rule. Later rules never override an earlier fail."""
    rule_id = F.lit(None).cast("string")
    reason = F.lit(None).cast("string")
    for rid, text, condition in reversed(rules):
        rule_id = F.when(condition, F.lit(rid)).otherwise(rule_id)
        reason = F.when(condition, F.lit(text)).otherwise(reason)
    return df.withColumn("_dq_rule_id", rule_id).withColumn("_dq_reason", reason)


def _rescued_rule() -> Rule:
    return (
        "rescued_data",
        "Auto Loader rescued malformed source fields",
        F.col("_rescued_data").isNotNull() & (F.trim(F.col("_rescued_data")) != ""),
    )


def _cast_rule() -> Rule:
    return (
        "invalid_cast",
        "A source value could not be cast to the Silver type",
        F.col("_cast_failed") == True,  # noqa: E712 — Spark column equality
    )


def orders_rules() -> list[Rule]:
    return [
        _rescued_rule(),
        _cast_rule(),
        ("null_order_id", "order_id is required", F.col("order_id").isNull()),
        ("null_customer_id", "customer_id is required", F.col("customer_id").isNull()),
        (
            "null_purchase_timestamp",
            "order_purchase_timestamp is required",
            F.col("order_purchase_timestamp").isNull(),
        ),
        (
            "invalid_status",
            "order_status is not a known Olist status",
            F.col("order_status").isNull()
            | ~F.col("order_status").isin(list(ORDER_STATUSES)),
        ),
    ]


def order_items_rules() -> list[Rule]:
    return [
        _rescued_rule(),
        _cast_rule(),
        ("null_order_id", "order_id is required", F.col("order_id").isNull()),
        (
            "invalid_order_item_id",
            "order_item_id must be >= 1",
            F.col("order_item_id").isNull() | (F.col("order_item_id") < 1),
        ),
        ("null_product_id", "product_id is required", F.col("product_id").isNull()),
        ("null_seller_id", "seller_id is required", F.col("seller_id").isNull()),
        (
            "invalid_price",
            "price must be >= 0",
            F.col("price").isNull() | (F.col("price") < 0),
        ),
        (
            "invalid_freight",
            "freight_value must be >= 0",
            F.col("freight_value").isNull() | (F.col("freight_value") < 0),
        ),
    ]


def order_payments_rules() -> list[Rule]:
    return [
        _rescued_rule(),
        _cast_rule(),
        ("null_order_id", "order_id is required", F.col("order_id").isNull()),
        (
            "invalid_payment_sequential",
            "payment_sequential must be >= 1",
            F.col("payment_sequential").isNull() | (F.col("payment_sequential") < 1),
        ),
        (
            "invalid_payment_type",
            "payment_type is not a known Olist type",
            F.col("payment_type").isNull()
            | ~F.col("payment_type").isin(list(PAYMENT_TYPES)),
        ),
        (
            "invalid_installments",
            "payment_installments must be >= 0",
            F.col("payment_installments").isNull() | (F.col("payment_installments") < 0),
        ),
        (
            "invalid_payment_value",
            "payment_value must be >= 0",
            F.col("payment_value").isNull() | (F.col("payment_value") < 0),
        ),
    ]


def order_reviews_rules() -> list[Rule]:
    return [
        _rescued_rule(),
        _cast_rule(),
        ("null_review_id", "review_id is required", F.col("review_id").isNull()),
        ("null_order_id", "order_id is required", F.col("order_id").isNull()),
        (
            "invalid_review_score",
            "review_score must be between 1 and 5",
            F.col("review_score").isNull()
            | (F.col("review_score") < 1)
            | (F.col("review_score") > 5),
        ),
    ]


def _zip_state_rules(zip_col: str, state_col: str, city_col: str) -> list[Rule]:
    states = list(BRAZIL_STATES)
    return [
        (
            "invalid_zip",
            f"{zip_col} must be a 5-digit prefix",
            F.col(zip_col).isNull() | (F.length(F.col(zip_col)) != 5),
        ),
        ("null_city", f"{city_col} is required", F.col(city_col).isNull()),
        (
            "invalid_state",
            f"{state_col} must be a Brazilian UF code",
            F.col(state_col).isNull() | ~F.col(state_col).isin(states),
        ),
    ]


def customers_rules() -> list[Rule]:
    return [
        _rescued_rule(),
        ("null_customer_id", "customer_id is required", F.col("customer_id").isNull()),
        (
            "null_customer_unique_id",
            "customer_unique_id is required",
            F.col("customer_unique_id").isNull(),
        ),
        *_zip_state_rules(
            "customer_zip_code_prefix", "customer_state", "customer_city"
        ),
    ]


def sellers_rules() -> list[Rule]:
    return [
        _rescued_rule(),
        ("null_seller_id", "seller_id is required", F.col("seller_id").isNull()),
        *_zip_state_rules("seller_zip_code_prefix", "seller_state", "seller_city"),
    ]


def products_rules() -> list[Rule]:
    negative_measure = (
        (F.col("product_weight_g").isNotNull() & (F.col("product_weight_g") < 0))
        | (F.col("product_length_cm").isNotNull() & (F.col("product_length_cm") < 0))
        | (F.col("product_height_cm").isNotNull() & (F.col("product_height_cm") < 0))
        | (F.col("product_width_cm").isNotNull() & (F.col("product_width_cm") < 0))
        | (F.col("product_photos_qty").isNotNull() & (F.col("product_photos_qty") < 0))
        | (F.col("product_name_length").isNotNull() & (F.col("product_name_length") < 0))
        | (
            F.col("product_description_length").isNotNull()
            & (F.col("product_description_length") < 0)
        )
    )
    return [
        _rescued_rule(),
        _cast_rule(),
        ("null_product_id", "product_id is required", F.col("product_id").isNull()),
        ("invalid_measure", "product measures must be >= 0 when present", negative_measure),
    ]


def geolocation_point_rules() -> list[Rule]:
    outside_brazil = (
        F.col("lat").isNotNull()
        & F.col("lng").isNotNull()
        & (
            (F.col("lat") < LAT_MIN)
            | (F.col("lat") > LAT_MAX)
            | (F.col("lng") < LNG_MIN)
            | (F.col("lng") > LNG_MAX)
        )
    )
    return [
        _rescued_rule(),
        _cast_rule(),
        (
            "invalid_zip",
            "zip_code_prefix must be a 5-digit prefix",
            F.col("zip_code_prefix").isNull() | (F.length(F.col("zip_code_prefix")) != 5),
        ),
        (
            "null_coordinate",
            "latitude and longitude are required",
            F.col("lat").isNull() | F.col("lng").isNull(),
        ),
        ("outside_brazil", "coordinates fall outside the Brazil bounding box", outside_brazil),
    ]


def category_translation_rules() -> list[Rule]:
    return [
        _rescued_rule(),
        (
            "null_category",
            "product_category_name is required",
            F.col("product_category_name").isNull(),
        ),
        (
            "null_english_name",
            "product_category_name_english is required",
            F.col("product_category_name_english").isNull(),
        ),
    ]


ENTITY_RULES = {
    "orders": orders_rules,
    "order_items": order_items_rules,
    "order_payments": order_payments_rules,
    "order_reviews": order_reviews_rules,
    "customers": customers_rules,
    "sellers": sellers_rules,
    "products": products_rules,
    "geolocation": geolocation_point_rules,
    "category_translation": category_translation_rules,
}


def apply_entity_rules(df: DataFrame, entity: str) -> DataFrame:
    try:
        rules = ENTITY_RULES[entity]()
    except KeyError as exc:
        raise ValueError(f"Unknown entity {entity!r}") from exc
    return apply_rules(df, rules)


def apply_fk_check(
    df: DataFrame,
    child_col: str,
    parent_df: DataFrame,
    parent_col: str,
    rule_id: str,
    reason: str,
) -> DataFrame:
    """Flag currently valid rows whose parent key is missing. Attribute fails stay first."""
    parents = (
        parent_df.select(F.col(parent_col).alias("_fk_parent"))
        .where(F.col("_fk_parent").isNotNull())
        .distinct()
    )
    joined = df.join(parents, df[child_col] == parents["_fk_parent"], how="left")
    missing_parent = F.col("_fk_parent").isNull() & F.col(child_col).isNotNull()
    updated = joined.withColumn(
        "_dq_rule_id",
        F.when(F.col("_dq_rule_id").isNull() & missing_parent, F.lit(rule_id)).otherwise(
            F.col("_dq_rule_id")
        ),
    ).withColumn(
        "_dq_reason",
        F.when(F.col("_dq_rule_id") == rule_id, F.lit(reason)).otherwise(F.col("_dq_reason")),
    )
    # The second withColumn sees the already-updated rule id, so the reason lands
    # only on rows this check just failed.
    return updated.drop("_fk_parent")


def split_valid_invalid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    valid = df.where(F.col("_dq_rule_id").isNull())
    invalid = df.where(F.col("_dq_rule_id").isNotNull())
    return valid, invalid

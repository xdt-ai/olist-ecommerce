"""Unit tests for Silver data-quality rules and foreign-key checks."""

from datetime import datetime

from olist_pipeline.quality import apply_entity_rules, apply_fk_check, split_valid_invalid
from olist_pipeline.transforms import clean_bronze, clean_geolocation_points, clean_orders


def _lineage(**overrides):
    row = {
        "_rescued_data": "",
        "_source_file": "file.csv",
        "_source_file_modified_at": datetime(2018, 1, 1),
        "_ingested_at": datetime(2018, 1, 2),
    }
    row.update(overrides)
    return row


def _order(**overrides):
    row = {
        "order_id": "o1",
        "customer_id": "c1",
        "order_status": "delivered",
        "order_purchase_timestamp": "2018-01-01 10:00:00",
        "order_approved_at": "2018-01-01 11:00:00",
        "order_delivered_carrier_date": "2018-01-02 11:00:00",
        "order_delivered_customer_date": "2018-01-05 11:00:00",
        "order_estimated_delivery_date": "2018-01-10 00:00:00",
        **_lineage(),
    }
    row.update(overrides)
    return row


def test_invalid_order_status_is_quarantined(spark):
    df = clean_orders(spark.createDataFrame([_order(order_status="lost")]))
    valid, invalid = split_valid_invalid(apply_entity_rules(df, "orders"))
    assert valid.count() == 0
    row = invalid.collect()[0]
    assert row._dq_rule_id == "invalid_status"


def test_rescued_data_is_quarantined(spark):
    df = clean_orders(
        spark.createDataFrame([_order(_rescued_data='{"_rescued":"bad"}')])
    )
    _, invalid = split_valid_invalid(apply_entity_rules(df, "orders"))
    assert invalid.collect()[0]._dq_rule_id == "rescued_data"


def test_delivered_without_date_stays_valid(spark):
    df = clean_orders(
        spark.createDataFrame([_order(order_delivered_customer_date="")])
    )
    valid, invalid = split_valid_invalid(apply_entity_rules(df, "orders"))
    assert invalid.count() == 0
    assert valid.collect()[0].is_delivery_date_missing is True


def test_payment_installments_zero_is_allowed(spark):
    df = clean_bronze(
        spark.createDataFrame(
            [
                {
                    "order_id": "o1",
                    "payment_sequential": "1",
                    "payment_type": "voucher",
                    "payment_installments": "0",
                    "payment_value": "10.00",
                    **_lineage(),
                }
            ]
        ),
        "order_payments",
    )
    valid, invalid = split_valid_invalid(apply_entity_rules(df, "order_payments"))
    assert invalid.count() == 0
    assert valid.count() == 1


def test_geolocation_outside_brazil_is_quarantined(spark):
    df = clean_geolocation_points(
        spark.createDataFrame(
            [
                {
                    "geolocation_zip_code_prefix": "01310",
                    "geolocation_lat": "48.8",
                    "geolocation_lng": "2.3",
                    "geolocation_city": "paris",
                    "geolocation_state": "SP",
                    **_lineage(),
                }
            ]
        )
    )
    _, invalid = split_valid_invalid(apply_entity_rules(df, "geolocation"))
    assert invalid.collect()[0]._dq_rule_id == "outside_brazil"


def test_orphan_order_is_flagged_and_attribute_fail_wins(spark):
    orders = apply_entity_rules(
        clean_orders(spark.createDataFrame([_order(), _order(order_id="o2", order_status="lost")])),
        "orders",
    )
    customers = spark.createDataFrame([("c1",)], ["customer_id"])
    checked = apply_fk_check(
        orders,
        "customer_id",
        customers,
        "customer_id",
        "orphan_customer",
        "customer_id is not present in silver.customers",
    )
    # Both orders share customer c1, so neither is an orphan. Status fail stays first.
    by_id = {r.order_id: r for r in checked.collect()}
    assert by_id["o1"]._dq_rule_id is None
    assert by_id["o2"]._dq_rule_id == "invalid_status"

    missing_parent = apply_fk_check(
        apply_entity_rules(clean_orders(spark.createDataFrame([_order(customer_id="ghost")])), "orders"),
        "customer_id",
        customers,
        "customer_id",
        "orphan_customer",
        "customer_id is not present in silver.customers",
    )
    assert missing_parent.collect()[0]._dq_rule_id == "orphan_customer"


def test_review_score_out_of_range(spark):
    df = clean_bronze(
        spark.createDataFrame(
            [
                {
                    "review_id": "r1",
                    "order_id": "o1",
                    "review_score": "9",
                    "review_comment_title": "",
                    "review_comment_message": "",
                    "review_creation_date": "2018-01-01 00:00:00",
                    "review_answer_timestamp": "2018-01-02 00:00:00",
                    **_lineage(),
                }
            ]
        ),
        "order_reviews",
    )
    _, invalid = split_valid_invalid(apply_entity_rules(df, "order_reviews"))
    assert invalid.collect()[0]._dq_rule_id == "invalid_review_score"

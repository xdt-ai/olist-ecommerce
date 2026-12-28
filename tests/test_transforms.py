"""Unit tests for Silver cleaning, dedup, geolocation rollup, and row hash."""

from datetime import datetime

from olist_pipeline.transforms import (
    add_row_hash,
    aggregate_geolocation,
    clean_bronze,
    clean_customers,
    clean_geolocation_points,
    clean_orders,
    clean_products,
    deduplicate,
    enrich_products,
    normalize_zip,
)


def _lineage(**overrides):
    row = {
        "_rescued_data": "",
        "_source_file": "file.csv",
        "_source_file_modified_at": datetime(2018, 1, 1, 0, 0, 0),
        "_ingested_at": datetime(2018, 1, 2, 0, 0, 0),
    }
    row.update(overrides)
    return row


def test_normalize_zip_pads_leading_zeroes(spark):
    df = spark.createDataFrame([("1310",), ("01310",), ("",)], ["z"])
    values = [r.z for r in df.select(normalize_zip("z").alias("z")).collect()]
    assert values == ["01310", "01310", None]


def test_clean_orders_parses_timestamps_and_flags_missing_delivery(spark):
    df = spark.createDataFrame(
        [
            {
                "order_id": " o1 ",
                "customer_id": "c1",
                "order_status": "Delivered",
                "order_purchase_timestamp": "2018-01-01 10:00:00",
                "order_approved_at": "2018-01-01 11:00:00",
                "order_delivered_carrier_date": "2018-01-02 11:00:00",
                "order_delivered_customer_date": "",
                "order_estimated_delivery_date": "2018-01-10 00:00:00",
                **_lineage(),
            }
        ]
    )
    row = clean_orders(df).collect()[0]
    assert row.order_id == "o1"
    assert row.order_status == "delivered"
    assert row.order_purchase_timestamp is not None
    assert row.order_delivered_customer_date is None
    assert row.is_delivery_date_missing is True
    assert row._cast_failed is False


def test_clean_orders_marks_unparsable_timestamp(spark):
    df = spark.createDataFrame(
        [
            {
                "order_id": "o1",
                "customer_id": "c1",
                "order_status": "shipped",
                "order_purchase_timestamp": "not-a-date",
                "order_approved_at": "",
                "order_delivered_carrier_date": "",
                "order_delivered_customer_date": "",
                "order_estimated_delivery_date": "2018-01-10 00:00:00",
                **_lineage(),
            }
        ]
    )
    row = clean_orders(df).collect()[0]
    assert row.order_purchase_timestamp is None
    assert row._cast_failed is True


def test_clean_products_renames_source_typos(spark):
    df = spark.createDataFrame(
        [
            {
                "product_id": "p1",
                "product_category_name": "Beleza_Saude",
                "product_name_lenght": "40",
                "product_description_lenght": "200",
                "product_photos_qty": "2",
                "product_weight_g": "500",
                "product_length_cm": "10",
                "product_height_cm": "5",
                "product_width_cm": "8",
                **_lineage(),
            }
        ]
    )
    row = clean_products(df).collect()[0]
    assert row.product_category_name == "beleza_saude"
    assert row.product_name_length == 40
    assert row.product_description_length == 200


def test_enrich_products_left_joins_translation(spark):
    products = clean_products(
        spark.createDataFrame(
            [
                {
                    "product_id": "p1",
                    "product_category_name": "beleza_saude",
                    "product_name_lenght": "10",
                    "product_description_lenght": "10",
                    "product_photos_qty": "1",
                    "product_weight_g": "1",
                    "product_length_cm": "1",
                    "product_height_cm": "1",
                    "product_width_cm": "1",
                    **_lineage(),
                },
                {
                    "product_id": "p2",
                    "product_category_name": "pc_gamer",
                    "product_name_lenght": "10",
                    "product_description_lenght": "10",
                    "product_photos_qty": "1",
                    "product_weight_g": "1",
                    "product_length_cm": "1",
                    "product_height_cm": "1",
                    "product_width_cm": "1",
                    **_lineage(),
                },
            ]
        )
    )
    translation = spark.createDataFrame(
        [("beleza_saude", "health_beauty")],
        ["product_category_name", "product_category_name_english"],
    )
    rows = {r.product_id: r for r in enrich_products(products, translation).collect()}
    assert rows["p1"].product_category_name_english == "health_beauty"
    assert rows["p1"].category_translated is True
    assert rows["p2"].product_category_name_english is None
    assert rows["p2"].category_translated is False


def test_deduplicate_keeps_latest_ingested_row(spark):
    df = spark.createDataFrame(
        [
            {
                "customer_id": "c1",
                "customer_unique_id": "u1",
                "customer_zip_code_prefix": "01310",
                "customer_city": "sao paulo",
                "customer_state": "SP",
                **_lineage(_ingested_at=datetime(2018, 1, 1)),
            },
            {
                "customer_id": "c1",
                "customer_unique_id": "u1",
                "customer_zip_code_prefix": "01310",
                "customer_city": "sao paulo",
                "customer_state": "SP",
                **_lineage(_ingested_at=datetime(2018, 1, 3), _source_file="later.csv"),
            },
        ]
    )
    rows = deduplicate(clean_customers(df), "customers").collect()
    assert len(rows) == 1
    assert rows[0]._source_file == "later.csv"


def test_review_dedup_prefers_latest_answer_then_ingested_at(spark):
    df = spark.createDataFrame(
        [
            {
                "review_id": "r1",
                "order_id": "o1",
                "review_score": "3",
                "review_comment_title": "",
                "review_comment_message": "old",
                "review_creation_date": "2018-01-01 00:00:00",
                "review_answer_timestamp": "2018-01-02 00:00:00",
                **_lineage(_ingested_at=datetime(2018, 2, 1)),
            },
            {
                "review_id": "r1",
                "order_id": "o1",
                "review_score": "5",
                "review_comment_title": "",
                "review_comment_message": "new",
                "review_creation_date": "2018-01-01 00:00:00",
                "review_answer_timestamp": "2018-01-04 00:00:00",
                **_lineage(_ingested_at=datetime(2018, 1, 15)),
            },
            {
                "review_id": "r2",
                "order_id": "o1",
                "review_score": "4",
                "review_comment_title": "",
                "review_comment_message": "second review",
                "review_creation_date": "2018-01-05 00:00:00",
                "review_answer_timestamp": "2018-01-06 00:00:00",
                **_lineage(),
            },
        ]
    )
    rows = {
        (r.review_id, r.order_id): r
        for r in deduplicate(clean_bronze(df, "order_reviews"), "order_reviews").collect()
    }
    assert len(rows) == 2
    assert rows[("r1", "o1")].review_score == 5
    assert rows[("r2", "o1")].review_score == 4


def test_geolocation_rollup_averages_and_picks_mode(spark):
    raw = spark.createDataFrame(
        [
            {
                "geolocation_zip_code_prefix": "01310",
                "geolocation_lat": "-23.0",
                "geolocation_lng": "-46.0",
                "geolocation_city": "Sao Paulo",
                "geolocation_state": "SP",
                **_lineage(),
            },
            {
                "geolocation_zip_code_prefix": "01310",
                "geolocation_lat": "-25.0",
                "geolocation_lng": "-48.0",
                "geolocation_city": "Sao Paulo",
                "geolocation_state": "SP",
                **_lineage(),
            },
            {
                "geolocation_zip_code_prefix": "01310",
                "geolocation_lat": "-23.0",
                "geolocation_lng": "-46.0",
                "geolocation_city": "Sao Paulo",
                "geolocation_state": "SP",
                **_lineage(),
            },
            {
                "geolocation_zip_code_prefix": "01310",
                "geolocation_lat": "-24.0",
                "geolocation_lng": "-47.0",
                "geolocation_city": "Campinas",
                "geolocation_state": "SP",
                **_lineage(),
            },
        ]
    )
    rolled = aggregate_geolocation(clean_geolocation_points(raw)).collect()
    assert len(rolled) == 1
    row = rolled[0]
    assert row.zip_code_prefix == "01310"
    assert row.point_count == 3  # exact duplicate dropped
    assert row.city == "sao paulo"
    assert row.state == "SP"
    assert abs(row.lat - ((-23.0 + -25.0 + -24.0) / 3)) < 1e-6
    assert abs(row.lng - ((-46.0 + -48.0 + -47.0) / 3)) < 1e-6


def test_row_hash_ignores_lineage_and_changes_with_business_value(spark):
    base = {
        "customer_id": "c1",
        "customer_unique_id": "u1",
        "customer_zip_code_prefix": "01310",
        "customer_city": "sao paulo",
        "customer_state": "SP",
        **_lineage(),
    }
    later = dict(base)
    later["_ingested_at"] = datetime(2019, 1, 1)
    changed = dict(base)
    changed["customer_city"] = "campinas"

    df = spark.createDataFrame([base, later, changed])
    hashed = add_row_hash(clean_customers(df), "customers").collect()
    assert hashed[0]._row_hash == hashed[1]._row_hash
    assert hashed[0]._row_hash != hashed[2]._row_hash

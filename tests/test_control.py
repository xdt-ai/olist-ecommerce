"""Control-table behaviour for an empty incremental Silver run."""

from datetime import datetime

from olist_pipeline.merge import empty_incremental_metrics


def test_empty_incremental_keeps_watermark_and_records_zero_rows():
    watermark = datetime(2024, 6, 1, 12, 0, 0)
    now = datetime(2024, 6, 2, 8, 30, 0)

    row = empty_incremental_metrics(watermark, now)

    assert row["last_run_mode"] == "incremental"
    assert row["last_success_at"] == now
    assert row["last_watermark"] == watermark
    assert row["rows_processed"] == 0
    assert row["rows_read"] == 0
    assert row["rows_valid"] == 0
    assert row["rows_quarantined"] == 0


def test_empty_incremental_accepts_a_missing_watermark():
    now = datetime(2024, 6, 2, 8, 30, 0)

    row = empty_incremental_metrics(None, now)

    assert row["last_watermark"] is None
    assert row["last_run_mode"] == "incremental"
    assert row["rows_processed"] == 0

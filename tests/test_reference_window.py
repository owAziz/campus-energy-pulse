import pytest
from pyspark.sql import functions as F

from campus_energy.storage import Lake, delta_path, read_delta

from reference_run import (
    BATCH_ORDER,
    daily_row,
    reading_kwh,
    run_reference,
    window_metrics,
)


def test_worked_example_step_by_step(spark, tmp_path):
    lake = tmp_path / "lake"
    run_reference(spark, lake, BATCH_ORDER[:1])
    first = window_metrics(spark, lake)
    assert first["total_kwh"] == pytest.approx(22)
    assert first["coverage_pct"] == pytest.approx(50)
    assert first["accepted_intervals"] == 2
    assert first["spike_intervals"] == 0

    run_reference(spark, lake, BATCH_ORDER[:2])
    replayed = window_metrics(spark, lake)
    assert replayed["total_kwh"] == pytest.approx(22)
    assert replayed["spike_intervals"] == 0
    assert replayed["accepted_intervals"] == 2

    run_reference(spark, lake, BATCH_ORDER[:3])
    after_bad = window_metrics(spark, lake)
    assert after_bad["total_kwh"] == pytest.approx(22)
    assert after_bad["coverage_pct"] == pytest.approx(50)
    reasons = {row.reason for row in read_delta(spark, Lake(lake).quarantine).collect()}
    assert reasons == {"negative_kwh"}
    other_before = daily_row(spark, lake, "b2", "2026-03-02")

    run_reference(spark, lake, BATCH_ORDER[:4])
    corrected = window_metrics(spark, lake)
    assert corrected["total_kwh"] == pytest.approx(26)
    assert corrected["coverage_pct"] == pytest.approx(50)
    assert corrected["spike_intervals"] == 0
    assert reading_kwh(spark, lake, "m1", "2026-03-02 08:15:00") == pytest.approx(16)
    other_after = daily_row(spark, lake, "b2", "2026-03-02")
    assert other_after.total_kwh == pytest.approx(other_before.total_kwh)
    assert other_after.spike_intervals == other_before.spike_intervals
    assert other_after.accepted_intervals == other_before.accepted_intervals

    run_reference(spark, lake, BATCH_ORDER[:5])
    final = window_metrics(spark, lake)
    assert final["total_kwh"] == pytest.approx(50)
    assert final["coverage_pct"] == pytest.approx(75)
    assert final["spike_intervals"] == 1
    assert final["accepted_intervals"] == 3
    assert read_delta(spark, Lake(lake).quarantine).count() == 1

    # The 24 kWh interval belongs to 2 March in Riyadh, even though it arrived on 3 March.
    own_day = daily_row(spark, lake, "b1", "2026-03-02")
    arrival_day = daily_row(spark, lake, "b1", "2026-03-03")
    assert own_day.total_kwh == pytest.approx(50)
    assert own_day.accepted_intervals == 3
    assert own_day.spike_intervals == 1
    assert own_day.expected_intervals == 96
    assert own_day.coverage_pct == pytest.approx(3 / 96 * 100)
    assert own_day.reading_status == "partial"
    assert own_day.total_is_partial
    assert arrival_day.total_kwh is None
    assert arrival_day.accepted_intervals == 0
    assert arrival_day.reading_status == "no_readings"

    run_reference(spark, lake, BATCH_ORDER)
    assert reading_kwh(spark, lake, "m1", "2026-03-02 08:15:00") == pytest.approx(16)
    assert window_metrics(spark, lake)["total_kwh"] == pytest.approx(50)
    still = daily_row(spark, lake, "b2", "2026-03-02")
    assert still.total_kwh == pytest.approx(5)

    reports = {row.batch_id: row for row in read_delta(spark, Lake(lake).reports).collect()}
    assert reports["01_two_valid"].events_received == 3
    assert reports["01_two_valid"].new_readings == 3
    assert reports["02_redelivery"].events_received == 1
    assert reports["02_redelivery"].duplicate_events == 1
    assert reports["02_redelivery"].new_readings == 0
    assert reports["03_negative"].rejected == 1
    assert reports["04_correction"].corrected_readings == 1
    assert reports["05_late"].late_readings == 1
    assert reports["05_late"].new_readings == 1
    assert reports["06_old_revision"].corrected_readings == 0
    assert reports["06_old_revision"].conflicts == 0


def test_correction_is_visible_in_two_delta_versions(spark, tmp_path):
    lake = tmp_path / "lake"
    run_reference(spark, lake)
    path = Lake(lake).current
    history = spark.sql(f"DESCRIBE HISTORY delta.`{delta_path(path)}`")
    versions = sorted(row.version for row in history.select("version").collect())
    seen: list[float] = []
    for version in versions:
        row = (
            spark.read.format("delta")
            .option("versionAsOf", version)
            .load(delta_path(path))
            .where(F.col("meter_id") == "m1")
            .where(F.col("interval_start") == F.to_timestamp(F.lit("2026-03-02 08:15:00")))
            .select("kwh", "revision")
            .first()
        )
        if row is not None:
            seen.append(float(row.kwh))
    assert 12.0 in seen
    assert 16.0 in seen
    assert seen.index(16.0) > seen.index(12.0)
    assert seen[-1] == pytest.approx(16.0)

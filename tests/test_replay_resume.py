from campus_energy.storage import Lake, read_delta

from reference_run import BATCH_ORDER, run_reference


def _snapshot(spark, lake_root):
    lake = Lake(lake_root)
    current = (
        read_delta(spark, lake.current)
        .select("meter_id", "interval_start", "revision", "kwh")
        .orderBy("meter_id", "interval_start", "revision")
        .collect()
    )
    daily = (
        read_delta(spark, lake.daily)
        .select(
            "building_id",
            "local_date",
            "total_kwh",
            "spike_intervals",
            "accepted_intervals",
            "coverage_pct",
            "reading_status",
        )
        .orderBy("building_id", "local_date")
        .collect()
    )
    features = (
        read_delta(spark, lake.features)
        .select("meter_id", "prediction_at", "last_interval_kwh", "avg_4_intervals", "readings_in_window")
        .orderBy("meter_id", "prediction_at")
        .collect()
    )
    return current, daily, features


def _rows(frame_rows, columns):
    out = []
    for row in frame_rows:
        out.append(tuple(row[column] for column in columns))
    return out


def test_replaying_finished_batches_changes_nothing(spark, tmp_path):
    lake = tmp_path / "lake"
    run_reference(spark, lake)
    before = _snapshot(spark, lake)
    bronze_before = read_delta(spark, Lake(lake).bronze).count()
    run_reference(spark, lake)
    after = _snapshot(spark, lake)
    assert before[0] == after[0]
    assert before[1] == after[1]
    assert before[2] == after[2]
    assert read_delta(spark, Lake(lake).bronze).count() == bronze_before
    assert read_delta(spark, Lake(lake).reports).count() == len(BATCH_ORDER)


def test_resume_matches_a_straight_run(spark, tmp_path):
    full = tmp_path / "full"
    resumed = tmp_path / "resumed"
    run_reference(spark, full)
    run_reference(spark, resumed, BATCH_ORDER[:3])
    run_reference(spark, resumed, BATCH_ORDER)
    full_rows = _snapshot(spark, full)
    resumed_rows = _snapshot(spark, resumed)
    assert full_rows[0] == resumed_rows[0]
    assert [(r.building_id, str(r.local_date), r.total_kwh, r.spike_intervals, r.accepted_intervals, r.reading_status) for r in full_rows[1]] == [
        (r.building_id, str(r.local_date), r.total_kwh, r.spike_intervals, r.accepted_intervals, r.reading_status)
        for r in resumed_rows[1]
    ]
    assert [(r.meter_id, str(r.prediction_at), r.last_interval_kwh, r.readings_in_window) for r in full_rows[2]] == [
        (r.meter_id, str(r.prediction_at), r.last_interval_kwh, r.readings_in_window)
        for r in resumed_rows[2]
    ]

import json
from datetime import date

import pytest

from campus_energy.pipeline import run_pipeline
from campus_energy.storage import Lake, read_delta

from reference_run import REF, daily_row


def _write_batch(folder, name, events):
    path = folder / f"{name}.jsonl"
    lines = [json.dumps(event, separators=(",", ":")) for event in events]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_bad_rows_stay_out_of_the_total(spark, tmp_path):
    folder = tmp_path / "batches"
    folder.mkdir()
    batch = _write_batch(
        folder,
        "bad",
        [
            {
                "event_id": "ok",
                "meter_id": "m1",
                "interval_start": "2026-03-02T08:00:00Z",
                "received_at": "2026-03-02T08:00:10Z",
                "kwh": 7,
                "revision": 1,
            },
            {
                "event_id": "neg",
                "meter_id": "m1",
                "interval_start": "2026-03-02T08:15:00Z",
                "received_at": "2026-03-02T08:15:10Z",
                "kwh": -4,
                "revision": 1,
            },
            {
                "event_id": "who",
                "meter_id": "m-missing",
                "interval_start": "2026-03-02T08:15:00Z",
                "received_at": "2026-03-02T08:15:10Z",
                "kwh": 3,
                "revision": 1,
            },
            {
                "event_id": "off",
                "meter_id": "m1",
                "interval_start": "2026-03-02T08:07:00Z",
                "received_at": "2026-03-02T08:07:10Z",
                "kwh": 3,
                "revision": 1,
            },
            {
                "event_id": "blank",
                "meter_id": "m1",
                "interval_start": "2026-03-02T08:45:00Z",
                "received_at": "2026-03-02T08:45:10Z",
                "revision": 1,
            },
        ],
    )
    lake = tmp_path / "lake"
    run_pipeline(
        spark,
        lake_root=lake,
        checkpoint=lake / "checkpoint.json",
        registry_csv=REF / "meter_registry.csv",
        schedule_csv=REF / "building_schedule.csv",
        batches=[("bad", batch)],
        timezone_name="Asia/Riyadh",
        date_from=date(2026, 3, 2),
        date_to=date(2026, 3, 2),
        source="invalid-sample",
    )
    row = daily_row(spark, lake, "b1", "2026-03-02")
    assert row.total_kwh == pytest.approx(7)
    assert row.accepted_intervals == 1
    reasons = {item.reason for item in read_delta(spark, Lake(lake).quarantine).collect()}
    assert reasons == {
        "negative_kwh",
        "unknown_meter",
        "unaligned_interval",
        "missing_required_field",
    }


def test_zero_consumption_is_not_a_missing_day(spark, tmp_path):
    folder = tmp_path / "batches"
    folder.mkdir()
    batch = _write_batch(
        folder,
        "zero",
        [
            {
                "event_id": "z1",
                "meter_id": "m1",
                "interval_start": "2026-03-04T08:00:00Z",
                "received_at": "2026-03-04T08:00:10Z",
                "kwh": 0,
                "revision": 1,
            }
        ],
    )
    lake = tmp_path / "lake"
    run_pipeline(
        spark,
        lake_root=lake,
        checkpoint=lake / "checkpoint.json",
        registry_csv=REF / "meter_registry.csv",
        schedule_csv=REF / "building_schedule.csv",
        batches=[("zero", batch)],
        timezone_name="Asia/Riyadh",
        date_from=date(2026, 3, 4),
        date_to=date(2026, 3, 5),
        source="zero-sample",
    )
    present = daily_row(spark, lake, "b1", "2026-03-04")
    missing = daily_row(spark, lake, "b1", "2026-03-05")
    assert present.total_kwh == pytest.approx(0)
    assert present.reading_status == "partial"
    assert present.accepted_intervals == 1
    assert missing.total_kwh is None
    assert missing.reading_status == "no_readings"


def test_same_revision_conflict_keeps_the_accepted_value(spark, tmp_path):
    folder = tmp_path / "batches"
    folder.mkdir()
    first = _write_batch(
        folder,
        "first",
        [
            {
                "event_id": "c1",
                "meter_id": "m1",
                "interval_start": "2026-03-02T08:00:00Z",
                "received_at": "2026-03-02T08:00:10Z",
                "kwh": 9,
                "revision": 1,
            }
        ],
    )
    second = _write_batch(
        folder,
        "clash",
        [
            {
                "event_id": "c2",
                "meter_id": "m1",
                "interval_start": "2026-03-02T08:00:00Z",
                "received_at": "2026-03-02T09:00:10Z",
                "kwh": 4,
                "revision": 1,
            }
        ],
    )
    lake = tmp_path / "lake"
    run_pipeline(
        spark,
        lake_root=lake,
        checkpoint=lake / "checkpoint.json",
        registry_csv=REF / "meter_registry.csv",
        schedule_csv=REF / "building_schedule.csv",
        batches=[("first", first), ("clash", second)],
        timezone_name="Asia/Riyadh",
        date_from=date(2026, 3, 2),
        date_to=date(2026, 3, 2),
        source="conflict-sample",
    )
    current = read_delta(spark, Lake(lake).current).collect()
    assert len(current) == 1
    assert current[0].kwh == pytest.approx(9)
    assert current[0].event_id == "c1"
    conflicts = read_delta(spark, Lake(lake).conflicts).collect()
    assert len(conflicts) == 1
    assert conflicts[0].reason == "same_revision_different_kwh"
    assert conflicts[0].incoming_kwh == pytest.approx(4)
    assert conflicts[0].kept_kwh == pytest.approx(9)

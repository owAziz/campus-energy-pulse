import pytest

from reference_run import BATCH_ORDER, feature_row, reading_kwh, run_reference

CUTOFF = "2026-03-02 09:00:00"


def _as_tuple(row):
    return (
        float(row.last_interval_kwh),
        float(row.avg_4_intervals),
        int(row.readings_in_window),
        bool(row.window_incomplete),
        bool(row.is_operating_hours),
    )


def test_later_correction_does_not_change_the_old_feature_row(spark, tmp_path):
    lake = tmp_path / "lake"
    run_reference(spark, lake, BATCH_ORDER[:1])
    before = feature_row(spark, lake, "m1", CUTOFF)
    assert before.count() == 1
    original = _as_tuple(before.first())
    assert original[0] == pytest.approx(12)
    assert original[1] == pytest.approx(11)
    assert original[2] == 2
    assert original[3] is True
    assert original[4] is True

    run_reference(spark, lake, BATCH_ORDER)
    # The current table did take the correction and the late 24 kWh reading.
    assert reading_kwh(spark, lake, "m1", "2026-03-02 08:15:00") == pytest.approx(16)
    assert reading_kwh(spark, lake, "m1", "2026-03-02 08:45:00") == pytest.approx(24)

    after = feature_row(spark, lake, "m1", CUTOFF)
    assert after.count() == 1
    again = _as_tuple(after.first())
    assert again[0] == pytest.approx(original[0])
    assert again[1] == pytest.approx(original[1])
    assert again[2:] == original[2:]

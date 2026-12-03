"""Write the small files under docs/evidence from a real run."""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from campus_energy.chart import save_two_building_chart
from campus_energy.config import ROOT
from campus_energy.generate import write_stream
from campus_energy.pipeline import run_generated, run_pipeline
from campus_energy.spark_session import get_spark
from campus_energy.storage import Lake, delta_path, read_delta
from campus_energy.trace import trace_building_day

EVIDENCE = ROOT / "docs" / "evidence"
REF = ROOT / "data" / "sample" / "reference"
BATCHES = [
    "01_two_valid",
    "02_redelivery",
    "03_negative",
    "04_correction",
    "05_late",
    "06_old_revision",
]


def _csv(path: Path, frame) -> None:
    rows = [row.asDict() for row in frame.collect()]
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def _reference(spark) -> None:
    lake_root = ROOT / "output" / "reference-lake"
    run_pipeline(
        spark,
        lake_root=lake_root,
        checkpoint=lake_root / "checkpoint.json",
        registry_csv=REF / "meter_registry.csv",
        schedule_csv=REF / "building_schedule.csv",
        batches=[(name, REF / "batches" / f"{name}.jsonl") for name in BATCHES],
        timezone_name="Asia/Riyadh",
        date_from=date(2026, 3, 2),
        date_to=date(2026, 3, 3),
        source="reference-jsonl",
    )
    lake = Lake(lake_root)
    _csv(EVIDENCE / "reference-batch-report.csv", read_delta(spark, lake.reports).orderBy("batch_id"))
    _csv(EVIDENCE / "reference-daily.csv", read_delta(spark, lake.daily).orderBy("building_id", "local_date"))
    _csv(EVIDENCE / "reference-quarantine.csv", read_delta(spark, lake.quarantine))
    cutoff = read_delta(spark, lake.features).where(
        (F.col("meter_id") == "m1") & (F.col("prediction_at") == F.to_timestamp(F.lit("2026-03-02 09:00:00")))
    )
    _csv(EVIDENCE / "reference-feature-at-0900.csv", cutoff)

    path = lake.current
    versions = spark.sql(f"DESCRIBE HISTORY delta.`{delta_path(path)}`").select("version").collect()
    found = []
    for item in sorted(row.version for row in versions):
        reading = (
            spark.read.format("delta")
            .option("versionAsOf", item)
            .load(delta_path(path))
            .where(F.col("meter_id") == "m1")
            .where(F.col("interval_start") == F.to_timestamp(F.lit("2026-03-02 08:15:00")))
            .select("revision", "kwh", "batch_id")
            .first()
        )
        if reading is not None:
            found.append(
                {
                    "version": item,
                    "revision": int(reading.revision),
                    "kwh": float(reading.kwh),
                    "batch_id": reading.batch_id,
                }
            )
    # Keep the version where it was still 12 and the version where it became 16.
    picked = []
    seen_12 = False
    for row in found:
        if row["kwh"] == 12 and not seen_12:
            picked.append(row)
            seen_12 = True
        elif row["kwh"] == 16:
            picked.append(row)
            break
    _write_dicts(EVIDENCE / "correction-versions.csv", picked)
    (EVIDENCE / "reference-trace.txt").write_text(
        trace_building_day(spark, lake, "b1", "2026-03-02", "Asia/Riyadh") + "\n",
        encoding="utf-8",
    )


def _write_dicts(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def _demo(spark) -> None:
    write_stream()
    lake_root = ROOT / "output" / "demo-lake"
    checkpoint = lake_root / "checkpoint.json"
    run_generated(spark, lake_root=lake_root, checkpoint=checkpoint)
    lake = Lake(lake_root)
    daily = read_delta(spark, lake.daily).orderBy(F.col("spike_intervals").desc(), "building_id", "local_date")
    _csv(EVIDENCE / "demo-daily-sample.csv", daily.limit(12))
    quarantine = read_delta(spark, lake.quarantine)
    if quarantine is not None:
        _csv(EVIDENCE / "demo-quarantine-sample.csv", quarantine.limit(12))
    _csv(
        EVIDENCE / "demo-features-sample.csv",
        read_delta(spark, lake.features).where(F.col("readings_in_window") > 0).limit(12),
    )
    note = save_two_building_chart(spark, lake, "Asia/Riyadh", EVIDENCE / "two-buildings.png")
    (EVIDENCE / "two-buildings-caption.txt").write_text(note + "\n", encoding="utf-8")
    top = daily.first()
    (EVIDENCE / "demo-trace.txt").write_text(
        trace_building_day(spark, lake, top.building_id, str(top.local_date), "Asia/Riyadh") + "\n",
        encoding="utf-8",
    )


def main() -> None:
    spark = get_spark()
    _reference(spark)
    _demo(spark)
    print(f"wrote evidence under {EVIDENCE}")


if __name__ == "__main__":
    main()

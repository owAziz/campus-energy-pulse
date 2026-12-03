"""Shared runner for the hand-written four-interval sample."""

from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from campus_energy.gold import summarize_readings
from campus_energy.pipeline import run_pipeline
from campus_energy.storage import Lake, read_delta

ROOT = Path(__file__).resolve().parents[1]
REF = ROOT / "data" / "sample" / "reference"
BATCH_ORDER = [
    "01_two_valid",
    "02_redelivery",
    "03_negative",
    "04_correction",
    "05_late",
    "06_old_revision",
]
WINDOW_STARTS = [
    "2026-03-02 08:00:00",
    "2026-03-02 08:15:00",
    "2026-03-02 08:30:00",
    "2026-03-02 08:45:00",
]


def run_reference(spark, lake_root: Path, names: list[str] | None = None) -> None:
    chosen = BATCH_ORDER if names is None else names
    run_pipeline(
        spark,
        lake_root=lake_root,
        checkpoint=lake_root / "checkpoint.json",
        registry_csv=REF / "meter_registry.csv",
        schedule_csv=REF / "building_schedule.csv",
        batches=[(name, REF / "batches" / f"{name}.jsonl") for name in chosen],
        timezone_name="Asia/Riyadh",
        date_from=date(2026, 3, 2),
        date_to=date(2026, 3, 3),
        source="reference-jsonl",
    )


def window_metrics(spark, lake_root: Path) -> dict:
    current = read_delta(spark, Lake(lake_root).current)
    wanted = None
    for stamp in WINDOW_STARTS:
        match = F.col("interval_start") == F.to_timestamp(F.lit(stamp))
        wanted = match if wanted is None else wanted | match
    subset = current.where(F.col("meter_id") == "m1").where(wanted)
    return summarize_readings(subset, expected=4, threshold=20.0)


def daily_row(spark, lake_root: Path, building_id: str, local_date: str):
    frame = read_delta(spark, Lake(lake_root).daily)
    return frame.where(
        (F.col("building_id") == building_id)
        & (F.col("local_date") == F.lit(local_date).cast("date"))
    ).first()


def feature_row(spark, lake_root: Path, meter_id: str, prediction_at: str):
    frame = read_delta(spark, Lake(lake_root).features)
    return frame.where(
        (F.col("meter_id") == meter_id)
        & (F.col("prediction_at") == F.to_timestamp(F.lit(prediction_at)))
    )


def reading_kwh(spark, lake_root: Path, meter_id: str, interval_start: str) -> float:
    frame = read_delta(spark, Lake(lake_root).current)
    row = frame.where(
        (F.col("meter_id") == meter_id)
        & (F.col("interval_start") == F.to_timestamp(F.lit(interval_start)))
    ).first()
    return float(row.kwh)

"""Run batches in order. A batch id is recorded only after its tables are saved."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from campus_energy.config import (
    CHECKPOINT_PATH,
    GENERATED_DIR,
    LAKE_DIR,
)
from campus_energy.features import rebuild_features
from campus_energy.gold import rebuild_daily
from campus_energy.silver import process_batch
from campus_energy.spark_session import get_spark
from campus_energy.storage import Lake, clear_batch, is_delta, write_delta


def load_checkpoint(path: Path) -> list[str]:
    if not path.exists():
        return []
    payload = json.loads(path.read_text(encoding="utf-8"))
    return list(payload["completed_batch_ids"])


def save_checkpoint(path: Path, batch_ids: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps({"completed_batch_ids": batch_ids}, indent=2),
        encoding="utf-8",
    )


def read_registry(spark: SparkSession, path: Path):
    return spark.read.option("header", True).csv(path.as_posix()).withColumn(
        "high_kwh_threshold", F.col("high_kwh_threshold").cast("double")
    )


def read_schedule(spark: SparkSession, path: Path):
    return spark.read.option("header", True).csv(path.as_posix())


def _write_report(spark: SparkSession, lake: Lake, report: dict) -> None:
    columns = []
    for key, value in report.items():
        if key == "batch_id":
            safe = str(value).replace("'", "")
            columns.append(f"'{safe}' AS {key}")
        else:
            columns.append(f"{int(value)} AS {key}")
    frame = spark.sql("SELECT " + ", ".join(columns))
    write_delta(frame, lake.reports, "append" if is_delta(spark, lake.reports) else "overwrite")


def run_pipeline(
    spark: SparkSession,
    *,
    lake_root: Path,
    checkpoint: Path,
    registry_csv: Path,
    schedule_csv: Path,
    batches: list[tuple[str, Path]],
    timezone_name: str,
    date_from: date,
    date_to: date,
    source: str,
) -> None:
    lake = Lake(lake_root)
    done = load_checkpoint(checkpoint)
    registry = read_registry(spark, registry_csv).cache()
    schedule = read_schedule(spark, schedule_csv).cache()
    registry.count()
    schedule.count()

    for batch_id, path in batches:
        if batch_id in done:
            print(f"{batch_id}: already finished, skipping")
            continue
        clear_batch(spark, lake.reports, batch_id)
        report = process_batch(spark, lake, batch_id, path, source, registry)
        rebuild_daily(spark, lake, registry, timezone_name, date_from, date_to)
        rebuild_features(spark, lake, registry, schedule, timezone_name, date_from, date_to)
        _write_report(spark, lake, report)
        done.append(batch_id)
        save_checkpoint(checkpoint, done)
        print(
            f"{batch_id}: received={report['events_received']} "
            f"dupes={report['duplicate_events']} rejected={report['rejected']} "
            f"new={report['new_readings']} corrected={report['corrected_readings']} "
            f"late={report['late_readings']} conflicts={report['conflicts']}"
        )


def run_generated(
    spark: SparkSession,
    generated_dir: Path = GENERATED_DIR,
    lake_root: Path = LAKE_DIR,
    checkpoint: Path = CHECKPOINT_PATH,
) -> None:
    manifest_path = generated_dir / "manifest.json"
    if not manifest_path.exists():
        raise SystemExit("No generated stream yet. Run: python -m campus_energy.generate")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    batches = [
        (name, generated_dir / "batches" / f"{name}.jsonl") for name in manifest["batches"]
    ]
    run_pipeline(
        spark,
        lake_root=lake_root,
        checkpoint=checkpoint,
        registry_csv=Path(manifest["registry_csv"]),
        schedule_csv=Path(manifest["schedule_csv"]),
        batches=batches,
        timezone_name=manifest["timezone"],
        date_from=date.fromisoformat(manifest["date_from"]),
        date_to=date.fromisoformat(manifest["date_to"]),
        source="meter_events.jsonl",
    )


def main() -> None:
    run_generated(get_spark())


if __name__ == "__main__":
    main()

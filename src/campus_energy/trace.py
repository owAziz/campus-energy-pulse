"""Follow one daily total back to silver and to the bronze batch that carried it."""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from campus_energy.storage import Lake, read_delta


def trace_building_day(
    spark: SparkSession,
    lake: Lake,
    building_id: str,
    local_date: str,
    timezone_name: str,
) -> str:
    daily = read_delta(spark, lake.daily)
    current = read_delta(spark, lake.current)
    bronze = read_delta(spark, lake.bronze)
    if daily is None or current is None or bronze is None:
        return "Lake is empty. Run the pipeline first."

    day = daily.where(
        (F.col("building_id") == building_id) & (F.col("local_date") == F.lit(local_date).cast("date"))
    ).first()
    if day is None:
        return f"No daily row for {building_id} on {local_date}."

    local_ts = F.from_utc_timestamp(F.col("interval_start"), timezone_name)
    readings = (
        current.withColumn("local_date", F.to_date(local_ts))
        .where((F.col("building_id") == building_id) & (F.col("local_date") == F.lit(local_date).cast("date")))
        .orderBy("interval_start")
        .collect()
    )
    event_ids = [reading.event_id for reading in readings]
    batch_rows = (
        bronze.select(F.get_json_object("raw_line", "$.event_id").alias("event_id"), "batch_id")
        .where(F.col("event_id").isin(event_ids))
        .distinct()
        .collect()
    )
    batches_for: dict[str, list[str]] = {}
    for row in batch_rows:
        batches_for.setdefault(row.event_id, []).append(row.batch_id)

    lines = [
        f"{building_id} {local_date} ({day.timezone})",
        f"total_kwh={day.total_kwh}  status={day.reading_status}  "
        f"accepted={day.accepted_intervals}/{day.expected_intervals}  "
        f"coverage_pct={round(day.coverage_pct, 3)}  spikes={day.spike_intervals}",
        "readings:",
    ]
    running = 0.0
    for reading in readings:
        batches = sorted(batches_for.get(reading.event_id, []))
        running += float(reading.kwh)
        lines.append(
            f"  {reading.interval_start}  {reading.kwh} kWh  rev {reading.revision}  "
            f"event {reading.event_id}  bronze {', '.join(batches) or '?'}"
        )
    if readings:
        lines.append(f"sum of silver rows = {round(running, 3)}")
    else:
        lines.append("  (no accepted readings — the daily total is null, not zero)")
    return "\n".join(lines)

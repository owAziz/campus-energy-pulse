"""Clean one batch: quarantine, conflicts, current reading, revision history."""

from __future__ import annotations

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from campus_energy.storage import Lake, clear_batch, delta_path, is_delta, read_delta, write_delta

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("meter_id", StringType(), True),
        StructField("interval_start", StringType(), True),
        StructField("received_at", StringType(), True),
        StructField("kwh", DoubleType(), True),
        StructField("revision", IntegerType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

CURRENT_COLUMNS = (
    "event_id",
    "meter_id",
    "building_id",
    "interval_start",
    "revision",
    "kwh",
    "batch_id",
    "available_at",
    "received_at",
)


def _parse_ts(column: str) -> F.Column:
    # Strings are UTC. The session timezone is UTC, so this does not shift them.
    cleaned = F.regexp_replace(F.col(column), "Z$", "")
    return F.to_timestamp(cleaned, "yyyy-MM-dd'T'HH:mm:ss")


def _empty_report(batch_id: str) -> dict:
    return {
        "batch_id": batch_id,
        "events_received": 0,
        "duplicate_events": 0,
        "rejected": 0,
        "new_readings": 0,
        "corrected_readings": 0,
        "late_readings": 0,
        "conflicts": 0,
    }


def _read_lines(spark: SparkSession, path: Path, batch_id: str, source: str) -> DataFrame:
    # read.text stays in the JVM. A local Python collection would start a worker,
    # and that worker does not stay up on this Windows setup.
    order = Window.orderBy(F.monotonically_increasing_id())
    frame = (
        spark.read.text(path.as_posix())
        .where(F.length(F.trim(F.col("value"))) > 0)
        .withColumn("line_no", F.row_number().over(order) - 1)
        .withColumnRenamed("value", "raw_line")
    )
    return frame.withColumn("batch_id", F.lit(batch_id)).withColumn("source", F.lit(source))


def _seen_event_ids(spark: SparkSession, lake: Lake) -> DataFrame:
    bronze = read_delta(spark, lake.bronze)
    if bronze is None:
        return spark.sql("SELECT CAST(NULL AS STRING) AS event_id WHERE 1 = 0")
    return (
        bronze.select(F.get_json_object("raw_line", "$.event_id").alias("event_id"))
        .where(F.col("event_id").isNotNull())
        .distinct()
    )


def _merge_history(spark: SparkSession, path: Path, rows: DataFrame) -> None:
    if rows.limit(1).count() == 0:
        return
    if not is_delta(spark, path):
        write_delta(rows, path, "overwrite")
        return
    DeltaTable.forPath(spark, delta_path(path)).alias("t").merge(
        rows.alias("s"),
        "t.meter_id = s.meter_id AND t.interval_start = s.interval_start AND t.revision = s.revision",
    ).whenNotMatchedInsertAll().execute()


def _merge_current(spark: SparkSession, path: Path, rows: DataFrame) -> None:
    if rows.limit(1).count() == 0:
        return
    if not is_delta(spark, path):
        write_delta(rows, path, "overwrite")
        return
    (
        DeltaTable.forPath(spark, delta_path(path))
        .alias("t")
        .merge(
            rows.alias("s"),
            "t.meter_id = s.meter_id AND t.interval_start = s.interval_start",
        )
        .whenMatchedUpdate(
            condition="s.revision > t.revision",
            set={column: f"s.{column}" for column in CURRENT_COLUMNS},
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def process_batch(
    spark: SparkSession,
    lake: Lake,
    batch_id: str,
    path: Path,
    source: str,
    registry: DataFrame,
) -> dict:
    for table in (lake.bronze, lake.quarantine, lake.conflicts):
        clear_batch(spark, table, batch_id)

    raw = _read_lines(spark, path, batch_id, source)
    report = _empty_report(batch_id)
    report["events_received"] = raw.count()
    if report["events_received"] == 0:
        return report

    parsed = (
        raw.withColumn("parsed", F.from_json("raw_line", EVENT_SCHEMA, {"mode": "PERMISSIVE"}))
        .select("line_no", "raw_line", "batch_id", "source", "parsed.*")
    )
    parsed = (
        parsed.withColumn("interval_start_ts", _parse_ts("interval_start"))
        .withColumn("received_ts", _parse_ts("received_at"))
        .withColumn(
            "aligned",
            F.col("interval_start_ts").isNotNull()
            & (F.second("interval_start_ts") == 0)
            & ((F.minute("interval_start_ts") % 15) == 0),
        )
    )

    seen = _seen_event_ids(spark, lake).withColumn("seen_before", F.lit(True))
    in_batch = Window.partitionBy("event_id").orderBy("line_no")
    parsed = parsed.join(seen, "event_id", "left")
    parsed = parsed.withColumn(
        "is_duplicate",
        F.when(F.col("event_id").isNull(), F.lit(False)).otherwise(
            (F.row_number().over(in_batch) > 1) | F.coalesce(F.col("seen_before"), F.lit(False))
        ),
    )

    known_meters = registry.select("meter_id").dropDuplicates(["meter_id"]).withColumn("meter_known", F.lit(True))
    parsed = parsed.join(known_meters, "meter_id", "left")

    missing = (
        F.col("event_id").isNull()
        | F.col("meter_id").isNull()
        | F.col("interval_start").isNull()
        | F.col("received_at").isNull()
        | F.col("kwh").isNull()
        | F.col("revision").isNull()
        | F.col("interval_start_ts").isNull()
        | F.col("received_ts").isNull()
        | F.col("_corrupt_record").isNotNull()
    )
    reason = (
        F.when(F.col("is_duplicate"), F.lit(None))
        .when(missing, F.lit("missing_required_field"))
        .when(F.col("revision") < 1, F.lit("invalid_revision"))
        .when(~F.col("aligned"), F.lit("unaligned_interval"))
        .when(F.col("meter_known").isNull(), F.lit("unknown_meter"))
        .when(F.col("kwh") < 0, F.lit("negative_kwh"))
    )
    parsed = parsed.withColumn("reason", reason).cache()
    parsed.count()

    report["duplicate_events"] = parsed.where(F.col("is_duplicate")).count()

    quarantine = parsed.where(F.col("reason").isNotNull()).select(
        "raw_line",
        "event_id",
        "meter_id",
        F.col("interval_start").alias("interval_start_raw"),
        F.col("received_at").alias("received_at_raw"),
        "kwh",
        "revision",
        "batch_id",
        "reason",
    )
    report["rejected"] = quarantine.count()
    if report["rejected"]:
        write_delta(
            quarantine,
            lake.quarantine,
            "append" if is_delta(spark, lake.quarantine) else "overwrite",
        )

    valid = parsed.where(F.col("reason").isNull() & ~F.col("is_duplicate"))
    revision_order = Window.partitionBy("meter_id", "interval_start_ts", "revision").orderBy("line_no")
    ranked = valid.withColumn("rev_rn", F.row_number().over(revision_order))
    candidates = ranked.where(F.col("rev_rn") == 1).drop("rev_rn")
    extras = ranked.where(F.col("rev_rn") > 1).drop("rev_rn")

    kept = candidates.select(
        "meter_id",
        "interval_start_ts",
        "revision",
        F.col("kwh").alias("kept_kwh"),
    )
    extra_conflicts = extras.join(kept, ["meter_id", "interval_start_ts", "revision"], "inner").where(
        F.col("kwh") != F.col("kept_kwh")
    )

    history = read_delta(spark, lake.history)
    if history is not None:
        stored = history.select(
            "meter_id",
            F.col("interval_start").alias("interval_start_ts"),
            "revision",
            F.col("kwh").alias("stored_kwh"),
        )
        clashing = candidates.join(stored, ["meter_id", "interval_start_ts", "revision"], "inner").where(
            F.col("kwh") != F.col("stored_kwh")
        )
        clash_keys = clashing.select("meter_id", "interval_start_ts", "revision")
        clean = candidates.join(clash_keys, ["meter_id", "interval_start_ts", "revision"], "left_anti")
    else:
        clashing = (
            candidates.limit(0)
            .withColumn("stored_kwh", F.lit(None).cast("double"))
        )
        clean = candidates

    conflict_rows = _conflict_frame(extra_conflicts, clashing)
    report["conflicts"] = conflict_rows.count()
    if report["conflicts"]:
        write_delta(
            conflict_rows,
            lake.conflicts,
            "append" if is_delta(spark, lake.conflicts) else "overwrite",
        )

    buildings = registry.select("meter_id", "building_id").dropDuplicates(["meter_id"])
    clean = clean.join(buildings, "meter_id", "left")
    clean = clean.withColumn(
        "interval_end",
        F.to_timestamp(F.col("interval_start_ts").cast("long") + 15 * 60),
    ).withColumn("is_late", F.col("received_ts") > F.col("interval_end"))

    accepted = clean.select(
        "event_id",
        "meter_id",
        "building_id",
        F.col("interval_start_ts").alias("interval_start"),
        "revision",
        "kwh",
        "batch_id",
        F.col("received_ts").alias("available_at"),
        F.col("received_ts").alias("received_at"),
        "is_late",
    )

    current = read_delta(spark, lake.current)
    keys = accepted.select("meter_id", "interval_start", "revision", "is_late")
    if current is None:
        report["new_readings"] = keys.select("meter_id", "interval_start").distinct().count()
        report["corrected_readings"] = 0
    else:
        report["new_readings"] = (
            keys.join(current.select("meter_id", "interval_start"), ["meter_id", "interval_start"], "left_anti")
            .select("meter_id", "interval_start")
            .distinct()
            .count()
        )
        report["corrected_readings"] = (
            keys.join(current.select("meter_id", "interval_start", F.col("revision").alias("have")), ["meter_id", "interval_start"])
            .where(F.col("revision") > F.col("have"))
            .select("meter_id", "interval_start")
            .distinct()
            .count()
        )

    if history is None:
        late_keys = keys.where(F.col("is_late"))
    else:
        late_keys = keys.join(
            history.select("meter_id", "interval_start", "revision"),
            ["meter_id", "interval_start", "revision"],
            "left_anti",
        ).where(F.col("is_late"))
    report["late_readings"] = late_keys.select("meter_id", "interval_start", "revision").distinct().count()

    storable = accepted.select(*CURRENT_COLUMNS)
    # History keeps every revision. Current keeps only the highest one in this batch,
    # otherwise a merge sees two source rows for the same key and aborts.
    top = Window.partitionBy("meter_id", "interval_start").orderBy(F.col("revision").desc())
    current_rows = (
        storable.withColumn("_rn", F.row_number().over(top)).where(F.col("_rn") == 1).drop("_rn")
    )
    _merge_history(spark, lake.history, storable)
    _merge_current(spark, lake.current, current_rows)

    write_delta(
        raw.select("raw_line", "batch_id", "source"),
        lake.bronze,
        "append" if is_delta(spark, lake.bronze) else "overwrite",
    )
    parsed.unpersist()
    return report


def _conflict_frame(extra_conflicts: DataFrame, clashing: DataFrame) -> DataFrame:
    extra = extra_conflicts.select(
        F.col("event_id").alias("incoming_event_id"),
        "meter_id",
        F.col("interval_start").alias("interval_start_raw"),
        "revision",
        F.col("kwh").alias("incoming_kwh"),
        F.col("kept_kwh"),
        "batch_id",
        F.lit("same_revision_different_kwh").alias("reason"),
    )
    clash = clashing.select(
        F.col("event_id").alias("incoming_event_id"),
        "meter_id",
        F.col("interval_start").alias("interval_start_raw"),
        "revision",
        F.col("kwh").alias("incoming_kwh"),
        F.col("stored_kwh").alias("kept_kwh"),
        "batch_id",
        F.lit("same_revision_different_kwh").alias("reason"),
    )
    return extra.unionByName(clash)

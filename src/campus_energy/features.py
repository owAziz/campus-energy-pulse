"""Features as of prediction time. The next-hour label is written beside them, never into them."""

from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from campus_energy.config import SPARK_DOW
from campus_energy.storage import Lake, read_delta, write_delta


def _prediction_frame(
    spark: SparkSession,
    meter_ids: list[str],
    date_from: date,
    date_to: date,
    zone_name: str,
) -> DataFrame:
    zone = ZoneInfo(zone_name)
    start = datetime.combine(date_from, time(0, 0), tzinfo=zone).astimezone(timezone.utc)
    end = datetime.combine(date_to + timedelta(days=1), time(0, 0), tzinfo=zone).astimezone(timezone.utc)
    last = end - timedelta(hours=1)
    meter_sql = ", ".join("'" + meter_id.replace("'", "") + "'" for meter_id in meter_ids)
    meters = spark.sql(f"SELECT explode(array({meter_sql})) AS meter_id")
    hours = spark.sql(
        "SELECT explode(sequence("
        f"TIMESTAMP '{start.strftime('%Y-%m-%d %H:%M:%S')}', "
        f"TIMESTAMP '{last.strftime('%Y-%m-%d %H:%M:%S')}', "
        "INTERVAL 1 HOUR)) AS prediction_at"
    )
    return meters.crossJoin(hours)


def rebuild_features(
    spark: SparkSession,
    lake: Lake,
    registry: DataFrame,
    schedule: DataFrame,
    timezone_name: str,
    date_from: date,
    date_to: date,
) -> None:
    meter_ids = [row.meter_id for row in registry.select("meter_id").distinct().collect()]
    preds = _prediction_frame(spark, meter_ids, date_from, date_to, timezone_name)

    history = read_delta(spark, lake.history)
    window_stats = _four_interval_average(spark, preds, history)
    last_stats = _last_known_interval(preds, history)
    features = (
        preds.join(window_stats, ["meter_id", "prediction_at"], "left")
        .join(last_stats, ["meter_id", "prediction_at"], "left")
        .join(registry.select("meter_id", "building_id"), "meter_id", "left")
    )
    features = _with_operating_flag(spark, features, schedule, timezone_name)
    features = features.select(
        "meter_id",
        "building_id",
        "prediction_at",
        "last_interval_start",
        "last_interval_kwh",
        F.col("avg_4_intervals").cast("double").alias("avg_4_intervals"),
        F.coalesce(F.col("readings_in_window"), F.lit(0)).cast("int").alias("readings_in_window"),
        (
            F.coalesce(F.col("readings_in_window"), F.lit(0)) < 4
        ).alias("window_incomplete"),
        F.coalesce(F.col("is_operating_hours"), F.lit(False)).alias("is_operating_hours"),
    )
    # Targets are a separate table on purpose. Nothing above reads lake.targets.
    targets = _next_hour_targets(spark, preds, read_delta(spark, lake.current))
    write_delta(features, lake.features, "overwrite")
    write_delta(targets, lake.targets, "overwrite")


def _four_interval_average(spark: SparkSession, preds: DataFrame, history: DataFrame | None) -> DataFrame:
    offsets = spark.sql("SELECT explode(array(60, 45, 30, 15)) AS back_min")
    grid = preds.crossJoin(F.broadcast(offsets)).withColumn(
        "slot_start",
        F.to_timestamp(F.col("prediction_at").cast("long") - F.col("back_min") * 60),
    )
    if history is None:
        return preds.select(
            "meter_id",
            "prediction_at",
            F.lit(None).cast("double").alias("avg_4_intervals"),
            F.lit(0).alias("readings_in_window"),
        )

    revisions = history.select(
        F.col("meter_id").alias("h_meter"),
        F.col("interval_start").alias("h_interval"),
        "revision",
        "kwh",
        "available_at",
    )
    joined = grid.join(
        revisions,
        (F.col("meter_id") == F.col("h_meter"))
        & (F.col("slot_start") == F.col("h_interval"))
        & (F.col("available_at") <= F.col("prediction_at")),
        "left",
    )
    rank = Window.partitionBy("meter_id", "prediction_at", "slot_start").orderBy(
        F.col("revision").desc_nulls_last()
    )
    best = (
        joined.withColumn("rn", F.row_number().over(rank))
        .where((F.col("rn") == 1) & F.col("kwh").isNotNull())
    )
    return best.groupBy("meter_id", "prediction_at").agg(
        F.avg("kwh").alias("avg_4_intervals"),
        F.count(F.lit(1)).alias("readings_in_window"),
    )


def _last_known_interval(preds: DataFrame, history: DataFrame | None) -> DataFrame:
    empty = preds.select(
        "meter_id",
        "prediction_at",
        F.lit(None).cast("timestamp").alias("last_interval_start"),
        F.lit(None).cast("double").alias("last_interval_kwh"),
    )
    if history is None:
        return empty
    revisions = history.select(
        F.col("meter_id").alias("h_meter"),
        F.col("interval_start").alias("h_interval"),
        F.col("revision").alias("h_revision"),
        F.col("kwh").alias("h_kwh"),
        F.col("available_at").alias("h_available"),
    )
    ended = revisions.join(
        preds,
        (F.col("h_meter") == F.col("meter_id"))
        & ((F.col("h_interval").cast("long") + 15 * 60) <= F.col("prediction_at").cast("long"))
        & (F.col("h_available") <= F.col("prediction_at")),
    )
    rank = Window.partitionBy("meter_id", "prediction_at").orderBy(
        F.col("h_interval").desc(),
        F.col("h_revision").desc(),
    )
    return (
        ended.withColumn("rn", F.row_number().over(rank))
        .where(F.col("rn") == 1)
        .select(
            "meter_id",
            "prediction_at",
            F.col("h_interval").alias("last_interval_start"),
            F.col("h_kwh").alias("last_interval_kwh"),
        )
    )


def _with_operating_flag(
    spark: SparkSession,
    features: DataFrame,
    schedule: DataFrame,
    timezone_name: str,
) -> DataFrame:
    dow = spark.sql(
        " UNION ALL ".join(f"SELECT {number} AS dow, '{name}' AS weekday" for number, name in SPARK_DOW)
    )
    local_ts = F.from_utc_timestamp(F.col("prediction_at"), timezone_name)
    flagged = (
        features.withColumn("local_ts", local_ts)
        .withColumn("dow", F.dayofweek("local_ts"))
        .withColumn("hm", F.date_format("local_ts", "HH:mm"))
        .join(dow, "dow", "left")
        .join(schedule, ["building_id", "weekday"], "left")
    )
    open_ok = (
        F.col("open_local").isNotNull()
        & (F.length(F.trim(F.col("open_local"))) > 0)
        & F.col("close_local").isNotNull()
        & (F.col("hm") >= F.col("open_local"))
        & (F.col("hm") < F.col("close_local"))
    )
    return flagged.withColumn("is_operating_hours", open_ok)


def _next_hour_targets(spark: SparkSession, preds: DataFrame, current: DataFrame | None) -> DataFrame:
    """Label only. Computed from the current table, which is allowed to include later revisions."""
    offsets = spark.sql("SELECT explode(array(0, 15, 30, 45)) AS ahead_min")
    slots = preds.crossJoin(F.broadcast(offsets)).withColumn(
        "slot_start",
        F.to_timestamp(F.col("prediction_at").cast("long") + F.col("ahead_min") * 60),
    )
    if current is None:
        return preds.select(
            "meter_id",
            "prediction_at",
            F.lit(None).cast("double").alias("target_next_hour_kwh"),
            F.lit(0).alias("target_intervals_present"),
        )
    known = current.select(
        F.col("meter_id").alias("c_meter"),
        F.col("interval_start").alias("c_interval"),
        F.col("kwh").alias("c_kwh"),
    )
    joined = slots.join(
        known,
        (F.col("meter_id") == F.col("c_meter")) & (F.col("slot_start") == F.col("c_interval")),
        "left",
    )
    grouped = joined.groupBy("meter_id", "prediction_at").agg(
        F.sum("c_kwh").alias("sum_kwh"),
        F.count("c_kwh").alias("target_intervals_present"),
    )
    return grouped.select(
        "meter_id",
        "prediction_at",
        F.when(F.col("target_intervals_present") == 0, F.lit(None).cast("double"))
        .otherwise(F.col("sum_kwh"))
        .alias("target_next_hour_kwh"),
        F.col("target_intervals_present").cast("int").alias("target_intervals_present"),
    )

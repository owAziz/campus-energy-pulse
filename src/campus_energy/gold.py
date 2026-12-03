"""One row per building and local day, from the current readings."""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from campus_energy.config import EXPECTED_INTERVALS_PER_DAY
from campus_energy.storage import Lake, read_delta, write_delta


def summarize_readings(readings: DataFrame, expected: int, threshold: float) -> dict:
    """Same predicates as the daily job: distinct intervals, sum of kWh, strict spike test.

    `expected` is the window size. The daily job passes 96; the worked example passes 4.
    """
    row = readings.agg(
        F.countDistinct("interval_start").alias("accepted"),
        F.sum("kwh").alias("sum_kwh"),
        F.sum(F.when(F.col("kwh") > F.lit(threshold), 1).otherwise(0)).alias("spikes"),
    ).first()
    accepted = int(row["accepted"] or 0)
    spikes = int(row["spikes"] or 0)
    total = None if accepted == 0 else float(row["sum_kwh"] or 0.0)
    coverage = 0.0 if expected == 0 else accepted / expected * 100.0
    if accepted == 0:
        status = "no_readings"
    elif coverage < 100:
        status = "partial"
    else:
        status = "complete"
    return {
        "total_kwh": total,
        "spike_intervals": spikes,
        "expected_intervals": expected,
        "accepted_intervals": accepted,
        "coverage_pct": coverage,
        "total_is_partial": coverage < 100,
        "reading_status": status,
    }


def rebuild_daily(
    spark: SparkSession,
    lake: Lake,
    registry: DataFrame,
    timezone: str,
    date_from: date,
    date_to: date,
) -> None:
    dates = spark.sql(
        "SELECT explode(sequence("
        f"DATE '{date_from.isoformat()}', DATE '{date_to.isoformat()}', INTERVAL 1 DAY"
        ")) AS local_date"
    )
    spine = (
        registry.select("building_id", "building_type", "high_kwh_threshold")
        .dropDuplicates(["building_id"])
        .crossJoin(dates)
    )

    current = read_delta(spark, lake.current)
    if current is None:
        grouped = spine.select(
            "building_id",
            "local_date",
            F.lit(0).alias("accepted_intervals"),
            F.lit(None).cast("double").alias("sum_kwh"),
            F.lit(0).alias("spike_intervals"),
        )
    else:
        meters = registry.select("meter_id", "building_id", "high_kwh_threshold")
        local_ts = F.from_utc_timestamp(F.col("interval_start"), timezone)
        # The registry building is the one that counts. Current also carries building_id.
        readings = (
            current.drop("building_id")
            .join(meters, "meter_id", "inner")
            .withColumn("local_date", F.to_date(local_ts))
        )
        grouped = readings.groupBy("building_id", "local_date").agg(
            F.countDistinct("interval_start").alias("accepted_intervals"),
            F.sum("kwh").alias("sum_kwh"),
            F.sum(F.when(F.col("kwh") > F.col("high_kwh_threshold"), 1).otherwise(0)).alias("spike_intervals"),
        )

    combined = spine.join(grouped, ["building_id", "local_date"], "left")
    combined = combined.fillna({"accepted_intervals": 0, "spike_intervals": 0})

    accepted = F.col("accepted_intervals")
    expected = F.lit(EXPECTED_INTERVALS_PER_DAY)
    coverage = accepted.cast("double") / expected * F.lit(100.0)
    # No accepted rows: null, not zero. Zero only when real readings sum to zero.
    total = F.when(accepted == 0, F.lit(None).cast("double")).otherwise(F.coalesce(F.col("sum_kwh"), F.lit(0.0)))
    status = (
        F.when(accepted == 0, F.lit("no_readings"))
        .when(coverage < 100, F.lit("partial"))
        .otherwise(F.lit("complete"))
    )
    daily = combined.select(
        "building_id",
        "building_type",
        "local_date",
        F.lit(timezone).alias("timezone"),
        total.alias("total_kwh"),
        F.col("spike_intervals").cast("long").alias("spike_intervals"),
        expected.cast("long").alias("expected_intervals"),
        accepted.cast("long").alias("accepted_intervals"),
        coverage.alias("coverage_pct"),
        (coverage < F.lit(100.0)).alias("total_is_partial"),
        status.alias("reading_status"),
    )
    write_delta(daily, lake.daily, "overwrite")

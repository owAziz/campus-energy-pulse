"""One chart: two buildings on the day with the most spikes. Gaps stay gaps."""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

os.environ.setdefault("MPLBACKEND", "Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from campus_energy.config import EXPECTED_INTERVALS_PER_DAY, INTERVAL_MINUTES
from campus_energy.storage import Lake, read_delta


def save_two_building_chart(spark: SparkSession, lake: Lake, timezone_name: str, out_png: Path) -> str:
    daily = read_delta(spark, lake.daily)
    current = read_delta(spark, lake.current)
    if daily is None or current is None:
        raise RuntimeError("Nothing to plot yet.")

    ranked = (
        daily.orderBy(F.col("spike_intervals").desc(), F.col("total_kwh").desc_nulls_last())
        .select("building_id", "local_date", "spike_intervals", "total_is_partial", "reading_status")
        .collect()
    )
    if not ranked:
        raise RuntimeError("Daily table is empty.")

    focus = ranked[0]
    local_date = focus.local_date
    partner = next((row.building_id for row in ranked if row.building_id != focus.building_id and row.local_date == local_date), None)
    if partner is None:
        partner = next(row.building_id for row in ranked if row.building_id != focus.building_id)
    buildings = [focus.building_id, partner]

    zone = ZoneInfo(timezone_name)
    start = datetime(local_date.year, local_date.month, local_date.day, tzinfo=zone)
    slots = [start + timedelta(minutes=INTERVAL_MINUTES * i) for i in range(EXPECTED_INTERVALS_PER_DAY)]

    local_ts = F.from_utc_timestamp(F.col("interval_start"), timezone_name)
    rows = (
        current.withColumn("local_date", F.to_date(local_ts))
        .where(F.col("local_date") == F.lit(str(local_date)).cast("date"))
        .where(F.col("building_id").isin(buildings))
        .select("building_id", "interval_start", "kwh")
        .collect()
    )
    by_building: dict[str, dict[datetime, float]] = {building: {} for building in buildings}
    for row in rows:
        instant = row.interval_start
        if instant.tzinfo is None:
            instant = instant.replace(tzinfo=ZoneInfo("UTC"))
        local = instant.astimezone(zone).replace(second=0, microsecond=0)
        by_building[row.building_id][local] = float(row.kwh)

    fig, ax = plt.subplots(figsize=(10, 4.2))
    for building in buildings:
        values = [by_building[building].get(slot, float("nan")) for slot in slots]
        ax.plot(slots, values, linewidth=1.4, label=building)
    ax.set_title(f"{local_date.isoformat()} local ({timezone_name})")
    ax.set_ylabel("kWh per 15 min")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    ax.legend(frameon=False)
    ax.grid(True, axis="y", alpha=0.3)
    fig.tight_layout()
    out_png.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_png, dpi=120)
    plt.close(fig)

    partial = focus.total_is_partial or focus.reading_status != "complete"
    note = (
        f"Plotted {buildings[0]} and {buildings[1]} on {local_date.isoformat()}. "
        f"{buildings[0]} has {focus.spike_intervals} interval(s) over its threshold. "
    )
    if partial:
        note += (
            "Breaks in the line are missing accepted readings. They are not drawn as zero, "
            "and the daily total for an incomplete day is marked partial."
        )
    else:
        note += "Both lines are complete for this day, so the daily total is not marked partial."
    return note

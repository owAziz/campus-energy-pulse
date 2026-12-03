"""Delta paths. One lake directory, medallion folders underneath."""

from __future__ import annotations

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def delta_path(path: Path) -> str:
    """Absolute path with forward slashes. file:///C:/... is rewritten and missed."""
    return path.resolve().as_posix()


class Lake:
    def __init__(self, root: Path):
        self.root = Path(root)

    @property
    def bronze(self) -> Path:
        return self.root / "bronze" / "meter_events"

    @property
    def current(self) -> Path:
        return self.root / "silver" / "readings_current"

    @property
    def history(self) -> Path:
        return self.root / "silver" / "revision_history"

    @property
    def quarantine(self) -> Path:
        return self.root / "silver" / "quarantine"

    @property
    def conflicts(self) -> Path:
        return self.root / "silver" / "conflicts"

    @property
    def daily(self) -> Path:
        return self.root / "gold" / "building_energy_daily"

    @property
    def features(self) -> Path:
        return self.root / "gold" / "energy_features"

    @property
    def targets(self) -> Path:
        return self.root / "gold" / "energy_targets"

    @property
    def reports(self) -> Path:
        return self.root / "quality" / "batch_reports"


def is_delta(spark: SparkSession, path: Path) -> bool:
    return path.exists() and DeltaTable.isDeltaTable(spark, delta_path(path))


def read_delta(spark: SparkSession, path: Path) -> DataFrame | None:
    if not is_delta(spark, path):
        return None
    return spark.read.format("delta").load(delta_path(path))


def write_delta(df: DataFrame, path: Path, mode: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    writer = df.write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    writer.save(delta_path(path))


def clear_batch(spark: SparkSession, path: Path, batch_id: str) -> None:
    """Drop rows from a previous attempt so a batch that never reached the checkpoint can be retried."""
    if "'" in batch_id:
        raise ValueError(f"batch id cannot contain a quote: {batch_id}")
    if not is_delta(spark, path):
        return
    DeltaTable.forPath(spark, delta_path(path)).delete(f"batch_id = '{batch_id}'")

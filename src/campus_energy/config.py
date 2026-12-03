"""Paths and the few constants the rest of the pipeline shares."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

DISPLAY_TIMEZONE = "Asia/Riyadh"
SEED = 214
EXPECTED_INTERVALS_PER_DAY = 96
INTERVAL_MINUTES = 15

# Demo window. Inclusive local dates. Eight days, which clears the 7-day minimum.
DEMO_DATE_FROM = "2026-03-01"
DEMO_DATE_TO = "2026-03-08"

REGISTRY_CSV = ROOT / "data" / "registry" / "meter_registry.csv"
SCHEDULE_CSV = ROOT / "data" / "registry" / "building_schedule.csv"
GENERATED_DIR = ROOT / "data" / "generated"
LAKE_DIR = ROOT / "lake"
CHECKPOINT_PATH = ROOT / "checkpoints" / "completed_batches.json"

WEEKDAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")

# Spark dayofweek is 1=Sunday .. 7=Saturday. Same labels as WEEKDAYS.
SPARK_DOW = (
    (1, "sun"),
    (2, "mon"),
    (3, "tue"),
    (4, "wed"),
    (5, "thu"),
    (6, "fri"),
    (7, "sat"),
)

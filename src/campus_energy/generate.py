"""Simulated campus meters. Seed 214, so the same file comes out every time."""

from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from campus_energy.config import (
    DEMO_DATE_FROM,
    DEMO_DATE_TO,
    DISPLAY_TIMEZONE,
    EXPECTED_INTERVALS_PER_DAY,
    GENERATED_DIR,
    INTERVAL_MINUTES,
    REGISTRY_CSV,
    SCHEDULE_CSV,
    SEED,
    WEEKDAYS,
)

EVENT_FIELDS = (
    "event_id",
    "meter_id",
    "interval_start",
    "received_at",
    "kwh",
    "revision",
)

BASE_KWH = {
    "library": 3.4,
    "teaching_lab": 6.8,
    "sports": 4.6,
}


def _parse_day(value: str) -> date:
    return date.fromisoformat(value)


def _load_registry(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def _load_schedule(path: Path) -> dict[tuple[str, str], tuple[str, str] | None]:
    table: dict[tuple[str, str], tuple[str, str] | None] = {}
    with path.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            open_local = (row.get("open_local") or "").strip()
            close_local = (row.get("close_local") or "").strip()
            if not open_local or not close_local:
                table[(row["building_id"], row["weekday"])] = None
            else:
                table[(row["building_id"], row["weekday"])] = (open_local, close_local)
    return table


def _fmt(moment: datetime) -> str:
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _draw_kwh(rng: random.Random, building_type: str, hour: int, is_open: bool, threshold: float) -> float:
    base = BASE_KWH[building_type]
    if not is_open:
        base *= 0.35
    elif 8 <= hour < 17:
        base *= 1.3
    value = max(0.05, base + rng.uniform(-0.45, 0.45))
    # A few intervals are pushed over the building threshold so the chart has a real spike.
    if is_open and rng.random() < 0.02:
        value = threshold + rng.uniform(0.4, 3.5)
    return round(value, 3)


def build_clean_events(
    registry: list[dict],
    schedule: dict[tuple[str, str], tuple[str, str] | None],
    date_from: date,
    date_to: date,
    rng: random.Random,
) -> list[dict]:
    zone = ZoneInfo(DISPLAY_TIMEZONE)
    events: list[dict] = []
    day = date_from
    while day <= date_to:
        weekday = WEEKDAYS[day.weekday()]
        for meter in registry:
            hours = schedule.get((meter["building_id"], weekday))
            threshold = float(meter["high_kwh_threshold"])
            local_midnight = datetime.combine(day, time(0, 0), tzinfo=zone)
            for slot in range(EXPECTED_INTERVALS_PER_DAY):
                local_ts = local_midnight + timedelta(minutes=INTERVAL_MINUTES * slot)
                hhmm = local_ts.strftime("%H:%M")
                is_open = hours is not None and hours[0] <= hhmm < hours[1]
                utc = local_ts.astimezone(timezone.utc)
                interval = _fmt(utc)
                received = _fmt(utc + timedelta(seconds=20))
                meter_id = meter["meter_id"]
                stamp = utc.strftime("%Y%m%dT%H%M%SZ")
                events.append(
                    {
                        "event_id": f"{meter_id}-{stamp}-r1",
                        "meter_id": meter_id,
                        "interval_start": interval,
                        "received_at": received,
                        "kwh": _draw_kwh(rng, meter["building_type"], local_ts.hour, is_open, threshold),
                        "revision": 1,
                        "_sort": received,
                    }
                )
        day += timedelta(days=1)
    return events


def inject_problems(events: list[dict], rng: random.Random) -> list[dict]:
    """Punch holes and replays into an otherwise tidy stream. Indexes don't overlap."""
    order = list(range(len(events)))
    rng.shuffle(order)

    def take(n: int) -> list[int]:
        chosen = order[:n]
        del order[:n]
        return chosen

    duplicates = take(12)
    late = take(10)
    corrections = take(8)
    negatives = take(4)
    unknown = take(3)
    unaligned = take(3)
    missing = take(2)
    conflicts = take(2)

    extra: list[dict] = []

    for index in duplicates:
        copy = dict(events[index])
        # Same payload as the original message. _sort only decides which batch it lands in.
        copy["_sort"] = _shift(events[index]["received_at"], hours=6)
        extra.append(copy)

    for index in late:
        events[index]["received_at"] = _shift(events[index]["interval_start"], hours=20)
        events[index]["_sort"] = events[index]["received_at"]

    for index in corrections:
        original = events[index]
        fixed = dict(original)
        fixed["revision"] = 2
        fixed["kwh"] = round(float(original["kwh"]) + 1.25, 3)
        fixed["event_id"] = original["event_id"].replace("-r1", "-r2")
        fixed["received_at"] = _shift(original["received_at"], hours=8)
        fixed["_sort"] = fixed["received_at"]
        extra.append(fixed)

    for index in negatives:
        events[index]["kwh"] = -1.0
        events[index]["event_id"] = events[index]["event_id"] + "-bad"

    for index in unknown:
        events[index]["meter_id"] = "m-unknown"
        events[index]["event_id"] = events[index]["event_id"] + "-unknown"

    for index in unaligned:
        events[index]["interval_start"] = _shift(events[index]["interval_start"], minutes=7)
        events[index]["event_id"] = events[index]["event_id"] + "-offgrid"

    for index in missing:
        events[index]["kwh"] = None
        events[index]["event_id"] = events[index]["event_id"] + "-missing"

    for index in conflicts:
        original = events[index]
        clash = dict(original)
        clash["event_id"] = original["event_id"] + "-clash"
        clash["kwh"] = round(float(original["kwh"]) + 3.0, 3)
        clash["received_at"] = _shift(original["received_at"], hours=3)
        clash["_sort"] = clash["received_at"]
        extra.append(clash)

    return events + extra


def _shift(stamp: str, hours: int = 0, minutes: int = 0) -> str:
    parsed = datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    return _fmt(parsed + timedelta(hours=hours, minutes=minutes))


def _dump(event: dict) -> str:
    payload = {}
    for key in EVENT_FIELDS:
        if key == "kwh" and event.get("kwh") is None:
            continue
        payload[key] = event[key]
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=True)


def write_stream(
    registry_csv: Path = REGISTRY_CSV,
    schedule_csv: Path = SCHEDULE_CSV,
    out_dir: Path = GENERATED_DIR,
    date_from: str = DEMO_DATE_FROM,
    date_to: str = DEMO_DATE_TO,
    seed: int = SEED,
    batch_size: int = 160,
) -> Path:
    rng = random.Random(seed)
    registry = _load_registry(registry_csv)
    schedule = _load_schedule(schedule_csv)
    clean = build_clean_events(registry, schedule, _parse_day(date_from), _parse_day(date_to), rng)
    events = inject_problems(clean, rng)
    events.sort(key=lambda item: (item["_sort"], item["event_id"]))

    batch_dir = out_dir / "batches"
    batch_dir.mkdir(parents=True, exist_ok=True)
    for old in batch_dir.glob("b-*.jsonl"):
        old.unlink()

    batch_names: list[str] = []
    for start in range(0, len(events), batch_size):
        chunk = events[start : start + batch_size]
        name = f"b-{start // batch_size + 1:03d}"
        batch_names.append(name)
        lines = [_dump(item) for item in chunk]
        (batch_dir / f"{name}.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

    manifest = {
        "seed": seed,
        "timezone": DISPLAY_TIMEZONE,
        "date_from": date_from,
        "date_to": date_to,
        "batch_size": batch_size,
        "events": len(events),
        "batches": batch_names,
        "registry_csv": str(registry_csv),
        "schedule_csv": str(schedule_csv),
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")

    excerpt = batch_dir / f"{batch_names[0]}.jsonl"
    sample = Path(__file__).resolve().parents[2] / "data" / "sample" / "demo_batch_excerpt.jsonl"
    sample.parent.mkdir(parents=True, exist_ok=True)
    head = excerpt.read_text(encoding="utf-8").splitlines()[:40]
    sample.write_text("\n".join(head) + "\n", encoding="utf-8")
    return out_dir


def main() -> None:
    out = write_stream()
    manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8"))
    print(
        f"wrote {manifest['events']} events in {len(manifest['batches'])} batches "
        f"under {out} (seed {manifest['seed']})"
    )


if __name__ == "__main__":
    main()

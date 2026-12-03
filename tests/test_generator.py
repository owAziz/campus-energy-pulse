import json
from pathlib import Path

from campus_energy.generate import write_stream


def _lines(folder: Path) -> list[str]:
    batches = sorted((folder / "batches").glob("*.jsonl"))
    lines: list[str] = []
    for path in batches:
        lines.extend(path.read_text(encoding="utf-8").splitlines())
    return lines


def test_same_seed_same_files(tmp_path):
    first = tmp_path / "one"
    second = tmp_path / "two"
    write_stream(out_dir=first)
    write_stream(out_dir=second)
    assert _lines(first) == _lines(second)


def test_stream_has_the_messy_cases(tmp_path):
    folder = tmp_path / "gen"
    write_stream(out_dir=folder)
    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    events = [json.loads(line) for line in _lines(folder)]
    assert manifest["events"] == len(events)
    assert len(events) > 3 * 7 * 96

    meters = {event["meter_id"] for event in events}
    assert {"m-lib", "m-lab", "m-gym", "m-unknown"} <= meters

    ids = [event["event_id"] for event in events]
    assert len(ids) > len(set(ids))
    assert any(event.get("kwh") is not None and event["kwh"] < 0 for event in events)
    assert any("kwh" not in event for event in events)
    assert any(event["revision"] == 2 for event in events)

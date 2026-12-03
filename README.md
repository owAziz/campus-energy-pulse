# Campus Energy Pulse

Abdulaziz · [owAziz](https://github.com/owAziz)

A small pipeline for a made-up university. Building ops wants to know which building used more electricity, when it happened, and whether the number is missing pieces. Readings show up every 15 minutes. The building list and the opening hours come from two other files.

This is the optional enrichment project for SDA-DSC-214. It is not part of the lab submission and it does not affect the course mark. No model is trained. The last table is only features someone could train on later.

## Run it from a fresh machine

You need Python 3.12 and JDK 17. `JAVA_HOME` has to be the JDK folder, not the `bin` folder inside it. Spark 3.5 does not start on the JDK 8 that was already on my machine.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
$env:PYTHONPATH = "src"
pytest -q
python -m campus_energy.generate
python -m campus_energy.pipeline
```

The first Spark run downloads the Delta Lake jar. On Windows it also downloads `winutils.exe` into `.hadoop` (left out of git), because Spark refuses to unpack that jar without it. Both need a network. Open `notebooks/campus_energy_pulse.ipynb` from the repo root after the packages are installed.

`data/generated/`, `lake/`, and `output/` are local run files and stay out of git. The checked-in sample is `data/sample/`.

## What the code does

1. `generate` writes JSONL batches from seed 214.
2. Bronze appends every line as it arrived, with the batch id and the source name.
3. Silver rejects a bad line into quarantine, ignores a repeated `event_id`, logs a same-revision conflict, and keeps the highest valid revision per meter and interval.
4. Gold writes one row per building and local day.
5. Features are rebuilt from revision history. A revision is visible only if its receive time is already at or before `prediction_at`.

A batch id is appended to `checkpoints/completed_batches.json` only after those tables and the batch report are saved. Running the pipeline again skips finished batches.

## Decisions

- Stored timestamps are UTC. The daily date, the chart, and the opening hours use `Asia/Riyadh`.
- A closed day is a schedule row with both times blank. Friday is closed for the library and the lab. The gym is open every day. The meter is still expected 96 times, because coverage is about missing readings, not about whether the doors were open.
- The schedule is only the operating-hours flag. Coverage is accepted intervals divided by 96, never by the number of messages.
- `available_at` is the `received_at` of the first accepted copy of that revision. The clock on the laptop is not used, so a rerun another day matches.
- Silver is an incremental merge. The daily table and the features are rebuilt from silver for the whole window after each batch. With three buildings and eight days that is cheap, and a late correction cannot leave a stale day behind.
- The next-hour kWh is in `energy_targets`. The feature job does not read it.
- The worked example in the brief (10, then 12, a duplicate, −4, a correction to 16, a late 24) lives in `data/sample/reference` and is what `pytest` checks. 50 kWh and 75% are for that four-interval window. The daily row for the same readings uses 96 expected intervals, so its coverage is 3/96, and the total is still 50.

## Trace and the chart

`docs/architecture.md` is the path from the files to the tables. `docs/data-dictionary.md` is the fields and the units. `docs/evidence/` is output from an actual run, not numbers typed in from the brief. The run that wrote those files is commit `9f251de611c70880085bbdff4ab14e9730fbc0fd`. `reference-trace.txt` follows the b1 total on 2026-03-02 back to the silver rows and the bronze batches. The chart is two buildings on the noisiest day in the demo; gaps in the line are missing readings, not zeros.

## The part that took the longest

A correction has to change the current reading and the daily total, and it must not change a feature row whose prediction time is earlier than the correction's receive time. I kept every revision with the time it first arrived, and the feature join drops anything newer than `prediction_at`. `tests/test_leakage.py` rebuilds the 09:00 row after 12 kWh has been replaced by 16. The row stays on 12. The current table shows 16.

## Out of scope

Kafka, a forecast, dbt, and deploying anything. The stream is JSONL files.

## Requirements

`requirements.md` is the checklist I built against. `BUILD.md` is the order the pieces went in.

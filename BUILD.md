# Build order

How the pipeline is assembled. `requirements.md` is the checklist. This file is the order to build it in so later stages are not sitting on untested readings.

## Decisions locked before coding

- Display timezone is `Asia/Riyadh`. Stored timestamps are UTC. Spark's session timezone is UTC so a timestamp is not quietly shifted by the laptop's zone.
- A closed day is a schedule row with `open_local` and `close_local` blank. The building is shut; the meter is still expected to report 96 intervals.
- Operating hours are an attribute of a timestamp (`open <= local time < close` on that weekday). They are not used as the coverage denominator.
- `available_at` for a revision is the earliest `received_at` we accepted. The wall clock of the laptop is not used, so a rerun on another day matches.
- The worked example (10, 12, −4, correction to 16, late 24) is a fixed JSONL sample under `data/sample/reference`. The generated week is a different, larger file.
- Spark on this Windows machine kills the Python worker as soon as a job ships a Python collection. Reads, SQL, and Delta stay in the JVM, which is where the medallion writes belong anyway.
- The JVM is pinned to `en-US`. An Arabic locale writes Delta commit files as `٠٠٠....json`, and the next read cannot find version 0.
- Gold and the feature table are rebuilt from silver for the whole study window after each batch. Silver itself is an incremental merge. Three buildings and about a week of data make the rebuild cheap, and a correction cannot leave a stale day behind.
- A finished batch id is written only after bronze, silver, gold, features, and the batch report are saved. Replaying that id is a no-op.
- Next-hour kWh lives in `energy_targets`. `energy_features` never reads it.

## Layout

```
campus_energy_pulse.ipynb   run the pipeline and draw the chart
outputs/                      files from a real run
src/campus_energy/            pipeline code
data/registry/                demo registry and schedule (small, committed)
data/sample/reference         the worked example, hand written
data/generated/               full stream, not committed
tests/                        the acceptance cases
```

## Steps

1. Registry, schedule, and the generator. Fixed seed. Inject duplicates, late events, a higher revision, a negative kWh, an unknown meter, an off-grid timestamp, a missing kWh, and a same-revision conflict. Check the generator with a plain Python test before Spark is involved.
2. Spark session with Delta. Bronze appends the raw JSONL line, the batch id, and the source. Checkpoint file lists finished batch ids.
3. Silver. Parse, drop redelivered event ids, quarantine with one reason, log conflicts, merge the current row, append revision history.
4. Gold daily table from the current silver rows plus a spine of building-days, so a silent day is not dropped.
5. Features from revision history with the availability cutoff. Targets in a second write.
6. Batch report and a trace from one daily total back to bronze.
7. Acceptance tests against the reference sample, then a demo run that writes the files under `outputs/`.
8. Notebook and README last, once the commands are real.

## Checks to run

```
pytest -q
python -m campus_energy.generate
python -m campus_energy.pipeline
```

The reference window must land on 50 kWh, 75% of 4 intervals, 1 spike, 1 quarantine. Replay and resume must match a clean run. The feature row at 2026-03-02 09:00 UTC must still show 12 kWh for the 08:15 interval after that reading has been corrected to 16.

## Not in this build

No Kafka consumer, no model, no dbt project. Those are the optional extensions and they stay optional.

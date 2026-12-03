# Notes from building it

`requirements.md` is the checklist. This file is the order I actually went in, and the choices I do not want to redo by accident.

- Display timezone is `Asia/Riyadh`. Stored timestamps are UTC. The Spark session is UTC as well. If it is not, printing a timestamp on this laptop shifts it by three hours and the tests stop matching.
- A closed day is a blank `open_local` and `close_local`. The building is shut. The meter is still expected 96 times.
- Operating hours are only `open <= local time < close` on that weekday. They are not the coverage denominator.
- `available_at` is the `received_at` of the first copy I accepted. I do not use the clock on the laptop, or a rerun next week would disagree with this one.
- The 10, 12, −4, correction to 16, late 24 example is hand-written JSONL in `data/sample/reference`. The seed-214 week is a different, bigger file.
- On this PC, Spark kills the Python worker as soon as a job is handed a Python list. `createDataFrame` died every time. Reads, SQL, and Delta stay in the JVM.
- The JVM is pinned to `en-US`. An Arabic locale writes the Delta log as `٠٠٠....json`. The next read looks for `000....json` and says the table is missing.
- The daily table and the features are rebuilt from silver after each batch. Silver itself is a merge. Three buildings and eight days is small enough, and a late correction cannot leave an old day behind.
- The checkpoint is written last, after bronze, silver, gold, features, and the report. Replaying a finished id does nothing.
- Next-hour kWh is `energy_targets`. The feature job does not read it.

## Layout

```
campus_energy_pulse.ipynb   run from the top
outputs/                    chart and the sample tables from the run
src/campus_energy/          the jobs
data/registry/              the three buildings
data/sample/reference       the worked example
data/generated/             full stream, not in git
tests/                      pytest
```

## Order

1. Registry, schedule, generator. Seed 214. Duplicates, late rows, a higher revision, a negative kWh, an unknown meter, a timestamp off the 15-minute grid, a missing kWh, and a same-revision clash. The generator test does not need Spark.
2. Spark plus Delta. Bronze appends the raw line, the batch id, and the source name.
3. Silver. Quarantine with one reason, skip a repeated event id, log a conflict, keep history, keep the highest revision on the current row.
4. Daily table. A building-day with no readings is still a row, with a null total.
5. Features from history, using only revisions that had arrived. Targets written beside them.
6. Batch report, and one daily total traced back to bronze.
7. pytest on the reference sample, then one demo run into `outputs/`.
8. Notebook and README after the commands were real.

```
pytest -q
python -m campus_energy.generate
python -m campus_energy.pipeline
```

The four-interval window has to land on 50 kWh, 75%, 1 spike, 1 quarantine. Replay and resume have to match a straight run. The feature at 2026-03-02 09:00 UTC still shows 12 kWh on the 08:15 interval after that reading is corrected to 16.

No Kafka consumer, no model, no dbt. Those were the optional extras.

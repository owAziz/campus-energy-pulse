# Campus Energy Pulse — requirements

Optional enrichment project for SDA-DSC-214. It is not part of the course grade and it does not go in the lab repo.

The building operations team at a fictional university wants three things from 15-minute electricity readings: where consumption went up, when it happened, and whether the number can be trusted. Meter events, the meter registry, and building schedules arrive as separate files. The job is a reliable pipeline. No model is trained.

## Sources

Generate the stream in Python with a fixed seed. Do not use real campus data, and do not use anything that needs a key or a paid account.

Minimum size: 3 buildings, 1 meter each, at least 7 days, one reading per 15 minutes. Each reading is the energy used during that interval, in kWh, not a cumulative meter total.

Keep a small hand-checked sample separate from the larger generated stream. The sample follows the four-interval example in the brief (threshold 20 kWh).

| Source | Fields | Role |
| --- | --- | --- |
| `meter_events.jsonl` | `event_id`, `meter_id`, `interval_start`, `received_at`, `kwh`, `revision` | Raw readings and later corrections |
| `meter_registry.csv` | `meter_id`, `building_id`, `building_type`, `high_kwh_threshold` | Which building a meter belongs to, and the spike threshold |
| `building_schedule.csv` | `building_id`, `weekday`, `open_local`, `close_local` | Operating hours. A closed day has both times blank |

Store and compare times in UTC. Daily indicators and the schedule use `Asia/Riyadh`.

## Bronze

- Load the registry and the schedule as batch files. Load meter events in small batches.
- Keep every message as it arrived, including duplicates and bad values.
- Record `batch_id`, the event's receive time, and a source name.
- The stream is JSONL on disk (not Kafka).
- A batch is finished only after its outputs are saved. The checkpoint is the list of finished batch ids. A later run skips those ids.

## Silver

Business key: `meter_id` + `interval_start`. Use PySpark and Delta Lake.

Reject a message, with a specific reason and the `batch_id`, when:

- a required field is missing
- the meter is not in the registry
- `kwh` is negative
- `interval_start` is not on a 15-minute boundary

A negative or missing reading is never stored as zero.

Other rules:

- The same `event_id` again is a redelivery. Keep it in bronze, do not process it again.
- Same key, same revision, different `kwh`: log a conflict. Do not replace the accepted value.
- The current table keeps the highest valid revision for each key. An older revision never overwrites it.
- Merge incrementally. Keep every accepted revision, with the time it first became available (`received_at` of the first copy we accepted). That history is what "as of this moment" is rebuilt from.
- A late reading is applied to the interval it belongs to, not to the day it showed up. The affected building-day is recomputed.
- Show the correction with two Delta versions of the current table.

## Gold

`building_energy_daily`: one row per building and local date.

| Column | Meaning |
| --- | --- |
| Total kWh | Sum of known valid readings. Null when the day has no accepted readings. Zero only when accepted readings sum to zero |
| Spike intervals | Readings strictly above that building's threshold |
| Expected intervals | 96. The meter is expected all day, including closed days. The schedule is not the metering schedule |
| Accepted intervals | Distinct valid intervals |
| Coverage | Accepted ÷ expected, as a percent. Never divided by the number of messages |

When coverage is under 100%, mark the total as partial. A day with no readings is not shown as a zero-consumption day.

## Features

`energy_features`, keyed by `meter_id` + `prediction_at`. At least:

- kWh of the last interval that had already ended and was already available
- average of the readings available in the previous four intervals
- how many of those four were present, and a flag when the window is short
- whether `prediction_at` falls inside the published operating hours

Only revisions with `available_at <= prediction_at` are visible. Recomputing an old `prediction_at` after a late reading or a correction must return the same feature row.

The next-hour kWh is a label in a separate table, `energy_targets`. It is not an input to the features.

## Quality

Each batch writes a short report: messages received, duplicates, rejected, new readings, corrected readings, late readings, conflicts, and the `batch_id`. A message is not a unique reading. Those counters are not a partition; a correction can also be late.

Trace one daily total back to the silver readings and to the bronze batch that delivered each of them.

Include a diagram from the files to the outputs, and one chart that compares two buildings or shows a spike, with a note on what a missing reading does to the picture.

## Acceptance checks

| Case | What must be true |
| --- | --- |
| Replay a finished batch | No new logical readings. Totals and spike counts stay the same |
| Resume | Stop after a finished batch, continue from the checkpoint. Same result as a straight run |
| Correct a reading | That key and its building-day change. Another building does not. An older revision does not restore the old value |
| Late arrival | Coverage moves on the interval's own day, not on the receive day when those differ |
| Invalid record | Quarantine, with a reason. Out of the total and out of coverage |
| No future leakage | Same `prediction_at` after a late correction: same feature row |
| Worked window | Two readings, 10 and 12 kWh, give 22 kWh and 50% of a 4-interval window. Resending the 10 does nothing. −4 is quarantined. Correcting 12 to 16 replaces 12. A late 24 kWh on the fourth interval finishes at 50 kWh, 75% coverage, 1 spike, 1 quarantined record |

Daily coverage still uses the 96 intervals of the local day. The 50% / 75% figures belong to the four-interval window only.

## Done when

Someone else can run it from a fresh environment, see where a number came from, see an error, a correction, and a rerun, and check that the feature table does not use later information.

## Out of scope

Kafka, a schema-evolution exercise, a forecast model, dbt, cloud deployment, and anything inside the course lab repository.

# Checklist

Optional enrichment for SDA-DSC-214. Not graded, and it does not go in the lab repo.

Fictional university. Ops wants to know which building used more electricity, when, and whether the total is missing pieces. The meters, the building list, and the opening hours are three different files. The job is the pipeline. I am not training anything.

## Files

Python generator, fixed seed, no real campus data and no API key.

At least 3 buildings, 1 meter each, 7 days, one kWh per 15 minutes. The value is the energy in that interval, not a running meter total.

A small hand-written sample stays separate from the generated week. That sample is the four-interval example (threshold 20 kWh).

| File | Fields |
| --- | --- |
| `meter_events.jsonl` | `event_id`, `meter_id`, `interval_start`, `received_at`, `kwh`, `revision` |
| `meter_registry.csv` | `meter_id`, `building_id`, `building_type`, `high_kwh_threshold` |
| `building_schedule.csv` | `building_id`, `weekday`, `open_local`, `close_local` |

Blank open and close means the building is closed that day. Compare times in UTC. Show the day and the schedule in `Asia/Riyadh`.

## Bronze

Load the registry and the schedule once. Load meter events in small batches, and keep every line as it arrived, duplicates and bad values included. Each line gets a `batch_id`, the receive time, and a source name. JSONL on disk, not Kafka.

A batch is finished only after its outputs are saved. The checkpoint is the list of finished batch ids. The next run skips them.

## Silver

PySpark and Delta. The key is `meter_id` + `interval_start`.

Quarantine, with a reason and the batch id, when a required field is missing, the meter is unknown, kWh is negative, or the timestamp is not on a 15-minute boundary. Do not store a bad reading as zero.

A repeated `event_id` stays in bronze and is not processed again. Same key, same revision, different kWh is a conflict and does not replace the value already kept. The current row is the highest valid revision. An older revision never wins.

Keep every accepted revision, with the `received_at` of the first copy that was accepted. That is what "as of this time" is rebuilt from. A late reading belongs to its own interval, and that building-day is recomputed. Two Delta versions of the current table should show a correction.

## Daily table

`building_energy_daily`, one row per building and local date.

Total kWh is the sum of valid readings. Null if none arrived. Zero only if the accepted readings really sum to zero. A spike is strictly above that building's threshold. Expected intervals are 96, including closed days. Accepted intervals are distinct valid intervals. Coverage is accepted / 96, never divided by the message count. Under 100% the total is partial. No readings is not the same as zero consumption.

## Features

`energy_features`, key `meter_id` + `prediction_at`.

- kWh of the last interval that had already ended and was already available
- average of however many of the previous four intervals were available
- how many of the four were present, and a flag when that is short
- whether `prediction_at` is inside the published opening hours

Only revisions with `available_at` at or before `prediction_at`. Rebuilding an old `prediction_at` after a late row or a correction has to return the same feature row.

Next-hour kWh is `energy_targets`. It is a label. The feature code does not read it.

## Report

Per batch: received, duplicates, rejected, new, corrected, late, conflicts, batch id. A message is not a unique reading. A correction can also be late, so the counters are not slices of one total.

One daily number has to be traceable to the silver rows and to the bronze batch for each of them. One chart of two buildings, or of a spike, with a note that a missing reading is a gap and not a zero.

## What pytest has to show

- Replaying a finished batch does not change readings, totals, or spikes.
- Stopping after a finished batch and continuing matches a straight run.
- A correction changes that key and its building-day. Another building stays put. An older revision does not restore the old value.
- A late arrival changes coverage on the interval's own day, not on the day it arrived when those differ.
- An invalid row is quarantined with a reason and is in neither the total nor the coverage.
- The same `prediction_at`, after a late correction, still has the same feature row.
- Window: 10 and 12 kWh give 22 kWh and 50% of 4 intervals. Resending the 10 does nothing. −4 is quarantined. Correcting 12 to 16 replaces 12. A late 24 kWh on the fourth interval ends at 50 kWh, 75%, 1 spike, 1 quarantined row.

The 50% and 75% figures are that four-interval window. The daily row still uses 96.

Done when someone else can rerun it, see where a number came from, see a bad row, a correction, and a rerun, and check that the features do not use later information.

Kafka, a schema change, a forecast, dbt, and deploying it are out of scope.

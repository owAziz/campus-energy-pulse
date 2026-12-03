# Fields, keys, units

Times in the lake are UTC. `local_date`, opening hours, and the chart use `Asia/Riyadh` (UTC+3, no daylight saving).

A message is one JSONL line. A reading is one accepted revision of `meter_id` + `interval_start`. Replaying a message does not create another reading.

## meter_events.jsonl

| Field | Unit | Notes |
| --- | --- | --- |
| event_id | text | Identity of the message. A second copy is a redelivery |
| meter_id | text | Must exist in the registry |
| interval_start | UTC timestamp | Start of the 15-minute window. Seconds must be 0 and minutes must be 0, 15, 30, or 45 |
| received_at | UTC timestamp | When the message was available to the pipeline. This becomes `available_at` the first time that revision is accepted |
| kwh | kWh | Energy during the interval, not a cumulative meter total. Negative is rejected, not stored as zero |
| revision | integer, from 1 | Higher revision replaces the current value. An older one does not. The same revision with a different kWh is a conflict |

## meter_registry.csv

| Field | Unit | Notes |
| --- | --- | --- |
| meter_id | text | One meter per building in this project |
| building_id | text | |
| building_type | text | library, teaching_lab, sports in the demo |
| high_kwh_threshold | kWh per interval | A spike is `kwh > threshold`. Equal is not a spike |

## building_schedule.csv

| Field | Unit | Notes |
| --- | --- | --- |
| building_id | text | |
| weekday | mon … sun | Monday is `mon`, matching Python `date.weekday()` |
| open_local | HH:MM | Blank together with `close_local` means the building is closed that day |
| close_local | HH:MM | Exclusive. 08:00–18:00 does not include 18:00 |

The schedule does not decide how many intervals are expected. Meters are expected 96 times a local day, including closed days. The schedule is only the operating-hours flag on the feature table.

## Silver

Business key of the current table: `meter_id` + `interval_start`.

History key: `meter_id` + `interval_start` + `revision`.

| Table | What a row is |
| --- | --- |
| readings_current | The winning revision for a key |
| revision_history | Every accepted revision, with the `available_at` of the first copy |
| quarantine | A rejected message and one reason: `missing_required_field`, `invalid_revision`, `unaligned_interval`, `unknown_meter`, `negative_kwh` |
| conflicts | Same key, same revision, different kWh. `kept_kwh` is the value that stayed |

## building_energy_daily

One row per building and local date.

| Field | Unit | Notes |
| --- | --- | --- |
| total_kwh | kWh | Sum of accepted readings. Null when none arrived. 0 only when accepted readings sum to 0 |
| spike_intervals | count | Intervals with kWh strictly above the building threshold |
| expected_intervals | count | 96 |
| accepted_intervals | count | Distinct valid intervals, not messages |
| coverage_pct | percent | accepted ÷ expected × 100 |
| total_is_partial | boolean | True when coverage is under 100, including a day with no readings |
| reading_status | text | `no_readings`, `partial`, or `complete` |

## energy_features

Key: `meter_id` + `prediction_at` (UTC).

A revision is visible only when `available_at <= prediction_at` and the interval has ended.

| Field | Unit | Notes |
| --- | --- | --- |
| last_interval_kwh | kWh | Latest ended interval that was already available |
| avg_4_intervals | kWh | Mean of whichever of the previous four intervals were available. Not filled with zero |
| readings_in_window | count | 0 to 4 |
| window_incomplete | boolean | True when the count is under 4 |
| is_operating_hours | boolean | Local time of `prediction_at` is inside that building's hours |

## energy_targets

Separate on purpose. `target_next_hour_kwh` is the sum of the four intervals that start at `prediction_at`. It is a label. The feature code does not read this table.

## Batch report

`events_received` counts messages. The other counters are not a split of that total: a correction can also be late, and a repeated event id is a duplicate rather than a new reading.

| Field | Counts |
| --- | --- |
| duplicate_events | Messages whose `event_id` was already seen, in an earlier batch or earlier in this file |
| rejected | Messages sent to quarantine |
| new_readings | Keys that were not in the current table before this batch |
| corrected_readings | Keys whose current revision went up |
| late_readings | Revisions written for the first time whose `received_at` is after the interval ended |
| conflicts | Messages logged as same-revision disagreements |

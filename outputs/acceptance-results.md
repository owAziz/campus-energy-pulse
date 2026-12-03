# Run notes

pytest on 3 Dec 2026: 10 passed, 37 min 46 sec. Same command as the README. Spark on this laptop is slow, and it gets worse if the machine sleeps halfway through.

The worked example is `reference-batch-report.csv`, `reference-daily.csv`, and `reference-trace.txt`.

- b1 on 2026-03-02 is 50.0 kWh, 3 of 96 intervals, one spike, status partial. Daily coverage is 3.125%. The 75% number is only the four-interval window in the tests.
- 2026-03-03 for b1 is empty, total left blank. The late 24 kWh stayed on 2 March.
- Batch 02 is the resend: 1 message, 1 duplicate, totals unchanged. The −4 kWh line is the only quarantine row.
- Delta version 0 of the 08:15 UTC slot is 12 kWh. Version 1 is 16. The older revision after that did not put 12 back.
- The feature taken at 09:00 UTC still has last kWh 12, average 11, and 2 readings in the window. Current silver for that slot is 16. The csv prints `prediction_at` as 12:00 because the laptop clock is Asia/Riyadh.

`demo-trace.txt` is one building-day from the seed-214 run, walked back to the bronze batches. The chart is `two-buildings.png`.

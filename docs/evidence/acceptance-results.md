# What the run actually did

`pytest` on 3 Dec 2026: 10 passed, 37 min 46 sec. Same command as the README.

The worked example is in `reference-batch-report.csv`, `reference-daily.csv`, and `reference-trace.txt`.

- b1 on 2026-03-02 is 50.0 kWh, 3 accepted intervals out of 96, one spike, status partial. Coverage on the daily row is 3.125%, not 75%. 75% is only the four-interval window the tests check.
- 2026-03-03 for b1 has no readings and a blank total. The late 24 kWh stayed on 2 March.
- Resending the first event did not add a reading (batch 02: 1 duplicate). The −4 kWh line is the one quarantine row.
- Delta version 0 of the 08:15 UTC interval is 12 kWh. Version 1 is 16 kWh. The old revision after that did not put 12 back.
- The feature row taken at 09:00 UTC still has last kWh 12 and a four-interval average of 11, with 2 readings in the window. The current silver row for that interval is 16. The sample prints `prediction_at` as 12:00 because this laptop's clock is Asia/Riyadh.

`demo-trace.txt` is one building-day from the seed-214 run, followed back to the bronze batches. The chart is `two-buildings.png`.

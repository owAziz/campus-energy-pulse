# Campus Energy Pulse

Abdulaziz · [owAziz](https://github.com/owAziz)

SDA-DSC-214 enrichment. Separate from the lab repo, and it does not change the course mark.

Made-up campus meters. Three buildings, one meter each, kWh every 15 minutes for eight days. I wanted a daily total that still makes sense when a reading shows up late or gets corrected. No model. The last table is just features, in case someone trains on them later.

## Run

Python 3.12 and JDK 17. `JAVA_HOME` is the JDK folder, not the `bin` folder inside it. Spark 3.5 would not start on the JDK 8 that was already installed.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
$env:PYTHONPATH = "src"
pytest -q
python -m campus_energy.generate
python -m campus_energy.pipeline
```

The first Spark run downloads the Delta jar. On Windows it also downloads `winutils.exe` into `.hadoop` (not committed). Both need a network. After that, open `campus_energy_pulse.ipynb` and run the cells from the top.

`data/generated/`, `lake/`, and `output/` are local. The small file pytest uses is `data/sample/`.

## What I kept

Times in the lake are UTC. The day, the chart, and the opening hours are `Asia/Riyadh`.

Coverage is accepted intervals divided by 96, not by how many messages arrived. A closed day is a schedule row with both times blank. Friday is closed for the library and the lab. The gym is open every day. The meter is still expected 96 times, because a closed building can still have a missing reading. The schedule is only the open/closed flag on the features.

Bronze keeps every line, including the bad ones. Silver puts a bad line in quarantine, skips an `event_id` it has already seen, and will not overwrite a reading when the same revision comes back with a different kWh. The highest revision wins. An older one does not put the old kWh back.

The batch id goes into `checkpoints/completed_batches.json` only after the tables and the batch report are saved. Running it again skips those ids.

Features are rebuilt from the revision history. A revision counts only if it had already arrived by `prediction_at`. The next hour sits in `energy_targets`, and the feature code does not read that table. `tests/test_leakage.py` is the check I cared about: at 09:00 UTC the row still says 12 kWh after that interval has been corrected to 16.

The worked example (10, then 12, a resend, −4, a correction to 16, a late 24) is `data/sample/reference`. pytest checks 50 kWh and 75% on that four-interval window. The daily row for the same readings is still 50 kWh, but coverage is 3/96, because a full day expects 96 slots.

## Where a number came from

`architecture.md` is the diagram. `data-dictionary.md` is the fields. `outputs/` is from a real run, commit `9f251de611c70880085bbdff4ab14e9730fbc0fd`. `outputs/reference-trace.txt` walks the b1 total on 2026-03-02 back to the bronze batches. `outputs/two-buildings.png` is two buildings on the noisiest day. Breaks in the line are missing readings.

`requirements.md` is the checklist. `BUILD.md` is the order it actually got built, plus the Windows problems.

Kafka, a forecast, and dbt are out. The stream is JSONL files.

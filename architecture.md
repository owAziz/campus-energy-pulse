# How the data moves

```mermaid
flowchart LR
  subgraph sources [Files]
    events[meter events JSONL]
    registry[meter registry]
    schedule[building schedule]
  end

  events --> bronze[Bronze: raw line, batch id, source]
  registry --> silver
  bronze --> silver[Silver: current reading, revision history, quarantine, conflicts]
  schedule --> features
  silver --> daily[Gold: building_energy_daily]
  silver --> features[Features as of prediction time]
  silver --> targets[Next-hour label, separate table]
  bronze --> report[Batch report]
  silver --> report
  daily --> trace[One total traced back to a batch]
```

Bronze keeps the message. Silver decides if it becomes a reading. The daily table and the features are rebuilt from silver for the dates in the run, so a correction does not leave yesterday's total sitting there.

The checkpoint is a list of batch ids. It is written after that batch's tables and the report are on disk. The next run skips those ids.

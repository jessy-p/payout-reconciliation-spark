# Solution

## Approach

The pipeline follows the medallion layout that Databricks recommends, where each layer is a Delta
table built from the one before it.

- Bronze holds the raw events as they were delivered.
- Silver holds the events cleaned up so that each one appears exactly once.
- Gold calculates what every merchant should have been paid on each day.
- Reconciliation step compares that with the processor's settlement reports and gives a reason for
  every difference it finds.

The logic lives in plain functions that take and return DataFrames, so the same code runs in pytest
locally, in GitHub Actions, and in a Databricks notebook.

## Bronze

Bronze is the raw data exactly as it was delivered, including the duplicates. The only changes are
that the columns are read with an explicit schema, so timestamps and amounts get their proper types,
and each row records the file it came from. This layer is kept untouched on purpose, so that if a
bug turns up in the cleaning logic later, silver can be rebuilt from bronze without asking for the
files again.

## Validation and quarantine

Before silver, every event is checked and bad ones are moved to a `quarantine_events` table with a
`quarantine_reason`, while everything else carries on. Blocking all 50 merchants' payouts because one
record is broken would be the worse outcome, so the approach is quarantine and continue. There are
two checks. The first is that every required field is present. With an explicit schema Spark doesn't
throw on bad input, it sets the field it can't parse to null, so a single null check catches bad
timestamps, non-numeric amounts, missing fields and broken JSON lines. The second is that the
merchant exists in `merchants.csv`, which catches rows that are well formed but can't be priced.
Quarantined events never reach silver, so once the data or the merchant config is fixed, the next run
picks them up from bronze and the MERGE inserts them without any manual replay.

## Silver

Silver is the cleaned version of bronze, with one row per event and a payout date added from the
event time. Because the feed delivers events at least once, duplicates have to be handled in two
places. Within a single batch, a window function partitioned by `event_id` and ordered by
`delivered_at` keeps only the first delivery of each event. Across batches and reruns, a Delta MERGE
on `event_id` inserts only the events that aren't already in silver and leaves existing rows alone.
Either one on its own isn't enough. With only the window function, a rerun or a redelivery in a
later batch would be counted a second time, and with only the MERGE, two copies of a new event in
the same batch would both be inserted.

The earliest delivery is kept because an event is an immutable fact, and a redelivery is just the
same event sent again. Keeping the first one is stable across reruns and fits with a MERGE that only
inserts. If the feed sent updated versions of a record instead, for example a status change under
the same ID, the latest copy should win, by ordering on `delivered_at` descending and adding a
`whenMatchedUpdate` to the MERGE.

This also makes the pipeline idempotent, so a retry or a manual rerun can never pay a merchant
twice. The `event_id` works as an idempotency key and the MERGE enforces it. Two tests check this by
running the MERGE twice and confirming the row count doesn't change: `test_merge_is_idempotent` on a
small example and `test_silver_on_full_data_has_each_event_once` on the full dataset.

## Gold: expected payouts

Gold joins silver to the merchants' fee settings and adds up gross, refunds, fees and net payout
per merchant per day. The fee is calculated in integer cents as `(amount × fee_bps + 5000) div
10000 + fixed_fee`.

The merchants table is tiny, so it is broadcast: Spark copies it to every worker and joins locally,
and the large events table never has to be shuffled for the join. That stops being a good idea once
the table is too big to fit comfortably in each worker's memory, at which point Spark falls back to
a sort-merge join that shuffles both sides. The query plan for gold shows the `BroadcastHashJoin`
and only two shuffles, one for the dedup window on `event_id` and one for the `groupBy` on merchant
and day. Because unknown merchants are already quarantined, gold can use a plain inner join.

## Reconciliation

Reconciliation is written in Spark SQL, because it reads naturally as a join plus a `CASE`, and
because it's the step analysts and QA are most likely to want to read and check. PySpark and Spark
SQL compile to the same plan, so the choice is about readability, not speed. Expected and reported
payouts are joined with a `FULL OUTER JOIN` on payout date and merchant, so that rows existing on
only one side are kept. Those are the `missing_in_report` and `unexpected_in_report` cases, which an
inner join would silently drop. Rows on both sides are `matched` if every amount agrees and
`amount_mismatch` otherwise. The variance is `reported − expected`, so a positive number means the
merchant was overpaid. A `mismatched_fields` column lists which components differ, which is what
actually explains each difference: a fee rounding error shows up as `fees`, a missed refund as
`refunds`.

## Running on Databricks

The notebook `notebooks/run_pipeline.py` runs the same functions on Databricks Free Edition
(serverless). The repo is added to the workspace as a Git folder, and the notebook creates the
`workspace.payouts` schema and the `landing` Volume, copies the sample files into the Volume, and
writes these Delta tables:

| Layer | Table | Rows |
|---|---|---|
| Bronze | `bronze_events` | 3,154 |
| Bronze | `bronze_merchants` | 50 |
| Bronze | `bronze_settlement_reports` | 349 |
| | `quarantine_events` | 0 |
| Silver | `silver_events` | 3,021 |
| Gold | `gold_expected_payouts` | 350 |
| Gold | `gold_reconciliation` | 350 |

Only silver is written with MERGE, because it's the only table that accumulates across runs. The
others are overwritten on every run, which is also idempotent since the same input always produces
the same table. Running the notebook a second time leaves every count unchanged, and
`DESCRIBE HISTORY silver_events` shows the second MERGE inserting 0 rows.

## Results

All three planted discrepancies are found with the correct reason, and nothing else is flagged.

| Payout date | Merchant | Expected | Reported | Variance | Reason | Fields that differ |
|---|---|---|---|---|---|---|
| 2026-12-02 | M044 | 96,797 | — | −96,797 | `missing_in_report` | |
| 2026-12-07 | M022 | 62,396 | 62,399 | +3 | `amount_mismatch` | fees, net_payout |
| 2026-12-07 | M031 | 171,166 | 183,204 | +12,038 | `amount_mismatch` | refunds, net_payout |

The other 347 merchant-days are `matched`. The result is the same locally, in GitHub Actions and on
Databricks, and `test_pipeline_finds_exactly_the_planted_discrepancies` checks it against
`data/answer_key.json` on every push.

## Limitations and next steps

- **Full reload every run.** Bronze re-reads every file each time. At scale, Auto Loader would pick
  up only new files, and gold would recompute only the days touched by late events instead of
  everything.
- **Only structural validation.** Well-formed but wrong data still gets through, for example an
  `event_type` with a typo or a negative amount. The next step is value rules, which on Databricks
  could be expectations in Lakeflow Declarative Pipelines, plus cross-row checks such as a refund
  larger than its charge or a refund for an unknown charge.
- **Rounding assumes positive amounts.** The integer half-up trick rounds negative values the wrong
  way. Amounts are always positive here, since refunds are positive amounts with their own event
  type.
- **Single currency.** The fee formula works in any currency's minor units, but fixed fees would
  need to be set per currency, and payouts would need to be grouped by currency, with FX as a
  separate step.
- **No carry-forward or disputes.** A negative net is reported as negative rather than carried to
  the next day, and disputes are out of scope.
- **Azure.** On Azure, the Volume would be ADLS Gen2 storage, file arrival and scheduling would
  come from Data Factory or Databricks Workflows, and the gold tables could be published to Azure
  SQL for reporting.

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

## Reconciliation

## Running on Databricks

## Results

## Limitations and next steps

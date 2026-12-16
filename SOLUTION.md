# Solution

## Approach

## Bronze and silver: deduplication and idempotency

Bronze is the raw data exactly as delivered, duplicates included, with only types and the source
file added. Silver is the cleaned version: one row per event, with its payout date.

Duplicates are handled in two places. Within a batch, a window function partitioned by `event_id`
and ordered by `delivered_at` keeps only the first delivery. Across batches and reruns, a Delta
MERGE on `event_id` inserts only events not already in silver and never changes existing rows.
With only the window function, a rerun or a later redelivery would be counted twice; with only
MERGE, two copies in the same batch would both be inserted.

I keep the earliest delivery because events are immutable facts: a redelivery is the same event
sent again, so first-wins is stable across reruns and matches the insert-only MERGE. If the feed
carried updated versions of a record, such as a status change under the same ID, I'd keep the
latest instead, ordering by `delivered_at` descending and adding a `whenMatchedUpdate` to the MERGE.

The pipeline is idempotent: running it again on the same input gives the same result, so retries
and manual reruns can't double count a payout. `event_id` acts as the idempotency key, and the
MERGE enforces it. `test_merge_is_idempotent` and `test_silver_on_full_data_has_each_event_once`
run the MERGE twice and check the row count doesn't change.

## Gold: expected payouts

## Reconciliation

## Running on Databricks

## Results

## Limitations and next steps

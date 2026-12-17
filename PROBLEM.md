# Learning Task: Daily merchant payout reconciliation

A payment processor collects card payments for 50 merchants and pays each merchant once a day.
Every day it also sends a **settlement report** saying what it paid each merchant.
Merchants complain that the payouts don't always add up.

Build a PySpark pipeline that:
1. computes what each merchant **should** have been paid each day,
2. compares that with what the settlement report **says** was paid, and
3. explains every difference.

## Inputs (`data/`)

### `events/*.jsonl`: payment events
One file per delivery date. Delivery is **at-least-once**.

| field | example | notes |
|---|---|---|
| `event_id` | `evt_000950` | unique per event, **not** per delivery |
| `event_type` | `charge.succeeded`, `charge.refunded` | |
| `charge_id` | `ch_000950` | a refund points to the charge it refunds |
| `merchant_id` | `M025` | |
| `amount` | `25088` | integer cents, always positive |
| `currency` | `USD` | USD only |
| `event_ts` | `2026-12-03T23:41:07Z` | when it happened (UTC) |
| `delivered_at` | `2026-12-03T23:45:32Z` | when we received it (UTC) |

Known issues in the feed:
- **Duplicate deliveries:** the same `event_id` can appear more than once, possibly in different files.
- **Late events:** some events arrive 1–3 days after they happened.
- **Refunds of earlier charges:** a refund can arrive days after the charge it refunds.

### `merchants.csv`: fee settings
`merchant_id, name, fee_bps, fixed_fee`. `fee_bps = 290` means 2.9%; `fixed_fee = 30` means $0.30.

### `settlement_reports/*.csv`: what the processor says it paid
One file per payout date:
`payout_date, merchant_id, gross, refunds, fees, net_payout`

## Business rules
1. An event belongs to the payout day of its **`event_ts`** (UTC date), not its `delivered_at`.
2. **Fee per charge** = `round_half_up(amount × fee_bps / 10000) + fixed_fee`.
   Fees are charged on `charge.succeeded` only and are **not returned** on refunds.
3. **Net payout** = gross charges − refunds − fees. Net can be negative; carrying a negative balance forward is out of scope.
4. All money is **integer USD cents** (e.g. `amount = 25088` is $250.88). No floats anywhere.

## Required outputs
| output | grain | columns |
|---|---|---|
| **expected payouts** | merchant × day | `payout_date, merchant_id, gross, refunds, fees, net_payout` |
| **reconciliation** | merchant × day | expected vs reported values, `variance = reported − expected`, `variance_reason` |

`variance_reason` is one of:
- `matched`: present on both sides, all amounts equal
- `amount_mismatch`: present on both sides, some amount differs
- `missing_in_report`: we expect a payout, the report has no row
- `unexpected_in_report`: the report has a row, we expect nothing

## Platform
- Must run on **Databricks Free Edition** (serverless, Python).
- Catalog `workspace`, schema `payouts`. Upload the raw files to the Volume `/Volumes/workspace/payouts/landing/`.
- Use **Delta** tables organised as bronze (raw) → silver (clean) → gold (business outputs).
- Logic must be unit-testable locally with pytest, and tests must run in **GitHub Actions**.

## Acceptance criteria
- [ ] Each event is counted exactly once, however many times it was delivered.
- [ ] Rerunning the pipeline on the same input gives the same result (idempotent).
- [ ] Late events land on the day they happened.
- [ ] Every planted discrepancy is detected with the correct reason, with no false alarms.
- [ ] The business rules are covered by unit tests; CI is green.

## Answer key
The settlement reports contain a small number of **planted discrepancies**, listed in
`data/answer_key.json`. The end-to-end test can use this to check the solution automatically.

## Deliverables
- `src/`: the pipeline as plain functions that take and return DataFrames
- `notebooks/`: a thin Databricks notebook that runs them
- `tests/`: pytest
- `SOLUTION.md`: approach, design decisions, results, limitations

# Qafila margin mart

> One mart that answers finance's five gross-margin questions for Qafila Trading, built from the nightly order extracts, the supplier price API and the supplier change feed, and protected from a broken supplier feed by a data contract.

[Modern Data Engineering - SDAIA Academy](https://github.com/SDAIAAcademy/ae-306)

**Author:** Ahmed Alkhayri
**Engine and tools:** DuckDB (warehouse and SQL models), plain Python with a stored load state (ingestion), the ODCS contract compiled to SQL by `contract_gate.py`, PyIceberg with a SQLite catalogue (table format). Chosen because everything runs on a laptop CPU or in Colab with no Docker, keys or cloud account, and the whole pipeline finishes in about 5 seconds.

## How to run

```bash
cd labs
uv sync
uv run python capstone/pipeline.py                      # fixed batch: the mart is refreshed
uv run python capstone/pipeline.py --batch broken       # broken batch: the refresh is blocked
uv run python capstone/pipeline.py --backfill 2026-10   # after the fix: rebuild October only
```

It runs from a clean clone with no keys and no downloads beyond the packages. Each run writes `labs/artifacts/capstone/run_report.json`; copies of the reports are in `labs/capstone/evidence/`.

## Results of the last run

<!-- TODO: replace the numbers below with the ones from YOUR committed run_report.json if they differ -->

| Table | Rows |
|---|---|
| fact `mart.fct_order_line` (order line) | 17,665 |
| `mart.dim_customer` (incl. the Unknown member) | 240 |
| `mart.dim_product` | 58 |
| `mart.dim_supplier` (type 2 versions) | 52 (19 current) |
| `mart.margin_monthly` | 3 |
| `raw.supplier_prices` (price versions, after the November batch) | 164 |

| Test | Result |
|---|---|
| fct_grain_one_row_per_order_line | PASS |
| fct_keys_not_null | PASS |
| fct_customer_in_dim | PASS |
| fct_product_in_dim | PASS |
| fct_supplier_version_found | PASS |
| fct_every_line_costed | PASS |
| fct_only_confirmed_orders | PASS |
| freight_allocated_once | PASS |
| dim_supplier_no_overlaps | PASS |
| supplier_prices_unique_versions | PASS |
| reconcile_q1 … reconcile_q5 (5 tests) | PASS |
| backfill_other_months_untouched | PASS |
| iceberg_second_engine_matches_finance | PASS |
| iceberg_earlier_snapshot_readable | PASS |
| gov_* access tests (8 tests) | PASS |
| **Total** | **26 of 26** (25 without `--backfill`) |

| Step | Seconds |
|---|---|
| land_raw | 0.19 |
| ingest_supplier_api | 0.54 |
| ingest_supplier_changes | 0.06 |
| contract_gate | 0.05 |
| build_models | 0.12 |
| backfill | 0.03 |
| run_tests | 0.06 |
| write_iceberg | 3.74 |
| govern | 0.34 |
| **Total** | **5.14** |

**Finance's five questions** (margin in SAR; every revenue, cost and margin value is compared within 1 riyal by `run_tests`):

| Question | Groups | Largest difference from the reference |
|---|---|---|
| Q1 margin by month | 3 | 0.09 |
| Q2 by customer type and city | 13 | 0.03 |
| Q3 by supplier country at order time | 5 | 0.10 |
| Q4 by category and month | 18 | 0.07 |
| Q5 by city after freight | 4 | 0.04 |

| Month | Mart margin | Reference | Difference |
|---|---|---|---|
| 2026-08 | 5,413,127.73 | 5,413,127.72 | 0.01 |
| 2026-09 | 4,807,938.45 | 4,807,938.45 | 0.00 |
| 2026-10 | 4,985,707.94 | 4,985,707.85 | 0.09 |

## Model

- **Grain of the fact:** one row per line of a confirmed order, `(order_id, line_no)`. Freight and the as-of cost are per line, and question 2 to 5 cut the same lines by different dimensions; a coarser grain (order or month) could not answer Q3 (supplier country at the time of each line) or Q4 (category).
- **Dimensions:** `dim_supplier` is type 2 (one row per version, `valid_from` inclusive, `valid_to` exclusive) because Q3 asks for the supplier's country at order time, not today. Customers and products are type 1. Orders whose customer was deleted map to an `Unknown` member instead of being dropped.
- **Cancelled orders and re-sent lines:** only `status = 'confirmed'` orders enter the fact; `stg_order_lines` keeps one copy of each `(order_id, line_no)` (the extract re-sent one day's lines: 18,630 raw lines → 18,403).
- **Freight:** shipments carry freight per order; it is shared out over the order's lines in proportion to line revenue, so it is counted once. Test `freight_allocated_once` checks that each order's allocated freight sums back to the shipment's freight.
- **Cost:** each line joins the supplier price whose `valid_from ≤ order_date ≤ valid_to`, so a line is costed at the price valid on its order date, not today's price.

## Ingestion and history

- **Supplier price API:** paginated (`next_cursor`), read with retries (429 waits for `Retry-After`, 503 and network errors back off 0.5 s, 1 s, 2 s …). The highest `updated_at` loaded is stored in `raw._load_state` as the cursor; the next run asks only for newer records. Each version is keyed by `(price_id, updated_at)` and inserted with `INSERT OR IGNORE`, so a correction becomes a new version and a re-run adds nothing. First run: 127 versions; second run: 0.
- **Supplier change feed (CDC):** duplicates (the same change delivered 3 times) are removed by log position `lsn`, and changes are applied in `lsn` order, not arrival order, because one event arrived after a newer change to the same supplier. Starting from the 1 August snapshot, every create or update opens a new version; `valid_to` is the start of the next version (`lead()`); a delete closes the last version without opening a new one. Result: 52 versions, 19 current, 0 overlapping ranges, identical to `data/reference/dim_supplier.csv`.

## Contract and tests

- **Contract:** `contracts/supplier_prices.odcs.yaml` (ODCS v3.1.0, owner: procurement, `ammar.basri`). 15 checks: required columns, unique `(price_id, updated_at)`, non-empty batch, non-null `price_id`, known `product_id`, `cost` a positive number (Arabic-Indic digits accepted), currency in SAR/USD/AED, unit in carton/piece.
- **Gate:** each batch lands first in a quarantine table `raw.incoming`; `contract_gate.py` compiles the rules to SQL and runs them. If any check fails, the step returns `False`, nothing is loaded and the mart is not rebuilt, so yesterday's mart stays in place. If all pass, the batch is appended to `raw.supplier_prices` (37 new versions for the fixed November batch).
- **Tests on the mart:** grain, keys, relationships (`ANTI JOIN` to each dimension), every line costed, no cancelled orders, freight counted once, no overlapping supplier versions, unique price versions, and the reconciliation with finance's five answers. Each test counts the rows that break its rule; 0 means pass.

## Orchestration and recovery

The steps run in order in `capstone/pipeline.py`; each step is timed and recorded in the run report, and the contract result decides whether the refresh goes on.

Run log of the broken batch (`--batch broken`):

```
contract: 2 of 15 checks failed on batch_2026-11-01.jsonl: ['cost_present', 'cost_positive_number']
contract failed: ['cost_present', 'cost_positive_number'] - the mart is not refreshed
```

- **Caught:** the producer renamed `cost` to `unit_cost`, so the required column is missing and the cost rule cannot run.
- **Not refreshed:** `raw.supplier_prices` stays at 127 versions; no model, test, Iceberg snapshot or analyst copy is rebuilt (`mart_refreshed: false` in the report).
- **After the fix:** the fixed batch passes all 15 checks, then `--backfill 2026-10` deletes and recomputes October in `mart.margin_monthly` inside one transaction, and the test `backfill_other_months_untouched` confirms August and September are unchanged.

## Table format

- The fact with its dimensions is written to Iceberg table `mart.margin_lines` (PyIceberg, SQLite catalogue under `artifacts/capstone/iceberg/`), **partitioned by month of `order_date`** (3 partitions).
- Each run is a new snapshot (overwrite); earlier snapshots stay readable. The run reads the **first snapshot** back (`iceberg_earlier_snapshot_readable`).
- **Second engine:** DuckDB reads the table (with `iceberg_scan` when the extension is available, otherwise over the PyIceberg Arrow scan) and its monthly margin matches finance's Q1 within 1 riyal.
- <!-- TODO: schema change. Not done yet: e.g. add a column with table.update_schema() and show old files were not rewritten (Lab 4.1). Remove this line or describe it. -->

## Governance

<!-- TODO: review every level below; the register must be YOUR decision. It lives in REGISTER in pipeline.py; keep the two in sync. -->

| Field | Level | Personal? | Why | Analyst sees |
|---|---|---|---|---|
| customers.customer_id | Restricted | No | internal key | as is |
| customers.name | Restricted | No | business name | as is |
| customers.customer_type | Public | No | category | as is |
| customers.city | Public | No | needed for Q2, Q5 | as is |
| customers.contact_name | Secret | Yes | a person's name | masked (initials) |
| customers.mobile | Secret | Yes | a person's phone | masked (`+966*******86`) |
| customers.email | Secret | Yes | a person's email | masked (`***@domain`) |
| customers.cr_number | Restricted | No | legal identifier | dropped |
| customers.credit_limit_sar | Secret | No | commercial terms | dropped |
| customers.created_at | Restricted | No | not needed | dropped |
| suppliers.supplier_id | Restricted | No | internal key | as is |
| suppliers.name_en / name_ar | Restricted | No | business name | as is |
| suppliers.country / currency | Public | No | needed for Q3 | as is |
| suppliers.payment_terms_days | Secret | No | contract terms | dropped |
| suppliers.contact_name | Secret | Yes | a person's name | masked |
| suppliers.contact_email | Secret | Yes | a person's email | masked |
| suppliers.iban | Secret | No | bank account | dropped |
| suppliers.contract_ref | Secret | No | contract | dropped |

- **Minimisation:** only fields marked keep or mask leave the warehouse; dropped fields never reach the analyst.
- **Masking:** the analyst gets a separate database file, `analyst.duckdb`, opened read only.
- **Access tests (8):** every field classified at a national level; no personal field is Public; no full mobile number, full email or IBAN anywhere in the analyst database; dropped columns absent; the analyst cannot write; and Q5 still matches finance on the masked data.

## Evidence

- [run_log.txt](labs/capstone/run_log.txt): timestamped log of the three runs (broken, fixed, backfill)
- [run_report.json](labs/capstone/run_report.json): run report of the fixed-batch run
- Screenshots of the runs in Colab:
  - [Screenshot 2026-12-03 114020.png](labs/capstone/Screenshot%202026-12-03%20114020.png)
  - [Screenshot 2026-12-03 114335.png](labs/capstone/Screenshot%202026-12-03%20114335.png)
  - [Screenshot 2026-12-03 115623.png](labs/capstone/Screenshot%202026-12-03%20115623.png)
  - [Screenshot 2026-12-03 115635.png](labs/capstone/Screenshot%202026-12-03%20115635.png)
  - [Screenshot 2026-12-03 115641.png](labs/capstone/Screenshot%202026-12-03%20115641.png)
- The commit history of this repository

## AI assistance

I used Claude (an AI coding assistant) to read the brief, plan the work and draft the code of the eight steps, one step at a time. I ran every step myself in Colab, checked the outputs against the reference numbers and the tests above, and I can explain each transformation.  <!-- TODO: adjust to what you actually did -->

## Limitations

- The mart costs lines from the cleaned price extract (`raw.prices`, read by `models/stg_prices.sql`); the API price versions are ingested, versioned and contract-checked but not yet wired into the cost model.
- Orchestration is plain Python, not Dagster: no scheduler, no partitioned assets, and retries only on the API.

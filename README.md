# Order-to-Cash Lakehouse

**A CDC + streaming lakehouse that keeps revenue correct when the data isn't.**

The shop database says ₹X was earned. The payment provider says ₹Y was captured. The finance dashboard says ₹Z. This project builds the pipeline that makes those three numbers agree, and *proves* they agree, even when events arrive late, twice, out of order, in a new schema, or get deleted at the source.

> 🚧 Work in progress. Results tables below are filled in as each stage lands.

## Architecture

```text
            ┌──────────────────────────┐        ┌────────────────────────────┐
            │ Shop simulator (Python)  │        │ Payment provider simulator │
            │ orders, payments,        │        │ webhook events + CHAOS:    │
            │ refunds, price changes,  │        │ late · duplicate · reorder │
            │ hard deletes             │        │ schema v2 · malformed      │
            └────────────┬─────────────┘        └──────────────┬─────────────┘
                         ▼                                     │
                  Postgres 16 (WAL)                            │
                         │ Debezium (CDC)                      │
                         ▼                                     ▼
            ┌────────────────────────────────────────────────────────────────┐
            │ Redpanda (Kafka API)   topics: shop.public.*  ·  psp.events    │
            └───────────────────────────────┬────────────────────────────────┘
                                            ▼ Spark Structured Streaming
   BRONZE   raw_events            append-only, exactly-once, replayable
                                            ▼ foreachBatch + Delta MERGE
   SILVER   orders · payments · refunds     (current state, deletes applied)
            psp_events (+ quarantine)       (v1/v2 unified, deduped, watermark)
            dim_customer · dim_product      (SCD Type 2)
                                            ▼ dbt (DuckDB / Databricks)
   GOLD     mart_daily_revenue · fct_order_to_cash · recon_shop_vs_psp
                                            ▼
            Reconciliation job  ──►  fails the run + alerts if numbers drift
```

## What makes this hard (and how it's handled)

| Problem | Handling |
|---|---|
| Duplicate webhook deliveries | Dedupe on `event_id` within a watermark, then MERGE (not append) so cross-batch duplicates can't double revenue |
| Late events (up to 1h) | Event-time watermark; events past it go to a late-arrivals path instead of being silently dropped |
| Out-of-order CDC/PSP events | Order by Postgres LSN; MERGE only applies a change newer than the stored one |
| Hard deletes at source | Debezium `d` events with full before-image (`REPLICA IDENTITY FULL`) → `whenMatchedDelete` |
| Provider schema change (v1 → v2) | JSON-Schema data contracts in `contracts/`; both versions normalised; contract violations quarantined with reasons |
| Changing customer/product attributes | SCD Type 2 dimensions, so historical revenue uses the price/tier *at the time* |
| Reruns and backfills | Checkpoints + idempotent MERGEs: replaying any range of bronze gives the same silver |
| "Are the numbers right?" | Reconciliation against Postgres and against the generator's ground-truth ledger |

## Results

_Filled in as stages are completed._

**Chaos run (`hostile` profile, seed 42):**
| Injected | Count | Pipeline result |
|---|---|---|
| Duplicate deliveries | – | – duplicates in silver |
| Late events | – | – recovered / – routed to late path |
| Schema v2 events | – | – parsed |
| Malformed events | – | – quarantined |
| Amount mismatches | – | – flagged by reconciliation |

**Performance:** end-to-end latency (event → gold) –, backfill of N days –, compaction/Z-order speed-up –.

## Tech stack
Postgres 16 · Debezium 2.7 · Redpanda (Kafka API) · Apache Spark 3.5 Structured Streaming · Delta Lake 3.2 · dbt (DuckDB adapter; swappable for Databricks) · Dagster *(week 5)* · OpenLineage/Marquez *(week 6)* · pytest + chispa · GitHub Actions · Docker Compose

## Run it locally

Prerequisites: Docker Desktop, Python 3.11, Java 17 (for Spark), ~6 GB free RAM.

```bash
make setup                      # venv + dependencies
make up                         # Postgres, Redpanda, Debezium, console (http://localhost:8080)
make connector                  # start CDC
make generate ARGS=--seed-data  # first run seeds customers/products; later runs omit ARGS
make bronze                     # Kafka -> bronze Delta
make silver                     # bronze -> silver (needs week 2 code)
make gold                       # dbt build
make test                       # unit tests
```

Use `make generate CHAOS=hostile DURATION=600` for the full chaos run. The generator writes `data/chaos_report.json` (what was injected) and `data/ground_truth/psp_events.jsonl` (the truth to reconcile against).

## Repository layout
```text
generator/        shop + payment-provider simulators, chaos engine
pipelines/        Spark jobs: bronze ingest, silver transforms/jobs, reconciliation
contracts/        JSON-Schema data contracts for PSP events (v1, v2)
dbt/              gold models and tests
infra/            Postgres schema, Debezium connector config
tests/unit        fast tests (no Spark)      tests/spark   Spark transform tests
docs/BUILD_GUIDE.md   week-by-week build plan
```

## Design decisions
_Write one short paragraph per decision as you make it; this is the section interviewers read. For example: why Delta over Iceberg here, why MERGE instead of append for PSP events, why a 2-hour watermark._

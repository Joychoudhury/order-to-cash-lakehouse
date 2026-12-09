# Build guide (6 weeks × 8–10 hrs)

Already done for you: the infrastructure, the generator, bronze ingestion, CDC parsing, the current-state MERGE, the dbt skeleton, tests and CI.
**You write the core logic.** Each week ends with something you can demo and a line in the README.

Rule for the whole project: **commit small and often, with clear messages.** The Git history is part of the portfolio.

---

## Week 0: get it running (2–3 hrs)
1. Install Docker Desktop, Python 3.11 and Java 17 (`brew install python@3.11 openjdk@17`, or the installers from python.org and adoptium.net).
2. Create the repo on GitHub, push this folder, and check that the CI workflow runs.
3. `make setup && make up && make connector && make generate ARGS=--seed-data DURATION=60`
4. Open http://localhost:8080 (Redpanda Console). Look at a `shop.public.orders` message and a `psp.events` message. Find `op`, `before`, `after` and `source.lsn`.
5. `make bronze`, then open a PySpark shell and run `spark.read.format("delta").load("data/lake/bronze/raw_events").groupBy("topic").count().show()`.

**Learn:** Debezium tutorial (debezium.io → Documentation → Tutorial); Delta Lake "Getting started"; Spark Structured Streaming Programming Guide, sections on triggers and checkpointing.

---

## Week 1: understand CDC and exactly-once
- Delete `data/lake/_checkpoints/bronze_ingest` and re-run bronze. Count the duplicates and explain why they appeared. Then restore a clean state.
- Stop Debezium in the middle of a generator run, restart it, and check that nothing was lost (replication slot + offsets).
- Write the first README design decision: *"Why bronze is append-only and never parsed."*

**Learn:** *Designing Data-Intensive Applications* (Kleppmann), ch. 11 *Stream Processing*, sections on CDC and exactly-once; the Databricks blog post on the medallion architecture.

---

## Week 2: silver current state
- Implement `latest_per_key`. Remove the skips in `tests/spark` and make the tests pass.
- `make silver`, then compare `SELECT count(*), sum(total_amount) FROM orders` in Postgres with the same query on silver. They must match.
- Prove idempotency: run silver twice and check that the results are identical. Prove it handles deletes: count Postgres orders vs silver orders after hard deletes.

**Interview question you'll be able to answer:** *"How do you apply CDC to a lakehouse table, and what if events arrive out of order?"*

---

## Week 3: PSP events: dedupe, watermark, contracts, quarantine
- Implement `dedupe_psp_events` and `split_valid`, then the `run_psp_events` job (MERGE on `event_id`).
- Enable the `psp_events` source in `dbt/models/staging/_sources.yml`.
- `make generate CHAOS=hostile`, then check that:
  - the distinct `event_id`s in silver + quarantine equal the number of lines in `ground_truth/psp_events.jsonl`
  - the quarantine count equals `malformed` in `chaos_report.json`
- Decide what happens to events later than the watermark (a late-arrivals table that a daily batch merges in). Write it up as a design decision.

**Learn:** Spark guide sections *Handling Late Data and Watermarking* and *Streaming Deduplication*; Chad Sanderson's posts on data contracts.

---

## Week 4: SCD Type 2 dimensions + gold
- Implement `scd2_changes` and `run_dimensions` for `dim_customer` and `dim_product`.
- dbt: `fct_order_to_cash` (one row per order: shop amount, PSP captured, PSP refunded, net, customer tier *at order time* using the SCD2 join), and `recon_shop_vs_psp`.
- Add dbt tests: uniqueness, relationships, `accepted_values` on status, and a custom test that net revenue is never negative.

**Learn:** Kimball's *The Data Warehouse Toolkit*, chapter on slowly changing dimensions; dbt Fundamentals course (free).

---

## Week 5: reconciliation + orchestration
- Implement `pipelines/reconcile.py` (spec in the file). The amount-mismatch count must equal the one in `chaos_report.json`.
- Add Dagster (`pip install dagster dagster-webserver dagster-dbt`): define bronze → silver → reconcile → dbt as assets, with a freshness policy, retries, and reconciliation as a blocking check before gold.
- Fill in the README chaos-results table. **This is the headline of the project.**

**Learn:** Dagster docs, *Tutorial* and *dbt integration*; "Write-Audit-Publish" pattern articles.

---

## Week 6: operate it like production
- **Backfill:** reprocess one day from bronze into a fresh silver path and show it's identical (Delta time travel: `VERSION AS OF`).
- **Performance:** generate 1M+ orders, then measure query time before and after `OPTIMIZE ... ZORDER BY (order_id)` and after compacting small files. Put the numbers in the README.
- **Lineage:** emit OpenLineage events from Spark into Marquez (add Marquez to docker-compose) and take a screenshot of the lineage graph.
- **Polish:** architecture diagram (excalidraw.com), a 3-minute demo video, and every design decision written up.

**Optional cloud stretch:** Terraform for an Azure Event Hubs (Kafka API) + Databricks + ADLS deployment. It matches your Tredence stack, so it makes a strong resume line.

---

## Showcasing
- **Resume bullet template:** *Built a CDC + streaming lakehouse (Debezium, Kafka, Spark Structured Streaming, Delta, dbt) that reconciled shop and payment-provider revenue to 100% under injected chaos ([N] duplicates, [N] late, [N] schema-changed events), with idempotent backfills and [X]× query speed-up from Z-ordering.*
- **LinkedIn post ideas:** "My pipeline received the same payment twice; here's why revenue didn't double" · "SCD2 in 30 lines of PySpark" · "What a 2-hour watermark actually means".
- **Next step:** the gold tables become the warehouse for the AI text-to-SQL agent (Project 3 in `../ai_transition_plan.md`).

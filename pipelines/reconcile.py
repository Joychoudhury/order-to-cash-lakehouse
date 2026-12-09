"""TODO(week 5): reconciliation — prove the lake matches reality.

    python -m pipelines.reconcile

Three checks, each writing one row per run to gold/recon_results (Delta, append):

1. Source vs silver completeness
   For orders/payments/refunds: row count and SUM(amount) in Postgres vs silver, as of
   the max _source_ts silver has seen (so in-flight changes don't cause false alarms).

2. Shop vs payment provider (the business problem)
   For every order the shop marks 'paid'/'shipped'/'refunded', compare the shop amount
   with the captured amount in silver/psp_events. Classify each order as
   matched | missing_in_psp | missing_in_shop | amount_mismatch.
   The generator's chaos_report.json says how many amount mismatches were injected:
   your count must equal it.

3. Ground truth vs pipeline
   data/ground_truth/psp_events.jsonl holds every clean event exactly once.
   distinct event_id count and SUM(amount_minor) in silver/psp_events (+ quarantine)
   must equal the ground truth's.

Exit code 1 if any check fails, so the orchestrator can alert and block gold refreshes.
"""


def main() -> None:
    raise NotImplementedError("Week 5: see docs/BUILD_GUIDE.md")


if __name__ == "__main__":
    main()

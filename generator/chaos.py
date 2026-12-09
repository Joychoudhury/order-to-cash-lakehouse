"""Chaos injection for payment-provider (PSP) events.

Real payment webhooks are delivered at-least-once, can arrive hours late, out of order,
and the provider changes the payload format without asking you. This module reproduces
that, and counts exactly what it injected so the pipeline's output can be checked
against it later (the "chaos report" in the README).

Pure Python: no Kafka or Postgres imports, so it is unit-testable in CI.
"""

from __future__ import annotations

import copy
import random
from collections import Counter
from dataclasses import dataclass


@dataclass(frozen=True)
class ChaosConfig:
    duplicate_rate: float = 0.0  # same event_id delivered twice
    late_rate: float = 0.0  # delivered minutes/hours after occurred_at
    max_lateness_s: int = 0
    reorder_rate: float = 0.0  # small delivery jitter, so per-key order breaks
    schema_v2_rate: float = 0.0  # provider's new payload format
    malformed_rate: float = 0.0  # required field missing -> must be quarantined
    amount_mismatch_rate: float = 0.0  # PSP captured a different amount than the shop DB says


PROFILES: dict[str, ChaosConfig] = {
    "none": ChaosConfig(),
    "mild": ChaosConfig(duplicate_rate=0.02, late_rate=0.02, max_lateness_s=600, reorder_rate=0.05),
    "hostile": ChaosConfig(
        duplicate_rate=0.10,
        late_rate=0.08,
        max_lateness_s=3600,
        reorder_rate=0.15,
        schema_v2_rate=0.30,
        malformed_rate=0.01,
        amount_mismatch_rate=0.005,
    ),
}


class ChaosEngine:
    """Turns one clean event into one or more (deliver_at, event) deliveries."""

    def __init__(self, config: ChaosConfig, rng: random.Random | None = None) -> None:
        self.config = config
        self.rng = rng or random.Random()
        self.stats: Counter[str] = Counter()

    def schedule(self, event: dict, now: float) -> list[tuple[float, dict]]:
        cfg, rng = self.config, self.rng
        self.stats["events_clean"] += 1
        ev = copy.deepcopy(event)

        if cfg.amount_mismatch_rate and ev.get("event_type") == "payment.captured" and rng.random() < cfg.amount_mismatch_rate:
            ev["amount_minor"] += rng.choice([-500, -100, 100, 500])
            self.stats["amount_mismatch"] += 1

        if rng.random() < cfg.malformed_rate:
            ev.pop("amount_minor", None)
            self.stats["malformed"] += 1
        elif rng.random() < cfg.schema_v2_rate:
            ev = to_schema_v2(ev)
            self.stats["schema_v2"] += 1

        delay = 0.0
        if cfg.max_lateness_s > 0 and rng.random() < cfg.late_rate:
            delay = rng.uniform(min(60.0, cfg.max_lateness_s), float(cfg.max_lateness_s))
            self.stats["late"] += 1
        elif rng.random() < cfg.reorder_rate:
            delay = rng.uniform(1.0, 30.0)
            self.stats["reordered"] += 1

        deliveries = [(now + delay, ev)]
        if rng.random() < cfg.duplicate_rate:
            deliveries.append((now + delay + rng.uniform(0.0, 120.0), copy.deepcopy(ev)))
            self.stats["duplicates"] += 1

        self.stats["deliveries"] += len(deliveries)
        return deliveries


def to_schema_v2(event: dict) -> dict:
    """v2 nests the money fields and adds a processing fee. Same event_id, same meaning."""
    ev = {k: v for k, v in event.items() if k not in ("amount_minor", "currency")}
    ev["schema_version"] = 2
    if "amount_minor" in event:
        ev["amount"] = {"value_minor": event["amount_minor"], "currency": event.get("currency", "INR")}
        ev["fee_minor"] = round(event["amount_minor"] * 0.02)
    return ev

"""Runs the shop simulator and publishes chaotic PSP events to Kafka.

    python -m generator.main --seed-data --rate 5 --duration 300 --chaos hostile

Writes:
  data/ground_truth/psp_events.jsonl   every clean event, exactly once (the truth)
  data/chaos_report.json               what was injected, to compare with pipeline output
"""

from __future__ import annotations

import argparse
import heapq
import itertools
import json
import os
import random
import time
from pathlib import Path

import psycopg
from confluent_kafka import Producer
from faker import Faker

from generator.chaos import PROFILES, ChaosEngine
from generator.shop import ShopSimulator

PSP_TOPIC = "psp.events"


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rate", type=float, default=5.0, help="simulation ticks (≈ new orders) per second")
    p.add_argument("--duration", type=int, default=300, help="seconds to run")
    p.add_argument("--chaos", choices=sorted(PROFILES), default="mild")
    p.add_argument("--seed", type=int, default=42, help="random seed, for reproducible runs")
    p.add_argument("--seed-data", action="store_true", help="insert customers/products first (fresh DB only)")
    p.add_argument("--out", type=Path, default=Path("data"))
    args = p.parse_args()

    rng = random.Random(args.seed)
    faker = Faker("en_IN")
    Faker.seed(args.seed)

    conn = psycopg.connect(os.environ.get("PG_DSN", "postgresql://o2c:o2c@localhost:5432/shop"))
    sim = ShopSimulator(conn, rng, faker)
    if args.seed_data:
        sim.seed()
    else:
        sim.load_existing()
        if not sim.customer_ids:
            raise SystemExit("Database is empty: run once with --seed-data")

    producer = Producer(
        {
            "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092"),
            "enable.idempotence": True,  # producer-side duplicates are NOT the chaos we want to measure
            "linger.ms": 50,
        }
    )
    chaos = ChaosEngine(PROFILES[args.chaos], rng)

    (args.out / "ground_truth").mkdir(parents=True, exist_ok=True)
    truth = (args.out / "ground_truth" / "psp_events.jsonl").open("a", encoding="utf-8")

    queue: list[tuple[float, int, dict]] = []  # min-heap on delivery time
    seq = itertools.count()

    def publish(event: dict) -> None:
        producer.produce(PSP_TOPIC, key=event["psp_reference"], value=json.dumps(event))
        producer.poll(0)

    started = time.time()
    interval = 1.0 / args.rate
    try:
        while time.time() - started < args.duration:
            now = time.time()
            for event in sim.tick():
                truth.write(json.dumps(event) + "\n")
                for deliver_at, ev in chaos.schedule(event, now):
                    heapq.heappush(queue, (deliver_at, next(seq), ev))
            while queue and queue[0][0] <= now:
                publish(heapq.heappop(queue)[2])
            time.sleep(max(0.0, interval - (time.time() - now)))
    except KeyboardInterrupt:
        print("Stopping early…")
    finally:
        # Anything still held back is delivered now: it is late either way.
        while queue:
            publish(heapq.heappop(queue)[2])
        producer.flush(30)
        truth.close()
        conn.close()

    report = {"chaos_profile": args.chaos, "seed": args.seed, "shop": sim.stats, "psp": dict(chaos.stats)}
    (args.out / "chaos_report.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()

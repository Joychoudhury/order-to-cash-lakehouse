"""Simulates the shop's OLTP workload against Postgres.

Every write here becomes a CDC event via Debezium. The simulator also produces the
PSP events that the payment provider would send for the same business actions.
"""

from __future__ import annotations

import random
import uuid
from decimal import Decimal

import psycopg
from faker import Faker

from generator.psp import psp_event

CITIES = ["Bengaluru", "Kolkata", "Mumbai", "Delhi", "Hyderabad", "Pune", "Chennai"]
CATEGORIES = ["electronics", "books", "fashion", "home", "grocery"]


class ShopSimulator:
    def __init__(self, conn: psycopg.Connection, rng: random.Random, faker: Faker) -> None:
        self.conn = conn
        self.rng = rng
        self.fake = faker
        self.customer_ids: list[int] = []
        self.product_prices: dict[int, Decimal] = {}
        # In-memory view of orders still moving through the lifecycle.
        self.pending: dict[int, tuple[uuid.UUID, str, Decimal]] = {}  # order_id -> (payment_id, psp_ref, amount)
        self.paid: dict[int, tuple[uuid.UUID, str, Decimal]] = {}
        self.stats: dict[str, int] = {}

    def _count(self, key: str) -> None:
        self.stats[key] = self.stats.get(key, 0) + 1

    # ---------- seeding ----------
    def seed(self, customers: int = 200, products: int = 50) -> None:
        with self.conn.cursor() as cur:
            for _ in range(customers):
                cur.execute(
                    "INSERT INTO customers (email, full_name, city, tier) VALUES (%s, %s, %s, %s) RETURNING customer_id",
                    (self.fake.unique.email(), self.fake.name(), self.rng.choice(CITIES), "standard"),
                )
                self.customer_ids.append(cur.fetchone()[0])
            for i in range(products):
                price = Decimal(self.rng.randrange(99, 49_999)) / 100 * 10
                cur.execute(
                    "INSERT INTO products (sku, name, category, unit_price) VALUES (%s, %s, %s, %s) RETURNING product_id",
                    (f"SKU-{i:05d}", self.fake.catch_phrase(), self.rng.choice(CATEGORIES), price),
                )
                self.product_prices[cur.fetchone()[0]] = price
        self.conn.commit()

    def load_existing(self) -> None:
        """Lets the generator be restarted against an already-seeded database."""
        with self.conn.cursor() as cur:
            cur.execute("SELECT customer_id FROM customers")
            self.customer_ids = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT product_id, unit_price FROM products")
            self.product_prices = {r[0]: r[1] for r in cur.fetchall()}

    # ---------- one simulation step ----------
    def tick(self) -> list[dict]:
        """Runs one step of shop activity. Returns the PSP events it caused."""
        events: list[dict] = []
        with self.conn.cursor() as cur:
            self._new_order(cur)
            if self.pending and self.rng.random() < 0.8:
                events.extend(self._settle_payment(cur))
            if self.paid and self.rng.random() < 0.3:
                events.extend(self._ship_or_refund(cur))
            if self.rng.random() < 0.02:
                self._customer_change(cur)  # SCD2 food
            if self.rng.random() < 0.01:
                self._price_change(cur)  # SCD2 food
        self.conn.commit()
        return events

    def _new_order(self, cur: psycopg.Cursor) -> None:
        customer_id = self.rng.choice(self.customer_ids)
        lines = [(pid, self.rng.randint(1, 3)) for pid in self.rng.sample(list(self.product_prices), self.rng.randint(1, 4))]
        total = sum((self.product_prices[pid] * qty for pid, qty in lines), Decimal("0"))
        cur.execute(
            "INSERT INTO orders (customer_id, status, total_amount) VALUES (%s, 'pending', %s) RETURNING order_id",
            (customer_id, total),
        )
        order_id = cur.fetchone()[0]
        for line_no, (pid, qty) in enumerate(lines, start=1):
            cur.execute(
                "INSERT INTO order_items (order_id, line_no, product_id, quantity, unit_price) VALUES (%s, %s, %s, %s, %s)",
                (order_id, line_no, pid, qty, self.product_prices[pid]),
            )
        payment_id, psp_ref = uuid.uuid4(), f"psp_{uuid.uuid4().hex[:16]}"
        cur.execute(
            "INSERT INTO payments (payment_id, order_id, psp_reference, amount, status) VALUES (%s, %s, %s, %s, 'authorized')",
            (payment_id, order_id, psp_ref, total),
        )
        self.pending[order_id] = (payment_id, psp_ref, total)
        self._count("orders_created")

    def _settle_payment(self, cur: psycopg.Cursor) -> list[dict]:
        order_id = self.rng.choice(list(self.pending))
        payment_id, psp_ref, amount = self.pending.pop(order_id)
        roll = self.rng.random()
        if roll < 0.85:
            cur.execute("UPDATE payments SET status='captured', updated_at=now() WHERE payment_id=%s", (payment_id,))
            cur.execute("UPDATE orders SET status='paid', updated_at=now() WHERE order_id=%s", (order_id,))
            self.paid[order_id] = (payment_id, psp_ref, amount)
            self._count("payments_captured")
            return [psp_event("payment.captured", psp_ref, order_id, amount)]
        if roll < 0.95:
            cur.execute("UPDATE payments SET status='failed', updated_at=now() WHERE payment_id=%s", (payment_id,))
            cur.execute("UPDATE orders SET status='payment_failed', updated_at=now() WHERE order_id=%s", (order_id,))
            self._count("payments_failed")
            return [psp_event("payment.failed", psp_ref, order_id, amount)]
        # Abandoned checkout: hard delete. Downstream must handle Debezium 'd' events.
        cur.execute("DELETE FROM orders WHERE order_id=%s", (order_id,))
        self._count("orders_hard_deleted")
        return []

    def _ship_or_refund(self, cur: psycopg.Cursor) -> list[dict]:
        order_id = self.rng.choice(list(self.paid))
        payment_id, psp_ref, amount = self.paid.pop(order_id)
        if self.rng.random() < 0.9:
            cur.execute("UPDATE orders SET status='shipped', updated_at=now() WHERE order_id=%s", (order_id,))
            self._count("orders_shipped")
            return []
        cur.execute(
            "INSERT INTO refunds (refund_id, order_id, payment_id, amount, reason) VALUES (%s, %s, %s, %s, %s)",
            (uuid.uuid4(), order_id, payment_id, amount, self.rng.choice(["damaged", "late", "changed_mind"])),
        )
        cur.execute("UPDATE orders SET status='refunded', updated_at=now() WHERE order_id=%s", (order_id,))
        self._count("refunds")
        return [psp_event("refund.succeeded", psp_ref, order_id, amount)]

    def _customer_change(self, cur: psycopg.Cursor) -> None:
        cid = self.rng.choice(self.customer_ids)
        cur.execute(
            "UPDATE customers SET city=%s, tier=%s, updated_at=now() WHERE customer_id=%s",
            (self.rng.choice(CITIES), self.rng.choice(["standard", "gold", "platinum"]), cid),
        )
        self._count("customer_changes")

    def _price_change(self, cur: psycopg.Cursor) -> None:
        pid = self.rng.choice(list(self.product_prices))
        new_price = (self.product_prices[pid] * Decimal(str(self.rng.uniform(0.8, 1.2)))).quantize(Decimal("0.01"))
        cur.execute("UPDATE products SET unit_price=%s, updated_at=now() WHERE product_id=%s", (new_price, pid))
        self.product_prices[pid] = new_price
        self._count("price_changes")

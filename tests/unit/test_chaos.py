import random
from decimal import Decimal

import pytest

from generator.chaos import PROFILES, ChaosConfig, ChaosEngine, to_schema_v2
from generator.psp import psp_event, to_minor


def make_event(amount="1234.50"):
    return psp_event("payment.captured", "psp_abc", order_id=7, amount=Decimal(amount))


def test_to_minor_uses_integer_paise():
    assert to_minor(Decimal("1234.50")) == 123450
    assert to_minor(Decimal("0.01")) == 1


def test_unknown_event_type_rejected():
    with pytest.raises(ValueError):
        psp_event("payment.teleported", "psp_x", 1, Decimal("1"))


def test_no_chaos_delivers_exactly_once_immediately():
    engine = ChaosEngine(PROFILES["none"], random.Random(0))
    ev = make_event()
    out = engine.schedule(ev, now=100.0)
    assert out == [(100.0, ev)]
    assert engine.stats["deliveries"] == 1


def test_duplicate_has_same_event_id():
    engine = ChaosEngine(ChaosConfig(duplicate_rate=1.0), random.Random(0))
    out = engine.schedule(make_event(), now=0.0)
    assert len(out) == 2
    assert out[0][1]["event_id"] == out[1][1]["event_id"]
    assert out[1][0] >= out[0][0]
    assert engine.stats["duplicates"] == 1


def test_late_event_keeps_original_occurred_at():
    engine = ChaosEngine(ChaosConfig(late_rate=1.0, max_lateness_s=3600), random.Random(0))
    ev = make_event()
    ((deliver_at, delivered),) = engine.schedule(ev, now=0.0)
    assert 60.0 <= deliver_at <= 3600.0
    assert delivered["occurred_at"] == ev["occurred_at"]


def test_schema_v2_nests_money_and_keeps_identity():
    ev = make_event()
    v2 = to_schema_v2(ev)
    assert v2["schema_version"] == 2
    assert v2["event_id"] == ev["event_id"]
    assert v2["amount"] == {"value_minor": 123450, "currency": "INR"}
    assert "amount_minor" not in v2


def test_malformed_drops_amount():
    engine = ChaosEngine(ChaosConfig(malformed_rate=1.0), random.Random(0))
    ((_, delivered),) = engine.schedule(make_event(), now=0.0)
    assert "amount_minor" not in delivered and "amount" not in delivered


def test_input_event_is_never_mutated():
    engine = ChaosEngine(PROFILES["hostile"], random.Random(1))
    ev = make_event()
    snapshot = dict(ev)
    for _ in range(200):
        engine.schedule(ev, now=0.0)
    assert ev == snapshot


def test_same_seed_same_chaos():
    def run(seed):
        engine = ChaosEngine(PROFILES["hostile"], random.Random(seed))
        for i in range(500):
            engine.schedule(make_event(), now=float(i))
        return engine.stats

    assert run(7) == run(7)


def test_hostile_rates_roughly_match_config():
    engine = ChaosEngine(PROFILES["hostile"], random.Random(3))
    n = 20_000
    for i in range(n):
        engine.schedule(make_event(), now=float(i))
    assert engine.stats["duplicates"] / n == pytest.approx(0.10, abs=0.01)
    assert engine.stats["deliveries"] == n + engine.stats["duplicates"]

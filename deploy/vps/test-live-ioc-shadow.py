#!/usr/bin/env python3
"""Unit tests for the read-only Live IOC shadow evaluator."""
from __future__ import annotations

import importlib.util
import tempfile
import unittest
from collections import deque
from pathlib import Path

SOURCE = Path(__file__).with_name("live-ioc-shadow.py")
SPEC = importlib.util.spec_from_file_location("live_ioc_shadow", SOURCE)
assert SPEC and SPEC.loader
shadow = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(shadow)


def q(received_ns: int, bid: float, ask: float, bid_size: str = "5", ask_size: str = "5") -> dict:
    return {
        "received_utc_ns": received_ns,
        "exchange_ns": received_ns,
        "bid_micro": int(bid * 1_000_000),
        "ask_micro": int(ask * 1_000_000),
        "bid_size": bid_size,
        "ask_size": ask_size,
    }


class ShadowEvaluatorTests(unittest.TestCase):
    def test_buy_and_sell_limit_round_to_half_dollar_tick(self):
        quote = q(1_000_000_000, 100.0, 100.0)
        self.assertEqual(shadow.limit_price_micro("buy", quote, 500), 100_000_000)
        self.assertEqual(shadow.limit_price_micro("sell", quote, 500), 100_000_000)

    def test_top_of_book_fill_requires_price_and_quantity(self):
        quote = q(1_000_000_000, 100.0, 100.0, "0.5", "2")
        self.assertEqual(
            shadow.simulate_top_of_book("buy", 1, quote, 100_000_000),
            "top_level_fillable",
        )
        self.assertEqual(
            shadow.simulate_top_of_book("sell", 1, quote, 100_000_000),
            "top_level_insufficient_depth_unknown",
        )
        self.assertEqual(
            shadow.simulate_top_of_book("buy", 1, quote, 99_500_000),
            "price_not_crossed",
        )

    def test_nearest_quote_is_causal_and_age_bounded(self):
        quotes = deque([q(1_000_000_000, 100, 100), q(1_100_000_000, 101, 101)])
        self.assertEqual(shadow.nearest_quote(quotes, 1_050_000_000)["received_utc_ns"], 1_000_000_000)
        self.assertIsNone(shadow.nearest_quote(quotes, 1_700_000_001))

    def test_shadow_tests_all_caps_at_three_distinct_points(self):
        observed = 1_000_000_000
        post_started = 1_100_000_000
        estimated_create = post_started + shadow.ESTIMATED_EXCHANGE_CREATE_OFFSET_NS
        post_completed = 1_500_000_000
        quotes = deque([
            q(observed, 100, 100),
            q(post_started, 100, 100),
            q(estimated_create, 100, 100),
            q(post_completed, 100, 100),
        ])
        row = shadow.make_shadow({
            "signal_id": "test-signal",
            "client_order_id": "test-client",
            "side": "buy",
            "lots": 1,
            "signal_observed_ns": observed,
            "post_started_ns": post_started,
            "post_completed_ns": post_completed,
            "live_limit_price": "100.0",
        }, quotes)
        self.assertEqual(row["schema"], "live-ioc-shadow-v2")
        self.assertEqual(len(row["caps"]), 4)
        self.assertEqual([c["cap_ppm"] for c in row["caps"]], [500, 750, 1000, 1500])
        self.assertEqual(row["estimated_exchange_create_ns"], estimated_create)
        self.assertEqual(row["caps"][0]["status_at_estimated_exchange_create"], "top_level_fillable")
        self.assertEqual(row["caps"][0]["status_at_post_start"], "top_level_fillable")
        self.assertEqual(row["caps"][0]["status_at_post_completion"], "top_level_fillable")

    def test_rotation_is_bounded_and_preserves_latest_file(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "capture.log"
            path.write_text("first")
            shadow.rotate_bounded(path, 1, 1)
            self.assertFalse(path.exists())
            self.assertEqual(Path(str(path) + ".1").read_text(), "first")


if __name__ == "__main__":
    unittest.main(verbosity=2)

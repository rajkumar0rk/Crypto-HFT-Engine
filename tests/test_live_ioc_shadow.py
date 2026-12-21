import importlib.util
import pathlib
import sys
import unittest

MODULE_PATH = pathlib.Path(__file__).parents[1] / "deploy/vps/live-ioc-shadow.py"
spec = importlib.util.spec_from_file_location("live_ioc_shadow", MODULE_PATH)
shadow = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = shadow
spec.loader.exec_module(shadow)


class LiveIocShadowTests(unittest.TestCase):
    def setUp(self):
        self.quote = {
            "received_utc_ns": 1_800_000_000_000_000_000,
            "exchange_ns": 1_800_000_000_000_000_000,
            "bid_micro": 50_000_000_000,
            "ask_micro": 50_001_000_000,
            "bid_size": "10",
            "ask_size": "8",
        }

    def test_buy_caps_mirror_live_rounding(self):
        self.assertEqual(shadow.limit_price_micro("buy", self.quote, 500), 50_026_000_000)
        self.assertEqual(shadow.limit_price_micro("buy", self.quote, 750), 50_038_500_000)
        self.assertEqual(shadow.limit_price_micro("buy", self.quote, 1000), 50_051_000_000)
        self.assertEqual(shadow.limit_price_micro("buy", self.quote, 1500), 50_076_000_000)

    def test_sell_caps_mirror_live_rounding(self):
        self.assertEqual(shadow.limit_price_micro("sell", self.quote, 500), 49_975_000_000)
        self.assertEqual(shadow.limit_price_micro("sell", self.quote, 750), 49_962_500_000)
        self.assertEqual(shadow.limit_price_micro("sell", self.quote, 1000), 49_950_000_000)
        self.assertEqual(shadow.limit_price_micro("sell", self.quote, 1500), 49_925_000_000)

    def test_top_of_book_fillability_is_conservative(self):
        self.assertEqual(shadow.simulate_top_of_book("buy", 1, self.quote, 50_001_000_000),
                         "top_level_fillable")
        self.assertEqual(shadow.simulate_top_of_book("buy", 1, self.quote, 50_000_500_000),
                         "price_not_crossed")
        small = dict(self.quote, ask_size="0.5")
        self.assertEqual(shadow.simulate_top_of_book("buy", 1, small, 50_001_000_000),
                         "top_level_insufficient_depth_unknown")
        self.assertEqual(shadow.simulate_top_of_book("sell", 1, None, 50_000_000_000),
                         "unavailable_quote")

    def test_quote_lookup_checks_receive_and_exchange_clocks(self):
        older = dict(self.quote, received_utc_ns=100, exchange_ns=100)
        future = dict(self.quote, received_utc_ns=300, exchange_ns=300)
        quotes = __import__("collections").deque([older, future])
        self.assertEqual(shadow.nearest_quote(quotes, 200), older)
        self.assertIsNone(shadow.nearest_quote(quotes, 50))
        delayed_exchange = dict(self.quote, received_utc_ns=400_000_000, exchange_ns=1)
        self.assertIsNone(shadow.nearest_quote(
            __import__("collections").deque([delayed_exchange]), 400_000_000))

    def test_delta_ob_l1_decoder(self):
        payload = (b'{"type":"ob_l1","sy":"BTCUSD","bp":"50000.0","ap":"50000.5",'
                   b'"bs":"12","as":"9","ts":1800000000000000}')
        q = shadow.decode_delta_bbo(payload, 1_800_000_000_000_000_123)
        self.assertEqual(q["bid_micro"], 50_000_000_000)
        self.assertEqual(q["ask_micro"], 50_000_500_000)
        self.assertEqual(q["bid_size"], "12")
        self.assertEqual(q["ask_size"], "9")
        self.assertEqual(q["received_utc_ns"], 1_800_000_000_000_000_123)

    def test_other_symbols_and_invalid_books_are_ignored(self):
        self.assertIsNone(shadow.decode_delta_bbo(b'{"type":"ob_l1","sy":"ETHUSD"}', 1))
        self.assertIsNone(shadow.decode_delta_bbo(
            b'{"type":"ob_l1","sy":"BTCUSD","bp":"50001","ap":"50000","bs":"1","as":"1"}', 1))


if __name__ == "__main__":
    unittest.main()

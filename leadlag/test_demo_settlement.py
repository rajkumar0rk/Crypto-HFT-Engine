import unittest
from demo_settlement import report

class SettlementTests(unittest.TestCase):
    def fixture(self):
        a = dict(product_id=12, exchange_order_id=1, lots=5, side="Buy", commission_e8=12533327)
        b = dict(product_id=12, exchange_order_id=2, lots=5, side="Sell", commission_e8=12426065)
        legs = [[(a, False, [dict(created_at="2026-12-07T15:03:21.182363Z")], None, "Reconciled"),
                 (b, True, [dict(created_at="2026-12-08T01:57:31.577951Z")], dict(gross_e8=-202000000, reported_commission_e8=24959392), "Reconciled")], []]
        lane = dict(owned=0, pending=None, halted=False)
        rows = [dict(uuid=str(i), user_id=42, asset_symbol="USD", product_id=12, transaction_type=kind, amount=amount, created_at=at)
                for i, (kind, amount, at) in enumerate([
                    ("commission", "-0.12533327", "2026-12-07T15:03:21.191010Z"),
                    ("funding", "-0.023805", "2026-12-07T16:03:53.004398Z"),
                    ("funding", "-0.02371345", "2026-12-08T00:03:53.003606Z"),
                    ("cashflow", "-2.02", "2026-12-08T01:57:31.590927Z"),
                    ("commission", "-0.12426065", "2026-12-08T01:57:31.590980Z"),
                ])]
        return [12,13], [lane.copy(),lane.copy()], legs, rows, 42
    def test_actual_receipt_shape(self):
        result = report(*self.fixture())
        self.assertEqual(result["BTC"]["posted_net_e8"], -231711237)
        self.assertEqual(result["ETH"]["posted_net_e8"], 0)
    def test_missing_commission_blocks_net(self):
        products, lanes, legs, rows, account = self.fixture()
        self.assertNotIn("BTC", report(products, lanes, legs, rows[:-1], account))
    def test_open_exposure_blocks_net(self):
        products, lanes, legs, rows, account = self.fixture()
        lanes[0]["owned"] = 5
        self.assertNotIn("BTC", report(products, lanes, legs, rows, account))
    def test_unknown_cost_blocks_net(self):
        products, lanes, legs, rows, account = self.fixture()
        rows[0]["transaction_type"] = "unknown"
        self.assertNotIn("BTC", report(products, lanes, legs, rows, account))
    def test_duplicate_rows_fail_closed(self):
        products, lanes, legs, rows, account = self.fixture()
        with self.assertRaises(ValueError):
            report(products, lanes, legs, rows + [rows[0]], account)

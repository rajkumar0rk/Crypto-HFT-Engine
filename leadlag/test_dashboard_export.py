import json
import tempfile
import unittest
from pathlib import Path
from dashboard_export import demo_execution

class DemoEntryCounts(unittest.TestCase):
    def test_receipt_based_entries(self):
        now=1800000000
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/"data").mkdir()
            path=root/"data/demo-execution-status.json"
            lane=dict(owned_lots=0,pending=False,halted=False)
            status=dict(mode="demo_execution",state="ready_no_intent",orders_enabled=True,
                        updated_ns=now*10**9,lanes=[lane,lane],
                        accounting={"assets":[
                            dict(asset="BTC",closed_receipt_pairs=3,entry_receipt_retained=True),
                            dict(asset="ETH",closed_receipt_pairs=0,entry_receipt_retained=False)]})
            path.write_text(json.dumps(status))
            report=demo_execution(root,now)
            self.assertEqual(report["lanes"]["BTC"]["entries"],4)
            self.assertEqual(report["lanes"]["ETH"]["entries"],0)
            status["accounting"]["assets"][0]["entry_receipt_retained"]=False
            path.write_text(json.dumps(status))
            self.assertEqual(demo_execution(root,now)["lanes"]["BTC"]["entries"],3)
            del status["accounting"]["assets"][0]["entry_receipt_retained"]
            path.write_text(json.dumps(status))
            self.assertIsNone(demo_execution(root,now)["lanes"]["BTC"]["entries"])
            self.assertFalse(demo_execution(root,now+21)["available"])
            status["state"]="cycle_error"
            status["orders_enabled"]=False
            status["status_heartbeat_ns"]=(now+21)*10**9
            path.write_text(json.dumps(status))
            self.assertTrue(demo_execution(root,now+21)["available"])
            self.assertFalse(demo_execution(root,now+21)["orders_enabled"])
            status["state"]="waiting_for_exchange"
            status["updated_ns"]=(now+21)*10**9
            status["lanes"][0]["exchange_trading_status"]="disrupted_cancel_only"
            status["lanes"][0]["exchange_status_observed_ns"]=(now+21)*10**9
            path.write_text(json.dumps(status))
            self.assertEqual(demo_execution(root,now+21)["lanes"]["BTC"]["exchange_trading_status"],"disrupted_cancel_only")

    def test_startup_retry_is_visible_without_inventing_trade_state(self):
        now=1800000000
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            (root/"data").mkdir()
            path=root/"data/demo-execution-status.json"
            status=dict(mode="demo_execution",state="startup_retry",orders_enabled=False,
                        diagnostic="startup_reader_profile_request_failed",updated_ns=now*10**9)
            path.write_text(json.dumps(status))
            report=demo_execution(root,now)
            self.assertTrue(report["available"])
            self.assertEqual(report["state"],"startup_retry")
            self.assertEqual(report["diagnostic"],"startup_reader_profile_request_failed")
            self.assertFalse(report["orders_enabled"])
            self.assertEqual(report["lanes"],{})
            self.assertFalse(demo_execution(root,now+21)["available"])
            status["orders_enabled"]=True
            path.write_text(json.dumps(status))
            self.assertFalse(demo_execution(root,now)["available"])

    def test_posted_net_requires_current_receipt_signature(self):
        now=1800000000
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/"data").mkdir()
            p=root/"data/demo-execution-status.json"
            s=dict(mode="demo_execution",state="ready_no_intent",orders_enabled=True,updated_ns=now*10**9,
                lanes=[dict(owned_lots=0,pending=False,halted=False)]*2,
                accounting={"assets":[dict(asset="BTC",closed_receipt_pairs=1,entry_receipt_retained=False,gross_e8=-202000000,reported_commission_e8=24959392)]})
            p.write_text(json.dumps(s))
            (root/"data/demo-settlement.json").write_text(json.dumps(dict(mode="demo_wallet_posted_settlement",updated_ns=now*10**9,
                assets={"BTC":dict(closed_receipt_pairs=1,gross_e8=-202000000,reported_commission_e8=24959392,funding_e8=-4751845,posted_net_e8=-231711237)})))
            self.assertEqual(demo_execution(root,now)["lanes"]["BTC"]["posted_net_usd"],-2.31711237)
            s["accounting"]["assets"][0]["closed_receipt_pairs"]=2;p.write_text(json.dumps(s))
            self.assertIsNone(demo_execution(root,now)["lanes"]["BTC"]["posted_net_usd"])

if __name__=="__main__":
    unittest.main()

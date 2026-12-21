import json
import tempfile
import unittest
from pathlib import Path
from dashboard_export import demo_execution,native_rows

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

    def test_btc_reporting_baseline_preserves_lifetime_and_future_trades(self):
        now=1800000000
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/"data").mkdir()
            p=root/"data/demo-execution-status.json"
            s=dict(mode="demo_execution",state="ready_no_intent",orders_enabled=True,updated_ns=now*10**9,
                lanes=[dict(owned_lots=0,pending=False,halted=False)]*2,
                accounting={"assets":[dict(asset="BTC",closed_receipt_pairs=1,entry_receipt_retained=False,gross_e8=-202000000,reported_commission_e8=24959392),
                dict(asset="ETH",closed_receipt_pairs=0,entry_receipt_retained=False,gross_e8=0,reported_commission_e8=0)]})
            a=dict(closed_receipt_pairs=1,gross_e8=-202000000,reported_commission_e8=24959392,funding_e8=-4751845,posted_net_e8=-231711237)
            settle=root/"data/demo-settlement.json"
            p.write_text(json.dumps(s))
            settle.write_text(json.dumps(dict(mode="demo_wallet_posted_settlement",updated_ns=now*10**9,assets={"BTC":a})))
            (root/"data/demo-reporting-baseline.json").write_text(json.dumps(dict(mode="demo_reporting_baseline_v1",assets={"BTC":dict(a,reset_ns=now*10**9)})))
            v=demo_execution(root,now)["lanes"]
            self.assertEqual((v["BTC"]["entries"],v["BTC"]["closed"],v["BTC"]["posted_net_usd"],v["BTC"]["lifetime_closed"]),(0,0,0,1))
            self.assertEqual(v["ETH"]["entries"],0)
            a.update(closed_receipt_pairs=2,gross_e8=-102000000,reported_commission_e8=34959392,posted_net_e8=-141711237)
            s["accounting"]["assets"][0].update(closed_receipt_pairs=2,gross_e8=-102000000,reported_commission_e8=34959392)
            p.write_text(json.dumps(s));settle.write_text(json.dumps(dict(mode="demo_wallet_posted_settlement",updated_ns=now*10**9,assets={"BTC":a})))
            v=demo_execution(root,now)["lanes"]["BTC"]
            self.assertEqual((v["entries"],v["closed"],v["posted_net_usd"],v["lifetime_closed"]),(1,1,0.9,2))

    def test_idle_monitoring_is_armed_but_not_order_authorized(self):
        now=1800000000
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/"data").mkdir()
            lane=dict(owned_lots=0,pending=False,halted=False)
            (root/"data/demo-execution-status.json").write_text(json.dumps(dict(mode="demo_execution",state="idle_monitoring",
                updated_ns=now*10**9,write_armed=True,orders_enabled=False,lanes=[lane,lane])))
            v=demo_execution(root,now)
            self.assertTrue(v["available"])
            self.assertTrue(v["write_armed"])
            self.assertFalse(v["orders_enabled"])
            self.assertEqual(v["state"],"idle_monitoring")


class NativePaperDashboard(unittest.TestCase):
    def test_native_paper_uses_live_matched_allocation_not_retired_values(self):
        now=1800000000
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/"public").mkdir()
            asset=lambda name:dict(asset=name,entries=2,closed=1,wins=1,known_net_micro=125000,
                unknown_trades=0,cash_micro=10125000,position=None,missing_funding=0,halted=False,
                mark_fresh=(name=="BTC"),funding_fresh=(name=="BTC"),terms_fresh=(name=="BTC"))
            paper=dict(authoritative=True,journal_failed=False,orders_enabled=False,
                strategy="leadlag-b-1667-paper",initial_capital_usd_per_asset=10,
                lots_per_asset=1,leverage=10,entry_gap_pct=0.1667,exit_gap_pct=0.041675,
                assets=[asset("BTC"),asset("ETH")])
            (root/"public/status.json").write_text(json.dumps(dict(updated_ms=now*1000,
                native_leadlag=dict(paper_shadow=paper))))
            rows=native_rows(root,now)
            btc,eth=rows
            self.assertEqual((btc["capital"],btc["lots"],btc["leverage"]),(10.0,1,10))
            self.assertEqual((btc["entry_gap_pct"],btc["exit_gap_pct"]),(0.1667,0.041675))
            self.assertEqual(btc["paper_state"],"ready")
            self.assertEqual(eth["paper_state"],"inactive")
            self.assertEqual(btc["exchange_orders_submitted"],0)
            self.assertFalse(btc["actual_exchange_fills"])

    def test_native_paper_rejects_future_or_stale_collector_status(self):
        now=1800000000
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);(root/"public").mkdir()
            paper=dict(authoritative=True,journal_failed=False,orders_enabled=False,
                initial_capital_usd_per_asset=10,lots_per_asset=1,leverage=10,
                strategy="leadlag-b-1667-paper",assets=[])
            path=root/"public/status.json"
            path.write_text(json.dumps(dict(updated_ms=(now+1)*1000,native_leadlag=dict(paper_shadow=paper))))
            with self.assertRaises(ValueError):native_rows(root,now)
            path.write_text(json.dumps(dict(updated_ms=(now-11)*1000,native_leadlag=dict(paper_shadow=paper))))
            with self.assertRaises(ValueError):native_rows(root,now)

if __name__=="__main__":
    unittest.main()

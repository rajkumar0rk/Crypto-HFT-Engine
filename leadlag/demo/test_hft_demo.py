import tempfile,time,threading,unittest
from pathlib import Path
from unittest.mock import Mock
from lead_lag_demo_orders import DEMO,DemoSession,IntentJournal,SafetyError,verify_account,order_payload
from hft_local_signals import LocalSignals
class Tests(unittest.TestCase):
    def test_production_rejected(self):
        with self.assertRaises(SafetyError):DemoSession().get("https://api.india.delta.exchange/v2/profile")
    def test_wrong_account(self):
        api=Mock();api.account_identity.return_value={"user_id":"1","margin_mode":"isolated"}
        with self.assertRaises(SafetyError):verify_account(api,"2","1","3")
    def test_unknown_write_not_retried(self):
        with tempfile.TemporaryDirectory() as d:
            j=IntentJournal(Path(d)/"journal.db","2",1)
            api=Mock();api.conf.base_url=DEMO;api.place_order.side_effect=TimeoutError()
            with self.assertRaises(TimeoutError):j.submit(api,1,"OPEN_LONG",0)
            with self.assertRaises(SafetyError):j.submit(api,1,"OPEN_LONG",0)
            self.assertEqual(api.place_order.call_count,1);j.db.close()
    def test_reduce_only_exit(self):
        self.assertTrue(order_payload(1,"CLOSE_LONG",5,"x")["reduce_only"])
        self.assertFalse(order_payload(1,"OPEN_LONG",0,"x")["reduce_only"])
    def test_stale_signal(self):
        s=LocalSignals(threading.Event(),Mock());s.values["BTC"]=(time.time()-1,{})
        self.assertEqual(s.snapshot("BTC",time.time()),{})
if __name__=="__main__":unittest.main()

import sys,unittest
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parent/"upstream"))
import lead_lag as btc,eth_lead_lag as eth
from paper_execution_ledger import Quote
class Rules(unittest.TestCase):
    def test_b_only(self):
        for m in (btc,eth):self.assertEqual(m.LANES,(m.LIVE,))
    def test_btc_entry_exit(self):
        self.assertEqual(btc.action(0,100,101),"OPEN_LONG")
        self.assertEqual(btc.action(0,-101,-100),"OPEN_SHORT")
        self.assertEqual(btc.action(1,24,25),"CLOSE_LONG")
        self.assertEqual(btc.action(-1,-25,-24),"CLOSE_SHORT")
    def test_eth_entry_exit(self):
        self.assertEqual(eth.action(0,.00125,.002),"OPEN_LONG")
        self.assertEqual(eth.action(0,-.002,-.00125),"OPEN_SHORT")
        self.assertEqual(eth.action(1,.0002,.0003125),"CLOSE_LONG")
        self.assertEqual(eth.action(-1,-.0003125,-.0002),"CLOSE_SHORT")
    def test_age_and_size(self):
        q=Quote(10,10,100,101,5,5)
        self.assertIsNone(btc.live_signal(q,q,13))
        self.assertIsNone(q.fill(1,6,10))
        self.assertEqual(q.fill(1,5,10),101)
if __name__=="__main__":unittest.main()

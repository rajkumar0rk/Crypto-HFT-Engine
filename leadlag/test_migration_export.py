import json,sqlite3,tempfile,unittest
from pathlib import Path
from migration_export import export,digest
class MigrationTest(unittest.TestCase):
    def fixture(self,root,asset,open_position=False):
        path=root/"leadlag-state"/(asset+"-lead-lag");path.mkdir(parents=True)
        lane=asset.upper()+"-LEAD-LAG-L1"
        with sqlite3.connect(path/"lead_lag.sqlite3") as db:
            db.executescript("CREATE TABLE lanes(id TEXT PRIMARY KEY,cursor INTEGER,config TEXT,state TEXT);CREATE TABLE events(id INTEGER PRIMARY KEY,lane TEXT,at REAL,kind TEXT,payload TEXT);")
            cfg=dict(capital=100.,leverage=10.,qty=.005 if asset=="btc" else .05,contracts=5)
            state=dict(cash=100.25 if not open_position else 100.15,position={"entry":50000} if open_position else None,closed=1,unfilled=0,missing_funding=0)
            db.execute("INSERT INTO lanes VALUES(?,?,?,?)",(lane,3,json.dumps(cfg),json.dumps(state)))
            db.execute("INSERT INTO events VALUES(1,?,1,'modeled_entry','{}')",(lane,))
            db.execute("INSERT INTO events VALUES(2,?,2,'modeled_trade_closed',?)",(lane,json.dumps({"net_usd":.25})))
            if open_position:db.execute("INSERT INTO events VALUES(3,?,3,'modeled_entry','{}')",(lane,))
    def test_preserves_history_and_balance(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);self.fixture(root,"btc");self.fixture(root,"eth")
            dest=root/"stage";m=export(root,dest)
            self.assertTrue(m["flat_cutover_eligible"]);self.assertFalse(m["authoritative"])
            for row in m["lanes"]:
                self.assertEqual(row["cash_micro"],100250000);self.assertEqual(row["known_net_micro"],250000)
                self.assertEqual(row["history_sha256"],digest(dest/(row["asset"].lower()+".events.jsonl")))
            with self.assertRaises(FileExistsError):export(root,dest)
    def test_open_position_blocks_cutover(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);self.fixture(root,"btc",True);self.fixture(root,"eth")
            m=export(root,root/"stage");self.assertFalse(m["flat_cutover_eligible"]);self.assertFalse(m["lanes"][0]["flat"])

import json,sqlite3,tempfile,unittest
from pathlib import Path
from paper_history import refresh,page,native_trade

class History(unittest.TestCase):
    def test_full_native_and_legacy_pagination_stable_snapshot(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);native=root/"data/native-paper";native.mkdir(parents=True);(root/"m8-final").mkdir()
            (native/"active").touch()
            (native/"manifest.json").write_text(json.dumps({"lanes":[{"asset":"BTC","closed":2},{"asset":"ETH","closed":2}]}))
            for a in ("BTC","ETH"):
                with sqlite3.connect(root/"m8-final"/(a.lower()+".sqlite3")) as db:
                    db.execute("CREATE TABLE events(id INTEGER,at REAL,payload TEXT,lane TEXT,kind TEXT)")
                    db.executemany("INSERT INTO events VALUES(?,?,?,?,?)",[(i,i,"{}",a+"-LEAD-LAG-L1","modeled_trade_closed") for i in range(2)])
            counts=[2,2]
            def write(seq,asset=None):
                t=None
                if asset is not None:
                    counts[asset]+=1;t=dict(side="Long",entry_at=seq*10**9,exit_at=(seq+10)*10**9,entry=1000000,exit=2000000,gross_micro=1,fees_micro=1,funding_micro=None,net_micro=None,risk_exit=False)
                (native/f"{seq:020}.paper.json").write_text(json.dumps(dict(seq=seq,lanes=[dict(closed=x) for x in counts],asset=asset,trade=t)))
            write(0)
            for i in range(1,106):write(i,i%2)
            self.assertEqual(sum(refresh(root).values()),109)
            first=page(root);self.assertEqual(first["total"],109);self.assertEqual(len(first["trades"]),10)
            write(106,0);refresh(root)
            second=page(root,page_number=2,snapshot=first["snapshot"])
            self.assertEqual(second["total"],109)
            self.assertFalse({(t["asset"],t["id"]) for t in first["trades"]}&{(t["asset"],t["id"]) for t in second["trades"]})
            self.assertEqual(page(root)["total"],110)
            self.assertEqual(page(root,"BTC",1,25)["total"],counts[0])
            last=page(root,page_number=11);self.assertEqual(len(last["trades"]),10)
            self.assertEqual(page(root,page_number=12)["trades"],[])
            with self.assertRaises(ValueError):page(root,size=1000)

    def test_native_history_reports_one_lot_quantity(self):
        trade=dict(side="Long",entry_at=1_000_000_000,exit_at=2_000_000_000,
                   entry=100_000_000,exit=101_000_000,gross_micro=1000,fees_micro=50,
                   funding_micro=0,net_micro=950,risk_exit=False)
        btc=native_trade(7,"BTC",trade)
        eth=native_trade(8,"ETH",trade)
        self.assertEqual((btc["lots"],btc["quantity"]),(1,.001))
        self.assertEqual((eth["lots"],eth["quantity"]),(1,.01))
if __name__=="__main__":unittest.main()

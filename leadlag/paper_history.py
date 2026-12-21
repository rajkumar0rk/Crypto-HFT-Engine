"""Incremental, rebuildable index of immutable paper trades. Never changes ledgers."""
import json,sqlite3
from contextlib import closing
from pathlib import Path

ASSETS=("BTC","ETH")
FIELDS=("entry_at","side","entry","exit","quantity","gross_usd","entry_fee_usd","exit_fee_usd","funding_usd","net_usd","reason","exit_delay_s")

def index_path(root):return root/"data/paper-history-index.sqlite3"
def readonly(path):
    return sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True,timeout=.5)

def native_trade(seq,asset,t):
    # Native cutover paper uses one Delta contract per asset. Legacy SQLite
    # rows retain their historical five-lot quantities in refresh().
    return dict(id="native-"+str(seq),asset=asset,side=1 if t["side"]=="Long" else -1,lots=1,quantity=.001 if asset=="BTC" else .01,
        entry_at=t["entry_at"]/1e9,exit_at=t["exit_at"]/1e9,entry=t["entry"]/1e6,exit=t["exit"]/1e6,
        gross_usd=t["gross_micro"]/1e6,entry_fee_usd=None,exit_fee_usd=None,fees_usd=t["fees_micro"]/1e6,
        funding_usd=None if t["funding_micro"] is None else t["funding_micro"]/1e6,net_usd=None if t["net_micro"] is None else t["net_micro"]/1e6,
        reason="risk_exit" if t["risk_exit"] else "spread_exit",exit_delay_s=None)

def insert(db,t):
    db.execute("INSERT INTO trades(asset,trade_id,exit_at,payload) VALUES(?,?,?,?)",(t["asset"],t["id"],t["exit_at"],json.dumps(t,allow_nan=False,separators=(",",":"))))

def refresh(root):
    if not (root/"data/native-paper/active").is_file():raise ValueError("native history not active")
    with closing(sqlite3.connect(index_path(root),timeout=2)) as db, db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript("""CREATE TABLE IF NOT EXISTS trades(asset TEXT NOT NULL,trade_id TEXT NOT NULL,exit_at REAL NOT NULL,payload TEXT NOT NULL,UNIQUE(asset,trade_id));
        CREATE INDEX IF NOT EXISTS history_time ON trades(exit_at DESC,trade_id DESC);
        CREATE INDEX IF NOT EXISTS history_asset_time ON trades(asset,exit_at DESC,trade_id DESC);
        CREATE TABLE IF NOT EXISTS cursor(id INTEGER PRIMARY KEY CHECK(id=1),next_seq INTEGER NOT NULL,btc_closed INTEGER NOT NULL,eth_closed INTEGER NOT NULL);""")
        db.execute("BEGIN IMMEDIATE")
        cursor=db.execute("SELECT next_seq,btc_closed,eth_closed FROM cursor WHERE id=1").fetchone()
        if cursor is None:
            manifest=json.loads((root/"data/native-paper/manifest.json").read_text())
            counts=[]
            for asset,lane in zip(ASSETS,manifest["lanes"]):
                if lane["asset"]!=asset:raise ValueError("legacy asset mismatch")
                with closing(readonly(root/"m8-final"/(asset.lower()+".sqlite3"))) as legacy:
                    count=0
                    for eid,at,payload in legacy.execute("SELECT id,at,payload FROM events WHERE lane=? AND kind='modeled_trade_closed' ORDER BY id",(asset+"-LEAD-LAG-L1",)):
                        x=json.loads(payload)
                        insert(db,dict(id="legacy-"+str(eid),asset=asset,exit_at=at,lots=5,**{k:x.get(k) for k in FIELDS}))
                        count+=1
                if count!=lane["closed"]:raise ValueError("legacy count mismatch")
                counts.append(count)
            seq=0
        else:seq,*counts=cursor
        # Incremental direct lookup, no directory-wide scan. A concurrent writer
        # may have created a partially written last file; retry on next export.
        for _ in range(5000):
            p=root/"data/native-paper"/f"{seq:020}.paper.json"
            try:r=json.loads(p.read_text())
            except (FileNotFoundError,json.JSONDecodeError):break
            if r["seq"]!=seq:raise ValueError("native sequence mismatch")
            expected=counts.copy()
            if r["trade"] is not None:
                a=r["asset"]
                if type(a) is not int or not 0<=a<2:raise ValueError("invalid native asset")
                expected[a]+=1
                insert(db,native_trade(seq,ASSETS[a],r["trade"]))
            if [l["closed"] for l in r["lanes"]]!=expected:raise ValueError("native count mismatch")
            counts=expected;seq+=1
        db.execute("INSERT INTO cursor VALUES(1,?,?,?) ON CONFLICT(id) DO UPDATE SET next_seq=excluded.next_seq,btc_closed=excluded.btc_closed,eth_closed=excluded.eth_closed",(seq,*counts))
        return dict(zip(ASSETS,counts))

def page(root,asset="ALL",page_number=1,size=10,snapshot=None):
    if asset not in ("ALL",*ASSETS) or type(page_number) is not int or not 1<=page_number<=1000000 or type(size) is not int or size not in (10,25,50):raise ValueError("invalid page")
    if snapshot is not None and (type(snapshot) is not int or not 0<=snapshot<=9223372036854775807):raise ValueError("invalid snapshot")
    with closing(readonly(index_path(root))) as db:
        db.execute("BEGIN")
        maximum=db.execute("SELECT coalesce(max(rowid),0) FROM trades").fetchone()[0]
        if snapshot is None:snapshot=maximum
        if snapshot>maximum:raise ValueError("invalid snapshot")
        where="rowid<=?";args=[snapshot]
        if asset!="ALL":where+=" AND asset=?";args.append(asset)
        total=db.execute("SELECT count(*) FROM trades WHERE "+where,args).fetchone()[0]
        trades=[json.loads(r[0]) for r in db.execute("SELECT payload FROM trades WHERE "+where+" ORDER BY exit_at DESC,trade_id DESC,asset ASC LIMIT ? OFFSET ?",[*args,size,(page_number-1)*size])]
        return dict(asset=asset,page=page_number,page_size=size,total=total,total_pages=(total+size-1)//size,snapshot=snapshot,trades=trades)

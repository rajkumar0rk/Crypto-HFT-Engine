"""Read-only, transaction-consistent legacy BTC/ETH paper migration staging.

No private API or order client. Never overwrite source or destination. The
legacy process may run during staging; the result is NOT a cutover checkpoint.
A final export requires stopped legacy writers and both positions flat.
"""
import argparse, hashlib, json, os, sqlite3, time
from decimal import Decimal, ROUND_HALF_EVEN
from pathlib import Path

def micro(x):
    if x is None:
        return None
    n=Decimal(str(x))
    if not n.is_finite(): raise ValueError("non-finite accounting field")
    return int((n*1_000_000).to_integral_value(rounding=ROUND_HALF_EVEN))

def digest(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda:f.read(1024*1024),b""):h.update(block)
    return h.hexdigest()

def snapshot(root,dest,asset):
    lane=asset.upper()+"-LEAD-LAG-L1"
    source=root/"leadlag-state"/(asset+"-lead-lag")/"lead_lag.sqlite3"
    if not source.is_file():raise ValueError("legacy ledger absent")
    target=dest/(asset+".sqlite3")
    src=sqlite3.connect(source.resolve().as_uri()+"?mode=ro",uri=True,timeout=5)
    try:
        with sqlite3.connect(target) as copy:src.backup(copy,pages=128,sleep=.01)
    finally:src.close()
    db=sqlite3.connect(target.resolve().as_uri()+"?mode=ro",uri=True)
    try:
        if db.execute("PRAGMA quick_check").fetchall()!=[("ok",)]:raise ValueError("backup integrity check failed")
        rows=db.execute("SELECT id,cursor,config,state FROM lanes").fetchall()
        if len(rows)!=1 or rows[0][0]!=lane:raise ValueError("unexpected lane identity")
        _,cursor,cfg,state=rows[0];cfg=json.loads(cfg);state=json.loads(state)
        expected_qty=.005 if asset=="btc" else .05
        if cfg!={"capital":100.0,"leverage":10.0,"qty":expected_qty,"contracts":5}:raise ValueError("legacy config mismatch")
        entries=closed=wins=unknown=0;net=Decimal(0);last=0
        history=dest/(asset+".events.jsonl")
        with history.open("x") as f:
            for eid,at,kind,payload in db.execute("SELECT id,at,kind,payload FROM events WHERE lane=? ORDER BY id",(lane,)):
                if eid<=last:raise ValueError("event order invalid")
                last=eid;p=json.loads(payload)
                f.write(json.dumps({"id":eid,"at":at,"kind":kind,"payload":p},allow_nan=False,separators=(",",":"))+"\n")
                if kind=="modeled_entry":entries+=1
                if kind=="modeled_trade_closed":
                    closed+=1;v=p.get("net_usd")
                    if v is None:unknown+=1
                    else:
                        v=Decimal(str(v));net+=v;wins+=int(v>0)
            f.flush();os.fsync(f.fileno())
        if closed!=state["closed"] or entries-closed!=int(state["position"] is not None):raise ValueError("ledger counters mismatch")
        cash=micro(state["cash"])
        flat=state["position"] is None
        if flat and cash is not None and unknown==0 and abs(cash-(100_000_000+micro(net)))>1:raise ValueError("cash and history disagree")
        return {"asset":asset.upper(),"lane":lane,"cursor":cursor,"last_event":last,"config":cfg,"legacy_state":state,
            "flat":flat,"cash_micro":cash,"entries":entries,"closed":closed,"wins":wins,"known_net_micro":micro(net),
            "unknown_trades":unknown,"missing_funding":state["missing_funding"],"unfilled":state["unfilled"],
            "sqlite_sha256":digest(target),"history_sha256":digest(history)}
    finally:db.close()

def export(root,dest):
    os.umask(0o077);dest.mkdir(mode=0o700,parents=False,exist_ok=False)
    rows=[snapshot(root,dest,a) for a in ("btc","eth")]
    manifest={"version":1,"mode":"read_only_staging","created_ns":time.time_ns(),"lanes":rows,
        "flat_cutover_eligible":all(r["flat"] for r in rows),"authoritative":False}
    with (dest/"manifest.json").open("x") as f:
        json.dump(manifest,f,allow_nan=False,separators=(",",":"));f.flush();os.fsync(f.fileno())
    for path in dest.iterdir():
        with path.open("rb") as f:os.fsync(f.fileno())
    fd=os.open(dest,os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)
    return manifest

if __name__=="__main__":
    p=argparse.ArgumentParser();p.add_argument("root",type=Path);p.add_argument("destination",type=Path);a=p.parse_args()
    m=export(a.root,a.destination)
    print(json.dumps({"mode":m["mode"],"flat_cutover_eligible":m["flat_cutover_eligible"],
        "lanes":[{k:r[k] for k in ("asset","entries","closed","flat","cash_micro","unknown_trades","last_event")} for r in m["lanes"]]}))

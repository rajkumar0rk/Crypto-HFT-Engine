"""Read-only status export for the authenticated HFT dashboard."""
import json,os,sqlite3,time,urllib.request,sys
from pathlib import Path

def read_health(port):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health",timeout=2) as f:
        return json.load(f)

def snapshot(root,asset,port,now):
    name=asset.upper()+"-LEAD-LAG-L1"
    h=read_health(port)
    assert h["paper_only"] is True and h["trading_enabled"] is False
    row=next(x for x in h["lanes"] if x["id"]==name)
    market=h["market"];connected=h["connected"]
    fresh=lambda k,n: isinstance(market.get(k),(int,float)) and 0<=market[k]<=n
    ready=(connected.get("binance_book") is True and connected.get("delta") is True
        and connected.get("delta_funding") is True and h.get("latest_live") is not None
        and 0<=h.get("loop_age_s",999)<=1 and fresh("quote_age_s",2)
        and fresh("mark_age_s",5) and fresh("funding_age_s",300)
        and fresh("product_age_s",600) and (market.get("next_funding_at") or 0)>now)
    path=root/"leadlag-state"/(asset+"-lead-lag")/"lead_lag.sqlite3"
    db=sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True,timeout=.5)
    try:
        db.execute("PRAGMA query_only=ON")
        stats=db.execute("""SELECT count(*),coalesce(sum(CASE WHEN json_extract(payload,'$.net_usd')>0 THEN 1 ELSE 0 END),0),
          sum(json_extract(payload,'$.net_usd')),coalesce(sum(CASE WHEN json_extract(payload,'$.net_usd') IS NULL THEN 1 ELSE 0 END),0)
          FROM events WHERE lane=? AND kind='modeled_trade_closed'""",(name,)).fetchone()
        entries=db.execute("SELECT count(*) FROM events WHERE lane=? AND kind='modeled_entry'",(name,)).fetchone()[0]
        history=[]
        for eid,closed_at,payload in db.execute("SELECT id,at,payload FROM events WHERE lane=? AND kind='modeled_trade_closed' ORDER BY id DESC LIMIT 100",(name,)):
            p=json.loads(payload)
            history.append(dict(id=eid,asset=asset.upper(),exit_at=closed_at,lots=h["config"]["contracts"],
                **{k:p.get(k) for k in ("entry_at","side","entry","exit","quantity","gross_usd","entry_fee_usd","exit_fee_usd","funding_usd","net_usd","reason","exit_delay_s")}))
    finally:db.close()
    sd=sqlite3.connect((root/"leadlag-state"/(asset+"-execution-shadow.sqlite3")).resolve().as_uri()+"?mode=ro",uri=True,timeout=.5)
    try:
        sd.execute("PRAGMA query_only=ON")
        counts=dict(sd.execute("SELECT kind,count(*) FROM intents GROUP BY kind").fetchall())
    finally:sd.close()
    return dict(asset=asset.upper(),strategy=name,capital=h["config"]["starting_capital_usd"],lots=h["config"]["contracts"],
        leverage=h["config"]["leverage"],entry_threshold=h["entry_spread"],exit_threshold=h["exit_spread"],
        paper_state="ready" if ready else "waiting-for-market-evidence",market=market,connected=connected,
        entries=entries,closed=stats[0],wins=stats[1],closed_net_usd=stats[2] if stats[0] else 0,
        history=history,history_limit=100,unknown_net_trades=stats[3],cash=row["cash"],position=row["position"],unfilled=row["unfilled"],
        missing_funding=row["missing_funding"],latest_live=h["latest_live"],shadow_intents=counts,
        order_state="shadow-only",exchange_orders_submitted=0,actual_exchange_fills=False,
        actual_exchange_funding=False,errors=h["errors"])

def export(root):
    now=time.time();rows=[]
    for asset,port in (("btc",18774),("eth",18775)):
        try:rows.append(snapshot(root,asset,port,now))
        except Exception as exc:rows.append(dict(asset=asset.upper(),paper_state="unavailable",order_state="disabled",error=type(exc).__name__))
    data=dict(updated_ms=int(now*1000),strategies=rows,execution="paper and shadow only",actual_order_submission_enabled=False)
    target=root/"public"/"leadlag.json";tmp=target.with_suffix(".tmp")
    with tmp.open("w") as f:json.dump(data,f,allow_nan=False);f.flush();os.fsync(f.fileno())
    os.replace(tmp,target)
    return data
if __name__=="__main__":
    root=Path(sys.argv[1]);print(json.dumps(export(root),allow_nan=False))

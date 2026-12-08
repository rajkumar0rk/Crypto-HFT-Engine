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

def native_rows(root,now):
    # The original SQLite archive remains immutable and authoritative for
    # pre-cutover history. Native state owns only subsequent transitions.
    s=json.loads((root/"public/status.json").read_text())
    n=s["native_leadlag"]["paper_shadow"]
    if not n["authoritative"] or n["journal_failed"] or now-s["updated_ms"]/1000>10:
        raise ValueError("native ledger unavailable or stale")
    out=[]
    for p in n["assets"]:
        asset=p["asset"];name=asset+"-LEAD-LAG-L1";qty=.005 if asset=="BTC" else .05
        db=sqlite3.connect((root/"m8-final"/(asset.lower()+".sqlite3")).resolve().as_uri()+"?mode=ro",uri=True,timeout=.5)
        try:
            history=[]
            for eid,at,payload in db.execute("SELECT id,at,payload FROM events WHERE lane=? AND kind='modeled_trade_closed' ORDER BY id DESC LIMIT 100",(name,)):
                x=json.loads(payload)
                history.append(dict(id="legacy-"+str(eid),asset=asset,exit_at=at,lots=5,**{k:x.get(k) for k in ("entry_at","side","entry","exit","quantity","gross_usd","entry_fee_usd","exit_fee_usd","funding_usd","net_usd","reason","exit_delay_s")}))
            count=db.execute("SELECT count(*) FROM events WHERE lane=? AND kind='modeled_trade_closed'",(name,)).fetchone()[0]
            if count!=p["legacy_closed"]:raise ValueError("legacy history counter mismatch")
        finally:db.close()
        for t in p["native_history"]:
            history.append(dict(id="native-"+str(t["exit_at"]),asset=asset,side=1 if t["side"]=="Long" else -1,lots=5,quantity=qty,
                entry_at=t["entry_at"]/1e9,exit_at=t["exit_at"]/1e9,entry=t["entry"]/1e6,exit=t["exit"]/1e6,
                gross_usd=t["gross_micro"]/1e6,entry_fee_usd=None,exit_fee_usd=None,fees_usd=t["fees_micro"]/1e6,
                funding_usd=None if t["funding_micro"] is None else t["funding_micro"]/1e6,net_usd=None if t["net_micro"] is None else t["net_micro"]/1e6,
                reason="risk_exit" if t["risk_exit"] else "spread_exit",exit_delay_s=None))
        history.sort(key=lambda x:x["exit_at"],reverse=True);history=history[:100]
        if len(history)!=min(p["closed"],100):raise ValueError("combined history count mismatch")
        pos=p["position"]
        if pos:pos=dict(side=1 if pos["side"]=="Long" else -1,entry=pos["entry"]/1e6,margin=pos["margin"]/1e6)
        out.append(dict(asset=asset,strategy=name,capital=100,lots=5,leverage=10,paper_state="halted" if p["halted"] else "ready" if all(p[k] for k in ("mark_fresh","funding_fresh","terms_fresh")) else "waiting-for-market-evidence",
            entries=p["entries"],closed=p["closed"],wins=p["wins"],closed_net_usd=p["known_net_micro"]/1e6,unknown_net_trades=p["unknown_trades"],history=history,
            cash=None if p["cash_micro"] is None else p["cash_micro"]/1e6,position=pos,missing_funding=p["missing_funding"],
            order_state="disabled",actual_exchange_fills=False,actual_exchange_funding=False,exchange_orders_submitted=0,source="native_rust"))
    return out

def demo_execution(root,now):
    # Export only whitelisted aggregate status; never copy private journals,
    # exchange order IDs, account identifiers, or environment values.
    empty=dict(available=False,state="unavailable",write_armed=None,orders_enabled=None,lanes={},ws_ready=False)
    try:
        s=json.loads((root/"data/demo-execution-status.json").read_text())
        heartbeat=s.get("status_heartbeat_ns",s["updated_ns"]) if s["state"]=="cycle_error" else s["updated_ns"]
        age=now-heartbeat/1e9
        if s["mode"]!="demo_execution" or not 0<=age<=20:
            return dict(empty,state="stale")
        # Startup status is useful even before journal ownership is recovered.
        # Never invent a zero entry count, a flat position, or a nonpending order.
        if s["state"] in ("connecting","startup_retry","startup_failed"):
            if s["orders_enabled"] is not False:return empty
            diagnostic=s.get("diagnostic")
            if not isinstance(diagnostic,str) or len(diagnostic)>96 or not all(c.isascii() and (c.islower() or c.isdigit() or c=="_") for c in diagnostic):
                diagnostic=None
            return dict(empty,available=True,state=s["state"],orders_enabled=False,
                        updated_ms=int(heartbeat/1e6),snapshot_updated_ms=int(s["updated_ns"]/1e6),diagnostic=diagnostic)
        states={"connecting","ready_no_intent","idle_monitoring","waiting_for_market","waiting_for_exchange","waiting_for_recovery","unknown_reconcile","submitted_not_fill","reconciled","cycle_error","halted"}
        if s["state"] not in states or not isinstance(s["orders_enabled"],bool):
            return empty
        lanes=s["lanes"]
        if len(lanes)!=2: return empty
        accounting={a["asset"]:a for a in s.get("accounting",{}).get("assets",[])}
        settlement={}
        try:
            a=json.loads((root/"data/demo-settlement.json").read_text())
            if a["mode"]=="demo_wallet_posted_settlement" and 0<=now-a["updated_ns"]/1e9<=180:
                settlement=a["assets"]
        except (OSError, ValueError, TypeError, KeyError):
            pass
        baseline={}
        try:
            b=json.loads((root/"data/demo-reporting-baseline.json").read_text())
            if b["mode"]=="demo_reporting_baseline_v1":baseline=b["assets"]
        except FileNotFoundError:
            pass
        out={}
        for asset,lane in zip(("BTC","ETH"),lanes):
            owned=lane["owned_lots"]
            if type(owned) is not int or abs(owned)>5 or type(lane["pending"]) is not bool or type(lane["halted"]) is not bool:return empty
            a=accounting.get(asset,{})
            count=a.get("closed_receipt_pairs")
            retained=a.get("entry_receipt_retained")
            # Each verified entry is either in a closed receipt pair or still retained.
            # An unresolved partial exit retains its original entry; never count it twice.
            entries=count+int(retained) if type(count) is int and count>=0 and type(retained) is bool else None
            net=a.get("net_e8") if a.get("gst_complete") is True and a.get("funding_complete") is True else None
            market=lane.get("exchange_trading_status","unknown")
            if market not in ("operational","disrupted_cancel_only","disrupted_post_only","not_live","unknown"):market="unknown"
            at=lane.get("exchange_status_observed_ns",0)
            if type(at) is not int or not 0<=now-at/1e9<=20:market="unknown"
            posted=settlement.get(asset,{})
            posted_net=posted.get("posted_net_e8")
            posted_verified=owned==0 and lane["pending"] is False and lane["halted"] is False and type(posted_net) is int and posted.get("closed_receipt_pairs")==count and posted.get("gross_e8")==a.get("gross_e8") and posted.get("reported_commission_e8")==a.get("reported_commission_e8")
            out[asset]=dict(posted_net_usd=posted_net/1e8 if posted_verified else None,posted_funding_usd=posted.get("funding_e8",0)/1e8 if posted_verified else None,exchange_trading_status=market,owned_lots=owned,pending=lane["pending"],halted=lane["halted"],entries=entries,closed=count if type(count) is int and count>=0 else None,net_usd=net/1e8 if type(net) is int else None)
            base=baseline.get(asset)
            if base is not None:
                lane_out=out[asset]
                # A reporting boundary never mutates actual ownership or journal.
                # Fail closed on an incompatible baseline, never silently clamp.
                n=base["closed_receipt_pairs"]
                if type(n) is not int or n<0 or type(count) is not int or count<n or entries is None or entries<n:return empty
                lane_out.update(lifetime_entries=entries,lifetime_closed=count,entries=entries-n,closed=count-n,
                                reporting_since_ns=base["reset_ns"],net_usd=None)
                lane_out["posted_net_usd"]=(posted_net-base["posted_net_e8"])/1e8 if posted_verified else None
                lane_out["posted_funding_usd"]=(posted["funding_e8"]-base["funding_e8"])/1e8 if posted_verified else None
        return dict(available=True,state=s["state"],write_armed=s.get("write_armed") is True,orders_enabled=s["orders_enabled"],lanes=out,ws_ready=s.get("private_ws_notification_transport_ready") is True,hybrid_verified=s.get("hybrid_order_baseline_verified") is True,updated_ms=int(heartbeat/1e6),snapshot_updated_ms=int(s["updated_ns"]/1e6),diagnostic=s.get("diagnostic"))
    except (OSError,ValueError,TypeError,KeyError,AttributeError,OverflowError):
        return empty

def export(root):
    now=time.time();rows=[]
    if (root/"data/native-paper/active").is_file():
        try:rows=native_rows(root,now)
        except Exception as exc:rows=[dict(asset=a,paper_state="unavailable",order_state="disabled",error=type(exc).__name__) for a in ("BTC","ETH")]
    else:
        for asset,port in (("btc",18774),("eth",18775)):
            try:rows.append(snapshot(root,asset,port,now))
            except Exception as exc:rows.append(dict(asset=asset.upper(),paper_state="unavailable",order_state="disabled",error=type(exc).__name__))
    demo=demo_execution(root,now)
    for row in rows:
        lane=demo["lanes"].get(row["asset"],{})
        row["demo_execution"]=lane
        row["order_state"]="halted" if lane.get("halted") else "reconciling" if lane.get("pending") else demo["state"]
    data=dict(updated_ms=int(now*1000),strategies=rows,execution="separate Delta Demo execution",demo=demo,actual_order_submission_enabled=demo["orders_enabled"])
    target=root/"public"/"leadlag.json";tmp=target.with_suffix(".tmp")
    with tmp.open("w") as f:json.dump(data,f,allow_nan=False);f.flush();os.fsync(f.fileno())
    os.replace(tmp,target)
    return data
if __name__=="__main__":
    root=Path(sys.argv[1]);print(json.dumps(export(root),allow_nan=False))

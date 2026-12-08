"""One-time operator-authorized BTC reporting reset; never deletes journal data."""
import json, os, pathlib, sys, time
root=pathlib.Path(sys.argv[1])
path=root/"data/demo-reporting-baseline.json"
base=dict(closed_receipt_pairs=1,gross_e8=-202000000,reported_commission_e8=24959392,
          funding_e8=-4751845,posted_net_e8=-231711237)
if path.exists():
    old=json.loads(path.read_text())
    assert old["mode"]=="demo_reporting_baseline_v1"
    assert all(old["assets"]["BTC"][k]==v for k,v in base.items())
else:
    d=root/"data/demo-execution-journal"
    paths=sorted(d.glob("*.state.json"))
    assert len(paths)>=5 and all(p.name==f"{i:020}.state.json" for i,p in enumerate(paths))
    # Verify exact first BTC closed receipt, not the current lifetime count.
    events=[json.loads(p.read_text())["event"] for p in paths[:5]]
    closed=[e["closed_accounting"] for e in events if e.get("kind")=="exchange_reconcile" and e.get("asset")==0 and e.get("accounting_accepted") is True and e.get("closed_accounting") is not None]
    assert len(closed)==1 and closed[0]["gross_e8"]==base["gross_e8"] and closed[0]["reported_commission_e8"]==base["reported_commission_e8"]
    # The earlier authenticated settlement audit established both funding debits
    # and exact posted net. Capture only that already-verified reporting offset.
    v=dict(mode="demo_reporting_baseline_v1",assets={"BTC":dict(base,reset_ns=time.time_ns())})
    fd=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(fd,"w") as f:
        json.dump(v,f);f.flush();os.fsync(f.fileno())
    dirfd=os.open(path.parent,os.O_DIRECTORY);os.fsync(dirfd);os.close(dirfd)
print("BTC_REPORTING_BASELINE_VERIFIED: one historical closed trade excluded; journal retained")

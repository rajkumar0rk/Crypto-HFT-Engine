"""Bounded GET-only Delta Demo wallet settlement audit.
Never submits orders, changes leverage, mutates the execution journal, or prints credentials.
Report posted ledger net only when all product-specific wallet records agree with
the complete accepted local closed-trade receipts; unknown or open exposures fail closed.
"""
import datetime as dt
import decimal
import hashlib
import hmac
import json
import os
import pathlib
import sys
import time
import urllib.parse
import urllib.request

BASE = "https://cdn-ind.testnet.deltaex.org"
MAX_AGE_NS = 180_000_000_000

def need(value):
    if not value:
        raise ValueError("unverified settlement evidence")

def e8(value):
    need(isinstance(value, str))
    n = decimal.Decimal(value)
    need(n.is_finite() and abs(n) < 10**12)
    v = n * 10**8
    need(v == v.to_integral_value())
    return int(v)

def stamp(value):
    t = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    need(t.tzinfo is not None)
    return t.timestamp()

def journal_snapshot(root, account):
    directory = root / "data/demo-execution-journal"
    paths = sorted(directory.glob("*.state.json"))
    need(0 < len(paths) <= 100000)
    lanes = None
    products = None
    legs = [[], []]
    for seq, path in enumerate(paths):
        need(path.name == f"{seq:020}.state.json" and path.stat().st_size <= 1048576)
        r = json.loads(path.read_text())
        need(r["version"] == 1 and r["seq"] == seq and r["account"] == account)
        if products is None:
            products = r["products"]
            need(len(products) == 2 and all(type(x) is int and x > 0 for x in products) and products[0] != products[1])
        need(r["products"] == products)
        lanes = r["state"]["demo"]
        event = r["event"]
        if event.get("kind") != "exchange_reconcile" or event.get("accounting_accepted") is not True or event.get("accounting_leg") is None:
            continue
        i = event["asset"]
        need(type(i) is int and i in (0, 1))
        leg, ev = event["accounting_leg"], event["evidence"]
        need(leg["product_id"] == products[i] and ev["order"]["product_id"] == products[i])
        fills = ev["fills"]
        need(fills and sum(x["lots"] for x in fills) == leg["lots"])
        need(sum(x["commission_e8"] for x in fills) == leg["commission_e8"])
        legs[i].append((leg, ev["order"]["reduce_only"], fills, event.get("closed_accounting"), event["outcome"]))
    need(lanes is not None and len(lanes) == 2)
    return paths[-1].name, products, lanes, legs

def verify_lane(lane, legs, rows):
    if lane["owned"] != 0 or lane["pending"] is not None or lane["halted"] is not False:
        return None
    windows, fill_times, exit_times, used = [], [], [], set()
    entry = None
    gross = fees = count = 0
    for leg, reduce, fills, closed, outcome in legs:
        need(outcome == "Reconciled" and type(reduce) is bool and 0 < leg["lots"] <= 5)
        need(leg["exchange_order_id"] not in used)
        used.add(leg["exchange_order_id"])
        times = [stamp(f["created_at"]) for f in fills]
        fill_times.extend(times)
        fees += leg["commission_e8"]
        if not reduce:
            need(entry is None and closed is None)
            entry = (leg, min(times))
        else:
            need(entry is not None and isinstance(closed, dict))
            need(entry[0]["lots"] == leg["lots"] and entry[0]["side"] != leg["side"] and entry[1] <= max(times))
            need(closed["reported_commission_e8"] == entry[0]["commission_e8"] + leg["commission_e8"])
            windows.append((entry[1], max(times)))
            exit_times.extend(times)
            gross += closed["gross_e8"]
            count += 1
            entry = None
    need(entry is None)
    totals = dict(cashflow=0, commission=0, funding=0, gst=0)
    seen = set()
    for r in rows:
        uid = r["uuid"]
        need(isinstance(uid, str) and uid and uid not in seen)
        seen.add(uid)
        kind = r["transaction_type"]
        need(kind in totals and r["asset_symbol"] == "USD")
        amount = e8(r["amount"])
        t = stamp(r["created_at"])
        if kind == "funding":
            need(any(start <= t <= end + 60 for start, end in windows))
        elif kind == "cashflow":
            need(any(abs(t - x) <= 60 for x in exit_times))
        else:
            need(any(abs(t - x) <= 60 for x in fill_times))
            if kind == "gst":
                need(amount <= 0)
        totals[kind] += amount
    need(totals["cashflow"] == gross and totals["commission"] == -fees)
    return dict(closed_receipt_pairs=count, gross_e8=gross, reported_commission_e8=fees,
                funding_e8=totals["funding"], posted_gst_e8=totals["gst"],
                posted_net_e8=sum(totals.values()))

def report(products, lanes, legs, rows, account):
    selected = [[], []]
    seen = set()
    for r in rows:
        need(int(r["user_id"]) == account and r["asset_symbol"] == "USD")
        uid = r["uuid"]
        need(isinstance(uid, str) and uid and uid not in seen)
        seen.add(uid)
        product = r.get("product_id")
        if product is not None and int(product) in products:
            selected[products.index(int(product))].append(r)
        else:
            # This is a dedicated two-product account. Unattributed charges
            # or unrelated product activity invalidate the aggregate audit.
            need(product in (None, 0, "0") and r["transaction_type"] in ("deposit", "withdrawal"))
    out = {}
    for i, name in enumerate(("BTC", "ETH")):
        try:
            value = verify_lane(lanes[i], legs[i], selected[i])
            if value is not None:
                out[name] = value
        except (ValueError, KeyError, TypeError, ArithmeticError, OverflowError):
            pass
    return out

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None

def wallet_rows():
    need(os.environ.get("DELTA_BASE_URL") == BASE)
    key, secret = os.environ["DELTA_DEMO_API_KEY"], os.environ["DELTA_DEMO_API_SECRET"]
    need(key and secret)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    path = "/v2/wallet/transactions"
    cursor = None
    seen = set()
    rows = []
    for _ in range(16):
        query = "?" + urllib.parse.urlencode([("page_size", 50)] + ([("after", cursor)] if cursor else []))
        ts = str(int(time.time()))
        signature = hmac.new(secret.encode(), ("GET" + ts + path + query).encode(), hashlib.sha256).hexdigest()
        req = urllib.request.Request(BASE + path + query, headers={"api-key": key, "timestamp": ts, "signature": signature,
                                     "User-Agent": "crypto-hft-settlement", "Accept": "application/json"}, method="GET")
        with opener.open(req, timeout=5) as response:
            raw = response.read(1048577)
            need(response.status == 200 and len(raw) <= 1048576)
            v = json.loads(raw)
        need(v["success"] is True and isinstance(v["result"], list))
        rows.extend(v["result"])
        cursor = (v.get("meta") or {}).get("after")
        if cursor in (None, ""):
            return rows
        need(isinstance(cursor, str) and len(cursor) <= 1024 and cursor not in seen)
        seen.add(cursor)
    raise ValueError("incomplete wallet history")

def main(root):
    account = int(os.environ["EXPECTED_DELTA_ACCOUNT_ID"])
    need(account > 0 and len({account, int(os.environ["EXPECTED_DELTA_MAIN_ACCOUNT_ID"]), int(os.environ["EXPECTED_DELTA_OTHER_ACCOUNT_ID"])}) == 3)
    out = root / "data/demo-settlement.json"
    result = dict(mode="demo_wallet_posted_settlement", updated_ns=time.time_ns(), assets={})
    try:
        seq, products, lanes, legs = journal_snapshot(root, account)
        rows = wallet_rows()
        need(seq == sorted((root / "data/demo-execution-journal").glob("*.state.json"))[-1].name)
        result["assets"] = report(products, lanes, legs, rows, account)
        result["updated_ns"] = time.time_ns()
        result["journal_record"] = seq
    except Exception:
        # Deliberately never emit exception strings (they may contain credentials).
        result["diagnostic"] = "settlement_evidence_unavailable"
    tmp = out.with_suffix(".tmp")
    with tmp.open("w") as f:
        json.dump(result, f, allow_nan=False)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, out)
    print("DEMO_SETTLEMENT_AUDIT", json.dumps({"verified_assets": list(result["assets"]), "diagnostic": result.get("diagnostic")}))
    return 0

if __name__ == "__main__":
    sys.exit(main(pathlib.Path(sys.argv[1])))

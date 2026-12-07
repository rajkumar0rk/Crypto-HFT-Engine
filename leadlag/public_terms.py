"""Fetch only public BTC/ETH contract metadata; no private endpoints or auth."""
import json,os,sys,time,urllib.request
from pathlib import Path
def main(path):
    data={}
    opener=urllib.request.build_opener(urllib.request.ProxyHandler({}))
    for symbol in ("BTCUSD","ETHUSD"):
        url="https://api.india.delta.exchange/v2/products/"+symbol
        with opener.open(url,timeout=5) as f:
            if f.geturl()!=url:raise ValueError("unexpected redirect")
            raw=f.read(65537)
            if len(raw)>65536:raise ValueError("oversized response")
            v=json.loads(raw)
        if v.get("success") is not True or v["result"]["symbol"]!=symbol:raise ValueError("public product identity")
        p=v["result"]
        data[symbol]={k:p[k] for k in ("symbol","trading_status","contract_type","is_quanto","contract_value","taker_commission_rate","maintenance_margin","initial_margin","max_leverage_notional")}
        data[symbol]["observed_ns"]=time.time_ns()
    os.umask(0o077)
    tmp=path.with_suffix(".tmp")
    with tmp.open("w") as f:json.dump(data,f,allow_nan=False);f.flush();os.fsync(f.fileno())
    os.replace(tmp,path)
if __name__=="__main__":main(Path(sys.argv[1]))

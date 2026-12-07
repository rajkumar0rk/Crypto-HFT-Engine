"""Read fresh production BBO from local paper health; never replay fills."""
import json,threading,time,urllib.request,math
from lead_lag_demo_orders import SPECS
class LocalSignals:
    def __init__(self,stop,trace):
        self.stop=stop;self.trace=trace;self.events={a:threading.Event() for a in SPECS}
        self.lock=threading.Lock();self.values={};self.delta_endpoint="hft_loopback_health"
    def snapshot(self,asset,now):
        with self.lock:r=self.values.get(asset)
        if not r:return {}
        at,h=r;age=now-at
        if not 0<=age<=.25:return {}
        try:
            out=dict(h);out["market"]=dict(h["market"])
            for k in ("loop_age_s","binance_book_age_s"):out[k]=float(h[k])+age
            out["market"]["quote_age_s"]=float(h["market"]["quote_age_s"])+age
            if not all(math.isfinite(x) and x>=0 for x in (out["loop_age_s"],out["binance_book_age_s"],out["market"]["quote_age_s"])):return {}
            if out["loop_age_s"]>1 or max(out["binance_book_age_s"],out["market"]["quote_age_s"])>2:return {}
            live=out["latest_live"]
            if not live or not 0<=now-float(live["signal_observed_at"])<=2:return {}
            if not all(out["connected"].get(k) is True for k in ("binance_book","delta")):return {}
            if out.get("paper_only") is not True or out.get("trading_enabled") is not False:return {}
            return out
        except (KeyError,TypeError,ValueError,OverflowError):return {}
    def run(self,audit):
        def reader(asset):
            while not self.stop.is_set():
                at=time.time()
                try:
                    with urllib.request.urlopen("http://127.0.0.1:"+str(SPECS[asset][1])+"/health",timeout=.2) as r:h=json.load(r)
                    with self.lock:self.values[asset]=(at,h)
                except Exception:
                    with self.lock:self.values.pop(asset,None)
                self.events[asset].set()
                try:audit(asset,self.snapshot(asset,time.time()).get("latest_live"))
                except (KeyError,TypeError,ValueError):pass
                self.stop.wait(.05)
        threads=[threading.Thread(target=reader,args=(a,),daemon=True) for a in SPECS]
        for t in threads:t.start()
        for t in threads:t.join()

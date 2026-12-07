"""Read-only strategy journal consumer; observed L1 paper fills only.
Public production data, no credentials, no order client imports.
Delta India funding messages use fr in percent, nfr epoch microseconds,
fi seconds. See https://docs.delta.exchange/#funding_rate
"""
import argparse,asyncio,fcntl,json,math,sqlite3,time,os
from pathlib import Path
from collections import deque
from aiohttp import ClientSession,ClientTimeout,WSMsgType,web
from public_market import PublicMarket,_timestamp
from resilient_public_client import PublicSession
from paper_execution_ledger import Ledger,Quote,product_terms

LANES={
    "BTC_rsi14_version_c_points":"BTCUSD",
    "btc_rsi14_fixed_trailing":"BTCUSD",
    "btc_rsi14_chandelier":"BTCUSD",
    "btc_rsi14_swing_chandelier_d":"BTCUSD",
    "eth_rsi14_fixed_trailing":"ETHUSD",
    "eth_rsi14_chandelier":"ETHUSD",
    "eth_rsi14_continuation":"ETHUSD",
    "eth_rsi14_swing_chandelier_d":"ETHUSD",
}
SYMBOLS=("BTCUSD","ETHUSD")

class MarketEvidence:
    def __init__(self,symbol):
        self.symbol=symbol;self.quote=None;self.mark=None;self.mark_at=0.;self.rates={}
        self.latest_rate=None;self.marks=deque(maxlen=256);self.settlements={}
        self.product=None;self.product_at=0.
    def accept(self,msg,now):
        if not isinstance(msg,dict):return False
        try:
            typ=msg["type"];sy=msg["sy"];at=_timestamp(msg["ts"])
            if not 0<=now-at<=5:return False
            if typ=="ob_l1" and sy==self.symbol:
                if now-at>2:return False
                vals=[float(msg[k]) for k in ("bp","ap","bs","as")]
                if not all(math.isfinite(x) and x>0 for x in vals) or vals[0]>vals[1]:return False
                if self.quote and at<self.quote.at:return False
                self.quote=Quote(at,now,*vals);return True
            if typ=="mark_price" and sy=="MARK:"+self.symbol:
                mark=float(msg["p"])
                if not math.isfinite(mark) or mark<=0 or at<self.mark_at:return False
                self.mark,self.mark_at=mark,at;self.marks.append((at,mark))
                return True
            if typ=="funding_rate" and sy==self.symbol:
                interval=int(msg["fi"]);due=_timestamp(msg["nfr"]);rate=float(msg["fr"])/100
                if not 60<=interval<=86400 or not math.isfinite(rate) or abs(rate)>1 or not at<due<=at+interval+10 or int(due)!=due:return False
                key=str(int(due));old=self.rates.get(key)
                if old is None or at>=old["rate_at"]:self.rates[key]=dict(due=due,rate_at=at,rate=rate,interval=interval)
                if self.latest_rate is None or at>=self.latest_rate["rate_at"]:self.latest_rate=self.rates[key]
                return True
        except (KeyError,ValueError,TypeError,OverflowError,RuntimeError):pass
        return False
    def settle(self,now):
        out={}
        for key,r in tuple(self.rates.items()):
            due=r["due"]
            if now<due:continue
            if key not in self.settlements:
                marks=[(at,v) for at,v in self.marks if 0<due-at<=5]
                if 0<due-r["rate_at"]<=300 and marks:
                    at,v=max(marks)
                    self.settlements[key]=dict(**r,mark_at=at,mark=v);out[key]=self.settlements[key]
            self.rates.pop(key,None)
        for key in tuple(self.settlements):
            if now-int(key)>7*86400:self.settlements.pop(key,None)
        return out
    def snapshot(self,qty,now):
        terms=None
        if self.product and self.mark:
            try:terms=product_terms(self.product,self.symbol,qty,self.mark)
            except (ValueError,KeyError,TypeError):pass
        rate=self.latest_rate or {}
        return dict(terms=terms,interval=rate.get("interval"),next_due=rate.get("due"),rate_at=rate.get("rate_at",0),mark=self.mark,mark_at=self.mark_at,product_at=self.product_at,settlements=self.settlements)
    def status(self,now):
        rate=self.latest_rate or {}
        return dict(quote_age_s=round(now-self.quote.at,3) if self.quote else None,mark_age_s=round(now-self.mark_at,3) if self.mark_at else None,
            funding_age_s=round(now-rate["rate_at"],3) if rate else None,next_funding_at=rate.get("due"),funding_interval_s=rate.get("interval"),product_age_s=round(now-self.product_at,3) if self.product_at else None)

def products():
    client=PublicMarket();client.session.close();client.session=PublicSession()
    try:return {s:client.product(s) for s in SYMBOLS}
    finally:client.session.close()

class Service:
    def __init__(self,root,db_path,max_positions,max_margin):
        self.root=Path(root);self.db_path=Path(db_path)
        self.db_path.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
        self.lock=open(self.db_path.parent/"writer.lock","a");fcntl.flock(self.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        self.ledger=Ledger(self.db_path,max_positions,max_margin)
        self.market={s:MarketEvidence(s) for s in SYMBOLS}
        self.sources={};self.errors={};self.last_scan=0.;self.session=None
        self.ledger.db.execute("CREATE TABLE IF NOT EXISTS settlements(symbol TEXT NOT NULL,due TEXT NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(symbol,due))")
        self.ledger.db.commit()
        for row in self.ledger.db.execute("SELECT symbol,due,payload FROM settlements WHERE CAST(due AS INTEGER)>?",(time.time()-7*86400,)):
            if row["symbol"] in self.market:self.market[row["symbol"]].settlements[row["due"]]=json.loads(row["payload"])
    def close(self):
        for db in self.sources.values():db.close()
        self.ledger.close();self.lock.close()
    async def quotes(self):
        endpoints=("ws://127.0.0.1:8771/ws","ws://127.0.0.1:8770/ws")
        n=0
        while True:
            try:
                async with self.session.ws_connect(endpoints[n],heartbeat=15,receive_timeout=8) as ws:
                    await ws.send_json(dict(type="subscribe",payload=dict(channels=[dict(name="ob_l1",symbols=list(SYMBOLS))])))
                    async for msg in ws:
                        if msg.type!=WSMsgType.TEXT:break
                        try:obj=json.loads(msg.data)
                        except ValueError:continue
                        if isinstance(obj,dict) and obj.get("sy") in self.market:self.market[obj["sy"]].accept(obj,time.time())
            except asyncio.CancelledError:raise
            except Exception:pass
            finally:
                for m in self.market.values():m.quote=None
            n=(n+1)%len(endpoints);await asyncio.sleep(1)
    async def mark_funding(self):
        channels=[dict(name="mark_price",symbols=["MARK:"+s for s in SYMBOLS]),dict(name="funding_rate",symbols=list(SYMBOLS))]
        while True:
            try:
                async with self.session.ws_connect("wss://public-socket.india.delta.exchange",heartbeat=15,receive_timeout=15) as ws:
                    await ws.send_json(dict(type="subscribe",payload=dict(channels=channels)))
                    async for msg in ws:
                        if msg.type!=WSMsgType.TEXT:break
                        try:obj=json.loads(msg.data)
                        except ValueError:continue
                        if isinstance(obj,dict):
                            sy=str(obj.get("sy","")).removeprefix("MARK:")
                            if sy in self.market:self.market[sy].accept(obj,time.time())
            except asyncio.CancelledError:raise
            except Exception:pass
            finally:
                for m in self.market.values():m.mark=None;m.mark_at=0.
            await asyncio.sleep(2)
    async def product_loop(self):
        while True:
            try:
                rows=await asyncio.to_thread(products)
                for s,p in rows.items():
                    if p.get("symbol")==s and p.get("trading_status")=="operational":
                        self.market[s].product=p;self.market[s].product_at=time.time()
                    else:self.market[s].product=None;self.market[s].product_at=0.
            except asyncio.CancelledError:raise
            except Exception:pass
            await asyncio.sleep(60)
    def scan_lane(self,id,symbol,now):
        if id not in self.sources:
            p=self.root/id/"version_c.sqlite3"
            db=sqlite3.connect(f"file:{p}?mode=ro",uri=True,timeout=.2)
            db.row_factory=sqlite3.Row;db.execute("PRAGMA query_only=ON")
            self.sources[id]=db
        db=self.sources[id]
        lane=self.ledger.lane(id)
        if lane is None:
            row=db.execute("SELECT payload FROM state WHERE id=1").fetchone()
            cfg=json.loads(row["payload"])["paper_account"]["config"]
            cursor=db.execute("SELECT coalesce(max(id),0) FROM events").fetchone()[0]
            self.ledger.register(id,cursor,cfg,now);lane=self.ledger.lane(id)
        m=self.market[symbol];ev=m.snapshot(lane["config"]["qty"],now)
        # Execute all due funding before handling any fresh signal or exit.
        self.ledger.advance(id,now,m.quote,ev)
        rows=db.execute("SELECT id,observed_at,kind,payload FROM events WHERE id>? ORDER BY id LIMIT 100",(lane["cursor"],)).fetchall()
        for row in rows:
            if row["kind"] in ("entry","trade_closed"):
                now=time.time();ev=m.snapshot(lane["config"]["qty"],now)
                self.ledger.consume(id,row["id"],row["kind"],json.loads(row["payload"]),row["observed_at"],now,m.quote,ev)
                self.ledger.advance(id,now,m.quote,ev)
        if rows:self.ledger.advance_cursor(id,rows[-1]["id"])
    async def scan(self):
        while True:
            now=time.time()
            for symbol,m in self.market.items():
                for key,e in m.settle(now).items():
                    with self.ledger.db:self.ledger.db.execute("INSERT OR IGNORE INTO settlements VALUES(?,?,?)",(symbol,key,json.dumps(e,allow_nan=False)))
            for id,symbol in LANES.items():
                try:
                    self.scan_lane(id,symbol,time.time());self.errors.pop(id,None)
                except (sqlite3.Error,OSError,ValueError,KeyError,TypeError) as exc:
                    self.errors[id]=type(exc).__name__
            self.last_scan=time.time()
            await asyncio.sleep(.5)
    async def health(self,request):
        now=time.time();d=self.ledger.report()
        d.update(at=now,last_scan_age_s=now-self.last_scan if self.last_scan else None,market={s:m.status(now) for s,m in self.market.items()},errors=self.errors,source_lanes=len(LANES))
        return web.json_response(d)

async def life(app):
    service=app["service"];service.session=ClientSession(timeout=ClientTimeout(total=12,connect=4))
    tasks=[asyncio.create_task(fn()) for fn in (service.quotes,service.mark_funding,service.product_loop,service.scan)]
    yield
    for t in tasks:t.cancel()
    await asyncio.gather(*tasks,return_exceptions=True);await service.session.close();service.close()

def main():
    p=argparse.ArgumentParser();p.add_argument("--source-root",required=True);p.add_argument("--ledger-db",required=True)
    p.add_argument("--max-positions",type=int,default=8);p.add_argument("--max-margin",type=float,default=800.)
    a=p.parse_args()
    if os.environ.get("TRADING_ENABLED","false").lower()!="false":raise RuntimeError("paper-only service")
    app=web.Application();app["service"]=Service(a.source_root,a.ledger_db,a.max_positions,a.max_margin)
    app.cleanup_ctx.append(life);app.router.add_get("/health",app["service"].health)
    web.run_app(app,host="127.0.0.1",port=8773,access_log=None)
if __name__=="__main__":main()

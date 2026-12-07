"""One read-only process; two isolated paper lanes, no exchange order imports."""
import argparse,asyncio,fcntl,json,math,os,time
from pathlib import Path
from aiohttp import ClientSession,ClientTimeout,WSMsgType,web
from eth_lead_lag import CANDLE,LIVE,LANES,CONFIG,Close,DeltaMinutes,LeadLagLedger,close_signal,live_signal
from paper_execution_ledger import Quote
from paper_execution_service import MarketEvidence
from public_market import PublicMarket,_timestamp
from resilient_public_client import PublicSession
from leadlag_trade_reorder import TradeReorder

BINANCE_BOOK="wss://fstream.binance.com/public/ws/ethusdt@bookTicker"
BINANCE_KLINE="wss://fstream.binance.com/market/ws/ethusdt@kline_1m"
DELTA="wss://public-socket.india.delta.exchange"
HUBS=("ws://127.0.0.1:8771/ws","ws://127.0.0.1:8770/ws",DELTA)

class FundingConnection:
    """Delta application heartbeat and subscription, independent of data cadence."""
    def __init__(self,now):
        self.heartbeat_at=now
        self.ack_deadline=now+35
        self.subscribed=False
        self.heartbeats=0
    def remaining(self,now):
        deadline=self.heartbeat_at+35
        if not self.subscribed:deadline=min(deadline,self.ack_deadline)
        remaining=deadline-now
        if remaining<=0:
            raise RuntimeError("funding_heartbeat_missing" if self.subscribed else "funding_subscription_unconfirmed")
        return remaining
    def control(self,obj,now):
        self.remaining(now)
        if obj.get("type")=="heartbeat":
            self.heartbeat_at=now;self.heartbeats+=1
            return True
        if obj.get("type")=="subscriptions":
            channels=obj.get("channels")
            if not isinstance(channels,list) or not any(
                isinstance(c,dict) and c.get("name")=="funding_rate"
                and not c.get("error") and isinstance(c.get("symbols"),list)
                and "ETHUSD" in c["symbols"] for c in channels):
                raise RuntimeError("funding_subscription_rejected")
            self.subscribed=True
            return True
        return False

def binance_book(obj,now,previous=None):
    try:
        if obj["e"]!="bookTicker" or obj["s"]!="ETHUSDT":return None
        t=float(obj["T"])/1000
        values=[float(obj[k]) for k in ("b","a","B","A")]
        if not all(math.isfinite(x) and x>0 for x in values) or values[0]>values[1] or not 0<=now-t<=2 or (previous and t<previous.at):return None
        return Quote(t,now,*values)
    except (KeyError,ValueError,TypeError,OverflowError):return None

def binance_close(obj,now):
    try:
        if obj["e"]!="kline" or obj["s"]!="ETHUSDT":return None
        k=obj["k"]
        if k["x"] is not True or k["i"]!="1m" or k["s"]!="ETHUSDT":return None
        start=int(k["t"]);end=int(k["T"])+1;price=float(k["c"])
        if start%60000 or end-start!=60000 or not math.isfinite(price) or price<=0 or not 0<=now-end/1000<=8:return None
        return Close(end//1000,price,now)
    except (KeyError,ValueError,TypeError,OverflowError):return None

def product():
    c=PublicMarket();c.session.close();c.session=PublicSession()
    try:return c.product("ETHUSD")
    finally:c.session.close()

class Service:
    def __init__(self,path):
        path=Path(path);path.mkdir(mode=0o700,parents=True,exist_ok=True)
        self.lock=open(path/"writer.lock","a");fcntl.flock(self.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        self.ledger=LeadLagLedger(path/"lead_lag.sqlite3",time.time())
        self.market=MarketEvidence("ETHUSD");self.bquote=None
        self.bclose=None;self.dclose=None;self.minutes=DeltaMinutes();self.order=TradeReorder()
        self.connected={k:False for k in ("binance_book","binance_kline","delta","delta_funding")}
        self.errors={};self.pairs=0;self.latest_pair=None;self.last_live=None;self.last_loop=0.;self.last_live_reject=0.
        self.session=None;self.last_trade_at=0.;self.last_kline_at=0.
        self.funding_stream=dict(accepted=0,rejected=0,disconnects=0,last_message_at=None,last_error=None,subscribed=False,heartbeats=0,connection_accepted=0,max_message_gap_s=None,last_reject_age_s=None)
        self.ledger.db.execute("CREATE TABLE IF NOT EXISTS funding_evidence(due TEXT PRIMARY KEY,payload TEXT NOT NULL)")
        self.ledger.db.commit()
        for row in self.ledger.db.execute("SELECT due,payload FROM funding_evidence WHERE CAST(due AS INTEGER)>?",(time.time()-7*86400,)):
            self.market.settlements[row["due"]]=json.loads(row["payload"])
    def close(self):self.ledger.close();self.lock.close()
    def reset_delta(self):
        self.market.quote=None;self.market.mark=None;self.market.mark_at=0.;self.dclose=None
        self.minutes.reset();self.order=TradeReorder();self.last_trade_at=0.
    async def stream(self,name,urls,channels=None):
        n=0
        while True:
            try:
                async with self.session.ws_connect(urls[n],heartbeat=20,receive_timeout=15,max_msg_size=2**20) as ws:
                    if channels:await ws.send_json(dict(type="subscribe",payload=dict(channels=channels)))
                    self.connected[name]=True;self.errors.pop(name,None)
                    async for msg in ws:
                        if msg.type!=WSMsgType.TEXT:break
                        now=time.time()
                        try:obj=json.loads(msg.data)
                        except ValueError:continue
                        if not isinstance(obj,dict):continue
                        if name=="binance_book":
                            q=binance_book(obj,now,self.bquote)
                            if q:self.bquote=q
                        elif name=="binance_kline":
                            if obj.get("e")=="kline" and obj.get("s")=="ETHUSDT":self.last_kline_at=now
                            c=binance_close(obj,now)
                            if c and (self.bclose is None or c.end>self.bclose.end):self.bclose=c
                        elif name=="delta":
                            if obj.get("type")=="trades" and obj.get("sy")=="ETHUSD":
                                try:at=_timestamp(obj["t"]);price=float(obj["p"])
                                except (KeyError,TypeError,ValueError,RuntimeError):continue
                                result=self.order.push(price,at,now)
                                if result in ("late","overflow"):raise RuntimeError("trade continuity lost")
                                if result=="accepted":self.last_trade_at=now
                            else:self.market.accept(obj,now)
            except asyncio.CancelledError:raise
            except Exception as exc:self.errors[name]=type(exc).__name__
            finally:
                self.connected[name]=False
                if name=="binance_book":self.bquote=None
                elif name=="binance_kline":self.bclose=None;self.last_kline_at=0.
                elif name=="delta":self.reset_delta()
            n=(n+1)%len(urls);await asyncio.sleep(2)
    async def funding(self):
        name="delta_funding";d=self.funding_stream
        while True:
            delay=2
            d.update(subscribed=False,heartbeats=0,connection_accepted=0,max_message_gap_s=None)
            last_message_mono=None
            try:
                async with self.session.ws_connect(DELTA,heartbeat=20,receive_timeout=None,max_msg_size=2**20) as ws:
                    c=FundingConnection(time.monotonic())
                    await ws.send_json({"type":"enable_heartbeat"})
                    await ws.send_json(dict(type="subscribe",payload=dict(channels=[dict(name="funding_rate",symbols=["ETHUSD"])])))
                    while True:
                        try:msg=await ws.receive(timeout=c.remaining(time.monotonic()))
                        except asyncio.TimeoutError:
                            c.remaining(time.monotonic())
                            raise RuntimeError("funding_receive_timeout")
                        if msg.type!=WSMsgType.TEXT:raise RuntimeError("funding_socket_closed")
                        mono=time.monotonic();c.remaining(mono)
                        try:obj=json.loads(msg.data)
                        except ValueError:continue
                        if not isinstance(obj,dict):continue
                        if c.control(obj,mono):
                            d.update(subscribed=c.subscribed,heartbeats=c.heartbeats)
                            self.connected[name]=c.subscribed
                            if c.subscribed:self.errors.pop(name,None)
                            continue
                        if obj.get("type")!="funding_rate" or obj.get("sy")!="ETHUSD" or not c.subscribed:continue
                        now=time.time();d["last_message_at"]=now
                        if last_message_mono is not None:
                            gap=mono-last_message_mono
                            d["max_message_gap_s"]=max(d["max_message_gap_s"] or 0,gap)
                        last_message_mono=mono
                        if self.market.accept(obj,now):
                            d["accepted"]+=1;d["connection_accepted"]+=1
                        else:
                            d["rejected"]+=1
                            try:d["last_reject_age_s"]=round(now-_timestamp(obj["ts"]),3)
                            except (KeyError,ValueError,TypeError,RuntimeError):d["last_reject_age_s"]=None
            except asyncio.CancelledError:raise
            except Exception as exc:
                safe={"funding_heartbeat_missing","funding_subscription_unconfirmed","funding_subscription_rejected","funding_receive_timeout","funding_socket_closed"}
                reason=str(exc) if isinstance(exc,RuntimeError) and str(exc) in safe else type(exc).__name__
                if getattr(exc,"status",None)==429:
                    reason="HTTP_429";delay=300
                self.errors[name]=reason;d["last_error"]=reason
            finally:
                self.connected[name]=False;d["subscribed"]=False
                self.market.latest_rate=None;d["disconnects"]+=1
            await asyncio.sleep(delay)
    async def products(self):
        while True:
            try:
                p=await asyncio.to_thread(product)
                if p.get("symbol")!="ETHUSD" or p.get("trading_status")!="operational" or float(p["contract_value"])!=.01:raise ValueError("product or lot mismatch")
                self.market.product=p;self.market.product_at=time.time();self.errors.pop("product",None)
            except asyncio.CancelledError:raise
            except Exception as exc:self.errors["product"]=type(exc).__name__
            await asyncio.sleep(60)
    async def loop(self):
        while True:
            now=time.time()
            for price,at in self.order.ready(now):
                c=self.minutes.trade(price,at,now)
                if c:self.dclose=c
            if self.last_trade_at and now-self.last_trade_at>10:self.reset_delta()
            for due,e in self.market.settle(now).items():
                with self.ledger.db:self.ledger.db.execute("INSERT OR IGNORE INTO funding_evidence VALUES(?,?)",(due,json.dumps(e,allow_nan=False)))
            market=self.market.snapshot(CONFIG["quantity_eth"],now)
            quote=self.market.quote
            for id in LANES:
                # The second advance has work only if protect requested an exit.
                # Keep exactly the same 50ms cadence and immediate execution.
                self.ledger.advance(id,now,quote,market)
                if self.ledger.protect(id,now,quote,market):
                    self.ledger.advance(id,now,quote,market)
            live=live_signal(self.bquote,quote,now) if self.connected["binance_book"] and self.connected["delta"] else None
            self.last_live=live
            # Evaluate on the newest synchronized quotes. Throttle repeated
            # failed admissions only, not exits or valid executable decisions.
            if live:
                p=self.ledger.lane(LIVE)["state"]["position"]
                if p or now-self.last_live_reject>=1:
                    result=self.ledger.decide(LIVE,live,quote,market,now)
                    if result.startswith("OPEN") and self.ledger.lane(LIVE)["state"]["position"] is None:self.last_live_reject=now
            self.last_loop=now
            await asyncio.sleep(.05)
    async def health(self,request):
        now=time.time();d=self.ledger.report()
        d.update(service="ETH-cross-exchange-lead-lag",paper_only=True,trading_enabled=False,config=CONFIG,entry_spread=.00125,exit_spread=.0003125,spread_units="fraction_of_delta_price",connected=self.connected,errors=self.errors,funding_stream=self.funding_stream,completed_pairs=self.pairs,latest_pair=self.latest_pair,latest_live=self.last_live,market=self.market.status(now),binance_book_age_s=now-self.bquote.at if self.bquote else None,binance_kline_age_s=now-self.last_kline_at if self.last_kline_at else None,delta_trade_age_s=now-self.last_trade_at if self.last_trade_at else None,loop_age_s=now-self.last_loop if self.last_loop else None,fee_policy="public taker rate plus 18% GST; no unverified promotion",execution="Delta observed L1 modeled fills; no submitted orders",usd_usdt_parity_assumed=True)
        return web.json_response(d)
    async def history(self,request):
        lane=request.query.get("lane")
        if lane not in LANES:raise web.HTTPBadRequest()
        rows=self.ledger.db.execute("SELECT id,at,kind,payload FROM events WHERE lane=? ORDER BY id DESC LIMIT 100",(lane,)).fetchall()
        return web.json_response([dict(id=r["id"],at=r["at"],kind=r["kind"],payload=json.loads(r["payload"])) for r in rows])

async def life(app):
    s=app["service"];s.session=ClientSession(timeout=ClientTimeout(total=15,connect=5))
    jobs=[asyncio.create_task(s.stream("binance_book",(BINANCE_BOOK,))),asyncio.create_task(s.stream("delta",HUBS,[dict(name="trades",symbols=["ETHUSD"]),dict(name="ob_l1",symbols=["ETHUSD"]),dict(name="mark_price",symbols=["MARK:ETHUSD"])])),asyncio.create_task(s.funding()),asyncio.create_task(s.products()),asyncio.create_task(s.loop())]
    # Surface a failed processing task, rather than running a healthy-looking
    # HTTP process with dead execution. The systemd restart preserves journals.
    async def supervise():
        done,_=await asyncio.wait(jobs,return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            if not task.cancelled():
                print("LEAD_LAG_TASK_FAILED",type(task.exception()).__name__,flush=True)
                os._exit(1)
    guard=asyncio.create_task(supervise())
    yield
    guard.cancel()
    for j in jobs:j.cancel()
    await asyncio.gather(guard,*jobs,return_exceptions=True);await s.session.close();s.close()

def main():
    p=argparse.ArgumentParser();p.add_argument("--state-dir",required=True);a=p.parse_args()
    if Path(a.state_dir).name!="eth-lead-lag" or os.environ.get("TRADING_ENABLED","false").lower()!="false":raise RuntimeError("paper-only")
    app=web.Application();app["service"]=Service(a.state_dir);app.cleanup_ctx.append(life)
    app.router.add_get("/health",app["service"].health);app.router.add_get("/history",app["service"].history)
    web.run_app(app,host="127.0.0.1",port=8775,access_log=None)
if __name__=="__main__":main()

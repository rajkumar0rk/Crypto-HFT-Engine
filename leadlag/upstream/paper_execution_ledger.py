"""Independent observed-quote paper execution ledger, schema 1.
One writer consumes durable strategy decisions. Never submits exchange orders
or modifies the frozen signal journals. Quotes are observed at decision time,
not retrospectively selected. Funding is explicitly a public estimate.
"""
import json,math,sqlite3
from dataclasses import dataclass
from paper_risk_models import isolated_margin_estimate

@dataclass(frozen=True)
class Quote:
    at:float
    observed:float
    bid:float
    ask:float
    bid_size:float
    ask_size:float
    def fill(self,side,contracts,now):
        if side not in (-1,1) or contracts<=0:return None
        if not all(math.isfinite(v) for v in (self.at,self.observed,self.bid,self.ask,self.bid_size,self.ask_size,now)):return None
        if not 0<=now-self.at<=2 or not self.at<=self.observed<=now or not 0<self.bid<=self.ask:return None
        if side==1:return self.ask if self.ask_size>=contracts else None
        return self.bid if self.bid_size>=contracts else None

def product_terms(p,symbol,quantity,mark):
    """Only the documented base margin tier; never guess scaled-tier units."""
    if p.get("symbol")!=symbol or p.get("contract_type")!="perpetual_futures" or p.get("is_quanto") is not False:raise ValueError("product mismatch")
    maintenance=float(p["maintenance_margin"])/100
    initial=float(p["initial_margin"])/100
    threshold=float(p["max_leverage_notional"])
    fee=float(p["taker_commission_rate"])*1.18
    if not all(math.isfinite(v) for v in (maintenance,initial,threshold,fee,quantity,mark)) or not 0<maintenance<initial<1 or not 0<=fee<.01 or not 0<quantity*mark<=threshold:raise ValueError("unsupported product tier")
    return dict(maintenance=maintenance,initial=initial,threshold=threshold,fee=fee)

class Ledger:
    def __init__(self,path,max_positions=8,max_margin=800.):
        if not isinstance(max_positions,int) or max_positions<1 or not math.isfinite(max_margin) or max_margin<=0:raise ValueError("portfolio limits")
        self.max_positions=max_positions;self.max_margin=max_margin
        self.db=sqlite3.connect(path,timeout=5)
        self.db.row_factory=sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS lanes(id TEXT PRIMARY KEY,cursor INTEGER NOT NULL,config TEXT NOT NULL,state TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT,lane TEXT NOT NULL,at REAL NOT NULL,kind TEXT NOT NULL,payload TEXT NOT NULL);
        """)
    def close(self):self.db.close()
    def lane(self,id):
        row=self.db.execute("SELECT cursor,config,state FROM lanes WHERE id=?",(id,)).fetchone()
        if row is None:return None
        return dict(cursor=row["cursor"],config=json.loads(row["config"]),state=json.loads(row["state"]))
    @staticmethod
    def _json(value):return json.dumps(value,separators=(",",":"),allow_nan=False)
    def register(self,id,cursor,cfg,now):
        capital=float(cfg["starting_capital_usd"]);lev=float(cfg["leverage"]);qty=float(cfg.get("quantity_btc",cfg.get("quantity_eth")));contracts=int(cfg["contracts"])
        if not all(math.isfinite(x) and x>0 for x in (capital,lev,qty,contracts)) or cfg.get("margin_mode")!="isolated" or cfg.get("compounding") or cfg.get("auto_margin_topup"):raise ValueError("invalid frozen paper config")
        config=dict(capital=capital,leverage=lev,qty=qty,contracts=contracts)
        old=self.lane(id)
        if old:
            if old["config"]!=config:raise ValueError("ledger configuration changed")
            return
        with self.db:
            self.db.execute("INSERT INTO lanes VALUES(?,?,?,?)",(id,cursor,self._json(config),self._json(dict(started_at=now,cash=capital,position=None,closed=0,unfilled=0,missing_funding=0))))
            self.event(id,now,"ledger_started",source_cursor=cursor,starting_capital=capital)
    def event(self,id,now,kind,**payload):
        self.db.execute("INSERT INTO events(lane,at,kind,payload) VALUES(?,?,?,?)",(id,now,kind,self._json(payload)))
    def advance_cursor(self,id,seq):
        with self.db:self.db.execute("UPDATE lanes SET cursor=? WHERE id=? AND cursor<?",(seq,id,seq))
    def exposure(self):
        states=[json.loads(r[0]) for r in self.db.execute("SELECT state FROM lanes")]
        pos=[s["position"] for s in states if s["position"]]
        return len(pos),sum(p["margin"] for p in pos)
    def _save(self,id,cursor,s):
        self.db.execute("UPDATE lanes SET cursor=?,state=? WHERE id=?",(cursor,self._json(s),id))
    def _entry(self,id,s,c,ev,observed,now,quote,market):
        if s["position"] or s["cash"] is None or not 0<=now-observed<=5:
            why="occupied_unknown_cash_or_stale_signal"
        else:
            why=None
            try:
                d=ev["side"];price=quote.fill(d,c["contracts"],now) if quote else None
                if price is None:raise ValueError("executable_quote_missing")
                terms=market["terms"];interval=market["interval"];due=market["next_due"]
                if not 0<due-now<=interval or not 0<=now-market["rate_at"]<=300 or not 0<=now-market["product_at"]<=600 or not 0<=now-market.get("mark_at",0)<=5:raise ValueError("market_evidence_stale")
                if c["qty"]*price>terms["threshold"] or 1/c["leverage"]<terms["initial"]:raise ValueError("unsupported_margin_tier")
                margin=price*c["qty"]/c["leverage"];fee=price*c["qty"]*terms["fee"]
                count,total=self.exposure()
                if count>=self.max_positions or total+margin>self.max_margin:raise ValueError("portfolio_admission_limit")
                if s["cash"]<margin+fee:raise ValueError("insufficient_isolated_cash")
                p=dict(signal_entry_at=ev["entry_at"],side=d,entry=price,entry_at=now,margin=margin,entry_fee=fee,fee_rate=terms["fee"],next_due=due,interval=interval,funding=0.,funding_complete=True,pending_exit=None)
                s["cash"]-=fee;s["position"]=p
                self.event(id,now,"modeled_entry",**p,quote=quote.__dict__,source_observed_at=observed)
                return
            except (ValueError,KeyError,TypeError,OverflowError) as exc:why=str(exc) if isinstance(exc,ValueError) else "market_evidence_unavailable"
        s["unfilled"]+=1;self.event(id,now,"entry_unfilled",reason=why,signal_entry_at=ev.get("entry_at"))
    def consume(self,id,seq,kind,ev,observed,now,quote,market):
        l=self.lane(id)
        if seq<=l["cursor"]:return
        s,c=l["state"],l["config"]
        with self.db:
            if kind=="entry":self._entry(id,s,c,ev,observed,now,quote,market)
            elif kind=="trade_closed" and s["position"] and s["position"]["signal_entry_at"]==ev.get("entry_at"):
                if s["position"]["pending_exit"] is None:
                    s["position"]["pending_exit"]=dict(reason=ev.get("reason","strategy_exit"),requested_at=now)
                    self.event(id,now,"modeled_exit_requested",source_observed_at=observed,reason=s["position"]["pending_exit"]["reason"])
            self._save(id,seq,s)
    def advance(self,id,now,quote,market):
        l=self.lane(id);s,c=l["state"],l["config"];p=s["position"]
        if not p:return
        changed=False
        with self.db:
            # The advertised interval determines the boundary. An absent
            # pre-boundary observation is not zero funding.
            while p["next_due"]<=now:
                due=p["next_due"];e=market.get("settlements",{}).get(str(int(due)))
                valid=e and e["due"]==due and 0<due-e["rate_at"]<=300 and 0<due-e["mark_at"]<=5
                amount=-p["side"]*c["qty"]*e["mark"]*e["rate"] if valid else None
                if amount is None:p["funding_complete"]=False;s["missing_funding"]+=1
                else:p["funding"]+=amount
                self.event(id,now,"modeled_funding",due=due,amount=amount,evidence=e if valid else None,actual_settlement=False)
                p["next_due"]+=p["interval"];changed=True
            # Margin model uses mark price, not the trade or executable bid.
            mark=market.get("mark");mark_at=market.get("mark_at",0);terms=market.get("terms") or {}
            if p["pending_exit"] is None and p["funding_complete"] and mark is not None and 0<=now-mark_at<=5 and 0<=now-market.get("product_at",0)<=600 and c["qty"]*mark<=terms.get("threshold",0):
                risk=isolated_margin_estimate(p["side"],c["qty"],p["entry"],mark,p["margin"],terms["maintenance"],p["fee_rate"],p["funding"])
                if risk["at_risk"]:
                    p["pending_exit"]=dict(reason="modeled_margin_breach",requested_at=now)
                    self.event(id,now,"modeled_margin_breach",mark=mark,**risk);changed=True
            if p["pending_exit"]:
                price=quote.fill(-p["side"],c["contracts"],now) if quote else None
                if price is not None:
                    gross=p["side"]*(price-p["entry"])*c["qty"];fee=price*c["qty"]*p["fee_rate"]
                    cash_delta=max(-p["margin"],gross-fee+p["funding"]) if p["funding_complete"] else None
                    net=cash_delta-p["entry_fee"] if cash_delta is not None else None
                    s["cash"]=s["cash"]+cash_delta if cash_delta is not None and s["cash"] is not None else None
                    s["closed"]+=1
                    self.event(id,now,"modeled_trade_closed",entry=p["entry"],exit=price,entry_at=p["entry_at"],signal_entry_at=p["signal_entry_at"],side=p["side"],quantity=c["qty"],gross_usd=gross,entry_fee_usd=p["entry_fee"],exit_fee_usd=fee,funding_usd=p["funding"] if p["funding_complete"] else None,net_usd=net,reason=p["pending_exit"]["reason"],exit_delay_s=now-p["pending_exit"]["requested_at"],quote=quote.__dict__,actual_fill=False,actual_liquidation=False)
                    s["position"]=None;changed=True
            if changed:self._save(id,l["cursor"],s)
    def report(self):
        count,margin=self.exposure()
        rows=[]
        for row in self.db.execute("SELECT id,state FROM lanes ORDER BY id"):
            state=json.loads(row["state"]);rows.append(dict(id=row["id"],**state))
        return dict(model="observed_executable_l1",actual_exchange_fills=False,actual_exchange_funding=False,actual_exchange_liquidation=False,positions=count,reserved_margin_usd=margin,limits=dict(max_positions=self.max_positions,max_margin_usd=self.max_margin),lanes=rows)

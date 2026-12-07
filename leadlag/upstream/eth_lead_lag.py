"""ETH cross-exchange lead-lag, independent paper wallets only.
Binance USDT and Delta USD are assumed at parity, NOT two-leg arbitrage.
No order client, no fixed SL/TP, no synthetic intraminute price path.
"""
import math
from dataclasses import dataclass
from paper_execution_ledger import Ledger,Quote
from paper_risk_models import isolated_margin_estimate

CANDLE="ETH-LEAD-LAG-1M"
LIVE="ETH-LEAD-LAG-L1"
LANES=(LIVE,)
CONFIG=dict(starting_capital_usd=100.,margin_mode="isolated",leverage=10,contracts=5,quantity_eth=.05,contract_value_eth=.01,auto_margin_topup=False,compounding=False,max_positions=1)
# Candidate percent equivalent to BTC 100/25 at reference $80,000; not ETH-backtested.
ENTRY=.00125
EXIT=.0003125
MAX_AGE=2.
MAX_SKEW=1.
CANDLE_DEADLINE=8.

@dataclass(frozen=True)
class Close:
    end:int
    price:float
    observed:float

def action(side,long_spread,short_spread):
    # Spread inputs are dimensionless fractions of Delta price.
    # LONG entry/SHORT exit use bid-ask; SHORT entry/LONG exit use ask-bid.
    if side==0:
        if long_spread>=ENTRY:return "OPEN_LONG"
        if short_spread<=-ENTRY:return "OPEN_SHORT"
    elif side==1 and short_spread<=EXIT:return "CLOSE_LONG"
    elif side==-1 and long_spread>=-EXIT:return "CLOSE_SHORT"
    return "HOLD"

def close_signal(b,d,now):
    if b is None or d is None or b.end!=d.end or b.end%60 or not 0<=now-b.end<=CANDLE_DEADLINE:return None
    if not all(math.isfinite(v) for v in (b.price,d.price,b.observed,d.observed,now)) or min(b.price,d.price)<=0:return None
    if not b.end<=b.observed<=now or not d.end<=d.observed<=now:return None
    spread=(b.price-d.price)/d.price
    return dict(mode="completed_1m",minute_end=b.end,binance_close=b.price,delta_close=d.price,long_spread=spread,short_spread=spread,signal_observed_at=max(b.observed,d.observed),usd_usdt_parity_assumed=True)

def live_signal(b,d,now):
    if b is None or d is None:return None
    if not all(math.isfinite(v) for q in (b,d) for v in (q.at,q.observed,q.bid,q.ask,q.bid_size,q.ask_size)):return None
    if any(not (0<=now-q.at<=MAX_AGE and q.at<=q.observed<=now and 0<q.bid<=q.ask and min(q.bid_size,q.ask_size)>0) for q in (b,d)) or abs(b.at-d.at)>MAX_SKEW:return None
    return dict(mode="synchronized_l1",binance_bid=b.bid,binance_ask=b.ask,delta_bid=d.bid,delta_ask=d.ask,long_spread=(b.bid-d.ask)/d.ask,short_spread=(b.ask-d.bid)/d.bid,skew_s=abs(b.at-d.at),signal_observed_at=max(b.observed,d.observed),usd_usdt_parity_assumed=True)

class DeltaMinutes:
    """Contiguous observed trade close. Caller reorders using event timestamps.
    Drop initial partial minute and every gap; no REST backfill or Color path.
    """
    def __init__(self):self.reset()
    def reset(self):self.minute=None;self.full=False;self.last=None
    def trade(self,price,at,now):
        if not all(math.isfinite(x) for x in (price,at,now)) or price<=0 or not 0<=now-at<=5:return None
        minute=int(at//60)*60
        if self.last is not None and at<self.last:return None
        self.last=at
        if self.minute is None:self.minute=minute;self.close=price;return None
        if minute==self.minute:self.close=price;return None
        consecutive=minute==self.minute+60
        out=Close(self.minute+60,self.close,now) if consecutive and self.full else None
        self.minute=minute;self.close=price;self.full=consecutive
        return out

class LeadLagLedger(Ledger):
    """Keep independent paper wallets and attach immutable decision evidence."""
    def __init__(self,path,now):
        super().__init__(path,max_positions=2,max_margin=200.)
        self.context=None
        for id in LANES:self.register(id,0,CONFIG,now)
    def event(self,id,now,kind,**payload):
        if self.context is not None and kind in ("modeled_entry","entry_unfilled","modeled_exit_requested"):
            payload["signal"]=dict(self.context)
        super().event(id,now,kind,**payload)
    def decide(self,id,signal,quote,market,now):
        lane=self.lane(id);p=lane["state"]["position"];side=p["side"] if p else 0
        if signal is None:return "HOLD"
        minute=signal.get("minute_end")
        seq=minute if id==CANDLE else lane["cursor"]+1
        if seq<=lane["cursor"]:return "HOLD"
        decision=action(side,signal["long_spread"],signal["short_spread"])
        # A pending exit must not create a reverse position. A closed-candle
        # decision is consumed even when the executable quote is unavailable.
        if p and p.get("pending_exit"):decision="HOLD"
        if decision=="HOLD":
            if id==CANDLE:self.advance_cursor(id,seq)
            return decision
        self.context=dict(signal,decision=decision,decision_at=now,quote_at=quote.at if quote else None,simulated=True,actual_fill=False)
        try:
            if decision.startswith("OPEN"):
                direction=1 if decision=="OPEN_LONG" else -1
                self.consume(id,seq,"entry",dict(side=direction,entry_at=now),signal["signal_observed_at"],now,quote,market)
            else:
                self.consume(id,seq,"trade_closed",dict(entry_at=p["signal_entry_at"],reason="spread_convergence"),signal["signal_observed_at"],now,quote,market)
            self.advance(id,now,quote,market)
        finally:self.context=None
        return decision
    def protect(self,id,now,quote,market):
        l=self.lane(id);s=l["state"];p=s["position"]
        if not p or p.get("pending_exit"):return
        mark=market.get("mark");terms=market.get("terms") or {};qty=l["config"]["qty"]
        if mark is None or not 0<=now-market.get("mark_at",0)<=5 or not 0<=now-market.get("product_at",0)<=600 or not p["funding_complete"] or qty*mark>terms.get("threshold",0):return
        # 0.2 ETH USD points before modeled maintenance breach, no fixed SL/TP.
        adverse=mark-p["side"]*.2
        if adverse<=0:return
        risk=isolated_margin_estimate(p["side"],qty,p["entry"],adverse,p["margin"],terms["maintenance"],p["fee_rate"],p["funding"])
        if risk["at_risk"]:
            with self.db:
                p["pending_exit"]=dict(reason="modeled_pre_liquidation",requested_at=now)
                self.event(id,now,"pre_liquidation_requested",mark=mark,buffer_points=.2,**risk)
                self._save(id,l["cursor"],s)
            return True
        return False

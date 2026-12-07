"""Shared runtime primitives. Public transport only; never changes frozen signals.
Clock decisions use monotonic time. Failover always starts a new data epoch.
"""
import math,time
from collections import deque
from dataclasses import dataclass

class RequestBudget:
    """Rolling bounded request budget for a single public-data hub."""
    def __init__(self,limit=30,period=1.0,clock=time.monotonic):
        if limit<1 or period<=0:raise ValueError("invalid budget")
        self.limit=limit;self.period=period;self.clock=clock;self.sent=deque()
    def admit(self):
        now=self.clock()
        while self.sent and now-self.sent[0]>=self.period:self.sent.popleft()
        if len(self.sent)>=self.limit:return False
        self.sent.append(now);return True

class FeedSelector:
    """Rotate on failure, return to primary only at a natural reconnect.
    No overlapping streams; clients MUST invalidate setups on every switch.
    """
    def __init__(self,urls):
        self.urls=tuple(dict.fromkeys(urls));self.index=0;self.failures=0
        if not self.urls:raise ValueError("missing feed")
    @property
    def url(self):return self.urls[self.index]
    def failed(self):
        self.failures+=1;self.index=(self.index+1)%len(self.urls);return self.url
    def next_session(self):self.index=0;return self.url

@dataclass
class RiskObservation:
    """Shadow evidence only: a raw event could cross an already durable stop.
    No mutation, no fill, no assertion that earlier buffered events are known.
    """
    last_at:float=0.
    crossings:int=0
    max_receive_age_s:float=0.
    def observe(self,position,price,at,now):
        if not all(math.isfinite(x) for x in (price,at,now)) or price<=0 or not 0<=now-at<=5 or at<self.last_at:return False
        self.last_at=at
        self.max_receive_age_s=max(self.max_receive_age_s,now-at)
        crossed=bool(position and at>=position["entry_at"] and position["side"]*(price-position["stop"])<=0)
        self.crossings+=int(crossed)
        return crossed

def closed_drawdown(nets,baseline):
    if not math.isfinite(baseline) or baseline<=0:raise ValueError("invalid baseline")
    equity=peak=baseline;usd=pct=0.
    for n in nets:
        if not math.isfinite(n):raise ValueError("invalid realized pnl")
        equity+=n;peak=max(peak,equity)
        usd=max(usd,peak-equity);pct=max(pct,100*(peak-equity)/peak)
    return usd,pct

def executable_shadow(side,entry,exit,bid_entry,ask_entry,bid_exit,ask_exit,quantity,fee=.00059):
    """Comparison only. Quotes must have been freshness-validated by caller."""
    if side not in (-1,1) or not all(math.isfinite(x) and x>0 for x in (entry,exit,bid_entry,ask_entry,bid_exit,ask_exit,quantity)) or bid_entry>ask_entry or bid_exit>ask_exit:raise ValueError("invalid quotes")
    a,b=(ask_entry,bid_exit) if side==1 else (bid_entry,ask_exit)
    trade=(side*(exit-entry)-fee*(entry+exit))*quantity
    quote=(side*(b-a)-fee*(a+b))*quantity
    return dict(trade_net_usd=trade,quote_net_usd=quote,spread_effect_usd=quote-trade)

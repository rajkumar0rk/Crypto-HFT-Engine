"""Opt-in public-only local failover; no signing, no private routing.
The normal public endpoint is still a last-resort fallback. A rate-limit
response is never bypassed by rotating endpoints.
"""
import os
import requests
from runtime_safety import FeedSelector
from host_public_budget import configured_budget
BASE="https://api.india.delta.exchange"
DIRECT_WS="wss://public-socket.india.delta.exchange"
RESTS=("http://127.0.0.1:8771","http://127.0.0.1:8770",BASE)
STREAMS=("ws://127.0.0.1:8771/ws","ws://127.0.0.1:8770/ws",DIRECT_WS)

class PublicSession(requests.Session):
    def __init__(self):
        super().__init__();self.host_budget=configured_budget()
    def request(self,method,url,**kw):
        if method.upper()!="GET" or not url.startswith(("http://127.0.0.1:8770/v2/","http://127.0.0.1:8771/v2/",BASE+"/v2/")):raise ValueError("not public market read")
        tail="/v2/"+url.split("/v2/",1)[1]
        if not (tail.startswith("/v2/tickers/") or tail.startswith("/v2/products/") or tail in ("/v2/history/candles","/v2/tickers")):raise ValueError("unsupported public endpoint")
        if kw.get("headers",{}).get("api-key") or kw.get("auth"):raise ValueError("credentials forbidden")
        result=None;last=None
        for host in RESTS:
            opts=dict(kw)
            if host!=BASE:opts["timeout"]=(.5,4)
            elif self.host_budget is not None and not self.host_budget.admit():
                refused=requests.Response();refused.status_code=429;refused.headers['Retry-After']='1';refused.url=host+tail;return refused
            try:
                result=super().request(method,host+tail,**opts)
                if result.status_code not in (502,503,504):return result
                last=None
            except requests.RequestException as exc:last=exc
        if last:raise last
        return result

class StreamFailover:
    def __init__(self):
        self.selector=FeedSelector(STREAMS)
    @property
    def source(self):return self.selector.url
    def connect(self,websocket,timeout=8):
        return websocket.create_connection(self.selector.url,timeout=timeout)
    def failed(self):self.selector.failed()

import math,heapq
REORDER_SECONDS = 2.0
MAX_TRADE_AGE = 5.0
MAX_BUFFERED_TRADES = 16384
class TradeReorder:
    def __init__(self, window=REORDER_SECONDS):
        self.window=window
        self.heap=[]
        self.counter=0
        self.last_emitted=0.
        self.latest_received=0.
        self.reordered=0
        self.late=0
        self.max_reorder_s=0.
        self.max_emission_age_s=0.

    def push(self,price,at,now):
        if not all(math.isfinite(v) for v in (price,at,now)) or price<=0:
            return "invalid"
        if at>now or now-at>MAX_TRADE_AGE or at<self.last_emitted:
            self.late+=1
            return "late"
        if len(self.heap)>=MAX_BUFFERED_TRADES:
            return "overflow"
        if at<self.latest_received:
            self.reordered+=1
            self.max_reorder_s=max(self.max_reorder_s,self.latest_received-at)
        self.latest_received=max(self.latest_received,at)
        self.counter+=1
        heapq.heappush(self.heap,(at,self.counter,price))
        return "accepted"

    def ready(self,now):
        while self.heap and self.heap[0][0]<=now-self.window:
            at,_,price=heapq.heappop(self.heap)
            if at<self.last_emitted:
                self.late+=1
                continue
            self.last_emitted=at
            self.max_emission_age_s=max(self.max_emission_age_s,now-at)
            yield price,at

    def metrics(self):
        return dict(reorder_window_s=self.window,reordered_trades=self.reordered,
            late_trades=self.late,max_reorder_s=round(self.max_reorder_s,6),
            max_emission_age_s=round(self.max_emission_age_s,6),
            buffered_trades=len(self.heap))


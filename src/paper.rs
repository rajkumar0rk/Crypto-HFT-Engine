use crate::{Config, Engine, Event, Quote, Side, Venue, SIZE_SCALE, strategy::{Signals,Strategy},maker::{Resting,Trade}};
#[derive(Clone, Copy, Debug)]
#[derive(serde::Serialize,serde::Deserialize)]
pub struct PaperConfig {
    pub capital_micro: i64,
    pub lots: u32,
    pub btc_per_lot_sats: u64,
    pub latency_ns: u64,
    pub order_timeout_ns: u64,
    pub hold_ns: u64,
    pub stop_ppm: i64,
    pub take_ppm: i64,
    pub slip_ppm: u32,
    pub loss_limit_micro: i64,
    pub max_trades: u64,
    pub maker_fee_ppm:Option<u32>,
    pub clock_guard_ns:u64,
}
impl Default for PaperConfig {
    fn default() -> Self { Self { capital_micro: 100_000_000, lots: 1, btc_per_lot_sats: 100_000,
        latency_ns: 100_000_000, order_timeout_ns: 500_000_000, hold_ns: 5_000_000_000,
        stop_ppm: 2000, take_ppm: 2500, slip_ppm: 50, loss_limit_micro: 10_000_000, max_trades: 100, maker_fee_ppm:None, clock_guard_ns:50_000_000 } }
}
#[derive(Clone, Copy, Debug)]
#[derive(serde::Serialize,serde::Deserialize)]
struct Pending { side: Side, sent: u64, ready: u64, expires: u64, limit:Option<i64> }
#[derive(Clone, Copy, Debug)]
#[derive(serde::Serialize,serde::Deserialize)]
struct Position { side: Side, price: i64, opened: u64, fee: i128, funding:i128 }
#[derive(Clone, Copy, Debug, Default)]
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Report {
    pub entries: u64, pub closed: u64, pub wins: u64, pub expired: u64, pub rejected: u64,
    pub net_micro: i128, pub fees_micro: i128, pub max_dd_micro: i128, pub funding_micro:i128,
    pub unresolved: bool, pub halted: bool,
}
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Paper {
    engine: Engine, cfg: Config, p: PaperConfig, signals: Signals,
    pending: Option<Pending>, position: Option<Position>, exit: Option<u64>,
    report: Report, peak: i128, last: u64, resting:Option<Resting>, anchor:Option<u64>, last_funding:Option<u64>,
}
impl Paper {
    pub fn new(cfg: Config, p: PaperConfig) -> Result<Self, &'static str> { Self::with_strategy(cfg,p,Strategy::Convergence) }
    pub fn with_strategy(cfg: Config, p: PaperConfig, strategy:Strategy) -> Result<Self, &'static str> {
        if p.lots == 0 || p.lots > 1000 || p.btc_per_lot_sats == 0 || p.btc_per_lot_sats > 100_000_000
            || p.capital_micro <= 0 || p.loss_limit_micro <= 0 || p.latency_ns == 0
            || p.order_timeout_ns <= p.latency_ns || p.hold_ns == 0 || p.stop_ppm <= 0
            || p.take_ppm <= 0 || p.max_trades == 0 || p.slip_ppm > 100_000
            || p.maker_fee_ppm.is_some_and(|f|f>100_000 || p.lots!=1) || cfg.round_trip_fee_ppm > 100_000 { return Err("invalid paper configuration"); }
        Ok(Self { engine: Engine::default(), cfg, p, signals:Signals::new(strategy), pending: None, position: None, exit: None,
            report: Report::default(), peak: 0, last: 0, resting:None,anchor:None,last_funding:None })
    }
    pub fn set_anchor(&mut self,utc:u64){self.anchor=Some(utc);}
    pub fn set_fx(&mut self,fx:i64){
        self.cfg.usdt_usd=fx;
        if fx<=0 && matches!(self.signals.strategy,Strategy::Convergence|Strategy::Consensus|Strategy::LeadLag|Strategy::SpreadReversion|Strategy::TradeLeadLag){
            self.cancel_entry();
        }
    }
    fn cancel_entry(&mut self){
        if self.pending.take().is_some(){self.report.expired+=1;}
        if self.resting.take().is_some(){self.report.expired+=1;}
    }
    pub fn trade(&mut self,t:Trade){
        if t.at_ns<self.last{self.report.halted=true;self.cancel_entry();return;}
        self.last=t.at_ns;
        if self.resting.is_some_and(|r|t.at_ns>r.expires){self.cancel_entry();}
        let Some(mut r)=self.resting else{return;};
        if r.trade(t){
            self.resting=None;
            let fee=(self.notional(r.price)*self.p.maker_fee_ppm.unwrap_or(0) as i128+999_999)/1_000_000;
            self.position=Some(Position{side:r.side,price:r.price,opened:t.at_ns,fee,funding:0});
            self.report.entries+=1;
        }else{self.resting=Some(r);}
    }
    // Actual settlement input, signed rate in ppm; positive means long pays.
    // Apply exactly once, before the first market event strictly after settlement.
    pub fn funding(&mut self,at:u64,rate_ppm:i64,mark:i64)->Result<(), &'static str>{
        if mark<=0 || rate_ppm.unsigned_abs()>100_000 || self.last_funding.is_some_and(|x|at<=x) || at<self.last{return Err("invalid funding settlement order or value");}
        self.last=at;self.last_funding=Some(at);
        if let Some(pos)=self.position{
            if pos.opened<at{
                let cost=self.notional(mark)*rate_ppm as i128;
                let signed=if pos.side==Side::Long{-cost}else{cost};
                // Round against simulated P&L.
                let amount=signed.div_euclid(1_000_000);
                if let Some(p)=&mut self.position{p.funding+=amount;}
            }
        }
        Ok(())
    }
    pub fn reference_trade_signal(&mut self,venue:Venue,at:u64,trade_price:i64,prior_price:i64){
        if self.signals.strategy!=Strategy::TradeLeadLag||venue==Venue::Delta||self.cfg.usdt_usd<=0||prior_price<=0||trade_price<=0{return;}
        let Some(q)=self.engine.quote(venue)else{return;};
        let Some(d)=self.engine.quote(Venue::Delta)else{return;};
        if at.checked_sub(q.received_ns).is_none_or(|x|x>self.cfg.max_age_ns)
            || at.checked_sub(d.received_ns).is_none_or(|x|x>self.cfg.max_age_ns)
            ||q.received_ns.abs_diff(d.received_ns)>self.cfg.max_skew_ns{return;}
        let move_ppm=(trade_price as i128-prior_price as i128)*1_000_000/prior_price as i128;
        let conv=|v:i64|v as i128*self.cfg.usdt_usd as i128/1_000_000-self.cfg.basis as i128;
        let cost=self.cfg.round_trip_fee_ppm as i128+self.cfg.extra_cost_ppm as i128;
        let long=(conv(q.bid)-d.ask as i128)*1_000_000/d.ask as i128;
        let short=(d.bid as i128-conv(q.ask))*1_000_000/d.bid as i128;
        if move_ppm>=20&&long>cost{self.external_entry(at,Side::Long,d);}
        if move_ppm<=-20&&short>cost{self.external_entry(at,Side::Short,d);}
    }
    pub fn spot_basis_signal(&mut self,at:u64,index:i64){
        if self.signals.strategy!=Strategy::SpotBasis||index<=0{return;}
        let Some(d)=self.engine.quote(Venue::Delta)else{return;};
        if at.checked_sub(d.received_ns).is_none_or(|x|x>self.cfg.max_age_ns){return;}
        let ref_price=index as i128-self.cfg.basis as i128;
        let cost=self.cfg.round_trip_fee_ppm as i128+self.cfg.extra_cost_ppm as i128;
        let long=(ref_price-d.ask as i128)*1_000_000/d.ask as i128;
        let short=(d.bid as i128-ref_price)*1_000_000/d.bid as i128;
        if long>cost{self.external_entry(at,Side::Long,d);}
        if short>cost{self.external_entry(at,Side::Short,d);}
    }
    fn external_entry(&mut self,at:u64,side:Side,d:Quote){
        if at<self.last||self.report.halted||self.position.is_some()||self.resting.is_some()||self.pending.is_some(){return;}
        self.last=at;
        let limit=if self.p.maker_fee_ppm.is_some(){if self.anchor.is_none(){return;}Some(if side==Side::Long{d.bid}else{d.ask})}else{None};
        self.pending=Some(Pending{side,sent:at,limit,ready:at.saturating_add(self.p.latency_ns),expires:at.saturating_add(self.p.order_timeout_ns)});
    }
    fn notional(&self, price: i64) -> i128 {
        price as i128 * self.p.lots as i128 * self.p.btc_per_lot_sats as i128 / SIZE_SCALE as i128
    }
    fn price(&self, q: Quote, buy: bool) -> i64 {
        let p = if buy { q.ask } else { q.bid };
        let slip = (p as i128 * self.p.slip_ppm as i128 + 999_999) / 1_000_000;
        (if buy { p as i128 + slip } else { p as i128 - slip }).clamp(1, i64::MAX as i128) as i64
    }
    fn depth(&self, q: Quote, buy: bool) -> bool {
        (if buy { q.ask_size } else { q.bid_size }) >= self.p.lots as i64 * SIZE_SCALE
    }
    fn fee(&self, price: i64) -> i128 {
        // Round upward; conservative equal per-side split.
        (self.notional(price) * self.cfg.round_trip_fee_ppm as i128 + 1_999_999) / 2_000_000
    }
    pub fn apply(&mut self, e: Event) {
        if e.at_ns < self.last { self.report.halted = true; self.cancel_entry(); return; }
        self.last = e.at_ns;
        let candidates = self.engine.apply(e, self.cfg);
        // Never fill on an invalid or regressing quote rejected by the shared engine.
        let e = Event { quote: self.engine.quote(e.venue).filter(|q|Some(*q)==e.quote), ..e };
        let side=self.signals.apply(e,self.cfg,candidates);
        if e.quote.is_none() {
            self.cancel_entry();
        }
        if self.pending.is_some_and(|p| e.at_ns > p.expires) {
            self.pending = None; self.report.expired += 1;
        }
        if self.resting.is_some_and(|r|e.at_ns>r.expires){self.cancel_entry();}
        if let Some(pos) = self.position {
            if e.at_ns.saturating_sub(pos.opened) >= self.p.hold_ns && self.exit.is_none() {
                self.exit = Some(e.at_ns.saturating_add(self.p.latency_ns));
            }
            if e.venue == Venue::Delta {
                if let Some(q) = e.quote.filter(|q| q.valid() && q.received_ns == e.at_ns) {
                    let buy = pos.side == Side::Short;
                    let px = self.price(q, buy);
                    let movement = (if buy { pos.price as i128 - px as i128 } else { px as i128 - pos.price as i128 })
                        * 1_000_000 / pos.price as i128;
                    if self.exit.is_none() && (movement <= -(self.p.stop_ppm as i128) || movement >= self.p.take_ppm as i128) {
                        self.exit = Some(e.at_ns.saturating_add(self.p.latency_ns));
                    }
                    if self.exit.is_some_and(|t| e.at_ns >= t) && self.depth(q, buy) {
                        let gross = if buy { self.notional(pos.price) - self.notional(px) }
                            else { self.notional(px) - self.notional(pos.price) };
                        let fee = self.fee(px);
                        let net = gross - pos.fee - fee + pos.funding;
                        self.report.funding_micro+=pos.funding;
                        self.report.closed += 1;
                        self.report.wins += u64::from(net > 0);
                        self.report.net_micro += net;
                        self.report.fees_micro += fee + pos.fee;
                        self.peak = self.peak.max(self.report.net_micro);
                        self.report.max_dd_micro = self.report.max_dd_micro.max(self.peak - self.report.net_micro);
                        self.position = None; self.exit = None;
                        if self.report.net_micro <= -(self.p.loss_limit_micro as i128)
                            || self.report.max_dd_micro >= self.p.loss_limit_micro as i128 || self.report.closed >= self.p.max_trades { self.report.halted = true; }
                    }
                }
            }
            return;
        }
        if self.report.halted || self.resting.is_some() { return; }
        if let Some(pending) = self.pending {
            if e.venue == Venue::Delta && e.at_ns > pending.sent && e.at_ns >= pending.ready {
                if let Some(q) = e.quote.filter(|q| q.valid() && q.received_ns == e.at_ns) {
                    self.pending = None;
                    let buy = pending.side == Side::Long;
                    if let Some(limit)=pending.limit{
                        let fee=(self.notional(limit)*self.p.maker_fee_ppm.unwrap_or(0) as i128+999_999)/1_000_000;
                        if self.notional(limit)+fee>self.p.capital_micro as i128+self.report.net_micro{self.report.rejected+=1;return;}
                        self.resting=self.anchor.and_then(|a|Resting::activate(pending.side,limit,q,pending.expires,a,self.p.clock_guard_ns));
                        if self.resting.is_none(){self.report.rejected+=1;}
                        return;
                    }
                    let px = self.price(q, buy);
                    let fee = self.fee(px);
                    // Model IOC: no fill if displayed L1 size is insufficient.
                    // 1x capital cap; actual order fills can still differ.
                    if self.depth(q, buy) && self.notional(px) + fee <= self.p.capital_micro as i128 + self.report.net_micro {
                        self.position = Some(Position { side: pending.side, price: px, opened: e.at_ns, fee, funding:0 });
                        self.report.entries += 1;
                    } else { self.report.rejected += 1; }
                }
            }
            return;
        }
        if let Some(side) = side {
            let limit=if self.p.maker_fee_ppm.is_some(){let Some(q)=self.engine.quote(Venue::Delta) else{return;};if self.anchor.is_none() || e.at_ns.saturating_sub(q.received_ns)>self.cfg.max_age_ns{return;}Some(if side==Side::Long{q.bid}else{q.ask})}else{None};
            self.pending = Some(Pending { side, sent: e.at_ns,limit,
                ready: e.at_ns.saturating_add(self.p.latency_ns), expires: e.at_ns.saturating_add(self.p.order_timeout_ns) });
        }
    }
    // Downtime is a market-data gap; pending entries cancel, open positions retain their cost and must exit at fresh observed prices.
    pub fn retire(&mut self,at:u64){self.report.halted=true;self.recover_gap(at);}
    pub fn recover_gap(&mut self,at:u64){self.cancel_entry();if self.position.is_some(){self.exit=Some(at.saturating_add(self.p.latency_ns));}}
    pub fn position_open(&self)->bool{self.position.is_some()}
    pub fn entry_pending(&self)->bool{self.pending.is_some()||self.resting.is_some()}
    pub fn report(&self) -> Report {
        Report { unresolved: self.position.is_some() || self.resting.is_some() || self.pending.is_some(), ..self.report }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    fn e(v: Venue, t: u64, b: i64, a: i64, size: i64) -> Event {
        Event { venue: v, at_ns: t, quote: Some(Quote { bid: b, ask: a, bid_size: size,
            ask_size: size, exchange_ns: t, received_ns: t, sequence: t }) }
    }
    #[test] fn future_fill_and_exit() {
        let mut p = Paper::new(Config { usdt_usd: 1_000_000, ..Config::default() },
            PaperConfig { latency_ns: 10, hold_ns: 20, slip_ppm: 0, ..PaperConfig::default() }).unwrap();
        p.apply(e(Venue::Delta,1,50_000_000_000,50_000_500_000,SIZE_SCALE));
        p.apply(e(Venue::Binance,2,50_200_000_000,50_200_500_000,SIZE_SCALE));
        p.apply(e(Venue::Delta,11,50_000_000_000,50_000_500_000,SIZE_SCALE));
        assert_eq!(p.report().entries,0);
        p.apply(e(Venue::Delta,12,50_000_000_000,50_000_500_000,SIZE_SCALE));
        assert_eq!(p.report().entries,1);
        p.apply(e(Venue::Delta,32,50_150_000_000,50_150_500_000,SIZE_SCALE));
        assert!(p.report().unresolved);
        p.apply(e(Venue::Delta,42,50_150_000_000,50_150_500_000,SIZE_SCALE));
        assert_eq!(p.report().closed,1);
        assert!(p.report().net_micro > 0);
        assert!(!p.report().unresolved);
    }
    #[test] fn funding_is_charged_once_on_open_position(){
        let mut p=Paper::new(Config{usdt_usd:1_000_000,..Config::default()},PaperConfig{latency_ns:10,hold_ns:20,slip_ppm:0,..PaperConfig::default()}).unwrap();
        p.apply(e(Venue::Delta,1,50_000_000_000,50_000_500_000,SIZE_SCALE));
        p.apply(e(Venue::Binance,2,50_200_000_000,50_200_500_000,SIZE_SCALE));
        p.apply(e(Venue::Delta,12,50_000_000_000,50_000_500_000,SIZE_SCALE));
        p.funding(20,100,50_000_000_000).unwrap();
        assert!(p.funding(20,100,50_000_000_000).is_err());
        p.apply(e(Venue::Delta,32,50_150_000_000,50_150_500_000,SIZE_SCALE));
        p.apply(e(Venue::Delta,42,50_150_000_000,50_150_500_000,SIZE_SCALE));
        assert_eq!(p.report().funding_micro,-5000);
        assert_eq!(p.report().closed,1);
    }
    #[test] fn disconnect_cancels_and_depth_rejects() {
        let mut p = Paper::new(Config { usdt_usd: 1_000_000, ..Config::default() },
            PaperConfig { latency_ns: 10, ..PaperConfig::default() }).unwrap();
        p.apply(e(Venue::Delta,1,50_000_000_000,50_000_500_000,SIZE_SCALE));
        p.apply(e(Venue::Binance,2,50_200_000_000,50_200_500_000,SIZE_SCALE));
        p.apply(Event { venue: Venue::Binance, at_ns: 3, quote: None });
        p.apply(e(Venue::Delta,12,50_000_000_000,50_000_500_000,SIZE_SCALE));
        assert_eq!(p.report().entries,0);
        p.apply(e(Venue::Binance,13,50_200_000_000,50_200_500_000,SIZE_SCALE));
        p.apply(e(Venue::Delta,23,50_000_000_000,50_000_500_000,SIZE_SCALE-1));
        assert_eq!(p.report().rejected,1);
    }
}

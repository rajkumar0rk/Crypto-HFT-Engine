//! Two-sided passive quote-cycle simulator. A data gap invalidates outstanding simulated orders.
use crate::{Config,Quote,Side,SIZE_SCALE,maker::{Resting,Trade},paper::PaperConfig};
#[derive(Clone,Copy,Debug)]
#[derive(serde::Serialize,serde::Deserialize)]
struct Pending{bid:i64,ask:i64,ready:u64,expires:u64}
#[derive(Clone,Copy,Debug)]
#[derive(serde::Serialize,serde::Deserialize)]
struct Pair{bid:Resting,ask:Resting}
#[derive(Clone,Copy,Debug)]
#[derive(serde::Serialize,serde::Deserialize)]
struct Inventory{side:Side,price:i64,fee:i128,opened:u64,opposite:Resting,funding:i128}
#[derive(Clone,Copy,Debug,Default)]
#[derive(serde::Serialize,serde::Deserialize)]
pub struct MarketReport{
    pub quote_pairs:u64,pub rejected_pairs:u64,pub cancelled_pairs:u64,pub entries:u64,pub maker_exits:u64,pub taker_exits:u64,
    pub wins:u64,pub net_micro:i128,pub fees_micro:i128,pub funding_micro:i128,pub max_dd_micro:i128,pub halted:bool,pub unresolved:bool,pub invalid_gap:bool,
}
#[derive(serde::Serialize,serde::Deserialize)]
pub struct MarketMaker{
    p:PaperConfig,cfg:Config,anchor:u64,maker_fee:u32,pending:Option<Pending>,pair:Option<Pair>,inventory:Option<Inventory>,report:MarketReport,peak:i128,last:u64,last_trade:Option<(u64,i64,i64,Side)>,last_funding:Option<u64>,last_quote:Option<Quote>,
}
impl MarketMaker{
    pub fn new(anchor:u64,cfg:Config,p:PaperConfig)->Result<Self,&'static str>{
        let maker_fee=p.maker_fee_ppm.ok_or("market-making requires explicit HFT_MAKER_FEE_PPM")?;
        if p.lots!=1||p.btc_per_lot_sats==0||p.btc_per_lot_sats>100_000_000||p.capital_micro<=0||p.latency_ns==0||p.order_timeout_ns<=p.latency_ns||p.loss_limit_micro<=0||p.max_trades==0||maker_fee>100_000||cfg.round_trip_fee_ppm>100_000||p.slip_ppm>100_000{return Err("invalid market maker settings");}
        Ok(Self{p,cfg,anchor,maker_fee,pending:None,pair:None,inventory:None,report:MarketReport::default(),peak:0,last:0,last_trade:None,last_funding:None,last_quote:None})
    }
    fn notional(&self,p:i64)->i128{p as i128*self.p.btc_per_lot_sats as i128/SIZE_SCALE as i128}
    fn fee(&self,p:i64,maker:bool)->i128{
        let n=self.notional(p);
        if maker{(n*self.maker_fee as i128+999_999)/1_000_000}else{(n*self.cfg.round_trip_fee_ppm as i128+1_999_999)/2_000_000}
    }
    pub fn retire(&mut self){self.gap();self.report.halted=true;}
    pub fn position_open(&self)->bool{self.inventory.is_some()}
    pub fn gap(&mut self){
        if self.pair.is_some()||self.inventory.is_some()||self.pending.is_some(){
            // Could have filled during the missing interval; never count a fabricated cancellation or exit.
            self.report.invalid_gap=true;self.report.halted=true;
        }
        self.last_quote=None;self.last_trade=None;
    }
    fn close(&mut self,pos:Inventory,price:i64,maker:bool){
        let fee=self.fee(price,maker);let gross=if pos.side==Side::Long{self.notional(price)-self.notional(pos.price)}else{self.notional(pos.price)-self.notional(price)};
        let net=gross-pos.fee-fee+pos.funding;
        self.report.net_micro+=net;self.report.fees_micro+=pos.fee+fee;self.report.funding_micro+=pos.funding;
        self.report.wins+=u64::from(net>0);
        if maker{self.report.maker_exits+=1;}else{self.report.taker_exits+=1;}
        self.peak=self.peak.max(self.report.net_micro);self.report.max_dd_micro=self.report.max_dd_micro.max(self.peak-self.report.net_micro);
        self.inventory=None;
        if self.report.net_micro<=-(self.p.loss_limit_micro as i128)||self.report.max_dd_micro>=self.p.loss_limit_micro as i128||self.report.entries>=self.p.max_trades{self.report.halted=true;}
    }
    pub fn quote(&mut self,q:Quote){
        if q.received_ns<self.last||!q.valid()||self.last_quote.is_some_and(|old|q.exchange_ns<old.exchange_ns){self.gap();return;}
        self.last=q.received_ns;self.last_quote=Some(q);
        if self.report.halted{return;}
        let at=q.received_ns;
        if let Some(pos)=self.inventory{
            // The opposite maker order stays live until its predeclared expiry (including cancel latency).
            // No crossing exit until that cancellation is assumed effective.
            if at>pos.opposite.expires&&at>=pos.opposite.expires.saturating_add(self.p.latency_ns){
                let buy=pos.side==Side::Short;
                let depth=if buy{q.ask_size}else{q.bid_size};
                if depth>=SIZE_SCALE{
                    let base=if buy{q.ask}else{q.bid};
                    let slip=(base as i128*self.p.slip_ppm as i128+999_999)/1_000_000;
                    let px=(if buy{base as i128+slip}else{base as i128-slip}).clamp(1,i64::MAX as i128)as i64;
                    self.close(pos,px,false);
                }
            }
            return;
        }
        if self.pair.is_some_and(|p|at>p.bid.expires){self.pair=None;self.report.cancelled_pairs+=1;}
        if self.pair.is_some(){return;}
        if let Some(p)=self.pending{
            if at>p.expires{self.pending=None;self.report.rejected_pairs+=1;return;}
            if at<p.ready{return;}
            self.pending=None;
            // Atomic acceptance is a deliberately narrow paper assumption: both original quote prices
            // must still be the best prices, and reserve capital for both orders.
            let required=self.notional(p.bid)+self.notional(p.ask)+self.fee(p.bid,true)+self.fee(p.ask,true);
            if required>self.p.capital_micro as i128+self.report.net_micro{self.report.rejected_pairs+=1;return;}
            let expires=at.saturating_add(self.p.hold_ns).saturating_add(self.p.latency_ns);
            if let (Some(bid),Some(ask))=(Resting::activate(Side::Long,p.bid,q,expires,self.anchor,self.p.clock_guard_ns),Resting::activate(Side::Short,p.ask,q,expires,self.anchor,self.p.clock_guard_ns)){
                self.pair=Some(Pair{bid,ask});self.report.quote_pairs+=1;
            }else{self.report.rejected_pairs+=1;}
            return;
        }
        // Quote only if current displayed spread covers both maker commissions and cost buffer.
        let spread=(q.ask-q.bid)as i128*1_000_000/q.mid()as i128;
        if spread>2*self.maker_fee as i128+self.cfg.extra_cost_ppm as i128{
            self.pending=Some(Pending{bid:q.bid,ask:q.ask,ready:at.saturating_add(self.p.latency_ns),expires:at.saturating_add(self.p.order_timeout_ns)});
        }
    }
    pub fn trade(&mut self,t:Trade){
        if t.at_ns<self.last{self.gap();return;}self.last=t.at_ns;
        if self.report.halted{return;}
        let fingerprint=(t.exchange_ns,t.price,t.size,t.aggressor);
        if self.last_trade==Some(fingerprint){return;}self.last_trade=Some(fingerprint);
        if let Some(mut pos)=self.inventory{
            if pos.opposite.trade(t){self.close(pos,pos.opposite.price,true);}else{self.inventory=Some(pos);}
            return;
        }
        if let Some(mut pair)=self.pair{
            if t.at_ns>pair.bid.expires{self.pair=None;self.report.cancelled_pairs+=1;return;}
            let fill=if pair.bid.trade(t){Some((pair.bid,pair.ask))}else if pair.ask.trade(t){Some((pair.ask,pair.bid))}else{None};
            if let Some((own,opposite))=fill{
                self.pair=None;self.report.entries+=1;
                self.inventory=Some(Inventory{side:own.side,price:own.price,fee:self.fee(own.price,true),opened:t.at_ns,opposite,funding:0});
            }else{self.pair=Some(pair);}
        }
    }
    pub fn funding(&mut self,at:u64,rate:i64,mark:i64)->Result<(),&'static str>{
        if at<self.last||self.last_funding.is_some_and(|v|at<=v)||rate.unsigned_abs()>100_000||mark<=0{return Err("invalid market maker settlement");}
        self.last=at;self.last_funding=Some(at);
        if let Some(pos)=self.inventory{if pos.opened<at{
            let n=self.notional(mark)*rate as i128;let amount=(if pos.side==Side::Long{-n}else{n}).div_euclid(1_000_000);
            if let Some(p)=&mut self.inventory{p.funding+=amount;}
        }}
        Ok(())
    }
    pub fn report(&self)->MarketReport{MarketReport{unresolved:self.pending.is_some()||self.pair.is_some()||self.inventory.is_some(),..self.report}}
}
#[cfg(test)]mod tests{
    use super::*;
    fn q(t:u64)->Quote{Quote{bid:50_000_000_000,ask:50_100_000_000,bid_size:SIZE_SCALE,ask_size:SIZE_SCALE,received_ns:t,exchange_ns:1000+t,sequence:t}}
    fn config()->PaperConfig{PaperConfig{capital_micro:200_000_000,maker_fee_ppm:Some(200),latency_ns:10,clock_guard_ns:0,hold_ns:100,..PaperConfig::default()}}
    #[test]fn two_distinct_trade_prints_close_inventory(){
        let mut m=MarketMaker::new(1000,Config::default(),config()).unwrap();
        m.quote(q(1));m.quote(q(11));assert_eq!(m.report().quote_pairs,1);
        m.trade(Trade{at_ns:12,exchange_ns:1012,price:q(11).bid,size:2*SIZE_SCALE,aggressor:Side::Short});
        assert_eq!(m.report().entries,1);assert!(m.report().unresolved);
        m.trade(Trade{at_ns:13,exchange_ns:1013,price:q(11).ask,size:2*SIZE_SCALE,aggressor:Side::Long});
        assert_eq!(m.report().maker_exits,1);assert!(m.report().net_micro>0);assert!(!m.report().unresolved);
    }
    #[test]fn disconnect_never_invents_fill(){let mut m=MarketMaker::new(1000,Config::default(),config()).unwrap();m.quote(q(1));m.quote(q(11));m.gap();m.quote(q(12));assert!(m.report().invalid_gap&&m.report().unresolved&&m.report().halted);assert_eq!(m.report().entries,0);}
}

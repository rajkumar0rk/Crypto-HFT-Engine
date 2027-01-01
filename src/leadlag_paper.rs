//! Native modeled Lead-Lag paper lane. Explicit terms, isolated collateral,
//! missing funding and risk evidence. Never represents actual exchange fills.
use crate::{Quote,Side,leadlag::{Action,Asset,Signal,MAX_AGE_NS}};
use serde::{Deserialize,Serialize};
const SEC:u64=1_000_000_000;
const CAPITAL:i128=10_000_000;
pub const PAPER_LEVERAGE:u32=50;
const LOT_DEPTH:i64=100_000_000;
#[derive(Clone,Copy,Debug)]
pub struct Terms{pub at:u64,pub taker_gst_ppm:u32,pub maintenance_ppm:u32,pub initial_ppm:u32,pub max_notional_micro:i64}
#[derive(Clone,Copy,Debug)]
pub struct Funding{pub at:u64,pub due:u64,pub interval:u64,pub rate_ppm:i32}
#[derive(Clone,Copy,Debug)]
pub struct Mark{pub at:u64,pub price:i64}
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub struct Position{
    pub side:Side,pub entry:i64,pub at:u64,pub margin:i128,pub fee:i128,pub funding:i128,
    pub funding_complete:bool,pub due:u64,pub interval:u64,pub pending_exit:bool,
    #[serde(default)] pub entry_signal_key:u64,
    #[serde(default)] pub entry_signal_ns:u64,
}
#[derive(Clone,Debug,Serialize,Deserialize)]
pub struct Trade{
    pub side:Side,pub entry:i64,pub exit:i64,pub entry_at:u64,pub exit_at:u64,
    pub gross_micro:i128,pub fees_micro:i128,pub funding_micro:Option<i128>,pub net_micro:Option<i128>,pub risk_exit:bool,
    #[serde(default)] pub entry_signal_id:Option<String>,
    #[serde(default)] pub exit_signal_id:Option<String>,
    #[serde(default)] pub entry_signal_ns:Option<u64>,
    #[serde(default)] pub exit_signal_ns:Option<u64>,
}
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
pub struct Lane{
    pub cash_micro:Option<i128>,pub position:Option<Position>,pub entries:u64,pub closed:u64,pub wins:u64,
    pub known_net_micro:i128,pub unknown_trades:u64,pub missing_funding:u64,pub halted:bool,pub last_ns:u64,
}
impl Default for Lane{
    fn default()->Self{Self{cash_micro:Some(CAPITAL),position:None,entries:0,closed:0,wins:0,known_net_micro:0,unknown_trades:0,missing_funding:0,halted:false,last_ns:0}}
}
fn recent(t:u64,now:u64,age:u64)->bool{t<=now&&now-t<=age}
fn notional(asset:Asset,price:i64)->i128{let divisor=match asset{Asset::Btc=>1000,Asset::Eth=>100};price as i128/divisor}
fn fee(asset:Asset,price:i64,ppm:u32)->i128{(notional(asset,price)*ppm as i128+999_999)/1_000_000}
fn signed(side:Side)->i128{if side==Side::Long{1}else{-1}}
fn fill(q:Quote,side:Side,now:u64)->Option<i64>{
    if q.bid<=0||q.ask<q.bid||q.exchange_ns>q.received_ns||!recent(q.received_ns,now,MAX_AGE_NS)||!recent(q.exchange_ns,now,MAX_AGE_NS){return None}
    match side{Side::Long if q.ask_size>=LOT_DEPTH=>Some(q.ask),Side::Short if q.bid_size>=LOT_DEPTH=>Some(q.bid),_=>None}
}
fn valid_terms(t:Terms,now:u64)->bool{
    recent(t.at,now,600*SEC)&&t.taker_gst_ppm>0&&t.taker_gst_ppm<100_000&&
    t.maintenance_ppm>0&&t.maintenance_ppm<t.initial_ppm&&t.initial_ppm<=100_000&&t.max_notional_micro>0
}
fn valid_funding(f:Funding,now:u64)->bool{
    recent(f.at,now,300*SEC)&&f.due>now&&(3600*SEC..=86400*SEC).contains(&f.interval)&&
    f.due-now<=f.interval&&f.rate_ppm.unsigned_abs()<=100_000
}
impl Lane{
    /// Compare all durable accounting/risk fields without allocating JSON.
    /// Quote-clock progression alone does not require a disk write.
    #[inline]
    pub fn durable_changed(&self,previous:Self)->bool{
        let mut before=previous;
        before.last_ns=self.last_ns;
        *self!=before
    }
    // Funding uses strictly pre-boundary evidence. Unknown settlement invalidates
    // cash and net P&L rather than assuming zero. Does not block risk exits.
    pub fn settle(&mut self,asset:Asset,now:u64,funding:Option<Funding>,mark:Option<Mark>){
        if let Some(p)=self.position.as_mut(){
            if p.interval==0{self.halted=true;p.funding_complete=false;return}
            if p.due<=now{
                let f=funding.filter(|f|f.due==p.due&&f.at<p.due&&p.due-f.at<=300*SEC&&f.interval==p.interval&&f.rate_ppm.unsigned_abs()<=100_000);
                let m=mark.filter(|m|m.price>0&&m.at<p.due&&p.due-m.at<=5*SEC);
                if let (Some(f),Some(m))=(f,m){p.funding-=signed(p.side)*notional(asset,m.price)*f.rate_ppm as i128/1_000_000;}
                else{p.funding_complete=false;self.missing_funding+=1;}
                // At most one boundary can have supplied evidence. Account
                // arithmetically for additional downtime instead of looping.
                let count=(now-p.due)/p.interval;
                if count>0{p.funding_complete=false;self.missing_funding=self.missing_funding.saturating_add(count);}
                p.due=p.due.saturating_add(count.saturating_add(1).saturating_mul(p.interval));
            }
        }
    }
    // Inputs can include a mark update without a synchronized cross-venue signal.
    pub fn step(&mut self,asset:Asset,now:u64,signal:Option<Signal>,delta:Option<Quote>,terms:Option<Terms>,funding:Option<Funding>,mark:Option<Mark>)->Option<Trade>{
        let action=signal.filter(|s|s.asset==asset&&Signal::new(asset,s.binance,s.delta,now).is_some()).map(|s|s.evaluate().for_position(self.position.as_ref().map(|p|p.side))).unwrap_or(Action::Hold);
        self.step_action(asset,now,action,delta,terms,funding,mark)
    }
    // Compatibility path for callers without a signal-correlation context.
    pub(crate) fn step_action(&mut self,asset:Asset,now:u64,action:Action,delta:Option<Quote>,terms:Option<Terms>,funding:Option<Funding>,mark:Option<Mark>)->Option<Trade>{
        self.step_action_traced(asset,now,action,delta,terms,funding,mark,0,0)
    }
    // Shared runtime supplies the exact synchronized signal that produced the action.
    pub(crate) fn step_action_traced(&mut self,asset:Asset,now:u64,action:Action,delta:Option<Quote>,terms:Option<Terms>,funding:Option<Funding>,mark:Option<Mark>,signal_key:u64,signal_ns:u64)->Option<Trade>{
        if now<self.last_ns{self.halted=true;return None}self.last_ns=now;
        self.settle(asset,now,funding,mark);
        let t=terms.filter(|t|valid_terms(*t,now));
        let m=mark.filter(|m|m.price>0&&recent(m.at,now,5*SEC));
        if let Some(p)=self.position.as_mut(){
            if let (Some(t),Some(m))=(t,m){
                let buffer=if asset==Asset::Btc{1_000_000}else{200_000};
                let risk_mark=if p.side==Side::Long{m.price.saturating_sub(buffer).max(1)}else{m.price.saturating_add(buffer)};
                let equity=p.margin+signed(p.side)*(notional(asset,risk_mark)-notional(asset,p.entry))+p.funding;
                let required=notional(asset,risk_mark)*(t.maintenance_ppm as i128+t.taker_gst_ppm as i128)/1_000_000;
                if equity<=required||!p.funding_complete{p.pending_exit=true;}
            }
            let normal=matches!((p.side,action),(Side::Long,Action::CloseLong)|(Side::Short,Action::CloseShort));
            if !normal&&!p.pending_exit{return None}
            let exit=fill(delta?,if p.side==Side::Long{Side::Short}else{Side::Long},now)?;
            let exit_fee=fee(asset,exit,t?.taker_gst_ppm);
            let p=self.position.take()?;
            let gross=signed(p.side)*(notional(asset,exit)-notional(asset,p.entry));
            let fees=p.fee+exit_fee;
            let net=p.funding_complete.then_some((gross-exit_fee+p.funding).max(-p.margin)-p.fee);
            self.cash_micro=match (self.cash_micro,net){(Some(c),Some(n))=>Some(c+n),_=>None};
            self.closed+=1;
            if let Some(n)=net{self.known_net_micro+=n;self.wins+=u64::from(n>0);}else{self.unknown_trades+=1;self.halted=true;}
            if self.cash_micro.is_none_or(|c|c<=0){self.halted=true;}
            return Some(Trade{side:p.side,entry:p.entry,exit,entry_at:p.at,exit_at:now,gross_micro:gross,fees_micro:fees,funding_micro:p.funding_complete.then_some(p.funding),net_micro:net,risk_exit:p.pending_exit,
                entry_signal_id:(p.entry_signal_key!=0).then(||Signal::trace_id_from_key(asset,p.entry_signal_key)),
                exit_signal_id:(signal_key!=0).then(||Signal::trace_id_from_key(asset,signal_key)),
                entry_signal_ns:(p.entry_signal_ns!=0).then_some(p.entry_signal_ns),exit_signal_ns:(signal_ns!=0).then_some(signal_ns)});
        }
        if self.halted{return None}
        let t=t?;let _=m?;let f=funding.filter(|f|valid_funding(*f,now))?;
        let side=match action{Action::OpenLong=>Side::Long,Action::OpenShort=>Side::Short,_=>return None};
        let entry=fill(delta?,side,now)?;
        let n=notional(asset,entry);let lev=PAPER_LEVERAGE as i128;let margin=(n+lev-1)/lev;let entry_fee=fee(asset,entry,t.taker_gst_ppm);
        if n>t.max_notional_micro as i128||margin+entry_fee>CAPITAL||self.cash_micro?<margin+entry_fee{return None}
        self.position=Some(Position{side,entry,at:now,margin,fee:entry_fee,funding:0,funding_complete:true,due:f.due,interval:f.interval,pending_exit:false,
            entry_signal_key:signal_key,entry_signal_ns:signal_ns});
        self.entries+=1;None
    }
}
#[cfg(test)]mod tests{
    use super::*;
    fn q(bid:i64,ask:i64,t:u64)->Quote{Quote{bid,ask,bid_size:LOT_DEPTH,ask_size:LOT_DEPTH,exchange_ns:t,received_ns:t,sequence:1}}
    fn terms(at:u64)->Terms{Terms{at,taker_gst_ppm:590,maintenance_ppm:5000,initial_ppm:100000,max_notional_micro:1_000_000_000}}
    fn funding(at:u64)->Funding{Funding{at,due:3600*SEC,interval:3600*SEC,rate_ppm:100}}
    fn open(l:&mut Lane,now:u64){
        let d=q(50_000_000_000,50_001_000_000,now);
        let s=Signal::new(Asset::Btc,q(50_113_000_000,50_114_000_000,now),d,now).unwrap();
        l.step(Asset::Btc,now,Some(s),Some(d),Some(terms(now)),Some(funding(now)),Some(Mark{at:now,price:d.bid}));
    }
    #[test]fn traced_open_and_close_keep_correlated_signal_ids(){
        let mut lane=Lane::default();
        let entry_ns=SEC;let delta=q(50_000_000_000,50_001_000_000,entry_ns);
        let entry_key=0x1234u64;
        lane.step_action_traced(Asset::Btc,entry_ns,Action::OpenLong,Some(delta),Some(terms(entry_ns)),
            Some(funding(entry_ns)),Some(Mark{at:entry_ns,price:delta.bid}),entry_key,entry_ns-1);
        assert_eq!(lane.position.unwrap().entry_signal_key,entry_key);
        assert_eq!(lane.position.unwrap().entry_signal_ns,entry_ns-1);
        let exit_ns=2*SEC;let exit_quote=q(50_201_000_000,50_202_000_000,exit_ns);
        let exit_key=0x5678u64;
        let trade=lane.step_action_traced(Asset::Btc,exit_ns,Action::CloseLong,Some(exit_quote),Some(terms(exit_ns)),
            Some(funding(exit_ns)),Some(Mark{at:exit_ns,price:exit_quote.bid}),exit_key,exit_ns-1).unwrap();
        assert_eq!(trade.entry_signal_id,Some(Signal::trace_id_from_key(Asset::Btc,entry_key)));
        assert_eq!(trade.exit_signal_id,Some(Signal::trace_id_from_key(Asset::Btc,exit_key)));
        assert_eq!(trade.entry_signal_ns,Some(entry_ns-1));
        assert_eq!(trade.exit_signal_ns,Some(exit_ns-1));
    }
    #[test]fn direct_comparison_matches_old_json_comparison(){
        let mut l=Lane::default();let base=l;
        l.last_ns=100;assert!(!l.durable_changed(base));
        open(&mut l,SEC);let opened=l;
        let check=|a:Lane,b:Lane|{
            let mut prev=b;prev.last_ns=a.last_ns;
            assert_eq!(a.durable_changed(b),serde_json::to_vec(&a).unwrap()!=serde_json::to_vec(&prev).unwrap());
        };
        check(l,base);l.position.as_mut().unwrap().funding=-123;check(l,opened);
        let previous=l;l.position.as_mut().unwrap().pending_exit=true;check(l,previous);
        let previous=l;l.missing_funding+=1;check(l,previous);
        let previous=l;l.halted=true;check(l,previous);
        let previous=l;l.last_ns+=1;check(l,previous);
    }
    #[test]fn requires_market_evidence_and_books_fees(){
        let mut l=Lane::default();open(&mut l,SEC);
        assert_eq!(l.entries,1);
        let t=2*SEC;let d=q(50_201_000_000,50_202_000_000,t);let s=Signal::new(Asset::Btc,d,d,t).unwrap();
        let result=l.step(Asset::Btc,t,Some(s),Some(d),Some(terms(t)),Some(funding(t)),Some(Mark{at:t,price:d.bid})).unwrap();
        assert_eq!(result.gross_micro,200_000);assert!(result.fees_micro>29_000);assert_eq!(l.cash_micro,Some(CAPITAL+result.net_micro.unwrap()));
    }
    #[test]fn unknown_funding_never_zero(){
        let mut l=Lane::default();open(&mut l,SEC);
        let t=3600*SEC;let d=q(50_001_000_000,50_002_000_000,t);
        let result=l.step(Asset::Btc,t,None,Some(d),Some(terms(t)),None,Some(Mark{at:t,price:d.bid})).unwrap();
        assert_eq!(l.missing_funding,1);assert!(result.net_micro.is_none());assert!(l.halted);
    }
    #[test]fn missing_inputs_block_entry(){
        let mut l=Lane::default();let t=SEC;let d=q(50_000_000_000,50_001_000_000,t);
        let s=Signal::new(Asset::Btc,q(50_102_000_000,50_103_000_000,t),d,t).unwrap();
        l.step(Asset::Btc,t,Some(s),Some(d),None,Some(funding(t)),Some(Mark{at:t,price:d.bid}));assert_eq!(l.entries,0);
    }

    #[test]fn new_paper_positions_use_fifty_x_margin(){
        assert_eq!(PAPER_LEVERAGE,50);
        let mut lane=Lane::default();
        open(&mut lane,SEC);
        let position=lane.position.unwrap();
        let n=notional(Asset::Btc,position.entry);
        assert_eq!(position.margin,(n+49)/50);
    }
    #[test]fn mark_risk_exit_without_signal(){
        let mut l=Lane::default();open(&mut l,SEC);let t=2*SEC;
        let d=q(45_000_000_000,45_001_000_000,t);
        let result=l.step(Asset::Btc,t,None,Some(d),Some(terms(t)),Some(funding(t)),Some(Mark{at:t,price:d.bid})).unwrap();
        assert!(result.risk_exit);assert!(result.net_micro.unwrap()<0);
    }
}

//! Shared native Lead-Lag B signal kernel. No I/O, private API or heap allocation.
use crate::{Quote,Side,Venue};
use std::time::Instant;
pub const MAX_AGE_NS:u64=2_000_000_000;
pub const MAX_SKEW_NS:u64=1_000_000_000;
#[derive(Clone,Copy,Debug,PartialEq,Eq)] pub enum Asset{Btc,Eth}
#[derive(Clone,Copy,Debug,PartialEq,Eq)] pub enum Action{Hold,OpenLong,OpenShort,CloseLong,CloseShort}
#[derive(Clone,Copy,Debug,PartialEq,Eq)] pub struct Signal{pub asset:Asset,pub binance:Quote,pub delta:Quote,pub observed_ns:u64}
fn valid(q:Quote,now:u64)->bool{
    q.bid>0&&q.ask>=q.bid&&q.bid_size>0&&q.ask_size>0&&
    q.exchange_ns<=q.received_ns&&q.received_ns<=now&&now-q.exchange_ns<=MAX_AGE_NS
}
impl Signal{
    pub fn new(asset:Asset,b:Quote,d:Quote,now:u64)->Option<Self>{
        if !valid(b,now)||!valid(d,now)||b.exchange_ns.abs_diff(d.exchange_ns)>MAX_SKEW_NS{return None}
        Some(Self{asset,binance:b,delta:d,observed_ns:b.received_ns.max(d.received_ns)})
    }
    // Precompute threshold predicates exactly: ETH entry=1/800, exit=1/3200.
    // Inputs are integer micro-USD; avoid floating point boundary drift.
    pub fn evaluate(self)->Rules{
        let l=self.binance.bid as i128-self.delta.ask as i128;
        let s=self.binance.ask as i128-self.delta.bid as i128;
        let (el,es,xl,xs)=match self.asset{
            Asset::Btc=>(l>=100_000_000,s<=-100_000_000,s<=25_000_000,l>=-25_000_000),
            Asset::Eth=>(l*800>=self.delta.ask as i128,s*800<=-(self.delta.bid as i128),
                         s*3200<=self.delta.bid as i128,l*3200>=-(self.delta.ask as i128)),
        };
        Rules{flat:if el{Action::OpenLong}else if es{Action::OpenShort}else{Action::Hold},
              long:if xl{Action::CloseLong}else{Action::Hold},short:if xs{Action::CloseShort}else{Action::Hold}}
    }
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]pub struct Rules{pub flat:Action,pub long:Action,pub short:Action}
impl Rules{pub fn for_position(self,p:Option<Side>)->Action{match p{None=>self.flat,Some(Side::Long)=>self.long,Some(Side::Short)=>self.short}}}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]pub struct Decisions{pub signal:Signal,pub paper:Action,pub demo:Action}
#[derive(Default)]pub struct Shared{quotes:[[Option<Quote>;2];2],last_ns:[u64;2]}
impl Shared{
    pub fn update(&mut self,a:Asset,v:Venue,q:Option<Quote>,now:u64,paper:Option<Side>,demo:Option<Side>)->Option<Decisions>{
        let ai=match a{Asset::Btc=>0,Asset::Eth=>1};
        let vi=match v{Venue::Delta=>0,Venue::Binance=>1,_=>return None};
        if now<self.last_ns[ai]{self.quotes[ai]=[None;2];return None}
        self.last_ns[ai]=now;
        let slot=&mut self.quotes[ai][vi];
        if let Some(q)=q{
            if !valid(q,now)||slot.is_some_and(|old|q.exchange_ns<old.exchange_ns||
                (q.sequence!=0&&old.sequence!=0&&q.sequence<old.sequence)){
                *slot=None;return None
            }
            *slot=Some(q)
        }else{*slot=None;return None}
        let signal=Signal::new(a,self.quotes[ai][1]?,self.quotes[ai][0]?,now)?;
        let rules=signal.evaluate();
        Some(Decisions{signal,paper:rules.for_position(paper),demo:rules.for_position(demo)})
    }
}
fn q(bid:i64,ask:i64,t:u64)->Quote{Quote{bid,ask,bid_size:5,ask_size:5,exchange_ns:t,received_ns:t,sequence:t}}
pub fn benchmark(n:u64){
    let mut shared=Shared::default();let start=Instant::now();let mut count=0;
    for i in 1..=n{
        let a=if i%2==0{Asset::Btc}else{Asset::Eth};
        let d=if a==Asset::Btc{50_000_000_000}else{2_000_000_000};
        let b=d+150_000_000;
        let _=shared.update(a,Venue::Delta,Some(q(d,d+1_000_000,i)),i,None,Some(Side::Short));
        count+=u64::from(std::hint::black_box(shared.update(a,Venue::Binance,Some(q(b,b+1_000_000,i)),i,None,Some(Side::Short))).is_some());
    }
    println!("synthetic shared signal pairs={n} valid={count} mean_ns_per_pair={:.2}; excludes feed parse, journal, signing and network",start.elapsed().as_nanos() as f64/n.max(1) as f64);
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn btc_thresholds_and_independent_positions(){
        let mut s=Shared::default();
        assert!(s.update(Asset::Btc,Venue::Delta,Some(q(50_000_000_000,50_001_000_000,1)),1,None,None).is_none());
        let x=s.update(Asset::Btc,Venue::Binance,Some(q(50_101_000_000,50_102_000_000,2)),2,None,Some(Side::Short)).unwrap();
        assert_eq!((x.paper,x.demo),(Action::OpenLong,Action::CloseShort));
        let x=s.update(Asset::Btc,Venue::Binance,Some(q(49_899_000_000,49_900_000_000,3)),3,None,Some(Side::Long)).unwrap();
        assert_eq!((x.paper,x.demo),(Action::OpenShort,Action::CloseLong));
    }
    #[test]fn eth_exact_entry_and_exit(){
        let d=q(2_000_000_000,2_000_000_000,1);
        let s=Signal::new(Asset::Eth,q(2_002_500_000,2_002_500_000,1),d,1).unwrap();
        assert_eq!(s.evaluate().flat,Action::OpenLong);
        let s=Signal::new(Asset::Eth,q(2_002_499_999,2_002_499_999,1),d,1).unwrap();
        assert_eq!(s.evaluate().flat,Action::Hold);
        let s=Signal::new(Asset::Eth,q(1_999_375_000,1_999_375_000,1),d,1).unwrap();
        assert_eq!(s.evaluate().short,Action::CloseShort);
        let s=Signal::new(Asset::Eth,q(1_997_500_000,1_997_500_000,1),d,1).unwrap();
        assert_eq!(s.evaluate().flat,Action::OpenShort);
    }
    #[test]fn stale_future_skew_and_crossed_rejected(){
        let d=q(100,101,1);
        assert!(Signal::new(Asset::Btc,d,d,MAX_AGE_NS+2).is_none());
        assert!(Signal::new(Asset::Btc,d,q(100,101,2),1).is_none());
        assert!(Signal::new(Asset::Btc,d,q(100,101,MAX_SKEW_NS+2),MAX_SKEW_NS+2).is_none());
        assert!(Signal::new(Asset::Btc,q(102,101,1),d,1).is_none());
    }
    #[test]fn gaps_and_assets_do_not_bridge(){
        let mut s=Shared::default();let a=Asset::Btc;
        s.update(a,Venue::Delta,Some(q(100,101,1)),1,None,None);
        assert!(s.update(Asset::Eth,Venue::Binance,Some(q(200,201,2)),2,None,None).is_none());
        assert!(s.update(a,Venue::Binance,Some(q(200,201,2)),2,None,None).is_some());
        s.update(a,Venue::Delta,None,3,None,None);
        assert!(s.update(a,Venue::Binance,Some(q(200,201,4)),4,None,None).is_none());
    }
}

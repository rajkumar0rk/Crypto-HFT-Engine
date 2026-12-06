//! Fixed-memory, BTC L1 research indicators. Signals are not trade fills.
use crate::{Event,Quote,Venue};
#[derive(Clone,Copy,Debug,Default)]
pub struct Features { pub imbalance_ppm:i64, pub microprice_offset_ppm:i64, pub ofi_native:i128, pub momentum_ppm:i64 }
#[derive(Default)]
#[derive(serde::Serialize,serde::Deserialize)]
pub struct FeatureEngine { prev:[Option<Quote>;3] }
impl FeatureEngine {
    pub fn apply(&mut self,e:Event)->Option<Features>{
        let slot=&mut self.prev[e.venue as usize];
        let Some(q)=e.quote.filter(|q|q.valid()) else{*slot=None;return None;};
        let old=*slot;
        if old.is_some_and(|p|p.received_ns>q.received_ns || p.exchange_ns>q.exchange_ns){*slot=None;return None;}
        *slot=Some(q);
        let bs=q.bid_size as i128;let a=q.ask_size as i128;let sum=bs+a;
        let mid=q.mid() as i128;
        let micro=(q.ask as i128*bs+q.bid as i128*a)/sum;
        let imbalance=(bs-a)*1_000_000/sum;
        let (ofi,momentum)=if let Some(p)=old{
            let b=if q.bid>p.bid{bs}else if q.bid==p.bid{bs-p.bid_size as i128}else{-(p.bid_size as i128)};
            let ask=if q.ask<p.ask{a}else if q.ask==p.ask{a-p.ask_size as i128}else{-(p.ask_size as i128)};
            (b-ask,((mid-p.mid() as i128)*1_000_000/p.mid() as i128).clamp(i64::MIN as i128,i64::MAX as i128) as i64)
        }else{(0,0)};
        Some(Features{imbalance_ppm:imbalance as i64,microprice_offset_ppm:((micro-mid)*1_000_000/mid).clamp(i64::MIN as i128,i64::MAX as i128) as i64,ofi_native:ofi,momentum_ppm:momentum})
    }
    pub fn consensus(&self,at:u64,max_age:u64)->Option<i64>{
        let b=self.prev[Venue::Binance as usize]?;let y=self.prev[Venue::Bybit as usize]?;
        if at.checked_sub(b.received_ns)?>max_age||at.checked_sub(y.received_ns)?>max_age{return None;}
        Some((b.mid() as i128+y.mid() as i128).div_euclid(2) as i64)
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn features_and_gap(){
        let mut f=FeatureEngine::default();
        let q=Quote{bid:100_000_000,ask:101_000_000,bid_size:3,ask_size:1,received_ns:1,exchange_ns:1,sequence:1};
        let e=Event{venue:Venue::Delta,at_ns:1,quote:Some(q)};
        let x=f.apply(e).unwrap();assert_eq!(x.imbalance_ppm,500_000);assert!(x.microprice_offset_ppm>0);
        f.apply(Event{quote:None,..e});assert_eq!(f.apply(e).unwrap().ofi_native,0);
    }
}

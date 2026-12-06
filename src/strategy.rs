//! Independently selectable research hypotheses; no claim of positive expectancy.
use crate::{Candidate,Config,Event,Side,Venue,features::FeatureEngine};
#[derive(Clone,Copy,Debug,Default,PartialEq,Eq)]
#[derive(serde::Serialize,serde::Deserialize)]
pub enum Strategy {
    #[default] Convergence, Consensus, Imbalance, Microprice, OrderFlow, Momentum, LeadLag, SpreadReversion, TradeLeadLag, SpotBasis, MarketMaking,
}
impl Strategy {
    pub fn parse(s:&str)->Option<Self>{
        Some(match s {
            "convergence"=>Self::Convergence,"consensus"=>Self::Consensus,
            "imbalance"=>Self::Imbalance,"microprice"=>Self::Microprice,
            "orderflow"=>Self::OrderFlow,"momentum"=>Self::Momentum,"leadlag"=>Self::LeadLag,"spread-reversion"=>Self::SpreadReversion,"trade-leadlag"=>Self::TradeLeadLag,"spot-basis"=>Self::SpotBasis,"market-making"=>Self::MarketMaking,_=>return None,
        })
    }
}
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Signals { pub strategy:Strategy, features:FeatureEngine, last_delta:Option<crate::Quote>, basis:Option<i128>, samples:u32,last_sample:u64 }
impl Signals{
    pub fn new(strategy:Strategy)->Self{Self{strategy,features:FeatureEngine::default(),last_delta:None,basis:None,samples:0,last_sample:0}}
    pub fn apply(&mut self,e:Event,cfg:Config,candidates:[Option<Candidate>;2])->Option<Side>{
        let f=self.features.apply(e);
        if e.venue==Venue::Delta{self.last_delta=e.quote.filter(|q|q.valid());}
        if e.quote.is_none(){self.basis=None;self.samples=0;self.last_sample=0;}
        let score=match self.strategy{
            Strategy::TradeLeadLag|Strategy::SpotBasis|Strategy::MarketMaking=>return None,
            Strategy::LeadLag=>{
                if e.venue==Venue::Delta || cfg.usdt_usd<=0{return None;}
                let f=f?;
                // A reference move alone is insufficient: require contemporaneous executable edge.
                let c=candidates.into_iter().flatten().find(|c|c.reference==e.venue)?;
                let agrees=match c.side{Side::Long=>f.momentum_ppm>=20,Side::Short=>f.momentum_ppm<=-20};
                return agrees.then_some(c.side);
            }
            Strategy::SpreadReversion=>{
                if e.venue!=Venue::Delta||cfg.usdt_usd<=0{return None;}
                let d=self.last_delta?;
                let ref_mid=self.features.consensus(e.at_ns,cfg.max_skew_ns)?;
                let converted=ref_mid as i128*cfg.usdt_usd as i128/1_000_000;
                let spread=converted-d.mid() as i128;
                let prior=self.basis.unwrap_or(spread);
                // 1s sampling and a fixed 60-sample EWMA; use only the previous baseline for decisions.
                if self.samples==0||e.at_ns.saturating_sub(self.last_sample)>=1_000_000_000{
                    self.basis=Some(prior+(spread-prior)/60);self.samples=self.samples.saturating_add(1);self.last_sample=e.at_ns;
                }
                if self.samples<60{return None;}
                let edge=(spread-prior)*1_000_000/d.mid() as i128;
                let spread_cost=(d.ask-d.bid)as i128*1_000_000/d.mid()as i128;
                let cost=cfg.round_trip_fee_ppm as i128+cfg.extra_cost_ppm as i128+spread_cost;
                if edge>cost{return Some(Side::Long);}
                if edge< -cost{return Some(Side::Short);}
                return None;
            }
            Strategy::Convergence=>return candidates.into_iter().flatten().max_by_key(|c|c.edge_ppm).map(|c|c.side),
            Strategy::Consensus=>{
                // Require agreement of the independently fee-filtered executable spreads.
                // Only reevaluate when Delta updates, so no stale candidate is reused.
                if e.venue!=Venue::Delta{return None;}
                let a=candidates[0]?;let b=candidates[1]?;
                let _mid=self.features.consensus(e.at_ns,cfg.max_age_ns)?;
                return (a.side==b.side).then_some(a.side);
            }
            Strategy::Imbalance|Strategy::Microprice|Strategy::OrderFlow|Strategy::Momentum=>{
                if e.venue!=Venue::Delta{return None;}
                let f=f?;
                // Uncalibrated hypotheses: thresholds are fixed initial research defaults,
                // NOT expected return estimates. Costs still charged by paper engine.
                match self.strategy{
                    Strategy::Imbalance=>f.imbalance_ppm as i128 / 300_000,
                    Strategy::Microprice=>f.microprice_offset_ppm as i128 / 5,
                    Strategy::OrderFlow=>{
                        let q=self.last_delta?;
                        f.ofi_native*2/(q.bid_size as i128+q.ask_size as i128)
                    }
                    Strategy::Momentum=>f.momentum_ppm as i128/100,
                    _=>unreachable!(),
                }
            }
        };
        if score>0{Some(Side::Long)}else if score<0{Some(Side::Short)}else{None}
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn consensus_requires_agreement(){
        let mut s=Signals::new(Strategy::Consensus);
        let q=crate::Quote{bid:100,ask:101,bid_size:1,ask_size:1,received_ns:1,exchange_ns:1,sequence:1};
        for venue in [Venue::Binance,Venue::Bybit]{s.apply(Event{venue,at_ns:1,quote:Some(q)},Config::default(),[None;2]);}
        let e=Event{venue:Venue::Delta,at_ns:1,quote:Some(q)};
        let a=Candidate{reference:Venue::Binance,side:Side::Long,edge_ppm:5};
        let b=Candidate{reference:Venue::Bybit,side:Side::Short,edge_ppm:5};
        assert_eq!(s.apply(e,Config::default(),[Some(a),Some(b)]),None);
        assert_eq!(s.apply(e,Config::default(),[Some(a),Some(Candidate{side:Side::Long,..b})]),Some(Side::Long));
    }
}

//! Independently selectable research hypotheses; no claim of positive expectancy.
use crate::{Candidate,Config,Event,Side,Venue,features::FeatureEngine};
#[derive(Clone,Copy,Debug,Default,PartialEq,Eq)]
pub enum Strategy {
    #[default] Convergence, Consensus, Imbalance, Microprice, OrderFlow, Momentum,
}
impl Strategy {
    pub fn parse(s:&str)->Option<Self>{
        Some(match s {
            "convergence"=>Self::Convergence,"consensus"=>Self::Consensus,
            "imbalance"=>Self::Imbalance,"microprice"=>Self::Microprice,
            "orderflow"=>Self::OrderFlow,"momentum"=>Self::Momentum,_=>return None,
        })
    }
}
pub struct Signals { pub strategy:Strategy, features:FeatureEngine, last_delta:Option<crate::Quote> }
impl Signals{
    pub fn new(strategy:Strategy)->Self{Self{strategy,features:FeatureEngine::default(),last_delta:None}}
    pub fn apply(&mut self,e:Event,cfg:Config,candidates:[Option<Candidate>;2])->Option<Side>{
        let f=self.features.apply(e);
        if e.venue==Venue::Delta{self.last_delta=e.quote.filter(|q|q.valid());}
        let score=match self.strategy{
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

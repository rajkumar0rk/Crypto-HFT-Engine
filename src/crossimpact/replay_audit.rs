//! Read-only diagnostics on the same causal archive stream. No strategy changes.
use super::*;
use super::dislocation::{self,Engine};
use crate::{leadlag::{Action,Asset,Shared},leadlag_paper::{Lane,Terms,Funding,Mark}};
#[derive(Default)]
struct Counts{
    first_reject:BTreeMap<&'static str,u64>,
    confirmation_pass:u64,cost_pass_independent:u64,all_pass:u64,
    max_expected_bps:Option<f64>,min_expected_bps:Option<f64>,
}
impl Counts{
    fn reject(&mut self,k:&'static str){*self.first_reject.entry(k).or_default()+=1;}
    fn report(&self)->Value{json!({"first_rejection":self.first_reject,"confirmation_pass":self.confirmation_pass,"cost_pass_independent_of_confirmation_and_funding":self.cost_pass_independent,"all_pass":self.all_pass,"max_expected_bps":self.max_expected_bps,"min_expected_bps":self.min_expected_bps})}
}
#[derive(Default)]
pub(super) struct Audit{
    engine:Engine,shared:Shared,lane:Lane,
    funding:Option<Funding>,mark:Option<Mark>,
    last_eval:u64,delta_evals:u64,invalid_quotes:[u64;3],
    common_reject:BTreeMap<&'static str,u64>,view_ready:u64,
    max_abs_adjusted_gap_bps:f64,max_reference_disagreement_bps:f64,
    max_raw_gap_points:f64,point_candidates:[u64;5],
    counts:Vec<[Counts;2]>,
    original_pairs:u64,original_long_candidates:u64,original_short_candidates:u64,
    original_sampled_candidates:u64,original_sampled_pairs:u64,original_fees:i128,original_gross:i128,
    original_funding:i128,original_max_abs_spread_points:f64,
}
impl Audit{
    pub fn new(mode:&str)->Self{Self{engine:match mode{"binance-points"=>Engine::points(),"binance-only"=>Engine::binance_only(),_=>Engine::default()},counts:(0..10).map(|_|[Counts::default(),Counts::default()]).collect(),..Self::default()}}
    fn original(&mut self,at:u64,d:&Decoded){
        let asset=Asset::Btc;
        let signal=match d{
            Decoded::Quote(v,q) if *v!=Venue::Bybit=>{
                self.shared.update(asset,*v,Some(Quote{received_ns:at,..*q}),at,self.lane.position.map(|p|p.side),None).map(|x|x.signal)
            },
            Decoded::Gap(0)=>{self.funding=None;self.mark=None;self.shared.update(asset,Venue::Delta,None,at,None,None);None},
            Decoded::Gap(1)=>{self.shared.update(asset,Venue::Binance,None,at,None,None);None},
            Decoded::Funding(f)=>{self.lane.settle(asset,at,self.funding,self.mark);self.funding=f.and_then(|(due,interval,rate)|i32::try_from(rate).ok().map(|rate_ppm|Funding{at,due,interval,rate_ppm}));None},
            Decoded::Mark(p)=>{self.lane.settle(asset,at,self.funding,self.mark);self.mark=Some(Mark{at,price:*p});None},
            _=>return,
        };
        if let Some(s)=signal{
            self.original_pairs+=1;
            self.original_max_abs_spread_points=self.original_max_abs_spread_points.max(((s.binance.bid-s.delta.ask).max(0).max(s.delta.bid-s.binance.ask))as f64/1e6);
            match s.evaluate().flat{Action::OpenLong=>self.original_long_candidates+=1,Action::OpenShort=>self.original_short_candidates+=1,_=>{}}
        }
        // Exact original native paper lane, with explicitly assumed historical
        // product terms (not archived). Immediate observed-quote fills as in
        // native paper, not the V2 delayed execution simulation.
        let terms=Terms{at,taker_gst_ppm:590,maintenance_ppm:5000,initial_ppm:100000,max_notional_micro:1_000_000_000};
        let q=self.shared.quote(asset,Venue::Delta,at);
        if let Some(t)=self.lane.step(asset,at,signal,q,Some(terms),self.funding,self.mark){
            self.original_fees+=t.fees_micro;self.original_gross+=t.gross_micro;
            self.original_funding+=t.funding_micro.unwrap_or(0);
        }
    }
    pub fn apply(&mut self,at:u64,d:&Decoded){
        self.original(at,d);
        if self.engine.ignores(d){return}
        if let Decoded::Quote(v,q)=d{
            let q=Quote{received_ns:at,..*q};
            if !dislocation::quote_ok(q,at){
                self.invalid_quotes[*v as usize]+=1;self.engine.invalidate_quote(*v);return
            }
        }
        if !self.engine.update(at,d){self.engine.clear();return}
        let Decoded::Quote(Venue::Delta,q)=d else{return};
        if at.saturating_sub(self.last_eval)<50*MS{return}
        self.last_eval=at;self.delta_evals+=1;
        let q=Quote{received_ns:at,..*q};
        if let Some(b)=self.shared.quote(Asset::Btc,Venue::Binance,at){
            if let Some(s)=crate::leadlag::Signal::new(Asset::Btc,b,q,at){
                self.original_sampled_pairs+=1;
                if matches!(s.evaluate().flat,Action::OpenLong|Action::OpenShort){self.original_sampled_candidates+=1}
            }
        }
        if let Some(x)=self.engine.reference_disagreement(at){self.max_reference_disagreement_bps=self.max_reference_disagreement_bps.max(x)}
        let v=match self.engine.gate_status(at){
            Ok(v)=>v,Err(reason)=>{
                *self.common_reject.entry(reason).or_default()+=1;
                return
            }
        };
        self.view_ready+=1;
        let raw=self.engine.raw_gap_points(v);self.max_raw_gap_points=self.max_raw_gap_points.max(raw);
        for (i,p) in [25.0,50.0,75.0,100.0,150.0].into_iter().enumerate(){self.point_candidates[i]+=u64::from(raw>=p);}
        self.max_abs_adjusted_gap_bps=self.max_abs_adjusted_gap_bps.max(v.gap_bps.abs());
        let side=if v.gap_bps>0.0{1}else{-1};
        for (i,kind) in Kind::ALL.into_iter().enumerate(){
            let funding=self.engine.gate_funding(kind,at);
            let confirm=self.engine.gate_confirm(kind,at,v,side);
            for (j,(maker,fee)) in [(false,FEE),(true,0.000236)].into_iter().enumerate(){
                let c=&mut self.counts[i][j];
                let expected=self.engine.gate_cost(q,v,side,maker,fee);
                let cost_pass=expected.is_some_and(|x|x>=Engine::gate_min_edge());
                if let Some(x)=expected{
                    c.max_expected_bps=Some(c.max_expected_bps.map_or(x,|p|p.max(x)));
                    c.min_expected_bps=Some(c.min_expected_bps.map_or(x,|p|p.min(x)));
                }
                c.cost_pass_independent+=u64::from(cost_pass);
                c.confirmation_pass+=u64::from(confirm.is_ok());
                if let Err(e)=funding{c.reject(e)}
                else if !self.engine.gate_points(v,side){c.reject("raw_gap_below_100_points")}
                else if let Err(e)=confirm{c.reject(e)}
                else if !cost_pass{c.reject("insufficient_net_edge")}
                else{c.all_pass+=1;}
            }
        }
    }
    pub fn report(&self)->Value{
        let rows=Kind::ALL.into_iter().enumerate().flat_map(|(i,k)|[0,1].map(|j|{
            let mut x=self.counts[i][j].report();x["strategy"]=json!(k.name());x["mode"]=json!(if j==0{"forward-taker"}else{"forward-maker-entry"});x
        })).collect::<Vec<_>>();
        json!({"delta_evaluations":self.delta_evals,"invalid_quote_events_delta_binance_bybit":self.invalid_quotes,
            "common_first_rejection":self.common_reject,"common_view_ready":self.view_ready,
            "max_abs_basis_adjusted_gap_bps":self.max_abs_adjusted_gap_bps,
            "max_reference_disagreement_bps":if self.engine.is_binance_only(){None}else{Some(self.max_reference_disagreement_bps)},"reference_mode":self.engine.mode(),"max_raw_gap_points":self.max_raw_gap_points,"raw_gap_sample_counts":{"25":self.point_candidates[0],"50":self.point_candidates[1],"75":self.point_candidates[2],"100":self.point_candidates[3],"150":self.point_candidates[4]},"strategy_gates":rows,
            "original_leadlag":{"mode":"native_paper_model_assumed_terms","asset":"BTCUSD","capital_usd":100,"lots":5,"leverage":10,
                "valid_pair_events":self.original_pairs,"long_candidate_events":self.original_long_candidates,
                "short_candidate_events":self.original_short_candidates,"same_delta_sample_valid_pairs":self.original_sampled_pairs,
                "same_delta_sample_candidates":self.original_sampled_candidates,"max_executable_gap_points":self.original_max_abs_spread_points,
                "entries":self.lane.entries,"closed":self.lane.closed,"wins":self.lane.wins,"known_net_micro":self.lane.known_net_micro.to_string(),
                "gross_micro":self.original_gross.to_string(),"fees_micro":self.original_fees.to_string(),"known_funding_micro":self.original_funding.to_string(),
                "unknown_trades":self.lane.unknown_trades,"missing_funding":self.lane.missing_funding,
                "position_open":self.lane.position.is_some(),"halted":self.lane.halted,
                "assumptions":"Original signal and native paper fill/risk kernel; static assumed 0.5% maintenance, 10% initial, 1000 USD max notional, 590 ppm fee including GST; historical terms not archived; immediate observed BBO fills, unlike V2 delayed simulation; no real order fills."}})
    }
}

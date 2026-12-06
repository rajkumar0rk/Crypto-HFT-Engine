//! Shared decoded input; separate simulated accounts and order state.
use crate::{Config,paper::PaperConfig,rawpaper::{Decoded,Session},strategy::Strategy,status::Hist};
use serde_json::{Value,json};
use std::time::Instant;
type R<T>=Result<T,Box<dyn std::error::Error>>;
pub const STRATEGIES:[&str;10]=["convergence","consensus","imbalance","microprice","orderflow","momentum","leadlag","spread-reversion","trade-leadlag","spot-basis"];
#[derive(serde::Serialize,serde::Deserialize)]
struct Lane{name:String,mode:String,session:Session,capital:i64}
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Portfolio{
    lanes:Vec<Lane>,anchor:u64,quotes:[u64;3],last_quote:[Option<u64>;3],frames:[u64;4],gaps:[u64;4],events:u64,at:u64,eval:Hist,ingress:Hist
}
impl Portfolio{
    pub fn new(anchor:u64,cfg:Config,p:PaperConfig)->R<Self>{
        let mut lanes=Vec::with_capacity(21);
        for name in STRATEGIES{
            for (mode,fee) in [("taker",None),("maker-entry",Some(236))]{
                let p=PaperConfig{maker_fee_ppm:fee,..p};
                lanes.push(Lane{name:name.to_owned(),mode:mode.to_owned(),capital:p.capital_micro,session:Session::new(anchor,cfg,p,Strategy::parse(name).unwrap(),true)?});
            }
        }
        let p=PaperConfig{capital_micro:p.capital_micro.checked_mul(2).ok_or("capital overflow")?,maker_fee_ppm:Some(236),..p};
        lanes.push(Lane{name:"market-making".to_owned(),mode:"two-sided".to_owned(),capital:p.capital_micro,session:Session::new(anchor,cfg,p,Strategy::MarketMaking,true)?});
        Ok(Self{lanes,anchor,quotes:[0;3],last_quote:[None;3],frames:[0;4],gaps:[0;4],events:0,at:0,eval:Hist::default(),ingress:Hist::default()})
    }
    pub fn apply(&mut self,source:u8,at:u64,data:&[u8],now:u64)->R<()>{
        if at<self.at{return Err("non-monotonic portfolio input".into());}
        let start=Instant::now();
        let decoded=crate::rawpaper::decode(source,at,data)?;
        self.at=at;self.events+=1;
        if data.is_empty(){self.gaps[source as usize]+=1;}else{self.frames[source as usize]+=1;}
        match &decoded{
            Decoded::Quote(v,_)=>{self.quotes[*v as usize]+=1;self.last_quote[*v as usize]=Some(at);}
            Decoded::Gap(s)=>{let v=match s{0=>Some(0),1=>Some(1),3=>Some(2),_=>None};if let Some(v)=v{self.last_quote[v]=None;}}
            _=>{}
        }
        for lane in &mut self.lanes{lane.session.apply_decoded(at,&decoded)?;}
        self.eval.add(start.elapsed().as_nanos().min(u64::MAX as u128)as u64);
        self.ingress.add(now.saturating_sub(at));
        Ok(())
    }
    pub fn recover_gap(&mut self,at:u64)->R<()>{
        for source in 0..4{self.apply(source,at,b"",at)?;}
        for l in &mut self.lanes{l.session.recover_gap(at);}
        Ok(())
    }
    pub fn anchor(&self)->u64{self.anchor}
    pub fn last_event(&self)->u64{self.at}
    pub fn event_count(&self)->u64{self.events}
    pub fn validate_checkpoint(&self)->R<()>{
        if self.lanes.len()!=21{return Err("checkpoint lane count mismatch".into());}
        for (i,l) in self.lanes.iter().enumerate(){
            let (name,mode)=if i==20{("market-making","two-sided")}else{(STRATEGIES[i/2],if i%2==0{"taker"}else{"maker-entry"})};
            if l.name!=name||l.mode!=mode{return Err("checkpoint lane order mismatch".into());}
        }
        Ok(())
    }
    pub fn snapshot(&self,run:&str,state:&str,now:u64)->Value{
        let rows=self.lanes.iter().map(|l|{
            let mut r=l.session.report_json();
            r["strategy"]=l.name.clone().into();r["mode"]=l.mode.clone().into();r["capital_micro"]=l.capital.into();r
        }).collect::<Vec<_>>();
        let age=self.last_quote.map(|v|v.map(|t|now.saturating_sub(t)/1_000_000));
        json!({"mode":"continuous_tick_paper","state":state,"session":run,"anchor_ns":self.anchor.to_string(),"updated_ms":crate::status::unix_ms(),"uptime_ms":now/1_000_000,"events":self.events,"quotes":self.quotes,"quote_age_ms":age,"all_venues_received":self.quotes.iter().all(|q|*q>0),"all_venues_fresh":age.iter().all(|a|a.is_some_and(|x|x<=3000)),"raw_frames":self.frames,"disconnects":self.gaps,"evaluation_p95_ns_upper":self.eval.quantile(95),"evaluation_p99_ns_upper":self.eval.quantile(99),"ingress_p95_ns_upper":self.ingress.quantile(95),"funding_settlement_coverage":false,"strategies":rows})
    }
}
#[cfg(test)]mod tests{
 use super::*;
 #[test]fn shared_decoding_and_independent_lanes(){
  let mut p=Portfolio::new(1_775_000_000_000_000_000,Config::default(),PaperConfig::default()).unwrap();
  let raw=br#"{"ap":"68519.0","as":"285","bp":"68518.0","bs":"2452","sy":"BTCUSD","ts":1775037882748105,"type":"ob_l1"}"#;
  p.apply(0,1,raw,2).unwrap();let a=p.snapshot("a","running",2);
  assert_eq!(a["quotes"][0],1);assert_eq!(a["strategies"].as_array().unwrap().len(),21);
  // Taking a snapshot (including at a rotation boundary) does not reconstruct/reset lanes.
  p.apply(0,120_000_000_001,raw,120_000_000_002).unwrap();
  let b=p.snapshot("a","running",120_000_000_002);assert_eq!(b["quotes"][0],2);assert_eq!(b["events"],2);
  p.apply(0,120_000_000_003,b"",120_000_000_003).unwrap();
  assert_eq!(p.snapshot("a","running",120_000_000_003)["quote_age_ms"][0],Value::Null);
 }
}

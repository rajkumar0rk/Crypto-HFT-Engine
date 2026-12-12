//! Shared decoded input; separate simulated accounts and order state.
use crate::{Config,paper::PaperConfig,rawpaper::{Decoded,Session},strategy::Strategy,status::Hist};
use serde_json::{Value,json};
use std::time::Instant;
type R<T>=Result<T,Box<dyn std::error::Error>>;
pub const STRATEGIES:[&str;10]=["convergence","consensus","imbalance","microprice","orderflow","momentum","leadlag","spread-reversion","trade-leadlag","spot-basis"];
#[derive(Default,serde::Serialize,serde::Deserialize)]
struct FundingClock{enabled:bool,epoch:u64,next:u64,interval:u64,quote:Option<(u64,u64,i64)>,mark:Option<(u64,i64)>,boundaries:u64,flat_boundaries:u64}
#[derive(serde::Serialize,serde::Deserialize)]
struct Lane{name:String,mode:String,session:Session,capital:i64,#[serde(default)] missing_funding:u64,#[serde(default)] estimated_funding:u64}
#[derive(serde::Serialize,serde::Deserialize)]
pub struct Portfolio{
    #[serde(default)] funding:FundingClock,
    #[serde(default)] retired:bool,
    #[serde(default)] research_revision:u64,
    #[serde(default)] candidate:Option<crate::crossimpact::Live>,
    #[serde(default)] additional:Vec<crate::crossimpact::Live>,
    #[serde(default)] forward:Vec<crate::crossimpact::Forward>,
    #[serde(default)] forward_depth_ok:u64,
    #[serde(default)] forward_depth_invalid:u64,
    #[serde(default)] forward_last_depth:u64,
    #[serde(default)] depth:crate::depth::Book,
    #[serde(default)] toxicity:crate::toxicity::Toxicity,
    lanes:Vec<Lane>,anchor:u64,quotes:[u64;3],last_quote:[Option<u64>;3],frames:[u64;4],gaps:[u64;4],events:u64,at:u64,eval:Hist,ingress:Hist
}
impl Portfolio{
    pub fn new(anchor:u64,cfg:Config,p:PaperConfig)->R<Self>{
        let mut lanes=Vec::with_capacity(21);
        for name in STRATEGIES{
            for (mode,fee) in [("taker",None),("maker-entry",Some(236))]{
                let p=PaperConfig{maker_fee_ppm:fee,..p};
                lanes.push(Lane{name:name.to_owned(),mode:mode.to_owned(),capital:p.capital_micro,missing_funding:0,estimated_funding:0,session:Session::new(anchor,cfg,p,Strategy::parse(name).unwrap(),true)?});
            }
        }
        let p=PaperConfig{capital_micro:p.capital_micro.checked_mul(2).ok_or("capital overflow")?,maker_fee_ppm:Some(236),..p};
        lanes.push(Lane{name:"market-making".to_owned(),mode:"two-sided".to_owned(),capital:p.capital_micro,missing_funding:0,estimated_funding:0,session:Session::new(anchor,cfg,p,Strategy::MarketMaking,true)?});
        Ok(Self{funding:FundingClock::default(),retired:false,research_revision:0,candidate:None,additional:vec![],forward:vec![],forward_depth_ok:0,forward_depth_invalid:0,forward_last_depth:0,depth:crate::depth::Book::default(),toxicity:crate::toxicity::Toxicity::default(),lanes,anchor,quotes:[0;3],last_quote:[None;3],frames:[0;4],gaps:[0;4],events:0,at:0,eval:Hist::default(),ingress:Hist::default()})
    }
    pub fn apply(&mut self,source:u8,at:u64,data:&[u8],now:u64)->R<()>{
        if at<self.at{return Err("non-monotonic portfolio input".into());}
        let start=Instant::now();
        let decoded=if !self.forward.is_empty()||self.additional.iter().any(|c|c.enabled()&&c.kind().needs_depth()){crate::rawpaper::decode_depth(source,at,data,&mut self.depth)?}else{crate::rawpaper::decode(source,at,data)?};
        self.settle_before(at)?;
        self.at=at;self.events+=1;
        if data.is_empty(){self.gaps[source as usize]+=1;}else{self.frames[source as usize]+=1;}
        match &decoded{
            Decoded::Quote(v,_)=>{self.quotes[*v as usize]+=1;self.last_quote[*v as usize]=Some(at);}
            Decoded::Gap(s)=>{let v=match s{0=>Some(0),1=>Some(1),3=>Some(2),_=>None};if let Some(v)=v{self.last_quote[v]=None;}}
            Decoded::Funding(Some((next,interval,rate)))=>{
                let utc=self.anchor.saturating_add(at);
                if *next>utc&&next.saturating_sub(utc)<=*interval+5_000_000_000{
                    if self.funding.enabled{self.funding.next=*next;self.funding.interval=*interval;}
                    self.funding.quote=Some((*next,at,*rate));
                }
            }
            Decoded::Mark(mark)=>self.funding.mark=Some((at,*mark)),
            _=>{}
        }
        if matches!(decoded,Decoded::Gap(0)){self.funding.quote=None;self.funding.mark=None;}
        for lane in &mut self.lanes{if !self.retired||lane.session.needs_retirement_exit(){lane.session.apply_decoded(at,&decoded)?;}}
        for c in self.candidate.iter_mut().chain(self.additional.iter_mut()){
            let before=c.recovery_marker();if self.forward.is_empty()||c.needs_position_management(){c.apply(self.anchor,at,&decoded)?;}
            if before!=c.recovery_marker(){self.research_revision=self.research_revision.saturating_add(1);}
        }
        if !self.forward.is_empty(){
            match &decoded{Decoded::Depth(Some(_))=>{self.forward_depth_ok+=1;self.forward_last_depth=at;},Decoded::Depth(None)=>{self.forward_depth_invalid+=1;self.forward_last_depth=0;},Decoded::Gap(0)=>self.forward_last_depth=0,_=>{}}
            for f in &mut self.forward{let before=f.marker();f.apply(self.anchor,at,&decoded)?;if before!=f.marker(){self.research_revision=self.research_revision.saturating_add(1);}}
        }
        if self.retired{self.toxicity.apply(at,&decoded);}
        self.eval.add(start.elapsed().as_nanos().min(u64::MAX as u128)as u64);
        self.ingress.add(now.saturating_sub(at));
        Ok(())
    }
    // Activate at the start of a new accounting epoch. Existing legacy realized P&L is never rewritten.
    pub fn enable_funding(&mut self,at:u64){
        if !self.funding.enabled{
            let utc=self.anchor.saturating_add(at);
            self.funding.enabled=true;self.funding.interval=8*3600*1_000_000_000;
            self.funding.next=(utc/self.funding.interval+1)*self.funding.interval;
            if let Some((next,_,_))=self.funding.quote.filter(|(n,_,_)|*n>utc){self.funding.next=next;}
            self.funding.epoch=utc;
        }
    }
    fn settle_before(&mut self,at:u64)->R<()>{
        if !self.funding.enabled{return Ok(());}
        let utc=self.anchor.saturating_add(at);
        while self.funding.next!=0&&self.funding.next<=utc{
            let boundary=self.funding.next;
            let t=boundary.saturating_sub(self.anchor);
            let quote=self.funding.quote.filter(|(n,seen,_)|*n==boundary&&*seen<=t&&t-*seen<=120_000_000_000);
            let mark=self.funding.mark.filter(|(seen,_)|*seen<=t&&t-*seen<=5_000_000_000);
            let fresh=at.saturating_sub(t)<=5_000_000_000&&self.last_quote[0].is_some_and(|q|q<=t&&t-q<=5_000_000_000);
            let mut exposed=0;
            for lane in &mut self.lanes{
                if !lane.session.position_open(){continue;}
                exposed+=1;
                if let (Some((_,_,rate)),Some((_,price)))=(quote,mark){
                    if fresh&&!lane.session.funding_ambiguous(){
                        lane.session.funding(t,rate,price)?;lane.estimated_funding+=1;continue;
                    }
                }
                lane.missing_funding+=1;
            }
            self.funding.boundaries+=1;
            if exposed==0{self.funding.flat_boundaries+=1;}
            self.funding.next=boundary.checked_add(self.funding.interval).ok_or("funding schedule overflow")?;
        }
        Ok(())
    }
    pub fn recover_gap(&mut self,at:u64)->R<()>{
        // A missed boundary during downtime is unknown, never infer a settlement from pre-gap data.
        self.funding.quote=None;self.funding.mark=None;self.last_quote[0]=None;
        for source in 0..4{self.apply(source,at,b"",at)?;}
        for l in &mut self.lanes{l.session.recover_gap(at);}
        Ok(())
    }
    pub fn retire_experiments(&mut self,at:u64){
        if !self.retired{
            for l in &mut self.lanes{l.session.retire(at);}
            self.retired=true;
            self.candidate=Some(crate::crossimpact::Live::default());
        }
    }
    pub fn enable_forward(&mut self){
        for kind in crate::crossimpact::Kind::ALL{if !self.forward.iter().any(|f|f.kind()==kind){self.forward.push(crate::crossimpact::Forward::new(kind));}}
        for f in &mut self.forward{f.reset_market();if std::env::var("HFT_PRUNE_S9_ONCE").as_deref()==Ok("1"){f.review_s9_once();}f.focus_s9();}
        let utc=self.anchor.saturating_add(self.at);
        for c in self.candidate.iter_mut().chain(self.additional.iter_mut()){c.retire_for_forward(utc);}
        self.depth.reset();self.forward_last_depth=0;
    }
    pub fn checkpoint_json(&self,raw:bool)->R<String>{
        if raw||self.forward.is_empty(){return Ok(serde_json::to_string(self)?)}
        let mut v=serde_json::to_value(self)?;
        // Preserve all order/position/ledger state; exclude rolling books and
        // feature history. Restart always performs explicit gap/warmup.
        v["depth"]=serde_json::to_value(crate::depth::Book::default())?;
        for key in ["candidate"]{if let Some(c)=v[key].as_object_mut(){c.remove("features");let kind=c.get("kind").cloned().unwrap_or(json!("CrossImpact"));c.insert("features".into(),json!({"history":[[],[],[]],"last_sample":null,"kind":kind}));}}
        if let Some(a)=v["additional"].as_array_mut(){for c in a{let kind=c["kind"].clone();c["features"]=json!({"history":[[],[],[]],"last_sample":null,"kind":kind});}}
        Ok(serde_json::to_string(&v)?)
    }
    pub fn load_candidate(&mut self,data:&std::path::Path)->R<()>{
        if !self.retired{return Ok(());}
        if self.candidate.is_none(){self.candidate=Some(crate::crossimpact::Live::new(crate::crossimpact::Kind::CrossImpact));}
        for kind in crate::crossimpact::Kind::ALL.into_iter().skip(1){
            if !self.additional.iter().any(|c|c.kind()==kind){self.additional.push(crate::crossimpact::Live::new(kind));}
        }
        if !self.forward.is_empty(){let utc=self.anchor.saturating_add(self.at);for c in self.candidate.iter_mut().chain(self.additional.iter_mut()){c.retire_for_forward(utc);}return Ok(());}
        for c in self.candidate.iter_mut().chain(self.additional.iter_mut()){
            let path=data.join(format!("{}-paper-model.json",c.kind().slug()));
            if path.exists()&&!c.has_validated_revision(){c.install(crate::crossimpact::load_model(&path)?)?;}
            let revision=data.join(format!("{}-validated-model.json",c.kind().slug()));
            if revision.is_file()&&c.install_validated_revision(crate::crossimpact::load_model(&revision)?)?{self.research_revision=self.research_revision.saturating_add(1);}
            match c.restore_historical(data){
                Ok(true)=>self.research_revision=self.research_revision.saturating_add(1),
                Ok(false)=>{},
                Err(e)=>eprintln!("Historical recovery evidence rejected for {}: {e}",c.kind().name()),
            }
        }
        Ok(())
    }
    pub fn anchor(&self)->u64{self.anchor}
    pub fn last_event(&self)->u64{self.at}
    pub fn event_count(&self)->u64{self.events}
    pub fn research_revision(&self)->u64{self.research_revision}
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
            r["strategy"]=l.name.clone().into();r["mode"]=l.mode.clone().into();r["capital_micro"]=l.capital.into();if self.funding.enabled{r["estimated_funding_events"]=l.estimated_funding.into();r["missing_funding_events"]=l.missing_funding.into();}r
        }).collect::<Vec<_>>();
        let retired_count=if self.retired{rows.len()}else{0};
        let retired_rows=if self.retired{rows.clone()}else{vec![]};
        let rows=if self.retired{self.candidate.iter().chain(self.additional.iter()).map(|c|c.report()).collect()}else{rows};
        let all_forward=self.forward.iter().flat_map(|f|f.report(self.anchor.saturating_add(now))).collect::<Vec<_>>();
        let (forward,retired_forward):(Vec<_>,Vec<_>)=all_forward.into_iter().partition(|r|r["retired"]!=true);
        let (rows,retired_legacy):(Vec<_>,Vec<_>)=rows.into_iter().partition(|r|r["retired"]!=true);
        let mut retired_rows=retired_rows;let retired_count=retired_count+retired_forward.len()+retired_legacy.len();retired_rows.extend(retired_forward);retired_rows.extend(retired_legacy);
        let age=self.last_quote.map(|v|v.map(|t|now.saturating_sub(t)/1_000_000));
        json!({"mode":"continuous_tick_paper","state":state,"session":run,"anchor_ns":self.anchor.to_string(),"updated_ms":crate::status::unix_ms(),"uptime_ms":now/1_000_000,"events":self.events,"quotes":self.quotes,"quote_age_ms":age,"all_venues_received":self.quotes.iter().all(|q|*q>0),"all_venues_fresh":age.iter().all(|a|a.is_some_and(|x|x<=3000)),"raw_frames":self.frames,"disconnects":self.gaps,"evaluation_p95_ns_upper":self.eval.quantile(95),"evaluation_p99_ns_upper":self.eval.quantile(99),"ingress_p95_ns_upper":self.ingress.quantile(95),"funding_settlement_coverage":false,"funding_model":if self.funding.enabled{"scheduled_public_rate_and_mark_estimate"}else{"disabled"},"funding_epoch_ns":self.funding.epoch.to_string(),"next_funding_ns":self.funding.next.to_string(),"funding_boundaries":self.funding.boundaries,"flat_funding_boundaries":self.funding.flat_boundaries,"funding_rate_observed":self.funding.quote.is_some(),"mark_price_observed":self.funding.mark.is_some(),"strategies":rows,"forward_strategies":forward,"forward_mode":!self.forward.is_empty(),"forward_market_data_persisted":false,"forward_active_configurations":self.forward.iter().map(|f|f.active()).sum::<usize>(),"forward_depth":{"valid":self.forward_depth_ok,"invalid":self.forward_depth_invalid,"age_ms":if self.forward_last_depth>0{Some(now.saturating_sub(self.forward_last_depth)/1_000_000)}else{None}},"retired_configurations":retired_count,"retired_strategies":retired_rows,"active_paper_configurations":if self.retired{self.candidate.iter().chain(self.additional.iter()).filter(|c|c.enabled()).count()}else{21},"research_validation_required":self.retired,"toxicity_monitor":self.toxicity.report(now),"pending_research":[{"strategy":"inventory-aware-market-making","reason":"inventory skew, multi-order maker queue/cancel and adverse-selection validation required"},{"strategy":"cross-asset-lead-lag","reason":"synchronized ETH feeds and validation required"},{"strategy":"spot-futures-basis-arbitrage","reason":"executable spot quote, cash/borrow and two-leg fills required"},{"strategy":"funding-rate-arbitrage","reason":"verified funding settlements and simultaneous two-leg execution required"}]})
    }
}
#[cfg(test)]mod tests{
 use super::*;
 #[test]fn funding_schedule_uses_no_future_data_and_marks_flat_boundary(){
   let anchor=28_800_000_000_000-1_000_000_000;
   let mut p=Portfolio::new(anchor,Config::default(),PaperConfig::default()).unwrap();
   p.enable_funding(0);
   p.apply(0,1,br#"{"type":"funding_rate","sy":"BTCUSD","fr":0.01,"fi":28800,"nfr":28800000000}"#,1).unwrap();
   p.apply(0,2,br#"{"type":"mark_price","sy":"MARK:BTCUSD","p":"50000.12345678"}"#,2).unwrap();
   p.apply(0,1_000_000_001,b"{}",1_000_000_001).unwrap();
   let s=p.snapshot("x","running",1_000_000_001);
   assert_eq!(s["funding_boundaries"],1);assert_eq!(s["flat_funding_boundaries"],1);
   assert_eq!(s["funding_rate_observed"],true);assert_eq!(s["mark_price_observed"],true);
 }
 #[test]fn retirement_preserves_history_and_blocks_old_entries(){
   let mut p=Portfolio::new(1000,Config::default(),PaperConfig::default()).unwrap();
   p.retire_experiments(1);
   let raw=br#"{"ap":"68519.0","as":"285","bp":"68518.0","bs":"2452","sy":"BTCUSD","ts":1775037882748105,"type":"ob_l1"}"#;
   p.apply(0,2,raw,2).unwrap();
   let s=p.snapshot("x","running",2);
   assert_eq!(s["retired_configurations"],21);assert_eq!(s["active_paper_configurations"],0);
   assert_eq!(s["strategies"].as_array().unwrap().len(),1);
   assert!(s["retired_strategies"].as_array().unwrap().iter().all(|r|r["halted"]==true));
 }
 #[test]fn s9_focus_removes_nineteen_active_rows_without_erasing_history(){
   let mut p=Portfolio::new(1000,Config::default(),PaperConfig::default()).unwrap();
   p.retire_experiments(1);p.enable_forward();
   let s=p.snapshot("x","running",2);
   let rows=s["forward_strategies"].as_array().unwrap();
   assert_eq!(rows.len(),13);assert_eq!(s["forward_active_configurations"],13);
   assert!(rows.iter().all(|r|r["strategy"]=="mean-reversion-300s"&&r["live_orders"]==false));
   assert_eq!(rows.iter().filter(|r|r["mode"]=="forward-maker-entry").count(),1);
   // This fixture includes one historical Live candidate as well as the 19 forward retirements.
   assert_eq!(s["retired_strategies"].as_array().unwrap().iter().filter(|r|r["retired"]==true&&r.get("review_retired").is_some()).count(),19);
   assert_eq!(s["retired_strategies"].as_array().unwrap().iter().filter(|r|r["retired"]==true&&r["enabled"]==false).count(),1);
   assert!(s["strategies"].as_array().unwrap().is_empty());
   let encoded=p.checkpoint_json(false).unwrap();
   let mut restored:Portfolio=serde_json::from_str(&encoded).unwrap();
   restored.validate_checkpoint().unwrap();restored.enable_forward();
   let after=restored.snapshot("x","running",2);
   assert_eq!(after["forward_strategies"].as_array().unwrap().len(),13);
   assert_eq!(after["retired_strategies"].as_array().unwrap().iter().filter(|r|r["retired"]==true&&r.get("review_retired").is_some()).count(),19);
   assert_eq!(after["retired_strategies"].as_array().unwrap().iter().filter(|r|r["retired"]==true&&r["enabled"]==false).count(),1);
   assert!(after["strategies"].as_array().unwrap().is_empty());
 }
 #[test]fn forward_mode_archives_all_legacy_rows_and_keeps_history(){
   let mut p=Portfolio::new(1000,Config::default(),PaperConfig::default()).unwrap();
   p.retire_experiments(1);
   let dir=std::env::temp_dir().join("hft-no-legacy-model-files");
   p.load_candidate(&dir).unwrap();
   assert_eq!(p.snapshot("x","running",2)["strategies"].as_array().unwrap().len(),10);
   p.enable_forward();
   let s=p.snapshot("x","running",2);
   assert_eq!(s["strategies"].as_array().unwrap().len(),0);
   assert_eq!(s["active_paper_configurations"],0);
   assert_eq!(s["retired_configurations"],50);
   let retired=s["retired_strategies"].as_array().unwrap();
   assert_eq!(retired.iter().filter(|r|r["retired"]==true&&r["enabled"]==false).count(),10);
   let mut restored:Portfolio=serde_json::from_str(&p.checkpoint_json(false).unwrap()).unwrap();
   restored.load_candidate(&dir).unwrap();
   assert_eq!(restored.snapshot("x","running",2)["strategies"].as_array().unwrap().len(),0);
 }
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

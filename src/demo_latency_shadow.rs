//! Independent paper benchmark using executable Demo BBO, an explicit
//! admission/fill delay, IOC limits and modeled fees. No writer or account
//! credentials. Results are counterfactual and never included in actual P&L.
use crate::{signal_ipc::Latest,
    demo_order::{Product,DemoQuote},leadlag::{Asset,Action,Signal,MAX_AGE_NS},leadlag_execution::{Intent,Direction,LOTS},Side};
use serde::{Serialize,Deserialize};
use serde_json::{json,Value};
use std::{path::{Path,PathBuf},fs::File};
type R<T>=Result<T,Box<dyn std::error::Error>>;
const VERIFY_NS:u64=0;
const DEFAULT_FILL_NS:u64=500_000_000;
fn fill_delay(measured_ms:Option<u64>)->u64{measured_ms.map(|ms|ms.clamp(1,1500)*1_000_000).unwrap_or(DEFAULT_FILL_NS)}
const MAX_WAIT_NS:u64=2_000_000_000;
const CAPITAL:i128=100_000_000;
const ASSETS:[Asset;2]=[Asset::Btc,Asset::Eth];
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
enum Decision{Long,Short,CloseLong,CloseShort,StopLong,StopShort}
impl Decision{
    fn action(self)->Action{match self{Self::Long=>Action::OpenLong,Self::Short=>Action::OpenShort,Self::CloseLong|Self::StopLong=>Action::CloseLong,Self::CloseShort|Self::StopShort=>Action::CloseShort}}
    fn entry(self)->bool{matches!(self,Self::Long|Self::Short)}
    fn buy(self)->bool{matches!(self,Self::Long|Self::CloseShort|Self::StopShort)}
    fn stop(self)->bool{matches!(self,Self::StopLong|Self::StopShort)}
    fn from_action(a:Action)->Option<Self>{Some(match a{Action::OpenLong=>Self::Long,Action::OpenShort=>Self::Short,Action::CloseLong=>Self::CloseLong,Action::CloseShort=>Self::CloseShort,Action::Hold=>return None})}
}
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
struct Position{side:Side,price:i64,at:u64,stop:i64,reserve:i64,fee:i128}
#[derive(Clone,Copy,Debug,PartialEq,Eq,Serialize,Deserialize)]
struct Attempt{decision:Decision,signal_at:u64,due:u64,expiry:u64,limit:Option<i64>,stop:i64,reserve:i64}
#[derive(Clone,Copy,Debug,Default,PartialEq,Eq,Serialize,Deserialize)]
struct Lane{position:Option<Position>,attempt:Option<Attempt>,signals:u64,rejected:u64,entries:u64,closed:u64,wins:u64,gross_micro:i128,fees_micro:i128,before_funding_micro:i128,stop_exits:u64}
#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
struct State{version:u32,started_ns:u64,lanes:[Lane;2]}
pub struct Shadow{path:PathBuf,state:State,delays:[Option<u64>;2]}
fn rejected(a:Asset,at:u64,decision:Decision,reason:&'static str,now:u64){
    crate::demo_diagnostics::emit("paper_shadow_rejected",json!({"asset":if a==Asset::Btc{"BTC"}else{"ETH"},"signal_ns":at,"decision":decision,"reason":reason,"elapsed_ms":now.saturating_sub(at)/1_000_000}));
}
fn notional(a:Asset,p:i64)->i128{p as i128/if a==Asset::Btc{200}else{20}}
fn fee(a:Asset,p:i64,ppm:u32)->i128{(notional(a,p)*ppm as i128+999_999)/1_000_000}
fn decision(s:Signal,d:Option<DemoQuote>,l:Lane)->Option<Decision>{
    if let (Some(p),Some(d))=(l.position,d){
        if p.side==Side::Long&&d.mark_micro<=p.stop{return Some(Decision::StopLong)}
        if p.side==Side::Short&&d.mark_micro>=p.stop{return Some(Decision::StopShort)}
    }
    Decision::from_action(s.evaluate().for_position(l.position.map(|p|p.side)))
}
impl Shadow{
    pub fn open(path:&Path)->R<Self>{
        let state=match File::open(path){
            Ok(f)=>serde_json::from_reader(f)?,
            Err(e) if e.kind()==std::io::ErrorKind::NotFound=>State{version:1,started_ns:crate::journal::utc_ns()?,lanes:[Lane::default();2]},
            Err(e)=>return Err(e.into()),
        };
        if state.version!=1||state.started_ns==0||state.lanes.iter().any(|l|l.closed>l.entries||l.wins>l.closed||
            l.entries-l.closed!=u64::from(l.position.is_some())||l.position.is_some_and(|p|p.price<=0||p.stop<=0||p.reserve<=0)){
            return Err("invalid latency shadow state; retain original file".into())
        }
        if !path.exists(){crate::status::durable_write(path,&serde_json::to_vec(&state)?)?;}
        Ok(Self{path:path.to_owned(),state,delays:[None;2]})
    }
    pub fn report(&self)->Value{
        json!({"mode":"counterfactual_demo_bbo_paper","execution_model":"direct_signal_payload_v3","started_ns":self.state.started_ns,"verification_delay_ms":VERIFY_NS/1_000_000,
            "fill_delay_ms":self.delays.map(|d|fill_delay(d)/1_000_000),"fill_delay_source":self.delays.map(|d|if d.is_some(){"measured_submit_p50_proxy"}else{"500ms_initial_assumption"}),"fees_include_modeled_gst":true,"funding_verified":false,"capital_usd":100,"lots":5,"leverage":10,
            "assets":ASSETS.map(|a|{let l=self.state.lanes[if a==Asset::Btc{0}else{1}];json!({"asset":if a==Asset::Btc{"BTC"}else{"ETH"},"signals":l.signals,"rejected":l.rejected,"entries":l.entries,"closed":l.closed,"wins_before_funding":l.wins,
                "gross_micro":l.gross_micro,"fees_micro":l.fees_micro,"pnl_before_funding_micro":l.before_funding_micro,"position":l.position,"attempt_pending":l.attempt.is_some(),"simulated_stop_exits":l.stop_exits})})})
    }
    pub fn step(&mut self,latest:&Latest,products:[Option<Product>;2],now:u64)->R<bool>{
        let before=self.state.clone();let signals=latest.signals(now);let demos=latest.demos(now);
        for (i,a) in ASSETS.into_iter().enumerate(){
            let other=self.state.lanes[1-i];
            let reserved=other.position.map(|p|p.reserve).unwrap_or(0) as i128+other.attempt.filter(|x|x.decision.entry()&&x.limit.is_some()).map(|x|x.reserve).unwrap_or(0) as i128;
            let l=&mut self.state.lanes[i];let Some(product)=products[i]else{continue};
            if let Some(x)=l.attempt{
                if now>x.expiry{rejected(a,x.signal_at,x.decision,if demos[i].is_none(){"demo_quote_unavailable_before_expiry"}else{"fill_observation_expired"},now);l.rejected+=1;l.attempt=None;continue}
                if now<x.due{continue}
                let Some(d)=demos[i]else{continue};
                if x.limit.is_none(){rejected(a,x.signal_at,x.decision,"missing_simulated_limit",now);l.rejected+=1;l.attempt=None;continue}
                let q=d.quote;
                // Use only a quote observed after modeled fill latency.
                if q.received_ns<x.due||q.exchange_ns>now||now-q.exchange_ns>MAX_AGE_NS{continue}
                let px=if x.decision.buy(){q.ask}else{q.bid};
                let depth=if x.decision.buy(){q.ask_size}else{q.bid_size};
                let limit=x.limit.unwrap();
                let can_fill=depth>=LOTS as i64*100_000_000&&(x.decision.stop()||if x.decision.buy(){px<=limit}else{px>=limit});
                if !can_fill{rejected(a,x.signal_at,x.decision,if depth<LOTS as i64*100_000_000{"ioc_depth_insufficient"}else{"ioc_limit_not_executable"},now);l.rejected+=1;l.attempt=None;continue}
                let f=fee(a,px,product.fee_gst_ppm);
                if x.decision.entry(){
                    if l.position.is_some()||x.stop<=0{rejected(a,x.signal_at,x.decision,if l.position.is_some(){"paper_position_already_open"}else{"invalid_native_stop"},now);l.rejected+=1;l.attempt=None;continue}
                    l.position=Some(Position{side:if x.decision.buy(){Side::Long}else{Side::Short},price:px,at:now,stop:x.stop,reserve:x.reserve,fee:f});l.entries+=1;
                }else if let Some(p)=l.position.take(){
                    let gross=if p.side==Side::Long{notional(a,px)-notional(a,p.price)}else{notional(a,p.price)-notional(a,px)};
                    let fees=p.fee+f;let pnl=gross-fees;
                    l.closed+=1;l.gross_micro+=gross;l.fees_micro+=fees;l.before_funding_micro+=pnl;l.wins+=u64::from(pnl>0);l.stop_exits+=u64::from(x.decision.stop());
                }
                l.attempt=None;continue
            }
            if let Some(s)=signals[i]{if let Some(d)=decision(s,demos[i],*l){
                l.signals+=1;
                let before=l.position.map(|p|if p.side==Side::Long{LOTS}else{-LOTS}).unwrap_or(0);
                let intent=Intent{id:"shadow-only".into(),product_id:product.id,side:if d.buy(){Direction::Buy}else{Direction::Sell},size:LOTS,reduce_only:!d.entry(),before};
                let available=(CAPITAL-reserved).clamp(0,i64::MAX as i128) as i64;
                let Some((p,_))=product.prepare_signal(&intent,s,demos[i],now,available)else{rejected(a,now,d,"signal_payload_invalid_or_insufficient_reservation",now);l.rejected+=1;continue};
                l.attempt=Some(Attempt{decision:d,signal_at:now,due:now.saturating_add(fill_delay(self.delays[i])),expiry:p.valid_until_ns.min(now.saturating_add(MAX_WAIT_NS)),limit:Some(p.limit_micro),stop:p.stop_micro.unwrap_or(0),reserve:p.reserve_micro});
            }}
        }
        let changed=self.state!=before;
        if changed{crate::status::durable_write(&self.path,&serde_json::to_vec(&self.state)?)?;}
        Ok(changed)
    }
}
// Keep simulation and its disk checkpoints away from the execution event
// loop. Only latest read-only market evidence and a report cross this thread.
pub fn start(path:PathBuf,mut market:tokio::sync::watch::Receiver<Latest>,mut settings:tokio::sync::watch::Receiver<([Option<Product>;2],[Option<u64>;2])>)->tokio::sync::watch::Receiver<Option<Value>>{
    let (tx,rx)=tokio::sync::watch::channel(None);
    let _=std::thread::Builder::new().name("demo-latency-paper".into()).spawn(move||{
        let mut s=match Shadow::open(&path){Ok(s)=>s,Err(_)=>{eprintln!("DEMO_LATENCY_SHADOW_DISABLED existing_state_invalid");return}};
        let rt=match tokio::runtime::Builder::new_current_thread().enable_time().build(){Ok(rt)=>rt,Err(_)=>return};
        tx.send_replace(Some(s.report()));
        rt.block_on(async move{
            loop{
                if tx.is_closed(){break}
                let latest=*market.borrow_and_update();
                let Ok(now)=crate::journal::utc_ns()else{break};
                let (products,delays)=*settings.borrow_and_update();
                let changed=s.delays!=delays;s.delays=delays;
                match s.step(&latest,products,now){
                    Ok(true)=>{tx.send_replace(Some(s.report()));},
                    Ok(false)=>{if changed{tx.send_replace(Some(s.report()));}},
                    Err(_)=>{tx.send_replace(None);eprintln!("DEMO_LATENCY_SHADOW_DISABLED state_write_failed");break},
                }
                tokio::select!{r=market.changed()=>{if r.is_err(){break}},r=settings.changed()=>{if r.is_err(){break}}}
            }
        });
    });
    rx
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn measured_delay_is_bounded_and_default_is_explicit(){assert_eq!(fill_delay(None),500_000_000);assert_eq!(fill_delay(Some(340)),340_000_000);assert_eq!(fill_delay(Some(9000)),1_500_000_000);}
    #[test]fn fee_units_and_independent_state(){
        assert_eq!(notional(Asset::Btc,50_000_000_000),250_000_000);
        assert_eq!(notional(Asset::Eth,2_000_000_000),100_000_000);
        assert_eq!(fee(Asset::Btc,50_000_000_000,590),147_500);
        assert!(Decision::StopLong.stop());assert!(!Decision::CloseLong.entry());
    }
}

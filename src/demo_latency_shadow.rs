//! Independent paper benchmark using executable Demo BBO, an explicit
//! admission/fill delay, IOC limits and modeled fees. No writer or account
//! credentials. Results are counterfactual and never included in actual P&L.
use crate::{fast_demo_owner::{market_at,price_guard},demo_owner::Market,signal_ipc::Latest,
    demo_order::Product,leadlag::{Asset,Action,MAX_AGE_NS},leadlag_execution::{Intent,Direction,LOTS},Side};
use serde::{Serialize,Deserialize};
use serde_json::{json,Value};
use std::{path::{Path,PathBuf},fs::File};
type R<T>=Result<T,Box<dyn std::error::Error>>;
const VERIFY_NS:u64=500_000_000;
const FILL_NS:u64=500_000_000;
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
pub struct Shadow{path:PathBuf,state:State}
fn notional(a:Asset,p:i64)->i128{p as i128/if a==Asset::Btc{200}else{20}}
fn fee(a:Asset,p:i64,ppm:u32)->i128{(notional(a,p)*ppm as i128+999_999)/1_000_000}
fn decision(m:Market,l:Lane)->Option<Decision>{
    if let Some(p)=l.position{
        if p.side==Side::Long&&m.demo.mark_micro<=p.stop{return Some(Decision::StopLong)}
        if p.side==Side::Short&&m.demo.mark_micro>=p.stop{return Some(Decision::StopShort)}
    }
    Decision::from_action(m.signal.evaluate().for_position(l.position.map(|p|p.side)))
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
        Ok(Self{path:path.to_owned(),state})
    }
    pub fn report(&self)->Value{
        json!({"mode":"counterfactual_demo_bbo_paper","started_ns":self.state.started_ns,"verification_delay_ms":VERIFY_NS/1_000_000,
            "fill_delay_ms":FILL_NS/1_000_000,"fees_include_modeled_gst":true,"funding_verified":false,"capital_usd":100,"lots":5,"leverage":10,
            "assets":ASSETS.map(|a|{let l=self.state.lanes[if a==Asset::Btc{0}else{1}];json!({"asset":if a==Asset::Btc{"BTC"}else{"ETH"},"signals":l.signals,"rejected":l.rejected,"entries":l.entries,"closed":l.closed,"wins_before_funding":l.wins,
                "gross_micro":l.gross_micro,"fees_micro":l.fees_micro,"pnl_before_funding_micro":l.before_funding_micro,"position":l.position,"attempt_pending":l.attempt.is_some(),"simulated_stop_exits":l.stop_exits})})})
    }
    pub fn step(&mut self,latest:&Latest,products:[Product;2],now:u64)->R<bool>{
        let before=self.state.clone();let markets=market_at(latest,now);
        let equity=CAPITAL+self.state.lanes.iter().map(|l|l.before_funding_micro).sum::<i128>();
        for (i,a) in ASSETS.into_iter().enumerate(){
            let other=self.state.lanes[1-i];
            let reserved=other.position.map(|p|p.reserve).unwrap_or(0) as i128+other.attempt.filter(|x|x.decision.entry()&&x.limit.is_some()).map(|x|x.reserve).unwrap_or(0) as i128;
            let l=&mut self.state.lanes[i];let product=products[i];
            if let Some(mut x)=l.attempt{
                if now>x.expiry{l.rejected+=1;l.attempt=None;continue}
                if now<x.due{continue}
                let Some(m)=markets[i]else{continue};
                if x.limit.is_none(){
                    // Recheck at modeled admission; a vanished signal is
                    // rejected rather than counted as a paper fill.
                    if decision(m,*l)!=Some(x.decision){l.rejected+=1;l.attempt=None;continue}
                    let before=l.position.map(|p|if p.side==Side::Long{LOTS}else{-LOTS}).unwrap_or(0);
                    let intent=Intent{id:"shadow-only".into(),product_id:product.id,side:if x.decision.buy(){Direction::Buy}else{Direction::Sell},size:LOTS,reduce_only:!x.decision.entry(),before};
                    let available=(equity-reserved).clamp(0,i64::MAX as i128) as i64;
                    let Some(p)=product.prepare(&intent,m.demo,now,available)else{l.rejected+=1;l.attempt=None;continue};
                    if !price_guard(m,x.decision.action(),product,p.limit_micro,now){l.rejected+=1;l.attempt=None;continue}
                    x.limit=Some(p.limit_micro);x.stop=p.stop_micro.unwrap_or(0);x.reserve=p.reserve_micro;
                    x.due=now.saturating_add(FILL_NS);x.expiry=p.valid_until_ns.min(now.saturating_add(MAX_WAIT_NS));l.attempt=Some(x);continue
                }
                let q=m.demo.quote;
                // Use only a quote observed after modeled fill latency.
                if q.received_ns<x.due||q.exchange_ns>now||now-q.exchange_ns>MAX_AGE_NS{continue}
                let px=if x.decision.buy(){q.ask}else{q.bid};
                let depth=if x.decision.buy(){q.ask_size}else{q.bid_size};
                let limit=x.limit.unwrap();
                let can_fill=depth>=LOTS as i64*100_000_000&&(x.decision.stop()||if x.decision.buy(){px<=limit}else{px>=limit});
                if !can_fill{l.rejected+=1;l.attempt=None;continue}
                let f=fee(a,px,product.fee_gst_ppm);
                if x.decision.entry(){
                    if l.position.is_some()||x.stop<=0{l.rejected+=1;l.attempt=None;continue}
                    l.position=Some(Position{side:if x.decision.buy(){Side::Long}else{Side::Short},price:px,at:now,stop:x.stop,reserve:x.reserve,fee:f});l.entries+=1;
                }else if let Some(p)=l.position.take(){
                    let gross=if p.side==Side::Long{notional(a,px)-notional(a,p.price)}else{notional(a,p.price)-notional(a,px)};
                    let fees=p.fee+f;let pnl=gross-fees;
                    l.closed+=1;l.gross_micro+=gross;l.fees_micro+=fees;l.before_funding_micro+=pnl;l.wins+=u64::from(pnl>0);l.stop_exits+=u64::from(x.decision.stop());
                }
                l.attempt=None;continue
            }
            if let Some(m)=markets[i]{if let Some(d)=decision(m,*l){
                l.signals+=1;l.attempt=Some(Attempt{decision:d,signal_at:now,due:now.saturating_add(VERIFY_NS),expiry:now.saturating_add(MAX_WAIT_NS),limit:None,stop:0,reserve:0});
            }}
        }
        let changed=self.state!=before;
        if changed{crate::status::durable_write(&self.path,&serde_json::to_vec(&self.state)?)?;}
        Ok(changed)
    }
}
// Keep simulation and its disk checkpoints away from the execution event
// loop. Only latest read-only market evidence and a report cross this thread.
pub fn start(path:PathBuf,mut market:tokio::sync::watch::Receiver<Latest>,products:[Product;2])->tokio::sync::watch::Receiver<Option<Value>>{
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
                match s.step(&latest,products,now){
                    Ok(true)=>{tx.send_replace(Some(s.report()));},
                    Ok(false)=>{},
                    Err(_)=>{tx.send_replace(None);eprintln!("DEMO_LATENCY_SHADOW_DISABLED state_write_failed");break},
                }
                if market.changed().await.is_err(){break}
            }
        });
    });
    rx
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn fee_units_and_independent_state(){
        assert_eq!(notional(Asset::Btc,50_000_000_000),250_000_000);
        assert_eq!(notional(Asset::Eth,2_000_000_000),100_000_000);
        assert_eq!(fee(Asset::Btc,50_000_000_000,590),147_500);
        assert!(Decision::StopLong.stop());assert!(!Decision::CloseLong.entry());
    }
}

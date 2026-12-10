//! Admission-matched, read-only IOC paper cohort and observed rejection audit.
//! No market stream is persisted. A modeled fill is never a confirmed order.
use crate::{demo_order::{Prepared,Product,DemoQuote},leadlag::{Action,Asset,MAX_AGE_NS},leadlag_execution::Direction};
use serde_json::{json,Value};
use std::collections::{BTreeMap,VecDeque};
#[derive(Clone,Copy,Debug)]
pub(crate) struct GuardTrace{pub at:u64,pub reason:&'static str}
impl Default for GuardTrace{fn default()->Self{Self{at:0,reason:"guard_not_reached"}}}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
enum ModelFill{Unknown,NoFill(&'static str),Fill(i64)}
fn ioc(p:&Prepared,d:Option<DemoQuote>,guard_at:u64,observed:u64)->ModelFill{
    if guard_at==0||guard_at>observed||observed-guard_at>MAX_AGE_NS{return ModelFill::Unknown}
    let Some(d)=d else{return ModelFill::Unknown};
    let q=d.quote;
    // The first observed quote at acknowledgement is a latency proxy, not
    // an exchange fill timestamp. Never claim a fill from a pre-POST quote.
    if q.received_ns<guard_at||q.received_ns>observed||q.exchange_ns>q.received_ns||observed-q.exchange_ns>MAX_AGE_NS{return ModelFill::Unknown}
    let (price,depth,inside)=if p.intent.side==Direction::Buy{(q.ask,q.ask_size,q.ask<=p.limit_micro)}else{(q.bid,q.bid_size,q.bid>=p.limit_micro)};
    if !inside{return ModelFill::NoFill("ioc_limit_not_executable")}
    if depth<i64::from(p.intent.size)*100_000_000{return ModelFill::NoFill("ioc_depth_insufficient")}
    ModelFill::Fill(price)
}
fn action_label(a:Action)->&'static str{match a{Action::Hold=>"hold",Action::OpenLong=>"open_long",Action::OpenShort=>"open_short",Action::CloseLong=>"close_long",Action::CloseShort=>"close_short"}}
fn asset(i:usize)->&'static str{if i==0{"BTC"}else{"ETH"}}
#[derive(Clone,Copy)]
struct Episode{start:u64,action:Action,last_blocker:&'static str,admitted:bool}
#[derive(Clone,Copy)]
struct Position{side:Direction,price:i64,lots:i32,fee:i128,at:u64}
struct Attempt{p:Prepared,product:Product,admitted:u64,model:Option<ModelFill>,guard:GuardTrace}
#[derive(Default)]
struct Lane{
    episode:Option<Episode>,attempt:Option<Attempt>,position:Option<Position>,
    opportunities:u64,admitted_episodes:u64,missed:u64,missed_reasons:BTreeMap<&'static str,u64>,
    admitted:u64,prepost_rejected:u64,acknowledged:u64,unknown_submission:u64,
    modeled_full:u64,modeled_no_fill:u64,modeled_unknown:u64,model_entry:u64,model_exit:u64,model_unpaired:u64,
    actual_full:u64,actual_partial:u64,actual_no_fill:u64,actual_entry:u64,actual_exit:u64,actual_unpaired:u64,actual_open:bool,
    comparable:u64,agreement:u64,actual_fill_model_no_fill:u64,model_fill_actual_no_fill:u64,
    closed:u64,gross:i128,fees:i128,net:i128,unknown_funding_pairs:u64,
}
pub(crate) struct Audit{started:u64,lanes:[Lane;2],recent:VecDeque<Value>,sequence:u64}
impl Audit{
    pub fn new(started:u64)->Self{Self{started,lanes:std::array::from_fn(|_|Lane::default()),recent:VecDeque::new(),sequence:0}}
    fn event(&mut self,i:usize,at:u64,kind:&str,detail:Value){
        self.sequence+=1;
        let v=json!({"epoch_ns":self.started,"sequence":self.sequence,"asset":asset(i),"at_ns":at,"event":kind,"detail":detail});
        // Fixed-size history of diagnostics, not quotes. Existing log retention
        // applies to the full transition stream.
        println!("DEMO_MATCH_EVENT {v}");
        if self.recent.len()==32{self.recent.pop_front();}
        self.recent.push_back(v);
    }
    pub fn observe(&mut self,i:usize,now:u64,action:Action,signal_fresh:bool){
        let l=&mut self.lanes[i];
        if l.episode.is_some_and(|x|x.action==action){return}
        if let Some(e)=l.episode.take(){
            if !e.admitted{
                l.missed+=1;let why=if e.last_blocker=="not_evaluated"{if signal_fresh{"signal_ended_before_admission"}else{"production_signal_unavailable"}}else{e.last_blocker};
                *l.missed_reasons.entry(why).or_default()+=1;
                self.event(i,now,"missed_opportunity",json!({"start_ns":e.start,"action":action_label(e.action),"last_observed_blocker":why,"duration_ms":now.saturating_sub(e.start)/1_000_000}));
            }else{self.event(i,now,"admitted_opportunity_ended",json!({"start_ns":e.start,"action":action_label(e.action)}));}
        }
        if action!=Action::Hold{
            self.lanes[i].opportunities+=1;
            self.lanes[i].episode=Some(Episode{start:now,action,last_blocker:"not_evaluated",admitted:false});
            self.event(i,now,"opportunity",json!({"action":action_label(action)}));
        }
    }
    pub fn block(&mut self,i:usize,now:u64,reason:&'static str){
        if let Some(e)=self.lanes[i].episode.as_mut(){
            if !e.admitted&&e.last_blocker!=reason{
                e.last_blocker=reason;
                self.event(i,now,"admission_blocker",json!({"reason":reason}));
            }
        }
    }
    pub fn prepared(&mut self,i:usize,now:u64,p:&Prepared,product:Product){
        let l=&mut self.lanes[i];
        if let Some(e)=l.episode.as_mut(){if !e.admitted{e.admitted=true;l.admitted_episodes+=1;}}
        if l.attempt.is_some(){// Actual owner will never admit a second unresolved intent.
            self.event(i,now,"audit_invariant",json!({"reason":"previous_attempt_unresolved"}));return
        }
        l.admitted+=1;l.attempt=Some(Attempt{p:p.clone(),product,admitted:now,model:None,guard:GuardTrace::default()});
        self.event(i,now,"admitted",json!({"reduce_only":p.intent.reduce_only,"lots":p.intent.size}));
    }
    pub fn posted(&mut self,i:usize,now:u64,guard:GuardTrace,ack:bool,unknown:bool,proven_unsent:bool,demo:Option<DemoQuote>){
        let l=&mut self.lanes[i];
        let Some(a)=l.attempt.as_mut()else{return};
        a.guard=guard;
        if proven_unsent{
            l.prepost_rejected+=1;l.attempt=None;
            self.event(i,now,"prepost_rejected",json!({"reason":guard.reason}));return
        }
        if ack{l.acknowledged+=1;}if unknown{l.unknown_submission+=1;}
        // Unknown transport outcomes stay unknown on the real side. The
        // paper side may model the IOC only if the guard actually passed.
        let model=if (ack||unknown)&&guard.reason=="passed"{ioc(&a.p,demo,guard.at,now)}else{ModelFill::Unknown};
        a.model=Some(model);
        let p=&a.p;let modeled=match model{
            ModelFill::Fill(price)=>{
                l.modeled_full+=1;
                let notional=notional(a.product.asset,price,p.intent.size);
                let fee=(notional*i128::from(a.product.fee_gst_ppm)+999_999)/1_000_000;
                if p.intent.reduce_only{
                    l.model_exit+=1;
                    if let Some(pos)=l.position.filter(|x|x.lots==p.intent.size&&x.side!=p.intent.side){
                        l.position=None;l.closed+=1;
                        let gross=(notional-notional_value(a.product.asset,pos.price,pos.lots))*if pos.side==Direction::Buy{1}else{-1};
                        l.gross+=gross;l.fees+=fee+pos.fee;l.net+=gross-fee-pos.fee;
                        // Funding is not known, so report only pre-funding P&L.
                        if now/(8*3600*1_000_000_000)!=pos.at/(8*3600*1_000_000_000){l.unknown_funding_pairs+=1;}
                    }else{l.model_unpaired+=1;}
                }else{
                    l.model_entry+=1;
                    if l.position.is_none(){l.position=Some(Position{side:p.intent.side,price,lots:p.intent.size,fee,at:now});}
                    else{l.model_unpaired+=1;}
                }
                "modeled_full_fill"
            },
            ModelFill::NoFill(reason)=>{l.modeled_no_fill+=1;reason},
            ModelFill::Unknown=>{l.modeled_unknown+=1;"modeled_fill_unknown"},
        };
        let latency=now.saturating_sub(guard.at)/1_000_000;
        let admission_ms=now.saturating_sub(a.admitted)/1_000_000;
        self.event(i,now,"submission_observed",json!({"acknowledged_not_fill":ack,"transport_unknown":unknown,"guard":guard.reason,"modeled_result":modeled,"post_observation_ms":if guard.at>0{Some(latency)}else{None},"admission_to_observation_ms":admission_ms}));
    }
    pub fn unsent(&mut self,i:usize,now:u64){
        if self.lanes[i].attempt.take().is_some(){self.lanes[i].prepost_rejected+=1;self.event(i,now,"prepost_rejected",json!({"reason":"durable_unsent_marker"}));}
    }
    pub fn terminal(&mut self,i:usize,now:u64,filled:i32,size:i32,reduce_only:bool){
        let l=&mut self.lanes[i];let attempt=l.attempt.take();
        if filled==size{
            l.actual_full+=1;
            if reduce_only{l.actual_exit+=1;if l.actual_open{l.actual_open=false;}else{l.actual_unpaired+=1;}}
            else{l.actual_entry+=1;l.actual_open=true;}
        }else if filled==0{l.actual_no_fill+=1;}else{l.actual_partial+=1;}
        if let Some(a)=attempt.as_ref(){
            if let Some(model)=a.model{
                match (model,filled==size,filled==0){
                    (ModelFill::Fill(_),true,_)|(ModelFill::NoFill(_),_,true)=>{l.comparable+=1;l.agreement+=1;}
                    (ModelFill::Fill(_),_,true)=>{l.comparable+=1;l.model_fill_actual_no_fill+=1;}
                    (ModelFill::NoFill(_),true,_)=>{l.comparable+=1;l.actual_fill_model_no_fill+=1;}
                    _=>{}
                }
            }
        }
        self.event(i,now,"terminal_exchange_evidence",json!({"filled_lots":filled,"requested_lots":size,"reduce_only":reduce_only,"matched_admission":attempt.is_some()}));
    }
    pub fn report(&self)->Value{
        let lanes=(0..2).map(|i|{
            let l=&self.lanes[i];
            let mut v=json!({"asset":asset(i),"opportunities":l.opportunities,"admitted_opportunities":l.admitted_episodes,"missed_opportunities":l.missed,"missed_reasons":l.missed_reasons,"active_opportunity":l.episode.map(|e|json!({"start_ns":e.start,"action":action_label(e.action),"last_observed_blocker":e.last_blocker,"admitted":e.admitted})),"admitted_intents":l.admitted,"prepost_rejected":l.prepost_rejected,"acknowledged_not_fill":l.acknowledged,"unknown_submissions":l.unknown_submission,"unresolved_intent":l.attempt.is_some()});
            v["paper"]=json!({"modeled_full_order_fills":l.modeled_full,"modeled_no_fills":l.modeled_no_fill,"unknown_fills":l.modeled_unknown,"entry_legs":l.model_entry,"exit_legs":l.model_exit,"unpaired_legs":l.model_unpaired,"closed_roundtrips":l.closed,"position_open":l.position.is_some(),"gross_micro":l.gross,"fees_micro":l.fees,"net_before_funding_micro":l.net,"unknown_funding_pairs":l.unknown_funding_pairs});
            v["exchange"]=json!({"verified_full_fills":l.actual_full,"verified_partial_fills":l.actual_partial,"verified_no_fills":l.actual_no_fill,"entry_legs":l.actual_entry,"exit_legs":l.actual_exit,"unpaired_exit_legs":l.actual_unpaired,"cohort_open":l.actual_open});
            v["agreement"]=json!({"comparable_terminal_orders":l.comparable,"matching_full_or_zero_fill":l.agreement,"actual_fill_model_no_fill":l.actual_fill_model_no_fill,"model_fill_actual_no_fill":l.model_fill_actual_no_fill});
            v
        }).collect::<Vec<_>>();
        json!({"mode":"admission_matched_ioc_paper","started_ns":self.started,"scope":"observed owner opportunities and exact admitted intents only","latency_model":"observed guard-to-ack-observation, not exchange fill time","funding_verified":false,"paper_can_diverge":true,"raw_market_recording":false,"session_counters":true,"assets":lanes,"recent_events":self.recent})
    }
}
fn notional_value(a:Asset,px:i64,lots:i32)->i128{i128::from(px)*i128::from(lots)/if a==Asset::Btc{1000}else{100}}
fn notional(a:Asset,px:i64,lots:i32)->i128{notional_value(a,px,lots)}
#[cfg(test)]mod tests{
 use super::*;use crate::{Quote,leadlag_execution::Intent};
 fn setup(t:u64)->(Product,Prepared,DemoQuote){
    let product=Product{asset:Asset::Btc,id:12,tick_micro:500000,maintenance_ppm:5000,fee_gst_ppm:590};
    let q=Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:500_000_000,ask_size:500_000_000,received_ns:t,exchange_ns:t,sequence:1};
    let d=DemoQuote{quote:q,mark_micro:q.bid,mark_at:t};
    let p=product.prepare(&Intent{id:"paper-test".into(),product_id:12,side:Direction::Buy,size:5,reduce_only:false,before:0},d,t,100_000_000).unwrap();(product,p,d)
 }
 #[test]fn ioc_never_uses_prepost_quote_or_forces_fill(){let t=10_000_000_000;let(_,p,mut d)=setup(t);assert_eq!(ioc(&p,Some(d),t+1,t+2),ModelFill::Unknown);d.quote.received_ns=t+2;assert!(matches!(ioc(&p,Some(d),t+1,t+2),ModelFill::Fill(_)));d.quote.ask=p.limit_micro+1;assert_eq!(ioc(&p,Some(d),t+1,t+2),ModelFill::NoFill("ioc_limit_not_executable"));}
 #[test]fn missed_episode_once_and_ack_not_fill(){let t=10_000_000_000;let(product,p,mut d)=setup(t);let mut a=Audit::new(t);a.observe(0,t,Action::OpenLong,true);a.block(0,t,"account_evidence_unavailable");a.block(0,t+1,"account_evidence_unavailable");a.observe(0,t+2,Action::Hold,true);assert_eq!(a.lanes[0].missed,1);a.observe(0,t+3,Action::OpenLong,true);a.prepared(0,t+3,&p,product);d.quote.received_ns=t+5;a.posted(0,t+5,GuardTrace{at:t+4,reason:"passed"},true,false,false,Some(d));assert_eq!(a.lanes[0].actual_full,0);assert_eq!(a.lanes[0].modeled_full,1);a.terminal(0,t+6,0,5,false);assert_eq!(a.lanes[0].actual_no_fill,1);assert_eq!(a.lanes[0].model_fill_actual_no_fill,1);}
}

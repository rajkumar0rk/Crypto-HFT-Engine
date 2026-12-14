//! Admission-matched, read-only IOC paper cohort and observed rejection audit.
//! No market stream is persisted. A modeled fill is never a confirmed order.
use crate::{demo_order::{Prepared,Product,DemoQuote},leadlag::{Action,Asset,MAX_AGE_NS},leadlag_execution::Direction};
use serde_json::{json,Value};
use crate::{demo_writer::PostTiming,demo_reconcile::OrderDiagnostics,signal_ipc::Latest};
use std::{collections::{BTreeMap,VecDeque},path::Path,sync::{mpsc,Arc,atomic::{AtomicBool,AtomicU64,Ordering}}};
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
#[derive(Clone,Copy)]
struct Observation{at:u64,demo:Option<DemoQuote>}
const MAX_OBSERVATIONS:usize=256;
fn should_sample(previous:Option<&Observation>,now:u64,demo:Option<DemoQuote>)->bool{
    // Preserve a new quote or availability transition immediately; repeated
    // unchanged observations are still sampled at the bounded heartbeat.
    previous.is_none_or(|p|now.saturating_sub(p.at)>=20_000_000||p.demo.map(|d|d.quote.received_ns)!=demo.map(|d|d.quote.received_ns))
}
const MAX_SAMPLE_GAP:u64=150_000_000;
fn conservative_ioc(p:&Prepared,t:PostTiming,samples:&VecDeque<Observation>)->(ModelFill,&'static str){
    if t.post_ns==0||t.response_ns<=t.post_ns||t.response_ns-t.post_ns>MAX_AGE_NS{return (ModelFill::Unknown,"missing_or_unbounded_transport_window")}
    let mut iter=samples.iter().filter(|x|x.at>=t.post_ns&&x.at<=t.response_ns).peekable();
    let Some(first)=iter.peek()else{return (ModelFill::Unknown,"no_inflight_observations")};
    if first.at-t.post_ns>MAX_SAMPLE_GAP{return (ModelFill::Unknown,"unobserved_window_start")}
    let mut last=t.post_ns;let mut previous_quote=0;let mut distinct=0;let mut worst=None;let mut any_blocked=false;
    for x in iter{
        if x.at-last>MAX_SAMPLE_GAP{return (ModelFill::Unknown,"inflight_observation_gap")}
        last=x.at;
        // An admitted IOC remains the same immutable ticket when the strategy signal changes.
        let Some(d)=x.demo else{return (ModelFill::Unknown,"inflight_quote_missing")};
        // The first tick can repeat a pre-POST BBO. It is not fill evidence.
        // Permit only a bounded initial wait for a genuinely new quote.
        if distinct==0&&d.quote.received_ns<t.post_ns{
            if x.at-t.post_ns>MAX_SAMPLE_GAP{return (ModelFill::Unknown,"no_fresh_quote_at_window_start")}
            continue
        }
        if distinct==0&&x.at-t.post_ns>MAX_SAMPLE_GAP{return (ModelFill::Unknown,"no_fresh_quote_at_window_start")}
        if d.quote.received_ns!=previous_quote{distinct+=1;previous_quote=d.quote.received_ns;}
        match ioc(p,Some(d),t.post_ns,x.at){
            ModelFill::Fill(px)=>{worst=Some(worst.map_or(px,|w:i64|if p.intent.side==Direction::Buy{w.max(px)}else{w.min(px)}));},
            ModelFill::NoFill(_)=>any_blocked=true,
            ModelFill::Unknown=>return (ModelFill::Unknown,"stale_or_prepost_quote_inflight"),
        }
    }
    if t.response_ns-last>MAX_SAMPLE_GAP||distinct<2{return (ModelFill::Unknown,"insufficient_inflight_quote_coverage")}
    if any_blocked{return (ModelFill::Unknown,"ioc_liquidity_not_continuously_observed")}
    worst.map_or((ModelFill::Unknown,"no_executable_quote"),|p|(ModelFill::Fill(p),"consistent_observed_ioc_window"))
}
fn action_label(a:Action)->&'static str{match a{Action::Hold=>"hold",Action::OpenLong=>"open_long",Action::OpenShort=>"open_short",Action::CloseLong=>"close_long",Action::CloseShort=>"close_short"}}
fn asset(i:usize)->&'static str{if i==0{"BTC"}else{"ETH"}}
#[derive(Clone,Copy)]
struct Episode{start:u64,action:Action,last_blocker:&'static str,admitted:bool}
#[derive(Clone,Copy)]
struct Position{side:Direction,price:i64,lots:i32,fee:i128,at:u64}
struct Attempt{p:Prepared,product:Product,admitted:u64,seq:u64,episode_start:Option<u64>,modeled_at:u64,model:Option<ModelFill>,guard:GuardTrace,timing:PostTiming,observations:VecDeque<Observation>}
#[derive(Default)]
struct Lane{
    episode:Option<Episode>,attempt:Option<Attempt>,position:Option<Position>,
    opportunities:u64,admitted_episodes:u64,missed:u64,missed_reasons:BTreeMap<&'static str,u64>,
    admitted:u64,prepost_rejected:u64,acknowledged:u64,unknown_submission:u64,
    modeled_full:u64,modeled_no_fill:u64,modeled_unknown:u64,model_entry:u64,model_exit:u64,model_unpaired:u64,
    actual_full:u64,actual_partial:u64,actual_no_fill:u64,actual_entry:u64,actual_exit:u64,actual_unpaired:u64,actual_open:bool,actual_closed:u64,incomplete_pairs:u64,
    model_unknown_reasons:BTreeMap<&'static str,u64>,cancel_reasons:BTreeMap<String,u64>,
    comparable:u64,agreement:u64,actual_fill_model_no_fill:u64,model_fill_actual_no_fill:u64,
    closed:u64,gross:i128,fees:i128,net:i128,unknown_funding_pairs:u64,
}
struct ReceiptSink{tx:mpsc::SyncSender<(String,Value)>,failed:Arc<AtomicBool>,written:Arc<AtomicU64>}
pub(crate) struct Audit{started:u64,lanes:[Lane;2],recent:VecDeque<Value>,sequence:u64,sink:Option<ReceiptSink>}
impl Audit{
    pub fn new(started:u64)->Self{Self{started,lanes:std::array::from_fn(|_|Lane::default()),recent:VecDeque::new(),sequence:0,sink:None}}
    pub fn with_storage(started:u64,dir:&Path)->std::io::Result<Self>{
        std::fs::create_dir_all(dir)?;
        let dir=dir.to_owned();let (tx,rx)=mpsc::sync_channel::<(String,Value)>(64);
        let failed=Arc::new(AtomicBool::new(false));let written=Arc::new(AtomicU64::new(0));let f=failed.clone();let w=written.clone();
        std::thread::Builder::new().name("demo-match-receipts".into()).spawn(move||{
            while let Ok((name,row))=rx.recv(){
                let path=dir.join(name);
                let result=if path.exists(){Err(std::io::Error::other("matched receipt already exists"))}else{crate::status::durable_write(&path,row.to_string().as_bytes())};
                if result.is_err(){f.store(true,Ordering::Relaxed);eprintln!("DEMO_MATCH_RECEIPT_WRITE_FAILED");}else{w.fetch_add(1,Ordering::Relaxed);}
            }
        })?;
        let mut a=Self::new(started);a.sink=Some(ReceiptSink{tx,failed,written});Ok(a)
    }
    fn receipt(&self,i:usize,sequence:u64,row:Value){
        if let Some(s)=&self.sink{let name=format!("{}-{}-{:012}.json",self.started,asset(i),sequence);
            if s.tx.try_send((name,row)).is_err(){s.failed.store(true,Ordering::Relaxed);eprintln!("DEMO_MATCH_RECEIPT_QUEUE_UNAVAILABLE");}}
    }
    fn event(&mut self,i:usize,at:u64,kind:&str,detail:Value){
        self.sequence+=1;
        let v=json!({"epoch_ns":self.started,"sequence":self.sequence,"asset":asset(i),"at_ns":at,"event":kind,"detail":detail});
        // Fixed-size history of diagnostics, not quotes. Existing log retention
        // applies to the full transition stream.
        println!("DEMO_MATCH_EVENT {v}");
        // Keep the existing bounded asynchronous redacted diagnostics as a
        // second source when stdout rotates. No synchronous order-path I/O.
        if matches!(kind,"missed_opportunity"|"prepost_rejected"|"terminal_exchange_evidence"){
            crate::demo_diagnostics::emit("execution_match_event",v.clone());
        }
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
        l.admitted+=1;let seq=l.admitted;let episode_start=l.episode.map(|e|e.start);l.attempt=Some(Attempt{p:p.clone(),product,admitted:now,seq,episode_start,modeled_at:0,model:None,guard:GuardTrace::default(),timing:PostTiming::default(),observations:VecDeque::new()});
        self.event(i,now,"admitted",json!({"attempt":seq,"opportunity_start_ns":episode_start,"reduce_only":p.intent.reduce_only,"lots":p.intent.size}));
    }
    pub fn sample(&mut self,now:u64,latest:&Latest){
        let demo=latest.demo_bbo(now);
        for i in 0..2{
            let Some(a)=self.lanes[i].attempt.as_mut()else{continue};
            if a.model.is_some()||!should_sample(a.observations.back(),now,demo[i]){continue}
            if a.observations.len()==MAX_OBSERVATIONS{a.observations.pop_front();}
            a.observations.push_back(Observation{at:now,demo:demo[i]});
        }
    }
    pub fn posted(&mut self,i:usize,now:u64,guard:GuardTrace,timing:PostTiming,ack:bool,unknown:bool,proven_unsent:bool){
        let l=&mut self.lanes[i];
        let Some(a)=l.attempt.as_mut()else{return};
        a.guard=guard;a.timing=timing;
        if proven_unsent{
            let seq=a.seq;let reason=if guard.reason=="guard_not_reached"{"admission_deadline_expired_before_guard"}else{guard.reason};l.prepost_rejected+=1;l.attempt=None;
            self.event(i,now,"prepost_rejected",json!({"attempt":seq,"reason":reason}));return
        }
        if ack{l.acknowledged+=1;}if unknown{l.unknown_submission+=1;}
        // Unknown transport outcomes stay unknown on the real side. The
        // paper side may model the IOC only if the guard actually passed.
        let (model,reason)=if (ack||unknown)&&guard.reason=="passed"{conservative_ioc(&a.p,timing,&a.observations)}else{(ModelFill::Unknown,"post_not_verified")};
        let post_quotes=a.observations.iter().filter(|o|o.at>=timing.post_ns&&o.at<=timing.response_ns&&o.demo.is_some_and(|d|d.quote.received_ns>=timing.post_ns)).count();
        let first_fresh=a.observations.iter().find(|o|o.at>=timing.post_ns&&o.at<=timing.response_ns&&o.demo.is_some_and(|d|d.quote.received_ns>=timing.post_ns)).map(|o|o.at.saturating_sub(timing.post_ns)/1_000_000);
        a.model=Some(model);a.modeled_at=if timing.response_ns>0{timing.response_ns}else{now};a.observations.clear();
        let modeled=match model{
            ModelFill::Fill(_)=>{l.modeled_full+=1;if a.p.intent.reduce_only{l.model_exit+=1;}else{l.model_entry+=1;}"modeled_full_fill"},
            ModelFill::NoFill(reason)=>{l.modeled_no_fill+=1;reason},
            ModelFill::Unknown=>{l.modeled_unknown+=1;*l.model_unknown_reasons.entry(reason).or_default()+=1;"modeled_fill_unknown"},
        };
        let latency=now.saturating_sub(guard.at)/1_000_000;
        let admission_ms=now.saturating_sub(a.admitted)/1_000_000;let seq=a.seq;
        if !matches!(model,ModelFill::Fill(_)){crate::demo_diagnostics::emit("paper_matched_fill_unverified",json!({"asset":asset(i),"client_order_id":a.p.intent.id,"attempt":seq,"reason":reason,"modeled_result":modeled,"post_ns":timing.post_ns,"response_ns":timing.response_ns,"elapsed_ms":admission_ms,"post_quote_samples":post_quotes,"first_fresh_quote_ms":first_fresh}));}
        self.event(i,now,"submission_observed",json!({"attempt":seq,"acknowledged_not_fill":ack,"transport_unknown":unknown,"guard":guard.reason,"modeled_result":modeled,"model_evidence":reason,"post_observation_ms":if guard.at>0{Some(latency)}else{None},"http_response_ms":if timing.post_ns>0&&timing.response_ns>=timing.post_ns{Some((timing.response_ns-timing.post_ns)/1_000_000)}else{None},"response_to_owner_ms":if timing.response_ns>0{Some(now.saturating_sub(timing.response_ns)/1_000_000)}else{None},"admission_to_observation_ms":admission_ms}));
    }
    pub fn unsent(&mut self,i:usize,now:u64){
        if let Some(a)=self.lanes[i].attempt.take(){self.lanes[i].prepost_rejected+=1;self.event(i,now,"prepost_rejected",json!({"attempt":a.seq,"reason":"durable_unsent_marker"}));}
    }
    pub fn terminal(&mut self,i:usize,now:u64,filled:i32,size:i32,reduce_only:bool,diagnostics:Option<&OrderDiagnostics>){
        let l=&mut self.lanes[i];let attempt=l.attempt.take();let mut receipt=None;
        let had_actual_entry=l.actual_open;
        if filled==size{
            l.actual_full+=1;
            if reduce_only{l.actual_exit+=1;if l.actual_open{l.actual_open=false;l.actual_closed+=1;}else{l.actual_unpaired+=1;}}
            else{l.actual_entry+=1;l.actual_open=true;}
        }else if filled==0{l.actual_no_fill+=1;let reason=diagnostics.and_then(|d|d.cancellation_reason.clone()).unwrap_or_else(||"exchange_reason_unavailable".into());*l.cancel_reasons.entry(reason).or_default()+=1;}else{l.actual_partial+=1;}
        if let Some(a)=attempt.as_ref(){
            if let Some(model)=a.model{
                match (model,filled==size,filled==0){
                    (ModelFill::Fill(_),true,_)|(ModelFill::NoFill(_),_,true)=>{l.comparable+=1;l.agreement+=1;}
                    (ModelFill::Fill(_),_,true)=>{l.comparable+=1;l.model_fill_actual_no_fill+=1;}
                    (ModelFill::NoFill(_),true,_)=>{l.comparable+=1;l.actual_fill_model_no_fill+=1;}
                    _=>{}
                }
                if filled!=size{
                    if matches!(model,ModelFill::Fill(_)){l.model_unpaired+=1;}
                    if filled>0&&l.position.take().is_some(){l.incomplete_pairs+=1;}
                }else if reduce_only{
                    // Pair only the exact corresponding admitted entry and
                    // exit. Divergent legs never manufacture closed P&L.
                    let pos=l.position.take();
                    if let (Some(pos),ModelFill::Fill(price))=(pos,model){
                        if had_actual_entry&&pos.lots==size&&pos.side!=a.p.intent.side{
                            let value=notional(a.product.asset,price,size);
                            let fee=(value*i128::from(a.product.fee_gst_ppm)+999_999)/1_000_000;
                            let gross=(value-notional(a.product.asset,pos.price,pos.lots))*if pos.side==Direction::Buy{1}else{-1};
                            let fees=pos.fee+fee;let net=gross-fees;
                            l.closed+=1;l.gross+=gross;l.fees+=fees;l.net+=net;
                            let crosses=a.modeled_at/(8*3600*1_000_000_000)!=pos.at/(8*3600*1_000_000_000);
                            if crosses{l.unknown_funding_pairs+=1;}
                            let row=json!({"mode":"admission_matched_ioc_paper","asset":asset(i),"epoch_ns":self.started,"sequence":l.closed,"entry_ns":pos.at,"exit_ns":a.modeled_at,"side":if pos.side==Direction::Buy{"long"}else{"short"},"lots":size,"entry_price_micro":pos.price,"exit_price_micro":price,"gross_micro":gross,"fees_micro":fees,"net_before_funding_micro":net,"funding_verified":false,"crossed_assumed_funding_boundary":crosses});
                            receipt=Some((l.closed,row));
                        }else{l.incomplete_pairs+=1;l.model_unpaired+=1;}
                    }else{if pos.is_some(){l.incomplete_pairs+=1;}if matches!(model,ModelFill::Fill(_)){l.model_unpaired+=1;}}
                }else if let ModelFill::Fill(price)=model{
                    if l.position.is_some(){l.incomplete_pairs+=1;l.model_unpaired+=1;}
                    let value=notional(a.product.asset,price,size);
                    let fee=(value*i128::from(a.product.fee_gst_ppm)+999_999)/1_000_000;
                    l.position=Some(Position{side:a.p.intent.side,price,lots:size,fee,at:a.modeled_at});
                }
            }
        }
        if let Some((seq,row))=receipt{self.receipt(i,seq,row.clone());self.event(i,now,"paired_paper_roundtrip",row);}
        if let Some(a)=attempt.as_ref(){if filled>0&&!matches!(a.model,Some(ModelFill::Fill(_))){crate::demo_diagnostics::emit("paper_exchange_fill_difference",json!({"asset":asset(i),"client_order_id":a.p.intent.id,"attempt":a.seq,"exchange_filled_lots":filled,"paper_fill_verified":false,"reduce_only":reduce_only}));}}
        self.event(i,now,"terminal_exchange_evidence",json!({"attempt":attempt.as_ref().map(|a|a.seq),"opportunity_start_ns":attempt.as_ref().and_then(|a|a.episode_start),"filled_lots":filled,"requested_lots":size,"reduce_only":reduce_only,"matched_admission":attempt.is_some(),"order_diagnostics":diagnostics,"exchange_reported_order_lifetime_us":diagnostics.and_then(|d|d.updated_us?.checked_sub(d.created_us?)),"local_post_ns":attempt.as_ref().and_then(|a|(a.timing.post_ns>0).then_some(a.timing.post_ns)),"local_response_ns":attempt.as_ref().and_then(|a|(a.timing.response_ns>0).then_some(a.timing.response_ns))}));
    }
    pub fn report(&self)->Value{
        let lanes=(0..2).map(|i|{
            let l=&self.lanes[i];
            let mut v=json!({"asset":asset(i),"opportunities":l.opportunities,"admitted_opportunities":l.admitted_episodes,"missed_opportunities":l.missed,"missed_reasons":l.missed_reasons,"active_opportunity":l.episode.map(|e|json!({"start_ns":e.start,"action":action_label(e.action),"last_observed_blocker":e.last_blocker,"admitted":e.admitted})),"admitted_intents":l.admitted,"prepost_rejected":l.prepost_rejected,"acknowledged_not_fill":l.acknowledged,"unknown_submissions":l.unknown_submission,"unresolved_intent":l.attempt.is_some()});
            v["paper"]=json!({"modeled_full_order_fills":l.modeled_full,"modeled_no_fills":l.modeled_no_fill,"unknown_fills":l.modeled_unknown,"unknown_reasons":l.model_unknown_reasons,"entry_legs":l.model_entry,"exit_legs":l.model_exit,"unpaired_legs":l.model_unpaired,"incomplete_pairs":l.incomplete_pairs,"closed_roundtrips":l.closed,"position_open":l.position.is_some(),"gross_micro":l.gross,"fees_micro":l.fees,"net_before_funding_micro":l.net,"unknown_funding_pairs":l.unknown_funding_pairs});
            v["exchange"]=json!({"verified_full_fills":l.actual_full,"verified_partial_fills":l.actual_partial,"verified_no_fills":l.actual_no_fill,"zero_fill_exchange_reasons":l.cancel_reasons,"entry_legs":l.actual_entry,"exit_legs":l.actual_exit,"unpaired_exit_legs":l.actual_unpaired,"closed_roundtrips":l.actual_closed,"cohort_open":l.actual_open});
            v["agreement"]=json!({"comparable_terminal_orders":l.comparable,"matching_full_or_zero_fill":l.agreement,"comparison_coverage":if l.actual_full+l.actual_no_fill+l.actual_partial>0{Some(l.comparable as f64/(l.actual_full+l.actual_no_fill+l.actual_partial) as f64)}else{None},"actual_fill_model_no_fill":l.actual_fill_model_no_fill,"model_fill_actual_no_fill":l.model_fill_actual_no_fill});
            v
        }).collect::<Vec<_>>();
        json!({"mode":"admission_matched_ioc_paper","started_ns":self.started,"scope":"observed owner opportunities and exact admitted intents only","latency_model":"bounded in-memory observations across measured POST-response interval; no assumed match time","conservative_ioc_window":true,"post_signal_recheck":false,"funding_verified":false,"paper_can_diverge":true,"paired_roundtrips_require_confirmed_corresponding_real_legs":true,"raw_market_recording":false,"session_counters":true,"receipt_storage_healthy":self.sink.as_ref().map(|s|!s.failed.load(Ordering::Relaxed)),"persisted_roundtrips":self.sink.as_ref().map(|s|s.written.load(Ordering::Relaxed)),"assets":lanes,"recent_events":self.recent})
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
 #[test]fn missed_episode_once_and_ack_not_fill(){
    let t=10_000_000_000;let(product,p,mut d)=setup(t);let mut a=Audit::new(t);
    a.observe(0,t,Action::OpenLong,true);a.block(0,t,"account_evidence_unavailable");a.block(0,t+1,"account_evidence_unavailable");a.observe(0,t+2,Action::Hold,true);assert_eq!(a.lanes[0].missed,1);
    a.observe(0,t+3,Action::OpenLong,true);a.prepared(0,t+3,&p,product);
    d.quote.received_ns=t+5;d.quote.exchange_ns=t+5;
    let timing=PostTiming{post_ns:t+4,response_ns:t+10};
    let obs=&mut a.lanes[0].attempt.as_mut().unwrap().observations;
    obs.push_back(Observation{at:t+5,demo:Some(d)});
    d.quote.received_ns=t+6;d.quote.exchange_ns=t+6;
    obs.push_back(Observation{at:t+6,demo:Some(d)});
    a.posted(0,t+12,GuardTrace{at:t+4,reason:"passed"},timing,true,false,false);
    assert_eq!(a.lanes[0].actual_full,0);assert_eq!(a.lanes[0].modeled_full,1);a.terminal(0,t+13,0,5,false,None);
    assert_eq!(a.lanes[0].actual_no_fill,1);assert_eq!(a.lanes[0].model_fill_actual_no_fill,1);assert!(a.lanes[0].position.is_none());assert_eq!(a.lanes[0].closed,0);
 }
 #[test]fn immutable_ioc_needs_two_observed_quotes_not_a_second_signal(){
    let t=10_000_000_000;let(_,p,mut d)=setup(t);let timing=PostTiming{post_ns:t,response_ns:t+100_000_000};let mut q=VecDeque::new();
    d.quote.received_ns=t+1;d.quote.exchange_ns=t+1;
    q.push_back(Observation{at:t+1,demo:Some(d)});
    assert_eq!(conservative_ioc(&p,timing,&q).0,ModelFill::Unknown);
    d.quote.received_ns=t+50_000_000;d.quote.exchange_ns=t+50_000_000;
    q.push_back(Observation{at:t+50_000_000,demo:Some(d)});
    assert!(matches!(conservative_ioc(&p,timing,&q).0,ModelFill::Fill(_)));
 }
    #[test]fn fresh_quote_is_not_dropped_by_sampling_throttle(){
        let t=10_000_000_000;let(_,_,mut d)=setup(t);
        let old=Observation{at:t,demo:Some(d)};
        assert!(!should_sample(Some(&old),t+1,Some(d)));
        d.quote.received_ns=t+1;assert!(should_sample(Some(&old),t+1,Some(d)));
        assert!(should_sample(Some(&old),t+1,None));
    }
}

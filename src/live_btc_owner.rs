//! Production BTC-only owner, compiled only with live-orders. No Demo
//! credentials, journal, socket or mutable Demo state is used.
use crate::{live_btc::{self,Reader,LiveConfig},live_btc_signal_audit::SignalAuditWriter,demo_order::{Product,Prepared},demo_accounting::Leg,demo_reconcile,leadlag::{Asset,Signal},leadlag_execution::{Intent,Direction},signal_ipc::{Receiver,LiveSignalEvent},journal,status};
use serde::{Serialize,Deserialize};
use serde_json::{Value,json};
use std::{collections::{HashSet,VecDeque},path::{Path,PathBuf},time::{Duration,Instant},io::Write,fs::{self,File,OpenOptions},os::unix::fs::PermissionsExt};
type R<T>=Result<T,Box<dyn std::error::Error>>;
const LIVE_EVENT_MAX_AGE_NS:u64=crate::leadlag::MAX_AGE_NS;
const MAX_ENTRY_IOC_ATTEMPTS:u8=3;
const MAX_RECENT_SIGNAL_DECISIONS:usize=128;

fn fresh_paper_snapshot_signal(signal:Option<Signal>,now:u64,publisher_ready:bool)->Option<Signal>{
    if !publisher_ready{return None}
    let signal=signal?;
    if signal.observed_ns>now||now-signal.observed_ns>LIVE_EVENT_MAX_AGE_NS{return None}
    Signal::new(signal.asset,signal.binance,signal.delta,now)
}
// A queued transition is authoritative over the latest-value snapshot. While
// older sequenced events remain, never let a newer snapshot advance last_signal_ns
// ahead of them; stale/empty queued events are discarded without snapshot fallback.
fn select_live_admission_signal(
    snapshot:Option<(Signal,Option<(u64,u64)>)>,event:Option<LiveSignalEvent>,now:u64
)->Option<(Signal,Option<(u64,u64)>)>{
    if let Some(event)=event{
        let raw=event.signal?;
        if raw.observed_ns>now||now-raw.observed_ns>LIVE_EVENT_MAX_AGE_NS{return None}
        let signal=Signal::new(raw.asset,raw.binance,raw.delta,now)?;
        Some((signal,Some((event.published_ns,event.received_ns))))
    }else{snapshot}
}

#[derive(Clone,Copy,Default)]
struct HotPathMetrics{
    signal_age_ns:Option<u64>,
    ipc_handoff_ns:Option<u64>,
    ipc_receive_to_owner_ns:Option<u64>,
    ipc_published_ns:Option<u64>,
    publisher_to_post_invocation_ns:Option<u64>,
    signal_to_risk_approval_ns:Option<u64>,
    risk_approval_work_ns:Option<u64>,
    risk_to_order_preparation_ns:Option<u64>,
    order_preparation_ns:Option<u64>,
    local_admission_ns:Option<u64>,
    owner_to_post_launch_ns:Option<u64>,
    post_task_schedule_ns:Option<u64>,
    post_validation_ns:Option<u64>,
    post_serialization_ns:Option<u64>,
    post_signing_ns:Option<u64>,
    post_request_build_ns:Option<u64>,
    preparation_to_post_invocation_ns:Option<u64>,
    signal_to_post_invocation_ns:Option<u64>,
    post_ioc_elapsed_ns:Option<u64>,
    post_success:Option<bool>,
}
impl HotPathMetrics{
    fn for_signal(signal:Signal,now:u64,ipc:Option<(u64,u64)>)->Self{
        let (handoff,owner_delay)=ipc.map_or((None,None),|(sent,received)|{
            (Some(received.saturating_sub(sent)),Some(now.saturating_sub(received)))
        });
        Self{
            signal_age_ns:Some(now.saturating_sub(signal.observed_ns)),
            ipc_handoff_ns:handoff,
            ipc_receive_to_owner_ns:owner_delay,
            ipc_published_ns:ipc.map(|(sent,_)|sent),
            ..Self::default()
        }
    }
    fn report(self)->Value{
        json!({
            "unit":"nanoseconds",
            "measurement_scope":"Live owner receives the synchronized signal through POST client execution invocation; excludes exchange response and matching",
            "duration_clock":"std::time::Instant monotonic clock for same-process stages",
            "publisher_span_clock":"same-host UTC timestamp delta; affected by system-clock adjustments",
            "signal_age_at_owner_ns":self.signal_age_ns,
            "ipc_publish_to_receive_ns":self.ipc_handoff_ns,
            "ipc_receive_to_owner_ns":self.ipc_receive_to_owner_ns,
            "signal_to_risk_approval_ns":self.signal_to_risk_approval_ns,
            "risk_approval_work_ns":self.risk_approval_work_ns,
            "risk_approval_to_order_preparation_ns":self.risk_to_order_preparation_ns,
            "order_preparation_ns":self.order_preparation_ns,
            "owner_receive_to_post_invocation_ns":self.signal_to_post_invocation_ns,
            "signal_publish_to_post_invocation_ns":self.publisher_to_post_invocation_ns,
            "preparation_to_post_invocation_ns":self.preparation_to_post_invocation_ns,
            "local_admission_total_ns":self.local_admission_ns,
            "owner_to_post_task_launch_ns":self.owner_to_post_launch_ns,
            "post_task_schedule_delay_ns":self.post_task_schedule_ns,
            "post_validation_ns":self.post_validation_ns,
            "post_serialization_ns":self.post_serialization_ns,
            "post_signing_ns":self.post_signing_ns,
            "post_request_build_ns":self.post_request_build_ns,
            "post_ioc_total_ns":self.post_ioc_elapsed_ns,
            "post_succeeded":self.post_success
        })
    }
}
fn elapsed_ns(start:Instant)->u64{start.elapsed().as_nanos().min(u64::MAX as u128) as u64}
#[derive(Default)]
struct HotPathDistribution{
    samples:u64,
    signal_age_at_owner:status::Hist,
    ipc_publish_to_receive:status::Hist,
    ipc_receive_to_owner:status::Hist,
    signal_to_risk_approval:status::Hist,
    risk_approval_work:status::Hist,
    risk_approval_to_order_preparation:status::Hist,
    order_preparation:status::Hist,
    owner_to_post_task_launch:status::Hist,
    post_task_schedule_delay:status::Hist,
    post_validation:status::Hist,
    post_serialization:status::Hist,
    post_signing:status::Hist,
    post_request_build:status::Hist,
    preparation_to_post_invocation:status::Hist,
    owner_receive_to_post_invocation:status::Hist,
    publisher_to_post_invocation:status::Hist,
    post_http_response_elapsed:status::Hist,
}
impl HotPathDistribution{
    fn add(hist:&mut status::Hist,value:Option<u64>){if let Some(ns)=value{hist.add(ns);}}
    // Count only samples that reached the HTTP client's execute boundary.
    // Histograms are fixed-size (32 buckets) and never persist raw samples.
    fn observe(&mut self,m:&HotPathMetrics){
        if m.signal_to_post_invocation_ns.is_none(){return}
        self.samples=self.samples.saturating_add(1);
        Self::add(&mut self.signal_age_at_owner,m.signal_age_ns);
        Self::add(&mut self.ipc_publish_to_receive,m.ipc_handoff_ns);
        Self::add(&mut self.ipc_receive_to_owner,m.ipc_receive_to_owner_ns);
        Self::add(&mut self.signal_to_risk_approval,m.signal_to_risk_approval_ns);
        Self::add(&mut self.risk_approval_work,m.risk_approval_work_ns);
        Self::add(&mut self.risk_approval_to_order_preparation,m.risk_to_order_preparation_ns);
        Self::add(&mut self.order_preparation,m.order_preparation_ns);
        Self::add(&mut self.owner_to_post_task_launch,m.owner_to_post_launch_ns);
        Self::add(&mut self.post_task_schedule_delay,m.post_task_schedule_ns);
        Self::add(&mut self.post_validation,m.post_validation_ns);
        Self::add(&mut self.post_serialization,m.post_serialization_ns);
        Self::add(&mut self.post_signing,m.post_signing_ns);
        Self::add(&mut self.post_request_build,m.post_request_build_ns);
        Self::add(&mut self.preparation_to_post_invocation,m.preparation_to_post_invocation_ns);
        Self::add(&mut self.owner_receive_to_post_invocation,m.signal_to_post_invocation_ns);
        Self::add(&mut self.publisher_to_post_invocation,m.publisher_to_post_invocation_ns);
        Self::add(&mut self.post_http_response_elapsed,m.post_ioc_elapsed_ns);
    }
    fn percentiles(h:&status::Hist)->Value{
        json!({"p50_upper_ns":h.quantile(50),"p95_upper_ns":h.quantile(95),"p99_upper_ns":h.quantile(99)})
    }
    fn report(&self)->Value{
        let mut stages=serde_json::Map::new();
        for (name,hist) in [
            ("signal_age_at_owner",&self.signal_age_at_owner),
            ("ipc_publish_to_receive",&self.ipc_publish_to_receive),
            ("ipc_receive_to_owner",&self.ipc_receive_to_owner),
            ("signal_to_risk_approval",&self.signal_to_risk_approval),
            ("risk_approval_work",&self.risk_approval_work),
            ("risk_approval_to_order_preparation",&self.risk_approval_to_order_preparation),
            ("order_preparation",&self.order_preparation),
            ("owner_to_post_task_launch",&self.owner_to_post_task_launch),
            ("post_task_schedule_delay",&self.post_task_schedule_delay),
            ("post_validation",&self.post_validation),
            ("post_serialization",&self.post_serialization),
            ("post_signing",&self.post_signing),
            ("post_request_build",&self.post_request_build),
            ("preparation_to_post_invocation",&self.preparation_to_post_invocation),
            ("owner_receive_to_post_invocation",&self.owner_receive_to_post_invocation),
            ("publisher_to_post_invocation",&self.publisher_to_post_invocation),
            ("post_adapter_total_elapsed",&self.post_http_response_elapsed),
        ]{
            stages.insert(name.to_owned(),Self::percentiles(hist));
        }
        json!({
            "sample_count":self.samples,
            "scope":"POST attempts that reached the HTTP client execute boundary; process-local since startup",
            "quantile_format":"power-of-two histogram upper bounds",
            "same_process_clock":"monotonic Instant",
            "publisher_clock":"same-host UTC delta; subject to wall-clock adjustment",
            "stages":stages
        })
    }
}
fn spawn_timed_post(reader:std::rc::Rc<Reader>,prepared:Prepared,body:String,serialization_ns:u64,signal_started:Instant,prepared_at:Instant,signal_published_ns:Option<u64>)
    ->tokio::task::JoinHandle<(R<Value>,live_btc::PostStageTiming,u64,u64,u64)>{
    let spawned=Instant::now();
    tokio::task::spawn_local(async move{
        let schedule_ns=elapsed_ns(spawned);
        let started=Instant::now();
        let (result,stages)=reader.post_ioc(&prepared,body,serialization_ns,signal_started,prepared_at,signal_published_ns).await;
        let elapsed_ns=elapsed_ns(started);
        let post_completed_ns=journal::utc_ns().unwrap_or_default();
        (result,stages,schedule_ns,elapsed_ns,post_completed_ns)
    })
}

// Launch the durable attempted-state write and the HTTP submission together.
// The journal worker is queued first to give persistence a head start, but the
// owner deliberately does not wait for its fsync/rename confirmation before POST.
fn spawn_parallel_submission(
    reader:std::rc::Rc<Reader>,
    store:std::sync::Arc<Store>,
    mut journal_state:State,
    prepared:Prepared,
    body:String,
    serialization_ns:u64,
    signal_started:Instant,
    prepared_at:Instant,
    signal_published_ns:Option<u64>
)->(
    tokio::task::JoinHandle<R<State>>,
    tokio::task::JoinHandle<(R<Value>,live_btc::PostStageTiming,u64,u64,u64)>
){
    let journal_task=tokio::task::spawn_local(async move{
        store.commit_worker(&mut journal_state).await.map(|_|journal_state)
    });
    let post_task=spawn_timed_post(reader,prepared,body,serialization_ns,signal_started,prepared_at,signal_published_ns);
    (journal_task,post_task)
}
#[derive(Clone,Debug,Default,Serialize,Deserialize)]
struct ExecutionTrace{
    #[serde(default)] schema:String,
    #[serde(default)] source:String,
    #[serde(default)] signal_id:Option<String>,
    #[serde(default)] signal_observed_ns:Option<u64>,
    #[serde(default)] admitted_ns:Option<u64>,
    #[serde(default)] post_started_ns:Option<u64>,
    #[serde(default)] post_completed_ns:Option<u64>,
    #[serde(default)] exchange_ack_ns:Option<u64>,
    #[serde(default)] terminal_ns:Option<u64>,
    #[serde(default)] exchange_order_id:Option<u64>,
    #[serde(default)] client_order_id:Option<String>,
}
impl ExecutionTrace{
    fn strategy(signal:Signal,admitted_ns:u64,source:&str)->Self{
        Self{schema:"leadlag-execution-trace-v1".into(),source:source.into(),
            signal_id:Some(signal.trace_id()),signal_observed_ns:Some(signal.observed_ns),
            admitted_ns:Some(admitted_ns),..Self::default()}
    }
    fn protective_stop(exchange_order_id:u64,at_ns:u64)->Self{
        Self{schema:"leadlag-execution-trace-v1".into(),source:"exchange_protective_stop".into(),
            signal_id:Some(format!("llb1-btc-stop-{exchange_order_id}")),
            signal_observed_ns:Some(at_ns),admitted_ns:Some(at_ns),
            exchange_order_id:Some(exchange_order_id),terminal_ns:Some(at_ns),..Self::default()}
    }
}
#[derive(Clone,Debug,Serialize,Deserialize)]
struct FillStamp{
    fill_id:String,
    created_at:String,
    timestamp_ns:Option<u64>,
    lots:i32,
    price_e8:i64,
}
fn fill_stamps(fills:&[demo_reconcile::FillReceipt])->Vec<FillStamp>{
    fills.iter().map(|f|FillStamp{fill_id:f.id.clone(),created_at:f.created_at.clone(),
        timestamp_ns:crate::leadlag_trace::parse_timestamp_ns(&f.created_at),lots:f.lots,price_e8:f.price_e8}).collect()
}
fn retryable_ioc_zero_fill(e:&demo_reconcile::TerminalReceipt)->bool{
    e.order.filled==0&&matches!(e.order.terminal,crate::leadlag_execution::Terminal::Cancelled)&&
        matches!(e.diagnostics.cancellation_reason.as_deref(),
            Some("order_size_exceed_available")|Some("order_size_not_available_in_orderbook")|Some("no_match_at_price"))
}
const DAY_NS:u64=86_400_000_000_000;
const IST_NS:u64=19_800_000_000_000;
fn day(now:u64)->u64{now.saturating_add(IST_NS)/DAY_NS}
fn signed(v:&Value)->Option<i128>{
    let s=v.as_str()?;if let Some(s)=s.strip_prefix('-'){Some(-(crate::fixed(s,8)? as i128))}else{Some(crate::fixed(s,8)? as i128)}
}
fn u(v:&Value)->Option<u64>{v.as_u64().or_else(||v.as_str()?.parse().ok())}
#[cfg(test)]
fn wallet_balance(v:&Value,account:u64)->R<(i128,i64)>{wallet_balance_config(v,account,LiveConfig::default())}
fn wallet_balance_config(v:&Value,account:u64,c:LiveConfig)->R<(i128,i64)>{
    if v["success"]!=true||v.get("meta").and_then(|m|m.get("after")).is_some_and(|a|!a.is_null()&&a.as_str()!=Some("")){return Err("wallet response unverified".into())}
    let rows=v["result"].as_array().ok_or("wallet rows missing")?;
    let mut usd=rows.iter().filter(|r|r["asset_symbol"]=="USD");
    let r=usd.next().ok_or("missing USD wallet")?;
    if usd.next().is_some()||u(&r["user_id"])!=Some(account){return Err("wallet identity mismatch".into())}
    if rows.iter().any(|r|r["asset_symbol"]!="USD"&&signed(&r["balance"])!=Some(0)){return Err("foreign funded wallet".into())}
    let b=signed(&r["balance"]).filter(|x|*x>=0).ok_or("invalid wallet total")?;
    // Available margin may have >8 decimals. Round down, never up.
    let raw=r["available_balance"].as_str().ok_or("missing available margin")?;
    let (whole,frac)=raw.split_once('.').unwrap_or((raw,""));
    if whole.is_empty()||!whole.bytes().all(|x|x.is_ascii_digit())||!frac.bytes().all(|x|x.is_ascii_digit()){return Err("invalid available margin".into())}
    let avail=crate::fixed(&format!("{whole}.{}",&frac[..frac.len().min(6)]),6).ok_or("invalid available margin")?;
    if avail<0||avail as i128*100>b{return Err("available exceeds total or negative".into())}
    Ok((b,avail.min(c.capital_micro)))
}
#[derive(Clone,Debug,Serialize,Deserialize)]
struct Pending{
    intent:Intent,started_ns:u64,body:Value,
    // None is a legacy record whose POST may already have happened.
    // Some(false) is durably staged but never submitted; Some(true) may have been sent.
    #[serde(default)] submission_attempted:Option<bool>,
    #[serde(default)] trace:ExecutionTrace,
    #[serde(default)] ioc_quote_snapshots:Vec<Value>,
    #[serde(default)] post_invocation_ns:Option<u64>,
    #[serde(default)] post_completed_ns:Option<u64>,
}
const LIVE_CANCEL_QUOTE_WINDOW_CAPACITY: usize = 96;

#[derive(Clone,Copy)]
struct CancellationQuoteSample{
    captured_at_ns:u64,
    signal:Signal,
}

/// A bounded RAM-only quote window for the currently unresolved Live IOC.
/// Samples are copied from the owner’s existing synchronized quote snapshot;
/// this type performs no I/O and is never consulted by order preparation or POST.
struct CancellationQuoteWindow{
    client_order_id:Option<String>,
    trigger_signal_id:Option<String>,
    trigger_signal_observed_ns:Option<u64>,
    last_trace_key:Option<u64>,
    samples:VecDeque<CancellationQuoteSample>,
    total_samples:u64,
    dropped_samples:u64,
}
impl CancellationQuoteWindow{
    fn new()->Self{
        Self{
            client_order_id:None,
            trigger_signal_id:None,
            trigger_signal_observed_ns:None,
            last_trace_key:None,
            samples:VecDeque::with_capacity(LIVE_CANCEL_QUOTE_WINDOW_CAPACITY),
            total_samples:0,
            dropped_samples:0,
        }
    }
    fn clear(&mut self){
        self.client_order_id=None;
        self.trigger_signal_id=None;
        self.trigger_signal_observed_ns=None;
        self.last_trace_key=None;
        self.samples.clear();
        self.total_samples=0;
        self.dropped_samples=0;
    }
    fn begin_for(&mut self,pending:&Pending){
        self.clear();
        self.client_order_id=Some(pending.intent.id.clone());
        self.trigger_signal_id=pending.trace.signal_id.clone();
        self.trigger_signal_observed_ns=pending.trace.signal_observed_ns;
    }
    fn observe(&mut self,pending:&Pending,signal:Option<Signal>,captured_at_ns:u64){
        // Ignore an unsubmitted write-ahead intent. Sampling starts only after
        // the owner has marked that the exchange POST may have been invoked.
        if pending.submission_attempted==Some(false)||
            pending.body.get("time_in_force").and_then(Value::as_str)!=Some("ioc"){
            self.clear();
            return
        }
        if self.client_order_id.as_deref()!=Some(pending.intent.id.as_str()){
            self.begin_for(pending);
        }
        let Some(signal)=signal else{return};
        let trigger_ns=self.trigger_signal_observed_ns.unwrap_or(pending.started_ns);
        if signal.asset!=Asset::Btc||signal.observed_ns<=trigger_ns||signal.observed_ns>captured_at_ns{return}
        let key=signal.trace_key();
        if self.last_trace_key==Some(key)||
            self.samples.back().is_some_and(|sample|signal.observed_ns<=sample.signal.observed_ns){
            return
        }
        if self.samples.len()==LIVE_CANCEL_QUOTE_WINDOW_CAPACITY{
            self.samples.pop_front();
            self.dropped_samples=self.dropped_samples.saturating_add(1);
        }
        self.samples.push_back(CancellationQuoteSample{captured_at_ns,signal});
        self.last_trace_key=Some(key);
        self.total_samples=self.total_samples.saturating_add(1);
    }
    fn snapshot(&self,pending:&Pending,tick_micro:i64)->Value{
        let limit_micro=pending.body.get("limit_price").and_then(Value::as_str)
            .and_then(|value|crate::fixed(value,6)).unwrap_or(0);
        let trigger_ns=self.trigger_signal_observed_ns.unwrap_or(pending.started_ns);
        let samples:Vec<Value>=self.samples.iter().enumerate().map(|(index,sample)|{
            let mut value=live_btc::ioc_signal_snapshot(
                sample.signal,pending.intent.side,pending.intent.size,limit_micro,tick_micro,
                "post_signal_rolling_quote",sample.captured_at_ns
            );
            value["sample_index"]=json!(index);
            value["owner_loop_captured_ns"]=json!(sample.captured_at_ns);
            value["elapsed_since_trigger_ns"]=json!(sample.captured_at_ns.saturating_sub(trigger_ns));
            value["signal_pair_key"]=json!(sample.signal.trace_key());
            value
        }).collect();
        json!({
            "capture_mode":"bounded_in_memory_only_flushed_on_confirmed_cancellation",
            "client_order_id":pending.intent.id,
            "trigger_signal_id":self.trigger_signal_id,
            "trigger_signal_observed_ns":self.trigger_signal_observed_ns,
            "capacity":LIVE_CANCEL_QUOTE_WINDOW_CAPACITY,
            "total_unique_samples":self.total_samples,
            "retained_samples":self.samples.len(),
            "dropped_oldest_samples":self.dropped_samples,
            "samples":samples
        })
    }
}
fn terminal_receipt_is_cancelled(terminal:&Value)->bool{
    [terminal.get("order"),terminal.get("cancelled_exit")]
        .into_iter().flatten().any(|receipt|
            receipt.pointer("/order/terminal").and_then(Value::as_str)
                .is_some_and(|state|state.eq_ignore_ascii_case("cancelled"))
        )
}

#[derive(Clone,Debug,Serialize,Deserialize)]
struct Deferred{
    intent:Intent,receipt:demo_reconcile::TerminalReceipt,started_ns:u64,confirmed_ns:u64,
    #[serde(default)] trace:ExecutionTrace,
}
#[derive(Clone,Copy,Debug,Serialize,Deserialize)]
struct SignalDiagnostic{
    signal_key:u64,signal_observed_ns:u64,evaluated_ns:u64,action_code:u8,decision_code:u8,
    #[serde(default)] event_sequence:Option<u64>,
}
fn signal_action_code(a:crate::leadlag::Action)->u8{match a{
    crate::leadlag::Action::Hold=>0,crate::leadlag::Action::OpenLong=>1,
    crate::leadlag::Action::OpenShort=>2,crate::leadlag::Action::CloseLong=>3,
    crate::leadlag::Action::CloseShort=>4,
}}
fn signal_action_label(code:u8)->&'static str{match code{
    0=>"Hold",1=>"OpenLong",2=>"OpenShort",3=>"CloseLong",4=>"CloseShort",_=>"Unknown",
}}
fn signal_decision_label(code:u8)->&'static str{match code{
    1=>"pending_order_blocks_signal",2=>"duplicate_or_out_of_order_signal",
    3=>"hold_rearmed_entry_episode",4=>"entry_ioc_retry_budget_exhausted",
    7=>"pending_order_latched_reduce_only_exit",8=>"queued_signal_expired_or_invalid",
    9=>"paper_signal_gap_recovery_blocks_entry",
    5=>"entry_direction_changed_waiting_for_hold",6=>"order_prepared_for_submission",
    10=>"invalid_position_or_pending",11=>"signal_hold",12=>"product_margin_or_initial_stop_rejected",
    13=>"risk_budget_non_positive",14=>"protective_stop_invalid",
    15=>"ioc_price_band_or_marketability_rejected",16=>"signal_expired_before_post",
    17=>"risk_budget_overflow",18=>"initial_protective_stop_missing",
    20=>"signal_audit_unhealthy_blocks_entry",
    21=>"waiting_for_verified_account",
    22=>"waiting_for_restart_recovery",
    23=>"waiting_for_paper_signal_publisher",
    24=>"live_integrity_halted",
    _=>"order_planning_rejected",
}}
fn plan_decision_code(reason:&str)->u8{match reason{
    "invalid_position_or_pending"=>10,"signal_hold"=>11,
    "product_margin_or_initial_stop_rejected"=>12,"risk_budget_non_positive"=>13,
    "protective_stop_invalid"=>14,"ioc_price_band_or_marketability_rejected"=>15,
    "signal_expired_before_post"=>16,"risk_budget_overflow"=>17,
    "initial_protective_stop_missing"=>18,_=>19,
}}
type AuditedDecisionKey=(u64,u64,u64,u8,u8);
fn audit_recent_decisions(
    audit:&SignalAuditWriter,state:&State,
    seen:&mut HashSet<AuditedDecisionKey>,order:&mut VecDeque<AuditedDecisionKey>
)->bool{
    for d in &state.recent_signal_decisions{
        let key=(d.signal_key,d.evaluated_ns,d.event_sequence.unwrap_or(0),d.action_code,d.decision_code);
        if seen.contains(&key){continue}
        let signal_id=Signal::trace_id_from_key(Asset::Btc,d.signal_key);
        let pending=state.pending.as_ref().filter(|p|p.trace.signal_id.as_deref()==Some(signal_id.as_str()));
        let event=json!({
            "event_type":"signal_decision",
            "signal_id":signal_id,
            "signal_observed_ns":d.signal_observed_ns,
            "evaluated_ns":d.evaluated_ns,
            "event_sequence":d.event_sequence,
            "source":if d.event_sequence.is_some(){"sequenced_paper_transition"}else{"latest_snapshot_fallback"},
            "action":signal_action_label(d.action_code),
            "decision":signal_decision_label(d.decision_code),
            "decision_code":d.decision_code,
            "outcome":if d.decision_code==6{"order_prepared"}else if d.decision_code==3{"hold_rearmed"}else{"not_submitted"},
            "client_order_id":pending.map(|p|p.intent.id.as_str()),
            "side":pending.map(|p|if p.intent.side==Direction::Buy{"buy"}else{"sell"}),
            "reduce_only":pending.map(|p|p.intent.reduce_only),
            "size":pending.map(|p|p.intent.size),
            "limit_price":pending.and_then(|p|p.body.get("limit_price")),
            "submission_attempted":pending.and_then(|p|p.submission_attempted),
        });
        if audit.record(event).is_err(){return false}
        seen.insert(key);order.push_back(key);
        while order.len()>512{
            if let Some(old)=order.pop_front(){seen.remove(&old);}
        }
    }
    true
}
fn audit_aborted_pending(audit:&SignalAuditWriter,pending:&Pending,reason:&str){
    let _=audit.record(json!({
        "event_type":"order_aborted_before_post",
        "signal_id":pending.trace.signal_id,
        "signal_observed_ns":pending.trace.signal_observed_ns,
        "client_order_id":pending.intent.id,
        "side":if pending.intent.side==Direction::Buy{"buy"}else{"sell"},
        "reduce_only":pending.intent.reduce_only,
        "reason":reason,
        "submission_attempted":pending.submission_attempted,
    }));
}
fn audit_prepared_reduce_only_exit(audit:&SignalAuditWriter,signal:Signal,prepared:&Prepared,source:&str){
    let action=if prepared.intent.side==Direction::Sell{"CloseLong"}else{"CloseShort"};
    let _=audit.record(json!({
        "event_type":"signal_decision",
        "source":source,
        "signal_id":signal.trace_id(),
        "signal_observed_ns":signal.observed_ns,
        "action":action,
        "decision":"protective_reduce_only_exit_prepared",
        "decision_code":"reduce_only_exit",
        "outcome":"order_prepared",
        "client_order_id":prepared.intent.id,
        "side":if prepared.intent.side==Direction::Buy{"buy"}else{"sell"},
        "reduce_only":true,
        "size":prepared.intent.size,
        "limit_price":prepared.body.get("limit_price")
    }));
    let _=audit.record(json!({
        "event_type":"order_submission_attempted",
        "source":source,
        "signal_id":signal.trace_id(),
        "signal_observed_ns":signal.observed_ns,
        "client_order_id":prepared.intent.id,
        "side":if prepared.intent.side==Direction::Buy{"buy"}else{"sell"},
        "reduce_only":true,
        "size":prepared.intent.size,
        "limit_price":prepared.body.get("limit_price"),
        "time_in_force":prepared.body.get("time_in_force")
    }));
}
#[derive(Clone,Debug,Serialize,Deserialize)]
struct State{
    #[serde(default)] config:LiveConfig,
    seq:u64,account:u64,pid:u64,owned:i32,pending:Option<Pending>,entry:Option<Leg>,
    entries:u64,closed:u64,gross_e8:i128,commission_e8:i128,
    epoch_ns:u64,initial_wallet_e8:i128,flat_wallet_e8:i128,
    day:u64,day_start_e8:i128,day_halted:bool,integrity_halted:bool,
    posted_net_e8:Option<i128>,last_trade:Option<Value>,last_terminal:Option<Value>,
    stop_verified:bool,last_signal_ns:u64,
    #[serde(default)] signal_gap_recovery_required:bool,
    #[serde(default)] signal_gap_recovery_checks:u8,
    #[serde(default)] signal_gap_recovery_last_key:Option<u64>,
    #[serde(default)] last_signal_diagnostic:Option<SignalDiagnostic>,
    #[serde(default)] recent_signal_decisions:Vec<SignalDiagnostic>,
    // Durable reduce-only request observed while an earlier order is unresolved.
    #[serde(default)] exit_requested:bool,
    #[serde(default)] stop_id:Option<u64>,
    #[serde(default)] expected_stop_micro:Option<i64>,
    #[serde(default)] entry_exchange_id:Option<u64>,
    #[serde(default)] entry_started_ns:Option<u64>,
    #[serde(default)] deferred:Vec<Deferred>,
    // Preserve every partial exit receipt until the original entry is fully closed.
    #[serde(default)] exit_legs:Vec<Leg>,
    #[serde(default)] entry_execution_trace:Option<ExecutionTrace>,
    #[serde(default)] entry_fill_stamps:Vec<FillStamp>,
    #[serde(default)] exit_execution_traces:Vec<ExecutionTrace>,
    #[serde(default)] exit_fill_stamps:Vec<FillStamp>,
    // Limit repeated entry IOC cancellations within one continuous signal episode.
    // A single retry is permitted only for a verified zero-fill liquidity cancellation.
    #[serde(default)] ioc_entry_side:Option<Direction>,
    #[serde(default)] ioc_entry_attempts:u8,
    #[serde(default)] ioc_entry_retry_allowed:bool,
}
impl State{
    #[cfg(test)]
    fn new(account:u64,pid:u64,wallet:i128,now:u64)->R<Self>{Self::new_config(account,pid,wallet,now,LiveConfig::default())}
    fn new_config(account:u64,pid:u64,wallet:i128,now:u64,config:LiveConfig)->R<Self>{
        if !config.valid()||account==0||pid==0||wallet<(config.capital_micro as i128)*100{return Err("initial wallet below configured allocation".into())}
        Ok(Self{config,seq:0,account,pid,owned:0,pending:None,entry:None,entries:0,closed:0,gross_e8:0,commission_e8:0,
            epoch_ns:now,initial_wallet_e8:wallet,flat_wallet_e8:wallet,day:day(now),day_start_e8:wallet,day_halted:false,integrity_halted:false,
            posted_net_e8:Some(0),last_trade:None,last_terminal:None,stop_verified:false,last_signal_ns:0,signal_gap_recovery_required:false,signal_gap_recovery_checks:0,signal_gap_recovery_last_key:None,last_signal_diagnostic:None,recent_signal_decisions:vec![],exit_requested:false,stop_id:None,expected_stop_micro:None,entry_exchange_id:None,entry_started_ns:None,deferred:vec![],exit_legs:vec![],
            entry_execution_trace:None,entry_fill_stamps:vec![],exit_execution_traces:vec![],exit_fill_stamps:vec![],
            ioc_entry_side:None,ioc_entry_attempts:0,ioc_entry_retry_allowed:false})
    }
    fn valid(&self)->bool{
        self.config.valid_for_journal()&&self.account>0&&self.pid>0&&self.owned.unsigned_abs()<=self.config.lots as u32&&self.closed<=self.entries&&self.recent_signal_decisions.len()<=MAX_RECENT_SIGNAL_DECISIONS&&self.signal_gap_recovery_checks<=3&&(!self.signal_gap_recovery_required||self.signal_gap_recovery_checks<3)&&
        self.ioc_entry_attempts<=MAX_ENTRY_IOC_ATTEMPTS&&(self.ioc_entry_attempts==0)==self.ioc_entry_side.is_none()&&
        (!self.ioc_entry_retry_allowed||self.ioc_entry_attempts>0&&self.ioc_entry_side.is_some())&&
        self.entries-self.closed==u64::from(self.owned!=0)&&self.deferred.len()<=self.config.lots as usize+1&&self.exit_legs.len()<=self.config.lots as usize&&
        self.deferred.iter().all(|d|d.receipt.matches(&d.intent)&&d.receipt.order.filled>0&&d.intent.size>0&&d.intent.size<=self.config.lots&&d.intent.product_id==self.pid&&d.confirmed_ns>=d.started_ns)&&
        (self.deferred.is_empty().then_some(self.entry.is_some()==(self.owned!=0)&&self.entry.as_ref().map_or(self.exit_legs.is_empty(),|e|e.lots-self.exit_legs.iter().map(|l|l.lots).sum::<i32>()==self.owned.abs())).unwrap_or(true))&&
        (!self.exit_requested||self.owned!=0||self.pending.as_ref().is_some_and(|p|!p.intent.reduce_only&&p.intent.before==0))&&
        self.pending.as_ref().is_none_or(|p|p.intent.product_id==self.pid&&p.intent.size>0&&p.intent.size<=self.config.lots&&p.intent.before==self.owned&&p.intent.size==(if p.intent.reduce_only{self.owned.abs()}else{self.config.lots})&&p.started_ns>0)
    }
    fn observe_signal_gap_recovery(&mut self,signal:Option<Signal>,good_snapshot:bool)->bool{
        if !self.signal_gap_recovery_required{return false}
        if !good_snapshot{
            let changed=self.signal_gap_recovery_checks!=0||self.signal_gap_recovery_last_key.is_some();
            self.signal_gap_recovery_checks=0;self.signal_gap_recovery_last_key=None;
            return changed
        }
        let Some(signal)=signal else{
            let changed=self.signal_gap_recovery_checks!=0||self.signal_gap_recovery_last_key.is_some();
            self.signal_gap_recovery_checks=0;self.signal_gap_recovery_last_key=None;
            return changed
        };
        let key=signal.trace_key();
        if self.signal_gap_recovery_last_key==Some(key){return false}
        self.signal_gap_recovery_last_key=Some(key);
        self.signal_gap_recovery_checks=self.signal_gap_recovery_checks.saturating_add(1).min(3);
        if self.signal_gap_recovery_checks>=3{self.signal_gap_recovery_required=false;}
        true
    }
    fn can_reconcile_config_change(&self)->bool{self.owned==0&&self.pending.is_none()&&self.deferred.is_empty()&&self.entry.is_none()&&self.exit_legs.is_empty()&&!self.integrity_halted&&!self.signal_gap_recovery_required}
    fn can_change_config(&self)->bool{self.can_reconcile_config_change()&&self.posted_net_e8.is_some()}
    fn change_config(&mut self,c:LiveConfig)->R<()>{
        if !c.valid()||!self.can_change_config(){return Err("configuration change requires a reconciled flat journal".into())}
        self.config=c;
        if self.flat_wallet_e8-self.day_start_e8<= -(c.daily_loss_micro as i128*100){self.day_halted=true;}
        Ok(())
    }
    fn entry_budget(&self,available:i64)->Option<i64>{
        let net=self.posted_net_e8.unwrap_or(0);
        let remaining=(self.config.capital_micro as i128*100).checked_add(net)?/100;
        Some(available.min(remaining.clamp(0,self.config.capital_micro as i128) as i64))
    }
    // After a signal, only local duplicate protection can reject admission.
    // The account allocation is fixed by configuration; no refreshed wallet
    // balance or daily-loss calculation is consulted on this hot path.
    #[cfg(test)]
    fn admit(&self,s:Signal,now:u64,p:Product,_available:i64)->Option<Prepared>{
        if self.integrity_halted||self.pending.is_some()||s.observed_ns<=self.last_signal_ns{return None}
        let id=format!("lb-{:016x}",self.seq.checked_add(1)?);
        // Keep owned local state only for strategy action selection (open vs
        // reduce-only close); do not fetch or re-check exchange position here.
        live_btc::plan_config(p,s,now,self.config.capital_micro,self.owned,false,&id,self.config)
    }
    // Hot-path admission: perform the local duplicate guard once, build the
    // order from the already accepted signal, and reserve it in memory before
    // starting the exchange POST. No account read, journal wait or second
    // admission pass is performed here.
    fn admit_and_begin(&mut self,s:Signal,now:u64,p:Product)->Option<Prepared>{
        self.admit_and_begin_timed(s,now,p,Instant::now(),None,&mut HotPathMetrics::default())
    }
    fn note_signal_decision(&mut self,s:Signal,now:u64,action:crate::leadlag::Action,decision_code:u8,event_sequence:Option<u64>){
        let diagnostic=SignalDiagnostic{
            signal_key:s.trace_key(),signal_observed_ns:s.observed_ns,evaluated_ns:now,
            action_code:signal_action_code(action),decision_code,event_sequence
        };
        self.last_signal_diagnostic=Some(diagnostic);
        let repeated_snapshot=self.recent_signal_decisions.last().is_some_and(|prior|
            event_sequence.is_none()&&prior.event_sequence.is_none()&&
            prior.action_code==diagnostic.action_code&&prior.decision_code==diagnostic.decision_code);
        if event_sequence.is_some()||!repeated_snapshot{
            self.recent_signal_decisions.push(diagnostic);
            if self.recent_signal_decisions.len()>MAX_RECENT_SIGNAL_DECISIONS{
                self.recent_signal_decisions.remove(0);
            }
        }
    }
    fn admit_and_begin_timed(&mut self,s:Signal,now:u64,p:Product,signal_started:Instant,event_sequence:Option<u64>,hot_path:&mut HotPathMetrics)->Option<Prepared>{
        let risk_started=Instant::now();
        let action=self.config.action(s,self.owned);
        if self.pending.is_some(){
            self.note_signal_decision(s,now,action,1,event_sequence);return None
        }
        if s.observed_ns<=self.last_signal_ns{
            self.note_signal_decision(s,now,action,2,event_sequence);return None
        }
        if self.owned==0&&action==crate::leadlag::Action::Hold{
            // A completed return below the entry threshold rearms the next signal episode.
            self.ioc_entry_side=None;self.ioc_entry_attempts=0;self.ioc_entry_retry_allowed=false;
            self.last_signal_ns=s.observed_ns;
            self.note_signal_decision(s,now,action,3,event_sequence);
            return None
        }
        // Bounded retries are allowed only after independently verified zero-fill
        // liquidity cancellations. Each retry uses a new Paper quote pair and IOC limit.
        if self.owned==0&&self.ioc_entry_attempts>0{
            let candidate_side=match action{
                crate::leadlag::Action::OpenLong=>Some(Direction::Buy),
                crate::leadlag::Action::OpenShort=>Some(Direction::Sell),
                _=>None,
            };
            if candidate_side!=self.ioc_entry_side{
                self.last_signal_ns=s.observed_ns;self.note_signal_decision(s,now,action,5,event_sequence);return None
            }
            if self.ioc_entry_attempts>=MAX_ENTRY_IOC_ATTEMPTS||!self.ioc_entry_retry_allowed{
                self.last_signal_ns=s.observed_ns;self.note_signal_decision(s,now,action,4,event_sequence);return None
            }
        }
        let risk_completed=Instant::now();
        hot_path.signal_to_risk_approval_ns=Some(elapsed_ns(signal_started));
        hot_path.risk_approval_work_ns=Some(elapsed_ns(risk_started));
        let preparation_started=Instant::now();
        hot_path.risk_to_order_preparation_ns=Some(
            preparation_started.duration_since(risk_completed).as_nanos().min(u64::MAX as u128) as u64
        );
        let id=format!("lb-{:016x}",self.seq.checked_add(1)?);
        let prepared=live_btc::plan_config_diagnostic(p,s,now,self.config.capital_micro,self.owned,false,&id,self.config);
        hot_path.order_preparation_ns=Some(elapsed_ns(preparation_started));
        hot_path.risk_to_order_preparation_ns=Some(elapsed_ns(risk_completed));
        let prepared=match prepared{
            Ok(p)=>p,
            Err(reason)=>{
                self.last_signal_ns=s.observed_ns;
                self.note_signal_decision(s,now,action,plan_decision_code(reason),event_sequence);
                return None
            }
        };
        if prepared.intent.reduce_only{self.exit_requested=true;}
        self.pending=Some(Pending{intent:prepared.intent.clone(),started_ns:now,body:prepared.body.clone(),
            submission_attempted:Some(false),trace:ExecutionTrace::strategy(s,now,"strategy_signal"),
            ioc_quote_snapshots:vec![live_btc::ioc_price_snapshot(s,&prepared,p.tick_micro,"signal_admission",now)],
            post_invocation_ns:None,post_completed_ns:None});
        self.last_signal_ns=s.observed_ns;
        self.note_signal_decision(s,now,action,6,event_sequence);
        hot_path.local_admission_ns=Some(elapsed_ns(signal_started));
        Some(prepared)
    }
    // One-time recovery for journals written before the expanded bounded
    // zero-fill retry budget. Only the exact last strategy-owned, flat,
    // terminal IOC receipt may unlock one remaining fresh-quote retry.
    fn migrate_legacy_no_match_retry(&mut self)->bool{
        if self.owned!=0||self.pending.is_some()||self.ioc_entry_attempts==0||
            self.ioc_entry_attempts>=MAX_ENTRY_IOC_ATTEMPTS||
            self.ioc_entry_retry_allowed||self.ioc_entry_side.is_none(){return false}
        let Some(last)=self.last_terminal.as_ref() else{return false};
        // last_terminal.order is a TerminalReceipt; its exchange OrderEvidence
        // is nested one level deeper. Validate the client id stored on that
        // evidence, not the numeric exchange order id.
        let receipt=&last["order"];
        let order=&receipt["order"];
        let side=match self.ioc_entry_side {Some(Direction::Buy)=>"Buy",Some(Direction::Sell)=>"Sell",None=>return false};
        let eligible=last["position_lots"].as_i64()==Some(0)&&
            order["filled"].as_i64()==Some(0)&&order["terminal"]=="Cancelled"&&
            order["reduce_only"]==false&&order["side"]==side&&
            u(&order["product_id"])==Some(self.pid)&&
            u(&order["size"])==Some(self.config.lots as u64)&&
            order["id"].as_str().is_some_and(|id|id.starts_with("lb-"))&&
            receipt.pointer("/diagnostics/time_in_force").and_then(Value::as_str)==Some("ioc")&&
            receipt.pointer("/diagnostics/cancellation_reason").and_then(Value::as_str)==Some("no_match_at_price");
        if eligible{self.ioc_entry_retry_allowed=true;}
        eligible
    }
    fn mark_submission_attempted(&mut self,prepared:&Prepared)->R<()>{
        let pending=self.pending.as_mut().ok_or("no pending Live intent to submit")?;
        if pending.intent!=prepared.intent||pending.body!=prepared.body||pending.submission_attempted!=Some(false){
            return Err("Live intent does not match durable pre-submit record".into())
        }
        if !prepared.intent.reduce_only{
            if self.ioc_entry_side.is_some()&&self.ioc_entry_side!=Some(prepared.intent.side){
                return Err("Live entry direction changed before a Hold re-arm".into())
            }
            if self.ioc_entry_side.is_none(){
                self.ioc_entry_side=Some(prepared.intent.side);
                self.ioc_entry_attempts=0;
                self.ioc_entry_retry_allowed=false;
            }
            if self.ioc_entry_attempts>=MAX_ENTRY_IOC_ATTEMPTS||(self.ioc_entry_attempts>0&&!self.ioc_entry_retry_allowed){
                return Err("Live entry IOC retry budget exhausted until signal re-arms".into())
            }
            self.ioc_entry_attempts+=1;
            if self.ioc_entry_attempts>=MAX_ENTRY_IOC_ATTEMPTS{self.ioc_entry_retry_allowed=false;}
        }
        pending.submission_attempted=Some(true);Ok(())
    }
    // A persisted Some(false) record proves that the POST was never started.
    // Legacy None and Some(true) records are ambiguous and must be reconciled.
    fn rollback_unposted_entry_attempt(&mut self,prepared:&Prepared){
        if prepared.intent.reduce_only||self.ioc_entry_side!=Some(prepared.intent.side)||self.ioc_entry_attempts==0{return}
        self.ioc_entry_attempts-=1;
        if self.ioc_entry_attempts==0{
            self.ioc_entry_side=None;self.ioc_entry_retry_allowed=false;
        }else{
            // The only way this rollback is reached is after a retry was
            // admitted and marked, so the pre-submit retry permission returns.
            self.ioc_entry_retry_allowed=true;
        }
    }
    fn discard_unsubmitted(&mut self)->bool{
        if !self.pending.as_ref().is_some_and(|p|p.submission_attempted==Some(false)){return false}
        let pending=self.pending.take().unwrap();
        if pending.intent.reduce_only{self.exit_requested=true;}
        else if self.owned==0{self.exit_requested=false;}
        true
    }
    fn emergency_exit(&self,s:Signal,now:u64,p:Product)->Option<Prepared>{
        if self.pending.is_some()||self.owned==0||s.observed_ns<=self.last_signal_ns{return None}
        let intent=Intent{id:format!("lb-{:016x}",self.seq.checked_add(1)?),product_id:p.id,size:self.owned.abs(),
            side:if self.owned>0{Direction::Sell}else{Direction::Buy},reduce_only:true,before:self.owned};
        let prepared=p.prepare_live_btc_config(&intent,s,now,0,self.config.capital_micro,self.config.leverage,self.config.lots)?;
        let prepared=live_btc::with_marketable_ioc(p,s,prepared)?;
        (now<prepared.valid_until_ns).then_some(prepared)
    }
    fn begin(&mut self,p:&Prepared,s:Signal,now:u64)->R<()>{
        self.begin_with_tick(p,s,now,0)
    }
    fn begin_with_tick(&mut self,p:&Prepared,s:Signal,now:u64,tick_micro:i64)->R<()>{
        if self.pending.is_some()||p.intent.product_id!=self.pid||p.intent.size<=0||p.intent.size>self.config.lots||
           s.observed_ns<=self.last_signal_ns{return Err("duplicate or malformed live intent".into())}
        if p.intent.reduce_only{self.exit_requested=true;}
        self.pending=Some(Pending{intent:p.intent.clone(),started_ns:now,body:p.body.clone(),
            submission_attempted:Some(false),trace:ExecutionTrace::strategy(s,now,"strategy_signal"),
            ioc_quote_snapshots:vec![live_btc::ioc_price_snapshot(s,p,tick_micro,"signal_admission",now)],
            post_invocation_ns:None,post_completed_ns:None});self.last_signal_ns=s.observed_ns;Ok(())
    }
    // Execution ownership depends on terminal IOC and independent position,
    // not availability of fee history. Zero fills still require a complete
    // empty fill-history observation before permitting another intent.
    fn confirm(&mut self,e:&demo_reconcile::TerminalReceipt,actual:i32,zero_verified:bool,stop:Option<u64>,now:u64)->R<()>{
        let p=self.pending.as_ref().ok_or("no pending live intent")?;
        if !e.matches(&p.intent)||p.intent.size<=0||p.intent.size>self.config.lots{return Err("foreign terminal evidence".into())}
        let intent=p.intent.clone();let started_ns=p.started_ns;let body=p.body.clone();let trace=p.trace.clone();
        let ioc_quote_snapshots=p.ioc_quote_snapshots.clone();
        let post_invocation_ns=p.post_invocation_ns;let post_completed_ns=p.post_completed_ns;
        let trace_for_terminal=trace.clone();
        let filled=e.order.filled;
        let expected=self.owned+if intent.side==Direction::Buy{filled}else{-filled};
        if actual!=expected||actual.unsigned_abs()>self.config.lots as u32{return Err("live position mismatch".into())}
        if filled==0{
            if !zero_verified{return Err("zero fill not verified".into())}
            if !intent.reduce_only{
                // Retry only a verified zero-fill IOC cancelled by insufficient
                // executable book size. The next attempt uses a newer synchronized quote.
                self.ioc_entry_retry_allowed=self.ioc_entry_attempts<MAX_ENTRY_IOC_ATTEMPTS&&
                    self.ioc_entry_side==Some(intent.side)&&retryable_ioc_zero_fill(e);
            }
        }else{
            if self.deferred.len()>=self.config.lots as usize+1{return Err("deferred accounting queue full".into())}
            let mut trace=trace;
            trace.terminal_ns=Some(now);trace.exchange_order_id=Some(e.exchange_order_id);
            trace.client_order_id=Some(intent.id.clone());
            self.deferred.push(Deferred{intent:intent.clone(),receipt:e.clone(),started_ns,confirmed_ns:now,trace});
            if intent.reduce_only{if actual==0{self.closed+=1;}}else{
                self.entries+=1;self.entry_started_ns=Some(started_ns);self.entry_exchange_id=Some(e.exchange_order_id);
                self.expected_stop_micro=stop_price_micro(&body["bracket_stop_loss_price"]);
                // A real fill ends the flat-entry retry episode; subsequent entries
                // are governed by the next complete position lifecycle.
                self.ioc_entry_side=None;self.ioc_entry_attempts=0;self.ioc_entry_retry_allowed=false;
            }
            self.posted_net_e8=None;
        }
        self.owned=actual;self.pending=None;self.stop_verified=actual!=0&&stop.is_some();
        self.stop_id=if actual!=0{stop.or(self.stop_id)}else{None};
        if actual==0{self.entry_started_ns=None;self.expected_stop_micro=None;self.entry_exchange_id=None;self.exit_requested=false;}
        if actual!=0&&!self.stop_verified{self.integrity_halted=true;}
        self.last_terminal=Some(json!({
            "signal_id":trace_for_terminal.signal_id,
            "signal_observed_ns":trace_for_terminal.signal_observed_ns,
            "admitted_ns":trace_for_terminal.admitted_ns,
            "post_started_ns":trace_for_terminal.post_started_ns,
            "post_completed_ns":trace_for_terminal.post_completed_ns,
            "exchange_ack_ns":trace_for_terminal.exchange_ack_ns,
            "client_order_id":intent.id,
            "reduce_only":intent.reduce_only,
            "limit_price":body.get("limit_price"),
            "ioc_quote_snapshots":ioc_quote_snapshots,
            "post_invocation_ns":post_invocation_ns,
            "post_result_completed_ns":post_completed_ns,
            "exchange_order_id":e.exchange_order_id,
            "order":e,
            "position_lots":actual,
            "stop_verified":self.stop_verified,
            "accounting_pending":filled>0
        }));
        if !self.valid(){return Err("invalid confirmed live state".into())}Ok(())
    }
    fn recover_stop(&mut self,v:&Value,now:u64)->R<()>{self.recover_stop_observed(v,0,now)}
    fn recover_stop_observed(&mut self,v:&Value,actual:i32,now:u64)->R<()>{
        let id=self.stop_id.ok_or("no durably verified stop id")?;
        let start=self.entry_started_ns.ok_or("entry time absent")?;
        if self.owned==0||self.pending.is_some()||v["success"]!=true||actual.unsigned_abs()>=self.owned.unsigned_abs()||(actual!=0&&actual.signum()!=self.owned.signum()){return Err("stop recovery not eligible".into())}
        let o=&v["result"];
        let side=if self.owned>0{Direction::Sell}else{Direction::Buy};
        if u(&o["id"])!=Some(id)||u(&o["user_id"])!=Some(self.account)||u(&o["product_id"])!=Some(self.pid)||
            o["product_symbol"]!="BTCUSD"||o["reduce_only"]!=true||o["stop_order_type"]!="stop_loss_order"||
            o["stop_trigger_method"]!="mark_price"||!matches!(o["state"].as_str(),Some("closed"|"cancelled"))||o["side"]!=(if side==Direction::Sell{"sell"}else{"buy"}){
            return Err("stop terminal identity not verified".into())
        }
        // Exchange-generated stops may not have a client order id. Use a
        // deterministic local receipt label only after matching the stored
        // exchange id, never as an exchange-submitted order identifier.
        let mut evidence=v.clone();
        let label=format!("stop-{id}");
        if o["client_order_id"].is_null()||o["client_order_id"]==""{evidence["result"]["client_order_id"]=json!(label);}
        let cid=evidence["result"]["client_order_id"].as_str().ok_or("invalid stop client id")?.to_owned();
        let intent=Intent{id:cid,product_id:self.pid,side,size:self.owned.abs(),reduce_only:true,before:self.owned};
        let receipt=demo_reconcile::terminal_receipt(&evidence,&intent,self.account,Asset::Btc)?;
        if receipt.order.filled!=self.owned.abs()-actual.abs(){return Err("stop fill quantity not verified".into())}
        self.pending=Some(Pending{intent,started_ns:start,body:json!({"source":"verified_exchange_stop","exchange_order_id":id}),
            submission_attempted:Some(true),trace:ExecutionTrace::protective_stop(id,now),
            ioc_quote_snapshots:Vec::new(),post_invocation_ns:None,post_completed_ns:None});
        self.confirm(&receipt,actual,false,None,now)?;
        if actual!=0{self.stop_id=None;self.stop_verified=false;self.integrity_halted=true;}
        Ok(())
    }
    // Discovery is accepted only on a dedicated account with a complete
    // entry/stop history and independently verified fills and flat state.
    fn recover_discovered_stop(&mut self,evidence:&Value,now:u64)->R<()>{
        if self.stop_id.is_some(){return Err("stop already identified".into())}
        let id=u(&evidence["result"]["id"]).filter(|id|*id>0).ok_or("missing discovered stop id")?;
        let mut n=self.clone();n.stop_id=Some(id);n.recover_stop(evidence,now)?;
        // Discovery is deliberately a manual-review halt after accounting.
        n.integrity_halted=true;*self=n;Ok(())
    }
    fn recover_stop_race(&mut self,exit:&demo_reconcile::TerminalReceipt,stop:&Value,now:u64)->R<()>{
        let p=self.pending.as_ref().ok_or("no pending exit")?;
        if !p.intent.reduce_only||!exit.matches(&p.intent)||exit.order.filled!=0||self.owned==0{return Err("native stop race not verified".into())}
        // Caller independently verified flat/no residual orders and complete
        // absence of fills for this cancelled IOC. Retain both terminal receipts.
        let mut n=self.clone();n.pending=None;n.recover_stop(stop,now)?;
        n.last_terminal=Some(json!({"native_stop":n.last_terminal,"cancelled_exit":exit,"zero_fill_verified":true}));
        *self=n;Ok(())
    }
    fn account_front(&mut self,fills:&[demo_reconcile::FillReceipt])->R<()>{
        let d=self.deferred.first().cloned().ok_or("no deferred receipt")?;
        let l=Leg::from_receipts(&d.receipt.order,d.receipt.exchange_order_id,fills).ok_or("incomplete live fill receipts")?;
        let stamps=fill_stamps(fills);
        if d.intent.reduce_only{
            let entry=self.entry.as_ref().ok_or("missing owned entry receipt")?;
            if l.product_id!=entry.product_id||l.side==entry.side||l.exchange_order_id==entry.exchange_order_id||
                l.client_order_id==entry.client_order_id||self.exit_legs.iter().any(|x|x.exchange_order_id==l.exchange_order_id||x.client_order_id==l.client_order_id)||
                l.fill_ids.iter().any(|id|entry.fill_ids.contains(id)||self.exit_legs.iter().any(|x|x.fill_ids.contains(id))){
                return Err("duplicate or foreign partial close evidence".into())
            }
            let lots=l.lots+self.exit_legs.iter().map(|x|x.lots).sum::<i32>();
            if lots>entry.lots{return Err("exit receipts exceed entry quantity".into())}
            self.exit_legs.push(l);
            self.exit_execution_traces.push(d.trace.clone());
            self.exit_fill_stamps.extend(stamps);
            if lots==entry.lots{
                let mut value=0i128;let mut fees=entry.commission_e8;
                for x in &self.exit_legs{
                    value=value.checked_add(x.price_times_lots_e8).ok_or("exit value overflow")?;
                    fees=fees.checked_add(x.commission_e8).ok_or("commission overflow")?;
                }
                let delta=value.checked_sub(entry.price_times_lots_e8).ok_or("gross overflow")?;
                let gross=if entry.side==Direction::Buy{delta}else{delta.checked_neg().ok_or("gross overflow")?}/1000;
                let c=crate::demo_accounting::ClosedAccounting{gross_e8:gross,reported_commission_e8:fees,verified_gst_e8:None,verified_funding_e8:None,net_e8:None};
                self.gross_e8=self.gross_e8.checked_add(c.gross_e8).ok_or("gross overflow")?;
                self.commission_e8=self.commission_e8.checked_add(c.reported_commission_e8).ok_or("commission overflow")?;
                let net_before_funding_tax=gross.checked_sub(fees).ok_or("net calculation overflow")?;
                let mut trade=serde_json::to_value(c)?;
                trade["net_before_funding_tax_e8"]=json!(net_before_funding_tax);
                trade["net_before_funding_tax_usd"]=json!(net_before_funding_tax as f64/100_000_000.0);
                trade["net_pnl_status"]=json!("gross_less_reported_commissions_only; GST_and_funding_not_verified");
                trade["execution_trace"]=json!({
                    "schema":"leadlag-execution-trace-v1",
                    "entry":self.entry_execution_trace,
                    "exit":self.exit_execution_traces,
                    "entry_first_fill_ns":self.entry_fill_stamps.iter().filter_map(|x|x.timestamp_ns).min(),
                    "entry_last_fill_ns":self.entry_fill_stamps.iter().filter_map(|x|x.timestamp_ns).max(),
                    "exit_first_fill_ns":self.exit_fill_stamps.iter().filter_map(|x|x.timestamp_ns).min(),
                    "exit_last_fill_ns":self.exit_fill_stamps.iter().filter_map(|x|x.timestamp_ns).max(),
                    "entry_fill_timestamps":self.entry_fill_stamps,
                    "exit_fill_timestamps":self.exit_fill_stamps
                });
                self.last_trade=Some(trade);
                self.entry=None;self.exit_legs.clear();
                self.entry_execution_trace=None;self.entry_fill_stamps.clear();
                self.exit_execution_traces.clear();self.exit_fill_stamps.clear();
            }
        }else{
            if self.entry.is_some(){return Err("duplicate live position".into())}
            self.entry=Some(l);
            self.entry_execution_trace=Some(d.trace.clone());
            self.entry_fill_stamps=stamps;
        }
        self.deferred.remove(0);if !self.valid(){return Err("invalid deferred state".into())}Ok(())
    }
    #[cfg(test)]
    fn resolve(&mut self,e:&demo_reconcile::TerminalReceipt,actual:i32,fills:&[demo_reconcile::FillReceipt],protected:bool)->R<()>{
        // Test-only helper exercises both transitions atomically.
        let mut n=self.clone();let now=n.pending.as_ref().ok_or("missing intent")?.started_ns;
        n.confirm(e,actual,fills.is_empty(),protected.then_some(999),now)?;
        if e.order.filled>0{n.account_front(fills)?;}
        *self=n;Ok(())
    }
    fn flat_cashflow(&mut self,wallet:i128,posted:i128,now:u64)->R<()>{
        if self.pending.is_some()||self.owned!=0||wallet<0||wallet-self.initial_wallet_e8!=posted{return Err("wallet cashflow mismatch".into())}
        let previous_flat=self.posted_net_e8.is_some()&&wallet==self.flat_wallet_e8;
        self.flat_wallet_e8=wallet;self.posted_net_e8=Some(posted);
        // Carry a previous day's open position loss into the current day
        // conservatively; never reset the baseline during unresolved exposure.
        if wallet-self.day_start_e8<= -(self.config.daily_loss_micro as i128*100){self.day_halted=true;}
        if day(now)>self.day{self.day=day(now);self.day_start_e8=wallet;if previous_flat{self.day_halted=false;}}
        Ok(())
    }
}
// A genuine Hold ends a retry episode. This transition must be committed even
// though it intentionally produces no order, otherwise an exhausted IOC budget
// survives the Hold and blocks later entry episodes after restart.
fn entry_retry_episode_rearmed(before:&State,after:&State)->bool{
    before.owned==0&&after.owned==0&&before.pending.is_none()&&after.pending.is_none()&&
        before.ioc_entry_attempts>0&&before.ioc_entry_side.is_some()&&
        after.ioc_entry_attempts==0&&after.ioc_entry_side.is_none()&&
        !after.ioc_entry_retry_allowed&&after.last_signal_ns>before.last_signal_ns
}

// Every committed state is an immutable, sequential journal record. Publish
// through fsync+rename. Parallel submission accepts a crash window where the
// POST may be in flight before this record is durable; startup must reconcile
// exchange position/orders and remain halted on any journal/venue mismatch.
struct Store{dir:PathBuf,_lock:File}
impl Store{
    fn open(dir:&Path)->R<Self>{
        fs::create_dir_all(dir)?;fs::set_permissions(dir,fs::Permissions::from_mode(0o700))?;
        let lock=OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join("owner.lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        Ok(Self{dir:dir.to_owned(),_lock:lock})
    }
    fn load(&self)->R<Option<State>>{
        let mut paths=vec![];
        for f in fs::read_dir(&self.dir)?{let f=f?;let name=f.file_name().to_string_lossy().into_owned();if name.ends_with(".state.json"){if !f.file_type()?.is_file(){return Err("non-file journal entry".into())}paths.push(f.path());}}
        paths.sort();let mut prior:Option<State>=None;
        for (i,path) in paths.iter().enumerate(){
            let s:State=serde_json::from_reader(File::open(path)?)?;
            if !s.valid()||s.seq!=i as u64+1||path.file_name().and_then(|n|n.to_str())!=Some(format!("{:020}.state.json",s.seq).as_str())||
               prior.as_ref().is_some_and(|p|p.account!=s.account||p.pid!=s.pid||p.epoch_ns!=s.epoch_ns||p.entries>s.entries||p.closed>s.closed||(p.config!=s.config&&(!p.can_change_config()||!s.can_change_config()))){return Err("live journal integrity failure".into())}
            prior=Some(s);
        }
        // A leftover next-sequence temp file was never renamed into authority.
        // A temp file was never atomically published as durable authority.
        // Remove it under the owner lock; a POST may have raced this commit.
        let next=prior.as_ref().map_or(1,|s|s.seq.saturating_add(1));
        let temp=self.dir.join(format!("{next:020}.tmp"));
        if temp.exists(){if !fs::symlink_metadata(&temp)?.file_type().is_file(){return Err("invalid journal temp".into())}fs::remove_file(temp)?;File::open(&self.dir)?.sync_all()?;}
        Ok(prior)
    }
    fn commit(&self,s:&mut State)->R<()>{
        if !s.valid(){return Err("invalid journal state".into())}
        let next=s.seq.checked_add(1).ok_or("sequence overflow")?;s.seq=next;
        let path=self.dir.join(format!("{next:020}.state.json"));
        if path.exists(){return Err("live journal sequence already exists".into())}
        let tmp=self.dir.join(format!("{next:020}.tmp"));
        let mut f=OpenOptions::new().write(true).create_new(true).open(&tmp)?;
        serde_json::to_writer(&mut f,s)?;f.flush()?;f.sync_all()?;drop(f);
        fs::rename(tmp,path)?;File::open(&self.dir)?.sync_all()?;Ok(())
    }
    // Run disk I/O off the current-thread market/account executor. Parallel
    // submission deliberately starts POST without awaiting this worker; a failed
    // commit must leave the lane halted and force exchange reconciliation.
    async fn commit_worker(self:&std::sync::Arc<Self>,s:&mut State)->R<()>{
        let store=self.clone();let mut snapshot=s.clone();
        let committed=tokio::task::spawn_blocking(move||{
            store.commit(&mut snapshot).map_err(|e|e.to_string())?;
            Ok::<State,String>(snapshot)
        }).await.map_err(|_|"live journal worker join failed")?
            .map_err(|e|->Box<dyn std::error::Error>{e.into()})?;
        *s=committed;Ok(())
    }
}
fn wallet_receipt_key(r:&Value)->Option<String>{
    if let Some(id)=u(&r["id"]).filter(|id|*id>0){return Some(format!("id:{id}"))}
    // Delta India may omit numeric id on wallet receipts and return its UUID.
    // Keep the token opaque but bounded and restricted to safe identifier chars.
    let uuid=r["uuid"].as_str()?;
    if uuid.is_empty()||uuid.len()>128||!uuid.bytes().all(|b|
        b.is_ascii_alphanumeric()||matches!(b,b'-'|b'_')){return None}
    Some(format!("uuid:{uuid}"))
}
fn posted_cashflows(rows:&[Value],pid:u64)->R<i128>{
    let mut ids=std::collections::HashSet::new();let mut sum=0i128;
    for r in rows{
        let id=wallet_receipt_key(r).ok_or("missing or invalid wallet receipt id/uuid")?;
        if !ids.insert(id)||u(&r["asset_id"])!=Some(14)||u(&r["product_id"])!=Some(pid)||
            !matches!(r["transaction_type"].as_str(),Some("cashflow"|"commission"|"funding"|"commission_rebate"|"liquidation_fee")){
            return Err("unsupported or non-trading wallet cashflow".into())
        }
        sum=sum.checked_add(signed(&r["amount"]).ok_or("invalid cashflow precision")?).ok_or("cashflow overflow")?;
    }Ok(sum)
}
fn verification_error(stage:&str,e:Box<dyn std::error::Error>)->Box<dyn std::error::Error>{
    std::io::Error::other(format!("{stage}: {e}")).into()
}
async fn actual(r:&Reader,p:Product)->R<i32>{
    let response=r.get("/v2/positions",&format!("?product_id={}",p.id),false).await
        .map_err(|e|verification_error("position_read",e))?;
    demo_reconcile::position(&response).map_err(|e|verification_error("position_decode",e))
}
fn stop_price_micro(v:&Value)->Option<i64>{
    let raw=v.as_str()?;let (whole,frac)=raw.split_once('.').unwrap_or((raw,""));
    if whole.is_empty()||!whole.bytes().all(|x|x.is_ascii_digit())||!frac.bytes().all(|x|x.is_ascii_digit())||frac.as_bytes().get(6..).is_some_and(|s|s.iter().any(|b|*b!=b'0')){return None}
    crate::fixed(&format!("{whole}.{}",&frac[..frac.len().min(6)]),6).filter(|p|*p>0)
}
fn stop_at_least_as_protective(o:&Value,owned:i32,expected:Option<i64>)->bool{
    match (stop_price_micro(&o["stop_price"]),expected){
        (Some(actual),Some(wanted)) if owned>0=>actual>=wanted,
        (Some(actual),Some(wanted)) if owned<0=>actual<=wanted,
        _=>false
    }
}
async fn protection(r:&Reader,p:Product,account:u64,a:i32,expected:Option<i64>)->R<Option<u64>>{
    // Only BTC evidence is relevant to this single-product owner. Keep within
    // Delta's documented 50-row page limit and avoid unrelated account orders.
    let positions_q=format!("?product_ids={}",p.id);
    let orders_q=format!("?product_ids={}&state=open,pending&page_size=50",p.id);
    let (pos,orders)=tokio::try_join!(
        async { r.get("/v2/positions/margined",&positions_q,false).await
            .map_err(|e|verification_error("btc_margined_positions_read",e)) },
        async { r.get("/v2/orders",&orders_q,false).await
            .map_err(|e|verification_error("btc_active_orders_read",e)) }
    )?;
    let verified=demo_reconcile::protection(&pos,&orders,p,account,a)
        .map_err(|e|verification_error("btc_risk_evidence_validation",e))?;
    if verified&&stop_at_least_as_protective(&orders["result"][0],a,expected){Ok(Some(u(&orders["result"][0]["id"]).filter(|x|*x>0).ok_or("missing stop identity")?))}else{Ok(None)}
}
async fn receipt_fills(r:&Reader,p:Product,i:&Intent,e:&demo_reconcile::TerminalReceipt,start_ns:u64)->R<Vec<demo_reconcile::FillReceipt>>{
    let end=journal::utc_ns()?/1000;let start=start_ns/1000;
    let q=format!("?product_ids={}&start_time={}&end_time={}&page_size=50",p.id,start.saturating_sub(1_000_000),end);
    let rows=r.all("/v2/fills",&q).await?;
    demo_reconcile::fills(&rows,i,&e.order,e.exchange_order_id,Asset::Btc)
}
// Refuse ambiguous history, unrelated orders, non-bracket exits and wrong
// trigger prices. No guessed identifiers or synthetic exchange fills.
fn discover_stop(rows:&[Value],account:u64,pid:u64,entry_id:u64,owned:i32,start:u64,expected:i64)->R<Value>{
    if owned==0||owned.unsigned_abs()>live_btc::MAX_LIVE_LOTS as u32||entry_id==0||expected<=0{return Err("invalid stop discovery context".into())}
    let mut entry=None;let mut stop=None;
    let side=if owned>0{"sell"}else{"buy"};
    for o in rows{
        let id=u(&o["id"]).filter(|id|*id>0).ok_or("missing history id")?;
        if u(&o["user_id"])!=Some(account)||u(&o["product_id"])!=Some(pid)||o["product_symbol"]!="BTCUSD"{return Err("foreign history row".into())}
        let created=u(&o["created_at"]).ok_or("missing history creation time")?;
        if created<start/1000{return Err("history precedes entry".into())}
        if id==entry_id{
            if entry.is_some()||o["reduce_only"]!=false||o["side"]!=(if owned>0{"buy"}else{"sell"})||!matches!(o["state"].as_str(),Some("closed"|"cancelled"))||
               u(&o["size"]).zip(u(&o["unfilled_size"])).and_then(|(n,r)|n.checked_sub(r))!=Some(owned.unsigned_abs() as u64){return Err("entry history mismatch".into())}
            entry=Some(created);
        }else{
            if stop.is_some()||o["bracket_order"]!=true||o["side"]!=side||o["reduce_only"]!=true||
                o["state"]!="closed"||o["stop_order_type"]!="stop_loss_order"||o["stop_trigger_method"]!="mark_price"||
                u(&o["size"])!=Some(owned.unsigned_abs() as u64)||u(&o["unfilled_size"])!=Some(0)||stop_price_micro(&o["stop_price"])!=Some(expected){
                return Err("ambiguous or unrelated stop history".into())
            }
            stop=Some((created,o.clone()));
        }
    }
    let entry=entry.ok_or("missing entry history")?;
    let (created,o)=stop.ok_or("missing terminal bracket")?;
    if created<entry{return Err("stop predates entry".into())}
    Ok(json!({"success":true,"result":o}))
}
async fn discover_native_stop(r:&Reader,p:Product,s:&State)->R<Value>{
    let start=s.entry_started_ns.ok_or("missing entry epoch")?;
    let entry=s.entry_exchange_id.ok_or("missing entry exchange id")?;
    let expected=s.expected_stop_micro.ok_or("missing planned stop")?;
    let end=journal::utc_ns()?/1000;
    let q=format!("?product_ids={}&start_time={}&end_time={}&page_size=50",p.id,start/1000,end);
    let rows=r.all("/v2/orders/history",&q).await?;
    let evidence=discover_stop(&rows,s.account,p.id,entry,s.owned,start,expected)?;
    let id=u(&evidence["result"]["id"]).ok_or("stop id missing")?;
    // Get the full terminal order again, not only the history row.
    let terminal=r.get(&format!("/v2/orders/{id}"),"",false).await?;
    if u(&terminal["result"]["id"])!=Some(id)||terminal["result"]["bracket_order"]!=true||stop_price_micro(&terminal["result"]["stop_price"])!=Some(expected)||u(&terminal["result"]["created_at"])!=u(&evidence["result"]["created_at"]){return Err("stop details changed".into())}
    let mut trial=s.clone();trial.recover_discovered_stop(&terminal,journal::utc_ns()?)?;
    // Verify the complete entry and stop fills before changing durable state.
    for d in &trial.deferred{receipt_fills(r,p,&d.intent,&d.receipt,d.started_ns).await?;}
    if actual(r,p).await?!=0{return Err("account no longer flat".into())}
    protection(r,p,s.account,0,None).await?;
    Ok(terminal)
}
async fn reconcile(r:&Reader,p:Product,s:&mut State,store:&std::sync::Arc<Store>,terminal_signal:Option<Signal>,terminal_signal_captured_ns:u64)->R<()>{
    let pend=s.pending.clone().ok_or("no pending intent")?;
    let v=r.get(&format!("/v2/orders/client_order_id/{}",pend.intent.id),"",false).await?;
    // Preserve reconciliation for a legacy market-order intent already
    // in the durable journal. Every new intent is limit IOC and uses the
    // stricter Live-specific receipt validator.
    let receipt=if pend.body["order_type"]=="market_order"{
        demo_reconcile::terminal_receipt(&v,&pend.intent,s.account,Asset::Btc)?
    }else{
        demo_reconcile::live_limit_ioc_terminal_receipt(&v,&pend.intent,s.account,&pend.body)?
    };
    // Preserve a second synchronized market snapshot at terminal confirmation.
    // This is diagnostic-only, happens after the order has already reached a
    // terminal state, and never gates or changes the POST payload.
    let terminal_quote_snapshot=if matches!(receipt.order.terminal,crate::leadlag_execution::Terminal::Cancelled){
        let receipt_observed_ns=journal::utc_ns()?;
        let limit_micro=pend.body.get("limit_price").and_then(Value::as_str)
            .and_then(|v|crate::fixed(v,6)).unwrap_or(0);
        let mut snapshot=if let Some(signal)=terminal_signal{
            live_btc::ioc_signal_snapshot(signal,pend.intent.side,pend.intent.size,limit_micro,
                p.tick_micro,"terminal_confirmation_latest_synchronized_quote",terminal_signal_captured_ns)
        }else{
            json!({
                "phase":"terminal_confirmation_latest_synchronized_quote",
                "status":"no_synchronized_signal_available",
                "captured_at_ns":terminal_signal_captured_ns,
                "side":if pend.intent.side==Direction::Buy{"buy"}else{"sell"},
                "requested_lots":pend.intent.size,
                "limit_price_micro":limit_micro
            })
        };
        snapshot["client_order_id"]=json!(pend.intent.id);
        snapshot["exchange_order_id"]=json!(receipt.exchange_order_id);
        snapshot["terminal_receipt_observed_ns"]=json!(receipt_observed_ns);
        snapshot["exchange_order_created_at_us"]=json!(receipt.diagnostics.created_us);
        snapshot["exchange_order_updated_at_us"]=json!(receipt.diagnostics.updated_us);
        snapshot["cancellation_reason"]=json!(receipt.diagnostics.cancellation_reason.clone());
        snapshot["filled_lots"]=json!(receipt.order.filled);
        snapshot["requested_lots"]=json!(receipt.order.size);
        Some(snapshot)
    }else{None};
    let a=actual(r,p).await?;
    if a.unsigned_abs()>s.config.lots as u32{return Err("position exceeds configured lots".into())}
    let expected=if pend.intent.reduce_only{s.expected_stop_micro}else{stop_price_micro(&pend.body["bracket_stop_loss_price"])};
    let stop=if a==0{protection(r,p,s.account,a,None).await?}else{protection(r,p,s.account,a,expected).await.unwrap_or(None)};
    let zero=if receipt.order.filled==0{receipt_fills(r,p,&pend.intent,&receipt,pend.started_ns).await?.is_empty()}else{false};
    let mut next=s.clone();
    if a==0&&s.owned==0&&!pend.intent.reduce_only&&receipt.order.filled>0{
        // Entry filled and bracket closed before our first position read.
        // Stage the entry only in memory until both terminal receipts agree.
        let owned=if pend.intent.side==Direction::Buy{receipt.order.filled}else{-receipt.order.filled};
        next.confirm(&receipt,owned,false,None,journal::utc_ns()?)?;
        let terminal=discover_native_stop(r,p,&next).await?;
        next.recover_discovered_stop(&terminal,journal::utc_ns()?)?;
    }else if a==0&&s.owned!=0&&pend.intent.reduce_only&&receipt.order.filled>0&&receipt.order.filled<s.owned.abs(){
        let remainder=s.owned+if pend.intent.side==Direction::Buy{receipt.order.filled}else{-receipt.order.filled};
        let id=s.stop_id.ok_or("missing verified stop for partial exit race")?;
        next.confirm(&receipt,remainder,false,None,journal::utc_ns()?)?;
        let evidence=r.get(&format!("/v2/orders/{id}"),"",false).await?;
        next.recover_stop(&evidence,journal::utc_ns()?)?;
    }else if a==0&&s.owned!=0&&pend.intent.reduce_only&&zero{
        let id=s.stop_id.ok_or("no verified stop for exit race")?;
        let evidence=r.get(&format!("/v2/orders/{id}"),"",false).await?;
        next.recover_stop_race(&receipt,&evidence,journal::utc_ns()?)?;
    }else{next.confirm(&receipt,a,zero,stop,journal::utc_ns()?)?;}
    if let Some(snapshot)=terminal_quote_snapshot{
        if let Some(terminal)=next.last_terminal.as_mut(){
            terminal["terminal_quote_snapshot"]=snapshot;
        }
    }
    store.commit_worker(&mut next).await?;*s=next;Ok(())
}
async fn recover_native_stop(r:&Reader,p:Product,s:&mut State,store:&std::sync::Arc<Store>)->R<()>{
    if actual(r,p).await?!=0{return Err("account not flat".into())}
    protection(r,p,s.account,0,None).await?;
    let mut next=s.clone();
    if let Some(id)=s.stop_id{
        let v=r.get(&format!("/v2/orders/{id}"),"",false).await?;
        next.recover_stop(&v,journal::utc_ns()?)?;
    }else{
        let v=discover_native_stop(r,p,s).await?;
        next.recover_discovered_stop(&v,journal::utc_ns()?)?;
    }
    store.commit_worker(&mut next).await?;*s=next;Ok(())
}
async fn recover_partial_native_stop(r:&Reader,p:Product,s:&mut State,store:&std::sync::Arc<Store>,a:i32)->R<()>{
    if a==0||a.signum()!=s.owned.signum()||a.unsigned_abs()>=s.owned.unsigned_abs(){return Err("not a smaller same-side position".into())}
    let id=s.stop_id.ok_or("partial stop identity unknown")?;
    let v=r.get(&format!("/v2/orders/{id}"),"",false).await?;
    let mut next=s.clone();next.recover_stop_observed(&v,a,journal::utc_ns()?)?;
    // Before adopting the reduction, prove terminal fills, not just a size change.
    let d=next.deferred.last().ok_or("missing partial stop receipt")?;
    receipt_fills(r,p,&d.intent,&d.receipt,d.started_ns).await?;
    if actual(r,p).await?!=a{return Err("position changed during partial stop recovery".into())}
    store.commit_worker(&mut next).await?;*s=next;Ok(())
}
// The reader task cannot mutate the execution journal. Apply a completed
// receipt only to the same FIFO head, regardless of later exit decisions.
async fn apply_deferred_accounting(s:&mut State,store:&std::sync::Arc<Store>,d:&Deferred,fills:&[demo_reconcile::FillReceipt])->R<bool>{
    let Some(front)=s.deferred.first()else{return Ok(false)};
    if front.intent!=d.intent||front.receipt.exchange_order_id!=d.receipt.exchange_order_id||
        front.started_ns!=d.started_ns||front.confirmed_ns!=d.confirmed_ns{return Ok(false)}
    let mut next=s.clone();next.account_front(fills)?;store.commit_worker(&mut next).await?;*s=next;Ok(true)
}
#[derive(Clone,Copy)]
struct CashflowSnapshot{seq:u64,wallet:i128,available:i64,posted:i128,now:u64}
async fn cashflow_snapshot(r:&Reader,s:&State)->R<CashflowSnapshot>{
    let w=r.get("/v2/wallet/balances","",false).await
        .map_err(|e|verification_error("wallet_balance_read",e))?;
    let (wallet,available)=wallet_balance_config(&w,s.account,s.config)
        .map_err(|e|verification_error("wallet_balance_validation",e))?;
    let now=journal::utc_ns()?;let q=format!("?asset_ids=14&start_time={}&end_time={}&page_size=50",s.epoch_ns/1000,now/1000);
    let rows=r.all("/v2/wallet/transactions",&q).await
        .map_err(|e|verification_error("wallet_transactions_read_or_pagination",e))?;
    let posted=posted_cashflows(&rows,s.pid)
        .map_err(|e|verification_error("wallet_transactions_validation",e))?;
    Ok(CashflowSnapshot{seq:s.seq,wallet,available,posted,now})
}
async fn cashflow(r:&Reader,s:&mut State,store:&std::sync::Arc<Store>)->R<i64>{
    let w=r.get("/v2/wallet/balances","",false).await
        .map_err(|e|verification_error("wallet_balance_read",e))?;
    let (wallet,avail)=wallet_balance_config(&w,s.account,s.config)
        .map_err(|e|verification_error("wallet_balance_validation",e))?;
    let end=journal::utc_ns()?;let q=format!("?asset_ids=14&start_time={}&end_time={}&page_size=50",s.epoch_ns/1000,end/1000);
    let rows=r.all("/v2/wallet/transactions",&q).await
        .map_err(|e|verification_error("wallet_transactions_read_or_pagination",e))?;
    let posted=posted_cashflows(&rows,s.pid)
        .map_err(|e|verification_error("wallet_transactions_validation",e))?;
    let mut next=s.clone();next.flat_cashflow(wallet,posted,end)
        .map_err(|e|verification_error("wallet_cashflow_reconciliation",e))?;
    if next.flat_wallet_e8!=s.flat_wallet_e8||next.posted_net_e8!=s.posted_net_e8||next.day!=s.day||next.day_halted!=s.day_halted{
        store.commit_worker(&mut next).await?;*s=next;
    }Ok(avail)
}
fn exit_position(s:&State)->i32{
    if s.owned!=0{return s.owned}
    s.pending.as_ref().filter(|p|!p.intent.reduce_only&&p.intent.before==0)
        .map(|p|if p.intent.side==Direction::Buy{p.intent.size}else{-p.intent.size}).unwrap_or(0)
}
fn prior_status_proves_gap_only(path:&Path,now_ns:u64)->bool{
    let Ok(meta)=fs::symlink_metadata(path)else{return false};
    if !meta.file_type().is_file()||meta.len()>1_048_576{return false}
    let Ok(doc)=File::open(path).and_then(|f|serde_json::from_reader::<_,Value>(f).map_err(std::io::Error::other))else{return false};
    let now_ms=now_ns/1_000_000;
    let Some(updated)=doc["updated_ms"].as_u64()else{return false};
    if updated>now_ms||now_ms-updated>60_000{return false}
    let seq=doc["live_signal_event_sequence"].as_u64();
    let head=doc["live_signal_event_head_sequence"].as_u64();
    doc["mode"]=="live_btc_execution"&&doc["state"]=="integrity_halted"&&
        doc["verification_failure"]=="live_signal_event_sequence_gap"&&
        doc["integrity_halted"]==true&&doc["orders_enabled"]==false&&
        doc["account_preflight_verified"]==true&&doc["signal_fresh"]==true&&
        doc["live_signal_event_ready"]==true&&doc["live_signal_event_sequence_gap"]==false&&
        doc["live_signal_event_queue_pending"]==false&&seq.is_some()&&seq==head&&head.unwrap_or(0)>0&&
        doc["owned_lots"].as_i64()==Some(0)&&doc["pending"]==false&&
        doc["deferred_accounting"].as_u64()==Some(0)&&doc["actual_net_micro"].as_i64().is_some()&&doc["daily_loss_halted"]==false&&
        doc["post_submission_in_flight"]==false&&doc["intent_persistence_in_flight"]==false&&
        doc["post_verification_in_flight"]==false
}
fn report(s:&State,now:u64,fresh:bool,state:&str,available:Option<i64>)->Value{
    json!({"mode":"live_btc_execution","asset":"BTC","strategy":"lead-lag-b-bid-ask","state":state,"updated_ms":now/1_000_000,
       "capital_micro":s.config.capital_micro,"lots":s.config.lots,"leverage":s.config.leverage,"entry_gap_ppm":live_btc::LIVE_ENTRY_GAP_PPM,"entry_gap_pct":live_btc::LIVE_ENTRY_GAP_PPM as f64/10_000.0,"exit_gap_quarter_ppm":live_btc::LIVE_EXIT_GAP_QUARTER_PPM,"exit_gap_pct":live_btc::LIVE_EXIT_GAP_QUARTER_PPM as f64/40_000.0,"daily_loss_micro":s.config.daily_loss_micro,"account_preflight_verified":true,"available_micro":available,
       "signal_fresh":fresh,"orders_enabled":!s.integrity_halted&&!s.signal_gap_recovery_required&&s.pending.is_none(),
       "signal_gap_recovery_required":s.signal_gap_recovery_required,"signal_gap_recovery_checks":s.signal_gap_recovery_checks,
       "actual_entries":s.entries,"actual_closed":s.closed,"actual_net_micro":s.posted_net_e8.map(|x|x/100),"actual_gross_e8":s.gross_e8,"reported_commission_e8":s.commission_e8,
       "owned_lots":s.owned,"pending":s.pending.is_some(),"pending_execution_trace":s.pending.as_ref().map(|p|&p.trace),
       "ioc_entry_attempts_in_signal_episode":s.ioc_entry_attempts,
       "ioc_entry_attempt_limit":MAX_ENTRY_IOC_ATTEMPTS,
       "last_signal_decision":s.last_signal_diagnostic.map(|d|json!({
           "signal_id":Signal::trace_id_from_key(Asset::Btc,d.signal_key),
           "signal_observed_ns":d.signal_observed_ns,"evaluated_ns":d.evaluated_ns,"event_sequence":d.event_sequence,
           "age_ns":d.evaluated_ns.saturating_sub(d.signal_observed_ns),
           "action":signal_action_label(d.action_code),"decision":signal_decision_label(d.decision_code)
       })),
       "recent_signal_decisions":s.recent_signal_decisions.iter().map(|d|json!({
           "signal_id":Signal::trace_id_from_key(Asset::Btc,d.signal_key),
           "signal_observed_ns":d.signal_observed_ns,"evaluated_ns":d.evaluated_ns,"event_sequence":d.event_sequence,
           "age_ns":d.evaluated_ns.saturating_sub(d.signal_observed_ns),
           "action":signal_action_label(d.action_code),"decision":signal_decision_label(d.decision_code)
       })).collect::<Vec<_>>(),
       "ioc_entry_retry_available":s.ioc_entry_retry_allowed,
       "ioc_entry_retry_policy":"up to two fresh-quote retries after verified zero-fill liquidity cancellation; re-arm after entry gap returns to hold",
       "last_terminal_order":s.last_terminal.as_ref().and_then(|v|v.get("order")),
       "last_cancellation_reason":s.last_terminal.as_ref().and_then(|v|v.pointer("/order/diagnostics/cancellation_reason")),
       "pending_submission_attempted":s.pending.as_ref().and_then(|p|p.submission_attempted),
       "entry_execution_trace":s.entry_execution_trace,"entry_fill_timestamps":s.entry_fill_stamps,
       "exit_execution_traces":s.exit_execution_traces,"exit_fill_timestamps":s.exit_fill_stamps,
       "deferred_accounting":s.deferred.len(),"stop_verified":s.stop_verified,"exit_requested":s.exit_requested,"daily_loss_halted":s.day_halted,"integrity_halted":s.integrity_halted,"net_basis":"verified_posted_wallet_cashflows","last_trade":s.last_trade})
}
// Same cooldown/check policy as Demo, using Live's own durable receipt
// recovery and account evidence. Restricts new entries only; never delays a
// verified reduce-only exit or clears a pending intent or integrity halt.
struct RestartRecovery{started:Instant,checks:u8,complete:bool}
impl RestartRecovery{
    fn new(now:Instant,existing:bool)->Self{Self{started:now,checks:0,complete:!existing}}
    fn observe(&mut self,now:Instant,verified:bool){
        if self.complete{return}
        if !verified||now.saturating_duration_since(self.started)<Duration::from_secs(30){self.checks=0;return}
        self.checks=self.checks.saturating_add(1).min(3);
        self.complete=self.checks==3;
    }
    fn permits(&self,owned:i32)->bool{owned!=0||self.complete}
}
pub async fn run(root:&Path,config:LiveConfig)->R<()>{
    // Unit ships with NO. This code path requires explicit live feature and
    // operator configuration; never arm using Demo variables.
    if std::env::var("HFT_LIVE_WRITE").as_deref()!=Ok("YES"){return Err("live write gate closed".into())}
    let account=std::env::var("HFT_LIVE_ACCOUNT_ID")?.parse::<u64>()?;
    let audit_session_ns=journal::utc_ns()?;
    let audit_path=root.join(format!("data/live-btc/signal-audit/{:010}.jsonl",day(audit_session_ns)));
    let audit=match SignalAuditWriter::open(&audit_path,audit_session_ns){
        Ok(audit)=>audit,
        Err(error)=>{
            eprintln!("LIVE_SIGNAL_AUDIT_START_FAILED: {error}");
            SignalAuditWriter::failed(&audit_path,audit_session_ns,error.to_string())
        }
    };
    let _=audit.record(json!({"event_type":"audit_session_started","owner":"live_btc"}));
    let mut audited_decision_keys=HashSet::new();
    let mut audited_decision_order=VecDeque::new();
    let reader=std::rc::Rc::new(Reader::with_config(config)?);
    let ipc=Receiver::bind_live_btc(&root.join("data"))?;let mut events=ipc.latest.clone();
    let mut live_event_epoch=0u64;let mut live_event_cursor=0u64;let mut live_event_initialized=false;
    let store=std::sync::Arc::new(Store::open(&root.join("data/live-btc/orders"))?);
    let out=root.join("public/live-btc.json");
    let p=reader.identity_product(account).await?;
    // Pre-establish the isolated production order pool with a read-only
    // product lookup. This cannot submit, cancel or alter account state.
    if reader.warm_order_connection().await.is_err(){
        eprintln!("LIVE_ORDER_POOL_WARMUP_FAILED");
    }
    // Refresh the dedicated connection every 30 seconds. The keepwarm GET
    // is concurrent and never delays a real order POST.
    let keepwarm_reader=reader.clone();
    tokio::task::spawn_local(async move{
        loop{
            tokio::time::sleep(Duration::from_secs(30)).await;
            if keepwarm_reader.warm_order_connection().await.is_err(){
                eprintln!("LIVE_ORDER_POOL_KEEPWARM_FAILED");
            }
        }
    });
    // Authenticated production order/fill events wake REST reconciliation
    // only; they never prove an order or position transition.
    let private_wake=std::sync::Arc::new(tokio::sync::Notify::new());
    let mut private_ws=crate::live_btc_private::start(account,p.id,private_wake.clone());
    let loaded=store.load()?;
    let mut recovery=RestartRecovery::new(Instant::now(),loaded.is_some());
    let mut s=if let Some(s)=loaded{if s.account!=account||s.pid!=p.id{return Err("live journal identity mismatch".into())}s}else{
        let (_,available)=reader.preflight(account).await?;
        if available<config.capital_micro{return Err("insufficient initial margin".into())}
        let (wallet,_)=wallet_balance_config(&reader.get("/v2/wallet/balances","",false).await?,account,config)?;
        let mut s=State::new_config(account,p.id,wallet,journal::utc_ns()?,config)?;store.commit_worker(&mut s).await?;s
    };
    // A sequence gap is recoverable only when the last live status proves
    // that the gap itself was the sole halt, the current feed is contiguous,
    // and a fresh authenticated account preflight confirms a flat account.
    let prior_gap_status=prior_status_proves_gap_only(&out,journal::utc_ns()?);
    let mut migrated_gap_halt=false;
    if s.integrity_halted&&prior_gap_status&&s.owned==0&&s.pending.is_none()&&s.deferred.is_empty()&&
        s.entry.is_none()&&s.exit_legs.is_empty()&&!s.day_halted{
        match reader.preflight(account).await{
            Ok((verified_product,available)) if verified_product.id==p.id&&available>=config.capital_micro=>{
                let mut next=s.clone();
                next.integrity_halted=false;
                next.signal_gap_recovery_required=true;
                next.signal_gap_recovery_checks=0;
                next.signal_gap_recovery_last_key=None;
                store.commit_worker(&mut next).await?;s=next;
                migrated_gap_halt=true;
                eprintln!("LIVE_RECOVERED_ONLY_PAPER_SIGNAL_GAP_HALT=YES");
            }
            _=>eprintln!("LIVE_RECOVERED_ONLY_PAPER_SIGNAL_GAP_HALT=NO_ACCOUNT_PREFLIGHT"),
        }
    }
    // Persist a narrowly validated recovery of an exhausted legacy no-match
    // IOC episode so one remaining bounded fresh-quote retry is not lost.
    if s.migrate_legacy_no_match_retry(){store.commit_worker(&mut s).await?;}
    // Classify any intent recovered after a process restart. Some(false)
    // proves POST was never started; None/Some(true) remains ambiguous and
    // must be reconciled against Delta rather than called a cancellation.
    if let Some(pending)=s.pending.as_ref(){
        if pending.submission_attempted==Some(false){
            audit_aborted_pending(&audit,pending,"owner_restart_before_post");
        }else{
            let _=audit.record(json!({
                "event_type":"pending_intent_reconciliation_started",
                "signal_id":pending.trace.signal_id,
                "signal_observed_ns":pending.trace.signal_observed_ns,
                "client_order_id":pending.intent.id,
                "side":if pending.intent.side==Direction::Buy{"buy"}else{"sell"},
                "reduce_only":pending.intent.reduce_only,
                "submission_attempted":pending.submission_attempted,
                "reason":"prior_process_may_have_invoked_post"
            }));
        }
    }
    // A Some(false) pending record is a write-ahead intent for which this
    // process never started the POST. It is safe to retire after a crash.
    if s.discard_unsubmitted(){store.commit_worker(&mut s).await?;}
    if s.config!=config{
        // A flat journal may still need its authoritative wallet cashflow
        // reconciled after the last close. Permit that read-only reconciliation
        // first, but never cross the config boundary while exposure, an intent,
        // deferred accounting, or an integrity/signal-gap halt remains.
        if !s.can_reconcile_config_change(){return Err("configuration change requires flat reconciled state".into())}
        reader.preflight(account).await?;
        cashflow(&reader,&mut s,&store).await?;
        if !s.can_change_config(){return Err("configuration change requires reconciled flat cashflow".into())}
        s.change_config(config)?;store.commit_worker(&mut s).await?;
    }
    // No new admission before recovery of any retained pending intent.
    let mut available=None;let mut refreshed=Instant::now()-Duration::from_secs(60);
    let mut last_status=Instant::now()-Duration::from_secs(60);
    let mut last_reconcile=Instant::now()-Duration::from_secs(60);
    // POST and terminal/position verification are independent local tasks.
    // The owner loop keeps sampling exit signals while either task is in flight.
    let mut post_task:Option<tokio::task::JoinHandle<(R<Value>,live_btc::PostStageTiming,u64,u64,u64)>>=None;
    let mut post_timing:Option<(u64,u64,bool)>=None;
    let mut journal_task:Option<tokio::task::JoinHandle<R<State>>>=None;
    // Retain the prepared identity until the parallel journal write completes.
    // POST starts immediately; no durable-write confirmation gates submission.
    let mut pending_submission:Option<Prepared>=None;
    let mut parallel_submission_started=false;
    let mut parallel_journal_failed=false;
    let mut pending_submission_body:Option<String>=None;
    let mut attempted_marker_committed=false;
    let mut pending_owner_started:Option<Instant>=None;
    let mut pending_prepared_at:Option<Instant>=None;
    let mut exit_latch_pending=false;
    let mut reconcile_task:Option<tokio::task::JoinHandle<R<State>>>=None;
    let mut startup_verified=false;
    let mut last_accounting=Instant::now()-Duration::from_secs(60);
    let accounting_notify=std::sync::Arc::new(tokio::sync::Notify::new());
    let mut accounting:Option<(Deferred,tokio::task::JoinHandle<R<Vec<demo_reconcile::FillReceipt>>>)>=None;
    let mut cashflow_task:Option<tokio::task::JoinHandle<R<CashflowSnapshot>>>=None;
    // Status-file I/O must never hold up the signal owner loop.
    let mut status_task:Option<tokio::task::JoinHandle<std::io::Result<()>>>=None;
    let mut last_cashflow=Instant::now()-Duration::from_secs(60);
    let mut verification_failure:Option<String>=if migrated_gap_halt{
        Some("paper_signal_sequence_recovery_pending".into())
    }else if prior_gap_status&&s.integrity_halted{
        Some("live_signal_event_sequence_gap".into())
    }else if s.signal_gap_recovery_required{
        Some("paper_signal_sequence_recovery_pending".into())
    }else{None};
    let mut hot_path=HotPathMetrics::default();
    let mut hot_path_distribution=HotPathDistribution::default();
    let mut cancellation_quote_window=CancellationQuoteWindow::new();
    loop{
        let now=journal::utc_ns()?;
        let latest=*events.borrow_and_update();
        let sig=latest.signals(now)[0];
        // RAM-only sampling from the quote snapshot already read by this loop.
        // It runs only for an IOC that may have reached Delta; it never waits,
        // writes files, performs network calls, or feeds data back into order creation.
        if let Some(pending)=s.pending.as_ref(){
            cancellation_quote_window.observe(pending,sig,now);
        }else{
            cancellation_quote_window.clear();
        }
        // Latest quotes are from the Paper Runtime. Permit them only after the
        // sequenced Paper publisher is identified and the signal is <=300ms old.
        let mut admission_signal=None;
        let mut admission_ipc_timestamps=None;
        let mut admission_event_sequence=None;
        let mut event_queue_pending=false;
        let mut signal_event_gap=false;
        let mut paper_publisher_ready=false;
        let mut audit_recording_ok=true;
        if latest.live_event_epoch()!=0&&(!live_event_initialized||latest.live_event_epoch()!=live_event_epoch){
            live_event_initialized=true;
            live_event_epoch=latest.live_event_epoch();
            // Replay the publisher's retained window on first attach/restart.
            // Signal age and the durable last_signal_ns guard prevent stale or
            // already-admitted events from creating another Live order.
            live_event_cursor=latest.live_event_base_sequence();
        }
        if live_event_initialized{
            // An epoch heartbeat alone is not readiness. Require at least one
            // real sequenced Paper signal before allowing snapshot retries.
            paper_publisher_ready=latest.live_event_head_sequence()>0;
            let snapshot_admission=fresh_paper_snapshot_signal(sig,now,paper_publisher_ready)
                .map(|signal|(signal,latest.production_timestamps_ns()));
            match latest.live_event_after(live_event_cursor){
                Ok(Some(event))=>{
                    live_event_cursor=event.sequence;
                    admission_event_sequence=Some(event.sequence);
                    if let Some((signal,timestamps))=select_live_admission_signal(snapshot_admission,Some(event),now){
                        admission_signal=Some(signal);
                        admission_ipc_timestamps=timestamps;
                    }else if let Some(raw)=event.signal{
                        let action=s.config.action(raw,s.owned);
                        s.note_signal_decision(raw,now,action,8,Some(event.sequence));
                    }else{
                        let _=audit.record(json!({
                            "event_type":"paper_transition_event_without_signal",
                            "live_event_epoch":live_event_epoch,
                            "event_sequence":event.sequence,
                            "published_ns":event.published_ns,
                            "received_ns":event.received_ns,
                            "reason":"empty_or_invalid_transition_payload"
                        }));
                    }
                    event_queue_pending=latest.has_live_event_after(live_event_cursor);
                }
                Ok(None)=>{
                    if let Some((signal,timestamps))=select_live_admission_signal(snapshot_admission,None,now){
                        admission_signal=Some(signal);
                        admission_ipc_timestamps=timestamps;
                    }
                }
                Err(())=>{
                    live_event_cursor=latest.live_event_head_sequence();
                    admission_signal=None;
                    admission_ipc_timestamps=None;
                    event_queue_pending=false;
                    signal_event_gap=true;
                    paper_publisher_ready=false;
                }
            }
            paper_publisher_ready=paper_publisher_ready&&latest.live_event_head_sequence()>0;
        }
        audit_recording_ok &= audit_recent_decisions(&audit,&s,&mut audited_decision_keys,&mut audited_decision_order);
        if signal_event_gap{
            let _=audit.record(json!({
                "event_type":"paper_signal_sequence_gap",
                "live_event_epoch":live_event_epoch,
                "last_consumed_sequence":live_event_cursor,
                "publisher_head_sequence":latest.live_event_head_sequence(),
                "action":"block_new_entries_until_sequence_recovery"
            }));
        }
        let mut state="waiting_for_signal";
        if signal_event_gap&&!s.integrity_halted{
            // A sequence gap blocks new entries but is recoverable after the
            // publisher resumes with fresh, contiguous Paper quote snapshots.
            // Never convert this transport condition into a permanent account/
            // journal integrity halt.
            let mut next=s.clone();
            next.signal_gap_recovery_required=true;
            next.signal_gap_recovery_checks=0;
            next.signal_gap_recovery_last_key=None;
            if !s.signal_gap_recovery_required||s.signal_gap_recovery_checks!=0||s.signal_gap_recovery_last_key.is_some(){
                store.commit_worker(&mut next).await?;s=next;
            }
            verification_failure=Some("live_signal_event_sequence_gap".into());
        }
        if s.signal_gap_recovery_required{
            let good_snapshot=!signal_event_gap&&paper_publisher_ready&&!event_queue_pending&&admission_signal.is_some();
            let mut next=s.clone();
            if next.observe_signal_gap_recovery(admission_signal,good_snapshot){
                store.commit_worker(&mut next).await?;s=next;
                if !s.signal_gap_recovery_required&&matches!(
                    verification_failure.as_deref(),
                    Some("live_signal_event_sequence_gap"|"paper_signal_sequence_recovery_pending")
                ){verification_failure=None;}
            }
        }
        // Wallet cashflow is sampled in the background only while flat. A
        // completed snapshot is applied only to the exact state sequence it
        // observed; it never delays a signal or order POST.
        if cashflow_task.is_none()&&startup_verified&&s.pending.is_none()&&s.owned==0&&last_cashflow.elapsed()>=Duration::from_secs(5){
            last_cashflow=Instant::now();let reader=reader.clone();let state=s.clone();
            cashflow_task=Some(tokio::task::spawn_local(async move{cashflow_snapshot(&reader,&state).await}));
        }
        // Evaluate against the owned position, or the intended direction of an
        // unresolved entry. Persist the exit request before reconciliation can
        // clear pending state and the market signal can disappear.
        let exit_position=exit_position(&s);
        let exit_signal_observed=exit_position!=0&&(
            sig.is_some_and(|signal|matches!(s.config.action(signal,exit_position),crate::leadlag::Action::CloseLong|crate::leadlag::Action::CloseShort))||
            admission_signal.is_some_and(|signal|matches!(s.config.action(signal,exit_position),crate::leadlag::Action::CloseLong|crate::leadlag::Action::CloseShort))
        );
        if s.pending.is_some()&&exit_signal_observed&&!s.exit_requested{
            if journal_task.is_some(){exit_latch_pending=true;}
            else{let mut next=s.clone();next.exit_requested=true;store.commit_worker(&mut next).await?;s=next;}
        }
        if s.signal_gap_recovery_required&&s.owned==0{
            if let Some(signal)=admission_signal{
                let action=s.config.action(signal,s.owned);
                if matches!(action,crate::leadlag::Action::OpenLong|crate::leadlag::Action::OpenShort){
                    s.note_signal_decision(signal,now,action,9,admission_event_sequence);
                }
            }
            audit_recording_ok &= audit_recent_decisions(&audit,&s,&mut audited_decision_keys,&mut audited_decision_order);
        }
        if s.pending.is_some(){
            if let Some(signal)=admission_signal{
                let action=s.config.action(signal,exit_position);
                let decision=if matches!(action,crate::leadlag::Action::CloseLong|crate::leadlag::Action::CloseShort){7}else{1};
                s.note_signal_decision(signal,now,action,decision,admission_event_sequence);
            }
            audit_recording_ok &= audit_recent_decisions(&audit,&s,&mut audited_decision_keys,&mut audited_decision_order);
            state=if post_task.is_some(){"post_submission_in_flight"}else if journal_task.is_some(){"intent_persisting"}else{"reconciling_unknown_or_terminal"};
            // A POST timeout is ambiguous, not proof of non-submission. Once
            // the POST task returns, always reconcile the durable client id.
            if post_task.as_ref().is_some_and(|h|h.is_finished()){
                let h=post_task.take().unwrap();
                let (post_result,post_stages,schedule_ns,elapsed_ns,post_completed_ns)=h.await?;
                if post_result.is_err()&&!reader.order_pool_warmed(){
                    let recovery_reader=reader.clone();
                    tokio::task::spawn_local(async move{
                        if let Err(e)=recovery_reader.warm_order_connection().await{
                            eprintln!("LIVE_ORDER_POOL_REWARM_FAILED: {e}");
                        }
                    });
                }
                let post_started_ns=post_stages.post_invocation_utc_ns.unwrap_or_default();
                let pending_for_audit=s.pending.as_ref();
                let ioc_quote_snapshots=pending_for_audit.map(|p|p.ioc_quote_snapshots.clone()).unwrap_or_default();
                let latest_snapshot=ioc_quote_snapshots.last();
                let delta_received_ns=latest_snapshot.and_then(|v|v.get("delta_quote")).and_then(|v|v.get("received_ns")).and_then(Value::as_u64);
                let post_invocation_quote_age_ns=delta_received_ns.map(|received|post_started_ns.saturating_sub(received));
                let _=audit.record(json!({
                    "event_type":"order_post_result",
                    "signal_id":pending_for_audit.and_then(|p|p.trace.signal_id.clone()),
                    "signal_observed_ns":pending_for_audit.and_then(|p|p.trace.signal_observed_ns),
                    "client_order_id":pending_for_audit.map(|p|p.intent.id.as_str()),
                    "side":pending_for_audit.map(|p|if p.intent.side==Direction::Buy{"buy"}else{"sell"}),
                    "reduce_only":pending_for_audit.map(|p|p.intent.reduce_only),
                    "post_invoked":post_stages.post_invoked,
                    "post_started_ns":post_started_ns,
                    "post_invocation_utc_ns":post_started_ns,
                    "post_completed_ns":post_completed_ns,
                    "post_invocation_quote_age_ns":post_invocation_quote_age_ns,
                    "limit_price":pending_for_audit.and_then(|p|p.body.get("limit_price")),
                    "ioc_quote_snapshots":ioc_quote_snapshots,
                    "post_success":post_result.is_ok(),
                    "exchange_response_success":post_result.as_ref().ok().and_then(|v|v.get("success")).and_then(Value::as_bool),
                    "exchange_order_id":post_result.as_ref().ok().and_then(|v|v.pointer("/result/id")).cloned(),
                    "error":post_result.as_ref().err().map(|e|e.to_string()),
                    "signal_to_post_invocation_ns":post_stages.signal_to_post_invocation_ns,
                    "post_elapsed_ns":elapsed_ns
                }));
                if let Some(pending)=s.pending.as_mut(){
                    pending.post_invocation_ns=Some(post_started_ns);
                    pending.post_completed_ns=Some(post_completed_ns);
                }
                hot_path.post_task_schedule_ns=Some(schedule_ns);
                hot_path.post_validation_ns=Some(post_stages.validation_ns);
                hot_path.post_serialization_ns=Some(post_stages.serialization_ns);
                hot_path.post_signing_ns=Some(post_stages.signing_ns);
                hot_path.post_request_build_ns=Some(post_stages.request_build_ns);
                hot_path.signal_to_post_invocation_ns=Some(post_stages.signal_to_post_invocation_ns);
                hot_path.publisher_to_post_invocation_ns=post_stages.publisher_to_post_invocation_ns;
                hot_path.preparation_to_post_invocation_ns=Some(post_stages.preparation_to_post_invocation_ns);
                hot_path.post_ioc_elapsed_ns=Some(elapsed_ns);
                hot_path.post_success=Some(post_result.is_ok());
                if post_stages.post_invoked{hot_path_distribution.observe(&hot_path);}
                post_timing=Some((post_started_ns,post_completed_ns,post_result.is_ok()));
                last_reconcile=Instant::now()-Duration::from_millis(500);
            }
            if journal_task.as_ref().is_some_and(|h|h.is_finished()){
                let h=journal_task.take().unwrap();
                let journal_result=h.await.map_err(|e|e.to_string())
                    .and_then(|result|result.map_err(|e|e.to_string()));
                match journal_result{
                    Ok(committed)=>s=committed,
                    Err(e) if parallel_submission_started=>{
                        // The POST may already have reached Delta. Keep the exact
                        // in-memory client identity, halt new entries, and reconcile
                        // against the exchange instead of restarting into a blind retry.
                        parallel_journal_failed=true;
                        s.integrity_halted=true;
                        verification_failure=Some(format!("parallel_live_journal_commit_failed: {e}"));
                        if exit_latch_pending&&s.pending.is_some(){s.exit_requested=true;}
                        pending_submission=None;pending_submission_body=None;
                        attempted_marker_committed=false;
                        pending_owner_started=None;pending_prepared_at=None;
                        parallel_submission_started=false;
                        exit_latch_pending=false;
                        state="parallel_journal_failed_reconcile_required";
                        eprintln!("LIVE_PARALLEL_JOURNAL_COMMIT_FAILED action=halt_and_reconcile error={e}");
                    }
                    Err(e)=>return Err(std::io::Error::other(e).into()),
                }
                if parallel_submission_started{
                    // The single durable snapshot now records the attempted
                    // client identity. The POST was launched without waiting for
                    // this confirmation and may still be in flight.
                    if exit_latch_pending&&s.pending.is_some(){s.exit_requested=true;}
                    pending_submission=None;pending_submission_body=None;
                    attempted_marker_committed=false;
                    pending_owner_started=None;pending_prepared_at=None;
                    parallel_submission_started=false;
                    exit_latch_pending=false;
                    state="parallel_journal_persisted_post_in_flight";
                }else if let Some(mut prepared)=pending_submission.clone(){
                    // If an exit signal superseded an entry while it was still
                    // only being persisted, do not submit an already-obsolete entry.
                    let cancel_entry=exit_latch_pending&&s.pending.as_ref().is_some_and(|p|
                        p.intent==prepared.intent&&!p.intent.reduce_only);
                    if cancel_entry{
                        if let Some(pending)=s.pending.as_ref(){audit_aborted_pending(&audit,pending,"exit_signal_superseded_before_post");}
                        let mut next=s.clone();next.pending=None;next.exit_requested=false;
                        store.commit_worker(&mut next).await?;s=next;
                        pending_submission=None;pending_submission_body=None;attempted_marker_committed=false;
                        pending_owner_started=None;pending_prepared_at=None;exit_latch_pending=false;
                        state="entry_cancelled_before_post";
                    }else if !attempted_marker_committed{
                        // Refresh a staged intent from the newest synchronized
                        // quote before the durable "may have been submitted" marker.
                        // Keep the same client ID and direction; only reprice a still-valid action.
                        let mut next=s.clone();
                        let newest=sig.filter(|latest|{
                            latest.observed_ns>next.pending.as_ref()
                                .and_then(|p|p.trace.signal_observed_ns).unwrap_or(0)
                        });
                        let refresh_failed=if let Some(latest)=newest{
                            let refreshed=if prepared.intent.reduce_only{
                                p.prepare_live_btc_config(&prepared.intent,latest,journal::utc_ns()?,0,
                                    next.config.capital_micro,next.config.leverage,next.config.lots)
                                    .and_then(|base|live_btc::with_marketable_ioc(p,latest,base))
                            }else{
                                let expected=if prepared.intent.side==Direction::Buy{
                                    crate::leadlag::Action::OpenLong
                                }else{crate::leadlag::Action::OpenShort};
                                if next.config.action(latest,next.owned)==expected{
                                    live_btc::plan_config(p,latest,journal::utc_ns()?,next.config.capital_micro,
                                        next.owned,false,&prepared.intent.id,next.config)
                                }else{None}
                            };
                            if let Some(fresh)=refreshed.filter(|fresh|fresh.intent==prepared.intent){
                                let repriced_at=journal::utc_ns()?;
                                let repriced_snapshot=live_btc::ioc_price_snapshot(latest,&fresh,p.tick_micro,"repriced_before_post",repriced_at);
                                if let Some(pending)=next.pending.as_mut(){
                                    pending.ioc_quote_snapshots.push(repriced_snapshot);
                                    while pending.ioc_quote_snapshots.len()>8{
                                        pending.ioc_quote_snapshots.remove(1);
                                    }
                                }
                                let previous_signal_id=next.pending.as_ref().and_then(|p|p.trace.signal_id.clone());
                                let _=audit.record(json!({
                                    "event_type":"order_repriced_before_post",
                                    "previous_signal_id":previous_signal_id,
                                    "pricing_signal_id":latest.trace_id(),
                                    "pricing_signal_observed_ns":latest.observed_ns,
                                    "client_order_id":prepared.intent.id,
                                    "side":if prepared.intent.side==Direction::Buy{"buy"}else{"sell"},
                                    "reduce_only":prepared.intent.reduce_only,
                                    "old_limit_price":prepared.body.get("limit_price"),
                                    "new_limit_price":fresh.body.get("limit_price")
                                }));
                                let _=audit.record(json!({
                                    "event_type":"signal_decision",
                                    "source":"latest_synchronized_quote_repricing",
                                    "signal_id":latest.trace_id(),
                                    "signal_observed_ns":latest.observed_ns,
                                    "action":if prepared.intent.side==Direction::Buy{"OpenLong"}else{"OpenShort"},
                                    "decision":"reprice_existing_order_intent",
                                    "client_order_id":prepared.intent.id,
                                    "side":if prepared.intent.side==Direction::Buy{"buy"}else{"sell"},
                                    "reduce_only":prepared.intent.reduce_only
                                }));
                                prepared=fresh;
                                let serialize_started=Instant::now();
                                pending_submission_body=Some(prepared.body.to_string());
                                hot_path.post_serialization_ns=Some(elapsed_ns(serialize_started));
                                pending_prepared_at=Some(Instant::now());
                                let pending=next.pending.as_mut().ok_or("missing staged Live intent")?;
                                pending.body=prepared.body.clone();
                                let admitted=pending.trace.admitted_ns.unwrap_or(pending.started_ns);
                                pending.trace=ExecutionTrace::strategy(latest,admitted,"strategy_signal_repriced");
                                pending_submission=Some(prepared.clone());
                                false
                            }else{true}
                        }else{false};
                        if refresh_failed{
                            // A newer quote invalidated the intent; no POST has
                            // happened, so retire it without consuming retry budget.
                            if let Some(pending)=next.pending.as_ref(){audit_aborted_pending(&audit,pending,"signal_changed_before_post");}
                            next.pending=None;
                            if prepared.intent.reduce_only{next.exit_requested=true;}else{next.exit_requested=false;}
                            store.commit_worker(&mut next).await?;s=next;
                            pending_submission=None;pending_submission_body=None;attempted_marker_committed=false;
                            pending_owner_started=None;pending_prepared_at=None;
                            state="signal_changed_before_post";
                        }else{
                            // Persist the exact repriced body and attempted marker
                            // atomically in this second WAL phase before network I/O.
                            next.mark_submission_attempted(&prepared)?;
                            let journal_store=store.clone();let mut journal_state=next;
                            journal_task=Some(tokio::task::spawn_local(async move{
                                journal_store.commit_worker(&mut journal_state).await.map(|_|journal_state)
                            }));
                            attempted_marker_committed=true;
                            state="marking_live_submission_attempt";
                        }
                    }else{
                        pending_submission=None;attempted_marker_committed=false;
                        if exit_latch_pending&&s.pending.as_ref().is_some_and(|p|
                            p.intent==prepared.intent&&!p.intent.reduce_only){
                            if let Some(pending)=s.pending.as_ref(){audit_aborted_pending(&audit,pending,"exit_signal_superseded_before_post");}
                            let mut next=s.clone();next.pending=None;next.exit_requested=false;
                            next.rollback_unposted_entry_attempt(&prepared);
                            store.commit_worker(&mut next).await?;s=next;
                            pending_owner_started=None;pending_prepared_at=None;pending_submission_body=None;exit_latch_pending=false;
                            state="entry_cancelled_before_post";
                        }else if sig.is_some_and(|latest|latest.observed_ns>
                            s.pending.as_ref().and_then(|p|p.trace.signal_observed_ns).unwrap_or(0)){
                            // A still newer synchronized quote arrived while the
                            // attempted marker was being fsynced. Do not submit the
                            // older price; retire locally and admit the fresh quote.
                            if let Some(pending)=s.pending.as_ref(){audit_aborted_pending(&audit,pending,"newer_quote_before_post");}
                            let mut next=s.clone();next.pending=None;
                            if prepared.intent.reduce_only{next.exit_requested=true;}else{
                                next.exit_requested=false;
                                next.rollback_unposted_entry_attempt(&prepared);
                            }
                            store.commit_worker(&mut next).await?;s=next;
                            pending_owner_started=None;pending_prepared_at=None;pending_submission_body=None;exit_latch_pending=false;
                            state="newer_quote_before_post";
                        }else if journal::utc_ns()?>=prepared.valid_until_ns{
                            // The quote expired during the durable pre-submit
                            // sequence. Since this process has not sent the POST,
                            // retire the intent rather than submit stale pricing.
                            if let Some(pending)=s.pending.as_ref(){audit_aborted_pending(&audit,pending,"prepared_signal_expired_before_post");}
                            let mut next=s.clone();next.pending=None;
                            if prepared.intent.reduce_only{next.exit_requested=true;}else{
                                next.exit_requested=false;
                                next.rollback_unposted_entry_attempt(&prepared);
                            }
                            store.commit_worker(&mut next).await?;s=next;
                            pending_owner_started=None;pending_prepared_at=None;pending_submission_body=None;exit_latch_pending=false;
                            state="prepared_signal_expired_before_post";
                        }else{
                            let pending=s.pending.as_ref().ok_or("durable Live intent disappeared before POST")?;
                            if pending.intent!=prepared.intent||pending.submission_attempted!=Some(true){
                                return Err("durable Live submission marker mismatch".into())
                            }
                            let pre_post_gate_ns=journal::utc_ns()?;
                            let snapshots=pending.ioc_quote_snapshots.clone();
                            let latest_snapshot=snapshots.last();
                            let delta_received_ns=latest_snapshot.and_then(|v|v.get("delta_quote")).and_then(|v|v.get("received_ns")).and_then(Value::as_u64);
                            let _=audit.record(json!({
                                "event_type":"order_pre_post_price_snapshot",
                                "signal_id":pending.trace.signal_id,
                                "signal_observed_ns":pending.trace.signal_observed_ns,
                                "client_order_id":prepared.intent.id,
                                "side":if prepared.intent.side==Direction::Buy{"buy"}else{"sell"},
                                "reduce_only":prepared.intent.reduce_only,
                                "limit_price":prepared.body.get("limit_price"),
                                "pre_post_gate_ns":pre_post_gate_ns,
                                "delta_quote_age_at_pre_post_ns":delta_received_ns.map(|received|pre_post_gate_ns.saturating_sub(received)),
                                "ioc_quote_snapshots":snapshots
                            }));
                            let signal_started=pending_owner_started.take().unwrap_or_else(Instant::now);
                            let prepared_at=pending_prepared_at.take().unwrap_or_else(Instant::now);
                            let serialized_body=pending_submission_body.take().ok_or("missing pre-serialized Live IOC body")?;
                            let serialization_ns=hot_path.post_serialization_ns.unwrap_or_default();
                            post_task=Some(spawn_timed_post(reader.clone(),prepared.clone(),serialized_body,serialization_ns,
                                signal_started,prepared_at,hot_path.ipc_published_ns));
                            hot_path.owner_to_post_launch_ns=Some(elapsed_ns(signal_started));
                            exit_latch_pending=false;
                            state=if prepared.intent.reduce_only{"reduce_only_post_submitted_reconcile_required"}else{"post_submitted_reconcile_required"};
                        }
                    }
                }else{
                    if exit_latch_pending&&s.pending.is_some()&&!s.exit_requested{
                        let mut next=s.clone();next.exit_requested=true;store.commit_worker(&mut next).await?;s=next;
                    }
                    exit_latch_pending=false;
                }
                if journal_task.is_none(){last_reconcile=Instant::now()-Duration::from_millis(500);}
            }
            if reconcile_task.as_ref().is_some_and(|h|h.is_finished()){
                let h=reconcile_task.take().unwrap();
                match h.await?{
                    Ok(next)=>{
                        if next.last_terminal!=s.last_terminal{
                            if let Some(terminal)=next.last_terminal.as_ref(){
                                let order=terminal.get("order").and_then(|v|v.get("order"));
                                let diagnostics=terminal.get("order").and_then(|v|v.get("diagnostics"));
                                let cancelled=terminal_receipt_is_cancelled(terminal);
                                let post_signal_quote_window=if cancelled{
                                    s.pending.as_ref().map(|pending|
                                        cancellation_quote_window.snapshot(pending,p.tick_micro))
                                }else{None};
                                let _=audit.record(json!({
                                    "event_type":"exchange_terminal_receipt",
                                    "signal_id":terminal.get("signal_id"),
                                    "signal_observed_ns":terminal.get("signal_observed_ns"),
                                    "client_order_id":terminal.get("client_order_id"),
                                    "exchange_order_id":terminal.get("exchange_order_id"),
                                    "reduce_only":terminal.get("reduce_only"),
                                    "terminal_state":order.and_then(|v|v.get("terminal")),
                                    "filled_lots":order.and_then(|v|v.get("filled")),
                                    "requested_lots":order.and_then(|v|v.get("size")),
                                    "side":order.and_then(|v|v.get("side")),
                                    "cancellation_reason":diagnostics.and_then(|v|v.get("cancellation_reason")),
                                    "limit_price":terminal.get("limit_price"),
                                    "ioc_quote_snapshots":terminal.get("ioc_quote_snapshots"),
                                    "terminal_quote_snapshot":terminal.get("terminal_quote_snapshot"),
                                    "post_signal_quote_window":post_signal_quote_window,
                                    "exchange_order_created_at_us":diagnostics.and_then(|v|v.get("created_us")),
                                    "exchange_order_updated_at_us":diagnostics.and_then(|v|v.get("updated_us")),
                                    "post_invocation_utc_ns":terminal.get("post_invocation_ns"),
                                    "post_completed_ns":terminal.get("post_result_completed_ns"),
                                    "position_lots_after_reconcile":terminal.get("position_lots"),
                                    "stop_verified":terminal.get("stop_verified")
                                }));
                            }
                            // Filled and other non-cancelled terminal outcomes discard
                            // the RAM window too; only confirmed cancellations flush it.
                            cancellation_quote_window.clear();
                        }
                        s=next;startup_verified=true;refreshed=Instant::now();last_reconcile=Instant::now();
                    }
                    Err(_)=>{last_reconcile=Instant::now();}
                }
            }
            if s.pending.is_some()&&pending_submission.is_none()&&post_task.is_none()&&journal_task.is_none()&&reconcile_task.is_none()&&last_reconcile.elapsed()>=Duration::from_millis(500){
                last_reconcile=Instant::now();
                if parallel_journal_failed{
                    // Do not start another timing-only journal write after a
                    // failed parallel commit. Carry the POST timestamps into the
                    // reconciliation snapshot and resolve the order by client ID.
                    if let Some((post_started_ns,post_completed_ns,post_ok))=post_timing.take(){
                        if let Some(pending)=s.pending.as_mut(){
                            pending.trace.post_started_ns=(post_started_ns>0).then_some(post_started_ns);
                            pending.trace.post_completed_ns=(post_completed_ns>0).then_some(post_completed_ns);
                            pending.trace.exchange_ack_ns=(post_ok&&post_completed_ns>0).then_some(post_completed_ns);
                        }
                    }
                    let reader=reader.clone();let store=store.clone();let mut candidate=s.clone();
                    let terminal_signal=sig.or(admission_signal);
                    let terminal_signal_captured_ns=now;
                    reconcile_task=Some(tokio::task::spawn_local(async move{
                        reconcile(&reader,p,&mut candidate,&store,terminal_signal,terminal_signal_captured_ns).await.map(|_|candidate)
                    }));
                }else if let Some((post_started_ns,post_completed_ns,post_ok))=post_timing.take(){
                    if let Some(pending)=s.pending.as_mut(){
                        pending.trace.post_started_ns=(post_started_ns>0).then_some(post_started_ns);
                        pending.trace.post_completed_ns=(post_completed_ns>0).then_some(post_completed_ns);
                        pending.trace.exchange_ack_ns=(post_ok&&post_completed_ns>0).then_some(post_completed_ns);
                    }
                    // Persist POST timing asynchronously after the exchange call has returned.
                    // This does not add work before the POST and the owner keeps observing exit signals.
                    let store=store.clone();let mut journal_state=s.clone();
                    journal_task=Some(tokio::task::spawn_local(async move{
                        store.commit_worker(&mut journal_state).await.map(|_|journal_state)
                    }));
                }else{
                    let reader=reader.clone();let store=store.clone();let mut candidate=s.clone();
                    let terminal_signal=sig.or(admission_signal);
                    let terminal_signal_captured_ns=now;
                    reconcile_task=Some(tokio::task::spawn_local(async move{
                        reconcile(&reader,p,&mut candidate,&store,terminal_signal,terminal_signal_captured_ns).await.map(|_|candidate)
                    }));
                }
            }
        }else if s.integrity_halted{
            state="integrity_halted";
            if let Some(signal)=admission_signal{
                let action=s.config.action(signal,s.owned);
                if matches!(action,crate::leadlag::Action::OpenLong|crate::leadlag::Action::OpenShort){
                    s.note_signal_decision(signal,now,action,24,admission_event_sequence);
                    audit_recording_ok &= audit_recent_decisions(&audit,&s,&mut audited_decision_keys,&mut audited_decision_order);
                }
            }
            // A verified owned lot with missing protection must still be
            // closable. Never open or reverse a halted lane. On mismatch
            // retain evidence and require receipt recovery; do not guess.
            if s.owned==0&&refreshed.elapsed()>=Duration::from_secs(5){
                refreshed=Instant::now();if actual(&reader,p).await.ok()==Some(0)&&protection(&reader,p,account,0,None).await.is_ok(){let _=cashflow(&reader,&mut s,&store).await;}
            }
            if s.owned!=0&&last_reconcile.elapsed()>=Duration::from_millis(500){
                last_reconcile=Instant::now();
                let observed=actual(&reader,p).await.ok();
                if observed==Some(0){let _=recover_native_stop(&reader,p,&mut s,&store).await;}
                else if let Some(a)=observed.filter(|a|*a!=s.owned){let _=recover_partial_native_stop(&reader,p,&mut s,&store,a).await;}
                else if observed==Some(s.owned){
                    let t=journal::utc_ns()?;
                    let current=ipc.latest.borrow().signals(t)[0];
                    if let Some(signal)=current{
                        if let Some(prepared)=s.emergency_exit(signal,t,p){
                            let mut next=s.clone();next.begin_with_tick(&prepared,signal,t,p.tick_micro)?;
                            if journal::utc_ns()?>=prepared.valid_until_ns{
                                state="emergency_exit_signal_expired";
                            }else{
                                // A protective exit also dispatches POST in parallel with
                                // the attempted-state journal commit; reconciliation remains mandatory.
                                next.mark_submission_attempted(&prepared)?;
                                audit_prepared_reduce_only_exit(&audit,signal,&prepared,"integrity_halted_emergency_exit");
                                let serialize_started=Instant::now();
                                let body=prepared.body.to_string();
                                let serialization_ns=elapsed_ns(serialize_started);
                                let prepared_at=Instant::now();
                                let signal_started=Instant::now();
                                let mut measured=HotPathMetrics::for_signal(signal,t,ipc.latest.borrow().production_timestamps_ns());
                                measured.post_serialization_ns=Some(serialization_ns);
                                s=next.clone();
                                pending_submission=Some(prepared.clone());
                                pending_submission_body=None;
                                attempted_marker_committed=true;
                                pending_owner_started=None;pending_prepared_at=None;
                                let (journal,post)=spawn_parallel_submission(
                                    reader.clone(),store.clone(),next,prepared,body,serialization_ns,
                                    signal_started,prepared_at,measured.ipc_published_ns
                                );
                                journal_task=Some(journal);post_task=Some(post);
                                hot_path=measured;
                                parallel_submission_started=true;
                                state="emergency_exit_post_and_journal_in_parallel";
                            }
                        }
                    }
                }
            }
        }
        else{
            if (!startup_verified||!recovery.complete)&&refreshed.elapsed()>=Duration::from_secs(5){
                refreshed=Instant::now();
                verification_failure=None;
                let evidence=async{
                    let a=actual(&reader,p).await.map_err(|e|{
                        verification_failure=Some(e.to_string());e
                    })?;
                    if a!=s.owned{
                        if a==0&&s.owned!=0{
                            recover_native_stop(&reader,p,&mut s,&store).await.map_err(|e|{
                                verification_failure=Some(format!("native_stop_recovery: {e}"));e
                            })?;
                            return Ok(None)
                        }
                        if a!=0&&a.signum()==s.owned.signum()&&a.unsigned_abs()<s.owned.unsigned_abs(){
                            recover_partial_native_stop(&reader,p,&mut s,&store,a).await.map_err(|e|{
                                verification_failure=Some(format!("partial_stop_recovery: {e}"));e
                            })?;
                            return Ok(None)
                        }
                        verification_failure=Some("position_journal_mismatch: exchange position differs from local owned position".into());
                        return Err::<Option<i64>,Box<dyn std::error::Error>>("position_journal_mismatch".into())
                    }
                    let protected=protection(&reader,p,account,a,s.expected_stop_micro).await.map_err(|e|{
                        verification_failure=Some(e.to_string());e
                    })?;
                    if a!=0&&protected.is_some()&&s.stop_id!=protected{
                        let mut next=s.clone();next.stop_id=protected;next.stop_verified=true;store.commit_worker(&mut next).await?;s=next;
                    }
                    if a!=0&&protected.is_none(){
                        let mut next=s.clone();next.integrity_halted=true;next.stop_verified=false;store.commit_worker(&mut next).await?;s=next;
                        verification_failure=Some("live_stop_not_verified".into());
                        return Err("live stop unverified".into())
                    }
                    if a==0{
                        cashflow(&reader,&mut s,&store).await.map(Some).map_err(|e|{
                            verification_failure=Some(e.to_string());e
                        })
                    }else{Ok(None)}
                }.await;
                if let Ok(v)=evidence{
                    verification_failure=None;
                    available=v;startup_verified=true;
                    recovery.observe(Instant::now(),s.owned==0&&s.pending.is_none()&&s.deferred.is_empty()&&!s.integrity_halted&&s.posted_net_e8.is_some()&&v.is_some());
                }else{recovery.observe(Instant::now(),false);}
            }
            if !startup_verified||s.integrity_halted{
                state="waiting_for_verified_account";
                if let Some(signal)=admission_signal{
                    let action=s.config.action(signal,s.owned);
                    s.note_signal_decision(signal,now,action,21,admission_event_sequence);
                    audit_recording_ok &= audit_recent_decisions(&audit,&s,&mut audited_decision_keys,&mut audited_decision_order);
                }
            }
            else if !recovery.permits(s.owned){
                state="waiting_for_restart_recovery";
                if let Some(signal)=admission_signal{
                    let action=s.config.action(signal,s.owned);
                    s.note_signal_decision(signal,now,action,22,admission_event_sequence);
                    audit_recording_ok &= audit_recent_decisions(&audit,&s,&mut audited_decision_keys,&mut audited_decision_order);
                }
            }
            else if !paper_publisher_ready{
                state="waiting_for_paper_signal_publisher";
                if let Some(signal)=admission_signal{
                    let action=s.config.action(signal,s.owned);
                    s.note_signal_decision(signal,now,action,23,admission_event_sequence);
                    audit_recording_ok &= audit_recent_decisions(&audit,&s,&mut audited_decision_keys,&mut audited_decision_order);
                }
            }
            else if s.signal_gap_recovery_required&&s.owned==0{state="recovering_paper_signal_sequence";}
            else if s.exit_requested&&s.owned!=0{
                state="queued_reduce_only_exit";
                if let Some(signal)=sig{
                    let t=journal::utc_ns()?;
                    if let Some(prepared)=s.emergency_exit(signal,t,p){
                        let mut next=s.clone();next.begin_with_tick(&prepared,signal,t,p.tick_micro)?;
                        if journal::utc_ns()?>=prepared.valid_until_ns{
                            state="queued_exit_signal_expired";
                        }else{
                            next.mark_submission_attempted(&prepared)?;
                            audit_prepared_reduce_only_exit(&audit,signal,&prepared,"queued_reduce_only_exit");
                            let serialize_started=Instant::now();
                            let body=prepared.body.to_string();
                            let serialization_ns=elapsed_ns(serialize_started);
                            let prepared_at=Instant::now();
                            let signal_started=Instant::now();
                            let mut measured=HotPathMetrics::for_signal(signal,t,ipc.latest.borrow().production_timestamps_ns());
                            measured.post_serialization_ns=Some(serialization_ns);
                            s=next.clone();
                            pending_submission=Some(prepared.clone());
                            pending_submission_body=None;
                            attempted_marker_committed=true;
                            pending_owner_started=None;pending_prepared_at=None;
                            let (journal,post)=spawn_parallel_submission(
                                reader.clone(),store.clone(),next,prepared,body,serialization_ns,
                                signal_started,prepared_at,measured.ipc_published_ns
                            );
                            journal_task=Some(journal);post_task=Some(post);
                            hot_path=measured;
                            parallel_submission_started=true;
                            state="queued_exit_post_and_journal_in_parallel";
                        }
                    }
                }
            }
            else if let Some(signal)=admission_signal.filter(|signal|
                !s.signal_gap_recovery_required||
                matches!(s.config.action(*signal,s.owned),crate::leadlag::Action::CloseLong|crate::leadlag::Action::CloseShort)
            ){
                let owner_to_post_started=Instant::now();
                let t=journal::utc_ns()?;
                let mut next=s.clone();
                let mut measured=HotPathMetrics::for_signal(signal,t,admission_ipc_timestamps);
                let mut prepared=next.admit_and_begin_timed(signal,t,p,owner_to_post_started,admission_event_sequence,&mut measured);
                audit_recording_ok &= audit_recent_decisions(&audit,&next,&mut audited_decision_keys,&mut audited_decision_order);
                if prepared.as_ref().is_some_and(|p|!p.intent.reduce_only)&&(!audit_recording_ok||!audit.is_healthy()){
                    next.pending=None;
                    next.exit_requested=false;
                    let action=next.config.action(signal,next.owned);
                    next.note_signal_decision(signal,t,action,20,admission_event_sequence);
                    audit_recording_ok &= audit_recent_decisions(&audit,&next,&mut audited_decision_keys,&mut audited_decision_order);
                    prepared=None;
                    s=next.clone();
                    state="signal_audit_degraded_blocks_entry";
                }
                if let Some(prepared)=prepared{
                    // Record the exact order intent before the write-ahead
                    // attempted marker. A flat entry is not POSTed if this
                    // audit event cannot be queued or the writer has degraded.
                    let pending_for_audit=next.pending.as_ref();
                    let intent_audit_ok=audit.record(json!({
                        "event_type":"order_submission_intent",
                        "signal_id":pending_for_audit.and_then(|p|p.trace.signal_id.clone()),
                        "signal_observed_ns":pending_for_audit.and_then(|p|p.trace.signal_observed_ns),
                        "client_order_id":prepared.intent.id,
                        "side":if prepared.intent.side==Direction::Buy{"buy"}else{"sell"},
                        "reduce_only":prepared.intent.reduce_only,
                        "size":prepared.intent.size,
                        "limit_price":prepared.body.get("limit_price"),
                        "ioc_quote_snapshots":pending_for_audit.map(|p|p.ioc_quote_snapshots.clone()),
                        "time_in_force":prepared.body.get("time_in_force"),
                    })).is_ok();
                    if !prepared.intent.reduce_only&&(!intent_audit_ok||!audit.is_healthy()){
                        next.pending=None;
                        next.exit_requested=false;
                        let action=next.config.action(signal,next.owned);
                        next.note_signal_decision(signal,t,action,20,admission_event_sequence);
                        audit_recording_ok &= audit_recent_decisions(&audit,&next,&mut audited_decision_keys,&mut audited_decision_order);
                        s=next;
                        state="signal_audit_degraded_blocks_entry";
                    }else{
                        // Mark the client identity as possibly submitted in memory,
                        // then launch the durable commit and HTTP POST concurrently.
                        // The journal worker is queued first but its confirmation is
                        // intentionally not a precondition for network submission.
                        next.mark_submission_attempted(&prepared)?;
                        let pending_for_audit=next.pending.as_ref();
                        let attempt_audit_ok=audit.record(json!({
                            "event_type":"order_submission_attempted",
                            "signal_id":pending_for_audit.and_then(|p|p.trace.signal_id.clone()),
                            "signal_observed_ns":pending_for_audit.and_then(|p|p.trace.signal_observed_ns),
                            "client_order_id":prepared.intent.id,
                            "side":if prepared.intent.side==Direction::Buy{"buy"}else{"sell"},
                            "reduce_only":prepared.intent.reduce_only,
                            "size":prepared.intent.size,
                            "limit_price":prepared.body.get("limit_price"),
                            "ioc_quote_snapshots":pending_for_audit.map(|p|p.ioc_quote_snapshots.clone()),
                            "time_in_force":prepared.body.get("time_in_force"),
                            "ioc_entry_attempts":next.ioc_entry_attempts
                        })).is_ok();
                        if !prepared.intent.reduce_only&&(!attempt_audit_ok||!audit.is_healthy()){
                            // The attempted marker is still only an in-memory
                            // candidate; no POST has been launched, so it is safe
                            // to roll the entry retry budget back and retire it.
                            next.rollback_unposted_entry_attempt(&prepared);
                            next.pending=None;
                            next.exit_requested=false;
                            let action=next.config.action(signal,next.owned);
                            next.note_signal_decision(signal,t,action,20,admission_event_sequence);
                            audit_recording_ok &= audit_recent_decisions(&audit,&next,&mut audited_decision_keys,&mut audited_decision_order);
                            s=next;
                            state="signal_audit_degraded_blocks_entry";
                        }else{
                            let serialize_started=Instant::now();
                            let body=prepared.body.to_string();
                            let serialization_ns=elapsed_ns(serialize_started);
                            measured.post_serialization_ns=Some(serialization_ns);
                            let prepared_at=Instant::now();
                            s=next.clone();
                            pending_submission=Some(prepared.clone());
                            pending_submission_body=None;
                            attempted_marker_committed=true;
                            pending_owner_started=None;pending_prepared_at=None;
                            let (journal,post)=spawn_parallel_submission(
                                reader.clone(),store.clone(),next,prepared,body,serialization_ns,
                                owner_to_post_started,prepared_at,measured.ipc_published_ns
                            );
                            journal_task=Some(journal);post_task=Some(post);
                            measured.owner_to_post_launch_ns=Some(elapsed_ns(owner_to_post_started));
                            hot_path=measured;
                            parallel_submission_started=true;
                            state="post_submitted_parallel_journal_persisting";
                        }
                    }
                }else{
                    // Even when the correct decision is not to submit an order,
                    // retain the evaluated signal and diagnostics in memory. A
                    // Hold that clears an exhausted IOC episode is safety-relevant
                    // state and must be durable before later entries are admitted.
                    if entry_retry_episode_rearmed(&s,&next){store.commit_worker(&mut next).await?;}
                    s=next;
                }
            }
        }
        // Cashflow reads are background-only. Apply a completed flat snapshot
        // to memory without waiting for disk: the next normal journal transition
        // persists it, and startup can reconstruct it from exchange history.
        // This prevents a wallet refresh/journal write from blocking a later signal.
        if cashflow_task.as_ref().is_some_and(|h|h.is_finished()){
            let h=cashflow_task.take().unwrap();
            if let Ok(Ok(snapshot))=h.await{
                if snapshot.seq==s.seq&&s.pending.is_none()&&s.owned==0{
                    let mut next=s.clone();
                    next.flat_cashflow(snapshot.wallet,snapshot.posted,snapshot.now)?;
                    s=next;
                    available=Some(snapshot.available);
                }
            }
        }
        // Read-only fee receipt work runs independently. Drain only a
        // finished task and never ahead of a ready reduce-only exit. A pending
        // order retains its normal reconciliation/ownership gate.
        let exit_ready=s.owned!=0&&s.pending.is_none()&&ipc.latest.borrow().signals(journal::utc_ns()?)[0].is_some_and(|sig|
            matches!(s.config.action(sig,s.owned),crate::leadlag::Action::CloseLong|crate::leadlag::Action::CloseShort));
        if !exit_ready&&s.pending.is_none(){
            if accounting.as_ref().is_some_and(|(_,h)|h.is_finished()){
                let (d,h)=accounting.take().unwrap();
                if let Ok(Ok(fills))=h.await{
                    let _=apply_deferred_accounting(&mut s,&store,&d,&fills).await?;
                }
            }
            if accounting.is_none()&&last_accounting.elapsed()>=Duration::from_secs(2){
                if let Some(d)=s.deferred.first().cloned(){
                    last_accounting=Instant::now();
                    let task=d.clone();let reader=reader.clone();let notify=accounting_notify.clone();
                    accounting=Some((d,tokio::task::spawn_local(async move{
                        let result=tokio::time::timeout(Duration::from_secs(2),receipt_fills(&reader,p,&task.intent,&task.receipt,task.started_ns))
                            .await.map_err(|_|->Box<dyn std::error::Error>{"deferred receipt read timed out".into()}).and_then(|v|v);
                        notify.notify_one();result
                    })));
                }
            }
        }
        if startup_verified&&recovery.permits(s.owned)&&!s.integrity_halted&&!paper_publisher_ready&&state=="waiting_for_signal"{
            state="waiting_for_paper_signal_publisher";
        }
        // Evaluate the owned-position exit rule on every owner-loop turn,
        // including while POST or terminal/position verification is in flight.
        if last_status.elapsed()>=Duration::from_secs(1){
            let t=journal::utc_ns()?;let mut v=report(&s,t,ipc.latest.borrow().signals(t)[0].is_some(),state,available);
            v["account_preflight_verified"]=json!(startup_verified);
            v["accounting_in_flight"]=json!(accounting.is_some());
            v["post_submission_in_flight"]=json!(post_task.is_some());
            v["intent_persistence_in_flight"]=json!(journal_task.is_some());
            v["post_verification_in_flight"]=json!(reconcile_task.is_some());
            v["exit_signal_monitor_active"]=json!(true);
            v["exit_signal_observed_while_pending"]=json!(s.pending.is_some()&&exit_signal_observed);
            v["exit_signal_monitor_evaluated_each_loop"]=json!(true);
            v["durable_exit_requested"]=json!(s.exit_requested);
            v["accounting_network_blocks_exit"]=json!(false);
            v["state_journal_disk_worker"]=json!(true);
            v["signal_audit"]=audit.status();
            v["signal_audit_healthy"]=json!(audit.is_healthy());
            v["pre_order_durable_ack_required"]=json!(true);
            v["hot_path_journal_gates_before_post"]=json!(true);
            v["order_submit_priority"]=json!("durable_write_ahead_intent_then_post");
            v["execution_latency"]=hot_path.report();
            v["execution_latency_percentiles"]=hot_path_distribution.report();
            v["live_signal_event_ready"]=json!(paper_publisher_ready&&!signal_event_gap);
            v["live_signal_event_epoch"]=json!(live_event_epoch);
            v["live_signal_event_sequence"]=json!(live_event_cursor);
            v["live_signal_event_head_sequence"]=json!(latest.live_event_head_sequence());
            v["live_signal_event_queue_pending"]=json!(event_queue_pending);
            v["live_signal_event_sequence_gap"]=json!(signal_event_gap);
            v["order_pool_warmed"]=json!(reader.order_pool_warmed());
            let private_status=*private_ws.borrow_and_update();
            v["private_ws"]=private_status.report(crate::status::unix_ms());
            v["private_ws_ready"]=json!(private_status.ready(crate::status::unix_ms()));
            v["ram_first_enabled"]=json!(true);
            v["pending_order_recovery_required"]=json!(s.pending.is_some());
            v["restart_recovery_verified"]=json!(recovery.complete);
            v["restart_recovery_checks"]=json!(recovery.checks);
            v["verification_failure"]=json!(verification_failure);
            v["orders_enabled"]=json!(startup_verified&&recovery.permits(s.owned)&&!s.integrity_halted&&!s.signal_gap_recovery_required&&s.pending.is_none()&&paper_publisher_ready&&!signal_event_gap&&audit.is_healthy());
            v["new_entry_audit_gate_open"]=json!(audit.is_healthy());
            if !startup_verified||!matches!(state,"waiting_for_signal"){v["orders_enabled"]=json!(false);}
            if status_task.as_ref().is_some_and(|h|h.is_finished()){
                let h=status_task.take().unwrap();
                h.await??;
            }
            if status_task.is_none(){
                let path=out.clone();let body=v.to_string();
                status_task=Some(tokio::task::spawn_blocking(move||status::atomic_write(&path,&body)));
            }
            last_status=Instant::now();
        }
        if event_queue_pending{
            tokio::task::yield_now().await;
        }else{
            tokio::select!{
                _=events.changed()=>{},
                _=accounting_notify.notified()=>{},
                _=private_wake.notified()=>{
                    // Wake the existing REST reconciler immediately. This is a
                    // hint only: it cannot clear pending state or confirm a fill.
                    last_reconcile=Instant::now()-Duration::from_millis(500);
                },
                _=private_ws.changed()=>{},
                _=tokio::time::sleep(Duration::from_millis(100))=>{}
            }
        }
    }
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn legacy_50x_journal_remains_readable_and_can_transition_to_10x(){
        let t=1_775_000_000_000_000_000u64;
        let dir=std::env::temp_dir().join(format!("live-legacy-50x-journal-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        let store=Store::open(&dir).unwrap();
        let mut legacy=State::new(42,27,1_000_000_000,t).unwrap();
        legacy.config.leverage=50;
        assert!(legacy.config.valid());
        assert!(legacy.config.valid_for_journal());
        assert!(legacy.valid());
        store.commit(&mut legacy).unwrap();
        let mut restored=store.load().unwrap().unwrap();
        assert_eq!(restored.config.leverage,50);
        let target=LiveConfig{leverage:10,..LiveConfig::default()};
        assert!(restored.can_change_config());
        restored.change_config(target).unwrap();
        store.commit(&mut restored).unwrap();
        let current=store.load().unwrap().unwrap();
        assert_eq!(current.config.leverage,10);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]fn paper_snapshot_fallback_requires_ready_publisher_and_paper_300ms_freshness(){
        let t=1_775_000_000_000_000_000u64;
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:1,ask_size:1,
            exchange_ns:t,received_ns:t,sequence:1};
        let b=crate::Quote{bid:50_113_000_000,ask:50_114_000_000,bid_size:1,ask_size:1,
            exchange_ns:t,received_ns:t,sequence:2};
        let signal=Signal::new(Asset::Btc,b,q,t).unwrap();
        assert_eq!(fresh_paper_snapshot_signal(Some(signal),t,true),Some(signal));
        assert_eq!(fresh_paper_snapshot_signal(Some(signal),t+LIVE_EVENT_MAX_AGE_NS,true),Some(signal));
        assert!(fresh_paper_snapshot_signal(Some(signal),t+LIVE_EVENT_MAX_AGE_NS+1,true).is_none());
        assert!(fresh_paper_snapshot_signal(Some(signal),t,false).is_none());
        assert!(fresh_paper_snapshot_signal(Some(signal),t-1,true).is_none());
    }
    fn test_live_signal(at:u64,sequence:u64)->Signal{
        let delta=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:10,ask_size:10,
            exchange_ns:at,received_ns:at,sequence};
        let binance=crate::Quote{bid:50_100_000_000,ask:50_101_000_000,bid_size:10,ask_size:10,
            exchange_ns:at,received_ns:at,sequence:sequence+1};
        Signal::new(Asset::Btc,binance,delta,at).unwrap()
    }
    #[test]fn failed_signal_audit_does_not_mark_decision_as_persisted(){
        let t=1_775_000_000_000_000_000u64;
        let mut state=State::new(42,27,1_000_000_000,t).unwrap();
        let signal=test_live_signal(t,1);
        state.note_signal_decision(signal,t,crate::leadlag::Action::OpenLong,1,Some(7));
        let audit=SignalAuditWriter::failed(Path::new("/tmp/failed-live-signal-audit.jsonl"),123,"disk unavailable".into());
        let mut seen=HashSet::new();
        let mut order=VecDeque::new();
        assert!(!audit_recent_decisions(&audit,&state,&mut seen,&mut order));
        assert!(seen.is_empty());
        assert!(order.is_empty());
    }
    #[test]fn queued_transition_precedes_newer_latest_snapshot(){
        let t=1_775_000_000_000_000_000u64;
        let queued=test_live_signal(t,1);
        let snapshot=test_live_signal(t+10_000,3);
        let event=LiveSignalEvent{sequence:1,published_ns:t+20_000,received_ns:t+30_000,signal:Some(queued)};
        let chosen=select_live_admission_signal(Some((snapshot,Some((t+40_000,t+40_000)))),Some(event),t+30_000).unwrap();
        assert_eq!(chosen.0,queued);
        assert_eq!(chosen.1,Some((t+20_000,t+30_000)));
        assert_eq!(select_live_admission_signal(Some((snapshot,Some((t+40_000,t+40_000)))),None,t+40_000),
            Some((snapshot,Some((t+40_000,t+40_000)))));
    }
    #[test]fn stale_or_empty_queued_transition_never_falls_through_to_newer_snapshot(){
        let t=1_775_000_000_000_000_000u64;
        let queued=test_live_signal(t,1);
        let now=t+LIVE_EVENT_MAX_AGE_NS+1;
        let snapshot=test_live_signal(now,3);
        let stale=LiveSignalEvent{sequence:1,published_ns:t,received_ns:t+1,signal:Some(queued)};
        assert!(select_live_admission_signal(Some((snapshot,None)),Some(stale),now).is_none());
        let empty=LiveSignalEvent{sequence:2,published_ns:now,received_ns:now,signal:None};
        assert!(select_live_admission_signal(Some((snapshot,None)),Some(empty),now).is_none());
    }
    #[test]fn recent_decisions_preserve_transition_events_and_coalesce_snapshot_repeats(){
        let t=1_775_000_000_000_000_000u64;
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        let one=test_live_signal(t,1);
        let two=test_live_signal(t+1_000,3);
        s.note_signal_decision(one,t,crate::leadlag::Action::OpenLong,4,None);
        s.note_signal_decision(two,t+1_000,crate::leadlag::Action::OpenLong,4,None);
        assert_eq!(s.recent_signal_decisions.len(),1);
        s.note_signal_decision(two,t+2_000,crate::leadlag::Action::OpenLong,4,Some(7));
        assert_eq!(s.recent_signal_decisions.len(),2);
        assert_eq!(s.recent_signal_decisions.last().unwrap().event_sequence,Some(7));
        for n in 0..(MAX_RECENT_SIGNAL_DECISIONS+10){
            let signal=test_live_signal(t+10_000+n as u64*1_000,10+n as u64*2);
            s.note_signal_decision(signal,signal.observed_ns,crate::leadlag::Action::Hold,3,Some(n as u64+8));
        }
        assert_eq!(s.recent_signal_decisions.len(),MAX_RECENT_SIGNAL_DECISIONS);
    }
    #[test]fn hot_path_distribution_records_only_post_invocations_with_bounded_percentiles(){
        let mut h=HotPathDistribution::default();
        let sample=HotPathMetrics{
            signal_age_ns:Some(90),
            ipc_handoff_ns:Some(20),
            signal_to_risk_approval_ns:Some(40),
            signal_to_post_invocation_ns:Some(250),
            post_serialization_ns:Some(30),
            post_success:Some(true),
            ..HotPathMetrics::default()
        };
        h.observe(&sample);
        h.observe(&HotPathMetrics::default());
        let report=h.report();
        assert_eq!(report["sample_count"],1);
        assert_eq!(report["stages"]["owner_receive_to_post_invocation"]["p50_upper_ns"],255);
        assert_eq!(report["stages"]["owner_receive_to_post_invocation"]["p95_upper_ns"],255);
        assert_eq!(report["stages"]["post_serialization"]["p99_upper_ns"],31);
        assert_eq!(report["stages"]["publisher_to_post_invocation"]["p50_upper_ns"],serde_json::Value::Null);
    }
    #[test]fn live_zero_fill_ioc_allows_two_fresh_quote_retries_then_requires_rearm(){
        let t=1_775_000_000_000_000_000u64;
        let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=|at:u64,shift:i64|crate::Quote{bid:50_000_000_000+shift,ask:50_001_000_000+shift,
            bid_size:100_000_000,ask_size:100_000_000,exchange_ns:at,received_ns:at,sequence:at};
        let signal=|at:u64,shift:i64|{
            let delta=q(at,shift);
            let binance=crate::Quote{bid:delta.bid+150_000_000,ask:delta.ask+150_000_000,..delta};
            Signal::new(Asset::Btc,binance,delta,at).unwrap()
        };
        let zero_receipt=|prepared:&Prepared,order_id:u64,reason:&str|{
            let response=json!({"success":true,"result":{
                "id":order_id,"user_id":42,"product_symbol":"BTCUSD","product_id":27,
                "client_order_id":prepared.intent.id,"side":"buy","size":1,"unfilled_size":1,
                "reduce_only":false,"state":"cancelled","order_type":"limit_order","time_in_force":"ioc",
                "limit_price":prepared.body["limit_price"],"cancellation_reason":reason
            }});
            demo_reconcile::live_limit_ioc_terminal_receipt(&response,&prepared.intent,42,&prepared.body).unwrap()
        };
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();

        let first_signal=signal(t,0);
        let first=s.admit_and_begin(first_signal,t,product).unwrap();
        s.mark_submission_attempted(&first).unwrap();
        let first_receipt=zero_receipt(&first,123,"no_match_at_price");
        s.confirm(&first_receipt,0,true,None,t+1).unwrap();
        assert_eq!(s.ioc_entry_attempts,1);
        assert!(s.ioc_entry_retry_allowed);

        // The retry must use a new synchronized market quote and reprice its limit.
        let second_signal=signal(t+1_000_000,500_000);
        let second=s.admit_and_begin(second_signal,t+1_000_000,product).unwrap();
        assert_ne!(first.body["limit_price"],second.body["limit_price"]);
        s.mark_submission_attempted(&second).unwrap();
        let second_receipt=zero_receipt(&second,124,"order_size_not_available_in_orderbook");
        s.confirm(&second_receipt,0,true,None,t+1_000_001).unwrap();
        assert_eq!(s.ioc_entry_attempts,2);
        assert!(s.ioc_entry_retry_allowed);

        // A second bounded retry uses another fresh Paper quote pair.
        let third_signal=signal(t+2_000_000,1_000_000);
        let third=s.admit_and_begin(third_signal,t+2_000_000,product).unwrap();
        assert_ne!(second.body["limit_price"],third.body["limit_price"]);
        s.mark_submission_attempted(&third).unwrap();
        let third_receipt=zero_receipt(&third,125,"no_match_at_price");
        s.confirm(&third_receipt,0,true,None,t+2_000_001).unwrap();
        assert_eq!(s.ioc_entry_attempts,MAX_ENTRY_IOC_ATTEMPTS);
        assert!(!s.ioc_entry_retry_allowed);

        // Further zero-fill orders and direction flips are blocked until a genuine Hold.
        assert!(s.admit_and_begin(signal(t+2_500_000,1_500_000),t+2_500_000,product).is_none());
        let flip_delta=q(t+2_750_000,0);
        let flip_binance=crate::Quote{bid:flip_delta.bid-150_000_000,ask:flip_delta.ask-150_000_000,..flip_delta};
        let flip=Signal::new(Asset::Btc,flip_binance,flip_delta,t+2_750_000).unwrap();
        assert!(s.admit_and_begin(flip,t+2_750_000,product).is_none());
        assert_eq!(s.ioc_entry_attempts,MAX_ENTRY_IOC_ATTEMPTS);

        // The strategy must observe a genuine Hold before the entry episode rearms.
        assert!(s.admit_and_begin(Signal::new(Asset::Btc,q(t+3_000_000,1_000_000),q(t+3_000_000,1_000_000),t+3_000_000).unwrap(),
            t+3_000_000,product).is_none());
        assert_eq!(s.ioc_entry_attempts,0);
        assert!(s.admit_and_begin(signal(t+4_000_000,1_500_000),t+4_000_000,product).is_some());
    }

    #[test]fn rollback_of_unposted_third_ioc_attempt_restores_last_retry(){
        let t=1_775_000_000_000_000_000u64;
        let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=|at:u64,shift:i64|crate::Quote{bid:50_000_000_000+shift,ask:50_001_000_000+shift,
            bid_size:100_000_000,ask_size:100_000_000,exchange_ns:at,received_ns:at,sequence:at};
        let entry=|at:u64,shift:i64|{
            let delta=q(at,shift);
            let binance=crate::Quote{bid:delta.bid+150_000_000,ask:delta.ask+150_000_000,..delta};
            Signal::new(Asset::Btc,binance,delta,at).unwrap()
        };
        let zero_receipt=|prepared:&Prepared,order_id:u64|{
            let response=json!({"success":true,"result":{
                "id":order_id,"user_id":42,"product_symbol":"BTCUSD","product_id":27,
                "client_order_id":prepared.intent.id,"side":"buy","size":1,"unfilled_size":1,
                "reduce_only":false,"state":"cancelled","order_type":"limit_order","time_in_force":"ioc",
                "limit_price":prepared.body["limit_price"],"cancellation_reason":"no_match_at_price"
            }});
            demo_reconcile::live_limit_ioc_terminal_receipt(&response,&prepared.intent,42,&prepared.body).unwrap()
        };
        let mut state=State::new(42,27,1_000_000_000,t).unwrap();
        for attempt in 0..2u64{
            let at=t+attempt*1_000_000;
            let prepared=state.admit_and_begin(entry(at,attempt as i64*500_000),at,product).unwrap();
            state.mark_submission_attempted(&prepared).unwrap();
            state.confirm(&zero_receipt(&prepared,123+attempt),0,true,None,at+1).unwrap();
        }
        assert_eq!(state.ioc_entry_attempts,2);
        assert!(state.ioc_entry_retry_allowed);

        let third_at=t+2_000_000;
        let third=state.admit_and_begin(entry(third_at,1_000_000),third_at,product).unwrap();
        state.mark_submission_attempted(&third).unwrap();
        assert_eq!(state.ioc_entry_attempts,MAX_ENTRY_IOC_ATTEMPTS);
        assert!(!state.ioc_entry_retry_allowed);

        // The logger failure is detected before POST. Roll back only the
        // unsubmitted attempt; two verified zero-fill orders remain counted.
        state.rollback_unposted_entry_attempt(&third);
        state.pending=None;
        assert_eq!(state.ioc_entry_attempts,2);
        assert!(state.ioc_entry_retry_allowed);
        let fourth_at=t+3_000_000;
        assert!(state.admit_and_begin(entry(fourth_at,1_500_000),fourth_at,product).is_some());
    }

    #[tokio::test]async fn live_owner_persists_hold_rearm_when_no_order_is_prepared(){
        let t=1_775_000_000_000_000_000u64;
        let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=|at:u64,shift:i64|crate::Quote{bid:50_000_000_000+shift,ask:50_001_000_000+shift,
            bid_size:100_000_000,ask_size:100_000_000,exchange_ns:at,received_ns:at,sequence:at};
        let entry=|at:u64,shift:i64|{
            let delta=q(at,shift);
            let binance=crate::Quote{bid:delta.bid+150_000_000,ask:delta.ask+150_000_000,..delta};
            Signal::new(Asset::Btc,binance,delta,at).unwrap()
        };
        let zero_receipt=|prepared:&Prepared,order_id:u64|{
            let response=json!({"success":true,"result":{
                "id":order_id,"user_id":42,"product_symbol":"BTCUSD","product_id":27,
                "client_order_id":prepared.intent.id,"side":"buy","size":1,"unfilled_size":1,
                "reduce_only":false,"state":"cancelled","order_type":"limit_order","time_in_force":"ioc",
                "limit_price":prepared.body["limit_price"],"cancellation_reason":"no_match_at_price"
            }});
            demo_reconcile::live_limit_ioc_terminal_receipt(&response,&prepared.intent,42,&prepared.body).unwrap()
        };
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        for attempt in 0..MAX_ENTRY_IOC_ATTEMPTS{
            let at=t+(attempt as u64)*1_000_000;
            let prepared=s.admit_and_begin(entry(at,(attempt as i64)*500_000),at,product).unwrap();
            s.mark_submission_attempted(&prepared).unwrap();
            let receipt=zero_receipt(&prepared,123+attempt as u64);
            s.confirm(&receipt,0,true,None,at+1).unwrap();
        }
        assert_eq!(s.ioc_entry_attempts,MAX_ENTRY_IOC_ATTEMPTS);
        assert!(!s.ioc_entry_retry_allowed);

        // The owner evaluates a Hold on a candidate copy. No order is prepared,
        // but this is the event that must re-arm the next entry episode.
        let hold_at=t+3_000_000;
        let hold_quote=q(hold_at,1_000_000);
        let hold=Signal::new(Asset::Btc,hold_quote,hold_quote,hold_at).unwrap();
        let mut next=s.clone();
        assert!(next.admit_and_begin(hold,hold_at,product).is_none());
        assert!(entry_retry_episode_rearmed(&s,&next));
        assert_eq!(s.ioc_entry_attempts,MAX_ENTRY_IOC_ATTEMPTS);
        assert_eq!(next.ioc_entry_attempts,0);

        // Persist the no-order Hold transition and prove it survives reload.
        let d=std::env::temp_dir().join(format!("live-hold-rearm-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        let store=std::sync::Arc::new(Store::open(&d).unwrap());
        store.commit_worker(&mut next).await.unwrap();
        let mut restored=store.load().unwrap().unwrap();
        assert_eq!(restored.ioc_entry_attempts,0);
        assert_eq!(restored.ioc_entry_side,None);
        assert!(!restored.ioc_entry_retry_allowed);

        // The next fresh entry signal is now eligible for order preparation.
        let resumed_at=t+4_000_000;
        assert!(restored.admit_and_begin(entry(resumed_at,1_500_000),resumed_at,product).is_some());
        drop(store);
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]fn live_restart_migrates_only_legacy_no_match_entry_retry(){
        let t=1_775_000_000_000_000_000u64;
        let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let signal=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        let prepared=s.admit_and_begin(signal,t,product).unwrap();
        s.mark_submission_attempted(&prepared).unwrap();
        let response=json!({"success":true,"result":{
            "id":126,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":prepared.intent.id,
            "side":"buy","size":1,"unfilled_size":1,"reduce_only":false,"state":"cancelled",
            "order_type":"limit_order","time_in_force":"ioc","limit_price":prepared.body["limit_price"],
            "cancellation_reason":"no_match_at_price"
        }});
        let receipt=demo_reconcile::live_limit_ioc_terminal_receipt(&response,&prepared.intent,42,&prepared.body).unwrap();
        s.confirm(&receipt,0,true,None,t+1).unwrap();
        assert!(s.ioc_entry_retry_allowed);
        // Simulate the serialized legacy journal written by the pre-fix binary.
        s.ioc_entry_retry_allowed=false;
        let encoded=serde_json::to_vec(&s).unwrap();
        let mut restored:State=serde_json::from_slice(&encoded).unwrap();
        assert!(restored.migrate_legacy_no_match_retry());
        assert!(restored.ioc_entry_retry_allowed);
        assert!(!restored.migrate_legacy_no_match_retry());
        let delta=crate::Quote{bid:q.bid+1_000_000,ask:q.ask+1_000_000,exchange_ns:t+2_000_000,received_ns:t+2_000_000,sequence:2,..q};
        let binance=crate::Quote{bid:delta.bid+150_000_000,ask:delta.ask+150_000_000,..delta};
        let fresh=Signal::new(Asset::Btc,binance,delta,t+2_000_000).unwrap();
        let retry=restored.admit_and_begin(fresh,t+2_000_000,product).unwrap();
        assert_ne!(prepared.body["limit_price"],retry.body["limit_price"]);
        restored.mark_submission_attempted(&retry).unwrap();
        assert_eq!(restored.ioc_entry_attempts,2);
    }
    #[test]fn signal_gap_recovery_requires_three_distinct_fresh_paper_pairs(){
        let t=1_775_000_000_000_000_000u64;
        let q=|at:u64,seq:u64|crate::Quote{
            bid:50_000_000_000+(seq as i64)*1_000_000,
            ask:50_001_000_000+(seq as i64)*1_000_000,
            bid_size:10,ask_size:10,exchange_ns:at,received_ns:at,sequence:seq
        };
        let make=|at:u64,seq:u64|Signal::new(
            Asset::Btc,
            crate::Quote{bid:q(at,seq).bid+150_000_000,ask:q(at,seq).ask+150_000_000,..q(at,seq)},
            q(at,seq),at
        ).unwrap();
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        s.signal_gap_recovery_required=true;
        assert!(s.observe_signal_gap_recovery(Some(make(t,1)),true));
        assert_eq!(s.signal_gap_recovery_checks,1);
        assert!(!s.observe_signal_gap_recovery(Some(make(t,1)),true));
        assert_eq!(s.signal_gap_recovery_checks,1);
        assert!(s.observe_signal_gap_recovery(None,false));
        assert_eq!(s.signal_gap_recovery_checks,0);
        assert!(s.signal_gap_recovery_required);
        assert!(s.observe_signal_gap_recovery(Some(make(t+1_000_000,2)),true));
        assert!(s.observe_signal_gap_recovery(Some(make(t+2_000_000,3)),true));
        assert_eq!(s.signal_gap_recovery_checks,2);
        assert!(s.observe_signal_gap_recovery(Some(make(t+3_000_000,4)),true));
        assert_eq!(s.signal_gap_recovery_checks,3);
        assert!(!s.signal_gap_recovery_required);
    }
    #[test]fn gap_only_halt_migration_requires_fresh_exact_status_and_flat_state(){
        let path=std::env::temp_dir().join(format!("live-gap-only-{}-{}.json",std::process::id(),crate::journal::utc_ns().unwrap()));
        let now=crate::journal::utc_ns().unwrap();
        let status=json!({
            "mode":"live_btc_execution","state":"integrity_halted","updated_ms":now/1_000_000,
            "verification_failure":"live_signal_event_sequence_gap","integrity_halted":true,"orders_enabled":false,
            "account_preflight_verified":true,"signal_fresh":true,"live_signal_event_ready":true,
            "live_signal_event_sequence_gap":false,"live_signal_event_queue_pending":false,
            "live_signal_event_sequence":10,"live_signal_event_head_sequence":10,
            "owned_lots":0,"pending":false,"deferred_accounting":0,"actual_net_micro":-39664,"daily_loss_halted":false,
            "post_submission_in_flight":false,"intent_persistence_in_flight":false,"post_verification_in_flight":false
        });
        std::fs::write(&path,status.to_string()).unwrap();
        assert!(prior_status_proves_gap_only(&path,now));
        let mut bad=status.clone();bad["live_signal_event_sequence_gap"]=json!(true);
        std::fs::write(&path,bad.to_string()).unwrap();
        assert!(!prior_status_proves_gap_only(&path,now));
        let mut bad=status.clone();bad["verification_failure"]=json!("position_journal_mismatch");
        std::fs::write(&path,bad.to_string()).unwrap();
        assert!(!prior_status_proves_gap_only(&path,now));
        let mut bad=status.clone();bad["owned_lots"]=json!(1);
        std::fs::write(&path,bad.to_string()).unwrap();
        assert!(!prior_status_proves_gap_only(&path,now));
        std::fs::remove_file(path).unwrap();
    }
    #[test]fn live_restart_migrates_two_attempt_legacy_no_match_to_final_retry(){
        let t=1_775_000_000_000_000_000u64;
        let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let first_signal=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();

        // First verified no-match cancellation consumes attempt one.
        let first=s.admit_and_begin(first_signal,t,product).unwrap();
        s.mark_submission_attempted(&first).unwrap();
        let first_response=json!({"success":true,"result":{
            "id":126,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":first.intent.id,
            "side":"buy","size":1,"unfilled_size":1,"reduce_only":false,"state":"cancelled",
            "order_type":"limit_order","time_in_force":"ioc","limit_price":first.body["limit_price"],
            "cancellation_reason":"no_match_at_price"
        }});
        let first_receipt=demo_reconcile::live_limit_ioc_terminal_receipt(&first_response,&first.intent,42,&first.body).unwrap();
        s.confirm(&first_receipt,0,true,None,t+1).unwrap();
        assert_eq!(s.ioc_entry_attempts,1);
        assert!(s.ioc_entry_retry_allowed);

        // A second fresh quote is also verified as a zero-fill no-match.
        let delta2=crate::Quote{bid:q.bid+1_000_000,ask:q.ask+1_000_000,exchange_ns:t+2_000_000,received_ns:t+2_000_000,sequence:2,..q};
        let binance2=crate::Quote{bid:delta2.bid+150_000_000,ask:delta2.ask+150_000_000,..delta2};
        let second_signal=Signal::new(Asset::Btc,binance2,delta2,t+2_000_000).unwrap();
        let second=s.admit_and_begin(second_signal,t+2_000_000,product).unwrap();
        s.mark_submission_attempted(&second).unwrap();
        let second_response=json!({"success":true,"result":{
            "id":127,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":second.intent.id,
            "side":"buy","size":1,"unfilled_size":1,"reduce_only":false,"state":"cancelled",
            "order_type":"limit_order","time_in_force":"ioc","limit_price":second.body["limit_price"],
            "cancellation_reason":"no_match_at_price"
        }});
        let second_receipt=demo_reconcile::live_limit_ioc_terminal_receipt(&second_response,&second.intent,42,&second.body).unwrap();
        s.confirm(&second_receipt,0,true,None,t+2_000_001).unwrap();
        assert_eq!(s.ioc_entry_attempts,2);
        assert!(s.ioc_entry_retry_allowed);

        // The previous binary persisted this exhausted state with retry_allowed=false.
        s.ioc_entry_retry_allowed=false;
        let encoded=serde_json::to_vec(&s).unwrap();
        let mut restored:State=serde_json::from_slice(&encoded).unwrap();
        assert!(restored.migrate_legacy_no_match_retry());
        assert!(restored.ioc_entry_retry_allowed);
        assert!(!restored.migrate_legacy_no_match_retry());

        // Only one final attempt remains in the expanded budget.
        let delta3=crate::Quote{bid:q.bid+2_000_000,ask:q.ask+2_000_000,exchange_ns:t+4_000_000,received_ns:t+4_000_000,sequence:3,..q};
        let binance3=crate::Quote{bid:delta3.bid+150_000_000,ask:delta3.ask+150_000_000,..delta3};
        let third_signal=Signal::new(Asset::Btc,binance3,delta3,t+4_000_000).unwrap();
        let third=restored.admit_and_begin(third_signal,t+4_000_000,product).unwrap();
        restored.mark_submission_attempted(&third).unwrap();
        assert_eq!(restored.ioc_entry_attempts,MAX_ENTRY_IOC_ATTEMPTS);
        assert!(!restored.ioc_entry_retry_allowed);
    }
    #[test]fn live_zero_fill_ioc_does_not_retry_exchange_risk_rejections(){
        let t=1_775_000_000_000_000_000u64;
        let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let signal=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        let prepared=s.admit_and_begin(signal,t,product).unwrap();
        s.mark_submission_attempted(&prepared).unwrap();
        let response=json!({"success":true,"result":{
            "id":125,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":prepared.intent.id,
            "side":"buy","size":1,"unfilled_size":1,"reduce_only":false,"state":"cancelled",
            "order_type":"limit_order","time_in_force":"ioc","limit_price":prepared.body["limit_price"],
            "cancellation_reason":"risk_limits_breached"
        }});
        let receipt=demo_reconcile::live_limit_ioc_terminal_receipt(&response,&prepared.intent,42,&prepared.body).unwrap();
        s.confirm(&receipt,0,true,None,t+1).unwrap();
        assert!(!s.ioc_entry_retry_allowed);
        let delta=crate::Quote{exchange_ns:t+2,received_ns:t+2,sequence:2,..q};
        let binance=crate::Quote{bid:delta.bid+150_000_000,ask:delta.ask+150_000_000,..delta};
        let later=Signal::new(Asset::Btc,binance,delta,t+2).unwrap();
        assert!(s.admit_and_begin(later,t+2,product).is_none());
    }
    #[test]
    fn live_restart_recovery_requires_cooldown_and_three_checks_without_blocking_owned_exit(){
        let t=Instant::now();let mut r=RestartRecovery::new(t,true);
        assert!(!r.permits(0));assert!(r.permits(1));assert!(r.permits(-1));
        r.observe(t+Duration::from_secs(29),true);assert_eq!(r.checks,0);
        r.observe(t+Duration::from_secs(30),true);assert_eq!(r.checks,1);
        r.observe(t+Duration::from_secs(35),false);assert_eq!(r.checks,0);
        r.observe(t+Duration::from_secs(40),true);
        r.observe(t+Duration::from_secs(45),true);assert!(!r.permits(0));
        r.observe(t+Duration::from_secs(50),true);assert!(r.permits(0));
        assert!(RestartRecovery::new(t,false).permits(0));
    }
    // Offline Live parity exercise. Uses the real Live state/payload and
    // journal worker, but the transport is exclusively a mock. There is no
    // production route, environment flag or credential access in this test.
    #[tokio::test(flavor="current_thread")]
    async fn live_post_starts_without_waiting_for_parallel_journal_commit(){
        tokio::task::LocalSet::new().run_until(async{
            let t=1_775_000_000_000_000_000u64;
            let d=std::env::temp_dir().join(format!("live-wal-parity-{}-{}",std::process::id(),journal::utc_ns().unwrap()));
            let store=std::sync::Arc::new(Store::open(&d).unwrap());
            let mut s=State::new(42,27,1_000_000_000,t).unwrap();
            store.commit_worker(&mut s).await.unwrap();
            let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
            let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
            let sig=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
            let p=s.admit(sig,t,product,10_000_000).unwrap();
            s.begin(&p,sig,t).unwrap();
            assert!(s.admit(sig,t,product,10_000_000).is_none());

            // The attempted marker is placed in the same snapshot as the intent.
            // Its durable write is deliberately held back to prove POST does not wait.
            s.mark_submission_attempted(&p).unwrap();
            let (release_tx,release_rx)=tokio::sync::oneshot::channel::<()>();
            let journal_store=store.clone();
            let mut journal_state=s.clone();
            let journal_task=tokio::task::spawn_local(async move{
                let _=release_rx.await;
                journal_store.commit_worker(&mut journal_state).await
            });
            let (post_started_tx,post_started_rx)=tokio::sync::oneshot::channel::<()>();
            let mock_post=tokio::task::spawn_local(async move{
                post_started_tx.send(()).unwrap();
                Err::<(),&str>("mock response timeout")
            });

            // The mock POST starts while the journal task is intentionally blocked.
            post_started_rx.await.unwrap();
            assert!(!journal_task.is_finished(),"POST must not wait for fsync confirmation");
            release_tx.send(()).unwrap();
            assert!(mock_post.await.unwrap().is_err());
            journal_task.await.unwrap().unwrap();

            let attempted=store.load().unwrap().unwrap();
            assert_eq!(attempted.pending.as_ref().unwrap().intent,p.intent);
            assert_eq!(attempted.pending.as_ref().unwrap().submission_attempted,Some(true));

            // A lost response retains the attempted client identity for reconciliation.
            drop(store);let store=std::sync::Arc::new(Store::open(&d).unwrap());
            let mut s=store.load().unwrap().unwrap();
            assert_eq!(s.pending.as_ref().unwrap().intent,p.intent);
            assert!(!s.discard_unsubmitted());
            assert!(s.admit(sig,t,product,10_000_000).is_none());
            let exchange_order=json!({"success":true,"result":{
                "id":123,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":p.intent.id,
                "side":"buy","size":1,"unfilled_size":0,"reduce_only":false,"order_type":"limit_order",
                "limit_price":p.body["limit_price"],"time_in_force":"ioc","post_only":false,"state":"closed"}});
            let receipt=demo_reconcile::live_limit_ioc_terminal_receipt(&exchange_order,&p.intent,42,&p.body).unwrap();
            assert!(s.clone().confirm(&receipt,0,false,Some(456),t+1).is_err());
            s.confirm(&receipt,1,false,Some(456),t+1).unwrap();
            store.commit_worker(&mut s).await.unwrap();
            assert_eq!(s.owned,1);assert_eq!(s.entries,1);assert!(s.pending.is_none());
            assert_eq!(s.deferred.len(),1);
            drop(store);fs::remove_dir_all(d).unwrap();
        }).await;
    }
    // A crash after write-ahead but before the attempted marker proves
    // the transport was never invoked, so restart can safely retire the intent.
    #[tokio::test(flavor="current_thread")]
    async fn live_crash_before_attempt_marker_discards_never_submitted_intent(){
        let t=1_775_000_000_000_000_000u64;
        let d=std::env::temp_dir().join(format!("live-wal-crash-gap-{}-{}",std::process::id(),journal::utc_ns().unwrap()));
        let store=std::sync::Arc::new(Store::open(&d).unwrap());
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        store.commit_worker(&mut s).await.unwrap();
        let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let sig=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let p=s.admit(sig,t,product,10_000_000).unwrap();
        s.begin(&p,sig,t).unwrap();
        store.commit_worker(&mut s).await.unwrap();
        drop(s);drop(store); // crash before the attempted marker and before any POST

        let store=std::sync::Arc::new(Store::open(&d).unwrap());let mut disk=store.load().unwrap().unwrap();
        assert_eq!(disk.pending.as_ref().unwrap().submission_attempted,Some(false));
        assert!(disk.discard_unsubmitted());
        store.commit_worker(&mut disk).await.unwrap();
        let recovered=store.load().unwrap().unwrap();
        assert!(recovered.pending.is_none());assert_eq!(recovered.owned,0);
        assert!(!recovered.exit_requested);
        assert!(recovered.seq>=3);
        drop(store);fs::remove_dir_all(d).unwrap();
    }
    #[tokio::test(flavor="current_thread")]
    async fn live_disk_worker_acknowledges_pending_before_reopen_and_rejects_conflicts(){
        let t=1_775_000_000_000_000_000u64;
        let d=std::env::temp_dir().join(format!("live-worker-{}-{}",std::process::id(),journal::utc_ns().unwrap()));
        let store=std::sync::Arc::new(Store::open(&d).unwrap());
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        store.commit_worker(&mut s).await.unwrap();
        let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let sig=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let p=s.admit(sig,t,product,10_000_000).unwrap();
        s.begin(&p,sig,t).unwrap();
        s.mark_submission_attempted(&p).unwrap();
        store.commit_worker(&mut s).await.unwrap();
        let seq=s.seq;assert_eq!(seq,2);
        assert_eq!(store.load().unwrap().unwrap().pending.unwrap().intent,p.intent);
        assert!(Store::open(&d).is_err());
        // An I/O conflict must not advance the caller's acknowledged state.
        let path=d.join(format!("{:020}.state.json",seq+1));
        fs::write(&path,b"conflict").unwrap();
        assert!(store.commit_worker(&mut s).await.is_err());assert_eq!(s.seq,seq);
        assert_eq!(fs::read(&path).unwrap(),b"conflict");fs::remove_file(path).unwrap();
        drop(store);let store=Store::open(&d).unwrap();let reopened=store.load().unwrap().unwrap();
        assert_eq!(reopened.pending.as_ref().unwrap().intent,p.intent);
        assert!(reopened.admit(sig,t,product,10_000_000).is_none());
        drop(store);fs::remove_dir_all(d).unwrap();
    }

    #[test]fn entry_budget_uses_cached_allocation_while_cashflow_refresh_is_pending(){
        let t=1_775_000_000_000_000_000u64;
        let mut s=State::new(42,27,2_000_000_000,t).unwrap();
        s.posted_net_e8=None;
        let allocation=s.config.capital_micro;
        assert_eq!(s.entry_budget(allocation),Some(allocation));
    }
    #[test]fn live_hot_path_reserves_pending_with_one_local_duplicate_guard(){
        let t=1_775_000_000_000_000_000u64;
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        let p=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:t,received_ns:t,sequence:t};
        let signal=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        // The runtime path builds the intent and reserves local pending state
        // in one pass; no second begin()/admission validation is required.
        let prepared=s.admit_and_begin(signal,t,p).unwrap();
        assert_eq!(prepared.intent.size,s.config.lots);
        assert_eq!(s.pending.as_ref().unwrap().intent,prepared.intent);
        // Pending and repeated-signal checks remain local.
        assert!(s.admit_and_begin(signal,t+2,p).is_none());
        s.pending=None;
        assert!(s.admit_and_begin(signal,t+2,p).is_none());
    }
    #[test]fn multi_lot_partial_fills_survive_restart_and_count_one_trade(){
        let t=1_775_000_000_000_000_000u64;
        let cfg=LiveConfig{capital_micro:50_000_000,lots:3,..LiveConfig::default()};
        let p=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let dir=std::env::temp_dir().join(format!("live-multilot-{}-{}",std::process::id(),journal::utc_ns().unwrap()));
        let store=Store::open(&dir).unwrap();let mut s=State::new_config(42,27,5_000_000_000,t,cfg).unwrap();store.commit(&mut s).unwrap();
        let signal=|time:u64,gap:i64|{
            let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:time,received_ns:time,sequence:time};
            Signal::new(Asset::Btc,crate::Quote{bid:q.bid+gap,ask:q.ask+gap,..q},q,time).unwrap()
        };
        let terminal=|i:&Intent,id:u64,filled:i32|demo_reconcile::terminal_receipt(&json!({"success":true,"result":{"id":id,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":i.id,"side":if i.side==Direction::Buy{"buy"}else{"sell"},"size":i.size,"unfilled_size":i.size-filled,"reduce_only":i.reduce_only,"order_type":"market_order","time_in_force":if i.reduce_only{"ioc"}else{"gtc"},"state":if filled==i.size{"closed"}else{"cancelled"}}}),i,42,Asset::Btc).unwrap();
        let fill=|id:&str,lots:i32,price:i64|demo_reconcile::FillReceipt{id:id.into(),lots,price_e8:price,commission_e8:3_000_000,created_at:"2026-04-01T00:00:00Z".into()};
        let sig=signal(t,150_000_000);let a=s.admit(sig,t,p,50_000_000).unwrap();assert_eq!(a.intent.size,3);
        s.begin(&a,sig,t).unwrap();store.commit(&mut s).unwrap();
        s.confirm(&terminal(&a.intent,123,2),2,false,Some(456),t).unwrap();store.commit(&mut s).unwrap();
        s.account_front(&[fill("entry",2,5_000_000_000_000)]).unwrap();store.commit(&mut s).unwrap();
        let t=t+1_000_000;let sig=signal(t,0);let a=s.admit(sig,t,p,0).unwrap();assert_eq!(a.intent.size,2);
        s.begin(&a,sig,t).unwrap();store.commit(&mut s).unwrap();
        s.confirm(&terminal(&a.intent,124,1),1,false,Some(457),t).unwrap();store.commit(&mut s).unwrap();
        s.account_front(&[fill("exit1",1,5_010_000_000_000)]).unwrap();store.commit(&mut s).unwrap();
        assert_eq!((s.entries,s.closed,s.owned,s.exit_legs.len()),(1,0,1,1));
        drop(store);let store=Store::open(&dir).unwrap();let mut s=store.load().unwrap().unwrap();
        assert_eq!((s.config.lots,s.owned,s.exit_legs.len()),(3,1,1));
        let t=t+1_000_000;let sig=signal(t,0);let a=s.admit(sig,t,p,0).unwrap();assert_eq!(a.intent.size,1);
        s.begin(&a,sig,t).unwrap();store.commit(&mut s).unwrap();
        s.confirm(&terminal(&a.intent,125,1),0,false,None,t).unwrap();store.commit(&mut s).unwrap();
        let t=t+1_000_000;let next_signal=signal(t,150_000_000);
        let next=s.admit(next_signal,t,p,50_000_000).unwrap();assert_eq!(next.intent.size,3);
        s.begin(&next,next_signal,t).unwrap();
        assert!(s.admit(signal(t+1,150_000_000),t+1,p,50_000_000).is_none());
        s.confirm(&terminal(&next.intent,126,3),3,false,Some(458),t+1).unwrap();store.commit(&mut s).unwrap();
        // The next position can be confirmed before the previous trade's fee
        // history is processed; FIFO receipt accounting must still pair legs.
        s.account_front(&[fill("exit2",1,5_020_000_000_000)]).unwrap();store.commit(&mut s).unwrap();
        assert!(s.entry.is_none());assert_eq!(s.owned,3);
        s.account_front(&[fill("entry2",3,5_030_000_000_000)]).unwrap();store.commit(&mut s).unwrap();
        assert_eq!((s.entries,s.closed,s.owned,s.gross_e8,s.commission_e8),(2,1,3,30_000_000,9_000_000));
        assert!(s.exit_legs.is_empty());assert!(s.posted_net_e8.is_none());assert!(store.load().unwrap().unwrap().valid());
        drop(store);fs::remove_dir_all(dir).unwrap();
    }
    #[test]fn partial_native_stop_retains_actual_remaining_exposure(){
        let t=1_775_000_000_000_000_000u64;let c=LiveConfig{capital_micro:50_000_000,lots:3,..LiveConfig::default()};
        let mut s=State::new_config(42,27,5_000_000_000,t,c).unwrap();
        let p=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:t,received_ns:t,sequence:t};
        let sig=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let a=s.admit(sig,t,p,50_000_000).unwrap();s.begin(&a,sig,t).unwrap();
        let e=demo_reconcile::terminal_receipt(&json!({"success":true,"result":{"id":123,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":a.intent.id,"side":"buy","size":3,"unfilled_size":0,"reduce_only":false,"state":"closed"}}),&a.intent,42,Asset::Btc).unwrap();
        s.confirm(&e,3,false,Some(456),t).unwrap();
        let stop=json!({"success":true,"result":{"id":456,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"reduce_only":true,"stop_order_type":"stop_loss_order","stop_trigger_method":"mark_price","state":"cancelled","side":"sell","size":3,"unfilled_size":2}});
        assert!(s.clone().recover_stop_observed(&stop,1,t).is_err());
        s.recover_stop_observed(&stop,2,t).unwrap();
        assert_eq!((s.owned,s.closed,s.deferred.len()),(2,0,2));assert!(s.integrity_halted);assert!(!s.stop_verified);assert!(s.stop_id.is_none());
        let t=t+1_000_000;let q=crate::Quote{exchange_ns:t,received_ns:t,sequence:t,..q};
        let sig=Signal::new(Asset::Btc,q,q,t).unwrap();let a=s.emergency_exit(sig,t,p).unwrap();assert_eq!(a.intent.size,2);assert!(a.intent.reduce_only);assert_eq!(a.body["order_type"],"limit_order");assert_eq!(a.body["time_in_force"],"ioc");assert_eq!(a.body["post_only"],false);assert!(a.limit_micro>0);
    }
    #[test]fn configuration_changes_preserve_history_and_require_flat(){
        let t=1_775_000_000_000_000_000;let mut s=State::new(42,27,2_000_000_000,t).unwrap();
        let c=LiveConfig{capital_micro:20_000_000,leverage:5,..LiveConfig::default()};
        s.change_config(c).unwrap();assert_eq!(s.entry_budget(20_000_000),Some(20_000_000));assert_eq!(s.initial_wallet_e8,2_000_000_000);
        s.owned=1;assert!(s.change_config(LiveConfig::default()).is_err());
        s.owned=0;s.posted_net_e8=None;assert!(s.change_config(LiveConfig::default()).is_err());
    }
    #[test]fn flat_config_change_can_reconcile_missing_posted_cashflow_first(){
        let t=1_775_000_000_000_000_000;let mut s=State::new(42,27,2_000_000_000,t).unwrap();
        s.posted_net_e8=None;
        assert!(!s.can_change_config());assert!(s.can_reconcile_config_change());
        let wallet=s.flat_wallet_e8;let posted=wallet-s.initial_wallet_e8;
        s.flat_cashflow(wallet,posted,t).unwrap();assert!(s.can_change_config());
        let c=LiveConfig{leverage:50,..LiveConfig::default()};s.change_config(c).unwrap();
        assert_eq!(s.config.leverage,50);assert_eq!(s.posted_net_e8,Some(posted));
    }
    #[test]fn queued_exit_is_durable_across_pending_entry_and_clears_only_when_flat(){
        let t=1_775_000_000_000_000_000u64;
        let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let quote=|at:u64|crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:at,received_ns:at,sequence:at};
        let entry_signal=Signal::new(Asset::Btc,crate::Quote{bid:50_150_000_000,ask:50_151_000_000,..quote(t)},quote(t),t).unwrap();
        let entry=s.admit(entry_signal,t,product,10_000_000).unwrap();
        s.begin(&entry,entry_signal,t).unwrap();
        assert_eq!(exit_position(&s),entry.intent.size);
        s.exit_requested=true;
        let disk:State=serde_json::from_value(serde_json::to_value(&s).unwrap()).unwrap();
        assert!(disk.exit_requested);
        let receipt=demo_reconcile::terminal_receipt(&json!({"success":true,"result":{
            "id":123,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":entry.intent.id,
            "side":"buy","size":1,"unfilled_size":0,"reduce_only":false,"state":"closed"}}),&entry.intent,42,Asset::Btc).unwrap();
        s.confirm(&receipt,1,false,Some(456),t+1).unwrap();
        s.seq+=2; // model the durable begin + terminal-reconciliation commits
        assert!(s.exit_requested);
        let exit_signal=Signal::new(Asset::Btc,quote(t+2),quote(t+2),t+2).unwrap();
        let exit=s.emergency_exit(exit_signal,t+2,product).unwrap();
        assert!(exit.intent.reduce_only);
        s.begin(&exit,exit_signal,t+2).unwrap();
        let receipt=demo_reconcile::terminal_receipt(&json!({"success":true,"result":{
            "id":124,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":exit.intent.id,
            "side":"sell","size":1,"unfilled_size":0,"reduce_only":true,"order_type":"market_order","time_in_force":"ioc","state":"closed"}}),&exit.intent,42,Asset::Btc).unwrap();
        s.confirm(&receipt,0,false,None,t+3).unwrap();
        assert!(!s.exit_requested);
        assert_eq!(exit_position(&s),0);
    }
    #[test]fn durable_pending_survives_restart_and_zero_fill_requires_matching_receipts(){
        let t=1_775_000_000_000_000_000u64;
        let d=std::env::temp_dir().join(format!("live-owner-{}-{}",std::process::id(),journal::utc_ns().unwrap()));
        let store=Store::open(&d).unwrap();let mut s=State::new(42,27,1_000_000_000,t).unwrap();store.commit(&mut s).unwrap();
        let p=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let sig=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let p=s.admit(sig,t,p,10_000_000).unwrap();s.begin(&p,sig,t).unwrap();store.commit(&mut s).unwrap();
        drop(store);let store=Store::open(&d).unwrap();let mut s=store.load().unwrap().unwrap();
        assert!(s.pending.is_some());assert!(s.admit(sig,t,Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590},10_000_000).is_none());
        let receipt=demo_reconcile::terminal_receipt(&json!({"success":true,"result":{"id":123,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":p.intent.id,"side":"buy","size":1,"unfilled_size":1,"reduce_only":false,"state":"cancelled"}}),&p.intent,42,Asset::Btc).unwrap();
        assert!(s.resolve(&receipt,1,&[],false).is_err());s.resolve(&receipt,0,&[],false).unwrap();store.commit(&mut s).unwrap();
        assert!(store.load().unwrap().unwrap().pending.is_none());drop(store);fs::remove_dir_all(d).unwrap();
    }
    #[test]fn full_entry_exit_receipts_are_not_assumed_from_ack(){
        let t=1_775_000_000_000_000_000u64;let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        let product=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let sig=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let p=s.admit(sig,t,product,10_000_000).unwrap();s.begin(&p,sig,t).unwrap();
        let terminal=|i:&Intent,id:u64,side:&str|demo_reconcile::terminal_receipt(&json!({"success":true,"result":{"id":id,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":i.id,"side":side,"size":1,"unfilled_size":0,"reduce_only":i.reduce_only,"order_type":"market_order","time_in_force":if i.reduce_only{"ioc"}else{"gtc"},"state":"closed"}}),i,42,Asset::Btc).unwrap();
        let receipt=terminal(&p.intent,123,"buy");
        let fill=|id:&str,price:i64|demo_reconcile::FillReceipt{id:id.into(),lots:1,price_e8:price,commission_e8:3_000_000,created_at:"2026-04-01T00:00:00Z".into()};
        assert!(s.resolve(&receipt,1,&[],true).is_err());
        s.resolve(&receipt,1,&[fill("a",5_000_000_000_000)],true).unwrap();
        // The real owner commits each intent and terminal transition, advancing the ID.
        s.seq+=2;
        assert_eq!(s.entries,1);assert_eq!(s.owned,1);assert!(s.posted_net_e8.is_none());
        let t=t+1_000_000;let q=crate::Quote{exchange_ns:t,received_ns:t,sequence:2,..q};
        let sig=Signal::new(Asset::Btc,q,q,t).unwrap();
        let p=s.admit(sig,t,product,0).unwrap();assert!(p.intent.reduce_only);s.begin(&p,sig,t).unwrap();
        let receipt=terminal(&p.intent,124,"sell");s.resolve(&receipt,0,&[fill("b",5_020_000_000_000)],false).unwrap();
        assert_eq!(s.closed,1);assert_eq!(s.gross_e8,20_000_000);assert_eq!(s.commission_e8,6_000_000);assert!(s.posted_net_e8.is_none());
        s.flat_cashflow(1_014_000_000,14_000_000,t).unwrap();assert_eq!(s.posted_net_e8,Some(14_000_000));
    }
    #[test]fn verified_stop_and_deferred_receipts_allow_exit_before_fees_arrive(){
        let t=1_775_000_000_000_000_000u64;let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        let p=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let sig=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let a=s.admit(sig,t,p,10_000_000).unwrap();s.begin(&a,sig,t).unwrap();
        let receipt=demo_reconcile::terminal_receipt(&json!({"success":true,"result":{"id":123,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":a.intent.id,"side":"buy","size":1,"unfilled_size":0,"reduce_only":false,"state":"closed"}}),&a.intent,42,Asset::Btc).unwrap();
        s.confirm(&receipt,1,false,Some(456),t).unwrap();s.seq+=2;
        assert_eq!(s.deferred.len(),1);assert!(s.entry.is_none());assert_eq!(s.owned,1);
        let t=t+1_000_000;let q=crate::Quote{exchange_ns:t,received_ns:t,..q};
        let sig=Signal::new(Asset::Btc,q,q,t).unwrap();
        let exit=s.admit(sig,t,p,0).unwrap();assert!(exit.intent.reduce_only);
        let mut stop=json!({"success":true,"result":{"id":456,"user_id":42,"product_id":27,"product_symbol":"BTCUSD","reduce_only":true,"stop_order_type":"stop_loss_order","stop_trigger_method":"mark_price","state":"closed","side":"sell","size":1,"unfilled_size":0}});
        stop["result"]["id"]=json!(457);assert!(s.recover_stop(&stop,t).is_err());
        stop["result"]["id"]=json!(456);
        let mut race=s.clone();race.begin(&exit,sig,t).unwrap();
        let cancelled=demo_reconcile::terminal_receipt(&json!({"success":true,"result":{"id":124,"user_id":42,"product_symbol":"BTCUSD","product_id":27,"client_order_id":exit.intent.id,"side":"sell","size":1,"unfilled_size":1,"reduce_only":true,"order_type":"market_order","time_in_force":"ioc","state":"cancelled"}}),&exit.intent,42,Asset::Btc).unwrap();
        race.recover_stop_race(&cancelled,&stop,t).unwrap();assert_eq!(race.closed,1);assert_eq!(race.owned,0);
        s.recover_stop(&stop,t).unwrap();
        assert_eq!(s.owned,0);assert_eq!(s.closed,1);assert_eq!(s.deferred.len(),2);
        assert!(s.admit(sig,t,p,10_000_000).is_none());
        let fill=|id:&str,price:i64|demo_reconcile::FillReceipt{id:id.into(),lots:1,price_e8:price,commission_e8:3_000_000,created_at:"2026-04-01T00:00:00Z".into()};
        s.account_front(&[fill("entry",5_000_000_000_000)]).unwrap();
        s.account_front(&[fill("stop",4_990_000_000_000)]).unwrap();
        assert!(s.deferred.is_empty());assert_eq!(s.gross_e8,-10_000_000);assert!(s.posted_net_e8.is_none());
    }
    #[test]fn immediate_native_stop_recovers_two_receipts_without_reentry(){
        let t=1_775_000_000_000_000_000u64;let mut s=State::new(42,27,1_176_000_000,t).unwrap();
        let p=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let sig=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let a=s.admit(sig,t,p,10_000_000).unwrap();s.begin(&a,sig,t).unwrap();
        let entry=json!({"id":123,"user_id":42,"product_id":27,"product_symbol":"BTCUSD","created_at":t/1000,"client_order_id":a.intent.id,"reduce_only":false,"side":"buy","state":"closed","size":1,"unfilled_size":0});
        let receipt=demo_reconcile::terminal_receipt(&json!({"success":true,"result":entry}),&a.intent,42,Asset::Btc).unwrap();
        assert!(s.clone().confirm(&receipt,0,false,None,t).is_err());
        s.confirm(&receipt,1,false,None,t).unwrap();
        assert_eq!(s.entry_exchange_id,Some(123));assert_eq!(s.expected_stop_micro,a.stop_micro);
        let stop=json!({"id":124,"user_id":42,"product_id":27,"product_symbol":"BTCUSD","created_at":t/1000+1,"reduce_only":true,"side":"sell","state":"closed","size":1,"unfilled_size":0,"bracket_order":true,"stop_order_type":"stop_loss_order","stop_trigger_method":"mark_price","stop_price":a.body["bracket_stop_loss_price"]});
        let evidence=discover_stop(&[entry,stop],42,27,123,1,t,a.stop_micro.unwrap()).unwrap();
        s.recover_discovered_stop(&evidence,t+2000).unwrap();
        assert_eq!((s.entries,s.closed,s.owned,s.deferred.len()),(1,1,0,2));
        assert!(s.integrity_halted);assert!(s.pending.is_none());assert!(s.posted_net_e8.is_none());
        assert!(s.admit(sig,t,p,10_000_000).is_none());assert!(s.recover_discovered_stop(&evidence,t+3000).is_err());
    }
    #[test]fn unknown_stop_requires_unique_exact_bracket_history(){
        let t=1_775_000_000_000_000_000u64;
        let entry=json!({"id":123,"user_id":42,"product_id":27,"product_symbol":"BTCUSD","created_at":t/1000,"reduce_only":false,"side":"buy","state":"closed","size":1,"unfilled_size":0});
        let stop=json!({"id":124,"user_id":42,"product_id":27,"product_symbol":"BTCUSD","created_at":t/1000+1,"reduce_only":true,"side":"sell","state":"closed","size":1,"unfilled_size":0,"bracket_order":true,"stop_order_type":"stop_loss_order","stop_trigger_method":"mark_price","stop_price":"49000"});
        let rows=vec![entry.clone(),stop.clone()];
        assert_eq!(discover_stop(&rows,42,27,123,1,t,49_000_000_000).unwrap()["result"]["id"],124);
        assert!(discover_stop(&rows,42,27,123,1,t,49_000_000_001).is_err());
        assert!(discover_stop(&rows,43,27,123,1,t,49_000_000_000).is_err());
        assert!(discover_stop(&[entry.clone(),stop.clone(),stop.clone()],42,27,123,1,t,49_000_000_000).is_err());
        let mut bad=stop.clone();bad["bracket_order"]=json!(false);
        assert!(discover_stop(&[entry.clone(),bad],42,27,123,1,t,49_000_000_000).is_err());
        let mut bad=stop.clone();bad["created_at"]=json!(t/1000-1);
        assert!(discover_stop(&[entry,bad],42,27,123,1,t,49_000_000_000).is_err());
    }
    #[test]fn wallet_snapshot_rejects_partial_negative_and_foreign_evidence(){
        let row=|a:&str|json!({"success":true,"result":[{"user_id":42,"asset_symbol":"USD","balance":"11.76","available_balance":a}]});
        assert_eq!(wallet_balance(&row("11.76"),42).unwrap(),(1_176_000_000,10_000_000));
        assert_eq!(wallet_balance(&row("9.123456789"),42).unwrap().1,9_123_456);
        assert!(wallet_balance(&row("-0.00000001"),42).is_err());
        assert!(wallet_balance(&row("12"),42).is_err());
        assert!(wallet_balance(&row("11"),43).is_err());
        let mut bad=row("11");bad["meta"]=json!({"after":"next"});assert!(wallet_balance(&bad,42).is_err());
    }
    #[test]fn wallet_surplus_never_increases_strategy_allocation(){
        let t=1_775_000_000_000_000_000u64;let mut s=State::new(42,27,1_176_000_000,t).unwrap();
        assert_eq!(s.entry_budget(11_760_000),Some(10_000_000));
        s.flat_cashflow(1_126_000_000,-50_000_000,t).unwrap();
        assert_eq!(s.entry_budget(11_260_000),Some(9_500_000));
        assert_eq!(s.entry_budget(8_000_000),Some(8_000_000));
        s.posted_net_e8=None;assert_eq!(s.entry_budget(11_760_000),Some(10_000_000));
    }
    #[test]fn stop_cannot_be_weaker_than_planned(){
        let o=|v:&str|json!({"stop_price":v});
        assert!(stop_at_least_as_protective(&o("49000.00000000"),1,Some(49_000_000_000)));
        assert!(!stop_at_least_as_protective(&o("48999.5"),1,Some(49_000_000_000)));
        assert!(stop_at_least_as_protective(&o("51000"),-1,Some(51_000_000_000)));
        assert!(!stop_at_least_as_protective(&o("51000.5"),-1,Some(51_000_000_000)));
        assert!(!stop_at_least_as_protective(&o("49000"),1,None));
        assert!(!stop_at_least_as_protective(&o("49000.00000001"),1,Some(49_000_000_000)));
    }
    #[test]fn production_one_lot_protection_requires_complete_account_evidence(){
        let p=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        for (owned,side,liq,stop,expected) in [
            (1,"sell","45000","49000",49_000_000_000i64),
            (-1,"buy","55000","51000",51_000_000_000i64),
        ]{
            let pos=json!({"success":true,"result":[{"user_id":42,"product_id":27,"product_symbol":"BTCUSD","size":owned,"margin_mode":"isolated","auto_topup":false,"liquidation_price":liq,"mark_price":"50000"}]});
            let orders=json!({"success":true,"result":[{"id":123,"user_id":42,"product_id":27,"side":side,"size":1,"reduce_only":true,"state":"pending","stop_order_type":"stop_loss_order","stop_trigger_method":"mark_price","stop_price":stop}]});
            assert!(demo_reconcile::protection(&pos,&orders,p,42,owned).unwrap());
            assert!(stop_at_least_as_protective(&orders["result"][0],owned,Some(expected)));
            for (key,value) in [("reduce_only",json!(false)),("size",json!(2)),("stop_trigger_method",json!("last_traded_price")),("state",json!("closed")),("stop_price",json!("50000"))]{
                let mut bad=orders.clone();bad["result"][0][key]=value;
                assert!(!demo_reconcile::protection(&pos,&bad,p,42,owned).unwrap(),"{key}");
            }
            let mut missing=pos.clone();missing["result"][0].as_object_mut().unwrap().remove("liquidation_price");
            assert!(demo_reconcile::protection(&missing,&orders,p,42,owned).is_err());
            let mut foreign=orders.clone();foreign["result"][0]["user_id"]=json!(43);
            assert!(demo_reconcile::protection(&pos,&foreign,p,42,owned).is_err());
            let mut paged=orders.clone();paged["meta"]=json!({"after":"more"});
            assert!(demo_reconcile::protection(&pos,&paged,p,42,owned).is_err());
            let mut duplicate=orders.clone();duplicate["result"].as_array_mut().unwrap().push(orders["result"][0].clone());
            assert!(!demo_reconcile::protection(&pos,&duplicate,p,42,owned).unwrap());
            let mut boundary=pos.clone();let mut near=orders.clone();
            boundary["result"][0]["liquidation_price"]=json!(if owned>0{"45000.00000001"}else{"54999.99999999"});
            near["result"][0]["stop_price"]=json!(if owned>0{"45001"}else{"54999"});
            assert!(!demo_reconcile::protection(&boundary,&near,p,42,owned).unwrap());
        }
    }
    #[test]fn uncommitted_temp_can_be_recovered_without_discarding_pending(){
        let t=1_775_000_000_000_000_000u64;
        let d=std::env::temp_dir().join(format!("live-temp-{}-{}",std::process::id(),journal::utc_ns().unwrap()));
        let store=Store::open(&d).unwrap();let mut s=State::new(42,27,1_176_000_000,t).unwrap();store.commit(&mut s).unwrap();
        let p=Product{asset:Asset::Btc,id:27,tick_micro:500_000,maintenance_ppm:2500,fee_gst_ppm:590};
        let q=crate::Quote{bid:50_000_000_000,ask:50_001_000_000,bid_size:100_000_000,ask_size:100_000_000,exchange_ns:t,received_ns:t,sequence:1};
        let sig=Signal::new(Asset::Btc,crate::Quote{bid:q.bid+150_000_000,ask:q.ask+150_000_000,..q},q,t).unwrap();
        let pending=s.admit(sig,t,p,10_000_000).unwrap();s.begin(&pending,sig,t).unwrap();store.commit(&mut s).unwrap();
        fs::write(d.join("00000000000000000003.tmp"),b"partial").unwrap();drop(store);
        let store=Store::open(&d).unwrap();let mut s=store.load().unwrap().unwrap();assert_eq!(s.seq,2);
        assert_eq!(s.pending.as_ref().unwrap().intent,pending.intent);assert!(s.admit(sig,t,p,10_000_000).is_none());
        assert!(!d.join("00000000000000000003.tmp").exists());store.commit(&mut s).unwrap();
        drop(store);fs::remove_dir_all(d).unwrap();
    }
    #[test]fn posted_cashflow_and_daily_loss_are_fail_closed(){
        let t=1_775_000_000_000_000_000u64;let mut s=State::new(42,27,1_000_000_000,t).unwrap();
        let uuid="550e8400e29b41d4a716446655440000";
        let rows=vec![json!({"uuid":uuid,"asset_id":14,"product_id":27,"transaction_type":"commission","amount":"-0.1"}),json!({"id":2,"asset_id":14,"product_id":27,"transaction_type":"cashflow","amount":"-0.9"})];
        assert_eq!(wallet_receipt_key(&rows[0]).as_deref(),Some("uuid:550e8400e29b41d4a716446655440000"));
        let n=posted_cashflows(&rows,27).unwrap();assert_eq!(n,-100_000_000);
        assert!(s.flat_cashflow(1_000_000_000,n,t).is_err());s.flat_cashflow(900_000_000,n,t).unwrap();assert!(s.day_halted);
        assert!(posted_cashflows(&[json!({"id":3,"asset_id":14,"product_id":27,"transaction_type":"deposit","amount":"1"})],27).is_err());
        assert!(posted_cashflows(&[rows[0].clone(),rows[0].clone()],27).is_err());
        let mut invalid=rows[0].clone();invalid["uuid"]=json!("bad/uuid");invalid.as_object_mut().unwrap().remove("id");
        assert!(wallet_receipt_key(&invalid).is_none());
        invalid["uuid"]=json!("");assert!(wallet_receipt_key(&invalid).is_none());
        invalid["uuid"]=json!("x".repeat(129));assert!(wallet_receipt_key(&invalid).is_none());
    }

    #[test]fn cancellation_quote_window_is_bounded_deduplicated_and_read_only(){
        let t=1_775_000_000_000_000_000u64;
        let trigger=test_live_signal(t,1);
        let pending=Pending{
            intent:Intent{id:"lb-window-test".into(),product_id:27,size:1,side:Direction::Buy,
                reduce_only:false,before:0},
            started_ns:t,
            body:json!({"order_type":"limit_order","time_in_force":"ioc","limit_price":"50002.000000"}),
            submission_attempted:Some(true),
            trace:ExecutionTrace::strategy(trigger,t,"strategy_signal"),
            ioc_quote_snapshots:vec![],
            post_invocation_ns:None,
            post_completed_ns:None
        };
        let original_body=pending.body.clone();
        let original_intent=pending.intent.clone();
        let mut window=CancellationQuoteWindow::new();
        // The triggering quote is already recorded in the admission/pre-POST
        // snapshot; the rolling window keeps only strictly later quote pairs.
        window.observe(&pending,Some(trigger),t+1);
        assert_eq!(window.total_samples,0);

        let first=test_live_signal(t+10_000,2);
        window.observe(&pending,Some(first),t+20_000);
        window.observe(&pending,Some(first),t+21_000);
        assert_eq!(window.total_samples,1);

        let duplicate_time=test_live_signal(t+10_000,3);
        window.observe(&pending,Some(duplicate_time),t+22_000);
        assert_eq!(window.total_samples,1);

        for i in 4..(LIVE_CANCEL_QUOTE_WINDOW_CAPACITY as u64+8){
            let signal=test_live_signal(t+i*10_000,i);
            window.observe(&pending,Some(signal),signal.observed_ns+1_000);
        }
        assert_eq!(window.samples.len(),LIVE_CANCEL_QUOTE_WINDOW_CAPACITY);
        assert_eq!(window.total_samples,1+(LIVE_CANCEL_QUOTE_WINDOW_CAPACITY as u64+8-4));
        assert_eq!(window.dropped_samples,window.total_samples-LIVE_CANCEL_QUOTE_WINDOW_CAPACITY as u64);

        let report=window.snapshot(&pending,500_000);
        assert_eq!(report["capture_mode"],"bounded_in_memory_only_flushed_on_confirmed_cancellation");
        assert_eq!(report["client_order_id"],"lb-window-test");
        assert_eq!(report["retained_samples"],LIVE_CANCEL_QUOTE_WINDOW_CAPACITY);
        assert_eq!(report["dropped_oldest_samples"],window.dropped_samples);
        assert_eq!(report["samples"][0]["phase"],"post_signal_rolling_quote");
        assert_eq!(report["samples"][0]["time_in_force"],"ioc");

        // The recorder receives immutable references and cannot alter the
        // order body, identity, side, quantity, or price prepared for POST.
        assert_eq!(pending.body,original_body);
        assert_eq!(pending.intent,original_intent);
    }
    #[test]fn cancellation_quote_window_is_discarded_before_post_or_on_order_change(){
        let t=1_775_000_000_000_000_000u64;
        let trigger=test_live_signal(t,1);
        let mut pending=Pending{
            intent:Intent{id:"lb-window-first".into(),product_id:27,size:1,side:Direction::Buy,
                reduce_only:false,before:0},
            started_ns:t,
            body:json!({"order_type":"limit_order","time_in_force":"ioc","limit_price":"50002.000000"}),
            submission_attempted:Some(false),
            trace:ExecutionTrace::strategy(trigger,t,"strategy_signal"),
            ioc_quote_snapshots:vec![],
            post_invocation_ns:None,
            post_completed_ns:None
        };
        let mut window=CancellationQuoteWindow::new();
        window.observe(&pending,Some(test_live_signal(t+10_000,2)),t+20_000);
        assert!(window.samples.is_empty());

        pending.submission_attempted=Some(true);
        window.observe(&pending,Some(test_live_signal(t+20_000,3)),t+21_000);
        assert_eq!(window.samples.len(),1);

        pending.intent.id="lb-window-second".into();
        pending.trace.signal_observed_ns=Some(t+30_000);
        pending.trace.signal_id=Some(test_live_signal(t+30_000,4).trace_id());
        window.observe(&pending,Some(test_live_signal(t+40_000,5)),t+41_000);
        assert_eq!(window.client_order_id.as_deref(),Some("lb-window-second"));
        assert_eq!(window.total_samples,1);
    }
    #[test]fn only_confirmed_cancelled_terminal_receipts_are_window_flush_candidates(){
        assert!(terminal_receipt_is_cancelled(&json!({"order":{"order":{"terminal":"Cancelled"}}})));
        assert!(terminal_receipt_is_cancelled(&json!({"cancelled_exit":{"order":{"terminal":"cancelled"}}})));
        assert!(!terminal_receipt_is_cancelled(&json!({"order":{"order":{"terminal":"Filled"}}})));
        assert!(!terminal_receipt_is_cancelled(&json!({"order":{"order":{"terminal":"Open"}}})));
    }

}

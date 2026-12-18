//! Concurrent Demo network lanes with a single durable journal coordinator.
//! The local executor never awaits network I/O while admitting another asset.
//! A bounded account snapshot is invalidated on account events and journal
//! transitions. Unknown submissions are reconciled, never retried.
use crate::{demo_owner::{Market,Cycle},demo_recovery::Reader,demo_writer::{DemoWriter,Submission},
    demo_private::Status,leadlag::{Action,Asset,Signal,MAX_AGE_NS,DEMO_ENTRY_GAP_PPM,DEMO_EXIT_GAP_QUARTER_PPM},leadlag_execution::{Lane,Outcome,Intent,Direction,Terminal},
    leadlag_store::DurableRuntime,demo_order::{Prepared,Product,SignalPriceSource,SHARED_CAPITAL_MICRO},
    signal_ipc::Latest,Side};
use std::{path::Path,rc::Rc,time::{Instant,Duration}};
use tokio::{sync::{watch,Notify},task::JoinHandle};
use std::sync::Arc;
use serde_json::{json,Value};
type R<T>=Result<T,Box<dyn std::error::Error>>;
const ASSETS:[Asset;2]=[Asset::Btc,Asset::Eth];
use crate::demo_latency::Window;
use crate::demo_execution_match::{Audit,GuardTrace};
use crate::demo_writer::PostTiming;
const REFRESH:Duration=Duration::from_millis(1500);
const FAST_REFRESH:Duration=Duration::from_millis(1250);
fn group_interval(i:usize)->Duration{if i==1{REFRESH}else{FAST_REFRESH}}
const RETRY:Duration=Duration::from_millis(500);
fn reconcile_retry(attempts:u32)->Duration{Duration::from_millis(500u64<<attempts.saturating_sub(1).min(3))}
fn retry_delay(failures:u32,urgent:bool)->Duration{
    // Keep the bounded background polling cadence for fresh signals or
    // owned exposure; exponential delay is useful only when completely idle.
    if urgent{REFRESH}else{Duration::from_secs(1u64<<failures.min(3))}
}
const MAX_IOC_RETRIES:u8=1;
// Retry only a confirmed zero-fill cancellation, never a timeout or partial
// fill. A fresh signal episode starts a new budget; a restart conservatively
// exhausts the old budget until a different *valid* signal action is observed.
#[derive(Clone,Debug)]
struct IocRetry{
    action:Action,attempts:u8,root:Option<String>,price_after_ns:u64,eligible_until_ns:u64,continuous:bool,
}
impl Default for IocRetry{
    fn default()->Self{Self{action:Action::Hold,attempts:0,root:None,price_after_ns:0,eligible_until_ns:0,continuous:true}}
}
fn intent_action(i:&Intent)->Action{match(i.side,i.reduce_only){
    (Direction::Buy,false)=>Action::OpenLong,(Direction::Sell,false)=>Action::OpenShort,
    (Direction::Buy,true)=>Action::CloseShort,(Direction::Sell,true)=>Action::CloseLong,
}}
impl IocRetry{
    fn restored(i:Option<Intent>)->Self{match i{
        Some(i)=>Self{action:intent_action(&i),attempts:MAX_IOC_RETRIES+1,root:None,price_after_ns:0,eligible_until_ns:0,continuous:false},
        None=>Self::default(),
    }}
    fn observe(&mut self,action:Action,fresh:bool,pending:bool){
        if !fresh{return}
        if pending{
            if action!=self.action{self.continuous=false;}
        }else if action!=self.action{
            *self=Self{action,..Self::default()};
        }
    }
    #[cfg(test)]
    fn confirmed(&mut self,e:&crate::demo_reconcile::Evidence,now:u64){
        self.confirm_terminal(&e.order,e.order_diagnostics.as_ref(),e.fills.is_empty(),now);
    }
    fn confirm_terminal(&mut self,o:&crate::leadlag_execution::OrderEvidence,d:Option<&crate::demo_reconcile::OrderDiagnostics>,zero_verified:bool,now:u64){
        self.eligible_until_ns=0;
        let exact=self.root.as_deref().is_some_and(|root|
            (self.attempts==1&&root==o.id.as_str())||
            (self.attempts==2&&o.id.strip_suffix("-r")==Some(root)));
        if exact&&o.filled==0&&o.terminal==Terminal::Cancelled&&zero_verified
            &&d.and_then(|d|d.cancellation_reason.as_deref())==Some("no_match_at_price"){
            if !self.continuous{
                // A genuinely new signal episode was observed while the old
                // IOC was pending. Re-arm only after proven zero fill.
                // The next fresh observation plans a new unique intent.
                *self=Self::default();
            }else if self.attempts==1{
                self.eligible_until_ns=now.saturating_add(MAX_AGE_NS);
            }
        }
    }
    fn retry_blocker(&self,now:u64,d:Option<crate::demo_order::DemoQuote>)->Option<&'static str>{
        if self.attempts!=1{return Some("ioc_retry_budget_exhausted")}
        if !self.continuous{return Some("ioc_retry_signal_interrupted")}
        if self.eligible_until_ns==0{return Some("ioc_retry_zero_fill_not_eligible")}
        if self.eligible_until_ns<=now{return Some("ioc_retry_window_expired")}
        if !d.is_some_and(|d|d.quote.received_ns>self.price_after_ns){return Some("ioc_retry_fresh_demo_price_missing")}
        None
    }
    fn can_retry(&self,now:u64,d:Option<crate::demo_order::DemoQuote>)->bool{
        self.retry_blocker(now,d).is_none()
    }
    fn next_id(&self,now:u64,i:usize)->Option<String>{
        if self.attempts==0{Some(format!("hft-{:016x}-{}",now,i))}
        else if self.attempts==1&&self.eligible_until_ns>now{Some(format!("{}-r",self.root.as_deref()?))}
        else{None}
    }
    fn admitted(&mut self,id:&str,now:u64){
        if self.attempts==0{self.root=Some(id.to_owned());self.price_after_ns=now;}
        self.attempts=self.attempts.saturating_add(1);self.eligible_until_ns=0;
    }
}
type Epoch=(u64,u64,u64,bool,bool);
fn epoch(s:Status)->Epoch{(s.notifications,s.reconnects,s.gaps,s.authenticated,s.fresh_transport(crate::status::unix_ms()))}
fn pos(l:&Lane)->Option<Side>{l.position()}
fn index(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
pub fn market_at(latest:&Latest,now:u64)->[Option<Market>;2]{
    let s=latest.signals(now);let d=latest.demos(now);
    [0,1].map(|i|Some(Market{signal:s[i]?,demo:d[i]?}))
}
fn entry(a:Action)->bool{matches!(a,Action::OpenLong|Action::OpenShort)}
fn label(a:Asset)->&'static str{if a==Asset::Btc{"BTC"}else{"ETH"}}
/// Guard the executable market, not a modeled production fill. The original
/// production rule must agree with the Demo BBO and the worst permitted IOC
/// price must leave room for the configured convergence target and fees.
pub fn price_guard(m:Market,a:Action,p:Product,limit:i64,now:u64)->bool{
    if !entry(a){return true}
    let Some(s)=Signal::new(m.signal.asset,m.signal.binance,m.demo.quote,now)else{return false};
    if s.evaluate_with_gaps(DEMO_ENTRY_GAP_PPM,DEMO_EXIT_GAP_QUARTER_PPM).flat!=a{return false}
    let q=m.demo.quote;
    let price=limit.max(s.binance.ask).max(q.ask) as i128;
    let edge=if a==Action::OpenLong{s.binance.bid as i128-limit as i128}else{limit as i128-s.binance.ask as i128};
    let residual=if p.asset==Asset::Btc{25_000_000}else{(q.ask as i128+3199)/3200};
    let cost=(price*p.fee_gst_ppm as i128*2+999_999)/1_000_000;
    edge>residual+cost+p.tick_micro as i128
}
type LaneEvidence=(i32,bool,bool,u64);
const GROUPS:[&str;5]=["wallet","configuration","btc_product","eth_product","risk_bracket"];
#[derive(Clone,Copy)]
enum Part{Wallet(i64,u64),Config([bool;2],u64),Market((&'static str,u64)),Risk([i32;2],[bool;2],[Option<u64>;2],u64)}
impl Part{
    fn at(self)->u64{match self{Self::Wallet(_,t)|Self::Config(_,t)|Self::Market((_,t))|Self::Risk(_,_,_,t)=>t}}
}
#[derive(Clone,Copy)]
struct TimedPart{part:Part,epoch:Epoch,generation:u64,finished:u64}
impl TimedPart{
    fn valid(self,now:u64,ep:Epoch,g:u64)->bool{
        let at=self.part.at();self.epoch==ep&&self.generation==g&&at<=self.finished&&self.finished<=now&&now-at<=MAX_AGE_NS&&(ep.4||now-self.finished<=100_000_000)
    }
}
fn combine(parts:[Option<TimedPart>;5],now:u64,ep:Epoch,g:u64)->Option<Snapshot>{
    let [w,c,b,e,r]=parts;
    let (w,c,b,e,r)=(w?,c?,b?,e?,r?);
    if ![w,c,b,e,r].iter().all(|p|p.valid(now,ep,g)){return None}
    let (Part::Wallet(available,_),Part::Config(isolated,_),Part::Market(m0),Part::Market(m1),Part::Risk(actual,protected,orders,_))=(w.part,c.part,b.part,e.part,r.part)else{return None};
    // Oldest evidence sets the common expiry. A newly completed read
    // cannot make older risk, wallet or configuration evidence younger.
    let at=[w,c,b,e,r].iter().map(|p|p.part.at()).min()?;
    let finished=[w,c,b,e,r].iter().map(|p|p.finished).min()?;
    Some(Snapshot{available,lanes:[(actual[0],protected[0],isolated[0],at),(actual[1],protected[1],isolated[1],at)],market:[m0,m1],orders,epoch:ep,generation:g,finished})
}

// An unrelated product status failure must not block the other asset.
// Wallet, configuration and BOTH positions/protection remain shared risk
// evidence. All contributing timestamps retain the original two-second TTL.
fn local_snapshot(mut parts:[Option<TimedPart>;5],a:Asset,now:u64,ep:Epoch,g:u64)->Option<Snapshot>{
    let i=index(a);let market=parts[2+i]?;
    if !market.valid(now,ep,g){return None}
    let other=2+(1-i);
    parts[other]=Some(TimedPart{part:Part::Market(("unknown",market.part.at())),..market});
    combine(parts,now,ep,g)
}
#[derive(Clone,Copy)]
struct Snapshot{
    available:i64,lanes:[LaneEvidence;2],market:[(&'static str,u64);2],
    orders:[Option<u64>;2],epoch:Epoch,generation:u64,finished:u64,
}
impl Snapshot{
    fn deadline(&self)->u64{self.lanes.iter().map(|x|x.3).min().unwrap_or(0).saturating_add(MAX_AGE_NS)}
    fn valid(&self,now:u64,ep:Epoch,g:u64)->bool{
        self.epoch==ep&&self.generation==g&&self.finished<=now&&
        self.lanes.iter().all(|x|x.3<=now&&now-x.3<=MAX_AGE_NS)&&
        // A disconnected/unready notification stream may not extend cache
        // lifetime. Only use a just-completed authoritative REST bracket.
        (ep.4||now-self.finished<=100_000_000)
    }
}
#[derive(Default)]
struct Metrics{
    snapshot_success:u64,snapshot_failure:u64,snapshot_invalidated:u64,last_snapshot_ms:u64,background_reads_preempted:u64,
    candidates:[u64;2],price_rejected:[u64;2],prepared:[u64;2],acknowledged:[u64;2],
    demo_payloads:[u64;2],signal_fallback_payloads:[u64;2],payload_unavailable:[u64;2],same_asset_pending:[u64;2],
    ioc_retry_submitted:[u64;2],ioc_retry_eligible:[u64;2],ioc_retry_filled:[u64;2],ioc_retry_zero:[u64;2],ws_terminal_hints:[u64;2],
    not_sent:[u64;2],reconciled:[u64;2],reconcile_error:[u64;2],cache_admission:[u64;2],
    signal_to_prepare_ms:[u64;2],persist_ms:[u64;2],post_ack_ms:[u64;2],reconcile_ms:[u64;2],
    group_success:[u64;5],group_failure:[u64;5],group_invalidated:[u64;5],group_latency:[Window;5],snapshot_ready_transitions:u64,blocked_recovery:[u64;2],blocked_market:[u64;2],blocked_episode:[bool;2],
    signal_eval_ns:[Window;2],payload_build_ns:[Window;2],admission_ns:[Window;2],post_task_ns:[Window;2],reconcile_task_ns:[Window;2],
    snapshot_latency:Window,prepare_latency:[Window;2],persist_latency:[Window;2],post_latency:[Window;2],reconcile_latency:[Window;2],budget_rejected:[u64;2],
}
pub struct FastOwner{
    state:DurableRuntime,reader:Rc<Reader>,writer:Rc<DemoWriter>,ram_startup_verified:bool,
    cache:Option<Snapshot>,local:[Option<Snapshot>;2],parts:[Option<TimedPart>;5],refresh:[Option<JoinHandle<R<TimedPart>>>;5],
    posts:[Option<(Instant,JoinHandle<(R<Submission>,GuardTrace,PostTiming)>)>;2],
    audit:Audit,completion:Arc<Notify>,ioc_retry:[IocRetry;2],
    rec:[Option<(Instant,u64,JoinHandle<R<crate::demo_reconcile::ExecutionProof>>)>;2],
    accounting_tasks:[Option<(crate::demo_reconcile::DeferredReceipt,JoinHandle<R<Vec<crate::demo_reconcile::FillReceipt>>>)>;2],
    accounting_retry:[Instant;2],accounting_failures:[u32;2],unprotected_exit:[bool;2],
    retry:[Instant;2],next_refresh:[Instant;5],last_refresh_start:[Instant;5],failures:[u32;5],generation:u64,last_epoch:Option<Epoch>,
    group_errors:[Option<&'static str>;5],group_error_ns:[u64;5],reconcile_errors:[Option<&'static str>;2],reconcile_attempts:[u32;2],
    last_snapshot_error:Option<&'static str>,last_ready_sample:Instant,ready_ns:u64,observed_ns:u64,previous_ready:bool,metrics:Metrics,last_actions:[Action;2],candidate_since:[u64;2],
}
impl FastOwner{
    pub async fn connect(dir:&Path)->R<Self>{
        let reader=Reader::connect_fast(dir).await?;
        let (account,products)=reader.identity();
        let writer=DemoWriter::connect_fast((account,products)).await?;
        let mut state=if dir.join("ram-first-session.pending").try_exists()?{
            // Explicit testnet opt-in; recovered state retains its exclusive
            // owner lock. Normal startup still verifies the new session.
            let recovered=crate::demo_recovery::recover_reconciled_ram_session(dir).await?;
            if recovered.account_identity()!=account||recovered.product_ids()!=products{return Err("RAM recovery exchange identity mismatch".into())}
            recovered
        }else{
            DurableRuntime::open(dir,account,products).map_err(|e|->Box<dyn std::error::Error>{
                match e.kind(){std::io::ErrorKind::WouldBlock=>"startup_journal_locked".into(),std::io::ErrorKind::PermissionDenied=>"startup_journal_permission_denied".into(),_=>e.into()}
            })?
        };
        // Opt-in testnet experiment; default runtime is unchanged.
        let completion=Arc::new(Notify::new());
        if std::env::var("HFT_DEMO_RAM_FIRST").as_deref()==Ok("YES"){state.start_ram_session(Some(completion.clone()))?;}
        let ram_startup_verified=!state.ram_first();
        let writer=Rc::new(writer);
        // Keep the isolated Demo order pool warm on the same host without
        // placing test orders. A low-rate public product GET refreshes the
        // connection before the exchange's idle timeout can expire.
        let keepwarm_writer=writer.clone();
        tokio::task::spawn_local(async move{
            loop{
                tokio::time::sleep(Duration::from_secs(30)).await;
                if let Err(e)=keepwarm_writer.warm_order_connection().await{
                    let diagnostic=crate::demo_diagnostics::reason(&e.to_string());
                    eprintln!("DEMO_ORDER_POOL_KEEPWARM_FAILED diagnostic={diagnostic}");
                }
            }
        });
        let now=Instant::now();
        let ioc_retry=state.last_direct_intents().map(IocRetry::restored);
        Ok(Self{state,reader:Rc::new(reader),writer,ram_startup_verified,
            cache:None,local:[None;2],parts:[None;5],refresh:std::array::from_fn(|_|None),posts:[None,None],completion,ioc_retry,audit:Audit::with_storage(crate::journal::utc_ns()?,&dir.parent().ok_or("missing journal parent")?.join("demo-matched-paper-trades"))?,rec:[None,None],accounting_tasks:[None,None],accounting_retry:[now;2],accounting_failures:[0;2],unprotected_exit:[false;2],retry:[now;2],next_refresh:[now;5],last_refresh_start:[now-REFRESH;5],
            failures:[0;5],generation:0,last_epoch:None,group_errors:[None;5],group_error_ns:[0;5],reconcile_errors:[None;2],reconcile_attempts:[0;2],last_snapshot_error:None,last_ready_sample:now,ready_ns:0,observed_ns:0,previous_ready:false,metrics:Metrics::default(),last_actions:[Action::Hold;2],candidate_since:[0;2]})
    }
    pub fn state(&self)->&DurableRuntime{&self.state}
    pub async fn finish_ram_session(&mut self)->R<()>{
        if !self.state.ram_first(){return Ok(())}
        if self.posts.iter().any(Option::is_some)||self.rec.iter().any(Option::is_some)||self.accounting_tasks.iter().any(Option::is_some){
            return Err("RAM-first shutdown has outstanding work; recovery fence retained".into())
        }
        self.reader.idle_flat_snapshot().await?;
        let now=crate::journal::utc_ns()?;
        for a in ASSETS{self.state.observe_recovery(a,0,true,now,now)?;}
        self.state.finish_ram_session()?;Ok(())
    }
    pub fn completion_notify(&self)->Arc<Notify>{self.completion.clone()}
    pub fn product(&self,a:Asset)->Option<Product>{self.reader.known_product(a)}
    pub fn product_ready(&self)->[bool;2]{self.reader.startup_ready()}
    pub fn lane_permits(&self)->[bool;2]{if !self.ram_startup_verified{return [false;2]}let ready=self.product_ready();[0,1].map(|i|ready[i]&&!self.state.runtime().demo[i].halted&&self.state.runtime().demo[i].pending.is_none()&&self.posts[i].is_none()&&self.rec[i].is_none()&&(self.state.runtime().demo[i].owned!=0||(self.state.deferred_count(ASSETS[i])==0&&!self.state.flat_check_pending(ASSETS[i]))))}
    pub fn paper_settings(&self)->([Option<Product>;2],[Option<u64>;2]){
        let ready=self.product_ready();
        (ASSETS.map(|a|if ready[index(a)]{self.product(a)}else{None}),[0,1].map(|i|self.metrics.post_latency[i].percentile(50)))
    }
    pub fn market_state(&self)->[(&'static str,u64);2]{[0,1].map(|i|self.local[i].map(|s|s.market[i]).unwrap_or(("unknown",0)))}
    pub fn verified_active_orders(&self)->Option<[Option<u64>;2]>{
        let s=self.cache?;
        if !self.state.recovery_ready()||self.state.runtime().demo.iter().any(|l|l.pending.is_some()||l.halted){return None}
        Some(s.orders)
    }
    pub fn diagnostic(&self)->Option<&'static str>{self.last_snapshot_error}
    pub fn report(&self)->Value{
        let m=&self.metrics;
        let groups=(0..5).map(|i|json!({"group":GROUPS[i],"success":m.group_success[i],"failure":m.group_failure[i],"invalidated":m.group_invalidated[i],"latency":m.group_latency[i].report(),"in_flight":self.refresh[i].is_some(),"last_error":self.group_errors[i],"last_error_ns":self.group_error_ns[i],"consecutive_failures":self.failures[i]})).collect::<Vec<_>>();
        let mut report=json!({"architecture":"independent_network_lanes_single_durable_coordinator",
            "background_snapshot":true,"independent_evidence_groups":true,"evidence_groups":groups,"snapshot_ready_transitions":m.snapshot_ready_transitions,"evidence_ready_fraction":if self.observed_ns>0{Some(self.ready_ns as f64/self.observed_ns as f64)}else{None},"snapshot_counter_semantics":"successful evidence compositions versus failed individual groups; use per-group rates for failure comparisons","latency_window":512,"snapshot_latency":m.snapshot_latency.report(),"http_reader_latency":self.reader.latency_report(),"http_writer_latency":self.writer.latency_report(),"snapshot_max_age_ms":MAX_AGE_NS/1_000_000,
            "snapshot_refresh_min_ms":FAST_REFRESH.as_millis(),"configuration_refresh_ms":REFRESH.as_millis(),"snapshot_success":m.snapshot_success,"snapshot_failure":m.snapshot_failure,
            "snapshot_invalidated":m.snapshot_invalidated,"last_snapshot_ms":m.last_snapshot_ms,"background_reads_preempted":m.background_reads_preempted,
            "snapshot_age_ms":self.cache.and_then(|s|crate::journal::utc_ns().ok().map(|n|n.saturating_sub(s.lanes[0].3)/1_000_000)),
            "submission_in_flight":self.posts.each_ref().map(|p|p.is_some()) ,"reconcile_in_flight":self.rec.each_ref().map(|p|p.is_some()),"accounting_in_flight":self.accounting_tasks.each_ref().map(|p|p.is_some()),"accounting_pending":ASSETS.map(|a|self.state.deferred_count(a)),"post_exit_flat_check_pending":ASSETS.map(|a|self.state.flat_check_pending(a)),"accounting_failures":self.accounting_failures,"verified_unprotected_exit_required":self.unprotected_exit});
        report["assets"]=json!(ASSETS.map(|a|{let i=index(a);json!({"asset":label(a),"candidates":m.candidates[i],"executable_price_rejections":m.price_rejected[i],
                "demo_quote_payloads":m.demo_payloads[i],"signal_fallback_payloads":m.signal_fallback_payloads[i],"payload_unavailable":m.payload_unavailable[i],"same_asset_pending_episodes":m.same_asset_pending[i],
                "ioc_retry_eligible":m.ioc_retry_eligible[i],"ioc_retry_submitted":m.ioc_retry_submitted[i],"ioc_retry_filled":m.ioc_retry_filled[i],"ioc_retry_zero_fill":m.ioc_retry_zero[i],"ws_terminal_hints":m.ws_terminal_hints[i],
                "blocked_by_account_recovery":m.blocked_recovery[i],"blocked_by_market_evidence":m.blocked_market[i],"prepared":m.prepared[i],"acknowledged":m.acknowledged[i],"not_sent":m.not_sent[i],"reconciled":m.reconciled[i],
                "reconcile_errors":m.reconcile_error[i],"last_reconcile_error":self.reconcile_errors[i],"reconcile_attempts":self.reconcile_attempts[i],"cache_admissions":m.cache_admission[i],
                "freshness_budget_rejections":m.budget_rejected[i],"entry_freshness_budget_ms":0,"candidate_to_prepare":m.prepare_latency[i].report(),"persist_latency":m.persist_latency[i].report(),"submit_task_latency":m.post_latency[i].report(),"reconcile_latency":m.reconcile_latency[i].report(),"last_signal_to_prepare_ms":m.signal_to_prepare_ms[i],"last_persist_ms":m.persist_ms[i],
                "last_submit_task_ms":m.post_ack_ms[i],"last_reconcile_ms":m.reconcile_ms[i]})}));
        report["local_order_path"]=json!({"mode":"signal_local_admission_order_post_verify","blocking_pre_order_gets":0,"single_payload_build":true,"immutable_direct_ticket":true,"intent_reread_before_post":false,"batched_intent_state_directory_sync":true,"predicted_ack_budget_ms":0,"background_verification":true,"background_verification_blocks_order":false,"extra_price_fee_guard":false,"demo_quote_required":false,"payload_prepared_at_signal":true,"parallel_asset_reconciliation":true,"same_asset_exit_independent_of_accounting":true,"ready_exit_prioritized_over_accounting_commit":true,"terminal_order_and_position_required":true,"new_entry_waits_for_deferred_accounting":true,"max_ioc_retries":MAX_IOC_RETRIES,"retry_requires_confirmed_zero_fill":true,"retry_requires_fresh_signal_and_demo_price":true,"retry_budget_recovered":true,"ioc_price_tolerance_bps":5,"ws_terminal_confirmation_with_rest_fallback":true,"background_reads_deferred_during_orders":true,"local_permit_ready":self.lane_permits(),"immutable_receipt_recovery_cache":true,"reconciliation_backoff_max_ms":4000,"per_asset_product_permit":false,"independent_product_startup":true,"product_startup_ready":self.reader.startup_ready(),"durable_intent":!self.state.ram_first(),"ram_first_experimental":self.state.ram_first(),"state_journal_background_worker":self.state.ram_first(),"state_journal_backlog":self.state.journal_backlog(),"ram_startup_verified":self.ram_startup_verified,"dirty_restart_requires_read_only_recovery":self.state.ram_first()});
        report["local_latency_ns"]=json!({"clock":"monotonic Instant; measured intervals include instrumentation overhead","demo_ipc_refresh_ns":crate::signal_ipc::DEMO_REFRESH_NS,"assets":ASSETS.map(|a|{let i=index(a);json!({"asset":label(a),"signal_evaluation":m.signal_eval_ns[i].report_ns(),"payload_build":m.payload_build_ns[i].report_ns(),"durable_admission":m.admission_ns[i].report_ns(),"submit_task":m.post_task_ns[i].report_ns(),"reconciliation_task":m.reconcile_task_ns[i].report_ns()})})});
        report["execution_matched_paper"]=self.audit.report();
        report
    }
    fn invalidate(&mut self){
        self.cache=None;self.local=[None;2];self.parts=[None;5];self.state.invalidate_recovery();self.generation=self.generation.saturating_add(1);
        self.metrics.snapshot_invalidated+=1;
        // A stale read-only request can complete safely. Its generation is
        // rejected; no POST or reconciliation task is cancelled.
    }
    // Only read-only background tasks can be preempted. Never cancel POST,
    // reconciliation, accounting or a lane's initial product discovery.
    fn preempt_background_reads(&mut self){
        let ready=self.reader.startup_ready();
        for i in 0..5{
            if (i==2||i==3)&&!ready[i-2]{continue}
            if let Some(h)=self.refresh[i].take(){
                h.abort();
                self.metrics.background_reads_preempted+=1;
            }
        }
    }
    fn launch_snapshot(&mut self,private:&watch::Receiver<Status>){
        // Prioritize actual order receipts over redundant diagnostic reads.
        // On admission redundant in-flight reads are preempted; new reads resume
        // after both local order lanes are resolved.
        let pending=self.state.runtime().demo.iter().any(|l|l.pending.is_some());
        let ready=self.reader.startup_ready();
        for i in 0..5{
            if pending&&!(i>=2&&i<=3&&!ready[i-2]){continue}
            if self.refresh[i].is_some()||Instant::now()<self.next_refresh[i]{continue}
            let reader=self.reader.clone();let writer=self.writer.clone();let ws=private.clone();let generation=self.generation;let ep=epoch(*ws.borrow());
            let flat=self.state.runtime().demo.iter().all(|l|l.owned==0&&l.pending.is_none()&&!l.halted);
            self.last_refresh_start[i]=Instant::now();self.next_refresh[i]=self.last_refresh_start[i]+group_interval(i);
            self.refresh[i]=Some(tokio::task::spawn_local(async move{
                // Initialization is asynchronous and may try alternate public
                // catalog routes. Allow it a separate bounded deadline.
                // TimedPart::valid still enforces the original 2s freshness
                // for every coherent risk/market snapshot.
                let budget=if (i==2||i==3)&&!ready[i-2]{Duration::from_secs(6)}else{Duration::from_nanos(MAX_AGE_NS)};
                let part=tokio::time::timeout(budget,async{
                    Ok::<Part,Box<dyn std::error::Error>>(match i{
                        0=>{let(v,t)=reader.wallet_snapshot().await?;Part::Wallet(v,t)},
                        1=>{let(v,t)=reader.config_snapshot().await?;Part::Config(v,t)},
                        2=>Part::Market(reader.market_snapshot(Asset::Btc,writer.market_transport()).await?),
                        3=>Part::Market(reader.market_snapshot(Asset::Eth,writer.market_transport()).await?),
                        _=>{let(a,p,o,t)=reader.risk_snapshot(flat).await?;Part::Risk(a,p,o,t)}
                    })
                }).await.map_err(|_|"account_snapshot_expired")??;
                let finished=crate::journal::utc_ns()?;
                if epoch(*ws.borrow())!=ep{return Err("account_epoch_changed".into())}
                Ok(TimedPart{part,epoch:ep,generation,finished})
            }));
        }
    }
    /// One small event-loop turn. Network tasks are local, independently
    /// polled by Tokio, and never mutate the durable coordinator directly.
    pub async fn drive(&mut self,latest:&watch::Receiver<Latest>,private:&watch::Receiver<Status>)->R<Cycle>{
        self.state.poll_journal_health()?;
        let now=crate::journal::utc_ns()?;let ep=epoch(*private.borrow());
        if self.last_epoch!=Some(ep){
            self.invalidate();self.last_epoch=Some(ep);
            // Wake pending reconciliation on notifications without hammering
            // the history API while an existing read is running.
            for i in 0..2{self.retry[i]=self.retry[i].min(Instant::now()+Duration::from_millis(100));}
            let ws=*private.borrow();
            for i in 0..2{
                // Never inspect an audit being written by a POST task.
                // Only an idle reconciler with an actual terminal hint needs
                // to read durable identity evidence; normal ticks do not.
                if self.posts[i].is_none()&&self.rec[i].is_none()&&self.state.pending_record_ready(ASSETS[i])&&self.retry[i]>Instant::now(){
                    if let (Some(intent),Some(h))=(self.state.runtime().demo[i].pending.as_ref(),ws.terminal_wakeup(i,crate::status::unix_ms())){
                        let a=ASSETS[i];
                        let ack=self.state.pending_ack_id(a)?;
                        let start=self.state.pending_start_us(a)?.ok_or("missing pending intent record")?;
                        // Incomplete WS snapshots can accelerate REST,
                        // never replace its lookup.
                        if h.evidence(intent,ack,start,now).is_some(){self.retry[i]=Instant::now();}
                    }
                }
            }
        }
        if self.cache.is_some_and(|s|!s.valid(now,ep,self.generation)){self.cache=None;}
        self.audit.sample(now,&latest.borrow());
        let mut submitted=false;let mut reconciled=false;
        for a in ASSETS{
            let i=index(a);
            if self.posts[i].as_ref().is_some_and(|(_,h)|h.is_finished()){
                let (start,h)=self.posts[i].take().unwrap();let (result,trace,timing)=h.await?;
                self.state.persist_ram_admission(a)?;
                let elapsed=start.elapsed();
                self.metrics.post_ack_ms[i]=elapsed.as_millis() as u64;
                self.metrics.post_task_ns[i].push(elapsed.as_nanos().min(u64::MAX as u128) as u64);
                if matches!(result,Ok(Submission::Acknowledged{..})){self.metrics.post_latency[i].push(self.metrics.post_ack_ms[i]);}
                if matches!(result,Ok(Submission::Acknowledged{..})){submitted=true;self.metrics.acknowledged[i]+=1;}
                if !matches!(result,Ok(Submission::Acknowledged{..})){
                    let reason=match &result{Ok(Submission::Unknown)=>"submission_unknown_reconcile_required",Err(e)=>crate::demo_diagnostics::reason(&e.to_string()),_=>"none"};
                    crate::demo_diagnostics::emit("order_submission_unverified",json!({"asset":label(a),"client_order_id":self.state.runtime().demo[i].pending.as_ref().map(|x|x.id.as_str()),"reason":reason,"elapsed_ms":self.metrics.post_ack_ms[i]}));
                }
                let proven_unsent=self.state.clear_proven_unsent(a)?;
                let at=crate::journal::utc_ns()?;
                self.audit.posted(i,at,trace,timing,matches!(result,Ok(Submission::Acknowledged{..})),matches!(result,Ok(Submission::Unknown)),proven_unsent);
                if proven_unsent{self.metrics.not_sent[i]+=1;reconciled=true;self.invalidate();}
                self.retry[i]=Instant::now();
                println!("DEMO_STAGE asset={} stage=post_result elapsed_ms={} acknowledged={} pending={}",label(a),self.metrics.post_ack_ms[i],matches!(result,Ok(Submission::Acknowledged{..})),self.state.runtime().demo[i].pending.is_some());
            }
            if self.rec[i].as_ref().is_some_and(|(_,_,h)|h.is_finished()){
                let (start,start_us,h)=self.rec[i].take().unwrap();let result=h.await?;
                let elapsed=start.elapsed();
                self.metrics.reconcile_ms[i]=elapsed.as_millis() as u64;
                self.metrics.reconcile_task_ns[i].push(elapsed.as_nanos().min(u64::MAX as u128) as u64);
                match result{
                    Ok(proof)=>{let was_pending=self.state.runtime().demo[i].pending.is_some();let now=crate::journal::utc_ns()?;let outcome=self.state.confirm_execution(a,&proof,start_us,now)?;let e=&proof.receipt;
                        if was_pending&&self.state.runtime().demo[i].pending.is_none()&&matches!(outcome,Outcome::Reconciled|Outcome::PartialHalt){
                            self.audit.terminal(i,now,e.order.filled,e.order.size,e.order.reduce_only,Some(&e.diagnostics));
                            if self.ioc_retry[i].attempts==2&&e.order.id.ends_with("-r"){
                                if e.order.filled==e.order.size{self.metrics.ioc_retry_filled[i]+=1;}else if e.order.filled==0{self.metrics.ioc_retry_zero[i]+=1;}
                            }
                            if outcome==Outcome::Reconciled{
                                self.ioc_retry[i].confirm_terminal(&e.order,Some(&e.diagnostics),proof.zero_fills_verified,now);
                                if self.ioc_retry[i].eligible_until_ns>now{self.metrics.ioc_retry_eligible[i]+=1;}
                            }
                        }
                        match outcome{
                        Outcome::Reconciled=>{if self.reconcile_errors[i].take().is_some(){crate::demo_diagnostics::emit("reconciliation_recovered",json!({"asset":label(a),"client_order_id":e.order.id,"exchange_order_id":e.exchange_order_id,"attempt":self.reconcile_attempts[i],"elapsed_ms":self.metrics.reconcile_ms[i]}));}self.reconcile_attempts[i]=0;self.metrics.reconcile_latency[i].push(self.metrics.reconcile_ms[i]);self.metrics.reconciled[i]+=1;reconciled=true;self.invalidate();
                            // A completed exit needs a fresh flat/protection bracket;
                            // do not wait for the periodic background timer.
                            if self.state.flat_check_pending(a){self.next_refresh[4]=Instant::now();}
                        }
                        Outcome::Wait=>{self.reconcile_errors[i]=Some("terminal_receipt_or_position_not_verified");crate::demo_diagnostics::emit("reconciliation_wait",json!({"asset":label(a),"client_order_id":e.order.id,"exchange_order_id":e.exchange_order_id,"reason":"terminal_receipt_or_position_not_verified","attempt":self.reconcile_attempts[i],"elapsed_ms":self.metrics.reconcile_ms[i]}));self.audit.block(i,now,"terminal_receipt_or_position_not_verified");},
                        _=>{self.invalidate();return Ok(Cycle::Halted)}
                    }},
                    Err(e)=>{let reason=crate::demo_diagnostics::reason(&e.to_string());self.reconcile_errors[i]=Some(reason);self.metrics.reconcile_error[i]+=1;crate::demo_diagnostics::emit("reconciliation_failed",json!({"asset":label(a),"client_order_id":self.state.runtime().demo[i].pending.as_ref().map(|x|x.id.as_str()),"reason":reason,"attempt":self.reconcile_attempts[i],"elapsed_ms":self.metrics.reconcile_ms[i],"retry_delay_ms":reconcile_retry(self.reconcile_attempts[i]).as_millis()}));self.audit.block(i,crate::journal::utc_ns()?,"reconciliation_request_or_evidence_failed");},
                }
                self.retry[i]=Instant::now()+if self.reconcile_errors[i].is_some(){reconcile_retry(self.reconcile_attempts[i])}else{RETRY};
                println!("DEMO_STAGE asset={} stage=reconcile elapsed_ms={} pending={}",label(a),self.metrics.reconcile_ms[i],self.state.runtime().demo[i].pending.is_some());
            }
            if self.state.runtime().demo[i].halted{return Ok(Cycle::Halted)}
            if self.posts[i].is_none()&&self.rec[i].is_none()&&self.state.pending_record_ready(a)&&Instant::now()>=self.retry[i]&&self.state.runtime().demo[i].pending.is_some(){
                if self.state.clear_proven_unsent(a)?{self.audit.unsent(i,crate::journal::utc_ns()?);self.metrics.not_sent[i]+=1;reconciled=true;self.invalidate();continue}
                if self.reader.known_product(a).is_none(){continue}
                let start=self.state.pending_start_us(a)?.ok_or("missing pending intent record")?;
                let intent=self.state.runtime().demo[i].pending.clone().ok_or("missing pending intent record")?;
                let ack=self.state.pending_ack_id(a)?;let posted=self.state.pending_terminal_receipt(a)?;let reader=self.reader.clone();let completion=self.completion.clone();
                let hint=private.borrow().terminal_hint(i,crate::status::unix_ms()).filter(|h|h.evidence(&intent,ack,start,crate::journal::utc_ns().unwrap_or(0)).is_some());
                if hint.is_some(){self.metrics.ws_terminal_hints[i]+=1;}
                self.reconcile_attempts[i]=self.reconcile_attempts[i].saturating_add(1);
                self.rec[i]=Some((Instant::now(),start,tokio::task::spawn_local(async move{let result=reader.confirm_execution(a,&intent,start,ack,posted,hint).await;completion.notify_one();result})));
            }
        }
        // A ready reduce-only exit gets first use of the coordinator.
        // Even completed fee receipts can require synchronous disk commits;
        // defer that work for this turn, without discarding the receipt.
        let exit_signals=latest.borrow().signals(crate::journal::utc_ns()?);
        let exit_ready=ASSETS.into_iter().any(|a|{
            let i=index(a);let l=&self.state.runtime().demo[i];
            l.owned!=0&&!l.halted&&l.pending.is_none()&&self.posts[i].is_none()&&self.rec[i].is_none()&&
                self.reader.startup_ready()[i]&&exit_signals[i].is_some_and(|sig|
                    self.unprotected_exit[i]||matches!(sig.evaluate_with_gaps(DEMO_ENTRY_GAP_PPM,DEMO_EXIT_GAP_QUARTER_PPM).for_position(pos(l)),Action::CloseLong|Action::CloseShort))
        });
        // Accounting is a separate per-asset FIFO. No accounting task is
        // joined on the signal/exit path; only a completed result is drained.
        if !exit_ready{for a in ASSETS{
            let i=index(a);
            if self.accounting_tasks[i].as_ref().is_some_and(|(_,h)|h.is_finished()){
                let (d,h)=self.accounting_tasks[i].take().unwrap();
                let accepted=match h.await?{
                    Ok(fills)=>self.state.complete_deferred(a,&d,&fills)?,
                    Err(e)=>{crate::demo_diagnostics::emit("deferred_accounting_failed",json!({"asset":label(a),"reason":crate::demo_diagnostics::reason(&e.to_string())}));false}
                };
                if accepted{self.accounting_failures[i]=0;self.accounting_retry[i]=Instant::now();}
                else{self.accounting_failures[i]=self.accounting_failures[i].saturating_add(1);self.accounting_retry[i]=Instant::now()+reconcile_retry(self.accounting_failures[i]);}
            }
            if self.accounting_tasks[i].is_none()&&Instant::now()>=self.accounting_retry[i]{
                if let Some(d)=self.state.deferred_front(a){
                    let reader=self.reader.clone();let task=d.clone();let completion=self.completion.clone();
                    self.accounting_tasks[i]=Some((d,tokio::task::spawn_local(async move{let r=reader.deferred_fills(a,&task).await;completion.notify_one();r})));
                }
            }
        }
        }
        let mut updated=false;
        for i in 0..5{
            if !self.refresh[i].as_ref().is_some_and(|h|h.is_finished()){continue}
            let h=self.refresh[i].take().unwrap();
            match h.await?{
                Ok(p)=>{
                    if p.valid(crate::journal::utc_ns()?,epoch(*private.borrow()),self.generation){
                        self.metrics.group_success[i]+=1;
                        if let Some(reason)=self.group_errors[i].take(){crate::demo_diagnostics::emit("background_recovered",json!({"group":GROUPS[i],"asset":if i==2{"BTC"}else if i==3{"ETH"}else{"shared"},"previous_reason":reason,"failures":self.failures[i],"elapsed_ms":self.last_refresh_start[i].elapsed().as_millis()}));}
                        self.failures[i]=0;
                        self.metrics.group_latency[i].push(p.finished.saturating_sub(p.part.at())/1_000_000);
                        if let Part::Risk(actual,protected,active,at)=p.part{
                            for j in 0..2{
                                if actual[j]==0&&active[j].is_none(){self.state.post_exit_flat_verified(ASSETS[j],at,crate::journal::utc_ns()?)?;}
                                let lane=&self.state.runtime().demo[j];
                                if lane.pending.is_none()&&lane.owned!=0&&actual[j]==lane.owned&&!protected[j]&&!self.unprotected_exit[j]{
                                    self.unprotected_exit[j]=true;
                                    crate::demo_diagnostics::emit("verified_missing_native_protection",json!({"asset":label(ASSETS[j]),"reduce_only_exit_required":true}));
                                }
                            }
                        }
                        self.parts[i]=Some(p);updated=true;
                    }else{self.metrics.group_invalidated[i]+=1;}
                },
                Err(e)=>{
                    if e.to_string()=="account_epoch_changed"{self.metrics.group_invalidated[i]+=1;continue}
                    // Explicit failure invalidates only the affected evidence;
                    // other groups continue independently. No partial snapshot
                    // can authorize an order. Retain no failed-group evidence.
                    self.parts[i]=None;self.cache=None;
                    self.metrics.group_failure[i]+=1;self.metrics.snapshot_failure+=1;
                    let reason=crate::demo_diagnostics::reason(&e.to_string());
                    self.group_errors[i]=Some(reason);self.group_error_ns[i]=crate::journal::utc_ns()?;
                    self.failures[i]=self.failures[i].saturating_add(1);
                    let urgent=self.state.runtime().demo.iter().any(|l|l.owned!=0||l.pending.is_some());
                    let delay=retry_delay(self.failures[i],urgent);
                    self.next_refresh[i]=Instant::now()+delay;
                    crate::demo_diagnostics::emit("background_failed",json!({"group":GROUPS[i],"asset":if i==2{"BTC"}else if i==3{"ETH"}else{"shared"},"reason":reason,"elapsed_ms":self.last_refresh_start[i].elapsed().as_millis(),"consecutive_failures":self.failures[i],"retry_delay_ms":delay.as_millis()}));
                }
            }
        }
        let now=crate::journal::utc_ns()?;let ep=epoch(*private.borrow());
        for p in &mut self.parts{if p.is_some_and(|x|!x.valid(now,ep,self.generation)){*p=None;}}
        let was_ready=self.cache.is_some();
        self.cache=combine(self.parts,now,ep,self.generation);
        if let Some(s)=self.cache{
            if updated{self.metrics.snapshot_success+=1;self.metrics.last_snapshot_ms=now.saturating_sub(s.lanes[0].3)/1_000_000;self.metrics.snapshot_latency.push(self.metrics.last_snapshot_ms);}
            if !was_ready{self.metrics.snapshot_ready_transitions+=1;}
        }
        self.last_snapshot_error=(0..5).filter(|&i|self.group_errors[i].is_some()).max_by_key(|&i|self.group_error_ns[i]).and_then(|i|self.group_errors[i]);
        self.local=ASSETS.map(|a|local_snapshot(self.parts,a,now,ep,self.generation));
        // Background maintenance refreshes the local position validity
        // from the cached coherent risk bracket, independent of incoming signal action.
        // No private GET or awaited network future is on the order path.
        self.state.invalidate_recovery();
        if let Some(s)=self.local.iter().flatten().next().copied(){
            let mut safe=true;
            for a in ASSETS{
                let i=index(a);let(owned,protected,isolated,at)=s.lanes[i];
                let verified=isolated&&if self.state.runtime().demo[i].pending.is_some(){self.state.observe_pending_risk(a,owned,protected,at,now)?}else{self.state.observe_recovery(a,owned,protected,at,now)?};
                safe&=verified;
            }
            if !safe{self.invalidate();}
        }
        if !self.ram_startup_verified&&self.cache.is_some()&&self.state.recovery_ready()&&
            self.reader.startup_ready()==[true;2]{self.ram_startup_verified=true;}
        let tick=Instant::now();let elapsed=tick.duration_since(self.last_ready_sample).as_nanos().min(u64::MAX as u128) as u64;
        self.observed_ns=self.observed_ns.saturating_add(elapsed);if self.previous_ready{self.ready_ns=self.ready_ns.saturating_add(elapsed);}
        self.previous_ready=self.cache.is_some();self.last_ready_sample=tick;
        // Capture the signal and optional Demo pricing in one immutable snapshot.
        // Build both payloads here; the order stage never rereads market data.
        let snapshot=*latest.borrow();
        let now=crate::journal::utc_ns()?;
        let production=snapshot.signals(now);let demo=snapshot.demos(now);
        let market_fresh=production.iter().any(Option::is_some);
        let mut payloads:[Option<(Prepared,SignalPriceSource)>;2]=[None,None];
        for a in ASSETS{
            let i=index(a);let lane=&self.state.runtime().demo[i];
            if lane.owned==0&&lane.pending.is_none(){self.unprotected_exit[i]=false;}
            let signal_timer=Instant::now();
            let next=production[i].map(|sig|{
                if self.unprotected_exit[i]&&lane.owned!=0{
                    if lane.owned>0{Action::CloseLong}else{Action::CloseShort}
                }else{sig.evaluate_with_gaps(DEMO_ENTRY_GAP_PPM,DEMO_EXIT_GAP_QUARTER_PPM).for_position(pos(lane))}
            }).unwrap_or(Action::Hold);
            if production[i].is_some(){self.metrics.signal_eval_ns[i].push(signal_timer.elapsed().as_nanos().min(u64::MAX as u128) as u64);}
            self.audit.observe(i,now,next,production[i].is_some());
            if next!=self.last_actions[i]{
                self.metrics.blocked_episode[i]=false;self.candidate_since[i]=now;
                if next!=Action::Hold{self.metrics.candidates[i]+=1;}
            }
            self.last_actions[i]=next;
            self.ioc_retry[i].observe(next,production[i].is_some(),lane.pending.is_some());
            if next==Action::Hold{continue}
            if !self.ram_startup_verified{self.audit.block(i,now,"ram_first_waiting_for_startup_recovery");continue}
            if !self.reader.startup_ready()[i]{self.audit.block(i,now,"product_lane_uninitialized");continue}
            // Only this asset's unresolved order blocks this asset. BTC and
            // ETH continue to submit/verify in independent network tasks.
            if lane.pending.is_some()||self.posts[i].is_some()||self.rec[i].is_some(){
                self.audit.block(i,now,"pending_order_or_reconciliation");
                if !self.metrics.blocked_episode[i]{self.metrics.same_asset_pending[i]+=1;self.metrics.blocked_episode[i]=true;}
                continue
            }
            if entry(next)&&self.state.deferred_count(a)>0{self.audit.block(i,now,"deferred_accounting_pending");continue}
            if entry(next)&&self.state.flat_check_pending(a){self.audit.block(i,now,"post_exit_flat_check_pending");continue}
            let Some(sig)=production[i]else{continue};
            // If an IOC was sent for this signal, only the single confirmed
            // cancellation retry is eligible. No automatic price chasing.
            let retrying=self.ioc_retry[i].attempts>0;
            if retrying&&!self.ioc_retry[i].can_retry(now,demo[i]){
                self.audit.block(i,now,self.ioc_retry[i].retry_blocker(now,demo[i]).unwrap_or("ioc_retry_budget_or_fresh_price"));
                continue
            }
            let payload_timer=Instant::now();
            let Some(id)=self.ioc_retry[i].next_id(now,i)else{continue};
            let Some(intent)=lane.plan_action(next,&id,lane.owned)else{self.audit.block(i,now,"intent_ownership_or_state_gate");continue};
            let Some(product)=self.reader.known_product(a)else{continue};
            let Some(payload)=product.prepare_signal(&intent,sig,demo[i],now,SHARED_CAPITAL_MICRO)else{
                self.audit.block(i,now,"signal_payload_invalid_or_expired");
                self.metrics.payload_unavailable[i]+=1;continue
            };
            self.metrics.payload_build_ns[i].push(payload_timer.elapsed().as_nanos().min(u64::MAX as u128) as u64);
            payloads[i]=Some(payload);
        }
        let mut launched=false;
        // Exits before entries. Only local durable admission and the
        // immutable payload deadline remain between signal and submission.
        let mut assets=ASSETS;
        assets.sort_by_key(|a|self.state.runtime().demo[index(*a)].owned==0);
        for a in assets{
            let i=index(a);
            let Some((preview,source))=payloads[i].take()else{continue};
            let now=crate::journal::utc_ns()?;
            let deadline=preview.valid_until_ns;
            let persist=Instant::now();
            if now>=deadline{self.metrics.budget_rejected[i]+=1;self.audit.block(i,now,"local_deadline_expired");continue}
            let Some(ticket)=self.state.admit_ticket(a,preview,SHARED_CAPITAL_MICRO,now,deadline,&self.writer)?else{self.audit.block(i,now,"durable_admission_or_shared_reservation_gate");continue};
            self.metrics.admission_ns[i].push(persist.elapsed().as_nanos().min(u64::MAX as u128) as u64);
            let Some(product)=self.reader.known_product(a)else{continue};
            match source{SignalPriceSource::DemoBbo=>self.metrics.demo_payloads[i]+=1,SignalPriceSource::ProductionSignalBbo=>self.metrics.signal_fallback_payloads[i]+=1}
            let p=ticket.prepared();
            if self.ioc_retry[i].attempts==1{self.metrics.ioc_retry_submitted[i]+=1;}
            self.ioc_retry[i].admitted(&p.intent.id,now);
            self.audit.prepared(i,now,p,product);
            self.metrics.prepared[i]+=1;self.metrics.cache_admission[i]+=1;
            self.metrics.signal_to_prepare_ms[i]=now.saturating_sub(self.candidate_since[i])/1_000_000;
            self.metrics.persist_ms[i]=persist.elapsed().as_millis() as u64;
            self.metrics.persist_latency[i].push(self.metrics.persist_ms[i]);self.metrics.prepare_latency[i].push(self.metrics.signal_to_prepare_ms[i]);
            let writer=self.writer.clone();let completion=self.completion.clone();
            self.posts[i]=Some((Instant::now(),tokio::task::spawn_local(async move{
                let trace=std::cell::Cell::new(GuardTrace::default());
                // No second exchange or signal verification after durable admission.
                // The transport still enforces its immutable payload deadline.
                let guard=||{
                    let Ok(now)=crate::journal::utc_ns()else{trace.set(GuardTrace{at:0,reason:"clock_unavailable"});return false};
                    trace.set(GuardTrace{at:now,reason:"passed"});true
                };
                let timing=std::cell::Cell::new(PostTiming::default());
                let result=writer.submit_ticket(ticket,guard,|t|timing.set(t)).await;
                completion.notify_one();(result,trace.get(),timing.get())
            })));
            println!("DEMO_STAGE asset={} stage=prepared candidate_to_prepare_ms={} persist_ms={} price_source={}",label(a),self.metrics.signal_to_prepare_ms[i],self.metrics.persist_ms[i],source.label());
            launched=true;
        }
        if launched{self.preempt_background_reads();self.invalidate();}
        self.launch_snapshot(private);
        Ok(if submitted{Cycle::SubmittedNotFill}else if reconciled{Cycle::Reconciled}else if launched||self.state.runtime().demo.iter().any(|l|l.pending.is_some()){Cycle::UnknownRetained}else if !self.reader.startup_ready().iter().any(|r|*r){Cycle::WaitingForExchange}else if market_fresh{Cycle::NoIntent}else{Cycle::WaitingForMarket})
    }
}
#[cfg(test)]mod tests{
    use super::*;
    fn q(bid:i64,ask:i64,t:u64)->crate::Quote{crate::Quote{bid,ask,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:t,received_ns:t,sequence:1}}
    #[test]fn reconciliation_backoff_is_bounded(){assert_eq!(reconcile_retry(1),Duration::from_millis(500));assert_eq!(reconcile_retry(2),Duration::from_secs(1));assert_eq!(reconcile_retry(100),Duration::from_secs(4));}
    #[test]fn ioc_retry_is_bounded_to_confirmed_zero_fill_and_fresh_price(){
        use crate::leadlag_execution::OrderEvidence;
        use crate::demo_reconcile::{Evidence,OrderDiagnostics};
        let t=10_000_000_000;let mut r=IocRetry::default();
        r.observe(Action::OpenShort,true,false);
        let id=r.next_id(t,1).unwrap();r.admitted(&id,t);
        let mut d=crate::demo_order::DemoQuote{quote:q(2_000_000_000,2_000_100_000,t),mark_micro:2_000_000_000,mark_at:t};
        let mut e=Evidence{order:OrderEvidence{id:id.clone(),product_id:13,side:Direction::Sell,size:5,filled:0,reduce_only:false,terminal:Terminal::Cancelled},exchange_order_id:12,fills:vec![],actual_lots:0,protection_verified:false,isolated_verified:true,available_e8:10000000000,observed_ns:t+1,order_diagnostics:Some(OrderDiagnostics{cancellation_reason:Some("no_match_at_price".into()),..Default::default()})};
        assert!(!r.can_retry(t+1,Some(d)));
        r.confirmed(&e,t+1);assert!(!r.can_retry(t+2,Some(d)));
        assert_eq!(r.retry_blocker(t+2,Some(d)),Some("ioc_retry_fresh_demo_price_missing"));
        assert_eq!(r.retry_blocker(t+1+MAX_AGE_NS,Some(d)),Some("ioc_retry_window_expired"));
        d.quote.received_ns=t+2;
        assert!(r.can_retry(t+2,Some(d)));assert!(!r.can_retry(t+2,None));
        assert!(!r.can_retry(t+1+MAX_AGE_NS,Some(d)));
        let retry=r.next_id(t+2,1).unwrap();assert_eq!(retry,format!("{id}-r"));
        r.admitted(&retry,t+2);e.order.id=retry;r.confirmed(&e,t+3);
        assert!(!r.can_retry(t+4,Some(d)));assert!(r.next_id(t+4,1).is_none());
        r.observe(Action::Hold,false,false);assert_eq!(r.attempts,2);
        r.observe(Action::Hold,true,false);r.observe(Action::OpenShort,true,false);assert_eq!(r.attempts,0);
        let old=Intent{id,product_id:13,side:Direction::Sell,size:5,reduce_only:false,before:0};
        let mut restored=IocRetry::restored(Some(old));restored.observe(Action::OpenShort,true,false);
        assert!(restored.next_id(t+5,1).is_none());restored.observe(Action::Hold,true,false);assert_eq!(restored.attempts,0);
    }
    #[test]fn interrupted_episode_rearms_only_after_exact_confirmed_zero_fill(){
        let t=10_000_000_000;
        let mut r=IocRetry::default();
        r.observe(Action::OpenShort,true,false);
        let id=r.next_id(t,1).unwrap();r.admitted(&id,t);
        r.observe(Action::Hold,true,true);
        r.observe(Action::OpenShort,true,true);
        let mut o=crate::leadlag_execution::OrderEvidence{id:id.clone(),product_id:13,side:Direction::Sell,size:5,filled:0,reduce_only:false,terminal:Terminal::Cancelled};
        let d=crate::demo_reconcile::OrderDiagnostics{cancellation_reason:Some("no_match_at_price".into()),..Default::default()};
        r.confirm_terminal(&o,Some(&d),false,t+2);
        assert_eq!(r.attempts,1);
        o.id="foreign".into();
        r.confirm_terminal(&o,Some(&d),true,t+3);
        assert_eq!(r.attempts,1);
        o.id=id.clone();
        r.confirm_terminal(&o,Some(&d),true,t+4);
        r.observe(Action::OpenShort,true,false);
        assert_eq!(r.attempts,0);
        assert_ne!(r.next_id(t+5,1).unwrap(),id);
    }
    #[test]fn evidence_groups_never_mix_epoch_or_extend_oldest_timestamp(){
        let t=10_000_000_000;let ep=(1,2,0,true,true);let p=|part|Some(TimedPart{part,epoch:ep,generation:5,finished:t+100});
        let parts=[p(Part::Wallet(100_000_000,t)),p(Part::Config([true;2],t+10)),p(Part::Market(("operational",t+10))),p(Part::Market(("operational",t+10))),p(Part::Risk([0,0],[false;2],[None;2],t+10))];
        assert_eq!(combine(parts,t+100,ep,5).unwrap().deadline(),t+MAX_AGE_NS);
        assert!(combine(parts,t+MAX_AGE_NS+1,ep,5).is_none());assert!(combine(parts,t+100,ep,6).is_none());
        let mut missing=parts;missing[0]=None;assert!(combine(missing,t+100,ep,5).is_none());
        let mut mixed=parts;mixed[2].as_mut().unwrap().epoch=(2,2,0,true,true);assert!(combine(mixed,t+100,ep,5).is_none());
    }
    #[test]fn direct_admission_ignores_background_readiness_and_survives_restart(){
        use crate::leadlag_execution::Direction;
        let t=10_000_000_000;
        let d=std::env::temp_dir().join(format!("hft-direct-admit-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        std::fs::create_dir(&d).unwrap();
        #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;std::fs::set_permissions(&d,std::fs::Permissions::from_mode(0o700)).unwrap();}
        let mut state=DurableRuntime::open(&d,42,[12,13]).unwrap();
        let prepared=|a:Asset,id:&str,at:u64|{
            let (pid,px)=if a==Asset::Btc{(12,50_000_000_000)}else{(13,2_000_000_000)};
            let product=Product{asset:a,id:pid,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590};
            product.prepare(&crate::leadlag_execution::Intent{id:id.into(),product_id:pid,side:Direction::Buy,size:5,reduce_only:false,before:0},crate::demo_order::DemoQuote{quote:q(px,px+100_000,at),mark_micro:px,mark_at:at},at,100_000_000).unwrap()
        };
        let btc=prepared(Asset::Btc,"direct-btc",t);
        assert!(!state.recovery_ready());
        state.invalidate_recovery();
        assert!(state.admit_local(Asset::Btc,btc.clone(),100_000_000,t,t).unwrap().is_none());
        let accepted=state.admit_local(Asset::Btc,btc.clone(),100_000_000,t,t+MAX_AGE_NS).unwrap().unwrap();
        assert_eq!(accepted.body,btc.body);
        assert!(state.admit_local(Asset::Btc,btc,100_000_000,t,t+MAX_AGE_NS).unwrap().is_none());
        state.invalidate_recovery();
        assert!(!state.recovery_ready());
        let eth=prepared(Asset::Eth,"direct-eth",t);
        assert!(state.admit_local(Asset::Eth,eth.clone(),accepted.reserve_micro,t,t+MAX_AGE_NS).unwrap().is_none());
        assert!(state.admit_local(Asset::Eth,eth,100_000_000,t,t+MAX_AGE_NS).unwrap().is_some());
        let reserved=state.runtime().wallet.reserved();drop(state);
        let mut restored=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert_eq!(restored.runtime().wallet.reserved(),reserved);
        assert!(restored.runtime().demo.iter().all(|l|l.pending.is_some()));
        assert!(restored.admit_local(Asset::Btc,prepared(Asset::Btc,"direct-retry",t),100_000_000,t,t+MAX_AGE_NS).unwrap().is_none());
        drop(restored);std::fs::remove_dir_all(d).unwrap();
    }
    #[test]fn local_permit_is_independent_of_other_product_but_not_shared_risk(){
        let t=10_000_000_000;let ep=(1,2,0,true,true);
        let p=|part|Some(TimedPart{part,epoch:ep,generation:1,finished:t+100});
        let mut parts=[p(Part::Wallet(100_000_000,t)),p(Part::Config([true;2],t)),None,p(Part::Market(("operational",t))),p(Part::Risk([0,0],[false;2],[None;2],t))];
        assert!(combine(parts,t+100,ep,1).is_none());
        assert!(local_snapshot(parts,Asset::Btc,t+100,ep,1).is_none());
        assert!(local_snapshot(parts,Asset::Eth,t+100,ep,1).is_some());
        assert!(local_snapshot(parts,Asset::Eth,t+MAX_AGE_NS+1,ep,1).is_none());
        assert!(local_snapshot(parts,Asset::Eth,t+100,(2,2,0,true,true),1).is_none());
        parts[4]=None;assert!(local_snapshot(parts,Asset::Eth,t+100,ep,1).is_none());
    }
    #[test]fn urgent_retry_is_bounded_and_does_not_inherit_idle_backoff(){
        assert_eq!(retry_delay(10,false),Duration::from_secs(8));
        assert_eq!(retry_delay(10,true),REFRESH);
    }
    #[test]fn snapshot_never_extends_age_or_survives_account_change(){
        let t=10_000_000_000;let ep=(1,2,0,true,true);
        let s=Snapshot{available:100_000_000,lanes:[(0,false,true,t);2],market:[("operational",t);2],orders:[None;2],epoch:ep,generation:5,finished:t+100};
        assert!(s.valid(t+100,ep,5));assert!(!s.valid(t+MAX_AGE_NS+1,ep,5));assert!(!s.valid(t+100,ep,6));assert!(!s.valid(t+100,(2,2,0,true,true),5));
    }
    #[test]fn direct_payload_can_submit_when_legacy_profit_guard_rejects(){
        let t=10_000_000_000;let d=q(2_000_000_000,2_000_100_000,t);let b=q(2_004_600_000,2_004_700_000,t);
        let product=Product{asset:Asset::Eth,id:13,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590};
        let signal=Signal::new(Asset::Eth,b,d,t).unwrap();assert_eq!(signal.evaluate().flat,Action::OpenLong);
        let demo=crate::demo_order::DemoQuote{quote:q(2_010_000_000,2_010_100_000,t),mark_micro:2_010_000_000,mark_at:t};
        let lane=Lane::new(13).unwrap();let intent=lane.plan_action(Action::OpenLong,"direct-eth",0).unwrap();
        let (p,source)=product.prepare_signal(&intent,signal,Some(demo),t,SHARED_CAPITAL_MICRO).unwrap();
        assert_eq!(source,SignalPriceSource::DemoBbo);
        assert!(!price_guard(Market{signal,demo},Action::OpenLong,product,p.limit_micro,t));
        assert!(product.prepare_signal(&intent,signal,None,t,SHARED_CAPITAL_MICRO).is_some());
    }
    #[test]fn executable_price_guard_rejects_chasing_and_keeps_exit(){
        let t=10_000_000_000;let d=q(50_000_000_000,50_001_000_000,t);let b=q(50_200_000_000,50_201_000_000,t);
        let product=Product{asset:Asset::Btc,id:12,tick_micro:500_000,maintenance_ppm:5000,fee_gst_ppm:590};
        let mut m=Market{signal:Signal::new(Asset::Btc,b,d,t).unwrap(),demo:crate::demo_order::DemoQuote{quote:d,mark_micro:d.bid,mark_at:t}};
        assert!(price_guard(m,Action::OpenLong,product,50_025_000_000,t));
        m.demo.quote=q(50_180_000_000,50_181_000_000,t);
        assert!(!price_guard(m,Action::OpenLong,product,50_182_000_000,t));assert!(price_guard(m,Action::CloseLong,product,50_182_000_000,t));
    }
}

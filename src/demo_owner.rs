//! M9 bounded single-owner lifecycle. Production signal pairs and separate
//! Demo executable BBO/mark are inputs. Network calls never run on the shared
//! collector's hot path. No service or CLI activates this writer.
use crate::{leadlag::{Action,Asset,Signal,MAX_AGE_NS,DEMO_ENTRY_GAP_PPM,DEMO_EXIT_GAP_QUARTER_PPM},leadlag_store::DurableRuntime,
    leadlag_runtime::DemoEvidence,demo_order::DemoQuote,demo_recovery::Reader,
    demo_writer::{DemoWriter,Submission},leadlag_execution::Outcome};
use std::path::Path;
type R<T>=Result<T,Box<dyn std::error::Error>>;
const ASSETS:[Asset;2]=[Asset::Btc,Asset::Eth];
fn idx(a:Asset)->usize{if a==Asset::Btc{0}else{1}}
#[derive(Clone,Copy)]
pub struct Market{
    pub signal:Signal,
    /// Must originate from Demo market data, NOT production quotes.
    pub demo:DemoQuote,
}
pub(crate) fn usable(m:Market,a:Asset,now:u64)->bool{
    let q=m.demo.quote;
    m.signal.asset==a&&Signal::new(a,m.signal.binance,m.signal.delta,now).is_some()&&
    q.bid>0&&q.ask>=q.bid&&q.bid_size>0&&q.ask_size>0&&q.exchange_ns<=q.received_ns&&q.received_ns<=now&&now-q.exchange_ns<=MAX_AGE_NS&&
    m.demo.mark_micro>0&&m.demo.mark_at<=now&&now-m.demo.mark_at<=MAX_AGE_NS
}
#[derive(Debug,PartialEq,Eq)]
pub enum Cycle{IdleMonitoring,WaitingForRecovery,WaitingForMarket,WaitingForExchange,Halted,NoIntent,Reconciled,SubmittedNotFill,UnknownRetained}
// Real and simulated transports run the exact same owner state machine.
// Mock implementations are confined to unit tests, never a runtime option.
trait Backend{
    fn product(&self,a:Asset)->crate::demo_order::Product;
    fn market_operational(&self,_a:Asset,_now:u64)->bool{true}
    async fn available(&self)->R<i64>;
    async fn snapshot(&self,a:Asset)->R<(i32,bool,bool,u64)>;
    async fn snapshot_pair(&self,_flat_hint:bool)->R<(i64,[(i32,bool,bool,u64);2])>{
        let (available,btc,eth)=tokio::try_join!(self.available(),self.snapshot(Asset::Btc),self.snapshot(Asset::Eth))?;
        Ok((available,[btc,eth]))
    }
    async fn pending(&mut self,a:Asset,i:&crate::leadlag_execution::Intent,start:u64)->R<crate::demo_reconcile::Evidence>;
    async fn pending_ack(&mut self,a:Asset,i:&crate::leadlag_execution::Intent,start:u64,_ack:Option<u64>)->R<crate::demo_reconcile::Evidence>{self.pending(a,i,start).await}
    async fn submit(&mut self,state:&mut DurableRuntime,a:Asset,p:&crate::demo_order::Prepared)->R<Submission>;
}
pub(crate) struct Exchange{pub(crate) reader:Reader,pub(crate) writer:DemoWriter}
impl Backend for Exchange{
    fn product(&self,a:Asset)->crate::demo_order::Product{self.reader.product_for(a)}
    fn market_operational(&self,a:Asset,now:u64)->bool{
        let (status,at)=self.reader.market_state()[idx(a)];
        status=="operational"&&at>0&&at<=now&&now-at<=MAX_AGE_NS
    }
    async fn available(&self)->R<i64>{self.reader.available_micro().await}
    async fn snapshot(&self,a:Asset)->R<(i32,bool,bool,u64)>{self.reader.snapshot(a).await}
    async fn snapshot_pair(&self,flat_hint:bool)->R<(i64,[(i32,bool,bool,u64);2])>{self.reader.snapshot_pair(flat_hint).await}
    async fn pending(&mut self,a:Asset,i:&crate::leadlag_execution::Intent,start:u64)->R<crate::demo_reconcile::Evidence>{self.reader.pending_evidence(a,i,start).await}
    async fn pending_ack(&mut self,a:Asset,i:&crate::leadlag_execution::Intent,start:u64,ack:Option<u64>)->R<crate::demo_reconcile::Evidence>{self.reader.pending_evidence_ack(a,i,start,ack).await}
    async fn submit(&mut self,state:&mut DurableRuntime,a:Asset,p:&crate::demo_order::Prepared)->R<Submission>{state.submit_persisted(a,p,&mut self.writer).await}
}
pub struct Owner{pub(crate) state:DurableRuntime,pub(crate) backend:Exchange}
impl Owner{
    // Construction is explicitly gated, and only local Demo credentials may
    // be used. No deployment workflow calls this method.
    pub async fn connect(dir:&Path)->R<Self>{
        let reader=Reader::connect().await?;
        let writer=DemoWriter::connect_recovery().await?;
        let (account,products)=reader.identity();
        if writer.identity()!=(account,products){return Err("Demo reader/writer identity mismatch".into())}
        let state=DurableRuntime::open(dir,account,products).map_err(|e|->Box<dyn std::error::Error>{
            match e.kind(){
                std::io::ErrorKind::WouldBlock=>"startup_journal_locked".into(),
                std::io::ErrorKind::PermissionDenied=>"startup_journal_permission_denied".into(),
                _=>e.into(),
            }
        })?;
        Ok(Self{state,backend:Exchange{reader,writer}})
    }
    pub fn state(&self)->&DurableRuntime{&self.state}
    pub fn market_state(&self)->[(&'static str,u64);2]{self.backend.reader.market_state()}
    // Only expose an active-order baseline when both lanes have just passed
    // recovery checks and neither has submitted an unresolved intent.
    pub fn verified_active_orders(&self)->Option<[Option<u64>;2]>{
        if !self.state.recovery_ready()||self.state.runtime().demo.iter().any(|l|l.pending.is_some()||l.halted){return None}
        Some(self.backend.reader.active_order_ids())
    }
    // Every cycle starts from read-only reconciliation. Pending intents are
    // never resubmitted, even after a timeout, a restart or an expired quote.
    pub async fn cycle(&mut self,markets:[Option<Market>;2],id:&str)->R<Cycle>{
        run_cycle(&mut self.state,&mut self.backend,|| markets,id,crate::journal::utc_ns).await
    }
    /// Lightweight idle mode is allowed only when the durable journal is flat,
    /// all orders are resolved, and no fresh entry candidate exists. A periodic
    /// full check and every private-account notification still force the full
    /// path. The idle result never supplies order-admission evidence.
    pub async fn scheduled_cycle(&mut self,markets:impl Fn()->[Option<Market>;2],id:&str,force_full:bool,wake:impl std::future::Future<Output=()>)->R<Cycle>{
        let now=crate::journal::utc_ns()?;
        let current=markets();
        if !force_full&&idle_eligible(&self.state,current,now){
            self.state.invalidate_recovery();
            // Cancelling only the GET-only idle probe is safe. Never cancel an
            // admission or a pending reconciliation to chase a new signal.
            tokio::select!{
                r=self.backend.reader.idle_flat_snapshot()=>r?,
                _=wake=>return run_cycle(&mut self.state,&mut self.backend,markets,id,crate::journal::utc_ns).await,
            }
            // Do not consume a candidate using the idle snapshot. The next
            // iteration runs the full verification and reloads fresh quotes.
            let now=crate::journal::utc_ns()?;
            let current=markets();
            if !idle_eligible(&self.state,current,now){
                return run_cycle(&mut self.state,&mut self.backend,markets,id,crate::journal::utc_ns).await
            }
            return Ok(if current.iter().enumerate().any(|(i,m)|m.is_some_and(|m|usable(m,ASSETS[i],now))){Cycle::IdleMonitoring}else{Cycle::WaitingForMarket})
        }
        run_cycle(&mut self.state,&mut self.backend,markets,id,crate::journal::utc_ns).await
    }
    /// Reload public market evidence after private network checks, never extend freshness.
    pub async fn cycle_fresh(&mut self, markets:impl FnOnce()->[Option<Market>;2],id:&str)->R<Cycle>{
        run_cycle(&mut self.state,&mut self.backend,markets,id,crate::journal::utc_ns).await
    }
}
fn idle_eligible(state:&DurableRuntime,markets:[Option<Market>;2],now:u64)->bool{
    state.runtime().demo.iter().all(|l|l.owned==0&&l.pending.is_none()&&!l.halted)&&
        !markets.iter().enumerate().any(|(i,m)|m.is_some_and(|m|usable(m,ASSETS[i],now)&&m.signal.evaluate_with_gaps(DEMO_ENTRY_GAP_PPM,DEMO_EXIT_GAP_QUARTER_PPM).flat!=Action::Hold))
}
async fn run_cycle<B:Backend>(state:&mut DurableRuntime,backend:&mut B,markets:impl FnOnce()->[Option<Market>;2],id:&str,clock:impl Fn()->std::io::Result<u64>)->R<Cycle>{
        state.invalidate_recovery();
        let mut unresolved=false;
        let mut pending_error=None;
        for a in ASSETS{
            let i=idx(a);
            if state.runtime().demo[i].halted{return Ok(Cycle::Halted)}
            if let Some(start)=state.pending_start_us(a)?{
                let intent=state.runtime().demo[i].pending.clone().ok_or("pending identity")?;
                match backend.pending_ack(a,&intent,start,state.pending_ack_id(a)?).await{
                    Ok(e)=>match state.reconcile_verified(a,&e,clock()?)?{
                        Outcome::Reconciled=>return Ok(Cycle::Reconciled),
                        Outcome::Wait=>unresolved=true,
                        _=>return Ok(Cycle::Halted),
                    },
                    Err(e)=>{unresolved=true;if pending_error.is_none(){pending_error=Some(e);}}
                }
            }
        }
        // Independent reads overlap; no concurrent writes or intent admission.
        let flat_hint=state.runtime().demo.iter().all(|l|l.owned==0&&l.pending.is_none()&&!l.halted);
        let (available,snapshots)=backend.snapshot_pair(flat_hint).await?;
        let now=clock()?;
        for a in ASSETS{
            let (owned,protected,isolated,at)=snapshots[idx(a)];
            if !isolated{return Ok(Cycle::WaitingForRecovery)}
            let safe=if state.runtime().demo[idx(a)].pending.is_some(){
                state.observe_pending_risk(a,owned,protected,at,now)?
            }else{state.observe_recovery(a,owned,protected,at,now)?};
            if !safe{
                if let Some(e)=pending_error{return Err(e)}
                return Ok(Cycle::WaitingForRecovery)
            }
        }
        let markets=markets();
        let now=clock()?;
        let mut fresh=false;
        let mut tradable=false;
        for a in ASSETS{
            let i=idx(a);if state.runtime().demo[i].pending.is_some(){continue}
            if !backend.market_operational(a,now){state.shared_signal(a,None,None,now)?;continue}
            tradable=true;
            let Some(m)=markets[i].filter(|m|usable(*m,a,now))else{
                state.shared_signal(a,None,None,now)?;continue
            };
            fresh=true;
            state.shared_signal(a,Some(m.signal.binance),Some(m.signal.delta),now)?;
            let (owned,protected,isolated,at)=snapshots[i];
            let e=DemoEvidence{product:backend.product(a),quote:m.demo,account_verified:true,leverage_50x_verified:isolated,
                position_lots:owned,available_micro:available,snapshot_ns:at,protection_verified:protected};
            // At most one admission per cycle. Persist before transmission.
            let Some(p)=state.prepare_mock(a,e,now,id)?else{continue};
            let result=backend.submit(state,a,&p).await;
            state.invalidate_recovery();
            return match result{
                Ok(Submission::Acknowledged{..})=>Ok(Cycle::SubmittedNotFill),
                Ok(Submission::Unknown)=>Ok(Cycle::UnknownRetained),
                Err(_)=>Ok(Cycle::UnknownRetained),
            }
        }
        if let Some(e)=pending_error{return Err(e)}
        Ok(if unresolved{Cycle::UnknownRetained}else if !tradable{Cycle::WaitingForExchange}else if fresh{Cycle::NoIntent}else{Cycle::WaitingForMarket})
}
#[cfg(test)]mod tests{
    use super::*;
    use crate::{Quote,demo_order::Product};
    fn q(b:i64,a:i64,t:u64)->Quote{Quote{bid:b,ask:a,bid_size:500_000_000,ask_size:500_000_000,exchange_ns:t,received_ns:t,sequence:t}}
    fn market(a:Asset,t:u64)->Market{
        let p=if a==Asset::Btc{50_000_000_000}else{2_000_000_000};
        let delta=q(p,p+100_000,t);let b=q(p+150_000_000,p+151_000_000,t);
        Market{signal:Signal::new(a,b,delta,t).unwrap(),demo:DemoQuote{quote:delta,mark_micro:p,mark_at:t}}
    }
    struct Mock{now:u64,owned:[i32;2],calls:u32,terminal:Option<crate::demo_reconcile::Evidence>,unknown:bool,operational:bool}
    impl Backend for Mock{
        fn market_operational(&self,_:Asset,_:u64)->bool{self.operational}
        fn product(&self,a:Asset)->Product{Product{asset:a,id:if a==Asset::Btc{12}else{13},tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590}}
        async fn available(&self)->R<i64>{Ok(100_000_000)}
        async fn snapshot(&self,a:Asset)->R<(i32,bool,bool,u64)>{let owned=self.owned[idx(a)];Ok((owned,owned!=0,true,self.now))}
        async fn pending(&mut self,_:Asset,_:&crate::leadlag_execution::Intent,_:u64)->R<crate::demo_reconcile::Evidence>{
            self.terminal.take().ok_or_else(||"mock terminal unavailable".into())
        }
        async fn submit(&mut self,state:&mut DurableRuntime,a:Asset,p:&crate::demo_order::Prepared)->R<Submission>{
            use crate::{leadlag_execution::{Direction,OrderEvidence,Terminal},demo_reconcile::{Evidence,FillReceipt}};
            assert_eq!(state.runtime().demo[idx(a)].pending.as_ref(),Some(&p.intent));
            self.calls+=1;let i=&p.intent;
            let actual=i.before+if i.side==Direction::Buy{i.size}else{-i.size};
            self.owned[idx(a)]=actual;
            let oid=self.calls as u64;
            // Market exits have no limit price; mock fill evidence must still carry a positive execution price.
            let fill_price_micro=if p.limit_micro>0{p.limit_micro}else if i.product_id==12{50_000_000_000}else{2_000_000_000};
            self.terminal=Some(Evidence{order:OrderEvidence{id:i.id.clone(),product_id:i.product_id,side:i.side,size:i.size,filled:i.size,reduce_only:i.reduce_only,terminal:Terminal::Filled},
                exchange_order_id:oid,fills:vec![FillReceipt{id:format!("fill-{oid}"),lots:i.size,price_e8:fill_price_micro*100,commission_e8:10_000_000,created_at:"mock".into()}],
                actual_lots:actual,protection_verified:actual!=0,isolated_verified:true,available_e8:10_000_000_000,observed_ns:self.now,order_diagnostics:None});
            Ok(if self.unknown{Submission::Unknown}else{Submission::Acknowledged{exchange_order_id:oid}})
        }
    }
    #[tokio::test]async fn actual_owner_state_machine_mock_lost_ack_restart_and_exit(){
        let d=std::env::temp_dir().join(format!("m9-cycle-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));std::fs::create_dir(&d).unwrap();
        #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;std::fs::set_permissions(&d,std::fs::Permissions::from_mode(0o700)).unwrap();}
        let t=10_000_000_000;let a=Asset::Btc;let mut b=Mock{now:t,owned:[0;2],calls:0,terminal:None,unknown:true,operational:true};
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert_eq!(run_cycle(&mut s,&mut b,|| [Some(market(a,t)),None],"entry",||Ok(t)).await.unwrap(),Cycle::UnknownRetained);
        assert_eq!(b.calls,1);assert!(s.runtime().demo[0].pending.is_some());assert_eq!(s.runtime().demo[0].owned,0);
        drop(s);
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert_eq!(run_cycle(&mut s,&mut b,|| [None,None],"never-retry",||Ok(t)).await.unwrap(),Cycle::Reconciled);
        assert_eq!(b.calls,1);assert_eq!(s.runtime().demo[0].owned,5);
        let mut m=market(a,t);m.signal=Signal::new(a,m.signal.delta,m.signal.delta,t).unwrap();b.unknown=false;
        assert_eq!(run_cycle(&mut s,&mut b,|| [Some(m),None],"exit",||Ok(t)).await.unwrap(),Cycle::SubmittedNotFill);
        assert_eq!(s.runtime().demo[0].owned,5);
        assert_eq!(run_cycle(&mut s,&mut b,|| [None,None],"no-retry",||Ok(t)).await.unwrap(),Cycle::Reconciled);
        assert_eq!(b.calls,2);assert_eq!(s.runtime().demo[0].owned,0);assert_eq!(s.runtime().wallet.reserved(),0);
        let report=s.accounting_report();assert_eq!(report["assets"][0]["closed_receipt_pairs"],1);assert!(report["assets"][0]["net_e8"].is_null());
        drop(s);let s=DurableRuntime::open(&d,42,[12,13]).unwrap();assert_eq!(s.accounting_report(),report);drop(s);std::fs::remove_dir_all(d).unwrap();
    }
    #[tokio::test]async fn unresolved_lane_can_only_admit_other_with_protected_bounded_exposure(){
        let d=std::env::temp_dir().join(format!("m9-isolation-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        std::fs::create_dir(&d).unwrap();
        #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;std::fs::set_permissions(&d,std::fs::Permissions::from_mode(0o700)).unwrap();}
        let t=10_000_000_000;let mut b=Mock{now:t,owned:[0;2],calls:0,terminal:None,unknown:true,operational:true};
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        run_cycle(&mut s,&mut b,||[Some(market(Asset::Btc,t)),None],"entry-btc",||Ok(t)).await.unwrap();
        b.terminal=None;
        b.owned[0]=-5;
        assert!(run_cycle(&mut s,&mut b,||[None,Some(market(Asset::Eth,t))],"blocked-eth",||Ok(t)).await.is_err());
        assert_eq!(b.calls,1);
        b.owned[0]=5;
        assert_eq!(run_cycle(&mut s,&mut b,||[None,Some(market(Asset::Eth,t))],"entry-eth",||Ok(t)).await.unwrap(),Cycle::UnknownRetained);
        assert_eq!(b.calls,2);assert!(s.runtime().demo[0].pending.is_some());assert!(s.runtime().demo[1].pending.is_some());
        assert!(s.runtime().wallet.reserved()>0);
        drop(s);std::fs::remove_dir_all(d).unwrap();
    }
    #[tokio::test]async fn temporary_exchange_halt_keeps_reconciliation_but_blocks_new_orders(){
        let d=std::env::temp_dir().join(format!("m9-halt-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        std::fs::create_dir(&d).unwrap();
        #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;std::fs::set_permissions(&d,std::fs::Permissions::from_mode(0o700)).unwrap();}
        let t=10_000_000_000;let mut b=Mock{now:t,owned:[0;2],calls:0,terminal:None,unknown:false,operational:true};
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert_eq!(run_cycle(&mut s,&mut b,||[Some(market(Asset::Btc,t)),None],"entry",||Ok(t)).await.unwrap(),Cycle::SubmittedNotFill);
        b.operational=false;
        assert_eq!(run_cycle(&mut s,&mut b,||[None,None],"reconcile",||Ok(t)).await.unwrap(),Cycle::Reconciled);
        assert_eq!(s.runtime().demo[0].owned,5);
        assert_eq!(run_cycle(&mut s,&mut b,||[None,Some(market(Asset::Eth,t))],"halted",||Ok(t)).await.unwrap(),Cycle::WaitingForExchange);
        assert_eq!(b.calls,1);
        b.operational=true;
        assert_eq!(run_cycle(&mut s,&mut b,||[None,Some(market(Asset::Eth,t))],"resumed",||Ok(t)).await.unwrap(),Cycle::SubmittedNotFill);
        assert_eq!(b.calls,2);
        drop(s);std::fs::remove_dir_all(d).unwrap();
    }
    #[test]fn idle_path_only_for_flat_resolved_journal_without_candidate(){
        let d=std::env::temp_dir().join(format!("m9-idle-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));
        std::fs::create_dir(&d).unwrap();
        #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;std::fs::set_permissions(&d,std::fs::Permissions::from_mode(0o700)).unwrap();}
        let t=10_000_000_000;
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert!(idle_eligible(&s,[None,None],t));
        let m=market(Asset::Btc,t);
        assert!(!idle_eligible(&s,[Some(m),None],t));
        let mut hold=m;hold.signal=Signal::new(Asset::Btc,m.signal.delta,m.signal.delta,t).unwrap();
        assert!(idle_eligible(&s,[Some(hold),None],t));
        s.shared_signal(Asset::Btc,Some(m.signal.binance),Some(m.signal.delta),t).unwrap();
        assert!(s.observe_recovery(Asset::Btc,0,false,t,t).unwrap());
        assert!(s.observe_recovery(Asset::Eth,0,false,t,t).unwrap());
        let e=DemoEvidence{product:Product{asset:Asset::Btc,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590},quote:m.demo,account_verified:true,leverage_50x_verified:true,position_lots:0,available_micro:100_000_000,snapshot_ns:t,protection_verified:false};
        assert!(s.prepare_mock(Asset::Btc,e,t,"idle-block").unwrap().is_some());
        assert!(!idle_eligible(&s,[None,None],t));
        drop(s);std::fs::remove_dir_all(d).unwrap();
    }
    #[test]fn stale_demo_quote_blocks_even_fresh_production_signal(){
        let a=Asset::Btc;let t=10_000_000_000;let mut m=market(a,t);
        assert!(usable(m,a,t));m.demo.mark_at=t-MAX_AGE_NS-1;
        assert!(!usable(m,a,t));assert!(!usable(m,Asset::Eth,t));
    }
    #[test]fn handoff_and_durable_recovery_require_both_assets(){
        let d=std::env::temp_dir().join(format!("m9-owner-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));std::fs::create_dir(&d).unwrap();
        #[cfg(unix)]{use std::os::unix::fs::PermissionsExt;std::fs::set_permissions(&d,std::fs::Permissions::from_mode(0o700)).unwrap();}
        let t=10_000_000_000;let a=Asset::Btc;let m=market(a,t);
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        s.shared_signal(a,Some(m.signal.binance),Some(m.signal.delta),t).unwrap();
        let e=DemoEvidence{product:Product{asset:a,id:12,tick_micro:100_000,maintenance_ppm:5000,fee_gst_ppm:590},quote:m.demo,
            account_verified:true,leverage_50x_verified:true,position_lots:0,available_micro:100_000_000,snapshot_ns:t,protection_verified:false};
        assert!(s.observe_recovery(a,0,false,t,t).unwrap());
        assert!(s.prepare_mock(a,e,t,"m9-entry").unwrap().is_none());
        assert!(s.observe_recovery(Asset::Eth,0,false,t,t).unwrap());
        let p=s.prepare_mock(a,e,t,"m9-entry").unwrap().unwrap();assert_eq!(p.intent.size,5);
        assert!(s.runtime().wallet.reserved()>0);drop(s);
        let mut s=DurableRuntime::open(&d,42,[12,13]).unwrap();
        assert!(!s.recovery_ready());assert!(s.pending_start_us(a).unwrap().is_some());
        assert!(!s.observe_recovery(a,0,false,t,t).unwrap());
        assert!(s.runtime().demo[0].pending.is_some());assert!(s.runtime().wallet.reserved()>0);
        drop(s);std::fs::remove_dir_all(d).unwrap();
    }
}

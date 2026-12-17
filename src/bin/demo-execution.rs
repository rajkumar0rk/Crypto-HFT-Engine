//! Dedicated, explicitly armed Delta India Demo owner. No production writes.
use crypto_hft_engine::{demo_owner::{Market,Cycle},fast_demo_owner::FastOwner,demo_handoff::read_collector,signal_ipc::{Receiver,Latest},
    demo_order::DemoQuote,demo_market::DEMO_PUBLIC,leadlag::{Asset,Action,MAX_AGE_NS,DEMO_ENTRY_GAP_PPM,DEMO_EXIT_GAP_QUARTER_PPM},journal,status,execution::TESTNET};
use serde_json::{json,Value};
use std::{path::Path,time::Duration};
type R<T>=Result<T,Box<dyn std::error::Error>>;

#[cfg(test)]
fn demo_quote(v:&Value,a:Asset,now:u64)->Option<DemoQuote>{
    if v["mode"]!="demo_public_read_only"||v["endpoint"]!=DEMO_PUBLIC||v["connected"]!=true||v["orders_enabled"]!=false{return None}
    let t=v["updated_ns"].as_u64()?;
    if t>now||now-t>MAX_AGE_NS{return None}
    let name=if a==Asset::Btc{"BTC"}else{"ETH"};
    let mut rows=v["assets"].as_array()?.iter().filter(|x|x["asset"]==name);
    let row=rows.next()?;
    if rows.next().is_some()||row["fresh"]!=true{return None}
    let q:crypto_hft_engine::Quote=serde_json::from_value(row["quote"].clone()).ok()?;
    let mark_micro=row["mark_micro"].as_i64()?;
    let mark_at=row["mark_at_ns"].as_u64()?;
    if q.bid<=0||q.ask<q.bid||q.bid_size<=0||q.ask_size<=0||q.exchange_ns>q.received_ns||q.received_ns>now||now-q.exchange_ns>MAX_AGE_NS||
       mark_micro<=0||mark_at>now||now-mark_at>MAX_AGE_NS{return None}
    Some(DemoQuote{quote:q,mark_micro,mark_at})
}
fn markets(latest:&Latest)->[Option<Market>;2]{
    let Ok(now)=journal::utc_ns()else{return [None;2]};
    let s=latest.signals(now);let d=latest.demos(now);
    [0,1].map(|i|Some(Market{signal:s[i]?,demo:d[i]?}))
}
// Only fixed diagnostic codes are emitted, never raw API data or credentials.
fn reason(e:&dyn std::error::Error)->&'static str{crypto_hft_engine::demo_diagnostics::reason(&e.to_string())}
async fn run(root:&Path)->R<()>{
    if std::env::var("DELTA_BASE_URL").as_deref()!=Ok(TESTNET)||std::env::var("HFT_DEMO_WRITE").as_deref()!=Ok("YES"){return Err("Demo-only arm required".into())}
    let out=root.join("data/demo-execution-status.json");
    if crypto_hft_engine::demo_diagnostics::start(root.join("data/demo-diagnostics.jsonl")).is_err(){eprintln!("DEMO_DIAGNOSTICS_START_FAILED");}
    status::atomic_write(&out,&json!({"mode":"demo_execution","state":"connecting","orders_enabled":false,"updated_ns":journal::utc_ns()?}).to_string())?;
    // A dirty RAM session triggers automatic read-only crash inspection.
    // Never remove the fence or assume that missing history proves no order.
    // The exclusive owner lock is also held by the inspection routine.
    let dir=root.join("data/demo-execution-journal");
    let recovery_requested=std::env::var("HFT_DEMO_RAM_FIRST").as_deref()==Ok("YES")&&
        std::env::var("HFT_DEMO_RAM_AUTO_RECOVER").as_deref()==Ok("YES");
    if dir.join("ram-first-session.pending").try_exists()?&&!recovery_requested{
        let inspection=tokio::time::timeout(Duration::from_secs(30),
            crypto_hft_engine::demo_recovery::inspect_ram_recovery(&dir)).await;
        let report=match inspection{
            Ok(Ok(report))=>report,
            Ok(Err(e))=>json!({"mode":"ram_first_recovery_read_only","fence_retained":true,"orders_enabled":false,"reason":reason(e.as_ref())}),
            Err(_)=>json!({"mode":"ram_first_recovery_read_only","fence_retained":true,"orders_enabled":false,"reason":"recovery_inspection_timeout"})
        };
        status::atomic_write(&out,&json!({"mode":"demo_execution","state":"startup_recovery_required","orders_enabled":false,
            "diagnostic":"ram_first_recovery_required","recovery":report,"updated_ns":journal::utc_ns()?}).to_string())?;
        return Err("RAM-first session requires read-only exchange recovery; do not reset journal".into())
    }
    // Retry only the six explicit GET-only startup transport failures.
    // Journal, identity and leverage failures remain fail-closed.
    let mut startup_backoff=2;
    let mut owner=loop{
        if recovery_requested&&dir.join("ram-first-session.pending").try_exists()?{
            status::atomic_write(&out,&json!({"mode":"demo_execution","state":"startup_recovery_verifying","orders_enabled":false,"updated_ns":journal::utc_ns()?}).to_string())?;
        }
        match FastOwner::connect(&dir).await{
            Ok(owner)=>break owner,
            Err(e)=>{
                let diagnostic=reason(e.as_ref());
                let retry=matches!(diagnostic,"startup_reader_profile_request_failed"|"startup_reader_btc_product_request_failed"|"startup_reader_eth_product_request_failed"|"startup_writer_profile_request_failed"|"startup_writer_product_request_failed"|"startup_writer_leverage_request_failed");
                let state=if retry{"startup_retry"}else{"startup_failed"};
                eprintln!("DEMO_EXECUTION_STARTUP state={state} diagnostic={diagnostic}");
                status::atomic_write(&out,&json!({"mode":"demo_execution","state":state,"orders_enabled":false,"diagnostic":diagnostic,"diagnostic_logging":crypto_hft_engine::demo_diagnostics::report(),"updated_ns":journal::utc_ns()?}).to_string())?;
                if !retry{
                    if dir.join("ram-first-session.pending").try_exists()?{
                        let inspection=tokio::time::timeout(Duration::from_secs(30),crypto_hft_engine::demo_recovery::inspect_ram_recovery(&dir)).await;
                        let report=match inspection{Ok(Ok(v))=>v,_=>json!({"fence_retained":true,"orders_enabled":false})};
                        status::atomic_write(&out,&json!({"mode":"demo_execution","state":"startup_recovery_required","orders_enabled":false,"diagnostic":diagnostic,"recovery":report,"updated_ns":journal::utc_ns()?}).to_string())?;
                    }
                    return Err(e)
                }
                tokio::time::sleep(Duration::from_secs(startup_backoff)).await;
                startup_backoff=(startup_backoff*2).min(10);
            }
        }
    };
    let ipc=Receiver::bind(&root.join("data"))?;
    let mut market_events=ipc.latest.clone();
    let completion=owner.completion_notify();
    // New calibration model gets its own history; old paper results remain intact.
    let (paper_tx,paper_rx)=tokio::sync::watch::channel(owner.paper_settings());
    let shadow=crypto_hft_engine::demo_latency_shadow::start(root.join("data/demo-calibrated-latency-shadow.json"),ipc.latest.clone(),paper_rx);
    let mut private=crypto_hft_engine::demo_private::start(owner.state().account_identity(),owner.state().product_ids());
    let health_path=root.join("data/demo-private-health.json");
    let mut last_health=std::time::Instant::now()-Duration::from_secs(60);
    let mut last_health_key=None;
    let mut last_status=std::time::Instant::now()-Duration::from_secs(60);
    let mut previous_state=None;
    // An ordinary service stop can release the startup fence only after
    // verified flat recovery and no outstanding work. Otherwise leave it
    // durable, preventing an accidental re-arm after a crash or stop.
    #[cfg(unix)]
    let mut terminate=tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let shutdown=async{
        #[cfg(unix)]
        tokio::select!{_=tokio::signal::ctrl_c()=>{},_=terminate.recv()=>{}}
        #[cfg(not(unix))]
        {let _=tokio::signal::ctrl_c().await;}
    };
    tokio::pin!(shutdown);
    loop{
        let ws_before=*private.borrow_and_update();
        let started=std::time::Instant::now();
        let result=owner.drive(&ipc.latest,&private).await;
        let settings=owner.paper_settings();
        paper_tx.send_if_modified(|old|{let changed=old.1!=settings.1||(0..2).any(|i|old.0[i].map(|p|p.id)!=settings.0[i].map(|p|p.id));if changed{*old=settings;}changed});

        let cycle_ms=started.elapsed().as_millis().min(u64::MAX as u128) as u64;
        // Durable errors stop the owner. Transient REST failures are tracked
        // by the background refresh and cannot enable a stale write.
        let diagnostic=result.as_ref().err().map(|e|reason(e.as_ref())).or_else(||owner.diagnostic());
        let (state,_cycle_enabled,halted)=match result{
            Ok(Cycle::IdleMonitoring)=>("idle_monitoring",false,false),
            Ok(Cycle::Halted)=>("halted",false,true),
            Ok(Cycle::WaitingForRecovery)=>("waiting_for_recovery",false,false),
            Ok(Cycle::WaitingForMarket)=>("waiting_for_market",false,false),
            Ok(Cycle::WaitingForExchange)=>("waiting_for_exchange",false,false),
            Ok(Cycle::UnknownRetained)=>("unknown_reconcile",false,false),
            Ok(Cycle::SubmittedNotFill)=>("submitted_not_fill",false,false),
            Ok(Cycle::Reconciled)=>("reconciled",false,false),
            Ok(Cycle::NoIntent)=>("ready_no_intent",true,false),
            Err(_)=>("cycle_error",false,true),
        };
        // The global flag reports whether either asset can admit a new
        // intent. A pending BTC order does not disable ETH, or vice versa.
        let lane_permits=if halted{[false;2]}else{owner.lane_permits()};
        let enabled=lane_permits.iter().any(|r|*r);
        let report_due=previous_state!=Some(state)||last_status.elapsed()>=Duration::from_secs(1)||halted;
        if report_due{
        previous_state=Some(state);last_status=std::time::Instant::now();
        let ws=*private.borrow_and_update();
        let now_ms=status::unix_ms();
        let rest_orders=if matches!(state,"ready_no_intent"|"waiting_for_market"|"waiting_for_exchange")&&cycle_ms<2000{owner.verified_active_orders()}else{None};
        let hybrid_verified=rest_orders.is_some()&&ws_before.same_account_epoch(&ws,now_ms);
        let ws_order_state_matched=hybrid_verified&&rest_orders.is_some_and(|ids|ws.order_match(ids));
        let healthy_ms=ws.healthy_ms(now_ms);
        let health_key=(ws.fresh_transport(now_ms),ws.reconnects,ws.gaps,ws.heartbeat_timeouts,ws_order_state_matched);
        if last_health_key!=Some(health_key)||last_health.elapsed()>=Duration::from_secs(60){
            let report=json!({"mode":"demo_private_health","updated_ms":now_ms,"connected_at_ms":ws.connected_at_ms,"heartbeat_at_ms":ws.heartbeat_at_ms,"transport_ready":ws.fresh_transport(now_ms),"continuous_healthy_ms":healthy_ms,"longest_healthy_ms":ws.longest_healthy_ms,"one_hour_soak_passed":healthy_ms>=3_600_000,"connection_attempts":ws.reconnects,"disconnects":ws.disconnects,"gaps":ws.gaps,"heartbeat_timeouts":ws.heartbeat_timeouts,"subscription_mask":ws.subscription_mask,"hybrid_order_baseline_verified":hybrid_verified,"ws_order_state_matched":ws_order_state_matched,"ws_sequence_verified":ws.ready(),"rest_authoritative":true});
            status::durable_write(&health_path,report.to_string().as_bytes())?;
            last_health=std::time::Instant::now();last_health_key=Some(health_key);
        }
        let market_state=owner.market_state();
        let lanes=owner.state().runtime().demo.iter().enumerate().map(|(i,l)|json!({"owned_lots":l.owned,"pending":l.pending.is_some(),"halted":l.halted,"product_startup_ready":owner.product_ready()[i],"orders_enabled":lane_permits[i],"exchange_trading_status":market_state[i].0,"exchange_status_observed_ns":market_state[i].1})).collect::<Vec<_>>();
        let mut report=json!({"mode":"demo_execution","state":state,"orders_enabled":enabled,"write_armed":true,"diagnostic":diagnostic,"diagnostic_logging":crypto_hft_engine::demo_diagnostics::report(),"cycle_ms":cycle_ms,"execution_pipeline":owner.report(),"latency_paper_shadow":shadow.borrow().clone(),"signal_transport":"unix_datagram","signal_ipc_age_ms":ipc.latest.borrow().ages_ms(journal::utc_ns()?),"signal_ipc_age_ns":ipc.latest.borrow().ages_ns(journal::utc_ns()?),"signal_ipc_handoff_ns":ipc.latest.borrow().handoff_ns(),"private_ws_diagnostic":ws.diagnostic,"private_ws_unattributed_orders":ws.unattributed_orders,"private_ws_incomplete_order_snapshots":ws.incomplete_order_snapshots,"private_ws_last_order_shape":ws.last_order_shape,"private_ws_authenticated":ws.authenticated,"private_ws_notification_transport_ready":ws.notification_transport_ready(),"private_ws_subscription_mask":ws.subscription_mask,"private_ws_heartbeats":ws.heartbeats,"private_ws_order_shape_mask":ws.order_shape_mask,"private_ws_ready":ws.ready(),"rest_order_baseline_verified":rest_orders.is_some(),"hybrid_order_baseline_verified":hybrid_verified,"ws_order_state_matched":ws_order_state_matched,"ws_continuous_healthy_ms":healthy_ms,"ws_one_hour_soak_passed":healthy_ms>=3_600_000,"ws_heartbeat_timeouts":ws.heartbeat_timeouts,"ws_disconnects":ws.disconnects,"private_ws_order_snapshot_seen":ws.order_snapshot_seen,"private_ws_order_sequence_verified":ws.order_snapshots,"private_ws_position_snapshot":ws.position_snapshot,"private_ws_notifications":ws.notifications,"private_ws_gaps":ws.gaps,"private_ws_reconnects":ws.reconnects,"accounting":owner.state().accounting_report(),"updated_ns":journal::utc_ns()?,"lanes":lanes});
        report["entry_gap_ppm"]=json!(DEMO_ENTRY_GAP_PPM);
        report["entry_gap_pct"]=json!(DEMO_ENTRY_GAP_PPM as f64/10_000.0);
        report["exit_gap_quarter_ppm"]=json!(DEMO_EXIT_GAP_QUARTER_PPM);
        report["exit_gap_pct"]=json!(DEMO_EXIT_GAP_QUARTER_PPM as f64/40_000.0);
        status::atomic_write(&out,&report.to_string())?;
        let logged_ns=journal::utc_ns()?;
        println!("DEMO_EXECUTION logged_ns={logged_ns} state={state} orders_enabled={enabled} diagnostic={} cycle_ms={cycle_ms} private_ws_authenticated={} private_ws_ready={} ws_notifications={} ws_diagnostic={} ws_order_shape={} ws_unattributed={} ws_transport_ready={} ws_subscriptions={} ws_heartbeats={} ws_shape_mask={} hybrid_verified={} ws_order_match={} ws_healthy_ms={} ws_disconnects={} btc_market={} eth_market={}",diagnostic.unwrap_or("none"),ws.authenticated,ws.ready(),ws.notifications,ws.diagnostic,ws.last_order_shape,ws.unattributed_orders,ws.notification_transport_ready(),ws.subscription_mask,ws.heartbeats,ws.order_shape_mask,hybrid_verified,ws_order_state_matched,healthy_ms,ws.disconnects,market_state[0].0,market_state[1].0);
        if halted{return Ok(())}
        }
        tokio::select!{
            biased;
            _=&mut shutdown=>{
                if let Err(e)=owner.finish_ram_session().await{
                    eprintln!("DEMO_RAM_FIRST_STOP_RECOVERY_REQUIRED diagnostic={}",reason(e.as_ref()));
                }
                return Ok(())
            }
            _=market_events.changed()=>{},
            _=private.changed()=>{},
            _=completion.notified()=>{},
            _=tokio::time::sleep(Duration::from_millis(100))=>{},
        }

    }
}
#[tokio::main(flavor="current_thread")]
async fn main(){
    let a=std::env::args().collect::<Vec<_>>();
    if a.len()==2&&a[1]=="--help"{println!("demo-execution ROOT: explicitly armed Delta India Demo only; demo-execution --inspect-ram-recovery ROOT: read-only crash inspection");return}
    let inspect=a.len()==3&&a[1]=="--inspect-ram-recovery";
    if a.len()!=2&&!inspect{std::process::exit(2)}
    if rustls::crypto::CryptoProvider::get_default().is_none()&&rustls::crypto::ring::default_provider().install_default().is_err(){std::process::exit(1)}
    if inspect{
        match crypto_hft_engine::demo_recovery::inspect_ram_recovery(&Path::new(&a[2]).join("data/demo-execution-journal")).await{
            Ok(report)=>println!("{}",report),
            Err(e)=>{eprintln!("DEMO_RAM_RECOVERY_INSPECTION_FAILED diagnostic={}",reason(e.as_ref()));std::process::exit(1)}
        }
        return
    }
    if let Err(e)=tokio::task::LocalSet::new().run_until(run(Path::new(&a[1]))).await{eprintln!("DEMO_EXECUTION_FAILED diagnostic={}",reason(e.as_ref()));std::process::exit(1)}
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn error_details_are_allowlisted(){
        let e:Box<dyn std::error::Error>="account_snapshot_expired".into();
        assert_eq!(reason(e.as_ref()),"account_snapshot_expired");
        let e:Box<dyn std::error::Error>="unexpected sensitive response".into();
        assert_eq!(reason(e.as_ref()),"other_reconciliation_or_journal_error");
    }
    #[test]fn rejects_missing_stale_or_non_demo_market(){
        let t=10_000_000_000u64;
        let q=crypto_hft_engine::Quote{bid:50000000000,ask:50001000000,bid_size:500000000,ask_size:500000000,exchange_ns:t,received_ns:t,sequence:1};
        let mut v=json!({"mode":"demo_public_read_only","endpoint":DEMO_PUBLIC,"connected":true,"orders_enabled":false,"updated_ns":t,
            "assets":[{"asset":"BTC","fresh":true,"quote":q,"mark_micro":50000000000i64,"mark_at_ns":t}]});
        assert!(demo_quote(&v,Asset::Btc,t).is_some());
        assert!(demo_quote(&v,Asset::Eth,t).is_none());
        assert!(demo_quote(&v,Asset::Btc,t+MAX_AGE_NS+1).is_none());
        v["connected"]=json!(false);assert!(demo_quote(&v,Asset::Btc,t).is_none());
        v["connected"]=json!(true);v["endpoint"]=json!("production");assert!(demo_quote(&v,Asset::Btc,t).is_none());
    }
}

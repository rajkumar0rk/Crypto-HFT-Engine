//! Dedicated, explicitly armed Delta India Demo owner. No production writes.
use crypto_hft_engine::{demo_owner::{Owner,Market,Cycle},demo_handoff::read_collector,signal_ipc::{Receiver,Latest},
    demo_order::DemoQuote,demo_market::DEMO_PUBLIC,leadlag::{Asset,Action,MAX_AGE_NS},journal,status,execution::TESTNET};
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
fn reason(e:&dyn std::error::Error)->&'static str{
    match e.to_string().as_str(){
        "wallet_request_failed"=>"wallet_request_failed",
        "wallet_evidence_invalid"=>"wallet_evidence_invalid",
        "position_initial_failed"=>"position_initial_failed",
        "isolated_profile_failed"=>"isolated_profile_failed",
        "leverage_request_failed"=>"leverage_request_failed",
        "leverage_evidence_invalid"=>"leverage_evidence_invalid",
        "margined_position_request_failed"=>"margined_position_request_failed",
        "active_orders_request_failed"=>"active_orders_request_failed",
        "position_protection_evidence_invalid"=>"position_protection_evidence_invalid",
        "position_final_failed"=>"position_final_failed",
        "position_changed_during_snapshot"=>"position_changed_during_snapshot",
        "account_snapshot_expired"=>"account_snapshot_expired",
        "flat_snapshot_unexpected_exposure"=>"flat_snapshot_unexpected_exposure",
        "invalid reconciliation identity"=>"invalid_reconciliation_identity",
        "invalid bounded fill time window"=>"invalid_bounded_fill_time_window",
        "reconcile_profile_request_failed"=>"reconcile_profile_request_failed",
        "reconcile_leverage_request_failed"=>"reconcile_leverage_request_failed",
        "reconcile_exchange_id_lookup_failed"=>"reconcile_exchange_id_lookup_failed",
        "reconcile_client_id_lookup_failed"=>"reconcile_client_id_lookup_failed",
        "reconcile_invalid_ack"=>"reconcile_invalid_ack",
        "reconcile_ack_id_mismatch"=>"reconcile_ack_id_mismatch",
        "invalid submission audit"=>"invalid_submission_audit",
        "account profile margin mode not verified"=>"account_profile_margin_mode_not_verified",
        "Demo leverage changed"=>"demo_leverage_changed",
        "foreign order evidence"=>"foreign_order_evidence",
        "order not terminal"=>"order_not_terminal",
        "order identity mismatch"=>"order_identity_mismatch",
        "missing exchange order id"=>"missing_exchange_order_id",
        "reconcile_fills_request_failed"=>"reconcile_fills_request_failed",
        "missing fill order identity"=>"missing_fill_order_identity",
        "foreign or unsupported fill"=>"foreign_or_unsupported_fill",
        "missing fill id"=>"missing_fill_id",
        "duplicate fill id"=>"duplicate_fill_id",
        "invalid fill lots"=>"invalid_fill_lots",
        "fill sum overflow"=>"fill_sum_overflow",
        "missing or unsupported commission precision"=>"missing_or_unsupported_commission_precision",
        "missing fill price"=>"missing_fill_price",
        "missing fill timestamp"=>"missing_fill_timestamp",
        "fill quantity incomplete or inconsistent"=>"fill_quantity_incomplete_or_inconsistent",
        "reconcile_position_request_failed"=>"reconcile_position_request_failed",
        "real-time position does not match terminal order and fills"=>"real_time_position_does_not_match_terminal_order_and_fills",
        "reconcile_margin_request_failed"=>"reconcile_margin_request_failed",
        "reconcile_active_orders_request_failed"=>"reconcile_active_orders_request_failed",
        "reconcile_wallet_request_failed"=>"reconcile_wallet_request_failed",
        "incomplete risk evidence"=>"incomplete_risk_evidence",
        "foreign active order"=>"foreign_active_order",
        "flat position has delayed or residual order evidence"=>"flat_position_has_delayed_or_residual_order_evidence",
        "margin position not uniquely identified"=>"margin_position_not_uniquely_identified",
        "position identity or isolated margin mismatch"=>"position_identity_or_isolated_margin_mismatch",
        "missing liquidation price"=>"missing_liquidation_price",
        "missing mark price"=>"missing_mark_price",
        "wallet account identity mismatch"=>"wallet_account_identity_mismatch",
        "invalid available wallet balance"=>"invalid_available_wallet_balance",
        "reconcile_final_position_request_failed"=>"reconcile_final_position_request_failed",
        "position changed during reconciliation"=>"position_changed_during_reconciliation",
        "invalid real-time position"=>"invalid_real_time_position",
        "missing pending intent record"=>"missing_pending_intent_record",
        "missing admission time"=>"missing_admission_time",
        "startup_reader_profile_request_failed"=>"startup_reader_profile_request_failed",
        "startup_reader_btc_product_request_failed"=>"startup_reader_btc_product_request_failed",
        "startup_reader_eth_product_request_failed"=>"startup_reader_eth_product_request_failed",
        "startup_writer_profile_request_failed"=>"startup_writer_profile_request_failed",
        "startup_writer_product_request_failed"=>"startup_writer_product_request_failed",
        "startup_writer_leverage_request_failed"=>"startup_writer_leverage_request_failed",
        "startup_journal_locked"=>"startup_journal_locked",
        "startup_journal_permission_denied"=>"startup_journal_permission_denied",
        "Demo-only arm required"=>"demo_only_arm_required",
        "explicit Demo endpoint required"=>"explicit_demo_endpoint_required",
        "invalid expected account identity"=>"invalid_expected_account_identity",
        "account isolation mismatch"=>"account_isolation_mismatch",
        "account identity collision"=>"account_identity_collision",
        "account profile is not isolated"=>"account_profile_is_not_isolated",
        "isolated margin not verified by Demo profile"=>"isolated_margin_not_verified_by_demo_profile",
        "Demo product contract mismatch"=>"demo_product_contract_mismatch",
        "Demo product status not verified"=>"demo_product_status_not_verified",
        "Demo product not operational"=>"demo_product_not_operational",
        "Demo product terms changed"=>"demo_product_terms_changed",
        "product_status_request_failed"=>"product_status_request_failed",
        "invalid product id"=>"invalid_product_id",
        "unsupported Demo contract"=>"unsupported_demo_contract",
        "missing Demo tick"=>"missing_demo_tick",
        "invalid maintenance margin"=>"invalid_maintenance_margin",
        "invalid commission rate"=>"invalid_commission_rate",
        "10x Demo leverage not verified"=>"10x_demo_leverage_not_verified",
        "leverage product identity mismatch"=>"leverage_product_identity_mismatch",
        "invalid leverage response"=>"invalid_leverage_response",
        "Demo reader/writer identity mismatch"=>"demo_reader_writer_identity_mismatch",
        "invalid state identity"=>"invalid_state_identity",
        "private state directory must exist"=>"private_state_directory_must_exist",
        "state directory must be private"=>"state_directory_must_be_private",
        "journal sequence gap"=>"journal_sequence_gap",
        "journal identity/version mismatch"=>"journal_identity_version_mismatch",
        "pending journal missing or inconsistent"=>"pending_journal_missing_or_inconsistent",
        "orphan intent/submission; manual read-only reconciliation required"=>"orphan_intent_submission_manual_read_only_reconciliation_required",
        "state invariant failed"=>"state_invariant_failed",
        "pending intent invariant failed"=>"pending_intent_invariant_failed",
        "unknown accounting asset"=>"unknown_accounting_asset",
        "accounting replay mismatch"=>"accounting_replay_mismatch",
        "duplicate or unmatched accounting evidence"=>"duplicate_or_unmatched_accounting_evidence",
        "unexpected journal file; do not reset state"=>"unexpected_journal_file_do_not_reset_state",
        "record size limit"=>"record_size_limit",
        "invalid journal filename"=>"invalid_journal_filename",
        "invalid sequence"=>"invalid_sequence",
        "noncanonical sequence"=>"noncanonical_sequence",
        "invalid intent filename"=>"invalid_intent_filename",
        "invalid submission filename"=>"invalid_submission_filename",
        "non-file in private journal"=>"non_file_in_private_journal",
        "execution status read failed"=>"execution_status_read_failed",
        "missing accounting order side"=>"missing_accounting_order_side",
        "invalid paper position"=>"invalid_paper_position",
        "journal write failed; stop and recover"=>"journal_write_failed_stop_and_recover",
        _=>"other_reconciliation_or_journal_error",
    }
}
async fn run(root:&Path)->R<()>{
    if std::env::var("DELTA_BASE_URL").as_deref()!=Ok(TESTNET)||std::env::var("HFT_DEMO_WRITE").as_deref()!=Ok("YES"){return Err("Demo-only arm required".into())}
    let out=root.join("data/demo-execution-status.json");
    status::atomic_write(&out,&json!({"mode":"demo_execution","state":"connecting","orders_enabled":false,"updated_ns":journal::utc_ns()?}).to_string())?;
    // Retry only the six explicit GET-only startup transport failures.
    // Journal, identity and leverage failures remain fail-closed.
    let mut startup_backoff=2;
    let mut owner=loop{
        match Owner::connect(&root.join("data/demo-execution-journal")).await{
            Ok(owner)=>break owner,
            Err(e)=>{
                let diagnostic=reason(e.as_ref());
                let retry=matches!(diagnostic,"startup_reader_profile_request_failed"|"startup_reader_btc_product_request_failed"|"startup_reader_eth_product_request_failed"|"startup_writer_profile_request_failed"|"startup_writer_product_request_failed"|"startup_writer_leverage_request_failed");
                let state=if retry{"startup_retry"}else{"startup_failed"};
                eprintln!("DEMO_EXECUTION_STARTUP state={state} diagnostic={diagnostic}");
                status::atomic_write(&out,&json!({"mode":"demo_execution","state":state,"orders_enabled":false,"diagnostic":diagnostic,"updated_ns":journal::utc_ns()?}).to_string())?;
                if !retry{return Err(e)}
                tokio::time::sleep(Duration::from_secs(startup_backoff)).await;
                startup_backoff=(startup_backoff*2).min(10);
            }
        }
    };
    let ipc=Receiver::bind(&root.join("data"))?;
    let mut market_events=ipc.latest.clone();
    let mut private=crypto_hft_engine::demo_private::start(owner.state().account_identity(),owner.state().product_ids());
    let mut backoff=5;
    let mut timeout_streak=0u32;
    let health_path=root.join("data/demo-private-health.json");
    let mut last_health=std::time::Instant::now()-Duration::from_secs(60);
    let mut last_health_key=None;
    let mut last_full_check=std::time::Instant::now()-Duration::from_secs(60);
    let mut last_account_epoch=None;
    loop{
        let ws_before=*private.borrow_and_update();
        let id=format!("hft-{:016x}",journal::utc_ns()?);
        let started=std::time::Instant::now();
        let epoch=(ws_before.notifications,ws_before.reconnects,ws_before.gaps,ws_before.authenticated);
        let force_full=last_full_check.elapsed()>=Duration::from_secs(60)||last_account_epoch!=Some(epoch);
        let before=markets(&ipc.latest.borrow());
        let candidate_before=before.map(|m|m.map(|m|m.signal.evaluate().flat));
        let mut wake_rx=ipc.latest.clone();
        let wake=async move{loop{
            if markets(&wake_rx.borrow()).iter().flatten().any(|m|m.signal.evaluate().flat!=Action::Hold){return}
            if wake_rx.changed().await.is_err(){std::future::pending::<()>().await;}
        }};
        let result=owner.scheduled_cycle(||markets(&ipc.latest.borrow()),&id,force_full,wake).await;
        let after=markets(&ipc.latest.borrow());
        let candidate_after=after.map(|m|m.map(|m|m.signal.evaluate().flat));
        if candidate_before.iter().chain(candidate_after.iter()).any(|a|a.is_some_and(|a|a!=Action::Hold)){
            println!("DEMO_SIGNAL_AUDIT before={candidate_before:?} after={candidate_after:?} result={:?}",result.as_ref().ok());
        }
        last_account_epoch=Some(epoch);
        // Only a full, successful account snapshot extends the periodic
        // verification deadline. Idle probes never certify readiness.
        if matches!(&result,Ok(Cycle::NoIntent|Cycle::WaitingForExchange))||
            matches!(&result,Ok(Cycle::WaitingForMarket))&&force_full&&owner.verified_active_orders().is_some(){
            last_full_check=std::time::Instant::now();
        }
        let cycle_ms=started.elapsed().as_millis().min(u64::MAX as u128) as u64;
        let diagnostic=result.as_ref().err().map(|e|reason(e.as_ref()));
        let (state,enabled,halted)=match result{
            Ok(Cycle::IdleMonitoring)=>("idle_monitoring",false,false),
            Ok(Cycle::Halted)=>("halted",false,true),
            Ok(Cycle::WaitingForRecovery)=>("waiting_for_recovery",false,false),
            Ok(Cycle::WaitingForMarket)=>("waiting_for_market",false,false),
            Ok(Cycle::WaitingForExchange)=>("waiting_for_exchange",false,false),
            Ok(Cycle::UnknownRetained)=>("unknown_reconcile",false,false),
            Ok(Cycle::SubmittedNotFill)=>("submitted_not_fill",false,false),
            Ok(Cycle::Reconciled)=>("reconciled",false,false),
            Ok(Cycle::NoIntent)=>("ready_no_intent",true,false),
            Err(_)=>("cycle_error",false,false),
        };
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
        let lanes=owner.state().runtime().demo.iter().enumerate().map(|(i,l)|json!({"owned_lots":l.owned,"pending":l.pending.is_some(),"halted":l.halted,"exchange_trading_status":market_state[i].0,"exchange_status_observed_ns":market_state[i].1})).collect::<Vec<_>>();
        status::atomic_write(&out,&json!({"mode":"demo_execution","state":state,"orders_enabled":enabled,"write_armed":true,"diagnostic":diagnostic,"cycle_ms":cycle_ms,"signal_transport":"unix_datagram","signal_ipc_age_ms":ipc.latest.borrow().ages_ms(journal::utc_ns()?),"private_ws_diagnostic":ws.diagnostic,"private_ws_unattributed_orders":ws.unattributed_orders,"private_ws_incomplete_order_snapshots":ws.incomplete_order_snapshots,"private_ws_last_order_shape":ws.last_order_shape,"private_ws_authenticated":ws.authenticated,"private_ws_notification_transport_ready":ws.notification_transport_ready(),"private_ws_subscription_mask":ws.subscription_mask,"private_ws_heartbeats":ws.heartbeats,"private_ws_order_shape_mask":ws.order_shape_mask,"private_ws_ready":ws.ready(),"rest_order_baseline_verified":rest_orders.is_some(),"hybrid_order_baseline_verified":hybrid_verified,"ws_order_state_matched":ws_order_state_matched,"ws_continuous_healthy_ms":healthy_ms,"ws_one_hour_soak_passed":healthy_ms>=3_600_000,"ws_heartbeat_timeouts":ws.heartbeat_timeouts,"ws_disconnects":ws.disconnects,"private_ws_order_snapshot_seen":ws.order_snapshot_seen,"private_ws_order_sequence_verified":ws.order_snapshots,"private_ws_position_snapshot":ws.position_snapshot,"private_ws_notifications":ws.notifications,"private_ws_gaps":ws.gaps,"private_ws_reconnects":ws.reconnects,"accounting":owner.state().accounting_report(),"updated_ns":journal::utc_ns()?,"lanes":lanes}).to_string())?;
        let logged_ns=journal::utc_ns()?;
        println!("DEMO_EXECUTION logged_ns={logged_ns} state={state} orders_enabled={enabled} diagnostic={} cycle_ms={cycle_ms} private_ws_authenticated={} private_ws_ready={} ws_notifications={} ws_diagnostic={} ws_order_shape={} ws_unattributed={} ws_transport_ready={} ws_subscriptions={} ws_heartbeats={} ws_shape_mask={} hybrid_verified={} ws_order_match={} ws_healthy_ms={} ws_disconnects={} btc_market={} eth_market={}",diagnostic.unwrap_or("none"),ws.authenticated,ws.ready(),ws.notifications,ws.diagnostic,ws.last_order_shape,ws.unattributed_orders,ws.notification_transport_ready(),ws.subscription_mask,ws.heartbeats,ws.order_shape_mask,hybrid_verified,ws_order_state_matched,healthy_ms,ws.disconnects,market_state[0].0,market_state[1].0);
        if halted{return Ok(())}
        let exposure=owner.state().runtime().demo.iter().any(|l|l.pending.is_some()||l.owned!=0);
        if diagnostic==Some("account_snapshot_expired"){
            timeout_streak=timeout_streak.saturating_add(1);
            backoff=if exposure{1}else{1u64<<timeout_streak.saturating_sub(1).min(3)};
        }else{
            timeout_streak=0;
            if state=="cycle_error"{backoff=if exposure{2}else{(backoff*2).min(60)}}else{backoff=5}
        }
        // Avoid hammering private REST on every quote. Pending intents and
        // open positions get priority, while a flat lane waits for a candidate
        // or a bounded safety refresh. WebSocket messages only wake checks.
        if state=="cycle_error"{
            // Publish status at a bounded cadence while preserving retry backoff.
            let deadline=std::time::Instant::now()+Duration::from_secs(backoff);
            while std::time::Instant::now()<deadline{
                tokio::time::sleep(Duration::from_secs(5).min(deadline.saturating_duration_since(std::time::Instant::now()))).await;
                let mut v=read_collector(&out).ok_or("execution status read failed")?;
                v["status_heartbeat_ns"]=json!(journal::utc_ns()?);
                status::atomic_write(&out,&v.to_string())?;
            }
            continue
        }
        let pending=owner.state().runtime().demo.iter().any(|l|l.pending.is_some());
        let owned=owner.state().runtime().demo.iter().any(|l|l.owned!=0);
        if pending{tokio::time::sleep(Duration::from_millis(500)).await;continue}
        // Every notification refreshes latest values independently of REST.
        // Only eligible decisions wake a new account check. Recheck after
        // verification, never submit on a vanished signal.
        let deadline=std::time::Instant::now()+Duration::from_millis(if owned{750}else{10_000});
        let positions=owner.state().runtime().demo.each_ref().map(|l|l.owned);
        loop{
            if std::time::Instant::now()>=deadline{break}
            let candidate=markets(&ipc.latest.borrow()).iter().enumerate().any(|(i,m)|m.is_some_and(|m|{
                let side=if positions[i]>0{Some(crypto_hft_engine::Side::Long)}else if positions[i]<0{Some(crypto_hft_engine::Side::Short)}else{None};
                m.signal.evaluate().for_position(side)!=Action::Hold
            }));
            if candidate{break}
            tokio::select!{
                changed=market_events.changed()=>{if changed.is_err(){tokio::time::sleep(Duration::from_millis(50)).await;}},
                changed=private.changed()=>{if changed.is_ok(){let latest=*private.borrow_and_update();if latest.notifications!=ws.notifications||latest.reconnects!=ws.reconnects||latest.gaps!=ws.gaps||latest.authenticated!=ws.authenticated{break}}else{tokio::time::sleep(Duration::from_millis(50)).await;}},
                _=tokio::time::sleep_until(tokio::time::Instant::from_std(deadline))=>break
            }
        }

    }
}
#[tokio::main(flavor="current_thread")]
async fn main(){
    let a=std::env::args().collect::<Vec<_>>();
    if a.len()==2&&a[1]=="--help"{println!("demo-execution ROOT: explicitly armed Delta India Demo only");return}
    if a.len()!=2{std::process::exit(2)}
    if rustls::crypto::CryptoProvider::get_default().is_none()&&rustls::crypto::ring::default_provider().install_default().is_err(){std::process::exit(1)}
    if let Err(e)=run(Path::new(&a[1])).await{eprintln!("DEMO_EXECUTION_FAILED diagnostic={}",reason(e.as_ref()));std::process::exit(1)}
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

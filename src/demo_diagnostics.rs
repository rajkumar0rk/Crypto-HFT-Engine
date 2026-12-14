//! Nonblocking, bounded, redacted Demo diagnostics. No order-path file writes.
use serde_json::{Value,json};
use std::{sync::{OnceLock,mpsc,atomic::{AtomicU64,Ordering}},io::{self,Write},fs::{self,File,OpenOptions},path::{Path,PathBuf}};
#[cfg(unix)]use std::os::unix::fs::OpenOptionsExt;
const LIMIT:u64=8*1024*1024;
const BACKUPS:usize=3;
struct Sink{tx:mpsc::SyncSender<Value>,written:AtomicU64,dropped:AtomicU64,failed:AtomicU64}
static SINK:OnceLock<Sink>=OnceLock::new();
pub fn reason(message:&str)->&'static str{
    match message{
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
        "RAM-first session requires read-only exchange recovery; do not reset journal"=>"ram_first_recovery_required",
        "RAM recovery fence identity invalid"=>"ram_first_recovery_fence_invalid",
        "RAM recovery exchange identity mismatch"=>"ram_first_recovery_identity_mismatch",
        "RAM recovery journal not fully reconciled flat"=>"ram_first_recovery_not_flat_reconciled",
        "RAM recovery has no positive terminal evidence"=>"ram_first_recovery_no_terminal_evidence",
        "RAM recovery history not fully matched"=>"ram_first_recovery_history_unmatched",
        "RAM recovery terminal order missing"=>"ram_first_recovery_order_missing",
        "RAM recovery terminal order mismatch"=>"ram_first_recovery_order_mismatch",
        "RAM recovery fill history mismatch"=>"ram_first_recovery_fills_mismatch",
        "RAM recovery confirmation invalid"=>"ram_first_recovery_confirmation_invalid",
        "invalid recovery order identity"=>"ram_first_recovery_order_identity_invalid",
        "invalid recovery fill identity"=>"ram_first_recovery_fill_identity_invalid",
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
        "account_epoch_changed"=>"account_epoch_changed",
        "account_configuration_not_verified"=>"account_configuration_not_verified",
        "testnet transport failure; order outcome may be unknown"=>"transport_failure",
        "testnet response interrupted"=>"response_interrupted",
        "testnet read rate-limit cooldown"=>"read_rate_limit_cooldown",
        "testnet response exceeds limit"=>"response_size_limit",
        "invalid testnet JSON"=>"invalid_response_json",
        "unsuccessful exchange evidence"=>"unsuccessful_exchange_evidence",
        "unsuccessful Demo read"=>"unsuccessful_demo_read",
        "pagination loop"=>"pagination_loop",
        "pagination limit reached; evidence incomplete"=>"pagination_incomplete",
        "Demo admission invalidated before POST"=>"admission_invalidated_before_post",
        _=>"other_reconciliation_or_journal_error",
    }
}
fn open(path:&Path)->io::Result<File>{
    let mut opts=OpenOptions::new();opts.create(true).append(true);
    #[cfg(unix)]opts.mode(0o600);
    opts.open(path)
}
fn backup(path:&Path,n:usize)->PathBuf{path.with_extension(format!("jsonl.{n}"))}
fn rotate(path:&Path)->io::Result<()>{
    for n in (1..BACKUPS).rev(){
        let from=backup(path,n);if from.exists(){fs::rename(from,backup(path,n+1))?;}
    }
    if path.exists(){fs::rename(path,backup(path,1))?;}
    Ok(())
}
pub fn start(path:PathBuf)->io::Result<()>{
    if SINK.get().is_some(){return Ok(())}
    let mut file=open(&path)?;let mut size=file.metadata()?.len();
    let (tx,rx)=mpsc::sync_channel::<Value>(2048);
    SINK.set(Sink{tx,written:AtomicU64::new(0),dropped:AtomicU64::new(0),failed:AtomicU64::new(0)}).map_err(|_|io::Error::other("diagnostics already started"))?;
    std::thread::Builder::new().name("demo-diagnostics".into()).spawn(move||{
        while let Ok(row)=rx.recv(){
            let Some(s)=SINK.get()else{break};
            let result=(||->io::Result<()>{
                let mut line=serde_json::to_vec(&row).map_err(io::Error::other)?;line.push(b'\n');
                if size.saturating_add(line.len() as u64)>LIMIT{rotate(&path)?;file=open(&path)?;size=0;}
                file.write_all(&line)?;file.sync_data()?;size=size.saturating_add(line.len() as u64);Ok(())
            })();
            if result.is_ok(){s.written.fetch_add(1,Ordering::Relaxed);}else{s.failed.fetch_add(1,Ordering::Relaxed);}
        }
    })?;
    Ok(())
}
// Only call with fixed event labels and sanitized/locally generated fields.
// No request body, response body, query, credential or raw error is logged.
pub(crate) fn emit(kind:&'static str,detail:Value){
    if let Some(s)=SINK.get(){
        let row=json!({"at_ns":crate::journal::utc_ns().ok(),"event":kind,"detail":detail});
        if s.tx.try_send(row).is_err(){s.dropped.fetch_add(1,Ordering::Relaxed);}
    }
}
pub fn report()->Value{
    SINK.get().map_or(json!({"enabled":false}),|s|json!({"enabled":true,"queue_capacity":2048,"rotation_bytes":LIMIT,"backups":BACKUPS,"written":s.written.load(Ordering::Relaxed),"dropped":s.dropped.load(Ordering::Relaxed),"write_failures":s.failed.load(Ordering::Relaxed)}))
}
#[cfg(test)]mod tests{
    use super::*;
    #[test]fn mapper_never_exports_unknown_raw_errors(){
        assert_eq!(reason("wallet_request_failed"),"wallet_request_failed");
        assert_eq!(reason("account_configuration_not_verified"),"account_configuration_not_verified");
        assert_eq!(reason("secret=abc"),"other_reconciliation_or_journal_error");
    }
    #[test]fn rotate_keeps_bounded_backups(){
        let d=std::env::temp_dir().join(format!("hft-diag-{}-{}",std::process::id(),crate::journal::utc_ns().unwrap()));fs::create_dir(&d).unwrap();
        let p=d.join("demo.jsonl");
        for i in 0..5{fs::write(&p,i.to_string()).unwrap();rotate(&p).unwrap();}
        assert_eq!(fs::read_to_string(backup(&p,1)).unwrap(),"4");assert_eq!(fs::read_to_string(backup(&p,3)).unwrap(),"2");assert!(!backup(&p,4).exists());
        fs::remove_dir_all(d).unwrap();
    }
}

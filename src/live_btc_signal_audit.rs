//! Durable asynchronous audit stream for the production Live BTC owner.
//!
//! Producers use only non-blocking queue operations; disk I/O runs on a
//! dedicated thread. A bounded primary queue has a bounded overflow buffer.
//! If both fill, an explicit overflow marker is written and Live entry
//! admission remains degraded until the writer catches up.

use serde_json::{json, Value};
use std::{
    fs::{self, OpenOptions},
    io::{self, BufRead, BufReader, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, AtomicU8, Ordering},
        mpsc::{self, SyncSender, TryRecvError, TrySendError},
        Arc, Mutex,
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const STARTING: u8 = 0;
const HEALTHY: u8 = 1;
const DEGRADED: u8 = 2;
const FAILED: u8 = 3;
const PRIMARY_CAPACITY: usize = 8_192;
const OVERFLOW_CAPACITY: usize = 1_024;
const BATCH_SIZE: usize = 128;

#[derive(Clone)]
pub struct SignalAuditWriter {
    tx: SyncSender<Value>,
    state: Arc<AtomicU8>,
    written: Arc<AtomicU64>,
    overflow_total: Arc<AtomicU64>,
    overflow_unlogged: Arc<AtomicU64>,
    overflow_unlogged_first_sequence: Arc<AtomicU64>,
    overflow_unlogged_last_sequence: Arc<AtomicU64>,
    next_sequence: Arc<AtomicU64>,
    overflow_events: Arc<Mutex<Vec<Value>>>,
    last_error: Arc<Mutex<Option<String>>>,
    session_id: u64,
    path: PathBuf,
}

impl SignalAuditWriter {
    /// Construct a fail-closed handle when the audit file cannot be opened.
    /// The Live owner may still start and manage reduce-only exits, while new
    /// entries remain disabled because is_healthy() is false.
    pub fn failed(path: &Path, session_id: u64, error: String) -> Self {
        let (tx, rx) = mpsc::sync_channel::<Value>(0);
        drop(rx);
        Self {
            tx,
            state: Arc::new(AtomicU8::new(FAILED)),
            written: Arc::new(AtomicU64::new(0)),
            overflow_total: Arc::new(AtomicU64::new(0)),
            overflow_unlogged: Arc::new(AtomicU64::new(0)),
            overflow_unlogged_first_sequence: Arc::new(AtomicU64::new(0)),
            overflow_unlogged_last_sequence: Arc::new(AtomicU64::new(0)),
            next_sequence: Arc::new(AtomicU64::new(1)),
            overflow_events: Arc::new(Mutex::new(Vec::new())),
            last_error: Arc::new(Mutex::new(Some(error))),
            session_id,
            path: path.to_path_buf(),
        }
    }

    /// Start the dedicated writer and wait for its append-only file to open.
    /// This occurs during startup, before the Live order owner can run.
    pub fn open(path: &Path, session_id: u64) -> io::Result<Self> {
        let parent = path.parent().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "signal audit path has no parent")
        })?;
        fs::create_dir_all(parent)?;
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;

        // A same-day restart must not erase a previously recorded unrecoverable
        // queue overflow. Scan this day's append-only file before opening it.
        let mut prior_unlogged = 0u64;
        let mut prior_first_sequence = 0u64;
        let mut prior_last_sequence = 0u64;
        match OpenOptions::new().read(true).open(path) {
            Ok(file) => {
                for line in BufReader::new(file).lines() {
                    let line = line?;
                    if let Ok(event) = serde_json::from_str::<Value>(&line) {
                        if event.get("event_type").and_then(Value::as_str) == Some("audit_overflow") {
                            prior_unlogged = prior_unlogged.max(
                                event.get("overflow_events_without_payload").and_then(Value::as_u64).unwrap_or(0)
                            );
                            let first = event.get("overflow_unlogged_first_sequence").and_then(Value::as_u64).unwrap_or(0);
                            let last = event.get("overflow_unlogged_last_sequence").and_then(Value::as_u64).unwrap_or(0);
                            if prior_first_sequence == 0 || (first != 0 && first < prior_first_sequence) {
                                prior_first_sequence = first;
                            }
                            prior_last_sequence = prior_last_sequence.max(last);
                        }
                    }
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }

        let (tx, rx) = mpsc::sync_channel::<Value>(PRIMARY_CAPACITY);
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), String>>(1);
        let state = Arc::new(AtomicU8::new(STARTING));
        let written = Arc::new(AtomicU64::new(0));
        let overflow_total = Arc::new(AtomicU64::new(0));
        let overflow_unlogged = Arc::new(AtomicU64::new(prior_unlogged));
        let overflow_unlogged_first_sequence = Arc::new(AtomicU64::new(prior_first_sequence));
        let overflow_unlogged_last_sequence = Arc::new(AtomicU64::new(prior_last_sequence));
        let overflow_events = Arc::new(Mutex::new(Vec::with_capacity(OVERFLOW_CAPACITY)));
        let last_error = Arc::new(Mutex::new(None));

        let worker_state = state.clone();
        let worker_written = written.clone();
        let worker_overflow_total = overflow_total.clone();
        let worker_overflow_unlogged = overflow_unlogged.clone();
        let worker_overflow_unlogged_first_sequence = overflow_unlogged_first_sequence.clone();
        let worker_overflow_unlogged_last_sequence = overflow_unlogged_last_sequence.clone();
        let worker_overflow_events = overflow_events.clone();
        let worker_error = last_error.clone();
        let worker_path = path.to_path_buf();

        thread::Builder::new()
            .name("live-signal-audit-writer".into())
            .spawn(move || {
                let mut options = OpenOptions::new();
                options.create(true).append(true).write(true).mode(0o600);
                let mut file = match options.open(&worker_path) {
                    Ok(file) => file,
                    Err(error) => {
                        worker_state.store(FAILED, Ordering::Release);
                        if let Ok(mut slot) = worker_error.lock() {
                            *slot = Some(error.to_string());
                        }
                        let _ = ready_tx.send(Err(error.to_string()));
                        return;
                    }
                };
                if let Err(error) = file.set_permissions(fs::Permissions::from_mode(0o600)) {
                    worker_state.store(FAILED, Ordering::Release);
                    if let Ok(mut slot) = worker_error.lock() {
                        *slot = Some(error.to_string());
                    }
                    let _ = ready_tx.send(Err(error.to_string()));
                    return;
                }
                worker_state.store(
                    if worker_overflow_unlogged.load(Ordering::Acquire) > 0 { DEGRADED } else { HEALTHY },
                    Ordering::Release,
                );
                if ready_tx.send(Ok(())).is_err() {
                    return;
                }

                let mut overflow_reported = 0u64;
                let mut disconnected = false;
                loop {
                    let mut batch = Vec::with_capacity(BATCH_SIZE);
                    // Never write overflow-buffer records while older primary
                    // channel records remain. Drain the primary channel fully
                    // before merging overflow, preserving audit_sequence order
                    // across batches (not merely within one batch).
                    let mut primary_drained = false;
                    match rx.recv_timeout(Duration::from_millis(5)) {
                        Ok(event) => batch.push(event),
                        Err(mpsc::RecvTimeoutError::Timeout) => primary_drained = true,
                        Err(mpsc::RecvTimeoutError::Disconnected) => {
                            disconnected = true;
                            primary_drained = true;
                        }
                    }
                    while batch.len() < BATCH_SIZE {
                        match rx.try_recv() {
                            Ok(event) => batch.push(event),
                            Err(TryRecvError::Empty) => {
                                primary_drained = true;
                                break;
                            }
                            Err(TryRecvError::Disconnected) => {
                                disconnected = true;
                                primary_drained = true;
                                break;
                            }
                        }
                    }

                    if primary_drained {
                        if let Ok(mut pending) = worker_overflow_events.try_lock() {
                            if !pending.is_empty() {
                                batch.extend(std::mem::take(&mut *pending));
                            }
                        }
                    }

                    batch.sort_by_key(|event| {
                        event.get("audit_sequence").and_then(Value::as_u64).unwrap_or(u64::MAX)
                    });

                    let overflow_now = worker_overflow_total.load(Ordering::Acquire);
                    let overflow_marker = overflow_now > overflow_reported;
                    if overflow_marker {
                        batch.push(json!({
                            "audit_schema": "live-signal-audit-v1",
                            "event_type": "audit_overflow",
                            "overflow_total": overflow_now,
                            "overflow_delta": overflow_now - overflow_reported,
                            "overflow_events_without_payload": worker_overflow_unlogged.load(Ordering::Acquire),
                            "overflow_unlogged_first_sequence": worker_overflow_unlogged_first_sequence.load(Ordering::Acquire),
                            "overflow_unlogged_last_sequence": worker_overflow_unlogged_last_sequence.load(Ordering::Acquire),
                            "recorded_at_ns": unix_ns(),
                        }));
                    }

                    if batch.is_empty() {
                        if disconnected {
                            break;
                        }
                        continue;
                    }

                    let batch_count = batch.len() as u64;
                    let write_result = (|| -> io::Result<()> {
                        for event in batch {
                            serde_json::to_writer(&mut file, &event)?;
                            file.write_all(b"\n")?;
                        }
                        file.flush()?;
                        // A batch is durable before health can return to HEALTHY.
                        file.sync_data()
                    })();

                    if let Err(error) = write_result {
                        worker_state.store(FAILED, Ordering::Release);
                        if let Ok(mut slot) = worker_error.lock() {
                            *slot = Some(error.to_string());
                        }
                        return;
                    }
                    worker_written.fetch_add(batch_count, Ordering::AcqRel);
                    if overflow_marker {
                        overflow_reported = overflow_now;
                    }

                    let still_overflowing =
                        worker_overflow_total.load(Ordering::Acquire) != overflow_reported
                            || worker_overflow_unlogged.load(Ordering::Acquire) > 0
                            || worker_overflow_events
                                .try_lock()
                                .map(|pending| !pending.is_empty())
                                .unwrap_or(true);
                    worker_state.store(
                        if still_overflowing { DEGRADED } else { HEALTHY },
                        Ordering::Release,
                    );

                    if disconnected {
                        break;
                    }
                }
            })?;

        match ready_rx.recv_timeout(Duration::from_secs(3)) {
            Ok(Ok(())) => Ok(Self {
                tx,
                state,
                written,
                overflow_total,
                overflow_unlogged,
                overflow_unlogged_first_sequence,
                overflow_unlogged_last_sequence,
                next_sequence: Arc::new(AtomicU64::new(1)),
                overflow_events,
                last_error,
                session_id,
                path: path.to_path_buf(),
            }),
            Ok(Err(message)) => Err(io::Error::new(io::ErrorKind::Other, message)),
            Err(error) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("signal audit writer did not start: {error}"),
            )),
        }
    }

    /// Enqueue one JSON event without waiting for disk.
    pub fn record(&self, mut event: Value) -> Result<u64, ()> {
        if self.state.load(Ordering::Acquire) == FAILED {
            return Err(());
        }
        let sequence = self.next_sequence.fetch_add(1, Ordering::AcqRel);
        let object = event.as_object_mut().ok_or(())?;
        object.insert("audit_schema".into(), json!("live-signal-audit-v1"));
        object.insert("audit_session_id".into(), json!(self.session_id));
        object.insert("audit_sequence".into(), json!(sequence));
        object.insert("recorded_at_ns".into(), json!(unix_ns()));

        match self.tx.try_send(event) {
            Ok(()) => Ok(sequence),
            Err(TrySendError::Full(event)) => {
                self.overflow_total.fetch_add(1, Ordering::AcqRel);
                self.state.store(DEGRADED, Ordering::Release);
                match self.overflow_events.try_lock() {
                    Ok(mut pending) if pending.len() < OVERFLOW_CAPACITY => {
                        pending.push(event);
                        Ok(sequence)
                    }
                    _ => {
                        self.overflow_unlogged.fetch_add(1, Ordering::AcqRel);
                        let _=self.overflow_unlogged_first_sequence.compare_exchange(
                            0,sequence,Ordering::AcqRel,Ordering::Acquire
                        );
                        self.overflow_unlogged_last_sequence.store(sequence,Ordering::Release);
                        Err(())
                    }
                }
            }
            Err(TrySendError::Disconnected(_)) => {
                self.state.store(FAILED, Ordering::Release);
                Err(())
            }
        }
    }

    /// Gate new risk-increasing entries only. Reduce-only exits are never
    /// blocked by audit health.
    pub fn is_healthy(&self) -> bool {
        self.state.load(Ordering::Acquire) == HEALTHY
            && self.overflow_unlogged.load(Ordering::Acquire) == 0
    }

    pub fn status(&self) -> Value {
        let state = match self.state.load(Ordering::Acquire) {
            HEALTHY => "healthy",
            DEGRADED => "degraded",
            FAILED => "failed",
            _ => "starting",
        };
        let error = self.last_error.lock().ok().and_then(|value| value.clone());
        json!({
            "state": state,
            "healthy": self.is_healthy(),
            "path": self.path.to_string_lossy(),
            "queue_capacity": PRIMARY_CAPACITY,
            "overflow_buffer_capacity": OVERFLOW_CAPACITY,
            "events_written": self.written.load(Ordering::Acquire),
            "overflow_total": self.overflow_total.load(Ordering::Acquire),
            "overflow_events_without_payload": self.overflow_unlogged.load(Ordering::Acquire),
            "overflow_unlogged_first_sequence": self.overflow_unlogged_first_sequence.load(Ordering::Acquire),
            "overflow_unlogged_last_sequence": self.overflow_unlogged_last_sequence.load(Ordering::Acquire),
            "last_error": error,
            "durability": "append_only_jsonl_sync_data_per_batch",
        })
    }
}

fn unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, thread, time::Duration};

    #[test]
    fn appends_across_owner_restarts_without_truncating_prior_events() {
        let dir = std::env::temp_dir().join(format!("live-signal-audit-restart-{}", unix_ns()));
        let path = dir.join("decisions.jsonl");

        let first = SignalAuditWriter::open(&path, 100).unwrap();
        first.record(json!({"event_type":"signal_decision","signal_id":"signal-one"})).unwrap();
        for _ in 0..100 {
            if first.status()["events_written"].as_u64().unwrap_or(0) >= 1 { break; }
            thread::sleep(Duration::from_millis(5));
        }
        assert!(first.is_healthy());
        drop(first);

        let second = SignalAuditWriter::open(&path, 200).unwrap();
        second.record(json!({"event_type":"signal_decision","signal_id":"signal-two"})).unwrap();
        for _ in 0..100 {
            if second.status()["events_written"].as_u64().unwrap_or(0) >= 1 { break; }
            thread::sleep(Duration::from_millis(5));
        }
        assert!(second.is_healthy());
        drop(second);

        let rows: Vec<Value> = fs::read_to_string(&path).unwrap().lines()
            .map(|line| serde_json::from_str(line).unwrap()).collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["signal_id"], "signal-one");
        assert_eq!(rows[1]["signal_id"], "signal-two");
        assert_eq!(rows[0]["audit_session_id"], 100);
        assert_eq!(rows[1]["audit_session_id"], 200);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn prior_unrecoverable_overflow_keeps_audit_degraded_after_restart() {
        let dir = std::env::temp_dir().join(format!("live-signal-audit-gap-{}", unix_ns()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("decisions.jsonl");
        fs::write(&path, serde_json::to_string(&json!({
            "event_type":"audit_overflow",
            "overflow_events_without_payload":2,
            "overflow_unlogged_first_sequence":77,
            "overflow_unlogged_last_sequence":78
        })).unwrap()+"\n").unwrap();

        let audit = SignalAuditWriter::open(&path, 321).unwrap();
        assert!(!audit.is_healthy());
        assert_eq!(audit.status()["state"], "degraded");
        assert_eq!(audit.status()["overflow_events_without_payload"], 2);
        assert_eq!(audit.status()["overflow_unlogged_first_sequence"], 77);
        assert_eq!(audit.status()["overflow_unlogged_last_sequence"], 78);
        audit.record(json!({"event_type":"signal_decision","signal_id":"after-restart"})).unwrap();
        thread::sleep(Duration::from_millis(30));
        assert!(!audit.is_healthy());
        drop(audit);
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn failed_writer_handle_is_unhealthy_and_rejects_records() {
        let path = std::env::temp_dir().join("unavailable-live-signal-audit.jsonl");
        let audit = SignalAuditWriter::failed(&path, 456, "disk unavailable".into());
        assert!(!audit.is_healthy());
        assert_eq!(audit.status()["state"], "failed");
        assert_eq!(audit.status()["last_error"], "disk unavailable");
        assert!(audit.record(json!({"event_type":"signal_decision"})).is_err());
    }

    #[test]
    fn writes_jsonl_event_and_reports_durable_count() {
        let dir = std::env::temp_dir().join(format!("live-signal-audit-{}", unix_ns()));
        let path = dir.join("decisions.jsonl");
        let audit = SignalAuditWriter::open(&path, 123).unwrap();
        audit
            .record(json!({
                "event_type": "signal_decision",
                "signal_id": "llb1-btc-test",
                "decision": "pending_order_blocks_signal"
            }))
            .unwrap();

        for _ in 0..100 {
            if audit.status()["events_written"].as_u64().unwrap_or(0) >= 1 {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        let content = fs::read_to_string(&path).unwrap();
        assert!(content.contains("\"signal_id\":\"llb1-btc-test\""));
        assert!(content.contains("\"audit_schema\":\"live-signal-audit-v1\""));
        assert!(audit.is_healthy());
        assert!(audit.status()["events_written"].as_u64().unwrap_or(0) >= 1);
        drop(audit);
        let _ = fs::remove_dir_all(dir);
    }
}

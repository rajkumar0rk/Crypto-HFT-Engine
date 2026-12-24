#!/usr/bin/env bash
set -euo pipefail
umask 077
run="$1"
commit="$2"
[[ "$run" =~ ^[0-9]+$ && "$commit" =~ ^[a-f0-9]{40}$ ]]
test "$(hostname -s)" = delta-demo-trading

root="$HOME/.local/share/crypto-hft-engine"
collector=crypto-hft-engine-collector.service
live=crypto-hft-engine-live-btc-execution.service
archive="$HOME/.hft-checkpoint-only-$run.tar.gz"

test -f "$root/data/native-paper/active"
test -f "$root/data/native-paper-live-1667/active"
! systemctl --user is-active --quiet crypto-hft-engine-leadlag-paper.service
systemctl --user is-active --quiet "$collector"
systemctl --user is-active --quiet "$live"
test "$(df -Pk "$root" | awk 'NR==2{print $4}')" -ge 1048576
test "$(awk '/MemAvailable:/{print $2}' /proc/meminfo)" -ge 262144

live_pid="$(systemctl --user show "$live" -p MainPID --value)"
collector_pid="$(systemctl --user show "$collector" -p MainPID --value)"
test "$live_pid" -gt 0 && test "$collector_pid" -gt 0
live_hash="$(sha256sum "/proc/$live_pid/exe" | awk '{print $1}')"
collector_hash="$(sha256sum "/proc/$collector_pid/exe" | awk '{print $1}')"

unit_snapshot(){
  local state pid
  state="$(systemctl --user is-active "$1" 2>/dev/null || true)"
  pid="$(systemctl --user show "$1" -p MainPID --value 2>/dev/null || true)"
  test -n "$state" || state=unknown
  test -n "$pid" || pid=0
  printf '%s:%s' "$state" "$pid"
}
worker_snapshot="$(unit_snapshot crypto-hft-engine-worker.service)"
dashboard_snapshot="$(unit_snapshot crypto-hft-engine-dashboard.service)"
demo_snapshot="$(unit_snapshot crypto-hft-engine-demo-execution.service)"
monitor_snapshot="$(unit_snapshot crypto-hft-engine-demo-market-monitor.service)"

# The new Live owner must already be installed and safe. If the old publisher
# is still running, Live must explicitly be waiting with entry admission off.
python3 - "$root/public/live-btc.json" "$live_pid" <<'PY_LIVE_GUARD'
import json,sys,time
path,pid=sys.argv[1:]
s=json.load(open(path))
with open("/proc/"+pid+"/environ","rb") as f:
    flags=[x.decode() for x in f.read().split(b"\0") if x.startswith(b"HFT_LIVE_WRITE=")]
age=time.time()*1000-float(s["updated_ms"])
ready=s.get("live_signal_event_ready") is True
assert flags==["HFT_LIVE_WRITE=YES"]
assert s.get("mode")=="live_btc_execution" and 0<=age<10000
assert s.get("account_preflight_verified") is True
assert s.get("restart_recovery_verified") is True and s.get("restart_recovery_checks",0)>=3
# The old publisher can be stale while Live waits for the new Paper publisher.
# Feed freshness is enforced after collector restart, before Live entries unlock.
assert s.get("live_signal_event_sequence_gap") is False
if ready:
    assert s.get("orders_enabled") is True
else:
    assert s.get("state")=="waiting_for_paper_signal_publisher"
    assert s.get("orders_enabled") is False
assert s.get("owned_lots")==0 and s.get("pending") is False and s.get("deferred_accounting")==0
for key in ("post_submission_in_flight","intent_persistence_in_flight","post_verification_in_flight"):
    assert s.get(key) is False
assert s.get("integrity_halted") is False and s.get("daily_loss_halted") is False
print("LIVE_PRE_COLLECTOR_RESTART_GATE=PASS", "paper_publisher_ready="+str(ready))
PY_LIVE_GUARD

# Capture the authoritative Paper ledger before restart; no paper file is edited.
before="$HOME/.paper-signal-before-$run.json"
python3 - "$root/public/status.json" "$before" <<'PY_PAPER_GUARD'
import json,sys,time
source,dest=sys.argv[1:]
s=json.load(open(source))
age=time.time()*1000-float(s["updated_ms"])
assert s.get("state")=="running" and 0<=age<20000
p=s["native_leadlag"]["paper_shadow"]
assert p.get("authoritative") is True and p.get("journal_failed") is False
assert p.get("orders_enabled") is False
rows=p["assets"]
assert {x["asset"] for x in rows}=={"BTC","ETH"}
json.dump({"events":s.get("events"),"anchor_ns":s.get("anchor_ns"),"assets":{
    x["asset"]:{"entries":x["entries"],"closed":x["closed"],"position":x.get("position")}
    for x in rows}},open(dest,"w"))
print("PAPER_STATE_BEFORE",json.dumps(json.load(open(dest)),separators=(",",":")))
PY_PAPER_GUARD

stage="$(mktemp -d "$HOME/.hft-paper-signal-$run-XXXXXX")"
backup="$root/backup-paper-signal-publisher-$run"
changed=0
verified=0
cleanup(){
  rc=$?
  if test "$changed" = 1 && test "$verified" != 1; then
    set +e
    systemctl --user stop "$collector"
    install -m 0755 "$backup/crypto-hft-engine" "$root/bin/crypto-hft-engine.rollback"
    mv -f "$root/bin/crypto-hft-engine.rollback" "$root/bin/crypto-hft-engine"
    systemctl --user reset-failed "$collector"
    systemctl --user start "$collector"
    echo "COLLECTOR_PAPER_SIGNAL_ROLLBACK=$?"
    test "$live_pid" = "$(systemctl --user show "$live" -p MainPID --value)"
    echo "LIVE_OWNER_REMAINS_UNCHANGED=YES"
  fi
  rm -rf "$stage"
  rm -f "$archive" "$before"
  exit "$rc"
}
trap cleanup EXIT

tar --no-same-owner --no-same-permissions -xzf "$archive" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
test "$(cat "$stage/COMMIT")" = "$commit"
expected_hash="$(sha256sum "$stage/crypto-hft-engine" | awk '{print $1}')"
test -x "$root/bin/crypto-hft-engine"
mkdir -m 0700 "$backup"
cp -a "$root/bin/crypto-hft-engine" "$backup/crypto-hft-engine"
if test -f "$root/DEPLOYED_COMMIT"; then cp -a "$root/DEPLOYED_COMMIT" "$backup/DEPLOYED_COMMIT"; fi

install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine.new"
test "$(sha256sum "$root/bin/crypto-hft-engine.new" | awk '{print $1}')" = "$expected_hash"
mv -f "$root/bin/crypto-hft-engine.new" "$root/bin/crypto-hft-engine"
changed=1

systemctl --user restart "$collector"
systemctl --user is-active --quiet "$collector"
new_collector_pid="$(systemctl --user show "$collector" -p MainPID --value)"
test "$new_collector_pid" -gt 0 && test "$new_collector_pid" != "$collector_pid"
new_collector_hash="$(sha256sum "/proc/$new_collector_pid/exe" | awk '{print $1}')"
test "$new_collector_hash" = "$expected_hash"
test "$live_pid" = "$(systemctl --user show "$live" -p MainPID --value)"
test "$live_hash" = "$(sha256sum "/proc/$live_pid/exe" | awk '{print $1}')"

# Paper must recover from its existing journal with unchanged completed history.
paper_ok=0
for n in $(seq 1 30); do
  if python3 - "$root" "$before" <<'PY_PAPER_AFTER'
import json,sys,time,pathlib
root,before=map(pathlib.Path,sys.argv[1:])
s=json.loads((root/"public/status.json").read_text())
old=json.loads(before.read_text())
age=time.time()*1000-float(s["updated_ms"])
assert s.get("state")=="running" and 0<=age<10000
# The collector's process/clock anchor is expected to change on restart.
# Validate durable Paper ledger state instead of comparing process-local counters.
n=s["native_leadlag"];p=n["paper_shadow"]
assert p.get("authoritative") is True and p.get("journal_failed") is False and p.get("orders_enabled") is False
rows={x["asset"]:x for x in p["assets"]}
observer_rows={x["asset"]:x for x in n["assets"]}
assert set(rows)=={"BTC","ETH"} and set(observer_rows)=={"BTC","ETH"}
assert observer_rows["BTC"].get("fresh") is True
for asset,prior in old["assets"].items():
    cur=rows[asset]
    assert cur["entries"]>=prior["entries"] and cur["closed"]>=prior["closed"],asset
    bp=prior.get("position"); ap=cur.get("position")
    if bp is not None and ap is not None:
        assert bp["side"]==ap["side"] and bp["entry"]==ap["entry"],asset
    elif bp is not None:
        assert cur["closed"]>prior["closed"],asset
print("PAPER_STATE_AFTER",json.dumps({
    "events":s.get("events"),
    "assets":[{"asset":x["asset"],"entries":x["entries"],"closed":x["closed"],"position":x.get("position") is not None} for x in p["assets"]]
},separators=(",",":")))
PY_PAPER_AFTER
  then paper_ok=1; break; fi
  sleep 2
done
test "$paper_ok" = 1

# Confirm the Paper-generated sequenced events reach the already-running Live
# receiver. A ready queue may have an order in flight by the time it is sampled.
live_ready=0
for n in $(seq 1 30); do
  if python3 - "$root/public/live-btc.json" <<'PY_LIVE_READY'
import json,sys,time
s=json.load(open(sys.argv[1]))
age=time.time()*1000-float(s["updated_ms"])
assert s.get("mode")=="live_btc_execution" and 0<=age<10000
assert s.get("live_signal_event_ready") is True
assert s.get("live_signal_event_head_sequence",0)>=1
assert s.get("live_signal_event_sequence_gap") is False
assert s.get("signal_fresh") is True
assert s.get("account_preflight_verified") is True
assert s.get("restart_recovery_verified") is True and s.get("restart_recovery_checks",0)>=3
assert s.get("integrity_halted") is False and s.get("daily_loss_halted") is False
assert s.get("orders_enabled") is True
print("PAPER_SIGNAL_QUEUE_READY",json.dumps({
    "sequence":s.get("live_signal_event_sequence"),
    "head":s.get("live_signal_event_head_sequence"),
    "orders_enabled":s.get("orders_enabled"),
    "pending":s.get("pending"),
    "owned_lots":s.get("owned_lots")
},separators=(",",":")))
PY_LIVE_READY
  then live_ready=1; break; fi
  sleep 1
done
test "$live_ready" = 1

# These services must not be restarted or disabled by this signal-publisher update.
test "$worker_snapshot" = "$(unit_snapshot crypto-hft-engine-worker.service)"
test "$dashboard_snapshot" = "$(unit_snapshot crypto-hft-engine-dashboard.service)"
test "$demo_snapshot" = "$(unit_snapshot crypto-hft-engine-demo-execution.service)"
test "$monitor_snapshot" = "$(unit_snapshot crypto-hft-engine-demo-market-monitor.service)"
systemctl --user is-active --quiet "$collector"
systemctl --user is-active --quiet "$live"

printf '%s\n' "$commit" > "$root/COLLECTOR_COMMIT.tmp"
mv -f "$root/COLLECTOR_COMMIT.tmp" "$root/COLLECTOR_COMMIT"
verified=1
echo "PAPER_SIGNAL_PUBLISHER_DEPLOYED=$commit"
echo "LIVE_RECEIVER_PAPER_EVENT_QUEUE_READY=YES"
echo "LIVE_DEMO_WORKER_DASHBOARD_UNCHANGED=YES"
echo "PAPER_JOURNAL_AND_HISTORY_PRESERVED=YES"

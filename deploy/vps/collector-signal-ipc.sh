#!/usr/bin/env bash
set -euo pipefail
umask 077
run="$1";commit="$2"
[[ "$run" =~ ^[0-9]+$ && "$commit" =~ ^[a-f0-9]{40}$ ]]
test "$(hostname -s)" = delta-demo-trading
root="$HOME/.local/share/crypto-hft-engine"
unit=crypto-hft-engine-collector.service
worker=crypto-hft-engine-worker.service
live_unit=crypto-hft-engine-live-btc-execution.service
test -f "$root/data/native-paper/active"
test -f "$root/data/native-paper-live-1667/active"
! systemctl --user is-active --quiet crypto-hft-engine-leadlag-paper.service
# The collector restart briefly interrupts the signal feed. Refuse cutover unless
# the separately armed Live owner is fresh, reconciled, protected and flat.
systemctl --user is-active --quiet "$live_unit"
live_pid="$(systemctl --user show "$live_unit" -p MainPID --value)"
test "$live_pid" -gt 0
python3 - "$root/public/live-btc.json" "$live_pid" <<'PY_LIVE_GUARD'
import json,sys,time
path,pid=sys.argv[1:]
s=json.load(open(path))
with open("/proc/"+pid+"/environ","rb") as f:
    flags=[x.decode() for x in f.read().split(b"\0") if x.startswith(b"HFT_LIVE_WRITE=")]
age=time.time()*1000-float(s["updated_ms"])
ready=s.get("live_signal_event_ready") is True
assert flags==["HFT_LIVE_WRITE=YES"]
assert s.get("mode")=="live_btc_execution"
assert 0<=age<10000
assert s.get("account_preflight_verified") is True
assert s.get("restart_recovery_verified") is True and s.get("restart_recovery_checks",0)>=3
assert s.get("signal_fresh") is True
assert s.get("live_signal_event_sequence_gap") is False
if ready:
    assert s.get("state")=="waiting_for_signal" and s.get("orders_enabled") is True
else:
    assert s.get("state")=="waiting_for_paper_signal_publisher" and s.get("orders_enabled") is False
assert s.get("owned_lots")==0 and s.get("pending") is False and s.get("deferred_accounting")==0
for key in ("post_submission_in_flight","intent_persistence_in_flight","post_verification_in_flight"):
    assert s.get(key) is False
assert s.get("integrity_halted") is False and s.get("daily_loss_halted") is False
print("LIVE_PRE_COLLECTOR_RESTART_FLAT_GATE=PASS")
PY_LIVE_GUARD
test "$(df -Pk "$root"|awk 'NR==2{print $4}')" -ge 6291456
test "$(awk '/MemAvailable:/{print $2}' /proc/meminfo)" -ge 262144
stage=$(mktemp -d "$HOME/.hft-no-raw-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$HOME/.hft-checkpoint-only-$run.tar.gz"' EXIT
tar -xzf "$HOME/.hft-checkpoint-only-$run.tar.gz" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
bash -n "$stage/live.sh"
backup="$root/backup-before-no-raw-$run"
mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/bin/demo-market-monitor" "$root/bin/live.sh" "$root/DEPLOYED_COMMIT" "$backup/"
# Validate the current native paper ledger, then stop the sole paper owner.
python3 - "$root/public/status.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]))
assert s["state"]=="running" and 0<=time.time()*1000-s["updated_ms"]<20000
p=s["native_leadlag"]["paper_shadow"]
assert p["authoritative"] and not p["journal_failed"]
print("BEFORE_CUTOVER",json.dumps({"events":s["events"],"paper":[{k:a.get(k) for k in ("asset","entries","closed","position")} for a in p["assets"]]}))
PY
systemctl --user stop "$unit"
test "$(systemctl --user show "$unit" -p Result --value)" = success
cp -a "$root/data/portfolio-checkpoint.json" "$root/public/status.json" "$backup/"
python3 - "$backup/portfolio-checkpoint.json" <<'PY'
import json,sys
v=json.load(open(sys.argv[1]));assert v["version"] in (1,2)
print("CHECKPOINT_BEFORE",v["version"],v["portfolio"]["events"])
PY
# Once a v2 checkpoint is committed do not revert to an old reader.
# The new binary can read both formats; all old raw archives remain untouched.
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine.new"
mv "$root/bin/crypto-hft-engine.new" "$root/bin/crypto-hft-engine"
install -m 0700 "$stage/live.sh" "$root/bin/live.sh.new"
mv "$root/bin/live.sh.new" "$root/bin/live.sh"
systemctl --user reset-failed "$unit"
systemctl --user start "$unit"
verify(){
  for i in $(seq 1 30); do
    sleep 2
    if python3 - "$root" "$backup" <<'PY'
import json,sys,time,pathlib
r,b=map(pathlib.Path,sys.argv[1:]);s=json.loads((r/"public/status.json").read_text())
old=json.loads((b/"portfolio-checkpoint.json").read_text())
c=json.loads((r/"data/portfolio-checkpoint.json").read_text())
assert s["state"]=="running" and s["raw_tick_recording"] is False
assert c["version"]==2 and c["index"]==c["offset"]==0
assert s["events"]>=old["portfolio"]["events"] and str(old["portfolio"]["anchor"])==s["anchor_ns"]
assert 0<=time.time()*1000-s["updated_ms"]<10000
n=s["native_leadlag"];p=n["paper_shadow"]
assert p["authoritative"] and not p["journal_failed"] and not n["orders_enabled"]
assert all(a["fresh"] for a in n["assets"])
assert not (r/"data/live"/s["session"]).exists()
assert (r/"data/signal-samples").is_dir()
print("NO_RAW_VERIFIED",json.dumps({"session":s["session"],"events":s["events"],"checkpoint_version":c["version"],"paper":[{k:a.get(k) for k in ("asset","entries","closed")} for a in p["assets"]]}))
PY
    then return 0; fi
  done
  return 1
}
verify
# The new Live receiver deliberately remains entry-disabled until this
# collector publishes the sequenced events from the Paper Shadow Runtime.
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
assert s.get("integrity_halted") is False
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
# Public-only monitor publishes executable Demo quotes. Restart only this
# read-only producer; the explicitly armed execution owner is not restarted.
install -m 0700 "$stage/demo-market-monitor" "$root/bin/demo-market-monitor.ipc-new"
mv "$root/bin/demo-market-monitor.ipc-new" "$root/bin/demo-market-monitor"
systemctl --user restart crypto-hft-engine-demo-market-monitor.service
for i in $(seq 1 20); do
  if python3 - "$root/data/demo-public-market.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]));assert s["connected"] and 0<=time.time()-s["updated_ns"]/1e9<2 and all(a["fresh"] for a in s["assets"])
PY
  then echo "DEMO_PUBLIC_IPC_PRODUCER_READY";break;fi
  if [[ "$i" == 20 ]];then exit 1;fi
  sleep 2
done
# The collector can no longer generate raw segments. Keep every old archive,
# including any ready files the worker has not compressed yet.
systemctl --user disable --now "$worker"
! systemctl --user is-active --quiet "$worker"
systemctl --user start crypto-hft-engine-leadlag-dashboard.service
curl -fsS --max-time 5 http://127.0.0.1:18765/leadlag.json | python3 -c 'import json,sys;s=json.load(sys.stdin);assert len(s["strategies"])==2 and all(a["source"]=="native_rust" for a in s["strategies"]);print("NATIVE_PAPER_HISTORY_VERIFIED",json.dumps([{k:a.get(k) for k in ("asset","entries","closed")} for a in s["strategies"]]))'
# If the Demo owner is already running, its exclusive receiver is the
# authoritative end-to-end probe. Never bind over or unlink its socket.
# Check two advancing status samples plus fresh ages for BOTH publishers.
if systemctl --user is-active --quiet crypto-hft-engine-demo-execution.service; then
  python3 - "$root/data" <<'PY_ACTIVE'
import json,pathlib,sys,time
d=pathlib.Path(sys.argv[1])
assert (d/"signal-ipc.sock").is_socket()
deadline=time.monotonic()+20
first=None
while time.monotonic()<deadline:
    try:
        s=json.loads((d/"demo-execution-status.json").read_text())
        now=time.time_ns()
        stamp=s["updated_ns"]
        ages=s["signal_ipc_age_ms"]
        if (s.get("mode")=="demo_execution" and s.get("signal_transport")=="unix_datagram"
            and 0<=now-stamp<3_000_000_000 and len(ages)==2
            and all(type(a) is int and 0<=a<=500 for a in ages)):
            if first is None: first=stamp
            elif stamp>first:
                print("LIVE_IPC_VERIFIED_EXISTING_RECEIVER",json.dumps({"ages_ms":ages,"advanced":True}))
                break
    except (OSError,ValueError,KeyError,TypeError):
        pass
    time.sleep(.25)
else:
    raise SystemExit("Existing Demo receiver did not report two fresh IPC publishers")
PY_ACTIVE
else
# An inactive owner permits a temporary test receiver only while the
# exclusive lock is held. A concurrent start must fail this probe safely.
python3 - "$root/data" <<'PY'
import fcntl,sys,socket,time,json,os,pathlib
d=pathlib.Path(sys.argv[1]);assert d.stat().st_mode & 0o077==0
path=d/"signal-ipc.sock"
with (d/"signal-ipc.lock").open("a") as lock:
    fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    if path.exists():
        assert path.is_socket()
        path.unlink()
    s=socket.socket(socket.AF_UNIX,socket.SOCK_DGRAM)
    try:
        s.bind(str(path));os.chmod(path,0o600);s.settimeout(2)
        seen={};end=time.monotonic()+12
        while time.monotonic()<end:
            try:v=json.loads(s.recv(4096))
            except socket.timeout:continue
            now=time.time_ns()
            if not 0<=now-v["sent_ns"]<=500_000_000:continue
            for key,rows in v["payload"].items():
                if key in ("Production","Demo") and len(rows)==2 and all(x is not None for x in rows):
                    seen[key]=round((now-v["sent_ns"])/1e6,3)
            if len(seen)==2:break
        assert len(seen)==2, "both fresh IPC publishers not verified"
        print("LIVE_IPC_VERIFIED",seen)
    finally:
        s.close();path.unlink(missing_ok=True)
PY
fi
# Install the upgraded consumer only after verifying producers. Preserve the
# local-arm policy; do not restart the authenticated service from CI.
"$stage/demo-execution" --help
install -m 0700 "$stage/demo-execution" "$root/bin/demo-execution.ipc-new"
mv "$root/bin/demo-execution.ipc-new" "$root/bin/demo-execution"
printf '%s\n' "$commit" > "$root/DEMO_EXECUTION_COMMIT"
printf '%s\n' "$commit" > "$root/DEPLOYED_COMMIT"
echo "IPC_PRODUCERS_DEPLOYED; no archive or trade journal deleted; Demo execution requires local activation"

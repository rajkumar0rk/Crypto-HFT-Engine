#!/usr/bin/env bash
# Explicit Demo-only cutover. No changes to Live, collector, API secrets,
# or existing journal history. Never remove a recovery fence.
set -Eeuo pipefail
umask 077
commit="$1";run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
unit=crypto-hft-engine-demo-execution.service
package="$HOME/.hft-demo-execution-$run.tar.gz"
journal="$root/data/demo-execution-journal"
drop="$HOME/.config/systemd/user/$unit.d"
flag="$drop/90-ram-first.conf"
stage=$(mktemp -d "$HOME/.hft-ram-cutover-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
"$stage/demo-execution" --help
systemctl --user is-active --quiet crypto-hft-engine-collector.service
systemctl --user is-active --quiet crypto-hft-engine-demo-market-monitor.service
systemctl --user is-active --quiet "$unit"
pid=$(systemctl --user show "$unit" -p MainPID --value)
test "$pid" -gt 0
[[ ! -e "$flag" && ! -L "$flag" && ! -e "$journal/ram-first-session.pending" ]]
python3 - "$root" "$pid" <<'PY'
import json,sys,time,pathlib
r=pathlib.Path(sys.argv[1]);pid=sys.argv[2]
env=dict(x.split(b"=",1) for x in pathlib.Path("/proc",pid,"environ").read_bytes().split(b"\0") if b"=" in x)
assert env.get(b"DELTA_BASE_URL")==b"https://cdn-ind.testnet.deltaex.org"
assert env.get(b"HFT_DEMO_WRITE")==b"YES"
assert env.get(b"HFT_DEMO_RAM_FIRST")!=b"YES"
s=json.loads((r/"data/demo-execution-status.json").read_text())
assert s["mode"]=="demo_execution" and s["write_armed"] is True
assert 0<=time.time_ns()-s.get("status_heartbeat_ns",s["updated_ns"])<30_000_000_000
assert len(s["lanes"])==2 and all(x["owned_lots"]==0 and not x["pending"] and not x["halted"] for x in s["lanes"]), "existing exposure: defer restart"
p=s["execution_pipeline"]
assert p["accounting_pending"]==[0,0] and p["post_exit_flat_check_pending"]==[False,False]
assert p["submission_in_flight"]==[False,False] and p["reconcile_in_flight"]==[False,False] and p["accounting_in_flight"]==[False,False]
print("RAM_CUTOVER_PREFLIGHT_OK")
PY
backup="$root/backup-ram-cutover-$run"
mkdir "$backup"
cp --dereference "/proc/$pid/exe" "$backup/demo-execution.running"
cp -a "$root/bin/demo-execution" "$root/DEMO_EXECUTION_COMMIT" "$backup/"
systemctl --user stop "$unit"
# Stop can race a new signal. Restore only the previous Demo binary if
# the pre-RAM journal is no longer flat; never clear a dirty session.
if ! python3 - "$journal" <<'PY'
import pathlib,json,sys
d=pathlib.Path(sys.argv[1]);paths=sorted(d.glob("*.state.json"))
assert paths and not (d/"ram-first-session.pending").exists()
deferred=[[],[]];flat=[False,False]
for path in paths:
    rec=json.loads(path.read_text());e=rec["event"]
    if e.get("kind")=="execution_confirmed":
        i=e["asset"]
        if e.get("deferred") is not None: deferred[i].append(e["deferred"]["intent"]["id"])
        if e.get("flat_check_pending"): flat[i]=True
    if e.get("kind")=="exchange_reconcile" and e.get("deferred_accounting"):
        i=e["asset"];assert deferred[i] and deferred[i].pop(0)==e["evidence"]["order"]["id"]
    if e.get("kind")=="post_exit_flat_verified": flat[e["asset"]]=False
s=rec["state"]["demo"]
assert len(s)==2 and all(x["owned"]==0 and x["pending"] is None and not x["halted"] for x in s)
assert deferred==[[],[]] and flat==[False,False]
print("RAM_CUTOVER_STOPPED_JOURNAL_FLAT")
PY
then
  [[ ! -e "$journal/ram-first-session.pending" ]] || { echo "DIRTY_FENCE_RETAINED"; exit 1; }
  install -m 0700 "$backup/demo-execution.running" "$root/bin/demo-execution.restore"
  mv "$root/bin/demo-execution.restore" "$root/bin/demo-execution"
  systemctl --user reset-failed "$unit"
  systemctl --user start "$unit"
  echo "RAM_CUTOVER_DEFERRED_JOURNAL_CHANGED"
  exit 1
fi
install -m 0700 "$stage/demo-execution" "$root/bin/demo-execution.ram"
mv "$root/bin/demo-execution.ram" "$root/bin/demo-execution"
printf '%s\n' "$commit" > "$root/DEMO_EXECUTION_COMMIT"
mkdir -p "$drop"
( set -o noclobber; printf '%s\n' '[Service]' 'Environment=HFT_DEMO_RAM_FIRST=YES' 'Environment=HFT_DEMO_RAM_AUTO_RECOVER=YES' > "$flag" )
chmod 600 "$flag"
systemctl --user daemon-reload
systemctl --user reset-failed "$unit"
systemctl --user start "$unit"
ok=0
for i in $(seq 1 60); do
  sleep 2
  newpid=$(systemctl --user show "$unit" -p MainPID --value)
  if [[ "$newpid" -gt 0 && "$newpid" != "$pid" ]] && cmp -s "/proc/$newpid/exe" "$root/bin/demo-execution" && python3 - "$root" "$newpid" <<'PY'
import json,sys,time,pathlib
r=pathlib.Path(sys.argv[1]);pid=sys.argv[2]
env=dict(x.split(b"=",1) for x in pathlib.Path("/proc",pid,"environ").read_bytes().split(b"\0") if b"=" in x)
assert env.get(b"DELTA_BASE_URL")==b"https://cdn-ind.testnet.deltaex.org"
assert env.get(b"HFT_DEMO_WRITE")==b"YES"
assert env.get(b"HFT_DEMO_RAM_FIRST")==b"YES" and env.get(b"HFT_DEMO_RAM_AUTO_RECOVER")==b"YES"
s=json.loads((r/"data/demo-execution-status.json").read_text())
assert s["write_armed"] is True and s["signal_transport"]=="unix_datagram"
assert 0<=time.time_ns()-s["updated_ns"]<5_000_000_000
p=s["execution_pipeline"];lp=p["local_order_path"]
assert lp["ram_first_experimental"] is True and lp["state_journal_background_worker"] is True
assert lp["ram_startup_verified"] is True and lp["durable_intent"] is False
assert lp["blocking_pre_order_gets"]==0 and lp["same_asset_exit_independent_of_accounting"] is True
assert p["snapshot_success"]>=3 and all(x["success"]>=1 for x in p["evidence_groups"])
assert s["private_ws_authenticated"] is True and len(s["lanes"])==2 and all(not x["halted"] for x in s["lanes"])
assert all(type(a) is int and 0<=a<=500 for a in s["signal_ipc_age_ms"])
assert (r/"data/demo-execution-journal/ram-first-session.pending").is_file()
assert 0<=lp["state_journal_backlog"]<=128
print("RAM_FIRST_RUNTIME_VERIFIED",json.dumps({"state":s["state"],"orders_enabled":s["orders_enabled"],"ram_startup_verified":lp["ram_startup_verified"],"journal_worker":lp["state_journal_background_worker"],"journal_backlog":lp["state_journal_backlog"],"snapshot_success":p["snapshot_success"],"lanes":s["lanes"]}))
PY
  then ok=1;break;fi
done
systemctl --user show "$unit" -p ActiveState -p SubState -p MainPID -p Result
if [[ "$ok" != 1 ]]; then
  echo "RAM_CUTOVER_RUNTIME_NOT_VERIFIED; journal and recovery fence preserved"
  exit 1
fi
echo "DEMO_RAM_FIRST_ACTIVE; Live untouched; no forced test orders"

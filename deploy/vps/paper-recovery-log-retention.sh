#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
run="$1";commit="$2"
[[ "$run" =~ ^[0-9]+$ && "$commit" =~ ^[a-f0-9]{40}$ ]]
test "$(hostname -s)" = delta-demo-trading
root="$HOME/.local/share/crypto-hft-engine"
units="$HOME/.config/systemd/user"
collector=crypto-hft-engine-collector.service
demo=crypto-hft-engine-demo-execution.service
logdir="$root/logs"
test -f "$root/data/native-paper/active"
test "$(df -Pk "$root"|awk 'NR==2{print $4}')" -ge 6291456
test "$(awk '/MemAvailable:/{print $2}' /proc/meminfo)" -ge 262144
stage=$(mktemp -d "$HOME/.hft-paper-recovery-XXXXXX")
trap 'rm -rf "$stage";rm -f "$HOME/.hft-paper-recovery-$run.tar.gz"' EXIT
tar -xzf "$HOME/.hft-paper-recovery-$run.tar.gz" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
backup="$root/backup-paper-recovery-$run"
mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/bin/demo-execution" "$root/DEPLOYED_COMMIT" "$root/DEMO_EXECUTION_COMMIT" "$backup/"
mkdir -p "$root/research" "$logdir"
chmod 700 "$logdir"
# Forensics is independent of the running owner. Bounded CPU, memory and
# runtime; only promote a complete exact match, never edit a checkpoint here.
evidence="$root/research/spread-recovery-$run.json"
if systemd-run --user --wait --pipe --collect -p CPUQuota=35% -p MemoryMax=160M -p Nice=15 -p RuntimeMaxSec=360 "$stage/crypto-hft-engine" forensic-spread "$root/data" "$evidence"; then
  test -s "$evidence"
  if [[ ! -e "$root/data/spread-recovery-evidence.json" ]]; then
    install -m 0600 "$evidence" "$root/data/spread-recovery-evidence.json.new"
    sync -f "$root/data/spread-recovery-evidence.json.new"
    mv "$root/data/spread-recovery-evidence.json.new" "$root/data/spread-recovery-evidence.json"
  fi
  echo HISTORICAL_EVIDENCE_READY
else
  echo HISTORICAL_RECOVERY_UNRESOLVED
fi
# New application output only. Shared journald history and all data files
# remain untouched. Apply drop-ins to installed HFT units, not other services.
mapfile -t targets < <(systemctl --user list-unit-files --type=service --no-legend --no-pager 'crypto-hft-engine-*.service' | awk '{print $1}')
for u in "${targets[@]}"; do
  [[ "$u" =~ ^crypto-hft-engine-[a-z0-9-]+\.service$ ]] || continue
  [[ "$u" != crypto-hft-engine-log-retention.service ]] || continue
  mkdir -p "$units/$u.d"
  if [[ -f "$units/$u.d/90-hft-log-retention.conf" ]]; then cp -a "$units/$u.d/90-hft-log-retention.conf" "$backup/$u.log-conf"; fi
  cat > "$units/$u.d/90-hft-log-retention.conf.new" <<EOF
[Service]
StandardOutput=append:$logdir/${u%.service}.log
StandardError=inherit
EOF
  mv "$units/$u.d/90-hft-log-retention.conf.new" "$units/$u.d/90-hft-log-retention.conf"
done
install -m 0700 "$stage/rotate-application-logs.py" "$root/bin/rotate-application-logs.py"
for f in crypto-hft-engine-log-retention.service crypto-hft-engine-log-retention.timer; do
  install -m 0644 "$stage/$f" "$units/$f"
done
systemctl --user daemon-reload
# Graceful stop persists the last research portfolio and native paper state.
systemctl --user stop "$collector"
test "$(systemctl --user show "$collector" -p Result --value)" = success
cp -a "$root/data/portfolio-checkpoint.json" "$root/public/status.json" "$backup/"
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine.recovery-new"
mv "$root/bin/crypto-hft-engine.recovery-new" "$root/bin/crypto-hft-engine"
systemctl --user reset-failed "$collector"
systemctl --user start "$collector"
ready=0
for i in $(seq 1 30);do
  sleep 2
  if python3 - "$root" "$backup" <<'PY'
import pathlib,json,sys,time
r,b=map(pathlib.Path,sys.argv[1:]);s=json.loads((r/"public/status.json").read_text());old=json.loads((b/"status.json").read_text())
assert s["state"]=="running" and not s["raw_tick_recording"] and s["anchor_ns"]==old["anchor_ns"] and s["events"]>=old["events"]
assert 0<=time.time()*1000-s["updated_ms"]<10000
p=s["native_leadlag"]["paper_shadow"];assert p["authoritative"] and not p["journal_failed"]
for a in p["assets"]:
    prev=next(x for x in old["native_leadlag"]["paper_shadow"]["assets"] if x["asset"]==a["asset"])
    assert a["entries"]>=prev["entries"] and a["closed"]>=prev["closed"]
spread=next(x for x in s["strategies"] if x["strategy"]=="statistical-spread-60s")
assert "recovery_pending" in spread and "recovered_exits" in spread
assert spread["entries"]>=32 and spread["closed"]>=31
print("PAPER_RECOVERY_RUNTIME",json.dumps({k:spread[k] for k in ("state","entries","closed","net_micro","unresolved_trades","halt_reason","recovery_pending","recovered_exits")}))
PY
  then ready=1;break;fi
done
test "$ready" = 1
printf '%s\n' "$commit" > "$root/DEPLOYED_COMMIT"
# Start the timer even if the account currently cannot safely be restarted.
systemctl --user enable --now crypto-hft-engine-log-retention.timer
systemctl --user start crypto-hft-engine-log-retention.service
# Only restart existing long-running read-only components. Timer jobs will
# inherit the logging drop-in on their next invocation.
for u in crypto-hft-engine-demo-market-monitor.service crypto-hft-engine-dashboard.service crypto-hft-engine-demo-account-monitor.service;do
  if systemctl --user is-active --quiet "$u";then systemctl --user restart "$u";fi
done
install -m 0700 "$stage/demo-execution" "$root/bin/demo-execution.recovery-new"
mv "$root/bin/demo-execution.recovery-new" "$root/bin/demo-execution"
printf '%s\n' "$commit" > "$root/DEMO_EXECUTION_COMMIT"
demo_ready=0
if systemctl --user is-active --quiet "$demo";then
  oldpid=$(systemctl --user show "$demo" -p MainPID --value)
  if python3 - "$root" "$oldpid" <<'PY'
import json,sys,time,pathlib
r=pathlib.Path(sys.argv[1]);pid=sys.argv[2]
env=dict(x.split(b"=",1) for x in pathlib.Path("/proc",pid,"environ").read_bytes().split(b"\0") if b"=" in x)
s=json.loads((r/"data/demo-execution-status.json").read_text())
assert env.get(b"DELTA_BASE_URL")==b"https://cdn-ind.testnet.deltaex.org" and env.get(b"HFT_DEMO_WRITE")==b"YES"
assert s.get("write_armed") is True and 0<=time.time_ns()-s.get("status_heartbeat_ns",s["updated_ns"])<30_000_000_000
assert all(x["owned_lots"]==0 and not x["pending"] and not x["halted"] for x in s["lanes"])
PY
  then
    systemctl --user restart "$demo"
    for i in $(seq 1 35);do
      sleep 2
      pid=$(systemctl --user show "$demo" -p MainPID --value)
      if [[ "$pid" -gt 0 ]] && cmp -s "/proc/$pid/exe" "$root/bin/demo-execution" && python3 - "$root" <<'PY'
import json,sys,time,pathlib
r=pathlib.Path(sys.argv[1]);s=json.loads((r/"data/demo-execution-status.json").read_text())
assert s.get("signal_transport")=="unix_datagram" and s.get("write_armed") and s.get("private_ws_authenticated")
assert 0<=time.time_ns()-s["updated_ns"]<15_000_000_000
assert all(type(x) is int and 0<=x<=500 for x in s["signal_ipc_age_ms"])
assert s["state"] in ("idle_monitoring","ready_no_intent","submitted_not_fill","reconciled")
print("DEMO_RUNTIME_AFTER_LOG_SWITCH",s["state"],s["signal_ipc_age_ms"])
PY
      then demo_ready=1;break;fi
    done
  else echo DEMO_LOG_RESTART_DEFERRED_NONFLAT_OR_STALE;fi
else echo DEMO_NOT_ACTIVE_NO_ARM;fi
systemctl --user is-active --quiet crypto-hft-engine-log-retention.timer
systemctl --user start crypto-hft-engine-leadlag-dashboard.service
for u in "$collector" "$demo";do
  pid=$(systemctl --user show "$u" -p MainPID --value)
  if [[ "$pid" -gt 0 ]];then
    output=$(readlink "/proc/$pid/fd/1" || true)
    if [[ "$output" == "$logdir/${u%.service}.log" ]];then echo "LOG_REDIRECT_VERIFIED $u";else echo "LOG_REDIRECT_PENDING $u";fi
  fi
done
echo "LOG_RETENTION_TIMER_ACTIVE; demo_runtime_verified=$demo_ready; shared journal preserved"
[[ "$demo_ready" == 1 ]]

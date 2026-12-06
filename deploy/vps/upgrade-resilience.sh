#!/usr/bin/env bash
# Preserve historical paper balances, journals and risk state; only HFT units touched.
set -Eeuo pipefail
umask 077
commit="$1"; run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
units="$HOME/.config/systemd/user"
package="$HOME/.hft-resilience-$run.tar.gz"
[[ -f "$root/DEPLOYED_COMMIT" && -d "$root/data/live" ]]
[[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -ge 262144 ]]
[[ $(df -Pk "$root"|awk 'NR==2{print $4}') -ge 6291456 ]]
awk -v n="$(nproc)" '{exit !($1 < 2*n)}' /proc/loadavg
stage=$(mktemp -d "$HOME/.hft-resilience-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
mkdir "$stage/pilot"
# Target live pilot, clean restart then crash/recovery test. No orders.
"$stage/crypto-hft-engine" live-portfolio "$stage/pilot" "$stage/pilot-status.json" 4 12
cp "$stage/pilot-status.json" "$stage/first.json"
"$stage/crypto-hft-engine" live-portfolio "$stage/pilot" "$stage/pilot-status.json" 4 10
cp "$stage/pilot-status.json" "$stage/second.json"
python3 - "$stage/first.json" "$stage/second.json" <<'PY'
import json,sys
a,b=[json.load(open(p)) for p in sys.argv[1:]]
assert a["all_venues_received"] and b["all_venues_received"]
assert a["anchor_ns"]==b["anchor_ns"] and a["session"]!=b["session"] and b["events"]>a["events"]
assert len(a["strategies"])==len(b["strategies"])==21
for x,y in zip(a["strategies"],b["strategies"]):
    assert y["entries"]>=x["entries"] and y["closed"]>=x["closed"]
print("Clean restart passed: all 21 balances/counters retained.")
PY
"$stage/crypto-hft-engine" live-portfolio "$stage/pilot" "$stage/pilot-status.json" 4 >"$stage/crash.log" 2>&1 &
pilot_pid=$!
for n in $(seq 1 20); do
  sleep 1
  if python3 - "$stage/pilot-status.json" "$stage/second.json" <<'PY'
import json,sys
s,a=[json.load(open(p)) for p in sys.argv[1:]]
assert s["state"]=="running" and s["session"]!=a["session"] and s["events"]>a["events"]
PY
  then break; fi
  if ! kill -0 "$pilot_pid" 2>/dev/null || [[ "$n" == 20 ]]; then kill "$pilot_pid" 2>/dev/null || true; exit 3; fi
done
cp "$stage/pilot-status.json" "$stage/before-crash.json"
kill -KILL "$pilot_pid"; wait "$pilot_pid" 2>/dev/null || true
"$stage/crypto-hft-engine" live-portfolio "$stage/pilot" "$stage/pilot-status.json" 4 10
python3 - "$stage/before-crash.json" "$stage/pilot-status.json" <<'PY'
import json,sys
a,b=[json.load(open(p)) for p in sys.argv[1:]]
assert b["anchor_ns"]==a["anchor_ns"] and b["session"]!=a["session"] and b["events"]>a["events"]
assert b["funding_model"]=="scheduled_public_rate_and_mark_estimate"
for x,y in zip(a["strategies"],b["strategies"]):
    assert y["entries"]>=x["entries"] and y["closed"]>=x["closed"]
print("SIGKILL recovery passed: durable checkpoint and journal tail, no account reset.")
PY
backup="$root/backup-before-resilience-$run"
mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/bin/live.sh" "$root/bin/archive.sh" "$root/public/index.html" "$root/DEPLOYED_COMMIT" "$backup/"
cp -a "$units/crypto-hft-engine-collector.service" "$backup/"
# Stop archiver before taking legacy cutover snapshot; stop old collector gracefully.
systemctl --user stop crypto-hft-engine-worker.service
systemctl --user stop crypto-hft-engine-collector.service
cp -a "$root/public/status.json" "$backup/pre-upgrade-status.json"
# Never automatically restart an old non-recovering engine after a state migration failure.
# Fail closed with historical data intact, not a silent account reset.
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine"
install -m 0755 "$stage/live.sh" "$stage/archive.sh" "$root/bin/"
install -m 0644 "$stage/index.html" "$root/public/index.html"
install -m 0644 "$stage/crypto-hft-engine-collector.service" "$units/"
printf '%s\n' "$commit" >"$root/DEPLOYED_COMMIT"
systemctl --user daemon-reload
systemctl --user reset-failed crypto-hft-engine-collector.service || true
systemctl --user start crypto-hft-engine-collector.service
# Migration must reconstruct and compare legacy final state before opening fresh sockets.
for n in $(seq 1 90); do
  sleep 3
  if python3 - "$backup/pre-upgrade-status.json" "$root/public/status.json" <<'PY'
import json,sys
a,b=[json.load(open(p)) for p in sys.argv[1:]]
assert b["state"]=="running" and b["session"]!=a["session"] and b["anchor_ns"]==a["anchor_ns"]
assert b["events"]>=a["events"] and b["all_venues_fresh"] and len(b["strategies"])==21
assert b["funding_model"]=="scheduled_public_rate_and_mark_estimate"
for x,y in zip(a["strategies"],b["strategies"]):
    assert x["strategy"]==y["strategy"] and x["mode"]==y["mode"]
    assert y["entries"]>=x["entries"] and y["closed"]>=x["closed"]
print("Production migration verified:",json.dumps({k:b[k] for k in ["session","anchor_ns","events","quotes","funding_model","funding_rate_observed","mark_price_observed"]}))
PY
  then break; fi
  if [[ "$n" == 90 ]]; then
    echo "Migration not verified; stopping HFT collector rather than resetting balances."
    systemctl --user stop crypto-hft-engine-collector.service || true
    journalctl --user -u crypto-hft-engine-collector.service -n 25 --no-pager
    exit 4
  fi
done
systemctl --user start crypto-hft-engine-worker.service
for u in collector worker dashboard; do systemctl --user is-active "crypto-hft-engine-$u.service"; done
curl -fsS --max-time 5 http://127.0.0.1:18765/status.json >/dev/null
python3 - "$root/public/status.json" <<'PY'
import json,sys
s=json.load(open(sys.argv[1]))
print("CUMULATIVE PAPER REPORT:",json.dumps([{k:x.get(k) for k in ["strategy","mode","entries","closed","wins","net_micro","fees_micro","funding_micro","estimated_funding_events","missing_funding_events","halted","unresolved"]} for x in s["strategies"]]))
PY
echo "Resilience upgrade verified; prior accounts and historical journals preserved."

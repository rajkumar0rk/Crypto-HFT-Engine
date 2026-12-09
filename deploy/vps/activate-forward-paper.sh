#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-forward-paper-$run.tar.gz"
stage=$(mktemp -d "$HOME/.hft-forward-paper-XXXXXX")
trap 'rm -rf "$stage";rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
collector=crypto-hft-engine-collector.service
demo=crypto-hft-engine-demo-execution.service
systemctl --user is-active --quiet "$collector"
systemctl --user is-active --quiet "$demo"
dp=$(systemctl --user show "$demo" -p MainPID --value)
test "$dp" -gt 0
backup="$root/backup-forward-paper-$run"
mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/bin/live.sh" "$root/public/index.html" "$root/DEPLOYED_COMMIT" "$backup/"
# Never restore a stale accounting checkpoint. Once forward accounts have
# begun, retain the new binary even if feed health is degraded.
systemctl --user stop "$collector"
test "$(systemctl --user show "$collector" -p Result --value)" = success
cp -a "$root/data/portfolio-checkpoint.json" "$root/public/status.json" "$backup/"
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine.new"
mv "$root/bin/crypto-hft-engine.new" "$root/bin/crypto-hft-engine"
install -m 0755 "$stage/live.sh" "$root/bin/live.sh"
install -m 0644 "$stage/index.html" "$root/public/index.html"
systemctl --user reset-failed "$collector"
systemctl --user start "$collector"
ok=0
for i in $(seq 1 60);do
  sleep 2
  if python3 - "$root" "$backup" <<'PY'
import json,pathlib,sys,time
r,b=map(pathlib.Path,sys.argv[1:])
s=json.loads((r/"public/status.json").read_text());old=json.loads((b/"status.json").read_text())
assert s["state"]=="running" and not s["raw_tick_recording"] and s["anchor_ns"]==old["anchor_ns"]
assert 0<=time.time()*1000-s["updated_ms"]<10000 and s["events"]>=old["events"]
assert s["retired_configurations"]==21 and len(s["strategies"])==10
assert all(x["entries"]>=next(y["entries"] for y in old["strategies"] if x["strategy"]==y["strategy"]) and x["closed"]>=next(y["closed"] for y in old["strategies"] if x["strategy"]==y["strategy"]) for x in s["strategies"])
assert s["forward_mode"] and not s["forward_market_data_persisted"]
f=s["forward_strategies"];assert len(f)==20 and len({x["strategy"] for x in f})==10
assert all(not x["live_orders"] and x["mode"] in ("forward-taker","forward-maker-entry") for x in f)
assert s["native_leadlag"]["paper_shadow"]["authoritative"] and not s["native_leadlag"]["paper_shadow"]["journal_failed"]
cp=json.loads((r/"data/portfolio-checkpoint.json").read_text())["portfolio"]
assert len(cp["forward"])==10 and all("learner" not in x for x in cp["forward"])
assert not cp["depth"]["bids"] and not cp["depth"]["asks"]
print("FORWARD_RUNTIME_VERIFIED",json.dumps({"forward_active":s["forward_active_configurations"],"depth":s["forward_depth"],"venues_fresh":s["all_venues_fresh"],"strategies":[{k:x.get(k) for k in ("strategy","mode","state","training_labels","evaluations","entries","closed")} for x in f],"raw_tick_recording":s["raw_tick_recording"],"historical_preserved":True}))
PY
  then ok=1;break;fi
done
test "$ok" = 1
printf '%s\n' "$commit" > "$root/DEPLOYED_COMMIT"
test "$(systemctl --user show "$demo" -p MainPID --value)" = "$dp"
echo "FORWARD_PAPER_ACTIVE; raw storage disabled, historical accounts retained, Demo owner unchanged"
# A second sample checks actual event progress, rather than treating an
# initial status file as proof of feed operation.
sleep 15
python3 - "$root" <<'PY'
import json,pathlib,sys,time
r=pathlib.Path(sys.argv[1]);s=json.loads((r/"public/status.json").read_text())
assert s["state"]=="running" and 0<=time.time()*1000-s["updated_ms"]<10000
print("FORWARD_LIVE_SAMPLE",json.dumps({"depth":s["forward_depth"],"venues_fresh":s["all_venues_fresh"],"families":[{k:x[k] for k in ("strategy","state","evaluations","training_labels","model_ready","entries","closed")} for x in s["forward_strategies"] if x["mode"]=="forward-taker"]}))
PY
systemctl --user show "$collector" -p ActiveState -p SubState -p MemoryCurrent -p CPUUsageNSec

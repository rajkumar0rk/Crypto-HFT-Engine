#!/usr/bin/env bash
# Paper-only research upgrade; preserves the retired 21 and existing raw data.
set -Eeuo pipefail
umask 077
commit="$1"; run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-expanded-research-$run.tar.gz"
[[ -f "$root/DEPLOYED_COMMIT" && -f "$root/data/portfolio-checkpoint.json" ]]
[[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -ge 196608 ]]
[[ $(df -Pk "$root"|awk 'NR==2{print $4}') -ge 6291456 ]]
stage=$(mktemp -d "$HOME/.hft-expanded-research-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
python3 - "$root/public/status.json" <<'PY'
import sys,json
s=json.load(open(sys.argv[1]))
assert s["retired_configurations"]==21 and len(s["strategies"])>=3
print("Old 21 strategies remain retired; existing experimental accounts preserved.")
PY
research="$root/research/multi-$run"
mkdir -p "$research"
# Freeze the archive selection for each model as a common read-only symlink snapshot.
mkdir -p "$stage/frozen/live"
python3 - "$root/data/live" "$stage/frozen/live" <<'PY'
import pathlib,sys
src,dst=map(pathlib.Path,sys.argv[1:])
segments=sorted((p for p in src.glob("live-*/*.done") if (p/"raw.ticks.gz").is_file() and (p/"raw.sha256").is_file()),key=lambda p:(p.parent.name,int(p.stem)))
assert segments, "No archived tick data"
for p in segments[-30:]:
    target=dst/p.parent.name
    target.mkdir(exist_ok=True)
    (target/p.name).symlink_to(p.resolve(),target_is_directory=True)
print("Frozen archived segments:",len(segments[-30:]))
PY
for family in multi-depth spread-reversion sweep-reversal vacuum-breakout momentum-continuation mean-reversion volatility-breakout; do
    if [[ -e "$root/data/$family-paper-model.json" ]]; then echo "PRESERVING_FROZEN_MODEL $family";continue;fi
    echo "INITIAL_RESEARCH $family"
    if systemd-run --user --wait --pipe --collect -p CPUQuota=40% -p MemoryMax=160M -p Nice=15 -p RuntimeMaxSec=420 "$stage/crypto-hft-engine" research-crossimpact "$stage/frozen" "$research/$family.json" "$family"; then
        python3 - "$research/$family.json" "$stage/$family-paper-model.json" <<'PY'
import json,sys,os
r=json.load(open(sys.argv[1]));m=r["model"]
print("INITIAL_REPORT",json.dumps({"strategy":r["strategy"],"coverage_seconds":r["coverage_seconds"],"raw_frames":r["raw_frames"],"train_labels":m["train_samples"],"holdout_labels":m["test_labels"],"r2":r["test_r2"],"normal":m["normal"],"scalper_offer":r["scalper_offer_sensitivity"],"paper_eligible":m["paper_eligible"],"reliability_approved":m["approved"]}))
if m["paper_eligible"]:
    with open(sys.argv[2],"w") as f:json.dump(m,f);f.flush();os.fsync(f.fileno())
else: print("INITIAL_GATE_NOT_PASSED",r["strategy"])
PY
    else
        echo "INITIAL_RESEARCH_FAILED $family: no activation; review archive coverage or compute limits"
    fi
done
backup="$root/backup-before-expanded-research-$run"
mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/bin/live.sh" "$root/public/index.html" "$root/DEPLOYED_COMMIT" "$backup/"
systemctl --user stop crypto-hft-engine-collector.service
cp -a "$root/public/status.json" "$backup/status.json"
cp -a "$root/data/portfolio-checkpoint.json" "$backup/portfolio-checkpoint.json"
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine"
install -m 0755 "$stage/live.sh" "$root/bin/live.sh"
install -m 0644 "$stage/index.html" "$root/public/index.html"
for family in multi-depth spread-reversion sweep-reversal vacuum-breakout momentum-continuation mean-reversion volatility-breakout; do
    if [[ -e "$root/data/$family-paper-model.json" ]]; then continue;fi
    if [[ -f "$stage/$family-paper-model.json" ]]; then
        install -m 0600 "$stage/$family-paper-model.json" "$root/data/$family-paper-model.json.tmp"
        sync -f "$root/data/$family-paper-model.json.tmp"
        mv "$root/data/$family-paper-model.json.tmp" "$root/data/$family-paper-model.json"
    fi
done
printf '%s\n' "$commit" >"$root/DEPLOYED_COMMIT"
systemctl --user reset-failed crypto-hft-engine-collector.service || true
systemctl --user start crypto-hft-engine-collector.service
for n in $(seq 1 45); do
  sleep 2
  if python3 - "$root/public/status.json" "$backup/status.json" "$root/data" <<'PY'
import json,sys,pathlib
s,old=[json.load(open(p)) for p in sys.argv[1:3]]
d=pathlib.Path(sys.argv[3])
assert s["state"]=="running" and s["all_venues_fresh"]
assert s["anchor_ns"]==old["anchor_ns"] and s["events"]>=old["events"]
assert s["retired_configurations"]==21 and len(s["strategies"])==10
assert len(s["pending_research"])==4 and "toxicity_monitor" in s
assert all(any(x["strategy"]==y["strategy"] and x["entries"]>=y["entries"] and x["closed"]>=y["closed"] for x in s["strategies"]) for y in old["strategies"])
assert all(x["halted"] for x in s["retired_strategies"])
assert [x["entries"] for x in s["retired_strategies"]]==[x["entries"] for x in old["retired_strategies"]]
names=["cross-impact-ols-1s","aggregated-ofi-15s","signed-trade-flow-60s","multi-level-ofi-30s","statistical-spread-60s","liquidity-sweep-reversal-60s","liquidity-vacuum-30s","momentum-continuation-300s","mean-reversion-300s","volatility-breakout-300s"]
for name,family in zip(names,["cross-impact","order-flow","trade-flow","multi-depth","spread-reversion","sweep-reversal","vacuum-breakout","momentum-continuation","mean-reversion","volatility-breakout"]):
    r=next(x for x in s["strategies"] if x["strategy"]==name)
    assert r["initial_paper_gate_passed"]==(d/(family+"-paper-model.json")).is_file()
print("EXPANDED_RESEARCH_LIVE",json.dumps({k:s[k] for k in ["events","quotes","retired_configurations","active_paper_configurations","strategies","toxicity_monitor","pending_research"]}))
PY
  then break;fi
  if [[ "$n" == 45 ]]; then journalctl --user -u crypto-hft-engine-collector.service -n 20 --no-pager;echo "Live verification failed; no old entry-enabled rollback";exit 4;fi
done
for u in collector worker dashboard; do systemctl --user is-active "crypto-hft-engine-$u.service"; done

#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-statistical-grid-$run.tar.gz"
stage=$(mktemp -d "$HOME/.hft-statistical-grid-XXXXXX")
trap 'rm -rf "$stage";rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
test "$(awk '/MemAvailable:/{print $2}' /proc/meminfo)" -ge 262144
test "$(df -Pk "$root"|awk 'NR==2{print $4}')" -ge 4194304
mkdir -p "$stage/frozen/live" "$root/research/grid-$run"
out="$root/research/grid-$run"
python3 - "$root/data/live" "$stage/frozen/live" <<'PY'
import pathlib,sys
src,dst=map(pathlib.Path,sys.argv[1:])
segments=sorted((p for p in src.glob("live-*/*.done") if (p/"raw.ticks.gz").is_file() and (p/"raw.sha256").is_file()),key=lambda p:(p.parent.name,int(p.stem)))
assert len(segments)>=180,"Insufficient completed archive segments"
for p in segments[-180:]:
    target=dst/p.parent.name
    target.mkdir(exist_ok=True)
    (target/p.name).symlink_to(p.resolve(),target_is_directory=True)
print("GRID_FROZEN_SEGMENTS",180)
PY
systemd-run --user --wait --pipe --collect -p CPUQuota=45% -p MemoryMax=224M -p Nice=15 -p RuntimeMaxSec=5400 "$stage/crypto-hft-engine" research-grid "$stage/frozen" "$out"
test -s "$out/grid-report.json"
python3 - "$out" <<'PY'
import json,sys,pathlib
p=pathlib.Path(sys.argv[1]);r=json.loads((p/"grid-report.json").read_text())
assert len(r["families"])==10 and r["segments"]==180
assert sum(len(f["variants"]) for f in r["families"])==30
for f in r["families"]:
    print("GRID_RESULT",json.dumps({"strategy":f["strategy"],"result":f["result"],"selection":[{"hold_seconds":v["hold_seconds"],"trades":v.get("selection",{}).get("trades"),"net":v.get("selection",{}).get("net")} for v in f["variants"]],"final":f["untouched_final_holdout"]}))
print("GRID_VALIDATION_COMPLETE",json.dumps({"segments":r["segments"],"coverage_seconds":r["coverage_seconds"],"qualified":sum(f["result"]=="qualified" for f in r["families"])}))
PY
# Train/read-only workflow, not a deploy of a potentially stale binary. Promotion
# is a separate guarded operation on the exact current checkpoint.
echo "GRID_RESULTS_PERSISTED; no trading owner, collector or journal modified"

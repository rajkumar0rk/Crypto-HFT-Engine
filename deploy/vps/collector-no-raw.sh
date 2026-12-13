#!/usr/bin/env bash
set -euo pipefail
umask 077
run="$1";commit="$2"
[[ "$run" =~ ^[0-9]+$ && "$commit" =~ ^[a-f0-9]{40}$ ]]
test "$(hostname -s)" = delta-demo-trading
root="$HOME/.local/share/crypto-hft-engine"
unit=crypto-hft-engine-collector.service
worker=crypto-hft-engine-worker.service
test -f "$root/data/native-paper/active"
! systemctl --user is-active --quiet crypto-hft-engine-leadlag-paper.service
test "$(df -Pk "$root"|awk 'NR==2{print $4}')" -ge 6291456
test "$(awk '/MemAvailable:/{print $2}' /proc/meminfo)" -ge 262144
stage=$(mktemp -d "$HOME/.hft-no-raw-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$HOME/.hft-checkpoint-only-$run.tar.gz"' EXIT
tar -xzf "$HOME/.hft-checkpoint-only-$run.tar.gz" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
bash -n "$stage/live.sh"
backup="$root/backup-before-no-raw-$run"
mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/bin/live.sh" "$root/DEPLOYED_COMMIT" "$backup/"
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
# Explicit paper-only activation; retain the marker and all prior receipts.
for gap in 1667 1250 2000 2222; do
  dir="$root/data/native-paper-$gap"
  mkdir -p "$dir"
  chmod 700 "$dir"
  if ! test -f "$dir/active"; then printf 'paper-only\n' > "$dir/active"; fi
done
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
variants=n.get("paper_gap_variants")
assert isinstance(variants,list) and len(variants)==4
assert {v["entry_gap_ppm"] for v in variants}=={1667,1250,2000,2222}
for v in variants:
    assert v["authoritative"] and not v["journal_failed"] and v["orders_enabled"] is False
    assert v["entry_gap_pct"]==v["entry_gap_ppm"]/10000 and v["exit_gap_pct"]==v["entry_gap_ppm"]/40000
    assert v["lots_per_asset"]==5 and v["leverage"]==10
    assert [a["asset"] for a in v["assets"]]==["BTC","ETH"]
    print("PAPER_GAP_VERIFIED",v["entry_gap_pct"],json.dumps([{k:a.get(k) for k in ("asset","entries","closed","wins","known_net_micro","cash_micro","halted")} for a in v["assets"]]))
assert not (r/"data/live"/s["session"]).exists()
assert (r/"data/signal-samples").is_dir()
print("NO_RAW_VERIFIED",json.dumps({"session":s["session"],"events":s["events"],"checkpoint_version":c["version"],"paper":[{k:a.get(k) for k in ("asset","entries","closed")} for a in p["assets"]]}))
PY
    then return 0; fi
  done
  return 1
}
verify
# Test an actual checkpoint-only restart, with no replay of historical raw ticks.
systemctl --user restart "$unit"
verify
# The collector can no longer generate raw segments. Keep every old archive,
# including any ready files the worker has not compressed yet.
systemctl --user disable --now "$worker"
! systemctl --user is-active --quiet "$worker"
systemctl --user start crypto-hft-engine-leadlag-dashboard.service
curl -fsS --max-time 5 http://127.0.0.1:18765/leadlag.json | python3 -c 'import json,sys;s=json.load(sys.stdin);assert len(s["strategies"])==2 and all(a["source"]=="native_rust" for a in s["strategies"]);print("NATIVE_PAPER_HISTORY_VERIFIED",json.dumps([{k:a.get(k) for k in ("asset","entries","closed")} for a in s["strategies"]]))'
printf '%s\n' "$commit" > "$root/DEPLOYED_COMMIT"
echo "CHECKPOINT_ONLY_CUTOVER_VERIFIED; no existing archive or trade journal deleted; Demo service untouched"

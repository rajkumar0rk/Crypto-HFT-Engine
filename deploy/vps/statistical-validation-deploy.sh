#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2";source="$3"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ && "$source" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-statistical-gate-$run.tar.gz"
stage=$(mktemp -d "$HOME/.hft-statistical-gate-XXXXXX")
trap 'rm -rf "$stage";rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
collector=crypto-hft-engine-collector.service
demo=crypto-hft-engine-demo-execution.service
systemctl --user is-active --quiet "$collector"
systemctl --user is-active --quiet "$demo"
dp=$(systemctl --user show "$demo" -p MainPID --value)
test "$dp" -gt 0
mkdir "$stage/models"
if [[ "$source" != 0 ]];then
  python3 - "$root/research/grid-$source" "$stage/models" "$root/data" <<'PY'
import json,pathlib,sys,shutil
p,d,live=map(pathlib.Path,sys.argv[1:])
r=json.loads((p/"grid-report.json").read_text())
assert r["segments"]==180 and len(r["families"])==10 and sum(len(f["variants"]) for f in r["families"])==30
slugs=["cross-impact","order-flow","trade-flow","multi-depth","spread-reversion","sweep-reversal","vacuum-breakout","momentum-continuation","mean-reversion","volatility-breakout"]
for family,slug in zip(r["families"],slugs):
    if family["result"]!="qualified":continue
    f=family["untouched_final_holdout"];m=f["model"];n=m["normal"]
    assert f["holdout_passed"] and m["paper_eligible"] and m["selected_hold_ns"]>0
    assert m["train_samples"]>=200 and m["test_labels"]>=100
    assert n["trades"]>=20 and n["net"]>0 and n["stress"]>0 and n["unresolved"]==0 and n["max_dd"]<10
    assert any(v.get("selection_passed") and v["hold_seconds"]*1000000000==m["selected_hold_ns"] for v in family["variants"])
    name=slug+"-validated-model.json"
    assert json.loads((p/name).read_text())==m
    if (live/name).exists():
        assert json.loads((live/name).read_text())==m,"Existing frozen revision differs; no overwrite"
    shutil.copyfile(p/name,d/name)
    print("QUALIFIED_PAPER_REVISION",slug)
PY
  # If there are no qualified revisions, no second collector restart is needed.
  if ! compgen -G "$stage/models/*.json" >/dev/null;then echo "NO_QUALIFIED_VARIANTS; no forced activation";exit 0;fi
fi
backup="$root/backup-statistical-gate-$run"
mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/DEPLOYED_COMMIT" "$backup/"
# Graceful shutdown preserves all paper accounting; the Demo owner is never restarted.
systemctl --user stop "$collector"
test "$(systemctl --user show "$collector" -p Result --value)" = success
cp -a "$root/data/portfolio-checkpoint.json" "$root/public/status.json" "$backup/"
shopt -s nullglob
for model in "$stage/models/"*.json;do
  target="$root/data/$(basename "$model")"
  if [[ ! -e "$target" ]];then
    install -m 0600 "$model" "$target.new"
    sync -f "$target.new"
    mv "$target.new" "$target"
  fi
done
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine.new"
mv "$root/bin/crypto-hft-engine.new" "$root/bin/crypto-hft-engine"
systemctl --user reset-failed "$collector"
systemctl --user start "$collector"
ok=0
for i in $(seq 1 40);do
  sleep 2
  if python3 - "$root" "$backup" "$stage/models" <<'PY'
import json,pathlib,sys,time
r,b,m=map(pathlib.Path,sys.argv[1:])
s=json.loads((r/"public/status.json").read_text());old=json.loads((b/"status.json").read_text())
assert s["state"]=="running" and not s["raw_tick_recording"] and s["anchor_ns"]==old["anchor_ns"]
assert 0<=time.time()*1000-s["updated_ms"]<10000 and s["events"]>=old["events"]
assert s["retired_configurations"]==21 and len(s["strategies"])==10
assert all(x["entries"]>=next(y["entries"] for y in old["strategies"] if x["strategy"]==y["strategy"]) and x["closed"]>=next(y["closed"] for y in old["strategies"] if x["strategy"]==y["strategy"]) for x in s["strategies"])
assert all("model_installed" in x and "selected_hold_seconds" in x for x in s["strategies"])
cp=json.loads((r/"data/portfolio-checkpoint.json").read_text())["portfolio"]
lanes=[cp["candidate"],*cp["additional"]]
for x in s["strategies"]:
    if x["initial_paper_gate_passed"]:
        c=next(c for c in lanes if c.get("model") and c["model"]["kind"]==c["kind"] and {"CrossImpact":"cross-impact-ols-1s","OrderFlow":"aggregated-ofi-15s","TradeFlow":"signed-trade-flow-60s","MultiDepth":"multi-level-ofi-30s","Spread":"statistical-spread-60s","Sweep":"liquidity-sweep-reversal-60s","Vacuum":"liquidity-vacuum-30s","Momentum":"momentum-continuation-300s","Reversion":"mean-reversion-300s","Breakout":"volatility-breakout-300s"}[c["kind"]]==x["strategy"])
        n=c["model"]["normal"]
        assert n["trades"]>=20 and n["net"]>0 and n["stress"]>0 and n["unresolved"]==0
for model in m.glob("*.json"):
    expected=json.loads(model.read_text())
    c=next(c for c in lanes if c["kind"]==expected["kind"])
    assert c["model"]==expected,"Qualified revision not yet safely installed"
assert s["native_leadlag"]["paper_shadow"]["authoritative"] and not s["native_leadlag"]["paper_shadow"]["journal_failed"]
print("STRICT_PAPER_GATE_RUNTIME",json.dumps([{k:x.get(k) for k in ("strategy","state","entries","closed","initial_paper_gate_passed","selected_hold_seconds","net_micro")} for x in s["strategies"]]))
PY
  then ok=1;break;fi
done
test "$ok" = 1
printf '%s\n' "$commit" > "$root/DEPLOYED_COMMIT"
test "$(systemctl --user show "$demo" -p MainPID --value)" = "$dp"
echo "STRICT_PAPER_GATE_DEPLOYED; original models and accounting retained; Demo owner unchanged"

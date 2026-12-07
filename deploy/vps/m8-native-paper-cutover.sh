#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-native-observer-$run.tar.gz"
collector=crypto-hft-engine-collector.service
legacy=crypto-hft-engine-leadlag-paper.service
native="$root/data/native-paper"
[[ ! -e "$native" && ! -e "$root/m8-final" ]]
systemctl --user is-active --quiet "$collector"
systemctl --user is-active --quiet "$legacy"
[[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -ge 262144 ]]
[[ $(df -Pk "$root"|awk 'NR==2{print $4}') -ge 6291456 ]]
awk '{exit !($1<2)}' /proc/loadavg
stage=$(mktemp -d "$HOME/.hft-cutover-XXXXXX")
trap 'rm -rf "$stage";rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
backup="$root/backup-before-m8-cutover-$run";mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/bin/leadlag-dashboard-export.py" "$root/public/index.html" "$root/DEPLOYED_COMMIT" "$backup/"
cp -a "$root/public/status.json" "$backup/status.json"
# On error before activation restore the original services. After activation
# never restart the old writer against stale balances: retain native state.
rollback(){
  rc=$?
  trap - ERR
  if [[ -f "$native/active" ]];then
    echo "M8_POST_ACTIVATION_CHECK_FAILED: native ownership retained; do not restart legacy writer"
    exit "$rc"
  fi
  echo "M8_CUTOVER_ABORTED: restoring legacy paper service"
  systemctl --user stop "$collector" || true
  [[ ! -d "$native" ]] || mv "$native" "$backup/native-unactivated"
  [[ ! -d "$root/m8-final" ]] || mv "$root/m8-final" "$backup/final-archive-unactivated"
  install -m 0755 "$backup/crypto-hft-engine" "$root/bin/crypto-hft-engine"
  install -m 0700 "$backup/leadlag-dashboard-export.py" "$root/bin/leadlag-dashboard-export.py"
  install -m 0644 "$backup/index.html" "$root/public/index.html"
  cp "$backup/DEPLOYED_COMMIT" "$root/DEPLOYED_COMMIT"
  systemctl --user reset-failed "$collector" "$legacy" || true
  systemctl --user start "$collector" || true
  systemctl --user start "$legacy" || true
  exit "$rc"
}
trap rollback ERR
python3 "$stage/public_terms.py" "$root/data/leadlag-public-terms.json"
systemctl --user stop "$collector"
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine"
systemctl --user reset-failed "$collector"
systemctl --user start "$collector"
# Require both markets' fresh quotes, marks, rates and contract terms, not
# merely the presence of a funding frame. Keep the original writer alive.
ready=0
for i in $(seq 1 100);do
  sleep 3
  if python3 - "$root/public/status.json" "$backup/status.json" <<'PY'
import json,sys,time
s,b=[json.load(open(x)) for x in sys.argv[1:]]
assert s["session"]!=b["session"] and s["state"]=="running" and s["all_venues_fresh"] and s["anchor_ns"]==b["anchor_ns"] and s["events"]>=b["events"]
assert time.time()*1000-s["updated_ms"]<10000
n=s["native_leadlag"];p=n["paper_shadow"]
assert not p["authoritative"] and not n["orders_enabled"]
assert all(a["fresh"] for a in n["assets"])
assert all(a["mark_fresh"] and a["funding_fresh"] and a["terms_fresh"] for a in p["assets"])
PY
  then ready=1;break;fi
done
[[ "$ready" == 1 ]]
echo "M8_FUNDING_AND_SHARED_FEED_VERIFIED"
# Stop the legacy writer only for the final transactional backup.
systemctl --user stop "$legacy"
! systemctl --user is-active --quiet "$legacy"
python3 "$stage/migration_export.py" "$root" "$root/m8-final"
python3 - "$root/m8-final" <<'PY'
import json,sys,hashlib,pathlib
d=pathlib.Path(sys.argv[1]);m=json.loads((d/"manifest.json").read_text())
assert m["flat_cutover_eligible"] and all(x["flat"] for x in m["lanes"]),"legacy position open; safe rollback"
for x in m["lanes"]:
    a=x["asset"].lower()
    for f,key in [(a+".sqlite3","sqlite_sha256"),(a+".events.jsonl","history_sha256")]:
        assert hashlib.sha256((d/f).read_bytes()).hexdigest()==x[key]
PY
systemctl --user stop "$collector"
mkdir -m 700 "$native"
install -m 0600 "$root/m8-final/manifest.json" "$native/manifest.json"
systemctl --user start "$collector"
ready=0
for i in $(seq 1 100);do
  sleep 3
  if python3 - "$root/public/status.json" "$native/manifest.json" <<'PY'
import json,sys,time
s,m=[json.load(open(x)) for x in sys.argv[1:]]
assert s["state"]=="running" and time.time()*1000-s["updated_ms"]<10000
p=s["native_leadlag"]["paper_shadow"];assert p["mode"]=="native_paper_staged" and not p["authoritative"]
assert all(x["fresh"] for x in s["native_leadlag"]["assets"])
for a,b in zip(p["assets"],m["lanes"]):
    assert a["asset"]==b["asset"] and a["cash_micro"]==b["cash_micro"] and a["closed"]==b["closed"] and a["entries"]==b["entries"] and a["position"] is None
    assert a["mark_fresh"] and a["funding_fresh"] and a["terms_fresh"]
print("M8_MIGRATION_BALANCES_VERIFIED",json.dumps(p))
PY
  then ready=1;break;fi
done
[[ "$ready" == 1 ]]
install -m 0700 "$stage/dashboard_export.py" "$root/bin/leadlag-dashboard-export.py"
install -m 0644 "$stage/index.html" "$root/public/index.html"
# Ensure no auto-start of legacy after activation. No old files deleted.
systemctl --user disable "$legacy"
python3 - "$native" <<'PY'
import pathlib,sys,os
d=pathlib.Path(sys.argv[1])
with (d/"active").open("x") as f:f.write("paper-only\n");f.flush();os.fsync(f.fileno())
fd=os.open(d,os.O_DIRECTORY);os.fsync(fd);os.close(fd)
PY
ready=0
for i in $(seq 1 20);do
  sleep 3
  if python3 - "$root/public/status.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]));n=s["native_leadlag"];p=n["paper_shadow"]
assert time.time()*1000-s["updated_ms"]<10000 and p["authoritative"] and not p["journal_failed"] and not n["orders_enabled"]
PY
  then ready=1;break;fi
done
[[ "$ready" == 1 ]]
python3 "$root/bin/leadlag-dashboard-export.py" "$root" >/dev/null
curl -fsS --max-time 5 http://127.0.0.1:18765/leadlag.json | python3 -c 'import json,sys;s=json.load(sys.stdin);assert len(s["strategies"])==2 and all(a["source"]=="native_rust" and len(a["history"])==min(a["closed"],100) for a in s["strategies"]) and not s["actual_order_submission_enabled"];print("M8_DASHBOARD_VERIFIED",json.dumps([{k:a[k] for k in ("asset","cash","entries","closed","source")} for a in s["strategies"]]))'
! systemctl --user is-active --quiet "$legacy"
for u in collector worker dashboard;do systemctl --user is-active "crypto-hft-engine-$u.service";done
printf '%s\n' "$commit" >"$root/DEPLOYED_COMMIT"
trap - ERR
echo "M8_AUTHORITATIVE_PAPER_DEPLOYED: legacy writer disabled, original SQLite history preserved, no private API or exchange order writes"

#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-native-observer-$run.tar.gz"
unit=crypto-hft-engine-collector.service
systemctl --user is-active --quiet "$unit"
systemctl --user is-active --quiet crypto-hft-engine-leadlag-paper.service
[[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -ge 262144 ]]
[[ $(df -Pk "$root"|awk 'NR==2{print $4}') -ge 6291456 ]]
[[ $(du -sk "$root/data"|awk '{print $1}') -lt 6815744 ]]
awk '{exit !($1<2)}' /proc/loadavg
stage=$(mktemp -d "$HOME/.hft-native-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
"$stage/leadlag-bench" 1000000
/usr/bin/time -v "$stage/leadlag-runtime-bench" 1000000
paperpid=$(systemctl --user show crypto-hft-engine-leadlag-paper.service -p MainPID --value)
mkdir -p "$root/m8-staging"
python3 "$stage/migration_export.py" "$root" "$root/m8-staging/$run"
python3 "$stage/public_terms.py" "$root/data/leadlag-public-terms.json"
backup="$root/backup-before-native-observer-$run"
mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/public/index.html" "$root/DEPLOYED_COMMIT" "$backup/"
python3 - "$root/public/status.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]))
assert s["state"]=="running" and s["all_venues_fresh"] and time.time()*1000-s["updated_ms"]<10000
assert s["retired_configurations"]==21 and len(s["strategies"])==10
PY
# No checkpoint/schema changes. Rollback restores binaries only, never rewinds journals.
rollback(){
    echo "Native observer verification failed; restoring previous binary without resetting state"
    systemctl --user stop "$unit" || true
    install -m 0755 "$backup/crypto-hft-engine" "$root/bin/crypto-hft-engine"
    install -m 0644 "$backup/index.html" "$root/public/index.html"
    cp "$backup/DEPLOYED_COMMIT" "$root/DEPLOYED_COMMIT"
    systemctl --user reset-failed "$unit" || true
    systemctl --user start "$unit" || true
}
systemctl --user stop "$unit"
trap 'rollback; rm -rf "$stage"; rm -f "$package"' ERR
cp -a "$root/public/status.json" "$backup/status.json"
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine"
systemctl --user reset-failed "$unit" || true
systemctl --user start "$unit"
ok=0
for n in $(seq 1 45); do
    sleep 2
    if python3 - "$root/public/status.json" "$backup/status.json" <<'PY'
import json,sys,time
s,b=[json.load(open(x)) for x in sys.argv[1:]]
assert s["state"]=="running" and s["session"]!=b["session"] and s["anchor_ns"]==b["anchor_ns"] and s["events"]>=b["events"]
assert time.time()*1000-s["updated_ms"]<10000 and s["all_venues_fresh"]
assert len(s["strategies"])==len(b["strategies"])==10 and s["retired_configurations"]==21
assert all(any(x["strategy"]==y["strategy"] and x["entries"]>=y["entries"] and x["closed"]>=y["closed"] for x in s["strategies"]) for y in b["strategies"])
n=s["native_leadlag"]
assert n["mode"]=="read_only_native_observer" and not n["orders_enabled"]
e=n["execution_readiness"]
assert e["activation"]=="disabled" and e["live_execution_wired"] is False and e["authenticated_demo_verified"] is False
assert e["wallet_usd"]==100 and e["lots_per_asset"]==5 and e["leverage"]==10
assert [x["asset"] for x in n["assets"]]==["BTC","ETH"]
assert all(x["fresh"] and x["valid_pairs"]>0 and x["long_candidate"] is not None and x["short_candidate"] is not None for x in n["assets"])
assert n["paper_shadow"]["authoritative"] is False and n["paper_shadow"]["orders_enabled"] is False
assert all(x["updates"]>0 and x["terms_fresh"] for x in n["paper_shadow"]["assets"])
print("M8_SHADOW_VERIFIED",json.dumps(n["paper_shadow"]))
print("NATIVE_OBSERVER_VERIFIED",json.dumps(n))
PY
    then ok=1;break;fi
done
[[ "$ok" == 1 ]]
install -m 0644 "$stage/index.html" "$root/public/index.html.new"
mv "$root/public/index.html.new" "$root/public/index.html"
curl -fsS --max-time 5 http://127.0.0.1:18765/ > "$stage/dashboard-check.html"
grep -q 'nativerows' "$stage/dashboard-check.html"
grep -q 'executionreadiness' "$stage/dashboard-check.html"
curl -fsS --max-time 5 http://127.0.0.1:18765/leadlag.json | python3 -c 'import sys,json;assert len(json.load(sys.stdin)["strategies"])==2'
[[ "$paperpid" == "$(systemctl --user show crypto-hft-engine-leadlag-paper.service -p MainPID --value)" ]]
for u in collector worker dashboard leadlag-paper; do systemctl --user is-active "crypto-hft-engine-$u.service"; done
printf '%s\n' "$commit" >"$root/DEPLOYED_COMMIT"
trap - ERR
# Refresh only public contract terms. No new WebSocket, private API or order service.
install -m 0700 "$stage/public_terms.py" "$root/bin/leadlag-public-terms.py"
units="$HOME/.config/systemd/user"
mkdir -p "$units"
cat >"$units/crypto-hft-engine-leadlag-public-terms.service" <<EOF
[Unit]
Description=Refresh public BTC/ETH product terms for native paper shadow
[Service]
Type=oneshot
ExecStart=/usr/bin/python3 $root/bin/leadlag-public-terms.py $root/data/leadlag-public-terms.json
NoNewPrivileges=yes
UMask=0077
MemoryMax=48M
CPUQuota=10%
EOF
cat >"$units/crypto-hft-engine-leadlag-public-terms.timer" <<EOF
[Unit]
Description=Refresh native paper public terms
[Timer]
OnBootSec=30s
OnUnitActiveSec=120s
Unit=crypto-hft-engine-leadlag-public-terms.service
[Install]
WantedBy=timers.target
EOF
systemctl --user daemon-reload
systemctl --user enable --now crypto-hft-engine-leadlag-public-terms.timer
echo "M8_SHADOW_DEPLOYED: full legacy snapshot archived; Python ledger remains authoritative; no order writes"

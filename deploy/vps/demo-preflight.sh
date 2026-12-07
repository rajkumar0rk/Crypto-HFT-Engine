#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-demo-preflight-$run.tar.gz"
[[ -d "$root/bin" ]]
stage=$(mktemp -d "$HOME/.hft-demo-preflight-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
# Help is credential-free and cannot submit any request.
"$stage/demo-preflight" --help
install -m 0700 "$stage/demo-preflight" "$root/bin/demo-preflight.new"
mv "$root/bin/demo-preflight.new" "$root/bin/demo-preflight"
printf '%s\n' "$commit" > "$root/DEMO_PREFLIGHT_COMMIT"
echo "DEMO_PREFLIGHT_BINARY_INSTALLED: no authenticated requests"
# Only a default-feature, credential-free public feed process is installed.
"$stage/demo-market-monitor" --help
systemctl --user is-active --quiet crypto-hft-engine-collector.service
[[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -ge 131072 ]]
# Upgrade the native collector only, preserving the M8 journal and archive.
# Never re-run migration or start the legacy writer.
collector=crypto-hft-engine-collector.service
legacy=crypto-hft-engine-leadlag-paper.service
[[ -f "$root/data/native-paper/active" && -f "$root/m8-final/manifest.json" ]]
! systemctl --user is-active --quiet "$legacy"
[[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -ge 262144 ]]
[[ $(df -Pk "$root"|awk 'NR==2{print $4}') -ge 6291456 ]]
awk '{exit !($1<2)}' /proc/loadavg
backup="$root/backup-before-m9-handoff-$run";mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/DEPLOYED_COMMIT" "$root/public/status.json" "$backup/"
rollback(){
  rc=$?;trap - ERR
  echo "M9_COLLECTOR_UPGRADE_FAILED: restoring native M8 binary, preserving journal"
  systemctl --user stop "$collector" || true
  install -m 0755 "$backup/crypto-hft-engine" "$root/bin/crypto-hft-engine"
  cp "$backup/DEPLOYED_COMMIT" "$root/DEPLOYED_COMMIT"
  systemctl --user start "$collector" || true
  exit "$rc"
}
trap rollback ERR
systemctl --user stop "$collector"
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine"
systemctl --user start "$collector"
ready=0
for i in $(seq 1 90);do
  if python3 - "$root/public/status.json" "$backup/status.json" <<'PY'
import json,sys,time
s,b=[json.load(open(x)) for x in sys.argv[1:]]
assert s["state"]=="running" and s["session"]!=b["session"] and s["anchor_ns"]==b["anchor_ns"] and s["events"]>=b["events"]
assert 0<=time.time()*1000-s["updated_ms"]<5000
n=s["native_leadlag"];p=n["paper_shadow"]
assert p["authoritative"] and not p["journal_failed"] and not n["orders_enabled"]
assert all(x["fresh"] and x.get("shared_quote_pair") for x in n["assets"])
old=b["native_leadlag"]["paper_shadow"]["assets"]
assert all(x["entries"]>=y["entries"] and x["closed"]>=y["closed"] for x,y in zip(p["assets"],old))
print("M9_NATIVE_HANDOFF_COLLECTOR_VERIFIED")
PY
  then ready=1;break;fi
  sleep 2
done
[[ "$ready" == 1 ]]
printf '%s\n' "$commit" >"$root/DEPLOYED_COMMIT"
trap - ERR
unit=crypto-hft-engine-demo-market-monitor.service
systemctl --user stop "$unit" || true
install -m 0700 "$stage/demo-market-monitor" "$root/bin/demo-market-monitor"
mkdir -p "$HOME/.config/systemd/user"
cat >"$HOME/.config/systemd/user/$unit" <<EOF
[Unit]
Description=Read-only Delta Demo public market monitor (no order transport)
[Service]
Type=simple
ExecStart=$root/bin/demo-market-monitor $root/data/demo-public-market.json $root/public/status.json
Restart=on-failure
RestartSec=30
NoNewPrivileges=yes
UMask=0077
Nice=10
CPUQuota=10%
MemoryMax=64M
[Install]
WantedBy=default.target
EOF
systemctl --user daemon-reload
systemctl --user enable --now "$unit"
ok=0
for i in $(seq 1 60);do
  if python3 - "$root/data/demo-public-market.json" <<'PY'
import json,sys,time
v=json.load(open(sys.argv[1]))
assert v["mode"]=="demo_public_read_only" and not v["orders_enabled"] and v["orders_submitted"]==0
assert time.time_ns()-v["updated_ns"]<5_000_000_000
assert v["connected"] and all(x["quote_updates"]>0 and x["mark_updates"]>0 for x in v["assets"])
h=v["handoff"];assert not h["orders_enabled"] and all(x["both_fresh"] for x in h["assets"])
print("M9_SHARED_HANDOFF_VERIFIED",json.dumps(h))
print("M9_DEMO_PUBLIC_FEED_VERIFIED",json.dumps([{k:x[k] for k in ("asset","quote_updates","mark_updates","fresh")} for x in v["assets"]]))
PY
  then ok=1;break;fi
  sleep 2
done
[[ "$ok" == 1 ]]
systemctl --user is-active "$unit" crypto-hft-engine-collector.service
echo "M9_PUBLIC_MONITOR_DEPLOYED: no authentication, no order writes, native paper journal preserved"

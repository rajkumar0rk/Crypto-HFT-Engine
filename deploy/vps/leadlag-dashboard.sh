#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
run="$1"
[[ "$run" =~ ^[0-9]+$ && "$(hostname -s)" == delta-demo-trading ]]
root="$HOME/.local/share/crypto-hft-engine"
# Paper observer is hosted in the collector process; there is no separate leadlag-paper unit.
systemctl --user is-active --quiet crypto-hft-engine-collector.service
systemctl --user is-active --quiet crypto-hft-engine-dashboard.service
package="$HOME/.hft-dashboard-$run.tar.gz"
stage=$(mktemp -d)
trap 'rm -rf "$stage";rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
install -m 0700 "$stage/leadlag/dashboard_export.py" "$root/bin/leadlag-dashboard-export.py"
python3 "$root/bin/leadlag-dashboard-export.py" "$root"
mkdir -p "$root/dashboard-backups"
cp "$root/public/index.html" "$root/dashboard-backups/index.before-leadlag-$run.html"
install -m 0644 "$stage/deploy/vps/index.html" "$root/public/index.html.tmp"
mv "$root/public/index.html.tmp" "$root/public/index.html"
if [[ -f "$root/public/live-btc.html" ]]; then cp "$root/public/live-btc.html" "$root/dashboard-backups/live-btc.before-$run.html"; fi
install -m 0644 "$stage/dashboard/live-btc.html" "$root/public/live-btc.html.tmp"
mv "$root/public/live-btc.html.tmp" "$root/public/live-btc.html"
units="$HOME/.config/systemd/user"
cat >"$units/crypto-hft-engine-leadlag-dashboard.service" <<EOF
[Unit]
Description=Read-only Lead-Lag dashboard status
[Service]
Type=oneshot
ExecStart=/usr/bin/python3 $root/bin/leadlag-dashboard-export.py $root
Nice=15
CPUQuota=10%
MemoryMax=48M
NoNewPrivileges=yes
UMask=0077
EOF
cat >"$units/crypto-hft-engine-leadlag-dashboard.timer" <<EOF
[Unit]
Description=Refresh Lead-Lag status
[Timer]
OnBootSec=3s
OnUnitActiveSec=5s
AccuracySec=1s
[Install]
WantedBy=timers.target
EOF
systemctl --user daemon-reload
systemctl --user enable --now crypto-hft-engine-leadlag-dashboard.timer
for n in $(seq 1 12); do
  if python3 - <<'PY'
import json,urllib.request,time
with urllib.request.urlopen("http://127.0.0.1:18765/leadlag.json",timeout=2) as f:s=json.load(f)
assert time.time()-s["updated_ms"]/1000<20
assert len(s["strategies"])==2 and all(x["paper_state"]!="unavailable" for x in s["strategies"])
assert all(x.get("exchange_orders_submitted")==0 and x.get("actual_exchange_fills") is False for x in s["strategies"])
with urllib.request.urlopen("http://127.0.0.1:18765/leadlag.json?history=1&asset=BTC&page=1&size=10",timeout=2) as f:h=json.load(f)
assert h.get("asset")=="BTC" and h.get("page")==1 and isinstance(h.get("trades"),list) and isinstance(h.get("total"),int)
with urllib.request.urlopen("http://127.0.0.1:18765/",timeout=2) as f:assert b'id="tradehistory"' in f.read()
with urllib.request.urlopen("http://127.0.0.1:18765/live-btc.html",timeout=2) as f:assert b"Correlated execution trace" in f.read()
print("LEADLAG_DASHBOARD_VERIFIED",json.dumps(s),"LIVE_TRACE_PAGE_VERIFIED")
PY
  then break;fi
  if [[ "$n" == 12 ]];then exit 4;fi
  sleep 2
done
for u in collector dashboard; do systemctl --user is-active "crypto-hft-engine-$u.service";done
worker_state="$(systemctl --user is-active crypto-hft-engine-worker.service 2>/dev/null || true)"
echo "ARCHIVE_WORKER_EXISTING_STATE=${worker_state:-unknown}"
systemctl --user is-active crypto-hft-engine-leadlag-dashboard.timer

#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
[[ -d "$root/data" && -f "$root/public/status.json" ]]
[[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -ge 262144 ]]
[[ $(df -Pk "$root" | awk 'NR==2{print $4}') -ge 6291456 ]]
load=$(cut -d' ' -f1 /proc/loadavg)
awk -v x="$load" 'BEGIN{exit !(x<2)}'
python3 -c 'import sys;assert sys.version_info[:2]==(3,12)'
systemctl --user is-active crypto-hft-engine-collector.service
unit=crypto-hft-engine-leadlag-paper.service
release="$root/leadlag-releases/$commit"
mkdir -p "$release" "$root/leadlag-state" "$HOME/.config/systemd/user"
package="$HOME/.hft-leadlag-$run.tar.gz"
trap 'rm -f "$package"' EXIT
tar -xzf "$package" -C "$release"
PYTHONPATH="$release/deps:$release/upstream" python3 -m unittest discover -s "$release" -p 'test_*.py'
PYTHONPATH="$release/deps:$release/upstream" python3 -c 'import lead_lag_service,eth_lead_lag_service'
unitpath="$HOME/.config/systemd/user/$unit"
if [[ -f "$unitpath" ]]; then
  grep -Fq 'TRADING_ENABLED=false' "$unitpath"
  cp "$unitpath" "$release/previous-unit.txt"
fi
cat >"$unitpath.tmp" <<EOF
[Unit]
Description=BTC and ETH Lead-Lag B isolated paper and shadow intents
[Service]
Type=simple
WorkingDirectory=$release
Environment=PYTHONPATH=$release/deps:$release/upstream
Environment=HFT_LEADLAG_STATE=$root/leadlag-state
Environment=TRADING_ENABLED=false
ExecStart=/usr/bin/python3 $release/run.py
Restart=on-failure
RestartSec=10
Nice=5
CPUQuota=30%
MemoryMax=128M
NoNewPrivileges=yes
UMask=0077
[Install]
WantedBy=default.target
EOF
mv "$unitpath.tmp" "$unitpath"
systemctl --user daemon-reload
systemctl --user enable "$unit"
systemctl --user restart "$unit"
for n in $(seq 1 60); do
  sleep 2
  if python3 - <<'PY'
import json,urllib.request,time
for port,asset in [(18774,"BTC"),(18775,"ETH")]:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health",timeout=2) as f:r=json.load(f)
    assert r["paper_only"] is True and r["trading_enabled"] is False
    assert [x["id"] for x in r["lanes"]]==[asset+"-LEAD-LAG-L1"]
    assert r["connected"]["binance_book"] and r["connected"]["delta"]
    assert r["latest_live"] is not None and r["loop_age_s"]<2
    print("LEADLAG_PAPER_VERIFIED",json.dumps({k:r.get(k) for k in ["service","config","entry_spread","exit_spread","connected","latest_live","lanes","market","errors","funding_stream"]}))
PY
  then break;fi
  if [[ "$n" == 60 ]]; then journalctl --user -u "$unit" -n 20 --no-pager;echo "Paper service verification failed";exit 4;fi
done
for u in collector worker dashboard leadlag-paper; do systemctl --user is-active "crypto-hft-engine-$u.service";done
systemctl --user show "$unit" -p MemoryCurrent -p CPUUsageNSec -p NRestarts
echo "PAPER_ONLY: no credentials, no exchange orders, existing HFT collector untouched"

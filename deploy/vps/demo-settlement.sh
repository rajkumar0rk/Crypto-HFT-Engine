#!/usr/bin/env bash
set -euo pipefail
umask 077
test "$(hostname -s)" = delta-demo-trading
root="$HOME/.local/share/crypto-hft-engine"
test -f "$root/bin/demo-settlement.py.new"
install -m 0700 "$root/bin/demo-settlement.py.new" "$root/bin/demo-settlement.py"
rm "$root/bin/demo-settlement.py.new"
mkdir -p "$HOME/.config/systemd/user"
cat > "$HOME/.config/systemd/user/crypto-hft-engine-demo-settlement.service" <<EOF
[Unit]
Description=Delta Demo wallet settlement audit (GET only)
[Service]
Type=oneshot
EnvironmentFile=%h/.config/crypto-hft-engine/demo.env
UnsetEnvironment=HFT_DEMO_WRITE HFT_TESTNET_WRITE
ExecStart=/usr/bin/python3 $root/bin/demo-settlement.py $root
TimeoutStartSec=60
UMask=0077
NoNewPrivileges=yes
Nice=15
CPUQuota=10%
MemoryMax=64M
EOF
cat > "$HOME/.config/systemd/user/crypto-hft-engine-demo-settlement.timer" <<'EOF'
[Unit]
Description=Refresh verified Demo posted wallet P&L
[Timer]
OnBootSec=15s
OnUnitInactiveSec=60s
AccuracySec=5s
[Install]
WantedBy=timers.target
EOF
systemctl --user daemon-reload
systemctl --user enable --now crypto-hft-engine-demo-settlement.timer
systemctl --user start crypto-hft-engine-demo-settlement.service
python3 - "$root/data/demo-settlement.json" <<'PY'
import json,sys
v=json.load(open(sys.argv[1]))
assert v["mode"]=="demo_wallet_posted_settlement"
print("DEMO_SETTLEMENT_DEPLOYED",json.dumps(v["assets"]))
PY

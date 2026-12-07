#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-account-monitor-$run.tar.gz"
[[ -d "$root/bin" && -f "$root/data/native-paper/active" ]]
systemctl --user is-active --quiet crypto-hft-engine-collector.service
systemctl --user is-active --quiet crypto-hft-engine-demo-market-monitor.service
stage=$(mktemp -d "$HOME/.hft-account-monitor-XXXXXX")
trap 'rm -rf "$stage";rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
"$stage/demo-account-monitor" --help
"$stage/demo-preflight" --help
install -m 0700 "$stage/demo-preflight" "$root/bin/demo-preflight.new"
mv "$root/bin/demo-preflight.new" "$root/bin/demo-preflight"
printf '%s\n' "$commit" > "$root/DEMO_PREFLIGHT_COMMIT"
install -m 0700 "$stage/demo-account-monitor" "$root/bin/demo-account-monitor.new"
mv "$root/bin/demo-account-monitor.new" "$root/bin/demo-account-monitor"
mkdir -p "$HOME/.config/systemd/user"
# Install the unit disabled. The account owner starts it locally; no CI
# step reads, copies or loads the local Demo credential file.
unit=crypto-hft-engine-demo-account-monitor.service
cat >"$HOME/.config/systemd/user/$unit" <<EOF
[Unit]
Description=Authenticated Delta Demo verification only
After=crypto-hft-engine-demo-market-monitor.service
[Service]
Type=simple
EnvironmentFile=%h/.config/crypto-hft-engine/demo.env
UnsetEnvironment=HFT_DEMO_WRITE HFT_TESTNET_WRITE
ExecStart=$root/bin/demo-account-monitor $root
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
printf '%s\n' "$commit" > "$root/DEMO_ACCOUNT_MONITOR_COMMIT"
echo "M9_PROFILE_VERIFICATION_INSTALLED: local restart required; no account reads or order writes by CI"

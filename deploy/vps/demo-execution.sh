#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-demo-execution-$run.tar.gz"
unit=crypto-hft-engine-demo-execution.service
[[ -d "$root/bin" && -d "$root/data" ]]
systemctl --user is-active --quiet crypto-hft-engine-collector.service
systemctl --user is-active --quiet crypto-hft-engine-demo-market-monitor.service
stage=$(mktemp -d "$HOME/.hft-demo-execution-XXXXXX")
trap 'rm -rf "$stage";rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
"$stage/demo-execution" --help
"$stage/demo-market-monitor" --help
install -m 0700 "$stage/demo-market-monitor" "$root/bin/demo-market-monitor.new"
mv "$root/bin/demo-market-monitor.new" "$root/bin/demo-market-monitor"
install -m 0700 "$stage/demo-execution" "$root/bin/demo-execution.new"
mv "$root/bin/demo-execution.new" "$root/bin/demo-execution"
mkdir -p "$HOME/.config/systemd/user"
# Existing service keeps its old process and settings. No restart or arm in CI.
if [[ -f "$HOME/.config/systemd/user/$unit" ]]; then
  printf '%s\n' "$commit" > "$root/DEMO_EXECUTION_COMMIT"
  echo "M9_DEMO_EXECUTION_UPGRADE_INSTALLED: local restart required; no orders submitted by CI"
  exit 0
fi
! systemctl --user is-active --quiet "$unit"
! systemctl --user is-enabled --quiet "$unit"
if [[ ! -e "$root/data/demo-execution-journal" ]]; then
  mkdir -m 0700 "$root/data/demo-execution-journal"
fi
[[ -d "$root/data/demo-execution-journal" && ! -L "$root/data/demo-execution-journal" ]]
cat >"$HOME/.config/systemd/user/$unit" <<EOF
[Unit]
Description=Delta India Demo execution only (explicit local start)
After=crypto-hft-engine-demo-market-monitor.service
[Service]
Type=simple
EnvironmentFile=%h/.config/crypto-hft-engine/demo.env
Environment=HFT_DEMO_WRITE=YES
UnsetEnvironment=HFT_TESTNET_WRITE
ExecStart=$root/bin/demo-execution $root
Restart=no
NoNewPrivileges=yes
UMask=0077
Nice=10
CPUQuota=15%
MemoryMax=96M
[Install]
WantedBy=default.target
EOF
systemctl --user daemon-reload
printf '%s\n' "$commit" > "$root/DEMO_EXECUTION_COMMIT"
echo "M9_DEMO_EXECUTION_INSTALLED_DISABLED: local start required; no orders submitted by CI"

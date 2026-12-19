#!/usr/bin/env bash
set -euo pipefail
umask 077
root="$HOME/.local/share/crypto-hft-engine"
unit=crypto-hft-engine-live-ioc-shadow.service
test "$(hostname -s)" = delta-demo-trading
test -x "$root/bin/crypto-hft-engine"
test -d "$root/data/live-btc/orders"
install -d -m 0700 "$root/bin" "$root/data/live-ioc-shadow" "$root/data/live-ioc-shadow/raw" "$HOME/.config/systemd/user" "$root/venv"
python3 -m venv "$root/venv"
install -m 0700 "$root/bin/live-ioc-shadow.py.new" "$root/bin/live-ioc-shadow.py"
rm -f "$root/bin/live-ioc-shadow.py.new"
install -m 0600 "$root/crypto-hft-engine-live-ioc-shadow.service.new" "$HOME/.config/systemd/user/$unit"
rm -f "$root/crypto-hft-engine-live-ioc-shadow.service.new"
systemctl --user daemon-reload
systemctl --user enable --now "$unit"
systemctl --user is-active --quiet "$unit"
pid="$(systemctl --user show "$unit" -p MainPID --value)"
test "$pid" -gt 0
echo "LIVE_IOC_SHADOW_SERVICE_ACTIVE pid=$pid"

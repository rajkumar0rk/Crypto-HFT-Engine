#!/usr/bin/env bash
set -euo pipefail
umask 077
root="$HOME/.local/share/crypto-hft-engine"
unit=crypto-hft-engine-live-ioc-shadow.service
test "$(hostname -s)" = delta-demo-trading
test -x "$root/bin/crypto-hft-engine"
test -d "$root/data/live-btc/orders"
install -d -m 0700 "$root/bin" "$root/data/live-ioc-shadow" "$root/data/live-ioc-shadow/raw" "$HOME/.config/systemd/user"
install -m 0700 "$root/bin/live-ioc-shadow.py.new" "$root/bin/live-ioc-shadow.py"
rm -f "$root/bin/live-ioc-shadow.py.new"
python3 -m py_compile "$root/bin/live-ioc-shadow.py"
install -m 0600 "$root/crypto-hft-engine-live-ioc-shadow.service.new" "$HOME/.config/systemd/user/$unit"
rm -f "$root/crypto-hft-engine-live-ioc-shadow.service.new"
systemctl --user daemon-reload
# Clear any failed/restarting instance from an earlier deployment attempt.
systemctl --user stop "$unit" 2>/dev/null || true
systemctl --user reset-failed "$unit" 2>/dev/null || true
systemctl --user enable "$unit"

diagnostics() {
  echo "LIVE_IOC_SHADOW_STARTUP_DIAGNOSTICS_BEGIN"
  systemctl --user show "$unit" \
    -p LoadState -p ActiveState -p SubState -p Result \
    -p ExecMainCode -p ExecMainStatus -p FragmentPath || true
  systemctl --user status "$unit" --no-pager -l || true
  journalctl --user -u "$unit" -n 100 --no-pager || true
  echo "LIVE_IOC_SHADOW_STARTUP_DIAGNOSTICS_END"
}

if ! systemctl --user start "$unit"; then
  diagnostics
  exit 1
fi
if ! systemctl --user is-active --quiet "$unit"; then
  diagnostics
  exit 1
fi
pid="$(systemctl --user show "$unit" -p MainPID --value)"
if [[ ! "$pid" =~ ^[1-9][0-9]*$ ]]; then
  diagnostics
  exit 1
fi
echo "LIVE_IOC_SHADOW_SERVICE_ACTIVE pid=$pid"

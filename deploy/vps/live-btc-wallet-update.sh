#!/usr/bin/env bash
# Read-only commissioning upgrade; never enable production orders.
set -euo pipefail
umask 077
run="$1";commit="$2"
[[ "$run" =~ ^[0-9]+$ && "$commit" =~ ^[a-f0-9]{40}$ ]]
test "$(hostname -s)" = delta-demo-trading
root="$HOME/.local/share/crypto-hft-engine"
unit=crypto-hft-engine-live-btc-execution.service
# The production-candidate lifecycle owns this binary after cutover.
if test -e "$root/LIVE_BTC_CANDIDATE_COMMIT" || test -e "$HOME/.config/systemd/user/$unit.d/99-read-only-commissioning.conf"; then
  rm -f "$HOME/.hft-live-wallet-$run.tar.gz"
  echo LEGACY_UPDATE_REFUSED_CANDIDATE_OWNS_SERVICE >&2
  exit 1
fi
test ! -d "$root/data/live-btc/orders"
systemctl --user is-active --quiet "$unit"
python3 - "$root/public/live-btc.json" <<'PY'
import json,sys
s=json.load(open(sys.argv[1]));assert s["mode"]=="live_btc_preflight" and s["orders_enabled"] is False
PY
demo_pid=$(systemctl --user show crypto-hft-engine-demo-execution.service -p MainPID --value)
collector_pid=$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)
test "$demo_pid" -gt 0 && test "$collector_pid" -gt 0
stage=$(mktemp -d "$HOME/.hft-live-wallet-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$HOME/.hft-live-wallet-$run.tar.gz"' EXIT
tar -xzf "$HOME/.hft-live-wallet-$run.tar.gz" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
mkdir -m 700 "$stage/check" "$stage/check/data" "$stage/check/public"
if HFT_LIVE_WRITE=YES "$stage/live-btc-execution" "$stage/check"; then exit 1; fi
python3 - "$stage/check/public/live-btc.json" <<'PY'
import json,sys
s=json.load(open(sys.argv[1]));assert s["state"]=="write_arm_rejected" and s["orders_enabled"] is False
PY
backup="$root/backup-before-live-wallet-$run"
mkdir "$backup"
cp -a "$root/bin/live-btc-execution" "$backup/"
rollback(){
  systemctl --user stop "$unit" || true
  install -m 0755 "$backup/live-btc-execution" "$root/bin/live-btc-execution.rollback"
  mv "$root/bin/live-btc-execution.rollback" "$root/bin/live-btc-execution"
  systemctl --user start "$unit"
}
systemctl --user stop "$unit"
if ! { install -m 0755 "$stage/live-btc-execution" "$root/bin/live-btc-execution.new" &&
  mv "$root/bin/live-btc-execution.new" "$root/bin/live-btc-execution" &&
  systemctl --user start "$unit"; }; then rollback; exit 1; fi
verified=0
for n in $(seq 1 30); do
  sleep 2
  if python3 - "$root/public/live-btc.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]))
assert s["mode"]=="live_btc_preflight" and s["orders_enabled"] is False and s["actual_entries"] is None
assert s["capital_micro"]==s["minimum_available_micro"]==10000000 and s["lots"]==1 and s["leverage"]==10
assert s["account_preflight_verified"] is True and s["available_micro"]>=10000000
assert s["signal_fresh"] is True and 0<=time.time()*1000-s["updated_ms"]<10000
print("LIVE_MINIMUM_WALLET_VERIFIED",json.dumps({k:s[k] for k in ["state","capital_micro","minimum_available_micro","available_micro","account_preflight_verified","orders_enabled","signal_fresh","lots","leverage"]}))
PY
  then verified=1;break;fi
done
if test "$verified" != 1; then rollback; exit 1; fi
test "$demo_pid" = "$(systemctl --user show crypto-hft-engine-demo-execution.service -p MainPID --value)"
test "$collector_pid" = "$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)"
systemctl --user is-active --quiet "$unit"
printf '%s\n' "$commit" > "$root/LIVE_BTC_COMMISSION_COMMIT"
echo LIVE_WALLET_UPDATE_DEPLOYED

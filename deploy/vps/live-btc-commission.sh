#!/usr/bin/env bash
# Install only the read-only commissioning build. No credentials are copied,
# no real orders are enabled, and the existing Demo unit is never restarted.
set -euo pipefail
umask 077
run="$1"; commit="$2"
[[ "$run" =~ ^[0-9]+$ && "$commit" =~ ^[a-f0-9]{40}$ ]]
test "$(hostname -s)" = delta-demo-trading
root="$HOME/.local/share/crypto-hft-engine"
unit=crypto-hft-engine-live-btc-execution.service
test "$(cat "$root/DEPLOYED_COMMIT")" = "$commit"
test ! -d "$root/data/live-btc/orders" # never overwrite a production owner
systemctl --user is-active --quiet crypto-hft-engine-collector.service
systemctl --user is-active --quiet crypto-hft-engine-demo-execution.service
stage=$(mktemp -d "$HOME/.hft-live-btc-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$HOME/.hft-live-btc-$run.tar.gz"' EXIT
tar -xzf "$HOME/.hft-live-btc-$run.tar.gz" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
# Smoke the exact install artifact with no credentials; it must reject arming.
mkdir -m 700 "$stage/check" "$stage/check/data" "$stage/check/public"
if HFT_LIVE_WRITE=YES "$stage/live-btc-execution" "$stage/check"; then exit 1; fi
python3 - "$stage/check/public/live-btc.json" <<'PY'
import json,sys
s=json.load(open(sys.argv[1]))
assert s["state"]=="write_arm_rejected" and s["orders_enabled"] is False
PY
backup="$root/backup-before-live-commission-$run"
mkdir "$backup"
for f in "$root/bin/live-btc-execution" "$root/public/live-btc.html" "$root/public/index.html" "$HOME/.config/systemd/user/$unit"; do
  if test -f "$f"; then cp -a "$f" "$backup/"; fi
done
if systemctl --user is-active --quiet "$unit"; then
  python3 - "$root/public/live-btc.json" <<'PY'
import json,sys
s=json.load(open(sys.argv[1]));assert s["mode"]=="live_btc_preflight" and s["orders_enabled"] is False
PY
  systemctl --user stop "$unit"
fi
mkdir -p "$HOME/.config/systemd/user" "$root/data/live-btc"
chmod 700 "$root/data/live-btc"
install -m 0755 "$stage/live-btc-execution" "$root/bin/live-btc-execution.new"
mv "$root/bin/live-btc-execution.new" "$root/bin/live-btc-execution"
install -m 0644 "$stage/live-btc.html" "$root/public/live-btc.html"
install -m 0644 "$stage/live-btc-execution.service" "$HOME/.config/systemd/user/$unit"
python3 - "$root/public/index.html" <<'PY'
import pathlib,sys
p=pathlib.Path(sys.argv[1])
s=p.read_text()
link='<p id="hft-btc-live-link"><a href="live-btc.html">BTC Live · commissioning</a></p>'
if 'id="hft-btc-live-link"' not in s:
    if '</body>' in s:s=s.replace('</body>',link+'</body>',1)
    elif '</html>' in s:s=s.replace('</html>',link+'</html>',1)
    else:s+=link
    tmp=p.with_suffix('.html.new');tmp.write_text(s);tmp.chmod(p.stat().st_mode & 0o777);tmp.replace(p)
PY
systemctl --user daemon-reload
systemctl --user enable --now "$unit"
verified=0
for n in $(seq 1 30); do
  sleep 2
  if python3 - "$root/public/live-btc.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]))
assert s["mode"]=="live_btc_preflight" and s["asset"]=="BTC"
assert s["orders_enabled"] is False and s["actual_entries"] is None
assert s["lots"]==1 and s["leverage"]==10 and s["capital_micro"]==10000000
assert s["signal_fresh"] is True and 0<=time.time()*1000-s["updated_ms"]<40000
print("LIVE_BTC_COMMISSIONING_VERIFIED",json.dumps({k:s[k] for k in ["state","asset","lots","leverage","capital_micro","account_preflight_verified","signal_fresh","orders_enabled"]}))
PY
  then verified=1;break;fi
done
test "$verified" = 1
systemctl --user is-active --quiet "$unit"
systemctl --user is-active --quiet crypto-hft-engine-demo-execution.service
curl -fsS --max-time 5 http://127.0.0.1:18765/live-btc.html | grep -q 'BTC Lead-Lag B'
curl -fsS --max-time 5 http://127.0.0.1:18765/live-btc.json | python3 -c 'import json,sys;s=json.load(sys.stdin);assert s["orders_enabled"] is False and s["asset"]=="BTC"'
printf '%s\n' "$commit" > "$root/LIVE_BTC_COMMISSION_COMMIT"
echo "LIVE_BTC_DASHBOARD_VERIFIED; Demo service untouched; real orders disabled"

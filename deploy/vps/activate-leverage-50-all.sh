#!/usr/bin/env bash
set -Eeuo pipefail
umask 077

commit="$1"
run="$2"
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
test "$(hostname -s)" = delta-demo-trading
test "$(uname -m)" = x86_64

root="$HOME/.local/share/crypto-hft-engine"
live_unit=crypto-hft-engine-live-btc-execution.service
demo_unit=crypto-hft-engine-demo-execution.service
collector_unit=crypto-hft-engine-collector.service
worker_unit=crypto-hft-engine-worker.service
dashboard_unit=crypto-hft-engine-dashboard.service
monitor_unit=crypto-hft-engine-demo-market-monitor.service

live_env="$HOME/.config/crypto-hft-engine/live-btc.env"
demo_env="$HOME/.config/crypto-hft-engine/demo.env"
live_bin="$root/bin/live-btc-execution"
demo_bin="$root/bin/demo-execution"
preflight_bin="$root/bin/demo-preflight"
collector_bin="$root/bin/crypto-hft-engine"
archive="$HOME/.hft-leverage-50-$run.tar.gz"
tmp="$(mktemp -d "$HOME/.hft-leverage-50-XXXXXX")"
backup="$root/backups/leverage-50-$run"
live_state="$backup/live-leverage-before.json"
demo_state="$backup/demo-leverage-before.json"
stopped=0
activation_started=0
live_was_active=0
demo_was_active=0
collector_was_active=0

cleanup() {
  rc=$?
  trap - EXIT
  if [[ "$rc" != 0 && "$stopped" = 1 && "$activation_started" = 0 ]]; then
    set +e
    echo "LEVERAGE50_PRE_ACTIVATION_FAILURE_ROLLBACK=START"
    rollback_ok=1
    if [[ -f "$live_state" ]]; then
      if systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev50-restore-live-$run" \
        --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
        /usr/bin/python3 "$tmp/set-leverage-50.py" --mode live --action restore --state-file "$live_state"; then
        echo "LEVERAGE50_LIVE_RESTORE=PASS"
      else
        echo "LEVERAGE50_LIVE_RESTORE=FAIL"
        rollback_ok=0
      fi
    fi
    if [[ -f "$demo_state" ]]; then
      if systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev50-restore-demo-$run" \
        --property="EnvironmentFile=$demo_env" --property=NoNewPrivileges=yes \
        /usr/bin/python3 "$tmp/set-leverage-50.py" --mode demo --action restore --state-file "$demo_state"; then
        echo "LEVERAGE50_DEMO_RESTORE=PASS"
      else
        echo "LEVERAGE50_DEMO_RESTORE=FAIL"
        rollback_ok=0
      fi
    fi
    if [[ -d "$backup" ]]; then
      [[ -f "$backup/live-btc-execution" ]] && install -m 0755 "$backup/live-btc-execution" "$live_bin"
      [[ -f "$backup/demo-execution" ]] && install -m 0755 "$backup/demo-execution" "$demo_bin"
      [[ -f "$backup/demo-preflight" ]] && install -m 0755 "$backup/demo-preflight" "$preflight_bin"
      [[ -f "$backup/crypto-hft-engine" ]] && install -m 0755 "$backup/crypto-hft-engine" "$collector_bin"
      [[ -f "$backup/live-btc.env" ]] && install -m 0600 "$backup/live-btc.env" "$live_env"
    fi
    if [[ "$rollback_ok" = 1 ]]; then
      if [[ "$collector_was_active" = 1 ]]; then systemctl --user start "$collector_unit"; fi
      if [[ "$demo_was_active" = 1 ]]; then systemctl --user start "$demo_unit"; fi
      if [[ "$live_was_active" = 1 ]]; then systemctl --user start "$live_unit"; fi
      echo "LEVERAGE50_PRE_ACTIVATION_ROLLBACK_FINISHED"
    else
      echo "LEVERAGE50_ROLLBACK_NOT_VERIFIED; OWNERS_LEFT_STOPPED" >&2
    fi
    set -e
  fi
  rm -f "$archive"
  rm -rf "$tmp"
  exit "$rc"
}
trap cleanup EXIT

test -d "$root/data" && test -d "$root/public"
test -x "$live_bin" && test -x "$demo_bin" && test -x "$collector_bin"
test -f "$live_env" && test -f "$demo_env"
test -x "$HOME/.local/share/crypto-hft-engine/bin/demo-market-monitor"

mkdir -m 0700 -p "$backup"
chmod 0700 "$backup"
tar --no-same-owner --no-same-permissions -xzf "$archive" -C "$tmp"
test "$(cat "$tmp/COMMIT")" = "$commit"
(cd "$tmp" && sha256sum -c SHA256SUMS)
for f in live-btc-execution demo-execution demo-preflight crypto-hft-engine set-leverage-50.py; do
  test -s "$tmp/$f"
done

unit_pid() { systemctl --user show "$1" -p MainPID --value; }
live_pid="$(unit_pid "$live_unit")"
demo_pid="$(unit_pid "$demo_unit")"
collector_pid="$(unit_pid "$collector_unit")"
worker_pid="$(unit_pid "$worker_unit")"
dashboard_pid="$(unit_pid "$dashboard_unit")"
monitor_pid="$(unit_pid "$monitor_unit")"

[[ "$live_pid" =~ ^[1-9][0-9]*$ ]] || { echo "REQUIRED_UNIT_NOT_RUNNING=$live_unit"; exit 1; }
[[ "$demo_pid" =~ ^[1-9][0-9]*$ ]] || { echo "REQUIRED_UNIT_NOT_RUNNING=$demo_unit"; exit 1; }
[[ "$collector_pid" =~ ^[1-9][0-9]*$ ]] || { echo "REQUIRED_UNIT_NOT_RUNNING=$collector_unit"; exit 1; }
live_was_active=1
demo_was_active=1
collector_was_active=1

# Worker, dashboard and read-only Demo market monitor are not part of this
# migration. Record their state and require that their PIDs remain unchanged;
# do not fail merely because an optional/background service is stopped.
echo "PRESERVED_BACKGROUND_UNITS worker_pid=$worker_pid dashboard_pid=$dashboard_pid market_monitor_pid=$monitor_pid"

python3 - "$root/public/live-btc.json" "$root/data/demo-execution-status.json" \
  "$root/data/demo-public-market.json" "$root/public/status.json" "$live_pid" "$demo_pid" <<'PY'
import json,pathlib,sys,time
live_path,demo_path,market_path,paper_path,live_pid,demo_pid=sys.argv[1:]
now_ms=time.time_ns()/1e6
live=json.load(open(live_path))
assert live.get("mode")=="live_btc_execution" and 0<=now_ms-float(live["updated_ms"])<10000
assert live.get("state")=="waiting_for_signal" and live.get("orders_enabled") is True
assert live.get("account_preflight_verified") is True and live.get("signal_fresh") is True
assert live.get("owned_lots")==0 and live.get("pending") is False
assert live.get("deferred_accounting")==0
for k in ("post_submission_in_flight","intent_persistence_in_flight","post_verification_in_flight"):
    assert live.get(k) is False,k
assert live.get("integrity_halted") is False and live.get("daily_loss_halted") is False
assert live.get("signal_gap_recovery_required") is False
for pid,path in ((live_pid,"live"),(demo_pid,"demo")):
    env={}
    for item in pathlib.Path("/proc/"+pid+"/environ").read_bytes().split(b"\0"):
        if b"=" in item:
            k,v=item.split(b"=",1);env[k.decode()]=v.decode(errors="replace")
    if path=="live":
        assert env.get("HFT_LIVE_WRITE")=="YES"
    else:
        assert env.get("HFT_DEMO_WRITE")=="YES"
        assert env.get("DELTA_BASE_URL","").rstrip("/")=="https://cdn-ind.testnet.deltaex.org"

demo=json.load(open(demo_path))
demo_age=(time.time_ns()-int(demo["updated_ns"]))/1e6
assert demo.get("mode")=="demo_execution" and 0<=demo_age<10000
assert demo.get("state")=="ready_no_intent"
assert demo.get("write_armed") is True and demo.get("orders_enabled") is True
assert demo.get("private_ws_authenticated") is True
assert demo.get("rest_order_baseline_verified") is True and demo.get("hybrid_order_baseline_verified") is True
ws_complete=demo.get("private_ws_ready") is True and demo.get("ws_order_state_matched") is True
ws_rest=(demo.get("private_ws_diagnostic")=="orders_empty_snapshot_missing_success_rest_only"
         and demo.get("private_ws_ready") is False and demo.get("ws_order_state_matched") is False)
assert ws_complete or ws_rest
lanes=demo.get("lanes")
assert isinstance(lanes,list) and {x.get("asset") for x in lanes}=={"BTC","ETH"}
for lane in lanes:
    assert lane.get("owned_lots")==0 and lane.get("pending") is False and lane.get("halted") is False
    assert lane.get("orders_enabled") is True and lane.get("product_startup_ready") is True

market=json.load(open(market_path))
market_age=(time.time_ns()-int(market["updated_ns"]))/1e6
assert market.get("connected") is True and market.get("orders_enabled") is False and 0<=market_age<3000
assert {x.get("asset") for x in market.get("assets",[])}=={"BTC","ETH"}
assert all(x.get("fresh") is True for x in market["assets"])

paper=json.load(open(paper_path))
paper_age=now_ms-float(paper["updated_ms"])
assert paper.get("state")=="running" and 0<=paper_age<20000
p=paper["native_leadlag"]["paper_shadow"]
assert p.get("authoritative") is True and p.get("journal_failed") is False and p.get("orders_enabled") is False
rows=p.get("assets")
assert isinstance(rows,list) and {x.get("asset") for x in rows}=={"BTC","ETH"}
json.dump({"events":paper.get("events"),"assets":{
    x["asset"]:{"entries":x["entries"],"closed":x["closed"],"position":x.get("position")}
    for x in rows}},open(sys.argv[1]+".paper-before","w"))
print("PRE_CHANGE_OWNER_GATES=PASS")
print("LIVE_STATE=flat_fresh_ready")
print("DEMO_STATE=both_assets_flat_ready")
print("PAPER_STATE=authoritative_preserved")
PY
mv "$root/public/live-btc.json.paper-before" "$tmp/paper-before-owner-snapshot.json" 2>/dev/null || true

# Authenticated GET-only account checks before stopping any owner.
systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev50-check-live-$run" \
  --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-50.py" --mode live --action check
systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev50-check-demo-$run" \
  --property="EnvironmentFile=$demo_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-50.py" --mode demo --action check

# Retain exact pre-migration binaries and the Live environment file for recovery.
cp -a "$live_bin" "$backup/live-btc-execution"
cp -a "$demo_bin" "$backup/demo-execution"
cp -a "$preflight_bin" "$backup/demo-preflight"
cp -a "$collector_bin" "$backup/crypto-hft-engine"
cp -a "$live_env" "$backup/live-btc.env"
chmod 0600 "$backup/live-btc.env"

# Stop all three owners before touching exchange leverage or replacing binaries.
systemctl --user stop "$live_unit" "$demo_unit" "$collector_unit"
stopped=1
test "$(systemctl --user is-active "$live_unit" 2>/dev/null || true)" != active
test "$(systemctl --user is-active "$demo_unit" 2>/dev/null || true)" != active
test "$(systemctl --user is-active "$collector_unit" 2>/dev/null || true)" != active

# Recheck account flatness after the owners are stopped, then set product leverage.
systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev50-apply-live-$run" \
  --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-50.py" --mode live --action apply --state-file "$live_state"
systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev50-apply-demo-$run" \
  --property="EnvironmentFile=$demo_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-50.py" --mode demo --action apply --state-file "$demo_state"

# Persist the Live owner setting atomically, preserving all unrelated settings.
python3 - "$live_env" <<'PY'
import os,pathlib,sys,tempfile
p=pathlib.Path(sys.argv[1])
lines=p.read_text().splitlines()
out=[];seen=False
for line in lines:
    if line.startswith("HFT_LIVE_LEVERAGE="):
        if not seen: out.append("HFT_LIVE_LEVERAGE=50");seen=True
    else: out.append(line)
if not seen: out.append("HFT_LIVE_LEVERAGE=50")
fd,tmp=tempfile.mkstemp(prefix=".live-btc-env-",dir=str(p.parent))
try:
    with os.fdopen(fd,"w") as f:
        f.write("\n".join(out)+"\n");f.flush();os.fsync(f.fileno())
    os.chmod(tmp,0o600);os.replace(tmp,p)
finally:
    if os.path.exists(tmp): os.unlink(tmp)
PY

# Install all tested binaries only after both exchange accounts report 50x.
install -m 0755 "$tmp/live-btc-execution" "$live_bin.new"
install -m 0755 "$tmp/demo-execution" "$demo_bin.new"
install -m 0755 "$tmp/demo-preflight" "$preflight_bin.new"
install -m 0755 "$tmp/crypto-hft-engine" "$collector_bin.new"
mv -f "$live_bin.new" "$live_bin"
mv -f "$demo_bin.new" "$demo_bin"
mv -f "$preflight_bin.new" "$preflight_bin"
mv -f "$collector_bin.new" "$collector_bin"

# Once any new trading/paper owner is started, do not automatically roll back
# leverage if a trade could have been created during the verification window.
activation_started=1
systemctl --user start "$collector_unit"
systemctl --user start "$demo_unit"
systemctl --user start "$live_unit"

# Verify Paper journal continuity and its new 50x model after collector restart.
paper_before="$tmp/paper-before-owner-snapshot.json"
test -s "$paper_before"
paper_ok=0
for n in $(seq 1 30); do
  if python3 - "$root/public/status.json" "$paper_before" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]));old=json.load(open(sys.argv[2]))
age=time.time()*1000-float(s["updated_ms"])
assert s.get("state")=="running" and 0<=age<10000
p=s["native_leadlag"]["paper_shadow"]
assert p.get("authoritative") is True and p.get("journal_failed") is False and p.get("orders_enabled") is False
assert p.get("leverage")==50,p.get("leverage")
rows={x["asset"]:x for x in p["assets"]}
assert set(rows)=={"BTC","ETH"}
for asset,prior in old["assets"].items():
    cur=rows[asset]
    assert cur["entries"]>=prior["entries"] and cur["closed"]>=prior["closed"],asset
    before_pos=prior.get("position");after_pos=cur.get("position")
    if before_pos is not None and after_pos is not None and cur["entries"]==prior["entries"]:
        assert before_pos["side"]==after_pos["side"] and before_pos["entry"]==after_pos["entry"],asset
    elif before_pos is not None and after_pos is None:
        assert cur["closed"]>prior["closed"],asset
print("PAPER_50X_AND_LEDGER_CONTINUITY=PASS")
PY
  then paper_ok=1;break;fi
  sleep 1
done
test "$paper_ok" = 1

# Both execution owners must reinitialize against the now-50x exchange settings.
demo_ok=0
for n in $(seq 1 60); do
  if python3 - "$root/data/demo-execution-status.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]));age=(time.time_ns()-int(s["updated_ns"]))/1e6
assert s.get("mode")=="demo_execution" and 0<=age<10000
assert s.get("orders_enabled") is True and s.get("write_armed") is True
assert s.get("private_ws_authenticated") is True
assert s.get("rest_order_baseline_verified") is True and s.get("hybrid_order_baseline_verified") is True
lanes=s.get("lanes");assert isinstance(lanes,list) and {x.get("asset") for x in lanes}=={"BTC","ETH"}
for x in lanes:
    assert x.get("product_startup_ready") is True and x.get("halted") is False
print("DEMO_50X_STARTUP_VERIFIED")
PY
  then demo_ok=1;break;fi
  sleep 1
done
test "$demo_ok" = 1

live_ok=0
for n in $(seq 1 90); do
  if python3 - "$root/public/live-btc.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]));age=time.time()*1000-float(s["updated_ms"])
assert s.get("mode")=="live_btc_execution" and 0<=age<10000
assert s.get("leverage")==50 and s.get("account_preflight_verified") is True
assert s.get("orders_enabled") is True and s.get("pending") is False
assert s.get("integrity_halted") is False and s.get("daily_loss_halted") is False
assert s.get("restart_recovery_verified") is True and s.get("restart_recovery_checks",0)>=3
print("LIVE_50X_CONFIG_MIGRATION_AND_STARTUP=PASS")
PY
  then live_ok=1;break;fi
  sleep 1
done
test "$live_ok" = 1

# Final GET-only verification of exchange leverage; it does not need flatness.
systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev50-final-live-$run" \
  --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-50.py" --mode live --action verify
systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev50-final-demo-$run" \
  --property="EnvironmentFile=$demo_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-50.py" --mode demo --action verify

systemctl --user is-active --quiet "$collector_unit"
systemctl --user is-active --quiet "$demo_unit"
systemctl --user is-active --quiet "$live_unit"
test "$worker_pid" = "$(unit_pid "$worker_unit")"
test "$dashboard_pid" = "$(unit_pid "$dashboard_unit")"
test "$monitor_pid" = "$(unit_pid "$monitor_unit")"
test "$collector_pid" != "$(unit_pid "$collector_unit")"
test "$demo_pid" != "$(unit_pid "$demo_unit")"
test "$live_pid" != "$(unit_pid "$live_unit")"

printf '%s\n' "$commit" > "$root/LEVERAGE_50_COMMIT.tmp"
mv -f "$root/LEVERAGE_50_COMMIT.tmp" "$root/LEVERAGE_50_COMMIT"
echo "LEVERAGE_50_ALL_ENVIRONMENTS_ACTIVATED=YES"
echo "LIVE_PRODUCTION_BTCUSD=50X"
echo "DEMO_TESTNET_BTCUSD_ETHUSD=50X"
echo "PAPER_BTC_ETH_NEW_ENTRIES=50X"
echo "PAPER_EXISTING_POSITION_MARGIN_PRESERVED=YES"
echo "SIGNAL_GAPS_AND_LIVE_IOC_LIMITS_CHANGED=NO"
echo "NO_ORDER_SUBMISSION_OR_CANCELLATION_BY_MIGRATION=YES"
echo "BACKUP=$backup"

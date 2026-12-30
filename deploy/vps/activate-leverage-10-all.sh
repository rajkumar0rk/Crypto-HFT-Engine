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
collector_unit=crypto-hft-engine-collector.service
worker_unit=crypto-hft-engine-worker.service
dashboard_unit=crypto-hft-engine-dashboard.service

live_env="$HOME/.config/crypto-hft-engine/live-btc.env"
live_bin="$root/bin/live-btc-execution"
collector_bin="$root/bin/crypto-hft-engine"
archive="$HOME/.hft-leverage-10-$run.tar.gz"
tmp="$(mktemp -d "$HOME/.hft-leverage-10-XXXXXX")"
backup="$root/backups/leverage-10-live-paper-$run"
live_state="$backup/live-leverage-before.json"
paper_before="$tmp/paper-before-owner-snapshot.json"
stopped=0
activation_started=0
live_was_active=0
collector_was_active=0

cleanup() {
  rc=$?
  trap - EXIT
  if [[ "$rc" != 0 && "$stopped" = 1 && "$activation_started" = 0 ]]; then
    set +e
    echo "LIVE_PAPER_PRE_ACTIVATION_ROLLBACK=START"
    rollback_ok=1
    if [[ -f "$live_state" ]]; then
      if systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev10-restore-live-$run" \
        --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
        /usr/bin/python3 "$tmp/set-leverage-10.py" --mode live --action restore --state-file "$live_state"; then
        echo "LIVE_LEVERAGE_RESTORE=PASS"
      else
        echo "LIVE_LEVERAGE_RESTORE=FAIL"
        rollback_ok=0
      fi
    fi
    if [[ -d "$backup" ]]; then
      [[ -f "$backup/live-btc-execution" ]] && install -m 0755 "$backup/live-btc-execution" "$live_bin"
      [[ -f "$backup/crypto-hft-engine" ]] && install -m 0755 "$backup/crypto-hft-engine" "$collector_bin"
      [[ -f "$backup/live-btc.env" ]] && install -m 0600 "$backup/live-btc.env" "$live_env"
    fi
    if [[ "$rollback_ok" = 1 ]]; then
      if [[ "$collector_was_active" = 1 ]]; then systemctl --user start "$collector_unit"; fi
      if [[ "$live_was_active" = 1 ]]; then systemctl --user start "$live_unit"; fi
      echo "LIVE_PAPER_PRE_ACTIVATION_ROLLBACK_FINISHED"
    else
      echo "LIVE_PAPER_ROLLBACK_NOT_VERIFIED; OWNERS_LEFT_STOPPED" >&2
    fi
    set -e
  fi
  rm -f "$archive"
  rm -rf "$tmp"
  exit "$rc"
}
trap cleanup EXIT

test -d "$root/data" && test -d "$root/public"
test -x "$live_bin" && test -x "$collector_bin"
test -f "$live_env"

mkdir -m 0700 -p "$backup"
chmod 0700 "$backup"
tar --no-same-owner --no-same-permissions -xzf "$archive" -C "$tmp"
test "$(cat "$tmp/COMMIT")" = "$commit"
(cd "$tmp" && sha256sum -c SHA256SUMS)
for f in live-btc-execution crypto-hft-engine set-leverage-10.py; do
  test -s "$tmp/$f"
done

unit_pid() { systemctl --user show "$1" -p MainPID --value; }
live_pid="$(unit_pid "$live_unit")"
collector_pid="$(unit_pid "$collector_unit")"
worker_pid="$(unit_pid "$worker_unit")"
dashboard_pid="$(unit_pid "$dashboard_unit")"

[[ "$live_pid" =~ ^[1-9][0-9]*$ ]] || { echo "REQUIRED_UNIT_NOT_RUNNING=$live_unit"; exit 1; }
[[ "$collector_pid" =~ ^[1-9][0-9]*$ ]] || { echo "REQUIRED_UNIT_NOT_RUNNING=$collector_unit"; exit 1; }
live_was_active=1
collector_was_active=1

# Unrelated background services are observed only to ensure they remain untouched.
echo "PRESERVED_BACKGROUND_UNITS worker_pid=$worker_pid dashboard_pid=$dashboard_pid"

# Require a fresh, flat, healthy Live owner and an authoritative, healthy Paper
# journal. Paper positions are simulated and are preserved by the collector restart.
python3 - "$root/public/live-btc.json" "$root/public/status.json" "$live_pid" "$paper_before" <<'PY'
import json,pathlib,sys,time
live_path,paper_path,live_pid,paper_out=sys.argv[1:]
now_ms=time.time_ns()/1e6
live=json.load(open(live_path))
assert live.get("mode")=="live_btc_execution" and 0<=now_ms-float(live["updated_ms"])<10000
assert live.get("state")=="waiting_for_signal" and live.get("orders_enabled") is True
assert live.get("account_preflight_verified") is True and live.get("signal_fresh") is True
assert live.get("owned_lots")==0 and live.get("pending") is False
assert live.get("deferred_accounting")==0
for key in ("post_submission_in_flight","intent_persistence_in_flight","post_verification_in_flight"):
    assert live.get(key) is False,key
assert live.get("integrity_halted") is False and live.get("daily_loss_halted") is False
assert live.get("signal_gap_recovery_required") is False
env={}
for item in pathlib.Path("/proc/"+live_pid+"/environ").read_bytes().split(b"\0"):
    if b"=" in item:
        key,value=item.split(b"=",1);env[key.decode()]=value.decode(errors="replace")
assert env.get("HFT_LIVE_WRITE")=="YES"

paper=json.load(open(paper_path))
paper_age=now_ms-float(paper["updated_ms"])
assert paper.get("state")=="running" and 0<=paper_age<20000
p=paper["native_leadlag"]["paper_shadow"]
assert p.get("authoritative") is True and p.get("journal_failed") is False
assert p.get("orders_enabled") is False
rows=p.get("assets")
assert isinstance(rows,list) and {x.get("asset") for x in rows}=={"BTC","ETH"}
json.dump({"events":paper.get("events"),"assets":{
    x["asset"]:{"entries":x["entries"],"closed":x["closed"],"position":x.get("position")}
    for x in rows}},open(paper_out,"w"))
print("PRE_CHANGE_OWNER_GATES=PASS")
print("LIVE_STATE=flat_fresh_ready")
print("PAPER_STATE=authoritative_fresh_ready")
PY

# Authenticated GET-only check of the production account before stopping owners.
systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev10-check-live-$run" \
  --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-10.py" --mode live --action check

# Retain the exact pre-migration production and collector binaries plus Live env.
cp -a "$live_bin" "$backup/live-btc-execution"
cp -a "$collector_bin" "$backup/crypto-hft-engine"
cp -a "$live_env" "$backup/live-btc.env"
chmod 0600 "$backup/live-btc.env"

# Stop only Live BTC execution and the native Paper/collector owner.
stopped=1
systemctl --user stop "$live_unit" "$collector_unit"
test "$(systemctl --user is-active "$live_unit" 2>/dev/null || true)" != active
test "$(systemctl --user is-active "$collector_unit" 2>/dev/null || true)" != active

# Recheck flatness after the owners stop, then set Live BTCUSD leverage only.
systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev10-apply-live-$run" \
  --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-10.py" --mode live --action apply --state-file "$live_state"

# Persist only the Live leverage setting; preserve every other environment value.
python3 - "$live_env" <<'PY'
import os,pathlib,sys,tempfile
p=pathlib.Path(sys.argv[1])
lines=p.read_text().splitlines()
out=[];seen=False
for line in lines:
    if line.startswith("HFT_LIVE_LEVERAGE="):
        if not seen: out.append("HFT_LIVE_LEVERAGE=10");seen=True
    else: out.append(line)
if not seen: out.append("HFT_LIVE_LEVERAGE=10")
fd,tmp=tempfile.mkstemp(prefix=".live-btc-env-",dir=str(p.parent))
try:
    with os.fdopen(fd,"w") as f:
        f.write("\n".join(out)+"\n");f.flush();os.fsync(f.fileno())
    os.chmod(tmp,0o600);os.replace(tmp,p)
finally:
    if os.path.exists(tmp): os.unlink(tmp)
PY

# Install only the tested Live execution and Paper/collector binaries.
install -m 0755 "$tmp/live-btc-execution" "$live_bin.new"
install -m 0755 "$tmp/crypto-hft-engine" "$collector_bin.new"
mv -f "$live_bin.new" "$live_bin"
mv -f "$collector_bin.new" "$collector_bin"

# From this point owners may generate new activity; never auto-change leverage back.
activation_started=1
systemctl --user start "$collector_unit"
systemctl --user start "$live_unit"

# Verify Paper's new-entry leverage model and preserve its existing ledger/positions.
test -s "$paper_before"
paper_ok=0
for n in $(seq 1 30); do
  if python3 - "$root/public/status.json" "$paper_before" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]));old=json.load(open(sys.argv[2]))
age=time.time()*1000-float(s["updated_ms"])
assert s.get("state")=="running" and 0<=age<10000
p=s["native_leadlag"]["paper_shadow"]
assert p.get("authoritative") is True and p.get("journal_failed") is False
assert p.get("orders_enabled") is False and p.get("leverage")==10,p.get("leverage")
rows={x["asset"]:x for x in p["assets"]}
assert set(rows)=={"BTC","ETH"}
for asset,prior in old["assets"].items():
    cur=rows[asset]
    assert cur["entries"]>=prior["entries"] and cur["closed"]>=prior["closed"],asset
    before_pos=prior.get("position");after_pos=cur.get("position")
    if before_pos is not None and after_pos is not None and cur["entries"]==prior["entries"]:
        assert before_pos["side"]==after_pos["side"] and before_pos["entry"]==after_pos["entry"],asset
        assert before_pos["margin"]==after_pos["margin"],asset
    elif before_pos is not None and after_pos is None:
        assert cur["closed"]>prior["closed"],asset
print("PAPER_10X_AND_LEDGER_CONTINUITY=PASS")
PY
  then paper_ok=1;break;fi
  sleep 1
done
test "$paper_ok" = 1

# Verify the restarted Live owner reports 10x and has completed recovery checks.
live_ok=0
for n in $(seq 1 90); do
  if python3 - "$root/public/live-btc.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]));age=time.time()*1000-float(s["updated_ms"])
assert s.get("mode")=="live_btc_execution" and 0<=age<10000
assert s.get("leverage")==10 and s.get("account_preflight_verified") is True
assert s.get("orders_enabled") is True and s.get("pending") is False
assert s.get("integrity_halted") is False and s.get("daily_loss_halted") is False
assert s.get("restart_recovery_verified") is True and s.get("restart_recovery_checks",0)>=3
print("LIVE_10X_CONFIG_MIGRATION_AND_STARTUP=PASS")
PY
  then live_ok=1;break;fi
  sleep 1
done
test "$live_ok" = 1

# Final GET-only verification. No Demo credentials or account endpoints are used.
systemd-run --user --wait --pipe --collect --quiet --unit="hft-lev10-final-live-$run" \
  --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-10.py" --mode live --action verify

systemctl --user is-active --quiet "$collector_unit"
systemctl --user is-active --quiet "$live_unit"
test "$worker_pid" = "$(unit_pid "$worker_unit")"
test "$dashboard_pid" = "$(unit_pid "$dashboard_unit")"
test "$collector_pid" != "$(unit_pid "$collector_unit")"
test "$live_pid" != "$(unit_pid "$live_unit")"

printf '%s\n' "$commit" > "$root/LEVERAGE_10_COMMIT.tmp"
mv -f "$root/LEVERAGE_10_COMMIT.tmp" "$root/LEVERAGE_10_COMMIT"
echo "LEVERAGE_10_LIVE_AND_PAPER_ACTIVATED=YES"
echo "LIVE_PRODUCTION_BTCUSD=10X"
echo "LIVE_IOC_BUY_AND_SELL_BOUNDS=MINUS_0.10_TO_PLUS_0.10_PERCENT"
echo "NATIVE_PAPER_BTC_ETH_NEW_ENTRIES=10X"
echo "PAPER_EXISTING_POSITION_MARGIN_PRESERVED=YES"
echo "DEMO_ACCOUNT_AND_SERVICE=UNCHANGED"
echo "SIGNAL_GAPS_UNCHANGED=YES"
echo "LIVE_IOC_LIMITS=SYMMETRIC_PLUS_MINUS_0.10_PERCENT=YES"
echo "NO_ORDER_SUBMISSION_OR_CANCELLATION_BY_MIGRATION=YES"
echo "BACKUP=$backup"

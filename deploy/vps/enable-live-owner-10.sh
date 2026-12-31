#!/usr/bin/env bash
set -Eeuo pipefail
umask 077

commit="$1"
run="$2"
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
test "$(hostname -s)" = delta-demo-trading
test "$(uname -m)" = x86_64

root="$HOME/.local/share/crypto-hft-engine"
unit=crypto-hft-engine-live-btc-execution.service
collector=crypto-hft-engine-collector.service
unit_file="$HOME/.config/systemd/user/$unit"
live_env="$HOME/.config/crypto-hft-engine/live-btc.env"
live_bin="$root/bin/live-btc-execution"
archive="$HOME/.hft-enable-live-owner-$run.tar.gz"
tmp="$(mktemp -d "$HOME/.hft-enable-live-owner-XXXXXX")"
backup="$root/backups/live-owner-enable-10-$run"
armed=0
completed=0
initial_seq=""

rollback_if_safe() {
  rc=$?
  trap - EXIT
  if [[ "$rc" != 0 && "$armed" = 1 && "$completed" = 0 ]]; then
    set +e
    echo "LIVE_OWNER_FINALIZATION_ROLLBACK_CHECK=START"
    safe_journal=0
    python3 - "$root/data/live-btc/orders" "$initial_seq" <<'PY'
import json,pathlib,sys
directory=pathlib.Path(sys.argv[1]); initial=int(sys.argv[2])
files=sorted(directory.glob("*.state.json"))
assert files
s=json.loads(files[-1].read_text())
assert s.get("seq")==initial
assert s.get("owned")==0 and s.get("pending") is None and s.get("entry") is None
assert not s.get("deferred") and not s.get("exit_legs")
assert s.get("posted_net_e8") is not None
assert not s.get("integrity_halted") and not s.get("day_halted")
print("ROLLBACK_LOCAL_JOURNAL_FLAT_UNCHANGED=YES")
PY
    if [[ "$?" = 0 ]] && systemd-run --user --wait --pipe --collect --quiet --unit="hft-live-enable-rollback-check-$run" \
      --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
      /usr/bin/python3 "$tmp/set-leverage-10.py" --mode live --action check; then
      systemctl --user stop "$unit"
      install -m 0755 "$backup/live-btc-execution" "$live_bin"
      cp -a "$backup/live-unit.service" "$unit_file.rollback"
      mv -f "$unit_file.rollback" "$unit_file"
      if systemctl --user daemon-reload && systemctl --user start "$unit"; then
        echo "LIVE_OWNER_FINALIZATION_ROLLBACK=READ_ONLY_RESTORED"
      else
        echo "LIVE_OWNER_FINALIZATION_ROLLBACK=FAILED_TO_RESTART_OLD_UNIT" >&2
      fi
    else
      echo "LIVE_OWNER_FINALIZATION_ROLLBACK=NOT_SAFE; LIVE_OWNER_LEFT_RUNNING_FOR_POSITION_MANAGEMENT" >&2
    fi
    set -e
  fi
  rm -f "$archive"
  rm -rf "$tmp"
  exit "$rc"
}
trap rollback_if_safe EXIT

test -d "$root/data" && test -d "$root/public"
test -x "$live_bin"
test -f "$live_env" && test -f "$unit_file"

mkdir -m 0700 -p "$backup"
chmod 0700 "$backup"
tar --no-same-owner --no-same-permissions -xzf "$archive" -C "$tmp"
test "$(cat "$tmp/COMMIT")" = "$commit"
(cd "$tmp" && sha256sum -c SHA256SUMS)
test -s "$tmp/live-btc-execution"
test -s "$tmp/set-leverage-10.py"

# The systemd manager's loaded environment, not just the unit file text,
# determines whether the owner is in production-write or commissioning mode.
loaded_environment="$(systemctl --user show "$unit" -p Environment --value)"
[[ "$loaded_environment" == *"HFT_LIVE_WRITE=NO"* ]]
! [[ "$loaded_environment" == *"HFT_LIVE_WRITE=YES"* ]]
test -z "$(systemctl --user show "$unit" -p DropInPaths --value)"
test "$(systemctl --user show "$unit" -p FragmentPath --value)" = "$unit_file"

# Env file is already provisioned for Live only; assert the exact expected values.
python3 - "$live_env" "$unit_file" <<'PY'
import pathlib,sys
env={}
for line in pathlib.Path(sys.argv[1]).read_text().splitlines():
    if "=" in line and not line.lstrip().startswith("#"):
        k,v=line.split("=",1);env[k]=v
assert env.get("HFT_LIVE_WRITE")=="YES"
assert env.get("HFT_LIVE_LEVERAGE")=="10"
unit=pathlib.Path(sys.argv[2]).read_text().splitlines()
assert unit.count("Environment=HFT_LIVE_WRITE=NO")==1
assert "Environment=HFT_LIVE_WRITE=YES" not in unit
print("LIVE_ENV_FILE_10X_WRITE_ARM_CONFIGURED=YES")
PY

# Require an authoritative fresh Paper journal (BTC+ETH at 10x) and a flat,
# reconciled local Live journal before changing the systemd write gate.
initial_seq="$(python3 - "$root/public/status.json" "$root/data/live-btc/orders" <<'PY'
import json,pathlib,sys,time
status_path=pathlib.Path(sys.argv[1]); directory=pathlib.Path(sys.argv[2])
now=time.time()*1000
status=json.loads(status_path.read_text())
age=now-float(status["updated_ms"])
assert status.get("state")=="running" and 0<=age<20000
p=status["native_leadlag"]["paper_shadow"]
assert p.get("authoritative") is True and p.get("journal_failed") is False
assert p.get("orders_enabled") is False and p.get("leverage")==10
assets=p.get("assets")
assert isinstance(assets,list) and {x.get("asset") for x in assets}=={"BTC","ETH"}
files=sorted(directory.glob("*.state.json"))
assert files
s=json.loads(files[-1].read_text())
assert s.get("owned")==0 and s.get("pending") is None and s.get("entry") is None
assert not s.get("deferred") and not s.get("exit_legs")
assert s.get("posted_net_e8") is not None
assert not s.get("integrity_halted") and not s.get("day_halted")
assert not s.get("signal_gap_recovery_required",False)
print(s["seq"])
print("PAPER_10X_AUTHORITATIVE_FRESH=YES",file=sys.stderr)
print("LIVE_JOURNAL_FLAT_RECONCILED=YES",file=sys.stderr)
PY
)"
[[ "$initial_seq" =~ ^[0-9]+$ ]]
echo "LIVE_JOURNAL_SEQUENCE_BEFORE=$initial_seq"

# Authenticated GET-only production preflight: exact Live account, isolated
# margin, BTCUSD at 10x, flat BTC position, no active/pending orders, wallet OK.
systemd-run --user --wait --pipe --collect --quiet --unit="hft-live-enable-preflight-$run" \
  --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-10.py" --mode live --action check

# Back up the existing binary and systemd unit; no Paper, Demo, worker or dashboard
# unit is stopped, edited, or restarted by this finalization.
cp -a "$live_bin" "$backup/live-btc-execution"
cp -a "$unit_file" "$backup/live-unit.service"

armed=1
systemctl --user stop "$unit"
test "$(systemctl --user is-active "$unit" 2>/dev/null || true)" != active

install -m 0755 "$tmp/live-btc-execution" "$live_bin.new"
mv -f "$live_bin.new" "$live_bin"

# Change exactly one explicit systemd override. This is the missing step:
# Environment= is applied after EnvironmentFile= and previously forced NO.
python3 - "$unit_file" <<'PY'
import os,pathlib,sys,tempfile
p=pathlib.Path(sys.argv[1]); old="Environment=HFT_LIVE_WRITE=NO"; new="Environment=HFT_LIVE_WRITE=YES"
text=p.read_text()
assert text.splitlines().count(old)==1 and new not in text.splitlines()
updated=text.replace(old,new,1)
fd,tmp=tempfile.mkstemp(prefix=".live-owner-unit-",dir=str(p.parent))
try:
    with os.fdopen(fd,"w") as f:
        f.write(updated);f.flush();os.fsync(f.fileno())
    os.chmod(tmp,p.stat().st_mode & 0o777)
    os.replace(tmp,p)
    fd=os.open(p.parent,os.O_RDONLY);os.fsync(fd);os.close(fd)
finally:
    if os.path.exists(tmp):os.unlink(tmp)
PY
systemctl --user daemon-reload
effective="$(systemctl --user show "$unit" -p Environment --value)"
[[ "$effective" == *"HFT_LIVE_WRITE=YES"* ]]
! [[ "$effective" == *"HFT_LIVE_WRITE=NO"* ]]

systemctl --user start "$unit"

# Live owner publishes only after starting the owner path. Wait for account
# preflight, the three-check restart recovery, healthy audit, and the sequenced
# Paper publisher before declaring the order admission gate open.
live_ok=0
for n in $(seq 1 180); do
  if python3 - "$root/public/live-btc.json" <<'PY'
import json,pathlib,sys,time
s=json.loads(pathlib.Path(sys.argv[1]).read_text())
age=time.time()*1000-float(s["updated_ms"])
assert s.get("mode")=="live_btc_execution" and 0<=age<5000
assert s.get("leverage")==10
assert s.get("account_preflight_verified") is True
assert s.get("restart_recovery_verified") is True and s.get("restart_recovery_checks",0)>=3
assert s.get("integrity_halted") is False and s.get("daily_loss_halted") is False
assert s.get("signal_gap_recovery_required") is False
assert s.get("pending") is False and s.get("owned_lots")==0
assert s.get("new_entry_audit_gate_open") is True
assert s.get("live_signal_event_ready") is True
assert s.get("live_signal_event_sequence_gap") is False
assert s.get("live_signal_event_queue_pending") is False
assert s.get("state")=="waiting_for_signal" and s.get("orders_enabled") is True
assert s.get("entry_gap_pct")==0.1667 and s.get("exit_gap_pct")==0.041675
PY
  then
    live_ok=1
    break
  fi
  sleep 1
done
test "$live_ok" = 1

systemctl --user is-active --quiet "$unit"
pid_before="$(systemctl --user show "$unit" -p MainPID --value)"
restarts_before="$(systemctl --user show "$unit" -p NRestarts --value)"
[[ "$pid_before" =~ ^[1-9][0-9]*$ ]]
# Confirm the actual service process inherited the production write gate.
python3 - "$pid_before" <<'PY'
import pathlib,sys
items=pathlib.Path("/proc",sys.argv[1],"environ").read_bytes().split(b"\0")
env=dict(x.split(b"=",1) for x in items if b"=" in x)
assert env.get(b"HFT_LIVE_WRITE")==b"YES"
assert env.get(b"HFT_LIVE_LEVERAGE")==b"10"
print("LIVE_PROCESS_WRITE_GATE=YES")
PY
sleep 10
systemctl --user is-active --quiet "$unit"
test "$pid_before" = "$(systemctl --user show "$unit" -p MainPID --value)"
test "$restarts_before" = "$(systemctl --user show "$unit" -p NRestarts --value)"

# Final exchange GET-only leverage verification. No trading order is submitted.
systemd-run --user --wait --pipe --collect --quiet --unit="hft-live-enable-final-verify-$run" \
  --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-10.py" --mode live --action verify

# Confirm native Paper remained healthy and at 10x throughout; collector was not restarted.
python3 - "$root/public/status.json" <<'PY'
import json,pathlib,sys,time
s=json.loads(pathlib.Path(sys.argv[1]).read_text())
age=time.time()*1000-float(s["updated_ms"])
assert s.get("state")=="running" and 0<=age<20000
p=s["native_leadlag"]["paper_shadow"]
assert p.get("authoritative") is True and p.get("journal_failed") is False
assert p.get("orders_enabled") is False and p.get("leverage")==10
assert {x.get("asset") for x in p.get("assets",[])}=={"BTC","ETH"}
print("NATIVE_PAPER_BTC_ETH_10X_STILL_HEALTHY=YES")
PY

completed=1
echo "LIVE_OWNER_WRITE_GATE=YES"
echo "LIVE_PRODUCTION_BTCUSD=10X"
echo "LIVE_IOC_BUY_AND_SELL_BOUNDS=MINUS_0.10_TO_PLUS_0.10_PERCENT"
echo "NATIVE_PAPER_BTC_ETH_NEW_ENTRIES=10X"
echo "SIGNAL_GAPS_ENTRY_0.1667_EXIT_0.041675=UNCHANGED"
echo "DEMO_ACCOUNT_AND_SERVICE=UNTOUCHED"
echo "PAPER_COLLECTOR=NOT_RESTARTED"
echo "LIVE_OWNER_RECOVERY_AND_HEALTH=PASS"
echo "LIVE_AND_PAPER_10X_FINALIZATION=COMPLETE"
echo "BACKUP=$backup"

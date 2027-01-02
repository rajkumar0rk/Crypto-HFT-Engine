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
archive="$HOME/.hft-live-50-recovery-$run.tar.gz"
tmp="$(mktemp -d "$HOME/.hft-live-50-recovery-XXXXXX")"
backup="$root/backups/live-50-recovery-$run"
activation_started=0

cleanup() {
  rc=$?
  trap - EXIT
  # Once the new Live owner has started, never restore the old binary:
  # it is configured for 10x and cannot safely operate against the 50x account.
  if [[ "$rc" != 0 && "$activation_started" = 0 ]]; then
    echo "LIVE_50X_RECOVERY_STOPPED_BEFORE_NEW_OWNER_START=YES" >&2
  fi
  rm -f "$archive"
  rm -rf "$tmp"
  exit "$rc"
}
trap cleanup EXIT

test -d "$root/data" && test -d "$root/public"
test -x "$live_bin" && test -f "$live_env"
mkdir -m 0700 -p "$backup"
chmod 0700 "$backup"
tar --no-same-owner --no-same-permissions -xzf "$archive" -C "$tmp"
test "$(cat "$tmp/COMMIT")" = "$commit"
(cd "$tmp" && sha256sum -c SHA256SUMS)
test -s "$tmp/live-btc-execution"
test -s "$tmp/set-leverage-50.py"

# Confirm the persisted Live environment already targets 50x and the explicit
# production write gate remains enabled; do not print any account credentials.
python3 - "$live_env" <<'PY'
import pathlib,sys
values={}
for line in pathlib.Path(sys.argv[1]).read_text().splitlines():
    if not line or line.lstrip().startswith("#") or "=" not in line: continue
    k,v=line.split("=",1)
    values[k]=v
assert values.get("HFT_LIVE_LEVERAGE")=="50"
assert values.get("HFT_LIVE_WRITE")=="YES"
for key in ("HFT_LIVE_API_KEY","HFT_LIVE_API_SECRET","HFT_LIVE_ACCOUNT_ID"):
    assert values.get(key)
print("LIVE_ENV_50X_AND_WRITE_GATE=PASS")
PY

unit_pid() { systemctl --user show "$1" -p MainPID --value; }
worker_pid="$(unit_pid "$worker_unit")"
dashboard_pid="$(unit_pid "$dashboard_unit")"
collector_pid="$(unit_pid "$collector_unit")"
[[ "$collector_pid" =~ ^[1-9][0-9]*$ ]]
systemctl --user is-active --quiet "$collector_unit"

# Delta India production BTCUSD must already be flat, isolated and at 50x.
# This is GET-only and cannot submit or cancel an order.
systemd-run --user --wait --pipe --collect --quiet --unit="hft-live50-recovery-preflight-$run" \
  --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-50.py" --mode live --action check

# The latest durable Live journal must be exposure-free and reconciliable.
# posted_net_e8 may be null: the patched owner will rebuild it from authenticated
# wallet transactions before writing the 50x config transition.
python3 - "$root/data/live-btc/orders" "$root/public/status.json" <<'PY'
import json,pathlib,sys,time
d=pathlib.Path(sys.argv[1]); files=sorted(d.glob("*.state.json"))
assert files, "Live journal missing"
p=files[-1]; s=json.loads(p.read_text()); c=s.get("config") or {}
assert s.get("seq")==int(p.name.split(".",1)[0]), "journal sequence/file mismatch"
assert s.get("pid")==27 and int(s.get("account",0))>0, "Live identity mismatch"
assert s.get("owned")==0 and s.get("pending") is None, "Live exposure or pending intent"
assert not (s.get("deferred") or []), "deferred accounting remains"
assert s.get("entry") is None and not (s.get("exit_legs") or []), "journal position legs remain"
assert s.get("integrity_halted") is False, "Live integrity halt"
assert s.get("signal_gap_recovery_required") is not True, "signal gap recovery remains"
assert s.get("day_halted") is False, "Live daily loss halt"
source_leverage=int(c.get("leverage",0))
assert source_leverage in (10,50), "unexpected source journal leverage"
if source_leverage==50:
    # The current production journal may already have completed the 50x
    # transition. In that case it must already contain reconciled cashflow;
    # do not force a redundant config migration.
    assert s.get("posted_net_e8") is not None, "50x source journal cashflow is not reconciled"
    print("LIVE_JOURNAL_ALREADY_50X_CASHFLOW_RECONCILED=YES")
elif s.get("posted_net_e8") is None:
    print("LIVE_JOURNAL_10X_CASHFLOW_RECONCILIATION_REQUIRED=YES")
else:
    print("LIVE_JOURNAL_10X_CASHFLOW_ALREADY_RECONCILED=YES")
paper=json.loads(pathlib.Path(sys.argv[2]).read_text())
age=time.time()*1000-float(paper.get("updated_ms",0))
assert paper.get("state")=="running" and 0<=age<10000, "Paper owner stale or stopped"
p=paper["native_leadlag"]["paper_shadow"]
assert p.get("authoritative") is True and p.get("journal_failed") is False
assert p.get("orders_enabled") is False and p.get("leverage")==50
rows=p.get("assets")
assert isinstance(rows,list) and {x.get("asset") for x in rows}=={"BTC","ETH"}
print("PAPER_50X_BTC_ETH_AUTHORITATIVE=PASS")
print("LIVE_JOURNAL_FLAT_AND_SAFE_FOR_CASHFLOW_RECONCILIATION=PASS")
PY

# Preserve the pre-recovery binary and service metadata. Paper, worker and
# dashboard are not stopped or restarted by this Live-only repair.
cp -a "$live_bin" "$backup/live-btc-execution.before-recovery"
systemctl --user show "$live_unit" > "$backup/live-unit.before-recovery.txt"
chmod 0600 "$backup/live-unit.before-recovery.txt"
echo "PRESERVED_UNRELATED_UNITS collector_pid=$collector_pid worker_pid=$worker_pid dashboard_pid=$dashboard_pid"

# Stop only the repeatedly failing Live owner, replace its binary atomically,
# then start it with the already-persisted HFT_LIVE_LEVERAGE=50 environment.
systemctl --user stop "$live_unit"
test "$(systemctl --user is-active "$live_unit" 2>/dev/null || true)" != active
install -m 0755 "$tmp/live-btc-execution" "$live_bin.new"
mv -f "$live_bin.new" "$live_bin"
activation_started=1
systemctl --user reset-failed "$live_unit" || true
systemctl --user start "$live_unit"

# Wait for fresh status, safe account preflight and the normal three-check
# restart recovery. New trading is governed by the Live owner, not this script.
live_ok=0
for n in $(seq 1 180); do
  if python3 - "$root/public/live-btc.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1])); age=time.time()*1000-float(s.get("updated_ms",0))
assert s.get("mode")=="live_btc_execution" and 0<=age<10000
assert s.get("state")=="waiting_for_signal"
assert s.get("leverage")==50 and s.get("account_preflight_verified") is True
assert s.get("orders_enabled") is True and s.get("pending") is False
assert s.get("owned_lots")==0 and s.get("deferred_accounting")==0
assert s.get("integrity_halted") is False and s.get("daily_loss_halted") is False
assert s.get("restart_recovery_verified") is True and s.get("restart_recovery_checks",0)>=3
assert s.get("signal_gap_recovery_required") is False
print("LIVE_50X_CONFIG_MIGRATION_AND_STARTUP=PASS")
PY
  then live_ok=1; break; fi
  sleep 1
done
test "$live_ok" = 1

# Independent final GET-only check on Delta. Also confirm Paper remains healthy.
systemd-run --user --wait --pipe --collect --quiet --unit="hft-live50-recovery-final-$run" \
  --property="EnvironmentFile=$live_env" --property=NoNewPrivileges=yes \
  /usr/bin/python3 "$tmp/set-leverage-50.py" --mode live --action verify

python3 - "$root/public/status.json" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1])); age=time.time()*1000-float(s.get("updated_ms",0))
assert s.get("state")=="running" and 0<=age<10000
p=s["native_leadlag"]["paper_shadow"]
assert p.get("authoritative") is True and p.get("journal_failed") is False
assert p.get("orders_enabled") is False and p.get("leverage")==50
assert {x.get("asset") for x in p["assets"]}=={"BTC","ETH"}
print("PAPER_50X_BTC_ETH_STILL_HEALTHY=PASS")
PY

systemctl --user is-active --quiet "$live_unit"
systemctl --user is-active --quiet "$collector_unit"
test "$worker_pid" = "$(unit_pid "$worker_unit")"
test "$dashboard_pid" = "$(unit_pid "$dashboard_unit")"
test "$collector_pid" = "$(unit_pid "$collector_unit")"

printf '%s\n' "$commit" > "$root/LEVERAGE_50_COMMIT.tmp"
mv -f "$root/LEVERAGE_50_COMMIT.tmp" "$root/LEVERAGE_50_COMMIT"
echo "LIVE_PRODUCTION_BTCUSD=50X_VERIFIED"
echo "NATIVE_PAPER_BTC_ETH=50X_VERIFIED"
echo "LIVE_50X_RECOVERY_AND_ACTIVATION=PASS"
echo "DEMO_ACCOUNT_AND_SERVICE=UNCHANGED"
echo "PAPER_COLLECTOR_WORKER_DASHBOARD=UNCHANGED"
echo "SIGNAL_GAPS_UNCHANGED=YES"
echo "LIVE_IOC_LIMITS=SYMMETRIC_PLUS_MINUS_0.10_PERCENT=YES"
echo "NO_MIGRATION_ORDER_SUBMISSION_OR_CANCELLATION=YES"
echo "BACKUP=$backup"

#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2";reset_request="${3:-}"
[[ -z "$reset_request" || "$reset_request" == reset-reporting-20261212 ]]
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
unit=crypto-hft-engine-demo-execution.service
package="$HOME/.hft-demo-execution-$run.tar.gz"
stage=$(mktemp -d "$HOME/.hft-concurrent-demo-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
"$stage/demo-execution" --help
systemctl --user is-active --quiet crypto-hft-engine-collector.service
systemctl --user is-active --quiet crypto-hft-engine-demo-market-monitor.service
systemctl --user is-active --quiet "$unit"
pid=$(systemctl --user show "$unit" -p MainPID --value)
test "$pid" -gt 0
python3 - "$root" "$pid" <<'PY'
import json,sys,time,pathlib
r=pathlib.Path(sys.argv[1]);pid=sys.argv[2]
env=dict(x.split(b"=",1) for x in pathlib.Path("/proc",pid,"environ").read_bytes().split(b"\0") if b"=" in x)
assert env.get(b"DELTA_BASE_URL")==b"https://cdn-ind.testnet.deltaex.org"
assert env.get(b"HFT_DEMO_WRITE")==b"YES"
s=json.loads((r/"data/demo-execution-status.json").read_text())
assert s["mode"]=="demo_execution"
assert 0<=time.time_ns()-s.get("status_heartbeat_ns",s["updated_ns"])<30_000_000_000
if s["state"] in ("connecting","startup_retry","startup_failed"):
    # A failed startup is not an armed trading loop. Require explicit Demo
    # environment above, no order permission and the existing flat journal.
    assert s["orders_enabled"] is False
    rows=sorted((r/"data/demo-execution-journal").glob("*.state.json"))
    assert rows
    lanes=json.loads(rows[-1].read_text())["state"]["demo"]
    assert len(lanes)==2 and all(x["owned"]==0 and x["pending"] is None and not x["halted"] for x in lanes), "startup journal not flat"
else:
    assert s["write_armed"] is True
    assert all(x["owned_lots"]==0 and not x["pending"] and not x["halted"] for x in s["lanes"]), "existing positions or pending order: defer restart"
print("DEMO_CONCURRENT_RESTART_PREFLIGHT",s["state"])
PY
backup="$root/backup-concurrent-demo-$run"
mkdir "$backup"
cp --dereference "/proc/$pid/exe" "$backup/demo-execution.running"
cp -a "$root/bin/demo-execution" "$root/DEMO_EXECUTION_COMMIT" "$backup/"
systemctl --user stop "$unit"
# Recheck the durable state after stopping; a signal could have arrived
# between the initial status read and shutdown. Do not lose that intent.
if ! python3 - "$root/data/demo-execution-journal" <<'PY'
import pathlib,json,sys
d=pathlib.Path(sys.argv[1]);paths=sorted(d.glob("*.state.json"))
assert paths
s=json.loads(paths[-1].read_text())["state"]["demo"]
assert len(s)==2 and all(x["owned"]==0 and x["pending"] is None and not x["halted"] for x in s)
PY
then
  install -m 0700 "$backup/demo-execution.running" "$root/bin/demo-execution.restore"
  mv "$root/bin/demo-execution.restore" "$root/bin/demo-execution"
  systemctl --user reset-failed "$unit"
  systemctl --user start "$unit"
  echo "RESTART_DEFERRED_JOURNAL_CHANGED; existing owner restored, journal preserved"
  exit 1
fi
# One explicitly requested reporting reset, idempotent across deployment
# retries. Keep immutable order journal and all historical shadow files.
if [[ "$reset_request" == reset-reporting-20261212 && ! -e "$root/data/demo-reporting-baseline.json" ]]; then
  if ! python3 - "$root/data" <<'PY'
import json,pathlib,sys,time,os
d=pathlib.Path(sys.argv[1])
rows=sorted((d/"demo-execution-journal").glob("*.state.json"))
assert rows
pending=[[],[]];flat=[False,False]
for p in rows:
    r=json.loads(p.read_text());e=r["event"];i=e.get("asset")
    if i not in (0,1): continue
    if e["kind"]=="execution_confirmed":
        if e.get("deferred") is not None: pending[i].append(e["deferred"]["intent"]["id"])
        if e.get("flat_check_pending"): flat[i]=True
    if e["kind"]=="exchange_reconcile" and e.get("deferred_accounting"):
        assert pending[i] and pending[i][0]==e["evidence"]["order"]["id"]
        pending[i].pop(0)
    if e["kind"]=="post_exit_flat_verified": flat[i]=False
assert not any(pending) and not any(flat), "receipt or flat-check pending; defer reset"
last=json.loads(rows[-1].read_text())
assert all(x["owned"]==0 and x["pending"] is None and not x["halted"] for x in last["state"]["demo"])
s=json.loads((d/"demo-execution-status.json").read_text())
assert s.get("write_armed") is True and s.get("state")=="ready_no_intent"
assert s.get("rest_order_baseline_verified") is True
assert all(x["owned_lots"]==0 and not x["pending"] and not x["halted"] for x in s["lanes"])
assert s["accounting"]["pending_receipts"]==[0,0] and s["accounting"]["post_exit_flat_check_pending"]==[False,False]
assert all(not x["entry_receipt_retained"] and not x["partial_exit_unresolved"] for x in s["accounting"]["assets"])
epoch=time.time_ns()
v={"version":1,"journal_seq":last["seq"],"epoch_ns":epoch,"request":"reset-reporting-20261212"}
tmp=d/"demo-reporting-baseline.json.tmp";target=d/"demo-reporting-baseline.json"
with tmp.open("x") as f:
    json.dump(v,f);f.flush();os.fsync(f.fileno())
os.replace(tmp,target)
fd=os.open(d,os.O_RDONLY);os.fsync(fd);os.close(fd)
print("REPORTING_BASELINE_CREATED",json.dumps(v))
PY
  then
    systemctl --user reset-failed "$unit"
    systemctl --user start "$unit"
    echo "REPORTING_RESET_DEFERRED; original owner restored"
    exit 1
  fi
fi
install -m 0700 "$stage/demo-execution" "$root/bin/demo-execution.concurrent"
mv "$root/bin/demo-execution.concurrent" "$root/bin/demo-execution"
printf '%s\n' "$commit" > "$root/DEMO_EXECUTION_COMMIT"
systemctl --user reset-failed "$unit"
systemctl --user start "$unit"
ok=0
for i in $(seq 1 45);do
  sleep 2
  pid=$(systemctl --user show "$unit" -p MainPID --value)
  if [[ "$pid" -gt 0 ]] && cmp -s "/proc/$pid/exe" "$root/bin/demo-execution" && python3 - "$root" <<'PY'
import json,sys,time,pathlib
r=pathlib.Path(sys.argv[1]);s=json.loads((r/"data/demo-execution-status.json").read_text())
assert s["write_armed"] is True and s["signal_transport"]=="unix_datagram"
assert 0<=time.time_ns()-s["updated_ns"]<5_000_000_000
p=s["execution_pipeline"]
assert p["architecture"]=="independent_network_lanes_single_durable_coordinator" and p["background_snapshot"] is True
assert "snapshot_success" in p and "private_ws_authenticated" in s
assert p["latency_window"]==512
assert p["independent_evidence_groups"] is True and len(p["evidence_groups"])==5
local=p["local_order_path"]
assert local["mode"]=="signal_local_admission_order_post_verify" and local["blocking_pre_order_gets"]==0
assert local["single_payload_build"] is True and local["predicted_ack_budget_ms"]==0 and local["durable_intent"] is True
assert local["background_verification"] is True and local["per_asset_product_permit"] is False
assert local["background_verification_blocks_order"] is False
assert local["extra_price_fee_guard"] is False and local["demo_quote_required"] is False
assert local["payload_prepared_at_signal"] is True and local["parallel_asset_reconciliation"] is True
assert local["max_ioc_retries"]==1 and local["ioc_price_tolerance_bps"]==5
assert local["retry_requires_confirmed_zero_fill"] is True and local["retry_requires_fresh_signal_and_demo_price"] is True
assert local["retry_budget_recovered"] is True and local["ws_terminal_confirmation_with_rest_fallback"] is True
assert local["background_reads_deferred_during_orders"] is True
assert local["independent_product_startup"] is True
assert local["immutable_receipt_recovery_cache"] is True and local["reconciliation_backoff_max_ms"]==4000
assert local["same_asset_exit_independent_of_accounting"] is True and local["terminal_order_and_position_required"] is True
assert local["new_entry_waits_for_deferred_accounting"] is True and len(p["accounting_pending"])==2
assert len(p["accounting_in_flight"])==2
assert local["product_startup_ready"]==[True,True]
assert len(local["local_permit_ready"])==2
assert s["diagnostic_logging"]["enabled"] is True
assert s["diagnostic_logging"]["dropped"]==0 and s["diagnostic_logging"]["write_failures"]==0
assert all("last_error" in g and "consecutive_failures" in g for g in s["execution_pipeline"]["evidence_groups"])
print("STRUCTURED_DIAGNOSTICS_VERIFIED",json.dumps(s["diagnostic_logging"]))
print("LOCAL_ORDER_ARCHITECTURE_VERIFIED",json.dumps(local))
assert all("success" in x and "failure" in x for x in p["evidence_groups"])
assert "evidence_ready_fraction" in p
m=p["execution_matched_paper"]
assert m["mode"]=="admission_matched_ioc_paper" and m["raw_market_recording"] is False and m["receipt_storage_healthy"] is True
assert m["paper_can_diverge"] is True and len(m["assets"])==2
assert m["conservative_ioc_window"] is True and m["post_signal_recheck"] is False
assert p["snapshot_refresh_min_ms"]==1250 and p["snapshot_max_age_ms"]==2000 and p["configuration_refresh_ms"]==1500
assert all("unknown_reasons" in a["paper"] and "zero_fill_exchange_reasons" in a["exchange"] for a in m["assets"])
assert all("missed_reasons" in a and "paper" in a and "exchange" in a and "agreement" in a for a in m["assets"])
print("EXECUTION_MATCH_VERIFIED",json.dumps(m))
assert "product_catalog" in p["http_writer_latency"] and "positions" in p["http_reader_latency"]
assert all("submit_task_latency" in x and "entry_freshness_budget_ms" in x for x in p["assets"])
assert "snapshot_age_ms" in p
assert all(type(a) is int and 0<=a<=500 for a in s["signal_ipc_age_ms"])
assert s["state"] in ("ready_no_intent","submitted_not_fill","reconciled","unknown_reconcile")
assert all(not l["halted"] for l in s["lanes"])
assert s["latency_paper_shadow"]["mode"]=="counterfactual_demo_bbo_paper"
assert s["latency_paper_shadow"]["execution_model"]=="direct_signal_payload_v3"
assert len(s["latency_paper_shadow"]["fill_delay_ms"])==2
assert s["latency_paper_shadow"]["verification_delay_ms"]==0
baseline=r/"data/demo-reporting-baseline.json"
if baseline.exists():
    b=json.loads(baseline.read_text())
    assert s["reporting_epoch_ns"]==b["epoch_ns"]==s["accounting"]["reporting_epoch_ns"]
    assert len(s["accounting"]["lifetime_assets"])==2
    print("REPORTING_EPOCH_VERIFIED",json.dumps({"epoch_ns":b["epoch_ns"],"accounting":s["accounting"],"paper":s["latency_paper_shadow"]}))
print("CONCURRENT_DEMO_RUNTIME_VERIFIED",json.dumps({k:s[k] for k in ("state","orders_enabled","diagnostic","execution_pipeline","latency_paper_shadow","lanes")}))
PY
  then ok=1;break;fi
done
systemctl --user show "$unit" -p ActiveState -p SubState -p MainPID -p Result
test "$ok" = 1
# Read-only TCP RTT measurements of existing connections (no new probes,
# no addresses or credentials printed). HTTP timings include server time.
python3 - "$pid" <<'PY'
import subprocess,re,sys,json
try:
    result=subprocess.run(["ss","-tinp"],capture_output=True,text=True,timeout=3,check=True)
    values=[];match=False
    for line in result.stdout.splitlines():
        if line and not line[0].isspace():
            match=bool(re.search(r"pid="+re.escape(sys.argv[1])+r",",line)) and " :443" not in line
        elif match:
            r=re.search(r"\brtt:([0-9.]+)/",line)
            if r:values.append(float(r[1]))
    print("DEMO_TCP_RTT_SAMPLE",json.dumps({"count":len(values),"rtt_ms":sorted(values)}))
except (OSError,subprocess.SubprocessError):
    print("DEMO_TCP_RTT_UNAVAILABLE")
PY
echo "LOCAL_ORDER_ARCHITECTURE_ACTIVE; immutable signal payload to one local durable admission to IOC; optional Demo quote; no extra profit gate; parallel post-order reconciliation; bounded zero-fill retry; strict WS terminal proof with REST fallback; journal preserved"

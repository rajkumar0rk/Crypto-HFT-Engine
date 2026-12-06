#!/usr/bin/env bash
# Upgrade only installed HFT services; keep old binary, units and data for rollback.
set -euo pipefail
umask 077
commit="$1"; run="$2"
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
units="$HOME/.config/systemd/user"
package="$HOME/.hft-upgrade-$run.tar.gz"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ -f "$root/DEPLOYED_COMMIT" && -d "$root/data" ]]
[[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -ge 262144 ]]
[[ $(df -Pk "$root"|awk 'NR==2{print $4}') -ge 6291456 ]]
awk -v n="$(nproc)" '{exit !($1 < 2*n)}' /proc/loadavg
stage=$(mktemp -d "$HOME/.hft-upgrade-stage-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
# Short live pilot on the target with accelerated file rotation. Existing collector continues.
mkdir "$stage/pilot"
"$stage/crypto-hft-engine" live-portfolio "$stage/pilot" "$stage/pilot-status.json" 4 16
python3 - "$stage/pilot" "$stage/pilot-status.json" <<'PY'
import json,pathlib,sys
s=json.load(open(sys.argv[2]))
files=sorted(pathlib.Path(sys.argv[1]).glob("live/*/*.ready/raw.ticks"))
assert s["mode"]=="continuous_tick_paper" and s["state"]=="stopped"
assert s["all_venues_received"] and len(s["strategies"])==21 and s["events"]>0
assert len(files)>=2
headers=[p.open("rb").read(16) for p in files]
assert len(set(headers))==1
print("TARGET PILOT:",json.dumps({k:s[k] for k in ["events","quotes","disconnects","evaluation_p95_ns_upper","ingress_p95_ns_upper"]}),"segments",len(files))
PY
backup="$root/backup-before-live-$run"
mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/public/index.html" "$root/DEPLOYED_COMMIT" "$backup/"
if [[ -f "$root/public/status.json" ]]; then cp -a "$root/public/status.json" "$backup/status.json"; fi
for u in collector worker; do cp -a "$units/crypto-hft-engine-$u.service" "$backup/"; done
rollback(){
  echo "Upgrade validation failed; restoring previous HFT release (history preserved)."
  systemctl --user stop crypto-hft-engine-collector.service crypto-hft-engine-worker.service || true
  install -m 0755 "$backup/crypto-hft-engine" "$root/bin/crypto-hft-engine"
  install -m 0644 "$backup/index.html" "$root/public/index.html"
  cp "$backup/DEPLOYED_COMMIT" "$root/DEPLOYED_COMMIT"
  if [[ -f "$backup/status.json" ]]; then cp "$backup/status.json" "$root/public/status.json"; fi
  for u in collector worker; do cp "$backup/crypto-hft-engine-$u.service" "$units/"; done
  systemctl --user daemon-reload
  systemctl --user start crypto-hft-engine-collector.service crypto-hft-engine-worker.service || true
}
systemctl --user stop crypto-hft-engine-collector.service crypto-hft-engine-worker.service
# Once stopped, all failed upgrades roll back only these two units.
trap 'rollback; rm -rf "$stage"; rm -f "$package"' ERR
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine"
install -m 0755 "$stage/live.sh" "$stage/archive.sh" "$root/bin/"
install -m 0644 "$stage/index.html" "$root/public/index.html"
for u in collector worker; do install -m 0644 "$stage/crypto-hft-engine-$u.service" "$units/"; done
mv "$stage/pilot" "$root/data/upgrade-pilot-$run"
printf '%s\n' "$commit" >"$root/DEPLOYED_COMMIT"
systemctl --user daemon-reload
systemctl --user start crypto-hft-engine-collector.service crypto-hft-engine-worker.service
for i in $(seq 1 12); do
  sleep 3
  if python3 - "$root/public/status.json" <<'PY'
import json,sys
s=json.load(open(sys.argv[1]))
assert s["mode"]=="continuous_tick_paper" and s["state"]=="running"
assert s["all_venues_received"] and s["all_venues_fresh"]
assert len(s["strategies"])==21 and s["events"]>100
print("LIVE PORTFOLIO:",json.dumps({k:s[k] for k in ["session","events","quotes","disconnects","evaluation_p95_ns_upper","ingress_p95_ns_upper"]}))
PY
  then break; fi
  if [[ "$i" == 12 ]]; then false; fi
done
for u in collector worker dashboard; do systemctl --user is-active "crypto-hft-engine-$u.service"; done
curl -fsS --max-time 5 http://127.0.0.1:18765/status.json >/dev/null
echo "Continuous live portfolio installed; original replay history preserved."
trap - ERR

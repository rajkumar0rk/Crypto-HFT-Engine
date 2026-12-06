#!/usr/bin/env bash
# First deployment only; no sudo, no changes to other project units.
set -euo pipefail
umask 077
commit="$1"; run="$2"
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
units="$HOME/.config/systemd/user"
package="$HOME/.hft-deploy-$run.tar.gz"
[[ "$(hostname -s)" == delta-demo-trading ]] || { echo "Wrong target hostname"; exit 1; }
[[ "$(uname -m)" == x86_64 ]] || { echo "Wrong architecture"; exit 1; }
[[ "$(loginctl show-user "$(id -un)" -p Linger --value)" == yes ]] || { echo "User linger disabled"; exit 1; }
[[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -ge 393216 ]] || { echo "Insufficient available RAM"; exit 1; }
[[ $(df -Pk "$HOME" | awk 'NR==2{print $4}') -ge 12582912 ]] || { echo "Insufficient free disk"; exit 1; }
awk -v n="$(nproc)" '{exit !($1 < 2*n)}' /proc/loadavg || { echo "High VPS load; deployment refused"; exit 1; }
for u in crypto-hft-engine-collector crypto-hft-engine-worker crypto-hft-engine-dashboard; do
  [[ ! -e "$units/$u.service" ]] || { echo "Existing HFT unit $u; refusing overwrite"; exit 1; }
  if systemctl --user is-active --quiet "$u.service"; then echo "Existing HFT service"; exit 1; fi
done
[[ ! -e "$root" ]] || { echo "Existing HFT directory; refusing overwrite"; exit 1; }
python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",18765)); s.close()'
stage=$(mktemp -d "$HOME/.hft-stage-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
mkdir "$stage/pilot"
# Real public-feed pilot before service installation. Save the data and result.
"$stage/crypto-hft-engine" raw-capture "$stage/pilot/raw.ticks" 20 | tee "$stage/pilot/capture.log"
"$stage/crypto-hft-engine" raw-to-l1 "$stage/pilot/raw.ticks" "$stage/pilot/quotes.ticks"
"$stage/crypto-hft-engine" replay "$stage/pilot/quotes.ticks" 2>&1 | tee "$stage/pilot/coverage.log"
python3 - "$stage/pilot/coverage.log" <<'PY'
import re,sys
s=open(sys.argv[1]).read()
a=re.findall(r'quotes\(delta/binance/bybit\)=\[(\d+), (\d+), (\d+)\]',s)
if not a or min(map(int,a[-1]))<=0:
    raise SystemExit("Pilot failed: missing live quote coverage")
print("Pilot verified Delta/Binance/Bybit quote counts:",a[-1])
PY
"$stage/crypto-hft-engine" raw-paper "$stage/pilot/raw.ticks" | tee "$stage/pilot/paper.log"
mkdir -p "$root/bin" "$root/public" "$root/data/sessions" "$units"
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/"
install -m 0755 "$stage/capture.sh" "$stage/analyze.sh" "$root/bin/"
install -m 0644 "$stage/summarize.py" "$root/bin/"
install -m 0644 "$stage/index.html" "$root/public/"
printf '%s\n' "$commit" >"$root/DEPLOYED_COMMIT"
mv "$stage/pilot" "$root/data/pilot"
for u in crypto-hft-engine-collector crypto-hft-engine-worker crypto-hft-engine-dashboard; do
  install -m 0644 "$stage/$u.service" "$units/"
done
systemctl --user daemon-reload
# Stop only newly installed project services if startup or verification fails.
rollback() {
  echo "Startup validation failed; stopping only HFT project units; data preserved."
  systemctl --user disable --now crypto-hft-engine-collector.service crypto-hft-engine-worker.service crypto-hft-engine-dashboard.service || true
}
if ! systemctl --user enable --now crypto-hft-engine-collector.service crypto-hft-engine-worker.service crypto-hft-engine-dashboard.service; then rollback; exit 1; fi
sleep 8
for u in crypto-hft-engine-collector crypto-hft-engine-worker crypto-hft-engine-dashboard; do
  if ! systemctl --user is-active --quiet "$u.service"; then rollback; exit 1; fi
  printf '%s: ' "$u"; systemctl --user is-active "$u.service"
done
curl -fsS --max-time 5 http://127.0.0.1:18765/ >/dev/null || { rollback; exit 1; }
echo "Deployment installed; public pilot and services verified. No real orders."

#!/usr/bin/env bash
# One production-public data stream; no credentials or orders.
set -euo pipefail
umask 077
root="$HOME/.local/share/crypto-hft-engine"
data="$root/data"
mkdir -p "$data/sessions"
budget=8388608 # 8 GiB of data; do not delete old sessions
reserve=1048576 # space for raw segment and compression workspace
minfree=4194304
trap 'exit 0' TERM INT
while true; do
  used=$(du -sk "$data" | awk '{print $1}')
  free=$(df -Pk "$data" | awk 'NR==2{print $4}')
  available=$(awk '/MemAvailable:/{print $2}' /proc/meminfo)
  cpus=$(nproc)
  if (( used + reserve > budget || free < minfree + reserve )); then
    echo "Storage safety limit reached; collector stopped, historical data retained."
    exit 0
  fi
  if (( available < 196608 )) || ! awk -v n="$cpus" '{exit !($1 < 2*n)}' /proc/loadavg; then
    echo "Resource guard: waiting for available RAM/load"
    sleep 30
    continue
  fi
  dir=$(mktemp -d "$data/sessions/$(date -u +%Y%m%dT%H%M%S)-XXXXXX.partial")
  if "$root/bin/crypto-hft-engine" raw-capture "$dir/raw.ticks" 120 >"$dir/capture.log" 2>&1; then
    cat "$dir/capture.log"
    mv "$dir" "${dir%.partial}.ready"
  else
    echo "Raw session failed; original data preserved"
    cat "$dir/capture.log"
    mv "$dir" "${dir%.partial}.capture-failed"
    exit 1
  fi
done

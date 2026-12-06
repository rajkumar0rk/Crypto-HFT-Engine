#!/usr/bin/env bash
set -euo pipefail
umask 077
root="$HOME/.local/share/crypto-hft-engine/data"
# Only completed live journals; never re-run old strategies or overwrite live status.
shopt -s nullglob
while true; do
  for dir in "$root"/live/live-*/*.ready; do
    [[ -d "$dir" && -f "$dir/raw.ticks" ]] || continue
    [[ $(df -Pk "$root"|awk 'NR==2{print $4}') -gt 4456448 ]] || break
    before=$(sha256sum "$dir/raw.ticks"|awk '{print $1}')
    gzip -1 -c "$dir/raw.ticks" > "$dir/raw.ticks.gz.tmp"
    gzip -t "$dir/raw.ticks.gz.tmp"
    after=$(gzip -dc "$dir/raw.ticks.gz.tmp"|sha256sum|awk '{print $1}')
    [[ "$before" == "$after" ]] || exit 1
    mv "$dir/raw.ticks.gz.tmp" "$dir/raw.ticks.gz"
    printf '%s  raw.ticks\n' "$before" > "$dir/raw.sha256"
    rm "$dir/raw.ticks"
    mv "$dir" "${dir%.ready}.done"
    echo "Archived continuous journal $(basename "$dir")"
  done
  sleep 10
done

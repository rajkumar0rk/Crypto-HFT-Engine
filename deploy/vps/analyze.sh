#!/usr/bin/env bash
# Process identical captured segments sequentially. No live orders.
set -euo pipefail
umask 077
root="$HOME/.local/share/crypto-hft-engine"
data="$root/data"
bin="$root/bin/crypto-hft-engine"
mkdir -p "$data/sessions" "$root/public"
export LC_ALL=C HFT_CAPITAL_USD=100 HFT_LOTS=1 HFT_LATENCY_MS=100 HFT_SLIP_PPM=50 HFT_FEE_PPM=1180
unset HFT_USDT_USD HFT_MAKER_FEE_PPM HFT_TESTNET_WRITE HFT_TESTNET_API_KEY HFT_TESTNET_API_SECRET
run_segment() {
  local dir="$1" s
  # If interrupted after compression, use the verified archive without destroying it.
  if [[ ! -f "$dir/raw.ticks" && -f "$dir/raw.ticks.gz" ]]; then
    gzip -dc "$dir/raw.ticks.gz" >"$dir/raw.restore.tmp" || return 1
    mv "$dir/raw.restore.tmp" "$dir/raw.ticks" || return 1
  fi
  [[ -s "$dir/raw.ticks" ]] || return 1
  : >"$dir/results.tmp" || return 1
  "$bin" raw-to-l1 "$dir/raw.ticks" "$dir/derived-$$.ticks" >"$dir/coverage.tmp" 2>&1 || return 1
  "$bin" replay "$dir/derived-$$.ticks" >>"$dir/coverage.tmp" 2>&1 || return 1
  rm -f "$dir/derived-$$.ticks" # derived data only; original retained
  for s in convergence consensus imbalance microprice orderflow momentum leadlag spread-reversion trade-leadlag spot-basis; do
    echo "MODE $s taker" >>"$dir/results.tmp"
    HFT_STRATEGY="$s" "$bin" raw-paper "$dir/raw.ticks" >>"$dir/results.tmp" 2>&1 || return 1
    echo "MODE $s maker-entry" >>"$dir/results.tmp"
    HFT_STRATEGY="$s" HFT_MAKER_FEE_PPM=236 "$bin" raw-paper "$dir/raw.ticks" >>"$dir/results.tmp" 2>&1 || return 1
  done
  echo "MODE market-making two-sided" >>"$dir/results.tmp"
  HFT_STRATEGY=market-making HFT_MAKER_FEE_PPM=236 HFT_CAPITAL_USD=200 "$bin" raw-paper "$dir/raw.ticks" >>"$dir/results.tmp" 2>&1 || return 1
  mv "$dir/results.tmp" "$dir/results.txt" || return 1
  mv "$dir/coverage.tmp" "$dir/coverage.txt" || return 1
  # Lossless compression: verify byte identity before replacing uncompressed file.
  local before after
  before=$(sha256sum "$dir/raw.ticks" | awk '{print $1}') || return 1
  gzip -1 -c "$dir/raw.ticks" >"$dir/raw.ticks.gz.tmp" || return 1
  gzip -t "$dir/raw.ticks.gz.tmp" || return 1
  after=$(gzip -dc "$dir/raw.ticks.gz.tmp" | sha256sum | awk '{print $1}') || return 1
  [[ "$before" == "$after" ]] || return 1
  mv "$dir/raw.ticks.gz.tmp" "$dir/raw.ticks.gz" || return 1
  printf '%s  raw.ticks\n' "$before" >"$dir/raw.sha256" || return 1
  rm "$dir/raw.ticks" || return 1
  python3 "$root/bin/summarize.py" "$dir" "$root/public/status.json" || return 1
}
while true; do
  dir=""
  for candidate in "$data/sessions/"*.ready; do
    [[ -d "$candidate" ]] || continue
    dir="$candidate"; break
  done
  if [[ -z "$dir" ]]; then sleep 5; continue; fi
  if [[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -lt 196608 ]]; then sleep 15; continue; fi
  if run_segment "$dir"; then
    mv "$dir" "${dir%.ready}.done"
    echo "Completed 21 independent paper replays: $(basename "${dir%.ready}")"
  else
    mv "$dir" "${dir%.ready}.analysis-failed"
    echo "Analysis failed; data retained: $(basename "${dir%.ready}")"
  fi
done

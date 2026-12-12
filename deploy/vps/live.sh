#!/usr/bin/env bash
set -euo pipefail
umask 077
root="$HOME/.local/share/crypto-hft-engine"
export HFT_CAPITAL_USD=100 HFT_LOTS=1 HFT_LATENCY_MS=100 HFT_SLIP_PPM=50 HFT_FEE_PPM=1180 HFT_DATA_BUDGET_KIB=16777216 HFT_RETIRE_EXPERIMENTS=1 HFT_RECORD_RAW_TICKS=0 HFT_FORWARD_PAPER=1 HFT_PRUNE_S9_ONCE=1
unset HFT_USDT_USD HFT_MAKER_FEE_PPM HFT_TESTNET_WRITE HFT_TESTNET_API_KEY HFT_TESTNET_API_SECRET
exec flock --no-fork -n "$root/data/portfolio.lock" "$root/bin/crypto-hft-engine" live-portfolio "$root/data" "$root/public/status.json" 120

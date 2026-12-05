#!/bin/sh
# Read-only rotating collector. Never deletes historical data.
set -eu
root=${HFT_DATA_DIR:-/var/lib/crypto-hft}
max_kib=${HFT_MAX_KIB:-524288}
min_free=${HFT_MIN_FREE_KIB:-1048576}
records=${HFT_SEGMENT_RECORDS:-1000000}
case "$max_kib:$min_free:$records" in *[!0-9:]*) exit 1;; esac
[ "$records" -gt 0 ] && [ "$records" -le 10000000 ] || exit 1
segment=$(( (records * 58 + 16 + 1023) / 1024 + 256 ))
mkdir -p "$root"
while :; do
    used=$(du -sk "$root" | awk '{print $1}')
    free=$(df -Pk "$root" | awk 'NR==2 {print $4}')
    if [ "$((used+segment))" -gt "$max_kib" ] || [ "$free" -lt "$((min_free+segment))" ]; then
        echo "Storage safety limit reached; stopping without deleting data."
        exit 0
    fi
    dir=$(mktemp -d "$root/session-$(date -u +%Y%m%dT%H%M%S)-XXXXXX")
    HFT_STATUS_PATH="$root/status.json" /usr/local/bin/crypto-hft-engine capture "$dir/quotes.ticks" "$records"
done

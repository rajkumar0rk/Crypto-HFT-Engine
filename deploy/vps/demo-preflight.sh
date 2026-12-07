#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1";run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-demo-preflight-$run.tar.gz"
[[ -d "$root/bin" ]]
stage=$(mktemp -d "$HOME/.hft-demo-preflight-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
# Help is credential-free and cannot submit any request.
"$stage/demo-preflight" --help
install -m 0700 "$stage/demo-preflight" "$root/bin/demo-preflight.new"
mv "$root/bin/demo-preflight.new" "$root/bin/demo-preflight"
printf '%s\n' "$commit" > "$root/DEMO_PREFLIGHT_COMMIT"
echo "DEMO_PREFLIGHT_BINARY_INSTALLED: no authenticated requests, services unchanged"

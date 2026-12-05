#!/bin/sh
# Run from an extracted CI artifact on Linux x86_64, as root.
# Installs but deliberately does not start the service.
set -eu
[ "$(id -u)" = 0 ] || { echo "Run as root"; exit 1; }
[ "$(uname -m)" = x86_64 ] || { echo "Artifact requires x86_64"; exit 1; }
cd "$(dirname "$0")"
sha256sum -c SHA256SUMS
install -m 0755 crypto-hft-engine /usr/local/bin/crypto-hft-engine.new
mv /usr/local/bin/crypto-hft-engine.new /usr/local/bin/crypto-hft-engine
install -m 0755 capture-loop.sh /usr/local/bin/crypto-hft-capture-loop
install -m 0644 crypto-hft.service /etc/systemd/system/crypto-hft.service
systemctl daemon-reload
echo "Installed only. Review disk budget and feed access, then explicitly start crypto-hft.service."

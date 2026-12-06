#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
commit="$1"; run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$(uname -m)" == x86_64 ]]
[[ "$commit" =~ ^[a-f0-9]{40}$ && "$run" =~ ^[0-9]+$ ]]
root="$HOME/.local/share/crypto-hft-engine"
package="$HOME/.hft-crossimpact-$run.tar.gz"
[[ -f "$root/DEPLOYED_COMMIT" && -f "$root/data/portfolio-checkpoint.json" ]]
[[ $(awk '/MemAvailable:/{print $2}' /proc/meminfo) -ge 196608 ]]
stage=$(mktemp -d "$HOME/.hft-crossimpact-XXXXXX")
trap 'rm -rf "$stage"; rm -f "$package"' EXIT
tar -xzf "$package" -C "$stage"
(cd "$stage" && sha256sum -c SHA256SUMS)
# Ensure no pre-existing approved file could activate an unreviewed model.
[[ ! -e "$root/data/crossimpact-approved.json" ]]
backup="$root/backup-before-crossimpact-$run"
mkdir "$backup"
cp -a "$root/bin/crypto-hft-engine" "$root/bin/live.sh" "$root/public/index.html" "$root/DEPLOYED_COMMIT" "$backup/"
systemctl --user stop crypto-hft-engine-collector.service
cp -a "$root/public/status.json" "$backup/retired-original-status.json"
cp -a "$root/data/portfolio-checkpoint.json" "$backup/retired-original-checkpoint.json"
# No fallback to the old entry-enabled binary, even on failure.
install -m 0755 "$stage/crypto-hft-engine" "$root/bin/crypto-hft-engine"
install -m 0755 "$stage/live.sh" "$root/bin/live.sh"
install -m 0644 "$stage/index.html" "$root/public/index.html"
printf '%s\n' "$commit" >"$root/DEPLOYED_COMMIT"
systemctl --user reset-failed crypto-hft-engine-collector.service || true
systemctl --user start crypto-hft-engine-collector.service
for n in $(seq 1 40); do
  sleep 2
  if python3 - "$root/public/status.json" "$backup/retired-original-status.json" <<'PY'
import json,sys
s,old=[json.load(open(p)) for p in sys.argv[1:]]
assert s["state"]=="running" and s["all_venues_fresh"]
assert s["anchor_ns"]==old["anchor_ns"] and s["events"]>=old["events"]
assert s["retired_configurations"]==21 and s["active_paper_configurations"]==0
assert len(s["strategies"])==1 and s["strategies"][0]["state"]=="awaiting-validation"
assert all(x["halted"] for x in s["retired_strategies"])
assert all(x["entries"]==y["entries"] for x,y in zip(s["retired_strategies"],old.get("retired_strategies") or old["strategies"]))
print("RETIREMENT_VERIFIED",json.dumps({k:s[k] for k in ["events","quotes","retired_configurations","active_paper_configurations","strategies"]}))
PY
  then break;fi
  if [[ "$n" == 40 ]]; then systemctl --user stop crypto-hft-engine-collector.service || true; journalctl --user -u crypto-hft-engine-collector.service -n 25 --no-pager;exit 4;fi
done
for u in collector worker dashboard; do systemctl --user is-active "crypto-hft-engine-$u.service"; done
curl -fsS --max-time 5 http://127.0.0.1:18765/status.json >/dev/null
echo "Retired historical lanes; candidate gated; collection still live."

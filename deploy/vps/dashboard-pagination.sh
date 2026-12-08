#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
run="$1"
[[ "$run" =~ ^[0-9]+$ && "$(hostname -s)" == delta-demo-trading ]]
root="$HOME/.local/share/crypto-hft-engine"
unit=crypto-hft-engine-dashboard.service
units="$HOME/.config/systemd/user"
stage=$(mktemp -d)
trap 'rm -rf "$stage";rm -f "$HOME/.hft-pagination-$run.tar.gz"' EXIT
tar -xzf "$HOME/.hft-pagination-$run.tar.gz" -C "$stage"
test -f "$root/data/native-paper/active"
collector=$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)
demo=$(systemctl --user show crypto-hft-engine-demo-execution.service -p MainPID --value)
backup="$root/dashboard-backups/pagination-$run"
mkdir -p "$backup"
cp -a "$root/bin/leadlag-dashboard-export.py" "$root/public/index.html" "$units/$unit" "$backup/"
for f in paper_history.py dashboard_server.py;do
  install -m 0600 "$stage/$f" "$root/bin/$f.new";mv "$root/bin/$f.new" "$root/bin/$f"
done
# Build index before changing any public response.
PYTHONPATH="$root/bin" python3 - "$root" <<'PY'
import sys
from pathlib import Path
from paper_history import refresh,page
root=Path(sys.argv[1]);counts=refresh(root);p=page(root)
assert p["total"]==sum(counts.values()) and len(p["trades"])<=10
print("INDEX_READY",counts)
PY
rollback(){
  echo "Dashboard verification failed; restoring previous dashboard files"
  cp -a "$backup/leadlag-dashboard-export.py" "$root/bin/leadlag-dashboard-export.py"
  cp -a "$backup/index.html" "$root/public/index.html"
  cp -a "$backup/$unit" "$units/$unit"
  systemctl --user daemon-reload
  systemctl --user restart "$unit" || true
  systemctl --user start crypto-hft-engine-leadlag-dashboard.service || true
}
trap 'rollback;rm -rf "$stage";rm -f "$HOME/.hft-pagination-$run.tar.gz"' ERR
install -m 0700 "$stage/dashboard_export.py" "$root/bin/leadlag-dashboard-export.py.new"
mv "$root/bin/leadlag-dashboard-export.py.new" "$root/bin/leadlag-dashboard-export.py"
install -m 0644 "$stage/$unit" "$units/$unit"
systemctl --user daemon-reload
systemctl --user restart "$unit"
systemctl --user start crypto-hft-engine-leadlag-dashboard.service
install -m 0644 "$stage/index.html" "$root/public/index.html.new"
mv "$root/public/index.html.new" "$root/public/index.html"
# Same allowlisted URL /leadlag.json, only query parameters change.
python3 - <<'PY'
import json,urllib.request
base="http://127.0.0.1:18765/"
def get(path):
    with urllib.request.urlopen(base+path,timeout=5) as f:return json.load(f)
s=get("leadlag.json")
assert all("history" not in a for a in s["strategies"])
t=get("status.json")
assert all("native_history" not in a for a in t["native_leadlag"]["paper_shadow"]["assets"])
for a in ("ALL","BTC","ETH"):
    p=get("leadlag.json?history=1&asset="+a+"&page=1&size=10")
    q=get("leadlag.json?history=1&asset="+a+"&page=2&size=10&snapshot="+str(p["snapshot"]))
    assert p["total"]==q["total"] and len(p["trades"])<=10 and len(q["trades"])<=10
    assert not ({(t["asset"],t["id"]) for t in p["trades"]}&{(t["asset"],t["id"]) for t in q["trades"]})
    print("PAGINATION_VERIFIED",a,"total",p["total"],"first",len(p["trades"]),"second",len(q["trades"]))
PY
test "$collector" = "$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)"
test "$demo" = "$(systemctl --user show crypto-hft-engine-demo-execution.service -p MainPID --value)"
echo "PAPER_PAGINATION_DEPLOYED; trading processes unchanged"
trap - ERR

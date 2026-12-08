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
  systemctl --user show "$unit" -p ActiveState -p SubState -p Result -p ExecMainStatus -p MainPID || true
  journalctl --user -u "$unit" -n 25 --no-pager -o cat || true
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
systemctl --user reset-failed "$unit"
systemctl --user restart "$unit"
# Type=simple returns before Python has bound the socket. Allow for CPU quota and restart delay.
ready=0
for attempt in $(seq 1 30); do
  if curl -fsS --max-time 3 "http://127.0.0.1:18765/leadlag.json?history=1&asset=ALL&page=1&size=10" | python3 -c 'import json,sys;s=json.load(sys.stdin);assert isinstance(s["trades"],list) and s["page"]==1'; then ready=1;break;fi
  sleep 2
done
[[ "$ready" == 1 ]]
systemctl --user start crypto-hft-engine-leadlag-dashboard.service
# Same allowlisted URL /leadlag.json, only query parameters change.
python3 - <<'PY'
import json,urllib.request
base="http://127.0.0.1:18765/"
def get(path):
    with urllib.request.urlopen(base+path,timeout=5) as f:return json.load(f)
s=get("leadlag.json")
assert all("history" not in a for a in s["strategies"])
t=get("status.json")
assert all("native_history" not in a for a in t.get("native_leadlag",{}).get("paper_shadow",{}).get("assets",[]))
for a in ("ALL","BTC","ETH"):
    p=get("leadlag.json?history=1&asset="+a+"&page=1&size=10")
    q=get("leadlag.json?history=1&asset="+a+"&page=2&size=10&snapshot="+str(p["snapshot"]))
    assert p["total"]==q["total"] and len(p["trades"])<=10 and len(q["trades"])<=10
    assert not ({(t["asset"],t["id"]) for t in p["trades"]}&{(t["asset"],t["id"]) for t in q["trades"]})
    print("PAGINATION_VERIFIED",a,"total",p["total"],"first",len(p["trades"]),"second",len(q["trades"]))
PY
# Verify through the existing authenticated HTTPS reverse proxy as well.
sudo -n cat /etc/caddy/hft-dashboard-login.txt | python3 -c 'import sys,json;d=dict(x.strip().split("=",1) for x in sys.stdin if "=" in x);print("user = "+json.dumps(d["username"]+":"+d["password"]))' >"$stage/auth"
ip=$(sudo -n cat /etc/caddy/Caddyfile | python3 -c 'import re,sys,ipaddress;m=re.search(r"(?m)^https://([0-9.]+)\s*\{",sys.stdin.read());assert m;print(ipaddress.ip_address(m.group(1)))')
url="https://$ip/leadlag.json?history=1&asset=ALL&page=1&size=25"
[[ "$(curl -sS --max-time 5 --resolve "$ip:443:127.0.0.1" -o /dev/null -w '%{http_code}' "$url")" == 401 ]]
curl -fsS --max-time 10 --config "$stage/auth" --resolve "$ip:443:127.0.0.1" "$url" | python3 -c 'import json,sys;s=json.load(sys.stdin);assert s["page"]==1 and s["page_size"]==25 and len(s["trades"])<=25;print("HTTPS_PAGINATION_VERIFIED",s["total"],len(s["trades"]))'
# Publish UI only after the correct backend is reachable.
install -m 0644 "$stage/index.html" "$root/public/index.html.new"
mv "$root/public/index.html.new" "$root/public/index.html"
test "$collector" = "$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)"
test "$demo" = "$(systemctl --user show crypto-hft-engine-demo-execution.service -p MainPID --value)"
echo "PAPER_PAGINATION_DEPLOYED; trading processes unchanged"
trap - ERR

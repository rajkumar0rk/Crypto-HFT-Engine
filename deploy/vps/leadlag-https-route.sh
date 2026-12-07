#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
run="$1"
[[ "$run" =~ ^[0-9]+$ && "$(hostname -s)" == delta-demo-trading ]]
root="$HOME/.local/share/crypto-hft-engine"
conf=/etc/caddy/Caddyfile
d=$(mktemp -d)
trap 'rm -rf "$d"' EXIT
sudo -n cat "$conf" >"$d/original"
sudo -n cat /etc/caddy/hft-dashboard-login.txt | python3 -c 'import json,sys;d=dict(x.strip().split("=",1) for x in sys.stdin if "=" in x);print("user = "+json.dumps(d["username"]+":"+d["password"]))' >"$d/auth"
ip=$(python3 - "$d/original" "$d/new" <<'PY'
import pathlib,re,sys,ipaddress
s=pathlib.Path(sys.argv[1]).read_text()
assert s.count("# Managed: Crypto HFT public read-only dashboard")==1
assert s.count("reverse_proxy 127.0.0.1:18765")==1
assert "basic_auth {" in s and "method GET HEAD" in s and "respond 404" in s
m=re.search(r"(?m)^https://([0-9.]+)\s*\{",s)
assert m and ipaddress.ip_address(m.group(1)).is_global
a="path / /index.html /status.json";b=a+" /leadlag.json"
if b not in s:
    assert s.count(a)==1
    s=s.replace(a,b)
pathlib.Path(sys.argv[2]).write_text(s)
print(m.group(1))
PY
)
pid=$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)
llpid=$(systemctl --user show crypto-hft-engine-leadlag-paper.service -p MainPID --value)
curl -fsS --max-time 5 http://127.0.0.1:18765/leadlag.json | python3 -c 'import json,sys;s=json.load(sys.stdin);assert len(s["strategies"])==2'
auth=(--config "$d/auth" --resolve "$ip:443:127.0.0.1")
echo "BEFORE_AUTH_HTTPS_STATUS $(curl -sS --max-time 5 "${auth[@]}" -o /dev/null -w '%{http_code}' "https://$ip/leadlag.json")"
if ! cmp -s "$d/original" "$d/new"; then
  sudo -n caddy validate --config "$d/new" --adapter caddyfile >/dev/null 2>&1
  backup="/etc/caddy/Caddyfile.before-leadlag-$run"
  sudo -n cp -p "$conf" "$backup"
  rollback(){ sudo -n cp -p "$backup" "$conf"; sudo -n systemctl restart caddy.service; }
  trap 'rollback; rm -rf "$d"' ERR
  sudo -n install -o root -g caddy -m 0640 "$d/new" "$conf"
  sudo -n systemctl restart caddy.service
fi
ok=0
for n in $(seq 1 10); do
  if curl -fsS --max-time 5 "${auth[@]}" "https://$ip/leadlag.json" >"$d/report"; then ok=1;break;fi
  sleep 2
done
[[ "$ok" == 1 ]]
[[ "$(curl -sS --max-time 5 --resolve "$ip:443:127.0.0.1" -o /dev/null -w '%{http_code}' "https://$ip/leadlag.json")" == 401 ]]
[[ "$(curl -sS --max-time 5 "${auth[@]}" -o /dev/null -w '%{http_code}' "https://$ip/not-allowed")" == 404 ]]
curl -fsS --max-time 5 "${auth[@]}" "https://$ip/status.json" | python3 -c 'import json,sys;assert json.load(sys.stdin)["mode"]=="continuous_tick_paper"'
python3 - "$d/report" <<'PY'
import json,sys,time
s=json.load(open(sys.argv[1]))
assert time.time()-s["updated_ms"]/1000<20
assert len(s["strategies"])==2 and not s["actual_order_submission_enabled"]
for x in s["strategies"]:
    assert isinstance(x["history"],list)
    print("HTTPS_PAPER_HISTORY",json.dumps({k:x[k] for k in ["asset","paper_state","closed","closed_net_usd","history"]}))
PY
[[ "$pid" == "$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)" ]]
[[ "$llpid" == "$(systemctl --user show crypto-hft-engine-leadlag-paper.service -p MainPID --value)" ]]
echo "HTTPS_VERIFIED: authenticated leadlag.json available; anonymous 401; unrelated paths 404; paper processes unchanged"
trap - ERR

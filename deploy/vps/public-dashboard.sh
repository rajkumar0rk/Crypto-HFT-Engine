#!/usr/bin/env bash
# Reuse retired Delta dashboard's existing authenticated HTTPS endpoint.
set -Eeuo pipefail
umask 077
ip="$1"; run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$run" =~ ^[0-9]+$ ]]
python3 - "$ip" <<'PY'
import ipaddress,sys
a=ipaddress.ip_address(sys.argv[1])
assert a.version==4 and a.is_global
PY
root="$HOME/.local/share/crypto-hft-engine"
conf=/etc/caddy/Caddyfile
sudo -n true
systemctl --user is-active --quiet crypto-hft-engine-collector.service
systemctl --user is-active --quiet crypto-hft-engine-dashboard.service
curl -fsS --max-time 5 http://127.0.0.1:18765/status.json | python3 -c 'import json,sys;s=json.load(sys.stdin);assert s["mode"]=="continuous_tick_paper"'
pid=$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)
# Do not take over an active old dashboard.
if systemctl --user is-active --quiet delta-algo-demo-dashboard.service || ss -Hltn 'sport = :8765' | grep -q .; then
  echo "Old dashboard still listening; refusing replacement"; exit 2
fi
command -v caddy >/dev/null || { echo "Existing Caddy installation absent"; exit 2; }
sudo -n test -f "$conf" || { echo "Existing Caddy configuration absent"; exit 2; }
d=$(mktemp -d)
trap 'rm -rf "$d"' EXIT
sudo -n cat "$conf" >"$d/original"
# Validate the exact old managed configuration, never print auth hashes.
python3 - "$d/original" "$d/new" "$ip" <<'PY'
import pathlib,re,sys
p,q,ip=sys.argv[1:]
s=pathlib.Path(p).read_text()
assert s.count("# Managed: Delta Demo public read-only dashboard")==1, "Unrecognized Caddy ownership"
assert s.count("reverse_proxy 127.0.0.1:8765")==1, "Unrecognized upstream"
assert len(re.findall(r"(?m)^\s*reverse_proxy\b",s))==1
assert re.search(r"(?m)^https://"+re.escape(ip)+r"\s*\{",s), "HTTPS site does not match deployment IP"
assert "basic_auth {" in s and "profile shortlived" in s, "Existing authentication or TLS profile absent"
assert not re.search(r"(?m)^\s*(import|handle|handle_path|route)\b",s), "Unexpected routing config"
s=s.replace("# Managed: Delta Demo public read-only dashboard","# Managed: Crypto HFT public read-only dashboard")
s=s.replace("reverse_proxy 127.0.0.1:8765","reverse_proxy 127.0.0.1:18765")
pathlib.Path(q).write_text(s)
PY
# Preserve previous existing credentials, TLS, and firewall settings.
sudo -n caddy validate --config "$d/new" --adapter caddyfile >/dev/null 2>&1 || { echo "Caddy config validation failed"; exit 3; }
# No other HTTP service may own these ports.
if ss -Hltn '( sport = :80 or sport = :443 )' | grep -q .; then
  systemctl is-active --quiet caddy.service || { echo "HTTP port occupied by another service"; exit 3; }
fi
backup="/etc/caddy/Caddyfile.before-hft-$run"
sudo -n cp -p "$conf" "$backup"
was_active=$(systemctl is-active caddy.service || true)
was_enabled=$(systemctl is-enabled caddy.service || true)
rollback(){
  echo "HTTPS verification failed; restoring old Caddy configuration"
  sudo -n cp -p "$backup" "$conf"
  if [[ "$was_active" == active ]]; then sudo -n systemctl restart caddy.service || true; else sudo -n systemctl stop caddy.service || true; fi
  if [[ "$was_enabled" != enabled ]]; then sudo -n systemctl disable caddy.service || true; fi
}
trap 'rollback; rm -rf "$d"' ERR
sudo -n install -o root -g caddy -m 0640 "$d/new" "$conf"
sudo -n systemctl enable caddy.service >/dev/null
sudo -n systemctl restart caddy.service
# Never bypass certificate validation. Verify existing login without printing secrets.
sudo -n test -f /etc/caddy/delta-demo-dashboard-login.txt
sudo -n cat /etc/caddy/delta-demo-dashboard-login.txt | python3 -c 'import sys,json;d=dict(x.strip().split("=",1) for x in sys.stdin if "=" in x);print("user = "+json.dumps(d["username"]+":"+d["password"]))' >"$d/auth"
ok=0
for n in $(seq 1 12); do
  if [[ "$(curl -s --max-time 5 --resolve "$ip:443:127.0.0.1" -o /dev/null -w '%{http_code}' "https://$ip/status.json" || true)" == 401 ]] && curl -fsS --max-time 5 --config "$d/auth" --resolve "$ip:443:127.0.0.1" "https://$ip/status.json" | python3 -c 'import json,sys;s=json.load(sys.stdin);assert s["mode"]=="continuous_tick_paper" and len(s["strategies"])==21'; then ok=1; break; fi
  sleep 4
done
[[ "$ok" == 1 ]]
curl -fsS --max-time 5 --config "$d/auth" --resolve "$ip:443:127.0.0.1" "https://$ip/" | grep -q 'Continuous tick-by-tick paper'
[[ "$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)" == "$pid" ]]
echo "HTTPS local verified: trusted TLS, unauthenticated 401, authenticated dashboard and 21 lanes, engine PID unchanged."
trap - ERR

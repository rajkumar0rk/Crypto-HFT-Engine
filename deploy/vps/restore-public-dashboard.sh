#!/usr/bin/env bash
# Restore dedicated IP HTTPS proxy after retirement of old application.
set -Eeuo pipefail
umask 077
ip="$1"; run="$2"
[[ "$(hostname -s)" == delta-demo-trading && "$run" =~ ^[0-9]+$ ]]
python3 - "$ip" <<'PY'
import ipaddress,sys
a=ipaddress.ip_address(sys.argv[1]); assert a.version==4 and a.is_global
PY
sudo -n true
systemctl --user is-active --quiet crypto-hft-engine-collector.service
systemctl --user is-active --quiet crypto-hft-engine-dashboard.service
curl -fsS --max-time 5 http://127.0.0.1:18765/status.json | python3 -c 'import json,sys;s=json.load(sys.stdin);assert s["mode"]=="continuous_tick_paper"'
pid=$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)
if systemctl --user is-active --quiet delta-algo-demo-dashboard.service || ss -Hltn 'sport = :8765' | grep -q .; then echo "Old dashboard active; refusing takeover"; exit 2; fi
if ss -Hltn '( sport = :80 or sport = :443 )' | grep -q .; then echo "HTTP ports occupied; refusing takeover"; exit 2; fi
d=$(mktemp -d)
trap 'rm -rf "$d"' EXIT
conf=/etc/caddy/Caddyfile
# Refuse unknown pre-existing configuration.
if sudo -n test -f "$conf"; then
  sudo -n cat "$conf" > "$d/previous"
  python3 - "$d/previous" "$ip" <<'PY'
import sys,pathlib
s=pathlib.Path(sys.argv[1]).read_text()
assert ("# Managed: Delta Demo public read-only dashboard" in s and "reverse_proxy 127.0.0.1:8765" in s and "https://"+sys.argv[2] in s) or (not any(x in s for x in ("reverse_proxy","basic_auth","https://")) and any(x.strip().startswith(":80") for x in s.splitlines())), "Unexpected existing config"
PY
fi
if ! command -v caddy >/dev/null; then
  echo "Installing Caddy from official signed apt repository"
  sudo -n env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates curl gnupg apt-transport-https
  curl -fsSL --proto '=https' https://dl.cloudsmith.io/public/caddy/stable/gpg.key -o "$d/key"
  curl -fsSL --proto '=https' https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt -o "$d/list"
  sudo -n gpg --batch --yes --dearmor -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg "$d/key"
  sudo -n chmod 0644 /usr/share/keyrings/caddy-stable-archive-keyring.gpg
  sudo -n install -m 0644 "$d/list" /etc/apt/sources.list.d/caddy-stable.list
  sudo -n apt-get update -qq
  sudo -n env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends caddy
  sudo -n systemctl stop caddy.service
fi
ver=$(caddy version|grep -oE 'v[0-9]+\.[0-9]+\.[0-9]+'|head -1|tr -d v)
[[ "$(printf '%s\n' 2.11.4 "$ver"|sort -V|head -1)" == 2.11.4 ]] || { echo "IP certificate-capable Caddy required";exit 3; }
echo "Caddy version $ver"
sudo -n install -d -o root -g caddy -m 0750 /etc/caddy
credentials=/etc/caddy/hft-dashboard-login.txt
if sudo -n test -f "$credentials"; then
  echo "Reusing HFT credentials"
elif sudo -n test -f /etc/caddy/delta-demo-dashboard-login.txt; then
  sudo -n install -o root -g root -m 0600 /etc/caddy/delta-demo-dashboard-login.txt "$credentials"
  echo "Reusing existing dashboard credentials"
else
  printf 'username=dashboard\npassword=%s\n' "$(openssl rand -hex 24)" >"$d/login"
  sudo -n install -o root -g root -m 0600 "$d/login" "$credentials"
  echo "New login stored in root-only HFT credential file"
fi
user=$(sudo -n sed -n 's/^username=//p' "$credentials")
pass=$(sudo -n sed -n 's/^password=//p' "$credentials")
[[ "$user" =~ ^[a-zA-Z0-9_-]+$ && -n "$pass" ]]
hash=$(printf '%s' "$pass" | caddy hash-password --algorithm bcrypt)
[[ "$hash" == \$2* ]]
cat > "$d/config" <<EOF
# Managed: Crypto HFT public read-only dashboard
{
    admin off
    default_sni $ip
}
https://$ip {
    tls {
        issuer acme {
            profile shortlived
        }
    }
    basic_auth {
        $user $hash
    }
    header {
        X-Content-Type-Options nosniff
        X-Frame-Options DENY
        Referrer-Policy no-referrer
        Strict-Transport-Security "max-age=31536000"
        Cache-Control "no-store"
        -Server
    }
    @allowed {
        path / /index.html /status.json /leadlag.json
        method GET HEAD
    }
    handle @allowed {
        reverse_proxy 127.0.0.1:18765
    }
    handle {
        respond 404
    }
}
EOF
sudo -n caddy validate --config "$d/config" --adapter caddyfile >/dev/null 2>&1 || { echo "Caddy configuration validation failed";exit 3; }
if sudo -n test -f "$conf"; then sudo -n cp -p "$conf" "/etc/caddy/Caddyfile.before-hft-$run"; fi
sudo -n install -o root -g caddy -m 0640 "$d/config" "$conf"
# Only 80/443 for authenticated proxy. Preserve other firewall rules.
if command -v ufw >/dev/null && sudo -n ufw status | grep -q '^Status: active'; then
  sudo -n ufw allow 80/tcp comment 'HFT HTTPS certificate'
  sudo -n ufw allow 443/tcp comment 'HFT authenticated HTTPS'
else
  sudo -n install -d -m 0755 /usr/local/sbin
  cat >"$d/ingress" <<'SH'
#!/bin/sh
set -eu
iptables -C INPUT -p tcp -m conntrack --ctstate NEW -m multiport --dports 80,443 -j ACCEPT 2>/dev/null || iptables -I INPUT 1 -p tcp -m conntrack --ctstate NEW -m multiport --dports 80,443 -j ACCEPT
SH
  cat >"$d/ingress.service" <<'UNIT'
[Unit]
Description=Allow HTTP and authenticated HTTPS for HFT dashboard
Before=caddy.service
After=network-pre.target
[Service]
Type=oneshot
ExecStart=/usr/local/sbin/hft-dashboard-allow-https
RemainAfterExit=yes
[Install]
WantedBy=multi-user.target
UNIT
  sudo -n install -m 0755 "$d/ingress" /usr/local/sbin/hft-dashboard-allow-https
  sudo -n install -m 0644 "$d/ingress.service" /etc/systemd/system/hft-dashboard-https-ingress.service
  sudo -n systemctl daemon-reload
  sudo -n systemctl enable --now hft-dashboard-https-ingress.service
fi
sudo -n systemctl enable --now caddy.service
printf 'user = "%s:%s"\n' "$user" "$pass" >"$d/auth"
unset pass hash
ok=0
for n in $(seq 1 20); do
  if [[ "$(curl -s --max-time 5 --resolve "$ip:443:127.0.0.1" -o /dev/null -w '%{http_code}' "https://$ip/status.json" || true)" == 401 ]] && curl -fsS --max-time 5 --config "$d/auth" --resolve "$ip:443:127.0.0.1" "https://$ip/status.json" | python3 -c 'import json,sys;s=json.load(sys.stdin);assert s["mode"]=="continuous_tick_paper" and len(s["strategies"])==21'; then ok=1;break;fi
  sleep 4
done
[[ "$(systemctl --user show crypto-hft-engine-collector.service -p MainPID --value)" == "$pid" ]]
if [[ "$ip" == 129.225.82.40 ]]; then echo "Previously documented dashboard IP matches verified SSH target"; fi
if [[ "$ok" != 1 ]]; then echo "Caddy installed with authentication; trusted IP certificate or network validation pending. No unencrypted dashboard fallback.";exit 4; fi
curl -fsS --max-time 5 --config "$d/auth" --resolve "$ip:443:127.0.0.1" "https://$ip/" | grep -q 'Continuous tick-by-tick paper'
echo "HTTPS local verification passed: trusted certificate, login protected, 21 strategies, HFT engine PID unchanged."

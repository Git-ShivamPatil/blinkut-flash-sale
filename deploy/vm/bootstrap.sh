#!/usr/bin/env bash
# Prepares a fresh Ubuntu 22.04/24.04 server (x86_64 or arm64) and starts the
# stack. Run it on the server from the repository folder:
#
#   sudo ./deploy/vm/bootstrap.sh                     # HTTPS on <public-ip>.sslip.io
#   sudo PUBLIC_HOST=shop.example.com ./deploy/vm/bootstrap.sh
#   sudo PUBLIC_HOST="shop.example.com, 203-0-113-10.sslip.io" ./deploy/vm/bootstrap.sh
#
# It is safe to run again: it keeps an existing .env (and its secrets).
set -euo pipefail

cd "$(dirname "$0")/../.."
REPO_DIR=$(pwd)

if [ "$(id -u)" -ne 0 ]; then
  echo "run with sudo" >&2
  exit 1
fi

echo "== Docker Engine and Compose (official apt repository)"
if ! command -v docker >/dev/null 2>&1; then
  apt-get update -y
  apt-get install -y ca-certificates curl gnupg
  install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc
  . /etc/os-release
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu ${VERSION_CODENAME} stable" \
    > /etc/apt/sources.list.d/docker.list
  apt-get update -y
  apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi
systemctl enable --now docker

echo "== Swap (helps small servers survive builds and spikes)"
if ! swapon --show | grep -q /swapfile; then
  fallocate -l 4G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi

echo "== Kernel settings for many connections"
cat > /etc/sysctl.d/90-blinkut.conf <<'SYSCTL'
net.core.somaxconn = 8192
net.ipv4.ip_local_port_range = 10240 65000
net.ipv4.tcp_tw_reuse = 1
fs.file-max = 1048576
SYSCTL
sysctl --system >/dev/null

echo "== Firewall: only SSH, HTTP and HTTPS"
# Oracle Cloud's Ubuntu images ship iptables rules (/etc/iptables/rules.v4)
# that reject every new connection except SSH, ahead of anything ufw adds.
# Open 80 and 443 just before that REJECT rule, now and after a reboot. (The
# cloud's own security list must allow them too; that is set in the console.)
if [ -f /etc/iptables/rules.v4 ] && grep -q -- '-A INPUT -j REJECT' /etc/iptables/rules.v4; then
  for port in 80 443; do
    if ! iptables -C INPUT -p tcp -m state --state NEW -m tcp --dport "$port" -j ACCEPT 2>/dev/null; then
      line=$(iptables -L INPUT --line-numbers -n | awk '$2 == "REJECT" {print $1; exit}')
      iptables -I INPUT "${line:-1}" -p tcp -m state --state NEW -m tcp --dport "$port" -j ACCEPT
    fi
    rule="-A INPUT -p tcp -m state --state NEW -m tcp --dport $port -j ACCEPT"
    # Persist by editing the saved rules (not "netfilter-persistent save",
    # which would also freeze Docker's own chains into the file).
    grep -qF -- "$rule" /etc/iptables/rules.v4 || sed -i "0,/^-A INPUT -j REJECT/s//${rule}\n&/" /etc/iptables/rules.v4
  done
elif command -v ufw >/dev/null 2>&1; then
  ufw allow 22/tcp >/dev/null; ufw allow 80/tcp >/dev/null; ufw allow 443/tcp >/dev/null
  ufw --force enable >/dev/null
fi

echo "== .env"
if [ ! -f .env ]; then
  PUBLIC_IP=$(curl -fsS https://api.ipify.org || hostname -I | awk '{print $1}')
  HOST=${PUBLIC_HOST:-$(echo "$PUBLIC_IP" | tr . -).sslip.io}
  secret() { openssl rand -hex 24; }
  sed -e "s/^PUBLIC_HOST=.*/PUBLIC_HOST=${HOST}/" \
      -e "s/^HTTP_PORT=.*/HTTP_PORT=80/" \
      -e "s/^HTTPS_PORT=.*/HTTPS_PORT=443/" \
      -e "s|^GRAFANA_ROOT_URL=.*|GRAFANA_ROOT_URL=https://${HOST}/grafana/|" \
      .env.example > .env
  # Every CHANGE_ME value gets its own random secret.
  while grep -q 'CHANGE_ME' .env; do
    sed -i "0,/CHANGE_ME_[A-Za-z0-9_]*/s//$(secret)/" .env
  done
  chmod 600 .env
  echo "wrote .env for https://${HOST}"
fi
# A host given later (for example a custom domain once its DNS record
# exists) replaces the one in .env; several hosts may be comma-separated.
if [ -n "${PUBLIC_HOST:-}" ] && ! grep -qxF "PUBLIC_HOST=${PUBLIC_HOST}" .env; then
  sed -i -e "s|^PUBLIC_HOST=.*|PUBLIC_HOST=${PUBLIC_HOST}|" \
         -e "s|^GRAFANA_ROOT_URL=.*|GRAFANA_ROOT_URL=https://${PUBLIC_HOST%%,*}/grafana/|" .env
  echo "switched .env to https://${PUBLIC_HOST%%,*}"
fi

echo "== Build and start"
docker compose up -d --build

HOST=$(grep '^PUBLIC_HOST=' .env | cut -d= -f2 | cut -d, -f1 | tr -d ' ')
echo "== Waiting for https://${HOST}/healthz"
for i in $(seq 1 90); do
  if curl -fsS "https://${HOST}/healthz" >/dev/null 2>&1; then
    echo "live at https://${HOST}"
    exit 0
  fi
  sleep 2
done
echo "not reachable yet; check: docker compose ps && docker compose logs caddy" >&2
exit 1

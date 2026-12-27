#!/usr/bin/env bash
# Serves the stack from this Mac through a Cloudflare quick tunnel.
#
#   scripts/serve-from-mac.sh
#
# Starts Colima and the stack if needed, opens a tunnel to the local site
# (port 8000), keeps the Mac awake while the tunnel runs, and prints the
# public URL. A quick tunnel's URL changes every time it starts, so after a
# reboot the live link is different: run this only when the old link is gone.
# The permanent link is Tailscale Funnel (https://blinkut.tail6e66ba.ts.net);
# scripts/mac-autostart.sh keeps it and the stack coming back by themselves.
set -euo pipefail
cd "$(dirname "$0")/.."
LOG="$HOME/.cloudflared-blinkut.log"

colima status >/dev/null 2>&1 || colima start --cpu 6 --memory 12
docker compose up -d

if pgrep -f "cloudflared tunnel --no-autoupdate --url http://localhost:8000" >/dev/null; then
  echo "tunnel already running: $(grep -oE 'https://[a-z0-9-]+\.trycloudflare\.com' "$LOG" | head -1)"
  exit 0
fi
nohup caffeinate -dimsu cloudflared tunnel --no-autoupdate --url http://localhost:8000 >"$LOG" 2>&1 &
for _ in $(seq 1 30); do
  URL=$(grep -oE 'https://[a-z0-9-]+\.trycloudflare\.com' "$LOG" | head -1 || true)
  [ -n "$URL" ] && break
  sleep 1
done
[ -n "${URL:-}" ] || { echo "no tunnel URL yet; see $LOG" >&2; exit 1; }
sed -i '' "s#^GRAFANA_ROOT_URL=.*#GRAFANA_ROOT_URL=$URL/grafana/#" .env
docker compose up -d grafana >/dev/null
echo "live at $URL"

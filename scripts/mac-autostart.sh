#!/usr/bin/env bash
# Makes the Mac-hosted live link come back by itself after a restart.
#
#   scripts/mac-autostart.sh
#
# Installs two LaunchAgents (no root needed):
#   com.blinkut.colima     starts the Colima VM at login; every container has
#                          restart: unless-stopped, so the stack follows it.
#   com.blinkut.tailscaled runs Tailscale in userspace mode and keeps it
#                          running; its saved Funnel config republishes
#                          port 8000 at the same https://<name>.<tailnet>.ts.net
#                          address every time.
# A restart still needs someone to log in (LaunchAgents run in a user
# session), and sleep must stay off: sudo pmset -a disablesleep 1.
# Remove with: launchctl bootout gui/$(id -u)/com.blinkut.tailscaled (and colima).
set -euo pipefail
cd "$(dirname "$0")/.."
AGENTS="$HOME/Library/LaunchAgents"
STATE="$HOME/.blinkut-tailscale"
mkdir -p "$AGENTS" "$STATE"

for name in com.blinkut.colima com.blinkut.tailscaled; do
  sed "s#__HOME__#$HOME#g" "deploy/mac/$name.plist" > "$AGENTS/$name.plist"
  plutil -lint "$AGENTS/$name.plist" >/dev/null
done

# A tailscaled started by hand on the same state would fight the agent for
# its socket: stop it first. The node and its Funnel config live in $STATE,
# so the address does not change.
if [ -f "$STATE/tailscaled.pid" ] && kill -0 "$(cat "$STATE/tailscaled.pid")" 2>/dev/null; then
  kill "$(cat "$STATE/tailscaled.pid")"
  sleep 2
  rm -f "$STATE/tailscaled.pid"
fi

for name in com.blinkut.colima com.blinkut.tailscaled; do
  launchctl bootout "gui/$(id -u)/$name" 2>/dev/null || true
  launchctl bootstrap "gui/$(id -u)" "$AGENTS/$name.plist"
done

for _ in $(seq 1 30); do
  if tailscale --socket="$STATE/tailscaled.sock" funnel status 2>/dev/null | grep -q 'https://'; then
    tailscale --socket="$STATE/tailscaled.sock" funnel status | grep -m1 -o 'https://[^ ]*'
    exit 0
  fi
  sleep 1
done
echo "tailscaled is starting; check: tailscale --socket=$STATE/tailscaled.sock funnel status" >&2

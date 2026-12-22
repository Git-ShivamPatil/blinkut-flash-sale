#!/usr/bin/env bash
# Deploys the current checkout to a server over SSH and starts it.
#
#   scripts/deploy.sh ubuntu@203.0.113.10            # first deploy and updates
#   ANTHROPIC_API_KEY=... scripts/deploy.sh ubuntu@host   # also set the copilot key
#   PUBLIC_HOST=blinkut.example.com scripts/deploy.sh ubuntu@host   # serve on a domain (its DNS must point here)
#
# The server gets the files (no .git, no local .env), then
# deploy/vm/bootstrap.sh installs Docker if needed, writes its own .env with
# fresh random secrets on the first run, and (re)starts the stack.
set -euo pipefail
TARGET=${1:?usage: scripts/deploy.sh user@host}
DIR=${REMOTE_DIR:-blinkut}

cd "$(dirname "$0")/.."
rsync -az --delete \
  --exclude .git --exclude .env --exclude 'loadtest/results' --exclude '.DS_Store' \
  ./ "$TARGET:$DIR/"

ssh "$TARGET" "cd $DIR && sudo PUBLIC_HOST=$(printf %q "${PUBLIC_HOST:-}") ./deploy/vm/bootstrap.sh"
if [ -n "${ANTHROPIC_API_KEY:-}" ]; then
  # Sent over SSH stdin, never as a command-line argument.
  printf '%s' "$ANTHROPIC_API_KEY" | ssh "$TARGET" "cd $DIR && key=\$(cat) && sudo sed -i \"s|^ANTHROPIC_API_KEY=.*|ANTHROPIC_API_KEY=\$key|\" .env && sudo docker compose up -d ops-copilot"
fi
ssh "$TARGET" "cd $DIR && grep '^PUBLIC_HOST=' .env"

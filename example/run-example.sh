#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
docker compose up -d --wait plain-valkey
node example/server.ts &
server=$!
trap 'kill "$server" 2>/dev/null || true' EXIT

for i in {1..30}; do
  kill -0 "$server"
  if curl -fsS http://localhost:3000/health >/dev/null 2>&1; then
    node example/client.ts
    exit 0
  fi
  sleep 1
done
echo 'Example server did not start' >&2
exit 1

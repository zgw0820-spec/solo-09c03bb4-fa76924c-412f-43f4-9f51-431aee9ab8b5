#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for name in gateway meter; do
  if [ -f ".run/${name}.pid" ]; then
    kill "$(cat .run/${name}.pid)" 2>/dev/null || true
    rm -f ".run/${name}.pid"
  fi
done
echo "stopped"

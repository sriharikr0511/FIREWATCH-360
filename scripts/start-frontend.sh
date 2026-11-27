#!/usr/bin/env bash
# FIREWATCH 360 - start the Vite frontend (Git Bash).
# Usage: ./scripts/start-frontend.sh [backend_port] [frontend_port]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BACKEND_PORT="${1:-${FIREWATCH_BACKEND_PORT:-8901}}"
FRONTEND_PORT="${2:-8899}"

if ! command -v npm >/dev/null 2>&1; then
  echo "ERROR: npm is not on PATH. Install Node.js 20.19+ or 22.12+." >&2
  exit 1
fi
[ -d "$ROOT/node_modules" ] || (cd "$ROOT" && npm install)

if ! curl -fsS --max-time 3 "http://127.0.0.1:$BACKEND_PORT/api/health" >/dev/null 2>&1; then
  echo "WARNING: no healthy backend on port $BACKEND_PORT. The UI will show its demo/offline state." >&2
fi

export VITE_API_BASE_URL="http://127.0.0.1:$BACKEND_PORT/api/v1"
export FIREWATCH_BACKEND_PORT="$BACKEND_PORT"
echo "Starting FIREWATCH frontend on http://localhost:$FRONTEND_PORT (API $VITE_API_BASE_URL)"
cd "$ROOT"
exec npm run dev

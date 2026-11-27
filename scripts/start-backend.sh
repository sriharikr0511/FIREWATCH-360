#!/usr/bin/env bash
# FIREWATCH 360 - start the FastAPI backend from the correct directory (Git Bash).
# Usage: ./scripts/start-backend.sh [port]
# Never kills an existing process.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${1:-${FIREWATCH_BACKEND_PORT:-8901}}"
BACKEND="$ROOT/backend"
PY="$BACKEND/.venv/Scripts/python.exe"
[ -x "$PY" ] || PY="$BACKEND/.venv/bin/python"

if [ ! -f "$BACKEND/app/main.py" ]; then
  echo "ERROR: $BACKEND/app/main.py not found." >&2
  exit 1
fi
if [ ! -x "$PY" ]; then
  echo "ERROR: backend virtual environment not found." >&2
  echo "  cd backend && python -m venv .venv && ./.venv/Scripts/python.exe -m pip install -r requirements.txt" >&2
  exit 1
fi

health_url="http://127.0.0.1:$PORT/api/health"
if curl -fsS --max-time 3 "$health_url" >/dev/null 2>&1; then
  echo "FIREWATCH backend is already healthy on port $PORT."
  echo "  Docs:   http://127.0.0.1:$PORT/docs"
  echo "  Health: $health_url"
  exit 0
fi

# Second column of a LISTENING row is the local address in netstat on Windows.
owner="$(netstat -ano 2>/dev/null | tr -d '\r' | awk -v p=":$PORT" '$1 ~ /TCP/ && $2 ~ p"$" && $4 == "LISTENING" {print $5; exit}')"
if [ -n "${owner:-}" ]; then
  echo "ERROR: port $PORT is already in use by PID $owner (not a healthy FIREWATCH backend)." >&2
  echo "This script will not stop it. Verify first:" >&2
  echo "  tasklist //FI \"PID eq $owner\"" >&2
  echo "  taskkill //PID $owner //F   # only after confirming ownership" >&2
  echo "For WinError 10013, check excluded ranges: netsh interface ipv4 show excludedportrange protocol=tcp" >&2
  echo "If needed choose another port: $0 8902" >&2
  exit 1
fi

export VITE_API_BASE_URL="http://127.0.0.1:$PORT/api/v1"
export FIREWATCH_BACKEND_PORT="$PORT"
echo "Starting FIREWATCH backend on port $PORT from $BACKEND"
echo "  Docs:   http://127.0.0.1:$PORT/docs"
echo "  Health: $health_url"
cd "$BACKEND"
exec "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port "$PORT" --reload

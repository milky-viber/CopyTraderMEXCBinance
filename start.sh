#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

if [ ! -d ".venv" ]; then
  echo "Creating Python virtual environment..."
  python3 -m venv .venv
fi

echo "Installing dependencies..."
.venv/bin/pip install -q -r requirements.txt

echo "Starting MEXC -> Binance Copy Trader at http://127.0.0.1:8080"
(sleep 2 && (open "http://127.0.0.1:8080" 2>/dev/null || xdg-open "http://127.0.0.1:8080" 2>/dev/null || true)) &

exec .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8080

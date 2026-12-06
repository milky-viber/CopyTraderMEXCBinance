@echo off
cd /d "%~dp0"

if not exist ".venv" (
    echo Creating Python virtual environment...
    python -m venv .venv
)

echo Installing dependencies...
.venv\Scripts\pip install -q -r requirements.txt

echo Starting MEXC -^> Binance Copy Trader at http://127.0.0.1:8080
start "" http://127.0.0.1:8080
.venv\Scripts\uvicorn app.main:app --host 127.0.0.1 --port 8080
pause

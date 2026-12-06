# CopyTrader MEXC → Binance

A simple, self-hosted **MEXC to Binance copy-trading & arbitrage hedging dashboard**.
Monitor trades executed on your own MEXC account (Spot or USDT-M Futures) and automatically mirror or hedge them on your Binance account.

## Features

- **Beginner-Friendly Web Dashboard** — configure API keys, risk limits, and strategy directly in your browser (`http://127.0.0.1:8080`).
- **Spot & Futures (USDT-M)** support.
- **Same-Side Mirroring or Arbitrage Hedging** (`Buy → Buy` or `Buy → Sell`).
- **Dry Run Mode (Enabled by Default)** — simulate orders safely before risking real funds, plus a one-click **Test Trade** button.
- **Risk Controls** — volume multiplier, minimum order filter, maximum order cap (USDT), and pair ignore list.
- **Smart Symbol Mapping** — automatically maps meme contracts (e.g. `PEPE/USDT → 1000PEPE/USDT`) with custom mapping support.
- **Duplicate Protection & History** — local SQLite database tracks seen trade IDs and logs every copied trade with execution latency.
- **Local-First Security** — API keys stay on your machine in `data/config.json` (git-ignored).

## Quick Start

### Requirements
- **Python 3.10+** installed ([python.org](https://www.python.org/downloads/))

### Windows
Double-click **`start.bat`** (or run it in Command Prompt). It will automatically install dependencies and open `http://127.0.0.1:8080` in your browser.

### macOS / Linux
```bash
chmod +x start.sh
./start.sh
```

### Manual Run
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --host 127.0.0.1 --port 8080
```

## API Key Setup (Important)

1. **MEXC**: Create an API key with **Read-Only** permissions (Spot/Futures). Never enable withdrawals.
2. **Binance**: Create an API key with **Reading** + **Spot/Futures Trading** enabled. Keep **Withdrawals disabled** and restrict to your IP when possible.
3. Paste both keys into **Settings & API Keys**, click **Save Settings**, then click **Test Connections**.
4. Test in **Dry Run Mode** first before switching to **Live Trading**.

## Disclaimer

This software is provided for educational and personal automation purposes. Cryptocurrency trading and arbitrage carry financial risk (slippage, latency, fees, API rate limits). Always test with small amounts first.

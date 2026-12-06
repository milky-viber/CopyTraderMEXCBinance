# CopyTrader MEXC → Binance

A self-hosted **MEXC to Binance copy-trading & position-mirroring dashboard** designed for 24/7 VPS deployment and mobile browser control.
Automatically mirrors your MEXC Futures (or Spot) opens, adds, partial closes, and full closes onto a target Binance account in ~1 second.

## Features

- **Mobile-Friendly Web Dashboard** — manage API keys, sizing, and live logs from your phone or desktop.
- **Fast Futures Position Sync** — tracks MEXC Futures positions with automatic `contractSize` conversion and guaranteed `reduceOnly` closes on Binance.
- **Same-Side Mirroring or Hedge Mode** (`MEXC Long → Binance Long` or `MEXC Long → Binance Short`).
- **Password-Protected Server Mode** — set `DASHBOARD_PASSWORD` when hosting on a VPS.
- **Telegram Alerts** — instant phone notifications for every open, close, and error.
- **Dry Run Mode (Enabled by Default)** — simulate orders safely before risking real funds, plus a one-click **Test Trade** button.
- **Risk Controls** — volume multiplier, min/max order caps (USDT), leverage, ignore list, and meme symbol mapping (`PEPE/USDT → 1000PEPE/USDT`).

---

## Option 1: Deploy 24/7 on a VPS (Recommended for Phone Access)

Use any cheap Ubuntu VPS (Singapore, Tokyo, or Frankfurt for low latency to MEXC & Binance).

```bash
# 1. Install Docker (Ubuntu)
curl -fsSL https://get.docker.com | sh

# 2. Clone the repository
git clone https://github.com/milky-viber/CopyTraderMEXCBinance.git
cd CopyTraderMEXCBinance

# 3. Set your dashboard password
cp .env.example .env
nano .env   # change DASHBOARD_PASSWORD to a strong password

# 4. Start 24/7 in background
docker compose up -d --build
```

Open **`http://<YOUR_VPS_IP>:8080`** on your phone browser, enter your password, paste your API keys, and hit **Start Copier**.
> Tip: Put Caddy or Nginx + Let's Encrypt in front of port `8080` if you have a domain and want HTTPS.

---

## Option 2: Run Locally (Windows / macOS / Linux)

Requires **Python 3.10+**.

- **Windows:** double-click **`start.bat`**
- **macOS / Linux:**
  ```bash
  chmod +x start.sh
  ./start.sh
  ```

The dashboard opens automatically at `http://127.0.0.1:8080`.

---

## API Key Setup (Important)

1. **MEXC**: Create an API key with **Read-Only** permissions (Futures/Spot). Never enable withdrawals.
2. **Binance (Target Account)**: Create an API key with **Enable Reading** + **Enable Futures** (or Spot Trading). Keep **Withdrawals disabled** and restrict to your VPS IP.
3. On Binance Futures, set Position Mode to **One-Way Mode** so open (`Buy`) and close (`Sell` + `reduceOnly`) mirror 1-to-1 cleanly.
4. Paste keys in **Settings & API Keys → Save Settings → Test Connections**, test in **Dry Run**, then switch to **Live**.

## Disclaimer

Provided for educational and personal automation purposes. Trading and arbitrage carry financial risk (slippage, latency, fees, API rate limits). Always test with small amounts first.

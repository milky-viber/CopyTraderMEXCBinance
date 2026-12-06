from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from app.config import config_for_ui, load_config, merge_ui_config, save_config
from app.copier import TradeCopier
from app.storage import TradeStorage

BASE_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = BASE_DIR / "static"

storage = TradeStorage()
copier = TradeCopier(storage)


@asynccontextmanager
async def lifespan(_: FastAPI):
    copier.log("INFO", "Dashboard server ready. Configure API keys and press Start.")
    yield
    if copier.running:
        await copier.stop()


app = FastAPI(title="MEXC -> Binance Copy Trader", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


class SimulateTradeRequest(BaseModel):
    symbol: str = "BTC/USDT"
    side: str = "buy"
    qty: float = 0.002
    price: float = 95000.0


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/status")
async def get_status() -> Dict[str, Any]:
    return copier.get_status()


@app.get("/api/config")
async def get_config() -> Dict[str, Any]:
    return config_for_ui(copier.config)


@app.post("/api/config")
async def post_config(payload: Dict[str, Any]) -> Dict[str, Any]:
    try:
        updated = merge_ui_config(copier.config, payload)
        save_config(updated)
        copier.update_config(updated)
        copier.log("INFO", "Configuration saved.")
        return {"ok": True, "config": config_for_ui(updated)}
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/test-connection")
async def post_test_connection() -> Dict[str, Any]:
    copier.log("INFO", "Testing API connections to MEXC and Binance...")
    res = await copier.test_connections()
    for name in ("mexc", "binance"):
        info = res[name]
        if info["ok"]:
            copier.log(
                "INFO",
                f"{name.upper()} connected ({info['latency_ms']}ms) | Balance: {info['usdt']} USDT",
            )
        else:
            copier.log("WARN", f"{name.upper()} check failed: {info['error']}")
    return res


@app.post("/api/start")
async def post_start() -> Dict[str, Any]:
    res = await copier.start()
    if not res["ok"]:
        raise HTTPException(status_code=400, detail=res["message"])
    return res


@app.post("/api/stop")
async def post_stop() -> Dict[str, Any]:
    return await copier.stop()


@app.post("/api/simulate-trade")
async def post_simulate_trade(req: SimulateTradeRequest) -> Dict[str, Any]:
    rec = await copier.simulate_sample_trade(
        symbol=req.symbol, side=req.side, qty=req.qty, price=req.price
    )
    return {"ok": True, "trade": rec}


@app.get("/api/trades")
async def get_trades(limit: int = 100) -> Dict[str, Any]:
    return {"trades": storage.list_trades(limit=limit), "stats": storage.stats()}


@app.delete("/api/trades")
async def delete_trades() -> Dict[str, Any]:
    storage.clear_trades()
    copier.log("INFO", "Trade history cleared.")
    return {"ok": True}


@app.get("/api/logs")
async def get_logs() -> Dict[str, Any]:
    return {"logs": copier.get_logs()}


@app.get("/api/stream")
async def event_stream() -> StreamingResponse:
    queue = copier.subscribe()

    async def generator():
        try:
            yield f"data: {json.dumps({'type': 'status', 'data': copier.get_status()})}\n\n"
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                    yield f"data: {json.dumps(event)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            copier.unsubscribe(queue)

    return StreamingResponse(generator(), media_type="text/event-stream")

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from app.auth import (
    SESSION_COOKIE,
    auth_enabled,
    get_dashboard_password,
    is_authenticated,
    make_session_token,
    verify_password,
)
from app.config import config_for_ui, merge_ui_config, save_config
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


def require_auth(request: Request) -> None:
    if not is_authenticated(request):
        raise HTTPException(status_code=401, detail="Authentication required")


class LoginRequest(BaseModel):
    password: str


class SimulateTradeRequest(BaseModel):
    symbol: str = "BTC/USDT"
    side: str = "buy"
    qty: float = 0.002
    price: float = 95000.0


# ---------- Public / Auth endpoints ----------

@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/auth/status")
async def get_auth_status(request: Request) -> Dict[str, Any]:
    return {
        "auth_enabled": auth_enabled(),
        "authenticated": is_authenticated(request),
    }


@app.post("/api/auth/login")
async def post_login(req: LoginRequest, response: Response) -> Dict[str, Any]:
    if not verify_password(req.password):
        raise HTTPException(status_code=401, detail="Invalid password")
    token = make_session_token(get_dashboard_password())
    response.set_cookie(
        key=SESSION_COOKIE,
        value=token,
        httponly=True,
        samesite="lax",
        max_age=60 * 60 * 24 * 30,
    )
    return {"ok": True}


@app.post("/api/auth/logout")
async def post_logout(response: Response) -> Dict[str, Any]:
    response.delete_cookie(SESSION_COOKIE)
    return {"ok": True}


# ---------- Protected API endpoints ----------

@app.get("/api/status", dependencies=[Depends(require_auth)])
async def get_status() -> Dict[str, Any]:
    return copier.get_status()


@app.get("/api/config", dependencies=[Depends(require_auth)])
async def get_config() -> Dict[str, Any]:
    return config_for_ui(copier.config)


@app.post("/api/config", dependencies=[Depends(require_auth)])
async def post_config(payload: Dict[str, Any]) -> Dict[str, Any]:
    try:
        updated = merge_ui_config(copier.config, payload)
        save_config(updated)
        copier.update_config(updated)
        copier.log("INFO", "Configuration saved.")
        return {"ok": True, "config": config_for_ui(updated)}
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc))


@app.post("/api/test-connection", dependencies=[Depends(require_auth)])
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


@app.post("/api/test-telegram", dependencies=[Depends(require_auth)])
async def post_test_telegram() -> Dict[str, Any]:
    res = await copier.test_telegram()
    if not res["ok"]:
        raise HTTPException(status_code=400, detail=res["message"])
    copier.log("INFO", "Telegram test message sent.")
    return res


@app.post("/api/start", dependencies=[Depends(require_auth)])
async def post_start() -> Dict[str, Any]:
    res = await copier.start()
    if not res["ok"]:
        raise HTTPException(status_code=400, detail=res["message"])
    return res


@app.post("/api/stop", dependencies=[Depends(require_auth)])
async def post_stop() -> Dict[str, Any]:
    return await copier.stop()


@app.post("/api/simulate-trade", dependencies=[Depends(require_auth)])
async def post_simulate_trade(req: SimulateTradeRequest) -> Dict[str, Any]:
    rec = await copier.simulate_sample_trade(
        symbol=req.symbol, side=req.side, qty=req.qty, price=req.price
    )
    return {"ok": True, "trade": rec}


@app.get("/api/trades", dependencies=[Depends(require_auth)])
async def get_trades(limit: int = 100) -> Dict[str, Any]:
    return {"trades": storage.list_trades(limit=limit), "stats": storage.stats()}


@app.delete("/api/trades", dependencies=[Depends(require_auth)])
async def delete_trades() -> Dict[str, Any]:
    storage.clear_trades()
    copier.log("INFO", "Trade history cleared.")
    return {"ok": True}


@app.get("/api/logs", dependencies=[Depends(require_auth)])
async def get_logs() -> Dict[str, Any]:
    return {"logs": copier.get_logs()}


@app.get("/api/stream", dependencies=[Depends(require_auth)])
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

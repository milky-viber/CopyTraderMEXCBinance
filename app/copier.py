from __future__ import annotations

import asyncio
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Deque, Dict, List, Optional, Set, Tuple

import ccxt.async_support as ccxt

from app.config import CopierConfig, load_config
from app.storage import TradeStorage


class TradeCopier:
    def __init__(self, storage: TradeStorage) -> None:
        self.storage = storage
        self.config: CopierConfig = load_config()
        self.running: bool = False
        self.started_at_ms: int = 0
        self.last_poll_ms: int = 0
        self.last_error: str = ""

        self._task: Optional[asyncio.Task] = None
        self._mexc: Optional[ccxt.Exchange] = None
        self._binance: Optional[ccxt.Exchange] = None
        self._leverage_set: Set[str] = set()

        self._spot_balance_snapshot: Dict[str, float] = {}
        self._futures_pos_snapshot: Dict[str, Tuple[str, float]] = {}

        self._logs: Deque[Dict[str, Any]] = deque(maxlen=250)
        self._subscribers: Set[asyncio.Queue] = set()
        self._balances: Dict[str, Any] = {
            "mexc_usdt": None,
            "binance_usdt": None,
        }

    # ---------- Event stream & logging ----------

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=100)
        self._subscribers.add(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        self._subscribers.discard(q)

    def _broadcast(self, event_type: str, payload: Any) -> None:
        dead: List[asyncio.Queue] = []
        for q in self._subscribers:
            try:
                q.put_nowait({"type": event_type, "data": payload})
            except asyncio.QueueFull:
                dead.append(q)
        for q in dead:
            self._subscribers.discard(q)

    def log(self, level: str, message: str) -> None:
        entry = {
            "ts": datetime.now(timezone.utc).strftime("%H:%M:%S"),
            "level": level.upper(),
            "message": message,
        }
        self._logs.append(entry)
        self._broadcast("log", entry)

    def get_logs(self) -> List[Dict[str, Any]]:
        return list(self._logs)

    def update_config(self, cfg: CopierConfig) -> None:
        self.config = cfg
        self._broadcast("status", self.get_status())

    def get_status(self) -> Dict[str, Any]:
        return {
            "running": self.running,
            "market_type": self.config.market_type,
            "copy_direction": self.config.copy_direction,
            "dry_run": self.config.dry_run,
            "started_at_ms": self.started_at_ms,
            "last_poll_ms": self.last_poll_ms,
            "last_error": self.last_error,
            "balances": self._balances,
            "stats": self.storage.stats(),
            "has_mexc_keys": bool(
                self.config.mexc_api_key and self.config.mexc_api_secret
            ),
            "has_binance_keys": bool(
                self.config.binance_api_key and self.config.binance_api_secret
            ),
        }

    # ---------- Exchange factory ----------

    def _build_exchanges(
        self, cfg: CopierConfig
    ) -> Tuple[ccxt.Exchange, ccxt.Exchange]:
        mexc_type = "swap" if cfg.market_type == "futures" else "spot"
        mexc = ccxt.mexc(
            {
                "apiKey": cfg.mexc_api_key,
                "secret": cfg.mexc_api_secret,
                "enableRateLimit": True,
                "options": {"defaultType": mexc_type},
            }
        )
        if cfg.market_type == "futures":
            binance = ccxt.binanceusdm(
                {
                    "apiKey": cfg.binance_api_key,
                    "secret": cfg.binance_api_secret,
                    "enableRateLimit": True,
                }
            )
        else:
            binance = ccxt.binance(
                {
                    "apiKey": cfg.binance_api_key,
                    "secret": cfg.binance_api_secret,
                    "enableRateLimit": True,
                    "options": {"defaultType": "spot"},
                }
            )
        return mexc, binance

    async def _close_exchanges(
        self,
        mexc: Optional[ccxt.Exchange],
        binance: Optional[ccxt.Exchange],
    ) -> None:
        for ex in (mexc, binance):
            if ex is not None:
                try:
                    await ex.close()
                except Exception:
                    pass

    # ---------- Connection testing ----------

    async def test_connections(self) -> Dict[str, Any]:
        cfg = self.config
        result: Dict[str, Any] = {
            "mexc": {"ok": False, "usdt": None, "latency_ms": 0, "error": ""},
            "binance": {"ok": False, "usdt": None, "latency_ms": 0, "error": ""},
        }
        mexc, binance = self._build_exchanges(cfg)
        try:
            # Test MEXC
            if not cfg.mexc_api_key or not cfg.mexc_api_secret:
                result["mexc"]["error"] = "MEXC API keys are not set."
            else:
                t0 = time.perf_counter()
                try:
                    bal = await mexc.fetch_balance()
                    usdt = float(
                        (bal.get("USDT") or {}).get("total")
                        or (bal.get("total") or {}).get("USDT")
                        or 0.0
                    )
                    result["mexc"] = {
                        "ok": True,
                        "usdt": round(usdt, 2),
                        "latency_ms": int((time.perf_counter() - t0) * 1000),
                        "error": "",
                    }
                    self._balances["mexc_usdt"] = round(usdt, 2)
                except Exception as exc:
                    result["mexc"]["error"] = str(exc)

            # Test Binance
            if not cfg.binance_api_key or not cfg.binance_api_secret:
                result["binance"]["error"] = "Binance API keys are not set."
            else:
                t0 = time.perf_counter()
                try:
                    bal = await binance.fetch_balance()
                    usdt = float(
                        (bal.get("USDT") or {}).get("total")
                        or (bal.get("total") or {}).get("USDT")
                        or 0.0
                    )
                    result["binance"] = {
                        "ok": True,
                        "usdt": round(usdt, 2),
                        "latency_ms": int((time.perf_counter() - t0) * 1000),
                        "error": "",
                    }
                    self._balances["binance_usdt"] = round(usdt, 2)
                except Exception as exc:
                    result["binance"]["error"] = str(exc)
        finally:
            await self._close_exchanges(mexc, binance)

        self._broadcast("status", self.get_status())
        return result

    # ---------- Lifecycle ----------

    async def start(self) -> Dict[str, Any]:
        if self.running:
            return {"ok": True, "message": "Copier is already running."}

        if not self.config.mexc_api_key or not self.config.mexc_api_secret:
            return {
                "ok": False,
                "message": "Please enter your MEXC API Key and Secret first.",
            }
        if not self.config.dry_run and (
            not self.config.binance_api_key or not self.config.binance_api_secret
        ):
            return {
                "ok": False,
                "message": "Live mode requires Binance API Key and Secret.",
            }

        self.running = True
        self.last_error = ""
        self.started_at_ms = int(time.time() * 1000)
        self._leverage_set.clear()
        self._spot_balance_snapshot.clear()
        self._futures_pos_snapshot.clear()

        self._task = asyncio.create_task(self._run_loop())
        mode_label = "DRY RUN (Simulation)" if self.config.dry_run else "LIVE TRADING"
        self.log(
            "INFO",
            f"Started copier | Market: {self.config.market_type.upper()} | "
            f"Direction: {self.config.copy_direction.upper()} | Mode: {mode_label}",
        )
        self._broadcast("status", self.get_status())
        return {"ok": True, "message": "Copier started."}

    async def stop(self) -> Dict[str, Any]:
        if not self.running:
            return {"ok": True, "message": "Copier is already stopped."}
        self.running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
        await self._close_exchanges(self._mexc, self._binance)
        self._mexc = None
        self._binance = None
        self.log("WARN", "Copier stopped by user.")
        self._broadcast("status", self.get_status())
        return {"ok": True, "message": "Copier stopped."}

    # ---------- Main polling loop ----------

    async def _run_loop(self) -> None:
        self._mexc, self._binance = self._build_exchanges(self.config)
        try:
            self.log("INFO", "Loading market metadata from MEXC and Binance...")
            await self._mexc.load_markets()
            await self._binance.load_markets()
            self.log("INFO", "Markets loaded. Taking initial account snapshot...")
            await self._take_initial_snapshot()
            self.log("INFO", "Listening for new MEXC trades...")

            while self.running:
                try:
                    if self.config.market_type == "futures":
                        await self._poll_futures()
                    else:
                        await self._poll_spot()
                    self.last_poll_ms = int(time.time() * 1000)
                    self.last_error = ""
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    self.last_error = str(exc)
                    self.log("ERROR", f"Poll cycle error: {exc}")

                self._broadcast("status", self.get_status())
                await asyncio.sleep(self.config.poll_interval_ms / 1000.0)
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            self.last_error = str(exc)
            self.running = False
            self.log("ERROR", f"Fatal copier error: {exc}")
            self._broadcast("status", self.get_status())
        finally:
            await self._close_exchanges(self._mexc, self._binance)
            self._mexc = None
            self._binance = None

    async def _take_initial_snapshot(self) -> None:
        assert self._mexc is not None
        if self.config.market_type == "spot":
            bal = await self._mexc.fetch_balance()
            totals = bal.get("total") or {}
            self._spot_balance_snapshot = {
                k: float(v) for k, v in totals.items() if v and float(v) > 0
            }
            if "USDT" in self._spot_balance_snapshot:
                self._balances["mexc_usdt"] = round(
                    self._spot_balance_snapshot["USDT"], 2
                )
        else:
            bal = await self._mexc.fetch_balance()
            usdt = float((bal.get("USDT") or {}).get("total") or 0.0)
            self._balances["mexc_usdt"] = round(usdt, 2)
            positions = await self._mexc.fetch_positions()
            for pos in positions:
                contracts = float(pos.get("contracts") or 0.0)
                if contracts > 0:
                    sym = pos.get("symbol") or ""
                    side = (pos.get("side") or "").lower()
                    self._futures_pos_snapshot[sym] = (side, contracts)

    def _normalize_watch_symbol(self, raw: str) -> str:
        s = raw.strip().upper().replace("-", "/")
        if "/" not in s:
            if s.endswith("USDT"):
                s = f"{s[:-4]}/USDT"
            else:
                s = f"{s}/USDT"
        if self.config.market_type == "futures" and ":USDT" not in s:
            s = f"{s}:USDT"
        return s

    async def _poll_spot(self) -> None:
        assert self._mexc is not None
        symbols_to_check: Set[str] = set()

        if self.config.watch_symbols:
            for s in self.config.watch_symbols:
                symbols_to_check.add(self._normalize_watch_symbol(s))
        else:
            # Auto-detect traded symbols via balance changes
            bal = await self._mexc.fetch_balance()
            totals = bal.get("total") or {}
            current: Dict[str, float] = {
                k: float(v) for k, v in totals.items() if v and float(v) > 0
            }
            if "USDT" in current:
                self._balances["mexc_usdt"] = round(current["USDT"], 2)

            all_assets = set(current.keys()) | set(self._spot_balance_snapshot.keys())
            for asset in all_assets:
                if asset in ("USDT", "USDC", "BUSD"):
                    continue
                prev = self._spot_balance_snapshot.get(asset, 0.0)
                curr = current.get(asset, 0.0)
                if abs(curr - prev) > 1e-10:
                    pair = f"{asset}/USDT"
                    if self._mexc.markets and pair in self._mexc.markets:
                        symbols_to_check.add(pair)
            self._spot_balance_snapshot = current

        for sym in symbols_to_check:
            trades = await self._mexc.fetch_my_trades(
                sym, since=self.started_at_ms - 2000, limit=20
            )
            for tr in trades:
                await self._handle_mexc_trade(tr)

    async def _poll_futures(self) -> None:
        assert self._mexc is not None
        symbols_to_check: Set[str] = set()

        if self.config.watch_symbols:
            for s in self.config.watch_symbols:
                symbols_to_check.add(self._normalize_watch_symbol(s))

        positions = await self._mexc.fetch_positions()
        current_pos: Dict[str, Tuple[str, float]] = {}
        for pos in positions:
            contracts = float(pos.get("contracts") or 0.0)
            sym = pos.get("symbol") or ""
            side = (pos.get("side") or "").lower()
            if contracts > 0 and sym:
                current_pos[sym] = (side, contracts)

        all_syms = set(current_pos.keys()) | set(self._futures_pos_snapshot.keys())
        changed_syms: List[str] = []
        for sym in all_syms:
            if current_pos.get(sym) != self._futures_pos_snapshot.get(sym):
                changed_syms.append(sym)
                if not self.config.watch_symbols:
                    symbols_to_check.add(sym)

        self._futures_pos_snapshot = current_pos

        for sym in symbols_to_check:
            try:
                trades = await self._mexc.fetch_my_trades(
                    sym, since=self.started_at_ms - 2000, limit=20
                )
                for tr in trades:
                    await self._handle_mexc_trade(tr)
            except Exception as exc:
                self.log("WARN", f"fetch_my_trades({sym}) failed: {exc}")

    # ---------- Trade processing & execution ----------

    async def _handle_mexc_trade(self, trade: Dict[str, Any]) -> None:
        trade_id = str(trade.get("id") or trade.get("order") or "")
        ts = int(trade.get("timestamp") or 0)
        if not trade_id or ts < self.started_at_ms - 2000:
            return
        if self.storage.is_seen(trade_id):
            return
        self.storage.mark_seen(trade_id)

        symbol = str(trade.get("symbol") or "")
        side = str(trade.get("side") or "").lower()
        qty = float(trade.get("amount") or 0.0)
        price = float(trade.get("price") or 0.0)

        await self._execute_copy(
            mexc_trade_id=trade_id,
            mexc_symbol=symbol,
            mexc_side=side,
            mexc_qty=qty,
            mexc_price=price,
            detected_at=time.perf_counter(),
        )

    def _map_to_binance_symbol(
        self, mexc_symbol: str, binance_markets: Optional[Dict[str, Any]]
    ) -> Tuple[Optional[str], float]:
        """Returns (binance_symbol, qty_divisor). qty_divisor is 1000 when mapping PEPE -> 1000PEPE."""
        clean = mexc_symbol.split(":")[0].upper()
        mapped = self.config.symbol_map.get(clean, clean)

        def _fmt(pair: str) -> str:
            if self.config.market_type == "futures" and ":USDT" not in pair:
                return f"{pair}:USDT"
            return pair

        qty_divisor = 1.0
        if mapped.startswith("1000") and not clean.startswith("1000"):
            qty_divisor = 1000.0

        candidate = _fmt(mapped)
        if not binance_markets:
            return candidate, qty_divisor

        if candidate in binance_markets:
            return candidate, qty_divisor

        # Auto-fallback for meme tokens like PEPE -> 1000PEPE on Binance Futures
        base, _, quote = clean.partition("/")
        if self.config.market_type == "futures" and not base.startswith("1000"):
            alt = _fmt(f"1000{base}/{quote}")
            if alt in binance_markets:
                return alt, 1000.0

        return None, 1.0

    async def _execute_copy(
        self,
        *,
        mexc_trade_id: str,
        mexc_symbol: str,
        mexc_side: str,
        mexc_qty: float,
        mexc_price: float,
        detected_at: float,
        force_simulate: bool = False,
    ) -> Dict[str, Any]:
        cfg = self.config
        clean_sym = mexc_symbol.split(":")[0].upper()
        ignored = {s.strip().upper().replace("-", "/") for s in cfg.ignore_symbols if s.strip()}

        if clean_sym in ignored:
            rec = self.storage.record_trade(
                mexc_trade_id=mexc_trade_id,
                market_type=cfg.market_type,
                mexc_symbol=clean_sym,
                mexc_side=mexc_side,
                mexc_qty=mexc_qty,
                mexc_price=mexc_price,
                status="SKIPPED",
                note="Symbol is in ignore list",
            )
            self.log("INFO", f"Skipped {clean_sym} (ignore list)")
            self._broadcast("trade", rec)
            return rec

        binance_markets = self._binance.markets if self._binance else None
        binance_symbol, qty_divisor = self._map_to_binance_symbol(
            mexc_symbol, binance_markets
        )
        if not binance_symbol:
            rec = self.storage.record_trade(
                mexc_trade_id=mexc_trade_id,
                market_type=cfg.market_type,
                mexc_symbol=clean_sym,
                mexc_side=mexc_side,
                mexc_qty=mexc_qty,
                mexc_price=mexc_price,
                status="SKIPPED",
                note="Pair not found on Binance",
            )
            self.log("WARN", f"Skipped {clean_sym}: pair not listed on Binance {cfg.market_type}")
            self._broadcast("trade", rec)
            return rec

        # Direction: same or hedge
        if cfg.copy_direction == "hedge":
            binance_side = "sell" if mexc_side == "buy" else "buy"
        else:
            binance_side = mexc_side

        target_qty = (mexc_qty * cfg.volume_multiplier) / qty_divisor
        est_price = mexc_price * qty_divisor
        notional = target_qty * est_price

        if notional < cfg.min_order_usdt:
            rec = self.storage.record_trade(
                mexc_trade_id=mexc_trade_id,
                market_type=cfg.market_type,
                mexc_symbol=clean_sym,
                mexc_side=mexc_side,
                mexc_qty=mexc_qty,
                mexc_price=mexc_price,
                binance_symbol=binance_symbol,
                binance_side=binance_side,
                binance_qty=target_qty,
                status="SKIPPED",
                note=f"Order value ${notional:.2f} < min ${cfg.min_order_usdt:.2f}",
            )
            self.log("INFO", f"Skipped {clean_sym}: ${notional:.2f} below min limit")
            self._broadcast("trade", rec)
            return rec

        note = ""
        if cfg.max_order_usdt > 0 and notional > cfg.max_order_usdt and est_price > 0:
            target_qty = cfg.max_order_usdt / est_price
            note = f"Capped to max ${cfg.max_order_usdt:.2f}"

        is_dry = cfg.dry_run or force_simulate

        if is_dry:
            sim_price = est_price
            if self._binance is not None:
                try:
                    ticker = await self._binance.fetch_ticker(binance_symbol)
                    if ticker and ticker.get("last"):
                        sim_price = float(ticker["last"])
                except Exception:
                    pass
            latency_ms = int((time.perf_counter() - detected_at) * 1000)
            rec = self.storage.record_trade(
                mexc_trade_id=mexc_trade_id,
                market_type=cfg.market_type,
                mexc_symbol=clean_sym,
                mexc_side=mexc_side,
                mexc_qty=mexc_qty,
                mexc_price=mexc_price,
                binance_symbol=binance_symbol.split(":")[0],
                binance_side=binance_side,
                binance_qty=round(target_qty, 6),
                binance_price=round(sim_price, 6),
                binance_order_id=f"DRY-{int(time.time() * 1000)}",
                status="SIMULATED",
                latency_ms=latency_ms,
                note=note or "Dry run simulation",
            )
            self.log(
                "INFO",
                f"[DRY RUN] {clean_sym} {mexc_side.upper()} {mexc_qty} -> "
                f"Binance {binance_symbol.split(':')[0]} {binance_side.upper()} "
                f"{round(target_qty, 6)} @ ~{round(sim_price, 6)} ({latency_ms}ms)",
            )
            self._broadcast("trade", rec)
            self._broadcast("status", self.get_status())
            return rec

        # LIVE execution on Binance
        assert self._binance is not None
        try:
            if cfg.market_type == "futures" and binance_symbol not in self._leverage_set:
                try:
                    await self._binance.set_leverage(cfg.leverage, binance_symbol)
                    self._leverage_set.add(binance_symbol)
                except Exception as lev_exc:
                    self.log("WARN", f"Could not set leverage for {binance_symbol}: {lev_exc}")

            precise_qty = float(self._binance.amount_to_precision(binance_symbol, target_qty))
            order = await self._binance.create_market_order(
                binance_symbol, binance_side, precise_qty
            )
            latency_ms = int((time.perf_counter() - detected_at) * 1000)
            fill_price = float(order.get("average") or order.get("price") or est_price)
            filled_qty = float(order.get("filled") or precise_qty)
            order_id = str(order.get("id") or "")

            rec = self.storage.record_trade(
                mexc_trade_id=mexc_trade_id,
                market_type=cfg.market_type,
                mexc_symbol=clean_sym,
                mexc_side=mexc_side,
                mexc_qty=mexc_qty,
                mexc_price=mexc_price,
                binance_symbol=binance_symbol.split(":")[0],
                binance_side=binance_side,
                binance_qty=filled_qty,
                binance_price=fill_price,
                binance_order_id=order_id,
                status="FILLED",
                latency_ms=latency_ms,
                note=note or "Copied live",
            )
            self.log(
                "INFO",
                f"[LIVE] {clean_sym} {mexc_side.upper()} {mexc_qty} -> "
                f"Binance {binance_symbol.split(':')[0]} {binance_side.upper()} "
                f"{filled_qty} @ {fill_price} ({latency_ms}ms)",
            )
            self._broadcast("trade", rec)
            self._broadcast("status", self.get_status())
            return rec
        except Exception as exc:
            latency_ms = int((time.perf_counter() - detected_at) * 1000)
            rec = self.storage.record_trade(
                mexc_trade_id=mexc_trade_id,
                market_type=cfg.market_type,
                mexc_symbol=clean_sym,
                mexc_side=mexc_side,
                mexc_qty=mexc_qty,
                mexc_price=mexc_price,
                binance_symbol=binance_symbol.split(":")[0],
                binance_side=binance_side,
                binance_qty=round(target_qty, 6),
                status="ERROR",
                latency_ms=latency_ms,
                note=str(exc)[:240],
            )
            self.log("ERROR", f"Binance order failed for {binance_symbol}: {exc}")
            self._broadcast("trade", rec)
            self._broadcast("status", self.get_status())
            return rec

    async def simulate_sample_trade(
        self, symbol: str = "BTC/USDT", side: str = "buy", qty: float = 0.002, price: float = 95000.0
    ) -> Dict[str, Any]:
        fake_id = f"TEST-{int(time.time() * 1000)}"
        return await self._execute_copy(
            mexc_trade_id=fake_id,
            mexc_symbol=symbol,
            mexc_side=side.lower(),
            mexc_qty=qty,
            mexc_price=price,
            detected_at=time.perf_counter(),
            force_simulate=True,
        )

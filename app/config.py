from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Dict, List, Literal, Optional
from pydantic import BaseModel, Field

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
CONFIG_PATH = DATA_DIR / "config.json"


class CopierConfig(BaseModel):
    # API credentials
    mexc_api_key: str = ""
    mexc_api_secret: str = ""
    binance_api_key: str = ""
    binance_api_secret: str = ""

    # Core mode
    market_type: Literal["spot", "futures"] = "futures"
    copy_direction: Literal["same", "hedge"] = "same"
    dry_run: bool = True

    # Sizing & risk limits
    volume_multiplier: float = Field(default=1.0, gt=0.0, le=100.0)
    min_order_usdt: float = Field(default=6.0, ge=0.0)
    max_order_usdt: float = Field(default=500.0, ge=0.0)
    leverage: int = Field(default=5, ge=1, le=125)

    # Telegram notifications (optional)
    telegram_enabled: bool = False
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""

    # Polling & filtering
    poll_interval_ms: int = Field(default=600, ge=300, le=30000)
    watch_symbols: List[str] = Field(default_factory=list)
    ignore_symbols: List[str] = Field(default_factory=list)
    symbol_map: Dict[str, str] = Field(
        default_factory=lambda: {
            "PEPE/USDT": "1000PEPE/USDT",
            "SHIB/USDT": "1000SHIB/USDT",
            "FLOKI/USDT": "1000FLOKI/USDT",
            "BONK/USDT": "1000BONK/USDT",
        }
    )


def mask_secret(value: str) -> str:
    if not value:
        return ""
    if len(value) <= 8:
        return "*" * len(value)
    return f"{value[:4]}{'*' * (len(value) - 8)}{value[-4:]}"


def load_config() -> CopierConfig:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    if not CONFIG_PATH.exists():
        cfg = CopierConfig()
        save_config(cfg)
        return cfg
    try:
        raw = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        return CopierConfig(**raw)
    except Exception:
        return CopierConfig()


def save_config(cfg: CopierConfig) -> CopierConfig:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    CONFIG_PATH.write_text(
        json.dumps(cfg.model_dump(), indent=2, ensure_ascii=False),
        encoding="utf-8",
    )
    try:
        os.chmod(CONFIG_PATH, 0o600)
    except OSError:
        pass
    return cfg


def config_for_ui(cfg: CopierConfig) -> dict:
    data = cfg.model_dump()
    data["mexc_api_key_masked"] = mask_secret(cfg.mexc_api_key)
    data["mexc_api_secret_masked"] = mask_secret(cfg.mexc_api_secret)
    data["binance_api_key_masked"] = mask_secret(cfg.binance_api_key)
    data["binance_api_secret_masked"] = mask_secret(cfg.binance_api_secret)
    data["telegram_bot_token_masked"] = mask_secret(cfg.telegram_bot_token)
    data["has_mexc_keys"] = bool(cfg.mexc_api_key and cfg.mexc_api_secret)
    data["has_binance_keys"] = bool(cfg.binance_api_key and cfg.binance_api_secret)
    data["has_telegram"] = bool(cfg.telegram_bot_token and cfg.telegram_chat_id)
    # Do not leak raw secrets to browser
    data["mexc_api_key"] = ""
    data["mexc_api_secret"] = ""
    data["binance_api_key"] = ""
    data["binance_api_secret"] = ""
    data["telegram_bot_token"] = ""
    return data


def merge_ui_config(existing: CopierConfig, incoming: dict) -> CopierConfig:
    merged = existing.model_dump()
    secret_fields = {
        "mexc_api_key",
        "mexc_api_secret",
        "binance_api_key",
        "binance_api_secret",
        "telegram_bot_token",
    }
    for key, val in incoming.items():
        if key not in merged:
            continue
        if key in secret_fields:
            # Keep existing secret if UI sent empty string or masked placeholder
            if isinstance(val, str) and val.strip() and "*" not in val:
                merged[key] = val.strip()
        else:
            merged[key] = val
    return CopierConfig(**merged)

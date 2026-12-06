#!/usr/bin/env python3
"""2-hour in-memory 15s (and 10-minute 5s) K-line hot ring buffer HTTP service."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
import logging
import os
from pathlib import Path
import sys
import time
from typing import Optional

from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse
import orjson
import uvicorn
import zmq
import zmq.asyncio

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.config import ZMQ_ENDPOINT, ZMQ_RCVHWM  # noqa: E402
from core.hot_store import EARLY_BUYER_LIMIT, HotKlineStore  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("services.kline_hot")

KLINE_INTERNAL_TOKEN = os.getenv("KLINE_INTERNAL_TOKEN", "").strip()
PRUNE_INTERVAL_SEC = int(os.getenv("KLINE_HOT_PRUNE_INTERVAL_SEC", "60"))
SNAPSHOT_INTERVAL_SEC = int(os.getenv("KLINE_HOT_SNAPSHOT_INTERVAL_SEC", "600"))
VALID_INTERVALS_SEC = {5, 15, 30, 60, 180, 300, 900, 1800, 3600}

store = HotKlineStore()
_stop_event = asyncio.Event()


async def _zmq_consumer_loop() -> None:
    ctx = zmq.asyncio.Context()
    sock = ctx.socket(zmq.SUB)
    sock.setsockopt(zmq.RCVHWM, ZMQ_RCVHWM)
    sock.setsockopt(zmq.SUBSCRIBE, b"buy:")
    sock.setsockopt(zmq.SUBSCRIBE, b"sell:")
    sock.setsockopt(zmq.SUBSCRIBE, b"create:")
    sock.connect(ZMQ_ENDPOINT)
    logger.info("HotKlineService subscribed ZMQ %s (topics: buy:, sell:, create:)", ZMQ_ENDPOINT)

    try:
        while not _stop_event.is_set():
            try:
                frames = await asyncio.wait_for(sock.recv_multipart(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            payload = frames[-1] if frames else b""
            if not payload:
                continue
            try:
                ev = orjson.loads(payload)
            except Exception:
                continue
            if isinstance(ev, dict):
                store.ingest_event(ev)
    except asyncio.CancelledError:
        pass
    finally:
        sock.close(linger=0)
        ctx.term()


async def _prune_loop() -> None:
    try:
        while not _stop_event.is_set():
            await asyncio.sleep(PRUNE_INTERVAL_SEC)
            d15, d5 = store.prune()
            st = store.stats()
            logger.info(
                "Hot stats: mints_15s=%d bars_15s=%d bars_5s=%d events=%d sol_usd=%.2f rss=%.1fMB pruned=(%d,%d)",
                st["mints_15s"], st["bars_15s"], st["bars_5s"],
                st["events_processed"], st["sol_usd"] or 0.0, st["max_rss_mb"], d15, d5,
            )
    except asyncio.CancelledError:
        pass


async def _snapshot_loop() -> None:
    if SNAPSHOT_INTERVAL_SEC <= 0:
        return
    try:
        while not _stop_event.is_set():
            await asyncio.sleep(SNAPSHOT_INTERVAL_SEC)
            await store.save_snapshot_async()
    except asyncio.CancelledError:
        pass


@asynccontextmanager
async def lifespan(_app: FastAPI):
    _stop_event.clear()
    store.load_snapshot()
    tasks = [
        asyncio.create_task(_zmq_consumer_loop()),
        asyncio.create_task(_prune_loop()),
    ]
    if SNAPSHOT_INTERVAL_SEC > 0:
        tasks.append(asyncio.create_task(_snapshot_loop()))
    try:
        yield
    finally:
        _stop_event.set()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        store.save_snapshot()


app = FastAPI(title="Pump 2h In-Memory Hot K-line Service", lifespan=lifespan)


def _check_token(x_internal_token: Optional[str]) -> None:
    if KLINE_INTERNAL_TOKEN and (x_internal_token or "").strip() != KLINE_INTERNAL_TOKEN:
        raise HTTPException(status_code=403, detail="invalid internal token")


@app.get("/hot/health")
async def hot_health(x_internal_token: Optional[str] = Header(default=None)):
    _check_token(x_internal_token)
    return store.stats()


@app.get("/hot/klines")
async def hot_klines(
    mint: str = Query(..., min_length=20, max_length=64),
    from_ts: Optional[int] = Query(None),
    to_ts: Optional[int] = Query(None),
    interval: int = Query(15, description="5,15,30,60,180,300,900,1800,3600"),
    source: str = Query("unified"),
    currency: str = Query("sol"),
    limit: int = Query(500, ge=1, le=5000),
    x_internal_token: Optional[str] = Header(default=None),
):
    _check_token(x_internal_token)
    if interval not in VALID_INTERVALS_SEC:
        return JSONResponse(status_code=400, content={"error": f"interval must be one of {sorted(VALID_INTERVALS_SEC)}"})
    return store.query_klines(
        mint=mint.strip(),
        from_ts=from_ts,
        to_ts=to_ts,
        interval_sec=interval,
        source=source,
        currency=currency,
        limit=limit,
    )


@app.get("/hot/early_buyers")
async def hot_early_buyers(
    mint: str = Query(..., min_length=20, max_length=64),
    wallet: Optional[str] = Query(None, description="Optional wallet to check rank"),
    limit: int = Query(EARLY_BUYER_LIMIT, ge=1, le=50),
    x_internal_token: Optional[str] = Header(default=None),
):
    _check_token(x_internal_token)
    return store.query_early_buyers(
        mint=mint.strip(),
        wallet=wallet.strip() if wallet else None,
        limit=limit,
    )


@app.get("/hot/snapshot")
async def hot_snapshot(
    mint: str = Query(..., min_length=20, max_length=64),
    ts: Optional[int] = Query(None, description="Reference unix timestamp in seconds (default: now)"),
    lookbacks: str = Query("30,60,180,300", description="Comma-separated lookback seconds"),
    currency: str = Query("sol", description="sol / usd"),
    ref_price: Optional[float] = Query(None, description="Optional buy price for pct change"),
    x_internal_token: Optional[str] = Header(default=None),
):
    _check_token(x_internal_token)
    ts_val = int(ts) if ts is not None else int(time.time())
    lb_list: list[int] = [int(p.strip()) for p in lookbacks.split(",") if p.strip().isdigit() and int(p.strip()) > 0]
    if not lb_list:
        lb_list = [30, 60, 180, 300]
    return store.pre_buy_snapshot(
        mint=mint.strip(),
        ts_sec=ts_val,
        lookbacks=lb_list,
        currency=currency,
        ref_price=ref_price,
    )


if __name__ == "__main__":
    host = os.getenv("KLINE_HOT_HOST", "0.0.0.0")
    port = int(os.getenv("KLINE_HOT_PORT", "19181"))
    uvicorn.run(app, host=host, port=port, log_level="info")

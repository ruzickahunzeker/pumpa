#!/usr/bin/env python3
"""Read-only DuckDB HTTP query service for 15s K-line Parquet archives.

Runs on the 8G archive server (10.16.0.2:19182).
Reads daily/YYYY_MM_DD.parquet, hourly/YYYY_MM_DD/HH.parquet, manifest.json,
and sol_usd_1h.json produced by scripts/pumpapi_to_kline_15s.py.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any, Optional

import duckdb
from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse
import uvicorn

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("kline_query_service")

KLINE_DATA_DIR = Path(os.getenv("KLINE_DATA_DIR", str(ROOT / "data" / "kline_15s")))
KLINE_INTERNAL_TOKEN = os.getenv("KLINE_INTERNAL_TOKEN", "").strip()
DUCKDB_MEMORY_LIMIT = os.getenv("KLINE_DUCKDB_MEMORY_LIMIT", "2GB")
DUCKDB_THREADS = int(os.getenv("KLINE_DUCKDB_THREADS", "2"))
QUERY_MAX_CONCURRENCY = max(1, int(os.getenv("KLINE_QUERY_MAX_CONCURRENCY", "2")))

_CACHE_LOCK = threading.Lock()
_MANIFEST_CACHE: dict[str, tuple[tuple[int, ...], float, dict[str, Any]]] = {}
_RATES_CACHE: dict[str, tuple[int, int, list[tuple[int, float]]]] = {}
_LIFECYCLE_FILES_CACHE: dict[str, tuple[tuple[int, ...], float, list[tuple[str, Path]], dict[str, list[tuple[str, Path]]]]] = {}
_QUERY_SEM: Optional[asyncio.Semaphore] = None
_QUERY_SEM_LOOP: Optional[asyncio.AbstractEventLoop] = None


def _get_query_semaphore() -> asyncio.Semaphore:
    global _QUERY_SEM, _QUERY_SEM_LOOP
    loop = asyncio.get_running_loop()
    if _QUERY_SEM is None or _QUERY_SEM_LOOP is not loop:
        _QUERY_SEM = asyncio.Semaphore(QUERY_MAX_CONCURRENCY)
        _QUERY_SEM_LOOP = loop
    return _QUERY_SEM

INNER_POOLS = tuple(
    p.strip().lower()
    for p in os.getenv("KLINE_INNER_POOLS", "pump,pumpfun,bonding").split(",")
    if p.strip()
)
OUTER_POOLS = tuple(
    p.strip().lower()
    for p in os.getenv(
        "KLINE_OUTER_POOLS",
        "pump-amm,pump_amm,raydium,fluxbeam,meteora,orca",
    ).split(",")
    if p.strip()
)

VALID_INTERVALS_SEC = {15, 30, 60, 180, 300, 900, 1800, 3600, 14400, 86400}

app = FastAPI(title="Pump 15s K-line Archive Query Service")


def _check_token(x_internal_token: Optional[str]) -> None:
    if KLINE_INTERNAL_TOKEN and (x_internal_token or "").strip() != KLINE_INTERNAL_TOKEN:
        raise HTTPException(status_code=403, detail="invalid internal token")


def _safe_mtime_ns(p: Path) -> int:
    try:
        return p.stat().st_mtime_ns
    except OSError:
        return -1


def load_manifest(data_dir: Path = KLINE_DATA_DIR) -> dict[str, Any]:
    cache_key = str(data_dir.resolve())
    m_path = data_dir / "manifest.json"
    try:
        st = m_path.stat()
        sig: tuple[int, ...] = (1, st.st_mtime_ns, st.st_size)
        with _CACHE_LOCK:
            cached = _MANIFEST_CACHE.get(cache_key)
            if cached is not None and cached[0] == sig:
                return cached[2]
        parsed = json.loads(m_path.read_text())
        if isinstance(parsed, dict):
            with _CACHE_LOCK:
                _MANIFEST_CACHE[cache_key] = (sig, time.monotonic(), parsed)
            return parsed
    except FileNotFoundError:
        pass
    except Exception:
        pass

    # Fallback scan if manifest.json not yet written (e.g. user copied Colab daily files)
    daily_dir = data_dir / "daily"
    hourly_dir = data_dir / "hourly"
    now_mono = time.monotonic()
    fallback_sig = (0, _safe_mtime_ns(daily_dir), _safe_mtime_ns(hourly_dir))
    with _CACHE_LOCK:
        cached = _MANIFEST_CACHE.get(cache_key)
        if cached is not None and cached[0] == fallback_sig and (now_mono - cached[1]) < 5.0:
            return cached[2]

    daily_dates = sorted(f.stem for f in daily_dir.glob("????_??_??.parquet")) if daily_dir.exists() else []
    hourly_dates: dict[str, list[str]] = {}
    latest_ts = 0
    for d in daily_dates:
        dt = datetime.strptime(d, "%Y_%m_%d").replace(tzinfo=timezone.utc) + timedelta(days=1)
        latest_ts = max(latest_ts, int(dt.timestamp()))
    if hourly_dir.exists():
        for dp in sorted(hourly_dir.glob("????_??_??")):
            if dp.is_dir():
                hrs = sorted(p.stem for p in dp.glob("??.parquet"))
                if hrs:
                    hourly_dates[dp.name] = hrs
                    dt = datetime.strptime(f"{dp.name}_{hrs[-1]}", "%Y_%m_%d_%H").replace(tzinfo=timezone.utc) + timedelta(hours=1)
                    latest_ts = max(latest_ts, int(dt.timestamp()))
    result = {
        "updated_at": int(time.time()),
        "archive_ready_ts": latest_ts,
        "daily_dates": daily_dates,
        "hourly_dates": hourly_dates,
    }
    with _CACHE_LOCK:
        _MANIFEST_CACHE[cache_key] = (fallback_sig, now_mono, result)
    return result


def load_sol_usd_rates(data_dir: Path = KLINE_DATA_DIR) -> list[tuple[int, float]]:
    p = data_dir / "sol_usd_1h.json"
    cache_key = str(p.resolve())
    try:
        st = p.stat()
    except FileNotFoundError:
        with _CACHE_LOCK:
            _RATES_CACHE.pop(cache_key, None)
        return []
    except OSError:
        return []

    with _CACHE_LOCK:
        cached = _RATES_CACHE.get(cache_key)
        if cached is not None and cached[0] == st.st_mtime_ns and cached[1] == st.st_size:
            return cached[2]

    try:
        raw = json.loads(p.read_text())
        rates = sorted((int(k), float(v)) for k, v in raw.items() if float(v) > 0)
        with _CACHE_LOCK:
            _RATES_CACHE[cache_key] = (st.st_mtime_ns, st.st_size, rates)
        return rates
    except Exception:
        return []


def lookup_sol_usd(ts_sec: int, rates: list[tuple[int, float]], default_rate: float = 0.0) -> float:
    if not rates:
        return default_rate
    # Binary search for nearest hour <= ts_sec
    lo, hi = 0, len(rates) - 1
    if ts_sec <= rates[0][0]:
        return rates[0][1]
    if ts_sec >= rates[-1][0]:
        return rates[-1][1]
    while lo <= hi:
        mid = (lo + hi) // 2
        if rates[mid][0] <= ts_sec:
            lo = mid + 1
        else:
            hi = mid - 1
    return rates[max(0, hi)][1]


def select_parquet_files(
    data_dir: Path,
    manifest: dict[str, Any],
    from_ts: Optional[int],
    to_ts: Optional[int],
    max_days_default: int = 7,
) -> list[str]:
    """Select only the exact daily/hourly Parquet files overlapping [from_ts, to_ts]."""
    now_ts = int(time.time())
    eff_to = to_ts if to_ts is not None else now_ts
    eff_from = from_ts if from_ts is not None else (eff_to - max_days_default * 86400)
    if eff_from > eff_to:
        return []

    start_day = datetime.fromtimestamp(eff_from, tz=timezone.utc).strftime("%Y_%m_%d")
    end_day = datetime.fromtimestamp(eff_to, tz=timezone.utc).strftime("%Y_%m_%d")

    daily_set = set(manifest.get("daily_dates") or [])
    hourly_map: dict[str, list[str]] = manifest.get("hourly_dates") or {}

    selected: list[str] = []
    # Walk each UTC date in range
    cur = datetime.strptime(start_day, "%Y_%m_%d").replace(tzinfo=timezone.utc)
    end_dt = datetime.strptime(end_day, "%Y_%m_%d").replace(tzinfo=timezone.utc)
    while cur <= end_dt:
        d_str = cur.strftime("%Y_%m_%d")
        if d_str in daily_set:
            fp = data_dir / "daily" / f"{d_str}.parquet"
            if fp.exists():
                selected.append(str(fp))
        elif d_str in hourly_map:
            for hh in hourly_map[d_str]:
                h_start = int(cur.replace(hour=int(hh)).timestamp())
                h_end = h_start + 3600
                if h_end < eff_from or h_start > eff_to:
                    continue
                fp = data_dir / "hourly" / d_str / f"{hh}.parquet"
                if fp.exists():
                    selected.append(str(fp))
        cur += timedelta(days=1)
    return selected


def _is_inner_pool(pool: str) -> bool:
    p = (pool or "").strip().lower()
    return p in INNER_POOLS or any(k == p for k in INNER_POOLS)


def _is_outer_pool(pool: str) -> bool:
    p = (pool or "").strip().lower()
    if not p or _is_inner_pool(p):
        return False
    return any(k in p for k in OUTER_POOLS)


def _compute_candle_ratios(o: float, h: float, l: float, c: float) -> tuple[float, float, float]:
    span = h - l
    if span <= 0:
        return 0.0, 0.0, 0.0
    body = abs(c - o) / span
    upper = (h - max(o, c)) / span
    lower = (min(o, c) - l) / span
    return round(body, 4), round(upper, 4), round(lower, 4)


def query_archive_klines(
    *,
    data_dir: Path,
    mint: str,
    from_ts: Optional[int] = None,
    to_ts: Optional[int] = None,
    interval_sec: int = 60,
    source: str = "unified",
    currency: str = "sol",
    limit: int = 500,
    fallback_sol_usd: float = 0.0,
) -> dict[str, Any]:
    t0 = time.perf_counter()
    manifest = load_manifest(data_dir)
    files = select_parquet_files(data_dir, manifest, from_ts, to_ts)
    if not files:
        return {
            "mint": mint,
            "source": source,
            "currency": currency,
            "interval_sec": interval_sec,
            "archive_ready_ts": manifest.get("archive_ready_ts", 0),
            "files_scanned": 0,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
            "candles": [],
        }

    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}';")
        con.execute(f"SET threads = {DUCKDB_THREADS};")
        # Direct comparison on bar_time (instead of wrapping in epoch(bar_time))
        # preserves Parquet row-group min/max statistics pushdown.
        where_parts = ["mint = ?"]
        params: list[Any] = [mint]
        if from_ts is not None:
            where_parts.append("bar_time >= to_timestamp(?)")
            params.append(int(from_ts))
        if to_ts is not None:
            where_parts.append("bar_time <= to_timestamp(?)")
            params.append(int(to_ts))
        where_sql = " AND ".join(where_parts)

        sql_tpl = f"""
            SELECT
                pool,
                epoch(bar_time)::BIGINT AS ts,
                open,
                high,
                low,
                close,
                end_mcap_sol,
                end_v_sol,
                buy_sol,
                sell_sol,
                buy_cnt,
                sell_cnt,
                unique_buyers,
                unique_sellers
            FROM read_parquet({{parquet_arg}})
            WHERE {where_sql}
            ORDER BY ts ASC, pool ASC
        """
        try:
            rows = con.execute(sql_tpl.format(parquet_arg="?"), [files, *params]).fetchall()
        except duckdb.Error:
            rows = con.execute(
                sql_tpl.format(parquet_arg="?, union_by_name=true"),
                [files, *params],
            ).fetchall()
    finally:
        con.close()

    # Source filtering: inner / outer / unified (inner before first outer_ts, outer after) / full
    src = (source or "unified").strip().lower()
    if src == "inner":
        filtered = [r for r in rows if _is_inner_pool(r[0])]
    elif src == "outer":
        filtered = [r for r in rows if _is_outer_pool(r[0])]
    elif src in ("unified", "realtime_unified"):
        outer_ts_list = [r[1] for r in rows if _is_outer_pool(r[0])]
        outer_start_ts = min(outer_ts_list) if outer_ts_list else None
        if outer_start_ts is None:
            filtered = rows
        else:
            filtered = [
                r for r in rows
                if (r[1] < outer_start_ts and _is_inner_pool(r[0]))
                or (r[1] >= outer_start_ts and _is_outer_pool(r[0]))
            ]
    else:
        filtered = rows

    # Aggregate into requested interval_sec buckets
    buckets: dict[int, dict[str, Any]] = {}
    for r in filtered:
        pool, ts, o, h, l, c, mcap_sol, v_sol, b_sol, s_sol, b_cnt, s_cnt, ub, us = r
        b_ts = (int(ts) // interval_sec) * interval_sec
        cur = buckets.get(b_ts)
        if cur is None:
            buckets[b_ts] = {
                "timestamp": b_ts,
                "pool": pool,
                "open": float(o),
                "high": float(h),
                "low": float(l),
                "close": float(c),
                "market_cap_sol": float(mcap_sol or 0.0),
                "v_sol": float(v_sol or 0.0),
                "buy_sol": float(b_sol or 0.0),
                "sell_sol": float(s_sol or 0.0),
                "buy_cnt": int(b_cnt or 0),
                "sell_cnt": int(s_cnt or 0),
                "unique_buyers": int(ub or 0),
                "unique_sellers": int(us or 0),
            }
        else:
            if float(h) > cur["high"]:
                cur["high"] = float(h)
            if float(l) < cur["low"]:
                cur["low"] = float(l)
            cur["close"] = float(c)
            cur["pool"] = pool
            if mcap_sol:
                cur["market_cap_sol"] = float(mcap_sol)
            if v_sol:
                cur["v_sol"] = float(v_sol)
            cur["buy_sol"] += float(b_sol or 0.0)
            cur["sell_sol"] += float(s_sol or 0.0)
            cur["buy_cnt"] += int(b_cnt or 0)
            cur["sell_cnt"] += int(s_cnt or 0)
            cur["unique_buyers"] += int(ub or 0)
            cur["unique_sellers"] += int(us or 0)

    ordered = [buckets[k] for k in sorted(buckets.keys())]
    if limit > 0 and len(ordered) > limit:
        ordered = ordered[-limit:]

    rates = load_sol_usd_rates(data_dir)
    use_usd = (currency or "sol").strip().lower() == "usd"

    candles: list[dict[str, Any]] = []
    for item in ordered:
        ts_val = item["timestamp"]
        sol_usd = lookup_sol_usd(ts_val, rates, fallback_sol_usd)
        mult = sol_usd if (use_usd and sol_usd > 0) else 1.0
        o = item["open"] * mult
        h = item["high"] * mult
        l = item["low"] * mult
        c = item["close"] * mult
        body_r, upper_r, lower_r = _compute_candle_ratios(o, h, l, c)
        vol_sol = item["buy_sol"] + item["sell_sol"]
        vol_usd = vol_sol * sol_usd if sol_usd > 0 else 0.0
        mc_sol = item["market_cap_sol"]
        mc_usd = mc_sol * sol_usd if (mc_sol > 0 and sol_usd > 0) else None
        candles.append({
            "timestamp": ts_val,
            "pool": item["pool"],
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "volume": round(vol_usd if use_usd else vol_sol, 6),
            "volume_sol": round(vol_sol, 6),
            "volume_usd": round(vol_usd, 4),
            "buy_sol": round(item["buy_sol"], 6),
            "sell_sol": round(item["sell_sol"], 6),
            "count": item["buy_cnt"] + item["sell_cnt"],
            "buy_cnt": item["buy_cnt"],
            "sell_cnt": item["sell_cnt"],
            "unique_buyers": item["unique_buyers"],
            "unique_sellers": item["unique_sellers"],
            "market_cap_sol": round(mc_sol, 4) if mc_sol > 0 else None,
            "market_cap_usd": round(mc_usd, 2) if mc_usd is not None else None,
            "v_sol": round(item["v_sol"], 4) if item["v_sol"] > 0 else None,
            "sol_usd": round(sol_usd, 4) if sol_usd > 0 else None,
            "body_ratio": body_r,
            "upper_ratio": upper_r,
            "lower_ratio": lower_r,
        })

    return {
        "mint": mint,
        "source": src,
        "currency": "usd" if use_usd else "sol",
        "interval_sec": interval_sec,
        "archive_ready_ts": manifest.get("archive_ready_ts", 0),
        "files_scanned": len(files),
        "elapsed_ms": round((time.perf_counter() - t0) * 1000, 2),
        "candles": candles,
    }


def select_lifecycle_files(
    data_dir: Path,
    from_ts: Optional[int] = None,
    to_ts: Optional[int] = None,
) -> list[str]:
    lc_root = data_dir / "lifecycle"
    daily_dir = lc_root / "daily"
    hourly_dir = lc_root / "hourly"
    if not daily_dir.exists() and not hourly_dir.exists():
        return []

    cache_key = str(lc_root.resolve())
    now_mono = time.monotonic()
    sig = (_safe_mtime_ns(daily_dir), _safe_mtime_ns(hourly_dir))
    with _CACHE_LOCK:
        cached = _LIFECYCLE_FILES_CACHE.get(cache_key)
        if cached is not None and cached[0] == sig and (now_mono - cached[1]) < 5.0:
            daily_items, hourly_map = cached[2], cached[3]
        else:
            daily_items = (
                sorted((p.stem, p) for p in daily_dir.glob("????_??_??.parquet"))
                if daily_dir.exists()
                else []
            )
            hourly_map = {}
            if hourly_dir.exists():
                for dp in sorted(hourly_dir.glob("????_??_??")):
                    if dp.is_dir():
                        hrs = sorted((p.stem, p) for p in dp.glob("??.parquet"))
                        if hrs:
                            hourly_map[dp.name] = hrs
            _LIFECYCLE_FILES_CACHE[cache_key] = (sig, now_mono, daily_items, hourly_map)

    daily_days = {d for d, _ in daily_items}
    start_day = datetime.fromtimestamp(from_ts, tz=timezone.utc).strftime("%Y_%m_%d") if from_ts is not None else None
    end_day = datetime.fromtimestamp(to_ts, tz=timezone.utc).strftime("%Y_%m_%d") if to_ts is not None else None

    selected: list[str] = []
    for day_str, p in daily_items:
        if start_day and day_str < start_day:
            continue
        if end_day and day_str > end_day:
            continue
        selected.append(str(p))

    for day_str, hrs in hourly_map.items():
        if day_str in daily_days:
            continue
        if start_day and day_str < start_day:
            continue
        if end_day and day_str > end_day:
            continue
        day_dt = datetime.strptime(day_str, "%Y_%m_%d").replace(tzinfo=timezone.utc)
        for hh, p in hrs:
            h_start = int(day_dt.replace(hour=int(hh)).timestamp())
            h_end = h_start + 3600
            if from_ts is not None and h_end < from_ts:
                continue
            if to_ts is not None and h_start > to_ts:
                continue
            selected.append(str(p))
    return selected


def query_archive_lifecycle(
    *,
    data_dir: Path,
    mint: str,
    action: str = "all",
    from_ts: Optional[int] = None,
    to_ts: Optional[int] = None,
) -> dict[str, Any]:
    files = select_lifecycle_files(data_dir, from_ts=from_ts, to_ts=to_ts)
    if not files:
        return {"mint": mint.strip(), "total": 0, "events": []}

    con = duckdb.connect()
    try:
        con.execute(f"SET memory_limit = '{DUCKDB_MEMORY_LIMIT}';")
        con.execute(f"SET threads = {DUCKDB_THREADS};")
        where_parts = ["mint = ?"]
        params: list[Any] = [mint.strip()]
        act = (action or "all").strip().lower()
        if act in ("create", "migrate"):
            where_parts.append("action = ?")
            params.append(act)
        if from_ts is not None:
            where_parts.append("ts_ms >= ?")
            params.append(int(from_ts) * 1000)
        if to_ts is not None:
            where_parts.append("ts_ms <= ?")
            params.append(int(to_ts) * 1000 + 999)
        where = " AND ".join(where_parts)

        sql_tpl = f"""
            SELECT action, mint, pool, pool_id, pool_created_by, quote_mint,
                   ts_ms, block, tx_index, creator, signature, name, symbol,
                   initial_buy, quote_amount, quote_in_pool, price_sol, market_cap_sol, market_cap_usd
            FROM read_parquet({{parquet_arg}})
            WHERE {where}
            ORDER BY ts_ms ASC, block ASC, tx_index ASC
            LIMIT 100
        """
        try:
            rows = con.execute(sql_tpl.format(parquet_arg="?"), [files, *params]).fetchall()
        except duckdb.Error:
            rows = con.execute(
                sql_tpl.format(parquet_arg="?, union_by_name=true"),
                [files, *params],
            ).fetchall()
    finally:
        con.close()
    cols = [
        "action", "mint", "pool", "pool_id", "pool_created_by", "quote_mint",
        "ts_ms", "block", "tx_index", "creator", "signature", "name", "symbol",
        "initial_buy", "quote_amount", "quote_in_pool", "price_sol", "market_cap_sol", "market_cap_usd",
    ]
    events = [dict(zip(cols, r)) for r in rows]
    return {"mint": mint.strip(), "total": len(events), "events": events}


@app.get("/archive/health")
async def archive_health(x_internal_token: Optional[str] = Header(default=None)):
    _check_token(x_internal_token)
    m = load_manifest(KLINE_DATA_DIR)
    return {
        "status": "ok",
        "data_dir": str(KLINE_DATA_DIR),
        "archive_ready_ts": m.get("archive_ready_ts", 0),
        "daily_count": len(m.get("daily_dates") or []),
        "hourly_days": len(m.get("hourly_dates") or {}),
    }


@app.get("/archive/manifest")
async def archive_manifest(x_internal_token: Optional[str] = Header(default=None)):
    _check_token(x_internal_token)
    return load_manifest(KLINE_DATA_DIR)


@app.get("/archive/lifecycle")
async def archive_lifecycle(
    mint: str = Query(..., min_length=20, max_length=64),
    action: str = Query("all", description="all / create / migrate"),
    from_ts: Optional[int] = Query(None),
    to_ts: Optional[int] = Query(None),
    x_internal_token: Optional[str] = Header(default=None),
):
    """Query create and pool-migration events from compact lifecycle Parquet files."""
    _check_token(x_internal_token)
    async with _get_query_semaphore():
        return await asyncio.to_thread(
            query_archive_lifecycle,
            data_dir=KLINE_DATA_DIR,
            mint=mint.strip(),
            action=action,
            from_ts=from_ts,
            to_ts=to_ts,
        )


@app.get("/archive/klines")
async def archive_klines(
    mint: str = Query(..., min_length=20, max_length=64),
    from_ts: Optional[int] = Query(None),
    to_ts: Optional[int] = Query(None),
    interval: int = Query(60, description="Bar interval in seconds: 15,30,60,180,300,900,1800,3600,14400,86400"),
    source: str = Query("unified", description="unified / inner / outer / full"),
    currency: str = Query("sol", description="sol / usd"),
    limit: int = Query(500, ge=1, le=5000),
    fallback_sol_usd: float = Query(0.0),
    x_internal_token: Optional[str] = Header(default=None),
):
    _check_token(x_internal_token)
    if interval not in VALID_INTERVALS_SEC:
        return JSONResponse(status_code=400, content={"error": f"interval must be one of {sorted(VALID_INTERVALS_SEC)}"})
    async with _get_query_semaphore():
        return await asyncio.to_thread(
            query_archive_klines,
            data_dir=KLINE_DATA_DIR,
            mint=mint.strip(),
            from_ts=from_ts,
            to_ts=to_ts,
            interval_sec=interval,
            source=source,
            currency=currency,
            limit=limit,
            fallback_sol_usd=fallback_sol_usd,
        )


if __name__ == "__main__":
    host = os.getenv("KLINE_QUERY_HOST", "0.0.0.0")
    port = int(os.getenv("KLINE_QUERY_PORT", "19182"))
    uvicorn.run(app, host=host, port=port, log_level="info")

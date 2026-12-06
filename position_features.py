#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Backfill K-line derived features for lh_positions.

Examples:
  python3 scripts/backfill_position_kline_features.py --window-hours 24 --limit 1000
  python3 scripts/backfill_position_kline_features.py --trader WALLET --only-closed
  python3 scripts/backfill_position_kline_features.py --mint MINT --recompute
"""

import argparse
import asyncio
import bisect
import os
import time
from dataclasses import dataclass
from pathlib import Path
import sys
from typing import Any

import asyncpg

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.kline_client import HybridKlineClient  # noqa: E402
from migrations.runner import apply_migrations  # noqa: E402


PG_DSN = os.getenv(
    "PG_DSN",
    "postgresql://sol:PASSWORD@localhost:5432/sol?options=-c%20search_path%3Dpublic",
)
POS_TABLE = os.getenv("POS_TABLE", "lh_positions")
FEATURE_TABLE = os.getenv("POSITION_KLINE_FEATURE_TABLE", "lh_position_kline_features")
KLINE_SOURCE = os.getenv("POSITION_KLINE_FEATURE_SOURCE", "hybrid_kline")
WINDOWS_MIN = (3, 5, 10, 15, 30)
MAX_WINDOW_SEC = max(WINDOWS_MIN) * 60
EXTRA_PAD_SEC = 5 * 60


@dataclass(frozen=True)
class KlinePoint:
    ts: int
    close: float | None
    high: float | None


def pct(now: float | None, base: float | None) -> float | None:
    if now is None or base is None or base <= 0:
        return None
    return round((now / base - 1.0) * 100.0, 4)


def at_or_before(points: list[KlinePoint], ts: int, tolerance_sec: int) -> KlinePoint | None:
    if not points:
        return None
    timestamps = [p.ts for p in points]
    idx = bisect.bisect_right(timestamps, ts) - 1
    if idx < 0:
        return None
    point = points[idx]
    if ts - point.ts > tolerance_sec:
        return None
    return point


def at_or_after(points: list[KlinePoint], ts: int, tolerance_sec: int) -> KlinePoint | None:
    if not points:
        return None
    timestamps = [p.ts for p in points]
    idx = bisect.bisect_left(timestamps, ts)
    if idx >= len(points):
        return None
    point = points[idx]
    if point.ts - ts > tolerance_sec:
        return None
    return point


def max_high_between(points: list[KlinePoint], start_ts: int, end_ts: int) -> float | None:
    if not points:
        return None
    timestamps = [p.ts for p in points]
    left = bisect.bisect_left(timestamps, start_ts)
    right = bisect.bisect_right(timestamps, end_ts)
    highs = [p.high for p in points[left:right] if p.high is not None]
    return max(highs) if highs else None


def compute_features(row: asyncpg.Record, points: list[KlinePoint], tolerance_sec: int) -> dict[str, Any]:
    open_sec = int(row["open_ts"] // 1000)
    close_ts = row["close_ts"]
    close_sec = int(close_ts // 1000) if close_ts else None

    values: dict[str, Any] = {}
    missing: list[str] = []

    buy_ref = at_or_before(points, open_sec, tolerance_sec)
    for minutes in WINDOWS_MIN:
        before = at_or_before(points, open_sec - minutes * 60, tolerance_sec)
        key = f"pre_{minutes}m_pct"
        values[key] = pct(buy_ref.close if buy_ref else None, before.close if before else None)
        if values[key] is None:
            missing.append(key)

    if close_sec is None:
        for minutes in WINDOWS_MIN:
            values[f"post_{minutes}m_pct"] = None
            values[f"post_{minutes}m_max_pct"] = None
        values["feature_status"] = "open_position"
        values["missing_reason"] = ",".join(missing + ["close_ts"]) if missing else "close_ts"
        return values

    sell_ref = at_or_before(points, close_sec, tolerance_sec)
    for minutes in WINDOWS_MIN:
        after = at_or_after(points, close_sec + minutes * 60, tolerance_sec)
        high = max_high_between(points, close_sec, close_sec + minutes * 60)
        post_key = f"post_{minutes}m_pct"
        max_key = f"post_{minutes}m_max_pct"
        values[post_key] = pct(after.close if after else None, sell_ref.close if sell_ref else None)
        values[max_key] = pct(high, sell_ref.close if sell_ref else None)
        if values[post_key] is None:
            missing.append(post_key)
        if values[max_key] is None:
            missing.append(max_key)

    expected_keys = [f"pre_{m}m_pct" for m in WINDOWS_MIN]
    expected_keys += [f"post_{m}m_pct" for m in WINDOWS_MIN]
    expected_keys += [f"post_{m}m_max_pct" for m in WINDOWS_MIN]
    present = sum(1 for key in expected_keys if values.get(key) is not None)
    if present == len(expected_keys):
        values["feature_status"] = "done"
        values["missing_reason"] = None
    elif present == 0:
        values["feature_status"] = "missing_kline"
        values["missing_reason"] = "no_usable_kline"
    else:
        values["feature_status"] = "partial"
        values["missing_reason"] = ",".join(missing[:32]) if missing else None
    return values


async def setup_table(conn: asyncpg.Connection) -> None:
    await apply_migrations(conn, only_prefixes=("004",))


async def fetch_positions(
    conn: asyncpg.Connection,
    limit: int,
    window_hours: int | None,
    trader: str,
    mint: str,
    only_closed: bool,
    recompute: bool,
) -> list[asyncpg.Record]:
    where = ["p.open_ts IS NOT NULL"]
    args: list[Any] = []

    if window_hours is not None:
        args.append(int(time.time() * 1000) - window_hours * 3600 * 1000)
        where.append(f"p.open_ts >= ${len(args)}")
    if trader:
        args.append(trader)
        where.append(f"p.trader = ${len(args)}")
    if mint:
        args.append(mint)
        where.append(f"p.mint = ${len(args)}")
    if only_closed:
        where.append("p.close_ts IS NOT NULL")
    if not recompute:
        where.append(
            "(f.position_id IS NULL OR f.feature_status IN "
            "('pending','partial','missing_kline','open_position','error'))"
        )

    args.append(limit)
    sql = f"""
        SELECT p.id, p.trader, p.mint, p.round, p.open_ts, p.close_ts
        FROM {POS_TABLE} p
        LEFT JOIN {FEATURE_TABLE} f ON f.position_id = p.id
        WHERE {" AND ".join(where)}
        ORDER BY p.open_ts DESC
        LIMIT ${len(args)}
    """
    return list(await conn.fetch(sql, *args))


async def fetch_klines(
    kline_client: HybridKlineClient,
    positions: list[asyncpg.Record],
) -> dict[str, list[KlinePoint]]:
    if not positions:
        return {}
    by_mint_bounds: dict[str, tuple[int, int]] = {}
    for r in positions:
        m = r["mint"]
        if not m:
            continue
        s = int(r["open_ts"] // 1000) - MAX_WINDOW_SEC - EXTRA_PAD_SEC
        e = int((r["close_ts"] or r["open_ts"]) // 1000) + MAX_WINDOW_SEC + EXTRA_PAD_SEC
        prev = by_mint_bounds.get(m)
        by_mint_bounds[m] = (s, e) if prev is None else (min(prev[0], s), max(prev[1], e))

    grouped: dict[str, list[KlinePoint]] = {}
    for m, (start_sec, end_sec) in by_mint_bounds.items():
        resp = await kline_client.fetch_klines(
            m,
            from_ts=start_sec,
            to_ts=end_sec,
            interval_sec=60,
            source="unified",
            currency="sol",
            limit=5000,
        )
        pts = [
            KlinePoint(
                ts=int(c["timestamp"]),
                close=float(c["close"]) if c.get("close") is not None else None,
                high=float(c["high"]) if c.get("high") is not None else None,
            )
            for c in (resp.get("candles") or [])
        ]
        if pts:
            grouped[m] = pts
    return grouped


async def upsert_features(conn: asyncpg.Connection, rows: list[tuple[Any, ...]]) -> None:
    if not rows:
        return
    await conn.executemany(
        f"""
        INSERT INTO {FEATURE_TABLE} (
            position_id, trader, mint, round, open_ts, close_ts,
            pre_3m_pct, pre_5m_pct, pre_10m_pct, pre_15m_pct, pre_30m_pct,
            post_3m_pct, post_5m_pct, post_10m_pct, post_15m_pct, post_30m_pct,
            post_3m_max_pct, post_5m_max_pct, post_10m_max_pct, post_15m_max_pct, post_30m_max_pct,
            kline_source, feature_status, missing_reason, computed_at, updated_at
        )
        VALUES (
            $1,$2,$3,$4,$5,$6,
            $7,$8,$9,$10,$11,
            $12,$13,$14,$15,$16,
            $17,$18,$19,$20,$21,
            $22,$23,$24,now(),now()
        )
        ON CONFLICT (position_id) DO UPDATE SET
            trader = EXCLUDED.trader,
            mint = EXCLUDED.mint,
            round = EXCLUDED.round,
            open_ts = EXCLUDED.open_ts,
            close_ts = EXCLUDED.close_ts,
            pre_3m_pct = EXCLUDED.pre_3m_pct,
            pre_5m_pct = EXCLUDED.pre_5m_pct,
            pre_10m_pct = EXCLUDED.pre_10m_pct,
            pre_15m_pct = EXCLUDED.pre_15m_pct,
            pre_30m_pct = EXCLUDED.pre_30m_pct,
            post_3m_pct = EXCLUDED.post_3m_pct,
            post_5m_pct = EXCLUDED.post_5m_pct,
            post_10m_pct = EXCLUDED.post_10m_pct,
            post_15m_pct = EXCLUDED.post_15m_pct,
            post_30m_pct = EXCLUDED.post_30m_pct,
            post_3m_max_pct = EXCLUDED.post_3m_max_pct,
            post_5m_max_pct = EXCLUDED.post_5m_max_pct,
            post_10m_max_pct = EXCLUDED.post_10m_max_pct,
            post_15m_max_pct = EXCLUDED.post_15m_max_pct,
            post_30m_max_pct = EXCLUDED.post_30m_max_pct,
            kline_source = EXCLUDED.kline_source,
            feature_status = EXCLUDED.feature_status,
            missing_reason = EXCLUDED.missing_reason,
            computed_at = EXCLUDED.computed_at,
            updated_at = EXCLUDED.updated_at
        """,
        rows,
    )


async def run(args: argparse.Namespace) -> None:
    conn = await asyncpg.connect(PG_DSN)
    kline_client = HybridKlineClient()
    try:
        await setup_table(conn)
        positions = await fetch_positions(
            conn,
            args.limit,
            args.window_hours,
            args.trader,
            args.mint,
            args.only_closed,
            args.recompute,
        )
        if not positions:
            print("positions=0 computed=0")
            return

        klines = await fetch_klines(kline_client, positions)
        out: list[tuple[Any, ...]] = []
        for p in positions:
            features = compute_features(p, klines.get(p["mint"], []), args.tolerance_sec)
            out.append((
                p["id"], p["trader"], p["mint"], p["round"], p["open_ts"], p["close_ts"],
                features["pre_3m_pct"], features["pre_5m_pct"], features["pre_10m_pct"],
                features["pre_15m_pct"], features["pre_30m_pct"],
                features["post_3m_pct"], features["post_5m_pct"], features["post_10m_pct"],
                features["post_15m_pct"], features["post_30m_pct"],
                features["post_3m_max_pct"], features["post_5m_max_pct"], features["post_10m_max_pct"],
                features["post_15m_max_pct"], features["post_30m_max_pct"],
                KLINE_SOURCE, features["feature_status"], features["missing_reason"],
            ))
        await upsert_features(conn, out)
        counts: dict[str, int] = {}
        for row in out:
            counts[row[22]] = counts.get(row[22], 0) + 1
        print(f"positions={len(positions)} computed={len(out)} status={counts}")
    finally:
        await kline_client.close()
        await conn.close()


async def run_loop(args: argparse.Namespace) -> None:
    while True:
        try:
            await run(args)
        except Exception as exc:
            print(f"error={type(exc).__name__}: {exc}", flush=True)
        await asyncio.sleep(args.interval_seconds)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=500)
    parser.add_argument("--window-hours", type=int, default=24)
    parser.add_argument("--trader", default="")
    parser.add_argument("--mint", default="")
    parser.add_argument("--only-closed", action="store_true")
    parser.add_argument("--recompute", action="store_true")
    parser.add_argument("--tolerance-sec", type=int, default=180)
    parser.add_argument("--loop", action="store_true")
    parser.add_argument("--interval-seconds", type=int, default=300)
    return parser.parse_args()


if __name__ == "__main__":
    parsed_args = parse_args()
    asyncio.run(run_loop(parsed_args) if parsed_args.loop else run(parsed_args))

#!/usr/bin/env python3
"""Persist buys over 50 SOL when the mint was created over 30 days earlier."""

from __future__ import annotations

import argparse
import asyncio
from collections import OrderedDict
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import logging
import os
from pathlib import Path
import signal
import sys
import time
from typing import Any

import asyncpg
import orjson
import zmq
import zmq.asyncio

from common import zmq_sub as zmq_helper
from common.config import PG_DSN, ZMQ_ENDPOINT, ZMQ_RCVHWM
from common.pumpapi import SOL_MINT, event_action


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

MIN_BUY_SOL = Decimal(os.getenv("LARGE_OLD_MINT_BUY_MIN_SOL", "50"))
MIN_MINT_AGE_DAYS = Decimal(os.getenv("LARGE_OLD_MINT_BUY_MIN_AGE_DAYS", "30"))
MIN_MINT_AGE_MS = int(MIN_MINT_AGE_DAYS * Decimal(86_400_000))
STATS_INTERVAL_SECONDS = int(os.getenv("LARGE_OLD_MINT_BUY_STATS_INTERVAL_SECONDS", "60"))
RECENT_DEDUP_SIZE = int(os.getenv("LARGE_OLD_MINT_BUY_RECENT_DEDUP_SIZE", "10000"))
DB_RETRY_INITIAL_SECONDS = float(os.getenv("LARGE_OLD_MINT_BUY_DB_RETRY_INITIAL_SECONDS", "1"))
DB_RETRY_MAX_SECONDS = float(os.getenv("LARGE_OLD_MINT_BUY_DB_RETRY_MAX_SECONDS", "30"))
ZMQ_RETRY_MAX_SECONDS = float(os.getenv("LARGE_OLD_MINT_BUY_ZMQ_RETRY_MAX_SECONDS", "30"))

RESULT_TABLE = "lh_large_old_mint_buys"
SETUP_SQL = Path(__file__).resolve().parents[1] / "migrations" / "006_large_old_mint_buys.sql"


@dataclass(frozen=True)
class BuyCandidate:
    signature: str
    mint: str
    buyer: str | None
    buy_sol: Decimal
    trade_ts: int
    raw: dict[str, Any]


@dataclass(frozen=True)
class CreateRecord:
    source: str
    created_ts: int


def decimal_or_none(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return None


def timestamp_ms(value: Any) -> int | None:
    number = decimal_or_none(value)
    if number is None or number <= 0:
        return None
    ts = int(number)
    return ts * 1000 if ts < 10_000_000_000 else ts


def event_buyer(event: dict[str, Any]) -> str | None:
    for key in ("txSigner", "traderPublicKey", "buyer", "user"):
        value = event.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    traders = event.get("tradersInvolved")
    if isinstance(traders, dict):
        for wallet in traders:
            if isinstance(wallet, str) and wallet.strip():
                return wallet.strip()
    return None


def event_signature(event: dict[str, Any]) -> str | None:
    for key in ("signature", "txHash", "hash"):
        value = event.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return None


def event_sol_amount(event: dict[str, Any]) -> Decimal | None:
    """Return a SOL amount only when the quote unit is unambiguously native SOL."""
    quote_mint = event.get("quoteMint") or event.get("quote_mint")
    if quote_mint and quote_mint != SOL_MINT:
        return None
    if "solAmount" in event:
        return decimal_or_none(event.get("solAmount"))
    if quote_mint == SOL_MINT:
        return decimal_or_none(event.get("quoteAmount"))
    return None


def parse_candidate(
    event: dict[str, Any],
    min_buy_sol: Decimal = MIN_BUY_SOL,
) -> tuple[BuyCandidate | None, str]:
    if event_action(event) != "buy":
        return None, "not_buy"
    buy_sol = event_sol_amount(event)
    if buy_sol is None:
        return None, "non_sol_or_unknown_quote"
    if buy_sol <= min_buy_sol:
        return None, "below_or_equal_threshold"
    mint = event.get("mint")
    if not isinstance(mint, str) or not mint.strip():
        return None, "missing_mint"
    signature = event_signature(event)
    if not signature:
        return None, "missing_signature"
    trade_ts = timestamp_ms(
        event.get("timestamp") or event.get("ts") or event.get("blockTime")
    )
    if trade_ts is None:
        return None, "missing_timestamp"
    return (
        BuyCandidate(
            signature=signature,
            mint=mint.strip(),
            buyer=event_buyer(event),
            buy_sol=buy_sol,
            trade_ts=trade_ts,
            raw=event,
        ),
        "candidate",
    )


def mint_age_ms(candidate: BuyCandidate, create: CreateRecord) -> int:
    return candidate.trade_ts - create.created_ts


def is_old_enough(age_ms: int, min_age_ms: int = MIN_MINT_AGE_MS) -> bool:
    """The requirement is strict: equality with 30 days does not pass."""
    return age_ms > min_age_ms


CREATE_LOOKUP_SQL = """
SELECT source, created_ts
FROM (
    SELECT
        source,
        COALESCE(
            CASE
                WHEN raw->>'timestamp' ~ '^[0-9]+([.][0-9]+)?$' THEN
                    CASE
                        WHEN (raw->>'timestamp')::numeric > 10000000000
                            THEN (raw->>'timestamp')::numeric::bigint
                        ELSE ((raw->>'timestamp')::numeric * 1000)::bigint
                    END
            END,
            (EXTRACT(EPOCH FROM inserted_at) * 1000)::bigint
        ) AS created_ts
    FROM (
        SELECT 'pump_creates'::text AS source, raw, inserted_at
        FROM pump_creates
        WHERE mint = $1
        UNION ALL
        SELECT 'pump_creates_archive'::text AS source, raw, inserted_at
        FROM pump_creates_archive
        WHERE mint = $1
    ) create_rows
) normalized
ORDER BY created_ts ASC NULLS LAST
LIMIT 1
"""


INSERT_SQL = f"""
INSERT INTO {RESULT_TABLE} (
    signature, mint, buyer, buy_sol,
    trade_ts, trade_at,
    mint_created_ts, mint_created_at,
    mint_age_ms, mint_age_days,
    create_exists, create_source, event_source, raw
)
VALUES (
    $1, $2, $3, $4,
    $5::bigint, to_timestamp($5::double precision / 1000.0),
    $6::bigint, to_timestamp($6::double precision / 1000.0),
    $7::bigint, $8::numeric,
    TRUE, $9, 'pumpapi_zmq', $10::jsonb
)
ON CONFLICT (signature) DO NOTHING
RETURNING id
"""


class LargeOldMintBuyWatcher:
    def __init__(self) -> None:
        self.pool: asyncpg.Pool | None = None
        self.ctx: zmq.asyncio.Context | None = None
        self.sub: zmq.asyncio.Socket | None = None
        self._shutdown = asyncio.Event()
        self._recent: OrderedDict[str, None] = OrderedDict()
        self.stats = {
            "messages": 0,
            "high_value_candidates": 0,
            "create_exists": 0,
            "create_not_exists": 0,
            "underage": 0,
            "eligible": 0,
            "inserted": 0,
            "duplicates": 0,
            "errors": 0,
            "db_reconnects": 0,
            "zmq_reconnects": 0,
        }
        self._last_stats_at = time.monotonic()

    async def setup_database(self) -> None:
        self.pool = await asyncpg.create_pool(
            dsn=PG_DSN,
            min_size=1,
            max_size=4,
            command_timeout=30,
        )
        async with self.pool.acquire() as conn:
            await conn.execute(SETUP_SQL.read_text())
        logger.info(
            "database ready table=%s min_buy_sol=%s strict_min_age_days=%s",
            RESULT_TABLE,
            MIN_BUY_SOL,
            MIN_MINT_AGE_DAYS,
        )

    def setup_zmq(self) -> None:
        if self.ctx is None:
            self.ctx = zmq.asyncio.Context()
        self.sub = zmq_helper.make_sub_socket(
            self.ctx,
            endpoint=ZMQ_ENDPOINT,
            hwm=ZMQ_RCVHWM,
            topic=b"buy:",
        )
        logger.info("ZMQ subscribed endpoint=%s topic=buy:", ZMQ_ENDPOINT)

    async def close_pool(self) -> None:
        if self.pool is not None:
            try:
                await asyncio.wait_for(self.pool.close(), timeout=5)
            except (asyncio.TimeoutError, Exception):
                self.pool.terminate()
            self.pool = None

    async def cleanup(self) -> None:
        if self.sub is not None:
            zmq_helper.close_socket(self.sub)
            self.sub = None
        await self.close_pool()
        if self.ctx is not None:
            self.ctx.term()
            self.ctx = None

    def remember(self, signature: str) -> None:
        self._recent[signature] = None
        self._recent.move_to_end(signature)
        while len(self._recent) > RECENT_DEDUP_SIZE:
            self._recent.popitem(last=False)

    async def lookup_create(self, mint: str) -> CreateRecord | None:
        if self.pool is None:
            raise RuntimeError("database pool is not available")
        row = await self.pool.fetchrow(CREATE_LOOKUP_SQL, mint)
        if row is None or row["created_ts"] is None:
            return None
        return CreateRecord(source=str(row["source"]), created_ts=int(row["created_ts"]))

    async def persist(
        self,
        candidate: BuyCandidate,
        create: CreateRecord,
        age_ms: int,
    ) -> bool:
        if self.pool is None:
            raise RuntimeError("database pool is not available")
        age_days = Decimal(age_ms) / Decimal(86_400_000)
        row = await self.pool.fetchrow(
            INSERT_SQL,
            candidate.signature,
            candidate.mint,
            candidate.buyer,
            candidate.buy_sol,
            candidate.trade_ts,
            create.created_ts,
            age_ms,
            age_days,
            create.source,
            orjson.dumps(candidate.raw).decode(),
        )
        return row is not None

    async def evaluate(self, event: dict[str, Any]) -> None:
        candidate, reason = parse_candidate(event)
        if candidate is None:
            if reason in {"missing_mint", "missing_signature", "missing_timestamp"}:
                logger.warning("high-value event rejected reason=%s", reason)
            return
        self.stats["high_value_candidates"] += 1
        if candidate.signature in self._recent:
            self.stats["duplicates"] += 1
            return

        create = await self.lookup_create(candidate.mint)
        if create is None:
            self.stats["create_not_exists"] += 1
            self.remember(candidate.signature)
            logger.info(
                "candidate signature=%s mint=%s buyer=%s buy_sol=%s "
                "create_exists=false create_source=none mint_age_days=unknown "
                "eligible=false persisted=false reason=create_not_exists",
                candidate.signature,
                candidate.mint,
                candidate.buyer or "",
                candidate.buy_sol,
            )
            return

        self.stats["create_exists"] += 1
        age_ms = mint_age_ms(candidate, create)
        age_days = Decimal(age_ms) / Decimal(86_400_000)
        if not is_old_enough(age_ms):
            self.stats["underage"] += 1
            self.remember(candidate.signature)
            logger.info(
                "candidate signature=%s mint=%s buyer=%s buy_sol=%s "
                "create_exists=true create_source=%s mint_age_days=%.9f "
                "eligible=false persisted=false reason=mint_age_not_over_%s_days",
                candidate.signature,
                candidate.mint,
                candidate.buyer or "",
                candidate.buy_sol,
                create.source,
                age_days,
                MIN_MINT_AGE_DAYS,
            )
            return

        self.stats["eligible"] += 1
        inserted = await self.persist(candidate, create, age_ms)
        self.remember(candidate.signature)
        key = "inserted" if inserted else "duplicates"
        self.stats[key] += 1
        logger.info(
            "candidate signature=%s mint=%s buyer=%s buy_sol=%s "
            "create_exists=true create_source=%s mint_age_days=%.9f "
            "eligible=true persisted=%s",
            candidate.signature,
            candidate.mint,
            candidate.buyer or "",
            candidate.buy_sol,
            create.source,
            age_days,
            "inserted" if inserted else "duplicate",
        )

    async def evaluate_with_db_retry(self, event: dict[str, Any]) -> None:
        delay = DB_RETRY_INITIAL_SECONDS
        while not self._shutdown.is_set():
            try:
                if self.pool is None:
                    await self.setup_database()
                    self.stats["db_reconnects"] += 1
                await self.evaluate(event)
                return
            except (
                asyncpg.PostgresConnectionError,
                asyncpg.InterfaceError,
                OSError,
                asyncio.TimeoutError,
            ) as exc:
                self.stats["errors"] += 1
                logger.error("database unavailable; retrying event in %.1fs: %s", delay, exc)
                await self.close_pool()
                try:
                    await asyncio.wait_for(self._shutdown.wait(), timeout=delay)
                except asyncio.TimeoutError:
                    pass
                delay = min(delay * 2, DB_RETRY_MAX_SECONDS)

    def log_stats(self, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self._last_stats_at < STATS_INTERVAL_SECONDS:
            return
        self._last_stats_at = now
        logger.info("stats=%s", self.stats)

    async def handle_shutdown(self, sig: signal.Signals) -> None:
        logger.info("received %s; shutting down", sig.name)
        self._shutdown.set()

    async def run(self) -> None:
        await self.setup_database()
        self.setup_zmq()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(
                sig, lambda current=sig: asyncio.create_task(self.handle_shutdown(current))
            )

        zmq_delay = 1.0
        try:
            while not self._shutdown.is_set():
                try:
                    if self.sub is None:
                        self.setup_zmq()
                        self.stats["zmq_reconnects"] += 1
                    raw = await asyncio.wait_for(
                        zmq_helper.recv_payload(self.sub),
                        timeout=max(STATS_INTERVAL_SECONDS, 10),
                    )
                    self.stats["messages"] += 1
                    event = orjson.loads(raw)
                    if isinstance(event, dict):
                        await self.evaluate_with_db_retry(event)
                    zmq_delay = 1.0
                    self.log_stats()
                except asyncio.TimeoutError:
                    self.log_stats()
                except asyncio.CancelledError:
                    break
                except (zmq.ZMQError, orjson.JSONDecodeError) as exc:
                    self.stats["errors"] += 1
                    logger.error("ZMQ/event error; reconnecting in %.1fs: %s", zmq_delay, exc)
                    if self.sub is not None:
                        zmq_helper.close_socket(self.sub)
                        self.sub = None
                    try:
                        await asyncio.wait_for(self._shutdown.wait(), timeout=zmq_delay)
                    except asyncio.TimeoutError:
                        pass
                    zmq_delay = min(zmq_delay * 2, ZMQ_RETRY_MAX_SECONDS)
        finally:
            self.log_stats(force=True)
            await self.cleanup()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--setup-only", action="store_true", help="create the result table and exit")
    args = parser.parse_args()
    watcher = LargeOldMintBuyWatcher()
    if args.setup_only:
        await watcher.setup_database()
        await watcher.cleanup()
        return
    await watcher.run()


if __name__ == "__main__":
    asyncio.run(main())

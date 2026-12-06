#!/usr/bin/env python3
"""High-frequency wallet trade recorder.

This worker records raw buy/sell events for selected wallets and maintains a
lightweight position-round projection. It intentionally does not calculate
K-line features.
"""

from __future__ import annotations

import asyncio
import argparse
import logging
import os
import signal
import time
import hashlib
from html import escape
from decimal import Decimal
from pathlib import Path
from typing import Any

import aiohttp
import asyncpg
import orjson
import zmq.asyncio

from common.config import (
    PG_DSN,
    POSITION_TRADERS,
    POS_CHAT_ID,
    POS_THREAD_ID,
    ZMQ_ENDPOINT,
    ZMQ_RCVHWM,
)
from common.telegram import send_html
from common.kline_client import HybridKlineClient
from common import zmq_sub as zmq_helper
from common.pumpapi import (
    SOL_MINT,
    USD_QUOTE_MINTS,
    event_action,
    event_pool,
    event_pool_id,
    market_cap_usd,
    pool_created_by,
    pool_risk_flags,
    price_usd,
    quote_amount,
    quote_amount_sol_equiv,
    quote_mint,
    event_signature,
    event_timestamp_ms,
    initial_buy_event,
    wallet_trade_events,
    event_traders,
    pick_tracked_trader as pick_event_trader,
)


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


DEFAULT_WALLET = "2tgUbS9UMoQD6GkDZBiqKYCURnGrSb6ocYwRABrSJUvY"
WALLETS_FILE = os.getenv("WALLET_TRADE_RECORDER_WALLETS_FILE", "").strip()


def load_wallets() -> set[str]:
    wallets: set[str] = set()
    if WALLETS_FILE:
        path = Path(WALLETS_FILE)
        if path.exists():
            for raw in path.read_text().splitlines():
                line = raw.strip()
                if not line or line.startswith("#"):
                    continue
                wallets.add(line.split()[0].strip())
        else:
            logger.warning("wallet file not found: %s", WALLETS_FILE)
    raw_wallets = os.getenv("WALLET_TRADE_RECORDER_WALLETS", "").strip()
    if raw_wallets:
        wallets.update(wallet.strip() for wallet in raw_wallets.split(",") if wallet.strip())
    elif not wallets:
        wallets.update(POSITION_TRADERS or {DEFAULT_WALLET})
    return wallets


WALLETS = load_wallets()
EVENT_TABLE = os.getenv("WALLET_TRADE_EVENT_TABLE", "lh_wallet_trade_events")
POSITION_TABLE = os.getenv("WALLET_TRADE_POSITION_TABLE", "lh_wallet_position_rounds")
POSITION_EVENT_TABLE = os.getenv("WALLET_TRADE_POSITION_EVENT_TABLE", "lh_wallet_position_events")
QUOTE_POSITION_TABLE = os.getenv("QUOTE_NATIVE_POSITION_TABLE", "lh_quote_native_position_rounds")
QUOTE_POSITION_EVENT_TABLE = os.getenv("QUOTE_NATIVE_POSITION_EVENT_TABLE", "lh_quote_native_position_events")
WALLET_TRADE_STORE_RAW = os.getenv("WALLET_TRADE_STORE_RAW", "true").strip().lower() in {
    "1", "true", "yes", "on"
}
CO_BUY_TABLE = os.getenv("WALLET_TRADE_CO_BUY_TABLE", "").strip()
CO_BUY_LABEL = os.getenv("WALLET_TRADE_CO_BUY_LABEL", "钱包共振").strip() or "钱包共振"
CO_BUY_WINDOW_SEC = int(os.getenv("WALLET_TRADE_CO_BUY_WINDOW_SEC", os.getenv("CO_BUY_WINDOW_SEC", "60")))
CO_BUY_MIN_WALLETS = int(os.getenv("WALLET_TRADE_CO_BUY_MIN_WALLETS", os.getenv("CO_BUY_MIN_WALLETS", "2")))
CO_BUY_TELEGRAM_ENABLED = os.getenv("WALLET_TRADE_CO_BUY_TELEGRAM_ENABLED", "false").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}


def raw_reports_zero_balance(raw_value: Any, wallet: str, mint: str) -> bool:
    try:
        raw = orjson.loads(raw_value) if isinstance(raw_value, (str, bytes)) else raw_value
        post_balances = raw.get("postBalances") if isinstance(raw, dict) else None
        wallet_balances = post_balances.get(wallet) if isinstance(post_balances, dict) else None
        reported = wallet_balances.get(mint) if isinstance(wallet_balances, dict) else None
        return reported is not None and Decimal(str(reported)) <= 0
    except Exception:
        return False
CO_BUY_DEDUPE_BY_MINT = os.getenv("WALLET_TRADE_CO_BUY_DEDUPE_BY_MINT", "false").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
RECORD_CREATE_AS_BUY = os.getenv("WALLET_TRADE_RECORD_CREATE_AS_BUY", "true").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
CO_BUY_CHAT_ID = os.getenv("WALLET_TRADE_CO_BUY_CHAT_ID", "").strip() or os.getenv(
    "INSIDER_TELEGRAM_CHAT_ID", ""
).strip() or POS_CHAT_ID
_co_buy_thread_raw = os.getenv("WALLET_TRADE_CO_BUY_THREAD_ID", "").strip() or os.getenv(
    "INSIDER_TELEGRAM_THREAD_ID", ""
).strip()
try:
    CO_BUY_THREAD_ID = int(_co_buy_thread_raw) if _co_buy_thread_raw else POS_THREAD_ID
except ValueError:
    CO_BUY_THREAD_ID = POS_THREAD_ID
SETUP_SQL = Path(__file__).resolve().parents[1] / "migrations" / "003_wallet_trade_recorder.sql"
CLOSE_QTY_EPS = Decimal(os.getenv("WALLET_TRADE_CLOSE_QTY_EPS", "1"))
STATS_INTERVAL_SECONDS = int(os.getenv("WALLET_TRADE_STATS_INTERVAL_SECONDS", "60"))
RETENTION_DAYS = int(os.getenv("WALLET_TRADE_RETENTION_DAYS", "30"))
CLEANUP_INTERVAL_SECONDS = int(os.getenv("WALLET_TRADE_CLEANUP_INTERVAL_SECONDS", "86400"))
CLEANUP_BATCH_SIZE = int(os.getenv("WALLET_TRADE_CLEANUP_BATCH_SIZE", "500"))
CLEANUP_BATCH_PAUSE_SECONDS = float(os.getenv("WALLET_TRADE_CLEANUP_BATCH_PAUSE_SECONDS", "1"))


def validate_identifier(value: str, env_name: str) -> str:
    if not value:
        return value
    if not value.replace("_", "").isalnum() or value[0].isdigit():
        raise ValueError(f"{env_name} must be a plain SQL identifier")
    return value


EVENT_TABLE = validate_identifier(EVENT_TABLE, "WALLET_TRADE_EVENT_TABLE")
POSITION_TABLE = validate_identifier(POSITION_TABLE, "WALLET_TRADE_POSITION_TABLE")
POSITION_EVENT_TABLE = validate_identifier(POSITION_EVENT_TABLE, "WALLET_TRADE_POSITION_EVENT_TABLE")
QUOTE_POSITION_TABLE = validate_identifier(QUOTE_POSITION_TABLE, "QUOTE_NATIVE_POSITION_TABLE")
QUOTE_POSITION_EVENT_TABLE = validate_identifier(QUOTE_POSITION_EVENT_TABLE, "QUOTE_NATIVE_POSITION_EVENT_TABLE")
CO_BUY_TABLE = validate_identifier(CO_BUY_TABLE, "WALLET_TRADE_CO_BUY_TABLE")


def pick_tracked_wallet(event: dict[str, Any]) -> str | None:
    return pick_event_trader(event, WALLETS) or None


def decimal_or_none(value: Any) -> Decimal | None:
    try:
        if value is None:
            return None
        number = Decimal(str(value))
        return number if number.is_finite() else None
    except Exception:
        return None


def quote_snapshot_prices(raw: Any) -> tuple[Decimal | None, Decimal | None]:
    """Read quote-token prices from the same PumpAPI trade, if usable."""
    if isinstance(raw, (str, bytes, bytearray)):
        try:
            raw = orjson.loads(raw)
        except (orjson.JSONDecodeError, TypeError):
            return None, None
    if not isinstance(raw, dict):
        return None, None
    usd = decimal_or_none(raw.get("quotePriceUsd"))
    sol = decimal_or_none(raw.get("quotePriceSol"))
    return (usd if usd is not None and usd > 0 else None,
            sol if sol is not None and sol > 0 else None)


def add_complete_valuation(
    previous: Decimal | None, delta: Decimal | None, prior_events: int,
) -> Decimal | None:
    """Do not turn a partially priced round into a complete-looking total."""
    if delta is None or (prior_events > 0 and previous is None):
        return None
    return (previous or Decimal("0")) + delta


def int_or_none(value: Any) -> int | None:
    try:
        if value is None:
            return None
        return int(float(value))
    except (TypeError, ValueError):
        return None


def event_ts_ms(event: dict[str, Any]) -> int:
    ts = event_timestamp_ms(event)
    if ts is not None:
        return ts
    return int(time.time() * 1000)


def token_amount(event: dict[str, Any]) -> Decimal | None:
    for key in ("tokenAmount", "initialBuy", "baseAmount", "amount"):
        value = decimal_or_none(event.get(key))
        if value is not None:
            return value
    return None


def signature(event: dict[str, Any]) -> str | None:
    value = event_signature(event)
    return value if isinstance(value, str) and value.strip() else None


def price_sol_from_amounts(sol_amount: Decimal | None, qty: Decimal | None) -> Decimal | None:
    if sol_amount is None or qty is None or qty <= 0:
        return None
    return sol_amount / qty


def is_quote_native_event(event_row: Any) -> bool:
    mint = str(event_row["quote_mint"] or "")
    return bool(mint and mint != SOL_MINT)


def setup_sql_for_tables(*, include_trade_identity_indexes: bool = True) -> str:
    source = SETUP_SQL.read_text()
    if not include_trade_identity_indexes:
        start = source.index("-- BEGIN_TRADE_IDENTITY_INDEXES")
        end = source.index("-- END_TRADE_IDENTITY_INDEXES") + len("-- END_TRADE_IDENTITY_INDEXES")
        source = source[:start] + source[end:]
    sql = (
        source
        .replace("lh_quote_native_position_events", QUOTE_POSITION_EVENT_TABLE)
        .replace("lh_quote_native_position_rounds", QUOTE_POSITION_TABLE)
        .replace("lh_wallet_position_events", POSITION_EVENT_TABLE)
        .replace("lh_wallet_position_rounds", POSITION_TABLE)
        .replace("lh_wallet_trade_events", EVENT_TABLE)
    )
    if EVENT_TABLE != "lh_wallet_trade_events":
        sql = (
            sql.replace("uniq_wallet_trade_events_no_sig", f"uniq_{EVENT_TABLE}_no_sig")
            .replace("uniq_wallet_trade_events_sig_pool", f"uniq_{EVENT_TABLE}_sig_pool")
            .replace("idx_wallet_trade_events_wallet_ts", f"idx_{EVENT_TABLE}_wallet_ts")
            .replace("idx_wallet_trade_events_wallet_mint_ts", f"idx_{EVENT_TABLE}_wallet_mint_ts")
            .replace("idx_wallet_trade_events_mint_ts", f"idx_{EVENT_TABLE}_mint_ts")
            .replace("idx_wallet_trade_events_side_ts", f"idx_{EVENT_TABLE}_side_ts")
        )
    if POSITION_TABLE != "lh_wallet_position_rounds":
        sql = (
            sql.replace("uniq_wallet_position_rounds_open", f"uniq_{POSITION_TABLE}_open")
            .replace("idx_wallet_position_rounds_wallet_open", f"idx_{POSITION_TABLE}_wallet_open")
            .replace("idx_wallet_position_rounds_wallet_mint", f"idx_{POSITION_TABLE}_wallet_mint")
            .replace("idx_wallet_position_rounds_status", f"idx_{POSITION_TABLE}_status")
            .replace("idx_wallet_position_rounds_first_buy_event", f"idx_{POSITION_TABLE}_first_buy_event")
            .replace("idx_wallet_position_rounds_last_event", f"idx_{POSITION_TABLE}_last_event")
        )
    if POSITION_EVENT_TABLE != "lh_wallet_position_events":
        sql = (
            sql.replace("idx_wallet_position_events_position", f"idx_{POSITION_EVENT_TABLE}_position")
            .replace("idx_wallet_position_events_wallet_ts", f"idx_{POSITION_EVENT_TABLE}_wallet_ts")
            .replace("idx_wallet_position_events_wallet_mint", f"idx_{POSITION_EVENT_TABLE}_wallet_mint")
        )
    if QUOTE_POSITION_TABLE != "lh_quote_native_position_rounds":
        sql = (
            sql.replace("uniq_quote_native_position_rounds_open", f"uniq_{QUOTE_POSITION_TABLE}_open")
            .replace("idx_quote_native_position_rounds_wallet_open", f"idx_{QUOTE_POSITION_TABLE}_wallet_open")
            .replace("idx_quote_native_position_rounds_quote", f"idx_{QUOTE_POSITION_TABLE}_quote")
            .replace("idx_quote_native_position_rounds_first_buy_event", f"idx_{QUOTE_POSITION_TABLE}_first_buy_event")
            .replace("idx_quote_native_position_rounds_last_event", f"idx_{QUOTE_POSITION_TABLE}_last_event")
        )
    if QUOTE_POSITION_EVENT_TABLE != "lh_quote_native_position_events":
        sql = (
            sql.replace("idx_quote_native_position_events_position", f"idx_{QUOTE_POSITION_EVENT_TABLE}_position")
            .replace("idx_quote_native_position_events_wallet_ts", f"idx_{QUOTE_POSITION_EVENT_TABLE}_wallet_ts")
        )
    return sql


async def has_legacy_trade_constraint(conn: asyncpg.Connection) -> bool:
    """Do not build a large index in worker startup before online migration."""
    return bool(await conn.fetchval(
        """SELECT EXISTS (
             SELECT 1 FROM pg_constraint
             WHERE conrelid=to_regclass($1) AND contype='u'
               AND pg_get_constraintdef(oid)='UNIQUE (wallet, signature, side)'
           )""",
        EVENT_TABLE,
    ))


def co_buy_setup_sql() -> str:
    if not CO_BUY_TABLE:
        return ""
    return f"""
    CREATE TABLE IF NOT EXISTS {CO_BUY_TABLE} (
        id BIGSERIAL PRIMARY KEY,
        mint TEXT NOT NULL,
        wallets TEXT[] NOT NULL,
        wallet_count INT NOT NULL,
        mc_usd NUMERIC(30,6),
        window_sec INT NOT NULL,
        window_bucket BIGINT NOT NULL,
        buy_ts BIGINT NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (mint, window_bucket)
    );

    CREATE INDEX IF NOT EXISTS idx_{CO_BUY_TABLE}_mint_ts
        ON {CO_BUY_TABLE} (mint, buy_ts DESC);

    CREATE INDEX IF NOT EXISTS idx_{CO_BUY_TABLE}_created
        ON {CO_BUY_TABLE} (created_at DESC);
    """


class WalletTradeRecorder:
    def __init__(self) -> None:
        self.pool: asyncpg.Pool | None = None
        self.ctx: zmq.asyncio.Context | None = None
        self.sub: zmq.asyncio.Socket | None = None
        self.session: aiohttp.ClientSession | None = None
        self.kline_client = HybridKlineClient(hot_timeout_sec=0.4)
        self._shutting_down = False
        self._shutdown_event = asyncio.Event()
        self._wallet_needles = tuple(wallet[:8].encode() for wallet in WALLETS)
        self._recent_buys: dict[str, list[tuple[str, int]]] = {}
        self._co_buy_alerted: set[tuple[str, int]] = set()
        self._co_buy_mints_alerted: set[str] = set()
        self._quote_price_cache: dict[tuple[str, int], tuple[Decimal | None, Decimal | None]] = {}
        self.stats = {
            "events": 0,
            "inserted": 0,
            "duplicates": 0,
            "identity_conflicts": 0,
            "position_events": 0,
            "quote_position_events": 0,
            "quote_orphan_sells": 0,
            "co_buys": 0,
            "cleanup": 0,
            "orphan_sells": 0,
            "projection_skipped": 0,
            "unattributed": 0,
            "create_skipped": 0,
            "errors": 0,
        }
        self._last_stats_log = time.time()
        self._last_cleanup = time.time() - CLEANUP_INTERVAL_SECONDS

    async def setup(self) -> None:
        if not WALLETS:
            raise RuntimeError("WALLET_TRADE_RECORDER_WALLETS is empty")
        self.pool = await asyncpg.create_pool(dsn=PG_DSN, min_size=2, max_size=8)
        async with self.pool.acquire() as conn:
            legacy_identity = await has_legacy_trade_constraint(conn)
            await conn.execute(setup_sql_for_tables(
                include_trade_identity_indexes=not legacy_identity,
            ))
            if legacy_identity:
                logger.warning("legacy trade uniqueness still active; run identity migration after database capacity is available")
            co_buy_sql = co_buy_setup_sql()
            if co_buy_sql:
                await conn.execute(co_buy_sql)
        if CO_BUY_TELEGRAM_ENABLED:
            self.session = aiohttp.ClientSession()
        self.ctx = zmq.asyncio.Context.instance()
        tx_types = ("buy", "sell", "create", "unattributed_trade")
        topics = zmq_helper.wallet_topics(WALLETS, tx_types)
        self.sub = zmq_helper.make_sub_socket(self.ctx, ZMQ_ENDPOINT, ZMQ_RCVHWM, topics)
        logger.info(
            "WalletTradeRecorder started wallets=%d topics=%d co_buy_table=%s co_buy_tg=%s create_as_buy=%s",
            len(WALLETS), len(topics), CO_BUY_TABLE or "-", CO_BUY_TELEGRAM_ENABLED,
            RECORD_CREATE_AS_BUY,
        )
        for wallet in sorted(WALLETS):
            logger.info("  -> %s", wallet)

    async def cleanup(self) -> None:
        logger.info("stats=%s", self.stats)
        if self.sub:
            zmq_helper.close_socket(self.sub)
        if self.session:
            await self.session.close()
        if self.pool:
            await self.pool.close()
        if self.ctx:
            self.ctx.term()

    async def handle_shutdown(self, sig: signal.Signals) -> None:
        logger.info("received %s, shutting down", sig.name)
        self._shutting_down = True
        self._shutdown_event.set()

    async def cleanup_old_data(self) -> None:
        if self.pool is None or RETENTION_DAYS <= 0:
            return
        if CLEANUP_BATCH_SIZE <= 0 or CLEANUP_BATCH_PAUSE_SECONDS < 0:
            raise ValueError("wallet trade cleanup batch size and pause must be nonnegative")
        cutoff_ms = int((time.time() - RETENTION_DAYS * 86400) * 1000)
        # Parent deletes cascade to both event projections. Delete these
        # before closed rounds to avoid rewriting millions of projection rows
        # with a NULL position_id. Open summaries keep quantity and cost basis.
        tables = [
            (EVENT_TABLE, "ts < $1"),
            (f"{EVENT_TABLE}_unattributed", "ts < $1"),
        ]
        if CO_BUY_TABLE:
            tables.append((CO_BUY_TABLE, "buy_ts < $1"))
        tables.extend([
            (POSITION_TABLE, "status='closed' AND close_ts IS NOT NULL AND close_ts < $1"),
            (QUOTE_POSITION_TABLE, "status='closed' AND close_ts IS NOT NULL AND close_ts < $1"),
        ])
        async with self.pool.acquire() as conn:
            for table, predicate in tables:
                last_id = 0
                table_deleted = 0
                while not self._shutting_down:
                    rows = await conn.fetch(
                        f"""
                        WITH batch AS (
                            SELECT id FROM {table}
                            WHERE id > $2 AND {predicate}
                            ORDER BY id LIMIT $3
                            FOR UPDATE SKIP LOCKED
                        )
                        DELETE FROM {table} AS target
                        USING batch WHERE target.id=batch.id
                        RETURNING target.id
                        """,
                        cutoff_ms, last_id, CLEANUP_BATCH_SIZE,
                        timeout=60,
                    )
                    if not rows:
                        break
                    last_id = max(row["id"] for row in rows)
                    table_deleted += len(rows)
                    self.stats["cleanup"] += len(rows)
                    if table_deleted % (CLEANUP_BATCH_SIZE * 50) < len(rows):
                        logger.info("wallet trade cleanup table=%s deleted=%d", table, table_deleted)
                    if CLEANUP_BATCH_PAUSE_SECONDS:
                        await asyncio.sleep(CLEANUP_BATCH_PAUSE_SECONDS)
                logger.info("wallet trade cleanup table=%s retention=%dd deleted=%d", table, RETENTION_DAYS, table_deleted)

    async def maintenance_loop(self) -> None:
        retry_seconds = 300
        while not self._shutting_down:
            now = time.time()
            if now - self._last_cleanup >= CLEANUP_INTERVAL_SECONDS:
                try:
                    await self.cleanup_old_data()
                    self._last_cleanup = time.time()
                except Exception as exc:
                    logger.warning("wallet trade cleanup failed: %s", exc, exc_info=True)
                    self._last_cleanup = time.time() - CLEANUP_INTERVAL_SECONDS + retry_seconds
            try:
                await asyncio.wait_for(self._shutdown_event.wait(), timeout=60)
            except asyncio.TimeoutError:
                pass

    async def insert_raw_event(
        self,
        conn: asyncpg.Connection,
        event: dict[str, Any],
        wallet: str,
        side: str,
    ) -> asyncpg.Record | None:
        qty = token_amount(event)
        sol = decimal_or_none(quote_amount_sol_equiv(event, None))
        quote = decimal_or_none(quote_amount(event))
        p_sol = price_sol_from_amounts(sol, qty)
        sig = signature(event)
        if WALLET_TRADE_STORE_RAW:
            raw: str | None = orjson.dumps(event).decode()
        else:
            slim: dict[str, Any] = {}
            if event.get("quotePriceUsd") is not None:
                slim["quotePriceUsd"] = event.get("quotePriceUsd")
            if event.get("quotePriceSol") is not None:
                slim["quotePriceSol"] = event.get("quotePriceSol")
            raw = orjson.dumps(slim).decode() if slim else None
        return await conn.fetchrow(
            f"""
            INSERT INTO {EVENT_TABLE}
              (wallet, mint, side, ts, signature, slot, pool, pool_id,
               quote_mint, quote_amount, pool_created_by, risk_flags,
               token_amount, sol_amount, price_sol, price_usd, market_cap_usd, raw)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18::jsonb)
            ON CONFLICT DO NOTHING
            RETURNING id, wallet, mint, side, ts, token_amount, sol_amount,
                      price_sol, price_usd, market_cap_usd, quote_mint, quote_amount,
                      pool, pool_id, raw
            """,
            wallet,
            event.get("mint"),
            side,
            event_ts_ms(event),
            sig,
            int_or_none(event.get("slot") or event.get("block")),
            event_pool(event) or None,
            event_pool_id(event) or None,
            quote_mint(event) or None,
            quote,
            pool_created_by(event) or None,
            pool_risk_flags(event),
            qty,
            sol,
            p_sol,
            decimal_or_none(price_usd(event, None)),
            decimal_or_none(market_cap_usd(event, None)),
            raw,
        )

    async def append_quote_position_event(
        self,
        conn: asyncpg.Connection,
        event_row: asyncpg.Record,
        position_id: int | None,
        round_no: int,
        action: str,
        cost_quote: Decimal | None = None,
        pnl_quote: Decimal | None = None,
        cost_sol: Decimal | None = None,
        pnl_sol: Decimal | None = None,
        cost_usd: Decimal | None = None,
        pnl_usd: Decimal | None = None,
        event_sol_amount: Decimal | None = None,
        event_usd_amount: Decimal | None = None,
        event_price_sol: Decimal | None = None,
        event_price_usd: Decimal | None = None,
    ) -> None:
        await conn.execute(
            f"""
            INSERT INTO {QUOTE_POSITION_EVENT_TABLE}
              (position_id,event_id,wallet,mint,pool,pool_id,quote_mint,round,
              side,position_action,ts,quote_amount,token_amount,sol_amount,usd_amount,
              price_sol,price_usd,market_cap_usd,cost_quote,pnl_quote,cost_sol,pnl_sol,
              cost_usd,pnl_usd)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24)
            ON CONFLICT (event_id) DO NOTHING
            """,
            position_id,
            event_row["id"],
            event_row["wallet"],
            event_row["mint"],
            str(event_row["pool"] or ""),
            str(event_row["pool_id"] or ""),
            event_row["quote_mint"],
            round_no,
            event_row["side"],
            action,
            event_row["ts"],
            event_row["quote_amount"],
            event_row["token_amount"],
            event_sol_amount if event_sol_amount is not None else event_row["sol_amount"],
            event_usd_amount,
            event_price_sol if event_price_sol is not None else event_row["price_sol"],
            event_price_usd if event_price_usd is not None else event_row["price_usd"],
            event_row["market_cap_usd"],
            cost_quote,
            pnl_quote,
            cost_sol,
            pnl_sol,
            cost_usd,
            pnl_usd,
        )
        self.stats["quote_position_events"] += 1

    async def quote_price_at(
        self, conn: asyncpg.Connection, quote: str, ts_ms: int
    ) -> tuple[Decimal | None, Decimal | None]:
        """Return historical USD/SOL prices for one quote token.

        Prices must be at or before the trade and no more than five minutes old.
        This prevents a current quote price from being applied to an old trade.
        """
        minute = ts_ms // 60000
        cache_key = (quote, minute)
        cached = self._quote_price_cache.get(cache_key)
        if cached is not None:
            return cached
        ts_sec = ts_ms // 1000
        quote_usd: Decimal | None = None
        quote_sol: Decimal | None = None
        try:
            res = await self.kline_client.fetch_klines(
                quote,
                from_ts=ts_sec - 300,
                to_ts=ts_sec,
                interval_sec=60,
                source="unified",
                currency="usd",
                limit=5,
            )
            candles = res.get("candles") or []
            if candles:
                last_c = candles[-1]
                c_usd = decimal_or_none(last_c.get("close"))
                c_sol_usd = decimal_or_none(last_c.get("sol_usd"))
                if c_usd is not None and c_usd > 0:
                    quote_usd = c_usd
                    if c_sol_usd is not None and c_sol_usd > 0:
                        quote_sol = c_usd / c_sol_usd
        except Exception:
            pass
        if quote_sol is None:
            row = await conn.fetchrow(
                f"""
                SELECT price_sol AS quote_sol
                FROM {EVENT_TABLE}
                WHERE mint=$1 AND ts BETWEEN $2::bigint-300000 AND $2::bigint AND price_sol > 0
                ORDER BY ts DESC LIMIT 1
                """,
                quote, ts_ms,
            )
            if row and row["quote_sol"] is not None:
                quote_sol = Decimal(row["quote_sol"])
        result = (quote_usd, quote_sol)
        if result != (None, None):
            self._quote_price_cache[cache_key] = result
        return result

    async def apply_quote_native(self, conn: asyncpg.Connection, event_row: asyncpg.Record) -> None:
        wallet = str(event_row["wallet"])
        mint = str(event_row["mint"])
        pool_name = str(event_row["pool"] or "")
        pool_id = str(event_row["pool_id"] or "")
        quote = str(event_row["quote_mint"])
        qty = Decimal(event_row["token_amount"] or 0)
        quote_amount_value = Decimal(event_row["quote_amount"] or 0)
        sol_amount_value = Decimal(event_row["sol_amount"]) if event_row["sol_amount"] is not None else None
        price_usd_value = Decimal(event_row["price_usd"]) if event_row["price_usd"] is not None else None
        price_sol_value = Decimal(event_row["price_sol"]) if event_row["price_sol"] is not None else None
        snapshot_usd, snapshot_sol = quote_snapshot_prices(event_row["raw"])
        if snapshot_sol is not None:
            sol_amount_value = quote_amount_value * snapshot_sol
            price_sol_value = sol_amount_value / qty if qty > 0 else None
        usd_amount_value = (
            quote_amount_value if quote in USD_QUOTE_MINTS else
            (quote_amount_value * snapshot_usd if snapshot_usd is not None else
             price_usd_value * qty if price_usd_value is not None else None)
        )
        if usd_amount_value is not None and qty > 0:
            price_usd_value = usd_amount_value / qty
        if qty <= 0 or quote_amount_value <= 0:
            return
        if usd_amount_value is None or sol_amount_value is None:
            quote_usd, quote_sol = await self.quote_price_at(conn, quote, int(event_row["ts"]))
            if usd_amount_value is None and quote_usd is not None:
                usd_amount_value = quote_amount_value * quote_usd
                price_usd_value = usd_amount_value / qty
            if sol_amount_value is None and quote_sol is not None:
                sol_amount_value = quote_amount_value * quote_sol
                price_sol_value = sol_amount_value / qty
        pos = await conn.fetchrow(
            f"""
            SELECT * FROM {QUOTE_POSITION_TABLE}
            WHERE wallet=$1 AND mint=$2 AND pool_id=$3 AND quote_mint=$4 AND status='open'
            """,
            wallet, mint, pool_id, quote,
        )

        if event_row["side"] == "buy":
            if pos is None:
                round_no = int(await conn.fetchval(
                    f"""
                    SELECT COALESCE(MAX(round),0)+1 FROM {QUOTE_POSITION_TABLE}
                    WHERE wallet=$1 AND mint=$2 AND pool_id=$3 AND quote_mint=$4
                    """,
                    wallet, mint, pool_id, quote,
                ) or 1)
                pos = await conn.fetchrow(
                    f"""
                INSERT INTO {QUOTE_POSITION_TABLE}
                  (wallet,mint,pool,pool_id,quote_mint,round,status,open_ts,
                   buy_count,total_buy_quote,qty_token,remaining_cost_quote,
                   avg_entry_price_quote,total_buy_sol,total_buy_usd,
                   remaining_cost_sol,remaining_cost_usd,first_buy_event_id,last_event_id)
                VALUES ($1,$2,$3,$4,$5,$6,'open',$7,1,$8,$9,$8,$10,$11,$12,$13,$14,$15,$15)
                    RETURNING *
                    """,
                    wallet, mint, pool_name, pool_id, quote, round_no,
                    event_row["ts"], quote_amount_value, qty,
                    quote_amount_value / qty,
                    sol_amount_value,
                    usd_amount_value,
                    sol_amount_value,
                    usd_amount_value,
                    event_row["id"],
                )
                await self.append_quote_position_event(
                    conn, event_row, int(pos["id"]), round_no, "open",
                    event_sol_amount=sol_amount_value, event_usd_amount=usd_amount_value,
                    event_price_sol=price_sol_value, event_price_usd=price_usd_value,
                )
                return

            new_qty = Decimal(pos["qty_token"] or 0) + qty
            new_cost = Decimal(pos["remaining_cost_quote"] or 0) + quote_amount_value
            updated = await conn.fetchrow(
                f"""
                UPDATE {QUOTE_POSITION_TABLE}
                SET buy_count=buy_count+1,
                    total_buy_quote=total_buy_quote+$1,
                    qty_token=$2,
                    remaining_cost_quote=$3,
                    avg_entry_price_quote=$4,
                    total_buy_sol=CASE WHEN total_buy_sol IS NULL OR $5::numeric IS NULL THEN NULL ELSE total_buy_sol+$5 END,
                    total_buy_usd=CASE WHEN total_buy_usd IS NULL OR $6::numeric IS NULL THEN NULL ELSE total_buy_usd+$6 END,
                    remaining_cost_sol=CASE WHEN remaining_cost_sol IS NULL OR $5::numeric IS NULL THEN NULL ELSE remaining_cost_sol+$5 END,
                    remaining_cost_usd=CASE WHEN remaining_cost_usd IS NULL OR $6::numeric IS NULL THEN NULL ELSE remaining_cost_usd+$6 END,
                    last_event_id=$7,
                    updated_at=NOW()
                WHERE id=$8 RETURNING *
                """,
                quote_amount_value, new_qty, new_cost, new_cost / new_qty,
                sol_amount_value, usd_amount_value, event_row["id"], pos["id"],
            )
            await self.append_quote_position_event(
                conn, event_row, int(updated["id"]), int(updated["round"]), "add",
                event_sol_amount=sol_amount_value, event_usd_amount=usd_amount_value,
                event_price_sol=price_sol_value, event_price_usd=price_usd_value,
            )
            return

        if pos is None:
            self.stats["quote_orphan_sells"] += 1
            await self.append_quote_position_event(
                conn, event_row, None, 0, "orphan_sell",
                event_sol_amount=sol_amount_value, event_usd_amount=usd_amount_value,
                event_price_sol=price_sol_value, event_price_usd=price_usd_value,
            )
            return

        old_qty = Decimal(pos["qty_token"] or 0)
        sold_qty = min(qty, old_qty)
        matched_ratio = sold_qty / qty if qty > 0 else Decimal("0")
        proceeds = quote_amount_value * matched_ratio
        proceeds_sol = sol_amount_value * matched_ratio if sol_amount_value is not None else None
        proceeds_usd = usd_amount_value * matched_ratio if usd_amount_value is not None else None
        avg_cost = Decimal(pos["avg_entry_price_quote"] or 0)
        cost_quote = min(Decimal(pos["remaining_cost_quote"] or 0), avg_cost * sold_qty)
        pnl_quote = proceeds - cost_quote
        old_remaining_sol = Decimal(pos["remaining_cost_sol"] or 0) if pos["remaining_cost_sol"] is not None else None
        old_remaining_usd = Decimal(pos["remaining_cost_usd"] or 0) if pos["remaining_cost_usd"] is not None else None
        cost_sol = (old_remaining_sol * (cost_quote / Decimal(pos["remaining_cost_quote"] or 1))) if old_remaining_sol is not None and Decimal(pos["remaining_cost_quote"] or 0) > 0 else None
        cost_usd = (old_remaining_usd * (cost_quote / Decimal(pos["remaining_cost_quote"] or 1))) if old_remaining_usd is not None and Decimal(pos["remaining_cost_quote"] or 0) > 0 else None
        pnl_sol = proceeds_sol - cost_sol if proceeds_sol is not None and cost_sol is not None else None
        pnl_usd = proceeds_usd - cost_usd if proceeds_usd is not None and cost_usd is not None else None
        remaining_qty = max(Decimal("0"), old_qty - sold_qty)
        remaining_cost = max(Decimal("0"), Decimal(pos["remaining_cost_quote"] or 0) - cost_quote)
        remaining_sol = max(Decimal("0"), old_remaining_sol - cost_sol) if old_remaining_sol is not None and cost_sol is not None else old_remaining_sol
        remaining_usd = max(Decimal("0"), old_remaining_usd - cost_usd) if old_remaining_usd is not None and cost_usd is not None else old_remaining_usd
        realized_cost = Decimal(pos["realized_cost_quote"] or 0) + cost_quote
        realized_cost_sol = add_complete_valuation(
            Decimal(pos["realized_cost_sol"]) if pos["realized_cost_sol"] is not None else None,
            cost_sol, int(pos["sell_count"] or 0),
        )
        realized_cost_usd = add_complete_valuation(
            Decimal(pos["realized_cost_usd"]) if pos["realized_cost_usd"] is not None else None,
            cost_usd, int(pos["sell_count"] or 0),
        )
        realized_pnl = Decimal(pos["realized_pnl_quote"] or 0) + pnl_quote
        realized_pnl_sol = add_complete_valuation(
            Decimal(pos["realized_pnl_sol"]) if pos["realized_pnl_sol"] is not None else None,
            pnl_sol, int(pos["sell_count"] or 0),
        )
        realized_pnl_usd = add_complete_valuation(
            Decimal(pos["realized_pnl_usd"]) if pos["realized_pnl_usd"] is not None else None,
            pnl_usd, int(pos["sell_count"] or 0),
        )
        close_epsilon = max(CLOSE_QTY_EPS, old_qty * Decimal("0.000000001"))
        is_closed = remaining_qty <= close_epsilon
        if is_closed:
            remaining_qty = Decimal("0")
            remaining_cost = Decimal("0")
            if remaining_sol is not None:
                remaining_sol = Decimal("0")
            if remaining_usd is not None:
                remaining_usd = Decimal("0")
        pnl_pct = realized_pnl / realized_cost * Decimal("100") if realized_cost > 0 else None
        updated = await conn.fetchrow(
            f"""
            UPDATE {QUOTE_POSITION_TABLE}
            SET sell_count=sell_count+1,
                total_sell_quote=total_sell_quote+$1,
                total_sell_sol=CASE WHEN $2::numeric IS NULL OR (sell_count>0 AND total_sell_sol IS NULL) THEN NULL ELSE COALESCE(total_sell_sol,0)+$2 END,
                total_sell_usd=CASE WHEN $3::numeric IS NULL OR (sell_count>0 AND total_sell_usd IS NULL) THEN NULL ELSE COALESCE(total_sell_usd,0)+$3 END,
                qty_token=$4,
                remaining_cost_quote=$5,
                remaining_cost_sol=$6,
                remaining_cost_usd=$7,
                realized_cost_quote=$8,
                realized_cost_sol=$9,
                realized_cost_usd=$10,
                realized_pnl_quote=$11,
                realized_pnl_sol=$12,
                realized_pnl_usd=$13,
                realized_pnl_pct=$14,
                status=CASE WHEN $15 THEN 'closed' ELSE status END,
                close_ts=CASE WHEN $15 THEN $16 ELSE close_ts END,
                last_event_id=$17,
                updated_at=NOW()
            WHERE id=$18 RETURNING *
            """,
            proceeds, proceeds_sol, proceeds_usd, remaining_qty, remaining_cost,
            remaining_sol, remaining_usd, realized_cost, realized_cost_sol,
            realized_cost_usd, realized_pnl, realized_pnl_sol, realized_pnl_usd,
            pnl_pct, is_closed, event_row["ts"], event_row["id"], pos["id"],
        )
        await self.append_quote_position_event(
            conn, event_row, int(updated["id"]), int(updated["round"]),
            "close" if is_closed else "reduce", cost_quote, pnl_quote,
            cost_sol, pnl_sol, cost_usd, pnl_usd,
            event_sol_amount=sol_amount_value, event_usd_amount=usd_amount_value,
            event_price_sol=price_sol_value, event_price_usd=price_usd_value,
        )

    async def next_round(self, conn: asyncpg.Connection, wallet: str, mint: str) -> int:
        value = await conn.fetchval(
            f"SELECT COALESCE(MAX(round), 0) + 1 FROM {POSITION_TABLE} WHERE wallet=$1 AND mint=$2",
            wallet,
            mint,
        )
        return int(value or 1)

    async def append_position_event(
        self,
        conn: asyncpg.Connection,
        event_row: asyncpg.Record,
        position_id: int | None,
        round_no: int,
        action: str,
    ) -> None:
        position_count = 0
        side_count = 0
        if position_id is not None:
            row = await conn.fetchrow(
                f"""
                SELECT COUNT(*) AS event_count,
                       COUNT(*) FILTER (WHERE side=$2) AS side_count
                FROM {POSITION_EVENT_TABLE}
                WHERE position_id=$1
                """,
                position_id,
                event_row["side"],
            )
            position_count = int(row["event_count"] or 0)
            side_count = int(row["side_count"] or 0)
        await conn.execute(
            f"""
            INSERT INTO {POSITION_EVENT_TABLE}
              (position_id, event_id, wallet, mint, round, side, event_index,
               side_index, position_action, ts, sol_amount, token_amount)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
            ON CONFLICT (event_id) DO NOTHING
            """,
            position_id,
            event_row["id"],
            event_row["wallet"],
            event_row["mint"],
            round_no,
            event_row["side"],
            position_count + 1,
            side_count + 1,
            action,
            event_row["ts"],
            event_row["sol_amount"],
            event_row["token_amount"],
        )
        self.stats["position_events"] += 1

    async def apply_buy(self, conn: asyncpg.Connection, event_row: asyncpg.Record) -> None:
        wallet = str(event_row["wallet"])
        mint = str(event_row["mint"])
        qty = Decimal(event_row["token_amount"] or 0)
        sol = Decimal(event_row["sol_amount"] or 0)
        pos = await conn.fetchrow(
            f"SELECT * FROM {POSITION_TABLE} WHERE wallet=$1 AND mint=$2 AND status='open'",
            wallet,
            mint,
        )
        if pos is None:
            round_no = await self.next_round(conn, wallet, mint)
            avg = (sol / qty) if qty > 0 and sol > 0 else None
            pos = await conn.fetchrow(
                f"""
                INSERT INTO {POSITION_TABLE}
                  (wallet, mint, round, status, open_ts, buy_count, total_buy_sol,
                   qty_token, avg_entry_price_sol, first_buy_event_id, last_event_id)
                VALUES ($1,$2,$3,'open',$4,1,$5,$6,$7,$8,$8)
                RETURNING *
                """,
                wallet,
                mint,
                round_no,
                event_row["ts"],
                sol,
                qty,
                avg,
                event_row["id"],
            )
            await self.append_position_event(conn, event_row, int(pos["id"]), round_no, "open")
            return

        old_qty = Decimal(pos["qty_token"] or 0)
        new_qty = old_qty + qty
        old_avg = Decimal(pos["avg_entry_price_sol"] or 0)
        remaining_cost = old_avg * old_qty
        avg = ((remaining_cost + sol) / new_qty) if new_qty > 0 and (remaining_cost + sol) > 0 else pos["avg_entry_price_sol"]
        updated = await conn.fetchrow(
            f"""
            UPDATE {POSITION_TABLE}
            SET buy_count = buy_count + 1,
                total_buy_sol = total_buy_sol + $1,
                qty_token = qty_token + $2,
                avg_entry_price_sol = $3,
                last_event_id = $4,
                updated_at = NOW()
            WHERE id=$5
            RETURNING *
            """,
            sol,
            qty,
            avg,
            event_row["id"],
            pos["id"],
        )
        await self.append_position_event(conn, event_row, int(updated["id"]), int(updated["round"]), "add")

    async def check_co_buy(self, conn: asyncpg.Connection, event_row: asyncpg.Record) -> None:
        if not CO_BUY_TABLE:
            return
        wallet = str(event_row["wallet"])
        mint = str(event_row["mint"])
        ts_ms = int(event_row["ts"])
        window_ms = CO_BUY_WINDOW_SEC * 1000
        if window_ms <= 0:
            return

        buys = self._recent_buys.setdefault(mint, [])
        buys.append((wallet, ts_ms))
        cutoff = ts_ms - window_ms
        self._recent_buys[mint] = [(w, t) for w, t in buys if t >= cutoff]

        distinct_wallets = sorted({w for w, _ in self._recent_buys[mint]})
        if len(distinct_wallets) < CO_BUY_MIN_WALLETS:
            return

        bucket = ts_ms // window_ms
        if CO_BUY_DEDUPE_BY_MINT:
            if mint in self._co_buy_mints_alerted:
                return
            already_exists = await conn.fetchval(
                f"SELECT 1 FROM {CO_BUY_TABLE} WHERE mint=$1 LIMIT 1",
                mint,
            )
            if already_exists:
                self._co_buy_mints_alerted.add(mint)
                return

        alert_key = (mint, bucket)
        if alert_key in self._co_buy_alerted:
            return
        self._co_buy_alerted.add(alert_key)
        if CO_BUY_DEDUPE_BY_MINT:
            self._co_buy_mints_alerted.add(mint)
        if len(self._co_buy_alerted) > 5000:
            self._co_buy_alerted.clear()

        row = await conn.fetchrow(
            f"""
            INSERT INTO {CO_BUY_TABLE}
                (mint, wallets, wallet_count, mc_usd, window_sec, window_bucket, buy_ts)
            VALUES ($1,$2,$3,$4,$5,$6,$7)
            ON CONFLICT (mint, window_bucket) DO NOTHING
            RETURNING id
            """,
            mint,
            distinct_wallets,
            len(distinct_wallets),
            event_row["market_cap_usd"],
            CO_BUY_WINDOW_SEC,
            bucket,
            ts_ms,
        )
        if row is None:
            return
        self.stats["co_buys"] += 1
        logger.info(
            "%s %s: %d wallets in %ds",
            CO_BUY_LABEL,
            mint[:8],
            len(distinct_wallets),
            CO_BUY_WINDOW_SEC,
        )
        await self.notify_co_buy(mint, distinct_wallets, event_row)

    async def notify_co_buy(self, mint: str, wallets: list[str], event_row: asyncpg.Record) -> None:
        if not CO_BUY_TELEGRAM_ENABLED or not self.session or not CO_BUY_CHAT_ID:
            return
        mc = event_row["market_cap_usd"]
        mc_str = f"${float(mc):,.0f}" if mc is not None else "N/A"
        wallet_lines = "\n".join(f"  -> <code>{escape(w)}</code>" for w in wallets)
        msg = (
            f"🔥 <b>{escape(CO_BUY_LABEL)}</b>\n\n"
            f"<b>Mint:</b> <code>{escape(mint)}</code>\n"
            f"<b>钱包数:</b> {len(wallets)} / {CO_BUY_WINDOW_SEC}s\n"
            f"<b>MC:</b> {mc_str}\n"
            f"<b>钱包:</b>\n{wallet_lines}\n\n"
            f'<a href="https://pump.fun/{escape(mint)}">Pump.fun</a> | '
            f'<a href="https://solscan.io/token/{escape(mint)}">Solscan</a>'
        )
        ok = await send_html(self.session, CO_BUY_CHAT_ID, msg, thread_id=CO_BUY_THREAD_ID)
        if not ok:
            logger.warning("co-buy Telegram failed chat=%s thread=%s", CO_BUY_CHAT_ID, CO_BUY_THREAD_ID)

    async def apply_sell(self, conn: asyncpg.Connection, event_row: asyncpg.Record) -> None:
        wallet = str(event_row["wallet"])
        mint = str(event_row["mint"])
        qty = Decimal(event_row["token_amount"] or 0)
        sol = Decimal(event_row["sol_amount"] or 0)
        pos = await conn.fetchrow(
            f"SELECT * FROM {POSITION_TABLE} WHERE wallet=$1 AND mint=$2 AND status='open'",
            wallet,
            mint,
        )
        if pos is None:
            self.stats["orphan_sells"] += 1
            await self.append_position_event(conn, event_row, None, 0, "orphan_sell")
            return

        old_qty = Decimal(pos["qty_token"] or 0)
        remaining = max(old_qty - qty, Decimal("0"))
        total_buy = Decimal(pos["total_buy_sol"] or 0)
        total_sell = Decimal(pos["total_sell_sol"] or 0) + sol
        zero_post_balance = raw_reports_zero_balance(event_row["raw"], wallet, mint)
        is_closed = zero_post_balance or remaining <= CLOSE_QTY_EPS
        if is_closed:
            remaining = Decimal("0")
        old_avg = Decimal(pos["avg_entry_price_sol"] or 0)
        sold_qty = min(qty, old_qty)
        cost_this = old_avg * sold_qty if old_avg > 0 and sold_qty > 0 else Decimal("0")
        pnl_sol = total_sell - total_buy if is_closed else Decimal(pos["realized_pnl_sol"] or 0) + sol - cost_this
        pnl_pct = (pnl_sol / total_buy * Decimal("100")) if is_closed and total_buy > 0 else pos["realized_pnl_pct"]
        action = "close" if is_closed else "reduce"
        updated = await conn.fetchrow(
            f"""
            UPDATE {POSITION_TABLE}
            SET sell_count = sell_count + 1,
                total_sell_sol = total_sell_sol + $1,
                qty_token = $2,
                status = CASE WHEN $3 THEN 'closed' ELSE status END,
                close_ts = CASE WHEN $3 THEN $4 ELSE close_ts END,
                realized_pnl_sol = $5,
                realized_pnl_pct = $6,
                last_event_id = $7,
                updated_at = NOW()
            WHERE id=$8
            RETURNING *
            """,
            sol,
            remaining,
            is_closed,
            event_row["ts"],
            pnl_sol,
            pnl_pct,
            event_row["id"],
            pos["id"],
        )
        await self.append_position_event(conn, event_row, int(updated["id"]), int(updated["round"]), action)

    async def handle_event(self, event: dict[str, Any]) -> None:
        for normalized in wallet_trade_events(event):
            await self._handle_wallet_event(normalized)

    async def quarantine_identity_conflict(
        self, conn: asyncpg.Connection, event: dict[str, Any], wallet: str, side: str,
    ) -> None:
        """Keep a distinct pool trade when a legacy unique key rejects it."""
        sig = signature(event)
        if not sig:
            return
        exists = await conn.fetchval(
            f"""SELECT EXISTS (SELECT 1 FROM {EVENT_TABLE}
                WHERE wallet=$1 AND signature=$2 AND side=$3 AND mint=$4
                  AND COALESCE(pool_id,'')=$5 AND COALESCE(quote_mint,'')=$6)""",
            wallet, sig, side, event.get("mint"), event_pool_id(event), quote_mint(event),
        )
        if exists:
            return
        source = orjson.dumps(event, option=orjson.OPT_SORT_KEYS)
        fingerprint = hashlib.sha256(source).hexdigest()
        await conn.execute(
            f"""INSERT INTO {EVENT_TABLE}_unattributed
                (wallet,event_hash,ts,mint,reason,raw)
                VALUES ($1,$2,$3,$4,'identity_conflict',$5::jsonb)
                ON CONFLICT (wallet,event_hash) DO NOTHING""",
            wallet, fingerprint, event_ts_ms(event), event.get("mint"), source.decode(),
        )
        self.stats["identity_conflicts"] += 1
        logger.warning("distinct pool trade quarantined wallet=%s mint=%s signature=%s",
                       wallet[:8], str(event.get("mint"))[:8], sig[:12])

    async def _handle_wallet_event(self, event: dict[str, Any]) -> None:
        action = event_action(event)
        if action == "unattributed_trade":
            wallets = [wallet for wallet in event_traders(event) if wallet in WALLETS]
            if not wallets or self.pool is None:
                return
            source = orjson.dumps(event.get("sourceEvent", event), option=orjson.OPT_SORT_KEYS)
            fingerprint = hashlib.sha256(source).hexdigest()
            async with self.pool.acquire() as conn:
                for wallet in wallets:
                    await conn.execute(
                        f"""INSERT INTO {EVENT_TABLE}_unattributed
                        (wallet,event_hash,ts,mint,reason,raw)
                        VALUES ($1,$2,$3,$4,$5,$6::jsonb)
                        ON CONFLICT (wallet,event_hash) DO NOTHING""",
                        wallet, fingerprint, event_ts_ms(event), event.get("mint"),
                        event.get("attributionReason", "unknown"), source.decode(),
                    )
                    self.stats["unattributed"] += 1
            return
        if action == "create":
            buy = initial_buy_event(event) if RECORD_CREATE_AS_BUY else None
            if buy is None:
                self.stats["create_skipped"] += 1
                await self._handle_wallet_event({
                    "action": "unattributed_trade", "mint": event.get("mint"),
                    "timestamp": event_timestamp_ms(event),
                    "tradersInvolved": {wallet: {} for wallet in event_traders(event)},
                    "sourceEvent": event,
                    "attributionReason": "create_buy_disabled" if not RECORD_CREATE_AS_BUY else "unverified_initial_buy",
                })
                return
            event = buy
            action = "buy"
        side = action
        if side not in {"buy", "sell"}:
            return
        wallet = pick_tracked_wallet(event)
        mint = event.get("mint")
        if not wallet or not isinstance(mint, str) or not mint:
            return
        if self.pool is None:
            return
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                event_row = await self.insert_raw_event(conn, event, wallet, side)
                self.stats["events"] += 1
                if event_row is None:
                    self.stats["duplicates"] += 1
                    await self.quarantine_identity_conflict(conn, event, wallet, side)
                    return
                self.stats["inserted"] += 1
                if (
                    event_row["token_amount"] is not None
                    and event_row["quote_amount"] is not None
                    and is_quote_native_event(event_row)
                ):
                    await self.apply_quote_native(conn, event_row)
                if event_row["token_amount"] is None or event_row["sol_amount"] is None:
                    self.stats["projection_skipped"] += 1
                    return
                if side == "buy":
                    await self.apply_buy(conn, event_row)
                    await self.check_co_buy(conn, event_row)
                else:
                    await self.apply_sell(conn, event_row)

    def log_stats_if_needed(self) -> None:
        if time.time() - self._last_stats_log < STATS_INTERVAL_SECONDS:
            return
        self._last_stats_log = time.time()
        logger.info("stats=%s", self.stats)

    async def run(self) -> None:
        await self.setup()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda s=sig: asyncio.create_task(self.handle_shutdown(s)))
        maintenance_task = asyncio.create_task(self.maintenance_loop())
        try:
            while not self._shutting_down:
                try:
                    if self.sub is None:
                        break
                    raw = await zmq_helper.recv_payload(self.sub)
                    if self._wallet_needles and not zmq_helper.raw_contains_any(raw, self._wallet_needles):
                        continue
                    event = orjson.loads(raw)
                    if isinstance(event, dict):
                        await self.handle_event(event)
                    self.log_stats_if_needed()
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    self.stats["errors"] += 1
                    logger.error("event handling failed: %s", exc, exc_info=True)
                    await asyncio.sleep(0.2)
        finally:
            maintenance_task.cancel()
            try:
                await maintenance_task
            except asyncio.CancelledError:
                pass
            await self.cleanup()


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--setup-only", action="store_true", help="create tables and exit")
    args = parser.parse_args()
    recorder = WalletTradeRecorder()
    if args.setup_only:
        await recorder.setup()
        await recorder.cleanup()
        return
    await recorder.run()


if __name__ == "__main__":
    asyncio.run(main())

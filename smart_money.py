#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Smart money collector.

Consumes the shared ZMQ trade stream, records trades from a large wallet set,
and maintains mint-level rolling aggregates for downstream scoring.
"""

import asyncio
import logging
import os
import re
import signal
import sys
import time
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import aiohttp
import asyncpg
import orjson
import zmq
import zmq.asyncio

from common import zmq_sub as zmq_helper
from common.pumpapi import (
    SOL_MINT,
    USD_QUOTE_MINTS,
    event_action,
    event_pool_id,
    market_cap_usd,
    pool_created_by,
    pool_risk_flags,
    quote_amount,
    quote_mint,
)
from common.config import (
    PG_DSN,
    TELEGRAM_BOT_TOKEN,
    WALLET_CHAT_ID,
    WALLET_TELEGRAM_ENABLED,
    WALLET_THREAD_ID,
    ZMQ_ENDPOINT,
    ZMQ_RCVHWM,
)
from common.telegram import send_html
from common.utils import to_float


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


TABLE_NAME_PATTERN = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")

SMART_TRADERS_FILE = os.getenv("SMART_TRADERS_FILE", "/root/pump/config/smart_traders.txt")
SMART_TRADERS_TABLE = os.getenv("SMART_TRADERS_TABLE", "lh_smart_traders")
SMART_TRADES_TABLE = os.getenv("SMART_TRADES_TABLE", "lh_smart_trades")
SMART_MINTS_TABLE = os.getenv("SMART_MINTS_TABLE", "lh_smart_mints")
SMART_ALERTS_TABLE = os.getenv("SMART_ALERTS_TABLE", "lh_smart_alerts")
SMART_POSITION_TABLE = os.getenv("SMART_POSITION_TABLE", "lh_smart_position_rounds")
SMART_POSITION_EVENT_TABLE = os.getenv("SMART_POSITION_EVENT_TABLE", "lh_smart_position_events")

SMART_FLUSH_INTERVAL = float(os.getenv("SMART_FLUSH_INTERVAL", "2"))
SMART_FLUSH_BATCH_SIZE = int(os.getenv("SMART_FLUSH_BATCH_SIZE", "500"))
SMART_RELOAD_INTERVAL = int(os.getenv("SMART_RELOAD_INTERVAL", "300"))
SMART_WINDOW_SECONDS = int(os.getenv("SMART_WINDOW_SECONDS", "300"))
SMART_MIN_BUY_SOL = float(os.getenv("SMART_MIN_BUY_SOL", "0"))
SMART_MIN_WALLETS = int(os.getenv("SMART_MIN_WALLETS", "3"))
SMART_MIN_TOTAL_SOL = float(os.getenv("SMART_MIN_TOTAL_SOL", "2"))
SMART_ALERT_COOLDOWN_SECONDS = int(os.getenv("SMART_ALERT_COOLDOWN_SECONDS", "1800"))
SMART_CLOSE_QTY_EPS = Decimal(os.getenv("SMART_CLOSE_QTY_EPS", "1"))
SMART_CLOSE_REMAINING_RATIO = Decimal(os.getenv("SMART_CLOSE_REMAINING_RATIO", "0.02"))
SMART_SEND_TELEGRAM = os.getenv("SMART_SEND_TELEGRAM", "0").strip().lower() in {
    "1",
    "true",
    "yes",
    "on",
}
SMART_TELEGRAM_CHAT_ID = (
    os.getenv("SMART_TELEGRAM_CHAT_ID", "").strip()
    or os.getenv("POS_TELEGRAM_CHAT_ID", "").strip()
    or WALLET_CHAT_ID
)
try:
    SMART_TELEGRAM_THREAD_ID = int(os.getenv("SMART_TELEGRAM_THREAD_ID", "8").strip())
except ValueError:
    SMART_TELEGRAM_THREAD_ID = 8
RECV_TIMEOUT_SECONDS = float(os.getenv("SMART_RECV_TIMEOUT_SECONDS", "0.5"))

for _table in (
    SMART_TRADERS_TABLE,
    SMART_TRADES_TABLE,
    SMART_MINTS_TABLE,
    SMART_ALERTS_TABLE,
    SMART_POSITION_TABLE,
    SMART_POSITION_EVENT_TABLE,
):
    if not TABLE_NAME_PATTERN.match(_table):
        raise ValueError(f"invalid table name: {_table}")


TradeRow = Tuple[
    str,
    str,
    str,
    str,
    int,
    Optional[str],
    Optional[float],
    Optional[float],
    Optional[float],
    Optional[float],
    Optional[float],
    Optional[str],
    str,
    Optional[str],
    Optional[float],
    Optional[str],
    Optional[str],
    List[str],
]


def pick_traders(event: Dict[str, Any], tracked: Set[str]) -> Set[str]:
    """Return every tracked wallet involved in an event, not just the first key."""
    matches: Set[str] = set()
    traders = event.get("tradersInvolved")
    if isinstance(traders, dict):
        matches.update(wallet for wallet in traders if isinstance(wallet, str) and wallet in tracked)
    signer = event.get("txSigner")
    if isinstance(signer, str) and signer in tracked:
        matches.add(signer)
    return matches


def event_ts(event: Dict[str, Any]) -> Optional[int]:
    ts = event.get("timestamp")
    try:
        return int(ts) if ts is not None else None
    except (TypeError, ValueError):
        return None


def load_traders_from_file(path: str) -> Set[str]:
    file_path = Path(path)
    if not file_path.exists():
        logger.warning("smart traders file not found: %s", path)
        return set()

    traders: Set[str] = set()
    for raw in file_path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        traders.add(line.split()[0].strip())
    return traders


def score_signal(buy_wallets: int, buy_sol: float, sell_sol: float, buy_count: int) -> float:
    sell_pressure = min(sell_sol / buy_sol, 1.0) if buy_sol > 0 else 0.0
    score = buy_wallets * 12.0 + buy_sol * 3.0 + min(buy_count, 10) * 1.5
    score -= sell_pressure * 25.0
    return round(max(score, 0.0), 2)


class SmartMoneyCollector:
    def __init__(self) -> None:
        self.pool: Optional[asyncpg.Pool] = None
        self.session: Optional[aiohttp.ClientSession] = None
        self.ctx: Optional[zmq.asyncio.Context] = None
        self.sub: Optional[zmq.asyncio.Socket] = None

        self._shutting_down = False
        self._shutdown_event = asyncio.Event()

        self.smart_traders: Set[str] = set()
        self.pending_trades: List[TradeRow] = []

        self.last_flush = time.time()
        self.last_reload = 0.0
        self.last_stats_log = time.time()
        self.last_aggregate = 0.0
        self._subscribed_topic_prefixes: Set[bytes] = set()
        self._smart_trader_needles: Tuple[bytes, ...] = ()

        self.stats = {
            "events": 0,
            "matched": 0,
            "inserted": 0,
            "aggregated": 0,
            "alerts": 0,
            "errors": 0,
        }

    async def setup(self) -> None:
        self.pool = await asyncpg.create_pool(dsn=PG_DSN, min_size=2, max_size=8)
        if self.pool is None:
            raise RuntimeError("cannot create database pool")
        await self.ensure_tables()
        await self.reload_traders(force=True)

        self.session = aiohttp.ClientSession()
        self.ctx = zmq.asyncio.Context()
        topics = zmq_helper.wallet_topics(self.smart_traders, ("buy", "sell"))
        self.sub = zmq_helper.make_sub_socket(self.ctx, ZMQ_ENDPOINT, ZMQ_RCVHWM, topics)
        self._subscribed_topic_prefixes = set(topics)
        logger.info("ZMQ subscribed: %s topics=%d", ZMQ_ENDPOINT, len(topics))

    async def cleanup(self) -> None:
        logger.info(
            "stats: events=%d matched=%d inserted=%d aggregated=%d alerts=%d errors=%d",
            self.stats["events"],
            self.stats["matched"],
            self.stats["inserted"],
            self.stats["aggregated"],
            self.stats["alerts"],
            self.stats["errors"],
        )
        await self.flush_pending()

        if self.sub:
            try:
                self.sub.close(0)
            except Exception as exc:
                logger.warning("close ZMQ socket failed: %s", exc)
        if self.session:
            try:
                await self.session.close()
            except Exception as exc:
                logger.warning("close HTTP session failed: %s", exc)
        if self.pool:
            try:
                await self.pool.close()
            except Exception as exc:
                logger.warning("close DB pool failed: %s", exc)
        if self.ctx:
            try:
                self.ctx.term()
            except Exception as exc:
                logger.warning("terminate ZMQ context failed: %s", exc)

    async def handle_shutdown(self, sig: signal.Signals) -> None:
        logger.info("received %s, shutting down...", sig.name)
        self._shutting_down = True
        self._shutdown_event.set()

    async def ensure_tables(self) -> None:
        if self.pool is None:
            return
        async with self.pool.acquire() as conn:
            await conn.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {SMART_TRADERS_TABLE} (
                    trader TEXT PRIMARY KEY,
                    label TEXT,
                    tier INT NOT NULL DEFAULT 1,
                    enabled BOOLEAN NOT NULL DEFAULT TRUE,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    updated_at TIMESTAMPTZ DEFAULT NOW()
                );

                CREATE TABLE IF NOT EXISTS {SMART_TRADES_TABLE} (
                    id BIGSERIAL PRIMARY KEY,
                    trader TEXT NOT NULL,
                    mint TEXT NOT NULL,
                    side TEXT NOT NULL,
                    signature TEXT NOT NULL,
                    ts BIGINT NOT NULL,
                    pool TEXT,
                    pool_id TEXT,
                    quote_mint TEXT,
                    quote_amount NUMERIC(38,12),
                    pool_created_by TEXT,
                    risk_flags TEXT[] NOT NULL DEFAULT '{{}}',
                    sol_amount NUMERIC(24,8),
                    token_amount NUMERIC(36,8),
                    price_sol NUMERIC(30,18),
                    price_usd NUMERIC(30,18),
                    market_cap_usd NUMERIC(30,2),
                    tx_signer TEXT,
                    raw JSONB,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    CONSTRAINT uniq_smart_trade_sig UNIQUE (signature, trader, side)
                );
                CREATE INDEX IF NOT EXISTS idx_smart_trades_trader_ts
                    ON {SMART_TRADES_TABLE} (trader, ts DESC);
                CREATE INDEX IF NOT EXISTS idx_smart_trades_trader_mint_ts
                    ON {SMART_TRADES_TABLE} (trader, mint, ts, id);
                CREATE INDEX IF NOT EXISTS idx_smart_trades_mint_ts
                    ON {SMART_TRADES_TABLE} (mint, ts DESC);
                CREATE INDEX IF NOT EXISTS idx_smart_trades_side_ts
                    ON {SMART_TRADES_TABLE} (side, ts DESC);

                CREATE TABLE IF NOT EXISTS {SMART_MINTS_TABLE} (
                    mint TEXT PRIMARY KEY,
                    first_ts BIGINT NOT NULL,
                    last_ts BIGINT NOT NULL,
                    buy_wallets INT NOT NULL DEFAULT 0,
                    buy_count INT NOT NULL DEFAULT 0,
                    buy_sol NUMERIC(24,8) NOT NULL DEFAULT 0,
                    sell_count INT NOT NULL DEFAULT 0,
                    sell_sol NUMERIC(24,8) NOT NULL DEFAULT 0,
                    net_sol NUMERIC(24,8) NOT NULL DEFAULT 0,
                    last_market_cap_usd NUMERIC(30,2),
                    score NUMERIC(10,2) NOT NULL DEFAULT 0,
                    qualified BOOLEAN NOT NULL DEFAULT FALSE,
                    updated_at TIMESTAMPTZ DEFAULT NOW()
                );
                CREATE INDEX IF NOT EXISTS idx_smart_mints_score
                    ON {SMART_MINTS_TABLE} (qualified, score DESC, last_ts DESC);

                CREATE TABLE IF NOT EXISTS {SMART_ALERTS_TABLE} (
                    id BIGSERIAL PRIMARY KEY,
                    mint TEXT NOT NULL,
                    score NUMERIC(10,2) NOT NULL,
                    buy_wallets INT NOT NULL,
                    buy_sol NUMERIC(24,8) NOT NULL,
                    sell_sol NUMERIC(24,8) NOT NULL DEFAULT 0,
                    net_sol NUMERIC(24,8) NOT NULL DEFAULT 0,
                    wallets TEXT[] NOT NULL DEFAULT '{{}}',
                    last_ts BIGINT NOT NULL,
                    telegram_thread_id INT,
                    message_sent BOOLEAN NOT NULL DEFAULT FALSE,
                    send_error TEXT,
                    last_sent_at TIMESTAMPTZ,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    CONSTRAINT uniq_smart_alert_mint UNIQUE (mint)
                );

                CREATE TABLE IF NOT EXISTS {SMART_POSITION_TABLE} (
                    id BIGSERIAL PRIMARY KEY,
                    wallet TEXT NOT NULL,
                    mint TEXT NOT NULL,
                    quote_mint TEXT NOT NULL DEFAULT '{SOL_MINT}',
                    round INT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'open',
                    open_ts BIGINT NOT NULL,
                    close_ts BIGINT,
                    buy_count INT NOT NULL DEFAULT 0,
                    sell_count INT NOT NULL DEFAULT 0,
                    total_buy_quote NUMERIC(38,12) NOT NULL DEFAULT 0,
                    total_sell_quote NUMERIC(38,12) NOT NULL DEFAULT 0,
                    total_buy_qty NUMERIC(38,12) NOT NULL DEFAULT 0,
                    total_sell_qty NUMERIC(38,12) NOT NULL DEFAULT 0,
                    qty_token NUMERIC(38,12) NOT NULL DEFAULT 0,
                    avg_entry_price_quote NUMERIC(38,18),
                    realized_pnl_quote NUMERIC(38,12) NOT NULL DEFAULT 0,
                    realized_pnl_pct NUMERIC(20,6),
                    entry_pool TEXT,
                    entry_pool_id TEXT,
                    entry_market_cap_usd NUMERIC(30,6),
                    first_buy_event_id BIGINT REFERENCES {SMART_TRADES_TABLE}(id) ON DELETE SET NULL,
                    last_event_id BIGINT REFERENCES {SMART_TRADES_TABLE}(id) ON DELETE SET NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    UNIQUE(wallet, mint, quote_mint, round)
                );
                CREATE UNIQUE INDEX IF NOT EXISTS uniq_smart_position_rounds_open
                    ON {SMART_POSITION_TABLE}(wallet, mint, quote_mint) WHERE status='open';
                CREATE INDEX IF NOT EXISTS idx_smart_position_wallet_open
                    ON {SMART_POSITION_TABLE}(wallet, open_ts DESC);
                CREATE INDEX IF NOT EXISTS idx_smart_position_wallet_mint
                    ON {SMART_POSITION_TABLE}(wallet, mint, round);
                CREATE INDEX IF NOT EXISTS idx_smart_position_status
                    ON {SMART_POSITION_TABLE}(status, updated_at DESC);
                CREATE INDEX IF NOT EXISTS idx_smart_position_mint_open
                    ON {SMART_POSITION_TABLE}(mint, open_ts DESC);

                CREATE TABLE IF NOT EXISTS {SMART_POSITION_EVENT_TABLE} (
                    id BIGSERIAL PRIMARY KEY,
                    position_id BIGINT REFERENCES {SMART_POSITION_TABLE}(id) ON DELETE SET NULL,
                    event_id BIGINT NOT NULL UNIQUE REFERENCES {SMART_TRADES_TABLE}(id) ON DELETE CASCADE,
                    wallet TEXT NOT NULL,
                    mint TEXT NOT NULL,
                    quote_mint TEXT NOT NULL,
                    round INT NOT NULL DEFAULT 0,
                    side TEXT NOT NULL,
                    position_action TEXT NOT NULL,
                    ts BIGINT NOT NULL,
                    quote_amount NUMERIC(38,12),
                    token_amount NUMERIC(38,12),
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                CREATE INDEX IF NOT EXISTS idx_smart_position_events_position
                    ON {SMART_POSITION_EVENT_TABLE}(position_id, ts, id);
                CREATE INDEX IF NOT EXISTS idx_smart_position_events_wallet_ts
                    ON {SMART_POSITION_EVENT_TABLE}(wallet, ts DESC);
                """
            )
            await conn.execute(
                f"""
                ALTER TABLE {SMART_TRADES_TABLE} ADD COLUMN IF NOT EXISTS pool_id TEXT;
                ALTER TABLE {SMART_TRADES_TABLE} ADD COLUMN IF NOT EXISTS quote_mint TEXT;
                ALTER TABLE {SMART_TRADES_TABLE} ADD COLUMN IF NOT EXISTS quote_amount NUMERIC(38,12);
                ALTER TABLE {SMART_TRADES_TABLE} ADD COLUMN IF NOT EXISTS pool_created_by TEXT;
                ALTER TABLE {SMART_TRADES_TABLE} ADD COLUMN IF NOT EXISTS risk_flags TEXT[] NOT NULL DEFAULT '{{}}';
                ALTER TABLE {SMART_ALERTS_TABLE} ADD COLUMN IF NOT EXISTS sell_sol NUMERIC(24,8) NOT NULL DEFAULT 0;
                ALTER TABLE {SMART_ALERTS_TABLE} ADD COLUMN IF NOT EXISTS net_sol NUMERIC(24,8) NOT NULL DEFAULT 0;
                ALTER TABLE {SMART_ALERTS_TABLE} ADD COLUMN IF NOT EXISTS wallets TEXT[] NOT NULL DEFAULT '{{}}';
                ALTER TABLE {SMART_ALERTS_TABLE} ADD COLUMN IF NOT EXISTS telegram_thread_id INT;
                ALTER TABLE {SMART_ALERTS_TABLE} ADD COLUMN IF NOT EXISTS message_sent BOOLEAN NOT NULL DEFAULT FALSE;
                ALTER TABLE {SMART_ALERTS_TABLE} ADD COLUMN IF NOT EXISTS send_error TEXT;
                ALTER TABLE {SMART_ALERTS_TABLE} ADD COLUMN IF NOT EXISTS last_sent_at TIMESTAMPTZ;
                UPDATE {SMART_TRADES_TABLE}
                SET quote_mint=COALESCE(NULLIF(raw->>'quoteMint',''),'{SOL_MINT}'),
                    quote_amount=COALESCE(quote_amount,
                      CASE WHEN COALESCE(raw->>'solAmount',raw->>'quoteAmount') ~ '^-?[0-9]+([.][0-9]+)?$'
                           THEN COALESCE(raw->>'solAmount',raw->>'quoteAmount')::numeric END),
                    pool_id=COALESCE(pool_id,NULLIF(raw->>'poolId',''))
                WHERE quote_mint IS NULL OR quote_amount IS NULL OR pool_id IS NULL;
                """
            )
            await self.backfill_position_projection(conn)
        logger.info("smart money tables ready")

    async def reload_traders(self, force: bool = False) -> None:
        now = time.time()
        if not force and now - self.last_reload < SMART_RELOAD_INTERVAL:
            return

        traders = load_traders_from_file(SMART_TRADERS_FILE)
        if self.pool is not None:
            rows = await self.pool.fetch(
                f"SELECT trader FROM {SMART_TRADERS_TABLE} WHERE enabled = TRUE;"
            )
            traders.update(row["trader"] for row in rows if row["trader"])

        old_traders = set(self.smart_traders)
        old_count = len(old_traders)
        self.smart_traders = traders
        self.last_reload = now
        if force or len(traders) != old_count:
            logger.info("loaded smart traders: %d", len(traders))
        self._smart_trader_needles = tuple(t[:8].encode() for t in self.smart_traders if t)
        self.unsubscribe_trader_topics(old_traders - traders)
        self.subscribe_trader_topics()

    def unsubscribe_trader_topics(self, traders: Set[str]) -> None:
        if self.sub is None or not traders:
            return
        removed = 0
        for topic in zmq_helper.wallet_topics(traders, ("buy", "sell")):
            if topic not in self._subscribed_topic_prefixes:
                continue
            self.sub.setsockopt(zmq.UNSUBSCRIBE, topic)
            self._subscribed_topic_prefixes.discard(topic)
            removed += 1
        if removed:
            logger.info("smart money ZMQ topics removed: %d total=%d", removed, len(self._subscribed_topic_prefixes))

    def subscribe_trader_topics(self) -> None:
        if self.sub is None:
            return
        added = 0
        for topic in zmq_helper.wallet_topics(self.smart_traders, ("buy", "sell")):
            if topic in self._subscribed_topic_prefixes:
                continue
            self.sub.setsockopt(zmq.SUBSCRIBE, topic)
            self._subscribed_topic_prefixes.add(topic)
            added += 1
        if added:
            logger.info(
                "smart money ZMQ topics added: %d total=%d",
                added,
                len(self._subscribed_topic_prefixes),
            )

    def build_trade(self, event: Dict[str, Any], trader: str) -> Optional[TradeRow]:
        tx_type = event_action(event)
        if tx_type not in {"buy", "sell"}:
            return None

        mint = event.get("mint")
        signature = event.get("signature")
        ts = event_ts(event)
        if not isinstance(mint, str) or not mint:
            return None
        if not isinstance(signature, str) or not signature:
            return None
        if ts is None:
            return None

        q_mint = quote_mint(event) or SOL_MINT
        q_amount = quote_amount(event)
        sol_amount = q_amount if q_mint == SOL_MINT else None
        if tx_type == "buy" and sol_amount is not None and sol_amount < SMART_MIN_BUY_SOL:
            return None

        return (
            trader,
            mint,
            tx_type,
            signature,
            ts,
            event.get("pool") if isinstance(event.get("pool"), str) else None,
            sol_amount,
            to_float(event.get("tokenAmount")),
            to_float(event.get("price")),
            to_float(event.get("priceUsd")),
            market_cap_usd(event, None),
            event.get("txSigner") if isinstance(event.get("txSigner"), str) else None,
            orjson.dumps(event).decode(),
            event_pool_id(event) or None,
            q_amount,
            q_mint,
            pool_created_by(event) or None,
            sorted(pool_risk_flags(event)),
        )

    async def handle_event(self, event: Dict[str, Any]) -> None:
        self.stats["events"] += 1
        traders = pick_traders(event, self.smart_traders)
        if not traders:
            return
        for trader in traders:
            trade = self.build_trade(event, trader)
            if trade is not None:
                self.pending_trades.append(trade)
                self.stats["matched"] += 1

    async def flush_pending(self) -> None:
        if not self.pending_trades or self.pool is None:
            return

        batch = self.pending_trades
        self.pending_trades = []
        sql = f"""
        INSERT INTO {SMART_TRADES_TABLE} (
            trader, mint, side, signature, ts, pool,
            sol_amount, token_amount, price_sol, price_usd,
            market_cap_usd, tx_signer, raw, pool_id, quote_amount,
            quote_mint, pool_created_by, risk_flags
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb,$14,$15,$16,$17,$18)
        ON CONFLICT (signature, trader, side) DO NOTHING
        RETURNING *;
        """
        entry_alerts: List[Dict[str, Any]] = []
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                inserted = 0
                for trade in batch:
                    event_row = await conn.fetchrow(sql, *trade)
                    if event_row is None:
                        continue
                    inserted += 1
                    entry_alert = await self.apply_position_event(conn, event_row)
                    if entry_alert is not None:
                        entry_alerts.append(entry_alert)
        self.stats["inserted"] += inserted
        self.last_flush = time.time()
        for entry_alert in entry_alerts:
            await self.send_entry_alert(entry_alert)
        logger.debug("flushed smart trades: %d", len(batch))

    @staticmethod
    def _decimal(value: Any) -> Decimal:
        try:
            return Decimal(str(value)) if value is not None else Decimal("0")
        except Exception:
            return Decimal("0")

    async def append_position_event(
        self,
        conn: asyncpg.Connection,
        event_row: asyncpg.Record,
        position_id: int | None,
        round_no: int,
        action: str,
    ) -> None:
        await conn.execute(
            f"""
            INSERT INTO {SMART_POSITION_EVENT_TABLE}
              (position_id,event_id,wallet,mint,quote_mint,round,side,
               position_action,ts,quote_amount,token_amount)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
            ON CONFLICT(event_id) DO NOTHING
            """,
            position_id,
            event_row["id"],
            event_row["trader"],
            event_row["mint"],
            event_row["quote_mint"] or SOL_MINT,
            round_no,
            event_row["side"],
            action,
            event_row["ts"],
            event_row["quote_amount"] if event_row["quote_amount"] is not None else event_row["sol_amount"],
            event_row["token_amount"],
        )

    async def apply_position_event(
        self, conn: asyncpg.Connection, event_row: asyncpg.Record
    ) -> Optional[Dict[str, Any]]:
        wallet = str(event_row["trader"])
        mint = str(event_row["mint"])
        q_mint = str(event_row["quote_mint"] or SOL_MINT)
        qty = self._decimal(event_row["token_amount"])
        q_amount = self._decimal(
            event_row["quote_amount"] if event_row["quote_amount"] is not None else event_row["sol_amount"]
        )
        if qty <= 0:
            await self.append_position_event(conn, event_row, None, 0, "invalid_quantity")
            return

        pos = await conn.fetchrow(
            f"SELECT * FROM {SMART_POSITION_TABLE} WHERE wallet=$1 AND mint=$2 AND quote_mint=$3 AND status='open' FOR UPDATE",
            wallet,
            mint,
            q_mint,
        )
        if event_row["side"] == "buy":
            if pos is None:
                round_no = int(
                    await conn.fetchval(
                        f"SELECT COALESCE(MAX(round),0)+1 FROM {SMART_POSITION_TABLE} WHERE wallet=$1 AND mint=$2 AND quote_mint=$3",
                        wallet,
                        mint,
                        q_mint,
                    )
                    or 1
                )
                avg = q_amount / qty if q_amount > 0 else None
                pos = await conn.fetchrow(
                    f"""
                    INSERT INTO {SMART_POSITION_TABLE}
                      (wallet,mint,quote_mint,round,status,open_ts,buy_count,
                       total_buy_quote,total_buy_qty,qty_token,avg_entry_price_quote,
                       entry_pool,entry_pool_id,entry_market_cap_usd,first_buy_event_id,last_event_id)
                    VALUES($1,$2,$3,$4,'open',$5,1,$6,$7,$7,$8,$9,$10,$11,$12,$12)
                    RETURNING *
                    """,
                    wallet,
                    mint,
                    q_mint,
                    round_no,
                    event_row["ts"],
                    q_amount,
                    qty,
                    avg,
                    event_row["pool"],
                    event_row["pool_id"],
                    event_row["market_cap_usd"],
                    event_row["id"],
                )
                await self.append_position_event(conn, event_row, int(pos["id"]), round_no, "open")
                return {
                    "wallet": wallet,
                    "mint": mint,
                    "round": round_no,
                    "quote_mint": q_mint,
                    "quote_amount": q_amount,
                    "market_cap_usd": event_row["market_cap_usd"],
                    "pool": event_row["pool"],
                }

            old_qty = self._decimal(pos["qty_token"])
            old_avg = self._decimal(pos["avg_entry_price_quote"])
            new_qty = old_qty + qty
            avg = ((old_avg * old_qty + q_amount) / new_qty) if new_qty > 0 else old_avg
            updated = await conn.fetchrow(
                f"""
                UPDATE {SMART_POSITION_TABLE}
                SET buy_count=buy_count+1,total_buy_quote=total_buy_quote+$1,
                    total_buy_qty=total_buy_qty+$2,qty_token=qty_token+$2,
                    avg_entry_price_quote=$3,last_event_id=$4,updated_at=NOW()
                WHERE id=$5 RETURNING *
                """,
                q_amount,
                qty,
                avg,
                event_row["id"],
                pos["id"],
            )
            await self.append_position_event(conn, event_row, int(updated["id"]), int(updated["round"]), "add")
            return

        if pos is None:
            await self.append_position_event(conn, event_row, None, 0, "orphan_sell")
            return

        old_qty = self._decimal(pos["qty_token"])
        sold_qty = min(qty, old_qty)
        allocated_quote = q_amount * sold_qty / qty if qty > sold_qty and qty > 0 else q_amount
        remaining = max(old_qty - qty, Decimal("0"))
        total_buy_qty = self._decimal(pos["total_buy_qty"])
        close_threshold = max(SMART_CLOSE_QTY_EPS, total_buy_qty * SMART_CLOSE_REMAINING_RATIO)
        is_closed = remaining <= close_threshold
        if is_closed:
            remaining = Decimal("0")
        avg = self._decimal(pos["avg_entry_price_quote"])
        realized = self._decimal(pos["realized_pnl_quote"]) + allocated_quote - avg * sold_qty
        total_buy_quote = self._decimal(pos["total_buy_quote"])
        pnl_pct = realized / total_buy_quote * Decimal("100") if is_closed and total_buy_quote > 0 else pos["realized_pnl_pct"]
        updated = await conn.fetchrow(
            f"""
            UPDATE {SMART_POSITION_TABLE}
            SET sell_count=sell_count+1,total_sell_quote=total_sell_quote+$1,
                total_sell_qty=total_sell_qty+$2,qty_token=$3,
                realized_pnl_quote=$4,realized_pnl_pct=$5,
                status=CASE WHEN $6 THEN 'closed' ELSE status END,
                close_ts=CASE WHEN $6 THEN $7 ELSE close_ts END,
                last_event_id=$8,updated_at=NOW()
            WHERE id=$9 RETURNING *
            """,
            allocated_quote,
            sold_qty,
            remaining,
            realized,
            pnl_pct,
            is_closed,
            event_row["ts"],
            event_row["id"],
            pos["id"],
        )
        await self.append_position_event(
            conn, event_row, int(updated["id"]), int(updated["round"]), "close" if is_closed else "reduce"
        )

    async def send_entry_alert(self, alert: Dict[str, Any]) -> None:
        if (
            self.session is None
            or not SMART_SEND_TELEGRAM
            or not TELEGRAM_BOT_TOKEN
            or not SMART_TELEGRAM_CHAT_ID
        ):
            return
        quote_amount = self._decimal(alert["quote_amount"])
        quote_label = "SOL" if alert["quote_mint"] == SOL_MINT else str(alert["quote_mint"])[:8]
        mc = alert.get("market_cap_usd")
        mc_text = f"${float(mc):,.0f}" if mc is not None else "N/A"
        message = (
            "<b>聪明钱包首次买入</b>\n\n"
            f"<b>钱包:</b> <code>{alert['wallet']}</code>\n"
            f"<b>Mint:</b> <code>{alert['mint']}</code>\n"
            f"<b>轮次:</b> {alert['round']}\n"
            f"<b>买入:</b> {quote_amount:.4f} {quote_label}\n"
            f"<b>池子:</b> {alert.get('pool') or 'N/A'}\n"
            f"<b>MC:</b> {mc_text}\n\n"
            f"<a href=\"https://pump.fun/{alert['mint']}\">Pump.fun</a> | "
            f"<a href=\"https://solscan.io/token/{alert['mint']}\">Solscan</a>"
        )
        ok = await send_html(
            self.session, SMART_TELEGRAM_CHAT_ID, message,
            thread_id=SMART_TELEGRAM_THREAD_ID,
        )
        if ok:
            self.stats["alerts"] += 1
            logger.info(
                "sent smart entry alert: wallet=%s mint=%s round=%s",
                str(alert["wallet"])[:8], str(alert["mint"])[:8], alert["round"],
            )
        else:
            logger.error("smart entry alert send failed: mint=%s", str(alert["mint"])[:8])

    async def backfill_position_projection(self, conn: asyncpg.Connection) -> None:
        rows = await conn.fetch(
            f"""
            SELECT t.* FROM {SMART_TRADES_TABLE} t
            LEFT JOIN {SMART_POSITION_EVENT_TABLE} e ON e.event_id=t.id
            WHERE e.id IS NULL
            ORDER BY t.ts,t.id
            """
        )
        for row in rows:
            await self.apply_position_event(conn, row)
        if rows:
            logger.info("backfilled smart position events: %d", len(rows))

    async def aggregate_recent_mints(self) -> None:
        if self.pool is None:
            return
        cutoff = int((time.time() - SMART_WINDOW_SECONDS) * 1000)
        rows = await self.pool.fetch(
            f"""
            SELECT
                mint,
                MIN(ts) AS first_ts,
                MAX(ts) AS last_ts,
                COUNT(DISTINCT trader) FILTER (WHERE side = 'buy') AS buy_wallets,
                ARRAY_AGG(DISTINCT trader) FILTER (WHERE side = 'buy') AS wallets,
                COUNT(*) FILTER (WHERE side = 'buy') AS buy_count,
                COALESCE(SUM(sol_amount) FILTER (WHERE side = 'buy'), 0) AS buy_sol,
                COUNT(*) FILTER (WHERE side = 'sell') AS sell_count,
                COALESCE(SUM(sol_amount) FILTER (WHERE side = 'sell'), 0) AS sell_sol,
                (
                    ARRAY_AGG(market_cap_usd ORDER BY ts DESC)
                    FILTER (WHERE market_cap_usd IS NOT NULL)
                )[1] AS last_market_cap_usd
            FROM {SMART_TRADES_TABLE}
            WHERE ts >= $1
            GROUP BY mint;
            """,
            cutoff,
        )

        await self.pool.execute(
            f"""
            UPDATE {SMART_MINTS_TABLE}
            SET buy_wallets=0,buy_count=0,buy_sol=0,sell_count=0,sell_sol=0,
                net_sol=0,score=0,qualified=FALSE,updated_at=NOW()
            WHERE last_ts < $1
              AND (buy_wallets<>0 OR buy_count<>0 OR buy_sol<>0 OR sell_count<>0
                   OR sell_sol<>0 OR net_sol<>0 OR score<>0 OR qualified=TRUE)
            """,
            cutoff,
        )
        if not rows:
            self.last_aggregate = time.time()
            return

        upserts: List[Tuple[Any, ...]] = []
        alert_candidates: List[Tuple[Any, ...]] = []
        for row in rows:
            buy_wallets = int(row["buy_wallets"] or 0)
            buy_count = int(row["buy_count"] or 0)
            buy_sol = float(row["buy_sol"] or 0)
            sell_count = int(row["sell_count"] or 0)
            sell_sol = float(row["sell_sol"] or 0)
            net_sol = buy_sol - sell_sol
            score = score_signal(buy_wallets, buy_sol, sell_sol, buy_count)
            qualified = buy_wallets >= SMART_MIN_WALLETS and buy_sol >= SMART_MIN_TOTAL_SOL
            upserts.append(
                (
                    row["mint"],
                    int(row["first_ts"]),
                    int(row["last_ts"]),
                    buy_wallets,
                    buy_count,
                    buy_sol,
                    sell_count,
                    sell_sol,
                    net_sol,
                    row["last_market_cap_usd"],
                    score,
                    qualified,
                )
            )
            if qualified:
                alert_candidates.append((
                    row["mint"], score, buy_wallets, buy_sol, sell_sol,
                    row["last_market_cap_usd"], int(row["last_ts"]), list(row["wallets"] or []),
                ))

        sql = f"""
        INSERT INTO {SMART_MINTS_TABLE} (
            mint, first_ts, last_ts, buy_wallets, buy_count, buy_sol,
            sell_count, sell_sol, net_sol, last_market_cap_usd, score, qualified
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
        ON CONFLICT (mint) DO UPDATE SET
            first_ts = LEAST({SMART_MINTS_TABLE}.first_ts, EXCLUDED.first_ts),
            last_ts = EXCLUDED.last_ts,
            buy_wallets = EXCLUDED.buy_wallets,
            buy_count = EXCLUDED.buy_count,
            buy_sol = EXCLUDED.buy_sol,
            sell_count = EXCLUDED.sell_count,
            sell_sol = EXCLUDED.sell_sol,
            net_sol = EXCLUDED.net_sol,
            last_market_cap_usd = EXCLUDED.last_market_cap_usd,
            score = EXCLUDED.score,
            qualified = EXCLUDED.qualified,
            updated_at = NOW();
        """
        async with self.pool.acquire() as conn:
            await conn.executemany(sql, upserts)
        self.stats["aggregated"] += len(upserts)
        self.last_aggregate = time.time()

        if SMART_SEND_TELEGRAM:
            for candidate in alert_candidates:
                await self.maybe_send_alert(*candidate)

    async def maybe_send_alert(
        self, mint: str, score: float, buy_wallets: int, buy_sol: float,
        sell_sol: float, last_market_cap_usd: Any, last_ts: int, wallets: List[str],
    ) -> None:
        if (
            self.pool is None
            or self.session is None
            or not TELEGRAM_BOT_TOKEN
            or not SMART_TELEGRAM_CHAT_ID
        ):
            return

        row = await self.pool.fetchrow(
            f"""
            INSERT INTO {SMART_ALERTS_TABLE}
              (mint,score,buy_wallets,buy_sol,sell_sol,net_sol,wallets,last_ts,
               telegram_thread_id,message_sent,send_error,created_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,FALSE,NULL,NOW())
            ON CONFLICT (mint) DO UPDATE SET
                score = EXCLUDED.score,
                buy_wallets = EXCLUDED.buy_wallets,
                buy_sol = EXCLUDED.buy_sol,
                sell_sol = EXCLUDED.sell_sol,
                net_sol = EXCLUDED.net_sol,
                wallets = EXCLUDED.wallets,
                last_ts = EXCLUDED.last_ts,
                telegram_thread_id = EXCLUDED.telegram_thread_id,
                message_sent = FALSE,
                send_error = NULL,
                created_at = NOW()
            WHERE {SMART_ALERTS_TABLE}.created_at <= NOW() - ($10::text || ' seconds')::interval
            RETURNING id;
            """,
            mint,
            score,
            buy_wallets,
            buy_sol,
            sell_sol,
            buy_sol - sell_sol,
            wallets,
            last_ts,
            SMART_TELEGRAM_THREAD_ID,
            SMART_ALERT_COOLDOWN_SECONDS,
        )
        if row is None:
            return

        wallet_lines = "\n".join(f"  → <code>{wallet}</code>" for wallet in sorted(wallets))
        mc_text = f"${float(last_market_cap_usd):,.0f}" if last_market_cap_usd is not None else "N/A"
        message = (
            "<b>Smart Money Signal</b>\n\n"
            f"<b>Mint:</b> <code>{mint}</code>\n"
            f"<b>Wallets:</b> {buy_wallets}\n"
            f"<b>Buy SOL:</b> {buy_sol:.3f}\n"
            f"<b>Sell SOL:</b> {sell_sol:.3f}\n"
            f"<b>Net SOL:</b> {buy_sol - sell_sol:+.3f}\n"
            f"<b>MC:</b> {mc_text}\n"
            f"<b>Score:</b> {score:.2f}\n\n"
            f"<b>钱包:</b>\n{wallet_lines}\n\n"
            f"<a href=\"https://pump.fun/{mint}\">Pump.fun</a> | "
            f"<a href=\"https://solscan.io/token/{mint}\">Solscan</a>"
        )
        ok = await send_html(
            self.session, SMART_TELEGRAM_CHAT_ID, message,
            thread_id=SMART_TELEGRAM_THREAD_ID,
        )
        await self.pool.execute(
            f"""UPDATE {SMART_ALERTS_TABLE}
            SET message_sent=$1,send_error=$2,last_sent_at=CASE WHEN $1 THEN NOW() ELSE last_sent_at END
            WHERE id=$3""",
            ok,
            None if ok else "send_html_returned_false",
            row["id"],
        )
        if ok:
            self.stats["alerts"] += 1
            logger.info("sent smart alert: %s score=%.2f wallets=%d", mint[:8], score, buy_wallets)

    async def periodic_tasks(self) -> None:
        now = time.time()
        await self.reload_traders()

        if (
            len(self.pending_trades) >= SMART_FLUSH_BATCH_SIZE
            or now - self.last_flush >= SMART_FLUSH_INTERVAL
        ):
            await self.flush_pending()

        if now - self.last_aggregate >= max(5, SMART_FLUSH_INTERVAL * 2):
            await self.aggregate_recent_mints()

        if now - self.last_stats_log >= 300:
            logger.info(
                "smart traders=%d | pending=%d | matched=%d | inserted=%d | aggregated=%d",
                len(self.smart_traders),
                len(self.pending_trades),
                self.stats["matched"],
                self.stats["inserted"],
                self.stats["aggregated"],
            )
            self.last_stats_log = now

    async def run(self) -> None:
        await self.setup()
        logger.info(
            "smart config wallets=%d window=%ds min_buy=%.3f min_wallets=%d min_total=%.3f "
            "telegram=%s thread=%s cooldown=%ds",
            len(self.smart_traders), SMART_WINDOW_SECONDS, SMART_MIN_BUY_SOL,
            SMART_MIN_WALLETS, SMART_MIN_TOTAL_SOL, SMART_SEND_TELEGRAM,
            SMART_TELEGRAM_THREAD_ID, SMART_ALERT_COOLDOWN_SECONDS,
        )

        if sys.platform != "win32":
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.add_signal_handler(
                    sig,
                    lambda s=sig: asyncio.create_task(self.handle_shutdown(s)),
                )

        try:
            while not self._shutting_down:
                try:
                    if self.sub is None:
                        break
                    try:
                        msg = await asyncio.wait_for(
                            zmq_helper.recv_payload(self.sub), timeout=RECV_TIMEOUT_SECONDS
                        )
                    except asyncio.TimeoutError:
                        await self.periodic_tasks()
                        continue

                    if self._smart_trader_needles and not zmq_helper.raw_contains_any(msg, self._smart_trader_needles):
                        await self.periodic_tasks()
                        continue
                    event = orjson.loads(msg)
                    if isinstance(event, dict):
                        await self.handle_event(event)
                    await self.periodic_tasks()

                except asyncio.CancelledError:
                    break
                except orjson.JSONDecodeError:
                    continue
                except Exception as exc:
                    self.stats["errors"] += 1
                    logger.error("smart money loop error: %s", exc)
                    await asyncio.sleep(0.2)
        finally:
            await self.cleanup()


async def main() -> None:
    collector = SmartMoneyCollector()
    await collector.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("smart money collector stopped")

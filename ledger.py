#!/usr/bin/env python3
"""Pure round-based position ledger service.

Subscribes to ZMQ market trades for tracked wallets, updates PostgreSQL
`lh_positions` and `lh_first` via `core.position_engine`, and broadcasts
standardized `pos:*` lifecycle events on `POS_EVENT_ZMQ_ENDPOINT` so
downstream strategy/notification plugins can restart independently without
ever interrupting position accounting.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
from pathlib import Path
import signal
import sys
import time
from typing import Any, Dict, Optional

import aiohttp
import asyncpg
import orjson
import zmq
import zmq.asyncio

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common import zmq_sub as zmq_helper  # noqa: E402
from common.config import (  # noqa: E402
    PG_DSN,
    POS_EVENT_ZMQ_ENDPOINT,
    POSITION_TRADERS,
    ZMQ_ENDPOINT,
    ZMQ_RCVHWM,
)
from common.kline_client import HybridKlineClient  # noqa: E402
from common.pumpapi import (  # noqa: E402
    event_action,
    event_pool,
    event_pool_id,
    event_signature,
    event_timestamp_ms,
    event_token_amount,
    initial_buy_event,
    market_cap_usd,
    pick_tracked_trader as pick_event_trader,
    pool_risk_flags,
    price_usd,
    quote_amount,
    quote_amount_sol_equiv,
    quote_mint,
    wallet_trade_events,
)
from common.utils import fmt_hold_time, fmt_usd_mc, to_float as to_numeric  # noqa: E402
from core.events import PositionLifecycleEvent, encode_pos_event  # noqa: E402
from core.position_engine import (  # noqa: E402
    PositionState,
    apply_buy,
    apply_sell,
    event_reports_zero_balance,
    is_effectively_closed as _engine_is_effectively_closed,
)
from migrations.runner import apply_migrations  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("services.ledger")

POS_TABLE = os.getenv("POS_TABLE", "lh_positions")
FIRST_TABLE = os.getenv("FIRST_TABLE", "lh_first")
KLINE_ROUTE_TABLE = os.getenv("KLINE_ROUTE_TABLE", "lh_kline_mint_routes")
POS_RETENTION_DAYS = int(os.getenv("POS_RETENTION_DAYS", "90"))
POSITION_TIME_CLOSE_ENABLED = os.getenv("POSITION_TIME_CLOSE_ENABLED", "true").lower() in ("1", "true", "yes", "on")
POSITION_MAX_HOLD_HOURS = float(os.getenv("POSITION_MAX_HOLD_HOURS", "48"))
POSITION_TIME_CLOSE_INTERVAL_SECONDS = int(os.getenv("POSITION_TIME_CLOSE_INTERVAL_SECONDS", "3600"))
POSITION_CLOSE_REMAINING_RATIO = min(
    max(float(os.getenv("POSITION_CLOSE_REMAINING_RATIO", "0.02")), 0.0),
    1.0,
)
SOL_PRICE_FALLBACK = float(os.getenv("SOL_PRICE_FALLBACK_USD", "150.0"))


def pick_tracked_trader(event: Dict[str, Any], wallets: set[str]) -> Optional[str]:
    return pick_event_trader(event, wallets) or None


def is_effectively_closed(position_qty: float, remaining_qty: float) -> bool:
    return _engine_is_effectively_closed(
        position_qty,
        remaining_qty,
        close_remaining_ratio=POSITION_CLOSE_REMAINING_RATIO,
    )


class PositionTracker:
    """Core round-based position accounting daemon (zero TG/strategy coupling)."""

    def __init__(self) -> None:
        self.pool: Optional[asyncpg.Pool] = None
        self.session: Optional[aiohttp.ClientSession] = None
        self.ctx: Optional[zmq.asyncio.Context] = None
        self.sub: Optional[zmq.asyncio.Socket] = None
        self.pub: Optional[zmq.asyncio.Socket] = None
        self.kline_client = HybridKlineClient(hot_timeout_sec=0.25)

        self._position_traders_set: set[str] = set(POSITION_TRADERS)
        self._trader_needles: tuple[bytes, ...] = tuple(
            w[:8].encode() for w in self._position_traders_set if w
        )
        self.sol_price_usd: float = SOL_PRICE_FALLBACK
        self._shutting_down = False
        self._shutdown_event = asyncio.Event()

        self.stats: dict[str, int] = {
            "buys": 0,
            "sells": 0,
            "duplicates": 0,
            "unattributed": 0,
            "create_skipped": 0,
            "events_published": 0,
            "errors": 0,
        }

    async def setup(self) -> None:
        self.pool = await asyncpg.create_pool(dsn=PG_DSN, min_size=1, max_size=5)
        if self.pool is None:
            raise RuntimeError("Failed to initialize PostgreSQL pool")
        await apply_migrations(self.pool, only_prefixes=("001", "002"))

        self.session = aiohttp.ClientSession()
        self.ctx = zmq.asyncio.Context()

        topics = zmq_helper.wallet_topics(
            self._position_traders_set,
            ("buy", "sell", "create", "unattributed_trade"),
        )
        self.sub = zmq_helper.make_sub_socket(self.ctx, ZMQ_ENDPOINT, ZMQ_RCVHWM, topics)

        self.pub = self.ctx.socket(zmq.PUB)
        self.pub.setsockopt(zmq.SNDHWM, 10000)
        self.pub.setsockopt(zmq.LINGER, 0)
        if POS_EVENT_ZMQ_ENDPOINT:
            self.pub.bind(POS_EVENT_ZMQ_ENDPOINT)
            logger.info("Ledger pos-event ZMQ PUB bound at %s", POS_EVENT_ZMQ_ENDPOINT)

        await self._refresh_sol_price()
        logger.info("Ledger subscribed ZMQ %s (wallets=%d)", ZMQ_ENDPOINT, len(self._position_traders_set))

    async def cleanup(self) -> None:
        if self.sub is not None:
            zmq_helper.close_socket(self.sub)
            self.sub = None
        if self.pub is not None:
            zmq_helper.close_socket(self.pub)
            self.pub = None
        await self.kline_client.close()
        if self.session is not None and not self.session.closed:
            await self.session.close()
            self.session = None
        if self.pool is not None:
            await self.pool.close()
            self.pool = None
        if self.ctx is not None:
            try:
                self.ctx.term()
            except Exception:
                pass
            self.ctx = None

    async def handle_shutdown(self, sig: signal.Signals) -> None:
        logger.info("Ledger received %s, shutting down...", sig.name)
        self._shutting_down = True
        self._shutdown_event.set()

    async def _refresh_sol_price(self) -> None:
        # Prefer hot service real-time SOL/USD, fallback to CoinGecko if needed
        try:
            if self.session and self.kline_client.hot_url:
                async with self.session.get(
                    f"{self.kline_client.hot_url}/hot/health",
                    headers=self.kline_client._headers(),
                    timeout=aiohttp.ClientTimeout(total=1.0),
                ) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        rate = float(data.get("sol_usd") or 0.0)
                        if rate > 1.0:
                            self.sol_price_usd = rate
                            return
        except Exception:
            pass

    async def maintenance_loop(self) -> None:
        last_cleanup = 0.0
        last_stale_check = 0.0
        while not self._shutting_down:
            now = time.monotonic()
            await self._refresh_sol_price()
            if now - last_cleanup >= 3600:
                await self._cleanup_expired_positions()
                last_cleanup = now
            if POSITION_TIME_CLOSE_ENABLED and (now - last_stale_check >= POSITION_TIME_CLOSE_INTERVAL_SECONDS):
                await self._close_stale_positions()
                last_stale_check = now
            try:
                await asyncio.wait_for(self._shutdown_event.wait(), timeout=60.0)
                break
            except asyncio.TimeoutError:
                pass

    async def _cleanup_expired_positions(self) -> None:
        if not self.pool or POS_RETENTION_DAYS <= 0:
            return
        cutoff_ms = int(time.time() * 1000) - POS_RETENTION_DAYS * 86400 * 1000
        try:
            async with self.pool.acquire() as conn:
                await conn.execute(
                    f"DELETE FROM {POS_TABLE} WHERE status = 'closed' AND close_ts < $1",
                    cutoff_ms,
                )
        except Exception as exc:
            logger.warning("Cleanup expired positions failed: %s", exc)

    async def _close_stale_positions(self) -> None:
        if not self.pool:
            return
        now_ms = int(time.time() * 1000)
        cutoff_ms = now_ms - int(POSITION_MAX_HOLD_HOURS * 3600 * 1000)
        note = f"auto closed after {POSITION_MAX_HOLD_HOURS:g}h without realtime sell close"
        try:
            async with self.pool.acquire() as conn:
                rows = await conn.fetch(
                    f"""
                    UPDATE {POS_TABLE}
                    SET status = 'closed',
                        close_ts = $1,
                        close_reason = 'time_expired',
                        close_note = $2,
                        updated_at = CURRENT_TIMESTAMP
                    WHERE status = 'open'
                      AND open_ts IS NOT NULL
                      AND open_ts < $3
                    RETURNING id, trader, mint, round
                    """,
                    now_ms,
                    note,
                    cutoff_ms,
                )
            if rows:
                logger.info("Auto-closed %d time-expired open positions", len(rows))
        except Exception as exc:
            logger.warning("Auto-close stale positions failed: %s", exc)

    async def _publish_lifecycle_event(self, ev: PositionLifecycleEvent) -> None:
        if self.pub is None:
            return
        try:
            await self.pub.send_multipart(encode_pos_event(ev))
            self.stats["events_published"] += 1
        except Exception as exc:
            logger.warning("Failed to publish pos lifecycle event: %s", exc)

    async def fetch_create_raw(self, conn: asyncpg.Connection, mint: str) -> Optional[Any]:
        try:
            row = await conn.fetchrow(
                "SELECT raw FROM pump_creates WHERE mint=$1 ORDER BY inserted_at ASC LIMIT 1;",
                mint,
            )
            if row and row["raw"]:
                return row["raw"]
            row_arch = await conn.fetchrow(
                "SELECT raw FROM pump_creates_archive WHERE mint=$1 ORDER BY inserted_at ASC LIMIT 1;",
                mint,
            )
            if row_arch and row_arch["raw"]:
                return row_arch["raw"]
        except Exception as exc:
            logger.debug("fetch_create_raw failed: %s", exc)
        return None

    async def upsert_first(
        self,
        conn: asyncpg.Connection,
        *,
        mint: str,
        trader: str,
        pool_id: Optional[str],
        pool_name: Optional[str],
        buy_ts: Optional[int],
        create_raw: Any = None,
    ) -> tuple[bool, Optional[str]]:
        """Insert or update lh_first; returns (inserted_first_time, create_uri)."""
        row = await conn.fetchrow(
            f"SELECT pool_latest, pool_id_latest FROM {FIRST_TABLE} WHERE mint=$1;",
            mint,
        )
        if not row:
            raw_str = json.dumps(create_raw) if isinstance(create_raw, dict) else create_raw
            await conn.execute(
                f"""
                INSERT INTO {FIRST_TABLE}
                    (mint, trader, pool_initial, pool_latest,
                     pool_id_initial, pool_id_latest, buy_ts, create_raw)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                ON CONFLICT (mint) DO NOTHING;
                """,
                mint, trader, pool_name, pool_name, pool_id, pool_id, buy_ts, raw_str,
            )
            parsed = {}
            if isinstance(create_raw, dict):
                parsed = create_raw
            elif isinstance(create_raw, str):
                try:
                    parsed = json.loads(create_raw)
                except Exception:
                    parsed = {}
            uri = parsed.get("uri") or parsed.get("metadataUri")
            return True, uri if isinstance(uri, str) else None

        if (pool_name and pool_name != row["pool_latest"]) or (pool_id and pool_id != row["pool_id_latest"]):
            await conn.execute(
                f"""
                UPDATE {FIRST_TABLE}
                SET pool_latest = COALESCE($2, pool_latest),
                    pool_id_latest = COALESCE($3, pool_id_latest),
                    updated_at = CURRENT_TIMESTAMP
                WHERE mint = $1;
                """,
                mint, pool_name, pool_id,
            )
        return False, None

    async def handle_buy(self, event: Dict[str, Any], trader: str) -> None:
        if not self.pool:
            return
        mint = event.get("mint")
        if not mint:
            return

        sol_amount = quote_amount_sol_equiv(event, self.sol_price_usd)
        token_amount = to_numeric(event_token_amount(event))
        ts = event_timestamp_ms(event) or int(time.time() * 1000)
        pool_name = event_pool(event)
        pool_id = event_pool_id(event)

        if any(value is None or not math.isfinite(value) or value <= 0 for value in (sol_amount, token_amount)):
            return

        buy_price_usd = price_usd(event, self.sol_price_usd)
        mc_usd = market_cap_usd(event, self.sol_price_usd)

        pre_buy_compact = None
        try:
            snap = await self.kline_client.fetch_pre_buy_snapshot(
                mint,
                ts=int(ts // 1000),
                lookbacks=(30, 60, 180, 300),
                currency="usd",
                ref_price=float(buy_price_usd) if buy_price_usd else None,
            )
            if snap and isinstance(snap.get("windows"), dict):
                pre_buy_compact = {
                    f"-{lb_k}s": {
                        "price_usd": wv.get("price"),
                        "mc_usd": wv.get("market_cap"),
                        "chg_pct": wv.get("change_pct"),
                        "tx": wv.get("window_tx_count"),
                        "stale_sec": wv.get("stale_sec"),
                    }
                    for lb_k, wv in snap["windows"].items()
                    if isinstance(wv, dict)
                } or None
        except Exception:
            pre_buy_compact = None

        sig = event_signature(event)
        buy_payload = {
            "ts": ts,
            "sol": float(sol_amount),
            "price_usd": float(buy_price_usd) if buy_price_usd else None,
            "qty": float(token_amount),
            "mc_usd": float(mc_usd) if mc_usd else None,
            "quote_mint": quote_mint(event),
            "quote_amount": quote_amount(event),
            "pool": pool_name,
            "pool_id": pool_id,
            "pool_created_by": event.get("poolCreatedBy"),
            "risk_flags": pool_risk_flags(event),
            "signature": sig,
            "source_action": event.get("sourceAction", "buy"),
        }
        if pre_buy_compact is not None:
            buy_payload["pre_buy"] = pre_buy_compact
        buy_detail = json.dumps(buy_payload)

        async with self.pool.acquire() as conn:
            if sig and await conn.fetchval(
                f"SELECT EXISTS(SELECT 1 FROM {POS_TABLE} WHERE trader=$1 AND mint=$2 AND buys @> $3::jsonb)",
                trader,
                mint,
                json.dumps([{"signature": sig, **({} if event.get("sourceAction") == "create" else {"source_action": "create"})}]),
            ):
                self.stats["duplicates"] += 1
                return

            pos_row = await conn.fetchrow(
                f"SELECT * FROM {POS_TABLE} WHERE trader=$1 AND mint=$2 AND status='open'",
                trader,
                mint,
            )
            last_round = 0
            cur_state: Optional[PositionState] = None
            if pos_row is None:
                last_round = int(
                    await conn.fetchval(
                        f"SELECT COALESCE(MAX(round), 0) FROM {POS_TABLE} WHERE trader=$1 AND mint=$2",
                        trader,
                        mint,
                    )
                    or 0
                )
            else:
                cur_state = PositionState.from_mapping(pos_row)

            mutation = apply_buy(
                cur_state,
                trader=trader,
                mint=mint,
                last_round=last_round,
                token_amount=float(token_amount),
                sol_amount=float(sol_amount),
                price_usd=float(buy_price_usd) if buy_price_usd else None,
                mc_usd=float(mc_usd) if mc_usd else None,
                pool=pool_name,
                ts=ts,
            )
            st = mutation.state

            if mutation.action == "open":
                saved = await conn.fetchrow(
                    f"""
                    INSERT INTO {POS_TABLE}
                        (trader, mint, round, status, qty_token, total_buy_sol,
                         avg_entry_price, open_ts, buy_count, buys,
                         market_cap_usd, buy_pool)
                    VALUES ($1, $2, $3, 'open', $4, $5, $6, $7, 1,
                            ('[]'::jsonb || $8::jsonb), $9, $10)
                    RETURNING id
                    """,
                    trader, mint, st.round, st.qty_token, st.total_buy_sol,
                    st.avg_entry_price, st.open_ts, buy_detail, st.market_cap_usd, st.buy_pool,
                )
                pos_id = int(saved["id"]) if saved else None
                create_raw = await self.fetch_create_raw(conn, mint)
                is_first_global, create_uri = await self.upsert_first(
                    conn, mint=mint, trader=trader, pool_id=pool_id, pool_name=pool_name,
                    buy_ts=ts, create_raw=create_raw,
                )
                logger.info("📥 OPEN %s round=%d %.3f SOL MC=%s", mint[:8], st.round, sol_amount, fmt_usd_mc(mc_usd))
            else:
                pos_id = cur_state.id if cur_state else None
                await conn.execute(
                    f"""
                    UPDATE {POS_TABLE} SET
                        qty_token       = $1,
                        total_buy_sol   = $2,
                        avg_entry_price = $3,
                        buy_count       = $4,
                        buys            = buys || $5::jsonb,
                        market_cap_usd  = COALESCE($6, market_cap_usd),
                        updated_at      = CURRENT_TIMESTAMP
                    WHERE id = $7
                    """,
                    st.qty_token, st.total_buy_sol, st.avg_entry_price,
                    st.buy_count, buy_detail, st.market_cap_usd, pos_id,
                )
                is_first_global, create_uri = await self.upsert_first(
                    conn, mint=mint, trader=trader, pool_id=pool_id, pool_name=pool_name, buy_ts=ts,
                )
                logger.info(
                    "📥 ADD %s round=%d +%.3f SOL (total %.3f SOL, #%d)",
                    mint[:8], st.round, sol_amount, st.total_buy_sol, st.buy_count,
                )

        self.stats["buys"] += 1
        await self._publish_lifecycle_event(
            PositionLifecycleEvent(
                action=mutation.action,
                position_id=pos_id,
                trader=trader,
                mint=mint,
                round=st.round,
                ts=ts,
                sol_amount=float(sol_amount),
                token_amount=float(token_amount),
                price_usd=float(buy_price_usd) if buy_price_usd else None,
                mc_usd=float(mc_usd) if mc_usd else None,
                pool=pool_name,
                pool_id=pool_id,
                signature=sig,
                qty_token=st.qty_token,
                total_buy_sol=st.total_buy_sol,
                total_sell_sol=st.total_sell_sol,
                avg_entry_price=st.avg_entry_price,
                buy_count=st.buy_count,
                sell_count=st.sell_count,
                open_ts=st.open_ts,
                close_ts=st.close_ts,
                realized_pnl_sol=st.realized_pnl_sol,
                realized_pnl_pct=st.realized_pnl_pct,
                hold_sec=None,
                is_first_global_mint_buy=is_first_global,
                create_uri=create_uri,
                pre_buy=pre_buy_compact,
                raw_event=event,
            )
        )

    async def handle_sell(self, event: Dict[str, Any], trader: str) -> None:
        if not self.pool:
            return
        mint = event.get("mint")
        if not mint:
            return

        sol_amount = quote_amount_sol_equiv(event, self.sol_price_usd)
        token_amount = to_numeric(event_token_amount(event))
        ts = event_timestamp_ms(event) or int(time.time() * 1000)

        if any(value is None or not math.isfinite(value) or value <= 0 for value in (sol_amount, token_amount)):
            return

        sell_price_usd = price_usd(event, self.sol_price_usd)
        mc_usd = market_cap_usd(event, self.sol_price_usd)
        pool_name = event_pool(event)
        pool_id = event_pool_id(event)
        sig = event_signature(event)

        sell_detail = json.dumps({
            "ts": ts,
            "sol": float(sol_amount),
            "price_usd": float(sell_price_usd) if sell_price_usd else None,
            "qty": float(token_amount),
            "mc_usd": float(mc_usd) if mc_usd else None,
            "quote_mint": quote_mint(event),
            "quote_amount": quote_amount(event),
            "signature": sig,
        })

        async with self.pool.acquire() as conn:
            pos_row = await conn.fetchrow(
                f"SELECT * FROM {POS_TABLE} WHERE trader=$1 AND mint=$2 AND status='open'",
                trader,
                mint,
            )
            if pos_row is None:
                return

            cur_state = PositionState.from_mapping(pos_row)
            mutation = apply_sell(
                cur_state,
                token_amount=float(token_amount),
                sol_amount=float(sol_amount),
                mc_usd=float(mc_usd) if mc_usd else None,
                ts=ts,
                force_zero_balance=event_reports_zero_balance(event, trader, mint),
                close_remaining_ratio=POSITION_CLOSE_REMAINING_RATIO,
            )
            st = mutation.state

            if mutation.action == "close":
                await conn.execute(
                    f"""
                    UPDATE {POS_TABLE} SET
                        qty_token = 0, total_sell_sol = $1,
                        realized_pnl_sol = $2, realized_pnl_pct = $3,
                        sell_count = $4, sells = sells || $5::jsonb,
                        status = 'closed', close_ts = $6,
                        market_cap_usd = COALESCE($7, market_cap_usd),
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = $8
                    """,
                    st.total_sell_sol, st.realized_pnl_sol, st.realized_pnl_pct,
                    st.sell_count, sell_detail, st.close_ts, mc_usd, cur_state.id,
                )
                logger.info(
                    "📤 CLOSE %s round=%d PnL=%+.4f SOL (%+.1f%%) %s",
                    mint[:8], st.round, st.realized_pnl_sol, st.realized_pnl_pct or 0.0,
                    fmt_hold_time(mutation.hold_sec),
                )
            else:
                await conn.execute(
                    f"""
                    UPDATE {POS_TABLE} SET
                        qty_token = $1, total_sell_sol = $2,
                        realized_pnl_sol = $3,
                        sell_count = $4, sells = sells || $5::jsonb,
                        market_cap_usd = COALESCE($6, market_cap_usd),
                        updated_at = CURRENT_TIMESTAMP
                    WHERE id = $7
                    """,
                    st.qty_token, st.total_sell_sol, st.realized_pnl_sol,
                    st.sell_count, sell_detail, mc_usd, cur_state.id,
                )
                logger.info(
                    "📤 PARTIAL %s round=%d -%.3f SOL rem=%.0f",
                    mint[:8], st.round, sol_amount, st.qty_token,
                )

            if pool_name or pool_id:
                await self.upsert_first(
                    conn, mint=mint, trader=trader, pool_id=pool_id, pool_name=pool_name, buy_ts=ts,
                )

        self.stats["sells"] += 1
        await self._publish_lifecycle_event(
            PositionLifecycleEvent(
                action=mutation.action,
                position_id=cur_state.id,
                trader=trader,
                mint=mint,
                round=st.round,
                ts=ts,
                sol_amount=float(sol_amount),
                token_amount=float(token_amount),
                price_usd=float(sell_price_usd) if sell_price_usd else None,
                mc_usd=float(mc_usd) if mc_usd else None,
                pool=pool_name,
                pool_id=pool_id,
                signature=sig,
                qty_token=st.qty_token,
                total_buy_sol=st.total_buy_sol,
                total_sell_sol=st.total_sell_sol,
                avg_entry_price=st.avg_entry_price,
                buy_count=st.buy_count,
                sell_count=st.sell_count,
                open_ts=st.open_ts,
                close_ts=st.close_ts,
                realized_pnl_sol=st.realized_pnl_sol,
                realized_pnl_pct=st.realized_pnl_pct,
                hold_sec=mutation.hold_sec,
                raw_event=event,
            )
        )

    async def handle_event(self, event: dict[str, Any]) -> None:
        for normalized in wallet_trade_events(event):
            tx_type = event_action(normalized)
            trader = pick_tracked_trader(normalized, self._position_traders_set)
            if not trader or trader not in self._position_traders_set:
                continue
            if tx_type == "unattributed_trade":
                self.stats["unattributed"] += 1
                logger.warning(
                    "Unattributed trade wallet=%s mint=%s signature=%s reason=%s",
                    trader[:8], normalized.get("mint"), normalized.get("signature"),
                    normalized.get("attributionReason"),
                )
                continue
            if tx_type == "create":
                buy = initial_buy_event(normalized)
                if buy is None:
                    self.stats["create_skipped"] += 1
                    continue
                normalized, tx_type = buy, "buy"
            if tx_type == "buy":
                await self.handle_buy(normalized, trader)
            elif tx_type == "sell":
                await self.handle_sell(normalized, trader)

    async def run(self) -> None:
        await self.setup()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda s=sig: asyncio.create_task(self.handle_shutdown(s)))

        maint_task = asyncio.create_task(self.maintenance_loop())
        try:
            while not self._shutting_down:
                try:
                    if self.sub is None:
                        break
                    msg = await zmq_helper.recv_payload(self.sub)
                    if self._trader_needles and not zmq_helper.raw_contains_any(msg, self._trader_needles):
                        continue
                    event = orjson.loads(msg)
                    if isinstance(event, dict):
                        await self.handle_event(event)
                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    self.stats["errors"] += 1
                    logger.error("Ledger event loop error: %s", exc, exc_info=True)
                    await asyncio.sleep(0.2)
        finally:
            maint_task.cancel()
            await asyncio.gather(maint_task, return_exceptions=True)
            await self.cleanup()


async def main() -> None:
    tracker = PositionTracker()
    await tracker.run()


if __name__ == "__main__":
    asyncio.run(main())

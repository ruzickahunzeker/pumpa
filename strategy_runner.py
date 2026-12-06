#!/usr/bin/env python3
"""Downstream position signal & Telegram notification service.

Subscribes to `POS_EVENT_ZMQ_ENDPOINT` (`pos:*` lifecycle events emitted by
`services.ledger`), completely decoupling signal detection, metadata URI
scraping, and Telegram notifications from core position accounting.
Uses `HybridKlineClient` exclusively (zero legacy PG kline dependencies).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path
import signal
import sys
import time
from typing import Optional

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
    POS_CHAT_ID,
    POS_EVENT_ZMQ_ENDPOINT,
    POS_THREAD_ID,
    POSITION_TRADERS,
    ZMQ_RCVHWM,
)
from common.kline_client import HybridKlineClient  # noqa: E402
from common.telegram import send_html  # noqa: E402
from common.utils import fmt_sol, fmt_usd_mc  # noqa: E402
from core.events import PositionLifecycleEvent, decode_pos_event  # noqa: E402
from migrations.runner import apply_migrations  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("services.strategy_runner")

POS_TABLE = os.getenv("POS_TABLE", "lh_positions")
CO_BUY_WINDOW_SEC = int(os.getenv("CO_BUY_WINDOW_SEC", "60"))
CO_BUY_MIN_WALLETS = int(os.getenv("CO_BUY_MIN_WALLETS", "2"))
_alert_wallets_raw = os.getenv("ALERT_WALLETS", "").strip()
ALERT_WALLETS = (
    {w.strip() for w in _alert_wallets_raw.split(",") if w.strip()}
    if _alert_wallets_raw else set(POSITION_TRADERS)
)

ROUND1_OPEN_TELEGRAM_ENABLED = os.getenv("ROUND1_OPEN_TELEGRAM_ENABLED", "true").lower() in ("1", "true", "yes", "on")
ROUND1_OPEN_TG_WALLETS = set(filter(None, os.getenv(
    "ROUND1_OPEN_TG_WALLETS",
    "5aLY85pyxiuX3fd4RgM3Yc1e3MAL6b7UgaZz6MS3JUfG",
).split(",")))

REENTRY_MIN_HOURS = float(os.getenv("REENTRY_MIN_HOURS", "6"))
REENTRY_TELEGRAM_ENABLED = os.getenv("REENTRY_TELEGRAM_ENABLED", "false").lower() in ("1", "true", "yes")

ADD_BUY_SIGNAL_ENABLED = os.getenv("ADD_BUY_SIGNAL_ENABLED", "true").lower() in ("1", "true", "yes", "on")
ADD_BUY_SIGNAL_WALLETS = set(filter(None, os.getenv(
    "ADD_BUY_SIGNAL_WALLETS",
    "7BNaxx6KdUYrjACNQZ9He26NBFoFxujQMAfNLnArLGH5,56S29mZ3wqvw8hATuUUFqKhGcSGYFASRRFNT38W8q7G3",
).split(",")))
ADD_BUY_SIGNAL_TABLE = os.getenv("ADD_BUY_SIGNAL_TABLE", "lh_add_buy_signals")

META_FEATURE_ENABLED = os.getenv("META_FEATURE_ENABLED", "false").lower() in ("1", "true", "yes", "on")
META_TELEGRAM_ENABLED = os.getenv("META_TELEGRAM_ENABLED", "false").lower() in ("1", "true", "yes")
META_FETCH_TIMEOUT = int(os.getenv("META_FETCH_TIMEOUT", "5"))
META_KEYWORD_CACHE_SEC = int(os.getenv("META_KEYWORD_CACHE_SEC", "60"))
META_CHAT_ID = os.getenv("META_CHAT_ID") or os.getenv("TELEGRAM_CHAT_ID", "")
_meta_tid = os.getenv("META_THREAD_ID", "")
META_THREAD_ID = int(_meta_tid) if _meta_tid.isdigit() else None
META_HITS_TABLE = os.getenv("META_HITS_TABLE", "lh_meta_hits")
META_KEYWORDS_TABLE = os.getenv("META_KEYWORDS_TABLE", "lh_meta_keywords")

OLD_MINT_WATCH_WALLETS = set(filter(None, os.getenv(
    "OLD_MINT_WATCH_WALLETS",
    "56S29mZ3wqvw8hATuUUFqKhGcSGYFASRRFNT38W8q7G3",
).split(",")))
OLD_MINT_AGE_HOURS = float(os.getenv("OLD_MINT_AGE_HOURS", "2"))
OLD_MINT_TELEGRAM_ENABLED = os.getenv("OLD_MINT_TELEGRAM_ENABLED", "false").lower() in ("1", "true", "yes")
OLD_MINT_CHAT_ID = os.getenv("OLD_MINT_CHAT_ID") or os.getenv("TELEGRAM_CHAT_ID", "")
_old_tid = os.getenv("OLD_MINT_THREAD_ID", "")
OLD_MINT_THREAD_ID = int(_old_tid) if _old_tid.isdigit() else None
OLD_MINT_TABLE = os.getenv("OLD_MINT_TABLE", "lh_old_mint_buys")


class StrategyRunner:
    """Consumes standardized `pos:*` events and executes signals & notifications."""

    def __init__(self) -> None:
        self.pool: Optional[asyncpg.Pool] = None
        self.session: Optional[aiohttp.ClientSession] = None
        self.ctx: Optional[zmq.asyncio.Context] = None
        self.sub: Optional[zmq.asyncio.Socket] = None
        self.kline_client = HybridKlineClient()

        self._shutting_down = False
        self._recent_buys: dict[str, list[tuple[str, int]]] = {}
        self._co_buy_alerted: set[str] = set()
        self._round1_open_tg_sent: set[tuple[str, str]] = set()
        self._keywords_cache: list[str] = []
        self._keywords_loaded_at: float = 0.0

    async def setup(self) -> None:
        self.pool = await asyncpg.create_pool(dsn=PG_DSN, min_size=1, max_size=4)
        if self.pool is None:
            raise RuntimeError("Failed to create PostgreSQL pool")
        await apply_migrations(self.pool, only_prefixes=("002", "005"))

        self.session = aiohttp.ClientSession()
        self.ctx = zmq.asyncio.Context()
        self.sub = zmq_helper.make_sub_socket(self.ctx, POS_EVENT_ZMQ_ENDPOINT, ZMQ_RCVHWM, b"pos:")
        logger.info("StrategyRunner subscribed to %s (topic=pos:)", POS_EVENT_ZMQ_ENDPOINT)

    async def cleanup(self) -> None:
        if self.sub is not None:
            zmq_helper.close_socket(self.sub)
            self.sub = None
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

    async def _tg(self, msg: str) -> None:
        if not self.session or not POS_CHAT_ID:
            return
        await send_html(self.session, POS_CHAT_ID, msg, thread_id=POS_THREAD_ID)

    async def handle_lifecycle_event(self, ev: PositionLifecycleEvent) -> None:
        if ev.action == "open":
            if ev.round == 1:
                await self._notify_round1_open(ev)
            elif ev.round > 1:
                await self._check_reentry(ev)
            if ev.is_first_global_mint_buy:
                if META_FEATURE_ENABLED and ev.create_uri:
                    asyncio.create_task(self._check_meta(ev.mint, ev.trader, ev.create_uri))
                asyncio.create_task(self._check_old_mint(ev))
            await self._check_co_buy(ev.trader, ev.mint, ev.ts, ev.mc_usd)

        elif ev.action == "add":
            await self._record_add_buy_signal(ev)
            await self._check_co_buy(ev.trader, ev.mint, ev.ts, ev.mc_usd)

    async def _notify_round1_open(self, ev: PositionLifecycleEvent) -> None:
        if not ROUND1_OPEN_TELEGRAM_ENABLED or ev.trader not in ROUND1_OPEN_TG_WALLETS:
            return
        key = (ev.trader, ev.mint)
        if key in self._round1_open_tg_sent:
            return
        self._round1_open_tg_sent.add(key)
        ts_text = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ev.ts / 1000.0))
        msg = (
            "📥 <b>Round #1 新开仓</b>\n\n"
            f"<b>钱包:</b> <code>{ev.trader}</code>\n"
            f"<b>Mint:</b> <code>{ev.mint}</code>\n"
            f"<b>买入:</b> {fmt_sol(ev.sol_amount)}\n"
            f"<b>MC:</b> {fmt_usd_mc(ev.mc_usd)}\n"
            f"<b>时间:</b> {ts_text}\n\n"
            f'<a href="https://gmgn.ai/sol/token/{ev.mint}">GMGN</a> | '
            f'<a href="https://solscan.io/token/{ev.mint}">Solscan</a>'
        )
        await self._tg(msg)

    async def _check_reentry(self, ev: PositionLifecycleEvent) -> None:
        if not self.pool:
            return
        prev = await self.pool.fetchrow(
            f"""
            SELECT close_ts, realized_pnl_sol, realized_pnl_pct, total_buy_sol, round
            FROM {POS_TABLE}
            WHERE trader=$1 AND mint=$2 AND status='closed'
            ORDER BY close_ts DESC LIMIT 1
            """,
            ev.trader,
            ev.mint,
        )
        if not prev or not prev["close_ts"]:
            return
        interval_hours = (ev.ts - int(prev["close_ts"])) / (3600 * 1000)
        if interval_hours < REENTRY_MIN_HOURS:
            return
        logger.info("🔄 Re-entry %s round=%d gap=%.1fh", ev.mint[:8], ev.round, interval_hours)
        if not REENTRY_TELEGRAM_ENABLED:
            return
        prev_pnl_sol = float(prev["realized_pnl_sol"] or 0)
        prev_pnl_pct = float(prev["realized_pnl_pct"] or 0)
        interval_str = f"{interval_hours / 24:.1f} 天" if interval_hours >= 24 else f"{interval_hours:.1f} 小时"
        msg = (
            f"🔄 <b>回头买入!</b> Round #{ev.round}（间隔 {interval_str}）\n\n"
            f"<b>钱包:</b> <code>{ev.trader[:8]}...</code>\n"
            f"<b>Mint:</b> <code>{ev.mint}</code>\n"
            f"<b>本次买入:</b> {fmt_sol(ev.sol_amount)} | MC {fmt_usd_mc(ev.mc_usd)}\n"
            f"<b>上轮 (Round #{prev['round']}):</b> PnL {prev_pnl_sol:+.4f} SOL ({prev_pnl_pct:+.1f}%)"
        )
        await self._tg(msg)

    async def _record_add_buy_signal(self, ev: PositionLifecycleEvent) -> None:
        if not ADD_BUY_SIGNAL_ENABLED or not self.pool:
            return
        if ADD_BUY_SIGNAL_WALLETS and ev.trader not in ADD_BUY_SIGNAL_WALLETS:
            return
        raw_str = orjson.dumps(ev.raw_event).decode() if ev.raw_event else "{}"
        try:
            await self.pool.execute(
                f"""
                INSERT INTO {ADD_BUY_SIGNAL_TABLE}
                    (trader, mint, buy_ts, buy_signature, buy_sol, buy_price_usd,
                     market_cap_usd, position_round, position_open_ts, position_buy_count,
                     position_total_buy_sol, position_avg_entry_price, raw)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13::jsonb)
                ON CONFLICT ON CONSTRAINT uniq_add_buy_signal DO NOTHING
                """,
                ev.trader, ev.mint, ev.ts, ev.signature, ev.sol_amount, ev.price_usd,
                ev.mc_usd, ev.round, ev.open_ts, ev.buy_count, ev.total_buy_sol,
                ev.avg_entry_price, raw_str,
            )
        except Exception as exc:
            logger.warning("Failed to record add_buy_signal: %s", exc)

    async def _check_co_buy(self, trader: str, mint: str, ts_ms: int, mc_usd: Optional[float]) -> None:
        window_ms = CO_BUY_WINDOW_SEC * 1000
        buys = self._recent_buys.setdefault(mint, [])
        buys.append((trader, ts_ms))
        cutoff = ts_ms - window_ms
        self._recent_buys[mint] = [(w, t) for w, t in buys if t >= cutoff]

        distinct_wallets = {
            w for w, _ in self._recent_buys[mint]
            if not ALERT_WALLETS or w in ALERT_WALLETS
        }
        if len(distinct_wallets) < CO_BUY_MIN_WALLETS:
            return

        alert_key = f"{mint}_{ts_ms // window_ms}"
        if alert_key in self._co_buy_alerted:
            return
        self._co_buy_alerted.add(alert_key)
        if len(self._co_buy_alerted) > 1000:
            self._co_buy_alerted.clear()

        if self.pool:
            try:
                await self.pool.execute(
                    """
                    INSERT INTO lh_co_buys (mint, wallets, wallet_count, mc_usd, window_sec, buy_ts)
                    VALUES ($1,$2,$3,$4,$5,$6)
                    """,
                    mint, list(distinct_wallets), len(distinct_wallets), mc_usd, CO_BUY_WINDOW_SEC, ts_ms,
                )
            except Exception as exc:
                logger.warning("Insert lh_co_buys failed: %s", exc)

    async def _load_keywords(self) -> list[str]:
        if time.time() - self._keywords_loaded_at < META_KEYWORD_CACHE_SEC:
            return self._keywords_cache
        if not self.pool:
            return self._keywords_cache
        try:
            rows = await self.pool.fetch(f"SELECT keyword FROM {META_KEYWORDS_TABLE} WHERE enabled = true")
            self._keywords_cache = [r["keyword"] for r in rows]
            self._keywords_loaded_at = time.time()
        except Exception:
            pass
        return self._keywords_cache

    async def _check_meta(self, mint: str, trader: str, uri: str) -> None:
        if not META_FEATURE_ENABLED or not self.session or not self.pool:
            return
        if await self.pool.fetchval(f"SELECT 1 FROM {META_HITS_TABLE} WHERE mint=$1 LIMIT 1", mint):
            return
        try:
            async with self.session.get(uri, timeout=aiohttp.ClientTimeout(total=META_FETCH_TIMEOUT)) as resp:
                if resp.status != 200:
                    return
                try:
                    meta = await resp.json(content_type=None)
                except Exception:
                    meta = {"description": await resp.text()}
        except Exception:
            return

        keywords = await self._load_keywords()
        if not keywords:
            return
        text = json.dumps(meta, ensure_ascii=False).lower()
        matched = [kw for kw in keywords if kw.lower() in text]
        if not matched:
            return

        keyword_str = ", ".join(matched)
        await self.pool.execute(
            f"""
            INSERT INTO {META_HITS_TABLE}
                (mint, trader, keyword, meta_name, meta_symbol, meta_desc, meta_uri, hit_ts)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
            """,
            mint, trader, keyword_str, meta.get("name", ""), meta.get("symbol", ""),
            (meta.get("description") or "")[:200], uri, int(time.time() * 1000),
        )
        if META_TELEGRAM_ENABLED and META_CHAT_ID:
            await send_html(
                self.session,
                META_CHAT_ID,
                f"🎯 <b>关键词命中 [{keyword_str}]</b>\n<code>{mint}</code>",
                thread_id=META_THREAD_ID,
            )

    async def _check_old_mint(self, ev: PositionLifecycleEvent) -> None:
        if ev.trader not in OLD_MINT_WATCH_WALLETS or not self.pool:
            return
        try:
            row = await self.pool.fetchrow(
                "SELECT inserted_at FROM pump_creates WHERE mint=$1 ORDER BY inserted_at ASC LIMIT 1",
                ev.mint,
            )
            if not row or not row["inserted_at"]:
                return
            created_ms = int(row["inserted_at"].timestamp() * 1000)
            age_min = int((ev.ts - created_ms) / 60000)
            if age_min < int(OLD_MINT_AGE_HOURS * 60):
                return
            await self.pool.execute(
                f"""
                INSERT INTO {OLD_MINT_TABLE} (mint, trader, mint_age_min, sol_amount, mc_usd, buy_ts)
                VALUES ($1,$2,$3,$4,$5,$6)
                """,
                ev.mint, ev.trader, age_min, ev.sol_amount, ev.mc_usd, ev.ts,
            )
            if OLD_MINT_TELEGRAM_ENABLED and OLD_MINT_CHAT_ID and self.session:
                await send_html(
                    self.session,
                    OLD_MINT_CHAT_ID,
                    f"🕰️ <b>老币首买 ({age_min // 60}h)</b>\n<code>{ev.mint}</code>",
                    thread_id=OLD_MINT_THREAD_ID,
                )
        except Exception as exc:
            logger.debug("_check_old_mint skipped: %s", exc)

    async def run(self) -> None:
        await self.setup()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda: setattr(self, "_shutting_down", True))

        try:
            while not self._shutting_down and self.sub is not None:
                try:
                    frames = await asyncio.wait_for(self.sub.recv_multipart(), timeout=1.0)
                except asyncio.TimeoutError:
                    continue
                try:
                    ev = decode_pos_event(frames)
                    await self.handle_lifecycle_event(ev)
                except Exception as exc:
                    logger.error("StrategyRunner event error: %s", exc, exc_info=True)
        finally:
            await self.cleanup()


async def main() -> None:
    runner = StrategyRunner()
    await runner.run()


if __name__ == "__main__":
    asyncio.run(main())

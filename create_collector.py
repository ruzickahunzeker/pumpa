#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Pump.fun Create 事件采集器
订阅 ZMQ 消息，将 create 类型的事件存入 PostgreSQL
"""

import asyncio
import logging
import os
import signal
import sys
import time
from typing import Any, Dict, Optional

import asyncpg
import orjson
import zmq
import zmq.asyncio

from common import zmq_sub as zmq_helper
from common.pumpapi import event_action
from migrations.runner import apply_migrations

# ====================== 日志配置 ======================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ====================== 配置 ======================
# ZMQ 配置 - 与 api.py 保持一致
if sys.platform == "win32":
    _DEFAULT_ZMQ = "tcp://127.0.0.1:8939"
else:
    _DEFAULT_ZMQ = "ipc:///tmp/pump_8939.sock"
ZMQ_ENDPOINT = os.getenv("ZMQ_ENDPOINT", _DEFAULT_ZMQ)

PG_DSN = os.getenv(
    "PG_DSN",
    "postgresql://sol:PASSWORD@localhost:5432/sol?options=-c%20search_path%3Dpublic",
)
# create 事件保留天数；默认沿用 RETENTION_DAYS 兼容旧配置
CREATE_RETENTION_DAYS = int(os.getenv("CREATE_RETENTION_DAYS", os.getenv("RETENTION_DAYS", "30")))
CREATE_ARCHIVE_ENABLED = os.getenv("CREATE_ARCHIVE_ENABLED", "true").strip().lower() in {
    "1", "true", "yes", "on",
}
CREATE_ARCHIVE_TABLE = os.getenv("CREATE_ARCHIVE_TABLE", "pump_creates_archive")
CREATE_ARCHIVE_STRIP_RAW = os.getenv("CREATE_ARCHIVE_STRIP_RAW", "true").strip().lower() in {
    "1", "true", "yes", "on",
}
CREATE_ARCHIVE_RETENTION_DAYS = int(os.getenv("CREATE_ARCHIVE_RETENTION_DAYS", "0"))
CREATE_TRIM_RAW = os.getenv("CREATE_TRIM_RAW", "false").strip().lower() in {"1", "true", "yes", "on"}
FIRST_TABLE = os.getenv("FIRST_TABLE", "lh_first")
KLINE_ROUTE_TABLE = os.getenv("KLINE_ROUTE_TABLE", "lh_kline_mint_routes")
MIGRATION_EVENT_TYPES = {
    t.strip().lower()
    for t in os.getenv("MIGRATION_EVENT_TYPES", "migrate,migration").split(",")
    if t.strip()
}

def first_text(event: Dict[str, Any], *keys: str) -> Optional[str]:
    """Return the first non-empty string-like value from an event."""
    for key in keys:
        value = event.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text
    return None


def event_creator(event: Dict[str, Any]) -> Optional[str]:
    return first_text(
        event,
        "traderPublicKey",
        "creator",
        "creatorAddress",
        "user",
        "owner",
        "wallet",
        "signer",
    )


def event_pool_name(event: Dict[str, Any]) -> Optional[str]:
    return first_text(event, "pool", "poolName", "poolType", "market", "dex")


def event_pool_id(event: Dict[str, Any]) -> Optional[str]:
    return first_text(
        event,
        "poolId",
        "pool_id",
        "poolAddress",
        "pairAddress",
        "marketAddress",
        "amm",
        "ammId",
    )


def event_timestamp_ms(event: Dict[str, Any]) -> Optional[int]:
    value = event.get("timestamp") or event.get("blockTime") or event.get("time")
    if value is None:
        return None
    try:
        ts = int(float(value))
    except (TypeError, ValueError):
        return None
    if ts and ts < 10_000_000_000:
        ts *= 1000
    return ts


def next_minute_bucket_sec(ts_ms: int) -> int:
    return ((int(ts_ms) // 60000) + 1) * 60


async def init_db_pool() -> asyncpg.Pool:
    """初始化数据库连接池并通过统一 migrations 确保表结构存在"""
    pool = await asyncpg.create_pool(dsn=PG_DSN, min_size=1, max_size=5)
    if pool is None:
        raise RuntimeError("无法创建数据库连接池")
    await apply_migrations(pool, only_prefixes=("001",))
    logger.info("数据库表已准备就绪 (via migrations/001_core_creates.sql)")
    return pool


def _serialize_create_raw(event: Dict[str, Any]) -> str:
    if not CREATE_TRIM_RAW:
        return orjson.dumps(event).decode()
    minimal = {
        k: event[k]
        for k in ("timestamp", "ts", "blockTime", "uri", "metadataUri", "mint", "pool")
        if k in event and event[k] is not None
    }
    return orjson.dumps(minimal).decode()


async def store_event(pool: asyncpg.Pool, event: Dict[str, Any]) -> None:
    """保存 create 事件到数据库"""
    raw_json = _serialize_create_raw(event)
    pool_name = event_pool_name(event)

    await pool.execute(
        """
        INSERT INTO pump_creates (
            signature, mint, pool, creator, name, symbol, uri, raw
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8);
        """,
        event.get("signature"),
        event.get("mint"),
        pool_name,
        event_creator(event),
        first_text(event, "name", "tokenName"),
        first_text(event, "symbol", "tokenSymbol"),
        first_text(event, "uri", "metadataUri", "metadata_uri"),
        raw_json,
    )


async def store_migration_event(pool: asyncpg.Pool, event: Dict[str, Any]) -> bool:
    """保存迁移后的外盘池地址，并同步 K 线路由。"""
    mint = event.get("mint")
    if not mint:
        return False

    raw_json = orjson.dumps(event).decode()
    pool_name = event_pool_name(event) or "pump-amm"
    pool_id = event_pool_id(event)
    ts_ms = event_timestamp_ms(event)
    signature = event.get("signature")

    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """
                UPDATE pump_creates
                SET migrated_pool = COALESCE($2, migrated_pool),
                    migrated_pool_id = COALESCE($3, migrated_pool_id),
                    migrated_at_ts = COALESCE($4, migrated_at_ts),
                    migration_signature = COALESCE($5, migration_signature),
                    migration_raw = $6::jsonb
                WHERE id = (
                    SELECT id
                    FROM pump_creates
                    WHERE mint = $1
                    ORDER BY inserted_at ASC
                    LIMIT 1
                )
                RETURNING id;
                """,
                mint,
                pool_name,
                pool_id,
                ts_ms,
                signature,
                raw_json,
            )
            if row is None:
                await conn.execute(
                    """
                    INSERT INTO pump_creates (
                        signature, mint, pool, raw,
                        migrated_pool, migrated_pool_id,
                        migrated_at_ts, migration_signature, migration_raw
                    )
                    VALUES ($1, $2, $3, $4::jsonb, $3, $5, $6, $1, $4::jsonb);
                    """,
                    signature,
                    mint,
                    pool_name,
                    raw_json,
                    pool_id,
                    ts_ms,
                )

            await conn.execute(
                f"""
                UPDATE {FIRST_TABLE}
                SET pool_latest = COALESCE($2, pool_latest),
                    pool_id_latest = COALESCE($3, pool_id_latest),
                    updated_at = CURRENT_TIMESTAMP
                WHERE mint = $1;
                """,
                mint,
                pool_name,
                pool_id,
            )

            if ts_ms:
                route_ts = next_minute_bucket_sec(ts_ms)
                await conn.execute(
                    f"""
                    INSERT INTO {KLINE_ROUTE_TABLE}
                        (mint, outer_start_ts, inner_stop_ts, reason, created_at, updated_at)
                    VALUES ($1, $2, $2, 'migration_event', NOW(), NOW())
                    ON CONFLICT (mint) DO UPDATE SET
                        outer_start_ts = LEAST({KLINE_ROUTE_TABLE}.outer_start_ts, EXCLUDED.outer_start_ts),
                        inner_stop_ts  = EXCLUDED.inner_stop_ts,
                        reason         = EXCLUDED.reason,
                        updated_at     = NOW();
                    """,
                    mint,
                    route_ts,
                )
    return True


def _command_count(result: str) -> int:
    return int(result.split()[-1]) if result and " " in result else 0


async def archive_old(pool: asyncpg.Pool) -> int:
    """归档即将被清理的 create 数据，返回归档行数。

    当 CREATE_ARCHIVE_STRIP_RAW=true 时，仅保留 raw 中的 timestamp（供老币币龄计算）
    并丢弃大体积原始 raw / migration_raw，避免 pump_creates_archive 无限膨胀。
    """
    raw_expr = (
        "CASE WHEN raw ? 'timestamp' THEN jsonb_build_object('timestamp', raw->'timestamp') ELSE NULL END"
        if CREATE_ARCHIVE_STRIP_RAW
        else "raw"
    )
    mig_raw_expr = "NULL::jsonb" if CREATE_ARCHIVE_STRIP_RAW else "migration_raw"
    result = await pool.execute(
        f"""
        INSERT INTO {CREATE_ARCHIVE_TABLE} (
            id, signature, mint, pool, creator, name, symbol, uri, raw, inserted_at,
            migrated_pool, migrated_pool_id, migrated_at_ts, migration_signature, migration_raw
        )
        SELECT
            id, signature, mint, pool, creator, name, symbol, uri, {raw_expr}, inserted_at,
            migrated_pool, migrated_pool_id, migrated_at_ts, migration_signature, {mig_raw_expr}
        FROM pump_creates
        WHERE inserted_at < NOW() - ($1 || ' days')::INTERVAL
        ON CONFLICT DO NOTHING;
        """,
        str(CREATE_RETENTION_DAYS),
    )
    return _command_count(result)


async def cleanup_old(pool: asyncpg.Pool) -> tuple[int, int]:
    """清理超过保留期的旧数据；按开关决定是否先归档，再删除。"""
    async with pool.acquire() as conn:
        async with conn.transaction():
            archived_count = await archive_old(conn) if CREATE_ARCHIVE_ENABLED else 0
            result = await conn.execute(
                "DELETE FROM pump_creates WHERE inserted_at < NOW() - ($1 || ' days')::INTERVAL;",
                str(CREATE_RETENTION_DAYS),
            )
            if CREATE_ARCHIVE_ENABLED and CREATE_ARCHIVE_RETENTION_DAYS > 0:
                await conn.execute(
                    f"DELETE FROM {CREATE_ARCHIVE_TABLE} WHERE inserted_at < NOW() - ($1 || ' days')::INTERVAL;",
                    str(CREATE_ARCHIVE_RETENTION_DAYS),
                )
    return archived_count, _command_count(result)


class CreateEventCollector:
    """Create 事件采集器"""

    def __init__(self):
        self.pool: Optional[asyncpg.Pool] = None
        self.ctx: Optional[zmq.asyncio.Context] = None
        self.sub: Optional[zmq.asyncio.Socket] = None
        self._shutting_down = False
        self._shutdown_event = asyncio.Event()

        # 统计信息
        self.stats = {
            "events_stored": 0,
            "migration_events_stored": 0,
            "events_skipped": 0,
            "archive_inserted": 0,
            "cleanup_deleted": 0,
            "start_time": time.time(),
        }

    async def setup(self) -> None:
        """初始化资源"""
        self.pool = await init_db_pool()

        self.ctx = zmq.asyncio.Context.instance()
        self.sub = self.ctx.socket(zmq.SUB)
        # 防止高水位丢包；快速退出
        self.sub.setsockopt(zmq.RCVHWM, 0)
        self.sub.setsockopt(zmq.LINGER, 0)
        self.sub.connect(ZMQ_ENDPOINT)
        topics = [b"create:", *(f"{tx_type}:".encode() for tx_type in MIGRATION_EVENT_TYPES)]
        for topic in topics:
            self.sub.setsockopt(zmq.SUBSCRIBE, topic)
        logger.info("ZMQ 已订阅 %s topics=%d", ZMQ_ENDPOINT, len(topics))

    async def cleanup(self) -> None:
        """清理资源"""
        logger.info("正在清理资源...")
        if self.sub:
            try:
                self.sub.close(0)
            except Exception as e:
                logger.warning("关闭 ZMQ socket 出错: %s", e)
        if self.pool:
            try:
                await self.pool.close()
            except Exception as e:
                logger.warning("关闭数据库连接池出错: %s", e)
        if self.ctx:
            try:
                self.ctx.term()
            except Exception as e:
                logger.warning("终止 ZMQ context 出错: %s", e)
        logger.info("资源清理完成")

    def log_stats(self) -> None:
        """打印统计信息"""
        uptime = time.time() - self.stats["start_time"]
        hours, remainder = divmod(int(uptime), 3600)
        minutes, seconds = divmod(remainder, 60)

        logger.info(
            "统计: create %d 条, migration %d 条, 跳过 %d 条, 归档 %d 条, 清理 %d 条, 运行时间 %02d:%02d:%02d",
            self.stats["events_stored"],
            self.stats["migration_events_stored"],
            self.stats["events_skipped"],
            self.stats["archive_inserted"],
            self.stats["cleanup_deleted"],
            hours, minutes, seconds,
        )

    async def handle_shutdown(self, sig: signal.Signals) -> None:
        """处理关闭信号"""
        logger.info("收到信号 %s，正在优雅关闭...", sig.name)
        self._shutting_down = True
        self._shutdown_event.set()

    async def cleanup_loop(self) -> None:
        """后台清理任务：启动时清理一次，之后每小时清理一次"""
        while not self._shutting_down:
            try:
                if self.pool:
                    archived, deleted = await cleanup_old(self.pool)
                    if archived > 0:
                        self.stats["archive_inserted"] += archived
                    if deleted > 0:
                        self.stats["cleanup_deleted"] += deleted
                        logger.info(
                            "归档 %d 条并清理 %d 条超过 %d 天的旧数据",
                            archived,
                            deleted,
                            CREATE_RETENTION_DAYS,
                        )
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.error("清理旧数据出错: %s", exc)

            # 等待1小时或收到关闭信号
            try:
                await asyncio.wait_for(self._shutdown_event.wait(), timeout=3600)
                break  # 收到关闭信号
            except asyncio.TimeoutError:
                pass  # 继续下一轮清理

    async def run(self) -> None:
        """主运行入口"""
        await self.setup()

        # 设置信号处理（仅 Unix）
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(
                sig,
                lambda s=sig: asyncio.create_task(self.handle_shutdown(s))
            )

        # 启动后台清理任务
        cleanup_task = asyncio.create_task(self.cleanup_loop())

        try:
            while not self._shutting_down:
                try:
                    if self.sub is None:
                        break
                    msg = await zmq_helper.recv_payload(self.sub)
                    text = msg.decode("utf-8", errors="ignore")

                    event: Optional[Dict[str, Any]] = None
                    try:
                        event = orjson.loads(text)
                    except orjson.JSONDecodeError:
                        logger.warning("非 JSON 消息已跳过: %s", text[:200])
                        continue

                    if event is None:
                        self.stats["events_skipped"] += 1
                        continue

                    tx_type = event_action(event)
                    if tx_type not in {"create", *MIGRATION_EVENT_TYPES}:
                        self.stats["events_skipped"] += 1
                        continue

                    if self.pool and tx_type == "create":
                        await store_event(self.pool, event)
                        self.stats["events_stored"] += 1

                        if self.stats["events_stored"] % 100 == 0:
                            logger.info("已写入 create 事件 %d 条", self.stats["events_stored"])
                    elif self.pool:
                        stored = await store_migration_event(self.pool, event)
                        if stored:
                            self.stats["migration_events_stored"] += 1
                            if self.stats["migration_events_stored"] % 20 == 0:
                                logger.info(
                                    "已写入 migration 事件 %d 条",
                                    self.stats["migration_events_stored"],
                                )
                        else:
                            self.stats["events_skipped"] += 1

                except asyncio.CancelledError:
                    break
                except Exception as exc:
                    logger.error("处理事件出错: %s", exc)
                    await asyncio.sleep(0.2)
        finally:
            # 取消清理任务
            cleanup_task.cancel()
            try:
                await cleanup_task
            except asyncio.CancelledError:
                pass

            self.log_stats()
            await self.cleanup()


async def main() -> None:
    """异步主函数"""
    collector = CreateEventCollector()
    await collector.run()


if __name__ == "__main__":
    logger.info("Pump.fun Create 事件采集器启动")
    logger.info("ZMQ 端点: %s", ZMQ_ENDPOINT)
    logger.info("数据保留: %d 天", CREATE_RETENTION_DAYS)
    logger.info("-" * 60)

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("程序已安全退出")

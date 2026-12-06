#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Pump.fun WebSocket 流转发程序
将 pumpapi.io 的 WebSocket 消息通过 ZMQ PUB 转发给本地订阅者
"""

import asyncio
import os
import signal
import sys
import time
import logging
from datetime import datetime
from typing import Optional

import websockets
import zmq
import zmq.asyncio

from common import zmq_sub as zmq_helper
from common.config import POSITION_TRADERS
from common.position_stream_journal import PositionStreamJournal
from pathlib import Path

# ====================== 日志配置 ======================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

# ====================== 配置 ======================
WS_URL = os.getenv("PUMPAPI_WS_URL", "wss://stream.pumpapi.io/")

# 重试相关参数
INITIAL_RETRY_DELAY = 1       # 首次重试等待秒数
MAX_RETRY_DELAY = 60          # 最大等待秒数（指数退避上限）
BACKOFF_MULTIPLIER = 1.8      # 每次退避倍率
MAX_ATTEMPTS_PER_HOUR = 300   # 防止无限疯狂重连的粗暴保护

# ZMQ 配置
ZMQ_SEND_HWM = 10000          # 发送高水位标记，防止内存无限增长
ZMQ_LINGER = 0                # 关闭时不等待未发送消息
ZMQ_TOPIC_PUBLISH_ENABLED = os.getenv("ZMQ_TOPIC_PUBLISH_ENABLED", "true").lower() in (
    "1", "true", "yes", "on"
)

# 根据平台选择合适的绑定方式
if sys.platform == "win32":
    BIND_ADDRESS = "tcp://127.0.0.1:8939"
else:
    # Linux/Mac 上 IPC 更快，使用完整路径
    BIND_ADDRESS = "ipc:///tmp/pump_8939.sock"
BIND_ADDRESS = os.getenv("ZMQ_BIND_ADDRESS", BIND_ADDRESS)


def now() -> str:
    """格式化当前时间"""
    return datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")


class PumpStreamForwarder:
    """Pump.fun 流转发器"""

    def __init__(self):
        # 使用异步 ZMQ Context
        self.ctx: Optional[zmq.asyncio.Context] = None
        self.sock: Optional[zmq.asyncio.Socket] = None
        self._running = True
        self._shutdown_event = asyncio.Event()

        # 统计信息
        self.stats = {
            "messages_forwarded": 0,
            "connections": 0,
            "last_message_time": None,
            "start_time": time.time()
        }
        self._last_disconnect_time: Optional[float] = None
        self.journal: Optional[PositionStreamJournal] = None

    def setup_zmq(self):
        """初始化 ZMQ socket"""
        self.ctx = zmq.asyncio.Context()
        self.sock = self.ctx.socket(zmq.PUB)

        # 设置 socket 选项
        self.sock.setsockopt(zmq.SNDHWM, ZMQ_SEND_HWM)
        self.sock.setsockopt(zmq.LINGER, ZMQ_LINGER)

        self.sock.bind(BIND_ADDRESS)
        journal_enabled = os.getenv("POSITION_STREAM_JOURNAL_ENABLED", "true").strip().lower() not in (
            "0", "false", "no", "off"
        )
        journal_path = os.getenv(
            "POSITION_STREAM_JOURNAL_PATH",
            str(Path(__file__).resolve().parents[1] / "data" / "position_stream_journal.sqlite3"),
        ).strip()
        if journal_enabled and journal_path:
            journal_wallets = set(POSITION_TRADERS)
            journal_wallets.update(w.strip() for w in os.getenv("WALLET_TRADE_RECORDER_WALLETS", "").split(",") if w.strip())
            wallets_file = os.getenv("WALLET_TRADE_RECORDER_WALLETS_FILE", "").strip()
            if wallets_file and Path(wallets_file).is_file():
                for line in Path(wallets_file).read_text().splitlines():
                    if line.strip() and not line.lstrip().startswith("#"):
                        journal_wallets.add(line.split()[0])
            rotate_daily = os.getenv("POSITION_STREAM_JOURNAL_ROTATE_DAILY", "true").strip().lower() in (
                "1", "true", "yes", "on"
            )
            retention_days = int(os.getenv("POSITION_STREAM_JOURNAL_RETENTION_DAYS", "14"))
            self.journal = PositionStreamJournal(
                journal_path,
                journal_wallets,
                rotate_daily=rotate_daily,
                retention_days=retention_days,
            )
            self.journal.start_gap(
                self.journal.last_received_ts() or int(time.time() * 1000),
                "forwarder_start_requires_previous_cutoff_audit",
            )
            logger.info(
                "PositionStreamJournal 已启用 path=%s sync=%s rotate_daily=%s retention_days=%d wallets=%d",
                self.journal.active_path,
                self.journal.synchronous,
                rotate_daily,
                retention_days,
                len(journal_wallets),
            )
        logger.info(f"ZMQ PUB socket 已绑定到 {BIND_ADDRESS}")

    def cleanup(self):
        """清理 ZMQ 资源"""
        logger.info("正在清理资源...")
        if self.sock:
            try:
                self.sock.close()
            except Exception as e:
                logger.warning(f"关闭 socket 时出错: {e}")
        if self.ctx:
            try:
                self.ctx.term()
            except Exception as e:
                logger.warning(f"终止 context 时出错: {e}")
        logger.info("资源清理完成")
        if self.journal:
            self.journal.close()

    def log_stats(self):
        """打印统计信息"""
        uptime = time.time() - self.stats["start_time"]
        hours, remainder = divmod(int(uptime), 3600)
        minutes, seconds = divmod(remainder, 60)

        logger.info(
            f"统计: 已转发 {self.stats['messages_forwarded']} 条消息, "
            f"连接次数 {self.stats['connections']}, "
            f"运行时间 {hours:02d}:{minutes:02d}:{seconds:02d}"
        )

    async def handle_shutdown(self, sig: signal.Signals):
        """处理关闭信号"""
        logger.info(f"收到信号 {sig.name}，正在优雅关闭...")
        self._running = False
        self._shutdown_event.set()

    async def connect_with_retry(self):
        """带指数退避的重连逻辑"""
        attempt = 0
        last_reset_time = time.time()
        attempts_this_hour = 0

        while self._running:
            try:
                logger.info(f"正在连接 {WS_URL} ... (第 {attempt} 次尝试)")

                async with websockets.connect(
                    WS_URL,
                    ping_interval=20,
                    ping_timeout=15,
                    close_timeout=10
                ) as ws:
                    logger.info("连接成功！开始转发消息...")
                    if self._last_disconnect_time is not None:
                        logger.warning(
                            "行情断流待对账 from_unix_ms=%d to_unix_ms=%d；ZMQ 不会补发此窗口的交易",
                            int((self.stats["last_message_time"] or self._last_disconnect_time) * 1000),
                            int(time.time() * 1000),
                        )
                        self._last_disconnect_time = None
                    attempt = 0  # 重置尝试次数
                    attempts_this_hour = 0
                    self.stats["connections"] += 1
                    if self.journal:
                        self.journal.close_gaps(int(time.time() * 1000))

                    while self._running:
                        try:
                            msg = await asyncio.wait_for(ws.recv(), timeout=45.0)
                            payload = msg if isinstance(msg, bytes) else msg.encode()
                            records = zmq_helper.raw_event_records(payload)
                            if self.journal:
                                self.journal.append(records)

                            # 主题前缀让订阅端在 ZMQ 层丢弃绝大多数无关消息。
                            if ZMQ_TOPIC_PUBLISH_ENABLED:
                                for topic, normalized_payload, _ in records:
                                    await self.sock.send_multipart([topic, normalized_payload])
                            else:
                                await self.sock.send(payload)

                            self.stats["messages_forwarded"] += 1
                            self.stats["last_message_time"] = time.time()

                            # 每 10000 条消息打印一次统计
                            if self.stats["messages_forwarded"] % 10000 == 0:
                                self.log_stats()

                        except asyncio.TimeoutError:
                            logger.debug("接收超时，发送 ping 保持连接...")
                            await ws.ping()
                        except websockets.exceptions.ConnectionClosed as e:
                            self._last_disconnect_time = time.time()
                            if self.journal:
                                self.journal.start_gap(
                                    int((self.stats["last_message_time"] or time.time()) * 1000), "upstream_disconnect",
                                )
                            logger.warning(f"连接被远程关闭：{e.code} - {e.reason}")
                            # 1008 = 服务器拒绝多连接，需等待旧会话超时后再重连
                            if e.code == 1008:
                                wait = 60
                                logger.warning(
                                    f"收到 1008（单连接限制），等待 {wait}s 让旧会话超时..."
                                )
                                try:
                                    await asyncio.wait_for(
                                        self._shutdown_event.wait(), timeout=wait
                                    )
                                except asyncio.TimeoutError:
                                    pass
                            break

            except asyncio.CancelledError:
                logger.info("任务被取消")
                break
            except Exception as e:
                if self._last_disconnect_time is None:
                    self._last_disconnect_time = time.time()
                    if self.journal:
                        self.journal.start_gap(
                            int((self.stats["last_message_time"] or time.time()) * 1000), "forwarder_error",
                        )
                if not self._running:
                    break

                attempt += 1
                now_time = time.time()

                # 粗暴保护：1小时内重试次数太多就强制冷却
                if now_time - last_reset_time > 3600:
                    attempts_this_hour = 0
                    last_reset_time = now_time

                attempts_this_hour += 1
                if attempts_this_hour > MAX_ATTEMPTS_PER_HOUR:
                    logger.error(
                        f"1小时内重试次数超过 {MAX_ATTEMPTS_PER_HOUR}，"
                        f"强制冷却 10分钟..."
                    )
                    try:
                        await asyncio.wait_for(
                            self._shutdown_event.wait(),
                            timeout=600
                        )
                    except asyncio.TimeoutError:
                        pass
                    if not self._running:
                        break
                    attempts_this_hour = 0
                    continue

                # 指数退避计算
                delay = min(
                    INITIAL_RETRY_DELAY * (BACKOFF_MULTIPLIER ** (attempt - 1)),
                    MAX_RETRY_DELAY
                )

                logger.error(f"连接失败：{type(e).__name__} - {e}")
                logger.info(f"将在 {delay:.1f} 秒后重试 (第 {attempt} 次)...")

                try:
                    await asyncio.wait_for(
                        self._shutdown_event.wait(),
                        timeout=delay
                    )
                except asyncio.TimeoutError:
                    pass

                if not self._running:
                    break

    async def run(self):
        """主运行入口"""
        self.setup_zmq()

        # 设置信号处理（仅 Unix）
        if sys.platform != "win32":
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.add_signal_handler(
                    sig,
                    lambda s=sig: asyncio.create_task(self.handle_shutdown(s))
                )

        try:
            await self.connect_with_retry()
        finally:
            self.log_stats()
            self.cleanup()


async def main():
    """异步主函数"""
    forwarder = PumpStreamForwarder()

    try:
        await forwarder.run()
    except KeyboardInterrupt:
        logger.info("用户中断")
    except Exception as e:
        logger.error(f"严重错误导致程序退出：{e}")
        raise


if __name__ == "__main__":
    logger.info("Pump.fun 流转发程序启动（带指数退避重连）")
    logger.info(f"目标 WebSocket: {WS_URL}")
    logger.info(f"ZMQ 绑定地址: {BIND_ADDRESS}")
    logger.info("-" * 60)

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("程序已安全退出")

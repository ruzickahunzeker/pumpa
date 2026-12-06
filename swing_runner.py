#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
swing_main.py
波段交易信号系统主进程入口

启动方式：
  python3 swing_main.py
  # 或通过 supervisord 管理
"""

import asyncio
import logging
import signal
import sys

from swing.signal_detector import SignalDetector

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


async def main() -> None:
    detector = SignalDetector()

    loop = asyncio.get_running_loop()

    def _shutdown(signum, frame):
        logger.info("收到信号 %s，准备退出...", signum)
        asyncio.create_task(detector.stop())

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(detector.stop()))

    logger.info("Pump.fun 波段交易信号引擎启动")
    try:
        await detector.start()
    except asyncio.CancelledError:
        pass
    finally:
        logger.info("信号引擎已停止")


if __name__ == "__main__":
    asyncio.run(main())

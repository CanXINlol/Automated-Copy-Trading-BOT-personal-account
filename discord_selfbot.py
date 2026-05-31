"""
Discord Self-bot 监听器
用自己的账号 Token 监听频道，无需 Bot 权限
"""

import logging
import aiohttp
import asyncio
import json
from typing import Callable, Awaitable

log = logging.getLogger("selfbot")


class DiscordSelfBot:
    """
    用 HTTP Gateway（WebSocket）直接连接 Discord，
    监听指定频道的新消息
    """

    GATEWAY = "wss://gateway.discord.gg/?v=10&encoding=json"

    def __init__(
        self,
        token:       str,
        channel_ids: list[int],
        callback:    Callable[[str], Awaitable[None]],
    ):
        self.token       = token
        self.channel_ids = set(channel_ids)
        self.callback    = callback
        self._session_id = None
        self._heartbeat_interval = None

    async def start(self):
        async with aiohttp.ClientSession() as session:
            async with session.ws_connect(self.GATEWAY) as ws:
                log.info("已连接 Discord Gateway")
                await self._handle(ws)

    async def _handle(self, ws):
        async for msg in ws:
            if msg.type != aiohttp.WSMsgType.TEXT:
                continue

            data = json.loads(msg.data)
            op   = data.get("op")
            t    = data.get("t")
            d    = data.get("d") or {}

            # ── Op 10: Hello → 启动心跳 + 登录 ──────────────────
            if op == 10:
                self._heartbeat_interval = d["heartbeat_interval"] / 1000
                asyncio.create_task(self._heartbeat(ws))
                await self._identify(ws)

            # ── Op 11: Heartbeat ACK ──────────────────────────────
            elif op == 11:
                log.debug("♥ heartbeat ack")

            # ── Op 0: Dispatch ────────────────────────────────────
            elif op == 0:
                if t == "READY":
                    user = d.get("user", {})
                    log.info(f"已登录: {user.get('username')}#{user.get('discriminator')}")

                elif t == "MESSAGE_CREATE":
                    channel_id = int(d.get("channel_id", 0))
                    content    = d.get("content", "")
                    if channel_id in self.channel_ids and "仓位变动" in content:
                        author = d.get("author", {}).get("username", "?")
                        log.info(f"收到信号 [#{channel_id}] from {author}")
                        asyncio.create_task(self.callback(content))

    async def _identify(self, ws):
        payload = {
            "op": 2,
            "d": {
                "token":      self.token,
                "properties": {
                    "os":      "Windows",
                    "browser": "Chrome",
                    "device":  "",
                },
                "intents": 0,   # selfbot 不用声明 intents
            },
        }
        await ws.send_str(json.dumps(payload))
        log.info("Identify 已发送")

    async def _heartbeat(self, ws):
        while True:
            await asyncio.sleep(self._heartbeat_interval)
            await ws.send_str(json.dumps({"op": 1, "d": None}))
            log.debug("♥ heartbeat sent")

"""Base for tests that talk to the bot's web server over real HTTP on the loopback, as the ntfy app does."""
import asyncio
import json
import logging
import os
import socket
import tempfile
import unittest
from unittest.mock import patch

from aiohttp import TCPConnector, WSMsgType
from aiohttp.test_utils import TestClient, TestServer

import bot
import database

for noisy in ("aiohttp.access", "asyncio"):
    logging.getLogger(noisy).setLevel(logging.WARNING)


class Lines:
    """An open /json stream: next() returns the next event that is not in `skip`."""

    def __init__(self, response):
        self.response = response

    async def next(self, timeout=3, skip=("open", "keepalive")):
        while True:
            line = await asyncio.wait_for(self.response.content.readline(), timeout)
            if not line:
                raise EOFError
            event = json.loads(line)
            if event["event"] not in skip:
                return event

    async def nothing(self, seconds=0.2):
        """True if no message comes for a while."""
        try:
            await self.next(timeout=seconds)
        except asyncio.TimeoutError:
            return True
        return False


class HttpCase(unittest.IsolatedAsyncioTestCase):
    settings = {}

    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.start(patch.object(database, "DB_PATH", os.path.join(tmp.name, "http.db")),
                   patch.object(bot, "AUTH_TOKEN", None), patch.object(bot, "dc_bot_instance", None),
                   patch.object(bot, "web_server_loop", asyncio.get_running_loop()),
                   *(patch.object(bot, name, value) for name, value in self.settings.items()))
        database.init_db()
        self.forget()
        self.addCleanup(self.forget)
        self.client = TestClient(TestServer(bot.build_app()), connector=TCPConnector(limit=0))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    def forget(self):
        """The state that a restart of the process loses."""
        bot._rate_limits.clear()
        bot.listeners.clear()
        bot._stream_counts.clear()
        bot._stream_total = 0
        database._forget_subscribers()
        for name in ("_up_topics", "_up_new_by_ip", "_history_unsent"):
            if hasattr(bot, name):
                getattr(bot, name).clear()

    def start(self, *patches):
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    async def post(self, topic, body=b"m", ip="203.0.113.9", method="POST", **kw):
        headers = {"X-Forwarded-For": ip, **kw.pop("headers", {})}
        return await self.client.request(method, f"/{topic}", data=body, headers=headers, **kw)

    async def stream(self, topics, since=None, ip="198.51.100.7", headers=None):
        """Opens a stream and waits for its first line, after which it gets everything published."""
        params = {} if since is None else {"since": since}
        response = await self.client.get(f"/{topics}/json", params=params,
                                         headers={"X-Forwarded-For": ip, **(headers or {})})
        self.addCleanup(response.close)
        self.assertEqual(response.status, 200)
        lines = Lines(response)
        self.assertEqual((await lines.next(skip=()))["event"], "open")
        return lines

    async def poll(self, topics, since=None, ip="198.51.100.7"):
        params = {"poll": "1"} if since is None else {"poll": "1", "since": since}
        response = await self.client.get(f"/{topics}/json", params=params, headers={"X-Forwarded-For": ip})
        self.assertEqual(response.status, 200)
        events = [json.loads(line) for line in (await response.text()).splitlines()]
        return [event for event in events if event["event"] == "message"]

    async def until(self, condition, seconds=3):
        for _ in range(int(seconds * 100)):
            if condition():
                return
            await asyncio.sleep(0.01)
        self.fail("condition not reached")


class Frames(Lines):
    """An open /ws stream, read like Lines."""

    class Drop:
        def __init__(self, ws):
            self.ws = ws

        def close(self):
            """The network is gone: no close message."""
            self.ws._response.close()

    def __init__(self, ws):
        super().__init__(self.Drop(ws))
        self.ws = ws

    async def next(self, timeout=3, skip=("open",)):
        while True:
            message = await self.ws.receive(timeout=timeout)
            if message.type != WSMsgType.TEXT:
                raise EOFError(message)
            event = json.loads(message.data)
            if event["event"] not in skip:
                return event


class OverWebSocket:
    """Mixed into an HttpCase, runs its tests with /ws streams."""

    async def stream(self, topics, since=None, ip="198.51.100.7", headers=None, **options):
        ws = await self.client.ws_connect(f"/{topics}/ws", params={} if since is None else {"since": since},
                                          headers={"X-Forwarded-For": ip, **(headers or {})}, **options)
        self.addAsyncCleanup(ws.close)
        frames = Frames(ws)
        self.assertEqual((await frames.next(skip=()))["event"], "open")
        return frames


CLOSE_FRAME = b"\x88\x82\x00\x00\x00\x00\x03\xe8"  # masked, code 1000
PING_FRAME = b"\x89\x80\x00\x00\x00\x00"


async def silent_peer(server, path, websocket=False, version="1.1"):
    """A client that sends its request and then never reads."""
    sock = socket.socket()
    sock.setblocking(False)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
    loop = asyncio.get_running_loop()
    await loop.sock_connect(sock, (server.host, server.port))
    upgrade = ("Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n"
               "Sec-WebSocket-Key: MDEyMzQ1Njc4OWFiY2RlZg==\r\n") if websocket else ""
    await loop.sock_sendall(sock, f"GET {path} HTTP/{version}\r\nHost: x\r\n{upgrade}\r\n".encode())
    return sock

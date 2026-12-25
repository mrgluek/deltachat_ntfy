"""Base for tests that talk to the bot's web server over real HTTP on the loopback, as the ntfy app does."""
import asyncio
import json
import logging
import os
import tempfile
import unittest
from unittest.mock import patch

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
        self.client = TestClient(TestServer(bot.build_app()))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    def forget(self):
        """The state that a restart of the process loses."""
        bot._rate_limits.clear()
        bot.listeners.clear()
        bot._stream_counts.clear()
        bot._stream_total = 0
        database._forget_subscribers()
        for name in ("_up_topics", "_up_saved", "_up_new_by_ip", "_history_unsent"):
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

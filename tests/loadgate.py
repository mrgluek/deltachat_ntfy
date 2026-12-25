"""Load-gate harness: a generated dataset, a counting fake RPC and a counting database.

Used by test_load_gate.py (bounds that must hold) and bench_publish.py (before/after numbers).
It only touches interfaces that exist in old and new code, so the same run measures both."""
import asyncio
import collections
import inspect
import os
import tempfile
import threading
import time
from unittest.mock import AsyncMock, MagicMock, patch

import fakes

GONE = "Failed loading chat Chat#1 from database: Query returned no rows"


class FakeRpc:
    """Counts calls and the threads they came from. Chat ids exist on account 1 only."""

    def __init__(self, accounts=(1,), latency=0.0, kind="Single"):
        self.accounts = list(accounts)
        self.latency = latency
        self.kind = kind
        self.calls = collections.Counter()
        self.threads = collections.defaultdict(set)
        self._lock = threading.Lock()

    def _note(self, name):
        with self._lock:
            self.calls[name] += 1
            self.threads[name].add(threading.get_ident())
        if self.latency:
            time.sleep(self.latency)

    def get_all_account_ids(self):
        self._note("get_all_account_ids")
        return list(self.accounts)

    def get_basic_chat_info(self, acc_id, chat_id):
        self._note("get_basic_chat_info")
        if acc_id != self.accounts[0]:
            raise RuntimeError(GONE)
        return {"chat_type": self.kind}

    def send_msg(self, acc_id, chat_id, data):
        self._note("send_msg")
        return 1

    def __getattr__(self, name):  # any other RPC is counted and returns a mock
        if name.startswith("_"):
            raise AttributeError(name)
        def call(*a, **k):
            self._note(name)
            return MagicMock()
        return call


class Dataset:
    """A temp database with `subscriptions` rows: `big` chats on topic "big", the rest spread over
    topics of 10 chats each. Patches the bot module to use it, a counting _connect and the fake RPC."""

    def __init__(self, bot, database, big=300, subscriptions=1000, accounts=(1,), latency=0.0):
        self.bot, self.database = bot, database
        self.big, self.subscriptions = big, subscriptions
        self.rpc = FakeRpc(accounts, latency)
        self.connects = 0
        self._stack = []

    def __enter__(self):
        bot, database = self.bot, self.database
        self.tmp = tempfile.TemporaryDirectory()
        self._saved_path = database.DB_PATH
        database.DB_PATH = os.path.join(self.tmp.name, "load.db")
        database.init_db()
        # subscriptions know their account where the measured code stores one
        account = ({"acc_id": self.rpc.accounts[0]}
                   if "acc_id" in inspect.signature(database.subscribe).parameters else {})
        for chat in range(1, self.big + 1):
            database.subscribe(chat, "big", **account)
        for i in range(self.subscriptions - self.big):
            database.subscribe(10_000 + i, f"topic{i // 10}", **account)
        real_connect = database._connect

        def counting_connect(*a, **k):
            self.connects += 1
            return real_connect(*a, **k)

        from outbox import Outbox
        self.outbox = Outbox()  # not started: a send runs right away, in the publishing thread
        for p in (patch.object(database, "_connect", counting_connect),
                  patch.object(bot, "dc_bot_instance", MagicMock(rpc=self.rpc)),
                  patch.object(bot, "dc_accid", 1),
                  patch.object(bot, "dc_outbox", self.outbox),
                  patch.object(bot, "AUTH_TOKEN", None),
                  patch.object(bot, "RATE_LIMIT_MAX", 10 ** 9),
                  patch.object(bot, "TOPIC_RATE_MAX", 10 ** 9)):
            p.start()
            self._stack.append(p)
        bot._rate_limits.clear()
        if hasattr(bot, "forget_chat_route"):
            bot.forget_chat_route()
        return self

    def __exit__(self, *exc):
        for p in reversed(self._stack):
            p.stop()
        self.database.DB_PATH = self._saved_path
        if hasattr(self.database, "_forget_subscribers"):
            self.database._forget_subscribers()
        self.tmp.cleanup()

    _requests = 0

    def request(self, topic="big", body=b"disk full", remote=None):
        # a different client address each time: the per-IP limit is not what is measured here
        Dataset._requests += 1
        req = MagicMock(remote=remote or f"198.51.{(Dataset._requests // 250) % 250}.{Dataset._requests % 250 + 1}")
        req.headers = {}
        req.query = {}
        req.match_info = {"topic": topic}
        req.path = "/" + topic
        fakes.set_body(req, body)
        return req

    def reset_counters(self):
        self.rpc.calls.clear()
        self.rpc.threads.clear()
        self.connects = 0

    async def post(self, topic="big", **kw):
        return await self.bot.handle_ntfy_post(self.request(topic, **kw))

    async def post_measured(self, topic="big", **kw):
        """One POST: (response, cpu seconds, longest time the event loop was stalled, snapshot)."""
        self.reset_counters()
        gaps, stop = [], False

        async def ticker():
            last = time.perf_counter()
            while not stop:
                await asyncio.sleep(0.001)
                now = time.perf_counter()
                gaps.append(now - last)
                last = now

        task = asyncio.ensure_future(ticker())
        await asyncio.sleep(0.01)
        gaps.clear()
        cpu = time.process_time()
        wall = time.perf_counter()
        resp = await self.post(topic, **kw)
        cpu = time.process_time() - cpu
        wall = time.perf_counter() - wall
        await asyncio.sleep(0.01)
        stop = True
        await task
        snapshot = {"rpc": dict(self.rpc.calls), "connects": self.connects, "cpu": cpu, "wall": wall,
                    "max_stall": max(gaps) if gaps else 0.0, "threads": {k: set(v) for k, v in self.rpc.threads.items()}}
        return resp, snapshot

    # ---- streams (/<topics>/json) without a network: the handler writes into a list ----

    def fill_history(self, topics, rows, up=False):
        """`rows` notifications spread over `topics`, the newest now."""
        now = int(time.time())
        conn = self.database._connect()
        try:
            columns = "topic, title, message, priority, created_at" + (", up" if up else "")
            conn.executemany(f"INSERT INTO notifications ({columns}) VALUES (?, '', ?, 3, ?{', 1' if up else ''})",
                             [(topics[i % len(topics)], f"message {i}", now - (rows - i) // 4) for i in range(rows)])
            conn.commit()
        finally:
            conn.close()

    async def open_stream(self, topics, since=None, poll=False, remote=None):
        """Runs the handler of GET /<topics>/json. Returns (task, list of the lines written so far)."""
        req = self.request(",".join(topics), remote=remote)
        req.query = {**({"since": since} if since else {}), **({"poll": "1"} if poll else {})}
        req.writer.drain = AsyncMock()
        written = []

        async def write(data):
            written.extend(data.splitlines())
        response = MagicMock(prepare=AsyncMock(), write=write, write_eof=AsyncMock())
        with patch.object(self.bot.web, "StreamResponse", return_value=response):
            task = asyncio.ensure_future(self.bot.handle_ntfy_json(req))
            while not task.done() and not written:
                await asyncio.sleep(0)
        if poll:
            await task
        return task, written

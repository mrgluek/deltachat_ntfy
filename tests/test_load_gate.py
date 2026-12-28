"""Load gate for the HTTP publish path (owner rule 2026-11-20).

What runs how often: every POST to a topic (about 100 a day on de2 now; up to RATE_LIMIT_MAX per IP per
minute allowed) and every delivery (one outbox job per subscriber chat, 50 a minute). Production size
today: 80 subscriptions, 3 per topic; designed for 1,000 subscriptions and a topic with 300 chats.

These tests assert bounds on RPC calls, database connections, log lines and event-loop blocking per
POST and per delivery, with a generated dataset of 1,000 subscriptions. They fail on 1.7.2.
TestStreamLoad bounds the /json streams and UnifiedPush in the same way."""
import asyncio
import json
import logging
import sys
import os
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DB_PATH", "test_ntfy_loadgate.db")

import autopush
import bot
import database
import loadgate
from httpcase import HttpCase, OverWebSocket, silent_peer
from outbox import Outbox, PRIO_NORMAL


class TestPublishLoad(unittest.TestCase):
    def run_async(self, coro):
        return asyncio.run(coro)

    def test_warm_post_makes_no_chat_rpc_and_one_connection(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            async def scenario():
                first, _ = await data.post_measured()   # cold: fills the route and subscriber caches
                second, warm = await data.post_measured()
                return first, second, warm
            first, second, warm = self.run_async(scenario())
            self.assertEqual((first.status, second.status), (200, 200))
            self.assertEqual(warm["rpc"].get("get_basic_chat_info", 0), 0)
            self.assertEqual(warm["rpc"].get("get_all_account_ids", 0), 0)
            self.assertEqual(warm["rpc"].get("send_msg"), 300)  # one send per delivery, nothing else
            self.assertLessEqual(warm["connects"], 1)

    def test_cold_post_rpc_is_one_lookup_per_subscriber(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            _, cold = self.run_async(data.post_measured())
            self.assertEqual(cold["rpc"].get("get_basic_chat_info"), 300)  # 1 account: 1 each, once
            self.assertEqual(cold["rpc"].get("get_all_account_ids", 0), 0)  # each subscription knows its account

    def test_two_accounts_cold_cost_is_bounded_and_warm_is_free(self):
        with loadgate.Dataset(bot, database, big=100, subscriptions=1000, accounts=(2, 1)) as data:
            async def scenario():
                _, cold = await data.post_measured()
                _, warm = await data.post_measured()
                return cold, warm
            cold, warm = self.run_async(scenario())
            self.assertEqual(cold["rpc"]["get_basic_chat_info"], 100)  # the chat's own account only
            self.assertEqual(warm["rpc"].get("get_basic_chat_info", 0), 0)

    def test_fan_out_does_not_run_on_the_event_loop(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            loop_thread = []

            async def scenario():
                loop_thread.append(threading.get_ident())
                return await data.post_measured()
            _, snap = self.run_async(scenario())
            for call in ("get_basic_chat_info", "send_msg"):
                self.assertNotIn(loop_thread[0], snap["threads"][call], call)

    def test_event_loop_is_not_stalled_by_a_cold_fan_out(self):
        # 300 chat lookups of 2 ms each: 0.6 s of blocking if they ran on the loop
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000, latency=0.002) as data:
            _, snap = self.run_async(data.post_measured())
            self.assertLess(snap["max_stall"], 0.2)

    def test_one_notification_text_per_kind_not_per_subscriber(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            real = bot.format_notification
            with patch.object(bot, "format_notification", wraps=real) as fmt:
                self.run_async(data.post())
            self.assertLessEqual(fmt.call_count, 2)

    def test_log_lines_per_post_do_not_grow_with_subscribers(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            with self.assertLogs("ntfy_bot", level="INFO") as logs:
                self.run_async(data.post())
            self.assertLessEqual(len(logs.output), 3)

    def test_topic_names_are_not_logged(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            with self.assertLogs("ntfy_bot", level="INFO") as logs:
                self.run_async(data.post())
            self.assertNotIn("big", "\n".join(logs.output))

    def test_gone_chat_is_not_looked_up_again_on_every_post(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10, accounts=(1,)) as data:
            def gone(acc_id, chat_id):
                data.rpc._note("get_basic_chat_info")
                raise RuntimeError(loadgate.GONE)
            data.rpc.get_basic_chat_info = gone
            async def scenario():
                await data.post()
                data.reset_counters()
                await data.post()
            self.run_async(scenario())
            self.assertEqual(data.rpc.calls.get("get_basic_chat_info", 0), 0)

    def test_subscriber_change_is_seen_by_the_next_post(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            async def scenario():
                await data.post()
                database.subscribe(777, "big")
                data.reset_counters()
                await data.post()
            self.run_async(scenario())
            self.assertEqual(data.rpc.calls["send_msg"], 4)


class TestStreamLoad(unittest.TestCase):
    """Streams and UnifiedPush. Sizes: 500 streams (MAX_STREAMS_TOTAL), 150 topics in one
    (SUBSCRIBE_TOPICS_MAX), 2,000 registered topics (UP_TOPICS_MAX), 20,000 stored notifications."""

    def setUp(self):
        self.up = [f"up{i:012}" for i in range(2000)]
        for name, value in (("UNIFIEDPUSH_ENABLED", True), ("MAX_STREAMS_TOTAL", 10 ** 6),
                            ("MAX_STREAMS_PER_IP", 10 ** 6), ("UP_NEW_TOPICS_PER_IP_DAY", 10 ** 6), ("UP_TOPICS_PER_IP", 10 ** 6)):
            p = patch.object(bot, name, value, create=True)
            p.start()
            self.addCleanup(p.stop)
        self.forget()
        self.addCleanup(self.forget)

    def forget(self):
        for state in ("listeners", "_stream_counts", "_up_topics", "_up_new_by_ip"):
            getattr(bot, state, {}).clear()
        bot._stream_total = 0

    def register(self, topics):
        now = int(time.time())
        owners = {topic: f"owner{i // 10}" for i, topic in enumerate(topics)}
        database.up_topics_save({topic: (now, owner) for topic, owner in owners.items()})
        bot._up_topics.update((topic, bot.UpTopic(now, owner, saved=now)) for topic, owner in owners.items())

    def test_a_push_is_one_transaction_and_one_json_line_for_500_streams(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            self.register(self.up)
            for i in range(500):  # 20 topics each, all of them the first one
                stream = bot.Stream("ip")
                for topic in [self.up[0]] + self.up[1 + i:20 + i]:
                    bot.listeners.setdefault(topic, []).append(stream)

            async def scenario():
                with patch.object(bot, "web_server_loop", asyncio.get_running_loop()), \
                        patch.object(database, "get_subscribers") as subscribers, \
                        patch.object(bot.json, "dumps", wraps=json.dumps) as dumps:
                    response, snap = await data.post_measured(self.up[0], body=b"\xff" * 4096)
                    return response, snap, subscribers.call_count, dumps.call_count
            response, snap, subscribers, dumps = asyncio.run(scenario())
            self.assertEqual(response.status, 200)
            self.assertEqual((snap["connects"], snap["rpc"], subscribers), (1, {}, 0))
            self.assertLessEqual(dumps, 2)  # the line for the streams and the reply
            self.assertEqual(data.outbox.waiting_total(), 0)
            self.assertEqual({s.q.qsize() for s in bot.listeners[self.up[0]]}, {1})
            self.assertLess(snap["max_stall"], 0.2)

    def test_refused_pushes_do_not_touch_the_database(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            async def scenario():
                return {(await data.post(topic)).status for topic in self.up[:200]}
            self.assertEqual(asyncio.run(scenario()), {507})
            self.assertEqual(data.connects, 0)

    def test_150_topics_over_a_full_history_are_one_query(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            topics = [f"t{i}" for i in range(400)]
            data.fill_history(topics, 20000)
            data.reset_counters()

            async def scenario():
                _, catch_up = await data.open_stream(topics[:150], since=f"m19000t{int(time.time()) - 240}", poll=True)
                connects = data.connects
                _, everything = await data.open_stream(topics[:150], since="all", poll=True)
                return catch_up, connects, everything
            catch_up, connects, everything = asyncio.run(scenario())
            self.assertEqual(connects, 1)
            self.assertEqual(len(catch_up), 1 + sum(1 for i in range(19000, 20000) if i % 400 < 150))
            self.assertEqual(len(everything), 1 + database.HISTORY_MAX_ROWS)

    def steps(self, topics, since):
        """(rows, thousands of SQLite instructions) of one catch-up."""
        ticks, real = [], database._connect

        def counting():
            conn = real()
            conn.set_progress_handler(lambda: ticks.append(1), 1000)
            return conn
        with patch.object(database, "_connect", counting):
            rows = database.get_messages_since_multi(topics, since)
        return len(rows), len(ticks)

    def test_a_catch_up_costs_what_was_asked_for_not_what_is_stored(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            now = int(time.time())
            data.fill_history([f"t{i}" for i in range(400)], 20000)
            data.fill_history(self.up[:400], 5000, up=True)
            for since in (("after", 100, now - 18 * 3600), ("after", 0, 0), ("time", 0), ("id", 0)):  # old markers
                rows, steps = self.steps([f"quiet{i}" for i in range(20)], since)
                self.assertEqual(rows, 0)
                self.assertLess(steps, 10, since)
                rows, steps = self.steps(["t1", "t2"], since)  # two topics of 800
                self.assertGreater(rows, 90)
                self.assertLess(steps, 20, since)

    def test_500_phones_reconnecting_cost_one_query_each(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            self.register(self.up)
            data.fill_history(self.up, 5000, up=True)
            since = f"m5000t{int(time.time())}"

            async def scenario():
                data.reset_counters()
                opened = [await data.open_stream(self.up[i:i + 20], since=since) for i in range(500)]
                connects = data.connects
                for task, _ in opened:
                    task.cancel()
                await asyncio.gather(*(task for task, _ in opened))
                return connects
            self.assertEqual(asyncio.run(scenario()), 500)
            self.assertEqual((data.rpc.calls, bot.listeners), ({}, {}))

    def test_registering_150_topics_is_one_transaction(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            async def scenario():
                await data.open_stream(self.up[:150], since="none", poll=True)
                first = data.connects
                await data.open_stream(self.up[:150], since="none", poll=True)
                return first, data.connects
            self.assertEqual(asyncio.run(scenario()), (1, 1))  # known topics: nothing to write
            self.assertEqual(len(database.up_topics_load()), 150)

    def test_making_room_in_a_full_registry_is_one_transaction_and_one_pass_over_it(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            self.register(self.up)
            heavy = self.up[:400]
            for topic in heavy:
                bot._up_topics[topic].owner = "heavy"
            newcomers = [f"upNEW{i:09}" for i in range(150)]

            async def scenario():
                data.reset_counters()
                with patch.object(bot, "_UpRoom", wraps=bot._UpRoom) as room:
                    started = time.perf_counter()
                    await data.open_stream(newcomers, since="none", poll=True)
                    return room.call_count, time.perf_counter() - started
            sorts, seconds = asyncio.run(scenario())
            self.assertEqual((data.connects, sorts), (1, 1))
            self.assertLess(seconds, 0.2)
            self.assertEqual(len(bot._up_topics), 2000)
            self.assertTrue(set(newcomers) <= set(bot._up_topics))
            self.assertEqual(sum(topic in bot._up_topics for topic in heavy), 250)  # all room from the heaviest

    def test_a_matrix_push_is_one_transaction_and_the_refused_ones_none(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data, \
                patch.object(bot, "_public_url_cache", (time.monotonic(), "https://push.example.org")):
            self.register(self.up)

            async def notify(topic, host="push.example.org"):
                body = json.dumps({"notification": {"devices": [{"pushkey": f"https://{host}/{topic}?up=1"}]}}).encode()
                request = data.request("", body=body)
                request.method = "POST"
                return (await bot.handle_matrix_gateway(request)).status

            async def scenario():
                data.reset_counters()
                accepted = {await notify(topic) for topic in self.up[:200]}
                connects = data.connects
                refused = {await notify(f"upNOBODY{i:06}") for i in range(200)}
                refused |= {await notify(topic, "other.example.org") for topic in self.up[:200]}
                return accepted, connects, refused, data.connects
            self.assertEqual(asyncio.run(scenario()), ({200}, 200, {507, 200}, 200))
            self.assertEqual((data.rpc.calls, data.outbox.waiting_total()), ({}, 0))

    def test_the_hourly_pass_is_one_transaction_for_2000_topics(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            self.register(self.up)
            for topic in self.up:
                bot._up_topics[topic].saved -= 7 * 3600
                bot.listeners[topic] = [None]
            data.reset_counters()
            bot.up_housekeeping()
            self.assertEqual(data.connects, 1)
            bot.up_housekeeping()
            self.assertEqual(data.connects, 1)

    def test_idle_streams_do_not_touch_the_database(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            async def scenario():
                with patch.object(bot, "STREAM_KEEPALIVE_SECONDS", 0.05):
                    opened = [await data.open_stream([f"t{i}"], since="none") for i in range(100)]
                    data.reset_counters()
                    while min(len(written) for _, written in opened) < 11:  # "open" and 10 keepalives
                        await asyncio.sleep(0.02)
                    for task, _ in opened:
                        task.cancel()
                    await asyncio.gather(*(task for task, _ in opened))
            asyncio.run(scenario())
            self.assertEqual((data.connects, data.rpc.calls), (0, {}))

    def test_history_trim_with_full_push_storage(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            data.fill_history(self.up, 5100, up=True)
            data.reset_counters()
            with patch.object(database, "_inserts_since_trim", database.HISTORY_TRIM_EVERY):
                started = time.process_time()
                database.add_notification(self.up[0], "", "x", 0, up=True, keep=100)
                self.assertLess(time.process_time() - started, 0.5)
            self.assertEqual((data.connects, database.get_pushes_last_24h()), (1, database.UP_HISTORY_MAX_ROWS))


class TestFiveHundredConnections(OverWebSocket, HttpCase):
    """500 real connections (MAX_STREAMS_TOTAL) to the web server in this process."""

    settings = {"UNIFIEDPUSH_ENABLED": True, "_LEGACY_UP_SHAPED": frozenset()}
    PEERS = 500

    async def asyncSetUp(self):
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != resource.RLIM_INFINITY and soft < 4096:
            resource.setrlimit(resource.RLIMIT_NOFILE, (4096 if hard == resource.RLIM_INFINITY else min(4096, hard), hard))
            self.addCleanup(resource.setrlimit, resource.RLIMIT_NOFILE, (soft, hard))
        await super().asyncSetUp()
        self.connects, real = 0, database._connect

        def counting(*a, **k):
            self.connects += 1
            return real(*a, **k)
        self.start(patch.object(database, "_connect", counting))

    def address(self, i):
        return f"198.51.{i // 250}.{i % 250 + 1}"

    async def open_all(self, topics):
        return [await self.stream(topics(i), "none", ip=self.address(i)) for i in range(self.PEERS)]

    async def test_one_push_to_500_websockets_is_one_transaction_and_one_json_line(self):
        topic = "upAbCd1234EfGh"
        frames = await self.open_all(lambda i: f"{topic},own{i}")
        self.connects = 0
        with patch.object(bot.json, "dumps", wraps=json.dumps) as dumps:
            self.assertEqual((await self.post(topic, b"\xff" * 4096)).status, 200)
            for stream in frames:
                self.assertEqual((await stream.next())["topic"], topic)
        self.assertEqual(self.connects, 1)
        self.assertLessEqual(dumps.call_count, 2)

    async def test_500_idle_websockets_do_not_touch_the_database(self):
        pings, real = [], bot.WebSocketFrames.keepalive

        async def counting(channel, topics):
            pings.append(self.connects)
            await real(channel, topics)
        with patch.object(bot, "STREAM_KEEPALIVE_SECONDS", 1), patch.object(bot, "STREAM_CHECK_SECONDS", 0.2), \
                patch.object(bot.WebSocketFrames, "keepalive", counting):
            readers = []
            for i in range(self.PEERS):  # the client answers pings while it reads
                stream = await self.stream(f"t{i}", "none", ip=self.address(i))
                readers.append(asyncio.ensure_future(stream.next(timeout=60)))
            self.connects = 0
            pings.clear()
            await self.until(lambda: len(pings) >= 3 * self.PEERS, seconds=30)
            self.assertEqual((set(pings), self.connects, len(bot.listeners)), ({0}, 0, self.PEERS))
            for reader in readers:
                reader.cancel()
            await asyncio.gather(*readers, return_exceptions=True)

    async def test_500_peers_that_do_not_read_are_all_let_go(self):
        server = self.client.server
        with patch.object(bot, "STREAM_WRITE_TIMEOUT", 0.5, create=True), patch.object(bot, "MAX_STREAMS_PER_IP", self.PEERS), \
                patch.object(bot, "check_rate_limit", return_value=True):
            for i in range(self.PEERS):
                sock = await silent_peer(server, "/news/ws" if i % 2 else "/news/json", websocket=bool(i % 2))
                self.addCleanup(sock.close)
            await self.until(lambda: len(bot.listeners.get("news", ())) == self.PEERS, seconds=20)
            streams, most = list(bot.listeners["news"]), 0
            for i in range(200):
                await asyncio.to_thread(bot.store_and_push, "news", "", "x" * 60000, 3)
                most = max(most, *(stream.queued_bytes for stream in streams))
                if not bot.listeners:
                    break
            await self.until(lambda: not bot.listeners and not server.handler.connections, seconds=20)
        self.assertLessEqual(most, bot.STREAM_QUEUE_MAX_BYTES)
        self.assertEqual(bot._stream_total, 0)


class TestWebPushLoad(HttpCase):
    """Web Push for Sunup at its caps: 500 devices (MAX_STREAMS_TOTAL, AP_CLIENTS_MAX) with 10,000 channels."""

    settings = {"AUTOPUSH_ENABLED": True, "ap_server": None, "ap_counts": None, "_public_url_cache": (0.0, None)}
    DEVICES, CHANNELS = 500, 20

    async def asyncSetUp(self):
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        if soft != resource.RLIM_INFINITY and soft < 4096:
            resource.setrlimit(resource.RLIMIT_NOFILE, (4096 if hard == resource.RLIM_INFINITY else min(4096, hard), hard))
            self.addCleanup(resource.setrlimit, resource.RLIMIT_NOFILE, (soft, hard))
        await super().asyncSetUp()
        database.set_config("bot_url", "https://push.example.org")
        now = int(time.time())
        conn = database._connect()
        try:
            conn.executemany("INSERT INTO ap_clients (uaid_hash, created_at, last_seen, owner) VALUES (?, ?, ?, ?)",
                             [(autopush.digest(self.uaid(i)), now, now, f"owner{i // 10}") for i in range(self.DEVICES)])
            conn.executemany("INSERT INTO ap_channels VALUES (?, ?, ?, NULL, ?)",
                             [(autopush.digest(self.token(i, c)), autopush.digest(self.uaid(i)), f"app{c}", now)
                              for i in range(self.DEVICES) for c in range(self.CHANNELS)])
            conn.commit()
        finally:
            conn.close()
        bot.load_autopush()
        self.server = bot.ap_server
        self.sockets, self.readers = [], []
        await self.server.lane.flush()
        self.connects, real = 0, database._connect

        def counting(*a, **k):
            self.connects += 1
            return real(*a, **k)
        self.start(patch.object(database, "_connect", counting))
        self.rpc = MagicMock()
        self.start(patch.object(bot, "dc_bot_instance", self.rpc))
        self.addAsyncCleanup(self.close_all)

    async def close_all(self):
        for reader in self.readers:
            reader.cancel()
        await asyncio.gather(*self.readers, return_exceptions=True)
        await asyncio.gather(*(ws.close() for ws in self.sockets))
        await self.until(lambda: not self.server.connections, 10)
        await self.server.lane.flush()

    def uaid(self, i):
        return f"{i:032x}"

    def token(self, device, channel=0):
        return f"token-{device}-{channel}"

    async def connect(self, i):
        """A known device; returns the socket after the answer to its hello."""
        ws = await self.client.ws_connect("/", headers={"X-Forwarded-For": f"198.51.{i // 250}.{i % 250 + 1}"})
        self.sockets.append(ws)
        await ws.send_str('{"messageType":"hello","uaid":"%s"}' % self.uaid(i))
        self.assertEqual((await ws.receive_json(timeout=10))["uaid"], self.uaid(i))
        return ws

    async def connect_all(self, count):
        sockets = [await self.connect(i) for i in range(count)]
        await self.server.lane.flush()
        return sockets

    def read_all(self, sockets, got):
        async def read(ws):
            async for message in ws:
                got.append(message.data)
        self.readers += [asyncio.ensure_future(read(ws)) for ws in sockets]

    def push(self, device, channel=0, ttl="60"):
        sender = f"203.0.{device // 250}.{device % 250 + 1}"
        return self.client.post(f"/wpush/v1/{self.token(device, channel)}", data=b"x" * 3000,
                                headers={"TTL": ttl, "Content-Encoding": "aes128gcm", "X-Forwarded-For": sender})

    def counted(self, *names):
        """Counts the calls of database functions by name."""
        mocks = {}
        for name in names:
            p = patch.object(database, name, wraps=getattr(database, name))
            mocks[name] = p.start()
            self.addCleanup(p.stop)
        return mocks

    WRITES = ("ap_save_channel", "ap_delete_channel", "ap_delete_clients", "ap_save_seen", "ap_store", "ap_remove")

    async def test_500_devices_reconnecting_cost_one_query_each_and_no_write(self):
        calls = self.counted("ap_pending", *self.WRITES)
        await self.connect_all(self.DEVICES)
        self.assertEqual(calls["ap_pending"].call_count, self.DEVICES)
        self.assertEqual(sum(calls[name].call_count for name in self.WRITES), 0)
        self.assertLessEqual(self.connects, self.DEVICES + 2)  # the flush here and one read of the address
        self.assertEqual(self.rpc.mock_calls, [])

    async def test_a_push_with_500_connections_and_10000_channels_is_one_transaction(self):
        sockets = await self.connect_all(self.DEVICES)
        self.assertEqual(len(self.server.channels), 10000)
        self.connects = 0
        self.assertEqual((await self.push(499, 19)).status, 201)
        self.assertEqual((await sockets[499].receive_json(timeout=5))["channelID"], "app19")
        self.assertEqual((self.connects, self.rpc.mock_calls), (1, []))
        self.connects = 0
        refused = await asyncio.gather(*(self.client.post("/wpush/v1/nothing", data=b"x",
                                                          headers={"TTL": "0"}) for _ in range(100)))
        self.assertEqual(({r.status for r in refused}, self.connects), ({410}, 0))
        self.assertEqual((await self.push(1, ttl="0")).status, 201)
        self.assertEqual(self.connects, 0)

    async def test_idle_devices_do_not_touch_the_database(self):
        self.server.ping_seconds = 0.5
        got = []
        for i in range(self.DEVICES):
            self.read_all([await self.connect(i)], got)  # reading at once, so that pings are answered
        await self.server.lane.flush()
        self.connects = 0
        await asyncio.sleep(1.6)  # three keepalive checks
        self.assertEqual((self.connects, len(self.server.connections), self.rpc.mock_calls), (0, self.DEVICES, []))

    async def test_200_acks_in_a_second_are_at_most_two_transactions(self):
        sockets = await self.connect_all(20)
        pushes = await asyncio.gather(*(self.push(i, c) for i in range(20) for c in range(10)))
        self.assertEqual({r.status for r in pushes}, {201})
        messages = [(ws, await ws.receive_json(timeout=5)) for ws in sockets for _ in range(10)]
        self.connects = 0
        calls = self.counted("ap_remove")
        for ws, message in messages:
            await ws.send_json({"messageType": "ack", "updates": [
                {"channelID": message["channelID"], "version": message["version"]}]})
        await self.until(lambda: calls["ap_remove"].call_count == 200, 5)
        self.assertLessEqual(self.connects, 2)

    async def test_20_registrations_in_a_row_are_at_most_three_transactions(self):
        ws = await self.connect(0)
        await self.server.lane.flush()
        self.connects = 0
        for i in range(20):
            await ws.send_str('{"messageType":"register","channelID":"new%d"}' % i)
        self.assertEqual([(await ws.receive_json(timeout=5))["channelID"] for _ in range(20)],
                         [f"new{i}" for i in range(20)])
        self.assertLessEqual(self.connects, 3)

    async def test_a_backlog_is_held_one_batch_per_connection(self):
        conn = database._connect()
        try:
            conn.executemany(
                "INSERT INTO ap_messages (id, uaid_hash, channel_id, data, headers, expires_at) "
                "VALUES (?, ?, 'app0', ?, '{\"encoding\": \"aes128gcm\"}', ?)",
                [(f"m{i}", autopush.digest(self.uaid(i % 20)), b"x" * 3000, int(time.time()) + 600)
                 for i in range(2000)])
            conn.commit()
        finally:
            conn.close()
        self.connects = 0
        sockets = await self.connect_all(20)
        for ws in sockets:
            for _ in range(autopush.BATCH):
                await ws.receive_json(timeout=5)
        self.assertEqual({(len(c.batch), len(c.sent), len(c.queue)) for c in self.server.connections},
                         {(autopush.BATCH, autopush.BATCH, 0)})
        self.assertLessEqual(self.connects, 20 + 2)

    async def test_the_hourly_pass_and_making_room_are_one_transaction(self):
        for device in self.server.devices.values():
            device.saved -= 7 * 3600
        self.connects = 0
        self.server.housekeeping()
        await self.server.lane.flush()
        self.assertLessEqual(self.connects, 2)  # the pass and the flush here
        ws = await self.connect(0)
        for device in list(self.server.devices.values()):
            device.owner, device.pushed = "heavy", True
        self.server.devices.pop(autopush.digest(self.uaid(0))).connection = None  # a newcomer in its place
        connection = next(iter(self.server.connections))
        connection.device = autopush.Device("newcomer", int(time.time()), "someone")
        connection.device.connection = connection
        self.server.clients_max = len(self.server.devices)
        await self.server.lane.flush()
        self.connects = 0
        with patch.object(self.server, "_victim", wraps=self.server._victim) as victim:
            started = time.process_time()
            await ws.send_str('{"messageType":"register","channelID":"first"}')
            self.assertEqual((await ws.receive_json(timeout=5))["status"], 200)
            self.assertLess(time.process_time() - started, 0.2)
        self.assertEqual((victim.call_count, self.connects), (1, 1))
        self.assertEqual(len(self.server.devices), self.server.clients_max)


class TestOutboxLoad(unittest.TestCase):
    def test_submit_does_not_scan_the_queue(self):
        class CountingList(list):
            scans = 0

            def __iter__(self):
                CountingList.scans += 1
                return super().__iter__()

        ob = Outbox(rate_per_minute=60, burst=1000)
        ob._thread = object()  # queue without a worker
        ob._heap = CountingList()
        for i in range(240):
            ob.submit(lambda: None, priority=PRIO_NORMAL, source=f"ip:{i % 7}")
        self.assertEqual(CountingList.scans, 0)
        self.assertEqual(ob.waiting_total(), 240)


if __name__ == "__main__":
    unittest.main()

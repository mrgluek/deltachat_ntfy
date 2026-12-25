"""JSON streams as the ntfy app uses them: several topics in one request, `since` ids, no gaps."""
import asyncio
import json
import os
import re
import sqlite3
import sys
import threading
import time
import unittest
from unittest.mock import patch

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DB_PATH", "test_ntfy_streams.db")

import bot
import database
from httpcase import HttpCase


def texts(events):
    return [event["message"] for event in events]


class TestIds(HttpCase):
    async def test_the_id_is_the_same_live_in_the_history_and_in_the_reply(self):
        stream = await self.stream("news")
        reply = await (await self.post("news", b"hello")).json()
        live = await stream.next()
        (stored,) = await self.poll("news", "all")
        self.assertEqual({reply["id"], live["id"], stored["id"]}, {live["id"]})
        self.assertEqual((reply["time"], live["time"]), (stored["time"], stored["time"]))
        self.assertRegex(live["id"], r"^m\d+t\d+$")

    async def test_the_topic_page_has_the_same_ids(self):
        reply = await (await self.post("news", b"hello")).json()
        page = await (await self.client.get("/news")).text()
        self.assertIn(f'id="notif-{reply["id"]}"', page)
        self.assertIn(f"copyNotif('{reply['id']}')", page)
        self.assertNotIn("parseInt(idStr)", page)

    async def test_a_message_from_delta_chat_has_a_stored_id_too(self):
        stream = await self.stream("news")
        with patch.object(bot, "_dc_send_msg_with_stats"):
            await asyncio.to_thread(bot._publish_from_chat, None, 1, "news", "from chat", 10, title="T")
        live = await stream.next()
        self.assertEqual([live], await self.poll("news", "all"))


class TestSince(HttpCase):
    async def publish(self, *messages, topic="news"):
        return [(await (await self.post(topic, m.encode())).json())["id"] for m in messages]

    async def test_none_sends_no_history(self):
        await self.publish("old")
        stream = await self.stream("news", "none")
        self.assertTrue(await stream.nothing())
        await self.publish("new")
        self.assertEqual((await stream.next())["message"], "new")

    async def test_without_since_a_stream_has_no_history_and_a_poll_has_all(self):
        await self.publish("a", "b")
        self.assertTrue(await (await self.stream("news")).nothing())
        self.assertEqual(texts(await self.poll("news")), ["a", "b"])

    async def test_other_values_work_as_before(self):
        await self.publish("a", "b")
        now = int(time.time())
        for since in ("all", "0", "10m", "1h", str(now - 60), f"ntfy-{(now - 60) * 1000}", "what?", "9" * 40):
            self.assertEqual(texts(await self.poll("news", since)), ["a", "b"], since)
        self.assertEqual(texts(await self.poll("news", "1")), ["b"])       # row number, the id before 1.9.1
        self.assertEqual(texts(await self.poll("news", "999999")), [])
        self.assertEqual(texts(await self.poll("news", f"ntfy-{(now + 60) * 1000}")), [])

    async def test_a_reconnect_gets_what_was_missed_once_each_over_several_topics(self):
        ids = []
        for i, topic in enumerate(("a", "b", "a", "b", "a"), 1):
            ids += await self.publish(str(i), topic=topic)
        stream = await self.stream("a,b", ids[2])
        missed = [await stream.next(), await stream.next()]
        self.assertEqual([(m["message"], m["topic"]) for m in missed], [("4", "b"), ("5", "a")])
        self.assertTrue(await stream.nothing())

    async def test_an_id_from_before_a_restored_backup_loses_nothing(self):
        # the restored database counts from a lower row number than the phone has seen
        await self.publish("new 1", "new 2")
        seen = f"m5000t{int(time.time()) - 5}"
        self.assertEqual(texts(await self.poll("news", seen)), ["new 1", "new 2"])

    async def test_a_clock_that_was_set_back_loses_nothing(self):
        (first,) = await self.publish("a")
        with patch.object(database.time, "time", return_value=time.time() - 30):
            await self.publish("b")
        self.assertEqual(texts(await self.poll("news", first)), ["b"])

    def test_parse_since(self):
        cases = {"none": ("none",), "all": ("all",), "m12t1700000000": ("after", 12, 1700000000),
                 "42": ("id", 42), "1700000000": ("time", 1700000000), "ntfy-1700000000123": ("time", 1700000000),
                 "m12": ("all",), "m1t2x": ("all",), "ntfy-compat": ("all",),
                 "t1700000000x0a1b2c3d": ("time", 1700000000), "t1700000000": ("all",)}
        for value, expected in cases.items():
            self.assertEqual(database.parse_since(value), expected, value)
        self.assertEqual(database.parse_since("", default="none"), ("none",))
        self.assertEqual(database.parse_since(None, default="all"), ("all",))


class TestSeveralTopics(HttpCase):
    async def test_every_message_names_its_topic_and_open_names_the_request(self):
        response = await self.client.get("/a,b/json")
        self.addCleanup(response.close)
        self.assertEqual(json.loads(await response.content.readline())["topic"], "a,b")
        await self.post("b", b"one")
        self.assertEqual(json.loads(await response.content.readline())["topic"], "b")

    async def test_a_repeated_topic_counts_once(self):
        stream = await self.stream("a,a,a")
        await self.post("a", b"one")
        await stream.next()
        self.assertTrue(await stream.nothing())

    async def test_bad_requests_are_refused_before_the_response_starts(self):
        for topics, status in ((",".join(f"t{i}" for i in range(151)), 400), ("a,b%20c", 404), ("a,,b", 404)):
            self.assertEqual((await self.client.get(f"/{topics}/json")).status, status)
        self.assertEqual((bot.listeners, bot._stream_total), ({}, 0))

    async def test_a_closed_stream_leaves_every_topic_and_frees_its_slot(self):
        with patch.object(bot, "STREAM_CHECK_SECONDS", 0.05):
            stream = await self.stream("a,b,c")
            self.assertEqual(sorted(bot.listeners), ["a", "b", "c"])
            stream.response.close()
            await self.until(lambda: not bot.listeners)
        self.assertEqual(bot._stream_total, 0)


class TestNothingIsLost(HttpCase):
    async def test_a_message_published_while_the_history_is_read_comes_once(self):
        await self.post("news", b"old")
        reading, go_on = threading.Event(), threading.Event()
        name = "get_messages_since_multi" if hasattr(database, "get_messages_since_multi") else "get_messages_since"
        real = getattr(database, name)

        for before_the_query in (True, False):
            text = f"in between {before_the_query}"
            reading.clear(), go_on.clear()

            def slow(*a, **k):
                rows = None if before_the_query else real(*a, **k)
                reading.set()
                go_on.wait(5)
                return real(*a, **k) if before_the_query else rows

            with patch.object(database, name, slow):
                opening = asyncio.ensure_future(self.stream("news", "all"))
                await self.until(reading.is_set)
                await self.post("news", text.encode())
                go_on.set()
                stream = await opening
            got = [(await stream.next())["message"]]
            while got[-1] != text:
                got.append((await stream.next())["message"])
            self.assertEqual(got.count(text), 1)
            self.assertTrue(await stream.nothing())

    async def test_row_order_and_stream_order_are_the_same(self):
        # Otherwise a client that got the later message first and reconnects with its id misses the other
        stream = await self.stream("news")

        def publish(n):
            for i in range(20):
                bot.store_and_push("news", "", f"{n}-{i}", 3)
        await asyncio.gather(*(asyncio.to_thread(publish, n) for n in range(4)))
        rows = [int(re.match(r"m(\d+)t", (await stream.next())["id"])[1]) for _ in range(80)]
        self.assertEqual(rows, sorted(rows))

    async def test_an_alert_is_not_crowded_out_by_pushes(self):
        topics = [f"upAAAABBBB{i:04}" for i in range(12)]
        last = database.message_id(*database.add_notification("alerts", "", "seen", 3))
        database.add_notification("alerts", "", "DISK FULL", 3)
        for i in range(1100):
            database.add_notification(topics[i % 12], "", f"push {i}", 0, up=True)
        got = await self.poll(",".join(["alerts"] + topics), last)
        self.assertEqual(got[0]["message"], "DISK FULL")
        self.assertEqual([m["message"] for m in got[1:]], [f"push {i}" for i in range(101, 1100)])

    def test_each_kind_has_half_of_the_limit_and_gets_what_the_other_leaves(self):
        for i in range(20):
            database.add_notification("news", "", f"n{i}", 3)
            database.add_notification("upAAAABBBBCCCC", "", f"p{i}", 0, up=True)

        def newest(limit, *topics):
            rows = database.get_messages_since_multi(list(topics), ("all",), limit=limit)
            self.assertEqual([row["id"] for row in rows], sorted(row["id"] for row in rows))
            return [sorted(row["message"] for row in rows if row["up"] == up) for up in (0, 1)]
        self.assertEqual(newest(6, "news", "upAAAABBBBCCCC"), [["n17", "n18", "n19"], ["p17", "p18", "p19"]])
        self.assertEqual([len(kind) for kind in newest(30, "news")], [20, 0])
        self.assertEqual([len(kind) for kind in newest(5, "upAAAABBBBCCCC")], [0, 5])

    async def test_an_alert_is_not_crowded_out_of_the_bytes_either(self):
        database.add_notification("alerts", "", "DISK FULL", 3)
        for i in range(10):
            database.add_notification("upAAAABBBBCCCC", "", f"{i}" + "x" * 1000, 0, up=True)
        with patch.object(bot, "HISTORY_MAX_BYTES", 4000):
            got = await self.poll("alerts,upAAAABBBBCCCC", "all")
        self.assertEqual([m["message"][0] for m in got], ["D", "7", "8", "9"])


class TestLines(HttpCase):
    async def test_keepalives_come_at_the_interval_and_every_line_is_an_object(self):
        with patch.object(bot, "STREAM_KEEPALIVE_SECONDS", 0.1):
            response = await self.client.get("/a,b/json")
            self.addCleanup(response.close)
            lines = [json.loads(await asyncio.wait_for(response.content.readline(), 2)) for _ in range(4)]
        self.assertEqual([line["event"] for line in lines], ["open"] + ["keepalive"] * 3)
        self.assertEqual(lines[1]["topic"], "a,b")
        self.assertEqual(response.headers["Content-Type"], "application/x-ndjson; charset=utf-8")

    def test_the_default_keepalive_fits_the_app(self):
        self.assertEqual(bot.STREAM_KEEPALIVE_SECONDS, 45)  # the app gives up after 77 s

    async def test_the_app_can_check_a_topic(self):
        response = await self.client.get("/news/auth")
        self.assertEqual((response.status, await response.json()), (200, {"success": True}))
        self.assertEqual((await self.client.get("/bad%20name/auth")).status, 404)


class TestBounds(HttpCase):
    def test_a_stream_queue_is_bounded_in_bytes(self):
        stream = bot.Stream("ip")
        for _ in range(3):
            bot._offer(stream, (1, b""), bot.STREAM_QUEUE_MAX_BYTES // 3)
        self.assertFalse(stream.dropped)
        bot._offer(stream, (1, b""), 10)
        self.assertTrue(stream.dropped)

    async def test_history_is_bounded_in_bytes_and_keeps_the_newest(self):
        for i in range(10):
            database.add_notification("news", "", f"{i}" + "x" * 1000, 3)
        with patch.object(bot, "HISTORY_MAX_BYTES", 4000):
            got = await self.poll("news", "all")
        self.assertEqual([m["message"][0] for m in got], ["7", "8", "9"])

    async def test_history_for_slow_readers_is_bounded_and_counted_down(self):
        database.add_notification("news", "", "x" * 1000, 3)
        with patch.object(bot, "HISTORY_UNSENT_PER_IP", 500):
            response = await self.client.get("/news/json", params={"since": "all"})
        self.assertEqual((response.status, bot.listeners, bot._stream_total), (503, {}, 0))
        with patch.object(bot, "HISTORY_UNSENT_TOTAL", 500), patch.object(bot, "HISTORY_SMALL_BYTES", 100):
            self.assertEqual((await self.client.get("/news/json?poll=1")).status, 503)
        with patch.object(bot, "HISTORY_UNSENT_TOTAL", 500):  # a small response does not need room in the total
            await self.poll("news")
        self.assertEqual(dict(bot._history_unsent), {})


    async def test_eight_slow_readers_leave_room_for_others(self):
        megabyte = 2 ** 20
        for i in range(8):
            while bot._fair_share(bot._history_unsent[f"slow{i}"] + 4 * megabyte, bot._history_unsent[None],
                                  bot.HISTORY_UNSENT_TOTAL):
                bot._count_unsent(f"slow{i}", 4 * megabyte)
        self.assertTrue(bot._fair_share(4 * megabyte, bot._history_unsent[None], bot.HISTORY_UNSENT_TOTAL))


class TestMigration(unittest.TestCase):
    SCHEMA_190 = """CREATE TABLE notifications (id INTEGER PRIMARY KEY AUTOINCREMENT, topic TEXT, title TEXT,
        message TEXT, priority INTEGER, created_at INTEGER DEFAULT (strftime('%s','now')))"""

    def test_a_1_9_0_database_is_upgraded_once_and_1_9_0_can_still_write_to_it(self):
        import tempfile
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "old.db")
            conn = sqlite3.connect(path)
            conn.execute(self.SCHEMA_190)
            conn.execute("INSERT INTO notifications (topic, message, priority) VALUES ('news', 'old', 3)")
            conn.commit()
            with patch.object(database, "DB_PATH", path):
                database.init_db()
                database.init_db()
                conn.execute("INSERT INTO notifications (topic, title, message, priority) VALUES ('news', '', 'x', 3)")
                conn.commit()
                rows = database.get_messages_since("news", "all")
                self.assertEqual([(r["message"], r["up"], r["encoding"]) for r in rows], [("old", 0, None), ("x", 0, None)])
                database.add_notification("news", "", "new", 3)
            conn.close()


if __name__ == "__main__":
    unittest.main()

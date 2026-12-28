"""UnifiedPush: the bot as a push server for the ntfy app (requests over real HTTP)."""
import asyncio
import base64
import os
import sys
import threading
import time
import unittest
from unittest.mock import MagicMock, patch

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DB_PATH", "test_ntfy_up.db")

import bot
import database
from httpcase import HttpCase
from outbox import Outbox

TOPIC = "upAbCd1234EfGh"
OTHER = "upZZZZ1111yyyy"
DAY = 86400


def basic(password):
    return {"Authorization": "Basic " + base64.b64encode(f"phone:{password}".encode()).decode()}


class UpCase(HttpCase):
    settings = {"UNIFIEDPUSH_ENABLED": True, "_LEGACY_UP_SHAPED": frozenset(), "up_counts": None}

    async def asyncSetUp(self):
        await super().asyncSetUp()
        bot.up_counts = bot.DayCounter()

    async def register(self, *topics, ip="198.51.100.7"):
        await self.poll(",".join(topics or (TOPIC,)), ip=ip)

    def age(self, days, *topics):
        for topic in topics:
            bot._up_topics[topic].seen -= int(days * DAY)


class TestDiscovery(UpCase):
    async def test_discovery_answers_for_up_topics_only(self):
        response = await self.client.get(f"/{TOPIC}?up=1")
        self.assertEqual(await response.json(), {"unifiedpush": {"version": 1}})
        self.assertEqual(response.content_type, "application/json")
        self.assertEqual((await self.client.get(f"/{TOPIC}")).status, 404)
        self.assertIn("<html>", await (await self.client.get("/uptime?up=1")).text())

    def test_what_is_an_up_topic(self):
        for name, expected in ((TOPIC, True), ("uptime", False), ("updates", False), (TOPIC + "x", False),
                               ("up-bCd1234EfGh", False), ("UPAbCd1234EfGh", False), (TOPIC + "\n", False), (None, False)):
            self.assertEqual(bot.is_up_topic(name), expected, name)
        with patch.object(bot, "RESERVED_TOPICS", frozenset([TOPIC])):
            self.assertFalse(bot.is_up_topic(TOPIC))
        with patch.object(bot, "UNIFIEDPUSH_ENABLED", False):
            self.assertFalse(bot.is_up_topic(TOPIC))


class TestSwitchedOff(UpCase):
    settings = {**UpCase.settings, "UNIFIEDPUSH_ENABLED": False}

    async def test_such_a_topic_is_an_ordinary_one(self):
        self.assertIn("<html>", await (await self.client.get(f"/{TOPIC}?up=1")).text())
        self.assertEqual((await self.post(TOPIC, b" text ")).status, 200)
        (row,) = await self.poll(TOPIC)
        self.assertEqual(row["priority"], 3)
        self.assertEqual(bot._up_topics, {})
        with patch.object(bot, "AUTH_TOKEN", "secret"):
            self.assertEqual((await self.post(TOPIC)).status, 401)


class TestPush(UpCase):
    async def test_4096_random_bytes_arrive_live_and_from_the_history(self):
        stream = await self.stream(TOPIC, "none")
        body = b"\xff\x00" + os.urandom(4094)
        response = await self.post(TOPIC + "?up=1", body, headers={"Content-Encoding": "aes128gcm", "TTL": "60",
                                                                   "Content-Type": "application/octet-stream"})
        self.assertEqual(response.status, 200)
        live = await stream.next()
        self.assertEqual((live["encoding"], base64.b64decode(live["message"]), live["topic"]), ("base64", body, TOPIC))
        self.assertEqual(await self.poll(TOPIC), [live])
        self.assertEqual((await self.post(TOPIC, b"\xff" * 4097)).status, 413)

    async def test_a_telegram_simple_push_wakes_the_app(self):
        # core.telegram.org/api/push-updates, token type 4: a PUT with "version=<number>" to the endpoint.
        # Forkgram registers the endpoint of the ntfy app for it as it is.
        stream = await self.stream(f"news,{TOPIC}", "none")
        with patch.object(bot, "AUTH_TOKEN", "secret"):
            for headers in ({"Content-Type": "application/x-www-form-urlencoded"}, {"Content-Type": "text/plain"},
                            {"Content-Type": "application/json"}, {}):
                response = await self.post(f"{TOPIC}?up=1", b"version=7", method="PUT", headers=headers)
                self.assertEqual(response.status, 200)
                got = await stream.next()
                self.assertEqual((got["topic"], got["message"], got.get("encoding")), (TOPIC, "version=7", None))
        self.assertEqual(len(await self.poll(TOPIC)), 4)  # equal bodies are separate pushes

    async def test_a_few_sending_addresses_are_enough_for_many_phones(self):
        topics = [f"upAbCd1234{i:04}" for i in range(75)]
        await self.register(*topics)
        statuses = [(await self.post(topic, b"version=1", method="PUT", ip=f"203.0.113.{n % 3}")).status
                    for n in range(4) for topic in topics]
        self.assertEqual(set(statuses), {200})

    async def test_text_arrives_byte_for_byte(self):
        await self.register()
        for body, message in (("  привет \r\n".encode(), "  привет \r\n"), (b'{"a":1}', '{"a":1}'),
                              (b"a\x00b", "a\x00b"), (b"\xef\xbb\xbfx", "\ufeffx"), (b"", "triggered")):
            await self.post(TOPIC, body, headers={"Content-Type": "application/json", "Title": "T", "Filename": "f"})
            last = (await self.poll(TOPIC))[-1]
            self.assertEqual(last["message"], message)
            self.assertNotIn("encoding", last)
            self.assertNotIn("title", last)

    async def test_nothing_goes_to_delta_chat_and_no_token_is_asked(self):
        await self.register()
        outbox, rpc = MagicMock(wraps=Outbox()), MagicMock()
        with patch.object(bot, "dc_outbox", outbox), patch.object(bot, "dc_bot_instance", MagicMock(rpc=rpc)), \
                patch.object(database, "get_subscribers") as subscribers, patch.object(bot, "AUTH_TOKEN", "secret"):
            self.assertEqual((await self.post(TOPIC)).status, 200)
            self.assertEqual((await self.post("news")).status, 401)
        self.assertEqual((outbox.mock_calls, rpc.mock_calls, subscribers.mock_calls), ([], [], []))

    async def test_the_topic_must_be_in_the_path(self):
        await self.register()
        self.assertEqual((await self.post("", b"x", headers={"X-Topic": TOPIC})).status, 400)
        self.assertEqual((await self.client.post("/", json={"topic": TOPIC, "message": "x"})).status, 400)
        self.assertEqual(await self.poll(TOPIC), [])


class TestRegistry(UpCase):
    async def test_only_a_topic_a_phone_subscribed_to_takes_pushes(self):
        self.assertEqual((await self.post(TOPIC)).status, 507)
        await self.stream(f"news,{TOPIC}", "none")
        self.assertEqual((await self.post(TOPIC)).status, 200)

    async def test_an_expired_topic_answers_410_unless_a_phone_is_connected(self):
        await self.register()
        self.age(bot.UP_TOPIC_TTL_DAYS + 1, TOPIC)
        self.assertEqual((await self.post(TOPIC)).status, 410)
        await self.stream(TOPIC, "none")
        self.age(bot.UP_TOPIC_TTL_DAYS + 1, TOPIC)
        self.assertEqual((await self.post(TOPIC)).status, 200)

    async def test_a_phone_that_was_connected_for_longer_than_the_ttl_does_not_expire_when_it_leaves(self):
        with patch.object(bot, "STREAM_CHECK_SECONDS", 0.05):
            stream = await self.stream(TOPIC, "none")
            self.age(bot.UP_TOPIC_TTL_DAYS + 1, TOPIC)
            stream.response.close()
            await self.until(lambda: not bot.listeners)
        self.assertEqual((await self.post(TOPIC)).status, 200)

    async def test_the_hourly_pass_saves_connected_topics_and_forgets_old_ones(self):
        await self.register(OTHER)
        await self.stream(TOPIC, "none")
        old = int(time.time()) - 2 * bot.UP_TOPIC_TTL_DAYS * DAY - 60
        for topic in (TOPIC, OTHER):
            bot._up_topics[topic].seen = bot._up_topics[topic].saved = old
        database.up_topics_save({TOPIC: (old, "x"), OTHER: (old, "x")})
        bot.up_housekeeping()
        stored = database.up_topics_load()
        self.assertEqual([row[0] for row in stored], [TOPIC])
        self.assertAlmostEqual(stored[0][1], time.time(), delta=5)
        self.assertEqual(list(bot._up_topics), [TOPIC])

    async def test_topics_and_pushes_survive_a_restart(self):
        await self.register()
        first = await (await self.post(TOPIC, b"first")).json()
        await self.post(TOPIC, b"second")
        self.forget()
        self.assertEqual((await self.post(TOPIC)).status, 507)
        bot.load_up_topics()
        self.assertEqual((await self.post(TOPIC, b"third")).status, 200)
        self.assertEqual([m["message"] for m in await self.poll(TOPIC, first["id"])], ["second", "third"])

    async def test_a_topic_that_a_chat_already_uses_stays_ordinary(self):
        database.subscribe(10, TOPIC, 1)
        database.subscribe(10, "upsidedown-top", 1)
        bot.load_up_topics()
        self.assertEqual(bot._LEGACY_UP_SHAPED, {TOPIC})
        self.assertFalse(bot.is_up_topic(TOPIC))
        self.assertTrue(bot.is_up_topic(OTHER))


class TestLimits(UpCase):
    async def test_pushes_have_their_own_address_limit(self):
        await self.register(TOPIC, OTHER)
        with patch.object(bot, "RATE_LIMIT_MAX", 0), patch.object(bot, "UP_RATE_PER_IP", 3):
            statuses = [(await self.post(topic)).status for topic in (TOPIC, OTHER, TOPIC, OTHER)]
            self.assertEqual(statuses, [200, 200, 200, 503])
            self.assertEqual((await self.post(TOPIC, ip="203.0.113.10")).status, 200)

    async def test_topic_limit(self):
        await self.register(TOPIC, OTHER)
        with patch.object(bot, "UP_TOPIC_RATE_MAX", 2):
            results = [await self.post(topic) for topic in (TOPIC, TOPIC, TOPIC, OTHER)]
        self.assertEqual([r.status for r in results], [200, 200, 503, 200])
        self.assertEqual(results[2].headers["Retry-After"], "60")

    async def test_four_busy_senders_leave_room_for_the_others(self):
        topics = [f"upBUSY{i:08}" for i in range(20)]
        await self.register(TOPIC, *topics)
        for n in range(150):  # the limits scaled down by ten: 30 per address, 120 in total
            with patch.object(bot, "UP_RATE_PER_IP", 30), patch.object(bot, "UP_RATE_TOTAL", 120):
                await self.post(topics[n % 20], ip=f"203.0.113.{n % 4}")
        with patch.object(bot, "UP_RATE_TOTAL", 120):
            statuses = [(await self.post(TOPIC, ip="192.0.2.1")).status for _ in range(10)]
        self.assertEqual(statuses, [200] * 10)

    async def test_the_total_is_never_exceeded(self):
        topics = [f"upBUSY{i:08}" for i in range(20)]
        await self.register(*topics)
        with patch.object(bot, "UP_RATE_TOTAL", 40):
            statuses = [(await self.post(topics[n % 20], ip=f"203.0.113.{n % 100}")).status for n in range(200)]
        self.assertLessEqual(statuses.count(200), 40)
        self.assertGreater(statuses.count(200), 30)

    async def test_one_ipv6_site_is_one_sender(self):
        await self.register(TOPIC)
        with patch.object(bot, "UP_RATE_PER_IP", 3):
            statuses = [(await self.post(TOPIC, ip=f"2001:db8:1:{n}::1")).status for n in range(5)]
        self.assertEqual(statuses, [200, 200, 200, 503, 503])

    async def test_a_refused_body_costs_nobody_else_anything(self):
        await self.register()
        with patch.object(bot, "UP_RATE_TOTAL", 1), patch.object(bot, "UP_TOPIC_RATE_MAX", 1):
            for _ in range(3):
                self.assertEqual((await self.post(TOPIC, b"x" * 5000)).status, 413)
            self.assertEqual((await self.post(TOPIC)).status, 200)

    async def test_pushes_to_nowhere_do_not_use_up_the_total(self):
        await self.register()
        with patch.object(bot, "UP_RATE_TOTAL", 1):
            for _ in range(5):
                self.assertEqual((await self.post(OTHER)).status, 507)
            self.assertEqual((await self.post(TOPIC)).status, 200)

    async def assertTryLater(self, response):
        self.assertEqual((response.status, response.headers.get("Retry-After")), (503, "60"), await response.text())

    async def test_a_temporary_refusal_is_never_a_4xx(self):
        """A sender may take any 4xx as "the subscription is gone" and never push to it again."""
        await self.register()
        for limit in ("UP_RATE_PER_IP", "UP_TOPIC_RATE_MAX", "UP_RATE_TOTAL"):
            with patch.object(bot, limit, 0):
                await self.assertTryLater(await self.post(TOPIC))
                await self.assertTryLater(await self.post(TOPIC, method="PUT"))
        with patch.object(bot, "read_body", side_effect=asyncio.TimeoutError):
            await self.assertTryLater(await self.post(TOPIC))
        self.assertEqual(await self.poll(TOPIC), [])
        totals = bot.up_counts.totals()
        self.assertEqual((totals["limited"], totals["body"]), (6, 1))
        self.assertEqual((await self.post(TOPIC)).status, 200)

    async def test_an_ordinary_topic_keeps_429_and_408(self):
        with patch.object(bot, "is_rate_limited", return_value=True):
            self.assertEqual((await self.post("news")).status, 429)
        with patch.object(bot, "read_body", side_effect=asyncio.TimeoutError):
            self.assertEqual((await self.post("news")).status, 408)

    async def fill_the_registry(self):
        """2,000 made-up topics from ten addresses, as many as each may have."""
        for n in range(10):
            for part in range(2):
                size = (150, 50)[part]
                await self.register(*(f"upJUNK{n:02}{part}{i:05}" for i in range(size)), ip=f"203.0.113.{n}")

    async def test_a_new_phone_works_when_ten_addresses_filled_the_registry(self):
        await self.fill_the_registry()
        self.assertEqual(len(bot._up_topics), 2000)
        stream = await self.stream(f"alerts,{TOPIC}", "none")
        for topic in ("alerts", TOPIC):
            self.assertEqual((await self.post(topic)).status, 200)
            self.assertEqual((await stream.next())["topic"], topic)
        self.assertEqual(len(bot._up_topics), 2000)
        self.assertIn(TOPIC, bot._up_topics)  # so it also gets what is sent while it is offline
        self.assertEqual({row[0] for row in database.up_topics_load()}, set(bot._up_topics))

    async def test_a_phone_that_adds_an_app_over_a_limit_keeps_what_it_had(self):
        for limit in ("UP_NEW_TOPICS_PER_IP_DAY", "UP_TOPICS_PER_IP", "UP_TOPICS_MAX"):
            with patch.object(bot, limit, 1, create=True):
                self.forget()
                await self.register()
                stream = await self.stream(f"alerts,{TOPIC},{OTHER}", "none")
                self.assertEqual(list(bot._up_topics), [TOPIC], limit)
                for topic in ("alerts", TOPIC, OTHER):  # the one over the limit too, while it is connected
                    self.assertEqual((await self.post(topic)).status, 200)
                    self.assertEqual((await stream.next())["topic"], topic)
                stream.response.close()
                with patch.object(bot, "STREAM_CHECK_SECONDS", 0.05):
                    await self.until(lambda: not bot.listeners, seconds=8)
                self.assertEqual((await self.post(OTHER)).status, 507)
                self.assertEqual((await self.post(TOPIC)).status, 200)

    def stored(self):
        conn = database._connect()
        try:
            return [row[0] for row in conn.execute("SELECT topic FROM notifications WHERE up = 1 ORDER BY id")]
        finally:
            conn.close()

    async def test_a_push_to_an_unregistered_topic_is_delivered_but_not_stored(self):
        await self.register(OTHER)
        with patch.object(bot, "UP_TOPICS_MAX", 1):
            stream = await self.stream(f"{TOPIC},{OTHER}", "none")
        self.assertEqual(list(bot._up_topics), [OTHER])
        replies = [await (await self.post(TOPIC, body)).json() for body in (b"one", b"one", b"\xff\x00")]
        live = [await stream.next() for _ in range(3)]
        self.assertEqual([m["message"] for m in live], ["one", "one", "/wA="])
        self.assertEqual(live[2]["encoding"], "base64")
        self.assertEqual([m["id"] for m in live], [r["id"] for r in replies])
        self.assertEqual(len({m["id"] for m in live}), 3)  # the app drops an id that it has seen
        self.assertEqual(self.stored(), [])
        await self.post(OTHER, b"two")
        self.assertEqual(self.stored(), [OTHER])
        # the last id a phone has seen may be one of these: nothing newer is lost
        self.assertEqual([m["message"] for m in await self.poll(OTHER, live[2]["id"])], ["two"])

    async def test_a_phone_that_left_while_the_push_was_read_gets_a_refusal_not_a_lost_push(self):
        with patch.object(bot, "UP_TOPICS_MAX", 0), patch.object(bot, "STREAM_CHECK_SECONDS", 0.05):
            stream = await self.stream(TOPIC, "none")
            real = bot._read_push

            async def slow(request):
                stream.response.close()
                await self.until(lambda: not bot.listeners)
                return await real(request)
            with patch.object(bot, "_read_push", slow):
                self.assertEqual((await self.post(TOPIC)).status, 507)
        self.assertEqual(self.stored(), [])

    def late_first_save(self):
        """The first write to the registry table that starts comes last, if the code lets it."""
        real, second, order = database.up_topics_save, threading.Event(), []

        def save(*args, **kwargs):
            order.append(1)
            if len(order) == 1:
                second.wait(0.5)
                return real(*args, **kwargs)
            real(*args, **kwargs)
            second.set()
        return patch.object(database, "up_topics_save", save), order

    async def test_a_topic_that_comes_back_while_it_is_dropped_stays_stored(self):
        new = "upNEW111111111"
        await self.register(TOPIC)
        self.age(2, TOPIC)
        patcher, order = self.late_first_save()
        with patcher:
            with patch.object(bot, "UP_TOPICS_MAX", 1):
                dropping = asyncio.ensure_future(self.register(new, ip="203.0.113.1"))
                await self.until(lambda: order)
            self.assertEqual(list(bot._up_topics), [new])
            await asyncio.gather(dropping, self.register(TOPIC))
        self.assertEqual({row[0] for row in database.up_topics_load()}, {TOPIC, new})

    async def test_a_dropped_topic_does_not_come_back_with_the_hourly_pass(self):
        new = "upNEW111111111"
        await self.register(TOPIC)
        self.age(2, TOPIC)
        bot._up_topics[TOPIC].saved = 0
        patcher, order = self.late_first_save()
        with patcher, patch.object(bot, "UP_TOPICS_MAX", 1):
            hourly = asyncio.ensure_future(asyncio.to_thread(bot.up_housekeeping))
            await self.until(lambda: order)
            await asyncio.gather(hourly, self.register(new, ip="203.0.113.1"))
        self.assertEqual([row[0] for row in database.up_topics_load()], [new])

    async def test_what_one_address_holds_is_bounded_over_days(self):
        with patch.object(bot, "UP_TOPICS_PER_IP", 3):
            for day in range(3):
                bot._up_new_by_ip.clear()
                await self.register(*(f"upDAY{day}{i:08}" for i in range(3)), ip=f"2001:db8:1:{day}::1")
            self.assertEqual(sorted(bot._up_topics), [f"upDAY0{i:08}" for i in range(3)])
            await self.register(TOPIC, ip="2001:db8:2::1")  # another site
            self.age(2, "upDAY000000001")
            await self.register(OTHER, ip="2001:db8:1:9::1")  # its own forgotten topic makes room
        self.assertEqual(sorted(bot._up_topics), sorted(["upDAY000000000", "upDAY000000002", TOPIC, OTHER]))

    async def test_room_comes_from_whoever_holds_the_most_unused_first_connected_never(self):
        junk = [f"upJUNK{i:08}" for i in range(6)]
        with patch.object(bot, "UP_TOPICS_MAX", 8):
            await self.register(*junk, ip="203.0.113.1")
            await self.register(TOPIC, OTHER, ip="192.0.2.1")      # a quiet phone that is offline
            await self.post(junk[0])                               # used
            await self.stream(junk[1], "none", ip="203.0.113.1")   # connected
            self.age(0.1, junk[0], TOPIC, OTHER)
            self.age(0.05, junk[4])
            await self.register("upNEW000000001", "upNEW000000002", ip="192.0.2.2")
        self.assertEqual(sorted(bot._up_topics), sorted(junk[:2] + junk[3:4] + junk[5:] + [
            TOPIC, OTHER, "upNEW000000001", "upNEW000000002"]))

    async def test_nobody_makes_room_for_someone_who_holds_as_much(self):
        with patch.object(bot, "UP_TOPICS_MAX", 4):
            await self.register("upA00000000001", "upA00000000002", ip="203.0.113.1")
            await self.register("upB00000000001", "upB00000000002", "upB00000000003", ip="203.0.113.2")
            self.assertEqual(sum(topic.startswith("upA") for topic in bot._up_topics), 2)
            self.age(2, "upA00000000001")  # not asked for in a day: may go
            await self.register("upB00000000003", ip="203.0.113.2")
        self.assertEqual(sorted(bot._up_topics), ["upA00000000002", "upB00000000001", "upB00000000002", "upB00000000003"])

    async def test_a_topic_counts_for_the_address_its_phone_is_at_also_after_a_restart(self):
        bot.load_up_topics()
        await self.register(TOPIC, OTHER, ip="203.0.113.1")
        await self.register(OTHER, ip="203.0.113.2")
        for topic in (TOPIC, OTHER):
            bot._up_topics[topic].saved = 0
        bot.up_housekeeping()
        await self.post(TOPIC)
        owners = {topic: entry.owner for topic, entry in bot._up_topics.items()}
        self.assertNotEqual(owners[TOPIC], owners[OTHER])
        self.assertNotIn("203", owners[TOPIC])
        self.forget()
        bot._up_owner_key = b"other"
        bot.load_up_topics()
        self.assertEqual({topic: entry.owner for topic, entry in bot._up_topics.items()}, owners)
        self.assertEqual((bot._up_topics[TOPIC].pushed, bot._up_topics[OTHER].pushed), (True, False))
        self.assertEqual(bot._up_owner("203.0.113.1"), owners[TOPIC])

    async def test_a_phone_with_many_apps_can_register_them_in_one_request(self):
        await self.register(*(f"upAbCd1234{i:04}" for i in range(150)))
        self.assertEqual(len(bot._up_topics), 150)

    async def test_up_token(self):
        with patch.object(bot, "UP_TOKEN", "secret"):
            for headers, status in (({}, 401), (basic("wrong"), 401), ({"Authorization": "Basic %%%"}, 401),
                                    (basic("secret"), 200), ({"Authorization": "Bearer secret"}, 200)):
                response = await self.client.get(f"/news,{TOPIC}/json?poll=1", headers=headers)
                self.assertEqual(response.status, status, headers)
                self.assertEqual((await self.client.get(f"/{TOPIC}/auth", headers=headers)).status, status)
            self.assertEqual((await self.client.get("/news/json?poll=1")).status, 200)
            self.assertEqual((await self.post(TOPIC)).status, 200)  # an app server has no token


class TestStorage(UpCase):
    def test_pushes_per_topic_and_in_total(self):
        with patch.object(database, "UP_HISTORY_MAX_ROWS", 30), patch.object(database, "_inserts_since_trim", 0):
            for i in range(3):
                database.add_notification(OTHER, "", f"o{i}", 0, up=True, keep=100)
            database.add_notification("news", "", "ordinary", 3)
            for i in range(196):
                database.add_notification(TOPIC, "", str(i), 0, up=True, keep=100)
        rows = database.get_messages_since_multi([TOPIC, OTHER, "news"], ("all",))
        by_topic = {topic: [r["message"] for r in rows if r["topic"] == topic] for topic in (TOPIC, OTHER, "news")}
        # the busy topic pays, not the quiet one that was there first
        self.assertEqual(by_topic, {OTHER: ["o0", "o1", "o2"], TOPIC: [str(i) for i in range(169, 196)],
                                    "news": ["ordinary"]})

    def test_ordinary_notifications_do_not_push_out_pushes(self):
        with patch.object(database, "HISTORY_MAX_TOTAL_ROWS", 10), patch.object(database, "_inserts_since_trim", 0):
            database.add_notification(TOPIC, "", "push", 0, up=True)
            for i in range(99):
                database.add_notification(f"n{i}", "", "x", 3)
        self.assertEqual(len(database.get_messages_since(TOPIC, "all")), 1)
        conn = database._connect()
        self.addCleanup(conn.close)
        self.assertEqual(conn.execute("SELECT COUNT(*) FROM notifications").fetchone()[0], 11)

    def test_statistics_do_not_count_pushes(self):
        database.add_notification(TOPIC, "", "push", 0, up=True)
        database.add_notification("news", "", "x", 3)
        self.assertEqual((database.get_notifications_last_24h(), database.get_pushes_last_24h()), (1, 1))


class TestDeltaChat(UpCase):
    ADMIN = "AB" * 20

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.sent = []
        self.rpc = MagicMock()
        self.rpc.get_basic_chat_info.side_effect = lambda acc, chat: {"chatType": "Group" if chat >= 100 else "Single"}
        self.bot = MagicMock(rpc=self.rpc)
        database.set_admin_fingerprint(self.ADMIN)
        # contact 5 has the admin's key, contact 6 another one
        self.start(patch.object(bot, "_dc_send_msg_with_stats", lambda b, a, chat, data: self.sent.append(data.text)),
                   patch.object(bot, "_get_contact_fingerprint",
                                lambda b, acc, contact, **k: self.ADMIN if contact == 5 else "CD" * 20))

    def command(self, handler, payload="", chat=10, sender=5, text="/x"):
        event = MagicMock(payload=payload)
        event.msg.chat_id, event.msg.from_id, event.msg.text, event.msg.is_info = chat, sender, text, False
        self.sent.clear()
        handler(self.bot, 1, event)
        return "\n".join(self.sent)

    def test_chats_cannot_use_up_topics(self):
        self.assertIn(bot.UP_CHAT_REFUSAL, self.command(bot.sub_command, TOPIC))
        self.assertIn(bot.UP_CHAT_REFUSAL, self.command(bot.send_command, f"{TOPIC} hello"))
        self.assertIn(bot.UP_CHAT_REFUSAL, self.command(bot.newchannel_command, f'"My channel" {TOPIC}'))
        self.assertIn(bot.UP_CHAT_REFUSAL, self.command(bot.on_new_message, text=f"https://ntfy.gluek.info/{TOPIC}"))
        self.assertEqual(database.get_subscribers(TOPIC), [])
        self.assertEqual(database.get_messages_since(TOPIC, "all"), [])
        self.rpc.create_broadcast.assert_not_called()
        topic, error = bot.choose_channel_topic(TOPIC, None)  # only the name looks like one: a random topic
        self.assertEqual((len(topic), error), (12, None))

    async def test_stats_show_counts_to_the_admin_in_the_private_chat_only(self):
        await self.stream(f"news,{TOPIC},{OTHER}", "none")
        await self.stream("news", "none")
        await self.post(TOPIC)
        await self.post("upNOBODY111111")
        await self.post(TOPIC, b"x" * 5000)
        text = await asyncio.to_thread(self.command, bot.stats_command)
        for line in ("Registered topics: 2 of 2000", "Open streams: 1\n", "Pushes in the last 24h: 1",
                     ": 2 (no subscriber 1, expired 0, over a limit 0, too large or slow 1)",
                     "left unregistered at a limit since the start 0h ago: 0"):
            self.assertIn(line, text)
        for secret in (TOPIC, OTHER, "upNOBODY111111", "203.0.113", "198.51.100"):
            self.assertNotIn(secret, text)
        for where in ({"sender": 6}, {"chat": 100}, {"chat": 100, "sender": 6}):  # others, and groups
            self.assertNotIn("UnifiedPush", await asyncio.to_thread(self.command, bot.stats_command, **where), where)
        with patch.object(bot, "UNIFIEDPUSH_ENABLED", False):
            self.assertNotIn("UnifiedPush", await asyncio.to_thread(self.command, bot.stats_command))

    def test_stats_after_a_restart_count_stored_pushes(self):
        for _ in range(3):
            database.add_notification(TOPIC, "", "x", 0, up=True)
        self.assertIn("Pushes in the last 24h: 3", self.command(bot.stats_command))

    def test_the_day_counter_forgets_after_24_hours(self):
        counter = bot.DayCounter()
        now = time.time()
        for hours_ago in (30, 25, 23, 1, 0):
            with patch.object(bot.time, "time", return_value=now - hours_ago * 3600):
                counter.add("x")
        self.assertEqual(counter.totals()["x"], 3)
        self.assertLessEqual(len(counter._hours), 24)


if __name__ == "__main__":
    unittest.main()

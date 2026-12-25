"""Regression tests for the behaviour added in 1.9.0."""
import asyncio
import logging
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DB_PATH", "test_ntfy_190.db")

import bot
import database
import dc_fingerprint
import fakes
import loadgate
from outbox import Outbox, PRIO_NORMAL, PRIO_LOW

ROOT = Path(__file__).resolve().parents[1]
ADMIN_CONTACT = 77
SELF_FP = "F" * 40


def fingerprint(contact_id):
    return f"{contact_id:040X}"


def encryption_info(key):
    return f"Messages are end-to-end encrypted.\nFingerprints:\n\nMe:\n{SELF_FP}\n\nContact:\n{key}"


def traced_connect(statements, connects):
    """database._connect that records every SQL statement and counts connections."""
    real = database._connect

    def connect(*a, **k):
        connects.append(1)
        conn = real(*a, **k)
        conn.set_trace_callback(lambda sql: statements.append(" ".join(sql.split())))
        return conn
    return connect


def run(coro):
    return asyncio.run(coro)


def queued():
    ob = Outbox(rate_per_minute=60, burst=100000)
    ob._thread = object()  # queues without a worker
    return ob


def request(topic="t", headers=None, query=None, body=b"hello", remote="203.0.113.5"):
    req = MagicMock(remote=remote)
    req.headers, req.query = headers or {}, query or {}
    req.match_info, req.path = {"topic": topic}, "/" + topic
    fakes.set_body(req, body)
    return req


class DbCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        saved = database.DB_PATH
        database.DB_PATH = os.path.join(tmp.name, "t.db")
        database.init_db()

        def restore():
            database.DB_PATH = saved
            database._forget_subscribers()
        self.addCleanup(restore)
        bot._rate_limits.clear()
        bot.forget_chat_route()
        self.addCleanup(bot._rate_limits.clear)

        self.rpc = MagicMock()
        self.rpc.get_all_account_ids.return_value = [1, 2]
        self.rpc.get_basic_chat_info.return_value = {"chatType": "Single"}
        self.rpc.get_chat_securejoin_qr_code.return_value = f"https://i.delta.chat/#{SELF_FP}&v=3"
        # one key per contact id, unless a test says otherwise
        self.rpc.get_contact_encryption_info.side_effect = lambda acc, contact: encryption_info(fingerprint(contact))
        self.sent = []
        self.rpc.send_msg.side_effect = lambda acc, chat, data: self.sent.append((acc, chat, data.text)) or 1
        self.bot = MagicMock(rpc=self.rpc)
        self.start(patch.object(bot, "dc_bot_instance", self.bot), patch.object(bot, "dc_accid", 1),
                   patch.object(bot, "dc_outbox", Outbox()), patch.object(bot, "AUTH_TOKEN", None),
                   patch.object(bot, "_is_dc_admin", lambda b, a, contact: contact == ADMIN_CONTACT))

    def start(self, *patches):
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def command(self, handler, payload="", chat=10, sender=5, accid=1, text=None):
        event = MagicMock(payload=payload)
        event.msg.chat_id, event.msg.from_id, event.msg.id = chat, sender, 900
        event.msg.text = text or f"/x {payload}"
        event.msg.is_info = False
        handler(self.bot, accid, event)
        return event

    def replies(self):
        return "\n".join(text or "" for _, _, text in self.sent)


class TestSubscriptionCaps(DbCase):
    def test_one_user_cannot_subscribe_without_bound(self):
        with patch.object(bot, "SUBSCRIPTIONS_MAX_PER_USER", 3):
            for chat in range(10, 16):
                self.command(bot.sub_command, "news", chat=chat)
        self.assertEqual(len(database.get_subscribers("news")), 3)
        self.assertIn("limit of 3 subscriptions", self.replies())

    def test_topic_cap_and_admin_exemption(self):
        with patch.object(bot, "SUBSCRIBERS_MAX_PER_TOPIC", 2):
            for chat, sender in ((10, 5), (11, 6), (12, 7)):
                self.command(bot.sub_command, "news", chat=chat, sender=sender)
            self.assertEqual(len(database.get_subscribers("news")), 2)
            self.command(bot.sub_command, "news", chat=13, sender=ADMIN_CONTACT)
        self.assertEqual(len(database.get_subscribers("news")), 3)

    def test_an_existing_subscription_is_not_refused(self):
        with patch.object(bot, "SUBSCRIPTIONS_MAX_PER_USER", 1):
            self.command(bot.sub_command, "news")
            self.sent.clear()
            self.command(bot.sub_command, "news")
        self.assertNotIn("limit", self.replies())

    def test_topic_link_is_capped_too_and_the_topic_is_not_logged(self):
        with patch.object(bot, "SUBSCRIPTIONS_MAX_PER_USER", 1):
            for name in ("secret-one", "secret-two"):
                self.command(bot.on_new_message, text=f"https://ntfy.gluek.info/{name}")
        self.assertEqual(database.get_subscriptions(10), ["secret-one"])
        logged = str(self.bot.logger.info.call_args_list)
        self.assertIn(bot.topic_tag("secret-one"), logged)
        self.assertNotIn("secret-one", logged)


class TestSubscriptionOwner(DbCase):
    def stored_owners(self):
        conn = sqlite3.connect(database.DB_PATH)
        try:
            return [row[0] for row in conn.execute("SELECT added_by FROM subscriptions ORDER BY dc_chat_id")]
        finally:
            conn.close()

    def test_the_owner_is_the_key_fingerprint(self):
        self.command(bot.sub_command, "news", sender=5)
        self.assertEqual(self.stored_owners(), [fingerprint(5)])

    def test_one_key_is_one_user_on_every_account_and_contact(self):
        self.rpc.get_contact_encryption_info.side_effect = lambda acc, contact: encryption_info("AB" * 20)
        with patch.object(bot, "SUBSCRIPTIONS_MAX_PER_USER", 2):
            for chat, sender, accid in ((10, 5, 1), (11, 6, 2), (12, 7, 1)):
                self.command(bot.sub_command, "news", chat=chat, sender=sender, accid=accid)
        self.assertEqual(len(database.get_subscribers("news")), 2)

    def test_without_a_readable_key_nothing_is_subscribed_and_the_sender_is_told(self):
        self.rpc.get_contact_encryption_info.side_effect = lambda acc, contact: "No encryption."
        self.command(bot.sub_command, "news")
        self.command(bot.on_new_message, text="https://ntfy.gluek.info/news")
        self.assertEqual(database.get_subscribers("news"), [])
        self.assertEqual(self.replies().count(bot.NO_FINGERPRINT_TEXT), 2)

    def test_without_a_per_user_cap_no_key_is_needed(self):
        self.rpc.get_contact_encryption_info.side_effect = lambda acc, contact: "No encryption."
        with patch.object(bot, "SUBSCRIPTIONS_MAX_PER_USER", 0):
            self.command(bot.sub_command, "news")
        self.assertEqual(self.stored_owners(), [None])


class TestDefaultLimits(DbCase):
    """The limits as shipped: nothing here patches them."""

    def test_the_default_values(self):
        env = {k: v for k, v in os.environ.items() if k not in
               ("SUBSCRIBERS_MAX_PER_TOPIC", "SUBSCRIPTIONS_MAX_PER_USER", "HISTORY_MAX_TOTAL_ROWS")}
        with tempfile.TemporaryDirectory() as directory:
            env["DB_PATH"] = os.path.join(directory, "d.db")
            out = subprocess.run(
                [sys.executable, "-c", "import bot, database; print(bot.SUBSCRIBERS_MAX_PER_TOPIC, "
                 "bot.SUBSCRIPTIONS_MAX_PER_USER, database.HISTORY_MAX_TOTAL_ROWS, database.HISTORY_TRIM_EVERY)"],
                cwd=ROOT, env=env, check=True, capture_output=True, text=True).stdout.split()
        self.assertEqual(out, ["300", "50", "20000", "100"])

    def test_the_51st_subscription_of_a_user_is_refused(self):
        for chat in range(100, 150):
            database.subscribe(chat, f"t{chat}", 1, fingerprint(5))
        self.command(bot.sub_command, "one-more", chat=200, sender=5)
        self.assertEqual(database.get_subscribers("one-more"), [])
        self.assertIn("limit of 50 subscriptions", self.replies())

    def test_the_301st_chat_of_a_topic_is_refused(self):
        for chat in range(100, 400):
            database.subscribe(chat, "news", 1)
        self.command(bot.sub_command, "news", chat=500)
        self.assertEqual(len(database.get_subscribers("news")), 300)

    def test_history_is_cut_to_20000_rows(self):
        conn = sqlite3.connect(database.DB_PATH)
        conn.executemany("INSERT INTO notifications (topic, message) VALUES (?, 'm')",
                         [(f"t{i % 100}",) for i in range(20150)])
        conn.commit()
        conn.close()
        with patch.object(database, "_inserts_since_trim", database.HISTORY_TRIM_EVERY):
            database.add_notification("t0", "", "m", 3)
        conn = sqlite3.connect(database.DB_PATH)
        try:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM notifications").fetchone()[0], 20000)
        finally:
            conn.close()


class TestQueryBounds(DbCase):
    """Database work of the history trim and of /sub with more than 1,000 rows stored."""

    def test_the_history_is_counted_once_per_hundred_notifications(self):
        conn = sqlite3.connect(database.DB_PATH)
        conn.executemany("INSERT INTO notifications (topic, message) VALUES (?, 'm')",
                         [(f"t{i % 150}",) for i in range(1500)])
        conn.commit()
        conn.close()
        statements, connects = [], []
        with patch.object(database, "HISTORY_MAX_TOTAL_ROWS", 1000), patch.object(database, "_inserts_since_trim", 0), \
                patch.object(database, "_connect", traced_connect(statements, connects)):
            for i in range(200):
                database.add_notification(f"t{i % 150}", "", "m", 3)
        work = [s for s in statements if not s.startswith(("BEGIN", "COMMIT"))]
        self.assertEqual(len(connects), 200)
        self.assertEqual(sum(s.startswith("SELECT COUNT(*) FROM notifications") for s in work), 2)
        # an insert and the two older clean-ups each time, a count and at most two deletes per trim
        self.assertLessEqual(len(work), 200 * 3 + 2 * 3)

    def test_sub_costs_one_connection_four_indexed_queries_and_one_key_lookup(self):
        conn = sqlite3.connect(database.DB_PATH)
        conn.executemany("INSERT INTO subscriptions (dc_chat_id, topic, acc_id, added_by) VALUES (?, ?, 1, ?)",
                         [(1000 + i, f"t{i // 10}", fingerprint(1000 + i // 10)) for i in range(1500)])
        conn.commit()
        conn.close()
        statements, connects = [], []
        with patch.object(database, "_connect", traced_connect(statements, connects)):
            self.command(bot.sub_command, "t3", chat=10, sender=5)
        work = [s for s in statements if not s.startswith(("BEGIN", "COMMIT"))]
        self.assertEqual(database.get_subscriptions(10, 1), ["t3"])
        self.assertEqual(len(connects), 1)
        self.assertEqual(len(work), 4, work)
        self.assertEqual(self.rpc.get_contact_encryption_info.call_count, 1)
        conn = sqlite3.connect(database.DB_PATH)
        try:
            for sql in work:
                if sql.startswith("SELECT"):
                    plan = " | ".join(row[-1] for row in conn.execute("EXPLAIN QUERY PLAN " + sql))
                    self.assertNotIn("SCAN subscriptions", plan, sql)
        finally:
            conn.close()


class TestBacklog(unittest.TestCase):
    def test_a_topic_with_more_chats_than_the_backlog_limit_is_publishable(self):
        with loadgate.Dataset(bot, database, big=301, subscriptions=301) as data:
            ob = queued()
            with patch.object(bot, "dc_outbox", ob):
                self.assertEqual(run(data.post()).status, 200)
            self.assertEqual(ob.waiting_total(), 301)

    def fill(self, ob):
        for i in range(300):  # 250 normal (that class is full) and 50 low: the whole backlog
            ob.submit(lambda: None, priority=PRIO_NORMAL if i < 250 else PRIO_LOW,
                      source=f"ip:{i % 3}", topic=f"f{i % 3}")

    def test_urgent_is_accepted_over_a_full_backlog(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=3) as data:
            ob = queued()
            self.fill(ob)
            with patch.object(bot, "dc_outbox", ob):
                req = data.request("big")
                req.headers = {"Priority": "5"}
                self.assertEqual(run(bot.handle_ntfy_post(req)).status, 200)
            self.assertEqual(ob.waiting()["urgent"], 3)

    def test_a_publisher_with_nothing_waiting_gets_a_small_batch_in(self):
        ob = queued()
        self.fill(ob)
        self.assertTrue(ob.admit(3, PRIO_NORMAL, source="ip:new", topic="x"))
        self.assertFalse(ob.admit(6, PRIO_NORMAL, source="ip:new", topic="x"))   # not a small batch
        self.assertFalse(ob.admit(1, PRIO_NORMAL, source="ip:0", topic="x"))     # already has jobs waiting

    def test_the_room_for_new_publishers_is_bounded(self):
        ob = queued()
        self.fill(ob)
        for i in range(500):
            ob.submit(lambda: None, priority=PRIO_NORMAL, source=f"new:{i}")
        self.assertEqual(ob.waiting_total(), 400)


class TestHistoryCap(DbCase):
    def test_total_is_capped_and_subscribed_topics_go_last(self):
        database.subscribe(10, "kept", 1)
        with patch.object(database, "HISTORY_MAX_TOTAL_ROWS", 50), patch.object(database, "HISTORY_TRIM_EVERY", 10), \
                patch.object(database, "_inserts_since_trim", 0):
            for i in range(20):
                database.add_notification("kept", "", f"k{i}", 3)
            for i in range(200):
                database.add_notification(f"random{i}", "", "x", 3)
        conn = sqlite3.connect(database.DB_PATH)
        try:
            total = conn.execute("SELECT COUNT(*) FROM notifications").fetchone()[0]
        finally:
            conn.close()
        self.assertLessEqual(total, 50)
        self.assertEqual(len(database.get_recent_notifications(["kept"], limit=100)), 20)


class TestAccounts(DbCase):
    def test_the_same_chat_id_on_two_accounts_is_two_subscribers(self):
        self.command(bot.sub_command, "first", chat=10, accid=1)
        self.command(bot.sub_command, "second", chat=10, accid=2)
        self.sent.clear()
        self.command(bot.list_command, chat=10, accid=2)
        self.assertIn("second", self.replies())
        self.assertNotIn("first", self.replies())

        self.command(bot.unsub_command, "first", chat=10, accid=2)
        self.assertEqual(database.get_subscribers("first"), [(1, 10)])

        self.sent.clear()
        run(bot.handle_ntfy_post(request("second")))
        self.assertEqual([(acc, chat) for acc, chat, _ in self.sent], [(2, 10)])

    def test_a_known_account_needs_no_account_list(self):
        database.subscribe(10, "news", 2)
        run(bot.handle_ntfy_post(request("news")))
        self.rpc.get_all_account_ids.assert_not_called()
        self.rpc.get_basic_chat_info.assert_called_once_with(2, 10)

    def old_database(self):
        conn = sqlite3.connect(database.DB_PATH)
        conn.executescript("""
            DROP TABLE subscriptions;
            CREATE TABLE subscriptions (dc_chat_id INTEGER, topic TEXT,
                created_at INTEGER DEFAULT (strftime('%s','now')), PRIMARY KEY (dc_chat_id, topic));
            INSERT INTO subscriptions (dc_chat_id, topic, created_at) VALUES (10, 'a', 111), (11, 'b', 222);
            INSERT INTO channels (chat_id, topic, name, owner, acc_id, invite) VALUES (11, 'b', 'B', 'o', 2, 'i');
        """)
        conn.commit()
        conn.close()
        database.init_db()
        database.init_db()  # a second start changes nothing

    def test_an_older_database_keeps_its_subscriptions_with_one_account(self):
        self.old_database()
        self.rpc.get_all_account_ids.return_value = [1]
        bot.adopt_legacy_subscriptions(self.bot)
        self.assertEqual(database.get_subscribers("a"), [(1, 10)])
        self.assertEqual(database.get_subscribers("b"), [(2, 11)])  # a channel knows its account
        self.rpc.get_basic_chat_info.assert_not_called()

    def test_with_several_accounts_the_account_that_knows_the_chat_is_stored(self):
        self.old_database()

        def info(acc, chat):
            if acc != 2:
                raise RuntimeError(loadgate.GONE)
            return {"chatType": "Single"}
        self.rpc.get_basic_chat_info.side_effect = info
        bot.adopt_legacy_subscriptions(self.bot)
        self.assertEqual(database.get_subscribers("a"), [(2, 10)])

    def test_rows_written_by_the_previous_version_do_not_double(self):
        database.subscribe(10, "a", 1)
        conn = sqlite3.connect(database.DB_PATH)
        conn.execute("INSERT INTO subscriptions (dc_chat_id, topic) VALUES (10, 'a')")  # as 1.8.1 writes
        conn.commit()
        conn.close()
        database.adopt_subscriptions({10: 1})
        self.assertEqual(database.get_subscribers("a"), [(1, 10)])

    def test_a_removed_account_is_forgotten(self):
        database.subscribe(10, "a", 1)
        database.add_channel(11, "c", "C", "o", 2, "i")
        self.command(bot.rmaccount_command, "2", sender=ADMIN_CONTACT)
        self.assertEqual(database.get_subscribers("c"), [])
        self.assertIsNone(database.get_channel_by_topic("c"))
        self.assertEqual(database.get_subscribers("a"), [(1, 10)])

    def test_a_gone_chat_of_one_account_keeps_the_channel_of_another(self):
        database.add_channel(11, "c", "C", "o", 2, "i")
        self.assertEqual(database.drop_gone_channels([(1, 11)]), 0)
        self.assertEqual(database.drop_gone_channels([(2, 11)]), 1)


class TestReservedTopics(DbCase):
    def setUp(self):
        super().setUp()
        database.subscribe(20, "announcements", 1)
        self.start(patch.object(bot, "RESERVED_TOKEN", "publish-token"),
                   patch.object(bot, "RESERVED_TOPICS", frozenset({"announcements", "stats", "changelog"})))

    def status(self, headers=None, query=None, topic="announcements"):
        return run(bot.handle_ntfy_post(request(topic, headers, query))).status

    def test_http_needs_the_token(self):
        self.assertEqual(self.status(), 403)
        self.assertEqual(self.status({"Authorization": "Bearer wrong"}), 403)
        self.assertEqual(self.sent, [])
        self.assertEqual(database.get_recent_notifications(["announcements"]), [])
        for headers, query in (({"Authorization": "Bearer publish-token"}, None),
                               ({"X-Auth-Token": "publish-token"}, None), (None, {"auth": "publish-token"})):
            self.assertEqual(self.status(headers, query), 200)

    def test_json_body_topic_is_checked(self):
        req = request("x", {"Content-Type": "application/json"}, body=b'{"topic": "stats", "message": "m"}')
        req.match_info = {}
        self.assertEqual(run(bot.handle_ntfy_post(req)).status, 403)

    def test_other_topics_stay_open(self):
        self.assertEqual(self.status(topic="alerts"), 200)

    def test_the_server_token_is_not_enough_when_a_reserved_token_exists(self):
        with patch.object(bot, "AUTH_TOKEN", "server-token"):
            self.assertEqual(self.status({"Authorization": "Bearer server-token"}), 403)
            self.assertEqual(self.status({"Authorization": "Bearer publish-token"}), 200)
            self.assertEqual(self.status({"Authorization": "Bearer server-token"}, topic="alerts"), 200)

    def test_the_server_token_is_used_when_there_is_no_reserved_token(self):
        with patch.object(bot, "RESERVED_TOKEN", None), patch.object(bot, "AUTH_TOKEN", "server-token"):
            self.assertEqual(self.status({"Authorization": "Bearer server-token"}), 200)
        with patch.object(bot, "RESERVED_TOKEN", None):
            self.assertEqual(self.status(), 403)

    def test_send_and_quote_reply_are_for_the_admin(self):
        self.command(bot.send_command, "announcements hello", sender=5)
        self.assertEqual(database.get_recent_notifications(["announcements"]), [])
        self.assertIn("reserved", self.replies())
        self.command(bot.send_command, "announcements hello", sender=ADMIN_CONTACT)
        self.assertEqual(len(database.get_recent_notifications(["announcements"])), 1)

    def test_a_channel_cannot_take_a_reserved_topic(self):
        self.assertIsNone(bot.choose_channel_topic("Name", "stats")[0])
        self.assertNotEqual(bot.choose_channel_topic("stats", None)[0], "stats")
        self.assertEqual(bot.choose_channel_topic("Name", "stats", allow_reserved=True), ("stats", None))

    def test_default_list(self):
        self.assertEqual(bot._reserved_topics(None, False), {"announcements", "stats"})
        self.assertEqual(bot._reserved_topics("", True), {"announcements", "stats", "changelog"})
        self.assertEqual(bot._reserved_topics("a, b", True), {"a", "b"})
        self.assertEqual(bot._reserved_topics("none", True), frozenset())


class TestProxySecret(unittest.TestCase):
    def ip(self, headers):
        return bot.get_client_ip(MagicMock(remote="172.18.0.1", headers={"X-Forwarded-For": "198.51.100.7", **headers}))

    def test_forwarded_address_needs_the_secret_when_one_is_set(self):
        with patch.object(bot, "PROXY_SECRET", "s3cret"):
            self.assertEqual(self.ip({}), "172.18.0.1")
            self.assertEqual(self.ip({"X-Proxy-Secret": "nope"}), "172.18.0.1")
            self.assertEqual(self.ip({"X-Proxy-Secret": "s3cret"}), "198.51.100.7")

    def test_without_a_secret_nothing_changes(self):
        with patch.object(bot, "PROXY_SECRET", None):
            self.assertEqual(self.ip({}), "198.51.100.7")


class TestQuoteReply(DbCase):
    def reply(self, from_id, **quote):
        self.rpc.get_message.return_value = MagicMock(from_id=from_id)
        event = MagicMock()
        event.msg.chat_id, event.msg.from_id, event.msg.text, event.msg.is_info = 10, 5, "answer", False
        event.msg.quote = {"text": "`[news]` \n\nhello", **quote}
        bot.on_new_message(self.bot, 1, event)
        return database.get_recent_notifications(["news"])

    def test_a_quoted_message_of_someone_else_is_not_a_notification(self):
        self.assertEqual(self.reply(33, message_id=4), [])
        self.rpc.get_message.assert_called_once_with(1, 4)

    def test_the_bots_own_notification_is(self):
        self.assertEqual(len(self.reply(1, message_id=4)), 1)

    def test_a_quote_whose_original_is_no_longer_stored_still_works(self):
        self.assertEqual(len(self.reply(33)), 1)


class TestBotUrl(DbCase):
    def test_only_a_web_address_is_accepted(self):
        for bad in ('https://x.example/"><script>', "javascript:alert(1)", "ntfy.example", "https://a b"):
            self.command(bot.url_command, bad, sender=ADMIN_CONTACT)
            self.assertIsNone(database.get_config("bot_url"), bad)
        self.command(bot.url_command, "https://ntfy.example", sender=ADMIN_CONTACT)
        self.assertEqual(database.get_config("bot_url"), "https://ntfy.example")

    def test_a_stored_address_is_escaped_on_the_pages(self):
        database.set_config("bot_url", 'https://x.example/"><i>')
        bot.clear_index_cache()
        self.addCleanup(bot.clear_index_cache)
        self.rpc.get_all_account_ids.return_value = []
        for handler, req in ((bot.handle_index, request("")), (bot.handle_topic_view, request("news"))):
            with patch.object(bot, "dc_accid", None):
                page = run(handler(req)).text
            self.assertNotIn('"><i>', page.replace('\\"><i>', ""), handler.__name__)


class TestSince(DbCase):
    def test_unusable_values_are_ignored(self):
        database.add_notification("t", "", "m", 3)
        for since in ("²m", "9" * 30, "9" * 30 + "h", "9" * 5000 + "s", "-1", "1d"):
            self.assertEqual(len(database.get_messages_since("t", since)), 1, since[:20])

    def test_usable_values_still_filter(self):
        database.add_notification("t", "", "m", 3)
        self.assertEqual(len(database.get_messages_since("t", "10m")), 1)
        self.assertEqual(database.get_messages_since("t", "999999"), [])


class TestExistingGuards(unittest.TestCase):
    """Properties that already held, pinned so a dependency update cannot change them unnoticed."""

    def test_legacy_numeric_host_forms_are_not_connected_to(self):
        import netguard
        for url in ("http://127.1:9/", "http://0:9/", "http://0177.0.0.1:9/", "http://2886729729:9/"):
            async def fetch():
                async with netguard.guarded_session(False, total_timeout=3) as session:
                    async with session.get(netguard.normalize_url(url), allow_redirects=False):
                        pass
            with self.assertRaisesRegex(Exception, "canonical", msg=url):
                run(fetch())

    def test_a_contact_name_with_line_separators_is_not_read_as_a_key(self):
        mine, theirs, other = "A" * 40, "B" * 40, "C" * 40
        info = f"Encrypted.\nFingerprints:\n\nMe:\n{mine}\n\nx: {theirs} :\n{other}"
        self.assertEqual(dc_fingerprint.parse_key_fingerprints(info), [mine])


class TestDeployFiles(unittest.TestCase):
    def test_entrypoint_closes_the_data_to_other_users(self):
        with tempfile.TemporaryDirectory() as directory:
            data, home = Path(directory, "data"), Path(directory, "home")
            for path in (data, home):
                path.mkdir(mode=0o755)
                path.chmod(0o755)
            script = Path(directory, "entrypoint.sh")
            script.write_text((ROOT / "docker-entrypoint.sh").read_text()
                              .replace("/app/data", str(data)).replace("/home/ntfy/.config/ntfybot", str(home)))
            subprocess.run(["sh", str(script), "touch", str(data / "new.db")], check=True)
            self.assertEqual(stat.S_IMODE(data.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE(home.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE((data / "new.db").stat().st_mode), 0o600)

    def test_every_locked_package_has_hashes_and_the_image_requires_them(self):
        text = (ROOT / "requirements.txt").read_text().replace("\\\n", " ")
        packages = [line for line in text.splitlines() if line[:1].isalnum()]
        self.assertGreater(len(packages), 6)
        for line in packages:
            self.assertIn("--hash=sha256:", line)
        self.assertIn("--require-hashes", (ROOT / "Dockerfile").read_text())
        for name in (ROOT / "requirements.in").read_text().splitlines():
            if name[:1].isalnum():
                self.assertIn(name.split("[")[0].split("==")[0] + "==" + name.split("==")[1], text)

    def test_actions_are_pinned_by_commit_and_only_the_release_job_writes(self):
        for workflow in (ROOT / ".github/workflows").glob("*.yml"):
            for line in workflow.read_text().splitlines():
                if "uses:" in line:
                    self.assertRegex(line, r"@[0-9a-f]{40}", workflow.name)
        release = (ROOT / ".github/workflows/release.yml").read_text()
        self.assertRegex(release, r"(?m)^permissions: \{\}$")
        self.assertEqual(release.count("contents: write"), 1)


class TestUpdateTags(unittest.TestCase):
    """update.sh against real local repositories; docker is a stub, nothing leaves the machine."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        tools = self.root / "tools"
        tools.mkdir()
        (tools / "docker").write_text("#!/bin/sh\nexit 0\n")
        (tools / "docker").chmod(0o755)
        self.env = {**os.environ, "PATH": f"{tools}{os.pathsep}{os.environ['PATH']}", "MONITOR_URL": "",
                    "HOME": str(self.root), "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
                    "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.org",
                    "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.org"}
        self.env.pop("UPDATE_REF", None)
        self.origin, self.work, self.server = (self.root / n for n in ("origin.git", "work", "server"))
        self.git(self.root, "init", "-q", "--bare", "-b", "main", str(self.origin))
        self.git(self.root, "clone", "-q", str(self.origin), str(self.work))
        shutil.copy2(ROOT / "update.sh", self.work / "update.sh")
        self.release("v1.0.0")
        self.git(self.root, "clone", "-q", str(self.origin), str(self.server))
        self.git(self.server, "remote", "add", "backup", str(self.origin))  # never the real mirror

    def git(self, cwd, *args):
        return subprocess.run(["git", "-C", str(cwd), *args], check=True, capture_output=True, text=True,
                              env=self.env).stdout.strip()

    def release(self, tag, push_main=True):
        self.git(self.work, "add", "-A")
        self.git(self.work, "commit", "-q", "--allow-empty", "-m", tag)
        self.git(self.work, "tag", tag)
        if push_main:
            self.git(self.work, "push", "-q", "origin", "HEAD:main")
        self.git(self.work, "push", "-q", "origin", f"refs/tags/{tag}")

    def update(self):
        return subprocess.run(["bash", str(self.server / "update.sh")], capture_output=True, text=True, env=self.env)

    def head(self):
        return self.git(self.server, "describe", "--tags", "--exact-match", "HEAD")

    def test_a_tag_on_main_is_deployed(self):
        self.release("v1.1.0")
        result = self.update()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.head(), "v1.1.0")

    def test_a_tag_that_is_not_on_main_is_not_deployed(self):
        self.release("v9.0.0", push_main=False)
        result = self.update()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not on main", result.stdout)
        self.assertEqual(self.head(), "v1.0.0")

    def test_a_local_tag_the_origin_does_not_have_is_dropped(self):
        self.git(self.server, "tag", "v9.9.9")
        self.release("v1.1.0")
        result = self.update()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertNotIn("v9.9.9", self.git(self.server, "tag", "-l").split())
        self.assertEqual(self.head(), "v1.1.0")


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    unittest.main()

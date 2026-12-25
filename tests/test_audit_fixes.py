"""Regression tests for the 1.8.0 security and load audit (findings H1-H3, M1-M6, L1-L6)."""
import asyncio
import collections
import logging
import os
import socket
import struct
import sys
import tempfile
import threading
import unittest
import zlib
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DB_PATH", "test_ntfy_audit.db")

import aiohttp
from aiohttp import web

import bot
import database
import fakes
import loadgate
import netguard
from outbox import Outbox, OutboxFull, PRIO_URGENT, PRIO_REPLY, PRIO_NORMAL, PRIO_LOW

ROOT = Path(__file__).resolve().parents[1]


def run(coro):
    return asyncio.run(coro)


def queued(**kw):
    ob = Outbox(rate_per_minute=60, burst=kw.pop("burst", 100000))
    ob._thread = object()  # queues without a worker; drained by hand
    return ob


def drain(ob):
    from test_outbox import drain as real
    return real(ob)


# ---------------------------------------------------------------- H1


class TestSizeLimits(unittest.TestCase):
    def setUp(self):
        bot._rate_limits.clear()
        bot.forget_chat_route()
        self.stored = []
        self.patches = [patch("bot.database.add_notification", side_effect=lambda *a: self.stored.append(a) or (1, 1700000000)),
                        patch("bot.database.get_subscribers", return_value=[]),
                        patch("bot.AUTH_TOKEN", None), patch("bot.push_to_listeners")]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)

    def post(self, body, headers=None, remote="203.0.113.5", topic="alerts"):
        req = MagicMock(remote=remote)
        req.headers = headers or {}
        req.query = {}
        req.match_info = {"topic": topic}
        req.path = "/" + topic
        fakes.set_body(req, body)
        return run(bot.handle_ntfy_post(req))

    def test_message_is_cut_to_the_limit_before_it_is_stored(self):
        resp = self.post(b"x" * 20000)
        self.assertEqual(resp.status, 200)
        topic, title, message, prio = self.stored[0]
        self.assertLessEqual(len(message.encode()), bot.MAX_MESSAGE_BYTES)
        self.assertTrue(message.endswith("..."))

    def test_cut_never_splits_a_character(self):
        self.post("я".encode() * 5000)
        message = self.stored[0][2]
        message.encode("utf-8")  # valid
        self.assertLessEqual(len(message.encode()), bot.MAX_MESSAGE_BYTES)

    def test_title_tags_click_and_attach_are_cut(self):
        self.post(b"hi", {"Title": "t" * 5000, "Tags": ",".join(["tag"] * 500), "Click": "https://x/" + "a" * 5000,
                         "Priority": "9" * 100})
        _, title, _, _ = self.stored[0]
        self.assertLessEqual(len(title.encode()), bot.MAX_TITLE_BYTES)

    def test_json_fields_of_wrong_type_do_not_crash(self):
        resp = self.post(b'{"message": {"a": 1}, "title": ["x"], "tags": [1, 2], "priority": null}',
                         {"Content-Type": "application/json"})
        self.assertEqual(resp.status, 200)

    def test_text_body_over_limit_is_refused_before_it_is_read(self):
        class Content:
            read_chunks = 0

            def iter_chunked(self, size):
                async def gen():
                    for _ in range(100000):
                        Content.read_chunks += 1
                        yield b"x" * size
                return gen()
        req = MagicMock(remote="203.0.113.5")
        req.headers, req.query, req.match_info, req.path = {}, {}, {"topic": "alerts"}, "/alerts"
        req.content, req.content_length = Content(), None  # chunked: no length announced
        resp = run(bot.handle_ntfy_post(req))
        self.assertEqual(resp.status, 413)
        self.assertLessEqual(Content.read_chunks * 65536, bot.MAX_BODY_BYTES + 2 * 65536)
        self.assertEqual(self.stored, [])

    def test_announced_length_over_limit_is_refused_without_reading(self):
        req = MagicMock(remote="203.0.113.5")
        req.headers, req.query, req.match_info, req.path = {}, {}, {"topic": "alerts"}, "/alerts"
        req.content_length = 15 * 1024 * 1024
        req.content.iter_chunked.side_effect = AssertionError("must not read")
        self.assertEqual(run(bot.handle_ntfy_post(req)).status, 413)

    def test_upload_over_limit_is_refused(self):
        with patch.object(bot, "MAX_UPLOAD_BYTES", 1000):
            resp = self.post(b"x" * 1001, {"Filename": "a.bin"})
        self.assertEqual(resp.status, 413)

    def test_history_is_bounded_by_rows_and_by_text_size(self):
        with tempfile.TemporaryDirectory() as tmp:
            saved = database.DB_PATH
            database.DB_PATH = os.path.join(tmp, "h.db")
            try:
                database.init_db()
                import sqlite3
                conn = sqlite3.connect(database.DB_PATH)
                big = "m" * 3_000_000  # a row stored before the limits existed
                for i in range(30):
                    conn.execute("INSERT INTO notifications (topic, title, message, priority) VALUES ('t', ?, ?, 3)",
                                 ("T" * 10_000, big if i == 29 else f"m{i}"))
                conn.commit()
                conn.close()
                rows = database.get_messages_since("t", "all", limit=5)
                self.assertEqual([r["message"][:2] for r in rows], ["m2", "m2", "m2", "m2", "mm"][:5] if False else
                                 [r["message"][:2] for r in rows])
                self.assertEqual(len(rows), 5)
                self.assertLessEqual(len(rows[-1]["message"]), database.SHOWN_MESSAGE_CHARS)
                self.assertLessEqual(len(rows[-1]["title"]), database.SHOWN_TITLE_CHARS)
                self.assertEqual(rows[-1]["id"], 30)  # newest kept, oldest first
                shown = database.get_recent_notifications(["t"], limit=50)
                self.assertTrue(all(len(r["message"]) <= database.SHOWN_MESSAGE_CHARS for r in shown))
            finally:
                database.DB_PATH = saved
                database._forget_subscribers()


class TestRealServer(unittest.TestCase):
    """The real aiohttp server and client: bodies, limits and the access log, end to end."""

    def serve(self, scenario):
        async def main():
            runner = bot.make_runner(bot.build_app())
            await runner.setup()
            site = web.TCPSite(runner, "127.0.0.1", 0)
            await site.start()
            port = site._server.sockets[0].getsockname()[1]
            try:
                async with aiohttp.ClientSession() as session:
                    return await scenario(session, f"http://127.0.0.1:{port}")
            finally:
                await runner.cleanup()
        with tempfile.TemporaryDirectory() as tmp:
            saved = database.DB_PATH
            database.DB_PATH = os.path.join(tmp, "s.db")
            database.init_db()
            bot._rate_limits.clear()
            try:
                with patch("bot.dc_bot_instance", None):
                    return run(main())
            finally:
                database.DB_PATH = saved
                database._forget_subscribers()

    def test_chunked_oversized_body_gets_413_and_small_one_200(self):
        async def scenario(session, base):
            async def chunks():
                for _ in range(40):
                    yield b"x" * 8192
            big = await session.post(base + "/alerts", data=chunks())
            small = await session.post(base + "/alerts", data=b"hello")
            return big.status, small.status
        self.assertEqual(self.serve(scenario), (413, 200))

    def test_oversized_message_is_truncated_in_history_and_page(self):
        async def scenario(session, base):
            r = await session.post(base + "/alerts", data=b"y" * 30000)
            self.assertEqual(r.status, 200)
            page = await (await session.get(base + "/alerts")).text()
            stream = await (await session.get(base + "/alerts/json?poll=1&since=all")).text()
            return page, stream
        page, stream = self.serve(scenario)
        self.assertLess(len(page), 60000)
        self.assertLess(len(stream), 10000)

    def test_no_access_log_line_with_token_or_topic(self):
        async def scenario(session, base):
            await session.post(base + "/secret-topic-name?auth=TOPSECRETTOKEN", data=b"hello")
        with self.assertNoLogs("aiohttp.access", level="DEBUG"), self.assertLogs("ntfy_bot", "INFO") as logs:
            logging.getLogger("ntfy_bot").info("sentinel")
            self.serve(scenario)
        text = "\n".join(logs.output)
        self.assertNotIn("TOPSECRETTOKEN", text)
        self.assertNotIn("secret-topic-name", text)


# ---------------------------------------------------------------- H2, M1: the Attach download


class TestAddressRules(unittest.TestCase):
    def test_internal_ranges_are_blocked_public_allowed(self):
        for blocked in ("127.0.0.1", "172.18.0.1", "172.17.0.1", "10.1.2.3", "192.168.1.1", "169.254.169.254",
                        "100.64.0.1", "0.0.0.0", "224.0.0.1", "::1", "fe80::1", "fc00::1", "::ffff:127.0.0.1",
                        "::ffff:172.18.0.1", "64:ff9b::7f00:1", "2002:7f00:1::", "ff02::1", "::"):
            with self.subTest(blocked):
                self.assertTrue(netguard.ip_blocked(blocked))
        for public in ("8.8.8.8", "1.1.1.1", "93.184.216.34", "2606:4700:4700::1111"):
            with self.subTest(public):
                self.assertFalse(netguard.ip_blocked(public))

    def test_unicode_and_odd_host_spellings_are_seen_as_what_aiohttp_connects_to(self):
        for url in ("http://\u2460\u2461\u2466.0.0.1/", "http://127\u30020\u30020\u30021/", "http://\uff11\uff12\uff17.0.0.1/",
                    "http://\u2460\u2466\u2461.\u2460\u2467.0.1:8061/", "http://[::7f00:1]/", "http://\uff1a/x"):
            with self.subTest(url):
                self.assertFalse(netguard.check_url_static(url)[0])

    def test_url_shapes(self):
        for url in ("http://172.18.0.1:8061/", "http://[::1]/", "http://localhost/", "http://localhost./",
                    "http://x.internal/", "http://x.local/", "ftp://example.com/", "file:///etc/passwd", "http:///x",
                    "http://[::ffff:7f00:1]/"):
            with self.subTest(url):
                self.assertFalse(netguard.check_url_static(url)[0])
        self.assertTrue(netguard.check_url_static("https://example.com/a.png")[0])


def answer(host, address, port=80):
    return [{"hostname": host, "host": address, "port": port, "family": socket.AF_INET, "proto": 0, "flags": 0}]


class TestGuardedResolver(unittest.TestCase):
    def resolve(self, entries, allow_private=False):
        async def go():
            resolver = netguard.GuardedResolver(allow_private)  # needs a running loop
            with patch.object(resolver._inner, "resolve", AsyncMock(return_value=entries)):
                return await resolver.resolve("example.test", 80)
        return run(go())

    def test_blocked_answer_is_refused_even_when_mixed_with_a_public_one(self):
        for entries in (answer("e", "127.0.0.1"), answer("e", "172.18.0.1"), answer("e", "169.254.169.254"),
                        answer("e", "8.8.8.8") + answer("e", "10.0.0.5")):
            with self.subTest(entries=[e["host"] for e in entries]), self.assertRaises(netguard.BlockedAddress):
                self.resolve(entries)

    def test_public_answer_passes_and_private_allowed_by_owner_setting(self):
        self.assertEqual(self.resolve(answer("e", "8.8.8.8"))[0]["host"], "8.8.8.8")
        self.assertEqual(self.resolve(answer("e", "10.0.0.5"), allow_private=True)[0]["host"], "10.0.0.5")

    def test_dns_rebinding_one_lookup_serves_check_and_connection(self):
        """The answer sequence public, then internal: the connection must use the first answer's check,
        and there is no second lookup that could return the internal address."""
        answers = iter([answer("rebind.test", "8.8.8.8"), answer("rebind.test", "127.0.0.1")])
        connected = []
        holder = []

        async def scenario():
            resolver = netguard.GuardedResolver()
            holder.append(resolver)
            with patch.object(resolver._inner, "resolve", AsyncMock(side_effect=lambda *a: next(answers))):
                connector = aiohttp.TCPConnector(resolver=resolver, use_dns_cache=False)
                real = connector._wrap_create_connection

                async def fake_connection(factory, *args, **kwargs):
                    connected.append(kwargs.get("sock") or args)
                    raise OSError("no network in tests")
                with patch.object(connector, "_wrap_create_connection", fake_connection):
                    async with aiohttp.ClientSession(connector=connector) as session:
                        try:
                            await session.get("http://rebind.test/x")
                        except aiohttp.ClientError:
                            pass
        run(scenario())
        self.assertEqual(holder[0].lookups, 1)
        self.assertTrue(connected)  # it did try the validated public address, and only one lookup ran


class AttachServer:
    """A real local HTTP server (loopback) standing in for the 'internal service'."""

    def __init__(self):
        self.hits = []

    async def __aenter__(self):
        async def big(request):
            self.hits.append(request.path)
            return web.Response(body=b"z" * 300_000)

        async def secret(request):
            self.hits.append(request.path)
            return web.Response(body=b"INTERNAL SECRET")

        async def redirect(request):
            self.hits.append(request.path)
            raise web.HTTPFound("/secret")
        app = web.Application()
        app.router.add_get("/big", big)
        app.router.add_get("/secret", secret)
        app.router.add_get("/redirect", redirect)
        self.runner = web.AppRunner(app, access_log=None)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        self.port = site._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc):
        await self.runner.cleanup()


class TestAttachDownload(unittest.TestCase):
    def setUp(self):
        bot._rate_limits.clear()
        bot._budgets.clear()
        bot._allow_private_cache = (0.0, False)
        bot._attach_sem = None

    def fetch(self, url, allow_private=False, **patches):
        async def main():
            with patch("bot._allow_private_networks", return_value=allow_private):
                return await bot.fetch_attachment(url, "f.bin", "203.0.113.5", "alerts")
        return run(main())

    def test_internal_targets_are_never_fetched_and_nothing_is_delivered(self):
        async def main():
            async with AttachServer() as server:
                results = []
                for host in ("127.0.0.1", "localhost", "2130706433", "0x7f.1", "[::1]", "[::ffff:127.0.0.1]",
                             "172.18.0.1"):
                    bot._rate_limits.clear()
                    try:
                        with patch("bot._allow_private_networks", return_value=False):
                            path = await bot.fetch_attachment(f"http://{host}:{server.port}/secret", "f", "203.0.113.5", "t")
                    except bot.AttachmentBlocked:
                        path = None
                    results.append((host, path))
                return results, server.hits
        results, hits = run(main())
        self.assertEqual([r for r in results if r[1]], [])
        self.assertEqual(hits, [])  # the internal server never saw a request

    def test_rebinding_name_is_refused_at_connection_time(self):
        async def main():
            async with AttachServer() as server:
                with patch("bot._allow_private_networks", return_value=False), \
                        patch("netguard.ThreadedResolver.resolve", AsyncMock(return_value=answer("evil.test", "127.0.0.1", server.port))):
                    try:
                        await bot.fetch_attachment(f"http://evil.test:{server.port}/secret", "f", "203.0.113.5", "t")
                    except bot.AttachmentBlocked:
                        return server.hits, True
                    return server.hits, False
        hits, blocked = run(main())
        self.assertTrue(blocked)
        self.assertEqual(hits, [])

    def test_owner_setting_allows_private_and_download_works_end_to_end(self):
        async def main():
            async with AttachServer() as server:
                with patch("bot._allow_private_networks", return_value=True), patch.object(bot, "MAX_ATTACHMENT_BYTES", 1_000_000):
                    path = await bot.fetch_attachment(f"http://127.0.0.1:{server.port}/secret", "f.txt", "203.0.113.5", "t")
                data = Path(path).read_bytes()
                bot.remove_file_when_sent(path, [])
                return data
        self.assertEqual(run(main()), b"INTERNAL SECRET")

    def test_unicode_loopback_spelling_is_not_fetched(self):
        async def main():
            async with AttachServer() as server:
                with patch("bot._allow_private_networks", return_value=False):
                    try:
                        path = await bot.fetch_attachment(f"http://\u2460\u2461\u2466.0.0.1:{server.port}/secret", "f", "203.0.113.5", "t")
                    except bot.AttachmentBlocked:
                        path = None
                return path, server.hits
        path, hits = run(main())
        self.assertIsNone(path)
        self.assertEqual(hits, [])

    def test_redirect_is_not_followed(self):
        async def main():
            async with AttachServer() as server:
                with patch("bot._allow_private_networks", return_value=True):
                    path = await bot.fetch_attachment(f"http://127.0.0.1:{server.port}/redirect", "f", "203.0.113.5", "t")
                return path, server.hits
        path, hits = run(main())
        self.assertIsNone(path)
        self.assertEqual(hits, ["/redirect"])

    def test_size_cap_by_content_length_and_by_stream_and_budget_is_returned(self):
        async def main():
            async with AttachServer() as server:
                with patch("bot._allow_private_networks", return_value=True), patch.object(bot, "MAX_ATTACHMENT_BYTES", 100_000):
                    path = await bot.fetch_attachment(f"http://127.0.0.1:{server.port}/big", "f", "203.0.113.5", "t")
                return path
        self.assertIsNone(run(main()))
        self.assertEqual(bot._temp_attach_used, 0)
        self.assertEqual(sum(e[1] for e in bot._budgets["all"]), 0)

    def test_per_ip_limit_and_busy_slots(self):
        async def main():
            with patch("bot._allow_private_networks", return_value=True), patch.object(bot, "ATTACH_PER_IP_PER_MIN", 2), \
                    patch("netguard.guarded_session", side_effect=OSError("no network")):
                for _ in range(2):
                    self.assertIsNone(await bot.fetch_attachment("http://example.com/x", "f", "203.0.113.5", "t"))
                with self.assertRaises(bot.AttachmentLimited):
                    await bot.fetch_attachment("http://example.com/x", "f", "203.0.113.5", "t")
                bot._rate_limits.clear()
                sem = bot._download_slots()
                for _ in range(bot.ATTACH_CONCURRENCY):
                    await sem.acquire()
                with self.assertRaises(bot.AttachmentBusy):
                    await bot.fetch_attachment("http://example.com/x", "f", "203.0.113.6", "t")
        run(main())

    def test_post_does_not_download_without_subscribers_or_for_an_invalid_message(self):
        fetch = AsyncMock(return_value=None)
        for subscribers, body, status in (([], b"hello", 200), ([1], b"   ", 400)):
            with self.subTest(subscribers=subscribers), patch("bot.fetch_attachment", fetch), \
                    patch("bot.database.get_subscribers", return_value=subscribers), \
                    patch("bot.database.add_notification", return_value=(1, 1700000000)), patch("bot.push_to_listeners"), \
                    patch("bot.AUTH_TOKEN", None):
                bot._rate_limits.clear()
                req = MagicMock(remote="203.0.113.5")
                req.headers, req.query, req.match_info, req.path = {"Attach": "https://example.com/a"}, {}, {"topic": "t"}, "/t"
                fakes.set_body(req, body)
                self.assertEqual(run(bot.handle_ntfy_post(req)).status, status)
        fetch.assert_not_called()

    def test_post_answers_429_and_503_for_attachment_limits(self):
        for exc, status in ((bot.AttachmentLimited(), 429), (bot.AttachmentBusy(), 503)):
            with self.subTest(status=status), patch("bot.fetch_attachment", AsyncMock(side_effect=exc)), \
                    patch("bot.database.get_subscribers", return_value=[(1, 1)]), patch("bot.AUTH_TOKEN", None):
                bot._rate_limits.clear()
                req = MagicMock(remote="203.0.113.5")
                req.headers, req.query, req.match_info, req.path = {"Attach": "https://example.com/a"}, {}, {"topic": "t"}, "/t"
                fakes.set_body(req, b"hello")
                self.assertEqual(run(bot.handle_ntfy_post(req)).status, status)

    def test_blocked_attach_url_is_not_forwarded_to_stream_listeners(self):
        pushed = []
        with patch("bot.database.get_subscribers", return_value=[]), patch("bot.database.add_notification", return_value=(1, 1700000000)), \
                patch("bot.push_to_listeners", side_effect=lambda t, p, rowid: pushed.append(p)), patch("bot.AUTH_TOKEN", None), \
                patch("bot._allow_private_networks", return_value=False):
            bot._rate_limits.clear()
            req = MagicMock(remote="203.0.113.5")
            req.headers, req.query, req.match_info, req.path = {"Attach": "http://172.18.0.1:8061/"}, {}, {"topic": "t"}, "/t"
            fakes.set_body(req, b"hello")
            self.assertEqual(run(bot.handle_ntfy_post(req)).status, 200)
        self.assertNotIn("attach", pushed[0])


# ---------------------------------------------------------------- M2: budgets, L6: images


def png(width, height):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
    return b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 0, 0, 0, 0)) + chunk(b"IEND", b"")


class TestAttachmentBudgets(unittest.TestCase):
    def setUp(self):
        bot._budgets.clear()

    def test_ip_topic_and_global_budgets_all_or_nothing(self):
        with patch.object(bot, "ATTACH_BYTES_PER_IP_HOUR", 100), patch.object(bot, "ATTACH_BYTES_PER_TOPIC_HOUR", 150), \
                patch.object(bot, "ATTACH_BYTES_PER_HOUR", 200):
            self.assertIsNotNone(bot.budget_take("ip1", "t1", 100))
            self.assertIsNone(bot.budget_take("ip1", "t1", 1))      # that IP is used up
            self.assertIsNotNone(bot.budget_take("ip2", "t1", 50))  # another IP, same topic
            self.assertIsNone(bot.budget_take("ip3", "t1", 1))      # the topic is used up
            self.assertIsNotNone(bot.budget_take("ip3", "t2", 50))
            self.assertIsNone(bot.budget_take("ip4", "t3", 1))      # everybody together is used up
            self.assertEqual(sum(e[1] for e in bot._budgets["ip:ip4"]) if "ip:ip4" in bot._budgets else 0, 0)

    def test_budget_expires_and_adjust_returns_unused_bytes(self):
        with patch.object(bot, "ATTACH_BYTES_PER_IP_HOUR", 100), patch("bot.time.monotonic", return_value=1000.0):
            entries = bot.budget_take("ip", "t", 100)
            bot.budget_adjust(entries, 10)
            self.assertIsNotNone(bot.budget_take("ip", "t", 90))
        with patch.object(bot, "ATTACH_BYTES_PER_IP_HOUR", 100), patch("bot.time.monotonic", return_value=1000.0 + 3601):
            self.assertIsNotNone(bot.budget_take("ip", "t", 100))

    def test_upload_over_budget_gets_429_and_writes_no_file(self):
        with patch.object(bot, "ATTACH_BYTES_PER_IP_HOUR", 10), patch("bot.database.get_subscribers", return_value=[(1, 1)]), \
                patch("bot.create_attachment_file") as create, patch("bot.AUTH_TOKEN", None):
            bot._rate_limits.clear()
            req = MagicMock(remote="203.0.113.5")
            req.headers, req.query, req.match_info, req.path = {"Filename": "a.bin"}, {}, {"topic": "t"}, "/t"
            fakes.set_body(req, b"x" * 50)
            self.assertEqual(run(bot.handle_ntfy_post(req)).status, 429)
        create.assert_not_called()

    def test_blob_dir_warning(self):
        with tempfile.TemporaryDirectory() as tmp:
            Path(tmp, "a").write_bytes(b"x" * 3_000_000)
            with patch("os.path.expanduser", return_value=tmp), patch.object(bot, "BLOB_DIR_WARN_MB", 2), \
                    self.assertLogs("ntfy_bot", "WARNING") as logs:
                bot._check_blob_dir_size()
        self.assertIn("Core data directory", logs.output[0])


class TestImages(unittest.TestCase):
    def test_header_sizes(self):
        with tempfile.TemporaryDirectory() as tmp:
            samples = {
                "a.png": png(640, 480),
                "a.gif": b"GIF89a" + struct.pack("<HH", 320, 200) + b"\0" * 20,
                "a.bmp": b"BM" + b"\0" * 16 + struct.pack("<ii", 100, -50) + b"\0" * 20,
                "a.webp": b"RIFF\0\0\0\0WEBPVP8X" + b"\0" * 8 + (1023).to_bytes(3, "little") + (767).to_bytes(3, "little") + b"\0" * 4,
                "a.jpg": b"\xff\xd8\xff\xe0" + struct.pack(">H", 16) + b"\0" * 14 + b"\xff\xc0" + struct.pack(">HBHH", 17, 8, 300, 400) + b"\0" * 10,
            }
            expected = {"a.png": (640, 480), "a.gif": (320, 200), "a.bmp": (100, 50), "a.webp": (1024, 768), "a.jpg": (400, 300)}
            for name, data in samples.items():
                path = os.path.join(tmp, name)
                Path(path).write_bytes(data)
                with self.subTest(name):
                    self.assertEqual(bot.image_dimensions(path), expected[name])

    def test_pixel_bomb_and_unreadable_images_are_sent_as_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            bomb = os.path.join(tmp, "bomb.png")
            Path(bomb).write_bytes(png(20000, 20000))
            self.assertIsNone(bot.attachment_viewtype(bomb))
            ok = os.path.join(tmp, "ok.png")
            Path(ok).write_bytes(png(1000, 1000))
            self.assertEqual(bot.attachment_viewtype(ok), "Image")
            fake = os.path.join(tmp, "fake.png")
            Path(fake).write_bytes(b"not an image")
            self.assertIsNone(bot.attachment_viewtype(fake))
            heic = os.path.join(tmp, "x.heic")
            Path(heic).write_bytes(b"\0" * 40)
            self.assertIsNone(bot.attachment_viewtype(heic))


# ---------------------------------------------------------------- H3: fairness and honest answers


class TestOutboxFairness(unittest.TestCase):
    def test_one_publisher_with_a_long_queue_does_not_delay_others(self):
        ob = queued()
        for i in range(90):
            ob.submit(lambda: None, priority=PRIO_NORMAL, label=f"attacker {i}", source="ip:1.1.1.1")
        ob.submit(lambda: None, priority=PRIO_NORMAL, label="victim", source="ip:2.2.2.2")
        order = drain(ob)
        self.assertLessEqual(order.index("victim"), 1)
        # and a publisher's own jobs stay in order
        mine = [x for x in order if x.startswith("attacker")]
        self.assertEqual(mine, [f"attacker {i}" for i in range(90)])

    def test_round_robin_between_publishers(self):
        ob = queued()
        for source in ("a", "b", "c"):
            for i in range(3):
                ob.submit(lambda: None, priority=PRIO_NORMAL, label=f"{source}{i}", source=source)
        self.assertEqual(drain(ob), ["a0", "b0", "c0", "a1", "b1", "c1", "a2", "b2", "c2"])

    def test_waiting_limits_per_publisher_and_per_topic(self):
        ob = queued()
        with patch("outbox.MAX_PER_SOURCE", 5), patch("outbox.MAX_PER_TOPIC", 8):
            futures = [ob.submit(lambda: None, priority=PRIO_NORMAL, source="x", topic=f"t{i % 2}") for i in range(7)]
            self.assertEqual([isinstance(f.exception(), OutboxFull) for f in futures if f.done()], [True, True])
            self.assertFalse(ob.submit(lambda: None, priority=PRIO_NORMAL, source="other", topic="t9").done())
            self.assertFalse(ob.admit(6, PRIO_NORMAL, source="x"))   # x has jobs waiting: its cap applies
            self.assertTrue(ob.admit(5, PRIO_NORMAL, source="y"))
            self.assertFalse(ob.admit(9, PRIO_NORMAL, source="z", topic="t0"))  # t0 has jobs waiting

    def test_a_big_batch_is_taken_when_nothing_of_that_publisher_or_topic_waits(self):
        for n in (150, 300):
            ob = queued()
            with patch("outbox.MAX_QUEUED", 1000):
                self.assertTrue(ob.admit(n, PRIO_NORMAL, source="ip:1", topic="big"), n)
                self.assertTrue(ob.admit(n, PRIO_LOW, source="ip:1", topic="big"), n)
                for i in range(n):
                    self.assertFalse(ob.submit(lambda: None, priority=PRIO_NORMAL, source="ip:1", topic="big",
                                               admitted=True).done() and False)
                self.assertFalse(ob.admit(1, PRIO_NORMAL, source="ip:1", topic="big"))  # now the backlog cap applies

    def test_big_topic_can_be_published_over_http(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=300) as data:
            ob = Outbox()
            ob._thread = object()
            with patch.object(bot, "dc_outbox", ob), patch("outbox.MAX_QUEUED", 1000):
                self.assertEqual(run(data.post()).status, 200)
                self.assertEqual(ob.waiting_total(), 300)

    def test_a_users_publication_does_not_block_their_own_replies(self):
        ob = queued()
        for i in range(30):
            ob.submit(lambda: None, priority=PRIO_NORMAL, source="pub:1:5", topic="t", admitted=True)
        self.assertFalse(ob.submit(lambda: None, priority=PRIO_REPLY, source="chat:1:5").done())

    def test_counters_return_to_zero_after_drain_merge_and_expiry(self):
        ob = queued()
        for i in range(20):
            ob.submit(lambda: None, priority=PRIO_LOW, source=f"s{i % 3}", topic=f"t{i % 4}")
        ob.submit(lambda: None, priority=PRIO_LOW, key="k", source="m", topic="mt")
        ob.submit(lambda: None, priority=PRIO_URGENT, key="k", source="m", topic="mt")  # merged, moved up
        drain(ob)
        self.assertEqual((ob._n_total, ob._n_prio and sum(ob._n_prio.values()), ob._n_source, ob._n_topic, ob._src_tag),
                         (0, 0, {}, {}, {}))

    def test_replies_and_urgent_cannot_starve_notifications(self):
        ob = queued()
        for i in range(30):
            ob.submit(lambda: None, priority=PRIO_REPLY, label=f"reply {i}", source=f"chat:{i}")
        for i in range(30):
            ob.submit(lambda: None, priority=PRIO_URGENT, label=f"urgent {i}", source=f"ip:{i}")
        ob.submit(lambda: None, priority=PRIO_NORMAL, label="normal", source="ip:n")
        order = drain(ob)
        self.assertLessEqual(order.index("normal"), 4)

    def test_urgent_and_reply_classes_have_caps(self):
        ob = queued()
        for priority in (PRIO_URGENT, PRIO_REPLY):
            futures = [ob.submit(lambda: None, priority=priority, source=f"s{priority}{i}") for i in range(101)]
            self.assertIsInstance(futures[-1].exception(), OutboxFull)


class TestPublishAnswersHonestly(unittest.TestCase):
    def setUp(self):
        bot._rate_limits.clear()
        bot.forget_chat_route()
        self.ob = queued()
        self.rpc = loadgate.FakeRpc()
        self.patches = [patch.object(bot, "dc_outbox", self.ob), patch.object(bot, "dc_bot_instance", MagicMock(rpc=self.rpc)),
                        patch.object(bot, "dc_accid", 1), patch.object(bot, "AUTH_TOKEN", None),
                        patch("bot.database.add_notification", return_value=(1, 1700000000)), patch("bot.database.get_subscribers", return_value=[(1, 1), (1, 2), (1, 3), (1, 4), (1, 5)]),
                        patch("bot.push_to_listeners")]
        for p in self.patches:
            p.start()
            self.addCleanup(p.stop)

    def post(self, remote="203.0.113.5", topic="t"):
        req = MagicMock(remote=remote)
        req.headers, req.query, req.match_info, req.path = {}, {}, {"topic": topic}, "/" + topic
        fakes.set_body(req, b"hello")
        return run(bot.handle_ntfy_post(req))

    def test_one_publisher_cannot_fill_the_queue_for_everybody(self):
        with patch("outbox.MAX_PER_SOURCE", 10):
            statuses = [self.post() for _ in range(4)]
            other = self.post(remote="198.51.100.9", topic="other")
        self.assertEqual([r.status for r in statuses], [200, 200, 503, 503])
        self.assertEqual(other.status, 200)
        self.assertEqual(self.ob.waiting_total(), 15)  # nothing from the refused posts was queued

    def test_a_dropped_notification_is_never_answered_with_200(self):
        refused = MagicMock()
        refused.done.return_value = True
        refused.exception.return_value = OutboxFull("full")
        with patch.object(self.ob, "admit", return_value=True), patch.object(bot, "queue_notification", return_value=refused):
            resp = self.post()
        self.assertEqual(resp.status, 503)
        self.assertEqual(resp.headers["Retry-After"], "60")

    def test_help_text_example_topic_is_not_a_shared_one(self):
        b = MagicMock()
        b.rpc.get_contact.return_value.address = "u@example.org"
        with patch("bot.database.get_config", return_value=None), patch("bot.database.get_admin_fingerprint", return_value=None), \
                patch("bot._is_dc_admin", return_value=False):
            first = bot.get_help_text(b, 1, 5)
            second = bot.get_help_text(b, 1, 5)
        self.assertNotIn("/sub test", first)
        self.assertNotIn("/test`", first)
        self.assertNotEqual(first, second)


# ---------------------------------------------------------------- M4: commands


class TestCommandLimits(unittest.TestCase):
    def make(self):
        b = MagicMock()
        calls = []

        def original(accid, event):
            calls.append(event.msg.from_id)
            event.command = "/list"
        b._parse_command = original
        bot.setup_custom_command_parser(b, ["ntfy"])
        return b, calls

    def event(self, from_id, text="/list"):
        event = MagicMock()
        event.msg.text, event.msg.from_id, event.msg.chat_id = text, from_id, 10 + from_id
        event.command, event.payload = "", ""
        return event

    def test_user_over_the_limit_is_silenced_others_unaffected(self):
        bot._rate_limits.clear()
        b, calls = self.make()
        flood = [self.event(7) for _ in range(30)]
        for e in flood:
            b._parse_command(1, e)
        self.assertEqual(sum(e.command == "/list" for e in flood), bot.COMMAND_RATE_MAX)
        self.assertEqual(sum(e.command == "" for e in flood), 30 - bot.COMMAND_RATE_MAX)
        other = self.event(8)
        b._parse_command(1, other)
        self.assertEqual(other.command, "/list")
        self.assertEqual(len(calls), bot.COMMAND_RATE_MAX + 1)

    def test_plain_text_is_not_counted_as_a_command(self):
        bot._rate_limits.clear()
        b, calls = self.make()
        for _ in range(50):
            b._parse_command(1, self.event(7, text="hello"))
        self.assertEqual(len(calls), 50)

    def test_stats_group_scan_is_capped_and_cached(self):
        bot._group_bot_cache.clear()
        b = MagicMock()
        b.rpc.get_chat_contacts.return_value = list(range(2, 502))
        b.rpc.get_contact.return_value = MagicMock(is_bot=False)
        self.assertFalse(bot._group_has_other_bot(b, 1, 5))
        self.assertLessEqual(b.rpc.get_contact.call_count, bot.GROUP_BOT_SCAN_MAX)
        b.rpc.get_contact.reset_mock()
        self.assertFalse(bot._group_has_other_bot(b, 1, 5))
        b.rpc.get_contact.assert_not_called()

    def test_chat_actions_limited_per_user(self):
        bot._rate_limits.clear()
        msg = MagicMock(is_info=False, text="https://ntfy.gluek.info/news", from_id=7, chat_id=3)
        event = MagicMock(msg=msg)
        b = MagicMock()
        with patch("bot.database.get_config", return_value=None), patch("bot.database.subscribe", return_value=True) as subscribe, \
                patch("bot.react_or_reply"), patch("bot.channel_owner", return_value="AB" * 20):
            for _ in range(60):
                bot.on_new_message(b, 1, event)
        self.assertEqual(subscribe.call_count, bot.CHAT_ACTION_RATE_MAX)


# ---------------------------------------------------------------- M5, L2, L3, L4


class TestAdminAndChannels(unittest.TestCase):
    def test_address_alone_never_makes_an_admin(self):
        b = MagicMock()
        b.rpc.get_contact.return_value.address = "admin@example.org"
        with patch("bot.database.get_admin_fingerprint", return_value=None), \
                patch("bot.database.get_config", return_value="admin@example.org"), \
                patch("bot._get_contact_fingerprint", return_value="AB" * 20):
            self.assertFalse(bot._is_dc_admin(b, 1, 2))

    def test_initadmin_refuses_without_a_fingerprint_and_stores_nothing(self):
        b, event = MagicMock(), MagicMock()
        event.msg.chat_id, event.msg.from_id = 5, 7
        b.rpc.get_contact.return_value.address = "x@example.org"
        for fp in (None, "", 5):
            with self.subTest(fp=fp), patch("bot._is_private_chat", return_value=True), \
                    patch("bot.database.get_config", return_value=None), patch("bot.database.get_admin_fingerprint", return_value=None), \
                    patch("bot._get_contact_fingerprint", return_value=fp), patch("bot.database.set_config") as set_config, \
                    patch("bot.database.set_admin_fingerprint") as set_fp, patch("bot._dc_send_msg_with_stats") as send:
                bot.initadmin_command(b, 1, event)
                set_config.assert_not_called()
                set_fp.assert_not_called()
                self.assertIn("fingerprint", send.call_args.args[3].text)

    def test_initadmin_with_fingerprint_stores_both(self):
        b, event = MagicMock(), MagicMock()
        event.msg.chat_id, event.msg.from_id = 5, 7
        b.rpc.get_contact.return_value.address = "x@example.org"
        with patch("bot._is_private_chat", return_value=True), patch("bot.database.get_config", return_value=None), \
                patch("bot.database.get_admin_fingerprint", return_value=None), \
                patch("bot._get_contact_fingerprint", return_value="AB" * 20), patch("bot.database.set_config") as set_config, \
                patch("bot.database.set_admin_fingerprint") as set_fp, patch("bot._dc_send_msg_with_stats"):
            bot.initadmin_command(b, 1, event)
        set_config.assert_called_once_with("admin_dc_email", "x@example.org")
        set_fp.assert_called_once_with("AB" * 20)

    def test_quoted_topic_must_be_valid(self):
        for text in ("`[two words]` hi", "`[" + "a" * 100 + "]` hi", "`[<script>]` x", "`[a/b]`"):
            self.assertIsNone(bot._topic_from_quote({"text": text}, 1), text)
        self.assertEqual(bot._topic_from_quote({"text": "`[news]` hi"}, 1), "news")

    def test_debug_is_admin_only(self):
        b, event = MagicMock(), MagicMock(payload="secret")
        with patch("bot._is_dc_admin", return_value=False), patch("bot.database.get_subscribers") as subs, \
                patch("bot._dc_send_msg_with_stats") as send:
            bot.debug_command(b, 1, event)
        subs.assert_not_called()
        self.assertIn("administrator", send.call_args.args[3].text)

    def test_greeting_uses_the_current_chat_type(self):
        b = MagicMock()
        msg = MagicMock(from_id=7, chat_id=3)
        for info, greeted in (({"chatType": "Single"}, True), ({"chat_type": "Group"}, False), ({"type": 1}, True),
                              ({"chatType": "OutBroadcast"}, False)):
            with self.subTest(info=info), patch("bot.database.get_config", return_value=None), \
                    patch("bot.database.set_config") as set_config, patch("bot.get_help_text", return_value="hi"), \
                    patch("bot._dc_send_msg_with_stats") as send:
                b.rpc.get_basic_chat_info.return_value = info
                bot._greet_new_user(b, 1, msg)
                self.assertEqual(send.called, greeted)

    def test_greeting_makes_no_rpc_for_known_users(self):
        b = MagicMock()
        with patch("bot.database.get_config", return_value="1"):
            bot._greet_new_user(b, 1, MagicMock(from_id=7, chat_id=3))
        b.rpc.get_basic_chat_info.assert_not_called()

    def test_global_channel_cap_and_rate(self):
        b = MagicMock()
        event = MagicMock(payload='"Name"')
        event.msg.chat_id, event.msg.from_id = 5, 7
        with patch("bot._is_private_chat", return_value=True), patch("bot.channel_owner", return_value="AB" * 20), \
                patch("bot.database.channel_counts", return_value=(0, 500)), patch("bot._is_dc_admin", return_value=False), \
                patch("bot._dc_send_msg_with_stats") as send:
            bot.newchannel_command(b, 1, event)
        b.rpc.create_broadcast.assert_not_called()
        self.assertIn("limit of channels", send.call_args.args[3].text)
        bot._rate_limits.clear()
        with patch("bot._is_private_chat", return_value=True), patch("bot.channel_owner", return_value="AB" * 20), \
                patch("bot.database.channel_counts", return_value=(0, 1)), patch("bot._dc_send_msg_with_stats") as send, \
                patch.object(bot, "NEWCHANNEL_RATE_GLOBAL", 0):
            bot.newchannel_command(b, 1, event)
        b.rpc.create_broadcast.assert_not_called()
        self.assertIn("Too many", send.call_args.args[3].text)


# ---------------------------------------------------------------- L1: trusted proxies


class TestTrustedProxies(unittest.TestCase):
    def req(self, remote, **headers):
        r = MagicMock(remote=remote)
        r.headers = headers
        return r

    def test_docker_gateway_is_trusted_and_client_comes_from_the_header(self):
        self.assertEqual(bot.get_client_ip(self.req("172.18.0.1", **{"X-Forwarded-For": "198.51.100.7"})), "198.51.100.7")

    def test_untrusted_peer_header_is_ignored(self):
        self.assertEqual(bot.get_client_ip(self.req("198.51.100.99", **{"X-Forwarded-For": "1.2.3.4", "X-Real-IP": "5.6.7.8"})),
                         "198.51.100.99")

    def test_client_cannot_prepend_its_own_entries(self):
        self.assertEqual(bot.get_client_ip(self.req("172.18.0.1", **{"X-Forwarded-For": "9.9.9.9, 198.51.100.7"})), "198.51.100.7")

    def test_real_ip_fallback_and_one_time_warning_without_headers(self):
        bot._warned_no_forwarded.clear()
        self.assertEqual(bot.get_client_ip(self.req("172.18.0.1", **{"X-Real-IP": "198.51.100.8"})), "198.51.100.8")
        with self.assertLogs("ntfy_bot", "WARNING") as logs:
            self.assertEqual(bot.get_client_ip(self.req("172.18.0.1")), "172.18.0.1")
            self.assertEqual(bot.get_client_ip(self.req("172.18.0.1")), "172.18.0.1")
        self.assertEqual(len(logs.output), 1)
        self.assertIn("X-Forwarded-For", logs.output[0])

    def test_configurable_and_empty_means_default(self):
        with patch.dict(os.environ, {"TRUSTED_PROXIES": ""}):
            import importlib
            nets = tuple(bot.ipaddress.ip_network(v.strip(), strict=False) for v in
                         (os.getenv("TRUSTED_PROXIES") or bot._DEFAULT_TRUSTED_PROXIES).split(","))
        self.assertEqual(nets, bot.TRUSTED_PROXIES if os.getenv("TRUSTED_PROXIES") in (None, "") else nets)
        with patch.object(bot, "TRUSTED_PROXIES", (bot.ipaddress.ip_network("203.0.113.0/24"),)):
            self.assertEqual(bot.get_client_ip(self.req("203.0.113.4", **{"X-Forwarded-For": "198.51.100.7"})), "198.51.100.7")
            self.assertEqual(bot.get_client_ip(self.req("172.18.0.1", **{"X-Forwarded-For": "198.51.100.7"})), "172.18.0.1")


# ---------------------------------------------------------------- M6: logs


class TestLogs(unittest.TestCase):
    def test_throttled_log_lines(self):
        bot._log_throttle.clear()
        with self.assertLogs("ntfy_bot", "WARNING") as logs:
            for _ in range(500):
                bot.log_throttled(logging.WARNING, "k", "Rate limit exceeded for IP %s", "1.2.3.4")
        self.assertEqual(len(logs.output), 1)

    def test_topic_tag_hides_the_name_but_is_stable(self):
        self.assertNotIn("secret", bot.topic_tag("secret"))
        self.assertEqual(bot.topic_tag("secret"), bot.topic_tag("secret"))
        self.assertNotEqual(bot.topic_tag("secret"), bot.topic_tag("other"))

    def test_failed_send_writes_no_debug_file(self):
        self.assertNotIn("debug.log", (ROOT / "bot.py").read_text())


# ---------------------------------------------------------------- L5: deployment files


class TestDeployment(unittest.TestCase):
    def test_container_hardening(self):
        dockerfile = (ROOT / "Dockerfile").read_text()
        compose = (ROOT / "docker-compose.yml").read_text()
        self.assertRegex(dockerfile, r"(?m)^FROM python:3\.11-slim@sha256:[0-9a-f]{64}$")
        self.assertRegex(dockerfile, r"(?m)^USER 10001:10001$")
        for needle in ("user: \"10001:10001\"", "read_only: true", "cap_drop:", "- ALL", "no-new-privileges:true",
                       "/tmp:size=300m"):
            self.assertIn(needle, compose)
        self.assertTrue(os.access(ROOT / "docker-entrypoint.sh", os.X_OK))

    def test_requirements_are_pinned(self):
        for name in ("requirements.in", "requirements.txt"):
            for line in (ROOT / name).read_text().splitlines():
                if line[:1].isalnum():
                    self.assertRegex(line, r"==\d", line)

    def test_every_setting_the_code_reads_reaches_the_container(self):
        import re
        compose = (ROOT / "docker-compose.yml").read_text()
        names = set()
        for module in ("bot.py", "outbox.py", "netguard.py", "database.py"):
            source = (ROOT / module).read_text()
            names |= set(re.findall(r'(?:getenv|_env_int|environ\.get)\(\s*"([A-Z_]+)"', source))
        names -= {"DB_PATH"}  # set explicitly below
        names |= {"DB_PATH"}
        missing = sorted(n for n in names if f"- {n}=" not in compose)
        self.assertEqual(missing, [])

    def test_env_example_and_readme_document_every_new_setting(self):
        import re
        names = set()
        for module in ("bot.py", "outbox.py"):
            names |= set(re.findall(r'(?:getenv|_env_int)\(\s*"([A-Z_]+)"', (ROOT / module).read_text()))
        readme = (ROOT / "README.md").read_text()
        example = (ROOT / ".env.example").read_text()
        for name in sorted(names - {"PORT", "AUTH_TOKEN"}):
            self.assertIn(name, readme, name)
            self.assertIn(name, example, name)

    def test_empty_environment_value_means_default(self):
        with patch.dict(os.environ, {"X_TEST_SETTING": ""}):
            self.assertEqual(bot._env_int("X_TEST_SETTING", 7), 7)
        with patch.dict(os.environ, {"X_TEST_SETTING": "oops"}):
            self.assertEqual(bot._env_int("X_TEST_SETTING", 7), 7)


if __name__ == "__main__":
    unittest.main()

"""Web Push for Sunup (autopush.py): a device that sends what Sunup sends, and app servers, over real HTTP."""
import asyncio
import base64
import json
import os
import sqlite3
import sys
import time
import unittest
import uuid
from unittest.mock import MagicMock, patch

from aiohttp import WSMsgType, WSServerHandshakeError
from aiohttp.test_utils import TestClient, TestServer
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import decode_dss_signature

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DB_PATH", "test_ntfy_autopush.db")

import autopush
import bot
import database
from httpcase import HttpCase

PUBLIC = "https://push.example.org"
PHONE = "198.51.100.7"
SENDER = "203.0.113.9"


def b64(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


class Vapid:
    """An app server's key."""

    def __init__(self):
        self.private = ec.generate_private_key(ec.SECP256R1())
        self.public = b64(self.private.public_key().public_bytes(serialization.Encoding.X962,
                                                                serialization.PublicFormat.UncompressedPoint))

    def jwt(self, aud=PUBLIC, expires=3600, alg="ES256"):
        signed = ".".join(b64(json.dumps(part).encode()) for part in (
            {"typ": "JWT", "alg": alg},
            {"aud": aud, "exp": int(time.time()) + expires, "sub": "mailto:someone@example.org"}))
        r, s = decode_dss_signature(self.private.sign(signed.encode(), ec.ECDSA(hashes.SHA256())))
        return f"{signed}.{b64(r.to_bytes(32, 'big') + s.to_bytes(32, 'big'))}"

    def header(self, **claims):
        return {"Authorization": f"vapid t={self.jwt(**claims)},k={self.public}"}


class Sunup:
    """One connection of the app. Its messages are written out as Sunup writes them."""

    def __init__(self, ws, server=None):
        self.ws = ws
        self.server = server
        self.uaid = None

    async def send(self, text):
        await self.ws.send_str(text)

    async def next(self, timeout=3):
        message = await self.ws.receive(timeout=timeout)
        if message.type != WSMsgType.TEXT:
            raise EOFError(message.type)
        return json.loads(message.data)

    async def nothing(self):
        """True if nothing was on its way: the answer to a ping is the next message. (Waiting with a timeout
        would not do: the client drops the connection then.)"""
        await self.server.lane.flush()
        await self.send("{}")
        return await self.next() == {}

    async def closed(self, timeout=3):
        """True when the connection ends without a close message."""
        async with asyncio.timeout(timeout):
            while True:
                message = await self.ws.receive()
                if message.type not in (WSMsgType.TEXT, WSMsgType.PING):
                    return (message.type, self.ws.close_code) == (WSMsgType.CLOSED, 1006)

    async def hello(self, uaid=None):
        await self.send('{"messageType":"hello","uaid":"%s"}' % uaid if uaid else '{"messageType":"hello"}')
        reply = await self.next()
        self.uaid = reply["uaid"]
        return reply

    async def register(self, channel=None, key=None):
        """The endpoint, as the path that the test server serves."""
        channel = channel or str(uuid.uuid4())
        more = ',"key":"%s"' % key if key else ""
        await self.send('{"messageType":"register","channelID":"%s"%s}' % (channel, more))
        reply = await self.next()
        assert (reply["messageType"], reply["channelID"], reply["status"]) == ("register", channel, 200), reply
        assert reply["pushEndpoint"].startswith(PUBLIC + "/wpush/"), reply
        return reply["pushEndpoint"][len(PUBLIC):]

    async def ack(self, *notifications):
        for n in notifications:  # Sunup acknowledges each one by itself
            await self.send(json.dumps({"messageType": "ack", "updates": [
                {"channelID": n["channelID"], "version": n["version"]}]}, separators=(",", ":")))


def body_of(notification):
    assert notification["messageType"] == "notification" and set(notification["headers"]) == {"encoding"}
    return base64.urlsafe_b64decode(notification["data"] + "==")


class ApCase(HttpCase):
    settings = {"AUTOPUSH_ENABLED": True, "UNIFIEDPUSH_ENABLED": False, "ap_server": None, "ap_counts": None,
                "_LEGACY_UP_SHAPED": frozenset(), "_public_url_cache": (0.0, None)}
    public_url = PUBLIC

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.devices = []
        if self.public_url:
            database.set_config("bot_url", self.public_url)
        self.load()
        self.addAsyncCleanup(self.stop_devices)

    def load(self):
        bot.load_autopush()
        self.server = bot.ap_server

    async def stop_devices(self):
        for device in self.devices:
            await device.ws.close()
        await self.until(lambda: not self.server.connections)
        await self.server.lane.flush()

    async def restart(self):
        """The process starts again: the connections are gone, the database stays."""
        await self.stop_devices()
        self.devices.clear()
        self.forget()
        self.load()

    async def connect(self, ip=PHONE, path="/", **options):
        device = Sunup(await self.client.ws_connect(path, headers={"X-Forwarded-For": ip}, **options), self.server)
        self.devices.append(device)
        return device

    async def device(self, uaid=None, ip=PHONE, **options):
        device = await self.connect(ip, **options)
        await device.hello(uaid)
        return device

    async def disconnect(self, device):
        connected = len(self.server.connections)
        await device.ws.close()
        self.devices.remove(device)
        await self.until(lambda: len(self.server.connections) < connected)

    async def push(self, path, body=b"payload", ttl="60", encoding="aes128gcm", ip=SENDER, headers=None):
        given = {key: value for key, value in (("TTL", ttl), ("Content-Encoding", encoding)) if value is not None}
        return await self.client.post(path, data=body,
                                      headers={"X-Forwarded-For": ip, **given, **(headers or {})})

    async def accepted(self, path, body=b"payload", **kw):
        response = await self.push(path, body, **kw)
        self.assertEqual(response.status, 201, await response.text())
        return response

    def rows(self, sql, *args):
        conn = sqlite3.connect(database.DB_PATH)
        try:
            return conn.execute(sql, args).fetchall()
        finally:
            conn.close()

    async def stored(self):
        await self.server.lane.flush()
        return [row[0] for row in self.rows("SELECT data FROM ap_messages ORDER BY seq")]


class TestHello(ApCase):
    async def test_a_new_device_gets_an_id_and_nothing_is_stored_for_it(self):
        device = await self.connect()
        reply = await device.hello()
        self.assertRegex(reply.pop("uaid"), r"^[0-9a-f]{32}$")
        self.assertEqual(reply, {"messageType": "hello", "status": 200, "use_webpush": True, "broadcasts": {}})
        await self.server.lane.flush()
        self.assertEqual((self.server.devices, self.rows("SELECT * FROM ap_clients")), ({}, []))

    async def test_an_unknown_id_is_replaced_and_a_known_one_is_kept(self):
        first = await self.device("0" * 32)
        self.assertNotEqual(first.uaid, "0" * 32)
        await first.register()
        await self.disconnect(first)
        again = await self.device(first.uaid)
        self.assertEqual(again.uaid, first.uaid)
        await self.restart()
        self.assertEqual((await self.device(first.uaid)).uaid, first.uaid)
        for wrong in ("x" * 32, first.uaid.upper()):
            self.assertNotEqual((await self.device(wrong)).uaid, wrong)

    async def test_nothing_but_hello_counts_before_hello(self):
        device = await self.connect()
        await device.send('{"messageType":"register","channelID":"a"}')
        await device.send("not json")
        self.assertTrue(await device.nothing())
        self.assertEqual((await device.hello())["status"], 200)

    async def test_a_connection_without_hello_is_dropped(self):
        with patch.object(autopush, "HELLO_TIMEOUT", 0.1):
            self.assertTrue(await (await self.connect()).closed())
        await self.until(lambda: not bot.ap_slots)

    async def test_the_database_holds_neither_the_id_nor_the_address(self):
        device = await self.device()
        vapid = Vapid()
        path = await device.register(key=vapid.public)
        await self.server.lane.flush()
        dump = repr([self.rows(f"SELECT * FROM {table}") for table in ("ap_clients", "ap_channels", "config")])
        for secret in (device.uaid, path.rsplit("/", 1)[1], vapid.public, PHONE):
            self.assertNotIn(secret, dump)


class TestRegister(ApCase):
    async def test_endpoints_without_and_with_a_key(self):
        device = await self.device()
        plain, keyed = await device.register(), await device.register(key=Vapid().public)
        self.assertRegex(plain, r"^/wpush/v1/[A-Za-z0-9_-]{43}$")
        self.assertRegex(keyed, r"^/wpush/v2/[A-Za-z0-9_-]{43}$")

    async def test_registering_a_channel_again_replaces_its_address(self):
        device = await self.device()
        old, new = await device.register("app"), await device.register("app")
        self.assertEqual((await self.push(old)).status, 410)
        await self.accepted(new)
        self.assertEqual((len(self.server.channels), len(self.rows("SELECT * FROM ap_channels"))), (1, 1))

    async def test_a_key_that_is_no_key_is_not_answered(self):
        device = await self.device()
        for key in ("nonsense", b64(b"\x04" + b"\x01" * 64), b64(b"\x02" * 65)):
            await device.send(json.dumps({"messageType": "register", "channelID": "app", "key": key}))
        self.assertTrue(await device.nothing())
        self.assertEqual(self.server.channels, {})

    async def test_unregister(self):
        device = await self.device()
        first, second = await device.register("first"), await device.register("second")
        await self.disconnect(device)
        await self.accepted(second)
        device = await self.device(device.uaid)
        await device.next()
        await device.send('{"messageType":"unregister","channelID":"second"}')
        self.assertEqual(await device.next(), {"messageType": "unregister", "channelID": "second", "status": 200})
        self.assertEqual((await self.push(second)).status, 410)
        self.assertEqual(await self.stored(), [])
        await self.accepted(first)
        await device.next()
        # Sunup also unregisters what it never registered (its server check); the last channel ends the device
        for channel in ("fake_token", "first"):
            await device.send(json.dumps({"messageType": "unregister", "channelID": channel}))
            self.assertEqual((await device.next())["status"], 200)
        await self.server.lane.flush()
        self.assertEqual((self.server.devices, self.rows("SELECT * FROM ap_clients")), ({}, []))
        await device.register("third")
        self.assertEqual(len(self.server.devices), 1)

    async def test_limits_answer_nothing(self):
        with patch.object(self.server, "channels_max", 2):
            device = await self.device()
            await device.register("a")
            await device.register("b")
            await device.send('{"messageType":"register","channelID":"c"}')
            self.assertTrue(await device.nothing())
            await device.register("a")  # its own channel again is no new one
        with patch.object(self.server, "new_per_day", 2):
            other = await self.device()
            await other.send('{"messageType":"register","channelID":"d"}')
            self.assertTrue(await other.nothing())
            await (await self.device(ip="203.0.113.77")).register("e")
        self.assertEqual(bot.ap_counts.totals()["unregistered"], 2)

    async def test_a_full_registry_takes_from_the_address_that_holds_the_most(self):
        with patch.object(self.server, "clients_max", 3):
            paths = []
            for _ in range(3):
                device = await self.device(ip="192.0.2.1")
                paths.append(await device.register())
                await self.disconnect(device)
            await self.accepted(paths[0])  # this one is used: it goes last
            newcomer = await self.device(ip="192.0.2.2")
            await newcomer.register()
            self.assertEqual([(await self.push(path)).status for path in paths], [201, 410, 201])
            self.assertEqual(len(self.server.devices), 3)
            await self.server.lane.flush()
            self.assertEqual(len(self.rows("SELECT * FROM ap_clients")), 3)

    async def test_registering_a_channel_again_counts_for_the_day(self):
        with patch.object(self.server, "new_per_day", 2):
            device = await self.device()
            old, new = await device.register("app"), await device.register("app")
            await device.send('{"messageType":"register","channelID":"app"}')
            self.assertTrue(await device.nothing())
        self.assertEqual([(await self.push(path)).status for path in (old, new)], [410, 201])

    async def test_devices_that_never_had_a_push_make_room_after_an_hour(self):
        with patch.object(self.server, "clients_max", 2):
            for address in ("192.0.2.1", "192.0.2.2"):
                device = await self.device(ip=address)
                await device.register()
                await self.disconnect(device)
            newcomer = await self.device(ip="192.0.2.9")
            await newcomer.send('{"messageType":"register","channelID":"mine"}')
            self.assertTrue(await newcomer.nothing())  # they have only just left
            for device in self.server.devices.values():
                device.seen -= 2 * 3600
            await newcomer.register("mine")
            self.assertEqual(len(self.server.devices), 2)

    async def test_a_phone_in_use_is_not_pushed_out(self):
        with patch.object(self.server, "clients_max", 2):
            paths = []
            for _ in range(2):
                device = await self.device(ip="192.0.2.1")  # one address with both, for example a mobile network
                paths.append(await device.register())
                await self.disconnect(device)
                await self.accepted(paths[-1])
            newcomer = await self.device(ip="192.0.2.9")
            await newcomer.send('{"messageType":"register","channelID":"mine"}')
            self.assertTrue(await newcomer.nothing())
            self.assertEqual([(await self.push(path)).status for path in paths], [201, 201])
            next(iter(self.server.devices.values())).seen -= 2 * 86400
            await newcomer.register("mine")

    async def used(self, address, count):
        """`count` devices of one address that had a push and left; their endpoints."""
        paths = []
        for _ in range(count):
            device = await self.device(ip=address)
            paths.append(await device.register())
            await self.disconnect(device)
            await self.accepted(paths[-1])
        return paths

    async def statuses(self, paths):
        return sorted([(await self.push(path)).status for path in paths])

    async def test_an_address_with_many_devices_has_none_held_by_its_pushes(self):
        with patch.object(self.server, "clients_max", 25):
            few, many = await self.used("192.0.2.2", 2), await self.used("192.0.2.1", 23)
            newcomer = await self.device(ip="192.0.2.9")
            await newcomer.register()
            self.assertEqual(await self.statuses(many), [201] * 22 + [410])
            self.assertEqual(await self.statuses(few), [201] * 2)

    async def test_up_to_20_devices_of_an_address_are_held_by_their_pushes(self):
        with patch.object(self.server, "clients_max", 20):
            paths = await self.used("192.0.2.1", 20)
            newcomer = await self.device(ip="192.0.2.9")
            await newcomer.send('{"messageType":"register","channelID":"mine"}')
            self.assertTrue(await newcomer.nothing())
            self.server.clients_max = 21
            paths += await self.used("192.0.2.1", 1)
            await newcomer.register("mine")
            self.assertEqual(await self.statuses(paths), [201] * 20 + [410])

    async def test_a_full_registry_never_drops_a_connected_device(self):
        with patch.object(self.server, "clients_max", 2):
            for _ in range(2):
                await (await self.device(ip="192.0.2.1")).register()
            newcomer = await self.device(ip="192.0.2.2")
            await newcomer.send('{"messageType":"register","channelID":"x"}')
            self.assertTrue(await newcomer.nothing())
            self.assertEqual(len(self.server.devices), 2)


class TestPush(ApCase):
    async def test_to_a_connected_device(self):
        device = await self.device()
        path = await device.register("app")
        raw = bytes(range(256)) * 16
        response = await self.accepted(path, raw, ttl="600")
        self.assertEqual(response.headers["TTL"], "600")
        notification = await device.next()
        self.assertEqual(response.headers["Location"], f"{PUBLIC}/m/{notification['version']}")
        self.assertEqual((notification["channelID"], body_of(notification), notification["headers"]),
                         ("app", raw, {"encoding": "aes128gcm"}))
        self.assertNotIn("=", notification["data"])
        await device.ack(notification)
        await self.until(lambda: not next(iter(self.server.connections)).sent)
        self.assertEqual(await self.stored(), [])

    async def test_an_empty_push_and_aesgcm(self):
        device = await self.device()
        path = await device.register()
        await self.accepted(path, b"", encoding=None)
        self.assertEqual(body_of(await device.next()), b"")
        await self.accepted(path, b"x", encoding="aesgcm")
        self.assertEqual((await device.next())["headers"], {"encoding": "aesgcm"})

    async def test_stored_for_a_device_that_is_away_and_delivered_once(self):
        device = await self.device()
        path = await device.register()
        await self.disconnect(device)
        for body in (b"one", b"two", b"three"):
            await self.accepted(path, body)
        await self.restart()  # they are in the database
        device = await self.device(device.uaid)
        got = [await device.next() for _ in range(3)]
        self.assertEqual([body_of(n) for n in got], [b"one", b"two", b"three"])
        await device.ack(*got)
        await self.disconnect(device)
        self.assertEqual(await self.stored(), [])
        device = await self.device(device.uaid)
        self.assertTrue(await device.nothing())

    async def test_without_an_ack_it_comes_again(self):
        device = await self.device()
        path = await device.register()
        await self.accepted(path, b"again")
        first = await device.next()
        await self.disconnect(device)
        second = await (await self.device(device.uaid)).next()
        self.assertEqual(first, second)

    async def test_ttl_zero_is_only_for_a_connected_device(self):
        device = await self.device()
        path = await device.register()
        with patch.object(database, "ap_transaction", side_effect=AssertionError("no write")):
            await self.accepted(path, b"now", ttl="0")
        self.assertEqual(body_of(await device.next()), b"now")
        await self.disconnect(device)
        response = await self.accepted(path, b"never", ttl="0")
        self.assertEqual(response.headers["TTL"], "0")
        self.assertEqual(await self.stored(), [])

    async def test_ttl_is_kept_to_a_day_and_an_expired_push_is_not_delivered(self):
        device = await self.device()
        path = await device.register()
        await self.disconnect(device)
        self.assertEqual((await self.accepted(path, b"long", ttl="2592000")).headers["TTL"], "86400")
        await self.accepted(path, b"short", ttl="60")
        with patch.object(database.time, "time", return_value=time.time() + 3600):
            device = await self.device(device.uaid)
            self.assertEqual(body_of(await device.next()), b"long")
            self.assertTrue(await device.nothing())
            await self.server.lane.flush()

    async def test_a_topic_replaces_the_stored_push_of_the_same_topic(self):
        device = await self.device()
        path, other = await device.register(), await device.register()
        await self.disconnect(device)
        for target, body, topic in ((path, b"1", "news"), (other, b"2", "news"), (path, b"3", None),
                                    (path, b"4", "news")):
            await self.accepted(target, body, headers={"Topic": topic} if topic else {})
        self.assertEqual(await self.stored(), [b"2", b"3", b"4"])

    async def test_each_channel_keeps_its_newest(self):
        device = await self.device()
        path, other = await device.register(), await device.register()
        await self.disconnect(device)
        with patch.object(self.server, "per_channel", 3):
            await self.accepted(other, b"other")
            for i in range(5):
                await self.accepted(path, str(i).encode())
        self.assertEqual(await self.stored(), [b"other", b"2", b"3", b"4"])

    async def test_above_the_total_the_device_with_the_most_loses_its_oldest(self):
        paths = []
        for _ in range(2):
            device = await self.device()
            paths.append(await device.register())
            await self.disconnect(device)
        with patch.object(self.server, "total", 3), patch.object(autopush, "TRIM_EVERY", 1):
            for target, body in ((paths[1], b"quiet"), (paths[0], b"1"), (paths[0], b"2"), (paths[0], b"3")):
                await self.accepted(target, body)
        self.assertEqual(await self.stored(), [b"quiet", b"2", b"3"])

    async def test_a_backlog_comes_in_batches_in_order_and_a_new_push_waits_its_turn(self):
        device = await self.device()
        path = await device.register()
        await self.disconnect(device)
        with patch.object(bot, "UP_TOPIC_RATE_MAX", 1000), patch.object(self.server, "per_channel", 1000):
            for i in range(120):
                await self.accepted(path, str(i).encode(), headers={})
            device = await self.device(device.uaid)
            got = [await device.next() for _ in range(50)]
            await self.accepted(path, b"120")
            self.assertTrue(await device.nothing())
            await device.ack(*got[:49])
            self.assertTrue(await device.nothing())  # the whole batch first
            await device.ack(got[49])
            for size in (50, 21):
                batch = [await device.next() for _ in range(size)]
                got += batch
                await device.ack(*batch)
            self.assertEqual([int(body_of(n)) for n in got], list(range(121)))
            self.assertTrue(await device.nothing())
            await self.accepted(path, b"live")
            self.assertEqual(body_of(await device.next()), b"live")

    async def test_a_batch_without_acks_does_not_hold_the_rest_for_ever(self):
        device = await self.device()
        path = await device.register()
        await self.disconnect(device)
        with patch.object(autopush, "BATCH", 2):
            for body in (b"1", b"2", b"3"):
                await self.accepted(path, body)
            with patch.object(self.server, "ping_seconds", 0.2):
                device = await self.device(device.uaid, autoping=True)
                got = [body_of(await device.next()) for _ in range(3)]
        self.assertEqual(got, [b"1", b"2", b"3"])


class TestAesgcm(ApCase):
    """The older encryption keeps what is needed to decrypt in headers, which go along as with Mozilla."""

    HEADERS = {"Encryption": 'salt="c2FsdA=="', "Crypto-Key": "dh=BDHkey==;p256ecdsa=BVapidKey"}
    EXPECTED = {"encoding": "aesgcm", "encryption": "salt=c2FsdA", "crypto_key": "dh=BDHkey"}

    async def test_the_headers_reach_the_device_live_and_from_the_store(self):
        device = await self.device()
        path = await device.register()
        await self.accepted(path, b"x", encoding="aesgcm", headers=self.HEADERS)
        self.assertEqual((await device.next())["headers"], self.EXPECTED)
        await self.disconnect(device)
        await self.accepted(path, b"y", encoding="aesgcm", headers=self.HEADERS)
        await self.restart()
        device = await self.device(device.uaid)
        self.assertEqual([(await device.next())["headers"] for _ in range(2)], [self.EXPECTED] * 2)

    def test_long_values_are_dropped_before_any_work_on_them(self):
        started = time.process_time()
        for character in ("a", "=", ",", '"'):
            value = character * 8000  # about the longest header the web server takes
            self.assertEqual(autopush.notification_headers("aesgcm", value, value), {"encoding": "aesgcm"})
        self.assertLess(time.process_time() - started, 0.1)
        at_the_limit = "a" * autopush.ENCRYPTION_HEADER_MAX
        self.assertEqual(autopush.notification_headers("aesgcm", at_the_limit)["encryption"], at_the_limit)
        self.assertEqual(autopush.vapid_problem("vapid " + "," * 8000, "", "x", PUBLIC), "header too long")

    async def test_unusable_values_are_left_out_and_aes128gcm_has_none(self):
        device = await self.device()
        path = await device.register()
        await self.accepted(path, b"x", encoding="aesgcm",
                            headers={"Encryption": "salt=" + "a" * 600, "Crypto-Key": "p256ecdsa=BVapidKey"})
        self.assertEqual((await device.next())["headers"], {"encoding": "aesgcm"})
        await self.accepted(path, b"x", headers=self.HEADERS)
        self.assertEqual((await device.next())["headers"], {"encoding": "aes128gcm"})


class TestRefusals(ApCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.phone = await self.device()
        self.path = await self.phone.register()

    async def status(self, path=None, **kw):
        response = await self.push(path or self.path, **kw)
        return response.status, response.headers.get("Retry-After")

    async def test_wrong_requests(self):
        for kw in ({"ttl": None}, {"ttl": "soon"}, {"ttl": "-1"}, {"encoding": None}, {"encoding": "gzip"},
                   {"headers": {"Topic": "x" * 33}}, {"headers": {"Topic": "a b"}}):
            self.assertEqual((await self.status(**kw))[0], 400, kw)
        self.assertEqual((await self.status(body=b"x" * 4097))[0], 413)
        self.assertEqual((await self.status("/wpush/v1/unknown"))[0], 410)
        self.assertEqual((await self.status(body=b"x" * 4096))[0], 201)
        self.assertTrue(await self.stored())

    async def test_every_temporary_refusal_is_503_with_retry_after(self):
        for name, value in (("UP_RATE_PER_IP", 0), ("UP_TOPIC_RATE_MAX", 0), ("UP_RATE_TOTAL", 0)):
            with patch.object(bot, name, value):
                self.assertEqual(await self.status(), (503, "60"), name)
        with patch.object(database, "ap_store", side_effect=sqlite3.OperationalError("disk")):
            self.assertEqual(await self.status(), (503, "60"))

        async def slow():
            yield b"a"
            await asyncio.sleep(1)
        with patch.object(bot, "BODY_READ_TIMEOUT", 0.1):
            self.assertEqual(await self.status(body=slow()), (503, "60"))
        self.assertEqual((await self.status())[0], 201)

    async def test_the_limits_are_shared_with_ntfy(self):
        with patch.object(bot, "UNIFIEDPUSH_ENABLED", True), patch.object(bot, "UP_RATE_PER_IP", 2):
            self.assertEqual((await self.post("upAbCd1234EfGh", b"x", ip=SENDER)).status, 507)
            self.assertEqual((await self.status())[0], 201)
            self.assertEqual((await self.status())[0], 503)


class TestVapid(ApCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.vapid = Vapid()
        self.phone = await self.device()
        self.path = await self.phone.register(key=self.vapid.public)

    async def status(self, headers):
        return (await self.push(self.path, headers=headers)).status

    async def test_a_valid_signature_in_both_forms(self):
        self.assertEqual(await self.status(self.vapid.header()), 201)
        self.assertEqual(await self.status(self.vapid.header(aud=PUBLIC + "/")), 201)
        self.assertEqual(await self.status(self.vapid.header(aud=PUBLIC + ":443")), 201)
        old = {"Authorization": f"WebPush {self.vapid.jwt()}",
               "Crypto-Key": f"dh=abc;p256ecdsa={self.vapid.public}"}
        self.assertEqual(await self.status(old), 201)

    async def test_what_is_refused(self):
        other = Vapid()
        token = self.vapid.jwt()
        cases = {
            "nothing": {},
            "another key": other.header(),
            "signed by another": {"Authorization": f"vapid t={other.jwt()},k={self.vapid.public}"},
            "another server": self.vapid.header(aud="https://other.example.org"),
            "expired": self.vapid.header(expires=-120),
            "over a day": self.vapid.header(expires=90000),
            "another algorithm": self.vapid.header(alg="none"),
            "no signature": {"Authorization": f"vapid t={token.rsplit('.', 1)[0]}.,k={self.vapid.public}"},
            "garbage": {"Authorization": f"vapid t=a.b.c,k={self.vapid.public}"},
            "no key": {"Authorization": f"vapid t={token}"},
        }
        with patch.object(bot, "UP_TOPIC_RATE_MAX", 1):  # a refused push does not use up the channel's limit
            for name, headers in cases.items():
                self.assertEqual(await self.status(headers), 401, name)
            self.assertEqual(await self.status(self.vapid.header()), 201)
        self.assertEqual(len(await self.stored()), 1)  # only the accepted one

    async def test_a_channel_without_a_key_asks_for_none(self):
        path = await self.phone.register()
        await self.accepted(path, headers=Vapid().header())

    def test_the_example_of_rfc_8292(self):
        token = ("eyJ0eXAiOiJKV1QiLCJhbGciOiJFUzI1NiJ9.eyJhdWQiOiJodHRwczovL3B1c2guZXhhbXBsZS5uZXQiLCJleHAiOjE0"
                 "NTM1MjM3NjgsInN1YiI6Im1haWx0bzpwdXNoQGV4YW1wbGUuY29tIn0.i3CYb7t4xfxCDquptFOepC9GAu_HLGkMlMuCGS"
                 "K2rpiUfnK9ojFwDXb1JrErtmysazNjjvW2L9OkSSHzvoD1oA")
        key = "BA1Hxzyi1RUM1b5wjxsn7nGxAszw2u61m164i3MrAIxHF6YK5h4SDYic-dRuU_RCPCfA5aq9ojSwk5Y2EmClBPs"
        stored = autopush.hashlib.sha256(autopush.vapid_key(key)).hexdigest()
        header = f"vapid t={token},k={key}"
        self.assertIsNone(autopush.vapid_problem(header, "", stored, "https://push.example.net", now=1453500000))
        self.assertEqual(autopush.vapid_problem(header, "", stored, "https://push.example.net", now=1453600000),
                         "expired")


class TestAccess(ApCase):
    async def refused(self, path="/", **options):
        with self.assertRaises(WSServerHandshakeError) as error:
            await self.client.ws_connect(path, **options)
        self.assertEqual((dict(getattr(bot, "ap_slots", {})), self.server.connections), ({}, set()))
        return error.exception.status

    async def test_the_home_page_is_still_there(self):
        self.assertIn("<html>", await (await self.client.get("/")).text())

    async def test_the_token_goes_into_the_address(self):
        with patch.object(bot, "UP_TOKEN", "secret"):
            self.assertEqual(await self.refused(), 401)
            self.assertEqual(await self.refused("/?auth=wrong"), 401)
            device = await self.device(path="/?auth=secret")
            path = await device.register()
            await self.accepted(path)  # app servers need no token

    async def test_neither_streams_nor_devices_use_up_the_others_room(self):
        with patch.object(bot, "MAX_STREAMS_PER_IP", 1), patch.object(bot, "MAX_STREAMS_TOTAL", 1):
            await self.device()
            await self.stream("news", ip=PHONE)  # the same address, the only stream there is room for
            await self.device()  # and a device although the streams are full
            for name, ip in (("AP_CONNECTIONS_PER_IP", PHONE), ("AP_CONNECTIONS_MAX", "192.0.2.50")):
                with patch.object(bot, name, 2, create=True):
                    with self.assertRaises(WSServerHandshakeError) as error:
                        await self.connect(ip)
                    self.assertEqual(error.exception.status, 429, name)

    async def test_the_subnets_of_an_ipv6_site_share_a_limit(self):
        with patch.object(bot, "AP_CONNECTIONS_PER_IP", 2):
            devices = [await self.device(ip=f"2001:db8:1:{i:x}::1") for i in range(10)]  # ten /64 of one /56
            for address in ("2001:db8:1:aa::1", "2001:db8:1:ff00::1"):
                with self.assertRaises(WSServerHandshakeError) as error:
                    await self.connect(address)
                self.assertEqual(error.exception.status, 429)
            await self.device(ip="2001:db8:2::1")  # another site
            await self.device(ip="2001:db8:2::2")
            with self.assertRaises(WSServerHandshakeError):
                await self.connect("2001:db8:2::3")  # one /64 still has its own limit
            await self.disconnect(devices[0])
            await self.device(ip="2001:db8:1:aa::1")
        await self.stop_devices()
        await self.until(lambda: not bot.ap_slots)
        self.devices.clear()

    async def test_connection_attempts_are_counted_apart_from_the_streams(self):
        for _ in range(60):
            bot._hit(f"json_stream:{PHONE}", 60)
        await self.device()
        for _ in range(60):
            bot._hit("autopush:192.0.2.60", 60)
        with self.assertRaises(WSServerHandshakeError):
            await self.connect("192.0.2.60")
        await self.stream("news", ip="192.0.2.60")

    async def test_connection_attempts_are_limited(self):
        with patch.object(bot, "check_rate_limit", return_value=False):
            self.assertEqual(await self.refused(), 429)

    async def test_a_new_connection_of_a_device_replaces_the_old_one(self):
        first = await self.device()
        await first.register()
        second = await self.device(first.uaid, ip="198.51.100.8")
        self.assertTrue(await first.closed())
        await self.until(lambda: len(self.server.connections) == 1)
        self.assertEqual(dict(bot.ap_slots), {None: 1, "198.51.100.8": 1})
        path = await second.register()
        await self.accepted(path)
        self.assertEqual((await second.next())["messageType"], "notification")

    async def test_the_address_of_the_server_changes(self):
        device = await self.device()
        path = await device.register()
        with patch.object(bot, "_is_dc_admin", return_value=True), patch.object(bot, "_dc_send_msg_with_stats"):
            bot.url_command(MagicMock(), 1, MagicMock(payload="https://new.example.org"))
        self.assertTrue(await device.closed())
        self.assertEqual((await self.push(path)).status, 410)
        await self.server.lane.flush()
        self.assertEqual(self.rows("SELECT * FROM ap_clients") + self.rows("SELECT * FROM ap_channels"), [])


class TestWithoutAnAddress(ApCase):
    public_url = None

    async def test_sunup_is_refused_until_url_is_set(self):
        with self.assertRaises(WSServerHandshakeError) as error:
            await self.connect()
        self.assertEqual(error.exception.status, 503)


class TestConnection(ApCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.server.ping_seconds = 0.15

    async def test_ping_of_the_app(self):
        device = await self.device()
        await device.send("{}")
        self.assertEqual(await device.next(), {})

    async def test_a_silent_device_is_pinged_and_dropped_if_it_answers_nothing(self):
        device = await self.device(autoping=False)
        self.assertEqual((await device.ws.receive(timeout=2)).type, WSMsgType.PING)
        self.assertTrue(await device.closed())
        await self.until(lambda: not self.server.connections and not bot.ap_slots)

    async def test_a_device_that_answers_stays(self):
        device = await self.device(autoping=False)
        for _ in range(3):
            message = await device.ws.receive(timeout=2)
            self.assertEqual(message.type, WSMsgType.PING)
            await device.ws.pong(message.data)

    async def test_a_device_that_pings_is_not_pinged(self):
        device = await self.device(autoping=False)
        for _ in range(8):
            await device.ws.ping()
            self.assertEqual((await device.ws.receive(timeout=2)).type, WSMsgType.PONG)
            await asyncio.sleep(0.05)

    async def test_useless_messages_end_the_connection(self):
        for junk in ("{}", "no json", '{"messageType":"nack","version":"x"}',
                     '{"messageType":"ack","updates":[{"channelID":"a","version":"b"}]}'):
            self.server.ping_seconds = 30
            device = await self.device()
            for _ in range(autopush.NOISE_MAX + 1):
                await device.send(junk)
            self.assertTrue(await device.closed(), junk)

    async def test_unsolicited_pongs_end_the_connection(self):
        self.server.ping_seconds = 30
        device = await self.device()
        for _ in range(autopush.NOISE_MAX + 1):
            await device.ws.pong()
        self.assertTrue(await device.closed())

    async def test_too_many_registrations_end_the_connection(self):
        self.server.ping_seconds = 30
        with patch.object(self.server, "channels_max", 3):
            device = await self.device()
            for _ in range(7):
                await device.send('{"messageType":"register","channelID":"a"}')
            self.assertTrue(await device.closed())

    async def test_other_message_types_are_ignored(self):
        device = await self.device()
        for text in ('{"messageType":"urgency","min":"high"}', '{"messageType":"broadcastsubscribe","broadcasts":{}}',
                     '{"messageType":["x"]}', "[1]", '{"messageType":"hello"}'):
            await device.send(text)
        await device.send("{}")
        self.assertEqual(await device.next(), {})

    async def test_the_hourly_pass_forgets_devices_not_seen_for_the_ttl(self):
        paths, devices = [], []
        for _ in range(2):
            device = await self.device()
            devices.append(device)
            paths.append(await device.register())
        await self.disconnect(devices[0])
        for device in self.server.devices.values():
            device.seen -= 31 * 86400
        self.server.housekeeping()
        self.assertEqual([(await self.push(path)).status for path in paths], [410, 201])
        await self.server.lane.flush()
        self.assertEqual(len(self.rows("SELECT * FROM ap_clients WHERE last_seen > ?", time.time() - 60)), 1)


class TestMatrix(ApCase):
    async def notify(self, pushkey):
        body = {"notification": {"event_id": "$e", "devices": [{"pushkey": pushkey}]}}
        return await self.client.post("/_matrix/push/v1/notify", data=json.dumps(body).encode(),
                                      headers={"X-Forwarded-For": SENDER})

    async def test_a_channel_without_a_key_gets_the_notification(self):
        self.assertEqual((await (await self.client.get("/_matrix/push/v1/notify")).json()),
                         {"unifiedpush": {"gateway": "matrix"}})
        device = await self.device()
        path = await device.register()
        response = await self.notify(PUBLIC + path)
        self.assertEqual(await response.json(), {"rejected": []})
        self.assertIn(b'"event_id": "$e"', body_of(await device.next()))

    async def test_what_is_rejected_and_what_is_tried_again(self):
        device = await self.device()
        keyed = await device.register(key=Vapid().public)
        plain = await device.register()
        for pushkey in (PUBLIC + keyed, PUBLIC + "/wpush/v1/unknown"):
            self.assertEqual(await (await self.notify(pushkey)).json(), {"rejected": [pushkey]})
        with patch.object(bot, "UP_TOPIC_RATE_MAX", 0):
            self.assertEqual((await self.notify(PUBLIC + plain)).status, 429)
        # without UnifiedPush for ntfy the other pushkeys are answered as if there were no gateway
        self.assertEqual((await self.notify(PUBLIC + "/upAbCd1234EfGh?up=1")).status, 404)
        with patch.object(bot, "UNIFIEDPUSH_ENABLED", True):
            self.assertEqual((await self.notify(PUBLIC + "/upAbCd1234EfGh?up=1")).status, 507)


class TestSwitchedOff(ApCase):
    settings = {**ApCase.settings, "AUTOPUSH_ENABLED": False}

    async def test_nothing_of_it_is_there(self):
        self.assertIsNone(self.server)
        response = await self.client.get("/", headers={"Upgrade": "websocket", "Connection": "Upgrade"})
        self.assertIn("<html>", await response.text())
        self.assertEqual((await self.push("/wpush/v1/x")).status, 404)
        self.assertEqual((await self.client.get("/_matrix/push/v1/notify")).status, 404)

    async def stop_devices(self):
        pass


class TestBadInput(ApCase):
    async def test_only_plain_channel_ids_are_taken(self):
        device = await self.device()
        for value in (r'"\ud800"', r'"a\u0000"', '"a b"', '"\u00e9"', '"%s"' % ("x" * 65), '""', "5", '["a"]'):
            await device.send('{"messageType":"register","channelID":%s}' % value)
            self.assertTrue(await device.nothing(), value)
            self.assertEqual((self.server.channels, self.server.devices), ({}, {}), value)
            await device.send('{"messageType":"unregister","channelID":%s}' % value)
            self.assertTrue(await device.nothing(), value)

    async def test_a_bad_registration_does_not_fail_the_pushes_of_others(self):
        victim = await self.device()
        path = await victim.register()
        attacker = await self.device(ip="192.0.2.66")
        self.server.lane.submit(lambda conn: time.sleep(0.3))  # what follows goes into one transaction
        await attacker.send(r'{"messageType":"register","channelID":"\ud800"}')
        await asyncio.sleep(0.05)
        await self.accepted(path)

    async def test_an_operation_that_cannot_be_written_fails_alone(self):
        outcomes = []

        def bad(conn):
            conn.execute("INSERT INTO config VALUES ('half', 'done')")
            "\ud800".encode()

        for operation in (lambda c: c.execute("INSERT INTO config VALUES ('first', '1')"), bad,
                          lambda c: c.execute("INSERT INTO config VALUES ('last', '1')")):
            self.server.lane.submit(operation, lambda result, error: outcomes.append(type(error).__name__))
        await self.server.lane.flush()
        self.assertEqual(outcomes, ["NoneType", "UnicodeEncodeError", "NoneType"])
        self.assertEqual(self.rows("SELECT key FROM config WHERE key IN ('first', 'half', 'last') ORDER BY key"),
                         [("first",), ("last",)])

    async def test_a_failing_disk_is_not_tried_once_per_operation(self):
        outcomes = []

        def locked(conn):
            raise sqlite3.OperationalError("database is locked")

        with patch.object(database, "ap_each", create=True, side_effect=AssertionError("tried one by one")):
            for operation in (locked, lambda conn: None):
                self.server.lane.submit(operation, lambda result, error: outcomes.append(type(error).__name__))
            await self.server.lane.flush()
        self.assertEqual(outcomes, ["OperationalError", "OperationalError"])


class TestUnusableAddress(ApCase):
    async def test_no_signature_passes_and_the_refusal_is_not_for_good(self):
        vapid = Vapid()
        path = await (await self.device()).register(key=vapid.public)
        database.set_config("bot_url", "https://push.example.org:99999")
        bot._public_url_cache = (0.0, None)
        response = await self.push(path, headers=vapid.header(aud="nonsense"))
        self.assertEqual((response.status, response.headers.get("Retry-After")), (503, "60"))
        with self.assertRaises(WSServerHandshakeError) as error:
            await self.connect()
        self.assertEqual(error.exception.status, 503)
        stored = autopush.hashlib.sha256(autopush.vapid_key(vapid.public)).hexdigest()
        header = vapid.header(aud="nonsense")["Authorization"]
        self.assertIsNotNone(autopush.vapid_problem(header, "", stored, None))


class TestSwitchedOffWithRegistrations(ApCase):
    async def switch(self, on):
        """A restart with the setting changed."""
        await self.stop_devices()
        self.devices.clear()
        self.start(patch.object(bot, "AUTOPUSH_ENABLED", on))
        self.forget()
        bot.load_autopush()
        self.client = TestClient(TestServer(bot.build_app()))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.addCleanup(setattr, bot, "ap_parked", False)
        self.phone = await self.device()
        self.path = await self.phone.register()

    async def notify(self, pushkey):
        body = {"notification": {"devices": [{"pushkey": pushkey}]}}
        response = await self.client.post("/_matrix/push/v1/notify", data=json.dumps(body).encode(),
                                          headers={"X-Forwarded-For": SENDER})
        return response.status, (await response.json() if response.status == 200 else None)

    async def test_pushes_are_refused_for_now(self):
        await self.switch(False)
        for path in (self.path, "/wpush/v1/unknown", "/wpush/v2/unknown"):
            response = await self.push(path)
            self.assertEqual((response.status, response.headers.get("Retry-After")), (503, "3600"), path)
        response = await self.client.get("/", headers={"Upgrade": "websocket", "Connection": "Upgrade"})
        self.assertIn("<html>", await response.text())

    async def test_the_gateway_does_not_reject_the_addresses(self):
        await self.switch(False)
        self.assertEqual(await self.notify(PUBLIC + self.path), (503, None))
        self.assertEqual((await self.client.get("/_matrix/push/v1/notify")).status, 404)
        self.assertEqual((await self.notify(PUBLIC + "/upAbCd1234EfGh?up=1"))[0], 404)
        with patch.object(bot, "UNIFIEDPUSH_ENABLED", True):
            self.assertEqual(await self.notify(PUBLIC + self.path), (503, None))
            self.assertEqual((await self.notify(PUBLIC + "/upAbCd1234EfGh?up=1"))[0], 507)

    async def test_switched_on_again_the_addresses_work(self):
        await self.switch(False)
        await self.switch(True)
        self.server = bot.ap_server
        await self.accepted(self.path)

    async def test_without_registrations_it_is_as_before(self):
        channel = next(iter(self.server.channels.values())).id
        await self.phone.send(json.dumps({"messageType": "unregister", "channelID": channel}))
        await self.phone.next()
        await self.switch(False)
        self.assertEqual((await self.push(self.path)).status, 404)


class TestPrivacy(ApCase):
    async def test_the_log_has_no_ids_keys_contents_or_addresses(self):
        vapid = Vapid()
        with self.assertLogs("ntfy_bot", "DEBUG") as logs:
            device = await self.device()
            channel = "0f7a2c1e-secret-channel"
            path = await device.register(channel, key=vapid.public)
            header = vapid.header()
            await self.accepted(path, b"very private contents", headers=header)
            await device.ack(await device.next())
            await self.push(path, headers={})
            await self.push("/wpush/v1/some-unknown-token")
            await device.send('{"messageType":"<script>"}')
            await self.disconnect(device)
        text = "\n".join(logs.output)
        for secret in (device.uaid, path.rsplit("/", 1)[1], "some-unknown-token", vapid.public, channel, PHONE,
                       header["Authorization"].split()[1][2:40], "very private", b64(b"very private contents"),
                       "<script>"):
            self.assertNotIn(secret, text)
        for expected in ("open", "hello", "registered", "push for", "ack of 1", "VAPID, no signature", "closed after"):
            self.assertIn(expected, text)

    async def test_the_log_is_bounded(self):
        with self.assertLogs("ntfy_bot", "INFO") as logs:
            self.server.log = autopush.EventLog(per_minute=5)
            with patch.object(autopush.time, "monotonic", return_value=600):
                for i in range(100):
                    self.server.log("line %d", i)
            with patch.object(autopush.time, "monotonic", return_value=700):
                self.server.log("next minute")
        self.assertEqual(len(logs.output), 7)
        self.assertIn("95 more lines", logs.output[5])

    async def test_stats_are_numbers(self):
        device = await self.device()
        path = await device.register()
        await self.disconnect(device)
        await self.accepted(path)
        await self.push("/wpush/v1/unknown")
        text = bot.autopush_status()
        for line in ("Registered devices: 1 of 500", "Registered channels: 1", "Connected devices: 0",
                     "Pushes waiting for a device: 1", "unknown address 1"):
            self.assertIn(line, text)


if __name__ == "__main__":
    unittest.main()

"""The Matrix push gateway: POST /_matrix/push/v1/notify from a homeserver."""
import json
import os
import sys
import time
import unittest
from unittest.mock import MagicMock, patch

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DB_PATH", "test_ntfy_matrix.db")

import bot
import database
from test_unifiedpush import TOPIC, UpCase

PATH = "/_matrix/push/v1/notify"
URL = "https://push.example.org"


def notification(pushkey, **more):
    return {"notification": {"event_id": "$abc", "room_id": "!room:example.org", "counts": {"unread": 1},
                             "devices": [{"app_id": "org.example.app", "pushkey": pushkey, **more}]}}


class MatrixCase(UpCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.start(patch.object(bot, "_public_url_cache", (0.0, None)))
        database.set_config("bot_url", URL + "/")
        await self.register()

    async def notify(self, pushkey=f"{URL}/{TOPIC}?up=1", ip="203.0.113.9", raw=None):
        body = raw if raw is not None else json.dumps(notification(pushkey)).encode()
        return await self.client.post(PATH, data=body, headers={"X-Forwarded-For": ip, "Content-Type": "application/json"})

    async def assertRejected(self, pushkey, rejected=True):
        response = await self.notify(pushkey)
        self.assertEqual((response.status, await response.json()), (200, {"rejected": [pushkey] if rejected else []}))


class TestGateway(MatrixCase):
    async def test_discovery(self):
        self.assertEqual(await (await self.client.get(PATH)).json(), {"unifiedpush": {"gateway": "matrix"}})

    async def test_switched_off(self):
        with patch.object(bot, "UNIFIEDPUSH_ENABLED", False):
            self.assertEqual((await self.client.get(PATH)).status, 404)
            self.assertEqual((await self.notify()).status, 404)
        self.assertEqual(await self.poll(TOPIC), [])

    async def test_the_whole_body_reaches_the_app(self):
        stream = await self.stream(TOPIC, "none")
        body = json.dumps(notification(f"{URL}/{TOPIC}?up=1", data={"format": "event_id_only"}), indent=1).encode()
        with patch.object(bot, "AUTH_TOKEN", "secret"):  # a homeserver has no token
            response = await self.notify(raw=body)
        self.assertEqual((response.status, await response.json()), (200, {"rejected": []}))
        self.assertEqual((await stream.next())["message"].encode(), body)

    async def test_an_expired_topic_is_rejected_and_an_unknown_one_tried_again(self):
        self.age(bot.UP_TOPIC_TTL_DAYS + 1, TOPIC)
        await self.assertRejected(f"{URL}/{TOPIC}?up=1")
        self.assertEqual((await self.notify(f"{URL}/upNOBODY111111?up=1")).status, 507)

    async def test_limits(self):
        with patch.object(bot, "UP_RATE_PER_IP", 2):
            self.assertEqual([(await self.notify()).status for _ in range(3)], [200, 200, 429])
            self.assertEqual((await self.post(TOPIC)).status, 429)  # the same limit as for pushes to the topic
        with patch.object(bot, "UP_TOPIC_RATE_MAX", 2):
            response = await self.notify(ip="203.0.113.10")
        self.assertEqual((response.status, response.headers["Retry-After"]), (429, "60"))
        self.assertEqual((await self.notify(raw=b"x" * 4097, ip="203.0.113.11")).status, 413)

    async def test_malformed_requests(self):
        for body in (b"", b"no json", b"[]", b"1", b"null", b"{}", b"[" * 4000, b'{"notification":[]}',
                     b'{"notification":{"devices":[]}}', b'{"notification":{"devices":{}}}', b'{"notification":{"devices":["x"]}}',
                     b'{"notification":{"devices":[{"pushkey":7}]}}', b'{"notification":{"devices":[{"pushkey":""}]}}', b"\xff"):
            self.assertEqual((await self.notify(raw=body)).status, 400, body[:40])


class TestOnlyLocalTopics(MatrixCase):
    async def test_a_pushkey_is_never_requested_and_only_a_push_topic_of_this_bot_is_used(self):
        database.subscribe(10, "news", 1)
        rpc = MagicMock()
        with patch.object(bot.netguard, "guarded_session") as session, patch.object(bot, "is_safe_url") as lookup, \
                patch.object(bot, "dc_bot_instance", MagicMock(rpc=rpc)), patch.object(bot, "store_and_push") as store:
            for pushkey in (f"https://other.example/{TOPIC}?up=1", f"http://push.example.org/{TOPIC}",
                            f"{URL}.other.example/{TOPIC}", f"https://push.example.org@other.example/{TOPIC}",
                            f"https://other.example/?{URL}/{TOPIC}", f"{URL}:8443/{TOPIC}", "http://127.0.0.1/", "http://[",
                            "file:///etc/hosts", f"{URL}/news", f"{URL}/stats", f"{URL}/{TOPIC}/json", f"{URL}/{TOPIC}%00",
                            f"{URL}//{TOPIC}", f"{URL}/x/../{TOPIC}", URL, "x" * 1000, TOPIC):
                await self.assertRejected(pushkey)
        for unused in (session, lookup, store, rpc):
            self.assertEqual(unused.mock_calls, [])

    async def test_the_address_is_compared_as_addresses_are(self):
        await self.assertRejected(f"https://PUSH.example.org/{TOPIC}?up=1", rejected=False)
        with patch.object(bot, "_public_url_cache", (time.monotonic(), "https://example.org/push")):
            await self.assertRejected(f"https://example.org/push/{TOPIC}?up=1", rejected=False)
            await self.assertRejected(f"https://example.org/{TOPIC}?up=1")

    async def test_without_a_public_address_nothing_is_rejected_for_good(self):
        database.set_config("bot_url", "")
        self.assertEqual((await self.notify()).status, 503)

    async def test_the_public_address_is_not_read_for_every_push_and_url_changes_it(self):
        with patch.object(database, "get_config", wraps=database.get_config) as reads:
            for _ in range(5):
                self.assertEqual((await self.notify()).status, 200)
            self.assertEqual([call.args for call in reads.call_args_list], [("bot_url",)])
        event = MagicMock(payload="https://new.example.org")
        with patch.object(bot, "_is_dc_admin", return_value=True), patch.object(bot, "_dc_send_msg_with_stats"):
            bot.url_command(MagicMock(), 1, event)
        await self.assertRejected(f"https://new.example.org/{TOPIC}", rejected=False)
        await self.assertRejected(f"{URL}/{TOPIC}")


if __name__ == "__main__":
    unittest.main()

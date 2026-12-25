"""Subscriptions over WebSocket (/<topics>/ws): everything /json does, and what is particular to it."""
import asyncio
import os
import sys
import unittest
from unittest.mock import patch

from aiohttp import WSMsgType, WSServerHandshakeError

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DB_PATH", "test_ntfy_ws.db")

import bot
import test_stream_compat as compat
import test_unifiedpush as up
from httpcase import CLOSE_FRAME, PING_FRAME, HttpCase, OverWebSocket, silent_peer
from test_unifiedpush import TOPIC, UpCase, basic


# The same ids, `since`, catch-up, several topics, no gaps, UnifiedPush and limits as over /json
class TestIds(OverWebSocket, compat.TestIds):
    pass


class TestSince(OverWebSocket, compat.TestSince):
    pass


class TestSeveralTopics(OverWebSocket, compat.TestSeveralTopics):
    pass


class TestNothingIsLost(OverWebSocket, compat.TestNothingIsLost):
    pass


class TestPush(OverWebSocket, up.TestPush):
    pass


class TestRegistry(OverWebSocket, up.TestRegistry):
    pass


class TestLimits(OverWebSocket, up.TestLimits):
    pass


class WsCase(OverWebSocket, HttpCase):
    async def refused(self, path, **options):
        with self.assertRaises(WSServerHandshakeError) as error:
            await self.client.ws_connect(path, **options)
        self.assertEqual((bot.listeners, bot._stream_total), ({}, 0))
        return error.exception.status


class TestRefusals(WsCase):
    async def test_refusals_come_as_a_status_before_the_upgrade(self):
        self.assertEqual(await self.refused("/" + ",".join(f"t{i}" for i in range(151)) + "/ws"), 400)
        self.assertEqual(await self.refused("/bad%20name/ws"), 404)
        for limit in ("MAX_STREAMS_PER_IP", "MAX_STREAMS_TOTAL"):
            with patch.object(bot, limit, 0):
                self.assertEqual(await self.refused("/news/ws"), 429)
        await self.post("news", b"x" * 1000)
        with patch.object(bot, "HISTORY_UNSENT_PER_IP", 500):
            self.assertEqual(await self.refused("/news/ws?since=all"), 503)

    async def test_a_plain_request_is_refused(self):
        self.assertEqual((await self.client.get("/news/ws")).status, 400)

    async def test_streams_of_both_kinds_share_the_limits(self):
        with patch.object(bot, "MAX_STREAMS_PER_IP", 2):
            await self.stream("news")
            await HttpCase.stream(self, "news")
            headers = {"X-Forwarded-For": "198.51.100.7"}
            self.assertEqual((await self.client.get("/news/json", headers=headers)).status, 429)
            with self.assertRaises(WSServerHandshakeError):
                await self.client.ws_connect("/news/ws", headers=headers)


class TestToken(OverWebSocket, UpCase):
    async def test_push_topics_ask_for_the_token(self):
        with patch.object(bot, "UP_TOKEN", "secret"):
            with self.assertRaises(WSServerHandshakeError) as error:
                await self.client.ws_connect(f"/{TOPIC}/ws")
            self.assertEqual(error.exception.status, 401)
            await self.stream(TOPIC, headers=basic("secret"))


class TestConnection(WsCase):
    def setUp(self):
        self.start(patch.object(bot, "STREAM_CHECK_SECONDS", 0.05))

    async def free(self):
        await self.until(lambda: not bot.listeners and not bot._stream_total)

    async def ends_without_a_close_message(self, frames):
        async with asyncio.timeout(5):
            message = await frames.ws.receive()
            while message.type in (WSMsgType.TEXT, WSMsgType.PING):
                message = await frames.ws.receive()
        self.assertEqual((message.type, frames.ws.close_code), (WSMsgType.CLOSED, 1006))
        await self.free()

    async def test_pings_instead_of_keepalive_messages(self):
        with patch.object(bot, "STREAM_KEEPALIVE_SECONDS", 0.1):
            frames = await self.stream("news", autoping=False)
            for _ in range(4):
                message = await frames.ws.receive(timeout=2)
                self.assertEqual(message.type, WSMsgType.PING)
                await frames.ws.pong(message.data)

    async def test_a_peer_that_answers_no_ping_is_dropped(self):
        with patch.object(bot, "STREAM_KEEPALIVE_SECONDS", 0.1):
            await self.ends_without_a_close_message(await self.stream("news", autoping=False))

    async def test_messages_do_not_hide_a_dead_peer(self):
        with patch.object(bot, "STREAM_KEEPALIVE_SECONDS", 0.2):
            frames = await self.stream("news", autoping=False)
            for i in range(100):
                await asyncio.to_thread(bot.store_and_push, "news", "", str(i), 3)
                await asyncio.sleep(0.02)
                if not bot.listeners:
                    break
            await self.ends_without_a_close_message(frames)

    async def test_an_overloaded_stream_ends_without_a_close_message(self):
        # the ntfy app reconnects after a broken connection only
        frames = await self.stream("news")
        bot.listeners["news"][0].dropped = True
        await self.post("other")
        await self.ends_without_a_close_message(frames)

    async def test_a_client_that_closes_frees_its_slot(self):
        frames = await self.stream("news")
        await frames.ws.close()
        self.assertEqual(frames.ws.close_code, 1000)
        await self.free()

    async def test_what_the_client_sends_is_ignored_and_bounded(self):
        frames = await self.stream("news")
        await frames.ws.send_str("hello")
        await frames.ws.ping()
        await self.post("news", b"one")
        self.assertEqual((await frames.next())["message"], "one")
        for _ in range(bot.WS_INCOMING_MAX_FRAMES):
            await frames.ws.send_str("x")
        await self.ends_without_a_close_message(frames)
        frames = await self.stream("news")
        await frames.ws.send_str("x" * (bot.WS_INCOMING_MAX_BYTES + 1))
        await self.free()

    async def test_the_app_can_ping(self):
        frames = await self.stream("news", autoping=False)
        await frames.ws.ping(b"abc")
        message = await frames.ws.receive(timeout=2)
        self.assertEqual((message.type, bytes(message.data)), (WSMsgType.PONG, b"abc"))

    async def test_no_compression(self):
        frames = await self.stream("news", compress=15)
        self.assertEqual(frames.ws.compress, 0)

    async def test_a_poll_ends_with_a_close_message(self):
        await self.post("news", b"one")
        ws = await self.client.ws_connect("/news/ws?poll=1")
        kinds = [(await ws.receive(timeout=2)).type for _ in range(3)]
        self.assertEqual(kinds, [WSMsgType.TEXT, WSMsgType.TEXT, WSMsgType.CLOSE])

    async def test_a_peer_that_does_not_read_keeps_neither_slot_nor_connection(self):
        for i in range(300):
            bot.database.add_notification("big", "", "\x01" * 4000, 3)
        server = self.client.server
        for path, websocket in (("/big/json?since=all", False), ("/big/json?poll=1", False), ("/big/ws?since=all", True)):
            await self.until(lambda: not server.handler.connections)
            with patch.object(bot, "STREAM_WRITE_TIMEOUT", 0.3, create=True):
                sock = await silent_peer(server, path, websocket)
                self.addCleanup(sock.close)
                await self.until(lambda: server.handler.connections)
                await self.until(lambda: not server.handler.connections, seconds=5)
            await self.free()
            self.assertEqual(dict(bot._history_unsent), {})

    def leave_a_rest(self, transport):
        """Writes until the system takes no more and a little, less than 64 KB, stays in this process.
        Up to there no write waits for the client."""
        while not transport.get_write_buffer_size():
            transport.write(b" " * 1000)
        self.assertLess(transport.get_write_buffer_size(), 60000)

    async def unread(self, path, websocket):
        sock = await silent_peer(self.client.server, path, websocket)
        self.addCleanup(sock.close)
        return sock

    def with_a_rest(self, channel):
        """A poll whose client has not read all when it comes to the end."""
        real = channel.finish

        async def finish(self_, *seconds):
            self.leave_a_rest(self_.request.transport)
            await real(self_, *seconds)
        return patch.object(channel, "finish", finish)

    async def no_connection_left(self, transport):
        await self.until(lambda: not self.client.server.handler.connections)
        self.assertEqual(transport.get_write_buffer_size(), 0)
        await self.free()

    async def test_a_client_that_closes_without_reading_keeps_no_connection(self):
        loop, server = asyncio.get_running_loop(), self.client.server
        sock = await self.unread("/news/ws", websocket=True)
        await self.until(lambda: bot.listeners)
        (connection,) = server.handler.connections
        transport = connection.transport
        self.leave_a_rest(transport)
        await loop.sock_sendall(sock, CLOSE_FRAME)
        await self.no_connection_left(transport)

        with self.with_a_rest(bot.WebSocketFrames):
            sock = await self.unread("/news/ws?poll=1", websocket=True)
            await self.until(lambda: server.handler.connections)
            (connection,) = server.handler.connections
            transport = connection.transport
            await loop.sock_sendall(sock, CLOSE_FRAME)
            await self.no_connection_left(transport)

    async def test_a_poll_that_is_not_read_to_its_end_keeps_no_connection(self):
        for channel, path in ((bot.JsonLines, "/news/json?poll=1"), (bot.WebSocketFrames, "/news/ws?poll=1")):
            with patch.object(channel.finish, "__defaults__", (0.5,)), self.with_a_rest(channel):
                await self.unread(path, websocket=channel is bot.WebSocketFrames)
                await self.until(lambda: self.client.server.handler.connections)
                (connection,) = self.client.server.handler.connections
                await self.no_connection_left(connection.transport)

    async def test_a_ping_does_not_disturb_the_end_of_a_poll(self):
        loop = asyncio.get_running_loop()
        with self.with_a_rest(bot.WebSocketFrames), patch.object(bot, "STREAM_WRITE_TIMEOUT", 0.2):
            sock = await self.unread("/news/ws?poll=1", websocket=True)
            await asyncio.sleep(0.1)
            await loop.sock_sendall(sock, PING_FRAME * 3)
            await asyncio.sleep(0.5)
            got = b""
            while part := await asyncio.wait_for(loop.sock_recv(sock, 1 << 20), 3):
                got = got[-10:] + part
        self.assertTrue(got.endswith(b"\x88\x02\x03\xe8"), got[-10:])  # close, code 1000, and nothing after it

    async def test_a_slow_websocket_reader_gets_the_end_of_a_poll(self):
        with self.with_a_rest(bot.WebSocketFrames):
            sock = await self.unread("/news/ws?poll=1", websocket=True)
            await asyncio.sleep(0.3)
            got = b""
            while not got.endswith(b"\x88\x02\x03\xe8"):  # close, code 1000
                part = await asyncio.wait_for(asyncio.get_running_loop().sock_recv(sock, 1 << 20), 3)
                self.assertTrue(part, "cut off")
                got = got[-10:] + part
        await self.until(lambda: not self.client.server.handler.connections)

    async def test_a_slow_reader_gets_a_whole_poll_and_the_connection_serves_the_next(self):
        for i in range(400):
            bot.database.add_notification("news", "", f"{i} " + "x" * 4000, 3)
        loop = asyncio.get_running_loop()
        for version in ("1.1", "1.0"):
            with patch.object(bot, "STREAM_WRITE_TIMEOUT", 0.5):  # the whole takes longer, no single write does
                sock = await silent_peer(self.client.server, "/news/json?poll=1", version=version)
                self.addCleanup(sock.close)
                await asyncio.sleep(0.3)
                got = b""
                while f'"message": "399 '.encode() not in got or not got.endswith(b"\n"):
                    got += await asyncio.wait_for(loop.sock_recv(sock, 65536), 3)
                    await asyncio.sleep(0.001)
            self.assertEqual(got.count(b'"event": "message"'), 400)
            if version == "1.1":
                await loop.sock_sendall(sock, b"GET /news/auth HTTP/1.1\r\nHost: x\r\n\r\n")
                self.assertIn(b"200 OK", await asyncio.wait_for(loop.sock_recv(sock, 65536), 3))


if __name__ == "__main__":
    unittest.main()

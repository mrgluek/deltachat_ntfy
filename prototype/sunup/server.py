#!/usr/bin/env python3
"""Throwaway prototype of an Autopush server (Web Push delivered over a WebSocket), to try the Sunup app
on a real phone. Not part of the bot: everything is in memory, and VAPID signatures are NOT checked.

The log names each message type. It never contains keys, payloads, tokens or endpoints; a device id and a
channel id appear only as the first characters of their hashes."""
import argparse
import asyncio
import base64
import hashlib
import itertools
import json
import logging
import re
import secrets
import time
import traceback
import uuid

from aiohttp import WSMsgType, web

MAX_CONNECTIONS = 50
MAX_CLIENTS = 20
MAX_CHANNELS = 100  # per client
MAX_PENDING = 50  # per client, the oldest is dropped
MAX_BODY = 4096
MAX_TTL = 86400
HELLO_TIMEOUT = 10
SEND_TIMEOUT = 10
PING_SECONDS = 240  # the server pings only when nothing has been heard for this long

log = logging.getLogger("prototype")
public_url = ""
clients = {}  # uaid -> Client, only those that registered a channel
endpoints = {}  # token -> (Client, channel id)
connections = set()
numbers = itertools.count(1)
test_numbers = itertools.count(1)


class Client:
    def __init__(self, uaid):
        self.uaid = uaid
        self.connection = None
        self.channels = {}  # channel id -> token
        self.pending = {}  # version -> (expires at, notification), until acknowledged


class Connection:
    def __init__(self, request, socket):
        self.request = request
        self.socket = socket
        self.name = f"c{next(numbers)}"

    async def send(self, message):
        try:
            async with asyncio.timeout(SEND_TIMEOUT):
                await self.socket.send_str(json.dumps(message, separators=(",", ":")))
            return True
        except (ConnectionError, TimeoutError, RuntimeError):
            self.drop()
            return False

    def drop(self):
        """Without a close message: Sunup does not react to one."""
        if self.request.transport is not None:
            self.request.transport.abort()


def tag(kind, value):
    """A short name for an id that must not be logged."""
    return f"{kind}#{hashlib.sha256(value.encode(errors='replace')).hexdigest()[:6]}"


def encode(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def valid_id(value):
    return isinstance(value, str) and 0 < len(value) <= 64


async def deliver(client, channel, body, encoding, ttl):
    """Keep the message until it is acknowledged or expires, and send it if the device is connected."""
    version = secrets.token_urlsafe(16)
    notification = {"messageType": "notification", "channelID": channel, "version": version,
                    "data": encode(body), "headers": {"encoding": encoding}}
    if ttl:
        while len(client.pending) >= MAX_PENDING:
            client.pending.pop(next(iter(client.pending)))
        client.pending[version] = (time.time() + ttl, notification)
    connection = client.connection
    if connection is not None and await connection.send(notification):
        log.info("%s > notification %s %s", connection.name, tag("ch", channel), tag("v", version))
        return version, "sent"
    return version, "stored" if ttl else "dropped"


async def on_hello(connection, message):
    uaid = message.get("uaid")
    client = clients.get(uaid) if isinstance(uaid, str) else None
    known = client is not None
    if not known:
        client = Client(uuid.uuid4().hex)  # an unknown id is replaced, so the app registers everything again
    log.info("%s < hello uaid=%s", connection.name,
             "known" if known else "unknown, replaced" if uaid else "none, assigned")
    if client.connection is not None:
        log.info("%s dropped: the same device connected again", client.connection.name)
        client.connection.drop()
        client.connection = None
    if not await connection.send({"messageType": "hello", "uaid": client.uaid, "status": 200,
                                  "use_webpush": True, "broadcasts": {}}):
        return client
    log.info("%s > hello %s", connection.name, tag("uaid", client.uaid))
    client.connection = connection
    for version, (expires, notification) in list(client.pending.items()):
        if expires < time.time():
            client.pending.pop(version, None)
            log.info("%s expired before delivery %s", connection.name, tag("v", version))
        elif version in client.pending and await connection.send(notification):
            log.info("%s > notification %s %s (waiting)", connection.name,
                     tag("ch", notification["channelID"]), tag("v", version))
    return client


async def on_register(connection, client, message):
    channel, key = message.get("channelID"), message.get("key")
    if not valid_id(channel):
        log.info("%s < register without a usable channelID, ignored", connection.name)
        return
    log.info("%s < register %s key=%s", connection.name, tag("ch", channel), "yes" if key else "no")
    full = (client.uaid not in clients and len(clients) >= MAX_CLIENTS
            or channel not in client.channels and len(client.channels) >= MAX_CHANNELS)
    if full:
        # Silence on purpose: Sunup does not check the status, and asks again on the next connection
        log.info("%s register not answered: limit reached", connection.name)
        return
    clients[client.uaid] = client
    endpoints.pop(client.channels.get(channel), None)
    token = secrets.token_urlsafe(32)
    client.channels[channel] = token
    endpoints[token] = (client, channel)
    version = 2 if key else 1
    if await connection.send({"messageType": "register", "channelID": channel, "status": 200,
                              "pushEndpoint": f"{public_url}/wpush/v{version}/{token}"}):
        log.info("%s > register %s 200 endpoint=/wpush/v%d/...", connection.name, tag("ch", channel), version)


async def on_unregister(connection, client, message):
    channel = message.get("channelID")
    if not valid_id(channel):
        log.info("%s < unregister without a usable channelID, ignored", connection.name)
        return
    log.info("%s < unregister %s", connection.name, tag("ch", channel))
    endpoints.pop(client.channels.pop(channel, None), None)
    for version, (_, notification) in list(client.pending.items()):
        if notification["channelID"] == channel:
            del client.pending[version]
    if await connection.send({"messageType": "unregister", "channelID": channel, "status": 200}):
        log.info("%s > unregister %s 200", connection.name, tag("ch", channel))


def on_ack(connection, client, message):
    updates = message.get("updates")
    for update in updates if isinstance(updates, list) else []:
        version = update.get("version") if isinstance(update, dict) else None
        if not isinstance(version, str):
            continue
        found = client.pending.pop(version, None) is not None
        log.info("%s < ack %s%s", connection.name, tag("v", version), "" if found else " (nothing waiting)")


async def on_text(connection, client, text):
    """One message from the app. Returns the client of this connection, None until hello."""
    try:
        message = json.loads(text)
    except (ValueError, RecursionError):
        message = None
    if not isinstance(message, dict):
        log.info("%s < not a JSON object (%d characters)", connection.name, len(text))
        return client
    kind = message.get("messageType")
    if message == {} or kind == "ping":
        log.info("%s < ping {}", connection.name)
        if await connection.send({}):
            log.info("%s > pong {}", connection.name)
    elif kind == "hello" and client is None:
        client = await on_hello(connection, message)
    elif client is None:
        log.info("%s < a message before hello, ignored", connection.name)
    elif kind == "register":
        await on_register(connection, client, message)
    elif kind == "unregister":
        await on_unregister(connection, client, message)
    elif kind == "ack":
        on_ack(connection, client, message)
    elif kind in ("nack", "broadcastsubscribe", "urgency"):
        log.info("%s < %s, ignored", connection.name, kind)
    else:
        name = kind if isinstance(kind, str) and re.fullmatch(r"[a-z_]{1,32}", kind) else "?"
        log.info("%s < unexpected messageType %s, ignored", connection.name, name)
    return client


async def handle_root(request):
    socket = web.WebSocketResponse(heartbeat=PING_SECONDS, autoping=False, compress=False,
                                   max_msg_size=MAX_BODY, timeout=SEND_TIMEOUT)
    if not socket.can_prepare(request):
        log.info("GET / without a WebSocket upgrade -> 200")
        return web.Response(text="Autopush prototype\n")
    if len(connections) >= MAX_CONNECTIONS:
        log.info("WebSocket refused: too many connections -> 503")
        return web.Response(status=503, headers={"Retry-After": "60"})
    connection = Connection(request, socket)
    connections.add(connection)
    client, reason, started = None, "lost", time.monotonic()
    try:
        await socket.prepare(request)
        log.info("%s open", connection.name)
        while True:
            message = await socket.receive(timeout=HELLO_TIMEOUT if client is None else None)
            if message.type == WSMsgType.TEXT:
                client = await on_text(connection, client, message.data)
            elif message.type == WSMsgType.PING:
                log.info("%s < ws ping", connection.name)
                await socket.pong(message.data)
            elif message.type == WSMsgType.PONG:
                log.info("%s < ws pong", connection.name)
            elif message.type == WSMsgType.BINARY:
                log.info("%s < binary message, ignored", connection.name)
            else:
                reason = message.type.name.lower()
                break
    except TimeoutError:
        reason = "no hello in time"
    except ConnectionError:
        pass
    finally:
        connections.discard(connection)
        if client is not None and client.connection is connection:
            client.connection = None
        connection.drop()
        log.info("%s closed after %.0f s (%s)", connection.name, time.monotonic() - started, reason)
    return socket


async def handle_push(request):
    """An application server's request (RFC 8030)."""
    # The body is read before any answer: with unread data the connection may be closed under a proxy that reuses it
    try:
        async with asyncio.timeout(SEND_TIMEOUT):
            body = await request.read()
    except web.HTTPRequestEntityTooLarge:
        log.info("push with more than %d bytes", MAX_BODY)
        raise
    except TimeoutError:
        log.info("push -> 408")
        return web.Response(status=408)
    entry = endpoints.get(request.match_info["token"])
    if entry is None:
        log.info("push to an unknown endpoint -> 410")
        return web.Response(status=410)
    client, channel = entry
    ttl = request.headers.get("TTL", "")
    encoding = request.headers.get("Content-Encoding", "").lower()
    topic = request.headers.get("Topic")
    urgency = request.headers.get("Urgency", "").lower()
    scheme = request.headers.get("Authorization", "").split(" ", 1)[0].lower()
    problem = ("no valid TTL" if not re.fullmatch(r"[0-9]{1,10}", ttl) else
               "no known Content-Encoding" if encoding not in ("aes128gcm", "aesgcm") else None)
    if problem:
        log.info("push %s -> 400: %s", tag("ch", channel), problem)
        return web.Response(status=400, text=problem)
    ttl = min(int(ttl), MAX_TTL)
    version, outcome = await deliver(client, channel, body, encoding, ttl)
    log.info("push %s %s TTL=%d encoding=%s urgency=%s topic=%s authorization=%s bytes=%d -> 201 %s",
             tag("ch", channel), tag("v", version), ttl, encoding,
             urgency if urgency in ("very-low", "low", "normal", "high") else "-",
             "yes" if topic else "no",
             scheme if scheme in ("vapid", "webpush") else "other" if scheme else "none",
             len(body), outcome)
    return web.Response(status=201, headers={"Location": f"{public_url}/m/{version}", "TTL": str(ttl)})


async def handle_test(request):
    """An unencrypted test message to every registered channel. UP-Example shows its text."""
    number = next(test_numbers)
    body = f"title=Test&message=Server+test+{number}+sent+at+{time.strftime('%H:%M:%S')}".encode()
    ttl = request.query.get("ttl", "600")
    ttl = min(int(ttl), MAX_TTL) if re.fullmatch(r"[0-9]{1,10}", ttl) else 600
    outcomes = []
    for client in list(clients.values()):
        for channel in list(client.channels):
            version, outcome = await deliver(client, channel, body, "aes128gcm", ttl)
            log.info("test push %d %s %s -> %s", number, tag("ch", channel), tag("v", version), outcome)
            outcomes.append(outcome)
    summary = ", ".join(f"{outcomes.count(o)} {o}" for o in sorted(set(outcomes))) or "nothing is registered"
    return web.Response(text=f"test push {number}: {summary}\n")


@web.middleware
async def quiet_errors(request, handler):
    """The library's own logs may quote a path, which is a secret here: they are off, and this replaces them."""
    try:
        return await handler(request)
    except web.HTTPException as error:
        log.info("%s request -> %d", request.method if request.method in ("GET", "POST") else "other", error.status)
        raise
    except Exception as error:
        log.error("internal error %s\n%s", type(error).__name__, "".join(traceback.format_tb(error.__traceback__)))
        return web.Response(status=500)


async def serve(args):
    app = web.Application(client_max_size=MAX_BODY, middlewares=[quiet_errors])
    app.router.add_get("/", handle_root)
    app.router.add_post("/wpush/v1/{token}", handle_push)
    app.router.add_post("/wpush/v2/{token}", handle_push)
    control = web.Application(middlewares=[quiet_errors])
    control.router.add_post("/test", handle_test)
    for application, host, port in ((app, args.host, args.port), (control, "127.0.0.1", args.control_port)):
        # A push body is passed on as it is, whatever its Content-Encoding says
        runner = web.AppRunner(application, access_log=None, shutdown_timeout=1, auto_decompress=False)
        await runner.setup()
        await web.TCPSite(runner, host, port).start()
    log.info("listening on %s:%d for %s; test pushes: POST http://127.0.0.1:%d/test",
             args.host, args.port, public_url, args.control_port)
    await asyncio.Event().wait()


def main():
    global public_url
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--public-url", required=True, help="the address entered in Sunup, https://host")
    parser.add_argument("--host", default="127.0.0.1", help="address to listen on (default: %(default)s)")
    parser.add_argument("--port", type=int, default=8765, help="default: %(default)s")
    parser.add_argument("--control-port", type=int, default=8766,
                        help="localhost only, never proxy it (default: %(default)s)")
    args = parser.parse_args()
    public_url = args.public_url.rstrip("/")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    logging.getLogger("aiohttp").setLevel(logging.CRITICAL)
    try:
        asyncio.run(serve(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()

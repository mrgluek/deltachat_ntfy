"""Web Push for the Sunup distributor: the Mozilla Autopush protocol over a WebSocket.

A device connects, gets an id (uaid), registers one channel per app and receives the pushes that app servers
post to the address of a channel (RFC 8030). The routes, the limits shared with ntfy and the Matrix gateway are
in bot.py; here are the registry, the connections, the stored pushes and the VAPID check (RFC 8292).

The registry lives in memory and follows into the database. Every database operation goes through one queue,
so one transaction runs at a time, in the order asked for, and what arrives meanwhile goes into the next one.

Everything runs on the web server's event loop, except `status`. Nothing that is logged holds a key, a payload,
a token, an address or a device id: devices, channels and messages appear as the start of a hash."""
import asyncio
import base64
import binascii
import collections
import contextlib
import functools
import hashlib
import itertools
import json
import logging
import re
import secrets
import sqlite3
import time
import urllib.parse
import uuid

from aiohttp import WSMsgType
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.asymmetric.utils import encode_dss_signature

import database

logger = logging.getLogger("ntfy_bot")

MAX_INCOMING_BYTES = 4096  # one message from a device
MAX_TTL = 86400  # no push is kept longer
BATCH = 50  # stored pushes sent to a device before it has to acknowledge them
HELLO_TIMEOUT = 10
SEND_TIMEOUT = 10  # for a device to take one message
OUTBOX_MAX = 200  # messages waiting to be written to one connection
SENT_MAX = 1000  # unacknowledged pushes remembered per connection
NOISE_MAX = 100  # messages without a use between two keepalive checks
SEEN_SAVE_SECONDS = 6 * 3600  # "last seen" is written at most this often per device
EVICT_AFTER = 86400  # in a full registry a device that had a push is kept for this long after it was seen
UNUSED_EVICT_AFTER = 3600  # one that never had a push, for this long
# A recent push keeps a device only while its address holds at most this many: more phones than a household or
# a small server's users behind one mobile address have, and a small part of the registry
KEPT_PER_OWNER = 20
# A request header above its limit is not looked at
VAPID_HEADER_MAX = 4500  # Authorization and Crypto-Key with a signature: a JWT of 4096 and a key
ENCRYPTION_HEADER_MAX = 512  # Encryption and Crypto-Key that go along with an aesgcm push
DEFER_SECONDS = 1.0  # writes nobody waits for are gathered this long
TRIM_EVERY = 100  # stored pushes between two checks of the total
NEW_OWNERS_MAX = 10000


def digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", "replace")).hexdigest()


def _usable_channel(value) -> bool:
    """A channel id is stored and logged: only what Sunup sends (a UUID, or a word) is taken."""
    return isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,64}", value) is not None


def _tag(kind: str, hashed: str) -> str:
    return f"{kind}#{hashed[:8]}"


def _b64decode(value: str) -> bytes:
    """Base64 for URLs, with or without padding. ValueError for anything else."""
    value = value.rstrip("=")
    try:
        return base64.b64decode(value + "=" * (-len(value) % 4), altchars=b"-_", validate=True)
    except binascii.Error as error:
        raise ValueError("not base64") from error


def _b64encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


# ---- VAPID ----

def vapid_key(value) -> bytes | None:
    """The public key that a channel is registered with: an uncompressed P-256 point, or None."""
    if not isinstance(value, str) or len(value) > 200:
        return None
    try:
        raw = _b64decode(value)
        if len(raw) != 65 or raw[0] != 4:
            return None
        ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), raw)
    except ValueError:
        return None
    return raw


def origin(url) -> str | None:
    """scheme://host[:port] of an address, as a JWT `aud` claim names it."""
    try:
        parts = urllib.parse.urlsplit(url)
        port = parts.port
    except (ValueError, TypeError, AttributeError):
        return None
    scheme, host = parts.scheme.lower(), parts.hostname
    if scheme not in ("http", "https") or not host:
        return None
    host = f"[{host}]" if ":" in host else host
    if port and port != {"http": 80, "https": 443}[scheme]:
        host = f"{host}:{port}"
    return f"{scheme}://{host}"


def _vapid_parts(authorization: str, crypto_key: str):
    """(JWT, public key) from `vapid t=...,k=...` or from the older `WebPush <JWT>` with the key in Crypto-Key."""
    scheme, _, rest = authorization.strip().partition(" ")
    if scheme.lower() == "vapid":
        parameters = dict(part.strip().split("=", 1) for part in rest.split(",") if "=" in part)
        return parameters.get("t"), parameters.get("k")
    if scheme.lower() in ("webpush", "bearer"):
        for part in re.split(r"[;,]", crypto_key):
            name, _, value = part.strip().partition("=")
            if name == "p256ecdsa":
                return rest.strip(), value.strip('"')
    return None, None


def vapid_problem(authorization: str, crypto_key: str, key_hash: str, audience: str, now: float | None = None) -> str | None:
    """Why a push to a channel with a VAPID key must be refused, in fixed words; None if it is in order."""
    if len(authorization) > VAPID_HEADER_MAX or len(crypto_key) > VAPID_HEADER_MAX:
        return "header too long"
    token, key = _vapid_parts(authorization, crypto_key)
    if not token or not key:
        return "no signature"
    if len(token) > 4096:
        return "bad token"
    raw = vapid_key(key)
    if raw is None or hashlib.sha256(raw).hexdigest() != key_hash:
        return "another key"
    try:
        header, claims, signature = token.split(".")
        if json.loads(_b64decode(header)).get("alg") != "ES256":
            return "bad token"
        signature = _b64decode(signature)
        if len(signature) != 64:
            return "bad signature"
        ec.EllipticCurvePublicKey.from_encoded_point(ec.SECP256R1(), raw).verify(
            encode_dss_signature(int.from_bytes(signature[:32], "big"), int.from_bytes(signature[32:], "big")),
            f"{header}.{claims}".encode("ascii"), ec.ECDSA(hashes.SHA256()))
        claims = json.loads(_b64decode(claims))
        expires, aud = claims["exp"], claims["aud"]
    except InvalidSignature:
        return "bad signature"
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        return "bad token"
    if audience is None or not isinstance(aud, str) or origin(aud) != audience:
        return "wrong audience"
    now = time.time() if now is None else now
    if type(expires) not in (int, float) or not now - 60 <= expires:
        return "expired"
    if expires > now + 86400 + 60:
        return "valid for more than a day"
    return None


# ---- notification headers ----

def notification_headers(encoding: str, encryption: str = "", crypto_key: str = "") -> dict:
    """The `headers` of a notification, as Mozilla's server sends them. aes128gcm carries everything in the body;
    the older aesgcm needs the Encryption and Crypto-Key headers too, without quotes and base64 padding. Of
    Crypto-Key the sender's VAPID key is left out. A value that is too long or not plain text is left out."""
    headers = {"encoding": encoding}
    if encoding != "aesgcm":
        return headers
    for name, value in (("encryption", encryption), ("crypto_key", crypto_key)):
        if len(value) > ENCRYPTION_HEADER_MAX:  # before anything is done with it
            continue
        pieces = re.split(r"([;,])", value.replace('"', ""))  # parts at even places, separators between them
        if name == "crypto_key":
            parts = (part.strip() for part in pieces[::2])
            value = ";".join(part.rstrip("=") for part in parts if part and not part.startswith("p256ecdsa="))
        else:
            value = "".join(piece.rstrip("=") for piece in pieces)
        if value and value.isascii() and value.isprintable():
            headers[name] = value
    return headers


# ---- logging, the database queue ----

class EventLog:
    """One line per event, for finding out what a phone does, with a shared bound per minute: the server is
    open, so what strangers do must not fill the log. Only the event loop writes."""

    def __init__(self, per_minute=120):
        self.per_minute = per_minute
        self.minute = 0
        self.used = 0

    def __call__(self, message, *args, level=logging.INFO):
        minute = int(time.monotonic() // 60)
        if minute != self.minute:
            if self.used > self.per_minute:
                logger.info("Web Push: %d more lines of that minute were not logged", self.used - self.per_minute)
            self.minute, self.used = minute, 0
        self.used += 1
        if self.used <= self.per_minute:
            logger.log(level, "Web Push: " + message, *args)


class Lane:
    """All database operations: one transaction at a time, in the order they were handed in. A callback gets
    (result, error) after the commit, on the event loop, in the same order."""

    def __init__(self):
        self.jobs = []
        self.urgent = False
        self.wake = asyncio.Event()
        self.task = None

    def submit(self, operation, done=None, urgent=True):
        """An operation that is not urgent may wait DEFER_SECONDS for others."""
        self.jobs.append((operation, done))
        if urgent:
            self.urgent = True
            self.wake.set()
        if self.task is None:
            self.task = asyncio.ensure_future(self._run())

    async def flush(self):
        """Returns when everything handed in so far is written."""
        future = asyncio.get_running_loop().create_future()
        self.submit(lambda conn: None, lambda result, error: future.done() or future.set_result(None))
        await future

    async def _run(self):
        loop = asyncio.get_running_loop()
        try:
            while self.jobs:
                if not self.urgent:
                    self.wake.clear()
                    with contextlib.suppress(TimeoutError):
                        async with asyncio.timeout(DEFER_SECONDS):
                            await self.wake.wait()
                jobs, self.jobs, self.urgent = self.jobs, [], False
                outcomes = await self._write(loop, [job[0] for job in jobs])
                for (_, done), (result, failure) in zip(jobs, outcomes):
                    if done is not None:
                        try:
                            done(result, failure)
                        except Exception as error:
                            logger.error("Web Push: error after a database write (%s)", type(error).__name__)
        finally:
            self.task = None

    async def _write(self, loop, operations) -> list:
        """(result, error) of each operation. All in one transaction; if that fails because of one of them,
        each in its own, so that it does not take the others with it."""
        try:
            results = await loop.run_in_executor(None, database.ap_transaction, operations)
            return [(result, None) for result in results]
        except Exception as error:
            logger.error("Web Push: database write failed (%s)", type(error).__name__)
            # An OperationalError (disk, lock) is none of the operations' doing, and would only be waited for again
            if not isinstance(error, sqlite3.OperationalError):
                try:
                    return await loop.run_in_executor(None, database.ap_each, operations)
                except Exception as again:
                    error = again
            return [(None, error)] * len(operations)


def _op(function, *args):
    """A database function as an operation of the lane: it gets the connection as its first argument."""
    return lambda conn: function(conn, *args)


# ---- registry ----

class Device:
    __slots__ = ("hash", "seen", "saved", "owner", "pushed", "channels", "connection")

    def __init__(self, hashed, seen, owner, pushed=False, saved=0):
        self.hash = hashed
        self.seen = seen      # last time it was connected (unix)
        self.saved = saved    # `seen` as stored
        self.owner = owner    # whose it is for the limits (a keyed hash of its last address)
        self.pushed = pushed  # has had a push, so an app really uses it
        self.channels = {}    # channel id -> token hash
        self.connection = None


class Channel:
    __slots__ = ("device", "id", "key_hash")

    def __init__(self, device, channel_id, key_hash):
        self.device = device
        self.id = channel_id
        self.key_hash = key_hash  # None: no VAPID signature is asked for


class Connection:
    def __init__(self, request, socket, name, release, url, owner):
        self.request = request
        self.socket = socket
        self.name = name
        self.release = release  # frees its slot among the open streams, once
        self.url = url          # the public address, for the channel addresses given out
        self.owner = owner
        self.device = None      # set by hello
        self.closed = None      # why it was dropped
        self.queue = collections.deque()
        self.writer = None
        self.sent = collections.OrderedDict()  # pushes not yet acknowledged: id -> stored
        self.catching_up = False  # stored pushes are still being sent, so a new one waits its turn
        self.batch = set()
        self.cursor = 0
        self.loading = False
        self.acked = False      # since the last keepalive check
        self.noise = 0          # messages without a use since then
        self.changes = 0        # register and unregister since then
        self.pings = 0

    def post(self, message):
        """Queues a message; messages arrive in the order of these calls."""
        if self.closed is not None:
            return
        if len(self.queue) >= OUTBOX_MAX:
            self.abort("too slow")
            return
        self.queue.append(message)
        if self.writer is None:
            self.writer = asyncio.ensure_future(self._write())

    async def _write(self):
        try:
            while self.queue and self.closed is None:
                text = json.dumps(self.queue.popleft(), separators=(",", ":"))
                async with asyncio.timeout(SEND_TIMEOUT):
                    await self.socket.send_str(text)
        except (ConnectionError, TimeoutError, RuntimeError):
            self.abort("too slow")
        finally:
            self.writer = None

    def deliver(self, message_id, channel_id, data, headers, stored):
        self.sent[message_id] = stored
        while len(self.sent) > SENT_MAX:
            self.sent.popitem(last=False)
        # Sunup drops a notification without `data` or `headers`
        self.post({"messageType": "notification", "channelID": channel_id, "version": message_id,
                   "data": _b64encode(data), "headers": headers})

    def abort(self, reason):
        """Drops the connection without a close message: Sunup does not react to one."""
        if self.closed is None:
            self.closed = reason
        self.queue.clear()
        if self.request.transport is not None:
            self.request.transport.abort()


class Server:
    """The registry of devices and channels, and their connections."""

    def __init__(self, counts, *, clients_max, channels_max, new_per_day, ttl_days, per_channel, total, ping_seconds):
        self.counts = counts  # a counter with add(name, count=1) and totals(), for /stats
        self.clients_max = clients_max
        self.channels_max = channels_max
        self.new_per_day = new_per_day
        self.ttl = ttl_days * 86400
        self.per_channel = per_channel
        self.total = total
        self.ping_seconds = ping_seconds
        self.devices = {}   # uaid hash -> Device with at least one channel
        self.channels = {}  # token hash -> Channel
        self.connections = set()
        self.new_by_owner = collections.OrderedDict()  # owner -> (day, channels registered)
        self.lane = Lane()
        self.log = EventLog()
        self.numbers = itertools.count(1)
        self.stored_since_trim = 0

    def load(self):
        """At start: the registry as stored. Two queries."""
        devices, channels = database.ap_load()
        for hashed, seen, owner, pushed in devices:
            self.devices[hashed] = Device(hashed, seen, owner, bool(pushed), seen)
        for token_hash, uaid_hash, channel_id, key_hash in channels:
            device = self.devices.get(uaid_hash)
            if device is not None:
                device.channels[channel_id] = token_hash
                self.channels[token_hash] = Channel(device, channel_id, key_hash)
        self.housekeeping()

    def housekeeping(self):
        """At start and hourly: connected devices count as seen now, those not seen for the TTL are forgotten,
        expired pushes are removed. One transaction."""
        now = int(time.time())
        for connection in self.connections:
            if connection.device is not None:
                connection.device.seen = now
        gone = [d for d in self.devices.values() if d.connection is None and d.seen < now - self.ttl]
        self._forget(gone)
        stale = [d for d in self.devices.values() if d.seen - d.saved >= SEEN_SAVE_SECONDS]
        if stale:
            self.lane.submit(_op(database.ap_save_seen, [(d.seen, d.owner, d.hash) for d in stale]))
            for device in stale:
                device.saved = device.seen
        self.lane.submit(_op(database.ap_trim, self.total))

    def clear(self):
        """Forgets everything, so that every device registers again: the public address has changed."""
        for connection in list(self.connections):
            connection.abort("registry cleared")
        for device in self.devices.values():
            device.channels.clear()
        self.devices.clear()
        self.channels.clear()
        self.lane.submit(database.ap_clear)

    def _forget(self, devices):
        for device in devices:
            self.devices.pop(device.hash, None)
            for token_hash in device.channels.values():
                self.channels.pop(token_hash, None)
            device.channels.clear()
        if devices:
            self.lane.submit(_op(database.ap_delete_clients, [d.hash for d in devices]))

    def status(self) -> dict:
        """Numbers for /stats, from another thread. One database query."""
        devices = list(self.devices.values())
        return {"devices": len(devices), "channels": len(self.channels),
                "connected": sum(c.device is not None for c in list(self.connections)),
                "waiting": database.ap_stored()}

    # ---- pushes ----

    def lookup(self, token: str) -> Channel | None:
        return self.channels.get(digest(token))

    async def push(self, channel: Channel, data: bytes, headers: dict, ttl: int, topic: str | None = None):
        """Takes a push for a channel: stored until the device acknowledges it or `ttl` passes, and sent if
        the device is connected. Returns (message id, "sent", "stored" or "dropped"). One transaction, none
        for TTL 0. Raises if it cannot be stored."""
        device = channel.device
        message_id = secrets.token_urlsafe(16)
        device.pushed = True
        if not ttl:
            connection = device.connection
            if connection is None or connection.closed is not None:
                return message_id, "dropped"
            connection.deliver(message_id, channel.id, data, headers, False)
            return message_id, "sent"
        future = asyncio.get_running_loop().create_future()

        def done(_, error):
            outcome = "stored"
            connection = device.connection
            # In the order of the queue: a load of stored pushes that ran after this one has already got it
            if (error is None and connection is not None and connection.closed is None
                    and not connection.catching_up and channel.id in device.channels):
                connection.deliver(message_id, channel.id, data, headers, True)
                outcome = "sent"
            if not future.done():
                if error is None:
                    future.set_result(outcome)
                else:
                    future.set_exception(RuntimeError("push not stored"))

        self.lane.submit(_op(database.ap_store, device.hash, channel.id, message_id, topic, data, json.dumps(headers),
                             int(time.time()) + ttl, self.per_channel), done)
        self.stored_since_trim += 1
        if self.stored_since_trim >= TRIM_EVERY:
            self.stored_since_trim = 0
            self.lane.submit(_op(database.ap_trim, self.total))
        return message_id, await future

    # ---- connections ----

    async def serve(self, request, socket, *, owner, url, release):
        """One device's connection, from the upgrade to its end."""
        connection = Connection(request, socket, f"c{next(self.numbers)}", release, url, owner)
        started = time.monotonic()
        reason = "lost"
        self.connections.add(connection)
        try:
            await socket.prepare(request)
            self.log("%s open", connection.name)
            reason = await self._converse(connection)
        except (ConnectionError, TimeoutError):
            pass
        finally:
            self.connections.discard(connection)
            reason = connection.closed or reason
            connection.abort(reason)
            if connection.writer is not None:
                connection.writer.cancel()
            device = connection.device
            if device is not None and device.connection is connection:
                device.connection = None
                device.seen = int(time.time())
            self.log("%s closed after %d s (%s), %d pings from the device, %d pushes unacknowledged",
                     connection.name, time.monotonic() - started, reason, connection.pings, len(connection.sent))

    async def _converse(self, connection) -> str:
        """Reads until the connection ends; returns why. A silent device gets a ping after `ping_seconds` and
        is dropped if it has not answered by the next check."""
        loop = asyncio.get_running_loop()
        socket = connection.socket
        check_at = loop.time() + HELLO_TIMEOUT
        heard_at = loop.time()
        heard, pinged = True, False
        while connection.closed is None:
            wait = check_at - loop.time()
            if wait <= 0:
                if connection.device is None:
                    return "no hello in time"
                if not heard:
                    if pinged:
                        return "no answer to a ping"
                    self.log("%s silent for %d s, ping sent", connection.name, loop.time() - heard_at)
                    pinged = True
                    async with asyncio.timeout(SEND_TIMEOUT):
                        await socket.ping()
                heard = False
                self._check(connection)
                check_at = loop.time() + self.ping_seconds
                continue
            try:
                message = await socket.receive(timeout=wait)
            except TimeoutError:
                continue
            if connection.closed is not None:  # dropped meanwhile: what is still buffered does not count
                break
            if message.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED, WSMsgType.ERROR):
                return f"ended by the device or the network: {message.type.name.lower()}"
            if loop.time() - heard_at > 120:
                self.log("%s heard again after %d s", connection.name, loop.time() - heard_at)
            heard, pinged, heard_at = True, False, loop.time()
            if message.type == WSMsgType.TEXT:
                before = connection.device
                self._on_text(connection, message.data)
                if before is None and connection.device is not None:
                    check_at = loop.time() + self.ping_seconds
            elif message.type == WSMsgType.PING:
                connection.pings += 1
                connection.noise += 1
                async with asyncio.timeout(SEND_TIMEOUT):
                    await socket.pong(message.data)
            else:  # pongs count too: there is at most one ping to answer in each interval
                connection.noise += 1
            if connection.noise > NOISE_MAX or connection.changes > 2 * self.channels_max:
                return "too many messages"
        return connection.closed

    def _check(self, connection):
        """Between two keepalive checks: the limits on messages start again, and a device that acknowledged
        nothing of the last batch gets the next one anyway."""
        connection.noise = connection.changes = 0
        if connection.catching_up and connection.batch and not connection.acked:
            connection.batch.clear()
            self._load(connection)
        connection.acked = False

    def _on_text(self, connection, text):
        try:
            message = json.loads(text)
        except (ValueError, RecursionError):
            message = None
        if not isinstance(message, dict):
            connection.noise += 1
            self.log("%s sent something that is not a JSON object (%d characters)", connection.name, len(text))
            return
        kind = message.get("messageType")
        if not message or kind == "ping":
            connection.pings += 1
            connection.noise += 1
            connection.post({})
        elif kind == "hello" and connection.device is None:
            self._hello(connection, message)
        elif connection.device is not None and kind == "register":
            self._register(connection, message)
        elif connection.device is not None and kind == "unregister":
            self._unregister(connection, message)
        elif connection.device is not None and kind == "ack":
            self._ack(connection, message)
        else:
            connection.noise += 1
            name = kind if isinstance(kind, str) and re.fullmatch(r"[A-Za-z_]{1,32}", kind) else "?"
            self.log("%s sent messageType %s%s, ignored", connection.name, name,
                     "" if connection.device is not None else " before hello")

    def _hello(self, connection, message):
        uaid = message.get("uaid")
        known = isinstance(uaid, str) and re.fullmatch(r"[0-9a-f]{32}", uaid) is not None
        device = self.devices.get(digest(uaid)) if known else None
        now = int(time.time())
        if device is None:
            # An unknown id is replaced: only then does Sunup register all its channels again
            uaid = uuid.uuid4().hex
            device = Device(digest(uaid), now, connection.owner)
            state = "unknown id, replaced" if message.get("uaid") else "no id, assigned"
        else:
            state = "known"
            old = device.connection
            if old is not None:
                old.abort("replaced by a new connection of the device")
                old.release()
            device.seen, device.owner = now, connection.owner
            if now - device.saved >= SEEN_SAVE_SECONDS:
                device.saved = now
                self.lane.submit(_op(database.ap_save_seen, [(now, device.owner, device.hash)]), urgent=False)
        device.connection = connection
        connection.device = device
        self.log("%s hello from %s (%s), %d channels", connection.name, _tag("device", device.hash), state,
                 len(device.channels))
        connection.post({"messageType": "hello", "uaid": uaid, "status": 200, "use_webpush": True, "broadcasts": {}})
        if state == "known":
            connection.catching_up = True
            self._load(connection)

    def _load(self, connection):
        """The next BATCH of stored pushes: one query."""
        if connection.loading:
            return
        connection.loading = True
        self.lane.submit(_op(database.ap_pending, connection.device.hash, connection.cursor, BATCH),
                         functools.partial(self._loaded, connection))

    def _loaded(self, connection, rows, error):
        connection.loading = False
        if error is not None:
            connection.abort("database error")
        if connection.closed is not None or connection.device.connection is not connection:
            return
        for row, message_id, channel_id, data, headers in rows:
            connection.cursor = row
            connection.batch.add(message_id)
            connection.deliver(message_id, channel_id, data, json.loads(headers), True)
        connection.catching_up = len(rows) == BATCH
        if rows:
            self.log("%s sending %d stored pushes%s", connection.name, len(rows),
                     ", more follow" if connection.catching_up else "")

    def _victim(self, owner):
        """The device that makes room for a new one of `owner`, or None. Never a connected one, nor one that had
        a push and was seen within a day while its address holds at most KEPT_PER_OWNER devices. Of the rest:
        one of the address that holds the most, while that is more than `owner` would then have; else one that
        nothing keeps (it had a push, or never had one and was not seen for an hour). Those that never had a push
        go first.

        Runs for every registration that needs a place while the registry is full. A refused one does not count
        towards `new_per_day`, so what bounds the calls are the limits on a connection's messages and on connection
        attempts. Each is two passes in memory over at most `clients_max` devices, about 0.07 ms for 500."""
        now = time.time()
        held = collections.Counter(d.owner for d in self.devices.values())
        idle = [d for d in self.devices.values()
                if d.connection is None
                and not (d.pushed and d.seen >= now - EVICT_AFTER and held[d.owner] <= KEPT_PER_OWNER)]
        if not idle:
            return None
        heaviest = max(idle, key=lambda d: (held[d.owner], not d.pushed, -d.seen))
        if held[heaviest.owner] > held[owner] + 1:
            return heaviest
        stale = [d for d in idle if d.pushed or d.seen < now - UNUSED_EVICT_AFTER]
        return min(stale, key=lambda d: (d.pushed, d.seen)) if stale else None

    def _admit(self, device, owner, new: bool) -> str | None:
        """Room for a registration, counted against the address whether the channel is new or registered again
        (each is a write); or why there is none."""
        if new and len(device.channels) >= self.channels_max:
            return "channels per device"
        today = int(time.time() // 86400)
        day, used = self.new_by_owner.get(owner, (today, 0))
        used = used if day == today else 0
        if used >= self.new_per_day:
            return "registrations per address today"
        if device.hash not in self.devices and len(self.devices) >= self.clients_max:
            victim = self._victim(owner)
            if victim is None:
                return "registry full"
            self.log("%s evicted to make room", _tag("device", victim.hash))
            self._forget([victim])
        self.new_by_owner[owner] = (today, used + 1)
        self.new_by_owner.move_to_end(owner)
        if len(self.new_by_owner) > NEW_OWNERS_MAX:
            self.new_by_owner.popitem(last=False)
        return None

    def _register(self, connection, message):
        connection.changes += 1
        device = connection.device
        channel_id, key = message.get("channelID"), message.get("key")
        if not _usable_channel(channel_id):
            connection.noise += 1
            self.log("%s register without a usable channelID, ignored", connection.name)
            return
        channel_tag = _tag("channel", digest(channel_id))
        key_hash = None
        if key:
            raw = vapid_key(key)
            if raw is None:
                # Sunup does not look at a status, so a refusal is silence: it asks again when it reconnects
                self.log("%s register %s not answered: unusable VAPID key", connection.name, channel_tag)
                return
            key_hash = hashlib.sha256(raw).hexdigest()
        refused = self._admit(device, connection.owner, channel_id not in device.channels)
        if refused is not None:
            self.counts.add("unregistered")
            self.log("%s register %s not answered: limit on %s", connection.name, channel_tag, refused,
                     level=logging.WARNING)
            return
        self.devices[device.hash] = device
        token = secrets.token_urlsafe(32)
        token_hash = digest(token)
        self.channels.pop(device.channels.get(channel_id), None)
        device.channels[channel_id] = token_hash
        self.channels[token_hash] = Channel(device, channel_id, key_hash)
        device.seen = device.saved = int(time.time())
        address = f"{connection.url}/wpush/v{2 if key_hash else 1}/{token}"

        def done(_, error):
            if error is None:
                connection.post({"messageType": "register", "channelID": channel_id, "status": 200,
                                 "pushEndpoint": address})
                self.log("%s registered %s, %s VAPID", connection.name, channel_tag, "with" if key_hash else "without")

        self.lane.submit(_op(database.ap_save_channel, device.hash, device.owner, channel_id, token_hash, key_hash),
                         done)

    def _unregister(self, connection, message):
        connection.changes += 1
        device = connection.device
        channel_id = message.get("channelID")
        if not _usable_channel(channel_id):
            connection.noise += 1
            return

        def done(_, error):
            connection.post({"messageType": "unregister", "channelID": channel_id, "status": 200})

        token_hash = device.channels.pop(channel_id, None)
        self.log("%s unregister %s%s", connection.name, _tag("channel", digest(channel_id)),
                 "" if token_hash else " (not registered)")
        if token_hash is None:
            done(None, None)
            return
        self.channels.pop(token_hash, None)
        if device.channels:
            self.lane.submit(_op(database.ap_delete_channel, device.hash, channel_id), done)
        else:  # a device without channels has nothing to come back for
            self.devices.pop(device.hash, None)
            self.lane.submit(_op(database.ap_delete_clients, [device.hash]), done)

    def _ack(self, connection, message):
        updates = message.get("updates")
        known = unknown = 0
        for update in updates if isinstance(updates, list) else []:
            message_id = update.get("version") if isinstance(update, dict) else None
            stored = connection.sent.pop(message_id, None) if isinstance(message_id, str) else None
            if stored is None:
                unknown += 1
                continue
            known += 1
            connection.batch.discard(message_id)
            if stored:  # removed within DEFER_SECONDS, together with other writes
                self.lane.submit(_op(database.ap_remove, connection.device.hash, message_id), urgent=False)
        if not known:
            connection.noise += 1
        else:
            connection.acked = True
        self.log("%s ack of %d pushes%s", connection.name, known, f", {unknown} unknown" if unknown else "")
        if connection.catching_up and not connection.batch:
            self._load(connection)

import asyncio
import base64
import binascii
import codecs
import io
import ipaddress
import logging
import json
import os
import socket
import threading
import time
import datetime
import tempfile
import urllib.parse
import html
from html import escape as html_escape
import hashlib
import heapq
import hmac
import re
import secrets
import shlex
import string
import unicodedata


import aiohttp
from aiohttp import web
from deltachat2 import events, MsgData
from deltabot_cli import BotCli

import autopush
import database
import dc_fingerprint
import netguard
import transports_view
from outbox import outbox as dc_outbox, OutboxFull, PRIO_URGENT, PRIO_REPLY, PRIO_NORMAL, PRIO_LOW

try:
    import qrcode
except ImportError:
    qrcode = None

import emoji
import collections

# Initialize logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("ntfy_bot")
logging.getLogger("aiohttp.websocket").setLevel(logging.ERROR)  # it logs what clients ask for
VERSION = "2.2.0"
# Attachments over 64 KB are not downloaded automatically. Not 1 byte: the core then also defers
# every plain text message (commands, links) to a one-by-one "download later", which delays replies.
DOWNLOAD_LIMIT = 65536
dc_cli = BotCli("ntfybot")
bot_qr_cache = {} # Cache for secure join links to keep them stable on refresh
index_page_html_cache = None

def clear_index_cache():
    global index_page_html_cache
    index_page_html_cache = None


# Global references
dc_bot_instance = None
dc_accid = None

# Security settings. An empty value (docker compose passes unset variables through as "") means the default.
def _env_int(name, default):
    try:
        return int(os.getenv(name) or default)
    except ValueError:
        return default


AUTH_TOKEN = os.getenv("AUTH_TOKEN")
# Topics the bot speaks on. Over HTTP they need RESERVED_TOKEN (or AUTH_TOKEN when that is not set);
# from Delta Chat only the administrator can post to them. RESERVED_TOPICS replaces the default list
# ("none": nothing is reserved). "changelog" joins the default once RESERVED_TOKEN is set, so that
# an existing anonymous release notification keeps working until a token exists for it.
RESERVED_TOKEN = os.getenv("RESERVED_TOKEN") or None


def _reserved_topics(value, has_token):
    if not value:
        value = "announcements,stats" + (",changelog" if has_token else "")
    if value.strip().lower() == "none":
        return frozenset()
    return frozenset(topic.strip() for topic in value.split(",") if topic.strip())


RESERVED_TOPICS = _reserved_topics(os.getenv("RESERVED_TOPICS"), bool(RESERVED_TOKEN))
# When set, X-Forwarded-For / X-Real-IP are read only from requests that carry it in X-Proxy-Secret
PROXY_SECRET = os.getenv("PROXY_SECRET") or None
SUBSCRIBERS_MAX_PER_TOPIC = _env_int("SUBSCRIBERS_MAX_PER_TOPIC", 300)  # chats; 0: no limit
SUBSCRIPTIONS_MAX_PER_USER = _env_int("SUBSCRIPTIONS_MAX_PER_USER", 50)  # made by one user; 0: no limit
RATE_LIMIT_WINDOW = 60 # seconds
RATE_LIMIT_MAX = _env_int("RATE_LIMIT_MAX", 30) # messages per minute per IP
TOPIC_RATE_MAX = _env_int("TOPIC_RATE_MAX", 60)
CHANNELS_MAX_PER_USER = _env_int("CHANNELS_MAX_PER_USER", 10)  # admin: unlimited
CHANNELS_MAX_TOTAL = _env_int("CHANNELS_MAX_TOTAL", 500)  # all owners together; admin: unlimited
NEWCHANNEL_RATE_MAX = 3  # /newchannel attempts per user per minute
NEWCHANNEL_RATE_GLOBAL = _env_int("NEWCHANNEL_RATE_GLOBAL", 10)  # per minute, all users together
COMMAND_RATE_MAX = _env_int("COMMAND_RATE_MAX", 10)  # commands per Delta Chat user per minute, then silence
CHAT_ACTION_RATE_MAX = 20  # replies that publish and link subscriptions, per user per minute
CHANNEL_NAME_MAX = 64
URGENT_PER_TOPIC_PER_MIN = 5
URGENT_PER_IP_PER_MIN = _env_int("URGENT_PER_IP_PER_MIN", 10)

# UnifiedPush (off by default): the ntfy app makes up a topic "up" + 12 letters or digits for each app
# that registers with it, and that app's server posts to it. See is_up_topic and handle_up_post.
UNIFIEDPUSH_ENABLED = os.getenv("UNIFIEDPUSH_ENABLED", "").lower() in ("1", "true", "yes")
UP_TOKEN = os.getenv("UP_TOKEN") or None  # when set, subscribing to UnifiedPush topics needs it
UP_RATE_PER_IP = _env_int("UP_RATE_PER_IP", 300)  # pushes per sending address per minute
UP_TOPIC_RATE_MAX = _env_int("UP_TOPIC_RATE_MAX", 60)  # pushes per topic per minute
UP_RATE_TOTAL = _env_int("UP_RATE_TOTAL", 1200)  # pushes per minute, all senders
UP_TOPICS_MAX = _env_int("UP_TOPICS_MAX", 2000)  # registered topics
UP_TOPICS_PER_IP = _env_int("UP_TOPICS_PER_IP", 200)  # registered topics one address holds at a time
UP_NEW_TOPICS_PER_IP_DAY = _env_int("UP_NEW_TOPICS_PER_IP_DAY", 200)  # new topics per address per day
UP_TOPIC_TTL_DAYS = max(1, _env_int("UP_TOPIC_TTL_DAYS", 30))  # a topic no phone has asked for since expires
UP_HISTORY_PER_TOPIC = max(1, _env_int("UP_HISTORY_PER_TOPIC", 100))  # stored pushes per topic
UP_MAX_BYTES = 4096  # one push (the UnifiedPush limit)

# Web Push for the Sunup app (autopush.py): the Mozilla Autopush protocol on GET / and POST /wpush/. Off by
# default. It uses UP_TOKEN and the UP_ limits above too, with a channel in place of a topic.
AUTOPUSH_ENABLED = os.getenv("AUTOPUSH_ENABLED", "").lower() in ("1", "true", "yes")
AP_CLIENTS_MAX = _env_int("AP_CLIENTS_MAX", 500)  # registered devices
AP_CHANNELS_PER_CLIENT = _env_int("AP_CHANNELS_PER_CLIENT", 100)  # apps on one device
# Open connections of Sunup devices, counted apart from the streams: neither can use up the other's
AP_CONNECTIONS_MAX = _env_int("AP_CONNECTIONS_MAX", 500)
AP_CONNECTIONS_PER_IP = _env_int("AP_CONNECTIONS_PER_IP", 10)
# IPv6: an address above is one /64, and one site has many of them. All of a /48 together get this many times it
AP_CONNECTIONS_SITE_FACTOR = 5
# A device silent this long gets a ping. Capped: a device's own pings count towards a limit per interval
AP_PING_SECONDS = min(3600, max(30, _env_int("AP_PING_SECONDS", 240)))

# Size limits for what a publisher can make the bot store, show and send (ntfy uses 4,096 for the text)
MAX_MESSAGE_BYTES = _env_int("MAX_MESSAGE_BYTES", 4096)
MAX_BODY_BYTES = 64 * 1024  # a text POST above this is refused outright (413)
MAX_TITLE_BYTES = 250
MAX_TAGS_BYTES = 250
MAX_CLICK_BYTES = 2048
MAX_URL_BYTES = 2048
MAX_FILENAME_BYTES = 120
BODY_READ_TIMEOUT = 30  # seconds for a client to send its body

# Attachments: uploads (the body is the file) and downloads (`Attach: <url>`)
MAX_UPLOAD_BYTES = _env_int("MAX_UPLOAD_BYTES", 5 * 1024 * 1024)
MAX_ATTACHMENT_BYTES = _env_int("ATTACH_URL_MAX_BYTES", 5 * 1024 * 1024)  # one downloaded file
ATTACH_URL_ENABLED = (os.getenv("ATTACH_URL_ENABLED") or "1").lower() not in ("0", "false", "no")
ATTACH_PER_IP_PER_MIN = _env_int("ATTACH_PER_IP_PER_MIN", 5)  # downloads per client IP
ATTACH_CONCURRENCY = _env_int("ATTACH_CONCURRENCY", 3)  # downloads at once; more get 503
# Bytes a publisher may put into the core's blob directory (where files stay for 24 h after sending)
ATTACH_BYTES_PER_IP_HOUR = _env_int("ATTACH_BYTES_PER_IP_HOUR", 30 * 1024 * 1024)
ATTACH_BYTES_PER_TOPIC_HOUR = _env_int("ATTACH_BYTES_PER_TOPIC_HOUR", 50 * 1024 * 1024)
ATTACH_BYTES_PER_HOUR = _env_int("ATTACH_BYTES_PER_HOUR", 150 * 1024 * 1024)  # all publishers
MAX_IMAGE_PIXELS = _env_int("MAX_IMAGE_PIXELS", 25_000_000)  # more is sent as a plain file
BLOB_DIR_WARN_MB = _env_int("BLOB_DIR_WARN_MB", 1024)
TEMP_ATTACH_BUDGET = 200 * 1024 * 1024
_temp_attach_used = 0
_temp_attach_sizes = {}
_temp_attach_lock = threading.Lock()


class AttachmentBudgetFull(Exception):
    pass


class AttachmentLimited(Exception):
    """A per-publisher or global attachment limit is used up (HTTP 429)."""


class AttachmentBusy(Exception):
    """All download slots are in use (HTTP 503)."""


class AttachmentBlocked(Exception):
    """The attachment URL points at a non-public target (the URL is then not forwarded either)."""


class BodyTooLarge(Exception):
    pass


def _reserve_attachment(size):
    global _temp_attach_used
    with _temp_attach_lock:
        if _temp_attach_used + size > TEMP_ATTACH_BUDGET:
            raise AttachmentBudgetFull()
        _temp_attach_used += size


def _release_attachment(size):
    global _temp_attach_used
    with _temp_attach_lock:
        _temp_attach_used -= size


def backlog_status():
    return (f"Outbox waiting: {dc_outbox.waiting()}\n"
            f"Rejected: {dc_outbox.stats['rejected']}\n"
            f"Temp attachments: {_temp_attach_used}/{TEMP_ATTACH_BUDGET} bytes")


_rate_limit_lock = threading.Lock()
_rate_limits = collections.OrderedDict()
MAX_RATE_KEYS = 50000
_rate_calls = 0
_rate_last_sweep = 0.0
_DEFAULT_TRUSTED_PROXIES = "127.0.0.0/8,::1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16"
TRUSTED_PROXIES = tuple(ipaddress.ip_network(value.strip(), strict=False) for value in (
    os.getenv("TRUSTED_PROXIES") or _DEFAULT_TRUSTED_PROXIES).split(",") if value.strip())
listeners = {} # Pub/Sub for JSON streams
STREAM_QUEUE_MAX = 100
STREAM_QUEUE_MAX_BYTES = 512 * 1024  # waiting for one stream
STREAM_KEEPALIVE_SECONDS = max(5, _env_int("STREAM_KEEPALIVE_SECONDS", 45))  # the ntfy app gives up after 77 s
STREAM_WRITE_TIMEOUT = 10  # for a client to take what is written to it
WS_INCOMING_MAX_BYTES = 4096  # one message from a WebSocket client; there is nothing it has to say
WS_INCOMING_MAX_FRAMES = 100  # between two pings
STREAM_CHECK_SECONDS = 5  # how soon the slot of a stream whose client is gone is free again
SUBSCRIBE_TOPICS_MAX = _env_int("SUBSCRIBE_TOPICS_MAX", 150)  # topics in one subscription request
# History being sent. A client that reads slowly keeps its part in memory, so there is a bound per
# response, per client address and for everybody (above it: 503), and a time to finish.
HISTORY_MAX_BYTES = 4 * 1024 * 1024
HISTORY_UNSENT_PER_IP = 16 * 1024 * 1024
HISTORY_UNSENT_TOTAL = 128 * 1024 * 1024
HISTORY_SMALL_BYTES = 64 * 1024  # a response up to this size does not need room in the total
HISTORY_SEND_TIMEOUT = 120
_history_unsent = collections.Counter()  # address -> bytes; None: everybody. Event loop only.
MAX_STREAMS_PER_IP = _env_int("MAX_STREAMS_PER_IP", 10)
MAX_STREAMS_TOTAL = _env_int("MAX_STREAMS_TOTAL", 500)
_stream_lock = threading.Lock()
_stream_counts = {}
_stream_total = 0


def topic_tag(topic) -> str:
    """Short stable tag for a topic in logs. Topic names are publish and read passwords (channels),
    so they are not written to the log; the tag still lets one topic be followed."""
    return "t:" + hashlib.sha256(str(topic).encode("utf-8", "replace")).hexdigest()[:8]


_log_throttle = {}


def log_throttled(level, key, message, *args, every=60):
    """Logs `message` at most once per `every` seconds per key, with the number of repeats skipped."""
    now = time.monotonic()
    with _rate_limit_lock:
        last, skipped = _log_throttle.get(key, (None, 0))
        if last is not None and now - last < every:
            _log_throttle[key] = (last, skipped + 1)
            return
        _log_throttle[key] = (now, 0)
        if len(_log_throttle) > 1000:
            _log_throttle.clear()
    suffix = f" ({skipped} similar lines skipped)" if skipped else ""
    logger.log(level, message + suffix, *args)


class Stream:
    def __init__(self, ip):
        self.q = asyncio.Queue(maxsize=STREAM_QUEUE_MAX)
        self.ip = ip
        self.dropped = False
        self.queued_bytes = 0


def _offer(stream, payload, size=0):
    if stream.dropped:
        return
    if stream.queued_bytes + size > STREAM_QUEUE_MAX_BYTES:
        stream.dropped = True
        return
    try:
        stream.q.put_nowait(payload)
        stream.queued_bytes += size
    except asyncio.QueueFull:
        stream.dropped = True


def _offer_all(streams, payload, size):
    for stream in streams:
        _offer(stream, payload, size)

web_server_loop = None

def is_safe_url(url: str, allow_private: bool | None = None) -> tuple[bool, str]:
    """Pre-check of a URL (scheme, name, literal and resolved addresses). Returns (is_safe, error_reason).

    This is only an early, friendly refusal: the download itself does not rely on it, because a second
    lookup could answer differently. The connection is made through netguard.GuardedResolver, which
    checks the very addresses it connects to."""
    if not url or not isinstance(url, str):
        return False, "Empty or invalid URL"

    try:
        parsed = urllib.parse.urlparse(url)
    except Exception as e:
        return False, f"URL parse error: {e}"

    scheme = (parsed.scheme or "").lower()
    if scheme not in ("http", "https"):
        return False, f"Unsupported scheme: '{scheme}'"

    hostname = parsed.hostname
    if not hostname:
        return False, "Missing hostname in URL"

    hostname = hostname.lower()

    if allow_private is None:
        allow_private = (
            os.getenv("ALLOW_PRIVATE_NETWORKS", "").lower() in ("1", "true", "yes") or
            database.get_config("allow_private_networks") == "1"
        )

    if not allow_private:
        # Check forbidden local / internal domain names
        if (hostname in ("localhost", "localhost.localdomain") or
                hostname.endswith(".local") or
                hostname.endswith(".internal") or
                hostname.endswith(".lan") or
                hostname.endswith(".home.arpa")):
            return False, f"Access to local hostname '{hostname}' is forbidden"

        # If hostname is an explicit IP address
        try:
            ip_obj = ipaddress.ip_address(hostname)
            if netguard.ip_blocked(ip_obj):
                return False, f"Target IP {hostname} is in a reserved or private range"
            return True, "OK"
        except ValueError:
            # Domain name, resolve via DNS
            pass

        try:
            port = parsed.port or (443 if scheme == "https" else 80)
            addr_infos = socket.getaddrinfo(hostname, port, proto=socket.IPPROTO_TCP)
        except socket.gaierror as e:
            return False, f"DNS resolution failed for {hostname}: {e}"
        except Exception as e:
            return False, f"Error resolving {hostname}: {e}"

        if not addr_infos:
            return False, f"No IP addresses resolved for {hostname}"

        for addr_info in addr_infos:
            ip_str = addr_info[4][0]
            try:
                ip_obj = ipaddress.ip_address(ip_str)
            except ValueError:
                return False, f"Invalid resolved IP address: {ip_str}"

            if netguard.ip_blocked(ip_obj):
                return False, f"Target {hostname} resolved to reserved/private IP {ip_str}"

    return True, "OK"

def push_to_listeners(topic, payload, rowid=None):
    """Hands a message to the open streams of its topic: made into JSON once, one call into the event
    loop, however many streams there are. `rowid` is None for a message that is not stored."""
    streams = tuple(listeners.get(topic, ()))
    logger.debug("push_to_listeners: topic=%s streams=%d", topic_tag(topic), len(streams))
    if not streams or not web_server_loop:
        return
    line = json.dumps(payload).encode("utf-8") + b"\n"
    try:
        web_server_loop.call_soon_threadsafe(_offer_all, streams, (rowid, line), len(line))
    except RuntimeError:
        logger.debug("Stream loop closed")


def message_payload(rowid, created_at, topic, message, title="", priority=0, tags=None, click="", attach="",
                    encoding=None):
    """A message as stream clients get it: the same id and time live and from the history."""
    payload = {"id": database.message_id(rowid, created_at), "time": created_at, "event": "message",
               "topic": topic, "message": message}
    for key, value in (("title", title), ("priority", priority), ("tags", tags), ("click", click),
                       ("attach", attach), ("encoding", encoding)):
        if value:
            payload[key] = value
    return payload


_publish_order = threading.Lock()


def store_and_push(topic, title, message, priority, tags=None, click="", attach="", **stored):
    """Stores a message and hands it to the open streams, in one order for both: a client that
    reconnects with the last id it saw must not have missed an earlier one. Returns the payload."""
    with _publish_order:
        rowid, created_at = database.add_notification(topic, title, message, priority, **stored)
        payload = message_payload(rowid, created_at, topic, message, title, priority, tags, click, attach,
                                  stored.get("encoding"))
        push_to_listeners(topic, payload, rowid)
    return payload


def push_unstored(topic, message, encoding=None):
    """Hands a message to the open streams only, in the same order as the stored ones. Returns the payload."""
    with _publish_order:
        now = int(time.time())
        payload = message_payload(0, now, topic, message, encoding=encoding)
        payload["id"] = database.unstored_message_id(now)
        push_to_listeners(topic, payload)
    return payload

_warned_no_forwarded = set()


def _same_secret(given, expected) -> bool:
    return hmac.compare_digest(str(given or "").encode("utf-8", "replace"), expected.encode("utf-8"))


def _has_token(request, token) -> bool:
    """True if the request carries `token` as a Bearer header, X-Auth-Token or ?auth=."""
    return any([_same_secret(request.headers.get("Authorization"), f"Bearer {token}"),
                _same_secret(request.query.get("auth"), token),
                _same_secret(request.headers.get("X-Auth-Token"), token)])


def get_client_ip(request):
    """The client address. X-Forwarded-For (or X-Real-IP) is read only when the TCP peer is a trusted
    proxy (TRUSTED_PROXIES), and then from the right: the first address that is not a trusted proxy is
    the client, so entries a client put at the front of the header are never used."""
    remote = request.remote
    try:
        peer = ipaddress.ip_address(remote)
    except (ValueError, TypeError):
        return remote
    if not any(peer in network for network in TRUSTED_PROXIES):
        return remote
    if PROXY_SECRET and not _same_secret(request.headers.get("X-Proxy-Secret"), PROXY_SECRET):
        log_throttled(logging.WARNING, "proxy-secret", "Request from a trusted address without the right "
                      "X-Proxy-Secret: its forwarded client address is ignored", every=3600)
        return remote
    try:
        forwarded = request.headers.get("X-Forwarded-For", "")
        if forwarded.strip():
            addresses = [ipaddress.ip_address(value.strip()) for value in forwarded.split(",")]
            for address in reversed(addresses):
                if not any(address in network for network in TRUSTED_PROXIES):
                    return str(address)
        else:
            real_ip = request.headers.get("X-Real-IP", "").strip()
            if real_ip:
                address = ipaddress.ip_address(real_ip)
                if not any(address in network for network in TRUSTED_PROXIES):
                    return str(address)
            elif remote not in _warned_no_forwarded:
                if len(_warned_no_forwarded) < 100:
                    _warned_no_forwarded.add(remote)
                logger.warning("Trusted proxy %s sent no X-Forwarded-For: all its clients share one rate-limit "
                               "bucket. Make the proxy set X-Forwarded-For to the client address.", remote)
    except (ValueError, TypeError):
        pass
    return remote


def _ip_bucket(ip):
    try:
        address = ipaddress.ip_address(ip)
        if address.version == 6:
            return str(ipaddress.ip_network(f"{address}/64", strict=False))
        return str(address)
    except (ValueError, TypeError):
        return "unknown"


def _sweep_rate_limits(now):
    # Entries are ordered by their newest accepted hit, so only the idle prefix expires.
    while _rate_limits:
        key = next(iter(_rate_limits))
        if _rate_limits[key] and now - _rate_limits[key][-1] < RATE_LIMIT_WINDOW:
            break
        del _rate_limits[key]


def _hit(key, max_requests, window_seconds=RATE_LIMIT_WINDOW):
    """Shared bounded sliding-window store; True means the hit was admitted."""
    global _rate_calls, _rate_last_sweep
    now = time.monotonic()
    with _rate_limit_lock:
        _rate_calls += 1
        if _rate_calls % 256 == 0 or now - _rate_last_sweep >= 60:
            _sweep_rate_limits(now)
            _rate_last_sweep = now
        timestamps = _rate_limits.get(key, collections.deque())
        while timestamps and now - timestamps[0] >= window_seconds:
            timestamps.popleft()
        if not timestamps:
            _rate_limits.pop(key, None)
        if len(timestamps) >= max_requests:
            return False
        timestamps.append(now)
        _rate_limits[key] = timestamps
        _rate_limits.move_to_end(key)
        if len(_rate_limits) > MAX_RATE_KEYS:
            _sweep_rate_limits(now)
            while len(_rate_limits) > MAX_RATE_KEYS:
                _rate_limits.popitem(last=False)
        return True


def _hits(key, window_seconds=RATE_LIMIT_WINDOW) -> int:
    """How many hits of `key` are in the window, without adding one."""
    now = time.monotonic()
    with _rate_limit_lock:
        timestamps = _rate_limits.get(key, ())
        while timestamps and now - timestamps[0] >= window_seconds:
            timestamps.popleft()
        return len(timestamps)


def _fair_share(used, used_by_all, limit) -> bool:
    """True if someone who has `used` of a shared `limit` may have more: up to a third of what is still
    free. One alone gets a quarter of the limit, and ten together leave almost a quarter of it for others."""
    return used_by_all < limit and used <= (limit - used_by_all) / 3


def check_rate_limit(request, bucket="default", max_requests=60, window_seconds=60):
    return _hit(f"{bucket}:{_ip_bucket(get_client_ip(request))}", max_requests, window_seconds)


def is_rate_limited(ip, max_requests=RATE_LIMIT_MAX, window_seconds=RATE_LIMIT_WINDOW):
    return not _hit(f"post:{_ip_bucket(ip)}", max_requests, window_seconds)

def sanitize_string(s: str) -> str:
    if not isinstance(s, str):
        return s
    try:
        s.encode('utf-8')
        return s
    except UnicodeEncodeError:
        try:
            b = s.encode('utf-8', 'surrogateescape')
            try:
                return b.decode('utf-8')
            except UnicodeDecodeError:
                for encoding in ('cp1251', 'cp1252'):
                    try:
                        return b.decode(encoding)
                    except UnicodeDecodeError:
                        continue
                return b.decode('utf-8', 'replace')
        except Exception:
            return "".join(c for c in s if not (0xD800 <= ord(c) <= 0xDFFF))

def get_priority_emoji(priority_raw: str) -> str:
    priority_map = {
        "5": "🚨", "max": "🚨", "urgent": "🚨",
        "4": "⚠️", "high": "⚠️",
        "3": "✅", "default": "✅", "": "✅",
        "2": "ℹ️", "low": "ℹ️",
        "1": "💤", "min": "💤"
    }
    return priority_map.get(str(priority_raw).lower(), "✅")

def linkify(text):
    """Escape HTML and wrap URLs in <a> tags."""
    if not text:
        return ""
    # Escape HTML to prevent XSS
    text = html.escape(text)
    # Wrap URLs
    url_pattern = re.compile(r'(https?://[^\s<>"]+)')
    return url_pattern.sub(r'<a href="\1" target="_blank" rel="noopener noreferrer">\1</a>', text)

def outbox_priority(priority_int: int | None) -> int:
    """Send order for a notification: ntfy priority 4-5 before command replies, 1-2 last."""
    if priority_int and priority_int >= 4:
        return PRIO_URGENT
    if priority_int and priority_int <= 2:
        return PRIO_LOW
    return PRIO_NORMAL


def queue_notification(acc_id, dc_chat_id, msg_data, priority: int, topic: str, source=None, admitted=False):
    """Queues one notification for one chat in the paced outbox; returns the send's Future.
    `source` is the publisher (see outbox.py): the queue serves publishers in turn."""
    def send():
        try:
            return dc_bot_instance.rpc.send_msg(acc_id, dc_chat_id, msg_data)
        except Exception as e:
            if _chat_gone(e):
                forget_chat_route((acc_id, dc_chat_id))
                forget_chat_route((0, dc_chat_id))
            raise
    return dc_outbox.submit(send, priority=priority, label=f"{topic_tag(topic)} to chat {dc_chat_id}",
                            source=source, topic=topic, admitted=admitted)


# ---- which account and what kind of chat a subscriber is (cached: no RPC per subscriber per post) ----

ROUTE_TTL = 6 * 3600     # a chat's account and kind do not change
ROUTE_GONE_TTL = 600     # a chat that no account knows is looked up again after this
ROUTE_CACHE_MAX = 20000
# (account id, chat id) -> (expires, (acc_id, is_private, topic_sender) or None); account id 0 is a
# subscription from before the account was stored
_route_cache = collections.OrderedDict()
_route_lock = threading.Lock()


def forget_chat_route(key=None):
    """Drops one (account id, chat id) from the route cache (it is gone, or its subscription
    changed), or all of it."""
    with _route_lock:
        if key is None:
            _route_cache.clear()
        else:
            _route_cache.pop(key, None)


def resolve_chat_routes(chats):
    """(routes, gone): routes maps (account id, chat id) to (account id, is_private, topic_sender) for
    every chat that exists; gone lists the chats reported as missing (fresh lookups only).

    Warm chats cost no RPC at all. A chat not seen before costs one get_basic_chat_info, once per
    ROUTE_TTL, not per post. Only account-less rows (account 0) are tried on every account, after one
    get_all_account_ids call for the whole batch."""
    now = time.monotonic()
    routes, misses = {}, []
    with _route_lock:
        for key in dict.fromkeys(chats):
            entry = _route_cache.get(key)
            if entry is not None and entry[0] > now:
                if entry[1] is not None:
                    routes[key] = entry[1]
            else:
                misses.append(key)
    gone = []
    if misses:
        rpc = dc_bot_instance.rpc
        account_ids = None
        fresh = {}
        for key in misses:
            own_acc, chat_id = key
            if own_acc:
                candidates = (own_acc,)
            else:
                if account_ids is None:
                    account_ids = rpc.get_all_account_ids()
                candidates = account_ids
            found, missing = None, bool(candidates)
            for acc_id in candidates:
                try:
                    chat_info = rpc.get_basic_chat_info(acc_id, chat_id)
                except Exception as e:
                    missing = missing and _chat_gone(e)
                    continue
                is_private, topic_sender = notification_style(chat_info)
                found = (acc_id, is_private, topic_sender)
                break
            if found:
                routes[key] = found
                fresh[key] = (now + ROUTE_TTL, found)
            elif missing:
                gone.append(key)
                fresh[key] = (now + ROUTE_GONE_TTL, None)
            # an RPC error that is not "no such chat" is not cached: the next post tries again
        with _route_lock:
            _route_cache.update(fresh)
            while len(_route_cache) > ROUTE_CACHE_MAX:
                _route_cache.popitem(last=False)
    return routes, gone


def adopt_legacy_subscriptions(bot):
    """Once after an upgrade: stores the account of subscriptions that have none. With one account
    that is one transaction and no RPC; with several, one chat lookup per such chat, this one time."""
    chats = database.legacy_subscription_chats()
    if not chats:
        return
    account_ids = bot.rpc.get_all_account_ids()
    if not account_ids:
        return
    accounts = {}
    for chat_id in chats:
        if len(account_ids) == 1:
            accounts[chat_id] = account_ids[0]
            continue
        for acc_id in account_ids:
            try:
                bot.rpc.get_basic_chat_info(acc_id, chat_id)
            except Exception:
                continue
            accounts[chat_id] = acc_id  # the account such a subscription was delivered through
            break
    database.adopt_subscriptions(accounts)
    logger.info(f"Stored the account of {len(accounts)} of {len(chats)} older subscribed chat(s)")


def fan_out(topic, subscribers, title, message, priority_raw, tags_raw, click_raw, send_priority,
            source=None, file_path=None, skip_chat=None):
    """Queues one notification per subscriber (account id, chat id). Returns (futures of the queued sends, number of
    sends the outbox refused). Runs in a worker thread (RPC calls block); a warm post makes no RPC."""
    sends, refused = [], 0
    if not subscribers or not dc_bot_instance or dc_accid is None:
        return sends, refused
    if not dc_outbox.admit(len(subscribers), send_priority, source=source, topic=topic):
        return sends, len(subscribers)
    routes, gone = resolve_chat_routes(subscribers)
    texts = {}  # the text only differs by is_private: format once per publication, not per subscriber
    viewtype = attachment_viewtype(file_path) if file_path else None
    unknown = 0
    for key in subscribers:
        chat_id = key[1]
        route = routes.get(key)
        if route is None:
            unknown += 1
            continue
        acc_id, is_private, topic_sender = route
        if (acc_id, chat_id) == skip_chat:
            continue
        try:
            if is_private not in texts:
                texts[is_private] = format_notification(title, message, priority_raw, tags_raw, click_raw,
                                                        topic, is_private)
            msg_data = MsgData(text=texts[is_private])
            if file_path:
                msg_data.file = file_path
                msg_data.viewtype = viewtype
            if topic_sender:
                msg_data.override_sender_name = f"#{topic}"
            future = queue_notification(acc_id, chat_id, msg_data, send_priority, topic, source=source, admitted=True)
        except Exception as e:
            logger.error(f"Failed to queue {topic_tag(topic)} for chat {chat_id}: {e}")
            continue
        if future.done() and isinstance(future.exception(), OutboxFull):
            refused += 1
        else:
            sends.append(future)
    if unknown:
        logger.warning(f"{topic_tag(topic)}: {unknown} subscriber chat(s) not found on any account")
    _forget_gone_channels(gone)
    logger.info(f"Published {topic_tag(topic)}: {len(sends)} queued, {refused} refused, "
                f"{len(subscribers)} subscribers")
    return sends, refused


IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp", ".bmp", ".tif", ".tiff", ".avif", ".heic"}


def image_dimensions(path: str) -> tuple[int, int] | None:
    """(width, height) from the file header of a PNG, GIF, JPEG, WebP or BMP, without decoding it.
    None for anything else or a damaged header."""
    try:
        with open(path, "rb") as f:
            head = f.read(32)
            if head[:8] == b"\x89PNG\r\n\x1a\n" and head[12:16] == b"IHDR":
                return int.from_bytes(head[16:20], "big"), int.from_bytes(head[20:24], "big")
            if head[:6] in (b"GIF87a", b"GIF89a"):
                return int.from_bytes(head[6:8], "little"), int.from_bytes(head[8:10], "little")
            if head[:2] == b"BM":
                width = int.from_bytes(head[18:22], "little", signed=True)
                height = int.from_bytes(head[22:26], "little", signed=True)
                return abs(width), abs(height)
            if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
                kind = head[12:16]
                if kind == b"VP8X":
                    return (int.from_bytes(head[24:27], "little") + 1, int.from_bytes(head[27:30], "little") + 1)
                if kind == b"VP8L" and head[20] == 0x2F:
                    bits = int.from_bytes(head[21:25], "little")
                    return (bits & 0x3FFF) + 1, ((bits >> 14) & 0x3FFF) + 1
                if kind == b"VP8 ":
                    return int.from_bytes(head[26:28], "little") & 0x3FFF, int.from_bytes(head[28:30], "little") & 0x3FFF
                return None
            if head[:2] == b"\xff\xd8":  # JPEG: walk the segments to the first start-of-frame
                f.seek(2)
                for _ in range(200):
                    marker = f.read(2)
                    if len(marker) < 2 or marker[0] != 0xFF:
                        return None
                    while marker[1] == 0xFF:  # fill bytes
                        marker = b"\xff" + f.read(1)
                    code = marker[1]
                    if code in (0xD8, 0x01) or 0xD0 <= code <= 0xD7:
                        continue
                    length = int.from_bytes(f.read(2), "big")
                    if 0xC0 <= code <= 0xCF and code not in (0xC4, 0xC8, 0xCC):
                        frame = f.read(5)
                        return int.from_bytes(frame[3:5], "big"), int.from_bytes(frame[1:3], "big")
                    f.seek(length - 2, 1)
    except (OSError, IndexError, ValueError):
        pass
    return None


def attachment_viewtype(path: str) -> str | None:
    """Explicit viewtype for images. Without it the core sends a .webp as a plain file.

    The core decodes and may recode an image, and a tiny file can declare a huge pixel size, so an
    image is only sent as one when its header says it is at most MAX_IMAGE_PIXELS; an unreadable header
    (and any format this cannot read, such as HEIC) goes out as a plain file."""
    ext = os.path.splitext(path)[1].lower()
    if ext != ".gif" and ext not in IMAGE_EXTENSIONS:
        return None
    if os.path.exists(path):
        size = image_dimensions(path)
        if size is None or size[0] * size[1] > MAX_IMAGE_PIXELS:
            return None
    return "Gif" if ext == ".gif" else "Image"

def safe_attachment_name(name: str, default_ext: str = "") -> str:
    """A file name that is safe to create in a temp dir: no path, no control characters."""
    name = (name or "").encode("utf-8", "replace").decode("utf-8")
    name = urllib.parse.unquote(name).replace("\\", "/").rsplit("/", 1)[-1]
    name = "".join(c for c in name if c.isprintable() and c not in '/\\<>:"|?*').strip()
    if name.startswith("."):  # ".png", "..": never create a hidden file or a dot entry
        name = "attachment" + name.rstrip(".") if name.strip(".") else ""
    name = name.rstrip(" .")
    root, ext = os.path.splitext(name)
    if not root:
        default_ext = "".join(c for c in default_ext if c.isprintable() and c not in '/\\<>:"|?*')
        return "attachment" + (ext or default_ext)
    if len(name.encode("utf-8")) > 120:
        root = root.encode("utf-8")[:max(1, 120 - len(ext.encode("utf-8")))].decode("utf-8", "ignore")
        name = root + ext
    return name

def create_attachment_file(name: str, default_ext: str = "", reserve_bytes: int = 0):
    """Opens a new file called `name` inside a fresh temp dir (so the core and the chat show
    the real name instead of tmpXXXX). remove_file_when_sent also removes the dir."""
    _reserve_attachment(reserve_bytes)
    directory = None
    try:
        directory = tempfile.mkdtemp(prefix="ntfy-att-")
        path = os.path.realpath(os.path.join(directory, safe_attachment_name(name, default_ext)))
        if os.path.commonpath((os.path.realpath(directory), path)) != os.path.realpath(directory):
            path = os.path.join(directory, "attachment")
        f = open(path, "wb")
        if reserve_bytes:
            with _temp_attach_lock:
                _temp_attach_sizes[path] = reserve_bytes
        return f
    except BaseException:
        _release_attachment(reserve_bytes)
        if directory:
            os.rmdir(directory)
        raise


def remove_file_when_sent(path: str | None, futures: list) -> None:
    """Deletes an attachment's temp file after the last queued send that uses it.

    The core copies the file into its blob directory when send_msg runs - with the outbox that
    can be minutes after the HTTP request, so the file must outlive the request."""
    if not path:
        return

    def remove():
        with _temp_attach_lock:
            size = _temp_attach_sizes.pop(path, 0)
        _release_attachment(size)
        try:
            if os.path.exists(path):
                os.remove(path)
            parent = os.path.dirname(path)
            if os.path.basename(parent).startswith("ntfy-att-"):
                os.rmdir(parent)
        except Exception as e:
            logger.error(f"Failed to delete temp file {path}: {e}")

    if not futures:
        remove()
        return
    left = [len(futures)]
    lock = threading.Lock()

    def one_done(_):
        with lock:
            left[0] -= 1
            last = left[0] == 0
        if last:
            remove()

    for f in futures:
        f.add_done_callback(one_done)


def parse_priority(priority_raw: str) -> int:
    priority_raw = str(priority_raw).lower()
    if priority_raw in ("5", "max", "urgent"):
        return 5
    elif priority_raw in ("4", "high"):
        return 4
    elif priority_raw in ("3", "default"):
        return 3
    elif priority_raw in ("2", "low"):
        return 2
    elif priority_raw in ("1", "min"):
        return 1
    return 3

def parse_tags(tags_raw: str):
    if not tags_raw:
        return [], []
    tags_list = [t.strip() for t in tags_raw.split(',') if t.strip()]
    emojis = []
    text_tags = []
    for tag in tags_list:
        emojized = emoji.emojize(f":{tag}:", language='alias')
        if emojized != f":{tag}:":
            emojis.append(emojized)
        else:
            text_tags.append(tag)
    return emojis, text_tags

def format_notification(title: str, message: str, priority_raw: str, tags_raw: str, click_raw: str, topic: str, is_private: bool) -> str:
    priority_emoji = get_priority_emoji(priority_raw)
    emojis, text_tags = parse_tags(tags_raw)
    
    emoji_prefix = priority_emoji
    if emojis:
        emoji_prefix += " " + "".join(emojis)

    formatted = ""
    if is_private:
        formatted += f"`[{topic}]` \n\n"

    if title:
        formatted += f"{emoji_prefix} **{title}**\n\n"
    elif priority_raw and priority_raw not in ("3", "default", "") or emojis:
        # If no title but non-default priority or custom emojis, still show emoji header
        formatted += f"{emoji_prefix}\n\n"
    elif is_private:
        formatted += "\n"
        
    formatted += message
    
    if text_tags:
        formatted += "\n\nTags: " + ", ".join(text_tags)
        
    if click_raw:
        formatted += f"\n\n🔗 [Open Link]({click_raw})"
        
    return formatted

def _charset_from_content_type(content_type: str) -> str | None:
    """Return the charset named in a Content-Type header, or None if absent or unknown."""
    for part in (content_type or "").split(";")[1:]:
        key, _, value = part.strip().partition("=")
        if key.strip().lower() == "charset":
            charset = value.strip().strip('"\'')
            try:
                # codecs.lookup rejects names Python does not know, e.g. a typo'd charset.
                return codecs.lookup(charset).name
            except LookupError:
                return None
    return None


def decode_body(raw: bytes, content_type: str = "") -> str:
    """Decode a request body without ever failing.

    Order: charset from Content-Type (if valid), UTF-8, cp1251, then UTF-8 with
    replacement characters. cp1251 is the fallback because Windows PowerShell 5.1
    (Invoke-RestMethod without a charset) sends the system ANSI code page, which
    is cp1251 for our Russian-speaking users. cp1251 maps almost every byte, so it
    must come after UTF-8: valid UTF-8 would otherwise turn into mojibake.
    """
    candidates = [_charset_from_content_type(content_type), "utf-8", "cp1251"]
    for charset in candidates:
        if not charset:
            continue
        try:
            return raw.decode(charset)
        except UnicodeDecodeError:
            continue
    return raw.decode("utf-8", errors="replace")


def fix_header_text(value: str) -> str:
    """Re-decode a header value that held non-UTF-8 bytes.

    aiohttp decodes header bytes as UTF-8 with "surrogateescape", so invalid bytes
    end up as lone surrogates (U+DC80..U+DCFF) that later break JSON/RPC encoding.
    Turn them back into the original bytes and decode those like a body.
    """
    if not value or not any("\udc80" <= ch <= "\udcff" for ch in value):
        return value
    try:
        raw = value.encode("utf-8", errors="surrogateescape")
    except UnicodeEncodeError:
        return value.encode("utf-8", errors="replace").decode("utf-8")
    return decode_body(raw)


def valid_topic(topic):
    return isinstance(topic, str) and re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", topic) is not None


_CHAT_KIND_BY_NAME = {"single": "single", "group": "group", "mailinglist": "group",
                      "outbroadcast": "broadcast", "broadcast": "broadcast", "inbroadcast": "broadcast"}
# Legacy numeric types: 1 is what this bot always treated as a 1:1 chat; 100/120/140/160 are
# the core's DC_CHAT_TYPE_SINGLE/GROUP/MAILINGLIST/BROADCAST.
_CHAT_KIND_BY_NUMBER = {1: "single", 100: "single", 120: "group", 140: "group", 160: "broadcast"}


def chat_kind(chat_info) -> str:
    """"single", "group", "broadcast" or "unknown" for a chat info in any form: the raw core
    answer (camelCase `chatType`), the deltachat2 AttrDict/object (`chat_type`) or a legacy
    numeric `type`. Callers decide what "unknown" means, as before."""
    if isinstance(chat_info, dict):
        get = chat_info.get
    else:
        def get(key):
            return getattr(chat_info, key, None)
    chat_type = get("chat_type") or get("chatType")
    if isinstance(chat_type, str) and chat_type.lower() in _CHAT_KIND_BY_NAME:
        return _CHAT_KIND_BY_NAME[chat_type.lower()]
    type_val = get("type")
    try:
        return _CHAT_KIND_BY_NUMBER.get(int(type_val), "unknown")
    except (TypeError, ValueError):
        return "unknown"


def _is_broadcast_chat(chat_info) -> bool:
    """A Delta Chat channel: no "[topic]" prefix and no "#topic" sender name there."""
    return chat_kind(chat_info) == "broadcast"


def notification_style(chat_info) -> tuple[bool, bool]:
    """(is_private, topic_sender_name) for a subscriber chat. 1:1 chats get the "[topic]"
    prefix, groups the "#topic" sender name, channels neither (the topic is their publish
    password). An unknown or missing type is treated as 1:1, as the publishers always did."""
    kind = chat_kind(chat_info)
    if kind == "broadcast":
        return False, False
    if kind == "group":
        return False, True
    return True, False


def _chat_gone(error) -> bool:
    """The core answers this way for a chat id that does not exist (any more), e.g. a deleted
    channel: "Failed loading chat Chat#N from database: Query returned no rows" (core 2.66)."""
    return "Query returned no rows" in str(error)


def _forget_gone_channels(chats):
    """Called once per publication with the (account id, chat id) found missing.
    Removes them only if they are channels (one DB connection for the batch)."""
    if not chats:
        return
    try:
        removed = database.drop_gone_channels(chats)
        if removed:
            logger.warning(f"Removed {removed} channel(s) whose chat no longer exists: {chats}")
    except Exception as e:
        logger.error(f"Could not remove gone channels {chats}: {e}")


def clip_bytes(value, limit: int) -> str:
    """A string cut to at most `limit` UTF-8 bytes (never in the middle of a character)."""
    if value is None:
        return ""
    value = value if isinstance(value, str) else str(value)
    raw = value.encode("utf-8", "replace")
    if len(raw) <= limit:
        return value
    return raw[:limit].decode("utf-8", "ignore")


def clip_message(message: str) -> str:
    """The notification text cut to MAX_MESSAGE_BYTES, with an ellipsis when something was cut."""
    if len(message.encode("utf-8", "replace")) <= MAX_MESSAGE_BYTES:
        return message
    return clip_bytes(message, MAX_MESSAGE_BYTES - 3) + "..."


async def read_body(request, limit: int) -> bytes:
    """The request body, read in chunks and refused (BodyTooLarge) as soon as it passes `limit`:
    nothing larger is ever held in memory. A client that sends too slowly is cut off by the caller."""
    declared = request.content_length
    if isinstance(declared, int) and declared > limit:
        raise BodyTooLarge()
    data = bytearray()
    async for chunk in request.content.iter_chunked(65536):
        data += chunk
        if len(data) > limit:
            raise BodyTooLarge()
    return bytes(data)


# ---- byte budgets for attachments (per publisher IP, per topic and for everybody, per hour) ----

_budget_lock = threading.Lock()
_budgets = collections.OrderedDict()  # key -> deque of [timestamp, bytes]
BUDGET_WINDOW = 3600
MAX_BUDGET_KEYS = 20000


def _budget_limits(ip_bucket, topic):
    return ((f"ip:{ip_bucket}", ATTACH_BYTES_PER_IP_HOUR), (f"topic:{topic}", ATTACH_BYTES_PER_TOPIC_HOUR),
            ("all", ATTACH_BYTES_PER_HOUR))


def budget_take(ip_bucket, topic, amount: int):
    """Charges `amount` bytes to the publisher, topic and global hourly budgets, all or nothing.
    Returns the entries (for budget_adjust) or None when one of the budgets has no room."""
    now = time.monotonic()
    entries = []
    with _budget_lock:
        windows = []
        for key, limit in _budget_limits(ip_bucket, topic):
            window = _budgets.get(key)
            if window is None:
                window = _budgets[key] = collections.deque()
            while window and now - window[0][0] >= BUDGET_WINDOW:
                window.popleft()
            if sum(entry[1] for entry in window) + amount > limit:
                return None
            windows.append((key, window))
        for key, window in windows:
            entry = [now, amount]
            window.append(entry)
            entries.append(entry)
            _budgets.move_to_end(key)
        while len(_budgets) > MAX_BUDGET_KEYS:
            _budgets.popitem(last=False)
    return entries


def budget_adjust(entries, amount: int):
    """Sets what a take() really cost (a download that turned out smaller, or failed: 0)."""
    with _budget_lock:
        for entry in entries or ():
            entry[1] = amount


async def fetch_attachment(url: str, name: str, ip_bucket: str, topic: str):
    """Downloads `url` into an attachment temp file. Returns the path, or None when the download is
    refused or fails (the notification then goes out without a file).

    Only public addresses are connected to (netguard: one resolution, checked and used), redirects are
    not followed, the size and time are capped, and a publisher can start few downloads."""
    allow_private = _allow_private_networks()
    if not allow_private:
        safe, reason = netguard.check_url_static(url)
        if not safe:
            log_throttled(logging.WARNING, "attach-blocked", "Blocked unsafe attachment URL: %s", reason)
            raise AttachmentBlocked()
    if not _hit(f"attach:{ip_bucket}", ATTACH_PER_IP_PER_MIN):
        raise AttachmentLimited()
    parsed = netguard.normalize_url(url)
    request_url = parsed if parsed is not None else url  # the URL object aiohttp will use, host as checked
    sem = _download_slots()
    if sem.locked():
        raise AttachmentBusy()
    async with sem:
        entries = budget_take(ip_bucket, topic, MAX_ATTACHMENT_BYTES)
        if entries is None:
            raise AttachmentLimited()
        file_path, file_obj = None, None
        try:
            async with netguard.guarded_session(allow_private) as session:
                async with session.get(request_url, allow_redirects=False) as resp:
                    if resp.status != 200:
                        logger.warning(f"Attachment download refused: status {resp.status}")
                        return None
                    declared = resp.content_length
                    if declared is not None and declared > MAX_ATTACHMENT_BYTES:
                        logger.warning(f"Attachment too large ({declared} bytes), not downloaded")
                        return None
                    file_obj = create_attachment_file(name, reserve_bytes=MAX_ATTACHMENT_BYTES)
                    downloaded = 0
                    async for chunk in resp.content.iter_chunked(65536):
                        downloaded += len(chunk)
                        if downloaded > MAX_ATTACHMENT_BYTES:
                            logger.warning("Attachment too large, download stopped")
                            return None
                        file_obj.write(chunk)
            with _temp_attach_lock:
                _temp_attach_sizes[file_obj.name] = downloaded
            _release_attachment(MAX_ATTACHMENT_BYTES - downloaded)
            budget_adjust(entries, downloaded)
            file_path = file_obj.name
            return file_path
        except AttachmentBudgetFull:
            budget_adjust(entries, 0)
            raise
        except netguard.BlockedAddress as e:
            logger.warning(f"Blocked attachment URL: {e}")
            raise AttachmentBlocked()
        except aiohttp.ClientConnectorError as e:
            if isinstance(e.os_error, netguard.BlockedAddress):
                logger.warning(f"Blocked attachment URL: {e.os_error}")
                raise AttachmentBlocked()
            logger.error(f"Error downloading attachment: {type(e).__name__}")
            return None
        except Exception as e:
            logger.error(f"Error downloading attachment: {type(e).__name__}: {e}")
            return None
        finally:
            if file_obj is not None:
                file_obj.close()
                if file_path is None:
                    remove_file_when_sent(file_obj.name, [])
            if file_path is None:
                budget_adjust(entries, 0)


_attach_sem = None


def _download_slots():
    global _attach_sem
    if _attach_sem is None:
        _attach_sem = asyncio.Semaphore(max(1, ATTACH_CONCURRENCY))
    return _attach_sem


_allow_private_cache = (0.0, False)


def _allow_private_networks() -> bool:
    """The owner's opt-in to fetch from private addresses (env, or the config row), re-read at most
    every 30 seconds instead of once per request."""
    global _allow_private_cache
    if os.getenv("ALLOW_PRIVATE_NETWORKS", "").lower() in ("1", "true", "yes"):
        return True
    now = time.monotonic()
    if now - _allow_private_cache[0] > 30:
        try:
            _allow_private_cache = (now, database.get_config("allow_private_networks") == "1")
        except Exception:
            _allow_private_cache = (now, False)  # unreadable setting: the safe answer
    return _allow_private_cache[1]


def publish_notification(topic, title, message, priority_int, priority_raw, tags_raw, click_raw,
                         attach_url, subscribers, send_priority, source, file_path):
    """Stores a notification, pushes it to open streams and queues it for every subscriber. Returns
    fan_out's result and the payload.
    Runs in a worker thread: it writes to SQLite and, on a cold route cache, makes RPC calls."""
    tags = [t.strip() for t in tags_raw.split(',') if t.strip()] if tags_raw else None
    payload = store_and_push(topic, title, message, priority_int, tags, click_raw, attach_url)
    sends, refused = fan_out(topic, subscribers, title, message, priority_raw, tags_raw, click_raw, send_priority,
                             source=source, file_path=file_path)
    return sends, refused, payload


def _first_header(request, *names, default=''):
    for name in names:
        value = request.headers.get(name)
        if value:
            return value
    return default


# ---- UnifiedPush: registered topics and incoming pushes ----

_UP_TOPIC_RE = re.compile(r"up[A-Za-z0-9]{12}")
_LEGACY_UP_SHAPED = frozenset()  # such topics that already belong to a chat or channel: they stay ordinary
UP_CHAT_REFUSAL = ("❌ Topics of this form (`up` and 12 letters or digits) are for UnifiedPush. "
                   "Pick another topic name.")
UP_SEEN_SAVE_SECONDS = 6 * 3600  # "last seen" is written to the database at most this often per topic
UP_EVICT_AFTER = 86400  # a topic nobody asked for in this time makes room for a new one at a limit
_up_lock = threading.Lock()
_up_save_lock = threading.Lock()  # taken before _up_lock and the database's
_up_topics = {}  # registered topic -> UpTopic
_up_new_by_ip = collections.OrderedDict()  # owner -> (day, topics registered)
UP_NEW_BY_IP_MAX = 10000
_up_owner_key = secrets.token_bytes(16)  # replaced by the stored one at start


class UpTopic:
    __slots__ = ("seen", "owner", "pushed", "saved")

    def __init__(self, seen, owner, pushed=False, saved=0):
        self.seen = seen      # last time a phone subscribed to it or was connected (unix)
        self.owner = owner    # whose it is for the limits: the address it was last asked for from
        self.pushed = pushed  # has had a push, so an app really uses it
        self.saved = saved    # `seen` as stored in the database


def _up_source(ip):
    """The address that the UnifiedPush limits count by. IPv6: the /48, since one site has many /64s."""
    if ":" not in ip:
        return ip
    return str(ipaddress.ip_network(ip, strict=False).supernet(new_prefix=48))


def _up_owner(ip):
    """A keyed hash of the address, so that the database does not say where a phone was."""
    return hmac.new(_up_owner_key, _up_source(ip).encode(), hashlib.sha256).hexdigest()[:16]


def is_up_topic(topic) -> bool:
    """True for a UnifiedPush topic: posts to it are pushes for a phone, not chat notifications."""
    return (UNIFIEDPUSH_ENABLED and isinstance(topic, str) and _UP_TOPIC_RE.fullmatch(topic) is not None
            and topic not in RESERVED_TOPICS and topic not in _LEGACY_UP_SHAPED)


class DayCounter:
    """Counts by name over the last 24 hours, in one-hour steps (in memory: from the last start)."""

    def __init__(self):
        self._hours = {}
        self._lock = threading.Lock()
        self.since = time.time()

    def add(self, name, count=1):
        hour = int(time.time() // 3600)
        with self._lock:
            if hour not in self._hours:
                self._hours = {h: c for h, c in self._hours.items() if h > hour - 24}
                self._hours[hour] = collections.Counter()
            self._hours[hour][name] += count

    def totals(self):
        oldest = time.time() // 3600 - 24
        with self._lock:
            return sum((c for h, c in self._hours.items() if h > oldest), collections.Counter())


up_counts = DayCounter()


def _load_owner_key():
    global _up_owner_key
    key = database.get_config("up_owner_key")
    if not key:
        key = secrets.token_hex(16)
        database.set_config("up_owner_key", key)
    _up_owner_key = bytes.fromhex(key)


def load_up_topics():
    """At start: the registered topics, and the ones that only look like UnifiedPush topics."""
    global _LEGACY_UP_SHAPED
    if not UNIFIEDPUSH_ENABLED:
        return
    _LEGACY_UP_SHAPED = frozenset(t for t in database.up_shaped_subscribed_topics() if _UP_TOPIC_RE.fullmatch(t))
    if _LEGACY_UP_SHAPED:
        logger.warning("%d subscribed topic(s) look like UnifiedPush ones and stay ordinary topics",
                       len(_LEGACY_UP_SHAPED))
    _load_owner_key()
    stored = database.up_topics_load()
    with _up_lock:
        _up_topics.clear()
        _up_topics.update((topic, UpTopic(seen, owner, bool(pushed), seen)) for topic, seen, owner, pushed in stored)
    up_housekeeping()


def up_housekeeping():
    """At start and hourly: topics with an open stream count as seen now, long expired ones are
    forgotten. At most one transaction."""
    if not UNIFIEDPUSH_ENABLED:
        return
    now = int(time.time())
    with _up_lock:
        for topic, entry in _up_topics.items():
            if topic in listeners:
                entry.seen = now
        gone = [t for t, e in _up_topics.items() if e.seen < now - 2 * UP_TOPIC_TTL_DAYS * 86400]
        for topic in gone:
            del _up_topics[topic]
        stale = [t for t, e in _up_topics.items() if e.seen - e.saved >= UP_SEEN_SAVE_SECONDS]
    _save_up_topics(stale + gone)


def _save_up_topics(topics):
    """Brings the database in line with the registry for `topics`, which were added, dropped or seen: one
    transaction. It writes what is true now, not what was when the caller changed it, and one save at a
    time, so whichever thread comes last, a registered topic is stored and a dropped one is not."""
    if not topics:
        return
    with _up_save_lock:
        with _up_lock:
            seen = {t: (_up_topics[t].seen, _up_topics[t].owner) for t in topics if t in _up_topics}
        database.up_topics_save(seen, [t for t in topics if t not in seen])
        with _up_lock:
            for topic, (saved, _) in seen.items():
                if topic in _up_topics:
                    _up_topics[topic].saved = saved


def _touch_up_topics(topics):
    """A stream on these topics ended: until now the phone was there."""
    now = int(time.time())
    with _up_lock:
        for topic in topics:
            if topic in _up_topics:
                _up_topics[topic].seen = now


class _UpRoom:
    """Picks registered topics to drop for new ones of `owner`, never one with an open stream.
    Sorts the registry once per request, not per topic. Used under _up_lock."""

    def __init__(self, held, owner, now):
        self.held, self.owner = held, owner
        self.spare = {}  # owner -> topics, the next to go last: never had a push, then longest not seen
        for topic, entry in _up_topics.items():
            if topic not in listeners:
                self.spare.setdefault(entry.owner, []).append((entry.pushed, entry.seen, topic))
        for topics in self.spare.values():
            topics.sort(reverse=True)
        self.heaviest = [(-held[name], name) for name in self.spare]
        heapq.heapify(self.heaviest)
        self.idle = sorted(((e.seen, t, e.owner) for t, e in _up_topics.items()
                            if e.seen < now - UP_EVICT_AFTER and t not in listeners), reverse=True)
        self.own_idle = [item for item in self.idle if item[2] == owner]

    def _idle(self, items):
        while items:
            topic = items.pop()[1]
            if topic in _up_topics:
                return topic
        return None

    def own(self):
        """For an owner at its limit: one of its own that nobody asked for in a day, or None."""
        return self._idle(self.own_idle)

    def any(self):
        """For a full registry: one of the owner that holds the most, while that is more than `owner`
        would then have; else one that nobody asked for in a day; else None."""
        while self.heaviest:
            count, name = self.heaviest[0]
            if -count != self.held[name]:
                heapq.heapreplace(self.heaviest, (-self.held[name], name))
            elif not self.spare[name] or self.spare[name][-1][2] not in _up_topics:
                if self.spare[name]:
                    self.spare[name].pop()
                else:
                    heapq.heappop(self.heaviest)
            else:
                break
        if self.heaviest and -self.heaviest[0][0] > self.held[self.owner] + 1:
            return self.spare[self.heaviest[0][1]].pop()[2]
        return self._idle(self.idle)


def _admit_up_topics(topics, owner):
    """Registers the UnifiedPush topics a client subscribes to, as many as the limits allow. Returns
    (topics added or dropped to make room, for _save_up_topics; number of topics left unregistered)."""
    now = int(time.time())
    today = now // 86400
    with _up_lock:
        new, moved = [], []
        for topic in topics:
            entry = _up_topics.get(topic)
            if entry is None:
                new.append(topic)
                continue
            entry.seen = now
            if entry.owner != owner:
                moved.append(entry)
        if not new and not moved:
            return [], 0
        held = collections.Counter(entry.owner for entry in _up_topics.values())
        for entry in moved:  # the phone is at another address now
            if held[owner] < UP_TOPICS_PER_IP:
                held[entry.owner] -= 1
                held[owner] += 1
                entry.owner = owner
        day, used = _up_new_by_ip.get(owner, (today, 0))
        if day != today:
            used = 0
        added, dropped, room = [], [], None
        for topic in new[:max(0, UP_NEW_TOPICS_PER_IP_DAY - used)]:
            own_limit = held[owner] >= UP_TOPICS_PER_IP
            if own_limit or len(_up_topics) >= UP_TOPICS_MAX:
                room = room or _UpRoom(held, owner, now)
                victim = room.own() if own_limit else room.any()
                if victim is None:
                    break
                held[_up_topics.pop(victim).owner] -= 1
                dropped.append(victim)
            _up_topics[topic] = UpTopic(now, owner)
            held[owner] += 1
            added.append(topic)
        if added:
            _up_new_by_ip[owner] = (today, used + len(added))
            _up_new_by_ip.move_to_end(owner)
            if len(_up_new_by_ip) > UP_NEW_BY_IP_MAX:
                _up_new_by_ip.popitem(last=False)
    return added + dropped, len(new) - len(added)


def _has_up_token(request) -> bool:
    """UP_TOKEN as a token (see _has_token) or as the password of Basic auth, which is what the ntfy
    app sends for a server with a user."""
    if _has_token(request, UP_TOKEN):
        return True
    scheme, _, value = (request.headers.get("Authorization") or "").partition(" ")
    if scheme.lower() != "basic":
        return False
    try:
        password = base64.b64decode(value.strip(), validate=True).decode("utf-8").partition(":")[2]
    except (binascii.Error, ValueError):
        return False
    return _same_secret(password, UP_TOKEN)


def _refuse_push(reason, status, text):
    up_counts.add(reason)
    log_throttled(logging.INFO, f"up-{reason}", "UnifiedPush message refused (%s): %s", reason, text)
    return web.Response(status=status, text=text, headers={"Retry-After": "60"} if status == 429 else None)


def _refuse_sender(source):
    """The limit per sending address, charged for every request, as a refusal or None."""
    if not _hit(f"up-ip:{source}", UP_RATE_PER_IP):
        return _refuse_push("limited", 429, "Push rate limit exceeded")
    return None


def _refuse_topic(topic):
    """Why nobody would get a push to this topic, as a refusal, or None."""
    if topic in listeners:  # a phone that is connected gets its pushes, whatever the registry says
        return None
    entry = _up_topics.get(topic)
    if entry is None:
        # Not a 4xx: some app servers delete the subscription then, and the phone may just not have connected yet
        return _refuse_push("unknown", 507, "No phone has subscribed to this UnifiedPush topic")
    if entry.seen < time.time() - UP_TOPIC_TTL_DAYS * 86400:
        return _refuse_push("expired", 410, "UnifiedPush topic expired: no subscriber for too long")
    return None


async def _read_push(request):
    """(the body, None) or (None, refusal)."""
    try:
        return await asyncio.wait_for(read_body(request, UP_MAX_BYTES), BODY_READ_TIMEOUT), None
    except BodyTooLarge:
        return None, _refuse_push("body", 413, f"A push can have at most {UP_MAX_BYTES} bytes")
    except asyncio.TimeoutError:
        return None, _refuse_push("body", 408, "Request body too slow")


def _charge_push(source, key) -> bool:
    """Charges the limits of an otherwise accepted push: that of its topic or channel, and the total, in
    shares, so that a few busy senders cannot use up what the others need. No await: nothing is counted twice."""
    if (not _fair_share(_hits(f"up-sent:{source}"), _hits("up-all"), UP_RATE_TOTAL)
            or not _hit(f"up-topic:{key}", UP_TOPIC_RATE_MAX)):
        return False
    _hit(f"up-sent:{source}", UP_RATE_TOTAL)
    _hit("up-all", UP_RATE_TOTAL)
    return True


async def _accept_push(topic, source, raw):
    """Stores a push and hands it to the phone: one database transaction. For a topic that is not
    registered (its phone is connected, see serve_subscription) nothing is stored: what is kept is limited
    by the registry. Returns (payload, None) or (None, refusal)."""
    refusal = _refuse_topic(topic)  # again: the phone may have left while the body was read
    if refusal is not None:
        return None, refusal
    if not _charge_push(source, topic):  # the shared limits: only for a push that is otherwise accepted
        return None, _refuse_push("limited", 429, "Push rate limit exceeded")
    entry = _up_topics.get(topic)
    if entry is not None:
        entry.pushed = True
    encoding = None
    try:
        message = raw.decode("utf-8") or "triggered"
    except UnicodeDecodeError:
        message, encoding = base64.b64encode(raw).decode("ascii"), "base64"

    def deliver():
        if entry is None:
            return push_unstored(topic, message, encoding)
        return store_and_push(topic, "", message, 0, up=True, encoding=encoding, keep=UP_HISTORY_PER_TOPIC)
    payload = await asyncio.get_running_loop().run_in_executor(None, deliver)
    up_counts.add("accepted")
    return payload, None


async def handle_up_post(request, topic, ip):
    """A push from an app server (POST or PUT, any content type, no token: the server has none). The
    body goes to the phone unchanged; nothing is sent to Delta Chat. Costs one database transaction,
    and a refused one none. A refusal that will pass is never a 4xx."""
    source = _up_source(ip)
    refusal = _refuse_sender(source) or _refuse_topic(topic)
    if refusal is None:
        raw, refusal = await _read_push(request)
    if refusal is None:
        payload, refusal = await _accept_push(topic, source, raw)
    if refusal is not None:
        if refusal.status in (408, 429):
            # Temporary. Some senders (chatmail/notifiers) take any 4xx, 429 included, to mean that the
            # subscription is gone. The Matrix gateway keeps these codes: a homeserver retries after any error
            refusal.set_status(503)
            refusal.headers["Retry-After"] = "60"
        return refusal
    return web.json_response({key: payload[key] for key in ("id", "time", "event", "topic")})


# ---- Matrix push gateway: a homeserver posts here, the push goes to the UnifiedPush topic it names ----

_public_url_cache = (0.0, None)


def _read_public_url():
    global _public_url_cache
    _public_url_cache = (time.monotonic(), database.get_config("bot_url") or "")


async def _public_url():
    """The address set with /url, or None: read from the database at most every 30 seconds, off the loop."""
    if _public_url_cache[1] is None or time.monotonic() - _public_url_cache[0] > 30:
        await asyncio.get_running_loop().run_in_executor(None, _read_public_url)
    return _public_url_cache[1] or None


def _split_address(url):
    """((scheme, host), path) of an address, for comparing; None if it is not one."""
    try:
        parts = urllib.parse.urlsplit(url)
    except ValueError:
        return None
    return (parts.scheme.lower(), parts.netloc.lower()), parts.path


def matrix_pushkey(raw):
    """The pushkey of the first device in a Matrix push notification (there is one in practice; ntfy reads
    only the first too), or None if this is not one."""
    try:
        pushkey = json.loads(raw)["notification"]["devices"][0]["pushkey"]
    except (ValueError, KeyError, IndexError, TypeError, RecursionError):
        return None
    return pushkey if isinstance(pushkey, str) and pushkey else None


def topic_of_pushkey(pushkey, public_url):
    """The UnifiedPush topic on this bot that a pushkey (the endpoint the app got) names, or None. The
    address is only compared, never requested."""
    own, given = _split_address(public_url), _split_address(pushkey)
    if own is None or given is None or own[0] != given[0]:
        return None
    base = own[1].rstrip("/") + "/"
    topic = given[1][len(base):]
    return topic if given[1].startswith(base) and is_up_topic(topic) else None


def webpush_token_of_pushkey(pushkey, public_url):
    """The token of a Web Push address on this bot that a pushkey names, or None."""
    own, given = _split_address(public_url), _split_address(pushkey)
    if own is None or given is None or own[0] != given[0]:
        return None
    base = own[1].rstrip("/") + "/wpush/"
    match = re.fullmatch(r"v[12]/([A-Za-z0-9_-]{1,128})", given[1][len(base):])
    return match.group(1) if match and given[1].startswith(base) else None


async def _matrix_to_webpush(token, pushkey, source, raw):
    """A Matrix notification for a Sunup channel. Rejected for good: an unknown channel, and one that asks for
    a VAPID signature, which the gateway cannot make."""
    channel = ap_server.lookup(token)
    if channel is None or channel.key_hash is not None:
        ap_counts.add("unknown" if channel is None else "signature")
        return web.json_response({"rejected": [pushkey]})
    if not _charge_push(source, f"ap:{autopush.digest(token)}"):
        return _refuse_webpush("limited", 429, "Push rate limit exceeded")
    try:
        _, outcome = await ap_server.push(channel, raw, autopush.notification_headers("aes128gcm"), autopush.MAX_TTL)
    except Exception as e:
        logger.error("Web Push: a Matrix notification was not stored (%s)", type(e).__name__)
        return web.Response(status=503, text="The push could not be stored", headers={"Retry-After": "60"})
    ap_counts.add("accepted")
    ap_server.log("Matrix notification for %s, %d bytes -> %s", "channel#" + autopush.digest(channel.id)[:8],
                  len(raw), outcome)
    return web.json_response({"rejected": []})


async def handle_matrix_gateway(request):
    """GET: tells an app that this server is a Matrix push gateway. POST: a notification from a homeserver;
    the whole body is the push. `rejected` makes the homeserver delete the pusher, so it is used only for a
    pushkey that will never work here; other failures are status codes, after which it tries again."""
    if not (UNIFIEDPUSH_ENABLED or ap_server or ap_parked):
        return web.Response(status=404)
    if request.method != "POST":
        if not (UNIFIEDPUSH_ENABLED or ap_server):
            return web.Response(status=404)
        if not check_rate_limit(request, bucket="web_view", max_requests=120, window_seconds=60):
            return web.Response(status=429, headers={"Retry-After": "60"})
        return web.json_response({"unifiedpush": {"gateway": "matrix"}})
    source = _up_source(_ip_bucket(get_client_ip(request)))
    refusal = _refuse_sender(source)
    if refusal is not None:
        return refusal
    raw, refusal = await _read_push(request)
    if refusal is not None:
        return refusal
    pushkey = matrix_pushkey(raw)
    if pushkey is None:
        return _refuse_push("body", 400, "Not a Matrix push notification")
    public_url = await _public_url()
    if public_url is None:
        log_throttled(logging.WARNING, "matrix-url", "Matrix push refused: set the bot's public address with /url")
        return web.Response(status=503, text="The public address of this server is not set")
    token = webpush_token_of_pushkey(pushkey, public_url) if ap_server or ap_parked else None
    if token is not None:
        if ap_parked:  # never `rejected`: the homeserver tries again
            return web.Response(status=503, text="Web Push is switched off for now", headers={"Retry-After": "3600"})
        return await _matrix_to_webpush(token, pushkey, source, raw)
    if not UNIFIEDPUSH_ENABLED:
        return web.Response(status=404)
    topic = topic_of_pushkey(pushkey, public_url)
    if topic is None:
        up_counts.add("unknown")
        return web.json_response({"rejected": [pushkey]})
    refusal = _refuse_topic(topic)
    if refusal is None:
        _, refusal = await _accept_push(topic, source, raw)
    if refusal is None:
        return web.json_response({"rejected": []})
    return web.json_response({"rejected": [pushkey]}) if refusal.status == 410 else refusal


def _counting_period(counter) -> str:
    hours = int((time.time() - counter.since) // 3600)
    return "in the last 24h" if hours >= 24 else f"since the start {hours}h ago"


def up_status():
    """The UnifiedPush block of the admin's /stats: counts only. One database query."""
    counts = up_counts.totals()
    streams = {stream for topic in list(_up_topics) for stream in tuple(listeners.get(topic, ()))}
    # The database forgets pushes above its caps, the counter those before the last start
    pushes = max(counts["accepted"], database.get_pushes_last_24h())
    period = _counting_period(up_counts)
    refused = {name: counts[name] for name in ("unknown", "expired", "limited", "body")}
    return (f"📲 **UnifiedPush**\n"
            f"Registered topics: {len(_up_topics)} of {UP_TOPICS_MAX}\n"
            f"Open streams: {len(streams)}\n"
            f"Pushes in the last 24h: {pushes}\n"
            f"Refused {period}: {sum(refused.values())} "
            f"(no subscriber {refused['unknown']}, expired {refused['expired']}, over a limit {refused['limited']}, "
            f"too large or slow {refused['body']})\n"
            f"Topics left unregistered at a limit {period}: {counts['unregistered']}")


# ---- Web Push for Sunup (autopush.py): the routes, and the limits shared with ntfy ----

ap_server = None  # an autopush.Server when AUTOPUSH_ENABLED, made by the web server's thread
ap_counts = DayCounter()
ap_parked = False  # switched off while devices are registered: their pushes are refused for now, not for good
# client address, ("site", IPv6 /48) or None for all -> open Sunup connections. Event loop only.
ap_slots = collections.Counter()


def load_autopush():
    """At start: the registered devices and channels. Runs on the web server's event loop."""
    global ap_server, ap_counts, ap_parked
    ap_server, ap_parked = None, False
    ap_slots.clear()
    if not AUTOPUSH_ENABLED:
        ap_parked = database.ap_registered()
        if ap_parked:
            logger.warning("Web Push for Sunup is off but has registrations: /wpush/ answers 503, not 404")
        return
    _load_owner_key()
    ap_counts = DayCounter()
    ap_server = autopush.Server(
        ap_counts, clients_max=AP_CLIENTS_MAX, channels_max=AP_CHANNELS_PER_CLIENT,
        new_per_day=UP_NEW_TOPICS_PER_IP_DAY, ttl_days=UP_TOPIC_TTL_DAYS, per_channel=UP_HISTORY_PER_TOPIC,
        total=database.UP_HISTORY_MAX_ROWS, ping_seconds=AP_PING_SECONDS)
    ap_server.load()
    logger.info("Web Push for Sunup is on: %d devices, %d channels", len(ap_server.devices), len(ap_server.channels))
    if not database.get_config("bot_url"):
        logger.warning("Web Push for Sunup needs the bot's public address: set it with /url")


def autopush_housekeeping():
    """Hourly, from the cleanup thread."""
    if ap_server is not None and web_server_loop is not None:
        web_server_loop.call_soon_threadsafe(ap_server.housekeeping)


def autopush_status():
    """The Web Push block of the admin's /stats: counts only. One database query."""
    counts, now = ap_counts.totals(), ap_server.status()
    period = _counting_period(ap_counts)
    refused = {name: counts[name] for name in ("unknown", "limited", "signature", "invalid", "body")}
    return (f"📮 **Web Push (Sunup)**\n"
            f"Registered devices: {now['devices']} of {AP_CLIENTS_MAX}\n"
            f"Registered channels: {now['channels']}\n"
            f"Connected devices: {now['connected']}\n"
            f"Pushes accepted {period}: {counts['accepted']}\n"
            f"Pushes waiting for a device: {now['waiting']}\n"
            f"Refused {period}: {sum(refused.values())} (unknown address {refused['unknown']}, over a limit "
            f"{refused['limited']}, signature {refused['signature']}, invalid {refused['invalid']}, too large or "
            f"slow {refused['body']})\n"
            f"Channels not registered at a limit {period}: {counts['unregistered']}")


async def handle_autopush_socket(request):
    """GET / with a WebSocket upgrade: the connection of a Sunup device. Every refusal comes before the
    upgrade: Sunup then waits longer each time, but after a connection that opened it retries at once."""
    def refused(status, why, retry=None):
        ap_server.log("connection refused (%d): %s", status, why)
        return web.Response(status=status, text=why, headers={"Retry-After": retry} if retry else None)

    if not check_rate_limit(request, bucket="autopush", max_requests=60):
        return refused(429, "Too many connections", "60")
    if UP_TOKEN and not _has_up_token(request):
        return refused(401, "This server needs its token: add ?auth=<token> to its address")
    url = await _public_url()
    if url is None or autopush.origin(url) is None:
        log_throttled(logging.WARNING, "autopush-url", "Sunup refused: set the bot's public address with /url")
        return refused(503, "The public address of this server is not set", "60")
    socket = web.WebSocketResponse(autoping=False, compress=False, max_msg_size=autopush.MAX_INCOMING_BYTES,
                                   timeout=STREAM_WRITE_TIMEOUT)
    if not socket.can_prepare(request):
        return refused(400, "Not a WebSocket request")
    ip = _ip_bucket(get_client_ip(request))
    site = ("site", _up_source(ip)) if ":" in ip else None
    if (ap_slots[None] >= AP_CONNECTIONS_MAX or ap_slots[ip] >= AP_CONNECTIONS_PER_IP
            or site and ap_slots[site] >= AP_CONNECTIONS_SITE_FACTOR * AP_CONNECTIONS_PER_IP):
        return refused(429, "Too many open connections", "30")
    held = [ip, None] + ([site] if site else [])
    for key in held:
        ap_slots[key] += 1

    def release():  # once, whether the connection ends or a newer one of the device replaces it
        while held:
            key = held.pop()
            ap_slots[key] -= 1
            if ap_slots[key] <= 0:
                del ap_slots[key]
    try:
        await ap_server.serve(request, socket, owner=_up_owner(ip), url=url.rstrip("/"), release=release)
    finally:
        release()
    return socket


def _refuse_webpush(reason, status, text):
    ap_counts.add(reason)
    log_throttled(logging.INFO, f"ap-{reason}", "Web Push message refused (%s, %s): %s", status, reason, text)
    return web.Response(status=status, text=text, headers={"Retry-After": "60"} if status in (429, 503) else None)


async def handle_webpush_off(request):
    """/wpush/ while Web Push is switched off and devices are registered: a 404 would tell app servers that the
    subscriptions are gone."""
    log_throttled(logging.INFO, "ap-off", "Web Push message refused (503): switched off", every=3600)
    response = web.Response(status=503, text="Web Push is switched off for now", headers={"Retry-After": "3600"})
    response.force_close()  # the body is not read
    return response


async def handle_webpush_post(request):
    """POST /wpush/v1/<token> or /wpush/v2/<token>: a push from an app server (RFC 8030). Stored for the device
    and sent to it if it is connected; nothing goes to Delta Chat. One database transaction, none for a refused
    push or TTL 0. A refusal that will pass is never a 4xx: some senders then drop the subscription."""
    source = _up_source(_ip_bucket(get_client_ip(request)))
    if not _hit(f"up-ip:{source}", UP_RATE_PER_IP):
        return _refuse_webpush("limited", 503, "Push rate limit exceeded")
    # The body is read before any other answer: unread data can cost a proxy its next request on the connection
    try:
        raw = await asyncio.wait_for(read_body(request, UP_MAX_BYTES), BODY_READ_TIMEOUT)
    except (BodyTooLarge, asyncio.TimeoutError, web.RequestPayloadError) as e:
        if isinstance(e, BodyTooLarge):
            response = _refuse_webpush("body", 413, f"A push can have at most {UP_MAX_BYTES} bytes")
        elif isinstance(e, asyncio.TimeoutError):
            response = _refuse_webpush("body", 503, "Request body too slow")
        else:
            response = _refuse_webpush("invalid", 400, "The body does not match its Content-Encoding")
        response.force_close()  # the rest of the body is not read: the sender must not reuse the connection
        return response
    url = await _public_url()
    token = request.match_info["token"]
    channel = ap_server.lookup(token)
    if channel is None:
        return _refuse_webpush("unknown", 410, "No such subscription")
    ttl = request.headers.get("TTL", "")
    encoding = request.headers.get("Content-Encoding", "").lower()
    topic = request.headers.get("Topic")
    if not re.fullmatch(r"[0-9]{1,10}", ttl):
        return _refuse_webpush("invalid", 400, "A TTL header is required")
    if encoding not in ("aes128gcm", "aesgcm") and (raw or encoding):
        return _refuse_webpush("invalid", 400, "Content-Encoding must be aes128gcm or aesgcm")
    if topic is not None and not re.fullmatch(r"[A-Za-z0-9_-]{1,32}", topic):
        return _refuse_webpush("invalid", 400, "Invalid Topic header")
    authorization = request.headers.get("Authorization", "")
    if channel.key_hash is not None:
        audience = autopush.origin(url) if url else None
        if audience is None:  # this server's fault, so not for good
            return _refuse_webpush("signature", 503, "The public address of this server is not set or not usable")
        problem = autopush.vapid_problem(authorization, request.headers.get("Crypto-Key", ""), channel.key_hash,
                                         audience)
        if problem is not None:
            ap_server.log("push for %s refused: VAPID, %s", "channel#" + autopush.digest(channel.id)[:8], problem)
            return _refuse_webpush("signature", 401, f"VAPID: {problem}")
    if not _charge_push(source, f"ap:{autopush.digest(token)}"):
        return _refuse_webpush("limited", 503, "Push rate limit exceeded")
    ttl = min(int(ttl), autopush.MAX_TTL)
    headers = autopush.notification_headers(encoding or "aes128gcm", request.headers.get("Encryption", ""),
                                            request.headers.get("Crypto-Key", ""))
    try:
        message_id, outcome = await ap_server.push(channel, raw, headers, ttl, topic)
    except Exception as e:
        logger.error("Web Push: a push was not stored (%s)", type(e).__name__)
        return _refuse_webpush("limited", 503, "The push could not be stored")
    ap_counts.add("accepted")
    urgency = request.headers.get("Urgency", "").lower()
    scheme = authorization.partition(" ")[0].lower()
    ap_server.log("push for %s: %d bytes, TTL %d, %s, urgency %s, topic %s, authorization %s -> %s",
                  "channel#" + autopush.digest(channel.id)[:8], len(raw), ttl, encoding or "no encoding",
                  urgency if urgency in ("very-low", "low", "normal", "high") else "not given",
                  "yes" if topic else "no",
                  scheme if scheme in ("vapid", "webpush", "bearer") else "other" if scheme else "none", outcome)
    return web.Response(status=201, headers={"Location": f"{(url or '').rstrip('/')}/m/{message_id}",
                                             "TTL": str(ttl)})


async def handle_ntfy_post(request):
    loop = asyncio.get_running_loop()
    topic = request.match_info.get('topic')
    if is_up_topic(topic):  # its own limits, and no AUTH_TOKEN
        return await handle_up_post(request, topic, _ip_bucket(get_client_ip(request)))

    # 1. Rate limiting
    ip = get_client_ip(request)
    if is_rate_limited(ip):
        log_throttled(logging.WARNING, "rate-limit", "Rate limit exceeded for IP %s", ip)
        return web.Response(text="Rate limit exceeded. Try again later.", status=429, headers={"Retry-After": "60"})

    # 2. Authentication (the token never goes to the log, whichever way it came in)
    if AUTH_TOKEN:
        valid = _has_token(request, AUTH_TOKEN) or bool(RESERVED_TOKEN and _has_token(request, RESERVED_TOKEN))
        if not valid:
            log_throttled(logging.WARNING, "unauthorized", "Unauthorized access attempt from IP %s", ip)
            return web.Response(text="Unauthorized. Please provide a valid AUTH_TOKEN.", status=401)

    if not topic:
        # Fallback to headers or query params
        topic = request.headers.get('X-Topic') or request.headers.get('Topic') or request.query.get('topic') or request.query.get('t')

    title = _first_header(request, 'Title', 'X-Title', 'ti', 't')
    priority_raw = _first_header(request, 'Priority', 'X-Priority', 'prio', 'p', default='3')
    tags_raw = _first_header(request, 'Tags', 'X-Tags', 'tag', 'ta')
    click_raw = _first_header(request, 'Click', 'X-Click')
    attach_url = _first_header(request, 'Attach', 'X-Attach')
    filename = _first_header(request, 'Filename', 'X-Filename', 'File', 'f')
    # Header values from non-UTF-8 clients arrive with surrogate escapes; fix them up.
    message_header = _first_header(request, 'Message', 'X-Message', 'Msg', 'X-Msg', 'm')
    topic, title, tags_raw, filename, message_header = (fix_header_text(v) if isinstance(v, str) else v
                                         for v in (topic, title, tags_raw, filename, message_header))

    if topic is not None and not valid_topic(topic):
        return web.Response(status=400, text="Invalid topic name")

    ip_bucket = _ip_bucket(ip)
    body = b""
    message = ""
    content_type = request.headers.get('Content-Type', '')
    is_json = 'application/json' in content_type
    is_upload = bool(filename) and not attach_url and not is_json
    try:
        raw = await asyncio.wait_for(read_body(request, MAX_UPLOAD_BYTES if is_upload else MAX_BODY_BYTES),
                                     BODY_READ_TIMEOUT)
    except BodyTooLarge:
        return web.Response(status=413, text="Request body too large")
    except asyncio.TimeoutError:
        return web.Response(status=408, text="Request body too slow")

    # Handle JSON body (Uptime Kuma uses this)
    if is_json:
        try:
            # Decode ourselves: request.json()/text() raise on non-UTF-8 bodies.
            data = json.loads(decode_body(raw, content_type))
            if not topic:
                topic = data.get('topic')
            if not valid_topic(topic):
                return web.Response(status=400, text="Invalid topic name")
            message = data.get('message', '')
            title = data.get('title', title)
            priority_raw = str(data.get('priority', priority_raw))
            click_raw = data.get('click', click_raw)
            attach_url = data.get('attach', attach_url)
            filename = data.get('filename', filename)
            if 'tags' in data:
                if isinstance(data['tags'], list):
                    tags_raw = ','.join(str(t) for t in data['tags'])
                else:
                    tags_raw = str(data['tags'])
        except Exception as e:
            logger.error(f"Failed to parse JSON body: {type(e).__name__}")
            message = decode_body(raw, content_type)
    elif is_upload:
        # Direct binary body upload: the body is the file, the text comes from the Message header (ntfy protocol)
        body = raw
        if body:
            message = message_header or "📎 File attachment"
    else:
        message = decode_body(raw, content_type)

    if not message:
        message = message_header

    if not valid_topic(topic):
        return web.Response(status=400, text="Invalid topic name")

    if is_up_topic(topic):
        return web.Response(status=400, text="Send a UnifiedPush message to /<topic>")

    if topic in RESERVED_TOPICS:
        token = RESERVED_TOKEN or AUTH_TOKEN
        if not (token and _has_token(request, token)):
            log_throttled(logging.WARNING, "reserved", "Publish to a reserved topic refused for IP %s", ip)
            return web.Response(status=403, text="This topic is reserved. Publishing to it needs its token.")

    # Sanitize all strings (surrogates would break the RPC encoding) and cut them to their limits
    topic = sanitize_string(topic)
    title = clip_bytes(sanitize_string(title if isinstance(title, str) else str(title or "")), MAX_TITLE_BYTES)
    priority_raw = clip_bytes(sanitize_string(priority_raw if isinstance(priority_raw, str) else str(priority_raw)), 16)
    tags_raw = clip_bytes(sanitize_string(tags_raw if isinstance(tags_raw, str) else str(tags_raw or "")), MAX_TAGS_BYTES)
    click_raw = clip_bytes(sanitize_string(click_raw if isinstance(click_raw, str) else str(click_raw or "")), MAX_CLICK_BYTES)
    attach_url = clip_bytes(sanitize_string(attach_url if isinstance(attach_url, str) else str(attach_url or "")), MAX_URL_BYTES)
    filename = clip_bytes(sanitize_string(filename if isinstance(filename, str) else str(filename or "")), MAX_FILENAME_BYTES)
    message = clip_message(sanitize_string(message if isinstance(message, str) else str(message or "")))

    if not message or not str(message).strip():
        return web.Response(status=400, text="Message body required")

    if attach_url and not netguard.check_url_static(attach_url)[0] and not _allow_private_networks():
        attach_url = ""  # an internal or malformed URL is neither fetched nor forwarded to streams

    # Cheap checks first: nothing is downloaded, written or looked up for a request that fails them
    if not _hit(f"topic:{topic}", TOPIC_RATE_MAX):
        return web.Response(status=429, text="Topic rate limit exceeded", headers={"Retry-After": "60"})

    priority_int = parse_priority(priority_raw)
    send_priority = outbox_priority(priority_int)
    if priority_int >= 4 and not AUTH_TOKEN and not (
            _hit(f"urgent:{topic}", URGENT_PER_TOPIC_PER_MIN) and _hit(f"urgent-ip:{ip_bucket}", URGENT_PER_IP_PER_MIN)):
        send_priority = PRIO_NORMAL

    subscribers = await loop.run_in_executor(None, database.get_subscribers, topic)
    source = f"ip:{ip_bucket}"
    if not dc_outbox.admit(len(subscribers), send_priority, source=source, topic=topic):
        return web.Response(status=503, text="Notification backlog full", headers={"Retry-After": "60"})

    file_path = None
    sends = []
    budget_entries = None
    try:
        if body and subscribers:
            budget_entries = budget_take(ip_bucket, topic, len(body))
            if budget_entries is None:
                return web.Response(status=429, text="Attachment budget used up", headers={"Retry-After": "600"})
            f = create_attachment_file(filename, reserve_bytes=len(body))
            file_path = f.name
            with f:
                f.write(body)
        elif attach_url and subscribers and ATTACH_URL_ENABLED:
            try:
                file_path = await fetch_attachment(attach_url, filename or os.path.basename(urllib.parse.urlparse(attach_url).path),
                                                   ip_bucket, topic)
            except AttachmentLimited:
                return web.Response(status=429, text="Attachment limit used up", headers={"Retry-After": "60"})
            except AttachmentBusy:
                return web.Response(status=503, text="Too many attachment downloads", headers={"Retry-After": "30"})
            except AttachmentBlocked:
                attach_url = ""  # Do not forward an unsafe internal URL

        sends, refused, payload = await loop.run_in_executor(
            None, publish_notification, topic, title, message, priority_int, priority_raw, tags_raw,
            click_raw, attach_url, subscribers, send_priority, source, file_path)
        if refused:
            return web.Response(status=503, text="Notification backlog full: not all subscribers were queued",
                                headers={"Retry-After": "60"})
        return web.json_response({key: payload[key] for key in ("id", "time", "event", "topic", "message")})
    except AttachmentBudgetFull:
        budget_adjust(budget_entries, 0)
        return web.Response(status=503, text="Attachment disk budget full", headers={"Retry-After": "60"})
    finally:
        remove_file_when_sent(file_path, sends)


async def handle_index(request):
    if ap_server is not None and request.headers.get("Upgrade", "").lower() == "websocket":
        return await handle_autopush_socket(request)
    if not check_rate_limit(request, bucket="web_view", max_requests=120, window_seconds=60):
        return web.Response(text="Rate limit exceeded. Try again later.", status=429, headers={"Retry-After": "60"})

    global index_page_html_cache
    if index_page_html_cache is not None:
        return web.Response(text=index_page_html_cache, content_type="text/html")

    qrdata = None
    if dc_bot_instance:
        try:
            accounts = dc_bot_instance.rpc.get_all_account_ids()
            active_accid = None
            for aid in accounts:
                try:
                    if dc_bot_instance.rpc.get_config(aid, "configured") == "1":
                        active_accid = aid
                        break
                except:
                    pass

            if active_accid:
                # Use cached QR link if available, otherwise generate new one
                qrdata = bot_qr_cache.get(active_accid)
                if not qrdata:
                    qrdata = dc_bot_instance.rpc.get_chat_securejoin_qr_code(active_accid, None)
                    bot_qr_cache[active_accid] = qrdata
        except Exception as e:
            logger.error(f"handle_index: error reading the bot's invite link: {e}")

    index_page_html_cache = _index_page(database.get_config("bot_url"), qrdata)
    return web.Response(text=index_page_html_cache, content_type="text/html")


def _qr_image(data):
    """An <img> with the QR code of `data` as an inline SVG, or "" if it cannot be made."""
    if not qrcode:
        return ""
    try:
        from qrcode.image.svg import SvgPathImage
        out = io.BytesIO()
        qrcode.make(data, image_factory=SvgPathImage, border=4).save(out)
    except Exception as e:
        logger.error(f"handle_index: error making the QR code: {e}")
        return ""
    encoded = base64.b64encode(out.getvalue()).decode("ascii")
    return (f'<img class="qr" width="300" height="300" src="data:image/svg+xml;base64,{encoded}" '
            'alt="QR code to add this bot in Delta Chat">')


def _t(en, ru):
    """A piece of the home page in both languages; the page's CSS shows the chosen one."""
    return f'<span class="en">{en}</span><span class="ru" lang="ru">{ru}</span>'


def _push_section(public_url):
    """How to use the push servers that are on. Needs the address set with /url: phones are given it."""
    if not public_url:
        return ""
    address = html_escape(public_url.rstrip("/"))
    parts = []
    if UNIFIEDPUSH_ENABLED:
        token = ("<li>" + _t(
            "This server needs a token: in the ntfy app, add a user for this server with the token as the "
            "password (any user name). Ask the server's owner for it.",
            "Этому серверу нужен токен: в приложении ntfy добавьте пользователя для этого сервера и укажите токен "
            "как пароль (имя пользователя любое). Токен спросите у владельца сервера.") + "</li>") if UP_TOKEN else ""
        ntfy = '<a href="https://ntfy.sh">ntfy</a>'
        parts.append(f"""
        <h3>{_t("With the ntfy app", "Через приложение ntfy")}</h3>
        <ol>
            <li>{_t(f"Install the {ntfy} Android app and set its default server to",
                    f"Установите приложение {ntfy} для Android и укажите в нём сервер по умолчанию:")}
                <code>{address}</code></li>
            {token}
            <li>{_t("In the app that should receive pushes, choose ntfy as the UnifiedPush distributor. If it "
                    "already used ntfy with another server, register it again.",
                    "В приложении, которое должно получать уведомления, выберите ntfy как дистрибьютор UnifiedPush. "
                    "Если оно уже работало через ntfy с другим сервером, зарегистрируйте его заново.")}</li>
        </ol>""")
    if ap_server is not None and autopush.origin(public_url) is not None:
        entered = address + ("/?auth=&lt;token&gt;" if UP_TOKEN else "")
        token = (" " + _t(
            "This server needs a token: put it in place of <code>&lt;token&gt;</code> (ask the server's owner "
            "for it). It stays visible in Sunup's settings.",
            "Этому серверу нужен токен: подставьте его вместо <code>&lt;token&gt;</code> (спросите у владельца "
            "сервера). Он будет виден в настройках Sunup.")) if UP_TOKEN else ""
        sunup = '<a href="https://codeberg.org/Sunup/android">Sunup</a>'
        parts.append(f"""
        <h3>{_t("With Sunup (Web Push, no ntfy app)", "Через Sunup (Web Push, без приложения ntfy)")}</h3>
        <ol>
            <li>{_t(f"In {sunup}, change the push server to", f"В {sunup} смените push-сервер на")}
                <code>{entered}</code>.{token}</li>
            <li>{_t("In an app that uses UnifiedPush, choose Sunup as the distributor.",
                    "В приложении с поддержкой UnifiedPush выберите Sunup как дистрибьютор.")}</li>
        </ol>
        <p class="warning">⚠️ {_t(
            "The push server is one setting for all of Sunup: changing it moves all apps that use Sunup to the "
            "new server.",
            "Push-сервер в Sunup один на всех: после его смены на новый сервер переедут все приложения, "
            "которые работают через Sunup.")}</p>""")
    if not parts:
        return ""
    unifiedpush = '<a href="https://unifiedpush.org">UnifiedPush</a>'
    return f"""
        <h2>{_t("Push notifications", "Push-уведомления")}</h2>
        <p>{_t(f"This server is also a push server for {unifiedpush}: apps on an Android phone that support it get "
               "their push messages without Google services. These pushes go to the phone, not to Delta Chat.",
               f"Этот сервер работает и как push-сервер {unifiedpush}: приложения на Android с его поддержкой "
               "получают уведомления без сервисов Google. Эти уведомления приходят на телефон, а не в Delta Chat.")}</p>""" + "".join(parts)


def _index_page(public_url, qrdata):
    """The home page. `public_url` is the address set with /url (or None), `qrdata` the bot's invite link."""
    url = html_escape((public_url or "https://ntfy.gluek.info").rstrip("/"))
    add_bot = ""
    if qrdata:
        link = html_escape(qrdata)
        image = _qr_image(qrdata)
        if image:
            image = f"""
                <details>
                    <summary>{_t("Show QR code (to scan from another device)",
                                 "Показать QR-код (чтобы отсканировать с другого устройства)")}</summary>
                    <a href="{link}">{image}</a>
                </details>"""
        add_bot = f"""
            <li>{_t(f'<a href="{link}">Add this bot</a> to Delta Chat. Send it <code>/sub test</code> to subscribe '
                    'to the topic <code>test</code>, or <code>/help</code> to see all commands.',
                    f'<a href="{link}">Добавьте бота</a> в Delta Chat. Отправьте ему <code>/sub test</code>, чтобы '
                    'подписаться на тему <code>test</code>, или <code>/help</code>, чтобы увидеть все команды.')}{image}
            </li>"""
    auth = (" " + _t("This server needs a token to publish: add <code>-H \"Authorization: Bearer &lt;token&gt;\"</code>.",
                     "Для публикации на этом сервере нужен токен: добавьте "
                     "<code>-H \"Authorization: Bearer &lt;token&gt;\"</code>.")
            if AUTH_TOKEN else "")
    return f"""<!DOCTYPE html>
<html lang="en" data-l="en">
<head>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Delta Chat Ntfy Bot</title>
    <script>
        // Russian for Russian-language browsers unless the visitor picked a language.
        (function () {{
            var l = null;
            try {{ l = localStorage.getItem("lang"); }} catch (e) {{}}
            if (l !== "en" && l !== "ru") l = /^ru\\b/i.test(navigator.language || "") ? "ru" : "en";
            document.documentElement.dataset.l = l;
            document.documentElement.lang = l;
        }})();
    </script>
    <link rel="icon" type="image/png" href="/favicon-96x96.png" sizes="96x96" />
    <link rel="icon" type="image/svg+xml" href="/favicon.svg" />
    <link rel="shortcut icon" href="/favicon.ico" />
    <link rel="apple-touch-icon" sizes="180x180" href="/apple-touch-icon.png" />
    <meta name="apple-mobile-web-app-title" content="Ntfy Bot" />
    <link rel="manifest" href="/site.webmanifest" />
    <style>
        body {{
            background-color: #22272e;
            color: #adbac7;
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
            line-height: 1.5;
            margin: 0;
            padding: 2rem;
            display: flex;
            flex-direction: column;
            align-items: center;
        }}
        .container {{
            box-sizing: border-box;
            background-color: #1c2128;
            border-top: 5px solid #31958b;
            border-radius: 4px;
            padding: 2rem;
            box-shadow: 0 8px 24px rgba(0,0,0,0.2);
            max-width: 800px;
            width: 100%;
            overflow-wrap: anywhere;
        }}
        html[data-l="en"] .ru,
        html[data-l="ru"] .en {{ display: none; }}
        .header {{
            display: flex;
            flex-wrap: wrap;
            gap: 0.5rem 1rem;
            align-items: center;
            margin-bottom: 1rem;
        }}
        .brand {{
            display: flex;
            align-items: center;
        }}
        .meta {{
            margin-left: auto;
            font-size: 0.85rem;
            color: #768390;
            white-space: nowrap;
        }}
        .langs {{
            display: flex;
            gap: 0.4rem;
        }}
        .langs button {{
            border: 1px solid #444c56;
            border-radius: 6px;
            background: none;
            color: #768390;
            font: inherit;
            font-size: 0.85rem;
            padding: 0.2rem 0.6rem;
            cursor: pointer;
        }}
        html[data-l="en"] [data-set="en"],
        html[data-l="ru"] [data-set="ru"] {{
            color: #adbac7;
            border-color: #adbac7;
        }}
        .logo {{
            height: 2.5rem;
            margin-right: 1rem;
            border-radius: 4px;
        }}
        h1 {{
            color: #adbac7;
            margin: 0;
            font-size: 1.5rem;
        }}
        h2 {{
            font-size: 1.2rem;
            margin: 2rem 0 0.5rem;
        }}
        h3 {{
            font-size: 1rem;
            margin: 1.25rem 0 0.5rem;
        }}
        ol {{
            padding-left: 1.25rem;
        }}
        li {{
            margin-bottom: 0.5rem;
        }}
        code {{
            background-color: #22272e;
            padding: 0.2rem 0.4rem;
            border-radius: 3px;
            font-family: ui-monospace, SFMono-Regular, SF Mono, Menlo, Consolas, Liberation Mono, monospace;
            font-size: 85%;
        }}
        a {{
            color: #539bf5;
            text-decoration: none;
        }}
        a:hover {{
            text-decoration: underline;
        }}
        summary {{
            cursor: pointer;
            color: #539bf5;
            margin-top: 0.5rem;
        }}
        .qr {{
            display: block;
            max-width: 100%;
            height: auto;
            margin-top: 0.75rem;
            background: #ffffff;
            border-radius: 6px;
        }}
        .warning {{
            border-left: 3px solid #f0883e;
            padding-left: 0.75rem;
        }}
        @media (max-width: 600px) {{
            body {{ padding: 0.75rem; }}
            .container {{ padding: 1.25rem; }}
            /* the switch stays top right, the source link gets its own line */
            .langs {{ order: 2; margin-left: auto; }}
            .meta {{ order: 3; flex-basis: 100%; margin-left: 0; }}
        }}
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <div class="brand">
                <img src="/icon.png" alt="Logo" class="logo">
                <h1>Delta Chat Ntfy Bot</h1>
            </div>
            <span class="meta"><a href="https://github.com/mrgluek/deltachat_ntfy">{_t("Source code", "Исходный код")}</a> · MIT</span>
            <nav class="langs" aria-label="Language">
                <button type="button" data-set="en">EN</button>
                <button type="button" data-set="ru">RU</button>
            </nav>
        </div>
        <p>{_t('Send notifications from your scripts and services to <a href="https://delta.chat">Delta Chat</a>. '
               'The bot works like the backend of <a href="https://ntfy.sh">ntfy.sh</a>: an HTTP POST to a topic '
               'reaches the Delta Chat users and groups subscribed to it.',
               'Отправляйте уведомления из своих скриптов и сервисов в <a href="https://delta.chat/ru/">Delta Chat</a>. '
               'Бот работает как сервер <a href="https://ntfy.sh">ntfy.sh</a>: HTTP POST в тему получают все '
               'подписанные на неё пользователи и группы Delta Chat.')}</p>
        <p>{_t("Each topic also has a web page with its history, new notifications in real time and a form to "
               "publish from the browser.",
               "У каждой темы есть веб-страница с историей, новыми уведомлениями в реальном времени и формой для "
               "отправки из браузера.")}</p>

        <h2>{_t("Quick start", "Быстрый старт")}</h2>
        <ol>{add_bot}
            <li>{_t("Send a notification to the topic:", "Отправьте уведомление в тему:")}<br>
                <code>curl -d "Hello from ntfy" {url}/test</code>{auth}</li>
            <li>{_t("See it live at", "Оно сразу появится на странице")} <a href="{url}/test">{url}/test</a></li>
        </ol>
        <p>{_t("More topics to try:", "Другие темы:")}
        <a href="{url}/stats">stats</a>,
        <a href="{url}/changelog">changelog</a>,
        <a href="{url}/announcements">announcements</a></p>
{_push_section(public_url)}
    </div>
    <script>
        document.querySelectorAll("[data-set]").forEach(function (b) {{
            b.addEventListener("click", function () {{
                var l = b.dataset.set;
                document.documentElement.dataset.l = l;
                document.documentElement.lang = l;
                try {{ localStorage.setItem("lang", l); }} catch (e) {{}}
            }});
        }});
    </script>
</body>
</html>"""


def _topic_page_data(topic):
    """(bot url, newest 50 notifications of the topic): two reads, off the event loop."""
    return (database.get_config("bot_url") or "https://ntfy.gluek.info",
            database.get_recent_notifications([topic], limit=50))


async def handle_topic_view(request):
    if not check_rate_limit(request, bucket="web_view", max_requests=120, window_seconds=60):
        return web.Response(text="Rate limit exceeded. Try again later.", status=429, headers={"Retry-After": "60"})

    topic = request.match_info.get('topic')
    
    # Security: don't allow accessing hidden files or common requested files not in static list
    if not valid_topic(topic) or topic.startswith('.') or topic in ['favicon.ico', 'robots.txt']:
        return web.Response(status=404)
    if is_up_topic(topic):  # no page and no history to look at, only UnifiedPush discovery
        if request.query.get('up', '').lower() in ('1', 'true', 'yes'):
            return web.json_response({"unifiedpush": {"version": 1}})
        return web.Response(status=404)

    loop = asyncio.get_running_loop()
    bot_url, notifications = await loop.run_in_executor(None, _topic_page_data, topic)
    topic_url = f"{bot_url.rstrip('/')}/{topic}"
    
    # Get SecureJoin link (same as on index page)
    subscribe_link = "#"
    if dc_bot_instance and dc_accid is not None:
        try:
            subscribe_link = bot_qr_cache.get(dc_accid)
            if not subscribe_link:
                subscribe_link = dc_bot_instance.rpc.get_chat_securejoin_qr_code(dc_accid, None)
                if subscribe_link:
                    bot_qr_cache[dc_accid] = subscribe_link
            subscribe_link = subscribe_link or "#"
        except Exception:
            subscribe_link = "#"
    
    # URL parts for display
    parsed_url = urllib.parse.urlparse(bot_url)
    display_host = html_escape(parsed_url.netloc or "ntfy.gluek.info")

    server_tz = datetime.datetime.now().astimezone().tzname()
    bot_href = html_escape(bot_url)
    
    auth_field_html = ""
    if AUTH_TOKEN or (RESERVED_TOKEN and topic in RESERVED_TOPICS):
        auth_field_html = """
                    <div class="form-group" style="margin-bottom: 1rem;">
                        <label for="pub-token">Auth Token *</label>
                        <div class="input-with-toggle">
                            <input type="password" class="form-control" id="pub-token" placeholder="Enter server AUTH_TOKEN" required>
                            <span class="password-toggle" onclick="togglePasswordVisibility()">👁️</span>
                        </div>
                    </div>
        """

    html = f"""<!DOCTYPE html>
<html>
<head>
    <title>Topic: {html_escape(topic)} - Ntfy Bot</title>
    <link rel="icon" type="image/png" href="/favicon-96x96.png" sizes="96x96" />
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <style>
        body {{
            background-color: #22272e;
            color: #adbac7;
            font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial, sans-serif;
            margin: 0;
            padding: 2rem;
            display: flex;
            flex-direction: column;
            align-items: center;
            min-height: 100vh;
        }}
        .container {{
            max-width: 800px;
            width: 100%;
            flex: 1;
        }}
        .header {{
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 2rem;
            border-bottom: 1px solid #444c56;
            padding-bottom: 1rem;
        }}
        .topic-path {{
            font-size: 1.2rem;
            font-weight: 500;
            display: flex;
            align-items: center;
            gap: 0.2rem;
        }}
        .home-link {{
            color: #768390;
            text-decoration: none;
        }}
        .home-link:hover {{
            color: #539bf5;
        }}
        .topic-name {{
            color: #adbac7;
        }}
        .actions {{
            display: flex;
            align-items: center;
            gap: 0.8rem;
        }}
        .copy-btn-inline {{
            cursor: pointer;
            font-size: 0.9rem;
            opacity: 0.4;
            transition: opacity 0.2s;
            user-select: none;
            padding: 4px;
        }}
        .copy-btn-inline:hover {{
            opacity: 1;
        }}
        .btn-subscribe {{
            background-color: #31958b;
            color: white;
            padding: 0.5rem 1rem;
            border-radius: 6px;
            text-decoration: none;
            font-weight: 600;
            font-size: 0.9rem;
            transition: background-color 0.2s;
        }}
        .btn-subscribe:hover {{
            background-color: #3aa69a;
        }}
        .notification-list {{
            display: flex;
            flex-direction: column;
            gap: 1rem;
        }}
        .notification-card {{
            background-color: #1c2128;
            border: 1px solid #444c56;
            border-radius: 6px;
            padding: 1rem;
            padding-right: 2.5rem;
            position: relative;
            transition: border-color 0.1s ease;
        }}
        .notification-card:hover {{
            border-color: #768390;
        }}
        .priority-indicator {{
            position: absolute;
            left: 0;
            top: 0;
            bottom: 0;
            width: 4px;
            border-top-left-radius: 6px;
            border-bottom-left-radius: 6px;
        }}
        .priority-5 {{ background-color: #f85149; }}
        .priority-4 {{ background-color: #f0883e; }}
        .priority-3 {{ background-color: #3fb950; }}
        .priority-2 {{ background-color: #539bf5; }}
        .priority-1 {{ background-color: #768390; }}
        
        .meta {{
            display: flex;
            justify-content: space-between;
            font-size: 0.8rem;
            color: #768390;
            margin-bottom: 0.5rem;
        }}
        .title {{
            font-weight: 600;
            margin-bottom: 0.5rem;
            display: block;
            color: #adbac7;
        }}
        .message {{
            line-height: 1.5;
            white-space: pre-wrap;
            word-break: break-word;
        }}
        .copy-btn {{
            position: absolute;
            right: 0.8rem;
            bottom: 0.8rem;
            cursor: pointer;
            font-size: 1.1rem;
            opacity: 0.3;
            transition: opacity 0.2s, transform 0.1s;
            user-select: none;
        }}
        .copy-btn:hover {{
            opacity: 1;
            transform: scale(1.15);
        }}
        .empty-state {{
            text-align: center;
            padding: 4rem 0;
            color: #768390;
        }}
        .footer {{
            margin-top: 4rem;
            padding: 2rem 0;
            border-top: 1px solid #444c56;
            text-align: center;
            font-size: 0.85rem;
            color: #768390;
            width: 100%;
        }}
        .footer a {{
            color: #539bf5;
            text-decoration: none;
        }}
        .footer a:hover {{
            text-decoration: underline;
        }}
        .message a {{
            color: #539bf5;
            text-decoration: none;
        }}
        .message a:hover {{
            text-decoration: underline;
        }}
        @media (max-width: 600px) {{
            body {{ padding: 1rem; }}
            .topic-path {{ font-size: 1rem; }}
        }}

        .publish-card {{
            background: rgba(28, 33, 40, 0.6);
            backdrop-filter: blur(12px);
            -webkit-backdrop-filter: blur(12px);
            border: 1px solid rgba(68, 76, 86, 0.5);
            border-radius: 8px;
            margin-bottom: 2rem;
            padding: 1.2rem;
            box-shadow: 0 8px 32px 0 rgba(0, 0, 0, 0.3);
            transition: all 0.3s cubic-bezier(0.4, 0, 0.2, 1);
        }}
        .publish-header {{
            display: flex;
            justify-content: space-between;
            align-items: center;
            cursor: pointer;
            user-select: none;
        }}
        .publish-header h3 {{
            margin: 0;
            font-size: 1.1rem;
            color: #539bf5;
            display: flex;
            align-items: center;
            gap: 0.5rem;
        }}
        .publish-toggle-icon {{
            transition: transform 0.3s;
            font-size: 0.8rem;
            color: #768390;
        }}
        .publish-card.collapsed .publish-toggle-icon {{
            transform: rotate(-90deg);
        }}
        .publish-body {{
            margin-top: 1.2rem;
            display: flex;
            flex-direction: column;
            gap: 1rem;
            transition: max-height 0.3s ease-out, opacity 0.3s ease-out;
            max-height: 1000px;
            opacity: 1;
            overflow: hidden;
        }}
        .publish-card.collapsed .publish-body {{
            max-height: 0;
            opacity: 0;
            margin-top: 0;
        }}
        .form-group {{
            display: flex;
            flex-direction: column;
            gap: 0.4rem;
        }}
        .form-row {{
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 1rem;
        }}
        @media (max-width: 600px) {{
            .form-row {{
                grid-template-columns: 1fr;
            }}
        }}
        .form-group label {{
            font-size: 0.85rem;
            color: #768390;
            font-weight: 500;
        }}
        .form-control {{
            background-color: #22272e;
            border: 1px solid #444c56;
            border-radius: 6px;
            color: #adbac7;
            padding: 0.6rem 0.8rem;
            font-size: 0.9rem;
            transition: border-color 0.2s, box-shadow 0.2s;
            font-family: inherit;
            box-sizing: border-box;
            width: 100%;
        }}
        .form-control:focus {{
            outline: none;
            border-color: #539bf5;
            box-shadow: 0 0 0 3px rgba(83, 155, 245, 0.15);
        }}
        textarea.form-control {{
            resize: vertical;
            min-height: 80px;
        }}
        .priority-select-wrapper {{
            display: flex;
            gap: 0.4rem;
            flex-wrap: wrap;
        }}
        .priority-btn {{
            flex: 1;
            min-width: 60px;
            padding: 0.5rem;
            border-radius: 6px;
            border: 1px solid #444c56;
            background-color: #22272e;
            color: #768390;
            font-size: 0.85rem;
            cursor: pointer;
            transition: all 0.2s;
            text-align: center;
            font-weight: 500;
            user-select: none;
        }}
        .priority-btn:hover {{
            border-color: #768390;
            color: #adbac7;
        }}
        .priority-btn.active[data-priority="1"] {{ background-color: rgba(118, 131, 144, 0.15); border-color: #768390; color: #768390; }}
        .priority-btn.active[data-priority="2"] {{ background-color: rgba(83, 155, 245, 0.15); border-color: #539bf5; color: #539bf5; }}
        .priority-btn.active[data-priority="3"] {{ background-color: rgba(63, 185, 80, 0.15); border-color: #3fb950; color: #3fb950; }}
        .priority-btn.active[data-priority="4"] {{ background-color: rgba(240, 136, 62, 0.15); border-color: #f0883e; color: #f0883e; }}
        .priority-btn.active[data-priority="5"] {{ background-color: rgba(248, 81, 73, 0.15); border-color: #f85149; color: #f85149; }}

        .btn-publish-submit {{
            background-color: #31958b;
            color: white;
            border: none;
            padding: 0.7rem 1.2rem;
            border-radius: 6px;
            font-weight: 600;
            font-size: 0.95rem;
            cursor: pointer;
            transition: background-color 0.2s, transform 0.1s;
            align-self: flex-start;
            display: flex;
            align-items: center;
            gap: 0.5rem;
        }}
        .btn-publish-submit:hover {{
            background-color: #3aa69a;
        }}
        .btn-publish-submit:active {{
            transform: scale(0.98);
        }}
        .btn-publish-submit:disabled {{
            background-color: #444c56;
            color: #768390;
            cursor: not-allowed;
        }}
        
        .publish-status {{
            padding: 0.6rem 0.8rem;
            border-radius: 6px;
            font-size: 0.9rem;
            display: none;
        }}
        .publish-status.success {{
            display: block;
            background-color: rgba(63, 185, 80, 0.15);
            border: 1px solid #3fb950;
            color: #3fb950;
        }}
        .publish-status.error {{
            display: block;
            background-color: rgba(248, 81, 73, 0.15);
            border: 1px solid #f85149;
            color: #f85149;
        }}
        
        .input-with-toggle {{
            position: relative;
            display: flex;
            align-items: center;
        }}
        .input-with-toggle input {{
            padding-right: 2.5rem;
        }}
        .password-toggle {{
            position: absolute;
            right: 0.8rem;
            cursor: pointer;
            user-select: none;
            color: #768390;
            font-size: 0.9rem;
        }}
        .password-toggle:hover {{
            color: #adbac7;
        }}
        
        @keyframes slideIn {{
            from {{
                opacity: 0;
                transform: translateY(-10px);
            }}
            to {{
                opacity: 1;
                transform: translateY(0);
            }}
        }}
        .notification-card.new-card {{
            animation: slideIn 0.3s cubic-bezier(0.4, 0, 0.2, 1) forwards;
        }}
    </style>
    <script>
        let currentPriority = 3;

        document.addEventListener('DOMContentLoaded', () => {{
            // Restore form collapsed/expanded state
            const isCollapsed = localStorage.getItem('publish_collapsed') !== 'false';
            const card = document.getElementById('publishCard');
            if (isCollapsed) {{
                card.classList.add('collapsed');
            }} else {{
                card.classList.remove('collapsed');
                document.getElementById('publishToggleIcon').innerText = '▲';
            }}
            
            // Restore priority
            const savedPriority = localStorage.getItem('publish_priority');
            if (savedPriority) {{
                setPriority(parseInt(savedPriority));
            }}
            
            // Restore auth token if exists
            const tokenInput = document.getElementById('pub-token');
            if (tokenInput) {{
                const savedToken = localStorage.getItem('publish_token');
                if (savedToken) {{
                    tokenInput.value = savedToken;
                }}
            }}
            
            // Start listening for real-time updates
            startLiveUpdates();
        }});

        function togglePublishForm() {{
            const card = document.getElementById('publishCard');
            const icon = document.getElementById('publishToggleIcon');
            const isCollapsed = card.classList.toggle('collapsed');
            icon.innerText = isCollapsed ? '▼' : '▲';
            localStorage.setItem('publish_collapsed', isCollapsed);
        }}

        function setPriority(level) {{
            currentPriority = level;
            localStorage.setItem('publish_priority', level);
            document.querySelectorAll('.priority-btn').forEach(btn => {{
                if (parseInt(btn.getAttribute('data-priority')) === level) {{
                    btn.classList.add('active');
                }} else {{
                    btn.classList.remove('active');
                }}
            }});
        }}

        function togglePasswordVisibility() {{
            const tokenInput = document.getElementById('pub-token');
            const toggleIcon = document.querySelector('.password-toggle');
            if (tokenInput.type === 'password') {{
                tokenInput.type = 'text';
                toggleIcon.innerText = '🔒';
            }} else {{
                tokenInput.type = 'password';
                toggleIcon.innerText = '👁️';
            }}
        }}

        async function submitPublishForm(event) {{
            event.preventDefault();
            
            const message = document.getElementById('pub-message').value;
            const title = document.getElementById('pub-title').value;
            const tags = document.getElementById('pub-tags').value;
            const click = document.getElementById('pub-click').value;
            const tokenInput = document.getElementById('pub-token');
            const token = tokenInput ? tokenInput.value : '';
            
            const statusDiv = document.getElementById('pub-status');
            const submitBtn = document.getElementById('pub-submit-btn');
            
            // Show loading state
            submitBtn.disabled = true;
            submitBtn.querySelector('span').innerText = 'Sending...';
            statusDiv.className = 'publish-status';
            statusDiv.style.display = 'none';
            
            // Save token
            if (token) {{
                localStorage.setItem('publish_token', token);
            }}
            
            const headers = {{
                'Content-Type': 'application/json'
            }};
            
            if (token) {{
                headers['Authorization'] = 'Bearer ' + token;
            }}
            
            const payload = {{
                message: message,
                priority: currentPriority
            }};
            if (title) payload.title = title;
            if (tags) payload.tags = tags.split(',').map(t => t.trim()).filter(t => t.length > 0);
            if (click) payload.click = click;
            
            try {{
                const response = await fetch('/' + {json.dumps(topic)}, {{
                    method: 'POST',
                    headers: headers,
                    body: JSON.stringify(payload)
                }});
                
                if (response.ok) {{
                    statusDiv.innerText = 'Message published successfully!';
                    statusDiv.className = 'publish-status success';
                    
                    document.getElementById('pub-message').value = '';
                    
                    setTimeout(() => {{
                        window.location.reload();
                    }}, 1000);
                }} else {{
                    const text = await response.text();
                    statusDiv.innerText = 'Failed to publish (' + response.status + '): ' + text;
                    statusDiv.className = 'publish-status error';
                }}
            }} catch (err) {{
                statusDiv.innerText = 'Error: ' + err.message;
                statusDiv.className = 'publish-status error';
            }} finally {{
                submitBtn.disabled = false;
                submitBtn.querySelector('span').innerText = 'Send';
            }}
        }}

        async function startLiveUpdates() {{
            const seenIds = new Set();
            document.querySelectorAll('.notification-card').forEach(card => {{
                seenIds.add(card.id.replace('notif-', ''));
            }});

            const topic = {json.dumps(topic)};
            const newestCard = document.querySelector('.notification-card');  // newest first
            let sinceParam = newestCard ? newestCard.id.replace('notif-', '') : 'all';
            
            async function connect() {{
                try {{
                    const response = await fetch(`/${{topic}}/json?since=${{sinceParam}}`);
                    if (!response.ok) throw new Error('Status ' + response.status);
                    
                    const reader = response.body.getReader();
                    const decoder = new TextDecoder();
                    let buffer = '';
                    
                    while (true) {{
                        const {{ value, done }} = await reader.read();
                        if (done) break;
                        
                        buffer += decoder.decode(value, {{ stream: true }});
                        const lines = buffer.split('\\n');
                        
                        buffer = lines.pop();
                        
                        for (const line of lines) {{
                            if (line.trim()) {{
                                try {{
                                    const data = JSON.parse(line);
                                    if (data.event === 'message') {{
                                        handleLiveMessage(data);
                                    }}
                                }} catch (e) {{
                                    console.error('Error parsing line:', e);
                                }}
                            }}
                        }}
                    }}
                    setTimeout(connect, 5000);  // closed by the server
                }} catch (err) {{
                    console.warn('Live update connection lost, reconnecting in 5s...', err);
                    setTimeout(connect, 5000);
                }}
            }}
            
            function escapeHtml(value) {{
                return String(value ?? '').replace(/[&<>"']/g, ch => ({{
                    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'
                }})[ch]);
            }}

            function handleLiveMessage(msg) {{
                if (seenIds.has(msg.id)) return;
                seenIds.add(msg.id);
                sinceParam = msg.id;
                
                const emptyState = document.querySelector('.empty-state');
                if (emptyState) {{
                    emptyState.remove();
                }}
                
                const card = document.createElement('div');
                card.className = 'notification-card new-card';
                card.id = 'notif-' + msg.id;
                
                const priority = escapeHtml(msg.priority || 3);
                
                const date = new Date(msg.time * 1000);
                const dtStr = date.getFullYear() + '-' + 
                    String(date.getMonth() + 1).padStart(2, '0') + '-' + 
                    String(date.getDate()).padStart(2, '0') + ' ' + 
                    String(date.getHours()).padStart(2, '0') + ':' + 
                    String(date.getMinutes()).padStart(2, '0') + ':' + 
                    String(date.getSeconds()).padStart(2, '0');
                    
                const priorityEmoji = getPriorityEmoji(priority);
                
                const linkify = (text) => {{
                    if (!text) return '';
                    const urlRegex = /(\\b(https?|ftp|file):\\/\\/[-A-Z0-9+&@#\\/%?=~_|!:,.;]*[-A-Z0-9+&@#\\/%=~_|])/ig;
                    return escapeHtml(text).replace(urlRegex, function(url) {{
                        return '<a href="' + url + '" target="_blank" rel="noopener noreferrer">' + url + '</a>';
                    }});
                }};
                
                card.innerHTML = `
                    <div class="priority-indicator priority-${{priority}}"></div>
                    <div class="meta">
                        <span>${{priorityEmoji}} Priority ${{priority}}</span>
                        <span title="Server Timezone: {server_tz}">${{dtStr}}</span>
                    </div>
                    ${{msg.title ? `<span class="title">${{linkify(msg.title)}}</span>` : ''}}
                    <div class="message">${{linkify(msg.message)}}</div>
                    <span class="copy-btn" data-id="${{escapeHtml(msg.id)}}" title="Copy to clipboard">📋</span>
                `;
                
                card.querySelector('.copy-btn').addEventListener('click', () => copyNotif(msg.id));
                const list = document.querySelector('.notification-list');
                list.insertBefore(card, list.firstChild);
            }}
            
            function getPriorityEmoji(priority) {{
                switch(parseInt(priority)) {{
                    case 5: return '🔴';
                    case 4: return '🟠';
                    case 2: return '🔵';
                    case 1: return '⚪️';
                    default: return '🟢';
                }}
            }}
            
            connect();
        }}

        function copyText(text, btnElem) {{
            navigator.clipboard.writeText(text).then(() => {{
                const oldIcon = btnElem.innerText;
                btnElem.innerText = '✅';
                setTimeout(() => {{ btnElem.innerText = oldIcon; }}, 1500);
            }}).catch(err => {{
                console.error('Could not copy text: ', err);
            }});
        }}
        
        function copyNotif(id) {{
            const card = document.getElementById('notif-' + id);
            const titleElem = card.querySelector('.title');
            const msgElem = card.querySelector('.message');
            
            const title = titleElem ? titleElem.innerText : '';
            const message = msgElem ? msgElem.innerText : '';
            const fullText = title ? (title + '\\n' + message) : message;
            
            copyText(fullText, card.querySelector('.copy-btn'));
        }}
    </script>
</head>
<body>
    <div class="container">
        <div class="header">
            <div class="topic-path">
                <a href="{bot_href}" class="home-link">{display_host}</a>/<span class="topic-name">{html_escape(topic)}</span>
                <span class="copy-btn-inline" onclick="copyText({html_escape(json.dumps(topic_url))}, this)" title="Copy URL">📋</span>
            </div>
            <div class="actions">
                <span class="copy-btn-inline" onclick="copyText('/sub {html_escape(topic)}', this)" title="Copy '/sub {html_escape(topic)}' command">📋</span>
                <a href="{subscribe_link}" class="btn-subscribe">Subscribe</a>
            </div>
        </div>

        <div class="publish-card collapsed" id="publishCard">
            <div class="publish-header" onclick="togglePublishForm()">
                <h3>✏️ Send Notification</h3>
                <span class="publish-toggle-icon" id="publishToggleIcon">▼</span>
            </div>
            <div class="publish-body">
                <form id="publishForm" onsubmit="submitPublishForm(event)">
                    <div class="form-group" style="margin-bottom: 1rem;">
                        <label for="pub-message">Message *</label>
                        <textarea class="form-control" id="pub-message" placeholder="Type your message here..." required></textarea>
                    </div>
                    
                    <div class="form-row" style="margin-bottom: 1rem;">
                        <div class="form-group">
                            <label for="pub-title">Title</label>
                            <input type="text" class="form-control" id="pub-title" placeholder="Optional title">
                        </div>
                        <div class="form-group">
                            <label>Priority</label>
                            <div class="priority-select-wrapper">
                                <button type="button" class="priority-btn" data-priority="1" onclick="setPriority(1)">Min</button>
                                <button type="button" class="priority-btn" data-priority="2" onclick="setPriority(2)">Low</button>
                                <button type="button" class="priority-btn active" data-priority="3" onclick="setPriority(3)">Default</button>
                                <button type="button" class="priority-btn" data-priority="4" onclick="setPriority(4)">High</button>
                                <button type="button" class="priority-btn" data-priority="5" onclick="setPriority(5)">Max</button>
                            </div>
                        </div>
                    </div>
                    
                    <div class="form-row" style="margin-bottom: 1rem;">
                        <div class="form-group">
                            <label for="pub-tags">Tags</label>
                            <input type="text" class="form-control" id="pub-tags" placeholder="e.g. warning, tag1, tag2">
                        </div>
                        <div class="form-group">
                            <label for="pub-click">Click URL</label>
                            <input type="url" class="form-control" id="pub-click" placeholder="https://example.com">
                        </div>
                    </div>
                    
                    {auth_field_html}
                    
                    <div id="pub-status" class="publish-status" style="margin-bottom: 1rem;"></div>
                    
                    <button type="submit" class="btn-publish-submit" id="pub-submit-btn">
                        <span>Send</span>
                    </button>
                </form>
            </div>
        </div>
        
        <div class="notification-list">
"""
    if not notifications:
        html += '<div class="empty-state">No notifications found for this topic in the last 24 hours.</div>'
    else:
        for n in notifications:
            dt = datetime.datetime.fromtimestamp(n['created_at']).strftime('%Y-%m-%d %H:%M:%S')
            priority = n['priority'] or 3
            priority_emoji = get_priority_emoji(str(priority))
            notif_id = database.message_id(n['id'], n['created_at'])
            
            html += f"""
            <div class="notification-card" id="notif-{notif_id}">
                <div class="priority-indicator priority-{priority}"></div>
                <div class="meta">
                    <span>{priority_emoji} Priority {priority}</span>
                    <span title="Server Timezone: {server_tz}">{dt}</span>
                </div>
                {f'<span class="title">{linkify(n["title"])}</span>' if n['title'] else ''}
                <div class="message">{linkify(n['message'])}</div>
                <span class="copy-btn" onclick="copyNotif('{notif_id}')" title="Copy to clipboard">📋</span>
            </div>
"""
            

    html += f"""
        </div>
    </div>
    <div class="footer">
        <a href="{bot_href}">This server</a> is running the <a href="https://github.com/mrgluek/deltachat_ntfy">Delta Chat Ntfy Bot</a>.
    </div>
</body>
</html>"""
    return web.Response(text=html, content_type="text/html")

async def handle_robots(request):
    return web.Response(text="User-agent: *\nDisallow: /\n", content_type="text/plain")

async def handle_static(request):
    filename = request.path.lstrip('/')
    # List of allowed static files for security
    allowed_files = [
        'favicon-96x96.png', 'favicon.svg', 'favicon.ico', 
        'apple-touch-icon.png', 'site.webmanifest', 'icon.png',
        'web-app-manifest-192x192.png', 'web-app-manifest-512x512.png'
    ]
    if filename in allowed_files and os.path.exists(filename):
        headers = {
            'Cache-Control': 'public, max-age=31536000, immutable'
        }
        return web.FileResponse(filename, headers=headers)
    return web.Response(status=404)

async def handle_topic_auth(request):
    """What the ntfy app asks when a topic is added by hand and the server has a user set."""
    if not check_rate_limit(request, bucket="web_view", max_requests=120, window_seconds=60):
        return web.Response(status=429, headers={"Retry-After": "60"})
    topic = request.match_info.get('topic')
    if not valid_topic(topic):
        return web.Response(status=404)
    if UP_TOKEN and is_up_topic(topic) and not _has_up_token(request):
        return web.Response(status=401)
    return web.json_response({"success": True})


def _history_chunks(topics, since):
    """(highest row id, JSON lines in pieces of about 32 KB) of the stored messages that `since` asks
    for, oldest first. Runs in a worker thread. Above HISTORY_MAX_BYTES the oldest are left out, with the
    same shares for notifications and UnifiedPush messages as in get_messages_since_multi."""
    rows = database.get_messages_since_multi(topics, since)
    depth, lines = collections.Counter(), []
    for row in reversed(rows):
        line = json.dumps(message_payload(row["id"], row["created_at"], row["topic"], row["message"], row["title"],
                                          row["priority"], encoding=row["encoding"])).encode("utf-8") + b"\n"
        depth[row["up"]] += len(line)
        lines.append((depth[row["up"]], row["id"], line))
    if sum(depth.values()) > HISTORY_MAX_BYTES:
        size, fitting = 0, []
        for item in sorted(lines):
            size += len(item[2])
            if size > HISTORY_MAX_BYTES:
                break
            fitting.append(item)
        lines = sorted(fitting, key=lambda item: item[1], reverse=True)
    chunks, chunk = collections.deque(), bytearray()
    for _, _, line in reversed(lines):
        chunk += line
        if len(chunk) >= 32768:
            chunks.append(bytes(chunk))
            chunk = bytearray()
    if chunk:
        chunks.append(bytes(chunk))
    return (rows[-1]["id"] if rows else 0), chunks


class JsonLines:
    """A subscription as one JSON object a line (GET /<topics>/json)."""

    def __init__(self, request):
        self.request = request
        self.response = web.StreamResponse(headers={
            'Content-Type': 'application/x-ndjson; charset=utf-8', 'Cache-Control': 'no-cache',
            'Connection': 'keep-alive', 'Access-Control-Allow-Origin': '*',
            'X-Accel-Buffering': 'no'})  # nginx: pass each line on at once

    @property
    def gone(self):
        return self.request.transport is None

    async def start(self):
        await self.response.prepare(self.request)

    async def send(self, lines):
        # asyncio.timeout, not wait_for: that one loses a cancellation on Python 3.11 when the write has just finished
        async with asyncio.timeout(STREAM_WRITE_TIMEOUT):
            await self.response.write(lines)

    async def keepalive(self, topics):
        await self.send(_json_line({"event": "keepalive", "time": int(time.time()), "topic": topics}))

    async def too_slow(self):
        await self.send(_json_line({"event": "close", "message": "too slow"}))
        await self.finish(STREAM_WRITE_TIMEOUT)

    def _write_through(self):
        """From here on a write waits until the system has taken all of it, not all but the last 64 KB."""
        if self.request.transport is not None:
            self.request.transport.set_write_buffer_limits(0)

    async def finish(self, seconds=HISTORY_SEND_TIMEOUT):
        """Ends the response once the client has taken it, or fails after `seconds`: the end is not left to
        aiohttp, which would wait without a limit."""
        self._write_through()
        async with asyncio.timeout(seconds):
            await self.response.write_eof()
            await self.request.writer.drain()  # write_eof does not wait for an HTTP/1.0 client
        if self.request.transport is not None:
            self.request.transport.set_write_buffer_limits()  # the connection can serve another request

    def abort(self):
        """Drops the connection and what is still to be written. Without it both would stay for as long as
        the client does not read."""
        if self.request.transport is not None:
            self.request.transport.abort()

    def stop(self):
        pass


class WebSocketFrames(JsonLines):
    """The same as one WebSocket text message per JSON object (GET /<topics>/ws), with pings for keepalives.

    The ntfy app reconnects after a broken connection, but not after a close message (only once its own ping
    fails, minutes later). So a stream never ends with one, unless the client breaks the protocol."""

    def __init__(self, request):
        self.request = request
        # No compression: it takes some 300 KB of memory per connection. Pings are answered in _read.
        self.response = web.WebSocketResponse(autoping=False, compress=False, max_msg_size=WS_INCOMING_MAX_BYTES,
                                              timeout=STREAM_WRITE_TIMEOUT)
        self.reader = None
        self.heard = True
        self.incoming = 0
        self.ending = False

    @property
    def gone(self):
        return self.request.transport is None or self.reader.done()

    async def start(self):
        await self.response.prepare(self.request)
        self.reader = asyncio.ensure_future(self._read())
        await asyncio.sleep(0)  # it is reading from now on

    async def _read(self):
        """Until the client is gone: notes that it is alive, answers pings, ignores everything else. If the
        client ends the connection, or breaks the rules, it is dropped: the rest may stay unread."""
        try:
            while self.incoming <= WS_INCOMING_MAX_FRAMES:
                message = await self.response.receive()
                if message.type in (web.WSMsgType.CLOSING, web.WSMsgType.CLOSED):
                    return  # ended by finish(), or lost
                if message.type in (web.WSMsgType.CLOSE, web.WSMsgType.ERROR):
                    break
                self.heard = True
                self.incoming += 1
                if message.type == web.WSMsgType.PING and not self.ending:  # nothing follows a close message
                    async with asyncio.timeout(STREAM_WRITE_TIMEOUT):
                        await self.response.pong(message.data)
        except (ConnectionError, asyncio.TimeoutError):
            if self.ending:  # finish() waits longer for the client than a pong does
                return
        self.abort()

    async def send(self, lines):
        async with asyncio.timeout(STREAM_WRITE_TIMEOUT):
            for line in lines.splitlines():  # JSON text has no line breaks of its own
                await self.response.send_frame(line, web.WSMsgType.TEXT)

    async def keepalive(self, topics):
        if not self.heard:  # not even a pong since the last ping
            raise ConnectionResetError
        self.heard = False
        self.incoming = 0
        async with asyncio.timeout(STREAM_WRITE_TIMEOUT):
            await self.response.ping()

    async def too_slow(self):
        self.abort()

    async def finish(self, seconds=HISTORY_SEND_TIMEOUT):  # a poll: here the client expects the end
        self.ending = True
        self._write_through()
        async with asyncio.timeout(seconds):
            await self.response.close()
        self.abort()  # delivered: what is left is the client's side of the closing

    def stop(self):
        if self.reader is not None:
            self.reader.cancel()


def _json_line(payload):
    return json.dumps(payload).encode('utf-8') + b'\n'


async def handle_ntfy_json(request):
    return await serve_subscription(request, JsonLines(request))


async def handle_ntfy_ws(request):
    channel = WebSocketFrames(request)
    if not channel.response.can_prepare(request):
        return web.Response(status=400, text="This address is for WebSocket connections")
    return await serve_subscription(request, channel)


async def serve_subscription(request, channel):
    """GET /<topic>[,<topic>...]/json or /ws. A stream first joins the listeners and then reads the
    history, so nothing published in between is lost; what is in both is sent once. Refusals come before
    the response starts: the ntfy app reconnects at once after a clean close."""
    global _stream_total
    if not check_rate_limit(request, bucket="json_stream", max_requests=60):
        return web.Response(status=429, headers={"Retry-After": "60"})
    requested = request.match_info.get('topic')
    topics = list(dict.fromkeys(requested.split(','))) if isinstance(requested, str) else []
    if len(topics) > SUBSCRIBE_TOPICS_MAX:
        return web.Response(status=400, text=f"At most {SUBSCRIBE_TOPICS_MAX} topics in one request")
    if not topics or not all(valid_topic(topic) for topic in topics):
        return web.Response(status=404)
    poll = request.query.get('poll') == '1'
    since = database.parse_since(request.query.get('since'), default="all" if poll else "none")
    up_topics = [topic for topic in topics if is_up_topic(topic)]
    if up_topics and UP_TOKEN and not _has_up_token(request):
        return web.Response(status=401, text="Subscribing to UnifiedPush topics needs this server's token")
    ip = _ip_bucket(get_client_ip(request))
    loop = asyncio.get_running_loop()
    stream = None
    unsent = 0
    if not poll:
        with _stream_lock:
            if _stream_total >= MAX_STREAMS_TOTAL or _stream_counts.get(ip, 0) >= MAX_STREAMS_PER_IP:
                return web.Response(status=429, headers={"Retry-After": "30"})
            _stream_total += 1
            _stream_counts[ip] = _stream_counts.get(ip, 0) + 1
    try:
        if not poll:
            stream = Stream(ip)
            for topic in topics:
                listeners.setdefault(topic, []).append(stream)
        # Pushes are accepted from here on, so the stream has to be listening already
        if up_topics:
            changed, unregistered = _admit_up_topics(up_topics, _up_owner(ip))
            if unregistered:
                # Never a refusal: the same connection carries ordinary topics and registered ones, and the
                # others get their pushes too while the phone is connected. The app asks again every hour.
                up_counts.add("unregistered", unregistered)
                log_throttled(logging.WARNING, "up-registry", "UnifiedPush topics left unregistered: limit reached")
            if changed:
                await loop.run_in_executor(None, _save_up_topics, changed)
        sent_rowid, history = 0, collections.deque()
        if since[0] != "none":
            sent_rowid, history = await loop.run_in_executor(None, _history_chunks, topics, since)
            size = sum(map(len, history))
            mine = _history_unsent[ip] + size
            if size and (mine > HISTORY_UNSENT_PER_IP or size > HISTORY_SMALL_BYTES
                         and not _fair_share(mine, _history_unsent[None], HISTORY_UNSENT_TOTAL)):
                return web.Response(status=503, text="Too much history is being sent", headers={"Retry-After": "30"})
            unsent = size
            _count_unsent(ip, size)

        await channel.start()
        await channel.send(_json_line({"id": f"ntfy-{int(time.time()*1000)}", "time": int(time.time()),
                                       "event": "open", "topic": requested}))
        async with asyncio.timeout(HISTORY_SEND_TIMEOUT):
            while history:
                chunk = history.popleft()
                await channel.send(chunk)
                unsent -= len(chunk)
                _count_unsent(ip, -len(chunk))
        if poll:
            await channel.finish()
            return channel.response
        keepalive_at = loop.time() + STREAM_KEEPALIVE_SECONDS
        while True:
            if stream.dropped:
                await channel.too_slow()
                break
            wait = keepalive_at - loop.time()
            if wait <= 0:
                await channel.keepalive(requested)
                keepalive_at = loop.time() + STREAM_KEEPALIVE_SECONDS
                continue
            try:
                async with asyncio.timeout(min(STREAM_CHECK_SECONDS, wait)):
                    item = await stream.q.get()
            except asyncio.TimeoutError:
                if channel.gone:
                    break
                continue
            if stream.dropped:
                continue
            rowid, line = item
            stream.queued_bytes -= len(line)
            if rowid is None or rowid > sent_rowid:  # else already sent from the history
                await channel.send(line)
    except (asyncio.CancelledError, ConnectionError, asyncio.TimeoutError):
        if stream:
            stream.dropped = True
        channel.abort()
    finally:
        channel.stop()
        _count_unsent(ip, -unsent)
        if stream:
            for topic in topics:
                listeners[topic].remove(stream)
                if not listeners[topic]:
                    listeners.pop(topic, None)
            _touch_up_topics(up_topics)
        if not poll:
            with _stream_lock:
                _stream_total -= 1
                _stream_counts[ip] -= 1
                if not _stream_counts[ip]:
                    del _stream_counts[ip]
    return channel.response


def _count_unsent(ip, size):
    for key in (ip, None) if size else ():
        _history_unsent[key] += size
        if not _history_unsent[key]:
            del _history_unsent[key]

def _publish_stats_sync():
    topic = "stats"
    title = "Daily Server Stats"
    priority_raw = "3"

    last_24h = database.get_notifications_last_24h()
    message = f"📊 Ntfy Bot Statistics\n\nNotifications received in the last 24h: {last_24h}"
    # Stored, streamed and sent to the subscribers by the same path as an HTTP post (routes cached, one
    # account lookup per batch at most), as low-priority jobs
    publish_notification(topic, title, message, 3, priority_raw, "bar_chart", "", "",
                         database.get_subscribers(topic), PRIO_LOW, "daily-stats", None)


async def publish_stats():
    await asyncio.get_running_loop().run_in_executor(None, _publish_stats_sync)

async def _stats_publisher_loop():
    while True:
        now = datetime.datetime.now()
        next_midnight = (now + datetime.timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        sleep_seconds = (next_midnight - now).total_seconds()
        
        logger.info(f"Stats publisher sleeping for {sleep_seconds} seconds until midnight.")
        await asyncio.sleep(sleep_seconds)
        
        try:
            await publish_stats()
        except Exception as e:
            logger.error(f"Failed to publish stats: {e}")

def build_app():
    # Bodies are read in bounded chunks by read_body(); this only bounds aiohttp's own readers
    app = web.Application(client_max_size=max(MAX_UPLOAD_BYTES, MAX_BODY_BYTES))
    app.router.add_get('/', handle_index)
    app.router.add_get('/robots.txt', handle_robots)
    # Add routes for all static files
    for static_file in [
        'favicon-96x96.png', 'favicon.svg', 'favicon.ico',
        'apple-touch-icon.png', 'site.webmanifest', 'icon.png',
        'web-app-manifest-192x192.png', 'web-app-manifest-512x512.png'
    ]:
        app.router.add_get(f'/{static_file}', handle_static)

    if AUTOPUSH_ENABLED or ap_parked:
        handler = handle_webpush_post if AUTOPUSH_ENABLED else handle_webpush_off
        app.router.add_post('/wpush/v1/{token}', handler)
        app.router.add_post('/wpush/v2/{token}', handler)
    app.router.add_post('/', handle_ntfy_post)
    app.router.add_post('/{topic}', handle_ntfy_post)
    app.router.add_put('/', handle_ntfy_post)
    app.router.add_put('/{topic}', handle_ntfy_post)
    app.router.add_get('/_matrix/push/v1/notify', handle_matrix_gateway)
    app.router.add_post('/_matrix/push/v1/notify', handle_matrix_gateway)
    app.router.add_get('/{topic}/json', handle_ntfy_json)
    app.router.add_get('/{topic}/ws', handle_ntfy_ws)
    app.router.add_get('/{topic}/auth', handle_topic_auth)
    app.router.add_get('/{topic}', handle_topic_view)
    return app


def make_runner(app):
    # No access log: its request line carries the query string (`?auth=` token) and the topic, which for
    # a channel is its publish password. Errors still go to the application log.
    return web.AppRunner(app, access_log=None)


async def _run_web_server():
    global web_server_loop
    web_server_loop = asyncio.get_running_loop()
    load_up_topics()
    load_autopush()
    runner = make_runner(build_app())
    await runner.setup()

    port = int(os.getenv("PORT", "8080"))
    site = web.TCPSite(runner, '0.0.0.0', port)

    logger.info(f"Starting web server on 0.0.0.0:{port}...")
    await site.start()
    logger.info("Web server is UP and running.")

    # Start stats publisher
    asyncio.create_task(_stats_publisher_loop())

    # Keep server running
    while True:
        await asyncio.sleep(3600)

def start_web_server_thread():
    """Start the web server in a separate thread with its own event loop."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(_run_web_server())

@dc_cli.on(events.NewMessage(command="/debug"))
def debug_command(bot, accid, event):
    """Print debug info about subscriptions (administrator only: it shows who follows a topic)."""
    chat_id = event.msg.chat_id
    if not _is_dc_admin(bot, accid, event.msg.from_id):
        _dc_send_msg_with_stats(bot, accid, chat_id, MsgData(text="❌ This command is only for the administrator."))
        return
    args = event.payload
    
    topic = args.strip() if args.strip() else "test"
    subs = database.get_subscribers(topic)
    all_topics = database.get_subscriptions(chat_id, accid)
    
    debug_msg = f"**Debug Info**\n"
    debug_msg += f"dc_bot_instance: {'Set' if dc_bot_instance else 'None'}\n"
    debug_msg += f"dc_accid: {dc_accid}\n"
    debug_msg += f"Your chat ID: {chat_id}\n"
    debug_msg += f"Your subscribed topics: {all_topics}\n"
    debug_msg += f"Subscribers for '{topic}' (account, chat): {subs}\n"
    
    try:
        chat_info = bot.rpc.get_basic_chat_info(accid, chat_id)
        if isinstance(chat_info, dict):
            chat_type = chat_info.get("type", 1)
        else:
            chat_type = getattr(chat_info, "type", 1)
        debug_msg += f"Your chat type: {chat_type} (is_private: {chat_type == 1})\n"
    except Exception as e:
        debug_msg += f"Failed to get your chat type: {e}\n"
        
    _dc_send_msg_with_stats(bot, accid, chat_id, MsgData(text=debug_msg))


def ensure_configured_account(bot, args) -> None:
    """On `serve` without a configured account, let the core create one on a relay it picks.

    init_transports (core 2.62+) with no QR code probes the core's built-in chatmail relay list,
    configures the fastest one and later adds further relays in the background, so a new bot needs
    no `init` step. An explicit `bot.py init <addr|DCACCOUNT:...>` still works and takes precedence."""
    if getattr(getattr(args, "cmd", None), "__name__", "") != "_serve_cmd":
        return
    accids = [args.account] if getattr(args, "account", None) else bot.rpc.get_all_account_ids()
    if any(bot.rpc.is_configured(a) for a in accids):
        return
    accid = accids[0] if accids else bot.rpc.add_account()
    bot.logger.info("No configured account: creating one on a chatmail relay chosen by the core...")
    try:
        bot.rpc.set_config(accid, "bot", "1")
        bot.rpc.init_transports(accid, None)
        addr = dc_fingerprint.get_self_addr(bot.rpc, accid)
        bot.logger.info(f"Account created: {addr}")
    except Exception as e:
        # serve then exits with "no configured accounts" and the container restart retries
        bot.logger.error(f"Automatic account creation failed: {e}")


@dc_cli.on_init
def on_init(bot, args):
    """Called when the Delta Chat bot starts."""
    global dc_bot_instance, dc_accid
    bot.logger.info(f"Initializing Delta Chat ntfy bot v{VERSION}...")
    ensure_configured_account(bot, args)
    
    dc_bot_instance = bot
    
    for accid in bot.rpc.get_all_account_ids():
        dc_accid = accid
        bot_name = os.environ.get("DISPLAY_NAME")
        if not bot_name and os.path.exists("/data/options.json"):
            try:
                with open("/data/options.json", "r", encoding="utf-8") as f:
                    opts = json.load(f)
                    bot_name = opts.get("display_name", "").strip()
            except Exception:
                pass
        if not bot_name:
            bot_name = "Ntfy Bot"
        bot.rpc.set_config(accid, "displayname", bot_name)

        status_text = os.environ.get("STATUS_TEXT")
        if not status_text and os.path.exists("/data/options.json"):
            try:
                with open("/data/options.json", "r", encoding="utf-8") as f:
                    opts = json.load(f)
                    status_text = opts.get("status_text", "").strip()
            except Exception:
                pass
        if not status_text:
            status_text = "A Delta Chat bot that emulates a ntfy.sh backend to broadcast notifications from HTTP POST requests to Delta Chat users and groups: https://github.com/mrgluek/deltachat_ntfy"
        bot.rpc.set_config(accid, "selfstatus", status_text)
        # Auto-delete messages after 24 hours to save disk space
        bot.rpc.set_config(accid, "delete_device_after", "86400")
        try:
            bot.rpc.set_config(accid, "download_limit", str(DOWNLOAD_LIMIT))
            bot.logger.info("Configured auto-download limit (64 KB) in on_init.")
        except Exception as e:
            bot.logger.warning(f"Could not configure storage optimization in on_init: {e}")
        # Set bot avatar if icon file exists
        try:
            base_dir = os.path.dirname(os.path.abspath(__file__))
            for icon_name in ["icon.png", os.path.join("data", "icon.png")]:
                icon_path = os.path.join(base_dir, icon_name)
                if os.path.exists(icon_path):
                    bot.rpc.set_config(accid, "selfavatar", icon_path)
                    bot.logger.info(f"Avatar set from {icon_path}")
                    break
            else:
                bot.logger.warning(f"icon.png not found in {base_dir}")
        except Exception as e:
            bot.logger.warning(f"Could not set avatar: {e}")
    
    try:
        adopt_legacy_subscriptions(bot)
    except Exception as e:
        # they keep working as before: delivered through the first account that knows the chat
        bot.logger.error(f"Could not store the account of older subscriptions: {e}")

    # Start web server in a separate thread so it works independently
    web_thread = threading.Thread(target=start_web_server_thread, daemon=True)
    web_thread.start()

GROUP_BOT_SCAN_MAX = 50       # members looked at per group
GROUP_BOT_TTL = 600           # seconds an answer for a group is reused
_group_bot_cache = collections.OrderedDict()
_group_bot_lock = threading.Lock()


def _group_has_other_bot(bot, accid, chat_id) -> bool:
    """True if another bot is in the group (then /stats stays silent so bots do not all answer).
    Costs one get_chat_contacts plus at most GROUP_BOT_SCAN_MAX get_contact calls per group per
    GROUP_BOT_TTL, not per message: a member of a large group cannot turn each /stats into hundreds
    of RPC calls."""
    key = (accid, chat_id)
    now = time.monotonic()
    with _group_bot_lock:
        cached = _group_bot_cache.get(key)
        if cached and cached[0] > now:
            return cached[1]
    result = False
    try:
        bot_count = 0
        for contact_id in list(bot.rpc.get_chat_contacts(accid, chat_id))[:GROUP_BOT_SCAN_MAX]:
            if contact_id == 1:
                bot_count += 1
                continue
            if getattr(bot.rpc.get_contact(accid, contact_id), "is_bot", False):
                bot_count += 1
                if bot_count > 1:
                    break
        result = bot_count > 1
    except Exception:
        pass
    with _group_bot_lock:
        _group_bot_cache[key] = (now + GROUP_BOT_TTL, result)
        while len(_group_bot_cache) > 1000:
            _group_bot_cache.popitem(last=False)
    return result


def setup_custom_command_parser(bot, allowed_prefixes):
    original_parse_command = bot._parse_command

    def custom_parse_command(accid: int, event) -> None:
        text = event.msg.text
        if not text:
            original_parse_command(accid, event)
            return

        if text.lstrip().startswith("/") and not _hit(f"cmd:{accid}:{event.msg.from_id}", COMMAND_RATE_MAX):
            # Over the per-user limit: no handler runs and nothing is sent back (a reply would cost
            # a send of the shared budget, and answering is what the flood is after)
            log_throttled(logging.INFO, f"cmd-limit:{accid}:{event.msg.from_id}",
                          "Command limit reached for contact %s", event.msg.from_id)
            event.command = ""
            event.payload = ""
            return

        parts = text.split(maxsplit=1)
        cmd = parts[0]
        
        if "@" in cmd:
            cmd_name, suffix = cmd.split("@", 1)
            suffix_lower = suffix.lower()
            
            if suffix_lower:
                try:
                    self_address = bot.rpc.get_contact(accid, 1).address.lower()
                except Exception:
                    self_address = ""
                
                matched = False
                for p in allowed_prefixes:
                    if suffix_lower.startswith(p.lower()) or p.lower().startswith(suffix_lower):
                        matched = True
                        break
                if not matched and self_address and suffix_lower == self_address:
                    matched = True
                
                if matched:
                    new_text = cmd_name
                    if len(parts) > 1:
                        new_text += " " + parts[1]
                    
                    original_text = event.msg.text
                    event.msg["text"] = new_text
                    try:
                        original_parse_command(accid, event)
                    finally:
                        event.msg["text"] = original_text
                else:
                    event.command = ""
                    event.payload = ""
            else:
                original_parse_command(accid, event)
        else:
            original_parse_command(accid, event)
            
            # /help is not suppressed: plain /help in a group is answered privately (see help_command)
            if event.command == "/stats":
                try:
                    chat = bot.rpc.get_chat(accid, event.msg.chat_id)
                    is_group = getattr(chat, "chat_type", "Single") != "Single"
                except Exception:
                    is_group = False
                
                if is_group and _group_has_other_bot(bot, accid, event.msg.chat_id):
                    event.command = ""
                    event.payload = ""

    bot._parse_command = custom_parse_command


@dc_cli.on_start
def on_start(bot, _args):
    """Called after the bot is fully started. Print QR code for easy setup."""
    global dc_bot_instance, dc_accid
    setup_custom_command_parser(bot, ["ntfy"])
    dc_bot_instance = bot
    dc_outbox.start()  # from now on messages are queued and paced instead of sent inline
    clear_index_cache()  # a page built before this has no invite link
    accounts = bot.rpc.get_all_account_ids()
    if accounts:
        dc_accid = accounts[0]
        try:
            bot.rpc.set_config(dc_accid, "download_limit", str(DOWNLOAD_LIMIT))
            bot.rpc.set_config(dc_accid, "delete_device_after", "86400")
            bot.logger.info("Successfully set auto-download limit to 64 KB and delete_device_after to 24 hours to optimize storage.")
        except Exception as e:
            bot.logger.error(f"Failed to set storage optimization settings in on_start: {e}")
        
        # Show configured admin and transports
        admin_email = database.get_config("admin_dc_email")
        admin_fp = database.get_admin_fingerprint()
        if admin_fp:
            print(f"Bot Administrator: {admin_email or 'key'} ({admin_fp[-8:].upper()})")
        elif admin_email:
            bot.logger.warning(f"Admin address {admin_email} is stored without a key fingerprint, so nobody is "
                               f"admin. Run: python set_admin.py --fingerprint <40 hex> (see README).")
        else:
            bot.logger.warning("No admin is set: the first user to send /initadmin in a private chat becomes admin.")
            
        try:
            transports = bot.rpc.list_transports(dc_accid)
            print("\n" + "=" * 50)
            print("Configured Bot Transports (Relays):")
            for t in transports:
                addr = t.get('addr', '') if isinstance(t, dict) else getattr(t, 'addr', '')
                print(f" - {addr}")
        except Exception:
            pass

        # Periodic cleanup of old database records and flushing transport stats
        def _bg_cleanup_worker():
            while True:
                try:
                    time.sleep(3600)
                    database.cleanup_old_records()
                    _check_blob_dir_size()
                    up_housekeeping()
                    autopush_housekeeping()
                except Exception as e:
                    bot.logger.error(f"Error in background cleanup: {e}")
        threading.Thread(target=_bg_cleanup_worker, daemon=True).start()

        try:
            qrdata = bot.rpc.get_chat_securejoin_qr_code(dc_accid, None)
            print("\nTo add this bot, scan the QR code or copy the link below:\n")

            if qrcode:
                qr = qrcode.QRCode(version=1, box_size=1, border=2)
                qr.add_data(qrdata)
                qr.make(fit=True)
                f = io.StringIO()
                qr.print_ascii(out=f)
                print(f.getvalue())
            else:
                print("(Install 'qrcode' package to see ASCII QR code here)")

            print(qrdata)
            print("\n" + "=" * 50 + "\n")
        except Exception as e:
            bot.logger.error(f"Failed to generate QR code: {e}")

def _dir_size(path) -> int:
    total = 0
    stack = [path]
    while stack:
        try:
            with os.scandir(stack.pop()) as entries:
                for entry in entries:
                    if entry.is_dir(follow_symlinks=False):
                        stack.append(entry.path)
                    elif entry.is_file(follow_symlinks=False):
                        total += entry.stat(follow_symlinks=False).st_size
        except OSError:
            continue
    return total


def _check_blob_dir_size():
    """Hourly: warn when the core's data directory (the blobs of sent attachments live there for 24 h)
    grows past BLOB_DIR_WARN_MB, before the disk fills."""
    if not BLOB_DIR_WARN_MB:
        return
    size = _dir_size(os.path.expanduser("~/.config/ntfybot"))
    if size > BLOB_DIR_WARN_MB * 1024 * 1024:
        logger.warning(f"Core data directory is {size // (1024 * 1024)} MB (warning level {BLOB_DIR_WARN_MB} MB): "
                       f"check attachment traffic and free disk space")


def _get_contact_fingerprint(bot, accid, contact_id, contact=None):
    """The contact's key fingerprint, or None; see dc_fingerprint. `contact` is unused, kept for callers."""
    return dc_fingerprint.get_contact_fingerprint(bot.rpc, accid, contact_id)

def _parse_chat_info_is_private(chat_info) -> bool:
    """Only a known 1:1 chat counts as private here (unknown -> False, as before)."""
    return chat_kind(chat_info) == "single"

def _is_private_chat(bot, accid, chat_id) -> bool:
    # 1. Try get_basic_chat_info
    try:
        chat_info = bot.rpc.get_basic_chat_info(accid, chat_id)
        if chat_info:
            return _parse_chat_info_is_private(chat_info)
    except Exception as e:
        logger.debug(f"get_basic_chat_info failed: {e}")

    # 2. Fallback to get_full_chat_by_id
    try:
        chat_info = bot.rpc.get_full_chat_by_id(accid, chat_id)
        if chat_info:
            return _parse_chat_info_is_private(chat_info)
    except Exception as e:
        logger.debug(f"get_full_chat_by_id failed: {e}")

    # 3. Ultimate fallback: get_chat_contacts length check
    try:
        contacts = bot.rpc.get_chat_contacts(accid, chat_id)
        if isinstance(contacts, list) and len(contacts) == 1:
            return True
    except Exception as e:
        logger.error(f"get_chat_contacts failed: {e}")

    return False

def _is_dc_admin(bot, accid, contact_id):
    """True only if the contact's key fingerprint is the stored admin fingerprint.

    An address is never enough: a message with a forged From can make the core show a contact with the
    admin's address, but not with the admin's key. With only an address stored (an old `set_admin.py
    --email`) nobody is admin until `set_admin.py --fingerprint` is run."""
    try:
        admin_fp = database.get_admin_fingerprint()
        if not admin_fp:
            return False
        c_fp = _get_contact_fingerprint(bot, accid, contact_id)
        bot.logger.debug(f"Admin check (fp): stored={admin_fp}, current={c_fp}")
        # c_fp might be a comma-separated list if multiple keys were found
        if c_fp and admin_fp.strip().upper() in [part.strip() for part in c_fp.upper().split(',')]:
            return True
        bot.logger.warning(f"Admin fingerprint missing or mismatched for {contact_id}")
    except Exception as e:
        bot.logger.error(f"Error during admin verification: {e}")
    return False

def get_help_text(bot, accid, from_id):
    contact = bot.rpc.get_contact(accid, from_id)
    sender_email = contact.address
    admin_email = database.get_config("admin_dc_email")
    admin_fp = database.get_admin_fingerprint()
    example_topic = f"demo-{secrets.token_hex(4)}"  # a topic of one's own: nobody else posts to it

    bot_url = database.get_config("bot_url") or "https://ntfy.gluek.info"

    help_text = (
        f"👋 Hi {sender_email}!\n\n"
        f"I'm the Ntfy Bot hosted at {bot_url}\n\n"
        f"I receive HTTP POST requests and broadcast them to subscribed topics.\n\n"
        f"Try me with `/sub {example_topic}` and then send message with curl:\n"
        f"`curl -d \"Hello from ntfy\" {bot_url}/{example_topic}`\n"
        f"(Anyone who knows a topic name can post to it and read it: pick a name nobody guesses.)\n\n"
        f"**Commands:**\n"
        f"/sub <topic> — Subscribe to a topic\n"
        f"/unsub <topic> — Unsubscribe from a topic\n"
        f"/send <topic> [**title**] <msg> — Post a message to a topic\n"
        f"/list — Show subscribed topics\n"
        f"/last — Show last 5 notifications\n"
        f"/stats — Show bot statistics\n"
        f"/newchannel \"name\" [topic] — Create a channel that receives a topic\n"
        f"/ntfychannels — List your channels\n"
        f"/ntfychanneldel <topic> — Delete your channel\n"
        f"/donate — Support bot development ❤️\n"
        f"/help — Show this help message\n\n"
        f"💡 _You can also reply to any notification to post back to its topic._\n\n"
    )
    
        
    is_actually_admin = _is_dc_admin(bot, accid, from_id)
    if not admin_email and not admin_fp:
        help_text += (
            f"**Initialisation Command:**\n"
            f"/initadmin — Claim bot ownership (if no admin is set)\n\n"
        )
    elif is_actually_admin:
        fp_suffix = f" ({admin_fp[-8:].upper()})" if admin_fp else ""
        help_text += f"👑 **Admin:** `{admin_email or 'key'}`{fp_suffix}\n\n"
        help_text += (
            f"**Admin Commands:**\n"
            f"/accounts — List configured bot accounts\n"
            f"/rmaccount <id> — Delete a bot account\n"
            f"/url <url> — Set the bot's public URL\n"
            f"/transports — Show configured mail relays & stats\n"
            f"/addtransport — Add a backup mail relay\n"
            f"/rmtransport <addr> — Remove a mail relay\n\n"
        )
        
    help_text += f"Run your own bot: https://github.com/mrgluek/deltachat_ntfy"
    return help_text

HELP_PRIVATE_NOTE = "\n\n💬 Sent privately because you asked in a group. Use /help@ntfy there to show it to everyone."

def _get_help_chat_id(bot, accid, msg):
    """Plain /help in a group is answered privately to the sender so several bots
    don't flood the group; /help@<bot> is still answered in the group itself."""
    cmd = msg.text.split(maxsplit=1)[0] if msg.text else ""
    if "@" in cmd or _is_private_chat(bot, accid, msg.chat_id):
        return msg.chat_id
    return bot.rpc.create_chat_by_contact_id(accid, msg.from_id)

@dc_cli.on(events.NewMessage(command="/help"))
def help_command(bot, accid, event):
    msg = event.msg
    help_text = get_help_text(bot, accid, msg.from_id)
    chat_id = _get_help_chat_id(bot, accid, msg)
    if chat_id != msg.chat_id:
        help_text += HELP_PRIVATE_NOTE
    _dc_send_msg_with_stats(bot, accid, chat_id, MsgData(text=help_text))

@dc_cli.on(events.NewMessage(command="/initadmin"))
def initadmin_command(bot, accid, event):
    """Claim bot ownership in private chat (binds email & cryptographic fingerprint)."""
    msg = event.msg
    if not _is_private_chat(bot, accid, msg.chat_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ For security reasons, /initadmin can only be used in a private 1:1 chat with the bot."))
        return

    admin_email = database.get_config("admin_dc_email")
    admin_fp = database.get_admin_fingerprint()

    if admin_email or admin_fp:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Admin is already set. Use `set_admin.py` on the server to change (an admin needs `--fingerprint`)."))
        return

    contact = bot.rpc.get_contact(accid, msg.from_id)
    email = contact.address
    fp = _get_contact_fingerprint(bot, accid, msg.from_id, contact=contact)
    first_fp = fp.split(',')[0].strip() if isinstance(fp, str) else ""
    if not first_fp:
        # An address alone proves nothing (it can be forged), so no admin is set without a key
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=
            "❌ I cannot read your key fingerprint yet. Send me one more message in this private chat, "
            "then run /initadmin again."))
        return
    database.set_config("admin_dc_email", email)
    database.set_admin_fingerprint(first_fp)
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=
        f"✅ You are now the admin!\n\nEmail: `{email}`\nFingerprint: `{first_fp[-8:]}`"))

def reaction_text(topic: str, icon: str = "📋") -> str:
    """Reaction that reads "<icon> topic". The core accepts any string of under 30 bytes without
    ASCII whitespace as a reaction, so the space is a no-break space (U+00A0) and the topic is cut."""
    text = icon + "\u00a0"
    for ch in topic:
        if len((text + ch).encode("utf-8")) >= 30:
            break
        text += ch
    return text.rstrip("\u00a0")

def react_or_reply(bot, accid, msg, icon: str, topic: str, fallback_text: str) -> None:
    """Confirms with a reaction "<icon> topic" on the user's message instead of a reply.
    Falls back to a text reply if the reaction cannot be sent."""
    def reply():
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=fallback_text))

    def reacted(fut):
        if fut.exception() is not None:
            logger.warning(f"Reaction to message {msg.id} failed, replying instead: {fut.exception()}")
            reply()

    try:
        fut = dc_outbox.submit(lambda: bot.rpc.send_reaction(accid, msg.id, [reaction_text(topic, icon)]),
                               priority=PRIO_REPLY, label=f"reaction in chat {msg.chat_id}",
                               source=f"chat:{accid}:{msg.chat_id}")
        fut.add_done_callback(reacted)
    except Exception as e:
        logger.warning(f"Could not queue reaction, replying instead: {e}")
        reply()

def confirm_sent(bot, accid, msg, topic: str, details: str = "") -> None:
    """A post to a topic was published: reaction "📋 topic"."""
    text = f"✅ Sent to `{topic}`" + (f" ({details})" if details else "")
    react_or_reply(bot, accid, msg, "📋", topic, text)

def _quote_field(quote, name):
    if isinstance(quote, dict):
        return quote.get(name) or ''
    return getattr(quote, name, '') or ''

def _quote_of_another_sender(bot, accid, quote) -> bool:
    """True if the quoted message is known and was not sent by the bot (or cannot be read). A quote
    without a message id (the original is no longer stored, messages are deleted after 24 h) is not
    checked. One RPC per quote reply to a notification-like message."""
    message_id = _quote_field(quote, 'message_id')
    if not message_id:
        return False
    try:
        from_id = bot.rpc.get_message(accid, message_id).from_id
    except Exception as e:
        logger.debug(f"Could not read the quoted message: {e}")
        return True
    return from_id != 1  # DC_CONTACT_ID_SELF


def _topic_from_quote(quote, chat_id, accid=None) -> str | None:
    """Topic of the notification that a message quotes, or None.

    Private chats: the notification text starts with `[topic]`.
    Groups: no prefix, the bot sends as "#topic" (override_sender_name), so the
    topic comes from the quoted sender name; only if this chat is subscribed to it.
    """
    m = re.match(r'^`\[(.+?)\]`', _quote_field(quote, 'text'))
    if m and valid_topic(m.group(1)):
        return m.group(1)
    for name in ('override_sender_name', 'author_display_name'):
        sender = _quote_field(quote, name).strip().lstrip('~').strip()
        if sender.startswith('#') and len(sender) > 1:
            topic = sender[1:]
            if topic in database.get_subscriptions(chat_id, accid):
                return topic
    return None

@dc_cli.on(events.NewMessage)
def on_new_message(bot, accid, event):
    msg = event.msg
    if msg.is_info:
        return
        

    text = (msg.text or "").strip()
    if text.startswith('/'):
        # Commands have their own handlers (and their own per-user limit); this one only does greeting
        _greet_new_user(bot, accid, msg)
        return

    # One user cannot make the bot publish, subscribe or reply without bound (replies outrank notifications)
    if not _hit(f"chataction:{accid}:{msg.from_id}", CHAT_ACTION_RATE_MAX):
        return

    # 1. URL detection for subscription (e.g. https://ntfy.gluek.info/topic)
    bot_url = database.get_config("bot_url") or "https://ntfy.gluek.info"
    base_url = bot_url.rstrip('/')

    if text.startswith(base_url + "/"):
        topic = text[len(base_url)+1:].strip()
        # Use the same topic rule as HTTP publishing and /sub
        if valid_topic(topic):
            if is_up_topic(topic):
                _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=UP_CHAT_REFUSAL))
                return
            added = _subscribe_chat(bot, accid, msg, topic)
            if added:
                react_or_reply(bot, accid, msg, "✅", topic, f"✅ Subscribed to '{topic}' via link")
                bot.logger.info(f"Subscribed chat {msg.chat_id} to {topic_tag(topic)} via URL detection")
            elif added is not None:
                _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"ℹ️ Already subscribed to '{topic}'"))
            return

    # 2. Reply-to-notification: if user replies to a bot message with [topic] prefix, post to that topic
    try:
        quote = getattr(msg, 'quote', None)
        if quote and text and not text.startswith('/'):
            reply_topic = _topic_from_quote(quote, msg.chat_id, accid)
            if reply_topic and not _quote_of_another_sender(bot, accid, quote):
                if _publish_from_chat(bot, accid, reply_topic, text, msg.chat_id, from_id=msg.from_id) is not False:
                    confirm_sent(bot, accid, msg, reply_topic)
                return
    except Exception as e:
        bot.logger.error(f"Error in reply-to-notification check: {e}")

    # 3. Detect new users in private chats and send welcome
    _greet_new_user(bot, accid, msg)


def _greet_new_user(bot, accid, msg):
    try:
        greeted_key = f"greeted_{msg.from_id}"
        if database.get_config(greeted_key):
            return  # the common case: one read, no RPC
        chat_info = bot.rpc.get_basic_chat_info(accid, msg.chat_id)
        # chat_kind reads the current chat type as well as the legacy numeric one
        if chat_kind(chat_info) == "single":
            bot.logger.info(f"New user detected, sending welcome to chat {msg.chat_id}")
            help_text = get_help_text(bot, accid, msg.from_id)
            _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=help_text))
            database.set_config(greeted_key, "1")
    except Exception as e:
        bot.logger.error(f"Error in greeting check: {e}")

def _publish_from_chat(bot, accid, topic, message, sender_chat_id, title="", from_id=None):
    """Publish a message to a topic from a Delta Chat command/reply.
    Saves to DB, pushes to Pub/Sub listeners, and broadcasts to all subscribers (same path as HTTP).
    """
    if topic in RESERVED_TOPICS and not (from_id is not None and _is_dc_admin(bot, accid, from_id)):
        _dc_send_msg_with_stats(bot, accid, sender_chat_id,
                                MsgData(text="❌ This topic is reserved: only the administrator can post to it."))
        return False
    if is_up_topic(topic):
        _dc_send_msg_with_stats(bot, accid, sender_chat_id, MsgData(text=UP_CHAT_REFUSAL))
        return False
    if not _hit(f"topic:{topic}", TOPIC_RATE_MAX):
        _dc_send_msg_with_stats(bot, accid, sender_chat_id, MsgData(text="Topic rate limit exceeded. Try again later."))
        return False
    title = clip_bytes(title, MAX_TITLE_BYTES)
    message = clip_message(message)
    subscribers = database.get_subscribers(topic)
    source = f"pub:{accid}:{sender_chat_id}"
    if not dc_outbox.admit(len(subscribers), PRIO_NORMAL, source=source, topic=topic):
        _dc_send_msg_with_stats(bot, accid, sender_chat_id, MsgData(text="Notification backlog full. Try again later."))
        return False
    # The sender's own chat is skipped to avoid an echo
    store_and_push(topic, title, message, 3)
    _sends, refused = fan_out(topic, subscribers, title, message, "3", "", "", PRIO_NORMAL,
                              source=source, skip_chat=(accid, sender_chat_id))
    if refused:
        _dc_send_msg_with_stats(bot, accid, sender_chat_id, MsgData(text="Notification backlog full: not everyone received it."))
        return False


@dc_cli.on(events.NewMessage(command="/send"))
def send_command(bot, accid, event):
    """Post a message to an ntfy topic: /send <topic> <message>"""
    msg = event.msg
    payload = event.payload.strip()

    if not payload or " " not in payload:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="Usage: /send <topic> [**title**] <message>"))
        return

    topic, rest = payload.split(" ", 1)
    if not valid_topic(topic):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="Invalid topic name (1–64 letters, digits, _, . or -)"))
        return
    rest = rest.strip()
    if not rest:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="Usage: /send <topic> [**title**] <message>"))
        return

    # Parse optional **title** at the beginning
    title = ""
    title_match = re.match(r'^\*\*(.+?)\*\*\s*(.*)', rest, re.DOTALL)
    if title_match:
        title = title_match.group(1).strip()
        message = title_match.group(2).strip()
        if not message:
            # Only title, no body — use title as message too
            message = title
    else:
        message = rest

    if _publish_from_chat(bot, accid, topic, message, msg.chat_id, title=title, from_id=msg.from_id) is not False:
        confirm_sent(bot, accid, msg, topic, f"title: {title}" if title else "")


CHANNEL_TOPIC_ALPHABET = string.ascii_letters + string.digits
CHANNEL_USAGE = 'Usage: /newchannel "Channel name" [topic]'


def parse_newchannel_args(payload: str):
    """`"name" [topic]` or one unquoted word -> (name, topic or None); None if malformed.
    An unquoted name must be a single word, so `/newchannel My Alerts` is not read as
    name "My" with topic "Alerts"."""
    payload = (payload or "").strip()
    if any(unicodedata.category(ch) == "Cc" for ch in payload):  # newlines, tabs, other controls
        return None
    try:
        args = shlex.split(payload)
    except ValueError:
        return None
    if not 1 <= len(args) <= 2:
        return None
    if len(args) == 2 and payload[0] not in "\"'":
        return None
    name = args[0].strip()
    if not name or len(name) > CHANNEL_NAME_MAX:
        return None
    return name, (args[1] if len(args) == 2 else None)


NO_FINGERPRINT_TEXT = "❌ Cannot read your key fingerprint, write to me once more in a private chat."


def channel_owner(bot, accid, contact_id) -> str | None:
    """The key that owns a channel or counts a user's subscriptions: the sender's key fingerprint
    (uppercase hex, no colons or spaces), the same person on every bot account. None if there is no
    single readable key; callers refuse then and never fall back to the contact id or address.
    One RPC per command."""
    fp = _get_contact_fingerprint(bot, accid, contact_id)
    if not isinstance(fp, str):
        return None
    fp = fp.replace(":", "").replace(" ", "").strip().upper()
    if not re.fullmatch(r"[0-9A-F]{32,64}", fp):  # also rejects a comma-separated list
        return None
    return fp


_MARKDOWN_SPECIAL = re.compile(r"([\\*_`\[\]()#>~|])")


def md_escape(text: str) -> str:
    """Backslash-escape Markdown-significant characters in user text put into a bot reply."""
    return _MARKDOWN_SPECIAL.sub(r"\\\1", str(text))


def random_channel_topic() -> str:
    """12 random letters and digits, like the ids of dchannels previews (e.g. twniAE9eNajd)."""
    return "".join(secrets.choice(CHANNEL_TOPIC_ALPHABET) for _ in range(12))


def choose_channel_topic(name: str, topic: str | None, allow_reserved: bool = False):
    """(topic, error). An explicit topic must be valid and free; else the name if it is a free
    valid topic; else a random one. Free = no channel and no subscribers, and not reserved (unless
    allow_reserved: the administrator)."""
    def reserved(candidate):
        return candidate in RESERVED_TOPICS and not allow_reserved
    if topic is not None:
        if not valid_topic(topic):
            return None, "❌ Invalid topic name (1–64 letters, digits, _, . or -)"
        if is_up_topic(topic):
            return None, UP_CHAT_REFUSAL
        if reserved(topic) or database.topic_in_use(topic):
            return None, f"❌ Topic `{topic}` is already in use. Pick another one or leave it out for a random topic."
        return topic, None
    if valid_topic(name) and not reserved(name) and not is_up_topic(name) and not database.topic_in_use(name):
        return name, None
    for _ in range(5):
        candidate = random_channel_topic()
        if not database.topic_in_use(candidate):
            return candidate, None
    return None, "❌ Could not pick a free topic. Try again."


@dc_cli.on(events.NewMessage(command="/newchannel"))
def newchannel_command(bot, accid, event):
    """Create a Delta Chat channel (broadcast) that receives a topic's notifications."""
    msg = event.msg
    if not _is_private_chat(bot, accid, msg.chat_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ /newchannel only works in a private chat with the bot."))
        return
    parsed = parse_newchannel_args(event.payload)
    if not parsed:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=CHANNEL_USAGE))
        return
    name, topic = parsed

    owner = channel_owner(bot, accid, msg.from_id)
    if not owner:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=NO_FINGERPRINT_TEXT))
        return
    # The admin check costs an RPC, so it is only made once a limit is reached (the admin has none)
    # A new chatmail account is free and has a new key, so per-key limits alone do not bound this
    own, total = database.channel_counts(owner)
    over_user = own >= CHANNELS_MAX_PER_USER
    over_total = bool(CHANNELS_MAX_TOTAL) and total >= CHANNELS_MAX_TOTAL
    if (over_user or over_total) and not _is_dc_admin(bot, accid, msg.from_id):
        if over_user:
            text = f"❌ You already have {CHANNELS_MAX_PER_USER} channels. Delete one with /ntfychanneldel <topic> first."
        else:
            text = "❌ This bot has reached its limit of channels. Try again later."
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=text))
        return
    if not _hit(f"newchannel:{owner}", NEWCHANNEL_RATE_MAX) or not _hit("newchannel:all", NEWCHANNEL_RATE_GLOBAL):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Too many new channels. Try again in a minute."))
        return

    # the admin check costs an RPC: only for a reserved name
    allow_reserved = (topic or name) in RESERVED_TOPICS and _is_dc_admin(bot, accid, msg.from_id)
    topic, error = choose_channel_topic(name, topic, allow_reserved)
    if error:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=error))
        return

    try:
        chat_id = bot.rpc.create_broadcast(accid, name)
    except Exception as e:
        bot.logger.error(f"Failed to create channel: {e}")
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Failed to create the channel. Try again later."))
        return
    try:
        invite = bot.rpc.get_chat_securejoin_qr_code(accid, chat_id)
        stored = database.add_channel(chat_id, topic, name, owner, accid, invite)
    except Exception as e:
        bot.logger.error(f"Failed to set up channel {chat_id}: {e}")
        stored = False
    if not stored:
        try:
            bot.rpc.delete_chat(accid, chat_id)
        except Exception as e:
            bot.logger.error(f"Failed to delete half-created channel {chat_id}: {e}")
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Failed to create the channel. Try again later."))
        return

    base_url = (database.get_config("bot_url") or "https://ntfy.gluek.info").rstrip('/')
    reply = (
        f"✅ Channel '{md_escape(name)}' created.\n\n"
        f"Join link: {invite}\n\n"
        f"Topic: `{topic}`\n"
        f"Post from Delta Chat: `/send {topic} **title** message`\n"
        f"Post over HTTP: `curl -d \"message\" {base_url}/{topic}`\n\n"
    )
    if topic == name:  # from the name or given explicitly: anyone who sees the name knows it
        reply += (
            f"⚠️ The topic is public: it equals the channel name, so anyone who sees the name can post "
            f"to the channel and read its history at {base_url}/{topic}. For a private topic, create the "
            f"channel with a quoted name with spaces (`/newchannel \"My alerts\"`) or an explicit topic.\n"
        )
    else:
        reply += (
            f"🔑 The topic name is the publish password: anyone who knows it can post to the channel "
            f"and read its history at {base_url}/{topic}. Keep it private.\n"
        )
    reply += "Channel members cannot post in the channel itself."
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=reply))


@dc_cli.on(events.NewMessage(command="/ntfychannels"))
def ntfychannels_command(bot, accid, event):
    """List the caller's own channels (name, topic, join link)."""
    msg = event.msg
    if not _is_private_chat(bot, accid, msg.chat_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ /ntfychannels only works in a private chat with the bot."))
        return
    owner = channel_owner(bot, accid, msg.from_id)
    if not owner:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=NO_FINGERPRINT_TEXT))
        return
    channels = database.get_channels_by_owner(owner)
    if not channels:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text='You have no channels. Create one with /newchannel "name" [topic].'))
        return
    lines = [f"📣 **Your channels** ({len(channels)}/{CHANNELS_MAX_PER_USER})"]
    for ch in channels:
        lines.append(f"\n• {md_escape(ch['name'])} — `{ch['topic']}`\n  {ch['invite']}")
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="\n".join(lines)))


@dc_cli.on(events.NewMessage(command="/ntfychanneldel"))
def ntfychanneldel_command(bot, accid, event):
    """Delete a channel: its owner or the administrator."""
    msg = event.msg
    topic = event.payload.strip()
    if not valid_topic(topic):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="Usage: /ntfychanneldel <topic>"))
        return
    owner = channel_owner(bot, accid, msg.from_id)
    # Without a fingerprint nobody owns anything; the rate key then falls back to the contact.
    if not _hit(f"ntfychanneldel:{owner or f'contact:{accid}:{msg.from_id}'}", 10):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Too many requests. Try again in a minute."))
        return
    channel = database.get_channel_by_topic(topic)
    # Same reply for a missing topic and someone else's channel: no probing which topics exist.
    # An old-format owner value simply never matches a fingerprint.
    if not channel or ((not owner or channel["owner"] != owner)
                       and not _is_dc_admin(bot, accid, msg.from_id)):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Channel not found or not yours."))
        return
    database.delete_channel(topic)
    try:
        bot.rpc.delete_chat(channel["acc_id"] if channel["acc_id"] is not None else accid, channel["chat_id"])
    except Exception as e:
        bot.logger.warning(f"Channel {channel['chat_id']} removed from the database, but deleting the chat failed: {e}")
    react_or_reply(bot, accid, msg, "🗑️", topic, f"✅ Channel '{md_escape(channel['name'])}' (`{topic}`) deleted.")

@dc_cli.on(events.NewMessage(command="/donate"))
def donate_command(bot, accid, event):
    msg = event.msg
    support_msg = (
        "❤️ Support Bot Development\n\n"
        "If you find this bot useful, you can support its development and server costs here:\n\n"
        "☕️ Ko-fi: https://ko-fi.com/gluek (🌍 world cards, paypal, no commissions)\n"
        "🚀 Tribute: https://web.tribute.tg/d/IWb (🇷🇺 russian cards, SBP, high commissions)\n\n"
        "Thank you! 🙏"
    )
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=support_msg))


@dc_cli.on(events.NewMessage(command="/accounts"))
def accounts_command(bot, accid, event):
    msg = event.msg
    if not _is_dc_admin(bot, accid, msg.from_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ This command is only for the administrator."))
        return
        
    accounts = bot.rpc.get_all_account_ids()
    reply = f"🤖 **Configured Bot Accounts:** {len(accounts)}\n\n"
    
    for aid in accounts:
        try:
            addr = dc_fingerprint.get_self_addr(bot.rpc, aid)
            state = bot.rpc.get_config(aid, "configured")
            reply += f"• Account ID: {aid}\n  Email: {addr}\n  Configured: {state}\n\n"
        except Exception as e:
            reply += f"• Account ID: {aid} (Error reading: {e})\n\n"
            
    reply += "To delete an account, use: /rmaccount <id>\nNote: The bot now automatically routes messages to the correct account based on the chat ID."
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=reply))

@dc_cli.on(events.NewMessage(command="/rmaccount"))
def rmaccount_command(bot, accid, event):
    msg = event.msg
    if not _is_dc_admin(bot, accid, msg.from_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ This command is only for the administrator."))
        return
        
    try:
        target_aid = int(event.payload.strip())
    except ValueError:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Usage: /rmaccount <account_id>"))
        return
        
    if target_aid == accid:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ You cannot delete the account you are currently using to talk to the bot!"))
        return
        
    try:
        # Assuming the method is remove_account in deltachat2
        if hasattr(bot.rpc, "remove_account"):
            bot.rpc.remove_account(target_aid)
        else:
            bot.rpc.delete_account(target_aid)
        database.drop_account(target_aid)  # its chats are gone with it
        clear_index_cache()
        forget_chat_route()  # chat ids are per account: routes through the removed account are void
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"✅ Account {target_aid} has been successfully deleted."))
    except Exception as e:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"❌ Failed to delete account {target_aid}: {e}"))

def _subscribe_chat(bot, accid, msg, topic):
    """Subscribes the message's chat within the caps (the administrator has none). True: added,
    False: it was already subscribed, None: refused and the sender was told why.

    The per-user cap counts by the sender's key fingerprint. Without a readable key it cannot be
    applied, so nothing is subscribed (as with /newchannel); with the cap off (0) the subscription
    is stored without an owner. One RPC per command."""
    added_by = channel_owner(bot, accid, msg.from_id)
    if not added_by and SUBSCRIPTIONS_MAX_PER_USER:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=NO_FINGERPRINT_TEXT))
        return None
    try:
        try:
            return database.subscribe(msg.chat_id, topic, accid, added_by,
                                      SUBSCRIBERS_MAX_PER_TOPIC, SUBSCRIPTIONS_MAX_PER_USER)
        except database.SubscriptionLimit:
            if _is_dc_admin(bot, accid, msg.from_id):  # an RPC, so only once a cap is reached
                return database.subscribe(msg.chat_id, topic, accid, added_by)
            raise
    except database.SubscriptionLimit as limit:
        if limit.kind == "topic":
            text = "❌ This topic has reached its limit of subscribed chats."
        else:
            text = (f"❌ You have reached the limit of {SUBSCRIPTIONS_MAX_PER_USER} subscriptions. "
                    f"Remove one with /unsub <topic> first.")
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=text))
        return None


@dc_cli.on(events.NewMessage(command="/sub"))
def sub_command(bot, accid, event):
    msg = event.msg
    topic = event.payload.strip()
    
    if not valid_topic(topic):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="Usage: /sub <topic> (1–64 letters, digits, _, . or -)"))
        return
    if is_up_topic(topic):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=UP_CHAT_REFUSAL))
        return
        
    added = _subscribe_chat(bot, accid, msg, topic)
    if added:
        react_or_reply(bot, accid, msg, "✅", topic, f"✅ Subscribed to '{topic}'")
    elif added is not None:
        react_or_reply(bot, accid, msg, "ℹ️", topic, f"ℹ️ Already subscribed to '{topic}'")

@dc_cli.on(events.NewMessage(command="/unsub"))
def unsub_command(bot, accid, event):
    msg = event.msg
    topic = event.payload.strip()
    
    if not topic:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="Usage: /unsub <topic>"))
        return
        
    if database.unsubscribe(msg.chat_id, topic, accid):
        forget_chat_route((accid, msg.chat_id))
        react_or_reply(bot, accid, msg, "🔕", topic, f"✅ Unsubscribed from '{topic}'")
    else:
        react_or_reply(bot, accid, msg, "ℹ️", topic, f"ℹ️ You were not subscribed to '{topic}'")

@dc_cli.on(events.NewMessage(command="/list"))
def list_command(bot, accid, event):
    msg = event.msg
    topics = database.get_subscriptions(msg.chat_id, accid)
    
    if not topics:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="You are not subscribed to any topics."))
        return
        
    bot_url = database.get_config("bot_url") or "https://ntfy.gluek.info"
    base_url = bot_url.rstrip('/')
    topics_list = "\n".join([f"- [{t}]({base_url}/{t})" for t in topics])
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"📋 Subscribed topics:\n{topics_list}"))

@dc_cli.on(events.NewMessage(command="/last"))
def last_command(bot, accid, event):
    msg = event.msg
    topics = database.get_subscriptions(msg.chat_id, accid)
    
    if not topics:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="You are not subscribed to any topics, so there are no notifications."))
        return
        
    recent = database.get_recent_notifications(topics, limit=5)
    
    lines = ["🕒 **Last 5 Notifications**\n"]
    for notif in recent:
        emoji = get_priority_emoji(str(notif['priority']))
        title_str = f"**{notif['title']}** " if notif['title'] else ""
        lines.append(f"{emoji} [{notif['topic']}] {title_str}\n{notif['message']}")
        lines.append("---")
        
    # Remove last separator
    if lines and lines[-1] == "---":
        lines.pop()
        
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="\n".join(lines)))

def _dc_send_msg_with_stats(bot, accid, chat_id, msg_data, priority=PRIO_REPLY):
    """Sends a message through the paced outbox (see outbox.py); default priority: a command reply.

    Returns the msg_id when it was sent right away (outbox not started, as in tests; a failure
    is raised then), else None: the message is queued and goes out in its turn."""
    fut = dc_outbox.submit(lambda: bot.rpc.send_msg(accid, chat_id, msg_data), priority=priority,
                           label=f"message to chat {chat_id}", source=f"chat:{accid}:{chat_id}")
    if fut.done():
        if isinstance(fut.exception(), OutboxFull):
            log_throttled(logging.WARNING, "reply-dropped", "Reply to chat %s dropped: the outbox is full", chat_id)
            return None
        return fut.result()
    return None

RELAY_SELECTION_NOTE = (
    "Since core 2.61 the core picks the sending relay itself: it tries the newest relay first "
    "and falls back to the next one if a relay is unreachable. "
    "Use /addtransport and /rmtransport to control relays."
)


@dc_cli.on(events.NewMessage(command="/setprimary"))
def setprimary_command(bot, accid, event):
    """Deprecated: the core no longer uses configured_addr to pick the SMTP relay."""
    msg = event.msg
    if not _is_dc_admin(bot, accid, msg.from_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Only the bot administrator can use /setprimary."))
        return
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"⚠️ /setprimary is deprecated and disabled. {RELAY_SELECTION_NOTE}"))

@dc_cli.on(events.NewMessage(command="/resilient"))
def resilient_command(bot, accid, event):
    """Deprecated: relay failover is handled by the core."""
    msg = event.msg
    if not _is_dc_admin(bot, accid, msg.from_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Only the bot administrator can use /resilient."))
        return
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"⚠️ /resilient is deprecated and disabled. {RELAY_SELECTION_NOTE}"))

@dc_cli.on(events.NewMessage(command="/stats"))
def stats_command(bot, accid, event):
    msg = event.msg
    
    last_24h = database.get_notifications_last_24h()
    
    reply = f"📊 **Ntfy Bot Statistics**\n\nNotifications received in the last 24h: {last_24h}"
    if _is_dc_admin(bot, accid, msg.from_id):
        reply += "\n\n" + backlog_status()
        # Admin by key fingerprint, and only where nobody else reads along
        if (UNIFIEDPUSH_ENABLED or ap_server) and _is_private_chat(bot, accid, msg.chat_id):
            if UNIFIEDPUSH_ENABLED:
                reply += "\n\n" + up_status()
            if ap_server:
                reply += "\n\n" + autopush_status()
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=reply))

def valid_bot_url(url: str) -> bool:
    """An http(s) address with a host and none of the characters that have no place in one."""
    if any(ch.isspace() or ch in "<>\"'`\\" or unicodedata.category(ch) == "Cc" for ch in url):
        return False
    try:
        parsed = urllib.parse.urlparse(url)
    except ValueError:
        return False
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


@dc_cli.on(events.NewMessage(command="/url"))
def url_command(bot, accid, event):
    msg = event.msg
    if not _is_dc_admin(bot, accid, msg.from_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ This command is only for the administrator."))
        return
        
    url = event.payload.strip()
    if not url:
        current_url = database.get_config("bot_url") or "Not configured"
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"ℹ️ Current Bot URL: {current_url}"))
        return
    
    if not valid_bot_url(url):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Usage: /url https://your.domain"))
        return

    previous = database.get_config("bot_url") or ""
    database.set_config("bot_url", url)
    clear_index_cache()
    global _public_url_cache
    _public_url_cache = (0.0, None)
    # A Sunup device holds addresses under the old one, and VAPID signatures name it: all register again
    if ap_server is not None and web_server_loop is not None and previous.rstrip("/") != url.rstrip("/"):
        web_server_loop.call_soon_threadsafe(ap_server.clear)
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"✅ Bot URL updated to: {url}"))

@dc_cli.on(events.NewMessage(command="/transports"))
def transports_command(bot, accid, event):
    """Show configured transports (mail relays) and their status."""
    msg = event.msg
    if not _is_dc_admin(bot, accid, msg.from_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ This command is only for the administrator."))
        return

    try:
        transports = bot.rpc.list_transports(accid)
    except Exception as e:
        bot.logger.error(f"Failed to list transports: {e}")
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Failed to list transports. Check server logs."))
        return

    if not transports:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="No transports configured."))
        return

    # Which relay the core really sends through, its send queue, and per-relay
    # incoming status and storage (see transports_view.py).
    reply = transports_view.build_transports_report(bot.rpc, accid, transports)
    _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=reply))

@dc_cli.on(events.NewMessage(command="/addtransport"))
def addtransport_command(bot, accid, event):
    """Add a backup mail relay (transport). Admin only."""
    msg = event.msg
    if not _is_dc_admin(bot, accid, msg.from_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ This command is only for the administrator."))
        return

    if not _is_private_chat(bot, accid, msg.chat_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ For security reasons, /addtransport can only be used in a private 1:1 chat with the bot."))
        return

    payload = event.payload.strip()
    if not payload:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(
            text="Usage:\n"
                 "/addtransport DCACCOUNT:server.example\n"
                 "/addtransport user@example.com password123"
        ))
        return

    try:
        if payload.startswith("DCACCOUNT:"):
            # QR-style chatmail URI
            bot.rpc.add_transport_from_qr(accid, payload)
            _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"✅ Backup transport added via chatmail URI."))
        else:
            parts = payload.split(None, 1)
            if len(parts) < 2:
                _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(
                    text="❌ For email accounts, provide both address and password:\n"
                         "/addtransport user@example.com password123"
                ))
                return
            addr, password = parts[0], parts[1]
            bot.rpc.add_or_update_transport(accid, {"addr": addr, "password": password})
            _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"✅ Backup transport `{addr}` added."))
    except Exception as e:
        bot.logger.error(f"Failed to add transport: {e}")
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Failed to add transport. Check server logs."))

@dc_cli.on(events.NewMessage(command="/rmtransport"))
def rmtransport_command(bot, accid, event):
    """Remove a mail relay (transport). Admin only."""
    msg = event.msg
    if not _is_dc_admin(bot, accid, msg.from_id):
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ This command is only for the administrator."))
        return

    addr = event.payload.strip()
    if not addr:
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="Usage: /rmtransport user@example.com"))
        return

    # Safety: don't allow removing the last transport
    try:
        transports = bot.rpc.list_transports(accid)
        transport_addrs = []
        for t in transports:
            a = t.get('addr', '') if isinstance(t, dict) else getattr(t, 'addr', '')
            transport_addrs.append(a)
        if len(transport_addrs) <= 1:
            _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Cannot remove the last transport. Add another one first."))
            return
        if addr not in transport_addrs:
            _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"❌ Transport `{addr}` not found. Use /transports to see configured relays."))
            return
    except Exception as e:
        bot.logger.error(f"Failed to check transports: {e}")
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Failed to check transports. Check server logs."))
        return

    try:
        bot.rpc.delete_transport(accid, addr)
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text=f"✅ Transport `{addr}` removed."))
    except Exception as e:
        bot.logger.error(f"Failed to remove transport: {e}")
        _dc_send_msg_with_stats(bot, accid, msg.chat_id, MsgData(text="❌ Failed to remove transport. Check server logs."))

if __name__ == "__main__":
    import sys
    # Handle 'init transport' CLI command
    if len(sys.argv) > 2 and sys.argv[1] == "init" and sys.argv[2] == "transport":
        if len(sys.argv) < 4:
            print("Usage:")
            print("  python bot.py init transport DCACCOUNT:uri")
            print("  python bot.py init transport addr password")
            sys.exit(1)
            
        # We need to manually initialize RPC to add transport without starting the bot
        from deltachat2 import Rpc, IOTransport
        from appdirs import user_config_dir
        
        config_dir = user_config_dir("ntfybot")
        accounts_dir = os.path.join(config_dir, "accounts")
        
        try:
            with IOTransport(accounts_dir=accounts_dir) as trans:
                rpc = Rpc(trans)
                accids = rpc.get_all_account_ids()
                if not accids:
                    print("Error: No accounts configured. Start the bot once (it creates its account) or run 'python bot.py init addr password' first.")
                    sys.exit(1)
                accid = accids[0]
                
                payload = sys.argv[3]
                if payload.startswith("DCACCOUNT:"):
                    rpc.add_transport_from_qr(accid, payload)
                    print(f"Success: Backup transport added via chatmail URI.")
                elif len(sys.argv) >= 5:
                    addr, password = sys.argv[3], sys.argv[4]
                    rpc.add_or_update_transport(accid, {"addr": addr, "password": password})
                    print(f"Success: Backup transport {addr} added.")
                else:
                    print("Error: For email accounts, provide both address and password.")
                    sys.exit(1)
        except Exception as e:
            print(f"Error adding transport: {e}")
            sys.exit(1)
        sys.exit(0)

    # If no subcommand is provided, default to 'serve' to start the bot
    if len(sys.argv) == 1:
        sys.argv.append("serve")
    dc_cli.start()

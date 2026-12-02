import collections
import os
import sqlite3
import threading
import time

DB_PATH = os.getenv("DB_PATH", "ntfy.db")
_lock = threading.Lock()

# What is shown or streamed from history is cut to the same sizes publishers are limited to, so rows
# stored before the limits existed cannot blow up a page or a stream.
SHOWN_TITLE_CHARS = 250
SHOWN_MESSAGE_CHARS = 4096
HISTORY_MAX_ROWS = 1000

# Subscribers per topic, kept in memory: a publication reads them once per POST, and they change only
# through the functions below, which drop the entries they touch. Single process, so no stale reads.
SUBSCRIBERS_CACHE_MAX = 2048
_subscribers_cache = collections.OrderedDict()
_cache_lock = threading.Lock()
_cache_version = 0  # bumped by every change, so a read that raced a change is not cached


def _forget_subscribers(*topics):
    global _cache_version
    with _cache_lock:
        _cache_version += 1
        if not topics:
            _subscribers_cache.clear()
        for topic in topics:
            _subscribers_cache.pop(topic, None)

def _connect(timeout: float = 10.0) -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=timeout)
    conn.execute("PRAGMA busy_timeout = 5000;")
    return conn

def init_db():
    with _lock:
        conn = _connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL;")
            conn.execute("PRAGMA synchronous = NORMAL;")
            conn.execute("PRAGMA cache_size = -4000;")
            cursor = conn.cursor()
            
            # Config table for admin_dc_email etc.
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS config (
                    key TEXT PRIMARY KEY,
                    value TEXT
                )
            ''')
            
            # Subscriptions table: which chat is subscribed to which topic
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS subscriptions (
                    dc_chat_id INTEGER,
                    topic TEXT,
                    created_at INTEGER DEFAULT (strftime('%s','now')),
                    PRIMARY KEY (dc_chat_id, topic)
                )
            ''')
            
            # Notifications table: history of notifications for /last
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS notifications (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    topic TEXT,
                    title TEXT,
                    message TEXT,
                    priority INTEGER,
                    created_at INTEGER DEFAULT (strftime('%s','now'))
                )
            ''')
            
            # Add indexes to prevent full table scans during cleanup
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_notifications_topic ON notifications(topic)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_notifications_created_at ON notifications(created_at)')
            
            # Transport statistics: track messages sent/received per relay address
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS transport_stats (
                    addr TEXT PRIMARY KEY,
                    msgs_sent INTEGER DEFAULT 0,
                    msgs_received INTEGER DEFAULT 0,
                    last_sent_at INTEGER,
                    last_received_at INTEGER
                )
            ''')

            # Delta Chat channels (broadcasts) created by /newchannel; each one is also
            # an ordinary subscriber of its topic in `subscriptions`.
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS channels (
                    chat_id INTEGER PRIMARY KEY,
                    topic TEXT UNIQUE NOT NULL,
                    name TEXT,
                    owner TEXT,
                    acc_id INTEGER,
                    invite TEXT,
                    created_at INTEGER DEFAULT (strftime('%s','now'))
                )
            ''')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_channels_owner ON channels(owner)')
            # topic lookups (fan-out, topic_in_use) otherwise scan every subscription
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_subscriptions_topic ON subscriptions(topic)')

            conn.commit()
        finally:
            conn.close()
    _forget_subscribers()

def set_config(key: str, value: str):
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)", (key, str(value) if value is not None else None))
            conn.commit()
        finally:
            conn.close()

def get_config(key: str) -> str | None:
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT value FROM config WHERE key = ?", (key,))
            row = cursor.fetchone()
            return row[0] if row else None
        finally:
            conn.close()

def subscribe(dc_chat_id: int, topic: str) -> bool:
    """Subscribe a chat to a topic. Returns True if newly subscribed, False if already subscribed."""
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("INSERT INTO subscriptions (dc_chat_id, topic) VALUES (?, ?)", (dc_chat_id, topic))
            conn.commit()
            return True
        except sqlite3.IntegrityError:
            return False
        finally:
            conn.close()
            _forget_subscribers(topic)

def unsubscribe(dc_chat_id: int, topic: str) -> bool:
    """Unsubscribe a chat from a topic. Returns True if unsubscribed, False if wasn't subscribed."""
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("DELETE FROM subscriptions WHERE dc_chat_id = ? AND topic = ?", (dc_chat_id, topic))
            deleted = cursor.rowcount > 0
            conn.commit()
            return deleted
        finally:
            conn.close()
            _forget_subscribers(topic)

def get_subscriptions(dc_chat_id: int) -> list[str]:
    """Get all topics a chat is subscribed to."""
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT topic FROM subscriptions WHERE dc_chat_id = ?", (dc_chat_id,))
            rows = cursor.fetchall()
            return [row[0] for row in rows]
        finally:
            conn.close()

def get_subscribers(topic: str) -> list[int]:
    """Get all chats subscribed to a topic (a database read only on a cache miss)."""
    with _cache_lock:
        cached = _subscribers_cache.get(topic)
        if cached is not None:
            _subscribers_cache.move_to_end(topic)
            return list(cached)
        version = _cache_version
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT dc_chat_id FROM subscriptions WHERE topic = ?", (topic,))
            subscribers = [row[0] for row in cursor.fetchall()]
        finally:
            conn.close()
    with _cache_lock:
        if version == _cache_version:
            _subscribers_cache[topic] = tuple(subscribers)
            while len(_subscribers_cache) > SUBSCRIBERS_CACHE_MAX:
                _subscribers_cache.popitem(last=False)
    return subscribers

def topic_in_use(topic: str) -> bool:
    """True if the topic has a channel or any subscriber (one query)."""
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT EXISTS(SELECT 1 FROM channels WHERE topic = ?) "
                           "OR EXISTS(SELECT 1 FROM subscriptions WHERE topic = ?)", (topic, topic))
            return bool(cursor.fetchone()[0])
        finally:
            conn.close()

def add_channel(chat_id: int, topic: str, name: str, owner: str, acc_id: int, invite: str) -> bool:
    """Store a channel and subscribe its chat to the topic in one transaction.
    Returns False (nothing written) if the chat or the topic already has a channel, or if
    another chat subscribed to the topic since it was checked."""
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT EXISTS(SELECT 1 FROM subscriptions WHERE topic = ? AND dc_chat_id != ?)",
                           (topic, chat_id))
            if cursor.fetchone()[0]:
                return False
            cursor.execute(
                "INSERT INTO channels (chat_id, topic, name, owner, acc_id, invite) VALUES (?, ?, ?, ?, ?, ?)",
                (chat_id, topic, name, owner, acc_id, invite))
            cursor.execute("INSERT OR IGNORE INTO subscriptions (dc_chat_id, topic) VALUES (?, ?)", (chat_id, topic))
            conn.commit()
            return True
        except sqlite3.IntegrityError:
            conn.rollback()
            return False
        finally:
            conn.close()
            _forget_subscribers(topic)

def get_channel_by_topic(topic: str) -> dict | None:
    with _lock:
        conn = _connect()
        try:
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT * FROM channels WHERE topic = ?", (topic,)).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

def get_channels_by_owner(owner: str) -> list[dict]:
    with _lock:
        conn = _connect()
        try:
            conn.row_factory = sqlite3.Row
            rows = conn.execute("SELECT * FROM channels WHERE owner = ? ORDER BY created_at, chat_id", (owner,)).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

def channel_counts(owner: str) -> tuple[int, int]:
    """(channels of this owner, channels of all owners): one connection, one query."""
    with _lock:
        conn = _connect()
        try:
            row = conn.execute("SELECT COALESCE(SUM(owner = ?), 0), COUNT(*) FROM channels", (owner,)).fetchone()
            return row[0], row[1]
        finally:
            conn.close()

def count_channels_by_owner(owner: str) -> int:
    with _lock:
        conn = _connect()
        try:
            return conn.execute("SELECT COUNT(*) FROM channels WHERE owner = ?", (owner,)).fetchone()[0]
        finally:
            conn.close()

def delete_channel(topic: str) -> dict | None:
    """Delete a channel row and its chat's subscription to the topic. Returns the deleted row or None."""
    with _lock:
        conn = _connect()
        try:
            conn.row_factory = sqlite3.Row
            row = conn.execute("SELECT * FROM channels WHERE topic = ?", (topic,)).fetchone()
            if not row:
                return None
            conn.execute("DELETE FROM subscriptions WHERE dc_chat_id = ? AND topic = ?", (row["chat_id"], topic))
            conn.execute("DELETE FROM channels WHERE chat_id = ?", (row["chat_id"],))
            conn.commit()
            return dict(row)
        finally:
            conn.close()
            _forget_subscribers(topic)

def drop_gone_channels(chat_ids: list[int]) -> int:
    """Forget channels whose chats no longer exist (one connection for the whole batch).
    Only chats that are channels are touched; a gone chat that is not a channel (an old
    private subscription) costs one read and no write. Returns the number removed."""
    if not chat_ids:
        return 0
    placeholders = ','.join(['?'] * len(chat_ids))
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute(f"SELECT chat_id FROM channels WHERE chat_id IN ({placeholders})", tuple(chat_ids))
            channel_ids = [row[0] for row in cursor.fetchall()]
            if not channel_ids:
                return 0
            placeholders = ','.join(['?'] * len(channel_ids))
            cursor.execute(f"DELETE FROM subscriptions WHERE dc_chat_id IN ({placeholders})", tuple(channel_ids))
            cursor.execute(f"DELETE FROM channels WHERE chat_id IN ({placeholders})", tuple(channel_ids))
            conn.commit()
            _forget_subscribers()
            return len(channel_ids)
        finally:
            conn.close()

def add_notification(topic: str, title: str, message: str, priority: int):
    """Save a notification to the history."""
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute(
                "INSERT INTO notifications (topic, title, message, priority) VALUES (?, ?, ?, ?)",
                (topic, title, message, priority)
            )
            # Keep only notifications from the last 24 hours (86400 seconds)
            cursor.execute('''
                DELETE FROM notifications 
                WHERE created_at < CAST(strftime('%s','now') AS INTEGER) - 86400
            ''')
            # Also keep only the last 1000 notifications per topic to prevent spam growth
            cursor.execute('''
                DELETE FROM notifications 
                WHERE topic = ? AND id NOT IN (
                    SELECT id FROM notifications WHERE topic = ? ORDER BY id DESC LIMIT 1000
                )
            ''', (topic, topic))
            conn.commit()
        finally:
            conn.close()

_SHOWN_COLUMNS = (f"id, topic, substr(title, 1, {SHOWN_TITLE_CHARS}) AS title, "
                  f"substr(message, 1, {SHOWN_MESSAGE_CHARS}) AS message, priority, created_at")


def get_recent_notifications(topics: list[str], limit: int = 5) -> list[dict]:
    """Get recent notifications for a list of topics."""
    if not topics:
        return []
    
    with _lock:
        conn = _connect()
        try:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            
            placeholders = ','.join(['?'] * len(topics))
            query = f"""
                SELECT {_SHOWN_COLUMNS} FROM notifications
                WHERE topic IN ({placeholders})
                ORDER BY id DESC LIMIT ?
            """
            cursor.execute(query, (*topics, limit))
            rows = cursor.fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

def get_messages_since(topic: str, since: str, limit: int = HISTORY_MAX_ROWS) -> list[dict]:
    """Get messages for a topic since a specific time or ID: the newest `limit` rows, oldest first."""
    with _lock:
        conn = _connect()
        try:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            
            query = f"SELECT {_SHOWN_COLUMNS} FROM notifications WHERE topic = ?"
            params = [topic]
            
            if since and since != 'all':
                if since.endswith('m') and since[:-1].isdigit():
                    mins = int(since[:-1])
                    query += " AND created_at >= (CAST(strftime('%s','now') AS INTEGER) - ?)"
                    params.append(mins * 60)
                elif since.endswith('h') and since[:-1].isdigit():
                    hours = int(since[:-1])
                    query += " AND created_at >= (CAST(strftime('%s','now') AS INTEGER) - ?)"
                    params.append(hours * 3600)
                elif since.endswith('s') and since[:-1].isdigit():
                    secs = int(since[:-1])
                    query += " AND created_at >= (CAST(strftime('%s','now') AS INTEGER) - ?)"
                    params.append(secs)
                elif since.isdigit():
                    val = int(since)
                    if val < 1000000000:
                        query += " AND id > ?"
                        params.append(val)
                    else:
                        query += " AND created_at >= ?"
                        params.append(val)
                        
            limit = max(1, min(int(limit), HISTORY_MAX_ROWS))
            # newest rows first so LIMIT keeps the most recent ones, then back to oldest first
            query += " ORDER BY id DESC LIMIT ?"
            params.append(limit)
            cursor.execute(query, tuple(params))
            rows = cursor.fetchall()
            return [dict(r) for r in reversed(rows)]
        finally:
            conn.close()

def get_notifications_last_24h() -> int:
    """Get the number of notifications received in the last 24 hours."""
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM notifications WHERE created_at >= (CAST(strftime('%s','now') AS INTEGER) - 86400)")
            count = cursor.fetchone()[0]
            return count
        finally:
            conn.close()

# Transport statistics tracking (buffered in memory)
_transport_stats_buffer: dict[str, dict[str, int]] = {}
_transport_stats_lock = threading.Lock()
_last_transport_flush = time.time()
TRANSPORT_FLUSH_INTERVAL = 30.0  # seconds

def increment_transport_sent(addr: str):
    """Increment the sent counter for a transport address (buffered in memory)."""
    if not addr or not isinstance(addr, str) or "@" not in addr:
        return
    now = int(time.time())
    should_flush = False
    with _transport_stats_lock:
        if addr not in _transport_stats_buffer:
            _transport_stats_buffer[addr] = {"sent": 0, "recv": 0, "last_sent": 0, "last_recv": 0}
        _transport_stats_buffer[addr]["sent"] += 1
        _transport_stats_buffer[addr]["last_sent"] = now
        global _last_transport_flush
        if now - _last_transport_flush >= TRANSPORT_FLUSH_INTERVAL:
            should_flush = True
    if should_flush:
        flush_transport_stats()

def increment_transport_received(addr: str):
    """Increment the received counter for a transport address (buffered in memory)."""
    if not addr or not isinstance(addr, str) or "@" not in addr:
        return
    now = int(time.time())
    should_flush = False
    with _transport_stats_lock:
        if addr not in _transport_stats_buffer:
            _transport_stats_buffer[addr] = {"sent": 0, "recv": 0, "last_sent": 0, "last_recv": 0}
        _transport_stats_buffer[addr]["recv"] += 1
        _transport_stats_buffer[addr]["last_recv"] = now
        global _last_transport_flush
        if now - _last_transport_flush >= TRANSPORT_FLUSH_INTERVAL:
            should_flush = True
    if should_flush:
        flush_transport_stats()

def flush_transport_stats():
    """Flush buffered transport stats to the database in a single transaction."""
    global _last_transport_flush
    with _transport_stats_lock:
        if not _transport_stats_buffer:
            _last_transport_flush = time.time()
            return
        pending = dict(_transport_stats_buffer)
        _transport_stats_buffer.clear()
        _last_transport_flush = time.time()

    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            for addr, counts in pending.items():
                if not isinstance(addr, str) or "@" not in addr:
                    continue
                sent = int(counts.get("sent", 0))
                recv = int(counts.get("recv", 0))
                last_s = counts.get("last_sent") or None
                last_r = counts.get("last_recv") or None
                cursor.execute('''
                    INSERT INTO transport_stats (addr, msgs_sent, msgs_received, last_sent_at, last_received_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(addr) DO UPDATE SET
                        msgs_sent = msgs_sent + excluded.msgs_sent,
                        msgs_received = msgs_received + excluded.msgs_received,
                        last_sent_at = COALESCE(excluded.last_sent_at, transport_stats.last_sent_at),
                        last_received_at = COALESCE(excluded.last_received_at, transport_stats.last_received_at)
                ''', (addr, sent, recv, last_s, last_r))
            conn.commit()
        finally:
            conn.close()

def get_all_transport_stats() -> list[dict]:
    """Get statistics for all tracked transports."""
    flush_transport_stats()
    with _lock:
        conn = _connect()
        try:
            conn.row_factory = sqlite3.Row
            cursor = conn.cursor()
            cursor.execute("SELECT * FROM transport_stats ORDER BY msgs_sent + msgs_received DESC")
            rows = cursor.fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

def cleanup_old_records(retention_days: int = 1) -> dict[str, int]:
    """Clean up old notifications (older than retention_days, default 24 hours)."""
    flush_transport_stats()
    now = int(time.time())
    cutoff = now - (retention_days * 86400)
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("DELETE FROM notifications WHERE created_at < ?", (cutoff,))
            pruned = cursor.rowcount
            conn.commit()
            return {"notifications": pruned}
        finally:
            conn.close()

def get_admin_fingerprint():
    """Get the saved admin DC fingerprint."""
    return get_config("admin_dc_fingerprint")

def set_admin_fingerprint(fp):
    """Set the admin DC fingerprint."""
    set_config("admin_dc_fingerprint", fp)

init_db()

import collections
import os
import re
import secrets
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


def _env_int(name, default):
    try:
        return int(os.getenv(name) or default)
    except ValueError:
        return default


# Stored notifications of all topics together (0: no limit). Above it the oldest go first, those of
# topics nobody is subscribed to before the others. Checked once per HISTORY_TRIM_EVERY inserts.
HISTORY_MAX_TOTAL_ROWS = _env_int("HISTORY_MAX_TOTAL_ROWS", 20000)
HISTORY_TRIM_EVERY = 100
# Stored UnifiedPush messages of all topics together. They have their own cap, so neither they nor
# ordinary notifications can push the other kind out of the history.
UP_HISTORY_MAX_ROWS = max(1, _env_int("UP_HISTORY_MAX_ROWS", 5000))
_inserts_since_trim = HISTORY_TRIM_EVERY  # the first insert after a start checks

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

class SubscriptionLimit(Exception):
    """A subscription cap is reached; `kind` is "topic" or "user"."""

    def __init__(self, kind):
        super().__init__(kind)
        self.kind = kind


# A subscription belongs to a chat of one account: chat ids are only unique within an account.
# acc_id 0 is a row from before the account was stored (see adopt_subscriptions).
_SUBSCRIPTIONS_SCHEMA = '''
    CREATE TABLE IF NOT EXISTS {name} (
        dc_chat_id INTEGER,
        topic TEXT,
        created_at INTEGER DEFAULT (strftime('%s','now')),
        acc_id INTEGER NOT NULL DEFAULT 0,
        added_by TEXT,
        PRIMARY KEY (dc_chat_id, topic, acc_id)
    )
'''


def _migrate_subscriptions(conn):
    """Adds the account to the primary key of an older table (one transaction, once)."""
    columns = [row[1] for row in conn.execute("PRAGMA table_info(subscriptions)")]
    if not columns or "acc_id" in columns:
        return
    conn.commit()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(_SUBSCRIPTIONS_SCHEMA.format(name="subscriptions_new"))
        conn.execute("INSERT INTO subscriptions_new (dc_chat_id, topic, created_at) "
                     "SELECT dc_chat_id, topic, created_at FROM subscriptions")
        conn.execute("DROP TABLE subscriptions")
        conn.execute("ALTER TABLE subscriptions_new RENAME TO subscriptions")
        conn.commit()
    except BaseException:
        conn.rollback()
        raise


def _migrate_notifications(conn):
    """Adds the UnifiedPush columns to an older table. 1.9.0 names its columns, so it still works with them."""
    columns = {row[1] for row in conn.execute("PRAGMA table_info(notifications)")}
    if "up" not in columns:
        conn.execute("ALTER TABLE notifications ADD COLUMN up INTEGER NOT NULL DEFAULT 0")
    if "encoding" not in columns:
        conn.execute("ALTER TABLE notifications ADD COLUMN encoding TEXT")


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
            _migrate_subscriptions(conn)
            cursor.execute(_SUBSCRIPTIONS_SCHEMA.format(name="subscriptions"))
            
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
            
            _migrate_notifications(conn)

            # Add indexes to prevent full table scans during cleanup
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_notifications_topic ON notifications(topic)')
            # catch-up by time within the requested topics (get_messages_since_multi)
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_notifications_topic_created ON notifications(topic, created_at)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_notifications_created_at ON notifications(created_at)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_notifications_up ON notifications(created_at) WHERE up = 1')

            # UnifiedPush topics a phone has subscribed to, when one was last seen, and a keyed hash of the
            # address it came from (for fair limits, see bot._up_owner)
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS up_topics (
                    topic TEXT PRIMARY KEY,
                    created_at INTEGER,
                    last_seen INTEGER,
                    owner TEXT
                )
            ''')

            # Web Push for Sunup (autopush.py): devices, their channels and the pushes that wait for them.
            # A device id and an address token give the right to receive and to send: only hashes are stored.
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS ap_clients (
                    uaid_hash TEXT PRIMARY KEY,
                    created_at INTEGER,
                    last_seen INTEGER,
                    owner TEXT,
                    pushed INTEGER NOT NULL DEFAULT 0
                )
            ''')
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS ap_channels (
                    token_hash TEXT PRIMARY KEY,
                    uaid_hash TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    key_hash TEXT,
                    created_at INTEGER,
                    UNIQUE (uaid_hash, channel_id)
                )
            ''')
            # AUTOINCREMENT: a connection reads on from the last row it got, so row numbers must not repeat
            cursor.execute('''
                CREATE TABLE IF NOT EXISTS ap_messages (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    id TEXT UNIQUE NOT NULL,
                    uaid_hash TEXT NOT NULL,
                    channel_id TEXT NOT NULL,
                    topic TEXT,
                    data BLOB,
                    encoding TEXT,
                    expires_at INTEGER
                )
            ''')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_ap_messages_device ON ap_messages(uaid_hash)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_ap_messages_channel ON ap_messages(uaid_hash, channel_id)')
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_ap_messages_expires ON ap_messages(expires_at)')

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
            cursor.execute('CREATE INDEX IF NOT EXISTS idx_subscriptions_added_by ON subscriptions(added_by)')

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

def subscribe(dc_chat_id: int, topic: str, acc_id: int = 0, added_by: str | None = None,
              max_per_topic: int = 0, max_per_adder: int = 0) -> bool:
    """Subscribe a chat to a topic. Returns True if newly subscribed, False if already subscribed.
    Raises SubscriptionLimit for a new subscription above a cap (0: no cap)."""
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT EXISTS(SELECT 1 FROM subscriptions WHERE dc_chat_id = ? AND topic = ? "
                           "AND acc_id IN (?, 0))", (dc_chat_id, topic, acc_id))
            if cursor.fetchone()[0]:
                return False
            if max_per_topic:
                cursor.execute("SELECT COUNT(*) FROM subscriptions WHERE topic = ?", (topic,))
                if cursor.fetchone()[0] >= max_per_topic:
                    raise SubscriptionLimit("topic")
            if max_per_adder and added_by is not None:
                cursor.execute("SELECT COUNT(*) FROM subscriptions WHERE added_by = ?", (added_by,))
                if cursor.fetchone()[0] >= max_per_adder:
                    raise SubscriptionLimit("user")
            cursor.execute("INSERT INTO subscriptions (dc_chat_id, topic, acc_id, added_by) VALUES (?, ?, ?, ?)",
                           (dc_chat_id, topic, acc_id, added_by))
            conn.commit()
            return True
        except sqlite3.IntegrityError:
            return False
        finally:
            conn.close()
            _forget_subscribers(topic)

def _of_account(acc_id):
    """WHERE clause part and parameters for one account's rows (None: any account)."""
    return ("", ()) if acc_id is None else (" AND acc_id IN (?, 0)", (acc_id,))

def unsubscribe(dc_chat_id: int, topic: str, acc_id: int | None = None) -> bool:
    """Unsubscribe a chat from a topic. Returns True if unsubscribed, False if wasn't subscribed."""
    clause, params = _of_account(acc_id)
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("DELETE FROM subscriptions WHERE dc_chat_id = ? AND topic = ?" + clause,
                           (dc_chat_id, topic, *params))
            deleted = cursor.rowcount > 0
            conn.commit()
            return deleted
        finally:
            conn.close()
            _forget_subscribers(topic)

def get_subscriptions(dc_chat_id: int, acc_id: int | None = None) -> list[str]:
    """Get all topics a chat is subscribed to."""
    clause, params = _of_account(acc_id)
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT DISTINCT topic FROM subscriptions WHERE dc_chat_id = ?" + clause,
                           (dc_chat_id, *params))
            rows = cursor.fetchall()
            return [row[0] for row in rows]
        finally:
            conn.close()

def get_subscribers(topic: str) -> list[tuple[int, int]]:
    """All (account id, chat id) subscribed to a topic (a database read only on a cache miss)."""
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
            cursor.execute("SELECT acc_id, dc_chat_id FROM subscriptions WHERE topic = ?", (topic,))
            subscribers = [(row[0], row[1]) for row in cursor.fetchall()]
        finally:
            conn.close()
    with _cache_lock:
        if version == _cache_version:
            _subscribers_cache[topic] = tuple(subscribers)
            while len(_subscribers_cache) > SUBSCRIBERS_CACHE_MAX:
                _subscribers_cache.popitem(last=False)
    return subscribers

def legacy_subscription_chats() -> list[int]:
    """Chat ids of subscriptions stored without an account. Channels know their account already and
    are filled in here, in the same transaction."""
    with _lock:
        conn = _connect()
        try:
            changed = conn.execute(
                "UPDATE OR IGNORE subscriptions SET acc_id = (SELECT c.acc_id FROM channels c "
                "WHERE c.chat_id = subscriptions.dc_chat_id AND c.topic = subscriptions.topic) "
                "WHERE acc_id = 0 AND EXISTS(SELECT 1 FROM channels c WHERE c.chat_id = subscriptions.dc_chat_id "
                "AND c.topic = subscriptions.topic AND c.acc_id IS NOT NULL)").rowcount
            conn.commit()
            rows = conn.execute("SELECT DISTINCT dc_chat_id FROM subscriptions WHERE acc_id = 0").fetchall()
        finally:
            conn.close()
            _forget_subscribers()
    return [row[0] for row in rows]

def adopt_subscriptions(accounts: dict[int, int]):
    """Gives the account-less subscriptions of each chat id in `accounts` that account
    (one transaction)."""
    with _lock:
        conn = _connect()
        try:
            conn.executemany("UPDATE OR IGNORE subscriptions SET acc_id = ? WHERE acc_id = 0 AND dc_chat_id = ?",
                             [(acc_id, chat_id) for chat_id, acc_id in accounts.items()])
            # left over: the account already had the same subscription
            conn.executemany("DELETE FROM subscriptions WHERE acc_id = 0 AND dc_chat_id = ?",
                             [(chat_id,) for chat_id in accounts])
            conn.commit()
        finally:
            conn.close()
            _forget_subscribers()

def drop_account(acc_id: int):
    """Forgets the subscriptions and channels of a deleted account."""
    with _lock:
        conn = _connect()
        try:
            conn.execute("DELETE FROM subscriptions WHERE acc_id = ?", (acc_id,))
            conn.execute("DELETE FROM channels WHERE acc_id = ?", (acc_id,))
            conn.commit()
        finally:
            conn.close()
            _forget_subscribers()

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
            cursor.execute("SELECT EXISTS(SELECT 1 FROM subscriptions WHERE topic = ? "
                           "AND NOT (dc_chat_id = ? AND acc_id IN (?, 0)))", (topic, chat_id, acc_id))
            if cursor.fetchone()[0]:
                return False
            cursor.execute(
                "INSERT INTO channels (chat_id, topic, name, owner, acc_id, invite) VALUES (?, ?, ?, ?, ?, ?)",
                (chat_id, topic, name, owner, acc_id, invite))
            cursor.execute("INSERT OR IGNORE INTO subscriptions (dc_chat_id, topic, acc_id) VALUES (?, ?, ?)",
                           (chat_id, topic, acc_id))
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
            clause, params = _of_account(row["acc_id"])
            conn.execute("DELETE FROM subscriptions WHERE dc_chat_id = ? AND topic = ?" + clause,
                         (row["chat_id"], topic, *params))
            conn.execute("DELETE FROM channels WHERE chat_id = ?", (row["chat_id"],))
            conn.commit()
            return dict(row)
        finally:
            conn.close()
            _forget_subscribers(topic)

def drop_gone_channels(chats: list[tuple[int, int]]) -> int:
    """Forget channels whose chats no longer exist (one connection for the whole batch).
    `chats` are (account id, chat id), account 0 meaning every account said so. Only chats that are
    channels are touched; a gone chat that is not a channel (an old private subscription) costs one
    read and no write. Returns the number removed."""
    if not chats:
        return 0
    accounts = {}
    for acc_id, chat_id in chats:
        accounts.setdefault(chat_id, set()).add(acc_id)
    placeholders = ','.join(['?'] * len(accounts))
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute(f"SELECT chat_id, acc_id FROM channels WHERE chat_id IN ({placeholders})", tuple(accounts))
            gone = [(chat_id, acc_id) for chat_id, acc_id in cursor.fetchall()
                    if acc_id is None or accounts[chat_id] & {0, acc_id}]
            if not gone:
                return 0
            for chat_id, acc_id in gone:
                clause, params = _of_account(acc_id)
                cursor.execute("DELETE FROM subscriptions WHERE dc_chat_id = ?" + clause, (chat_id, *params))
                cursor.execute("DELETE FROM channels WHERE chat_id = ?", (chat_id,))
            conn.commit()
            _forget_subscribers()
            return len(gone)
        finally:
            conn.close()

def _trim_history(cursor):
    """Keeps at most HISTORY_MAX_TOTAL_ROWS notifications: drops the oldest of topics without
    subscribers first, then the oldest of all. UnifiedPush messages have their own cap."""
    pushes = cursor.execute("SELECT COUNT(created_at) FROM notifications WHERE up = 1").fetchone()[0]
    if pushes > UP_HISTORY_MAX_ROWS:
        # From the topics that hold the most: one busy topic does not cost the others their few
        cursor.execute("DELETE FROM notifications WHERE id IN (SELECT id FROM (SELECT id, ROW_NUMBER() OVER "
                       "(PARTITION BY topic ORDER BY id DESC) AS depth FROM notifications WHERE up = 1) "
                       "ORDER BY depth DESC, id LIMIT ?)", (pushes - UP_HISTORY_MAX_ROWS,))
        pushes = UP_HISTORY_MAX_ROWS
    if HISTORY_MAX_TOTAL_ROWS <= 0:
        return
    excess = cursor.execute("SELECT COUNT(*) FROM notifications").fetchone()[0] - pushes - HISTORY_MAX_TOTAL_ROWS
    if excess <= 0:
        return
    cursor.execute("DELETE FROM notifications WHERE id IN (SELECT id FROM notifications WHERE up = 0 AND topic NOT IN "
                   "(SELECT topic FROM subscriptions) ORDER BY id LIMIT ?)", (excess,))
    excess -= cursor.rowcount
    if excess > 0:
        cursor.execute("DELETE FROM notifications WHERE id IN "
                       "(SELECT id FROM notifications WHERE up = 0 ORDER BY id LIMIT ?)", (excess,))

def add_notification(topic: str, title: str, message: str, priority: int, *,
                     up: bool = False, encoding: str | None = None, keep: int = 1000) -> tuple[int, int]:
    """Save a notification to the history, the newest `keep` of its topic. Returns (row id, unix time),
    from which message_id() makes the id that clients see."""
    global _inserts_since_trim
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            created_at = int(time.time())  # inside the lock: row ids and times grow together
            cursor.execute(
                "INSERT INTO notifications (topic, title, message, priority, created_at, up, encoding) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (topic, title, message, priority, created_at, int(up), encoding)
            )
            rowid = cursor.lastrowid
            # Keep only notifications from the last 24 hours (86400 seconds)
            cursor.execute('''
                DELETE FROM notifications 
                WHERE created_at < CAST(strftime('%s','now') AS INTEGER) - 86400
            ''')
            # Also keep only the last notifications per topic to prevent spam growth
            cursor.execute('''
                DELETE FROM notifications 
                WHERE topic = ? AND id NOT IN (
                    SELECT id FROM notifications WHERE topic = ? ORDER BY id DESC LIMIT ?
                )
            ''', (topic, topic, keep))
            _inserts_since_trim += 1
            if _inserts_since_trim >= HISTORY_TRIM_EVERY:
                _trim_history(cursor)
                _inserts_since_trim = 0
            conn.commit()
            return rowid, created_at
        finally:
            conn.close()

def message_id(rowid: int, created_at: int) -> str:
    """The id of a stored message for clients, the same live and from the history. The time is part of
    it because the ntfy app drops any id it has seen before, and row numbers repeat after the database
    is restored from a backup."""
    return f"m{rowid}t{created_at}"


def unstored_message_id(created_at: int) -> str:
    """The id of a message that is only delivered live. In `since` it means its time."""
    return f"t{created_at}x{secrets.token_hex(4)}"


_SINCE_MARKER_RE = re.compile(r"m([0-9]{1,18})t([0-9]{1,18})")
_SINCE_UNSTORED_RE = re.compile(r"t([0-9]{1,18})x[0-9a-f]{8}")  # see unstored_message_id
_SINCE_OLD_LIVE_ID_RE = re.compile(r"ntfy-([0-9]{13})")  # ids of live messages before 1.9.1 (milliseconds)
# "10m", "2h", "30s", a row number (message ids before 1.9.1) or a unix time
_SINCE_RE = re.compile(r"([0-9]{1,12})([smh]?)")
_SINCE_SECONDS = {"s": 1, "m": 60, "h": 3600}


def parse_since(value: str | None, default: str = "all") -> tuple:
    """What a `since` parameter asks for: ("none",), ("all",), ("after", row id, unix time) for a message
    id, ("id", row id) or ("time", unix time). Empty means `default`; anything unknown means all."""
    value = value or default
    if value == "none":
        return ("none",)
    match = _SINCE_MARKER_RE.fullmatch(value)
    if match:
        return ("after", int(match.group(1)), int(match.group(2)))
    match = _SINCE_UNSTORED_RE.fullmatch(value)
    if match:
        return ("time", int(match.group(1)))
    match = _SINCE_OLD_LIVE_ID_RE.fullmatch(value)
    if match:
        return ("time", int(match.group(1)) // 1000)
    match = _SINCE_RE.fullmatch(value)
    if match:
        number, unit = int(match.group(1)), match.group(2)
        if unit:
            return ("time", int(time.time()) - number * _SINCE_SECONDS[unit])
        return ("id", number) if number < 1000000000 else ("time", number)
    return ("all",)


# UnifiedPush messages are never cut: a shortened encrypted body cannot be decrypted
_SHOWN_COLUMNS = (f"id, topic, substr(title, 1, {SHOWN_TITLE_CHARS}) AS title, "
                  f"CASE WHEN up = 1 THEN message ELSE substr(message, 1, {SHOWN_MESSAGE_CHARS}) END AS message, "
                  "priority, created_at, up, encoding")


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

def get_messages_since_multi(topics: list[str], since: tuple, limit: int = HISTORY_MAX_ROWS) -> list[dict]:
    """Stored messages of all `topics` that `since` (see parse_since) asks for, oldest first: one
    connection and one query however many topics. Above `limit` the oldest are left out. Notifications
    and UnifiedPush messages each have half of the limit, and what one kind does not use the other gets."""
    if not topics or since[0] == "none":
        return []
    asked = f"SELECT id, up FROM notifications WHERE topic IN ({','.join(['?'] * len(topics))})"
    params = list(topics)
    if since[0] == "after":
        # By time as well as by row id: after a restore from a backup row ids start lower again. Two
        # queries, because each then finds its rows by an index: nothing of other topics is read, and of
        # these only what is newer, however old the marker is.
        asked = f"{asked} AND id > ? UNION {asked} AND created_at > ?"
        params = [*topics, since[1], *topics, since[2]]
    elif since[0] == "id":
        asked += " AND id > ?"
        params.append(since[1])
    elif since[0] == "time":
        asked += " AND created_at >= ?"
        params.append(since[1])
    params.append(max(1, min(int(limit), HISTORY_MAX_ROWS)))
    with _lock:
        conn = _connect()
        try:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(f"SELECT {_SHOWN_COLUMNS} FROM notifications WHERE id IN (SELECT id FROM ({asked}) "
                                f"ORDER BY ROW_NUMBER() OVER (PARTITION BY up ORDER BY id DESC) LIMIT ?) "
                                "ORDER BY id", params).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

def get_messages_since(topic: str, since: str, limit: int = HISTORY_MAX_ROWS) -> list[dict]:
    """Get messages for a topic since a specific time or ID: the newest `limit` rows, oldest first."""
    return get_messages_since_multi([topic], parse_since(since), limit)

def up_topics_load() -> list[tuple[str, int, str, bool]]:
    """The registered UnifiedPush topics (once at start): (topic, last seen, owner, has stored pushes)."""
    with _lock:
        conn = _connect()
        try:
            return conn.execute("SELECT topic, last_seen, owner, EXISTS(SELECT 1 FROM notifications n "
                                "WHERE n.topic = up_topics.topic AND n.up = 1) FROM up_topics").fetchall()
        finally:
            conn.close()

def up_topics_save(seen: dict[str, tuple[int, str]], forget=()):
    """Stores (last seen, owner) of topics, adding new ones, and removes `forget`: one transaction."""
    with _lock:
        conn = _connect()
        try:
            conn.executemany("DELETE FROM up_topics WHERE topic = ?", [(topic,) for topic in forget])
            conn.executemany("INSERT INTO up_topics (topic, created_at, last_seen, owner) VALUES (?, ?, ?, ?) "
                             "ON CONFLICT(topic) DO UPDATE SET last_seen = excluded.last_seen, owner = excluded.owner",
                             [(topic, now, now, owner) for topic, (now, owner) in seen.items()])
            conn.commit()
        finally:
            conn.close()

def up_shaped_subscribed_topics() -> list[str]:
    """Topics that look like UnifiedPush ones but belong to a chat or channel (once at start)."""
    shape = "length(topic) = 14 AND topic GLOB 'up*'"
    with _lock:
        conn = _connect()
        try:
            return [row[0] for row in conn.execute(f"SELECT topic FROM subscriptions WHERE {shape} "
                                                   f"UNION SELECT topic FROM channels WHERE {shape}")]
        finally:
            conn.close()

def get_pushes_last_24h() -> int:
    """UnifiedPush messages of the last 24 hours that are still stored."""
    with _lock:
        conn = _connect()
        try:
            return conn.execute("SELECT COUNT(created_at) FROM notifications WHERE up = 1 AND created_at >= ?",
                                (int(time.time()) - 86400,)).fetchone()[0]
        finally:
            conn.close()

# ---- Web Push for Sunup. Except for ap_load and ap_stored, each takes the connection of an ap_transaction ----

def ap_transaction(operations) -> list:
    """Runs `operations` (each called with the connection) in order, in one transaction; returns their results."""
    with _lock:
        conn = _connect()
        try:
            results = [operation(conn) for operation in operations]
            conn.commit()
            return results
        finally:
            conn.close()

def ap_each(operations) -> list:
    """Like ap_transaction, but each operation in its own transaction: (result, None) or (None, error) for each."""
    with _lock:
        conn = _connect()
        try:
            outcomes = []
            for operation in operations:
                try:
                    result = operation(conn)
                    conn.commit()
                except Exception as error:
                    conn.rollback()
                    outcomes.append((None, error))
                else:
                    outcomes.append((result, None))
            return outcomes
        finally:
            conn.close()

def ap_registered() -> bool:
    """Whether any channel is stored (asked at start when Web Push is switched off)."""
    with _lock:
        conn = _connect()
        try:
            return bool(conn.execute("SELECT EXISTS(SELECT 1 FROM ap_channels)").fetchone()[0])
        finally:
            conn.close()

def ap_load() -> tuple[list, list]:
    """Once at start: (devices as (uaid hash, last seen, owner, pushed),
    channels as (token hash, uaid hash, channel id, key hash))."""
    with _lock:
        conn = _connect()
        try:
            return (conn.execute("SELECT uaid_hash, last_seen, owner, pushed FROM ap_clients").fetchall(),
                    conn.execute("SELECT token_hash, uaid_hash, channel_id, key_hash FROM ap_channels").fetchall())
        finally:
            conn.close()

def ap_stored() -> int:
    """Pushes that wait for a device (for /stats)."""
    with _lock:
        conn = _connect()
        try:
            return conn.execute("SELECT COUNT(*) FROM ap_messages WHERE expires_at > ?",
                                (int(time.time()),)).fetchone()[0]
        finally:
            conn.close()

def ap_save_channel(conn, uaid_hash, owner, channel_id, token_hash, key_hash):
    """Adds a channel, replacing the address it had, and its device if that is new."""
    now = int(time.time())
    conn.execute("INSERT INTO ap_clients (uaid_hash, created_at, last_seen, owner) VALUES (?, ?, ?, ?) "
                 "ON CONFLICT(uaid_hash) DO UPDATE SET last_seen = excluded.last_seen, owner = excluded.owner",
                 (uaid_hash, now, now, owner))
    conn.execute("INSERT OR REPLACE INTO ap_channels (token_hash, uaid_hash, channel_id, key_hash, created_at) "
                 "VALUES (?, ?, ?, ?, ?)", (token_hash, uaid_hash, channel_id, key_hash, now))

def ap_delete_channel(conn, uaid_hash, channel_id):
    for table in ("ap_channels", "ap_messages"):
        conn.execute(f"DELETE FROM {table} WHERE uaid_hash = ? AND channel_id = ?", (uaid_hash, channel_id))

def ap_delete_clients(conn, uaid_hashes):
    for table in ("ap_clients", "ap_channels", "ap_messages"):
        conn.executemany(f"DELETE FROM {table} WHERE uaid_hash = ?", [(value,) for value in uaid_hashes])

def ap_clear(conn):
    for table in ("ap_clients", "ap_channels", "ap_messages"):
        conn.execute(f"DELETE FROM {table}")

def ap_save_seen(conn, rows):
    """`rows`: (last seen, owner, uaid hash)."""
    conn.executemany("UPDATE ap_clients SET last_seen = ?, owner = ? WHERE uaid_hash = ?", rows)

def ap_store(conn, uaid_hash, channel_id, message_id, topic, data, encoding, expires_at, keep):
    """Stores a push, instead of the one of the same topic if there is one, and keeps the newest `keep` of its
    channel."""
    if topic is not None:
        conn.execute("DELETE FROM ap_messages WHERE uaid_hash = ? AND channel_id = ? AND topic = ?",
                     (uaid_hash, channel_id, topic))
    conn.execute("INSERT INTO ap_messages (id, uaid_hash, channel_id, topic, data, encoding, expires_at) "
                 "VALUES (?, ?, ?, ?, ?, ?, ?)",
                 (message_id, uaid_hash, channel_id, topic, data, encoding, expires_at))
    conn.execute("DELETE FROM ap_messages WHERE uaid_hash = ? AND channel_id = ? AND seq <= "
                 "(SELECT seq FROM ap_messages WHERE uaid_hash = ? AND channel_id = ? "
                 "ORDER BY seq DESC LIMIT 1 OFFSET ?)", (uaid_hash, channel_id, uaid_hash, channel_id, keep))
    conn.execute("UPDATE ap_clients SET pushed = 1 WHERE uaid_hash = ? AND pushed = 0", (uaid_hash,))

def ap_remove(conn, uaid_hash, message_id):
    """The device has acknowledged a push."""
    conn.execute("DELETE FROM ap_messages WHERE id = ? AND uaid_hash = ?", (message_id, uaid_hash))

def ap_pending(conn, uaid_hash, after, limit) -> list:
    """The next pushes of a device after row `after`, oldest first: (row, id, channel id, data, encoding)."""
    return conn.execute("SELECT seq, id, channel_id, data, encoding FROM ap_messages "
                        "WHERE uaid_hash = ? AND seq > ? AND expires_at > ? ORDER BY seq LIMIT ?",
                        (uaid_hash, after, int(time.time()), limit)).fetchall()

def ap_trim(conn, total):
    """Drops expired pushes, and above `total` the oldest of the devices that have the most."""
    conn.execute("DELETE FROM ap_messages WHERE expires_at <= ?", (int(time.time()),))
    excess = conn.execute("SELECT COUNT(*) FROM ap_messages").fetchone()[0] - total
    if excess > 0:
        conn.execute("DELETE FROM ap_messages WHERE seq IN (SELECT seq FROM (SELECT seq, ROW_NUMBER() OVER "
                     "(PARTITION BY uaid_hash ORDER BY seq DESC) AS depth FROM ap_messages) "
                     "ORDER BY depth DESC, seq LIMIT ?)", (excess,))

def get_notifications_last_24h() -> int:
    """Get the number of notifications received in the last 24 hours (without UnifiedPush messages)."""
    with _lock:
        conn = _connect()
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT COUNT(*) FROM notifications WHERE created_at >= (CAST(strftime('%s','now') AS INTEGER) - 86400) AND up = 0")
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

"""Outgoing Delta Chat messages: one queue, paced below the relay's send limit.

chatmail relays allow each sender 60 messages a minute with a burst of 10 (GCRA). Over it they
answer "450 Too much mail"; the core retries, the retries count too, and everything sent after a
burst is late for minutes. A topic with several subscribed chats, or a publisher that posts many
notifications at once, multiplies quickly. Every message the bot sends goes through this queue:

- Token bucket: RATE_PER_MINUTE (50, headroom for what the core sends itself) with bursts of
  BURST (5), so the relay's bucket never runs dry.
- Priorities: urgent notifications (ntfy priority 4-5), then command replies, normal
  notifications, low ones (priority 1-2, daily stats). Urgent jobs and replies may take at most
  PRIORITY_STREAK sends in a row while normal or low jobs wait, so a flood of replies or urgent
  posts cannot starve everyone else's notifications.
- Fairness: every job can name a `source` (the publisher: the client IP for HTTP posts, the chat
  for command replies). Inside a priority the queue serves sources round-robin (start-time fair
  queueing), so one publisher with many subscribers cannot push others' jobs back; jobs of one
  source keep their order. A source may have MAX_PER_SOURCE jobs waiting, a topic MAX_PER_TOPIC;
  `admit()` tells a caller beforehand whether a batch fits, so it can answer 503 instead of
  losing part of it. A source with nothing waiting may add NEWCOMER_BATCH jobs above the backlog
  and class caps (normal and low priority), up to NEWCOMER_EXTRA more jobs in total.
- Merging and expiry (keys, expires_in) are available but notifications use neither: each one
  is delivered.
- A backlog is logged (at most once a minute) while BACKLOG_WARN or more messages wait.

Sends run in one worker thread (the RPC calls block). Until start() is called - in tests - a
job runs right away in the caller's thread, without pacing.

Same module as in deltachat_uptime, with this bot's priorities.
"""
import concurrent.futures
import heapq
import itertools
import logging
import os
import threading
import time

logger = logging.getLogger("ntfy_bot")

RATE_PER_MINUTE = 50
BURST = 5

BACKLOG_WARN = 20


def _env_int(name, default):
    try:
        return int(os.getenv(name) or default)
    except ValueError:
        return default


MAX_QUEUED = _env_int("OUTBOX_MAX_QUEUED", 300)
MAX_PER_SOURCE = _env_int("OUTBOX_MAX_PER_SOURCE", 100)  # waiting jobs of one publisher
MAX_PER_TOPIC = _env_int("OUTBOX_MAX_PER_TOPIC", 150)    # waiting jobs of one topic
PRIORITY_STREAK = 3  # urgent/reply sends in a row while normal or low jobs wait
# A publisher with nothing waiting still gets a small batch of normal or low notifications in when the
# backlog is full, so a backlog that others filled does not shut everyone else out. Bounded by
# NEWCOMER_EXTRA.
NEWCOMER_BATCH = 5
NEWCOMER_EXTRA = 100

PRIO_URGENT = 0  # notifications with ntfy priority 4-5
PRIO_REPLY = 1   # command replies
PRIO_NORMAL = 2  # notifications with priority 3 (the default)
PRIO_LOW = 3     # notifications with priority 1-2, daily stats

PRIO_NAMES = {PRIO_URGENT: "urgent", PRIO_REPLY: "reply", PRIO_NORMAL: "normal", PRIO_LOW: "low"}


class OutboxFull(Exception):
    """The waiting notification backlog is full."""


class _Job:
    __slots__ = ("priority", "seq", "fn", "key", "expires_at", "label", "future", "done",
                 "source", "topic", "tag")

    def __init__(self, priority, seq, fn, key, expires_at, label, source=None, topic=None):
        self.priority, self.seq, self.fn, self.key = priority, seq, fn, key
        self.expires_at, self.label = expires_at, label
        self.source, self.topic, self.tag = source, topic, 0
        self.future = concurrent.futures.Future()
        self.done = False  # popped (sent, dropped or replaced by a re-queued copy)


class Outbox:
    def __init__(self, rate_per_minute: float = RATE_PER_MINUTE, burst: int = BURST, clock=time.monotonic):
        self.rate = rate_per_minute / 60.0
        self.burst = burst
        self.clock = clock
        self._tokens = float(burst)
        self._tokens_ts = clock()
        self._heap = []  # (priority, tag, seq, job); a merged job is re-pushed, the old entry skipped
        self._by_key = {}
        # Waiting (not done) jobs, kept up to date on every enter/leave so submit() is O(1)
        self._n_total = 0
        self._n_prio = {}
        self._n_source = {}
        self._n_topic = {}
        self._vt = 0  # virtual time: tag of the last job taken
        self._src_tag = {}  # last tag handed to a source that still has jobs waiting
        self._streak = 0  # urgent/reply sends in a row
        self._seq = itertools.count()
        self._cond = threading.Condition()
        self._thread = None
        self._last_backlog_log = float("-inf")
        self.stats = {"sent": 0, "merged": 0, "expired": 0, "failed": 0, "rejected": 0}

    # ---- submitting ----------------------------------------------------------

    def _class_cap(self, priority):
        return {PRIO_URGENT: 100, PRIO_REPLY: 100, PRIO_NORMAL: 250, PRIO_LOW: 100}.get(priority)

    def _refusal(self, n, priority, source, topic, batch=False):
        """Why n more jobs do not fit right now, or None. Call with the lock held.

        A batch (all subscribers of one publication) larger than a per-publisher, per-topic or class cap
        is still taken when nothing of that publisher, topic or class is waiting: the caps stop a
        backlog from growing, they must not make a big topic unpublishable."""
        def over(count, cap):
            return count + n > cap and (count > 0 or not batch)
        newcomer = (priority in (PRIO_NORMAL, PRIO_LOW) and source is not None
                    and source not in self._n_source and n <= NEWCOMER_BATCH)
        extra = NEWCOMER_EXTRA if newcomer else 0
        class_cap = self._class_cap(priority)
        if class_cap is not None:
            class_cap += extra
        if (priority in (PRIO_NORMAL, PRIO_LOW) and self._n_total + n > MAX_QUEUED + extra
                and (self._n_total > 0 or not batch)):
            return "backlog"
        if class_cap is not None and over(self._n_prio.get(priority, 0), class_cap):
            return "class"
        if source is not None and over(self._n_source.get(source, 0), 10 if priority == PRIO_REPLY else MAX_PER_SOURCE):
            return "source"
        if topic is not None and over(self._n_topic.get(topic, 0), MAX_PER_TOPIC):
            return "topic"
        return None

    def admit(self, n: int, priority: int = PRIO_NORMAL, source=None, topic=None) -> bool:
        """True if a batch of n jobs would be accepted now (not a reservation). The jobs are then
        submitted with admitted=True, which skips the caps for them."""
        if self._thread is None:
            return True
        with self._cond:
            return self._refusal(n, priority, source, topic, batch=True) is None

    def submit(self, fn, priority: int = PRIO_REPLY, key=None, expires_in: float | None = None,
               label: str = "", source=None, topic=None, admitted: bool = False) -> concurrent.futures.Future:
        """Queue fn() (a blocking send returning e.g. a msg_id); returns a Future with its result.
        A job the limits refuse gets a Future that already holds OutboxFull."""
        now = self.clock()
        expires_at = now + expires_in if expires_in is not None else None
        if self._thread is None:  # not started (tests): send right away
            job = _Job(priority, 0, fn, key, expires_at, label)
            self._run(job)
            return job.future
        with self._cond:
            old = self._by_key.get(key) if key is not None else None
            if old is not None and not old.done:
                # Same message waiting already: newest content, its place in line, the more urgent priority
                old.fn, old.label = fn, label or old.label
                old.expires_at = None if (old.expires_at is None or expires_at is None) else max(old.expires_at, expires_at)
                self.stats["merged"] += 1
                if priority < old.priority:
                    self._leave(old)
                    old.done = True  # skip the old heap entry; a copy goes in at the new priority
                    job = _Job(priority, old.seq, fn, key, old.expires_at, old.label, old.source, old.topic)
                    job.future = old.future
                    self._push(job)
                return old.future
            if not admitted and self._refusal(1, priority, source, topic) is not None:
                future = concurrent.futures.Future()
                future.set_exception(OutboxFull("Notification backlog full"))
                self.stats["rejected"] += 1
                if now - self._last_backlog_log >= 60:
                    self._last_backlog_log = now
                    logger.warning("Outbox: notification backlog full; rejecting jobs")
                return future
            job = _Job(priority, next(self._seq), fn, key, expires_at, label, source, topic)
            self._push(job)
            return job.future

    def _enter(self, job):
        """Count a waiting job and give it its fair-queue tag. Call with the lock held."""
        self._n_total += 1
        self._n_prio[job.priority] = self._n_prio.get(job.priority, 0) + 1
        if job.topic is not None:
            self._n_topic[job.topic] = self._n_topic.get(job.topic, 0) + 1
        if job.source is None:
            job.tag = self._vt
        else:
            self._n_source[job.source] = self._n_source.get(job.source, 0) + 1
            job.tag = max(self._vt, self._src_tag.get(job.source, 0)) + 1
            self._src_tag[job.source] = job.tag

    def _leave(self, job):
        """A waiting job is taken, expired or replaced. Call with the lock held."""
        self._n_total -= 1
        self._n_prio[job.priority] -= 1
        for table, name in ((self._n_topic, job.topic), (self._n_source, job.source)):
            if name is not None:
                table[name] -= 1
                if not table[name]:
                    del table[name]
        if job.source is not None and job.source not in self._n_source:
            self._src_tag.pop(job.source, None)

    def _push(self, job):
        self._enter(job)
        heapq.heappush(self._heap, (job.priority, job.tag, job.seq, job))
        if job.key is not None:
            self._by_key[job.key] = job
        self._cond.notify()

    # ---- worker --------------------------------------------------------------

    def start(self):
        if self._thread is None:
            self._thread = threading.Thread(target=self._loop, name="ntfy_outbox", daemon=True)
            self._thread.start()

    def _refill(self):
        now = self.clock()
        self._tokens = min(float(self.burst), self._tokens + (now - self._tokens_ts) * self.rate)
        self._tokens_ts = now

    def _candidate(self):
        """The job to send next: the head of the heap, except that urgent jobs and replies yield to
        the best normal/low job after PRIORITY_STREAK sends in a row. Call with the lock held."""
        head = self._heap[0][3]
        if (head.priority < PRIO_NORMAL and self._streak >= PRIORITY_STREAK
                and self._n_prio.get(PRIO_NORMAL, 0) + self._n_prio.get(PRIO_LOW, 0) > 0):
            alternative = min((e for e in self._heap if e[0] >= PRIO_NORMAL and not e[3].done), default=None)
            if alternative is not None:
                return alternative[3]
        return head

    def _next_job(self):
        """Blocks until a job may be sent now; drops expired jobs on the way. Call with the lock held."""
        while True:
            while self._heap and self._heap[0][3].done:
                heapq.heappop(self._heap)
            if not self._heap:
                self._cond.wait()
                continue
            job = self._candidate()
            if job.expires_at is not None and self.clock() >= job.expires_at:
                self._finish(job)
                if self._heap[0][3] is job:
                    heapq.heappop(self._heap)
                self.stats["expired"] += 1
                logger.debug(f"Outbox: dropped expired {job.label or 'job'}")
                job.future.set_result(None)
                continue
            self._refill()
            if self._tokens < 1:
                self._warn_backlog()
                # Wait for the next token; a more urgent job arriving meanwhile is picked then
                self._cond.wait((1 - self._tokens) / self.rate)
                continue
            self._finish(job)
            if self._heap[0][3] is job:  # otherwise it stays in the heap as a done entry
                heapq.heappop(self._heap)
            self._tokens -= 1
            self._vt = max(self._vt, job.tag)
            if job.priority < PRIO_NORMAL:
                self._streak += 1
            else:
                self._streak = 0
            return job

    def _warn_backlog(self):
        """Logs a waiting backlog at most once a minute. Call with the lock held."""
        now = self.clock()
        waiting = self._n_total
        if waiting >= BACKLOG_WARN and now - self._last_backlog_log >= 60:
            self._last_backlog_log = now
            logger.warning(f"Outbox: {waiting} messages waiting for the send limit "
                           f"({self.rate * 60:.0f}/min), about {waiting / (self.rate * 60):.0f} min to send them")

    def _finish(self, job):
        if not job.done:
            self._leave(job)
        job.done = True
        if job.key is not None and self._by_key.get(job.key) is job:
            del self._by_key[job.key]

    def _loop(self):
        while True:
            with self._cond:
                job = self._next_job()
            self._run(job)

    def _run(self, job):
        try:
            job.future.set_result(job.fn())
            self.stats["sent"] += 1
        except Exception as e:
            self.stats["failed"] += 1
            logger.error(f"Outbox: sending {job.label or 'message'} failed: {e}")
            job.future.set_exception(e)

    # ---- status --------------------------------------------------------------

    def waiting_total(self):
        with self._cond:
            return self._n_total

    def waiting(self) -> dict:
        """Jobs waiting, by priority name."""
        with self._cond:
            counts = {}
            for _, _, _, job in self._heap:
                if not job.done:
                    name = PRIO_NAMES.get(job.priority, str(job.priority))
                    counts[name] = counts.get(name, 0) + 1
            return counts


outbox = Outbox()

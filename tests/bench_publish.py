"""Before/after numbers for publishing, streams and UnifiedPush pushes on a generated dataset
(1,000 subscriptions; 20,000 stored notifications for the streams).

    python tests/bench_publish.py [--src DIR]    # DIR holds the bot.py to measure (default: this repo)

Prints, per POST and per delivery: RPC calls, database connections, CPU time, longest event-loop
stall and INFO log lines. Run it on main and on the branch to compare."""
import argparse
import asyncio
import logging
import os
import statistics
import sys
import tempfile
import time

parser = argparse.ArgumentParser()
parser.add_argument("--src", default=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
parser.add_argument("--latency-ms", type=float, default=0.0, help="simulated time of one RPC call")
args = parser.parse_args()
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, args.src)
os.environ["DB_PATH"] = os.path.join(tempfile.mkdtemp(), "bench.db")

import bot
import database
import loadgate


class Counter(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.lines = 0

    def emit(self, record):
        self.lines += 1


counter = Counter()
logging.getLogger("ntfy_bot").addHandler(counter)
logging.getLogger("ntfy_bot").propagate = False
logging.getLogger("ntfy_bot").setLevel(logging.INFO)


async def run(label, topic, subscribers, posts):
    with loadgate.Dataset(bot, database, big=300, subscriptions=1000, latency=args.latency_ms / 1000) as data:
        rows = []
        for i in range(posts):
            counter.lines = 0
            resp, snap = await data.post_measured(topic)
            assert resp.status == 200, resp.status
            snap["lines"] = counter.lines
            rows.append(snap)

        def avg(f):
            return statistics.mean(f(r) for r in rows)

        def first(f):
            return f(rows[0])
        total = lambda r, name: r["rpc"].get(name, 0)
        print(f"\n{label}: topic with {subscribers} chats, {posts} POSTs (1st = cold cache, rest warm)")
        print(f"{'':34}{'1st POST':>12}{'later POSTs':>14}")
        for name, f in (("chat-info RPC per POST", lambda r: total(r, "get_basic_chat_info")),
                        ("account-list RPC per POST", lambda r: total(r, "get_all_account_ids")),
                        ("send RPC per POST", lambda r: total(r, "send_msg")),
                        ("DB connections per POST", lambda r: r["connects"]),
                        ("INFO log lines per POST", lambda r: r["lines"]),
                        ("CPU ms per POST", lambda r: r["cpu"] * 1000),
                        ("CPU us per delivery", lambda r: r["cpu"] * 1e6 / max(1, total(r, "send_msg"))),
                        ("longest event-loop stall, ms", lambda r: r["max_stall"] * 1000)):
            later = statistics.mean(f(r) for r in rows[1:]) if len(rows) > 1 else float("nan")
            print(f"{name:34}{f(rows[0]):12.1f}{later:14.1f}")
        extra = [total(r, "get_basic_chat_info") + total(r, "get_all_account_ids") for r in rows]
        print(f"{'non-send RPC per delivery':34}{extra[0] / max(1, total(rows[0], 'send_msg')):12.3f}"
              f"{statistics.mean(e / max(1, total(r, 'send_msg')) for e, r in zip(extra[1:], rows[1:])):14.3f}")


async def measured(data, coro):
    data.reset_counters()
    cpu = time.process_time()
    result = await coro
    return result, data.connects, (time.process_time() - cpu) * 1000


async def run_streams():
    """A phone with 150 topics that reconnects with the id of the last message it saw, and `since=all`."""
    with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
        topics = [f"t{i}" for i in range(400)]
        data.fill_history(topics, 20000)
        marker = f"m19500t{int(time.time()) - 125}" if hasattr(database, "message_id") else "19500"

        async def catch_up(since):
            task, lines = await data.open_stream(topics[:150], since=since, poll=True)
            if task.result() is not None and getattr(task.result(), "status", 200) == 404:
                lines = []  # before 1.9.1: one request per topic
                for topic in topics[:150]:
                    lines += (await data.open_stream([topic], since=since, poll=True))[1]
            return lines
        print(f"\nC: 150 topics, {20000} stored notifications")
        for label, since in (("reconnect with the last id", marker), ("since=all", "all")):
            runs = [await measured(data, catch_up(since)) for _ in range(5)]
            print(f"{label:34}{runs[0][1]:4} DB connections{min(r[2] for r in runs):9.1f} ms CPU"
                  f"{sum(b'message' in line for line in runs[0][0]):7} messages")


async def run_pushes():
    if not hasattr(bot, "handle_up_post"):
        return
    bot.UNIFIEDPUSH_ENABLED, bot.UP_TOPIC_RATE_MAX, bot.UP_RATE_TOTAL = True, 10 ** 9, 10 ** 9
    bot.UP_RATE_PER_IP = 10 ** 9
    with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
        topics = [f"up{i:012}" for i in range(2000)]
        now = int(time.time())
        bot._up_topics.update((topic, bot.UpTopic(now, f"owner{i % 200}", saved=now)) for i, topic in enumerate(topics))
        data.fill_history(topics, 5000, up=True)
        rows = []
        for i in range(200):
            response, snap = await data.post_measured(topics[i % 50], body=b"\xff" * 4096)
            assert response.status == 200, response.status
            rows.append(snap)
        print("\nD: UnifiedPush message of 4,096 bytes, 2,000 registered topics, 5,000 stored pushes, 200 POSTs")
        print(f"{'DB connections per POST':34}{statistics.mean(r['connects'] for r in rows):12.1f}")
        print(f"{'RPC per POST':34}{sum(sum(r['rpc'].values()) for r in rows):12}")
        print(f"{'CPU ms per POST (mean, max)':34}{statistics.mean(r['cpu'] for r in rows) * 1000:12.2f}"
              f"{max(r['cpu'] for r in rows) * 1000:10.2f}")


async def main():
    print(f"bot {getattr(bot, 'VERSION', '?')} from {args.src}, RPC latency {args.latency_ms} ms")
    await run("A", "big", 300, 20)
    await run("B", "topic5", 10, 40)
    await run_streams()
    await run_pushes()


asyncio.run(main())

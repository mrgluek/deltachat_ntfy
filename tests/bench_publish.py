"""Before/after numbers for the publish path on a generated dataset (1,000 subscriptions).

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


async def main():
    print(f"bot {getattr(bot, 'VERSION', '?')} from {args.src}, RPC latency {args.latency_ms} ms")
    await run("A", "big", 300, 20)
    await run("B", "topic5", 10, 40)


asyncio.run(main())

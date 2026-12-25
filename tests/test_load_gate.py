"""Load gate for the HTTP publish path (owner rule 2026-11-20).

What runs how often: every POST to a topic (about 100 a day on de2 now; up to RATE_LIMIT_MAX per IP per
minute allowed) and every delivery (one outbox job per subscriber chat, 50 a minute). Production size
today: 80 subscriptions, 3 per topic; designed for 1,000 subscriptions and a topic with 300 chats.

These tests assert bounds on RPC calls, database connections, log lines and event-loop blocking per
POST and per delivery, with a generated dataset of 1,000 subscriptions. They fail on 1.7.2."""
import asyncio
import logging
import sys
import os
import threading
import time
import unittest
from unittest.mock import patch

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("DB_PATH", "test_ntfy_loadgate.db")

import bot
import database
import loadgate
from outbox import Outbox, PRIO_NORMAL


class TestPublishLoad(unittest.TestCase):
    def run_async(self, coro):
        return asyncio.run(coro)

    def test_warm_post_makes_no_chat_rpc_and_one_connection(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            async def scenario():
                first, _ = await data.post_measured()   # cold: fills the route and subscriber caches
                second, warm = await data.post_measured()
                return first, second, warm
            first, second, warm = self.run_async(scenario())
            self.assertEqual((first.status, second.status), (200, 200))
            self.assertEqual(warm["rpc"].get("get_basic_chat_info", 0), 0)
            self.assertEqual(warm["rpc"].get("get_all_account_ids", 0), 0)
            self.assertEqual(warm["rpc"].get("send_msg"), 300)  # one send per delivery, nothing else
            self.assertLessEqual(warm["connects"], 1)

    def test_cold_post_rpc_is_one_lookup_per_subscriber(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            _, cold = self.run_async(data.post_measured())
            self.assertEqual(cold["rpc"].get("get_basic_chat_info"), 300)  # 1 account: 1 each, once
            self.assertEqual(cold["rpc"].get("get_all_account_ids", 0), 0)  # each subscription knows its account

    def test_two_accounts_cold_cost_is_bounded_and_warm_is_free(self):
        with loadgate.Dataset(bot, database, big=100, subscriptions=1000, accounts=(2, 1)) as data:
            async def scenario():
                _, cold = await data.post_measured()
                _, warm = await data.post_measured()
                return cold, warm
            cold, warm = self.run_async(scenario())
            self.assertEqual(cold["rpc"]["get_basic_chat_info"], 100)  # the chat's own account only
            self.assertEqual(warm["rpc"].get("get_basic_chat_info", 0), 0)

    def test_fan_out_does_not_run_on_the_event_loop(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            loop_thread = []

            async def scenario():
                loop_thread.append(threading.get_ident())
                return await data.post_measured()
            _, snap = self.run_async(scenario())
            for call in ("get_basic_chat_info", "send_msg"):
                self.assertNotIn(loop_thread[0], snap["threads"][call], call)

    def test_event_loop_is_not_stalled_by_a_cold_fan_out(self):
        # 300 chat lookups of 2 ms each: 0.6 s of blocking if they ran on the loop
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000, latency=0.002) as data:
            _, snap = self.run_async(data.post_measured())
            self.assertLess(snap["max_stall"], 0.2)

    def test_one_notification_text_per_kind_not_per_subscriber(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            real = bot.format_notification
            with patch.object(bot, "format_notification", wraps=real) as fmt:
                self.run_async(data.post())
            self.assertLessEqual(fmt.call_count, 2)

    def test_log_lines_per_post_do_not_grow_with_subscribers(self):
        with loadgate.Dataset(bot, database, big=300, subscriptions=1000) as data:
            with self.assertLogs("ntfy_bot", level="INFO") as logs:
                self.run_async(data.post())
            self.assertLessEqual(len(logs.output), 3)

    def test_topic_names_are_not_logged(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            with self.assertLogs("ntfy_bot", level="INFO") as logs:
                self.run_async(data.post())
            self.assertNotIn("big", "\n".join(logs.output))

    def test_gone_chat_is_not_looked_up_again_on_every_post(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10, accounts=(1,)) as data:
            def gone(acc_id, chat_id):
                data.rpc._note("get_basic_chat_info")
                raise RuntimeError(loadgate.GONE)
            data.rpc.get_basic_chat_info = gone
            async def scenario():
                await data.post()
                data.reset_counters()
                await data.post()
            self.run_async(scenario())
            self.assertEqual(data.rpc.calls.get("get_basic_chat_info", 0), 0)

    def test_subscriber_change_is_seen_by_the_next_post(self):
        with loadgate.Dataset(bot, database, big=3, subscriptions=10) as data:
            async def scenario():
                await data.post()
                database.subscribe(777, "big")
                data.reset_counters()
                await data.post()
            self.run_async(scenario())
            self.assertEqual(data.rpc.calls["send_msg"], 4)


class TestOutboxLoad(unittest.TestCase):
    def test_submit_does_not_scan_the_queue(self):
        class CountingList(list):
            scans = 0

            def __iter__(self):
                CountingList.scans += 1
                return super().__iter__()

        ob = Outbox(rate_per_minute=60, burst=1000)
        ob._thread = object()  # queue without a worker
        ob._heap = CountingList()
        for i in range(240):
            ob.submit(lambda: None, priority=PRIO_NORMAL, source=f"ip:{i % 7}")
        self.assertEqual(CountingList.scans, 0)
        self.assertEqual(ob.waiting_total(), 240)


if __name__ == "__main__":
    unittest.main()

"""CPU of the Web Push operations and memory of an idle device, for the CHANGELOG:

    python tests/bench_autopush.py

A dataset at the caps (500 devices, 10,000 channels, 5,000 stored pushes of 3 KB). CPU is the median per
operation. Memory is the growth of a server process (ps rss) per idle connection, next to an idle /ws stream."""
import asyncio
import functools
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.append(os.path.dirname(HERE))
TMP = tempfile.TemporaryDirectory()
os.environ.setdefault("DB_PATH", os.path.join(TMP.name, "bench.db"))

import aiohttp
from aiohttp import web

import autopush
import bot
import database

DEVICES, CHANNELS, PEERS = 500, 20, 500


def fill():
    now = int(time.time())
    conn = database._connect()
    conn.execute("INSERT OR REPLACE INTO config VALUES ('bot_url', 'https://push.example.org')")
    conn.executemany("INSERT INTO ap_clients (uaid_hash, created_at, last_seen, owner) VALUES (?, ?, ?, 'o')",
                     [(autopush.digest(f"{i:032x}"), now, now) for i in range(DEVICES)])
    conn.executemany("INSERT INTO ap_channels VALUES (?, ?, ?, NULL, ?)",
                     [(autopush.digest(f"t{i}-{c}"), autopush.digest(f"{i:032x}"), f"app{c}", now)
                      for i in range(DEVICES) for c in range(CHANNELS)])
    conn.executemany("INSERT INTO ap_messages (id, uaid_hash, channel_id, data, headers, expires_at) "
                     "VALUES (?, ?, 'app0', ?, '{\"encoding\": \"aes128gcm\"}', ?)",
                     [(f"m{i}", autopush.digest(f"{i % DEVICES:032x}"), b"x" * 3000, now + 3600) for i in range(5000)])
    conn.commit()
    conn.close()


def median_ms(function, runs=1000):
    times = []
    for i in range(runs):
        started = time.process_time()
        function(i)
        times.append(time.process_time() - started)
    return 1000 * statistics.mean(times) if statistics.median(times) == 0 else 1000 * statistics.median(times)


def cpu():
    device = autopush.digest(f"{1:032x}")
    op = functools.partial

    def store(i):
        database.ap_transaction([lambda c: database.ap_store(c, device, "app1", f"n{i}", None, b"x" * 3000,
                                                             '{"encoding": "aes128gcm"}', int(time.time()) + 60, 100)])

    def remove(count, i):
        database.ap_transaction([op(lambda j, c: database.ap_remove(c, device, f"n{j}"), i * count + j)
                                 for j in range(count)])

    def load(i):
        database.ap_transaction([lambda c: database.ap_pending(c, autopush.digest(f"{i % DEVICES:032x}"), 0, 50)])

    from test_autopush import Vapid
    vapid = Vapid()
    header = vapid.header()["Authorization"]
    key = autopush.hashlib.sha256(autopush.vapid_key(vapid.public)).hexdigest()
    print(f"VAPID check            {median_ms(lambda i: autopush.vapid_problem(header, '', key, 'https://push.example.org')):.3f} ms")
    print(f"store a push           {median_ms(store):.3f} ms")
    print(f"remove one ack         {median_ms(op(remove, 1), 400):.3f} ms")
    print(f"remove 20 acks at once {median_ms(op(remove, 20), 40):.3f} ms")
    print(f"load stored pushes     {median_ms(load):.3f} ms")
    print(f"trim at 5,000 pushes   {median_ms(lambda i: database.ap_transaction([lambda c: database.ap_trim(c, 5000)]), 100):.3f} ms")
    started = time.process_time()
    database.ap_load()
    print(f"load 10,000 channels   {1000 * (time.process_time() - started):.1f} ms (once at start)")


async def serve(port):
    bot.AUTOPUSH_ENABLED = True
    bot.MAX_STREAMS_PER_IP = 10 ** 6
    bot.web_server_loop = asyncio.get_running_loop()
    bot.load_autopush()
    runner = bot.make_runner(bot.build_app())
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", port).start()
    print("ready", flush=True)
    await asyncio.Event().wait()


async def memory(path, hello):
    import socket
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    server = subprocess.Popen([sys.executable, os.path.abspath(__file__), "serve", str(port)], stdout=subprocess.PIPE,
                              stderr=subprocess.DEVNULL, text=True)
    try:
        while server.stdout.readline().strip() != "ready":
            pass
        rss = lambda: int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(server.pid)]))
        sockets = []
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0)) as session:
            async def connect(i):
                ws = await session.ws_connect(f"http://127.0.0.1:{port}{path}",
                                              headers={"X-Forwarded-For": f"198.51.{i // 250}.{i % 250 + 1}"})
                if hello:
                    await ws.send_str(json.dumps({"messageType": "hello", "uaid": f"{i:032x}"}))
                await ws.receive()
                sockets.append(ws)
            await connect(0)
            before = rss()
            for i in range(1, PEERS):
                await connect(i)
            await asyncio.sleep(1)
            grown = rss() - before
            await asyncio.gather(*(ws.close() for ws in sockets))
        return grown / (PEERS - 1)
    finally:
        server.terminate()
        server.wait()


def main():
    if sys.argv[1:2] == ["serve"]:
        asyncio.run(serve(int(sys.argv[2])))
        return
    fill()
    print(f"idle /ws stream        {asyncio.run(memory('/bench/ws', False)):.1f} KB")
    # Each device has stored pushes, which the server sends and then holds nothing of
    print(f"idle Sunup device      {asyncio.run(memory('/', True)):.1f} KB (10 stored pushes of 3 KB sent to each)")
    cpu()


if __name__ == "__main__":
    main()

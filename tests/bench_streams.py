"""CPU and memory of the web server with 500 open streams, over real connections from another process.

    python tests/bench_streams.py [--src DIR] [--kind json|ws] [--streams 500] [--idle 60]

DIR holds the bot.py to measure (default: this repo); versions before 2.0.0 have only json."""
import argparse
import asyncio
import logging
import os
import subprocess
import sys
import tempfile
import time

parser = argparse.ArgumentParser()
parser.add_argument("--src", default=os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
parser.add_argument("--kind", default="json", choices=("json", "ws"))
parser.add_argument("--streams", type=int, default=500)
parser.add_argument("--idle", type=float, default=60)
parser.add_argument("--connect", type=int, help=argparse.SUPPRESS)  # the client process: a port
args = parser.parse_args()
TOPIC = "upAbCd1234EfGh"


async def client():
    import aiohttp
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0),
                                     timeout=aiohttp.ClientTimeout(total=None)) as session:
        async def follow(i):
            url = f"http://127.0.0.1:{args.connect}/{TOPIC},own{i}/{args.kind}"
            headers = {"X-Forwarded-For": f"198.51.{i // 250}.{i % 250 + 1}"}
            if args.kind == "ws":
                async with session.ws_connect(url, headers=headers) as ws:
                    async for _ in ws:  # answers pings
                        pass
            else:
                async with session.get(url, headers=headers) as response:
                    async for _ in response.content:
                        pass
        await asyncio.gather(*(follow(i) for i in range(args.streams)))


def rss_mb():
    with open("/proc/self/status") as status:
        return next(int(line.split()[1]) / 1024 for line in status if line.startswith("VmRSS"))


async def server():
    sys.path.insert(0, args.src)
    os.environ.update(DB_PATH=os.path.join(tempfile.mkdtemp(), "bench.db"), UNIFIEDPUSH_ENABLED="1")
    import bot
    from aiohttp import web
    logging.disable(logging.CRITICAL)
    bot.web_server_loop = asyncio.get_running_loop()
    bot.UP_TOPIC_RATE_MAX = bot.UP_RATE_TOTAL = bot.UP_RATE_PER_IP = 10 ** 9
    runner = bot.make_runner(bot.build_app())
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    before = rss_mb()
    peers = subprocess.Popen([sys.executable, __file__, "--connect", str(port), "--kind", args.kind,
                              "--streams", str(args.streams)])
    try:
        started = time.process_time()
        while len(bot.listeners.get(TOPIC, ())) < args.streams:
            await asyncio.sleep(0.05)
        await asyncio.sleep(1)
        opened, memory = time.process_time() - started, rss_mb() - before
        started = time.process_time()
        await asyncio.sleep(args.idle)
        idle = (time.process_time() - started) / args.idle * 60
        started, pushes = time.process_time(), 100
        for _ in range(pushes):
            await asyncio.to_thread(bot.store_and_push, TOPIC, "", "x" * 4096, 0, up=True)
            while any(stream.q.qsize() for stream in bot.listeners[TOPIC]):
                await asyncio.sleep(0.001)
        push = (time.process_time() - started) / pushes
        print(f"bot {bot.VERSION} {args.kind:4} {args.streams} streams: open {opened * 1000 / args.streams:.2f} ms each, "
              f"memory {memory * 1024 / args.streams:.0f} KB each, idle {idle * 1000:.0f} ms CPU a minute, "
              f"one 4 KB push to all {push * 1000:.1f} ms")
    finally:
        peers.kill()


asyncio.run(client() if args.connect else server())

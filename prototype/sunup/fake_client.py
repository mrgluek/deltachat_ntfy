#!/usr/bin/env python3
"""Local check of server.py: starts it on free ports, then plays both the Sunup app and a sender."""
import asyncio
import base64
import json
import pathlib
import socket
import subprocess
import sys
import tempfile
import uuid

import aiohttp

SERVER = pathlib.Path(__file__).with_name("server.py")
PAYLOAD = b"not-really-encrypted-payload"
KEY = "BFakeVapidPublicKeyForTheLocalCheck"
SECRET_HEADER = "vapid t=fake.jwt.signature, k=" + KEY


def free_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


async def receive(ws):
    return json.loads((await ws.receive(timeout=3)).data)


async def nothing_more(ws):
    try:
        message = await ws.receive(timeout=0.3)
    except TimeoutError:
        return True
    raise AssertionError(f"unexpected {message.type.name}")


async def connect(session, base, uaid=None):
    ws = await session.ws_connect(base + "/")
    # Byte for byte what Sunup sends
    await ws.send_str('{"messageType":"hello","uaid":"%s"}' % uaid if uaid else '{"messageType":"hello"}')
    hello = await receive(ws)
    assert hello["messageType"] == "hello" and hello["status"] == 200 and hello["use_webpush"] is True
    assert len(hello["uaid"]) == 32
    return ws, hello["uaid"]


async def register(ws, channel, key=None):
    await ws.send_json({"messageType": "register", "channelID": channel, **({"key": key} if key else {})})
    reply = await receive(ws)
    assert reply["messageType"] == "register" and reply["channelID"] == channel and reply["status"] == 200
    return reply["pushEndpoint"]


async def push(session, endpoint, body=PAYLOAD, ttl="60", encoding="aes128gcm", extra=None):
    headers = {key: value for key, value in (("TTL", ttl), ("Content-Encoding", encoding)) if value is not None}
    async with session.post(endpoint, data=body, headers={**headers, **(extra or {})}) as response:
        return response.status, response.headers


def payload_of(notification):
    assert notification["messageType"] == "notification" and notification["headers"]["encoding"] == "aes128gcm"
    return base64.urlsafe_b64decode(notification["data"] + "==")


async def ack(ws, notification):
    await ws.send_json({"messageType": "ack", "updates": [
        {"channelID": notification["channelID"], "version": notification["version"]}]})


async def scenario(base, control):
    secrets_seen = [KEY, "fake.jwt", PAYLOAD.decode(), base64.urlsafe_b64encode(PAYLOAD).decode().rstrip("=")]
    async with aiohttp.ClientSession() as session:
        async with session.get(base + "/") as response:
            assert response.status == 200

        ws, uaid = await connect(session, base)
        first, second = str(uuid.uuid4()), str(uuid.uuid4())
        plain = await register(ws, first)
        keyed = await register(ws, second, KEY)
        assert plain.startswith(base + "/wpush/v1/") and keyed.startswith(base + "/wpush/v2/")
        secrets_seen += [uaid, first, second, plain.rsplit("/", 1)[1], keyed.rsplit("/", 1)[1]]

        await ws.send_str("{}")
        assert await receive(ws) == {}
        await ws.ping()

        # Connected: the push arrives at once
        status, headers = await push(session, keyed, extra={"Authorization": SECRET_HEADER, "Urgency": "high"})
        assert status == 201 and headers["TTL"] == "60" and "/m/" in headers["Location"]
        got = await receive(ws)
        assert got["channelID"] == second and payload_of(got) == PAYLOAD
        await ack(ws, got)

        # Offline: stored, delivered once after reconnecting; TTL 0 is dropped
        await ws.close()
        await asyncio.sleep(0.2)
        for body, ttl in ((b"one", "60"), (b"never", "0"), (b"two", "60")):
            assert (await push(session, plain, body, ttl))[0] == 201
        ws, same = await connect(session, base, uaid)
        assert same == uaid
        waiting = [await receive(ws), await receive(ws)]
        assert [payload_of(n) for n in waiting] == [b"one", b"two"]
        for notification in waiting:
            await ack(ws, notification)
        await nothing_more(ws)

        # A second connection of the same device replaces the first
        newer, _ = await connect(session, base, uaid)
        assert (await ws.receive(timeout=3)).type != aiohttp.WSMsgType.TEXT
        ws = newer
        await nothing_more(ws)

        # Refusals
        assert (await push(session, plain, ttl=None))[0] == 400
        assert (await push(session, plain, encoding="gzip"))[0] == 400
        assert (await push(session, plain, b"x" * 4097))[0] == 413
        assert (await push(session, base + "/wpush/v1/nothing"))[0] == 410
        assert (await push(session, plain, b"x" * 4096))[0] == 201
        await ack(ws, await receive(ws))

        # The test push of the control port
        async with session.post(control + "/test") as response:
            assert response.status == 200 and "2 sent" in await response.text()
        for _ in range(2):
            got = await receive(ws)
            assert payload_of(got).startswith(b"title=Test&message=")
            await ack(ws, got)

        await ws.send_json({"messageType": "unregister", "channelID": first})
        assert await receive(ws) == {"messageType": "unregister", "channelID": first, "status": 200}
        assert (await push(session, plain))[0] == 410
        await ws.close()

        # An unknown device id (for example after a server restart) is replaced
        ws, new = await connect(session, base, "0" * 32)
        assert new != "0" * 32
        await ws.close()
        await asyncio.sleep(0.2)
    return secrets_seen


async def main():
    port, control_port = free_port(), free_port()
    base, control = f"http://127.0.0.1:{port}", f"http://127.0.0.1:{control_port}"
    with tempfile.TemporaryFile("w+") as output:
        server = subprocess.Popen([sys.executable, str(SERVER), "--public-url", base, "--port", str(port),
                                   "--control-port", str(control_port)], stdout=output, stderr=subprocess.STDOUT)
        try:
            for _ in range(100):
                try:
                    socket.create_connection(("127.0.0.1", control_port), timeout=1).close()
                    break
                except OSError:
                    await asyncio.sleep(0.05)
            secrets_seen = await scenario(base, control)
        finally:
            server.terminate()
            server.wait(timeout=5)
            output.seek(0)
            log = output.read()
            print(log)
    leaked = [value for value in secrets_seen if value in log]
    assert not leaked, f"the log contains {len(leaked)} secret value(s)"
    assert "internal error" not in log and "Traceback" not in log
    print("OK: all checks passed, no ids, keys, tokens or payloads in the log")


if __name__ == "__main__":
    asyncio.run(main())

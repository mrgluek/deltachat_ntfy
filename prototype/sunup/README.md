# Sunup prototype

A throwaway server to try the [Sunup](https://codeberg.org/Sunup/android) UnifiedPush distributor on a real
phone: Sunup connects over a WebSocket (the Mozilla Autopush protocol), registers apps, and receives their
Web Push messages. It is not part of the bot and is not meant to be kept running.

What it does not do:

- Nothing is saved. After a restart every device gets a new id and registers again, and old push addresses
  answer 410.
- VAPID signatures are not checked: whoever knows a push address can push to it.
- There is no access control: whoever knows the server address can connect and register (up to 20 devices).
- No rate limits.

## Run

Python 3.11 or newer, from the repository root:

```sh
python3 -m venv venv
./venv/bin/pip install --require-hashes -r requirements.txt
./venv/bin/python prototype/sunup/server.py --public-url https://push-test.example.org
```

`--public-url` is the HTTPS address that will be entered in Sunup. The server listens on `127.0.0.1:8765`
(`--host`, `--port`) and takes test commands on `127.0.0.1:8766` (`--control-port`).

Local check without a phone (starts its own server and plays Sunup and a sender):

```sh
./venv/bin/python prototype/sunup/fake_client.py
```

## Reverse proxy

- HTTPS with a publicly trusted certificate, on a host name of its own (for example a test subdomain).
- Forward every path of that host to port 8765, including the WebSocket upgrade on `/`.
- Never forward port 8766.
- Idle timeout of at least 300 seconds (the server pings after 240 seconds of silence).
- No access log for this host: push addresses are secrets.

Caddy:

```
push-test.example.org {
    reverse_proxy 127.0.0.1:8765
}
```

nginx, inside the `server` block:

```
location / {
    proxy_pass http://127.0.0.1:8765;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_read_timeout 600s;
    access_log off;
}
```

A proxy running in a container cannot reach the host's `127.0.0.1`. Start the server with `--host` set to an
address the container can reach (such as the Docker bridge address), not one open to the internet.

Check: `curl https://push-test.example.org/` answers `Autopush prototype`.

## On the phone

Changing Sunup's server moves every app that uses it to this server. Use a phone, or a Sunup installation,
with no apps you depend on: after the prototype stops, their old addresses are gone, and an application
server that gets an error may delete the subscription.

1. Install **Sunup** and **UP-Example** (both on F-Droid). Allow notifications.
2. In Sunup, change the push server to `https://push-test.example.org`. Expected: a success message, and
   `hello` in the log. A short `register`/`unregister` pair is Sunup checking the address.
3. In UP-Example, tap **Register** and choose Sunup (**Change distributor** if it took another one).
   Expected: `register` in the log.
4. Tap **Send notification**. This is a real encrypted Web Push sent by the phone itself. Expected: a
   notification, and `push ... -> 201 sent`, then `ack`.
5. On the server: `curl -X POST http://127.0.0.1:8766/test`. Expected: a notification "Server test 1 ...",
   then `ack`. This message goes to every registered app; `?ttl=86400` keeps it longer than the default
   10 minutes.
6. Airplane mode for a few minutes, send three test pushes, then switch it off. Expected: three `ack`s, no
   repeats after a further reconnect.
7. Screen off for an hour, then overnight: `sleep 3600; curl -X POST http://127.0.0.1:8766/test`. Note
   when the notification arrives, and whether battery optimisation is on for Sunup.
8. Switch between Wi-Fi and mobile data a few times, then send a test push.
9. Restart the server. Expected: `hello uaid=unknown, replaced`, then `register` without doing anything on
   the phone.
10. Optional, VAPID: in UP-Example's menu enable **Developer mode**, turn on **VAPID**, tap **Reregister**,
    then **Send notification**. Expected: `key=yes`, `/wpush/v2/` and `authorization=vapid`.
11. **Unregister** in UP-Example (`unregister` in the log), and set Sunup back to its previous server.

## Reading the log

`<` is from the phone, `>` is to the phone, `cN` is a connection. `uaid#`, `ch#` and `v#` are short names for
the device, channel and message ids. `sent` only means written to the connection: `ack` shows that the message
arrived. A message without `ack` stays in memory until its TTL ends and is sent again on the next connection.

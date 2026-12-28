# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.2.0] - 2026-12-28

A new home page. No new settings or dependencies.

### Changed
- The home page is in English and Russian, with a switch at the top: Russian for Russian-language browsers, and the choice is remembered. A link to the source code (MIT) is next to it.
- The home page first says what the bot is for, then how to add it, subscribe and send a notification.
- The bot's QR code is an image shown on click, instead of text characters.
- The page fits a phone screen.

### Added
- When UnifiedPush or Sunup is on and the address is set with `/url`, the home page says how to use it. `UP_TOKEN` is never shown.
- When `AUTH_TOKEN` is set, the page says that publishing needs a token.

### Fixed
- A home page requested while the bot was starting stayed without the invite link until the cache was cleared.
- An error while reading the invite link is no longer written into the page.

## [2.1.0] - 2026-12-28

Web Push for Sunup, a UnifiedPush distributor that speaks Mozilla's Autopush protocol. Off by default.

### Deploy notes
- With `AUTOPUSH_ENABLED` unset the bot behaves as 2.0.1. To turn it on, set `AUTOPUSH_ENABLED=1` and make sure the public address is set with `/url`. Then enter that address as the push server in Sunup.
- One new dependency, `cryptography` (with `cffi` and `pycparser`), installed by the image build.
- The database gets three new tables. Rolling back to 2.0.1 keeps working and ignores them; phones with Sunup then have to be set to another push server.
- Caddy needs no change. With nginx the WebSocket upgrade headers are needed on `/` too.
- Switching the setting off again while phones are registered makes `/wpush/` answer `503`, not `404`, so subscriptions survive a pause. A rollback to 2.0.1 answers `404`, which app servers may take as the end of the subscription.
- Not tried with the Sunup app yet: what the server does follows from its source. The log shows each connection, registration, push and acknowledgement (short hashes only) to check the first real test.

### Added
- With `AUTOPUSH_ENABLED=1`, on the same address and port as ntfy: the Autopush WebSocket on `GET /` and Web Push on `POST /wpush/v1/<token>` and `/wpush/v2/<token>`, with VAPID ([RFC 8292](https://www.rfc-editor.org/rfc/rfc8292)) for apps that give a key. See README, "Sunup".
- Limits like those of the ntfy UnifiedPush side, with the same settings and shared counts for pushes; `UP_TOKEN` as `?auth=` in the address entered in Sunup. Connected devices are counted apart from the streams, IPv6 ones per /64 and per /48. In a full registry a recent push keeps a device while its address holds at most 20. New: `AP_CLIENTS_MAX`, `AP_CHANNELS_PER_CLIENT`, `AP_CONNECTIONS_MAX`, `AP_CONNECTIONS_PER_IP`, `AP_PING_SECONDS`.
- A temporary refusal of a push is `503` with `Retry-After: 60`, never a 4xx.
- The Matrix gateway accepts the addresses of Sunup channels without a VAPID key.
- The admin's `/stats` shows Sunup counts.

### Load
What runs how often, with Sunup on (nothing runs when it is off):

| When | Database | Measured CPU |
|---|---|---|
| A push | one transaction, shared by pushes that arrive together; none for `TTL: 0` or a refused push | 0.6 ms to store, 0.06 ms to check a VAPID signature |
| Acknowledgements | at most one transaction a second for all devices | 0.3 ms, for one or for 20 |
| A device reconnects | one query; the last-seen time at most every 6 hours | 0.3 ms |
| Registrations | those that arrive together are one transaction | |
| A new device in a full registry | no query of its own | 0.07 ms to pick a place among 500 devices |
| Idle device | none: a ping after 240 s of silence | about 23 KB of memory (an idle `/ws` stream: 21 KB) |
| Every 100 stored pushes, and hourly | one transaction | 0.3 ms with 5,000 stored pushes |
| Start | two queries | 6 ms for 10,000 channels |

At the limit of 1,200 accepted pushes a minute, each signed and acknowledged by itself, that is about 1.2 s of CPU a minute, 2 % of one core. Measured with `tests/bench_autopush.py` on a development Mac with Python 3.11, with 500 devices, 10,000 channels and 5,000 stored pushes; a server is slower. `tests/test_load_gate.py` asserts the bounds with 500 connected devices and 10,000 channels. There is no new timer: the hourly pass runs with the existing cleanup.

## [2.0.1] - 2026-12-28

### Deploy notes
- No new settings and no database change.

### Fixed
- A UnifiedPush push that meets a temporary limit (per sending address, per topic or the shared total) is answered with `503` and `Retry-After: 60` instead of `429`, and so is a push whose body comes too slowly (before: `408`). Some app servers take any 4xx answer, `429` included, to mean that the subscription is gone, so a short limit could stop a phone's pushes until the app registered again.
- Unchanged: `410` for an expired topic, `507` for a topic that no phone has subscribed to, `413` for a push above 4,096 bytes. The Matrix gateway still answers `429`, after which a homeserver tries again, and ordinary topics keep their answers.

### Load
- No new work: a refused push costs what it did before.

## [2.0.0] - 2026-12-25

The second part of UnifiedPush: subscriptions over WebSocket and a push gateway for Matrix.

### Deploy notes
- No new settings. The database gets one more index at the first start. Rolling back to 1.9.1 keeps working; phones set to WebSocket then have to be set back to the JSON stream.
- For Matrix, `/url` must be the public address of the bot as it is entered in the ntfy app.
- Caddy needs no change. Optional: `stream_close_delay` keeps WebSocket connections open when Caddy reloads its configuration (README, "Reverse Proxy").

### Added
- `GET /<topic>[,<topic>...]/ws`: the same subscription as `/json` over WebSocket, for ordinary topics too. It runs through the same code: the same limits (one count for both kinds), queue, history, `since` and refusals, which come as a status code before the connection is upgraded. Pings take the place of `keepalive` lines, and a client that answers none is disconnected.
- Matrix push gateway, with `UNIFIEDPUSH_ENABLED=1`: `GET` and `POST /_matrix/push/v1/notify`. A notification goes to the push topic that its pushkey names, through the same limits as any other push. Only push topics under the bot's own address are accepted, and the bot never requests an address from a notification.

### Changed
- A connection does not outlive its stream when the client has stopped reading: it is dropped with the stream, and after `poll=1` when the client has not taken the rest of the answer within 2 minutes. Before, the stream slot was free, but the connection and up to 64 KB of unsent data stayed until the client went away. A slow client still gets the whole answer.
- `keepalive` lines come every 45 seconds whether or not there were messages in between. Existing `/json` clients see no other change.

### Fixed
- A push to a topic that is not registered, because a limit was reached, is delivered to the connected phone but no longer stored, as the README says. Its `id` has the form `t<unix time>x<random>` and works in `since`. If the phone leaves while the push is being received, the sender gets 507 and can try again.
- The list of registered push topics in the database always ends up as it is in memory. Before, two changes to one topic at the same moment could be written in the wrong order, and after a restart a topic was missing or a dropped one was back.
- A reconnect with an old `id` reads only the messages of the requested topics, not everything stored since then.

### Load
What runs how often, and over how many items:
- A WebSocket stream costs what a JSON stream costs: one query when it opens, a check in memory every 5 seconds, one ping and its answer every 45 seconds. No database, no RPC. At most 500 streams of both kinds.
- A message is made into JSON once for all streams of both kinds.
- Matrix push: what any push costs, one database transaction. A refused one costs none. The public address is read from the database at most every 30 seconds. At most 1,200 pushes a minute in all.
- No new timer or thread.
- Catching up with an old `id` (18 hours, 25,000 stored messages; CPU ms, median of 60 runs in the project's image). Adding a message costs the same with the new index, 0.12 ms:

| | before | 2.0.0 |
| --- | --- | --- |
| 20 topics without messages | 2.71 | 0.10 |
| 20 topics with 940 messages to send | 4.91 | 2.27 |
| 150 topics, an `id` from 2 minutes ago | 0.14 | 0.33 |

- Measured with `tests/bench_streams.py` (500 real connections from another process, Python 3.11 in the project's image, three runs each):

| 500 streams | 1.9.1 JSON | 2.0.0 JSON | 2.0.0 WebSocket |
| --- | --- | --- | --- |
| idle: CPU ms per minute, all together | 102-182 | 80-160 | 126-173 |
| one 4 KB push to all: CPU ms | 6.5-6.9 | 6.5-6.8 | 7.7-7.9 |
| opening one: CPU ms | 0.12-0.14 | 0.13-0.15 | 0.13-0.17 |
| memory per stream, KB | 15 | 15-16 | 19 |
- `tests/test_load_gate.py` holds 500 real connections: one push to all of them is one transaction and one JSON text, idle ones do not touch the database, and 500 clients that do not read are all dropped with at most 512 KB queued for each. The tests fail when these bounds are taken out, and the last one fails on 1.9.1.

## [1.9.1] - 2026-12-25

The bot can be the push server of the ntfy Android app (UnifiedPush, off by default), and its JSON streams now work the way that app uses them.

### Deploy notes
- Nothing to do for the stream changes. UnifiedPush is switched on with `UNIFIEDPUSH_ENABLED=1` in `.env`; all other new settings have defaults (README, "UnifiedPush" and "Limits").
- Before switching it on, a look at which topics have the form of a push topic (`up` and 12 letters or digits): `SELECT topic FROM subscriptions WHERE length(topic) = 14 AND topic GLOB 'up*' UNION SELECT topic FROM channels WHERE length(topic) = 14 AND topic GLOB 'up*';`. They stay ordinary topics.
- The database gets two columns, an index and a table at the first start. Rolling back to 1.9.0 keeps working.

### Visible to existing `/json` clients
- **The `id` of a message is `m<number>t<unix time>`**, the same live, in the history and in the reply to the POST. Before, it was a number in the history, `ntfy-<milliseconds>` live and `ntfy-compat` in the reply, so a client could not tell that it had a message already. Clients must treat it as text. Old ids still work in `since`.
- **`since=none` sends no history.** Before, it was not known and sent everything.
- `poll=1` without `since` sends all stored messages (before: none). A stream without `since` still sends no history.
- An old live id (`ntfy-<milliseconds>`) in `since` means that time (before: everything).
- `keepalive` lines come every 45 seconds instead of 15 (`STREAM_KEEPALIVE_SECONDS`), so that they wake a phone less often. A client with a read timeout below 45 seconds needs a longer one or the setting.
- One request can name several topics: `/a,b,c/json` (up to 150). `topic` in `open` and `keepalive` repeats the request, in a message it is the topic of the message.
- A history response is limited to 4 MB, the newest messages (before: 1,000 messages only; this limit stays, for all topics of a request together; if some are push topics, each kind has half of both limits and what the other leaves). 503 with `Retry-After: 30` if too much history is waiting to be read.
- A refusal always comes as a status code before the response starts. `Content-Type` has `; charset=utf-8`, and there is an `X-Accel-Buffering: no` header.
- A message sent from Delta Chat has `priority` 3 in the live stream, as it had in the history.
- `GET /<topic>/auth` answers `{"success":true}` (was 404); the ntfy app asks it when a topic is added by hand and a user is set for the server.

### Fixed
- A message published between reading the history and joining the live stream was lost. The stream now listens first and leaves out what the history already had.
- A client that reconnects with the last `id` it saw gets exactly what it missed, also when two messages were published at the same moment, the clock was set back or the database was restored from a backup.
- The slot of a stream whose client is gone is free within 5 seconds (before: up to 15).
- The topic page no longer shows a message twice after a reconnect, and it reconnects after the server closed the stream.

### Added
- UnifiedPush: discovery (`GET /<topic>?up=1`), pushes with `POST` or `PUT` (binary bodies included, unchanged, up to 4,096 bytes), stored up to 24 hours for phones that are offline. Only topics that a phone has subscribed to accept pushes. They are not sent to Delta Chat, not counted in the statistics, and need no `AUTH_TOKEN`; `UP_TOKEN` optionally limits who can receive.
- Limits: pushes per sending address, per topic and in total; registered topics in total, per address and new per day; stored pushes per topic and in total; bytes waiting for a stream and of history being sent.
- The limits share fairly, since anyone can use the bot. A full registry takes room from the address that holds the most, never from a connected phone. A sender gets at most a third of what is left of the total push rate, which counts accepted pushes only. A topic over a limit is left unregistered and still gets pushes while its phone is connected; the request with its other topics is served.
- The database stores a keyed hash of the address each push topic was last requested from, not the address.
- `/stats` shows the admin, in a private chat only, the number of registered push topics, open streams with push topics, pushes in the last 24 hours, refused ones and topics left unregistered. Counts only.

### Load
What runs how often, and over how many items:
- Push: per request, checks in memory, then one database connection with one transaction, one JSON line for all streams of the topic, no RPC and nothing in the send queue. A refused push does not touch the database. At most 1,200 a minute.
- Opening a stream or a poll (the ntfy app polls every subscription once an hour): one database connection and one query for all its topics, up to 150; one more connection only when a push topic is new.
- Registering new push topics while the registry is full: one pass over its 2,000 entries per request in memory (about 0.4 ms for 150 new topics), in the same transaction. At most 200 new topics per address and day.
- Idle stream: a check in memory every 5 seconds and a line every 45 seconds; no database, no RPC. Up to 500 streams.
- Every 100th stored message: one more count (by index), and a deletion when more than 5,000 pushes are stored (about 6 ms).
- Hourly, in the existing clean-up thread: one transaction that saves when connected topics were last seen (up to 2,000 rows) and removes expired ones. No new timer.
- `/stats` from the admin in a private chat: one more query.
- Measured with `tests/bench_publish.py` (generated data, fake RPC, Python 3.11 in the project's image, three runs each):

| | 1.9.0 | 1.9.1 |
| --- | --- | --- |
| POST to a topic with 300 chats, first / later: database connections | 2 / 1 | 2 / 1 |
| the same, later: CPU ms (median of 200 POSTs, six runs in turn) | 1.62-1.82 | 1.68-1.90 |
| POST to a topic with 10 chats, later: CPU ms (the same way) | 0.62-0.76 | 0.63-0.69 |
| 150 topics, 20,000 stored messages, reconnect with the last id (150 messages missed): requests and database connections | 150 | 1 |
| the same: CPU ms | 131-139 | 1.9-3.8 |
| Push of 4,096 bytes, 2,000 registered topics, 5,000 stored pushes: database connections, RPC, CPU ms | - | 1, 0, 1.5-2.7 |

- `tests/test_load_gate.py` has ten new tests for these bounds (500 streams, 150 topics in one, 2,000 registered topics, 20,000 stored messages). They fail on 1.9.0.

## [1.9.0] - 2026-12-25

### Deploy notes
- Set `RESERVED_TOKEN` in `.env` and the same value as the Actions secret `NTFY_PUBLISH_TOKEN` to keep publishing release notes to `changelog` once it is reserved. Without `RESERVED_TOKEN`, `changelog` is not reserved.
- `announcements` and `stats` are reserved from this version on: over HTTP they need a token, from Delta Chat only the admin posts to them.
- The database gets the account of each subscription at the first start. Rolling back to 1.8.1 keeps working (a `/sub` repeated while rolled back can deliver twice until `/unsub`).
- `./data` becomes mode 700 (owner uid 10001) when the container starts.
- Optional: `PROXY_SECRET` (see README, "Behind a reverse proxy").

### Changed
- Reserved topics (`RESERVED_TOPICS`, `RESERVED_TOKEN`).
- A subscription belongs to the chat of one account: `/sub`, `/unsub`, `/list`, `/last` and delivery use account and chat together. `/rmaccount` also forgets that account's subscriptions and channels.
- New subscription caps: 300 chats per topic (`SUBSCRIBERS_MAX_PER_TOPIC`), 50 subscriptions made by one user (`SUBSCRIPTIONS_MAX_PER_USER`). Existing subscriptions stay and are not counted per user. The user is identified by their key fingerprint; if it cannot be read, `/sub` and topic links subscribe nothing and say why.
- A publication to a topic with more chats than `OUTBOX_MAX_QUEUED` is accepted when nothing is waiting. Priority 4-5 notifications are limited by the urgent class cap, not by the total backlog. A publisher with nothing waiting can add a few notifications to a full backlog.
- At most 20,000 notifications are kept over all topics (`HISTORY_MAX_TOTAL_ROWS`).
- A quote reply is published only when the quoted message, if still stored, was sent by the bot.
- `/url` accepts `http(s)` addresses only; the address is escaped on the web pages.
- A `since` value that is not a number, message id or `<n>s|m|h` is ignored instead of failing the request.
- Topic names no longer appear in the log when a chat subscribes by link.
- `AUTH_TOKEN` documentation says what it covers (HTTP publishing only).
- `update.sh` deploys a tag only if it is on `main` and drops local tags that GitHub does not have.
- Every dependency is pinned with hashes (`requirements.in`, `requirements.txt`); GitHub Actions are pinned by commit, and only the release job can write to the repository.
- Delta Chat core (`deltachat-rpc-server`) 2.73.0 (was 2.71.0). No code change for it.

### Load
- `/sub` and topic links: two more counting queries on the same database connection and one `get_contact_encryption_info` RPC per command.
- History: every 100th stored notification counts the table and, above the cap, deletes the excess. No new timer.
- Quote reply to a notification: one more `get_message` RPC.
- First start only: with one account, no RPC and two transactions; with several, one chat lookup per chat subscribed before this version.
- A first delivery to a chat now costs one chat lookup on its own account and no account-list call.
- Measured with `tests/bench_publish.py` (1,000 generated subscriptions with their account stored, fake RPC, Python 3.12, three runs). A POST to a topic with 300 chats, in 1.8.1 and in 1.9.0: 2 database connections the first time and 1 after that, 300 chat lookups the first time, 300 sends, CPU 4.9-6.8 ms per POST in both. Account-list calls on the first POST: 1 in 1.8.1, none in 1.9.0. A history trim at 20,000 rows adds about 1 ms of CPU to every 100th stored notification.

## [1.8.1] - 2026-12-19

### Changed
- Delta Chat core (`deltachat-rpc-server`) pinned to 2.71.0 (was 2.66.0). No code change: the bot does not read the fields removed in the newer core (`show_padlock`, `is_encrypted`, `is_key_contact`, `Mailinglist`). The full test suite passes against the real 2.71.0 wheel, and the RPC server starts and answers (version, account creation, config). No relay end-to-end test exists in this repository, so none was run.

## [1.8.0] - 2026-12-01

Security and load audit of 1.7.2 (all 15 findings). Anonymous publishing keeps working; abuse is limited instead of requiring a token.

### Deploy step (once, by hand)
The container now runs as uid 10001. Before deploying: stop the bot, `chown -R 10001:10001 data`, then `./update.sh`. From 1.8.0 on, `update.sh` checks the owner of everything in `data/` before it changes anything and stops with that command if it is wrong. **The very first upgrade 1.7.2 to 1.8.0 runs the old `update.sh` without that check: do the `chown` before the v1.8.0 tag is pushed or cron runs.** the container refuses to start on a root-owned `data/` with the same hint. New settings are listed in the README and `.env.example`; every one is also passed through `docker-compose.yml`.

### Security
- H1 Size limits. The notification text is cut to 4,096 bytes (`MAX_MESSAGE_BYTES`) before it is stored, title/tags/click to 250/250/2,048; a text body above 64 KB gets 413 and is never read to the end (chunked, no length announced included); an upload above 5 MB (`MAX_UPLOAD_BYTES`, was 15 MB) gets 413 from its announced length. A body must arrive within 30 s. History output is bounded: `since=all` returns the newest 1,000 rows at most, and the topic page, `/last` and the JSON stream cut each row to the same sizes (rows stored before this release too).
- H2 SSRF. `Attach` downloads through `netguard.py`: the name is resolved once, the answer is checked (loopback, private incl. the whole Docker 172.16/12, link-local/metadata, CGNAT, multicast, reserved, IPv6 unique-local/link-local, IPv4 embedded in IPv6 as mapped/NAT64/6to4/Teredo; a mixed answer is refused as a whole) and the connection is made to exactly that answer. There is no second lookup to rebind. No redirects, no environment proxies, fail closed. A refused URL is neither fetched nor forwarded to stream clients.
- H3 One publisher cannot fill the shared send queue. The outbox serves publishers in turn (client IP for HTTP, chat for replies) and limits waiting jobs per publisher (100) and per topic (150) while a backlog exists; a batch bigger than that is still taken when nothing of that publisher or topic is waiting (the global `OUTBOX_MAX_QUEUED` still applies). A POST that does not fit is refused before anything is stored, with `503 Retry-After: 60`; a notification dropped after admission also gets 503, never 200. The help text no longer sends new users to the shared topic `test`.
- M1 `Attach` is no open download proxy: nothing is downloaded for a topic without subscribers or for an empty message; 5 downloads per IP per minute (429), 3 at a time (503), 5 MB per file (`Content-Length` checked before reserving budget).
- M2 Hourly byte budgets for attachments in the core's blob directory: 30 MB per IP, 50 MB per topic, 150 MB for all (uploads and downloads), 429 beyond. An hourly check warns in the log when the core's data directory passes 1,024 MB (`BLOB_DIR_WARN_MB`).
- M4 Command replies cannot starve notifications: 10 commands per user per minute (`COMMAND_RATE_MAX`), then silence; replies and urgent jobs have class caps (100) and yield to normal jobs after 3 sends in a row. `/stats` in a group scans at most 50 members and remembers the answer per group for 10 minutes.
- M5 Admin is by key fingerprint only. An address without a stored fingerprint grants nothing (log warning at start); `/initadmin` refuses until the fingerprint is readable and stores nothing before. `set_admin.py --email` alone says so.
- M6 No access log (it carried `?auth=` and topic names); topics appear in logs as a short hash; the `Incoming POST` line and the unrotated `data/debug.log` write are gone; repeated rate-limit/unauthorized lines are throttled to one a minute.
- L1 The right-most untrusted `X-Forwarded-For` entry is still the client, read only from a trusted peer; `X-Real-IP` is the fallback; a trusted proxy that sends neither is logged once. `TRUSTED_PROXIES` now reaches the container.
- L2 A topic quoted from a message must pass `valid_topic`.
- L3 `/debug` is admin only.
- L4 At most 500 channels in total (`CHANNELS_MAX_TOTAL`, admin exempt) and 10 new channels a minute for everybody. The greeting check reads the current chat type (`chat_kind`); see the note below.
- L5 Container: unprivileged uid, `read_only`, `cap_drop: ALL`, tmpfs for `/tmp` (300 MB) and the home directory, base image pinned by digest, direct dependencies pinned exactly.
- L6 An image file whose header (PNG, GIF, JPEG, WebP, BMP) declares more than 25 megapixels, or that cannot be read (HEIC, AVIF, TIFF, damaged), is sent as a plain file.

### Load (what runs how often)
- HTTP publish: up to 30 per IP per minute and 60 per topic per minute allowed; about 100 a day on de2 (80 subscriptions, at most 3 per topic); designed for 1,000 subscriptions and a topic with 300 chats. Delivery: one outbox job per subscriber chat, 50 sends a minute.
- M3 No RPC per subscriber on the event loop. The account and chat kind of a subscriber chat are cached (6 h; chats no account knows are remembered for 10 min; a "chat is gone" send error, `/unsub` and `/rmaccount` invalidate), the whole fan-out runs in a worker thread, the subscriber list per topic is cached in memory (dropped by every subscribe/unsubscribe/channel change), the notification text is formatted once per chat kind instead of once per subscriber, and one INFO line is logged per publication instead of three per subscriber. Topic page and stream history reads run off the loop too. The daily stats use the same path.
- Scale tests (`tests/test_load_gate.py`, 1,000 generated subscriptions, a topic with 300 chats) assert these bounds; 8 of its 11 tests fail and 1 errors on 1.7.2, all pass now.
- Measured with `tests/bench_publish.py` (generated dataset, fake RPC, Python 3.15 on a laptop; CPU is relative, counts are exact):

| Per POST to a topic with 300 chats | 1.7.2 | 1.8.0 first POST (cold) | 1.8.0 later POSTs (warm) |
| --- | --- | --- | --- |
| chat-info RPC (blocking, on the event loop in 1.7.2) | 300 | 300 (worker thread) | 0 |
| account-list RPC | 1 | 1 | 0 |
| send RPC | 300 | 300 | 300 |
| SQLite connections | 2 | 2 | 1 |
| INFO log lines | 901 | 1 | 1 |
| CPU ms (per delivery in µs) | 5.8-7.5 (19-25) | 3.0 (10) | 2.1 (7) |
| longest event-loop stall with 1 ms RPC latency | 804-815 ms | 1.5 ms | 2.9 ms |

  A topic with 10 chats: 10 chat-info RPC and 2 connections per POST before, 0 and 1 after the first POST. Per delivery the non-send RPC cost went from 1.0 to 0.0. `Outbox.submit` no longer scans the queue: 5.9 µs to 1.6 µs per submit with 245 waiting.
- New timer path: one hourly directory size scan of the core's data directory (25 MB on de2, a few thousand files at most). No other new timers; no new per-item connection, config read, RPC or network call inside a loop.

### Changed
- Upload limit 15 MB to 5 MB; `Attach` file limit 15 MB to 5 MB (both configurable).
- The notification text is cut at 4,096 bytes (ends with `...`) instead of being stored in full.
- Outbox: `submit()` takes `source` and `topic`; `admit(n, ...)` tells a caller beforehand whether a batch fits.
- `docker-compose.yml` passes every setting the bot reads (before, only 4 reached the container; `TRUSTED_PROXIES`, `RATE_LIMIT_MAX` and the others could not be set).

### Notes for the owner
- After the greeting fix, users who have no `greeted_<id>` row yet receive the welcome text once on their next message. Before deploy, `docker logs deltachat_ntfy_bot | grep -c "New user detected"` shows whether the old check ever worked (if it did, nothing changes).
- A topic with more subscribers than `OUTBOX_MAX_QUEUED` (300) cannot be posted to; raise the setting if a topic really has that many chats. A client that retries after a 503 may deliver to the chats that were already queued twice.
- Not verified in a running container (no Docker daemon where this was written): after deploy check `docker compose logs ntfy_bot` for start-up errors from the read-only filesystem.

## [1.7.2] - 2026-11-24

### Fixed
- Channels never show their topic in notifications, whatever form the chat info comes in. Before, a chat info with only the camelCase `chatType` (the raw core answer) and no numeric `type` was taken for a 1:1 chat, so a channel would have got the `[topic]` prefix. One parser (`chat_kind`) now reads `chatType`, `chat_type` (dict or object) and the legacy numeric `type`, and is used by HTTP publishing, `/send` and quote replies, the daily stats and `_is_private_chat`. 1:1 chats keep the `[topic]` prefix and groups keep the `#topic` sender name; an unknown type is still treated as 1:1 by the publishers and as not private by `_is_private_chat`. The daily stats now also give groups the `#topic` sender name instead of the 1:1 prefix.
- The `/newchannel` reply warns that the topic is public whenever the topic equals the channel name, also when it was given explicitly (`/newchannel "alerts" alerts`); the "publish password" note is shown only when they differ.
- Channel names are Markdown-escaped in the `/newchannel`, `/ntfychannels` and `/ntfychanneldel` replies, so a name cannot add formatting or links to the bot's text.

## [1.7.1] - 2026-11-24

### Changed
- The owner of a channel is now stored by the user's key fingerprint instead of the bot account and contact id, so the same person owns their channels on every bot account and a different key never does. The per-user limit, `/ntfychannels`, `/ntfychanneldel` (the admin can still delete any channel) and the rate limits use the fingerprint. If the bot cannot read a single key fingerprint for the sender, `/newchannel` and `/ntfychannels` reply "Cannot read your key fingerprint, write to me once more in a private chat". v1.7.0 was never deployed, so there is no migration; an old-format owner value simply never matches.

## [1.7.0] - 2026-11-24

### Added
- `/newchannel "name" [topic]` creates a Delta Chat channel (broadcast) subscribed to a topic and replies with its join link, the topic and how to post to it (`/send` or HTTP POST). Without a topic the bot uses the name if it is a free valid topic (the reply then warns that the topic is public, because it equals the channel name), else a random 12-character topic (letters and digits, from `secrets`). A name with spaces must be quoted: an unquoted name of more than one word, or a name with control characters or line breaks, gets the usage text. Private chat only; up to `CHANNELS_MAX_PER_USER` (default 10) channels per user, the admin has no limit; at most 3 creations per user per minute. A failed creation leaves no database row and deletes the half-created chat.
- `/ntfychannels` lists your own channels (name, topic, join link); `/ntfychanneldel <topic>` deletes a channel, allowed for its creator and the admin; a missing topic and someone else's channel get the same reply, and the command is limited to 10 per user per minute. Channel ownership is tied to the bot account the user talked to.
- New `channels` table (chat, topic, name, owner, account, invite link). A channel is one more subscriber of its topic, so publishing adds no new work. The invite link is stored at creation, so `/ntfychannels` makes no RPC call per channel.
- A channel whose chat no longer exists (the core answers "Query returned no rows") is forgotten on the next publication to its topic, in one batched database call. A chat that was found but failed to send is never treated as gone; a gone chat that is not a channel costs one read and no write.
- Notifications in a channel do not show the topic: no `#topic` sender name and no `[topic]` prefix in the text, because the topic is the channel's publish password. Groups still get the `#topic` sender name.

### Changed
- Index `idx_subscriptions_topic` on `subscriptions(topic)`, so topic lookups during publishing and channel creation no longer scan all subscriptions.
- Publishing reads the account list once per publication instead of once per subscriber.

### Removed
- `/newgroup`. Use `/newchannel` instead.

## [1.6.9] - 2026-11-23

### Fixed
- Stop minting a new Delta Chat invite token on every admin check and every topic page request. The core never prunes these tokens (other bots measured about 50,000 a day). The bot's own fingerprint is now read once per account and process (`dc_fingerprint.py`, failures are not cached), and the topic page reuses the invite link the index page already caches in `bot_qr_cache`.
- Measured with a fake RPC (`tests/test_fingerprint_cache.py`): 1,000 admin checks went from 1,000 `get_chat_securejoin_qr_code` calls to 1; 1,000 topic page requests went from 1,000 calls to 1.

## [1.6.8] - 2026-11-12 (Limits)

### Changed
- Validate proxy chains with `TRUSTED_PROXIES`, group IPv6 clients by /64, and bound rate-limit memory while keeping `RATE_LIMIT_MAX` at 30/minute.
- Bound stream queues and write times, clean up listeners, and cap open streams with `MAX_STREAMS_PER_IP` and `MAX_STREAMS_TOTAL`.
- Cap the outbox with `OUTBOX_MAX_QUEUED`, share `TOPIC_RATE_MAX` across HTTP and chat, demote anonymous urgent posts after five/minute, and bound temporary attachments to 200 MB with usage and rejections shown to the administrator in `/stats` (not in the public daily stats topic).
- Document limits and add a container process limit of 256.

## [1.6.7] - 2026-11-12

### Security
- Decode attachment names before removing paths and verify that files stay inside their temporary directory.
- Require the configured administrator fingerprint, including for `/accounts`.
- Escape live notifications and restrict topic names to 1–64 ASCII letters, digits, underscores, dots or hyphens.
- Check all attachment hosts for non-global addresses, resolve DNS off the event loop and disable download redirects.
- Stop logging request headers and compare authentication tokens in constant time.
- Exclude secrets and tests from Docker builds, remove runtime Git, prevent privilege escalation, and safely construct release notification payloads.

### Fixed
- Forced updates reset to the selected release before rebuilding containers.

## [1.6.6] - 2026-11-10

### Changed
- **Reactions for subscriptions, "📋 topic" for posts**: `/sub` and a subscription by link react with "✅ topic", `/unsub` with "🔕 topic", "already subscribed" / "not subscribed" with "ℹ️ topic" instead of a text reply. A post to a topic is confirmed with "📋 topic" (was "✅ topic"). If a reaction cannot be sent, the bot replies with text as before.

## [1.6.5] - 2026-11-10

### Changed
- **Reaction instead of a confirmation message**: When you post to a topic (a reply to a notification, or `/send`), the bot now puts a reaction "✅ topic" on your message instead of sending a separate "Sent to `topic`" message. The core accepts any reaction string under 30 bytes with no ASCII whitespace, so the text is built with a no-break space and a long topic name is cut. If the reaction cannot be sent, the bot falls back to the old text reply.

## [1.6.4] - 2026-11-10

### Fixed
- **`Message` header is no longer ignored**: When the request body is a file (`curl -T`), the notification text now comes from the `Message` header (also `X-Message`, `Msg`, `m`) instead of the fixed "File attachment". The header also fills in the text when the body is empty.

## [1.6.3] - 2026-11-10

### Changed
- **Real attachment file names**: Attachments no longer arrive as `tmpXXXX.ext`. The name comes from the `Filename` header (or JSON `filename`), else from the URL of an `Attach` download, else `attachment`. Names are stripped of paths and control characters.

## [1.6.2] - 2026-11-10

### Fixed
- **Images show as pictures**: A `.webp` attachment arrived as a plain file (`tmpXXXX.webp`). Images (jpg, png, webp, gif and others) now get an explicit Image/Gif viewtype.

## [1.6.1] - 2026-11-10

### Fixed
- **Replies in groups reach the topic again**: Replying to a notification in a group did nothing, because only private-chat notifications start with `[topic]`. The topic is now also taken from the quoted sender name (`#topic`), and only if the group is subscribed to it.

## [1.6.0] - 2026-10-28

### Changed
- **Delta Chat Core 2.66.0**: `deltachat-rpc-server` is pinned to 2.66.0 (was 2.65.0). Core 2.66 removes the `configured_addr` config: `get_config("configured_addr")` now fails with "unknown key", and `addr` has been empty since core 2.61. The bot's own address now comes from its self contact (`dc_fingerprint.get_self_addr()`), which the core fills from the primary relay; this also works on older cores.
- **Account List Shows Addresses Again**: The account overview printed `None` as the email since core 2.61, because it read `addr`.

## [1.5.2] - 2026-10-28

### Security
- **Admin Check No Longer Fooled by a Display Name**: The contact's key fingerprint was found by searching the whole `get_contact_encryption_info()` text for hex strings, including the line with the contact's display name, so a contact named `x<admin fingerprint>x` passed the admin check. The fingerprint is now read only from the lines under each key header, and the bot's own key is recognised by the fingerprint in its invite link instead of by its address. When the keys cannot be told apart the check fails instead of guessing. The code is in `dc_fingerprint.py`, shared verbatim between the bots.

### Changed
- **Ready for the Core 2.66 Fingerprint Format**: Core 2.66 prints `Me:` instead of `Me (address):` and sorts the key blocks by fingerprint, so finding a key block by address stops working. The new parser handles both formats.
- **Core Pinned to 2.65.0**: `deltachat-rpc-server` was `>=2.62.0`, so any image rebuild pulled core 2.66.0, which removes the `configured_addr` option the bot still reads. Core upgrades are now made on purpose, after reading the core changelog.

## [1.5.1] - 2026-10-26

### Changed
- **Download Limit 64 KB Instead of 1 Byte**: The intent was to skip attachments, but with a limit of 1 byte the Delta Chat core treats every incoming message, plain text too, as too large and fetches it later one by one instead of in the normal batch, which delayed replies to commands. With 64 KB commands arrive at once, while photos and files sent to the bot (over 64 KB) are still not downloaded.

## [1.5.0] - 2026-10-24

### Added
- **The bot creates its own account.** `serve` without a configured account (a new install) lets the Delta Chat core (2.62+) create one: it probes its built-in chatmail relay list, configures the fastest relay and later adds further relays in the background. The new address is logged. If that fails, the error is logged and the bot exits, so the container restart retries. `bot.py init <addr> <password>` and `bot.py init DCACCOUNT:server.tld` still choose the account explicitly; `bot.py init transport ...` is unchanged. The README's account setup step is now optional.

### Changed
- **The server runs releases, not the tip of `main`.** `update.sh` deploys the newest `vX.Y.Z` tag, so a merge into `main` reaches the server only once it is released; several PRs can go out together. `UPDATE_REF` in `.env.local` pins a release (`UPDATE_REF=v1.4.0` - a rollback; empty again = newest) or follows a branch as before (`UPDATE_REF=main`). A release tag moved on GitHub or Forgejo makes the update fail instead of deploying the changed code. Errors that stopped the script with a message (both remotes unreachable, an unknown `UPDATE_REF`) now also ping the healthcheck's `/fail`, not only failed commands. The script now runs as one function, so the `git reset` that rewrites `update.sh` cannot confuse the running copy.
- **Releases are published by a tag** (new `.github/workflows/release.yml`): pushing `vX.Y.Z` checks that `bot.py` has that version, creates the GitHub release with the version's section of this file as its notes (an existing release is left alone), then sends the ntfy notification and the `bot-updated` dispatch to `hass-addons-deltachat` (now with `"version"` in the payload). Both used to go out on every push to `main` (`ntfy-changelog.yml`, removed), so Home Assistant users got unreleased code.
- Releasing: merge, then `git tag -a vX.Y.Z -m "..." <commit> && git push origin vX.Y.Z`.
- **Upgrading:** tag `v1.5.0` right after merging this. Until then the new `update.sh` would deploy `v1.4.0`, which still has the old script that follows `main` - and the server would switch back and forth on every run.

## [1.4.0] - 2026-10-18
- **Paced sending below the relay's limit**: chatmail relays allow each sender 60 messages a minute with a burst of 10 and answer `450 Too much mail` above it; the core retries, the retries count too, and everything after a burst arrives minutes late. A notification goes to every subscribed chat (up to 5 per topic today), so a publisher posting several at once could get there. All sends - notifications, daily stats, command replies - now go through one queue (`outbox.py`, the same module as in Uptime Bot): 50 a minute with bursts of 5, in one sending thread.
  - **Priorities**: ntfy priority 4-5 notifications first, then command replies, then priority 3 (default), then 1-2 and the daily stats. Within a priority in arrival order, so a topic's notifications keep their order in a chat. Notifications are never dropped or merged.
  - **Attachments**: the temp file of an uploaded or downloaded attachment is deleted after its last queued send (the core copies it when it sends), not right after the HTTP request. A temp file of a notification without subscribers is now deleted too (it was left behind).
  - The HTTP request returns as soon as the notification is queued. A backlog of 20+ messages is logged once a minute with an estimate of how long it takes to send.

## [1.3.2] - 2026-10-14
- **Shorter `/newgroup` Reply**: dropped the "Share this link or scan the QR code…" line; the reply is now just the confirmation and the join link.
- **MIT License**: the project is now licensed under MIT (`LICENSE`).

## [1.3.1] - 2026-10-14
- **Fixed HTTP 500 on Non-UTF-8 Notifications**: Posts whose body was not valid UTF-8 (e.g. Windows PowerShell 5.1 `Invoke-RestMethod` without a charset, which sends Windows-1251) crashed `request.text()` with `UnicodeDecodeError`, so the notification was lost. The body is now read as bytes and decoded with the `Content-Type` charset if given, else UTF-8, else Windows-1251, else UTF-8 with replacement characters, so a notification is never rejected because of its encoding. JSON bodies are decoded the same way, and Topic/Title/Tags/Filename headers with non-UTF-8 bytes are re-decoded too.

## [1.3.0] - 2026-10-14
- **`/transports` Shows the Relay Actually Used for Sending**: Since core 2.61 the core sends through the relay that last worked and switches only when it cannot connect, so the main address (`configured_addr`) says nothing about where mail goes out. `/transports` now lists relays in the order the core tries them, with the current sending relay first, shows the core's send queue (waiting messages and retries) and outgoing status, and per relay the incoming status, when the last message arrived, mailbox storage usage (⚠️ from 80%) and when it was added. The sending order and queue are read from the core's account database (read-only); the report is built by the shared `transports_view.py`.
- **Removed Misleading Per-Relay Sent/Received Counters**: They credited every message to `configured_addr` (or, in some places, the wrong address), so the numbers and "last sent" dates were wrong once the core sent through another relay. Counting them also cost extra RPC calls per message. The `transport_stats` table is left in place but no longer updated.
- **Clearer Log Line**: "Successfully sent msg_id …" is now "Queued msg_id … for sending": at that point the message is only handed to the core's send queue.

## [1.2.0] - 2026-09-28

### Removed
- **Bot-Side Relay Failover**: Removed the `MSG_FAILED` failover handler and the resilient-send `send_msg` patch. Both switched `configured_addr` and called `resend_messages`, but since Delta Chat core 2.61 the SMTP relay is no longer chosen by `configured_addr`: the core tries the newest relay first and falls back to the next one if a relay is unreachable. The old logic could no longer switch relays and only caused delayed duplicate resends.

### Changed
- **`/setprimary` and `/resilient` Deprecated**: Both commands are disabled and only reply with an explanation of how the core picks relays now. They are removed from `/help` and the README.
- **`/transports` Sending Order**: Relays are listed newest first, in the order the core tries them for sending, instead of marking `configured_addr` as "Used for sending".
- **Core Requirement**: `requirements.txt` now requires `deltachat-rpc-server>=2.62.0`.

## [1.1.5] - 2026-09-24

### Fixed
- **`update.sh` Deployed the Wrong Branch**: Branch detection took the first remote branch in alphabetical order, so a leftover PR branch such as `origin/claude/...` sorted before `origin/master` and was deployed instead (and new `master` commits were reported as "Already up to date"). It now follows the checked-out branch, falling back to `main`/`master`.

## [1.1.4] - 2026-09-24

### Changed
- **Private `/help` in Groups**: A plain `/help` sent in a group chat is now answered in a private 1:1 chat with the sender instead of the group, so several bots don't flood it with help texts (the reply ends with a note on how to show it in the group). Addressed `/help@ntfy` is still answered in the group. Previously a plain `/help` was answered in the group, or silently ignored when other bots were present.

## [1.1.3] - 2026-09-16

### Security
- **SSRF Defense (`Attach` URL validation)**: Added rigorous IP and DNS validation via `is_safe_url()` before fetching external attachments. Blocks local hostnames (`localhost`, `*.local`, `*.internal`, `*.lan`), loopback (`127.0.0.0/8`, `::1`), private ranges (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`), link-local/cloud metadata (`169.254.169.254`), multicast, and DNS rebinding to private IPs.
- **Unbounded Attachment & Body Protection**: Enforced `client_max_size = 15MB` on `web.Application` and streamed external attachment downloads in chunks with an explicit 15MB cap to prevent memory exhaustion (DoS).
- **Per-IP Rate Limiting**: Added thread-safe sliding-window rate limiting across all public endpoints (`/`, `/{topic}`, `/{topic}/json`, and incoming notification POSTs) with `Retry-After: 60` headers on HTTP 429.
- **Dependency Hardening**: Pinned `aiohttp>=3.10.5,<4.0.0`, `qrcode>=7.4.2,<8.0.0`, and `emoji>=2.12.0,<3.0.0` in `requirements.txt`.

## [1.1.2] - 2026-09-09

### Added
- **Private Chat Enforcement**: Enforce private 1:1 chat for `/addtransport` and `/initadmin` to prevent credential exposure in group chats.
- **Bot Ownership Claiming (`/initadmin`)**: Added `/initadmin` command handler to allow the bot owner to claim admin ownership in private chat with cryptographic fingerprint binding.
- **Automated Data Retention & Pruning**: Periodic background cleanup task pruning notification history and flushing transport stats.
- **Comprehensive Unit Test Suite**: Added `tests/test_database.py` and `tests/test_transport_commands.py` with mock fallbacks for headless CI/offline environments.

### Fixed
- **Resilient Send Concurrency**: Protected initial transport send with `resilient_lock` and guaranteed `try...finally` restoration of `configured_addr` in background resend workers.
- **Transport Command Error Sanitization**: Sanitized error output in `/transports`, `/addtransport`, `/rmtransport`, `/setprimary`, and `/resilient`.

### Changed
- **SQLite Performance Optimization**: Enabled WAL mode (`journal_mode=WAL`, `synchronous=NORMAL`, `busy_timeout=5000`) and in-memory buffered transport statistics.

## [1.1.1] - 2026-09-07

### Added
- **Configurable Display Name & Status Text**:
  - `on_init` now checks `DISPLAY_NAME` and `STATUS_TEXT` environment variables with `/data/options.json` fallback instead of overwriting display name with static strings.

## [2026-07-06]

### Fixed
- **Fix Dependency Conflict/NameError:** Pinned `deltabot-cli==8.1.2` and `deltachat2[full]<1.0.0` in `requirements.txt` to resolve dependency conflicts and avoid the `ChatType` NameError/ImportError bugs introduced in newer, incompatible versions of `deltachat2`.

## [2026-07-03]

### Fixed
- **Zombie Process Reaping:** Enabled `init: true` in Docker Compose to automatically reap zombie processes in the bot container, preventing PID limit exhaustion.

## [2026-06-29]

### Added
- **Main Page and Static Assets Caching**:
  - Added in-memory HTML caching for the bot's home page, avoiding redundant CPU/IO operations (like database config lookups, account status checks, and QR code generation) on every visit.
  - Configured long-term `Cache-Control` headers (`public, max-age=31536000, immutable`) for static assets (icons, favicons, web app manifest) to allow browser-side caching.

### Fixed
- **Admin Verification & /url Command Improvement**:
  - Migrated `/url` and `/rmaccount` admin checks to use the unified, fingerprint-supported `_is_dc_admin` helper.
  - Added support for running `/url` without arguments to query and display the current configured bot URL.

## [2026-06-25]

### Changed
- **Bidirectional Suffix Matching:** Suffix matching is now bidirectional (e.g. `@ntfy` will match NTFY bot, even with partial entries).
- **Smart Group Chat Command Filtering:** The bot now automatically ignores unaddressed general `/help` and `/stats` commands in group chats if other bots are present in the chat.

### Added
- **Target-Specific Command Suffixes:** Added support for addressing this bot specifically in group chats using the `/command@ntfy` suffix.

## [2026-06-16]

### Added
- **Automatic Transport Failover:** Implemented a robust, event-driven transport failover mechanism. The bot now listens to the core's `MSG_FAILED` event. When a message fails to deliver, it automatically switches `configured_addr` to the next configured backup transport, and schedules a resend of the message using exponential backoff (5s, 10s, 20s, 40s...) via an asynchronous timer thread. The failover process is limited to a maximum of 10 attempts per message to prevent infinite loops, and the administrator is alerted only on the first failure.

### Fixed
- **E2E Failover Loop & Key Fallback**:
  - Added fallback support for both `chat_id` and `chatId` keys in message snapshots to prevent `chat 'Unknown' (ID: None)` errors.
  - Downgraded permanent E2E and resend logs to `WARNING`.
  - Removed administrative failover alert messages completely, relying entirely on structured logging to prevent any potential loop risks.


## [2026-06-14]

### Added
- **Topic Web UI Message Publishing**: Added a beautiful, interactive, and collapsible form directly on the topic view page (e.g. `/{topic}`) to publish notifications directly from the browser. Supports message content, custom active priority states, title, tags, click URLs, and server token authorization with secure `localStorage` persistence.
- **Real-time Updates on Topic Pages**: Integrated NDJSON stream subscriber client on the topic view page. New notifications now slide down and fade in automatically in real-time without requiring a page refresh. Includes connection drop recovery and auto-reconnection.

### Fixed
- **Topic stream prefix mismatch**: Fixed an incorrect dollar sign prefix in the browser frontend fetch request URL for live updates, ensuring the stream listens to the correct topic (e.g., `/chat-ru/json` instead of `/$chat-ru/json`) and receives new notifications immediately.

## [2026-06-05]

### Added
- **DPI Bypass Hack**: Integrated a patched `deltachat-rpc-server` binary into the Docker setup to bypass SSL DPI connection blocks when communicating with chatmail.
- **Resilient Sending Mode**: Added `/resilient` admin command to configure resilient mode (accepts `on`/`off`/`1`/`0`/`true`/`false`, or no arguments to query current status). When enabled, each outgoing message is sent through all configured mail relays using resending mechanism in a non-blocking background thread to bypass chatmail blocking issues without causing UI delays, while ensuring deduplication into a single message bubble on the recipient client.

## [2026-06-02]

### Fixed
- **UnicodeEncodeError with surrogate escape headers**: Implemented a robust sanitization utility to decode and strip invalid surrogate characters from incoming HTTP headers (such as `X-Title` or `Title`) sent by non-UTF-8 clients (like Windows PowerShell 5.1). Added auto-detection and correct decoding for Russian `CP1251` and Western `CP1252` encoding pages to safely preserve non-English titles.

## [2026-05-22]

### Changed
- Standardized the welcome greeting to return the exact same detailed output as the `/help` command instead of a custom welcome prefix message.

## [2026-05-19]

### Changed
- **Active SMTP Address Resolution**: Fixed database statistics tracking for outgoing messages by querying the overriding active transport (`configured_addr`) first before falling back to the default account address (`addr`).
- **Documented Transport Commands**: Updated documentation to list `/addtransport`, `/rmtransport`, and `/setprimary` in the list of available administration commands in the README.

## [2026-05-02]

### Added
- **Multi-transport Support (Backup Relays)**: Added support for multiple email transports on a single account for high availability.
  - Core automatically fails over to backup relays if the primary server is down.
  - New admin command `/transports` to view configured relays, connectivity status, and usage statistics.
  - New admin commands `/addtransport` and `/rmtransport` to manage relays from the chat.
  - New CLI command `python bot.py init transport` for manual relay setup.
- **Transport Statistics Tracking**: The bot now tracks the number of messages sent and received per transport address.

## [2026-04-29]

### Added
- **JSON Stream API**: Implemented the `/{topic}/json` API endpoint to fully support the native ntfy agent and other automated scripts.
  - Supports fetching historical messages using the `since` query parameter (accepts Unix timestamps and durations like `10m`, `1h`).
  - Supports `poll=1` to close the connection after fetching history.
  - Supports live streaming of new messages using HTTP long-polling (NDJSON format) with 15-second `keepalive` events.
  - Integrated a robust in-memory Pub/Sub mechanism to broadcast messages to connected HTTP clients in real-time.
- **Bot Statistics**: 
  - Added the `/stats` command in Delta Chat to view the number of notifications received in the last 24 hours.
  - Added the `/url` command for administrators to set the bot's public URL, which is now displayed in the `/help` message.
  - The bot now automatically publishes a daily statistics report (with 📊 tag) to the `stats` topic every day at midnight.

### Changed
- **Database Retention Limits**: The database now automatically purges notifications older than 24 hours on every new incoming message to prevent infinite disk growth, while still keeping a strict maximum limit of 1000 messages per topic.
- **Database Performance**: Added SQLite indexes on `topic` and `created_at` columns in the `notifications` table to ensure database cleanup and querying operations run instantaneously without locking.

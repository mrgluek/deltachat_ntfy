# Delta Chat Ntfy Bot

A bot for Delta Chat that emulates the backend of [ntfy.sh](https://ntfy.sh) and broadcasts HTTP POST requests to subscribed Delta Chat users/groups.

It provides a modern web interface for each topic (e.g., `https://ntfy.gluek.info/mytopic`) displaying historical notifications, streaming new notifications in real-time, and allowing users to publish notifications directly from their browser. The home page, in English and Russian, says what the bot does, how to add it (with a QR code shown on click) and, when UnifiedPush or Sunup is on and the address is set with `/url`, how to use push notifications. It and the static assets are cached for optimal performance.

## Usage

Topic names use 1–64 ASCII letters, digits, underscores, dots or hyphens (`[A-Za-z0-9_.-]`). This rule applies to HTTP publishing, the web UI and Delta Chat commands.

Start the bot. Add it to Delta Chat. Message the bot:

- `/initadmin` to claim bot ownership
- `/url https://ntfy.gluek.info` to set the bot's public URL (admin only)
- `/sub mytopic` to subscribe to the topic "mytopic"
- `/unsub mytopic` to unsubscribe
- `/list` to list your subscribed topics
- `/last` to see the last 5 notifications from your subscribed topics
- `/newchannel "Channel name" [topic]` to create a Delta Chat channel that receives a topic (private chat only)
- `/ntfychannels` to list your channels with their topics and join links (private chat only)
- `/ntfychanneldel <topic>` to delete a channel (its creator or the admin)
- `/stats` to see the number of notifications received in the last 24 hours (the admin also sees the send queue, and in a private chat the UnifiedPush and Sunup counts)
- `/transports` to show mail relays: relay used for sending, send queue, incoming status and storage (admin only)
- `/addtransport` to add a backup mail relay (admin only)
- `/rmtransport <addr>` to remove a mail relay (admin only)
- `/help` to see all available commands

Relay selection and failover are handled by the Delta Chat core (2.61+): it keeps sending through the relay that last worked and moves to the next one only if it cannot connect, so the relay used for sending can differ from the account's main address. `/transports` shows which relay that is, the core's send queue, and per relay the incoming status, the last received message and mailbox storage. The former `/setprimary` and `/resilient` commands are deprecated and only reply with this explanation.

### Target-Specific Commands in Group Chats

In group chats where multiple bots are present, you can address this bot specifically to prevent other bots from responding. Append the `@ntfy` suffix to any command, for example:
- `/help@ntfy`
- `/stats@ntfy`

A plain `/help` sent in a group chat is answered in a private 1:1 chat with the sender, so several bots don't flood the group with help texts. Use `/help@ntfy` to show the help in the group itself.

### API Subscription (JSON Stream and WebSocket)

The bot supports the `ntfy` JSON stream API for programmatic subscriptions. You can use this to integrate with automated agents or scripts.

```bash
# Fetch all cached messages and stream new ones
curl -s "https://ntfy.gluek.info/mytopic/json?since=all"

# Only fetch historical messages, then disconnect
curl -s "https://ntfy.gluek.info/mytopic/json?since=all&poll=1"

# Fetch messages from the last 10 minutes (also supports s, h or unix timestamps)
curl -s "https://ntfy.gluek.info/mytopic/json?since=10m"

# Several topics on one connection (up to 150); every message names its topic
curl -s "https://ntfy.gluek.info/mytopic,other/json"

# Continue after the last message seen: its "id" goes into since
curl -s "https://ntfy.gluek.info/mytopic,other/json?since=m1042t1766620800"
```

- A message has the same `id` in the live stream, in the history and in the reply to the POST: `m<number>t<unix time>`, or `t<unix time>x<random>` for a message that is not stored. Treat it as text. Plain numbers and `ntfy-<milliseconds>` (the ids before 1.9.1) still work in `since`.
- `since=none` sends no history, `since=all` all that is stored. Without `since` a stream sends no history and `poll=1` sends all.
- After a reconnect with the last `id`, everything newer on any of the topics is sent, each message once. One response has at most 1,000 messages and 4 MB, the newest ones. If a request names ordinary topics and UnifiedPush ones, each kind has half of that, and what one does not use the other gets.
- An idle stream gets a `keepalive` line every 45 seconds.
- `wss://ntfy.gluek.info/mytopic,other/ws` is the same over WebSocket: the same parameters, limits and answers, with each JSON object as one text message and pings instead of `keepalive` lines. A client that answers no ping for 45 seconds is disconnected. The bot ignores what a client sends, except pings; more than 100 messages between two pings, or one above 4 KB, end the connection.

The ntfy Android app can use the bot as its server for ordinary topics. Priority, title and text come through; tags and the click link are in the live stream only, not in the history.

### UnifiedPush

With `UNIFIEDPUSH_ENABLED=1` the bot is a push server for [UnifiedPush](https://unifiedpush.org) through the ntfy Android app, so apps on the phone get their push messages without Google services. It is off by default.

On the phone:

1. Install the ntfy app. In its settings set the default server to the address of the bot. Both connection protocols of the app work, "JSON stream over HTTP" and "WebSockets"; see "Reverse Proxy" for the one difference.
2. In the app that should receive pushes choose ntfy as the UnifiedPush distributor (or register again if it already used ntfy with another server).

How it works:

- The ntfy app makes up a topic for each app: `up` and 12 letters or digits. The bot accepts pushes (`POST` or `PUT /<topic>`, up to 4,096 bytes, any content type) only for topics that a phone has already subscribed to. The body reaches the app unchanged; nothing is sent to Delta Chat.
- Pushes need no `AUTH_TOKEN`, because app servers cannot send one. Anyone who knows the address of a push topic can push to it. To let only your own phones use the bot, set `UP_TOKEN` and enter it in the ntfy app as the password of a user for this server (any user name).
- Pushes are kept for up to 24 hours, at most 100 per topic and 5,000 in total, for phones that are offline. They are stored in the bot's database as they arrive: Web Push messages are encrypted for the app, other kinds may not be.
- Answers to app servers: `200` accepted, `507` no phone has subscribed to this topic (yet), `410` no phone has asked for it for 30 days (the app server should drop the subscription), `503` with `Retry-After: 60` over a limit or when the body comes too slowly (try again later), `413` too large. A temporary condition is never answered with a 4xx such as `429`: some app servers then drop the subscription. The Matrix gateway (below) is different.
- The bot is open to everyone, so it shares what it has. At most 2,000 topics are registered. When it is full, a new phone gets the place of topics from the address that holds the most: first those that never had a push, then those not seen for longest, never one whose phone is connected. A topic that cannot be registered does not disturb the others on the connection. It gets its pushes while the phone is connected, but not while it is offline, and the app tries again with its hourly check.
- `up` topics of this exact form cannot be used in chats (`/sub`, `/send`, `/newchannel`) and have no web page. One that a chat or channel used before UnifiedPush was switched on stays an ordinary topic. Names such as `uptime` or `updates` are not affected, but an ordinary topic of exactly this form (`updatesforbots`) that only HTTP clients use becomes a push topic.
- iOS is not supported.

**Matrix**: the bot is also the push gateway that Matrix apps need for UnifiedPush (`/_matrix/push/v1/notify`), so their pushes do not have to go through a public one. Apps look for it by themselves when they register. Set the public address of the bot with `/url` first, exactly as it is entered in the ntfy app: a homeserver names the push topic by its full address, and the gateway accepts only push topics under its own address. It makes no requests itself. A notification it can never deliver is answered as `rejected`, and the homeserver then removes that registration; after any other error the homeserver tries again. An app that is already registered through another gateway keeps it until it registers again.

All users of one homeserver share its limit: the homeserver sends every notification from its own address, and each request counts toward `UP_RATE_PER_IP` (300 a minute, together with other pushes from that address), also one for a topic that no phone has subscribed to, and its repetitions. Above it the homeserver gets 429 and tries again later. If many people on one homeserver use this bot, raise `UP_RATE_PER_IP`, and `UP_RATE_TOTAL` to at least four times that: one address alone gets a quarter of the total.

While the bot restarts, phones reconnect by themselves. A push that arrives in those seconds gets an error from the reverse proxy and is delivered only if its sender tries again.

### Sunup (Web Push without the ntfy app)

With `AUTOPUSH_ENABLED=1` the bot is also a push server for [Sunup](https://codeberg.org/Sunup/android), a UnifiedPush distributor that speaks Mozilla's Autopush protocol instead of ntfy's. It uses the same address and port as ntfy. It is off by default and does not need `UNIFIEDPUSH_ENABLED`.

On the server, set the public address of the bot with `/url` (`https://...`): the addresses given to apps start with it, and without it Sunup is refused. On the phone:

1. In Sunup, change the push server to the address of the bot. Sunup says whether it worked and keeps the previous server if not. Apps that already use Sunup get new addresses by themselves.
2. In an app that uses UnifiedPush, choose Sunup as the distributor.

With `UP_TOKEN` set, enter the address with the token in it: `https://ntfy.gluek.info/?auth=<token>`. Sunup has no field for a password, so the token is visible in its settings, and a proxy that logs query strings would log it.

How it works:

- Sunup opens a WebSocket on `/` and registers one channel per app. App servers send Web Push (`POST /wpush/v1/<token>`, or `/wpush/v2/<token>` for an app that gave a VAPID key, up to 4,096 bytes, with `TTL` and `Content-Encoding: aes128gcm` or `aesgcm`). The body reaches the app unchanged; nothing is sent to Delta Chat. A push to a `v2` address needs a valid VAPID signature ([RFC 8292](https://www.rfc-editor.org/rfc/rfc8292)).
- Channel ids of up to 64 letters, digits, `-` and `_` are taken (Sunup uses UUIDs). Every registration, also of a channel registered before, counts toward `UP_NEW_TOPICS_PER_IP_DAY` for the address; above it the bot does not answer, and Sunup asks again when it next connects. Connected devices are limited apart from the ntfy streams (`AP_CONNECTIONS_MAX`, `AP_CONNECTIONS_PER_IP`, 60 attempts a minute per address), so neither kind can use up the other's room. An IPv6 address counts as its /64 here, and a /48 gets at most five times `AP_CONNECTIONS_PER_IP`.
- For `aesgcm` the `Encryption` and `Crypto-Key` headers go to the phone with the body, as with Mozilla's server. Sunup hands an app only the body, so an app cannot decrypt such a push and takes it as a wake-up at most. Current Web Push is `aes128gcm`.
- A push is kept until the phone acknowledges it, at most as long as its `TTL` says and never more than 24 hours, at most 100 per channel and 5,000 in total. `TTL: 0` is delivered only to a connected phone. A push with a `Topic` header replaces the stored one of the same topic.
- Answers to app servers: `201` accepted, `410` no such subscription, `401` VAPID signature missing or wrong, `400` a missing or unknown header, `413` too large, `503` with `Retry-After: 60` over a limit, when the body comes too slowly or when the push cannot be stored. A temporary condition is never answered with a 4xx. Removing stored pushes (`DELETE` on the `Location` of a push) is not supported.
- The bot is open to everyone, so it shares what it has. At most 500 devices are registered. When it is full, a new phone takes the place of another, never of one that is connected, nor, while its address holds at most 20 devices, of one that had a push and was seen within the last day. Of the rest, one from the address that holds the most gives way, else one that had a push or has not been seen for an hour; those that never had a push go first. That phone registers again when it comes back. A device not seen for 30 days is removed. `UP_TOKEN` keeps the server to your own phones.
- The bot stores SHA-256 hashes of the device ids and address tokens, the channel ids, a hash of each VAPID key, a keyed hash of the phone's address, and the pushes until they are acknowledged. It does not learn the names of the apps. The log shows registrations, connections and pushes with short hashes in place of ids, and never keys, contents, tokens or addresses (at most 120 such lines a minute).
- Changing the address with `/url` removes all registrations, and the phones register again.
- While `AUTOPUSH_ENABLED` is off and registrations are stored, `/wpush/` answers `503` with `Retry-After` and the Matrix gateway answers the same for those addresses, so that subscriptions survive a pause. An app server may still give up after long: to stop using Sunup for good, set the phones to another push server. A version before 2.1.0 answers `404`, which ends the subscriptions.

The Matrix gateway (above) also accepts the addresses of Sunup channels, except those with a VAPID key, which it cannot sign for.

### Sending notifications

1. **Web Interface (Browser)**:
   Navigate to the topic page directly (e.g., `https://ntfy.gluek.info/mytopic`) and expand the **✏️ Send Notification** section. Fill in the message, priority, tags, click URL, and optional server auth token (saved in browser `localStorage`), and click **Send**.

2. **HTTP Request (`curl`)**:
   Use `curl` or any `ntfy` client and point it to your bot's web server URL.

```bash
# Basic message
curl -d 'Backup successful 😀' https://ntfy.gluek.info/mytopic

# With Title and Priority
curl -H 'Title: Backup Status' -H 'Priority: high' -d 'Backup successful 😀' https://ntfy.gluek.info/mytopic
```

The bot supports the following `ntfy` Priority values:

- 5, max, urgent: 🔴
- 4, high: 🟠
- 3, default: 🟢
- 2, low: 🔵
- 1, min: ⚪️

### Advanced Features

- **Multiple Mail Relays**: Supports multiple mail servers. Relay selection and failover are handled by the Delta Chat core (2.61+), which sends via the newest relay first and falls back to the next one if a relay is unreachable.
- **Header Aliases**: Use `t`/`ti` for Title, `p`/`prio` for Priority, `ta`/`tag` for Tags.
- **Tags & Emojis 🥳**: Add emojis to your messages using the `Tags` header (e.g., `Tags: warning,skull`). Non-emoji tags are appended to the message text.
- **Click Actions 🔗**: Use the `Click` header to add a clickable link to your notification.
- **Attachments 📎**:
  - **External URL**: Use `Attach: http://...` to have the bot download and send a file to the chat. Images (jpg, png, webp, gif) are sent as pictures, other files as attachments. The file keeps its real name (`Filename` header, else the name in the URL).
  - **Direct Upload**: Use `curl -T file.jpg -H 'Filename: file.jpg'` to upload a file directly as the message body.
- **Any Text Encoding 🔤**: Message bodies (plain text and JSON) and the Title/Tags headers are accepted in any encoding. The bot uses the `charset` from `Content-Type` if given, otherwise tries UTF-8 and then Windows-1251 (what Windows PowerShell 5.1 `Invoke-RestMethod` sends without a charset); undecodable bytes become `�` instead of failing the request.
- **Paced Sending (relay send limit) 🚦**: chatmail relays accept 60 messages a minute per sender (burst 10) and answer `450 Too much mail` above that, after which everything is late for minutes. A notification goes to every chat subscribed to its topic, so bursts multiply. All messages go through one queue (`outbox.py`): at most 50 a minute with bursts of 5, sent by priority - notifications with `Priority` 4-5 first, then command replies, then priority 3 (default), then 1-2 and the daily stats; same priority in arrival order, so a topic's notifications keep their order. Nothing is dropped silently: a notification that does not fit gets a 503. Within a priority the queue serves publishers in turn (one per client IP), and urgent jobs and replies yield to normal ones after 3 in a row. The HTTP request returns as soon as the notification is queued; attachments are kept until their last send. A backlog of 20+ messages is logged once a minute.
- **Channels 📣**: `/newchannel "Server alerts"` creates a Delta Chat channel (a read-only broadcast chat) and subscribes it to a topic, so everyone who joins through the invite link gets the topic's notifications. Give the topic as a second argument (`/newchannel "Server alerts" srv-alerts`); without it the bot uses the name if it is a valid, unused topic (then the topic is public, since anyone who sees the channel name knows it), else a random 12-character topic such as `twniAE9eNajd`. A name with spaces must be quoted; `/newchannel Server alerts` without quotes is refused. An explicit topic that already has a channel or subscribers is refused. The reply has the join link, the topic, and how to post (`/send <topic> **title** message` or an HTTP POST to `<bot url>/<topic>`). **The topic name works as the publish password**: anyone who knows it can post to the channel and read its history on the topic web page, so keep it private. Notifications in a channel do not show the topic. Channel members cannot post in the channel itself; to reply to a channel's notifications, `/sub <topic>` in a private chat or group and reply there. Each user can have up to `CHANNELS_MAX_PER_USER` channels (the admin has no limit). A user is identified by their key fingerprint, so the same person owns the same channels on every bot account; if the bot cannot read the fingerprint yet, it asks you to write once more in the private chat. `/ntfychannels` lists your own channels; `/ntfychanneldel <topic>` deletes one (the creator or the admin). If a channel's chat no longer exists, the bot forgets the channel the next time it publishes to its topic.
- **Group Support 👥**: Add the bot to any group and use `/sub <topic>` inside the group (any member can `/sub`, `/unsub` and `/list` for the group). The bot will appear to send messages on behalf of the topic (e.g., as `#topic`) using the `override_sender_name` feature. Reply to a notification (in a private chat or a group) to post your reply back to its topic (a quoted message that someone else sent is not treated as a notification); the bot confirms with a reaction ("📋 topic") on your message instead of a separate reply (`/send` too). `/sub` and `/unsub` also answer with a reaction ("✅ topic", "🔕 topic", "ℹ️ topic" if nothing changed); if a reaction cannot be sent, the bot replies with text.

### Testing Examples

Use your actual bot URL: `https://ntfy.gluek.info`.

```bash
# 1. Basic message with aliases
curl -H 'ti: Alert' -H 'p: 5' -d 'Critical error' https://ntfy.gluek.info/test

# 2. Tags and Emojis
curl -H 'ta: warning,skull,fire' -d 'Something is burning!' https://ntfy.gluek.info/test

# 3. Clickable Link
curl -H 'Click: https://github.com' -d 'Check the repo' https://ntfy.gluek.info/test

# 4. External Attachment (URL)
curl -H 'Attach: https://github.com/fluidicon.png' -d 'New avatar attached' https://ntfy.gluek.info/test

# 5. Direct File Upload
curl -T my_photo.jpg -H 'Filename: photo.jpg' -H 'Message: Caption for the photo' https://ntfy.gluek.info/test

# 6. The 'Ultimate' Test (Combined)
curl -X POST https://ntfy.gluek.info/test \
  -H 'Title: System Status' \
  -H 'Tags: tada,rocket,check' \
  -H 'Click: https://status.example.com' \
  -H 'Attach: https://www.python.org/static/img/python-logo.png' \
  -d 'Everything is working perfectly! Check the attached logo and link.'
```

### Account Setup (Optional)

Skip this step and the bot creates its account by itself at first start: the Delta Chat core (2.62+) picks the fastest chatmail relay from its built-in list and later adds further relays in the background. The new address is logged (`docker compose logs ntfy_bot`). If no relay answers, the bot exits and the container restart tries again.

To choose the account yourself, initialize it before the first start with your email and password, or with `DCACCOUNT:server.tld` for an account on a specific chatmail relay:

```bash
docker compose run --rm ntfy_bot python bot.py init bot@example.com "YOUR_PASSWORD"
docker compose run --rm ntfy_bot python bot.py init DCACCOUNT:nine.testrun.org
```

Configure the admin on the server (or do it later inside the bot chat with the `/initadmin` command):

```bash
docker compose run --rm ntfy_bot python set_admin.py --email admin@example.com
# the fingerprint is what makes an admin; an address alone grants nothing
docker compose run --rm ntfy_bot python set_admin.py --fingerprint 1234ABCD1234ABCD1234ABCD1234ABCD1234ABCD
```

Then start the bot normally with `docker compose up -d`.

**Backup Relays (Multi-transport)**
You can add secondary mail servers to ensure the bot remains reachable if your primary server goes down:

```bash
# Add a backup chatmail via URI
docker compose run --rm ntfy_bot python bot.py init transport DCACCOUNT:bot@arcanechat.me

# Add a backup via email credentials
docker compose run --rm ntfy_bot python bot.py init transport backup@example.com "PASSWORD"
```

You can also manage transports directly in Delta Chat using `/addtransport` and `/transports`.

### Environment Variables

| Variable | Description | Default |
| --- | --- | --- |
| `AUTH_TOKEN` | Optional bearer token / query param token required for HTTP publishing. It does not apply to `/send`, quote replies or reading a topic (web page and streams): anyone who knows a topic name can do those. | *(empty)* |
| `DISPLAY_NAME` | Custom display name for the Delta Chat bot profile. | `Ntfy Bot` |
| `STATUS_TEXT` | Custom bio/status description for the Delta Chat bot profile. | `A Delta Chat bot that emulates a ntfy.sh backend...` |
| `PORT` | Web server port for HTTP API and web dashboard. | `8080` |
| `DB_PATH` | Path to SQLite database file. | `ntfy.db` |
| `ALLOW_PRIVATE_NETWORKS` | `1` lets `Attach` download from private and internal addresses (off by default; see Attachments below). | *(empty: off)* |

Docker Compose passes every setting in this README to the container (`docker-compose.yml`, `environment:`); put them in a `.env` file next to it. An empty value means the default.

### Limits

| Environment variable | Limit | Default |
| --- | --- | --- |
| `TRUSTED_PROXIES` | Peers allowed to supply `X-Forwarded-For`; walk the chain from the right to the first untrusted IP | `127.0.0.0/8,::1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16` |
| `RATE_LIMIT_MAX` | HTTP publications per client IP per minute | `30` |
| `TOPIC_RATE_MAX` | Publications per topic per minute, shared by HTTP, `/send` and quote replies | `60` |
| `CHANNELS_MAX_PER_USER` | Channels one user can create with `/newchannel` (the admin has no limit); also at most 3 `/newchannel` per user per minute | `10` |
| `MAX_STREAMS_PER_IP` | Open streams, JSON and WebSocket together, per client IP. Phones on one mobile network can share an address: raise it if many use the bot | `10` |
| `MAX_STREAMS_TOTAL` | Open streams across all clients | `500` |
| `STREAM_KEEPALIVE_SECONDS` | Seconds between `keepalive` lines, or WebSocket pings, on a stream (at least 5; the ntfy app gives up after 77) | `45` |
| `SUBSCRIBE_TOPICS_MAX` | Topics in one subscription request (more: 400) | `150` |
| `UNIFIEDPUSH_ENABLED` | `1` turns UnifiedPush on (see above); the `UP_...` settings below have no effect unless this or `AUTOPUSH_ENABLED` is on | *(empty: off)* |
| `UP_TOKEN` | When set, subscribing to push topics needs it: `Authorization: Bearer`, `X-Auth-Token`, `?auth=` or the password of Basic auth. Pushing never does | *(empty: open to everyone)* |
| `UP_RATE_PER_IP` | Pushes per sending address per minute, refused ones included, separate from `RATE_LIMIT_MAX`. A Matrix homeserver is one address for all its users | `300` |
| `UP_TOPIC_RATE_MAX` | Pushes per topic per minute | `60` |
| `UP_RATE_TOTAL` | Accepted pushes per minute, all senders together. One sender gets at most a third of what is still free, so a few busy ones cannot use it up | `1200` |
| `UP_TOPICS_MAX` | Registered push topics. When it is full, the address that holds the most makes room (see "UnifiedPush") | `2000` |
| `UP_TOPICS_PER_IP` | Registered push topics one client address holds at a time; at the limit only its own topics that no phone has asked for in a day make room | `200` |
| `UP_NEW_TOPICS_PER_IP_DAY` | New push topics per client address per day | `200` |
| `UP_TOPIC_TTL_DAYS` | A push topic expires when no phone has asked for it this long: pushes get 410, after twice the time 507 | `30` |
| `UP_HISTORY_PER_TOPIC` | Stored pushes per topic (none is kept longer than 24 hours) | `100` |
| `UP_HISTORY_MAX_ROWS` | Stored pushes in total; the topics with the most lose their oldest first | `5000` |
| `AUTOPUSH_ENABLED` | `1` turns the server for Sunup on (see "Sunup"). It shares `UP_TOKEN`, `UP_RATE_PER_IP`, `UP_TOPIC_RATE_MAX` (here per channel), `UP_RATE_TOTAL`, `UP_NEW_TOPICS_PER_IP_DAY` (here new channels), `UP_TOPIC_TTL_DAYS` (here per device), `UP_HISTORY_PER_TOPIC` (here per channel) and `UP_HISTORY_MAX_ROWS` (counted apart from ntfy) | *(empty: off)* |
| `AP_CLIENTS_MAX` | Registered Sunup devices | `500` |
| `AP_CHANNELS_PER_CLIENT` | Apps registered by one device | `100` |
| `AP_CONNECTIONS_MAX` | Connected Sunup devices; they do not count toward `MAX_STREAMS_TOTAL` | `500` |
| `AP_CONNECTIONS_PER_IP` | Connected Sunup devices per client IP (IPv6: per /64, and five times this per /48); they do not count toward `MAX_STREAMS_PER_IP` | `10` |
| `AP_PING_SECONDS` | A Sunup device that was silent this long gets a ping, and is disconnected if it has not answered by the next check (30 to 3600) | `240` |
| `OUTBOX_MAX_QUEUED` | Waiting notification jobs; HTTP fan-out exceeding this backlog returns 503 | `300` |
| `OUTBOX_MAX_PER_SOURCE` | Waiting jobs of one publisher (client IP); a POST that would exceed it returns 503 | `100` |
| `OUTBOX_MAX_PER_TOPIC` | Waiting jobs of one topic | `150` |
| `RESERVED_TOKEN` | Token for publishing to reserved topics over HTTP (`Authorization: Bearer`, `X-Auth-Token` or `?auth=`; it is accepted in place of `AUTH_TOKEN` too) | *(empty)* |
| `RESERVED_TOPICS` | Comma-separated reserved topics, replacing the default list; `none` reserves nothing | `announcements,stats`, plus `changelog` when `RESERVED_TOKEN` is set |
| `PROXY_SECRET` | When set, forwarded client addresses are read only from requests with this value in `X-Proxy-Secret` | *(empty: off)* |
| `SUBSCRIBERS_MAX_PER_TOPIC` | Chats subscribed to one topic (the admin may exceed it); `0` no limit | `300` |
| `SUBSCRIPTIONS_MAX_PER_USER` | Subscriptions one user can make with `/sub` or a topic link, over all chats and bot accounts (the admin has no limit). A user is identified by their key fingerprint; if the bot cannot read it, nothing is subscribed and it asks to write once more in a private chat. `0` no limit | `50` |
| `HISTORY_MAX_TOTAL_ROWS` | Stored notifications of all topics together (UnifiedPush messages are counted separately); the oldest go first, those of topics without subscribers before the others; `0` no limit | `20000` |
| `URGENT_PER_IP_PER_MIN` | Anonymous priority 4-5 posts per client IP per minute that keep urgent send priority | `10` |
| `MAX_MESSAGE_BYTES` | Notification text, cut to this size (ntfy uses 4,096); title, tags and click are cut to 250, 250 and 2,048 bytes; a text body above 64 KB gets 413 | `4096` |
| `MAX_UPLOAD_BYTES` | One uploaded file (`Filename` header); more gets 413 | `5242880` |
| `ATTACH_URL_ENABLED` | `0` ignores the `Attach` header (the URL is still forwarded as text to stream clients) | `1` |
| `ATTACH_URL_MAX_BYTES` | One file downloaded for `Attach` | `5242880` |
| `ATTACH_PER_IP_PER_MIN` | `Attach` downloads started per client IP per minute (more: 429) | `5` |
| `ATTACH_CONCURRENCY` | Downloads at once (all busy: 503) | `3` |
| `ATTACH_BYTES_PER_IP_HOUR` | Attachment bytes (uploads and downloads) per client IP per hour; more gets 429 | `31457280` |
| `ATTACH_BYTES_PER_TOPIC_HOUR` | Attachment bytes per topic per hour | `52428800` |
| `ATTACH_BYTES_PER_HOUR` | Attachment bytes for all publishers together per hour | `157286400` |
| `MAX_IMAGE_PIXELS` | An image file with more pixels (by its header) is sent as a plain file, not as a picture | `25000000` |
| `BLOB_DIR_WARN_MB` | Warn in the log (hourly check) when the core's data directory grows past this; `0` off | `1024` |
| `CHANNELS_MAX_TOTAL` | Channels of all users together (the admin is exempt); also at most `NEWCHANNEL_RATE_GLOBAL` new channels per minute in total | `500` |
| `NEWCHANNEL_RATE_GLOBAL` | New channels per minute, all users together | `10` |
| `COMMAND_RATE_MAX` | Commands per Delta Chat user per minute; above it the bot stays silent. Replies that publish or subscribe (quote replies, topic links) have their own limit of 20 a minute | `10` |

IPv6 clients share a /64 bucket, and a /48 for the `UP_...` limits. Rate-limit memory is capped at 50,000 keys. Web views allow 120 requests/minute, and subscriptions (JSON and WebSocket together) 60 connection attempts/minute per IP; `poll=1` uses no open-stream slot. Each stream buffers at most 100 events and 512 KB; a full queue ends the stream (with a `close` event over JSON), and so does a write that takes over 10 seconds; the connection is then dropped. A client has 2 minutes to take the end of a `poll=1` answer. History waiting to be sent is limited to 16 MB per IP and 128 MB in total, of which one IP gets at most a third of what is free (more: 503 with `Retry-After: 30`; responses up to 64 KB do not need room in the total) and has 2 minutes to be read.

Outbox jobs also have class caps: 100 urgent, 100 replies, 250 normal and 100 low; one chat can have 10 replies waiting. A publisher with nothing waiting can still add up to 5 normal or low jobs when the backlog or that class is full (at most 100 jobs above the caps). Anonymous priority 4–5 notifications above five per topic per minute are delivered at normal queue priority while retaining their displayed priority; a valid `AUTH_TOKEN` exempts publishers from demotion. Temporary attachments share a 200 MB disk budget and are removed after their last send, including failed sends. Overloaded publications return 503 with `Retry-After: 60`; open-stream limits return 429 with `Retry-After: 30`.

**Reserved topics** are the ones the bot itself speaks on. Publishing to them over HTTP needs `RESERVED_TOKEN` (or `AUTH_TOKEN` if no reserved token is set; with neither, HTTP publishing to them answers 403), and from Delta Chat only the administrator can `/send` or quote-reply to them or create a channel with such a topic. Anyone can still subscribe to them and read them. The daily `stats` report is published by the bot itself and needs no token. For the release workflow of this repository, set the Actions secret `NTFY_PUBLISH_TOKEN` to the value of `RESERVED_TOKEN`.

**Publishing without a token** (`AUTH_TOKEN` empty, the default) stays open to everyone; abuse is limited instead. The send queue serves publishers in turn (by client IP), so one publisher with many subscribers cannot delay the others, and a POST that does not fit gets `503 Retry-After: 60` rather than a `200` for a notification that was dropped. Urgent jobs and command replies may take at most 3 sends in a row while normal notifications wait.

**Behind a reverse proxy**: the bot reads `X-Forwarded-For` (else `X-Real-IP`) only when the TCP peer is in `TRUSTED_PROXIES`, from the right. The proxy must set it to the client address, or all clients share one limit bucket (the bot logs a warning once per proxy address then). With Docker the peer is the bridge gateway (172.x), which the default list trusts, and so it is for every process on the host that connects to the published port: set `PROXY_SECRET` and have the proxy send it (nginx: `proxy_set_header X-Proxy-Secret "...";`, in a file only root can read; Caddy: `header_up X-Proxy-Secret "..."`) to make the bot take forwarded addresses from the proxy only; with nginx add `proxy_set_header X-Forwarded-For $remote_addr;`, Caddy's `reverse_proxy` does it itself. Do not log query strings in the proxy for this site: `?auth=` carries the token (use the `Authorization` header instead).

**Attachments**: `Attach` downloads only from public addresses: the name is resolved once, the answer is checked (private, loopback, link-local, CGNAT, Docker and other reserved ranges, IPv6 and addresses embedded in IPv6 included) and the connection is made to that answer; redirects are not followed. Files are limited by size, by time (15 s) and by hourly byte budgets; nothing is downloaded when the topic has no subscribers. Uploaded or downloaded image files whose header declares more than `MAX_IMAGE_PIXELS` are sent as files.

Caddy must not be given `trusted_proxies` unless the bot's `TRUSTED_PROXIES` matches that proxy chain. Untrusted peers' forwarded headers are ignored. Set these variables in the bot process or container environment; Docker Compose users can add them through a local override file.

## Running the Bot

### Using Docker (Recommended)

1. Clone the repository
2. Optional: choose the account and admin as described in the **Account Setup (Optional)** section above. Without it, the bot creates its own chatmail account at first start.
3. Start the bot: `docker compose up -d`
4. Message the bot in Delta Chat and use `/initadmin` to claim ownership.

### Updating and Releases

The container runs as uid 10001 with a read-only root filesystem and no capabilities. At start it makes `./data` accessible to that uid only (mode 700). `./data` must belong to that uid; once, before the first deploy of 1.8.0: stop the bot, `chown -R 10001:10001 data`, then `./update.sh` (it refuses to deploy otherwise and changes nothing).

Run `./update.sh` (e.g. from cron) to deploy the newest release: the highest `vX.Y.Z` tag, from GitHub or, when GitHub is unreachable, from the Forgejo mirror; `-f` rebuilds the container without changes. The tag must be on `main`, and local tags that GitHub does not have are removed when GitHub is reachable. Commits on `main` that are not released yet are not deployed. In `.env.local`, `UPDATE_REF=v1.4.0` stays on that release (to roll back; remove it to follow new releases again), `UPDATE_REF=main` follows the branch, and `MONITOR_URL` pings a healthcheck on start, success and failure.

Releasing: merge, then `git tag -a vX.Y.Z -m "..." <commit> && git push origin vX.Y.Z`. Pushing the tag (`.github/workflows/release.yml`) checks that `VERSION` in `bot.py` matches, publishes the GitHub release with that version's `CHANGELOG.md` section, and sends the ntfy notification and the Home Assistant add-on sync.

### Running Manually

1. Create a Python virtual environment: `python3 -m venv venv`
2. Activate it: `source venv/bin/activate`
3. Install requirements: `pip install -r requirements.txt` (every package is listed with its hashes; edit `requirements.in` and recompile with `uv pip compile --universal --python-version 3.11 --generate-hashes -o requirements.txt requirements.in`)
4. Set environment variables if needed (e.g., `PORT=8080`, `DB_PATH=ntfy.db`)
5. Run the bot: `python bot.py`

## Reverse Proxy (Caddy)

For production use with HTTPS, you can use the provided `Caddyfile` example. A `caddy` service is also included in `docker-compose.yml` (commented out by default).

To use it:

1. Edit `Caddyfile` with your domain name.
2. Uncomment the `caddy` service in `docker-compose.yml`.
3. Run `docker compose up -d`.

Caddy needs no extra settings for the streams and WebSocket. One difference between the two: when Caddy loads a changed configuration, it closes WebSocket connections with a close message, and the ntfy app then notices only with its own next pings, after 3 to 6 minutes, before it reconnects and gets what it missed. JSON streams stay open. To keep WebSockets open as well, give Caddy time to close them:

```
reverse_proxy ntfy_bot:8080 {
    stream_close_delay 24h
}
```

With nginx, keep `proxy_read_timeout` above `STREAM_KEEPALIVE_SECONDS` (the default of 60 seconds is enough) for `/<topic>/json`. The bot asks nginx not to buffer these responses (`X-Accel-Buffering: no`). WebSocket needs the upgrade headers in addition: `proxy_http_version 1.1; proxy_set_header Upgrade $http_upgrade; proxy_set_header Connection "upgrade";` for `/<topic>/ws`, and for `/` with Sunup, where `proxy_read_timeout` must also be above `AP_PING_SECONDS` (Sunup pings every minute, but the bot waits that long before it pings).

## Running Tests

Run the unit test suite:

```bash
python3 -m unittest discover -s tests -v
```

## License

MIT, see [LICENSE](LICENSE).

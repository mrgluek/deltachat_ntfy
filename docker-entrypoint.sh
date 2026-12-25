#!/bin/sh
# The bot no longer runs as root. A data directory that is still owned by root would make it fail in
# confusing ways (database locked, read-only), so say what to do instead.
if [ ! -w /app/data ] || [ ! -w /home/ntfy/.config/ntfybot ]; then
    echo "ERROR: /app/data and /home/ntfy/.config/ntfybot must be writable by uid $(id -u)." >&2
    echo "On the host, once: stop the bot, run 'chown -R 10001:10001 data', start it again." >&2
    exit 78
fi
# The data holds topic names, message history and the account key: no access for other users.
umask 077
chmod 700 /app/data /home/ntfy/.config/ntfybot 2>/dev/null \
    || echo "WARNING: could not restrict access to /app/data (is it owned by uid $(id -u)?)" >&2
exec "$@"

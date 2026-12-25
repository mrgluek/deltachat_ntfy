# Pinned by digest: a rebuild by update.sh must not pull a different base image. Update the digest on purpose
# (docker buildx imagetools inspect python:3.11-slim) together with a release.
FROM python:3.11-slim@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/home/ntfy \
    DC_DB_DIR=/app/data \
    DB_PATH=/app/data/ntfy.db

# The bot runs as an unprivileged user. Its data (./data on the host) must be owned by this uid:
#   chown -R 10001:10001 data     (one time, before the first start of this version; see CHANGELOG)
RUN groupadd --gid 10001 ntfy \
    && useradd --uid 10001 --gid 10001 --home-dir /home/ntfy --create-home --shell /usr/sbin/nologin ntfy

WORKDIR /app
COPY requirements.txt .
# Every package with its hash; regenerate from requirements.in (see README)
RUN pip install --no-cache-dir --require-hashes -r requirements.txt
COPY . .
RUN chmod 755 /app/docker-entrypoint.sh

VOLUME /app/data
EXPOSE 8080
USER 10001:10001
ENTRYPOINT ["/app/docker-entrypoint.sh"]
CMD ["python", "-u", "bot.py", "serve"]

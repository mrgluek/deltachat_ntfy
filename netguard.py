"""SSRF guard for the `Attach` download: resolve once, validate, connect to what was validated.

The old code checked the URL's host with one DNS lookup and then let aiohttp resolve the name
again for the real connection, so a DNS server that answers differently the second time (rebinding,
TTL 0) could point the second lookup at 127.0.0.1, the Docker gateway or a metadata service.
Here the resolver aiohttp itself uses for the connection runs the check, so the addresses that were
validated are the addresses that are connected to. Anything that cannot be resolved or validated
fails closed.
"""
import asyncio
import ipaddress
import socket
import urllib.parse

import aiohttp
import yarl
from aiohttp.abc import AbstractResolver
from aiohttp.resolver import ThreadedResolver

# Besides everything `is_global` already rejects (private, loopback, link-local, CGNAT 100.64/10,
# documentation, benchmarking, reserved, unique-local IPv6), listed explicitly so the intent is visible
# and does not depend on the Python version's tables.
BLOCKED_NETWORKS = tuple(ipaddress.ip_network(n) for n in (
    "0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16",
    "172.16.0.0/12",  # includes every Docker bridge network (172.17.0.0/16 and up)
    "192.0.0.0/24", "192.168.0.0/16", "198.18.0.0/15", "224.0.0.0/4", "240.0.0.0/4",
    "::/96",  # IPv4-compatible (deprecated) and ::1
    "::/128", "::1/128", "fc00::/7", "fe80::/10", "ff00::/8",
))
_EMBEDDED_V4 = (
    (ipaddress.ip_network("64:ff9b::/96"), 32),  # NAT64: the last 32 bits are the IPv4 address
    (ipaddress.ip_network("2002::/16"), None),   # 6to4: bits 16..48
)


class BlockedAddress(OSError):
    """The target resolves to an address the bot must not connect to."""


def _embedded_ipv4(address):
    """IPv4 addresses that an IPv6 address carries (mapped, NAT64, 6to4, Teredo)."""
    found = []
    if address.ipv4_mapped:
        found.append(address.ipv4_mapped)
    if address in _EMBEDDED_V4[0][0]:
        found.append(ipaddress.IPv4Address(int(address) & 0xFFFFFFFF))
    if address in _EMBEDDED_V4[1][0]:
        found.append(ipaddress.IPv4Address((int(address) >> 80) & 0xFFFFFFFF))
    if address in ipaddress.ip_network("2001::/32"):  # Teredo: the client address is stored inverted
        found.append(ipaddress.IPv4Address(~int(address) & 0xFFFFFFFF))
    return found


def ip_blocked(value) -> bool:
    """True if the address is not a public unicast address (or carries an IPv4 address that is not)."""
    try:
        address = value if isinstance(value, (ipaddress.IPv4Address, ipaddress.IPv6Address)) \
            else ipaddress.ip_address(str(value).split("%", 1)[0])
    except ValueError:
        return True
    if address.version == 6:
        if any(ip_blocked(inner) for inner in _embedded_ipv4(address)):
            return True
    if not address.is_global or address.is_multicast or address.is_unspecified:
        return True
    return any(address in network for network in BLOCKED_NETWORKS if network.version == address.version)


BLOCKED_HOST_SUFFIXES = (".local", ".internal", ".lan", ".home.arpa", ".localhost")


def normalize_url(url: str):
    """The URL exactly as aiohttp will use it (yarl: IDNA-normalised host, so a host written with
    other Unicode digits or dots such as 127。0。0。1 is seen as the IP address it really is), or None."""
    try:
        parsed = yarl.URL(url)
        if parsed.host is None or not parsed.is_absolute():
            return None
        return parsed
    except (ValueError, UnicodeError):
        return None


def check_url_static(url: str) -> tuple[bool, str]:
    """Checks that need no DNS: scheme, host name shape, a literal IP in the URL. The host is read the
    way aiohttp reads it (see normalize_url), not with urllib, so both agree on what is connected to."""
    if not url or not isinstance(url, str):
        return False, "Empty or invalid URL"
    parsed = normalize_url(url)
    if parsed is None:
        return False, "Invalid URL"
    if parsed.scheme not in ("http", "https"):
        return False, f"Unsupported scheme: '{parsed.scheme}'"
    hostname = parsed.host.lower().rstrip(".")
    if not hostname.isascii():
        return False, "Host name is not plain ASCII"
    if hostname in ("localhost", "localhost.localdomain") or hostname.endswith(BLOCKED_HOST_SUFFIXES):
        return False, f"Access to local hostname '{hostname}' is forbidden"
    try:
        literal = ipaddress.ip_address(hostname.split("%", 1)[0])
    except ValueError:
        return True, "OK"  # a name: the resolver checks what it resolves to
    if ip_blocked(literal):
        return False, f"Target IP {hostname} is in a reserved or private range"
    return True, "OK"


class GuardedResolver(AbstractResolver):
    """aiohttp resolver that refuses to return an address `ip_blocked` rejects.

    One name lookup serves both the check and the connection (the connector connects to the
    returned addresses and caches nothing between requests), so there is no second lookup to rebind.
    If any address of the answer is blocked the whole answer is refused: a mixed answer is an attack."""

    def __init__(self, allow_private: bool = False):
        self._inner = ThreadedResolver()
        self.allow_private = allow_private
        self.lookups = 0

    async def resolve(self, host, port=0, family=socket.AF_INET):
        self.lookups += 1
        if not self.allow_private and host.lower().rstrip(".").endswith(
                ("localhost",) + BLOCKED_HOST_SUFFIXES):
            raise BlockedAddress(f"{host} is a local name")
        results = await self._inner.resolve(host, port, family)
        if not results:
            raise BlockedAddress(f"{host} did not resolve")
        if not self.allow_private:
            for entry in results:
                if ip_blocked(entry["host"]):
                    raise BlockedAddress(f"{host} resolves to a non-public address")
        return results

    async def close(self):
        await self._inner.close()


def guarded_session(allow_private: bool = False, total_timeout: float = 15) -> aiohttp.ClientSession:
    """A client session whose connections go only to addresses the guard accepted.

    No proxy from the environment, no cookie jar, no redirects are followed by the callers."""
    resolver = GuardedResolver(allow_private)
    connector = aiohttp.TCPConnector(resolver=resolver, use_dns_cache=False, limit=4, force_close=True)
    timeout = aiohttp.ClientTimeout(total=total_timeout, sock_connect=5)
    session = aiohttp.ClientSession(connector=connector, timeout=timeout, trust_env=False,
                                    cookie_jar=aiohttp.DummyCookieJar())
    session.guard_resolver = resolver
    return session

"""Shared fakes for tests that build aiohttp-like requests."""
from unittest.mock import AsyncMock


class FakeContent:
    def __init__(self, body):
        self.body = body

    def iter_chunked(self, size):
        async def chunks():
            for i in range(0, len(self.body), size):
                yield self.body[i:i + size]
        return chunks()


def set_body(req, body):
    """Gives a mock request a body that handle_ntfy_post can read in chunks (and via read())."""
    req.read = AsyncMock(return_value=body)
    req.content = FakeContent(body)
    req.content_length = len(body)
    return req

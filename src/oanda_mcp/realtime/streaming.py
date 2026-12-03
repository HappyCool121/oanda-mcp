"""Newline-delimited JSON stream reading with a heartbeat watchdog, and reconnect backoff."""

import asyncio
import json
import logging
import time

from ..client import OANDAClient
from ..safety import SafetyError

log = logging.getLogger(__name__)


class StreamError(RuntimeError):
    """The stream must be reconnected."""


class StaleStream(StreamError):
    pass


class StreamOverflow(StreamError):
    """Staging is full: reconnect and resume from the durable checkpoint."""


class StreamClosed(StreamError):
    pass


class StreamHTTPError(StreamError):
    def __init__(self, status):
        self.status = status
        super().__init__(f"stream HTTP {status}")


class Backoff:
    def __init__(self, initial=1.0, maximum=60.0, factor=2.0):
        self.initial, self.maximum, self.factor = initial, maximum, factor
        self.current = initial

    def next(self) -> float:
        delay = self.current
        self.current = min(self.maximum, self.current * self.factor)
        return delay

    def reset(self):
        self.current = self.initial


async def stream_messages(lines, heartbeat_timeout: float, clock=time.monotonic):
    """Yield parsed messages; raise StaleStream if no HEARTBEAT for heartbeat_timeout."""
    iterator = lines.__aiter__()
    last_heartbeat = clock()
    while True:
        remaining = heartbeat_timeout - (clock() - last_heartbeat)
        if remaining <= 0:
            raise StaleStream("no heartbeat")
        try:
            line = await asyncio.wait_for(iterator.__anext__(), remaining)
        except TimeoutError:
            raise StaleStream("no heartbeat") from None
        except StopAsyncIteration:
            raise StreamClosed("stream ended") from None
        if not line or not line.strip():
            continue
        try:
            message = json.loads(line)
        except ValueError:
            log.warning("stream_unparseable_line length=%s", len(line))
            continue
        if not isinstance(message, dict):
            continue
        if message.get("type") == "HEARTBEAT":
            last_heartbeat = clock()
        yield message


class ReadOnlyClient(OANDAClient):
    """The listener's REST client. Any non-GET request is refused before leaving the process."""

    async def request(self, method: str, path: str, *, params=None, body=None):
        if method != "GET":
            raise SafetyError("The listener is read-only")
        return await super().request(method, path, params=params, body=body)

    async def mutate(self, *args, **kwargs):
        raise SafetyError("The listener is read-only")

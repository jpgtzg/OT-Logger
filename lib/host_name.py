"""
Reading the host name the agent publishes.

Right after KEPServer restarts, a string tag that nothing has written yet reads as a
placeholder like "String 102". The ingestor can reconnect before the agent does, so
the first read is retried until it holds a real name.
"""

import asyncio
import re
from typing import Protocol

_PLACEHOLDER = re.compile(r"String \d+")

WAIT_SECONDS = 30.0
RETRY_SECONDS = 2.0


class _Readable(Protocol):
    async def read_value(self) -> object: ...


def is_placeholder(value: object) -> bool:
    text = str(value).strip() if value is not None else ""
    return not text or _PLACEHOLDER.fullmatch(text) is not None


async def read_host_name(
    node: _Readable,
    wait_seconds: float = WAIT_SECONDS,
    retry_seconds: float = RETRY_SECONDS,
) -> tuple[str, bool]:
    """
    Returns (host name, whether it is a real name). Keeps reading for up to
    `wait_seconds` while the value is a placeholder, then returns the last value so
    the caller can go on without it.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait_seconds
    while True:
        value = await node.read_value()
        if not is_placeholder(value):
            return str(value).strip(), True
        if loop.time() >= deadline:
            return str(value), False
        await asyncio.sleep(retry_seconds)

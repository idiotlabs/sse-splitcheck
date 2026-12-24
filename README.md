# SSE SplitCheck

[Test SSE byte boundaries with HTTPX](https://idiotlabs.github.io/oss-tools/guides/sse-chunks/)

[![PyPI](https://img.shields.io/pypi/v/sse-splitcheck)](https://pypi.org/project/sse-splitcheck/)

[![GitHub release](https://img.shields.io/github/v/release/idiotlabs/sse-splitcheck)](https://github.com/idiotlabs/sse-splitcheck/releases) [![CI](https://github.com/idiotlabs/sse-splitcheck/actions/workflows/ci.yml/badge.svg)](https://github.com/idiotlabs/sse-splitcheck/actions/workflows/ci.yml)

```sh
python -m pip install 'sse-splitcheck[examples]'
```

Test whether an asynchronous SSE parser produces the same events when response bytes arrive in different chunks. Find a small failing partition without a network server.

## Test an httpx-sse integration

This example feeds synthetic chunks through HTTPX's mock transport and the real httpx-sse parser. Save as `httpx_check.py` and run `python httpx_check.py`.

```python
"""Check httpx-sse against synthetic byte delivery without a network server."""
import asyncio
from collections.abc import AsyncIterable

import httpx
from httpx_sse import aconnect_sse
from sse_splitcheck import find_failure


class ByteStream(httpx.AsyncByteStream):
    def __init__(self, source: AsyncIterable[bytes]):
        self.source = source

    async def __aiter__(self):
        async for chunk in self.source:
            yield chunk


async def parse_sse(source: AsyncIterable[bytes]):
    def respond(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, headers={"content-type": "text/event-stream"}, stream=ByteStream(source)
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        async with aconnect_sse(client, "GET", "https://example.test/events") as events:
            async for event in events.aiter_sse():
                yield {"event": event.event, "data": event.data, "id": event.id, "retry": event.retry}


async def main():
    payload = "id: 7\r\nevent: token\r\ndata: 안녕 👋\r\n\r\n".encode()
    failure = await find_failure(parse_sse, payload)
    if failure:
        raise AssertionError(str(failure))
    print("All tested httpx-sse partitions match")


if __name__ == "__main__":
    asyncio.run(main())
```

## Local installation

```sh
# From the project directory
python -m pip install .
# Include the pytest fixture dependencies
python -m pip install '.[test]'
```

## Use with pytest

Pass an async parser that accepts an async iterable of bytes and yields events. Each check creates a fresh input iterator and calls the parser again.

```python
import asyncio
from my_app import parse_sse

def test_stream(sse_check):
    payload = "data: 안녕 👋\r\n\r\n".encode()
    asyncio.run(sse_check(parse_sse, payload))
```

The fixture reports the failing chunks, expected events, and actual events or exception. For an async pytest test, use `await sse_check(parse_sse, payload)` with your existing async test plugin.

## Use as a library

```python
from sse_splitcheck import check_chunks, find_failure, minimize_failure, split_at

failure = await find_failure(parse_sse, payload)
if failure:
    print(failure)
    print(failure.chunks)

failure = await check_chunks(parse_sse, split_at(payload, [1, 4]))
if failure:
    failure = await minimize_failure(parse_sse, failure.chunks)
```

`find_failure` compares against one-chunk delivery, tries every single byte cut and then byte-by-byte delivery. If byte-by-byte delivery fails, it removes unnecessary cuts. A single-cut failure is already minimal by cut count. Other partition combinations can be supplied to `check_chunks`. The reducer preserves the payload and produces a locally minimal partition for the observed mismatch or exception type. Parser errors on the baseline propagate. Exceptions on split inputs are reported as failures.

Pass `normalize=` with a function mapping the list of events to a comparable value if your parser includes volatile metadata. Checking every cut can be expensive for large payloads. Use small synthetic fixtures or explicit partitions for large inputs.

See `examples/reference.py` for a small incremental data-event parser and `examples/check.py` for a runnable example. The example parser does not implement reconnection or expose retry fields.

## Development

```sh
python -m pip install -e '.[test]'
python -m pytest
python -m build --wheel
python examples/check.py
```

MIT licensed.

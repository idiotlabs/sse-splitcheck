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

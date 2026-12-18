"""Small example SSE data-event parser for tests, with incremental UTF-8 decoding.

This example emits data events only. It does not implement reconnection or
expose retry fields.
"""
import codecs
from collections.abc import AsyncIterable, AsyncIterator
from typing import TypedDict


class Event(TypedDict):
    event: str
    data: str
    id: str


async def parse_sse(source: AsyncIterable[bytes]) -> AsyncIterator[Event]:
    decoder = codecs.getincrementaldecoder("utf-8-sig")("replace")
    line = ""
    skip_lf = False
    data: list[str] = []
    event = ""
    last_id = ""

    async def decoded() -> AsyncIterator[str]:
        async for chunk in source:
            yield decoder.decode(chunk)
        yield decoder.decode(b"", final=True)

    async for text in decoded():
        for char in text:
            if skip_lf:
                skip_lf = False
                if char == "\n":
                    continue
            if char not in "\r\n":
                line += char
                continue
            skip_lf = char == "\r"
            if not line:
                if data:
                    yield {"event": event or "message", "data": "\n".join(data), "id": last_id}
                data = []
                event = ""
            elif not line.startswith(":"):
                field, separator, value = line.partition(":")
                if separator and value.startswith(" "):
                    value = value[1:]
                if field == "data":
                    data.append(value)
                elif field == "event":
                    event = value
                elif field == "id" and "\x00" not in value:
                    last_id = value
            line = ""

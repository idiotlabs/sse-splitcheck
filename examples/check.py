"""Run from the project root after installing the package."""
import asyncio

from reference import parse_sse
from sse_splitcheck import find_failure

payload = "\ufeffid: 7\r\nevent: token\r\ndata: 안녕 👋\r\ndata: world\r\n\r\n".encode()


async def main():
    failure = await find_failure(parse_sse, payload)
    print(failure or "All tested partitions match")


if __name__ == "__main__":
    asyncio.run(main())

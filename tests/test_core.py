import asyncio
import importlib.util
from pathlib import Path

import pytest

from sse_splitcheck import check_chunks, find_failure, minimize_failure, split_at

spec = importlib.util.spec_from_file_location(
    "reference", Path(__file__).resolve().parents[1] / "examples" / "reference.py"
)
reference = importlib.util.module_from_spec(spec)
spec.loader.exec_module(reference)

PAYLOAD = "\ufeffid: 7\r\nevent: token\r\ndata: 안녕 👋\r\ndata: world\r\n\r\n".encode()


def test_reference_events_and_all_byte_boundaries():
    async def run():
        assert await check_chunks(reference.parse_sse, split_at(PAYLOAD, range(1, len(PAYLOAD)))) is None
        assert await find_failure(reference.parse_sse, PAYLOAD) is None
        async def source():
            yield PAYLOAD
        events = [event async for event in reference.parse_sse(source())]
        assert events == [{"event": "token", "data": "안녕 👋\nworld", "id": "7"}]
    asyncio.run(run())


async def broken_decode(source):
    # Simulates a parser that decodes each network chunk independently.
    text = ""
    async for chunk in source:
        text += chunk.decode("utf-8")
    yield text


def test_detects_utf8_decode_exception():
    failure = asyncio.run(find_failure(broken_decode, "data: 안녕\n\n".encode()))
    assert failure is not None
    assert failure.error_type == "UnicodeDecodeError"
    assert len(failure.chunks) == 2
    assert "UnicodeDecodeError" in str(failure)


async def multi_cut_bug(source):
    chunks = [chunk async for chunk in source]
    yield "lost event" if len(chunks) >= 3 else b"".join(chunks)


def test_reduces_multiple_cuts_without_changing_payload():
    async def run():
        failure = await find_failure(multi_cut_bug, b"abcd")
        assert failure is not None
        assert len(failure.chunks) == 3
        assert b"".join(failure.chunks) == b"abcd"
        for index in range(len(failure.chunks) - 1):
            chunks = failure.chunks
            merged = chunks[:index] + (chunks[index] + chunks[index + 1],) + chunks[index + 2:]
            assert await check_chunks(multi_cut_bug, merged) is None
    asyncio.run(run())


def test_custom_normalization():
    async def parser(source):
        async for chunk in source:
            yield chunk.decode()
    assert asyncio.run(check_chunks(parser, [b"a", b"b"], normalize="".join)) is None
    assert asyncio.run(check_chunks(parser, [b"a", b"b"])) is not None


def test_invalid_input_and_passing_minimization():
    assert split_at(b"abc", [1, 2]) == (b"a", b"b", b"c")
    with pytest.raises(ValueError):
        split_at(b"abc", [2, 1])
    with pytest.raises(ValueError):
        asyncio.run(minimize_failure(reference.parse_sse, [b"data: x\n\n"]))
    with pytest.raises(TypeError):
        asyncio.run(find_failure(reference.parse_sse, "not bytes"))


def test_pytest_fixture(sse_check):
    asyncio.run(sse_check(reference.parse_sse, PAYLOAD))


def test_pytest_fixture_reports_failure(sse_check):
    with pytest.raises(pytest.fail.Exception, match="UnicodeDecodeError"):
        asyncio.run(sse_check(broken_decode, "안".encode()))

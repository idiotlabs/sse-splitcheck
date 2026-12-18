"""Helpers for testing async iterators that consume SSE response bytes."""
from collections.abc import AsyncIterable, AsyncIterator, Callable, Iterable
from dataclasses import dataclass
from typing import Any

Parser = Callable[[AsyncIterable[bytes]], AsyncIterator[Any]]
Normalize = Callable[[list[Any]], Any]


@dataclass(frozen=True)
class Failure:
    """A reproducible mismatch or an exception raised for a partition."""

    chunks: tuple[bytes, ...]
    expected: Any
    actual: Any = None
    error: str | None = None
    error_type: str | None = None

    def __str__(self) -> str:
        observed = f"{self.error_type}: {self.error}" if self.error_type else repr(self.actual)
        return f"SSE split mismatch\nchunks={self.chunks!r}\nexpected={self.expected!r}\nactual={observed}"


def split_at(data: bytes, boundaries: Iterable[int]) -> tuple[bytes, ...]:
    """Split bytes at strictly increasing interior offsets."""
    result = []
    previous = 0
    for boundary in boundaries:
        if isinstance(boundary, bool) or not isinstance(boundary, int) or not previous < boundary < len(data):
            raise ValueError("boundaries must be increasing interior byte offsets")
        result.append(data[previous:boundary])
        previous = boundary
    result.append(data[previous:])
    return tuple(result)


async def _source(chunks: Iterable[bytes]) -> AsyncIterator[bytes]:
    for chunk in chunks:
        yield chunk


async def _collect(parser: Parser, chunks: tuple[bytes, ...]) -> list[Any]:
    return [event async for event in parser(_source(chunks))]


async def _check(
    parser: Parser,
    chunks: tuple[bytes, ...],
    expected: list[Any],
    normalize: Normalize,
) -> Failure | None:
    try:
        actual = await _collect(parser, chunks)
    except Exception as exc:
        return Failure(chunks, expected, error=str(exc), error_type=type(exc).__qualname__)
    if normalize(expected) != normalize(actual):
        return Failure(chunks, expected, actual)
    return None


def _identity(events: list[Any]) -> list[Any]:
    return events


async def check_chunks(
    parser: Parser, chunks: Iterable[bytes], *, normalize: Normalize = _identity
) -> Failure | None:
    """Compare one partition to the parser's single-chunk result."""
    chunks = tuple(chunks)
    if any(not isinstance(chunk, bytes) for chunk in chunks):
        raise TypeError("chunks must contain bytes")
    expected = await _collect(parser, (b"".join(chunks),))
    return await _check(parser, chunks, expected, normalize)


async def minimize_failure(
    parser: Parser, chunks: Iterable[bytes], *, normalize: Normalize = _identity
) -> Failure:
    """Remove cuts while retaining the same mismatch kind or exception type.

    The payload remains unchanged. The result is locally minimal under removal
    of a single cut; it is not necessarily the globally smallest partition.
    """
    current = tuple(chunks)
    initial = await check_chunks(parser, current, normalize=normalize)
    if initial is None:
        raise ValueError("Cannot minimize a passing partition")
    expected = initial.expected
    signature = initial.error_type
    failure = initial
    index = 0
    while index < len(current) - 1:
        candidate = current[:index] + (current[index] + current[index + 1],) + current[index + 2:]
        result = await _check(parser, candidate, expected, normalize)
        if result is not None and result.error_type == signature:
            current, failure = candidate, result
            index = 0
        else:
            index += 1
    return failure


async def find_failure(
    parser: Parser, data: bytes, *, normalize: Normalize = _identity
) -> Failure | None:
    """Try every single byte cut and byte-by-byte delivery, then reduce cuts."""
    if not isinstance(data, bytes):
        raise TypeError("data must be bytes")
    expected = await _collect(parser, (data,))
    for cut in range(1, len(data)):
        result = await _check(parser, (data[:cut], data[cut:]), expected, normalize)
        if result is not None:
            return result
    if len(data) > 2:
        chunks = tuple(data[i:i + 1] for i in range(len(data)))
        result = await _check(parser, chunks, expected, normalize)
        if result is not None:
            return await minimize_failure(parser, chunks, normalize=normalize)
    return None

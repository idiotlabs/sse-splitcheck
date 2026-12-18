"""Pytest fixture for async tests. Call with await inside your test."""
import pytest

from .core import find_failure


@pytest.fixture
def sse_check():
    """Assert a parser gives the same events across byte partitions."""
    async def assert_equivalent(parser, data, **options):
        failure = await find_failure(parser, data, **options)
        if failure is not None:
            pytest.fail(str(failure), pytrace=False)

    return assert_equivalent

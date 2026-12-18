# Contributing

Use Python 3.10 or newer. Install with `python -m pip install -e '.[test]'`, then run `python -m pytest` and `python -m build --wheel`.

For a failure, include a synthetic byte payload, the reported chunks, expected and actual events, and the parser version. Avoid credentials and private response data. Add a regression test that detects the issue before fixing it.

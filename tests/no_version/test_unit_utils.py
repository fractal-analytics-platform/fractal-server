from datetime import timezone

from devtools import debug

from fractal_server.utils import SERVER_START_ENV_VAR
from fractal_server.utils import get_server_start
from fractal_server.utils import get_timestamp


def test_timestamp():
    """
    GIVEN a function that provides a timestamp
    WHEN called
    THEN the timestamp is timezone aware and the timezone is set to UTC
    """
    ts = get_timestamp()
    debug(ts)
    assert ts
    assert ts.tzinfo is timezone.utc


def test_get_server_start(monkeypatch):
    # Set first, so that monkeypatch also restores it after `setdefault`
    monkeypatch.setenv(SERVER_START_ENV_VAR, "")
    monkeypatch.delenv(SERVER_START_ENV_VAR)
    start = get_server_start()
    assert start.tzinfo is not None
    assert get_server_start() == start

    # E.g. set by the gunicorn master
    monkeypatch.setenv(SERVER_START_ENV_VAR, "2026-01-01T00:00:00+00:00")
    assert get_server_start().year == 2026

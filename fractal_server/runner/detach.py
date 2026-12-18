"""
Process-wide request to detach the SLURM runners of this process, for an app
shutdown with `FRACTAL_SHUTDOWN_MODE=detach`.

Uvicorn waits for the background tasks (that is, the running jobs) before it
runs the lifespan teardown, so the request is made as soon as the server is
asked to stop (see `install_detach_signal_handlers`), and the runners check
it while polling (see `BaseSlurmRunner._raise_if_detached`).
"""

import functools
import signal
import threading
from collections.abc import Callable
from collections.abc import Generator
from contextlib import contextmanager
from types import FrameType
from typing import Any

from fractal_server.logger import set_logger

logger = set_logger(__name__)

DETACH_SIGNALS = (signal.SIGTERM, signal.SIGINT)

_detach_requested = threading.Event()
_active_jobs: set[int] = set()
_active_jobs_lock = threading.Lock()


def request_detach() -> None:
    """
    Ask all runners of this process to detach.
    """
    _detach_requested.set()


def clear_detach_request() -> None:
    _detach_requested.clear()


def is_detach_requested() -> bool:
    return _detach_requested.is_set()


@contextmanager
def track_active_job(job_id: int) -> Generator[None, None, None]:
    """
    Register `job_id` as run by this process, while in the context.
    """
    with _active_jobs_lock:
        _active_jobs.add(job_id)
    try:
        yield
    finally:
        with _active_jobs_lock:
            _active_jobs.discard(job_id)


def tracks_active_job(func: Callable[..., Any]) -> Callable[..., Any]:
    """
    Decorator: register the `job_id` keyword argument of each call as run by
    this process, during the call.
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        with track_active_job(kwargs["job_id"]):
            return func(*args, **kwargs)

    return wrapper


def get_active_jobs() -> set[int]:
    """
    IDs of the jobs run by this process.
    """
    with _active_jobs_lock:
        return set(_active_jobs)


def install_detach_signal_handlers() -> dict[int, Callable]:
    """
    Make SIGTERM and SIGINT request a detach before running the current
    handlers (e.g. the uvicorn ones).

    Signals whose current handler is not a Python function (e.g. `SIG_DFL`)
    are left alone, and nothing is installed outside of the main thread.

    Returns:
        The replaced handlers, for `restore_signal_handlers`.
    """
    if threading.current_thread() is not threading.main_thread():
        return {}
    replaced = {}
    for sig in DETACH_SIGNALS:
        previous = signal.getsignal(sig)
        if not callable(previous):
            continue

        def _handler(
            signum: int,
            frame: FrameType | None,
            previous: Callable = previous,
        ) -> None:
            if not is_detach_requested():
                logger.info(
                    f"Signal {signal.Signals(signum).name}: ask runners "
                    "to detach."
                )
            request_detach()
            previous(signum, frame)

        signal.signal(sig, _handler)
        replaced[sig] = previous
    return replaced


def restore_signal_handlers(replaced: dict[int, Callable]) -> None:
    """
    Restore handlers replaced by `install_detach_signal_handlers`.
    """
    if threading.current_thread() is not threading.main_thread():
        return
    for sig, handler in replaced.items():
        signal.signal(sig, handler)

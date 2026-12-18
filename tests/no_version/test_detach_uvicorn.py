"""
Detach on SIGTERM with a real `uvicorn.Server`, which waits for background
tasks (that is, running jobs) before it runs the lifespan teardown.
"""

import asyncio
import signal
import socket
import threading
import time

import httpx
import pytest
import uvicorn
from fastapi import BackgroundTasks
from fastapi import FastAPI

from fractal_server.app.schemas.v2 import ResourceType
from fractal_server.main import lifespan
from fractal_server.runner.detach import clear_detach_request
from fractal_server.runner.detach import is_detach_requested
from fractal_server.runner.detach import request_detach
from fractal_server.runner.detach import track_active_job

JOB_MAX_SECONDS = 30


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.mark.parametrize("shutdown_mode", ["detach", "cancel"])
async def test_sigterm_with_running_job(
    shutdown_mode: str, db, override_settings_factory
):
    override_settings_factory(
        FRACTAL_RUNNER_BACKEND=ResourceType.SLURM_SUDO,
        FRACTAL_SHUTDOWN_MODE=shutdown_mode,
    )
    job_started = threading.Event()
    job_outcome = []

    def _job():
        # As a runner, which polls SLURM and checks for a detach request
        with track_active_job(1):
            job_started.set()
            t_start = time.perf_counter()
            while time.perf_counter() - t_start < JOB_MAX_SECONDS:
                if is_detach_requested():
                    job_outcome.append("detached")
                    return
                time.sleep(0.01)
            job_outcome.append("timeout")

    app = FastAPI(lifespan=lifespan)

    @app.post("/job/")
    async def submit(background_tasks: BackgroundTasks):
        background_tasks.add_task(_job)
        return {}

    port = _free_port()
    server = uvicorn.Server(
        uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    )
    # Uvicorn raises the signal again after its shutdown, with the handler it
    # found: make it harmless for the test process
    original_sigterm = signal.signal(signal.SIGTERM, lambda *args: None)
    try:
        serve = asyncio.create_task(server.serve())
        while not server.started:
            await asyncio.sleep(0.01)
        async with httpx.AsyncClient() as client:
            res = await client.post(f"http://127.0.0.1:{port}/job/")
        assert res.status_code == 200
        assert await asyncio.to_thread(job_started.wait, 10)

        t_start = time.perf_counter()
        signal.raise_signal(signal.SIGTERM)
        if shutdown_mode == "detach":
            await asyncio.wait_for(serve, timeout=15)
            assert time.perf_counter() - t_start < 5
            assert job_outcome == ["detached"]
        else:
            # Uvicorn waits for the running job, before the lifespan teardown
            done, _ = await asyncio.wait([serve], timeout=1.5)
            assert not done
            assert job_outcome == []
            request_detach()
            await asyncio.wait_for(serve, timeout=15)
            assert job_outcome == ["detached"]
    finally:
        signal.signal(signal.SIGTERM, original_sigterm)
        clear_detach_request()

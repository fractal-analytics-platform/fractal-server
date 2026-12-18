import asyncio
import time

from sqlalchemy import select

from fractal_server.app.db import get_async_db
from fractal_server.app.models.v2 import JobV2
from fractal_server.app.models.v2.job import JobStatusType
from fractal_server.app.routes.aux._job import _write_shutdown_file
from fractal_server.config import get_settings
from fractal_server.logger import get_logger
from fractal_server.runner.detach import get_active_jobs
from fractal_server.runner.detach import request_detach
from fractal_server.syringe import Inject


async def cleanup_after_shutdown(*, jobs: list[int], logger_name: str) -> None:
    settings = Inject(get_settings)
    logger = get_logger(logger_name)
    logger.info("Cleanup function after shutdown")
    stm_objects = (
        select(JobV2)
        .where(JobV2.id.in_(jobs))
        .where(JobV2.status == JobStatusType.SUBMITTED)
    )
    stm_ids = (
        select(JobV2.id)
        .where(JobV2.id.in_(jobs))
        .where(JobV2.status == JobStatusType.SUBMITTED)
    )

    async for session in get_async_db():
        # Write shutdown file for all jobs
        job_objects = (await session.execute(stm_objects)).scalars().all()
        for job in job_objects:
            _write_shutdown_file(job=job)

        # Wait for completion of all job - with a timeout
        interval = settings.FRACTAL_GRACEFUL_SHUTDOWN_TIME / 20
        t_start = time.perf_counter()
        while (
            time.perf_counter() - t_start
        ) <= settings.FRACTAL_GRACEFUL_SHUTDOWN_TIME:
            job_ids = (await session.execute(stm_ids)).scalars().all()
            if len(job_ids) == 0:
                logger.info("All jobs are either done or failed. Exit.")
                return
            else:
                logger.info(f"Some jobs are still 'submitted': {job_ids=}")
                logger.info(f"Wait {interval:.4f} seconds before next check.")
                time.sleep(interval)
        logger.info(
            "Graceful shutdown reached its maximum time, "
            "but some jobs are still submitted."
        )

        # Mark jobs as failed and update their logs.
        job_objects = (await session.execute(stm_objects)).scalars().all()
        for job in job_objects:
            job.status = "failed"
            job.log = (job.log or "") + "\nJob stopped due to app shutdown\n"
            session.add(job)
        await session.commit()

        logger.info("Exit from shutdown logic")


async def detach_after_shutdown(*, logger_name: str) -> None:
    """
    Ask the runners of this process to detach (if no signal did it yet, see
    `install_detach_signal_handlers`), and wait (at most
    `FRACTAL_GRACEFUL_SHUTDOWN_TIME` seconds) until the jobs that this process
    runs have stopped. Jobs stay `submitted` in any case.

    Args:
        logger_name:
    """
    settings = Inject(get_settings)
    logger = get_logger(logger_name)
    request_detach()
    interval = settings.FRACTAL_GRACEFUL_SHUTDOWN_TIME / 20
    t_start = time.perf_counter()
    while (
        time.perf_counter() - t_start
    ) <= settings.FRACTAL_GRACEFUL_SHUTDOWN_TIME:
        active_jobs = get_active_jobs()
        if len(active_jobs) == 0:
            logger.info("All runners detached. Exit.")
            return
        logger.info(f"Wait for the runners of jobs {sorted(active_jobs)}.")
        await asyncio.sleep(interval)
    logger.info(
        "Graceful shutdown reached its maximum time, "
        "but some runners did not detach yet. Jobs stay submitted."
    )

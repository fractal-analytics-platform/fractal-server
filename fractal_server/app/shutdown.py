import asyncio
import time
from pathlib import Path

from sqlalchemy import select

from fractal_server.app.db import get_async_db
from fractal_server.app.models.v2 import JobV2
from fractal_server.app.models.v2.job import JobStatusType
from fractal_server.app.routes.aux._job import _write_shutdown_file
from fractal_server.config import get_settings
from fractal_server.logger import get_logger
from fractal_server.runner.filenames import DETACH_FILENAME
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


async def detach_after_shutdown(*, jobs: list[int], logger_name: str) -> None:
    """
    Ask the runners of the submitted jobs in `jobs` to detach, and wait (at
    most `FRACTAL_GRACEFUL_SHUTDOWN_TIME` seconds) until they did.

    A detach file is written in the folder of each job. The runner raises
    `JobDetached` as soon as it sees it, without cancelling SLURM jobs or
    marking anything as failed, and `submit_workflow` removes the file to
    acknowledge. Jobs stay `submitted` in any case.

    Args:
        jobs: IDs of the jobs started by this process.
        logger_name:
    """
    settings = Inject(get_settings)
    logger = get_logger(logger_name)
    stm = (
        select(JobV2)
        .where(JobV2.id.in_(jobs))
        .where(JobV2.status == JobStatusType.SUBMITTED)
    )
    async for session in get_async_db():
        job_objects = (await session.execute(stm)).scalars().all()

    detach_files = []
    for job in job_objects:
        detach_file = Path(job.working_dir) / DETACH_FILENAME
        try:
            detach_file.write_text(f"Detach from job {job.id}.")
            detach_files.append(detach_file)
        except OSError as e:
            logger.warning(f"Cannot write {detach_file}. Original error: {e}")
    logger.info(f"Detach from {len(detach_files)} submitted job(s).")

    interval = settings.FRACTAL_GRACEFUL_SHUTDOWN_TIME / 20
    t_start = time.perf_counter()
    while (
        time.perf_counter() - t_start
    ) <= settings.FRACTAL_GRACEFUL_SHUTDOWN_TIME:
        pending = [path for path in detach_files if path.exists()]
        if len(pending) == 0:
            logger.info("All runners detached. Exit.")
            return
        logger.info(f"Wait for {len(pending)} runner(s) to detach.")
        await asyncio.sleep(interval)
    logger.info(
        "Graceful shutdown reached its maximum time, "
        "but some runners did not detach yet. Jobs stay submitted."
    )

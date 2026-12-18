import asyncio
import logging
import os
import time

from fastapi import FastAPI
from sqlalchemy import select

from fractal_server.app.models import UserGroup
from fractal_server.app.models.security import UserOAuth
from fractal_server.app.models.v2.job import JobV2
from fractal_server.app.routes.api.v2._aux_functions import (
    _workflow_insert_task,
)
from fractal_server.app.schemas.v2 import ResourceType
from fractal_server.app.security import _create_first_group
from fractal_server.app.security import _create_first_user
from fractal_server.app.shutdown import detach_after_shutdown
from fractal_server.main import _check_submitted_jobs
from fractal_server.main import lifespan
from fractal_server.runner.filenames import DETACH_FILENAME
from fractal_server.runner.filenames import SHUTDOWN_FILENAME
from fractal_server.ssh._fabric import FractalSSHList


async def test_app_with_lifespan(
    db,
    override_settings_factory,
    task_factory,
    project_factory,
    workflow_factory,
    dataset_factory,
    job_factory,
    tmp_path,
    local_resource_profile_db,
):
    override_settings_factory(
        FRACTAL_RUNNER_BACKEND=ResourceType.SLURM_SUDO,
        FRACTAL_DEFAULT_GROUP_NAME="All",
    )
    app = FastAPI()
    res = await db.execute(select(UserOAuth))
    assert res.unique().all() == []

    # create first user
    resource, profile = local_resource_profile_db
    _create_first_group()
    await _create_first_user(
        email="admin@example.org",
        password="1234",
        is_superuser=True,
        is_verified=True,
        project_dir="/fake",
        profile_id=profile.id,
    )
    res = await db.execute(select(UserOAuth))
    user = res.scalars().unique().one()  # assert only one user
    res = await db.execute(select(UserGroup))
    res.scalars().unique().one()  # assert only one group

    async with lifespan(app):
        # verify shutdown
        assert len(app.state.jobs) == 0

        task = await task_factory(user_id=user.id, name="task")
        project = await project_factory(user)
        workflow = await workflow_factory(project_id=project.id)
        dataset1 = await dataset_factory(project_id=project.id, name="ds-1")
        await _workflow_insert_task(
            workflow_id=workflow.id, task_id=task.id, db=db, order=0
        )
        # Create job with submitted status
        job = await job_factory(
            project_id=project.id,
            workflow_id=workflow.id,
            dataset_id=dataset1.id,
            status="submitted",
            working_dir=tmp_path.as_posix(),
            last_task_index=0,
        )

        # append submitted job to jobs status
        app.state.jobs.append(job.id)

        # we need to close the db session to get
        # updated data from db
        await db.close()

    # verify that the shutdown file was created during the lifespan cleanup
    assert os.path.exists(f"{job.working_dir}/{SHUTDOWN_FILENAME}")
    job_after = (
        await db.execute(select(JobV2).where(JobV2.id == job.id))
    ).scalar_one_or_none()

    assert job_after.status == "failed"
    assert job_after.log == "\nJob stopped due to app shutdown\n"


async def test_lifespan_shutdown_empty_jobs_list(
    override_settings_factory,
    caplog,
    db,
):
    override_settings_factory(FRACTAL_RUNNER_BACKEND=ResourceType.SLURM_SUDO)
    caplog.set_level(logging.INFO)
    app = FastAPI()
    async with lifespan(app):
        logger = logging.getLogger("fractal_server.lifespan")
        logger.propagate = True
    log_text = "All jobs are either done or failed. Exit."
    assert any(record.message == log_text for record in caplog.records)


async def test_lifespan_shutdown_local(
    caplog,
    monkeypatch,
):
    """
    Here we use a local resource, for coverage of different teardown branches.
    """
    import fractal_server.main
    from fractal_server.logger import set_logger as set_logger_raw

    def _set_logger_and_propagate(logger_name, **kwargs):
        logger = set_logger_raw(logger_name, **kwargs)
        if logger_name == "lifespan.teardown":
            logger.propagate = True
        return logger

    monkeypatch.setattr(
        fractal_server.main, "set_logger", _set_logger_and_propagate
    )

    # Actual test
    caplog.set_level(logging.INFO)
    async with lifespan(FastAPI()):
        pass
    log_text = "Skipping shutdown"
    assert log_text in caplog.text


async def test_lifespan_shutdown_raise_error(
    override_settings_factory,
    monkeypatch,
    caplog,
    db,
):
    # Mock set_logger to set propagate=True
    from fractal_server.logger import set_logger

    def set_logger_propagate(*args, **kwargs):
        logger = set_logger(*args, **kwargs)
        logger.propagate = True
        return logger

    monkeypatch.setattr("fractal_server.main.set_logger", set_logger_propagate)

    # mock function to trigger except

    async def raise_error(*, jobs: list[int], logger_name: str):
        raise ValueError("ERROR")

    monkeypatch.setattr(
        "fractal_server.main.cleanup_after_shutdown", raise_error
    )

    override_settings_factory(FRACTAL_RUNNER_BACKEND=ResourceType.SLURM_SUDO)
    caplog.set_level(logging.INFO)
    app = FastAPI()
    async with lifespan(app):
        logger = logging.getLogger("lifespan.teardown")
        logger.propagate = True

    log_text = (
        "Something went wrong during shutdown phase, "
        "some of running jobs are not shutdown properly. "
        "Original error: ERROR"
    )
    assert any(record.message == log_text for record in caplog.records)


async def test_lifespan_slurm_ssh(override_settings_factory, db):
    override_settings_factory(FRACTAL_RUNNER_BACKEND=ResourceType.SLURM_SSH)
    app = FastAPI()
    async with lifespan(app):
        assert len(app.state.jobs) == 0
        assert isinstance(app.state.fractal_ssh_list, FractalSSHList)
        assert app.state.fractal_ssh_list.size == 0


async def test_check_submitted_jobs(
    db,
    project_factory,
    workflow_factory,
    dataset_factory,
    local_resource_profile_db,
    caplog,
):
    # CASE 1: No submitted jobs
    await _check_submitted_jobs(logger_name="test")
    assert caplog.text == ""

    # CASE 2: One submitted job
    resource, profile = local_resource_profile_db
    await _create_first_user(
        email="1234@example.org",
        password="1234",
        project_dir="/fake",
        profile_id=profile.id,
    )
    user = (await db.execute(select(UserOAuth))).scalars().unique().one()
    proj = await project_factory(user)
    ds = await dataset_factory(project_id=proj.id)
    wf = await workflow_factory(project_id=proj.id)
    db.add(
        JobV2(
            project_id=proj.id,
            dataset_id=ds.id,
            workflow_id=wf.id,
            dataset_dump={},
            workflow_dump={},
            project_dump={},
            last_task_index=0,
            first_task_index=0,
            user_email=user.email,
            status="submitted",
        )
    )
    await db.commit()

    await _check_submitted_jobs(logger_name="test")
    assert "There are 1 submitted job(s) at startup." in caplog.text


async def test_check_submitted_jobs_no_db(caplog):
    await _check_submitted_jobs(logger_name="test")
    assert "Unexpected error" in caplog.text
    assert "psycopg.errors.UndefinedTable" in caplog.text
    print(caplog.text)


async def test_lifespan_shutdown_detach(
    db,
    override_settings_factory,
    MockCurrentUser,
    task_factory,
    project_factory,
    workflow_factory,
    dataset_factory,
    job_factory,
    tmp_path,
    caplog,
):
    """
    With `FRACTAL_SHUTDOWN_MODE=detach`, a shutdown writes a detach file
    (and no shutdown file) for each submitted job, and leaves jobs submitted
    even if no runner acknowledges.
    """
    override_settings_factory(
        FRACTAL_RUNNER_BACKEND=ResourceType.SLURM_SUDO,
        FRACTAL_SHUTDOWN_MODE="detach",
    )
    async with MockCurrentUser() as user:
        project = await project_factory(user)
        workflow = await workflow_factory(project_id=project.id)
        task = await task_factory(user_id=user.id)
        await _workflow_insert_task(
            workflow_id=workflow.id, task_id=task.id, db=db, order=0
        )
        dataset = await dataset_factory(project_id=project.id)
        job = await job_factory(
            project_id=project.id,
            workflow_id=workflow.id,
            dataset_id=dataset.id,
            status="submitted",
            working_dir=tmp_path.as_posix(),
            last_task_index=0,
        )
    app = FastAPI()
    async with lifespan(app):
        app.state.jobs.append(job.id)
        logging.getLogger("fractal_server.lifespan").propagate = True
        caplog.set_level(logging.INFO)
        await db.close()

    assert not (tmp_path / SHUTDOWN_FILENAME).exists()
    assert (tmp_path / DETACH_FILENAME).exists()
    assert "some runners did not detach yet" in caplog.text
    job_after = await db.get(JobV2, job.id)
    assert job_after.status == "submitted"
    assert job_after.log is None


async def test_detach_after_shutdown(
    db,
    override_settings_factory,
    MockCurrentUser,
    task_factory,
    project_factory,
    workflow_factory,
    dataset_factory,
    job_factory,
    tmp_path,
    caplog,
):
    """
    `detach_after_shutdown` waits until runners remove the detach files.
    """
    override_settings_factory(FRACTAL_GRACEFUL_SHUTDOWN_TIME=10)
    async with MockCurrentUser() as user:
        project = await project_factory(user)
        workflow = await workflow_factory(project_id=project.id)
        task = await task_factory(user_id=user.id)
        await _workflow_insert_task(
            workflow_id=workflow.id, task_id=task.id, db=db, order=0
        )
        dataset = await dataset_factory(project_id=project.id)
        jobs = []
        for status, name in [("submitted", "a"), ("done", "b")]:
            (tmp_path / name).mkdir()
            jobs.append(
                await job_factory(
                    project_id=project.id,
                    workflow_id=workflow.id,
                    dataset_id=dataset.id,
                    status=status,
                    working_dir=(tmp_path / name).as_posix(),
                    last_task_index=0,
                )
            )
        # A job whose folder does not exist anymore
        other_dataset = await dataset_factory(project_id=project.id)
        jobs.append(
            await job_factory(
                project_id=project.id,
                workflow_id=workflow.id,
                dataset_id=other_dataset.id,
                status="submitted",
                working_dir=(tmp_path / "missing").as_posix(),
                last_task_index=0,
            )
        )
    detach_file = tmp_path / "a" / DETACH_FILENAME

    async def _runner_acknowledges():
        while not detach_file.exists():
            await asyncio.sleep(0.01)
        detach_file.unlink()

    caplog.set_level(logging.INFO)
    logging.getLogger("test-detach").propagate = True
    t_start = time.perf_counter()
    await asyncio.gather(
        _runner_acknowledges(),
        detach_after_shutdown(
            jobs=[job.id for job in jobs], logger_name="test-detach"
        ),
    )
    assert time.perf_counter() - t_start < 5
    assert "Detach from 1 submitted job(s)." in caplog.text
    assert "All runners detached." in caplog.text
    assert not (tmp_path / "b" / DETACH_FILENAME).exists()

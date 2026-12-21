from concurrent.futures import Executor
from pathlib import Path

import pytest
from sqlalchemy import select

from fractal_server.app.models.v2 import AccountingRecord
from fractal_server.app.models.v2 import DatasetV2
from fractal_server.app.models.v2 import HistoryRun
from fractal_server.app.schemas.v2 import HistoryUnitStatus
from fractal_server.runner.exceptions import JobExecutionError
from fractal_server.runner.executors.local.runner import LocalRunner

from .execute_tasks import execute_tasks_mod


@pytest.fixture()
def local_runner(
    tmp_path,
    local_resource_profile_objects,
):
    root_dir_local = tmp_path / "job"
    resource, profile = local_resource_profile_objects[:]
    with LocalRunner(
        root_dir_local=root_dir_local,
        resource=resource,
        profile=profile,
        fractal_job_id=99,
        resource_id=99,
        user_cache_dir=(tmp_path / "fractal/.fractal_cache").as_posix(),
    ) as r:
        yield r


async def test_parallelize_on_no_images(
    db,
    MockCurrentUser,
    project_factory,
    dataset_factory,
    workflow_factory,
    task_factory,
    workflowtask_factory,
    job_factory,
    tmp_path: Path,
    local_runner: Executor,
    local_resource_profile_db,
):
    """
    Run parallel&compound tasks on a dataset with no images.
    """
    # Preliminary setup
    resource, _ = local_resource_profile_db
    async with MockCurrentUser() as user:
        project = await project_factory(user)
        dataset = await dataset_factory(project_id=project.id)
        workflow = await workflow_factory(project_id=project.id)

        task = await task_factory(
            name="name-1",
            type="parallel",
            command_parallel="echo",
            user_id=user.id,
        )
        wftask = await workflowtask_factory(
            workflow_id=workflow.id,
            task_id=task.id,
            order=0,
        )
        job = await job_factory(
            project_id=project.id,
            dataset_id=dataset.id,
            workflow_id=workflow.id,
            working_dir="/foo",
            status="done",
        )
        with pytest.raises(JobExecutionError, match="empty image list"):
            execute_tasks_mod(
                wf_task_list=[wftask],
                dataset=dataset,
                workflow_dir_local=tmp_path / "job0",
                runner=local_runner,
                user_id=user.id,
                job_id=job.id,
                resource_id=resource.id,
            )

        task = await task_factory(
            name="name-2",
            type="compound",
            command_non_parallel="echo",
            command_parallel="echo",
            user_id=user.id,
        )
        wftask = await workflowtask_factory(
            workflow_id=workflow.id,
            task_id=task.id,
            order=0,
        )
        with pytest.raises(JobExecutionError, match="empty image list"):
            execute_tasks_mod(
                wf_task_list=[wftask],
                dataset=dataset,
                workflow_dir_local=tmp_path / "job1",
                runner=local_runner,
                user_id=user.id,
                job_id=job.id,
                resource_id=resource.id,
            )


async def test_resource_does_not_accept_submissions(
    db,
    MockCurrentUser,
    project_factory,
    dataset_factory,
    workflow_factory,
    task_factory,
    workflowtask_factory,
    job_factory,
    tmp_path: Path,
    local_runner: Executor,
    local_resource_profile_db,
):
    """
    Run parallel&compound tasks on a dataset with no images.
    """
    # Preliminary setup
    resource, _ = local_resource_profile_db
    resource.prevent_new_submissions = True
    db.add(resource)
    await db.commit()

    async with MockCurrentUser() as user:
        project = await project_factory(user)
        dataset = await dataset_factory(
            project_id=project.id, images=[dict(zarr_url="/fake")]
        )
        workflow = await workflow_factory(project_id=project.id)
        task = await task_factory(user_id=user.id)
        wftask = await workflowtask_factory(
            workflow_id=workflow.id, task_id=task.id
        )
        job = await job_factory(
            project_id=project.id,
            dataset_id=dataset.id,
            workflow_id=workflow.id,
            working_dir="/foo",
            status="done",
        )
        with pytest.raises(
            JobExecutionError,
            match="resource is not currently active",
        ):
            execute_tasks_mod(
                wf_task_list=[wftask],
                dataset=dataset,
                workflow_dir_local=tmp_path / "job0",
                runner=local_runner,
                user_id=user.id,
                job_id=job.id,
                resource_id=resource.id,
            )


async def test_task_end_single_commit(
    db,
    MockCurrentUser,
    project_factory,
    dataset_factory,
    workflow_factory,
    workflowtask_factory,
    job_factory,
    tmp_path: Path,
    local_runner: Executor,
    fractal_tasks_mock_db,
    local_resource_profile_db,
    monkeypatch,
):
    """
    A failure before the end-of-task commit saves none of the task outputs.
    """
    resource, profile = local_resource_profile_db
    async with MockCurrentUser(profile_id=profile.id) as user:
        project = await project_factory(user)
        dataset = await dataset_factory(
            project_id=project.id, zarr_dir=(tmp_path / "zarr").as_posix()
        )
        workflow = await workflow_factory(project_id=project.id)
        wftask = await workflowtask_factory(
            workflow_id=workflow.id,
            task_id=fractal_tasks_mock_db["dummy_insert_single_image"].id,
        )
        job = await job_factory(
            project_id=project.id,
            dataset_id=dataset.id,
            workflow_id=workflow.id,
            working_dir="/foo",
        )

    def _fail(**kwargs):
        raise RuntimeError("Error before commit")

    monkeypatch.setattr(
        "fractal_server.runner.v2.runner.AccountingRecord", _fail
    )
    with pytest.raises(RuntimeError, match="Error before commit"):
        execute_tasks_mod(
            wf_task_list=[wftask],
            dataset=dataset,
            workflow_dir_local=tmp_path / "job",
            runner=local_runner,
            user_id=user.id,
            job_id=job.id,
            resource_id=resource.id,
        )

    db.expunge_all()
    dataset = await db.get(DatasetV2, dataset.id)
    assert dataset.images == []
    history_run = (await db.execute(select(HistoryRun))).scalar_one()
    assert history_run.status == HistoryUnitStatus.SUBMITTED
    res = await db.execute(select(AccountingRecord))
    assert res.scalars().all() == []

import sys

from devtools import debug

from fractal_server.app.models.v2 import JobV2
from fractal_server.app.models.v2 import WorkflowV2
from fractal_server.app.routes.api.v2._aux_functions import (
    _workflow_insert_task,
)
from fractal_server.app.schemas.v2 import JobStatusType
from fractal_server.runner.v2.resume import ResumeSpec
from fractal_server.runner.v2.submit_workflow import submit_workflow


async def test_fail_submit_workflows_wrong_IDs(
    MockCurrentUser,
    project_factory,
    workflow_factory,
    dataset_factory,
    task_factory,
    job_factory,
    tmp_path,
    db,
    local_resource_profile_objects,
):
    res, prof = local_resource_profile_objects[:]
    async with MockCurrentUser() as user:
        project = await project_factory(user)
        workflow = await workflow_factory(project_id=project.id)
        task = await task_factory(user_id=user.id)
        await _workflow_insert_task(
            workflow_id=workflow.id, task_id=task.id, db=db, order=0
        )
        dataset = await dataset_factory(project_id=project.id)

        submit_workflow(
            workflow_id=workflow.id,
            dataset_id=dataset.id,
            job_id=9999999,
            user_id=user.id,
            resource=res,
            profile=prof,
            user_cache_dir=tmp_path / "cache",
        )

        job = await job_factory(
            project_id=project.id,
            dataset_id=dataset.id,
            workflow_id=workflow.id,
            working_dir=tmp_path.as_posix(),
        )
        assert job.status == JobStatusType.SUBMITTED
        submit_workflow(
            workflow_id=9999999,
            dataset_id=9999999,
            job_id=job.id,
            user_id=user.id,
            resource=res,
            profile=prof,
            user_cache_dir=tmp_path / "cache",
        )
        await db.refresh(job)
        assert job.status == JobStatusType.FAILED


async def test_mkdir_error(
    project_factory,
    dataset_factory,
    workflow_factory,
    task_factory,
    job_factory,
    db,
    tmp_path,
    MockCurrentUser,
    slurm_sudo_resource_profile_objects,
):
    res, prof = slurm_sudo_resource_profile_objects[:]

    # Edit resource&profile so that we don't need to spin up containers to
    # reach the error branch
    res.jobs_slurm_python_worker = sys.executable
    prof.username = None

    async with MockCurrentUser(is_verified=True) as user:
        project = await project_factory(user)
        dataset = await dataset_factory(project_id=project.id, name="ds")
        workflow = await workflow_factory(project_id=project.id, name="wf")  # noqa
        task = await task_factory(user_id=user.id)
        await _workflow_insert_task(
            workflow_id=workflow.id, task_id=task.id, db=db, order=0
        )
        job = await job_factory(
            project_id=project.id,
            dataset_id=dataset.id,
            workflow_id=workflow.id,
            working_dir=(tmp_path / "local").as_posix(),
            working_dir_user=(tmp_path / "remote").as_posix(),
            status="submitted",
        )

        submit_workflow(
            workflow_id=workflow.id,
            dataset_id=dataset.id,
            job_id=job.id,
            user_id=user.id,
            user_cache_dir=(tmp_path / "xxx").as_posix(),
            resource=res,
            profile=prof,
        )

        await db.close()
        job = await db.get(JobV2, job.id)

        assert job.status == "failed"
        assert "Could not mkdir" in job.log


async def test_submit_workflow_failure(
    tmp_path,
    project_factory,
    workflow_factory,
    task_factory,
    dataset_factory,
    job_factory,
    MockCurrentUser,
    db,
    local_resource_profile_objects,
):
    """
    WHEN calling `submit_workflow`
    IF `working_dir` already exists
    THEN the job entry in the db is updated
    """
    res, prof = local_resource_profile_objects[:]

    working_dir = tmp_path / "job_dir"
    working_dir.mkdir()
    assert working_dir.exists()

    async with MockCurrentUser() as user:
        task = await task_factory(user_id=user.id)
        project = await project_factory(user=user)
        workflow = await workflow_factory(project_id=project.id)
        await _workflow_insert_task(
            workflow_id=workflow.id, task_id=task.id, db=db, order=0
        )
        dataset = await dataset_factory(project_id=project.id)
        job = await job_factory(
            project_id=project.id,
            dataset_id=dataset.id,
            workflow_id=workflow.id,
            working_dir=working_dir.as_posix(),
            working_dir_user=(working_dir / "remote").as_posix(),
        )
        db.expunge_all()

        submit_workflow(
            workflow_id=workflow.id,
            dataset_id=dataset.id,
            job_id=job.id,
            user_id=user.id,
            resource=res,
            profile=prof,
            user_cache_dir=tmp_path / "cache",
        )

    job = await db.get(JobV2, job.id)
    debug(job)
    assert job.status == "failed"
    assert "FileExistsError" in job.log


async def test_submit_workflow_resume(
    tmp_path,
    project_factory,
    workflow_factory,
    task_factory,
    dataset_factory,
    job_factory,
    MockCurrentUser,
    db,
    slurm_rest_resource_profile_fake_objects,
    monkeypatch,
):
    """
    A resume reuses the local job folder and runs with the `ResumeSpec` values.
    """
    res, prof = slurm_rest_resource_profile_fake_objects[:]
    working_dir = tmp_path / "job_dir"
    working_dir.mkdir()

    calls = []
    monkeypatch.setattr(
        "fractal_server.runner.v2.submit_workflow.slurm_rest_process_workflow",
        lambda **kwargs: calls.append(kwargs),
    )
    async with MockCurrentUser() as user:
        project = await project_factory(user=user)
        workflow = await workflow_factory(project_id=project.id)
        for ind in range(2):
            task = await task_factory(user_id=user.id, index=ind)
            await _workflow_insert_task(
                workflow_id=workflow.id, task_id=task.id, db=db, order=ind
            )
        dataset = await dataset_factory(project_id=project.id)
        job = await job_factory(
            project_id=project.id,
            dataset_id=dataset.id,
            workflow_id=workflow.id,
            working_dir=working_dir.as_posix(),
            working_dir_user=(tmp_path / "remote").as_posix(),
        )
        db.expunge_all()

        submit_workflow(
            workflow_id=workflow.id,
            dataset_id=dataset.id,
            job_id=job.id,
            user_id=user.id,
            resource=res,
            profile=prof,
            user_cache_dir=(tmp_path / "cache").as_posix(),
            resume=ResumeSpec(
                first_task_index=1,
                type_filters={"a": True},
                adopt_since=123,
                first_task_settings={"args_parallel": {"x": 1}},
            ),
        )

    job = await db.get(JobV2, job.id)
    assert job.status == JobStatusType.DONE
    assert "RESUME execution" in job.log
    (kwargs,) = calls
    assert kwargs["first_task_index"] == 1
    assert kwargs["job_type_filters"] == {"a": True}
    assert kwargs["adopt_since"] == 123
    # The task runs with the settings it had started with...
    assert kwargs["workflow"].task_list[1].args_parallel == {"x": 1}
    # ...while the database keeps the edited ones
    db.expunge_all()
    workflow = await db.get(WorkflowV2, workflow.id)
    assert workflow.task_list[1].args_parallel is None

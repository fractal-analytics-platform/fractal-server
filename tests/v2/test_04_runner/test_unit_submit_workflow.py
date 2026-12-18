import sys

from devtools import debug

from fractal_server.app.models.v2 import JobV2
from fractal_server.app.routes.api.v2._aux_functions import (
    _workflow_insert_task,
)
from fractal_server.app.schemas.v2 import JobStatusType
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


async def test_submit_workflow_detached(
    tmp_path,
    project_factory,
    workflow_factory,
    task_factory,
    dataset_factory,
    job_factory,
    MockCurrentUser,
    db,
    local_resource_profile_objects,
    monkeypatch,
):
    """
    WHEN the runner raises `JobDetached` (app shutdown in detach mode)
    THEN the job stays submitted, its folder is not zipped, and the detach
        file is removed
    """
    import fractal_server.runner.v2.submit_workflow
    from fractal_server.runner.exceptions import JobDetached
    from fractal_server.runner.filenames import DETACH_FILENAME

    res, prof = local_resource_profile_objects[:]
    working_dir = tmp_path / "job_dir"

    def _process_workflow(**kwargs):
        (working_dir / DETACH_FILENAME).touch()
        raise JobDetached()

    monkeypatch.setattr(
        fractal_server.runner.v2.submit_workflow,
        "_get_process_workflow",
        lambda resource_type: _process_workflow,
    )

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
            working_dir_user=working_dir.as_posix(),
            status=JobStatusType.SUBMITTED,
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
    assert job.status == JobStatusType.SUBMITTED
    assert job.end_timestamp is None
    assert working_dir.is_dir()
    assert not (working_dir / DETACH_FILENAME).exists()
    assert not tmp_path.joinpath("job_dir.zip").exists()
    assert (
        "the job stays submitted" in (working_dir / "workflow.log").read_text()
    )


async def test_submit_workflow_resume(
    tmp_path,
    project_factory,
    workflow_factory,
    task_factory,
    dataset_factory,
    job_factory,
    MockCurrentUser,
    db,
    local_resource_profile_objects,
    slurm_sudo_resource_profile_objects,
    monkeypatch,
):
    """
    WHEN calling `submit_workflow` with `resume`
    THEN the existing job folder is reused, a stale detach file is removed,
        and the workflow restarts from `resume.first_task_index` with
        `adopt_since`, if the runner supports resume
    """
    import fractal_server.runner.v2.submit_workflow
    from fractal_server.runner.filenames import DETACH_FILENAME
    from fractal_server.runner.v2.resume.spec import ResumeSpec

    calls = []

    def _process_workflow(**kwargs):
        calls.append(kwargs)

    monkeypatch.setattr(
        fractal_server.runner.v2.submit_workflow,
        "_get_process_workflow",
        lambda resource_type: _process_workflow,
    )
    resume = ResumeSpec(
        first_task_index=1, type_filters={"done0": True}, adopt_since=123
    )

    async with MockCurrentUser() as user:
        project = await project_factory(user=user)
        workflow = await workflow_factory(project_id=project.id)
        for order in range(2):
            task = await task_factory(user_id=user.id, name=f"task{order}")
            await _workflow_insert_task(
                workflow_id=workflow.id, task_id=task.id, db=db, order=order
            )
        jobs = []
        for name in ("sudo", "local"):
            dataset = await dataset_factory(project_id=project.id)
            working_dir = tmp_path / name
            working_dir.mkdir()
            (working_dir / DETACH_FILENAME).touch()
            jobs.append(
                await job_factory(
                    project_id=project.id,
                    dataset_id=dataset.id,
                    workflow_id=workflow.id,
                    working_dir=working_dir.as_posix(),
                    working_dir_user=(working_dir / "remote").as_posix(),
                    status=JobStatusType.SUBMITTED,
                )
            )
        db.expunge_all()

        for job, (res, prof) in zip(
            jobs,
            [
                slurm_sudo_resource_profile_objects,
                local_resource_profile_objects,
            ],
        ):
            submit_workflow(
                workflow_id=workflow.id,
                dataset_id=job.dataset_id,
                job_id=job.id,
                user_id=user.id,
                resource=res,
                profile=prof,
                user_cache_dir=tmp_path / "cache",
                resume=resume,
            )

    # Runner with resume
    (kwargs,) = calls
    assert kwargs["job_id"] == jobs[0].id
    assert kwargs["first_task_index"] == 1
    assert kwargs["job_type_filters"] == {"done0": True}
    assert kwargs["adopt_since"] == 123
    assert not (tmp_path / "sudo" / DETACH_FILENAME).exists()
    job = await db.get(JobV2, jobs[0].id)
    assert job.status == JobStatusType.DONE

    # Runner without resume
    job = await db.get(JobV2, jobs[1].id)
    assert job.status == JobStatusType.FAILED
    assert job.log.startswith("Job resumed after a server restart, from task 1")
    assert "LocalRunner does not support resume" in job.log


async def test_submit_workflow_job_lock(
    tmp_path,
    project_factory,
    workflow_factory,
    task_factory,
    dataset_factory,
    job_factory,
    MockCurrentUser,
    db,
    local_resource_profile_objects,
    monkeypatch,
):
    """
    WHEN another process holds the lock of the job (and so runs it)
    THEN `submit_workflow` leaves the job alone
    OTHERWISE it holds the lock while it runs the job, and releases it
    """
    import fractal_server.runner.v2.submit_workflow
    from fractal_server.runner.job_lock import JobLock

    res, prof = local_resource_profile_objects[:]
    lock_held_while_running = []

    def _process_workflow(**kwargs):
        lock_held_while_running.append(not JobLock(kwargs["job_id"]).acquire())

    monkeypatch.setattr(
        fractal_server.runner.v2.submit_workflow,
        "_get_process_workflow",
        lambda resource_type: _process_workflow,
    )
    async with MockCurrentUser() as user:
        task = await task_factory(user_id=user.id)
        project = await project_factory(user=user)
        workflow = await workflow_factory(project_id=project.id)
        await _workflow_insert_task(
            workflow_id=workflow.id, task_id=task.id, db=db, order=0
        )
        dataset = await dataset_factory(project_id=project.id)
        working_dir = tmp_path / "job_dir"
        job = await job_factory(
            project_id=project.id,
            dataset_id=dataset.id,
            workflow_id=workflow.id,
            working_dir=working_dir.as_posix(),
            working_dir_user=working_dir.as_posix(),
            status=JobStatusType.SUBMITTED,
        )
        db.expunge_all()
        kwargs = dict(
            workflow_id=workflow.id,
            dataset_id=dataset.id,
            job_id=job.id,
            user_id=user.id,
            resource=res,
            profile=prof,
            user_cache_dir=tmp_path / "cache",
        )

        other_process = JobLock(job.id)
        assert other_process.acquire()
        submit_workflow(**kwargs)
        assert lock_held_while_running == []
        assert not working_dir.exists()
        other_process.release()

        submit_workflow(**kwargs)
        assert lock_held_while_running == [True]
        released = JobLock(job.id)
        assert released.acquire()
        released.release()

    job = await db.get(JobV2, job.id)
    assert job.status == JobStatusType.DONE

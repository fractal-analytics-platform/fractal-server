from dataclasses import replace
from pathlib import Path
from tempfile import mkdtemp
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from fractal_server import __VERSION__
from fractal_server.app.db import get_sync_db
from fractal_server.app.models import orm_model_to_dict
from fractal_server.app.models.v2 import HistoryImageCache
from fractal_server.app.models.v2 import HistoryRun
from fractal_server.app.models.v2 import HistoryUnit
from fractal_server.app.models.v2 import JobV2
from fractal_server.app.resume import resume_jobs_on_startup
from fractal_server.app.routes.api.v2._aux_functions import (
    _workflow_insert_task,
)
from fractal_server.app.schemas.v2 import HistoryUnitStatus
from fractal_server.app.schemas.v2 import JobStatusType
from fractal_server.images.status_tools import IMAGE_STATUS_KEY
from fractal_server.runner.filenames import WORKFLOW_LOG_FILENAME
from fractal_server.runner.v2.resume import ResumeAction
from fractal_server.runner.v2.resume import ResumeError
from fractal_server.runner.v2.resume import ResumePlan
from fractal_server.runner.v2.resume import apply_resume_plan
from fractal_server.runner.v2.resume import plan_resume
from fractal_server.ssh._fabric import FractalSSHList
from fractal_server.utils import SERVER_START_ENV_VAR
from fractal_server.utils import get_timestamp

DONE = HistoryUnitStatus.DONE
FAILED = HistoryUnitStatus.FAILED
SUBMITTED = HistoryUnitStatus.SUBMITTED


@pytest.fixture
async def make_job(
    db,
    tmp_path,
    project_factory,
    workflow_factory,
    dataset_factory,
    task_factory,
    job_factory,
):
    """
    Factory of `submitted` jobs of a three-task workflow, with one history
    run per given status (the last one with a unit, if `with_unit`).
    """

    async def _make_job(
        user, run_statuses, *, with_unit: bool = False, **job_kwargs
    ) -> JobV2:
        project = await project_factory(user)
        workflow = await workflow_factory(project_id=project.id)
        for ind in range(3):
            task = await task_factory(
                user_id=user.id,
                index=ind,
                # Task groups are unique within the default user group
                name=f"task{ind}-project{project.id}",
                output_types={f"t{ind}": True},
            )
            await _workflow_insert_task(
                workflow_id=workflow.id, task_id=task.id, db=db, order=ind
            )
        dataset = await dataset_factory(project_id=project.id)
        working_dir = Path(mkdtemp(dir=tmp_path))
        (working_dir / WORKFLOW_LOG_FILENAME).write_text("workflow log\n")
        job_kwargs.setdefault("fractal_server_version", __VERSION__)
        job_kwargs.setdefault("user_email", user.email)
        job = await job_factory(
            project_id=project.id,
            dataset_id=dataset.id,
            workflow_id=workflow.id,
            working_dir=working_dir.as_posix(),
            type_filters={"a": True},
            **job_kwargs,
        )
        await db.refresh(workflow)
        for wftask, status in zip(workflow.task_list, run_statuses):
            run = HistoryRun(
                dataset_id=dataset.id,
                workflowtask_id=wftask.id,
                job_id=job.id,
                task_id=wftask.task_id,
                # As when the task started, before the user edited it
                workflowtask_dump=orm_model_to_dict(wftask, exclude={"task"})
                | {"args_parallel": {"old": True}},
                task_group_dump={},
                num_available_images=0,
                status=status,
            )
            db.add(run)
            await db.flush()
        if with_unit:
            unit = HistoryUnit(
                history_run_id=run.id,
                logfile="log",
                status=SUBMITTED,
                zarr_urls=["/zarr/a"],
            )
            db.add(unit)
            await db.flush()
            db.add(
                HistoryImageCache(
                    zarr_url="/zarr/a",
                    dataset_id=dataset.id,
                    workflowtask_id=wftask.id,
                    latest_history_unit_id=unit.id,
                )
            )
        await db.commit()
        return job

    return _make_job


@pytest.mark.parametrize(
    "run_statuses,action,first_task_index,type_filters,has_run",
    [
        ([], ResumeAction.RESUME, 0, {"a": True}, False),
        ([DONE], ResumeAction.RESUME, 1, {"a": True, "t0": True}, False),
        (
            [DONE, SUBMITTED],
            ResumeAction.RESUME,
            1,
            {"a": True, "t0": True},
            True,
        ),
        ([DONE, DONE, DONE], ResumeAction.MARK_DONE, None, None, False),
        ([DONE, FAILED], ResumeAction.MARK_FAILED, None, None, False),
    ],
)
async def test_plan_resume(
    run_statuses,
    action,
    first_task_index,
    type_filters,
    has_run,
    make_job,
    MockCurrentUser,
    slurm_rest_resource_profile_fake_db,
):
    _, prof = slurm_rest_resource_profile_fake_db
    async with MockCurrentUser(profile_id=prof.id) as user:
        job = await make_job(user, run_statuses)
    plan = plan_resume(job_id=job.id, started_before=get_timestamp())
    assert plan.action == action
    assert (plan.history_run_id is not None) == has_run
    assert plan.warnings == []
    if action == ResumeAction.RESUME:
        assert plan.resume.first_task_index == first_task_index
        assert plan.resume.type_filters == type_filters
        assert plan.resume.adopt_since < job.start_timestamp.timestamp()
        settings = plan.resume.first_task_settings
        if has_run:
            assert settings["args_parallel"] == {"old": True}
            assert settings["type_filters"] == {}
        else:
            assert settings is None
    else:
        assert plan.resume is None


async def test_plan_resume_not_resumed(
    make_job,
    MockCurrentUser,
    slurm_rest_resource_profile_fake_db,
):
    assert plan_resume(job_id=9999, started_before=get_timestamp()) is None

    _, prof = slurm_rest_resource_profile_fake_db
    async with MockCurrentUser(profile_id=prof.id) as user:
        job = await make_job(
            user,
            [DONE],
            attribute_filters={IMAGE_STATUS_KEY: ["failed"]},
        )

    # A live server process runs it
    plan = plan_resume(job_id=job.id, started_before=job.start_timestamp)
    assert plan.action == ResumeAction.NONE

    plan = plan_resume(job_id=job.id, started_before=get_timestamp())
    assert plan.action == ResumeAction.MARK_FAILED
    assert "given status" in plan.reason
    assert plan.history_run_id is None


@pytest.mark.parametrize(
    "version,run_statuses,action",
    [
        # Too old, or newer than the server
        ("0.0.1", [DONE], ResumeAction.MARK_FAILED),
        ("99.0.0", [DONE], ResumeAction.MARK_FAILED),
        # No task started: run from the start, as a new job
        ("0.0.1", [], ResumeAction.RESUME),
        # Compatible
        ("0.0.2", [DONE], ResumeAction.RESUME),
    ],
)
async def test_plan_resume_version(
    version,
    run_statuses,
    action,
    monkeypatch,
    make_job,
    MockCurrentUser,
    slurm_rest_resource_profile_fake_db,
):
    monkeypatch.setattr(
        "fractal_server.runner.v2.resume.RESUME_MIN_VERSION", "0.0.2"
    )
    _, prof = slurm_rest_resource_profile_fake_db
    async with MockCurrentUser(profile_id=prof.id) as user:
        job = await make_job(user, run_statuses, fractal_server_version=version)
    plan = plan_resume(job_id=job.id, started_before=get_timestamp())
    assert plan.action == action
    if action == ResumeAction.MARK_FAILED:
        assert version in plan.reason
    else:
        assert version in plan.warnings[0]


async def test_plan_resume_status_filter_all_done(
    make_job,
    MockCurrentUser,
    slurm_rest_resource_profile_fake_db,
):
    # Nothing to run again, so the image-status filter does not matter
    _, prof = slurm_rest_resource_profile_fake_db
    async with MockCurrentUser(profile_id=prof.id) as user:
        job = await make_job(
            user,
            [DONE, DONE, DONE],
            attribute_filters={IMAGE_STATUS_KEY: ["failed"]},
        )
    plan = plan_resume(job_id=job.id, started_before=get_timestamp())
    assert plan.action == ResumeAction.MARK_DONE


async def test_plan_resume_not_resumable_resource(make_job, MockCurrentUser):
    # Default user: local resource
    async with MockCurrentUser() as user:
        job = await make_job(user, [])
    plan = plan_resume(job_id=job.id, started_before=get_timestamp())
    assert plan.action == ResumeAction.NONE
    assert "local" in plan.reason


@pytest.mark.parametrize("run_statuses", [[], [DONE, SUBMITTED]])
async def test_apply_resume_plan(
    run_statuses,
    db,
    make_job,
    MockCurrentUser,
    slurm_rest_resource_profile_fake_db,
):
    _, prof = slurm_rest_resource_profile_fake_db
    async with MockCurrentUser(profile_id=prof.id) as user:
        job = await make_job(user, run_statuses, with_unit=bool(run_statuses))
    started_before = get_timestamp()
    plan = plan_resume(job_id=job.id, started_before=started_before)

    with pytest.raises(ResumeError, match="Nothing to apply"):
        apply_resume_plan(
            plan=ResumePlan(job_id=job.id), started_before=started_before
        )
    with next(get_sync_db()) as other_db:
        other_db.execute(
            select(JobV2).where(JobV2.id == job.id).with_for_update()
        )
        with pytest.raises(ResumeError, match="another process"):
            apply_resume_plan(plan=plan, started_before=started_before)

    spec = apply_resume_plan(plan=plan, started_before=started_before)
    assert spec == plan.resume
    db.expunge_all()
    # The interrupted run goes, with its unit and image-cache row
    res = await db.execute(select(HistoryRun))
    assert len(res.scalars().all()) == max(len(run_statuses) - 1, 0)
    for model in (HistoryUnit, HistoryImageCache):
        res = await db.execute(select(model))
        assert res.scalars().all() == []
    job = await db.get(JobV2, job.id)
    assert job.status == JobStatusType.SUBMITTED
    assert f"RESUME boot={started_before.isoformat()}" in job.log

    # Once per server start
    with pytest.raises(ResumeError, match="already resumed"):
        apply_resume_plan(plan=plan, started_before=started_before)
    plan_again = plan_resume(job_id=job.id, started_before=started_before)
    assert plan_again.action == ResumeAction.NONE
    assert "already resumed" in plan_again.reason

    # The resumed run crashes too: resumed again after the next server start
    next_start = get_timestamp()
    plan_again = plan_resume(job_id=job.id, started_before=next_start)
    assert plan_again.action == ResumeAction.RESUME
    # The run with the settings is gone, as the task was not rerun here
    assert plan_again.resume == replace(plan.resume, first_task_settings=None)
    assert plan_again.history_run_id is None
    assert apply_resume_plan(plan=plan_again, started_before=next_start)
    db.expunge_all()
    job = await db.get(JobV2, job.id)
    assert job.log.count("RESUME boot=") == 2


@pytest.mark.parametrize(
    "run_statuses,attribute_filters,with_unit,status",
    [
        ([DONE, DONE, DONE], {}, False, JobStatusType.DONE),
        ([FAILED], {}, False, JobStatusType.FAILED),
        # Not resumable: the interrupted run and its unit fail too
        (
            [DONE, SUBMITTED],
            {IMAGE_STATUS_KEY: ["failed"]},
            True,
            JobStatusType.FAILED,
        ),
    ],
)
async def test_apply_resume_plan_mark(
    run_statuses,
    attribute_filters,
    with_unit,
    status,
    db,
    make_job,
    MockCurrentUser,
    slurm_rest_resource_profile_fake_db,
):
    _, prof = slurm_rest_resource_profile_fake_db
    async with MockCurrentUser(profile_id=prof.id) as user:
        job = await make_job(
            user,
            run_statuses,
            with_unit=with_unit,
            attribute_filters=attribute_filters,
        )
    started_before = get_timestamp()
    plan = plan_resume(job_id=job.id, started_before=started_before)
    assert apply_resume_plan(plan=plan, started_before=started_before) is None
    db.expunge_all()
    job = await db.get(JobV2, job.id)
    assert job.status == status
    assert job.end_timestamp is not None
    assert job.log.startswith("workflow log\n")
    assert plan.reason in job.log
    assert Path(f"{job.working_dir}.zip").exists()
    for column in (HistoryRun.status, HistoryUnit.status):
        res = await db.execute(select(column))
        assert SUBMITTED not in res.scalars().all()

    plan = plan_resume(job_id=job.id, started_before=get_timestamp())
    assert plan.action == ResumeAction.NONE
    assert f"'{status}'" in plan.reason


class _ThreadNow:
    """
    Replaces `Thread`, running the target in the current thread.
    """

    def __init__(self, *, target, args=(), kwargs=None, daemon):
        self.start = lambda: target(*args, **(kwargs or {}))


async def test_resume_jobs_on_startup(
    db,
    monkeypatch,
    make_job,
    MockCurrentUser,
    slurm_rest_resource_profile_fake_db,
):
    _, prof = slurm_rest_resource_profile_fake_db
    jobs = {}
    for name, run_statuses in [
        ("resumed", [DONE, SUBMITTED]),
        ("done", [DONE, DONE, DONE]),
        ("live", [DONE, SUBMITTED]),
    ]:
        if name == "live":
            monkeypatch.setenv(
                SERVER_START_ENV_VAR, get_timestamp().isoformat()
            )
        async with MockCurrentUser(profile_id=prof.id) as user:
            jobs[name] = await make_job(user, run_statuses)
    calls = []
    monkeypatch.setattr("fractal_server.app.resume.Thread", _ThreadNow)
    monkeypatch.setattr(
        "fractal_server.app.resume.submit_workflow",
        lambda **kwargs: calls.append(kwargs),
    )
    app = SimpleNamespace(
        state=SimpleNamespace(jobs=[], fractal_ssh_list=FractalSSHList())
    )

    resume_jobs_on_startup(app)
    assert [kwargs["job_id"] for kwargs in calls] == [jobs["resumed"].id]
    assert calls[0]["resume"].first_task_index == 1
    assert app.state.jobs == [jobs["resumed"].id]
    db.expunge_all()
    for name, status in [
        ("resumed", JobStatusType.SUBMITTED),
        ("done", JobStatusType.DONE),
        ("live", JobStatusType.SUBMITTED),
    ]:
        assert (await db.get(JobV2, jobs[name].id)).status == status

    # E.g. another gunicorn worker
    resume_jobs_on_startup(app)
    assert len(calls) == 1


async def test_resume_jobs_on_startup_error(
    db,
    monkeypatch,
    make_job,
    MockCurrentUser,
    slurm_rest_resource_profile_fake_db,
):
    _, prof = slurm_rest_resource_profile_fake_db
    async with MockCurrentUser(profile_id=prof.id) as user:
        job = await make_job(user, [DONE, SUBMITTED], with_unit=True)
    monkeypatch.setenv(SERVER_START_ENV_VAR, get_timestamp().isoformat())
    monkeypatch.setattr("fractal_server.app.resume.Thread", _ThreadNow)

    class _FailingSSHList:
        def get(self, **kwargs):
            raise RuntimeError("SSH error")

    app = SimpleNamespace(
        state=SimpleNamespace(jobs=[], fractal_ssh_list=_FailingSSHList())
    )
    resume_jobs_on_startup(app)
    # The launch arguments come before apply, so the job is untouched
    assert app.state.jobs == []
    db.expunge_all()
    job = await db.get(JobV2, job.id)
    assert job.status == JobStatusType.SUBMITTED
    assert "RESUME boot=" not in (job.log or "")
    res = await db.execute(select(HistoryRun))
    assert len(res.scalars().all()) == 2


async def test_resume_admin_endpoints(
    app,
    client,
    monkeypatch,
    make_job,
    MockCurrentUser,
    slurm_rest_resource_profile_fake_db,
):
    _, prof = slurm_rest_resource_profile_fake_db
    async with MockCurrentUser(profile_id=prof.id) as user:
        interrupted = await make_job(user, [DONE, SUBMITTED])
    monkeypatch.setenv(SERVER_START_ENV_VAR, get_timestamp().isoformat())
    async with MockCurrentUser(profile_id=prof.id) as user:
        live = await make_job(user, [DONE, SUBMITTED])
    calls = []
    monkeypatch.setattr(
        "fractal_server.app.routes.admin.v2.resume.submit_workflow",
        lambda **kwargs: calls.append(kwargs["job_id"]),
    )
    app.state.fractal_ssh_list = FractalSSHList()
    prefix = "/admin/v2/resume"

    async with MockCurrentUser(is_superuser=True):
        res = await client.get(f"{prefix}/")
        assert res.status_code == 200
        assert [(plan["job_id"], plan["action"]) for plan in res.json()] == [
            (interrupted.id, "resume"),
            (live.id, "none"),
        ]

        res = await client.post(f"{prefix}/job/{interrupted.id}/")
        assert res.status_code == 200
        assert res.json()["action"] == "resume"
        assert calls == [interrupted.id]
        assert app.state.jobs == [interrupted.id]
        res = await client.post(f"{prefix}/job/{interrupted.id}/")
        assert res.status_code == 422
        assert "already resumed" in res.json()["detail"]

        # E.g. left by the crash of a single worker
        res = await client.post(f"{prefix}/job/{live.id}/")
        assert res.status_code == 422
        assert "after the server start" in res.json()["detail"]
        res = await client.post(f"{prefix}/job/{live.id}/?force=true")
        assert res.status_code == 200
        assert calls == [interrupted.id, live.id]

        res = await client.post(f"{prefix}/job/9999/")
        assert res.status_code == 404

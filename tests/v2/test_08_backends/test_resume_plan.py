"""
Plan and apply the resume of an orphaned job (cases C0-C6), with a database
but without a cluster.
"""

import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy import select

from fractal_server.app.models import orm_model_to_dict
from fractal_server.app.models.v2 import HistoryRun
from fractal_server.app.models.v2 import HistoryUnit
from fractal_server.app.models.v2 import JobV2
from fractal_server.app.routes.api.v2._aux_functions import (
    _workflow_insert_task,
)
from fractal_server.app.schemas.v2 import HistoryUnitStatus
from fractal_server.app.schemas.v2 import JobStatusType
from fractal_server.app.schemas.v2 import ResourceType
from fractal_server.runner.executors.local.runner import LocalRunner
from fractal_server.runner.executors.slurm_common.existing_slurm_jobs import (
    ExistingSlurmJob,
)
from fractal_server.runner.executors.slurm_rest.runner import SlurmRestRunner
from fractal_server.runner.executors.slurm_ssh.runner import SlurmSSHRunner
from fractal_server.runner.executors.slurm_sudo.runner import SlurmSudoRunner
from fractal_server.runner.job_lock import JobLock
from fractal_server.runner.v2.resume import actions as actions_module
from fractal_server.runner.v2.resume import plan as plan_module
from fractal_server.runner.v2.resume.actions import ResumeError
from fractal_server.runner.v2.resume.actions import ResumeLaunch
from fractal_server.runner.v2.resume.actions import apply_resume_plan
from fractal_server.runner.v2.resume.plan import ACCOUNTING_START_MARGIN
from fractal_server.runner.v2.resume.plan import BOOT_MARKER
from fractal_server.runner.v2.resume.plan import SERVER_BOOT_TIMESTAMP
from fractal_server.runner.v2.resume.plan import ResumeAction
from fractal_server.runner.v2.resume.plan import ResumeCase
from fractal_server.runner.v2.resume.plan import last_resumed_task_index
from fractal_server.runner.v2.resume.plan import list_orphan_candidates
from fractal_server.runner.v2.resume.plan import plan_resume
from fractal_server.runner.v2.submit_workflow import get_runner_class

SUBFOLDERS = ["0_task0", "1_task1", "2_task2"]


def test_last_resumed_task_index():
    boot = "2026-10-13T10:00:00.000001+00:00"
    assert last_resumed_task_index(None) is None
    assert last_resumed_task_index("some log") is None
    log = (
        "some log\n"
        f"RESUME boot={boot} k=2 C6_run_with_units -> resume at x\n"
        "\n"
        f"RESUME boot={boot} k=13 C4_next_task_not_started -> resume at y\n"
    )
    assert last_resumed_task_index(log) == 13
    # Mark-only resumes do not relaunch the job
    log += f"\nRESUME boot={boot} C2_all_tasks_done -> mark_done at z\n"
    assert last_resumed_task_index(log) == 13
    assert last_resumed_task_index(f"x RESUME boot={boot} k=1 C4 -> ") is None


@pytest.mark.parametrize(
    "resource_type,runner_class,supports_resume",
    [
        (ResourceType.LOCAL, LocalRunner, False),
        (ResourceType.SLURM_SUDO, SlurmSudoRunner, True),
        (ResourceType.SLURM_SSH, SlurmSSHRunner, True),
        (ResourceType.SLURM_REST, SlurmRestRunner, True),
    ],
)
def test_get_runner_class(resource_type, runner_class, supports_resume):
    assert get_runner_class(resource_type) is runner_class
    assert runner_class.supports_resume is supports_resume


@pytest.fixture
async def orphan(
    db,
    tmp_path: Path,
    MockCurrentUser,
    project_factory,
    workflow_factory,
    dataset_factory,
    task_factory,
    job_factory,
    slurm_sudo_resource_profile_db,
):
    """
    Factory of a `submitted` job of a three-task workflow on a `slurm_sudo`
    resource, started one hour before the server, and of its history.
    """
    _, profile = slurm_sudo_resource_profile_db
    zarr_dir = (tmp_path / "zarr").as_posix()
    # As after the tasks ran
    images = [
        {
            "zarr_url": f"{zarr_dir}/{name}",
            "types": {f"done{ind}": True for ind in range(3)},
        }
        for name in "ab"
    ]

    num_calls = []

    async def _orphan(*, runs: list[tuple[str, int | None]] = (), **job_kw):
        """
        Args:
            runs: `(status, number of units)` of a run for each task.
            job_kw: Overrides for the job.
        """
        async with MockCurrentUser(
            profile_id=profile.id,
            project_dirs=[(tmp_path / "project").as_posix()],
        ) as user:
            project = await project_factory(user)
        workflow = await workflow_factory(project_id=project.id)
        for ind in range(3):
            task = await task_factory(
                user_id=user.id,
                name=f"task{ind}",
                # Distinct task groups at each call
                version=str(len(num_calls)),
                type="non_parallel",
                output_types={f"done{ind}": True},
            )
            await _workflow_insert_task(
                workflow_id=workflow.id, task_id=task.id, db=db, order=ind
            )
        dataset = await dataset_factory(
            project_id=project.id, zarr_dir=zarr_dir, images=images
        )
        num_calls.append(job_kw)
        job_args = dict(
            project_id=project.id,
            dataset_id=dataset.id,
            workflow_id=workflow.id,
            working_dir=(tmp_path / f"job{len(num_calls)}").as_posix(),
            working_dir_user=(tmp_path / f"user{len(num_calls)}").as_posix(),
            user_email=user.email,
            status=JobStatusType.SUBMITTED,
            start_timestamp=SERVER_BOOT_TIMESTAMP - timedelta(hours=1),
        )
        job_args.update(job_kw)
        job = await job_factory(**job_args)
        if job.working_dir is not None:
            Path(job.working_dir).mkdir(exist_ok=True)
        await db.refresh(workflow)
        for wftask, (status, num_units) in zip(workflow.task_list, runs):
            run = HistoryRun(
                dataset_id=dataset.id,
                workflowtask_id=wftask.id,
                job_id=job.id,
                task_id=wftask.task_id,
                workflowtask_dump=orm_model_to_dict(wftask, exclude={"task"}),
                task_group_dump={},
                num_available_images=len(images),
                status=status,
            )
            db.add(run)
            await db.commit()
            for _ in range(num_units or 0):
                db.add(
                    HistoryUnit(
                        history_run_id=run.id,
                        status=status,
                        logfile="/log",
                        zarr_urls=[img["zarr_url"] for img in images],
                    )
                )
            await db.commit()
        return job

    return _orphan


def _plan(job_id: int, **kwargs):
    return plan_resume(job_id=job_id, fractal_ssh_list=None, **kwargs)


DONE = ("done", 1)
FAILED = ("failed", 1)
NO_UNITS = ("submitted", 0)
UNITS = ("submitted", 1)
NO_DIR = dict(working_dir=None)
C = ResumeCase


@pytest.mark.parametrize(
    "runs,job_kw,case,action,task_index",
    [
        ([], NO_DIR, C.NO_WORKING_DIR, "mark_failed", None),
        ([], {}, C.NO_HISTORY, "resume", 0),
        ([DONE] * 3, {}, C.ALL_TASKS_DONE, "mark_done", None),
        ([DONE, FAILED], {}, C.TASK_FAILED, "mark_failed", None),
        ([DONE], {}, C.NEXT_TASK_NOT_STARTED, "resume", 1),
        ([DONE, NO_UNITS], {}, C.RUN_WITHOUT_UNITS, "resume", 1),
        ([DONE, UNITS], {}, C.RUN_WITH_UNITS, "resume", 1),
    ],
)
async def test_plan_cases(orphan, runs, job_kw, case, action, task_index):
    job = await orphan(runs=runs, **job_kw)
    plan = _plan(job.id, check_remote=False)
    assert plan.reasons == []
    assert plan.resumable
    assert plan.case == case
    assert plan.action == action
    assert plan.resume_from_task_index == task_index
    if action == "resume":
        # Type filters as the engine accumulates them up to the task
        assert plan.type_filters == {
            f"done{ind}": True for ind in range(task_index)
        }
        assert plan.interrupted_task.subfolder == SUBFOLDERS[task_index]


async def test_plan_not_orphans(db, orphan, local_resource_profile_db):
    # Not submitted
    job = await orphan(status=JobStatusType.DONE)
    plan = _plan(job.id)
    assert plan.action == ResumeAction.NONE
    assert plan.reasons == ["Job status is 'done'."]

    # Started after the cutoff: a live server process owns it
    job.status = JobStatusType.SUBMITTED
    await db.commit()
    plan = _plan(job.id, started_before=job.start_timestamp)
    assert plan.action == ResumeAction.NONE
    assert "a live server process owns it" in plan.reasons[0]
    assert _plan(9999) is None


async def test_plan_refused(db, orphan, tmp_path):
    # Task changed since its run started
    job = await orphan(runs=[("done", 1), ("submitted", 1)])
    run = (
        (
            await db.execute(
                select(HistoryRun)
                .where(HistoryRun.job_id == job.id)
                .order_by(HistoryRun.id.desc())
            )
        )
        .scalars()
        .first()
    )
    run.workflowtask_dump = {**run.workflowtask_dump, "meta_non_parallel": {}}
    await db.commit()
    plan = _plan(job.id, check_remote=False)
    assert plan.action == ResumeAction.REFUSE
    assert "changed since it started" in plan.reasons[0]

    # Job folder missing
    await db.delete(run)
    await db.commit()
    Path(job.working_dir).rmdir()
    plan = _plan(job.id, check_remote=False)
    assert plan.action == ResumeAction.REFUSE
    assert "is missing" in plan.reasons[0]


async def test_plan_remote_evidence(orphan, monkeypatch):
    job = await orphan(runs=[("done", 1), ("submitted", 1)])
    found = [
        ExistingSlurmJob(
            slurm_job_id="11", state="RUNNING", subfolder="1_task1", prefix="a"
        ),
        ExistingSlurmJob(
            slurm_job_id="10",
            state="COMPLETED",
            subfolder="0_task0",
            prefix="a",
        ),
    ]
    calls = []

    def fake_list(*, ctx, fractal_ssh_list):
        calls.append(ctx)
        return found

    monkeypatch.setattr(plan_module, "_list_existing_slurm_jobs", fake_list)
    plan = _plan(job.id)
    assert plan.action == ResumeAction.RESUME
    assert [j.slurm_job_id for j in plan.interrupted_task.slurm_jobs] == ["11"]
    assert [j.slurm_job_id for j in plan.other_slurm_jobs] == ["10"]
    (ctx,) = calls
    assert ctx.runner_class is SlurmSudoRunner
    assert ctx.local_root == job.working_dir
    assert ctx.remote_root == job.working_dir_user
    assert ctx.later_subfolders == {"2_task2"}

    # SLURM jobs for a later task
    found.append(
        ExistingSlurmJob(
            slurm_job_id="12", state="PENDING", subfolder="2_task2", prefix="a"
        )
    )
    plan = _plan(job.id)
    assert plan.action == ResumeAction.REFUSE
    assert plan.reasons == ["Found SLURM jobs for tasks not started yet."]

    # Listing fails
    def fail(**kwargs):
        raise RuntimeError("sacct: error")

    monkeypatch.setattr(plan_module, "_list_existing_slurm_jobs", fail)
    plan = _plan(job.id)
    assert plan.action == ResumeAction.REFUSE
    assert "sacct: error" in plan.reasons[0]


async def test_list_orphan_candidates(db, orphan):
    job = await orphan()
    assert list_orphan_candidates(started_before=SERVER_BOOT_TIMESTAMP) == [
        job.id
    ]
    assert list_orphan_candidates(started_before=job.start_timestamp) == []
    job.log = f"{BOOT_MARKER} k=0 ..."
    await db.commit()
    assert (
        list_orphan_candidates(
            started_before=SERVER_BOOT_TIMESTAMP, exclude_marker=BOOT_MARKER
        )
        == []
    )


async def test_apply_mark_done(db, orphan):
    job = await orphan(runs=[("done", 1)] * 3)
    Path(job.working_dir, "workflow.log").write_text("Workflow log\n")
    plan = _plan(job.id)
    assert apply_resume_plan(plan) is None
    job_id = job.id
    db.expire_all()
    job = await db.get(JobV2, job_id)
    assert job.status == JobStatusType.DONE
    assert job.end_timestamp is not None
    assert job.log.startswith("Workflow log\n")
    assert f"{BOOT_MARKER} C2_all_tasks_done -> mark_done" in job.log
    # The folder is zipped, as at a normal job end
    assert Path(f"{job.working_dir}.zip").exists()
    with pytest.raises(ResumeError, match="status is 'done'"):
        apply_resume_plan(plan)


async def test_apply_resume(db, orphan, tmp_path):
    job = await orphan(runs=[("done", 1), ("submitted", 1)])
    plan = _plan(job.id, check_remote=False)
    launch = apply_resume_plan(plan)
    assert launch.job_id == job.id
    assert launch.resume.first_task_index == 1
    assert launch.resume.type_filters == {"done0": True}
    assert launch.resume.adopt_since == (
        int(job.start_timestamp.timestamp()) - ACCOUNTING_START_MARGIN
    )
    assert (
        launch.user_cache_dir
        == (tmp_path / "project/fractal/.fractal_cache").as_posix()
    )
    assert launch.resource.type == ResourceType.SLURM_SUDO
    assert launch.job_lock.locked
    launch.job_lock.release()

    job_id = job.id
    db.expire_all()
    job = await db.get(JobV2, job_id)
    assert job.status == JobStatusType.SUBMITTED
    assert f"{BOOT_MARKER} k=1 C6_run_with_units -> resume" in job.log
    # The run of the interrupted task and its units are deleted
    runs = (
        (
            await db.execute(
                select(HistoryRun).where(HistoryRun.job_id == job.id)
            )
        )
        .scalars()
        .all()
    )
    assert [run.status for run in runs] == [HistoryUnitStatus.DONE]
    units = (await db.execute(select(HistoryUnit))).scalars().all()
    assert len(units) == 1

    # Once per server start
    with pytest.raises(ResumeError, match="already resumed by this server"):
        apply_resume_plan(plan)
    # A later plan recognises the interrupted resume
    plan = _plan(job.id, check_remote=False)
    assert plan.previously_resumed_task_index == 1
    assert plan.case == ResumeCase.NEXT_TASK_NOT_STARTED


async def test_apply_nothing(orphan):
    job = await orphan(status=JobStatusType.DONE)
    with pytest.raises(ResumeError, match="Nothing to apply"):
        apply_resume_plan(_plan(job.id))


async def test_resume_endpoints(
    db, client, app, orphan, MockCurrentUser, monkeypatch
):
    from fractal_server.app.routes.admin.v2 import resume as resume_module

    launched = []
    monkeypatch.setattr(
        resume_module,
        "submit_workflow",
        lambda **kwargs: launched.append(kwargs),
    )
    job_done = await orphan(runs=[DONE] * 3)
    job_resume = await orphan(runs=[DONE, UNITS])
    PREFIX = "/admin/v2/resume"

    async with MockCurrentUser():
        res = await client.get(f"{PREFIX}/orphans/")
        assert res.status_code == 401

    async with MockCurrentUser(is_superuser=True):
        res = await client.get(f"{PREFIX}/orphans/?check_remote=false")
        assert res.status_code == 200
        plans = {plan["job_id"]: plan for plan in res.json()}
        assert plans[job_done.id]["action"] == "mark_done"
        assert plans[job_resume.id]["action"] == "resume"
        assert plans[job_resume.id]["case"] == ResumeCase.RUN_WITH_UNITS

        res = await client.get(f"{PREFIX}/job/{job_done.id}/?check_remote=0")
        assert res.status_code == 200
        assert res.json()["case"] == ResumeCase.ALL_TASKS_DONE
        res = await client.get(f"{PREFIX}/job/9999/")
        assert res.status_code == 404
        res = await client.post(f"{PREFIX}/job/9999/")
        assert res.status_code == 404

        # Mark done
        res = await client.post(f"{PREFIX}/job/{job_done.id}/")
        assert res.status_code == 200
        res = await client.post(f"{PREFIX}/job/{job_done.id}/")
        assert res.status_code == 422
        assert "Nothing to apply" in res.json()["detail"]["error"]

        # Resume: the SLURM checks see no SLURM jobs
        monkeypatch.setattr(
            plan_module, "_list_existing_slurm_jobs", lambda **kwargs: []
        )
        res = await client.post(f"{PREFIX}/job/{job_resume.id}/")
        assert res.status_code == 200
        assert res.json()["action"] == "resume"
        (kwargs,) = launched
        assert kwargs["job_id"] == job_resume.id
        assert kwargs["fractal_ssh"] is None
        assert kwargs["resume"].first_task_index == 1
        kwargs["job_lock"].release()
        assert job_resume.id in app.state.jobs
        res = await client.post(f"{PREFIX}/job/{job_resume.id}/")
        assert res.status_code == 422
        assert "running in this server process" in res.json()["detail"]

    for job_id, status in [(job_done.id, "done"), (job_resume.id, "submitted")]:
        db.expire_all()
        job = await db.get(JobV2, job_id)
        assert job.status == status


async def test_apply_concurrent(orphan):
    """
    Two concurrent appliers of the same plan: only one of them resumes.
    """
    job = await orphan(runs=[DONE, UNITS])
    plan = _plan(job.id, check_remote=False)
    barrier = threading.Barrier(2)

    def _apply():
        barrier.wait()
        try:
            return apply_resume_plan(plan)
        except ResumeError as e:
            return e

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(lambda _: _apply(), range(2)))
    launches = [o for o in outcomes if isinstance(o, ResumeLaunch)]
    errors = [o for o in outcomes if isinstance(o, ResumeError)]
    assert len(launches) == 1
    assert len(errors) == 1
    launches[0].job_lock.release()


async def test_apply_while_running_elsewhere(db, orphan, monkeypatch):
    """
    Another worker or host (another boot marker) cannot resume a job while
    its rerun holds the job lock, nor with a plan made before that resume.
    """
    job = await orphan(runs=[DONE, UNITS])
    stale_plan = _plan(job.id, check_remote=False)
    launch = apply_resume_plan(_plan(job.id, check_remote=False))
    other_marker = BOOT_MARKER.replace("RESUME boot=", "RESUME boot=other-")
    monkeypatch.setattr(actions_module, "BOOT_MARKER", other_marker)
    plan = _plan(job.id, check_remote=False)
    assert plan.action == ResumeAction.RESUME
    try:
        with pytest.raises(ResumeError, match="run by another server"):
            apply_resume_plan(plan)
        # As `submit_workflow`, which runs the job and holds the lock
        other_lock = JobLock(job.id)
        assert not other_lock.acquire()
    finally:
        launch.job_lock.release()

    # Once the rerun is gone (e.g. killed), a fresh plan can be applied but
    # not a stale one
    with pytest.raises(ResumeError, match="changed since the plan"):
        apply_resume_plan(stale_plan)
    launch = apply_resume_plan(_plan(job.id, check_remote=False))
    launch.job_lock.release()


def test_job_lock():
    lock_a = JobLock(123)
    lock_b = JobLock(123)
    assert lock_a.acquire()
    assert lock_a.acquire()
    assert not lock_b.acquire()
    assert JobLock(124).acquire() is True
    lock_a.release()
    assert not lock_a.locked
    assert lock_b.acquire()
    lock_b.release()
    lock_b.release()

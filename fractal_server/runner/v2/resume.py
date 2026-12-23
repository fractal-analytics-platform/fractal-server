"""
Resume of jobs interrupted by a server restart.

A job is interrupted if it is still `submitted` but started before the current
server start, so that no server process runs it. The database tells where it
stopped; when resumed, the runner adopts the SLURM jobs that already exist.

More details (also on the cases C1-C6 in `plan_resume`) in
`docs/internals/integrations/resume.md`.
"""

from copy import copy
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

from packaging.version import Version
from pydantic import BaseModel
from pydantic import Field
from sqlalchemy import delete
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import update

from fractal_server import __VERSION__
from fractal_server.app.db import get_sync_db
from fractal_server.app.models.v2 import HistoryRun
from fractal_server.app.models.v2 import HistoryUnit
from fractal_server.app.models.v2 import JobV2
from fractal_server.app.models.v2 import ProjectV2
from fractal_server.app.models.v2 import Resource
from fractal_server.app.models.v2 import WorkflowV2
from fractal_server.app.schemas.v2 import HistoryUnitStatus
from fractal_server.app.schemas.v2 import JobStatusType
from fractal_server.app.schemas.v2 import is_resumable_resource_type
from fractal_server.images.status_tools import IMAGE_STATUS_KEY
from fractal_server.runner.filenames import WORKFLOW_LOG_FILENAME
from fractal_server.utils import get_timestamp
from fractal_server.zip_tools import _zip_folder_to_file_and_remove

RESUME_MARKER = "RESUME boot="
# Oldest version whose jobs can be resumed, bump it on incompatible changes
# TODO(review): set to the first release with resume
RESUME_MIN_VERSION = "2.28.1"
# Margin between server and SLURM clocks
ADOPT_SINCE_MARGIN = 3600
# Workflow-task fields that the user can edit and that change its execution
TASK_SETTINGS = (
    "args_parallel",
    "args_non_parallel",
    "meta_parallel",
    "meta_non_parallel",
    "type_filters",
)


@dataclass(frozen=True)
class ResumeSpec:
    """
    Where `submit_workflow` continues an interrupted job.

    Attributes:
        first_task_index: First task to run (instead of the job one).
        type_filters: Type filters at that task (instead of the job ones).
        adopt_since: Unix timestamp, lower bound for adoptable SLURM jobs.
        first_task_settings:
            `TASK_SETTINGS` of the first task when it started, if it had.
    """

    first_task_index: int
    type_filters: dict[str, bool]
    adopt_since: int
    first_task_settings: dict[str, Any] | None = None


class ResumeAction(StrEnum):
    NONE = "none"
    RESUME = "resume"
    MARK_DONE = "mark_done"
    MARK_FAILED = "mark_failed"


class ResumePlan(BaseModel):
    """
    What to do with a job after a server restart.

    Attributes:
        job_id:
        action: `none` if the job was not interrupted.
        reason: Human-readable explanation of the action.
        resume: How to resume the job (only for action `resume`).
        history_run_id:
            Run of the interrupted task: deleted to resume, or set to failed
            with its units when the job is marked as failed.
        warnings:
    """

    job_id: int
    action: ResumeAction = ResumeAction.NONE
    reason: str = ""
    resume: ResumeSpec | None = None
    history_run_id: int | None = None
    warnings: list[str] = Field(default_factory=list)


class ResumeError(RuntimeError):
    pass


def _resume_marker(started_before: datetime) -> str:
    return f"{RESUME_MARKER}{started_before.isoformat()}"


def plan_resume(
    *, job_id: int, started_before: datetime, force: bool = False
) -> ResumePlan | None:
    """
    Decide what to do with a job after a server restart, without changes.

    Args:
        job_id:
        started_before:
            Start of the current server: jobs started later are run by a
            live server process.
        force:
            Also plan a job started after the server start (e.g. left by
            the crash of a single worker): the caller must make sure that
            no server process runs it.

    Returns:
        The plan, or `None` if the job does not exist.
    """
    with next(get_sync_db()) as db:
        job = db.get(JobV2, job_id)
        if job is None:
            return None
        plan = ResumePlan(job_id=job.id)
        if job.status != JobStatusType.SUBMITTED:
            plan.reason = f"Job status is '{job.status}'."
            return plan
        if job.start_timestamp >= started_before and not force:
            plan.reason = "Job started after the server start."
            return plan
        if _resume_marker(started_before) in (job.log or ""):
            plan.reason = "Job was already resumed after the server start."
            return plan
        project = db.get_one(ProjectV2, job.project_id)
        resource = db.get_one(Resource, project.resource_id)
        if not is_resumable_resource_type(resource.type):
            plan.reason = f"Resource type '{resource.type}' cannot resume."
            return plan

        runs = db.execute(
            select(HistoryRun)
            .where(HistoryRun.job_id == job.id)
            .order_by(HistoryRun.id)
        ).scalars()
        latest_runs = {run.workflowtask_id: run for run in runs}
        if any(
            run.status == HistoryUnitStatus.FAILED
            for run in latest_runs.values()
        ):
            # C3: task failed
            plan.action = ResumeAction.MARK_FAILED
            plan.reason = "A task had failed when the server stopped."
            return plan

        # Replay the type filters that the engine accumulates across tasks
        wftasks = db.get_one(WorkflowV2, job.workflow_id).task_list
        type_filters = copy(job.type_filters)
        for index in range(job.first_task_index, job.last_task_index + 1):
            run = latest_runs.get(wftasks[index].id)
            if run is None or run.status != HistoryUnitStatus.DONE:
                break
            type_filters.update(wftasks[index].task.output_types)
        else:
            # C2: all tasks done
            plan.action = ResumeAction.MARK_DONE
            plan.reason = "All tasks had completed when the server stopped."
            return plan

        reason = None
        # C4-C6 that cannot be resumed
        if latest_runs and not (
            Version(RESUME_MIN_VERSION)
            <= Version(job.fractal_server_version)
            <= Version(__VERSION__)
        ):
            # E.g. this version builds or reads SLURM jobs differently
            reason = (
                "The job was submitted with fractal-server "
                f"{job.fractal_server_version}, while this server resumes "
                f"jobs of versions {RESUME_MIN_VERSION} to {__VERSION__}"
            )
        elif latest_runs and IMAGE_STATUS_KEY in job.attribute_filters:
            # E.g. "run again only on the images that failed": these are
            # picked when the job starts; once a task ran on them, they are no
            # longer `failed`, so a resume would not pick other images
            reason = (
                "The job runs only on images with a given status and had "
                "started a task"
            )
        if reason is not None:
            plan.action = ResumeAction.MARK_FAILED
            plan.reason = f"{reason}, so it cannot be resumed; submit it again."
            if run is not None:
                plan.history_run_id = run.id
            return plan

        if job.fractal_server_version != __VERSION__:
            plan.warnings.append(
                f"Job submitted with fractal-server "
                f"{job.fractal_server_version} (now {__VERSION__}): SLURM "
                "jobs with a different script make the job fail."
            )
        # NOTE: if a user edits task arguments while the job runs,
        # then the server restarts, in memory args are lost.
        # The resume can recover those of the interrupted task,
        # but uses the new ones for the tasks that had not started.
        plan.action = ResumeAction.RESUME
        first_task_settings = None
        if run is None:
            # C1: no history, or C4: next task not started
            plan.reason = f"Task {index} had not started."
        else:
            # C5: run without units, or C6: run with units
            plan.history_run_id = run.id
            first_task_settings = {
                key: run.workflowtask_dump[key] for key in TASK_SETTINGS
            }
            num_units = db.execute(
                select(func.count())
                .select_from(HistoryUnit)
                .where(HistoryUnit.history_run_id == run.id)
            ).scalar_one()
            plan.reason = f"Task {index} was running ({num_units} units)."
        plan.resume = ResumeSpec(
            first_task_index=index,
            type_filters=type_filters,
            # Also without a run: a crash right after apply turns C6 into C4
            adopt_since=int(job.start_timestamp.timestamp())
            - ADOPT_SINCE_MARGIN,
            first_task_settings=first_task_settings,
        )
        return plan


def apply_resume_plan(
    *, plan: ResumePlan, started_before: datetime
) -> ResumeSpec | None:
    """
    Apply a plan to the database, in one transaction.

    Args:
        plan:
        started_before: As in `plan_resume`.

    Returns:
        How to resume the job, or `None` if it was marked done or failed.
    """
    if plan.action == ResumeAction.NONE:
        raise ResumeError(f"Nothing to apply for action '{plan.action}'.")

    # Blocks a second resume after the same server start
    marker = _resume_marker(started_before)
    now = get_timestamp()
    with next(get_sync_db()) as db:
        job = db.execute(
            select(JobV2)
            .where(JobV2.id == plan.job_id)
            .with_for_update(skip_locked=True)
        ).scalar_one_or_none()
        if job is None:
            raise ResumeError("Job is being resumed by another process.")
        if job.status != JobStatusType.SUBMITTED or marker in (job.log or ""):
            raise ResumeError("Job was already resumed or closed.")

        if plan.action == ResumeAction.RESUME:
            if plan.history_run_id is not None:
                # Units and image-cache rows go too, the rerun recreates them
                db.execute(
                    delete(HistoryRun).where(
                        HistoryRun.id == plan.history_run_id
                    )
                )
            job.log = f"{job.log or ''}{marker} at {now}: {plan.reason}\n"
            db.commit()
            return plan.resume

        status = (
            JobStatusType.DONE
            if plan.action == ResumeAction.MARK_DONE
            else JobStatusType.FAILED
        )
        if plan.history_run_id is not None:
            # As when an admin marks the job as failed
            db.execute(
                update(HistoryRun)
                .where(HistoryRun.id == plan.history_run_id)
                .values(status=HistoryUnitStatus.FAILED)
            )
            db.execute(
                update(HistoryUnit)
                .where(HistoryUnit.history_run_id == plan.history_run_id)
                .values(status=HistoryUnitStatus.FAILED)
            )
        working_dir = job.working_dir
        # As at a normal job end, plus the reason
        job.log = (
            Path(working_dir, WORKFLOW_LOG_FILENAME).read_text()
            + f"Job marked as {status} after a server restart: "
            + f"{plan.reason}\n"
        )
        job.status = status
        job.end_timestamp = now
        db.commit()
    _zip_folder_to_file_and_remove(folder=working_dir)
    return None
